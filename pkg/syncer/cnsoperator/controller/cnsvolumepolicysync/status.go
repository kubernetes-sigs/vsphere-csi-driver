/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package cnsvolumepolicysync

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apitypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	policysyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
)

const (
	maxGuestClusterRefs            = 256
	itemListPageSize               = 500
	defaultStatusUpdateThrottle    = 5 * time.Second
	cacheLagCompletionRequeue      = 1 * time.Second
	eventReasonPolicySyncRequested = "PolicySyncRequested"
	eventReasonPolicySyncSuccess   = "PolicySyncSucceeded"
	eventReasonPolicySyncFailed    = "PolicySyncFailed"
	eventReasonPolicySyncSkipped   = "PolicySyncSkipped"
	eventReasonPolicySyncUnres     = "PolicySyncUnresolved"
	eventReasonQuotaExceeded       = "PolicySyncQuotaExceeded"
	eventReasonUnmatchedVolumeIDs  = "UnmatchedVolumeIDs"
)

// listItemsForSync lists all items belonging to syncCR by LabelSyncUID (never LabelSync, so a
// recreated sweep with the same name never adopts items from a deleting predecessor).
func listItemsForSync(
	ctx context.Context,
	reader client.Reader,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
) ([]policysyncv1alpha1.CnsVolumePolicySyncItem, error) {
	selector := client.MatchingLabels{policysyncv1alpha1.LabelSyncUID: string(syncCR.UID)}
	// Dry runs can use the controller-runtime cache, which cannot follow continue tokens.
	limit := client.Limit(itemListPageSize)
	if syncCR.Spec.DryRun {
		limit = 0
	}
	var items []policysyncv1alpha1.CnsVolumePolicySyncItem
	var token client.Continue
	for {
		page := &policysyncv1alpha1.CnsVolumePolicySyncItemList{}
		if err := reader.List(ctx, page, selector, limit, token); err != nil {
			// Never infer loss or allocate slots from a partial snapshot.
			return nil, err
		}
		if token == "" {
			items = page.Items[:0]
		}
		for i := range page.Items {
			item := &page.Items[i]
			if itemBelongsToSweep(item, syncCR) || orphanForRetirement(item, syncCR) {
				items = append(items, *item)
			}
		}
		// The cache sets a synthetic continue token even for a complete list.
		if limit == 0 || page.Continue == "" {
			return items, nil
		}
		token = client.Continue(page.Continue)
	}
}

// listNonDeletingItemsForSync treats items pending deletion as missing after the scan.
// Keep them visible to the sweep finalizer so it can retire outstanding requests.
func listNonDeletingItemsForSync(
	ctx context.Context,
	reader client.Reader,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
) ([]policysyncv1alpha1.CnsVolumePolicySyncItem, error) {
	items, err := listItemsForSync(ctx, reader, syncCR)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(items, func(item policysyncv1alpha1.CnsVolumePolicySyncItem) bool {
		return !item.DeletionTimestamp.IsZero()
	}), nil
}

// Orphan propagation can strip the owner before the sweep finalizer runs.
// Only retirement may use the immutable sweep identity and deterministic name
// in place of a controller reference. Never use this check to authorize a patch.
func orphanForRetirement(item *policysyncv1alpha1.CnsVolumePolicySyncItem,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
) bool {
	return !syncCR.DeletionTimestamp.IsZero() && len(item.OwnerReferences) == 0 &&
		item.Spec.SyncUID == string(syncCR.UID) && item.Spec.SyncName == syncCR.Name && item.Spec.PVCUID != "" &&
		item.Name == policysyncv1alpha1.ItemName(item.Spec.SyncUID, item.Spec.PVCUID)
}

func itemBelongsToSweep(item *policysyncv1alpha1.CnsVolumePolicySyncItem,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
) bool {
	owner := metav1.GetControllerOfNoCopy(item)
	return item.Spec.SyncUID == string(syncCR.UID) && item.Spec.SyncName == syncCR.Name &&
		owner != nil && owner.UID == syncCR.UID && owner.Name == syncCR.Name &&
		owner.Kind == "CnsVolumePolicySync" && owner.APIVersion == apis.SchemeGroupVersion.String()
}

func expectedItemCount(syncCR *policysyncv1alpha1.CnsVolumePolicySync) int {
	return max(0, int(syncCR.Status.Summary.Scanned-syncCR.Status.Summary.InSync))
}

// transitionItem atomically updates both item's state label and status (items intentionally have
// no status subresource), always setting lastTransitionTime and truncating message to the CRD
// character limit, and emits an Event on the PVC when available.
func (r *Reconciler) transitionItem(
	ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	item *policysyncv1alpha1.CnsVolumePolicySyncItem,
	pvc *corev1.PersistentVolumeClaim,
	state policysyncv1alpha1.VolumeSyncState,
	reason, msg string,
	mutate func(*policysyncv1alpha1.CnsVolumePolicySyncItem),
) error {
	updated := item.DeepCopy()
	if updated.Labels == nil {
		updated.Labels = make(map[string]string)
	}
	updated.Labels[policysyncv1alpha1.LabelState] = string(state)
	updated.Status.State = state
	updated.Status.Reason = reason
	updated.Status.Message = policysyncv1alpha1.TruncateMessage(msg)
	updated.Status.LastTransitionTime = metav1.NewTime(r.now())
	if mutate != nil {
		mutate(updated)
	}

	if err := r.client.Update(ctx, updated); err != nil {
		return fmt.Errorf("failed to update item %s/%s to state %s: %w",
			item.Namespace, item.Name, state, err)
	}
	*item = *updated
	r.emitPVCTransitionEvent(syncCR, item, pvc)
	return nil
}

func (r *Reconciler) emitPVCTransitionEvent(
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	item *policysyncv1alpha1.CnsVolumePolicySyncItem,
	pvc *corev1.PersistentVolumeClaim,
) {
	if r.recorder == nil || pvc == nil {
		return
	}
	switch item.Status.State {
	case policysyncv1alpha1.VolumeSyncStateSucceeded:
		r.recorder.Eventf(pvc, corev1.EventTypeNormal, eventReasonPolicySyncSuccess,
			"CnsVolumePolicySync %q synced PVC VolumeAttributesClass to %q",
			syncCR.Name, item.Spec.TargetVAC)
	case policysyncv1alpha1.VolumeSyncStateFailed:
		r.recorder.Eventf(pvc, corev1.EventTypeWarning, eventReasonPolicySyncFailed,
			"CnsVolumePolicySync %q failed (%s): %s",
			syncCR.Name, item.Status.Reason, item.Status.Message)
	case policysyncv1alpha1.VolumeSyncStateUnresolved:
		r.recorder.Eventf(pvc, corev1.EventTypeWarning, eventReasonPolicySyncUnres,
			"CnsVolumePolicySync %q stopped waiting (%s): %s",
			syncCR.Name, item.Status.Reason, item.Status.Message)
	case policysyncv1alpha1.VolumeSyncStateSkipped:
		r.recorder.Eventf(pvc, corev1.EventTypeNormal, eventReasonPolicySyncSkipped,
			"CnsVolumePolicySync %q skipped PVC (%s): %s",
			syncCR.Name, item.Status.Reason, item.Status.Message)
	}
}

func (r *Reconciler) recordQuotaExceededEvent(
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	namespace, policyID, targetVAC string,
) {
	if r.recorder == nil {
		return
	}
	key := namespace + "/" + canonicalPolicyID(policyID)
	r.mu.Lock()
	if r.quotaEventsEmitted == nil {
		r.quotaEventsEmitted = make(map[string]struct{})
	}
	eventKey := string(syncCR.UID) + ":" + key
	_, alreadyEmitted := r.quotaEventsEmitted[eventKey]
	if !alreadyEmitted {
		r.quotaEventsEmitted[eventKey] = struct{}{}
	}
	r.mu.Unlock()

	if !alreadyEmitted {
		r.recorder.Eventf(syncCR, corev1.EventTypeWarning, eventReasonQuotaExceeded,
			"StoragePolicyQuota exceeded in namespace %q for storage policy %s (VAC %q); "+
				"raise the policy limit and run a new CnsVolumePolicySync",
			namespace, policyID, targetVAC)
	}
}

// computeSummaryAndGuestClusters computes SyncSummary buckets (strictly from status.state, never
// from labels) and the bounded, deterministically sorted GuestClusters rollup.
func computeSummaryAndGuestClusters(
	base policysyncv1alpha1.SyncSummary,
	items []policysyncv1alpha1.CnsVolumePolicySyncItem,
	dryRun bool,
) (
	summary policysyncv1alpha1.SyncSummary,
	guestClusters []policysyncv1alpha1.GuestClusterRef,
	truncated bool,
	allFinal bool,
) {
	summary = policysyncv1alpha1.SyncSummary{
		Scanned:   base.Scanned,
		InSync:    base.InSync,
		Unmatched: base.Unmatched,
	}
	allFinal = true

	type gcKey struct {
		namespace string
		name      string
	}
	gcMap := make(map[gcKey]*policysyncv1alpha1.GuestClusterRef)

	for i := range items {
		it := &items[i]
		state := it.Status.State
		if !state.IsFinal(dryRun) {
			allFinal = false
		}

		var gcRef *policysyncv1alpha1.GuestClusterRef
		if it.Spec.GuestCluster != "" {
			k := gcKey{namespace: it.Namespace, name: it.Spec.GuestCluster}
			gcRef = gcMap[k]
			if gcRef == nil {
				gcRef = &policysyncv1alpha1.GuestClusterRef{
					Name:      it.Spec.GuestCluster,
					Namespace: it.Namespace,
				}
				gcMap[k] = gcRef
			}
		}

		switch state {
		case policysyncv1alpha1.VolumeSyncStatePlanned:
			summary.Planned++
			if gcRef != nil {
				gcRef.Planned++
			}
		case policysyncv1alpha1.VolumeSyncStateAwaitingGuest, policysyncv1alpha1.VolumeSyncStateInProgress:
			summary.InProgress++
			if gcRef != nil {
				gcRef.InProgress++
			}
		case policysyncv1alpha1.VolumeSyncStateSucceeded:
			summary.Succeeded++
			if gcRef != nil {
				gcRef.Succeeded++
			}
		case policysyncv1alpha1.VolumeSyncStateFailed:
			summary.Failed++
			if gcRef != nil {
				gcRef.Failed++
			}
		case policysyncv1alpha1.VolumeSyncStateSkipped:
			summary.Skipped++
			if gcRef != nil {
				gcRef.Skipped++
			}
		case policysyncv1alpha1.VolumeSyncStateUnresolved:
			summary.Unresolved++
			if gcRef != nil {
				gcRef.Unresolved++
			}
		}
	}

	if len(gcMap) > 0 {
		keys := make([]gcKey, 0, len(gcMap))
		for k := range gcMap {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i].namespace != keys[j].namespace {
				return keys[i].namespace < keys[j].namespace
			}
			return keys[i].name < keys[j].name
		})
		if len(keys) > maxGuestClusterRefs {
			truncated = true
			keys = keys[:maxGuestClusterRefs]
		}
		guestClusters = make([]policysyncv1alpha1.GuestClusterRef, 0, len(keys))
		for _, k := range keys {
			guestClusters = append(guestClusters, *gcMap[k])
		}
	}

	return summary, guestClusters, truncated, allFinal
}

// syncParentStatus recomputes summary and guestClusters from items, enforces the A3 cache-lag
// completion guard before marking the sweep Completed, and throttles non-phase-changing status
// writes to at most once every 5 seconds.
func (r *Reconciler) syncParentStatus(
	ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	items []policysyncv1alpha1.CnsVolumePolicySyncItem,
) (completedNow bool, requeueAfter time.Duration, err error) {
	updated := syncCR.DeepCopy()
	summary, guestClusters, truncated, allFinal := computeSummaryAndGuestClusters(
		updated.Status.Summary, items, updated.Spec.DryRun)

	updated.Status.Summary = summary
	updated.Status.GuestClusters = guestClusters
	updated.Status.GuestClustersTruncated = truncated
	// The reservation matters only until the item update is visible. Clear it
	// together with the next summary write, preserving it during a recheck retry.
	if name := updated.Status.StartingItem; name != "" {
		for i := range items {
			if items[i].Name == name && items[i].Status.State != policysyncv1alpha1.VolumeSyncStatePlanned {
				updated.Status.StartingItem = ""
				meta.RemoveStatusCondition(&updated.Status.Conditions, policysyncv1alpha1.ConditionStartBlocked)
				break
			}
		}
	}

	scanComplete := meta.IsStatusConditionTrue(updated.Status.Conditions, policysyncv1alpha1.ConditionScanComplete)

	// A3 cache-lag completion guard: do not declare the sweep Completed until the item cache
	// actually reflects all (scanned - inSync) created items and every item is final.
	cacheLagged := scanComplete && len(items) < expectedItemCount(syncCR)
	phaseChanged := false
	if scanComplete && !cacheLagged && allFinal && !updated.Status.Phase.IsTerminal() {
		now := metav1.NewTime(r.now())
		updated.Status.Phase = policysyncv1alpha1.SyncPhaseCompleted
		updated.Status.CompletionTime = &now
		meta.SetStatusCondition(&updated.Status.Conditions, metav1.Condition{
			Type:               policysyncv1alpha1.ConditionReady,
			Status:             metav1.ConditionTrue,
			ObservedGeneration: updated.Generation,
			LastTransitionTime: now,
			Reason:             policysyncv1alpha1.ReasonCompleted,
			Message:            formatCompletionMessage(summary, updated.Spec.DryRun),
		})
		completedNow = true
		phaseChanged = true
	}

	if equality.Semantic.DeepEqual(syncCR.Status, updated.Status) {
		if cacheLagged {
			return false, cacheLagCompletionRequeue, nil
		}
		return false, 0, nil
	}

	// Throttle routine progress status updates to at most once every 5s, while writing phase
	// transitions (such as Completed) immediately.
	throttle := r.statusUpdateThrottle
	if throttle <= 0 {
		throttle = defaultStatusUpdateThrottle
	}
	if !phaseChanged && r.statusUpdateThrottle >= 0 {
		r.mu.Lock()
		lastWrite := r.lastStatusWrite[syncCR.UID]
		r.mu.Unlock()
		if !lastWrite.IsZero() {
			if elapsed := r.now().Sub(lastWrite); elapsed < throttle {
				wait := throttle - elapsed
				if cacheLagged && cacheLagCompletionRequeue < wait {
					wait = cacheLagCompletionRequeue
				}
				return false, wait, nil
			}
		}
	}

	if err := r.client.Status().Update(ctx, updated); err != nil {
		return false, 0, fmt.Errorf("failed to update status of CnsVolumePolicySync %q: %w", syncCR.Name, err)
	}
	*syncCR = *updated

	r.mu.Lock()
	if r.lastStatusWrite == nil {
		r.lastStatusWrite = make(map[apitypes.UID]time.Time)
	}
	r.lastStatusWrite[syncCR.UID] = r.now()
	r.mu.Unlock()

	if cacheLagged {
		return false, cacheLagCompletionRequeue, nil
	}
	return completedNow, 0, nil
}

func formatCompletionMessage(s policysyncv1alpha1.SyncSummary, dryRun bool) string {
	if dryRun {
		return fmt.Sprintf("dry run complete: %d planned, %d skipped, %d in sync",
			s.Planned, s.Skipped, s.InSync)
	}
	return fmt.Sprintf("%d succeeded, %d failed, %d skipped, %d unresolved",
		s.Succeeded, s.Failed, s.Skipped, s.Unresolved)
}
