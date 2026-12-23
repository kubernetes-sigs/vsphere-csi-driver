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
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"sort"
	"strings"
	"time"

	cnstypes "github.com/vmware/govmomi/cns/types"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apitypes "k8s.io/apimachinery/pkg/types"
	restclient "k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	policysyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/utils"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const (
	defaultMaxConcurrentModifications = int32(10)
	maxPatchConflictRetries           = 3
	maxPatchThrottleBackoff           = time.Minute
	maxItemRecheckAttempts            = 5
	itemRecheckBackoff                = 5 * time.Second
	patchRecoveryPeriod               = 5 * time.Second
	// Older Supervisors stored the PVC precondition on the item before status.nativePatch existed.
	legacyPatchVersion = "cns.vmware.com/policy-sync-patch-resource-version"
)

var (
	errSweepStopped      = errors.New("policy sync sweep is no longer active")
	errItemChanged       = errors.New("policy sync item changed before patch")
	errPatchIntentUpdate = errors.New("failed to record policy sync patch intent")
)

type itemRecheckRetry struct {
	state    policysyncv1alpha1.VolumeSyncState
	attempts int
	next     time.Time
}

// Read the precondition on items started before the CRD upgrade. All new
// writes use typed status, including the first replay of an old intent.
func nativePatchFor(item *policysyncv1alpha1.CnsVolumePolicySyncItem) policysyncv1alpha1.NativePatchStatus {
	if patch := item.Status.NativePatch; patch != nil {
		return *patch
	}
	return policysyncv1alpha1.NativePatchStatus{ResourceVersion: item.Annotations[legacyPatchVersion]}
}

// A rejection allows a fresh attempt only when no earlier PATCH could have
// landed. A throttle recorded during a replay only sets the wait time.
func canRefreshNativePatch(patch policysyncv1alpha1.NativePatchStatus) bool {
	return patch.ResourceVersion != "" && !patch.Replayed && (patch.Conflicts > 0 || patch.ThrottleAttempts > 0)
}

func patchRetryDelay(item *policysyncv1alpha1.CnsVolumePolicySyncItem, now time.Time) time.Duration {
	if next := nativePatchFor(item).NotBefore; next != nil && next.After(now) {
		return next.Sub(now)
	}
	return patchRecoveryPeriod
}

func patchThrottleDelay(attempts int32, err error) time.Duration {
	backoff := min(maxPatchThrottleBackoff, patchRecoveryPeriod<<min(attempts-1, 4))
	delay := backoff
	if seconds, ok := apierrors.SuggestsClientDelay(err); ok && seconds > 0 {
		delay = max(delay, time.Duration(seconds)*time.Second)
	}
	return delay + rand.N(backoff/5)
}

// Changing the item version before replay invalidates any late rejection or
// failure from the original worker. Check the response for fields pruned by
// an older CRD before relying on the new precondition.
func (r *Reconciler) recordNativePatch(ctx context.Context, item *policysyncv1alpha1.CnsVolumePolicySyncItem,
	next policysyncv1alpha1.NativePatchStatus, message string,
) error {
	updated := item.DeepCopy()
	updated.Status.NativePatch = next.DeepCopy()
	updated.Status.Message = message
	delete(updated.Annotations, legacyPatchVersion)
	patch := client.MergeFromWithOptions(item, client.MergeFromWithOptimisticLock{})
	if err := r.client.Patch(ctx, updated, patch); err != nil {
		return err
	}
	if updated.ResourceVersion == item.ResourceVersion || !equality.Semantic.DeepEqual(updated.Status.NativePatch, &next) {
		return fmt.Errorf("could not persist native patch status for item %s/%s", item.Namespace, item.Name)
	}
	*item = *updated
	return nil
}

var singleVolumePolicySelection = &cnstypes.CnsQuerySelection{
	Names: []string{
		string(cnstypes.QuerySelectionNameTypePolicyId),
	},
}

func effectiveMaxConcurrentModifications(syncCR *policysyncv1alpha1.CnsVolumePolicySync) int {
	if syncCR.Spec.MaxConcurrentModifications > 0 {
		return int(syncCR.Spec.MaxConcurrentModifications)
	}
	return int(defaultMaxConcurrentModifications)
}

func derefString(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// startPlannedItems fills the remaining slots after tracking. Items must come from
// a live list, including after startup or a write with an unknown outcome.
func (r *Reconciler) startPlannedItems(
	ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	items []policysyncv1alpha1.CnsVolumePolicySyncItem,
) (time.Duration, error) {
	available := effectiveMaxConcurrentModifications(syncCR)
	var planned []*policysyncv1alpha1.CnsVolumePolicySyncItem
	for i := range items {
		item := &items[i]
		if item.Status.State.HoldsSlot() {
			available--
		}
		if item.Status.State == policysyncv1alpha1.VolumeSyncStatePlanned {
			planned = append(planned, item)
		}
	}
	if available <= 0 || len(planned) == 0 {
		return 0, nil
	}

	sort.Slice(planned, func(i, j int) bool {
		if planned[i].Namespace != planned[j].Namespace {
			return planned[i].Namespace < planned[j].Namespace
		}
		return planned[i].Name < planned[j].Name
	})

	var requeueAfter time.Duration
	var itemErrors error
	for _, item := range planned {
		if available <= 0 {
			break
		}
		retry := r.itemRecheckRetries[syncCR.UID][item.Name]
		if delay := retry.next.Sub(r.now()); delay > 0 {
			requeueAfter = minPositiveDuration(requeueAfter, delay)
			continue
		}
		err := r.executeItemModify(ctx, syncCR, item, false)
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		if errors.Is(err, errSweepStopped) || errors.Is(err, errItemChanged) {
			return 0, err
		}
		if item.Status.State.HoldsSlot() {
			available--
			requeueAfter = minPositiveDuration(requeueAfter, patchRetryDelay(item, r.now()))
		}
		if err == nil || item.Status.State != policysyncv1alpha1.VolumeSyncStatePlanned {
			delete(r.itemRecheckRetries[syncCR.UID], item.Name)
			itemErrors = errors.Join(itemErrors, err)
			continue
		}

		reason := policysyncv1alpha1.ReasonRecheckFailed
		if errors.Is(err, errPatchIntentUpdate) {
			reason = policysyncv1alpha1.ReasonPatchFailed
		}
		delay := r.backoffRecheck(syncCR.UID, item)
		if retry.attempts+1 >= maxItemRecheckAttempts {
			message := fmt.Sprintf("could not start after %d attempts: %v", retry.attempts+1, err)
			updateErr := r.transitionItem(ctx, syncCR, item, nil, policysyncv1alpha1.VolumeSyncStateFailed,
				reason, message, nil)
			if updateErr == nil {
				delete(r.itemRecheckRetries[syncCR.UID], item.Name)
				continue
			}
			itemErrors = errors.Join(itemErrors, updateErr)
		}
		// An unconfirmed intent can have taken a slot. Count it for this
		// pass, then use a fresh inventory before allocating again.
		if errors.Is(err, errPatchIntentUpdate) {
			available--
		}
		logger.GetLogger(ctx).Warnf("Start for item %s/%s failed, retrying in %s: %v",
			item.Namespace, item.Name, delay, err)
		requeueAfter = minPositiveDuration(requeueAfter, delay)
	}
	return requeueAfter, itemErrors
}

// Back off expensive eligibility checks independently for each volume. Losing
// this timer on restart only causes an earlier recheck. A server's Retry-After
// is persisted separately on the item.
func (r *Reconciler) backoffRecheck(uid apitypes.UID, item *policysyncv1alpha1.CnsVolumePolicySyncItem) time.Duration {
	if r.itemRecheckRetries == nil {
		r.itemRecheckRetries = make(map[apitypes.UID]map[string]itemRecheckRetry)
	}
	if r.itemRecheckRetries[uid] == nil {
		r.itemRecheckRetries[uid] = make(map[string]itemRecheckRetry)
	}
	retry := r.itemRecheckRetries[uid][item.Name]
	if retry.state != item.Status.State {
		retry = itemRecheckRetry{state: item.Status.State}
	}
	delay := min(time.Minute, itemRecheckBackoff<<min(retry.attempts, 4))
	retry.attempts++
	retry.next = r.now().Add(delay)
	r.itemRecheckRetries[uid][item.Name] = retry
	return delay
}

// executeItemModify persists the PVC precondition before a native patch. A
// resumed attempt may have already reached the API server and uses only that
// version. A fresh, definitively rejected 409 can repeat planning at a new one.
func (r *Reconciler) executeItemModify(
	ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	item *policysyncv1alpha1.CnsVolumePolicySyncItem,
	resuming bool,
) error {
	log := logger.GetLogger(ctx).With(
		"sync", syncCR.Name,
		"item", item.Namespace+"/"+item.Name,
		"pvc", item.Namespace+"/"+item.Spec.PVCName,
	)
	goneState := policysyncv1alpha1.VolumeSyncStateSkipped
	if item.Status.State.HoldsSlot() {
		goneState = policysyncv1alpha1.VolumeSyncStateUnresolved
	}
	pvcs := r.k8sClient.CoreV1().PersistentVolumeClaims(item.Namespace)
	patch := nativePatchFor(item)
	conflicts, throttles := patch.Conflicts, patch.ThrottleAttempts
	resuming = resuming && !canRefreshNativePatch(patch)
	for {
		pvc, err := pvcs.Get(ctx, item.Spec.PVCName, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
			return r.transitionItem(ctx, syncCR, item, nil, goneState,
				policysyncv1alpha1.ReasonPVCDeleted, "PVC was deleted before policy sync patch", nil)
		case err != nil:
			return fmt.Errorf("failed to get PVC %s/%s: %w", item.Namespace, item.Spec.PVCName, err)
		case string(pvc.UID) != item.Spec.PVCUID:
			return r.transitionItem(ctx, syncCR, item, nil, goneState, policysyncv1alpha1.ReasonPVCReplaced,
				fmt.Sprintf("PVC was deleted and recreated (UID %s -> %s)", item.Spec.PVCUID, pvc.UID), nil)
		case pvc.DeletionTimestamp != nil:
			return r.transitionItem(ctx, syncCR, item, pvc, goneState, policysyncv1alpha1.ReasonPVCDeleted,
				"PVC is being deleted", nil)
		}

		if item.Status.State.HoldsSlot() && derefString(pvc.Spec.VolumeAttributesClassName) == item.Spec.TargetVAC {
			return nil // Tracking observes convergence even if another writer requested the target.
		}
		if resuming && !canReplayNativePatch(item, pvc) {
			return r.markItemOvertaken(ctx, syncCR, item, pvc)
		}
		if !resuming && conflicts >= maxPatchConflictRetries {
			return r.transitionItem(ctx, syncCR, item, pvc,
				policysyncv1alpha1.VolumeSyncStateFailed, policysyncv1alpha1.ReasonPatchFailed,
				fmt.Sprintf("PVC patch conflicted %d times in a row", conflicts), nil)
		}

		skipReason, skipMsg, err := r.recheckBeforePatch(ctx, item, pvc)
		if err != nil {
			if !resuming || ctx.Err() != nil {
				return err
			}
			skipReason, skipMsg = policysyncv1alpha1.ReasonRecheckFailed, err.Error()
		}
		if skipReason != "" {
			if resuming {
				// The original intent time says nothing about the most recent
				// replay. Keep the slot while the PVC version can still match.
				r.backoffRecheck(syncCR.UID, item)
				message := policysyncv1alpha1.TruncateMessage(fmt.Sprintf("Replay blocked by %s: %s", skipReason, skipMsg))
				if item.Status.Message == message {
					return nil
				}
				return r.recordNativePatch(ctx, item, patch, message)
			}
			return r.transitionItem(ctx, syncCR, item, pvc,
				policysyncv1alpha1.VolumeSyncStateSkipped, skipReason, skipMsg, nil)
		}

		if !resuming {
			if err := r.recordPatchIntent(ctx, syncCR, item, pvc); err != nil {
				return err
			}
			if item.Status.State.IsTerminal() {
				return nil
			}
			goneState = policysyncv1alpha1.VolumeSyncStateUnresolved
		}
		if err := r.checkPatchAuthorized(ctx, syncCR, item, pvc.ResourceVersion); err != nil {
			return err
		}
		delete(r.itemRecheckRetries[syncCR.UID], item.Name)
		if resuming && (!patch.Replayed || patch.NotBefore != nil || item.Status.Message != "") {
			patch.Replayed = true
			patch.ThrottleAttempts, patch.NotBefore = 0, nil
			if err := r.recordNativePatch(ctx, item, patch, ""); err != nil {
				return err
			}
			if err := r.checkPatchAuthorized(ctx, syncCR, item, pvc.ResourceVersion); err != nil {
				return err
			}
		}
		if !r.now().Before(nativeModifyDeadline(syncCR, item)) {
			return nil
		}

		err = r.patchPVCVAC(ctx, pvc, item.Spec.TargetVAC)
		if err == nil {
			log.Infof("Patched PVC %s/%s to VolumeAttributesClass %q", pvc.Namespace, pvc.Name, item.Spec.TargetVAC)
			if r.recorder != nil {
				r.recorder.Eventf(pvc, corev1.EventTypeNormal, eventReasonPolicySyncRequested,
					"CnsVolumePolicySync %q requested VolumeAttributesClass %q", syncCR.Name, item.Spec.TargetVAC)
			}
			return nil
		}

		if apierrors.IsTooManyRequests(err) {
			throttles++
			// metav1.Time serializes whole seconds. Never round Retry-After down.
			next := r.now().Add(patchThrottleDelay(throttles, err))
			when := metav1.NewTime(next.Add(time.Second - time.Nanosecond).Truncate(time.Second))
			return r.recordNativePatch(ctx, item, policysyncv1alpha1.NativePatchStatus{
				ResourceVersion: pvc.ResourceVersion, Replayed: resuming, ThrottleAttempts: throttles, NotBefore: &when,
			}, "")
		}
		if resuming || (!apierrors.IsConflict(err) && !isNonRetryableClientError(err)) {
			// A response to a replay says nothing about the earlier attempt.
			log.Warnf("PVC %s/%s patch outcome requires a live recheck: %v", pvc.Namespace, pvc.Name, err)
			return nil
		}
		if apierrors.IsConflict(err) {
			conflicts++
			throttles = 0
			log.Infof("PVC %s/%s patch conflict (%d/%d)", pvc.Namespace, pvc.Name, conflicts, maxPatchConflictRetries)
			rejection := policysyncv1alpha1.NativePatchStatus{
				ResourceVersion: pvc.ResourceVersion, Conflicts: conflicts,
			}
			err = r.recordNativePatch(ctx, item, rejection, "")
			_, delayed := apierrors.SuggestsClientDelay(err)
			if apierrors.IsInternalError(err) && !delayed && ctx.Err() == nil {
				// Retry once at the original item version while this worker still knows the PVC patch was rejected.
				retryCtx, cancel := context.WithTimeout(ctx, time.Second)
				err = r.recordNativePatch(retryCtx, item, rejection, "")
				cancel()
			}
			if err != nil {
				return err
			}
			continue
		}

		if apierrors.IsNotFound(err) || apierrors.IsInvalid(err) {
			// A delete or replacement can race the PATCH itself. Verify the claim
			// before attributing the server's rejection to admission.
			live, getErr := pvcs.Get(ctx, pvc.Name, metav1.GetOptions{})
			switch {
			case apierrors.IsNotFound(getErr):
				return r.transitionItem(ctx, syncCR, item, nil, goneState,
					policysyncv1alpha1.ReasonPVCDeleted, "PVC disappeared before the patch was accepted", nil)
			case getErr == nil && live.UID != pvc.UID:
				return r.transitionItem(ctx, syncCR, item, nil, goneState,
					policysyncv1alpha1.ReasonPVCReplaced, "PVC was replaced before the patch was accepted", nil)
			case getErr == nil && live.DeletionTimestamp != nil:
				return r.transitionItem(ctx, syncCR, item, live, goneState,
					policysyncv1alpha1.ReasonPVCDeleted, "PVC is being deleted", nil)
			}
		}

		reason := classifyPatchError(err)
		if reason == policysyncv1alpha1.ReasonQuotaExceeded {
			r.recordQuotaExceededEvent(syncCR, item.Namespace, item.Spec.ToStoragePolicyID, item.Spec.TargetVAC)
		}
		return r.transitionItem(ctx, syncCR, item, pvc, policysyncv1alpha1.VolumeSyncStateFailed, reason, err.Error(), nil)
	}
}

// recordPatchIntent persists the precondition before the PVC write. Refreshing it after a
// conflict preserves the original modification deadline.
func (r *Reconciler) recordPatchIntent(ctx context.Context, syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	item *policysyncv1alpha1.CnsVolumePolicySyncItem, pvc *corev1.PersistentVolumeClaim,
) error {
	if pvc.ResourceVersion == "" {
		return fmt.Errorf("PVC %s/%s has no resourceVersion for policy sync", pvc.Namespace, pvc.Name)
	}
	if err := r.checkSweepActive(ctx, syncCR); err != nil {
		return err
	}
	patch := policysyncv1alpha1.NativePatchStatus{ResourceVersion: pvc.ResourceVersion}
	if item.Status.State != policysyncv1alpha1.VolumeSyncStateInProgress {
		now := metav1.NewTime(r.now())
		err := r.transitionItem(ctx, syncCR, item, pvc, policysyncv1alpha1.VolumeSyncStateInProgress, "", "",
			func(it *policysyncv1alpha1.CnsVolumePolicySyncItem) {
				it.Status.ModifyRequestedTime = &now
				it.Status.NativePatch = &patch
			})
		if isNonRetryableClientError(err) {
			// This update must win at the original Planned version before we
			// can reuse the slot, even if an earlier intent is still in flight.
			msg := fmt.Sprintf("failed to persist PVC patch intent: %v", err)
			err = r.transitionItem(ctx, syncCR, item, pvc, policysyncv1alpha1.VolumeSyncStateFailed,
				policysyncv1alpha1.ReasonPatchFailed, msg, nil)
		}
		if err != nil {
			return fmt.Errorf("%w: %w", errPatchIntentUpdate, err)
		}
		return nil
	}
	// Consume the rejection together with the new version. A crash after
	// this write leaves ordinary intent and preserves the original deadline.
	return r.recordNativePatch(ctx, item, patch, "")
}

func sweepAllowsModification(sweep *policysyncv1alpha1.CnsVolumePolicySync) bool {
	return sweep.DeletionTimestamp.IsZero() && !sweep.Spec.DryRun &&
		sweep.Status.Phase == policysyncv1alpha1.SyncPhaseModifying &&
		meta.IsStatusConditionTrue(sweep.Status.Conditions, policysyncv1alpha1.ConditionScanComplete)
}

func (r *Reconciler) checkSweepActive(ctx context.Context, syncCR *policysyncv1alpha1.CnsVolumePolicySync) error {
	live := &policysyncv1alpha1.CnsVolumePolicySync{}
	err := r.apiReader.Get(ctx, client.ObjectKeyFromObject(syncCR), live)
	if apierrors.IsNotFound(err) {
		return errSweepStopped
	}
	if err != nil {
		return fmt.Errorf("failed to check whether sweep %q is active: %w", syncCR.Name, err)
	}
	if live.UID != syncCR.UID || !sweepAllowsModification(live) {
		return errSweepStopped
	}
	return nil
}

// The live item must still authorize this exact write. The parent check also
// catches a sweep deleted while the controller was rechecking eligibility.
func (r *Reconciler) checkPatchAuthorized(
	ctx context.Context, syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	item *policysyncv1alpha1.CnsVolumePolicySyncItem, pvcVersion string,
) error {
	live := &policysyncv1alpha1.CnsVolumePolicySyncItem{}
	err := r.apiReader.Get(ctx, client.ObjectKeyFromObject(item), live)
	if apierrors.IsNotFound(err) {
		return errItemChanged
	}
	if err != nil {
		return fmt.Errorf("failed to check policy sync item %s/%s before PVC patch: %w", item.Namespace, item.Name, err)
	}
	if live.UID != item.UID || live.ResourceVersion != item.ResourceVersion || !itemBelongsToSweep(live, syncCR) ||
		!live.DeletionTimestamp.IsZero() || live.Status.State != policysyncv1alpha1.VolumeSyncStateInProgress ||
		nativePatchFor(live).ResourceVersion != pvcVersion || pvcVersion == "" {
		return errItemChanged
	}
	return r.checkSweepActive(ctx, syncCR)
}

// recheckBeforePatch runs the §6.4 safety checks on a freshly read PVC and a fresh single-ID CNS
// query right before patching. Returns ("", "", nil) when patching may proceed.
func (r *Reconciler) recheckBeforePatch(
	ctx context.Context,
	item *policysyncv1alpha1.CnsVolumePolicySyncItem,
	pvc *corev1.PersistentVolumeClaim,
) (skipReason, skipMsg string, err error) {
	if isVKSNodeOrBootDiskPVC(pvc) {
		return policysyncv1alpha1.ReasonVKSNodeVolume, "PVC is now owned by a VirtualMachine or VSphereMachine", nil
	}
	if item.Spec.GuestCluster != "" || item.Spec.GuestClusterID != "" || detectVKSBackedPVC(pvc).isVKS {
		return policysyncv1alpha1.ReasonGuestClusterUnavailable, "VKS-backed PVCs require guest policy sync", nil
	}
	if pvc.Status.Phase != corev1.ClaimBound || pvc.Spec.VolumeName == "" {
		return policysyncv1alpha1.ReasonPVCChanged, "PVC is no longer bound", nil
	}

	// Check live Supervisor objects after the potentially slow CNS query.
	cnsPolicyID, foundInCNS, err := querySingleVolumePolicy(ctx, r.volumeManager, item.Spec.VolumeID)
	if err != nil {
		return "", "", fmt.Errorf("failed to re-check CNS policy for volume %s: %w", item.Spec.VolumeID, err)
	}
	pv, err := r.k8sClient.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return policysyncv1alpha1.ReasonPVCChanged, "bound PV no longer exists", nil
	}
	if err != nil {
		return "", "", fmt.Errorf("failed to re-check PV %q: %w", pvc.Spec.VolumeName, err)
	}
	if !isEligibleBoundVSpherePV(pv) || !isBoundToPV(pvc, pv) ||
		!common.SameVolumeID(pv.Spec.CSI.VolumeHandle, item.Spec.VolumeID) {
		return policysyncv1alpha1.ReasonPVCChanged, "PVC binding no longer matches the scanned vSphere volume", nil
	}
	guestVolumes, err := listGuestVolumeNames(ctx, r.apiReader, pvc.Namespace)
	if err != nil {
		return "", "", err
	}
	if _, found := guestVolumes[pvc.Name]; found {
		return policysyncv1alpha1.ReasonGuestClusterUnavailable, "guest volume metadata references this PVC", nil
	}

	attached, err := isPVCAttachedFresh(ctx, pvc, r.k8sClient, r.apiReader, r.vmOperatorClient)
	if err != nil {
		return "", "", fmt.Errorf("failed to re-check attachment for PVC %s/%s: %w",
			pvc.Namespace, pvc.Name, err)
	}
	if attached {
		return policysyncv1alpha1.ReasonAttached,
			"PVC became attached before policy sync patch", nil
	}

	// Check AlreadyInSync before PVCChanged so an edit to the target VAC counts as AlreadyInSync.
	currentSpecVAC := derefString(pvc.Spec.VolumeAttributesClassName)
	if foundInCNS && strings.EqualFold(cnsPolicyID, item.Spec.ToStoragePolicyID) &&
		currentSpecVAC == item.Spec.TargetVAC {
		return policysyncv1alpha1.ReasonAlreadyInSync,
			fmt.Sprintf("PVC already specifies target VolumeAttributesClass %q", item.Spec.TargetVAC), nil
	}
	if foundInCNS && item.Spec.FromStoragePolicyID != "" &&
		strings.EqualFold(cnsPolicyID, item.Spec.FromStoragePolicyID) &&
		currentSpecVAC == item.Spec.PreviousVAC {
		return policysyncv1alpha1.ReasonAlreadyInSync,
			fmt.Sprintf("CNS volume policy %s now matches the PVC's effective policy", cnsPolicyID), nil
	}

	spcName, hasMigrationPair, err := r.spcTracker.lookupSPCFresh(ctx, pvc)
	if err != nil {
		return "", "", fmt.Errorf("failed to re-check StoragePolicyChange for PVC %s/%s: %w",
			pvc.Namespace, pvc.Name, err)
	}
	if spcName != "" {
		return policysyncv1alpha1.ReasonManagedByStoragePolicyChange,
			fmt.Sprintf(
				"PVC is covered by StoragePolicyChange %s/%s; "+
					"change or delete that SPC to bring the PVC in line with the CNS policy",
				pvc.Namespace, spcName), nil
	}

	if pvc.Status.ModifyVolumeStatus != nil || hasMigrationPair {
		return policysyncv1alpha1.ReasonModifyInProgress,
			"PVC has a storage policy modification in progress", nil
	}

	if currentSpecVAC != item.Spec.PreviousVAC {
		return policysyncv1alpha1.ReasonPVCChanged,
			fmt.Sprintf("PVC spec.volumeAttributesClassName changed from %q to %q after scan",
				item.Spec.PreviousVAC, currentSpecVAC), nil
	}

	if hasUnappliedVAC(pvc) {
		return policysyncv1alpha1.ReasonModifyInProgress, "PVC's requested VolumeAttributesClass has not taken effect", nil
	}

	if !foundInCNS {
		return policysyncv1alpha1.ReasonCNSPolicyChanged,
			fmt.Sprintf("volume %s is no longer found in CNS", item.Spec.VolumeID), nil
	}
	if !strings.EqualFold(cnsPolicyID, item.Spec.ToStoragePolicyID) {
		return policysyncv1alpha1.ReasonCNSPolicyChanged,
			fmt.Sprintf("CNS storage policy changed from %s to %s after scan",
				item.Spec.ToStoragePolicyID, cnsPolicyID), nil
	}

	// A VAC's parameters are immutable, but a VAC can be deleted and recreated under the same name.
	vac := &storagev1.VolumeAttributesClass{}
	err = r.apiReader.Get(ctx, client.ObjectKey{Name: item.Spec.TargetVAC}, vac)
	if apierrors.IsNotFound(err) {
		return policysyncv1alpha1.ReasonTargetVACChanged,
			fmt.Sprintf("target VolumeAttributesClass %q no longer exists", item.Spec.TargetVAC), nil
	}
	if err != nil {
		return "", "", fmt.Errorf("failed to re-check target VolumeAttributesClass %q: %w", item.Spec.TargetVAC, err)
	}
	if vac.DeletionTimestamp != nil || vac.DriverName != common.VSphereCSIDriverName ||
		canonicalPolicyID(crypto.GetStoragePolicyIDFromVAC(vac)) != canonicalPolicyID(item.Spec.ToStoragePolicyID) {
		return policysyncv1alpha1.ReasonTargetVACChanged,
			fmt.Sprintf("target VolumeAttributesClass %q can no longer be used to apply policy %s",
				item.Spec.TargetVAC, item.Spec.ToStoragePolicyID), nil
	}
	if vac.Annotations[common.AnnHostLocalPolicy] == "true" {
		return policysyncv1alpha1.ReasonHostLocalPolicy, hostLocalPolicySkipMessage, nil
	}
	// The host-local annotation can change without changing the name or policy ID
	// of the StorageClass or VAC. Check the source class against the API server too.
	var sourceClass client.Object
	if currentSpecVAC != "" {
		sourceClass = &storagev1.VolumeAttributesClass{ObjectMeta: metav1.ObjectMeta{Name: currentSpecVAC}}
	} else {
		sourceClass = &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: derefString(pvc.Spec.StorageClassName)}}
	}
	if sourceClass.GetName() == "" {
		return policysyncv1alpha1.ReasonUnknownEffectivePolicy, "PVC no longer specifies a source storage class", nil
	}
	err = r.apiReader.Get(ctx, client.ObjectKeyFromObject(sourceClass), sourceClass)
	if apierrors.IsNotFound(err) {
		return policysyncv1alpha1.ReasonUnknownEffectivePolicy,
			fmt.Sprintf("source class %q no longer exists", sourceClass.GetName()), nil
	}
	if err != nil {
		return "", "", fmt.Errorf("failed to re-check source class %q: %w", sourceClass.GetName(), err)
	}
	if sourceClass.GetAnnotations()[common.AnnHostLocalPolicy] == "true" {
		return policysyncv1alpha1.ReasonHostLocalPolicy, hostLocalPolicySkipMessage, nil
	}
	assignedPolicies, err := loadNamespacePolicyAssignments(ctx, r.apiReader, pvc.Namespace)
	if err != nil {
		return "", "", err
	}
	if _, assigned := assignedPolicies[canonicalPolicyID(item.Spec.ToStoragePolicyID)]; !assigned {
		return policysyncv1alpha1.ReasonPolicyNotAssignedToNamespace,
			fmt.Sprintf("storage policy %s no longer has a StoragePolicyQuota in namespace %s",
				item.Spec.ToStoragePolicyID, pvc.Namespace), nil
	}
	return "", "", nil
}

// querySingleVolumePolicy queries CNS for one volume's current StoragePolicyId.
// Uses QueryVolumeUtil, which falls back from QueryVolumeAsync to QueryVolume when async query
// is unsupported (in which case QueryVolume returns full volume fields including StoragePolicyId).
func querySingleVolumePolicy(
	ctx context.Context,
	volMgr volumes.Manager,
	volumeID string,
) (policyID string, found bool, err error) {
	if volMgr == nil {
		return "", false, fmt.Errorf("volume manager is not initialized")
	}
	filter := cnstypes.CnsQueryFilter{
		VolumeIds: []cnstypes.CnsVolumeId{{Id: volumeID}},
	}
	qr, err := utils.QueryVolumeUtil(ctx, volMgr, filter, singleVolumePolicySelection)
	if err != nil {
		return "", false, err
	}
	if qr == nil {
		return "", false, nil
	}
	for i := range qr.Volumes {
		if common.SameVolumeID(qr.Volumes[i].VolumeId.Id, volumeID) {
			return qr.Volumes[i].StoragePolicyId, true, nil
		}
	}
	return "", false, nil
}

func (r *Reconciler) patchPVCVAC(
	ctx context.Context,
	pvc *corev1.PersistentVolumeClaim,
	targetVAC string,
) error {
	patchBody := map[string]interface{}{
		"metadata": map[string]interface{}{
			"resourceVersion": pvc.ResourceVersion,
			"uid":             pvc.UID,
		},
		"spec": map[string]interface{}{
			"volumeAttributesClassName": targetVAC,
		},
	}
	patchBytes, err := json.Marshal(patchBody)
	if err != nil {
		return fmt.Errorf("failed to marshal PVC patch: %w", err)
	}

	return r.patchPVC(ctx, pvc, patchBytes)
}

func patchPVCOnce(ctx context.Context, api restclient.Interface,
	pvc *corev1.PersistentVolumeClaim, patch []byte,
) error {
	// A 409 authorizes a fresh attempt only when no prior write could have
	// committed. Disable client-go's automatic retries on Retry-After responses.
	return api.Patch(apitypes.MergePatchType).Namespace(pvc.Namespace).Resource("persistentvolumeclaims").
		Name(pvc.Name).MaxRetries(0).Body(patch).Do(ctx).Error()
}

// isNonRetryableClientError reports definite client rejections. Conflicts trigger
// a fresh recheck, and timeouts and throttling may be transient.
func isNonRetryableClientError(err error) bool {
	if err == nil {
		return false
	}
	if apierrors.IsConflict(err) || apierrors.IsTooManyRequests(err) {
		return false
	}
	if apierrors.IsForbidden(err) || apierrors.IsInvalid(err) || apierrors.IsBadRequest(err) ||
		apierrors.IsNotFound(err) || apierrors.IsUnauthorized(err) || apierrors.IsMethodNotSupported(err) {
		return true
	}
	var statusErr apierrors.APIStatus
	if errors.As(err, &statusErr) {
		code := statusErr.Status().Code
		return code >= 400 && code < 500 && code != http.StatusRequestTimeout
	}
	return false
}

// classifyPatchError maps a non-conflict PVC patch error to the item Failed reason:
// storage quota 403 -> QuotaExceeded; any other 4xx admission/client rejection -> WebhookDenied;
// everything else -> PatchFailed.
func classifyPatchError(err error) string {
	if common.IsStorageQuotaWebhookDenial(err) {
		return policysyncv1alpha1.ReasonQuotaExceeded
	}
	if isNonRetryableClientError(err) {
		return policysyncv1alpha1.ReasonWebhookDenied
	}
	return policysyncv1alpha1.ReasonPatchFailed
}
