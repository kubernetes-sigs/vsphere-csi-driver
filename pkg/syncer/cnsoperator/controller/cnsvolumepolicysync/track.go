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
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	policysyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

const (
	defaultModifyWaitMinutes = int32(30)

	pvcConditionModifyingVolume   = corev1.PersistentVolumeClaimConditionType("ModifyingVolume")
	pvcConditionModifyVolumeError = corev1.PersistentVolumeClaimConditionType("ModifyVolumeError")
)

func effectiveModifyWaitDuration(syncCR *policysyncv1alpha1.CnsVolumePolicySync) time.Duration {
	mins := syncCR.Spec.ModifyWaitMinutes
	if mins <= 0 {
		mins = defaultModifyWaitMinutes
	}
	return time.Duration(mins) * time.Minute
}

func nativeModifyDeadline(syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	item *policysyncv1alpha1.CnsVolumePolicySyncItem,
) time.Time {
	start := item.Status.LastTransitionTime
	if item.Status.ModifyRequestedTime != nil && !item.Status.ModifyRequestedTime.IsZero() {
		start = *item.Status.ModifyRequestedTime
	}
	return start.Add(effectiveModifyWaitDuration(syncCR))
}

// trackInProgressItems checks every InProgress item in items against its Supervisor PVC,
// transitioning completed/failed/overtaken/timed-out items and returning the shortest remaining
// deadline across still-waiting items.
func (r *Reconciler) trackInProgressItems(
	ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	items []policysyncv1alpha1.CnsVolumePolicySyncItem,
) (nextRequeue time.Duration, err error) {
	for i := range items {
		item := &items[i]
		if item.Status.State != policysyncv1alpha1.VolumeSyncStateInProgress {
			continue
		}
		wait, trackErr := r.trackInProgressItem(ctx, syncCR, item)
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		if errors.Is(trackErr, errSweepStopped) || errors.Is(trackErr, errItemChanged) {
			return 0, trackErr
		}
		err = errors.Join(err, trackErr)
		if wait > 0 && (nextRequeue == 0 || wait < nextRequeue) {
			nextRequeue = wait
		}
	}
	return nextRequeue, err
}

func (r *Reconciler) trackInProgressItem(
	ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	item *policysyncv1alpha1.CnsVolumePolicySyncItem,
) (requeueAfter time.Duration, err error) {
	deadline := nativeModifyDeadline(syncCR, item)
	// The item update and PVC patch reach their informers independently. Read the live
	// PVC before deciding whether the patch landed or the item can release its slot.
	pvc, err := r.k8sClient.CoreV1().PersistentVolumeClaims(item.Namespace).Get(
		ctx, item.Spec.PVCName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return 0, r.transitionItem(ctx, syncCR, item, nil,
			policysyncv1alpha1.VolumeSyncStateUnresolved,
			policysyncv1alpha1.ReasonPVCDeleted,
			"PVC was deleted while policy sync modification was in progress", nil)
	}
	if err != nil {
		msg := fmt.Sprintf("failed to get PVC %s/%s for tracking: %v", item.Namespace, item.Spec.PVCName, err)
		if !r.now().Before(deadline) && ctx.Err() == nil {
			return 0, r.transitionItem(ctx, syncCR, item, nil, policysyncv1alpha1.VolumeSyncStateUnresolved,
				policysyncv1alpha1.ReasonStillWaiting, msg, nil)
		}
		return 0, fmt.Errorf("failed to get PVC %s/%s for tracking: %w", item.Namespace, item.Spec.PVCName, err)
	}
	if string(pvc.UID) != item.Spec.PVCUID {
		return 0, r.transitionItem(ctx, syncCR, item, nil,
			policysyncv1alpha1.VolumeSyncStateUnresolved,
			policysyncv1alpha1.ReasonPVCReplaced,
			fmt.Sprintf("PVC was deleted and recreated (UID %s -> %s) while policy sync modification was in progress",
				item.Spec.PVCUID, pvc.UID), nil)
	}

	if pvc.DeletionTimestamp != nil {
		return 0, r.transitionItem(ctx, syncCR, item, pvc, policysyncv1alpha1.VolumeSyncStateUnresolved,
			policysyncv1alpha1.ReasonPVCDeleted, "PVC is being deleted while policy sync modification was in progress", nil)
	}

	specVAC := derefString(pvc.Spec.VolumeAttributesClassName)
	native := item.Spec.GuestCluster == "" && item.Spec.GuestClusterID == ""
	patch := nativePatchFor(item)
	canRefresh := native && canRefreshNativePatch(patch)
	if specVAC != item.Spec.TargetVAC &&
		(specVAC != item.Spec.PreviousVAC || (native && !canRefresh && !canReplayNativePatch(item, pvc))) {
		return 0, r.markItemOvertaken(ctx, syncCR, item, pvc)
	}

	// Succeeded: current VAC matches target VAC and ModifyVolumeStatus is cleared.
	if specVAC == item.Spec.TargetVAC && pvc.Status.CurrentVolumeAttributesClassName != nil &&
		*pvc.Status.CurrentVolumeAttributesClassName == item.Spec.TargetVAC &&
		pvc.Status.ModifyVolumeStatus == nil {
		return 0, r.transitionItem(ctx, syncCR, item, pvc,
			policysyncv1alpha1.VolumeSyncStateSucceeded, "", "", nil)
	}

	// Failed/Infeasible: csi-resizer reported this target infeasible.
	if specVAC == item.Spec.TargetVAC && pvc.Status.ModifyVolumeStatus != nil &&
		pvc.Status.ModifyVolumeStatus.TargetVolumeAttributesClassName == item.Spec.TargetVAC &&
		pvc.Status.ModifyVolumeStatus.Status == corev1.PersistentVolumeClaimModifyVolumeInfeasible {
		msg := extractModifyVolumeErrorMessage(pvc)
		if msg == "" {
			msg = fmt.Sprintf("PVC modification to VolumeAttributesClass %q became Infeasible", item.Spec.TargetVAC)
		}
		return 0, r.transitionItem(ctx, syncCR, item, pvc,
			policysyncv1alpha1.VolumeSyncStateFailed,
			policysyncv1alpha1.ReasonInfeasible,
			msg, nil)
	}

	now := r.now()
	if !now.Before(deadline) {
		if specVAC != item.Spec.TargetVAC && canRefresh && patch.ThrottleAttempts > 0 {
			return 0, r.transitionItem(ctx, syncCR, item, pvc,
				policysyncv1alpha1.VolumeSyncStateFailed, policysyncv1alpha1.ReasonPatchFailed,
				fmt.Sprintf("PVC patch was throttled %d time(s) before the modification deadline", patch.ThrottleAttempts), nil)
		}
		msg := r.buildStillWaitingMessage(ctx, pvc, item, effectiveModifyWaitDuration(syncCR))
		return 0, r.transitionItem(ctx, syncCR, item, pvc,
			policysyncv1alpha1.VolumeSyncStateUnresolved,
			policysyncv1alpha1.ReasonStillWaiting,
			msg, nil)
	}

	if native && specVAC != item.Spec.TargetVAC {
		if patch.NotBefore != nil && patch.NotBefore.After(now) {
			return min(patch.NotBefore.Sub(now), deadline.Sub(now)), nil
		}
		// A previously unconfirmed start that now appears InProgress can be
		// tracked immediately. Only a blocked replay delays this recheck.
		retry := r.itemRecheckRetries[syncCR.UID][item.Name]
		if retry.state == item.Status.State && retry.next.After(now) {
			return min(retry.next.Sub(now), deadline.Sub(now)), nil
		}
		if err := r.executeItemModify(ctx, syncCR, item, true); err != nil {
			return 0, err
		}
		if !item.Status.State.HoldsSlot() {
			return 0, nil
		}
		now = r.now()
		delay := max(patchRetryDelay(item, now), r.itemRecheckRetries[syncCR.UID][item.Name].next.Sub(now))
		return min(delay, max(time.Second, deadline.Sub(now))), nil
	}

	remaining := deadline.Sub(now)
	if remaining < time.Second {
		remaining = time.Second
	}
	return remaining, nil
}

func canReplayNativePatch(item *policysyncv1alpha1.CnsVolumePolicySyncItem, pvc *corev1.PersistentVolumeClaim) bool {
	version := nativePatchFor(item).ResourceVersion
	return version != "" && pvc.ResourceVersion == version &&
		derefString(pvc.Spec.VolumeAttributesClassName) == item.Spec.PreviousVAC
}

func (r *Reconciler) markItemOvertaken(ctx context.Context, syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	item *policysyncv1alpha1.CnsVolumePolicySyncItem, pvc *corev1.PersistentVolumeClaim,
) error {
	msg := fmt.Sprintf("PVC spec.volumeAttributesClassName was changed to %q while waiting for %q",
		derefString(pvc.Spec.VolumeAttributesClassName), item.Spec.TargetVAC)
	if derefString(pvc.Spec.VolumeAttributesClassName) == item.Spec.PreviousVAC {
		msg = fmt.Sprintf("PVC no longer has the recorded patch resource version while requesting %q",
			item.Spec.PreviousVAC)
	}
	if spcName, _, _ := r.spcTracker.lookupSPC(ctx, pvc); spcName != "" {
		msg = fmt.Sprintf("%s (covered by StoragePolicyChange %s/%s)", msg, pvc.Namespace, spcName)
	}
	return r.transitionItem(ctx, syncCR, item, pvc, policysyncv1alpha1.VolumeSyncStateUnresolved,
		policysyncv1alpha1.ReasonOvertaken, msg, nil)
}

func extractModifyVolumeErrorMessage(pvc *corev1.PersistentVolumeClaim) string {
	if pvc == nil {
		return ""
	}
	for _, cond := range pvc.Status.Conditions {
		if cond.Type == pvcConditionModifyVolumeError && cond.Message != "" {
			return cond.Message
		}
	}
	return ""
}

func (r *Reconciler) buildStillWaitingMessage(
	ctx context.Context,
	pvc *corev1.PersistentVolumeClaim,
	item *policysyncv1alpha1.CnsVolumePolicySyncItem,
	waitDur time.Duration,
) string {
	parts := []string{
		fmt.Sprintf("VAC change to %s not finished after %s", item.Spec.TargetVAC, waitDur),
	}
	if derefString(pvc.Spec.VolumeAttributesClassName) != item.Spec.TargetVAC && item.Status.Message != "" {
		parts = append(parts, item.Status.Message)
	}
	if pvc.Status.ModifyVolumeStatus != nil {
		parts = append(parts, fmt.Sprintf("modifyVolumeStatus=%s (target=%s)",
			pvc.Status.ModifyVolumeStatus.Status,
			pvc.Status.ModifyVolumeStatus.TargetVolumeAttributesClassName))
	}
	for _, cond := range pvc.Status.Conditions {
		if (cond.Type == pvcConditionModifyingVolume || cond.Type == pvcConditionModifyVolumeError) &&
			cond.Message != "" {
			parts = append(parts, fmt.Sprintf("%s: %s", cond.Type, cond.Message))
		}
	}
	if kind := pvc.Annotations[common.AnnMigrationCRKind]; kind != "" {
		if crName := pvc.Annotations[common.AnnMigrationCRName]; crName != "" {
			if detail := r.spcTracker.getMigrationWaitingDetail(ctx, pvc.Namespace, kind, crName); detail != "" {
				parts = append(parts, detail)
			}
		}
	}
	parts = append(parts, "the change may still finish")
	return strings.Join(parts, "; ")
}
