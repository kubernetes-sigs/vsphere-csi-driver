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
		if trackErr != nil {
			return 0, trackErr
		}
		if wait > 0 && (nextRequeue == 0 || wait < nextRequeue) {
			nextRequeue = wait
		}
	}
	return nextRequeue, nil
}

func (r *Reconciler) trackInProgressItem(
	ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	item *policysyncv1alpha1.CnsVolumePolicySyncItem,
) (requeueAfter time.Duration, err error) {
	pvc, found, err := r.getPVCForTracking(ctx, item.Namespace, item.Spec.PVCName)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, r.transitionItem(ctx, syncCR, item, nil,
			policysyncv1alpha1.VolumeSyncStateUnresolved,
			policysyncv1alpha1.ReasonPVCDeleted,
			"PVC was deleted while policy sync modification was in progress", nil)
	}
	if string(pvc.UID) != item.Spec.PVCUID {
		return 0, r.transitionItem(ctx, syncCR, item, nil,
			policysyncv1alpha1.VolumeSyncStateUnresolved,
			policysyncv1alpha1.ReasonPVCReplaced,
			fmt.Sprintf("PVC was deleted and recreated (UID %s -> %s) while policy sync modification was in progress",
				item.Spec.PVCUID, pvc.UID), nil)
	}

	// 1. Succeeded: current VAC matches target VAC and ModifyVolumeStatus is cleared.
	if pvc.Status.CurrentVolumeAttributesClassName != nil &&
		*pvc.Status.CurrentVolumeAttributesClassName == item.Spec.TargetVAC &&
		pvc.Status.ModifyVolumeStatus == nil {
		return 0, r.transitionItem(ctx, syncCR, item, pvc,
			policysyncv1alpha1.VolumeSyncStateSucceeded, "", "", nil)
	}

	// 2. Failed/Infeasible: csi-resizer reported the modification infeasible.
	if pvc.Status.ModifyVolumeStatus != nil &&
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

	// 3. Overtaken (A1): spec VAC is neither targetVAC nor previousVAC, OR (for a Supervisor PVC
	// whose patch already landed, evidenced by AnnVolumePolicySync == syncCR.Name) spec VAC was
	// changed away from targetVAC (including a manual revert back to previousVAC).
	// For VKS-backed items (Spec.GuestCluster != ""), or a crash-resumed Supervisor item whose
	// patch never landed yet, specVAC == previousVAC is allowed and not treated as Overtaken.
	specVAC := derefString(pvc.Spec.VolumeAttributesClassName)
	patchAlreadyLanded := item.Spec.GuestCluster == "" && pvc.Annotations[common.AnnVolumePolicySync] == syncCR.Name
	overtaken := (specVAC != item.Spec.TargetVAC && specVAC != item.Spec.PreviousVAC) ||
		(patchAlreadyLanded && specVAC != item.Spec.TargetVAC)
	if overtaken {
		spcName, _, _ := r.spcTracker.lookupSPC(ctx, pvc)
		msg := fmt.Sprintf("PVC spec.volumeAttributesClassName was changed to %q while waiting for %q",
			specVAC, item.Spec.TargetVAC)
		if spcName != "" {
			msg = fmt.Sprintf("%s (covered by StoragePolicyChange %s/%s)", msg, pvc.Namespace, spcName)
		}
		return 0, r.transitionItem(ctx, syncCR, item, pvc,
			policysyncv1alpha1.VolumeSyncStateUnresolved,
			policysyncv1alpha1.ReasonOvertaken,
			msg, nil)
	}

	// 4. Bounded wait check (computed from modifyRequestedTime, falling back to lastTransitionTime).
	waitDur := effectiveModifyWaitDuration(syncCR)
	startTime := item.Status.LastTransitionTime.Time
	if item.Status.ModifyRequestedTime != nil && !item.Status.ModifyRequestedTime.IsZero() {
		startTime = item.Status.ModifyRequestedTime.Time
	}
	deadline := startTime.Add(waitDur)
	now := r.now()
	if !now.Before(deadline) {
		msg := r.buildStillWaitingMessage(ctx, pvc, item, waitDur)
		return 0, r.transitionItem(ctx, syncCR, item, pvc,
			policysyncv1alpha1.VolumeSyncStateUnresolved,
			policysyncv1alpha1.ReasonStillWaiting,
			msg, nil)
	}

	// 5. Crash recovery: item was written InProgress before the PVC patch landed.
	// specVAC == previousVAC and our sweep annotation is not on the PVC yet -> resume patching.
	if specVAC == item.Spec.PreviousVAC && pvc.Annotations[common.AnnVolumePolicySync] != syncCR.Name {
		consumedSlot, err := r.executeItemModify(ctx, syncCR, item, true)
		if err != nil {
			return 0, err
		}
		if !consumedSlot {
			return 0, nil
		}
	}

	remaining := deadline.Sub(now)
	if remaining < time.Second {
		remaining = time.Second
	}
	return remaining, nil
}

// getPVCForTracking reads the PVC from the informer cache when available, confirming NotFound
// against the API server so a transient informer lag never misreports a live PVC as deleted.
func (r *Reconciler) getPVCForTracking(ctx context.Context, namespace, name string) (
	*corev1.PersistentVolumeClaim, bool, error,
) {
	if r.pvcLister != nil {
		pvc, err := r.pvcLister.PersistentVolumeClaims(namespace).Get(name)
		if err == nil {
			return pvc, true, nil
		}
		if !apierrors.IsNotFound(err) {
			return nil, false, fmt.Errorf("failed to get PVC %s/%s from cache: %w", namespace, name, err)
		}
	}
	if r.k8sClient == nil {
		return nil, false, nil
	}
	pvc, err := r.k8sClient.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("failed to get PVC %s/%s: %w", namespace, name, err)
	}
	return pvc, true, nil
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
