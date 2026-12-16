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
	"sort"
	"strings"
	"time"

	cnstypes "github.com/vmware/govmomi/cns/types"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apitypes "k8s.io/apimachinery/pkg/types"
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
	maxPatchTransientRetries          = 3
	defaultPatchRetryBackoff          = 500 * time.Millisecond
)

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

// startPlannedItems starts Planned items up to the remaining concurrency slots in the sweep's
// shared window, counting both active items from the cache and recently started items that may not
// have appeared in the cache yet.
func (r *Reconciler) startPlannedItems(
	ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	items []policysyncv1alpha1.CnsVolumePolicySyncItem,
) error {
	maxConcurrent := effectiveMaxConcurrentModifications(syncCR)
	activeKeys := make(map[string]struct{})
	var planned []*policysyncv1alpha1.CnsVolumePolicySyncItem

	for i := range items {
		item := &items[i]
		key := item.Namespace + "/" + item.Name
		if item.Status.State.HoldsSlot() {
			activeKeys[key] = struct{}{}
		}
		if item.Status.State == policysyncv1alpha1.VolumeSyncStatePlanned {
			planned = append(planned, item)
		}
	}

	// Include started-but-not-yet-observed-in-cache items so a fast re-reconcile never exceeds
	// maxConcurrentModifications due to informer cache lag.
	r.mu.Lock()
	for key := range r.inFlightStarts[syncCR.UID] {
		activeKeys[key] = struct{}{}
	}
	r.mu.Unlock()

	available := maxConcurrent - len(activeKeys)
	if available <= 0 || len(planned) == 0 {
		return nil
	}

	sort.Slice(planned, func(i, j int) bool {
		if planned[i].Namespace != planned[j].Namespace {
			return planned[i].Namespace < planned[j].Namespace
		}
		return planned[i].Name < planned[j].Name
	})

	started := 0
	for _, item := range planned {
		if started >= available {
			break
		}
		key := item.Namespace + "/" + item.Name
		if _, alreadyStarting := activeKeys[key]; alreadyStarting {
			continue
		}
		consumedSlot, err := r.executeItemModify(ctx, syncCR, item, false)
		if err != nil {
			return err
		}
		if consumedSlot {
			activeKeys[key] = struct{}{}
			started++
		}
	}
	return nil
}

// executeItemModify runs the re-check and PVC patch for a single item. When resuming is false,
// the item starts in Planned and is moved to InProgress before patching (crash-safe order of
// writes). When resuming is true, the item is already InProgress (crash between item write and
// PVC patch) and is patched directly if the re-check still passes.
//
// Returns consumedSlot=true when the item ends in InProgress (holding a concurrency slot).
func (r *Reconciler) executeItemModify(
	ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	item *policysyncv1alpha1.CnsVolumePolicySyncItem,
	resuming bool,
) (consumedSlot bool, err error) {
	log := logger.GetLogger(ctx).With(
		"sync", syncCR.Name,
		"item", item.Namespace+"/"+item.Name,
		"pvc", item.Namespace+"/"+item.Spec.PVCName,
	)

	conflicts := 0
	for {
		pvc, getErr := r.k8sClient.CoreV1().PersistentVolumeClaims(item.Namespace).Get(
			ctx, item.Spec.PVCName, metav1.GetOptions{})
		if apierrors.IsNotFound(getErr) {
			if resuming {
				return false, r.transitionItem(ctx, syncCR, item, nil,
					policysyncv1alpha1.VolumeSyncStateUnresolved,
					policysyncv1alpha1.ReasonPVCDeleted,
					"PVC was deleted before policy sync patch completed", nil)
			}
			return false, r.transitionItem(ctx, syncCR, item, nil,
				policysyncv1alpha1.VolumeSyncStateSkipped,
				policysyncv1alpha1.ReasonPVCDeleted,
				"PVC was deleted before policy sync patch", nil)
		}
		if getErr != nil {
			return false, fmt.Errorf("failed to get PVC %s/%s: %w", item.Namespace, item.Spec.PVCName, getErr)
		}

		if string(pvc.UID) != item.Spec.PVCUID {
			if resuming {
				return false, r.transitionItem(ctx, syncCR, item, nil,
					policysyncv1alpha1.VolumeSyncStateUnresolved,
					policysyncv1alpha1.ReasonPVCReplaced,
					fmt.Sprintf("PVC UID changed from %s to %s before policy sync patch completed",
						item.Spec.PVCUID, pvc.UID), nil)
			}
			return false, r.transitionItem(ctx, syncCR, item, nil,
				policysyncv1alpha1.VolumeSyncStateSkipped,
				policysyncv1alpha1.ReasonPVCReplaced,
				fmt.Sprintf("PVC was deleted and recreated (UID %s -> %s)", item.Spec.PVCUID, pvc.UID), nil)
		}

		if pvc.DeletionTimestamp != nil {
			if resuming {
				return false, r.transitionItem(ctx, syncCR, item, pvc,
					policysyncv1alpha1.VolumeSyncStateUnresolved,
					policysyncv1alpha1.ReasonPVCDeleted,
					"PVC is being deleted before policy sync patch completed", nil)
			}
			return false, r.transitionItem(ctx, syncCR, item, pvc,
				policysyncv1alpha1.VolumeSyncStateSkipped,
				policysyncv1alpha1.ReasonPVCDeleted,
				"PVC is being deleted", nil)
		}

		// A retried patch may conflict after the API server committed the previous attempt.
		if item.Status.State == policysyncv1alpha1.VolumeSyncStateInProgress &&
			pvc.Annotations[common.AnnVolumePolicySyncUID] == string(syncCR.UID) &&
			derefString(pvc.Spec.VolumeAttributesClassName) == item.Spec.TargetVAC {
			return true, nil
		}

		skipReason, skipMsg, recheckErr := r.recheckBeforePatch(ctx, item, pvc)
		if recheckErr != nil {
			return false, recheckErr
		}
		if skipReason != "" {
			if err := r.transitionItem(ctx, syncCR, item, pvc,
				policysyncv1alpha1.VolumeSyncStateSkipped, skipReason, skipMsg, nil); err != nil {
				return false, err
			}
			r.unmarkInFlightStart(syncCR.UID, item)
			return false, nil
		}

		// Order of writes: mark InProgress BEFORE patching the PVC so a crash between the two
		// writes leaves an InProgress item that resumes cleanly on restart.
		if item.Status.State != policysyncv1alpha1.VolumeSyncStateInProgress {
			now := metav1.NewTime(r.now())
			if err := r.transitionItem(ctx, syncCR, item, pvc,
				policysyncv1alpha1.VolumeSyncStateInProgress, "", "",
				func(it *policysyncv1alpha1.CnsVolumePolicySyncItem) {
					it.Status.ModifyRequestedTime = &now
				}); err != nil {
				return false, err
			}
			r.markInFlightStart(syncCR.UID, item)
		}

		patchErr := r.patchPVCVACWithRetry(ctx, syncCR, pvc, item.Spec.TargetVAC)
		if patchErr == nil {
			log.Infof("Patched PVC %s/%s to VolumeAttributesClass %q",
				pvc.Namespace, pvc.Name, item.Spec.TargetVAC)
			return true, nil
		}

		if apierrors.IsConflict(patchErr) {
			conflicts++
			log.Infof("PVC %s/%s patch conflict (%d/%d); re-running re-check",
				pvc.Namespace, pvc.Name, conflicts, maxPatchConflictRetries)
			if conflicts >= maxPatchConflictRetries {
				r.unmarkInFlightStart(syncCR.UID, item)
				return false, r.transitionItem(ctx, syncCR, item, pvc,
					policysyncv1alpha1.VolumeSyncStateFailed,
					policysyncv1alpha1.ReasonPatchFailed,
					fmt.Sprintf("PVC patch conflicted %d times in a row: %v", conflicts, patchErr), nil)
			}
			continue
		}

		r.unmarkInFlightStart(syncCR.UID, item)
		failReason := classifyPatchError(patchErr)
		if failReason == policysyncv1alpha1.ReasonQuotaExceeded {
			r.recordQuotaExceededEvent(syncCR, item.Namespace, item.Spec.ToStoragePolicyID, item.Spec.TargetVAC)
		}
		return false, r.transitionItem(ctx, syncCR, item, pvc,
			policysyncv1alpha1.VolumeSyncStateFailed,
			failReason,
			patchErr.Error(), nil)
	}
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
	if detectVKSBackedPVC(pvc).isVKS {
		return policysyncv1alpha1.ReasonGuestClusterUnavailable, "VKS-backed PVCs require hint-based policy sync", nil
	}

	// 1. Fresh attachment check.
	attached, err := isPVCAttachedFresh(ctx, pvc, r.k8sClient, r.apiReader, r.vmOperatorClient)
	if err != nil {
		return "", "", fmt.Errorf("failed to re-check attachment for PVC %s/%s: %w",
			pvc.Namespace, pvc.Name, err)
	}
	if attached {
		return policysyncv1alpha1.ReasonAttached,
			"PVC became attached before policy sync patch", nil
	}

	// 2. Query CNS fresh for this single volume ID.
	cnsPolicyID, foundInCNS, err := querySingleVolumePolicy(ctx, r.volumeManager, item.Spec.VolumeID)
	if err != nil {
		return "", "", fmt.Errorf("failed to re-check CNS policy for volume %s: %w", item.Spec.VolumeID, err)
	}

	// 3. AlreadyInSync (checked BEFORE PVCChanged so an edit to targetVAC counts as AlreadyInSync).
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

	// 4. StoragePolicyChange coverage.
	spcName, hasMigrationPair, err := r.spcTracker.lookupSPC(ctx, pvc)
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

	// 5. Modify in progress.
	if pvc.Status.ModifyVolumeStatus != nil || hasMigrationPair {
		return policysyncv1alpha1.ReasonModifyInProgress,
			"PVC has a storage policy modification in progress", nil
	}

	// 6. PVC VAC changed after scan (not to targetVAC, which was handled in step 3).
	if currentSpecVAC != item.Spec.PreviousVAC {
		return policysyncv1alpha1.ReasonPVCChanged,
			fmt.Sprintf("PVC spec.volumeAttributesClassName changed from %q to %q after scan",
				item.Spec.PreviousVAC, currentSpecVAC), nil
	}

	if hasUnappliedVAC(pvc) {
		return policysyncv1alpha1.ReasonModifyInProgress, "PVC's requested VolumeAttributesClass has not taken effect", nil
	}

	// 7. CNS policy changed again (or volume disappeared from CNS).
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

func (r *Reconciler) patchPVCVACWithRetry(
	ctx context.Context,
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	pvc *corev1.PersistentVolumeClaim,
	targetVAC string,
) error {
	patchBody := map[string]interface{}{
		"metadata": map[string]interface{}{
			"resourceVersion": pvc.ResourceVersion,
			"annotations": map[string]interface{}{
				common.AnnVolumePolicySync:    syncCR.Name,
				common.AnnVolumePolicySyncUID: string(syncCR.UID),
			},
		},
		"spec": map[string]interface{}{
			"volumeAttributesClassName": targetVAC,
		},
	}
	patchBytes, err := json.Marshal(patchBody)
	if err != nil {
		return fmt.Errorf("failed to marshal PVC patch: %w", err)
	}

	backoff := r.patchRetryBackoff
	if backoff <= 0 {
		backoff = defaultPatchRetryBackoff
	}

	var lastErr error
	for attempt := 0; attempt < maxPatchTransientRetries; attempt++ {
		_, err = r.k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Patch(
			ctx, pvc.Name, apitypes.MergePatchType, patchBytes, metav1.PatchOptions{})
		if err == nil {
			return nil
		}
		lastErr = err
		// Conflict and 4xx client/admission rejections are never retried blindly here.
		if apierrors.IsConflict(err) || isNonRetryableClientError(err) {
			return err
		}
		if attempt < maxPatchTransientRetries-1 {
			timer := time.NewTimer(backoff * time.Duration(1<<attempt))
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return lastErr
}

// isNonRetryableClientError returns true for 4xx API errors (such as 403/422 admission webhook
// denials) other than 409 Conflict (handled by re-check) and 429 TooManyRequests (transient).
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
		return code >= 400 && code < 500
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
