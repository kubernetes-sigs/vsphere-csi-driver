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

package syncer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	policysync "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

var errGuestPolicySyncBinding = errors.New("unusable guest volume binding")

func (w *guestPolicySyncWatcher) reconcile(ctx context.Context, name string) error {
	request, err := w.readRequest(ctx, name)
	if err != nil || request == nil {
		return err
	}
	previous, malformed := request.result()
	if malformed || (previous != nil && previous.State == policysync.PolicySyncResultFailed) {
		return nil
	}
	if request.hintError != nil {
		return w.reportFailure(ctx, request, nil, policysync.ReasonInvalidSupervisorHint, request.hintError.Error())
	}
	if !request.hasExpectedVAC() {
		return w.reportFailure(ctx, request, nil, policysync.ReasonStaleSupervisorHint,
			"Supervisor PVC is no longer bound at the previous or target VAC")
	}

	pv, pvc, err := w.readGuestBinding(ctx, name)
	if errors.Is(err, errGuestPolicySyncBinding) {
		return w.reportFailure(ctx, request, nil, policysync.ReasonStaleSupervisorHint, err.Error())
	}
	if err != nil {
		return err
	}
	intent, err := request.guestIntent(pv, pvc)
	if err != nil {
		return w.reportFailure(ctx, request, nil, policysync.ReasonStaleSupervisorHint, err.Error())
	}
	if previous != nil && !guestResultMatchesClaim(previous, pvc) {
		return w.reportFailure(ctx, request, pvc, policysync.ReasonStaleSupervisorHint,
			"guest claim changed after pvCSI reported Applied")
	}
	processed := previous != nil || pvc.Annotations[common.AnnVolumePolicySyncUID] == request.hint.SweepUID
	if !processed && request.item.Status.State == policysync.VolumeSyncStateAwaitingGuest {
		optedOut, err := w.guestOptedOut(ctx, pvc)
		if err != nil {
			return err
		}
		if optedOut {
			return w.reportFailure(ctx, request, pvc, policysync.ReasonGuestOptedOut,
				"policy sync is disabled on the guest PVC or its namespace")
		}
	}

	currentVAC := ptr.Deref(pvc.Spec.VolumeAttributesClassName, "")
	currentClass, err := w.getGuestVAC(ctx, currentVAC)
	if err != nil {
		return err
	}
	currentMapping := common.GuestSupervisorVAC(currentClass)
	atTarget := currentMapping == request.hint.TargetVAC
	target := currentClass
	if !atTarget {
		if processed || request.item.Status.State == policysync.VolumeSyncStateInProgress {
			return w.reportFailure(ctx, request, pvc, policysync.ReasonStaleSupervisorHint,
				"guest PVC no longer requests a VAC that maps to the target")
		}
		// Even a metadata-only edit could hide a successful patch followed by a
		// tenant revert. Never refresh the original guest patch precondition.
		if intent != nil && (intent.GuestPVCResourceVersion != pvc.ResourceVersion ||
			intent.PreviousVAC != currentVAC || intent.PreviousVAC == intent.TargetVAC) {
			return w.reportFailure(ctx, request, pvc, policysync.ReasonStaleSupervisorHint,
				"guest PVC changed after pvCSI recorded its intent")
		}
		if pvc.Status.ModifyVolumeStatus != nil || crypto.IsVACChangePending(pvc) ||
			(currentVAC != "" && (currentMapping == "" || currentMapping != request.hint.PreviousVAC)) {
			return w.reportFailure(ctx, request, pvc, policysync.ReasonModifyInProgress,
				"guest PVC has a pending VAC change or requests an unrelated VAC")
		}
		if request.hasConflictingModification() {
			return w.reportFailure(ctx, request, pvc, policysync.ReasonModifyInProgress,
				"Supervisor PVC has a conflicting modification or migration")
		}

		selection, err := w.vacLists.read(ctx, request.hint.TargetVAC, w.listGuestVACs)
		if err != nil {
			return err
		}
		if selection.reason != "" {
			reason := selection.reason
			if intent != nil {
				reason = policysync.ReasonStaleSupervisorHint
			}
			return w.reportFailure(ctx, request, pvc, reason,
				fmt.Sprintf("cannot select a guest VAC mapping to Supervisor VAC %q", request.hint.TargetVAC))
		}
		target = selection.vac
	}

	if intent != nil && (intent.TargetVAC != target.Name || intent.TargetVACUID != string(target.UID)) {
		return w.reportFailure(ctx, request, pvc, policysync.ReasonStaleSupervisorHint,
			"guest VAC no longer matches the policy sync intent")
	}
	// Record intent even if the target is already requested. A lost result
	// followed by a tenant revert must never turn into a new guest patch.
	if intent == nil && previous == nil && request.item.Status.State == policysync.VolumeSyncStateAwaitingGuest {
		if err := w.recordGuestIntent(ctx, request, pv, pvc, target); err != nil {
			return err
		}
	}
	if !atTarget {
		return w.patchGuestVAC(ctx, request, pv, pvc, target)
	}
	if previous == nil {
		pvc, err = w.recheckGuestBinding(ctx, request, pv, pvc)
		if err != nil || pvc == nil {
			return err
		}
		// The guest already requested the target, but the first resizer RPC
		// may still arrive after the Supervisor has cleaned up the hint.
		if request.item.Status.State == policysync.VolumeSyncStateAwaitingGuest && crypto.IsVACChangePending(pvc) {
			if pinned, err := w.pinGuestModification(ctx, request, pv, pvc, target); err != nil || !pinned {
				return err
			}
		}
	}
	return w.reportGuestVAC(ctx, request, pvc, target)
}

func (r *guestPolicySyncRequest) hasExpectedVAC() bool {
	vac := ptr.Deref(r.pvc.Spec.VolumeAttributesClassName, "")
	return r.pvc.Status.Phase == corev1.ClaimBound && r.pvc.Spec.VolumeName != "" &&
		(vac == r.hint.PreviousVAC || vac == r.hint.TargetVAC)
}

func (r *guestPolicySyncRequest) hasConflictingModification() bool {
	atTarget := ptr.Deref(r.pvc.Spec.VolumeAttributesClassName, "") == r.hint.TargetVAC
	if status := r.pvc.Status.ModifyVolumeStatus; status != nil {
		return !atTarget || status.TargetVolumeAttributesClassName != r.hint.TargetVAC
	}
	return !atTarget &&
		(r.pvc.Annotations[common.AnnMigrationCRKind] != "" ||
			r.pvc.Annotations[common.AnnMigrationCRName] != "" || crypto.IsVACChangePending(r.pvc))
}

// A malformed result for the active sweep belongs to the Supervisor's invalid-result path.
func (r *guestPolicySyncRequest) result() (result *policysync.PolicySyncResult, malformed bool) {
	raw := r.pvc.Annotations[common.AnnPolicySyncResult]
	if raw == "" {
		return nil, false
	}
	result, err := policysync.ParsePolicySyncResult(raw)
	if err != nil {
		var identity struct {
			SweepUID string `json:"sweepUID"`
		}
		return nil, json.Unmarshal([]byte(raw), &identity) == nil && identity.SweepUID == r.hint.SweepUID
	}
	if result.SweepUID != r.hint.SweepUID {
		return nil, false
	}
	return result, false
}

func guestResultMatchesClaim(result *policysync.PolicySyncResult, pvc *corev1.PersistentVolumeClaim) bool {
	return (result.GuestPVCName == "" || result.GuestPVCName == pvc.Name) &&
		(result.GuestPVCNamespace == "" || result.GuestPVCNamespace == pvc.Namespace)
}

func indexGuestPolicySyncPV(obj any) ([]string, error) {
	pv := obj.(*corev1.PersistentVolume)
	if isGuestPolicySyncPV(pv) {
		return []string{pv.Spec.CSI.VolumeHandle}, nil
	}
	return nil, nil
}

func isGuestPolicySyncPV(pv *corev1.PersistentVolume) bool {
	return pv.Spec.CSI != nil && pv.Spec.CSI.Driver == common.VSphereCSIDriverName && pv.Spec.CSI.VolumeHandle != ""
}

func (w *guestPolicySyncWatcher) readGuestBinding(ctx context.Context, handle string) (
	*corev1.PersistentVolume, *corev1.PersistentVolumeClaim, error) {
	candidates, err := w.pvIndexer.ByIndex(guestPolicySyncPVIndex, handle)
	if err != nil {
		return nil, nil, err
	}

	// In the common case the shared index identifies a single PV. Check the live
	// binding before using it. A live list resolves missing or ambiguous cache entries.
	var pv *corev1.PersistentVolume
	if len(candidates) == 1 {
		pv, err = w.guest.CoreV1().PersistentVolumes().Get(ctx,
			candidates[0].(*corev1.PersistentVolume).Name, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return nil, nil, err
		}
	}
	if pv == nil || !isGuestPolicySyncPV(pv) || pv.Spec.CSI.VolumeHandle != handle {
		pv, err = w.findGuestPVLive(ctx, handle)
		if err != nil {
			return nil, nil, err
		}
	}
	pvc, err := w.readBoundGuestClaim(ctx, pv)
	return pv, pvc, err
}

func (w *guestPolicySyncWatcher) readBoundGuestClaim(ctx context.Context, pv *corev1.PersistentVolume) (
	*corev1.PersistentVolumeClaim, error) {
	ref := pv.Spec.ClaimRef
	if pv.UID == "" || pv.DeletionTimestamp != nil || pv.Status.Phase != corev1.VolumeBound ||
		ref == nil || ref.Namespace == "" || ref.Name == "" || ref.UID == "" ||
		common.IsGuestNFSPersistentVolume(pv) || common.IsFVSStorageClassName(pv.Spec.StorageClassName) ||
		IsFileVolume(pv) ||
		pv.Spec.CSI.VolumeAttributes[common.AttributeDiskType] == common.DiskTypeFileVolume {
		return nil, fmt.Errorf("%w: PV %q is not a bound block volume", errGuestPolicySyncBinding, pv.Name)
	}

	pvc, err := w.guest.CoreV1().PersistentVolumeClaims(ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("%w: claim referenced by PV %q is missing", errGuestPolicySyncBinding, pv.Name)
	}
	if err != nil {
		return nil, err
	}
	if pvc.UID != ref.UID || pvc.DeletionTimestamp != nil || pvc.Status.Phase != corev1.ClaimBound ||
		pvc.Spec.VolumeName != pv.Name || common.IsFVSPersistentVolumeClaim(pvc) {
		return nil, fmt.Errorf("%w: PV %q and its guest claim no longer match", errGuestPolicySyncBinding, pv.Name)
	}
	return pvc, nil
}

func (w *guestPolicySyncWatcher) findGuestPVLive(ctx context.Context, handle string) (*corev1.PersistentVolume, error) {
	match, err := w.pvLists.read(ctx, handle, w.listGuestPVs)
	if err != nil {
		return nil, err
	}
	if match.duplicate {
		return nil, fmt.Errorf("%w: multiple guest PVs reference the Supervisor PVC", errGuestPolicySyncBinding)
	}
	if match.pv == nil {
		return nil, fmt.Errorf("%w: no guest PV references the Supervisor PVC", errGuestPolicySyncBinding)
	}
	return match.pv, nil
}

func (w *guestPolicySyncWatcher) guestOptedOut(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (bool, error) {
	if pvc.Annotations[common.AnnPolicySyncOptOut] == common.PolicySyncOptOutDisabled {
		return true, nil
	}
	ns, err := w.guest.CoreV1().Namespaces().Get(ctx, pvc.Namespace, metav1.GetOptions{})
	if err != nil {
		return false, err
	}
	return ns.Annotations[common.AnnPolicySyncOptOut] == common.PolicySyncOptOutDisabled, nil
}

func (w *guestPolicySyncWatcher) getGuestVAC(ctx context.Context, name string) (
	*storagev1.VolumeAttributesClass, error) {
	if name == "" {
		return nil, nil
	}
	vac, err := w.guest.StorageV1().VolumeAttributesClasses().Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	return vac, err
}

func selectGuestPolicySyncVAC(classes []storagev1.VolumeAttributesClass, target string) (
	*storagev1.VolumeAttributesClass, string) {
	var match *storagev1.VolumeAttributesClass
	ambiguous := false
	for i := range classes {
		vac := &classes[i]
		if common.GuestSupervisorVAC(vac) != target {
			continue
		}
		if vac.Name == target {
			return vac, ""
		}
		ambiguous = ambiguous || match != nil
		match = vac
	}
	if ambiguous {
		return nil, policysync.ReasonAmbiguousVACInGuest
	}
	if match == nil {
		return nil, policysync.ReasonNoVACInGuest
	}
	return match, ""
}

// Recheck uniqueness before the first modification or acknowledgement. The shared PV index
// can lag a new static alias. The live PVC resourceVersion also guards the subsequent patch.
func (w *guestPolicySyncWatcher) recheckGuestBinding(ctx context.Context, request *guestPolicySyncRequest,
	pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim) (*corev1.PersistentVolumeClaim, error) {
	livePV, err := w.findGuestPVLive(ctx, request.pvc.Name)
	if errors.Is(err, errGuestPolicySyncBinding) {
		return nil, w.reportFailure(ctx, request, pvc, policysync.ReasonStaleSupervisorHint, err.Error())
	}
	if err != nil {
		return nil, err
	}
	livePVC, err := w.readBoundGuestClaim(ctx, livePV)
	if err != nil {
		return nil, err
	}
	if livePV.UID != pv.UID || livePVC.UID != pvc.UID || livePVC.ResourceVersion != pvc.ResourceVersion {
		return nil, errors.New("guest volume binding or claim changed during policy sync")
	}
	return livePVC, nil
}

func (w *guestPolicySyncWatcher) patchGuestVAC(ctx context.Context, request *guestPolicySyncRequest,
	pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim, target *storagev1.VolumeAttributesClass) error {
	livePVC, err := w.recheckGuestBinding(ctx, request, pv, pvc)
	if err != nil || livePVC == nil {
		return err
	}
	optedOut, err := w.guestOptedOut(ctx, livePVC)
	if err != nil {
		return err
	}
	if optedOut {
		return w.reportFailure(ctx, request, livePVC, policysync.ReasonGuestOptedOut,
			"policy sync is disabled on the guest PVC or its namespace")
	}
	attached, err := w.attachmentLists.read(ctx, pv.Name, w.listGuestAttachments)
	if err != nil {
		return err
	}
	if attached {
		return w.reportFailure(ctx, request, livePVC, policysync.ReasonAttached, "guest PV has a VolumeAttachment")
	}
	if pinned, err := w.pinGuestModification(ctx, request, pv, livePVC, target); err != nil || !pinned {
		return err
	}

	// The PV patch is a separate API write. Check for cancellation, a
	// competing modification, or a replaced VAC before modifying the PVC.
	live, err := w.liveGuestPatchRequest(ctx, request, livePVC, target)
	if err != nil || live == nil {
		return err
	}
	patch, err := guestPolicySyncPVCPatch(livePVC, map[string]string{
		common.AnnVolumePolicySync:            request.hint.Sweep,
		common.AnnVolumePolicySyncUID:         request.hint.SweepUID,
		common.AnnVolumePolicySyncPreviousVAC: ptr.Deref(livePVC.Spec.VolumeAttributesClassName, ""),
	}, target.Name)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	updated, err := w.guest.CoreV1().PersistentVolumeClaims(livePVC.Namespace).Patch(
		ctx, livePVC.Name, k8stypes.MergePatchType, patch, metav1.PatchOptions{})
	if reason := permanentGuestPatchFailure(err); reason != "" {
		return w.reportFailure(ctx, request, livePVC, reason, err.Error())
	}
	if err != nil {
		return err
	}
	if ptr.Deref(updated.Spec.VolumeAttributesClassName, "") != target.Name {
		return errors.New("guest PVC update did not retain the requested VAC")
	}
	if w.recorder != nil {
		w.recorder.Eventf(updated, corev1.EventTypeNormal, "PolicySyncApplied",
			"Requested VolumeAttributesClass %q for policy sync sweep %q", target.Name, request.hint.Sweep)
	}
	return w.reportGuestVAC(ctx, request, updated, target)
}

// Save the backing identity and scanned policy before requesting or acknowledging
// a pending change. A stale request or a reported failure stops reconciliation.
func (w *guestPolicySyncWatcher) pinGuestModification(ctx context.Context, request *guestPolicySyncRequest,
	pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim,
	target *storagev1.VolumeAttributesClass) (bool, error) {
	live, err := w.liveGuestPatchRequest(ctx, request, pvc, target)
	if err != nil || live == nil {
		return false, err
	}
	_, err = common.PinGuestModification(ctx, w.guest, pv, live.pvc, live.hint.TargetVAC,
		live.hint.SweepUID, live.item.Spec.ToStoragePolicyID)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, common.ErrGuestModifySuperseded) {
		return false, w.reportFailure(ctx, request, pvc, policysync.ReasonStaleSupervisorHint, err.Error())
	}
	if reason := permanentGuestPatchFailure(err); reason != "" {
		return false, w.reportFailure(ctx, request, pvc, reason, err.Error())
	}
	return false, err
}

func (w *guestPolicySyncWatcher) liveGuestPatchRequest(ctx context.Context, request *guestPolicySyncRequest,
	livePVC *corev1.PersistentVolumeClaim, target *storagev1.VolumeAttributesClass) (*guestPolicySyncRequest, error) {
	live, err := w.readRequest(ctx, request.pvc.Name)
	if err != nil || !request.sameRequest(live) {
		return nil, err
	}
	old, malformed := live.result()
	if live.hintError != nil || !live.hasExpectedVAC() || old != nil || malformed ||
		live.pvc.Annotations[common.AnnPolicySyncGuestIntent] == "" ||
		live.item.Status.State != policysync.VolumeSyncStateAwaitingGuest {
		return nil, nil
	}
	if live.hasConflictingModification() {
		return nil, w.writeResult(ctx, live, livePVC, policysync.PolicySyncResultFailed, policysync.ReasonModifyInProgress,
			"Supervisor PVC has a conflicting modification or migration")
	}

	matches, err := w.policySyncVACsUnchanged(ctx, target, live)
	if err != nil {
		return nil, err
	}
	if !matches {
		return nil, w.writeResult(ctx, live, livePVC, policysync.PolicySyncResultFailed,
			policysync.ReasonStaleSupervisorHint,
			"guest or Supervisor VAC changed before policy sync patch")
	}

	return live, nil
}

func (w *guestPolicySyncWatcher) reportGuestVAC(ctx context.Context, request *guestPolicySyncRequest,
	pvc *corev1.PersistentVolumeClaim, guestVAC *storagev1.VolumeAttributesClass) error {
	status := pvc.Status.ModifyVolumeStatus
	if status != nil && status.TargetVolumeAttributesClassName == guestVAC.Name &&
		status.Status == corev1.PersistentVolumeClaimModifyVolumeInfeasible {
		message := "guest PVC modification became infeasible"
		for _, condition := range pvc.Status.Conditions {
			if condition.Type == corev1.PersistentVolumeClaimVolumeModifyVolumeError && condition.Message != "" {
				message = condition.Message
				break
			}
		}
		return w.reportFailure(ctx, request, pvc, policysync.ReasonInfeasible, message)
	}
	settled := crypto.IsVACPolicyEffective(pvc)
	live, err := w.readRequest(ctx, request.pvc.Name)
	if err != nil || !request.sameRequest(live) {
		return err
	}
	if live.hintError != nil || !live.hasExpectedVAC() {
		return nil
	}
	if settled && ptr.Deref(live.pvc.Spec.VolumeAttributesClassName, "") != live.hint.TargetVAC {
		return w.writeResult(ctx, live, pvc, policysync.PolicySyncResultFailed, policysync.ReasonStaleSupervisorHint,
			"guest PVC has already converged and will not request a Supervisor VAC change")
	}
	matches, err := w.policySyncVACsUnchanged(ctx, guestVAC, live)
	if err != nil {
		return err
	}
	if !matches {
		return w.writeResult(ctx, live, pvc, policysync.PolicySyncResultFailed, policysync.ReasonStaleSupervisorHint,
			"guest or Supervisor VAC changed before policy sync acknowledgement")
	}
	return w.writeResult(ctx, live, pvc, policysync.PolicySyncResultApplied, "", "")
}

func (w *guestPolicySyncWatcher) policySyncVACsUnchanged(ctx context.Context, expected *storagev1.VolumeAttributesClass,
	request *guestPolicySyncRequest) (bool, error) {
	target := request.hint.TargetVAC
	supervisor, err := w.supervisor.StorageV1().VolumeAttributesClasses().Get(ctx, target, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil || !common.PolicySyncVACMatches(supervisor, request.item.Spec.ToStoragePolicyID) {
		return false, err
	}
	vac, err := w.getGuestVAC(ctx, expected.Name)
	return vac != nil && vac.UID == expected.UID && common.GuestSupervisorVAC(vac) == target, err
}

func permanentGuestPatchFailure(err error) string {
	if apierrors.IsRequestEntityTooLargeError(err) {
		return policysync.ReasonPatchFailed
	}
	if !apierrors.IsForbidden(err) && !apierrors.IsInvalid(err) && !apierrors.IsBadRequest(err) {
		return ""
	}
	webhook, explanation := common.AdmissionWebhookDenial(err)
	if webhook == "" {
		// Native validation failures include the total PVC annotation size limit.
		if apierrors.IsInvalid(err) || apierrors.IsBadRequest(err) {
			return policysync.ReasonPatchFailed
		}
		return ""
	}
	// The guest validator rejects requests when it cannot read policy or discovery data.
	// Retry those dependency failures so the same request can recover.
	if strings.Contains(explanation, "failed to determine whether the VolumeAttributesClass API is served") ||
		strings.Contains(explanation, "compatibility check failed (host-local policy restrictions)") {
		return ""
	}
	return policysync.ReasonGuestWebhookDenied
}

func (w *guestPolicySyncWatcher) reportFailure(ctx context.Context, request *guestPolicySyncRequest,
	pvc *corev1.PersistentVolumeClaim, reason, message string) error {
	live, err := w.readRequest(ctx, request.pvc.Name)
	if err != nil || !request.sameRequest(live) {
		return err
	}
	if live.hintError != nil && reason != policysync.ReasonInvalidSupervisorHint {
		return nil
	}
	if live.hintError == nil && !live.hasExpectedVAC() {
		reason = policysync.ReasonStaleSupervisorHint
		message = "Supervisor PVC is no longer bound at the previous or target VAC"
	}
	return w.writeResult(ctx, live, pvc, policysync.PolicySyncResultFailed, reason, message)
}

func (w *guestPolicySyncWatcher) writeResult(ctx context.Context, live *guestPolicySyncRequest,
	pvc *corev1.PersistentVolumeClaim, state policysync.PolicySyncResultState, reason, message string) error {
	result := policysync.PolicySyncResult{
		SweepUID: live.hint.SweepUID, State: state, Reason: reason,
		Message: policysync.TruncateMessage(message), Time: metav1.Now(),
	}
	if pvc != nil {
		result.GuestPVCName, result.GuestPVCNamespace = pvc.Name, pvc.Namespace
	}
	old, malformed := live.result()
	if malformed || (old != nil && (old.State == policysync.PolicySyncResultFailed ||
		(old.State == result.State && pvc != nil && guestResultMatchesClaim(old, pvc)))) {
		return nil
	}

	raw, err := policysync.MarshalPolicySyncResult(result)
	if err != nil {
		return err
	}
	_, err = w.patchSupervisorAnnotation(ctx, live.pvc, common.AnnPolicySyncResult, raw)
	return err
}

func (w *guestPolicySyncWatcher) patchSupervisorAnnotation(ctx context.Context,
	pvc *corev1.PersistentVolumeClaim, key, value string) (*corev1.PersistentVolumeClaim, error) {
	patch, err := guestPolicySyncPVCPatch(pvc, map[string]string{key: value}, "")
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return w.supervisor.CoreV1().PersistentVolumeClaims(w.namespace).Patch(
		ctx, pvc.Name, k8stypes.MergePatchType, patch, metav1.PatchOptions{})
}

func guestPolicySyncPVCPatch(pvc *corev1.PersistentVolumeClaim, annotations map[string]string, vac string) (
	[]byte, error) {
	if pvc.UID == "" || pvc.ResourceVersion == "" {
		return nil, errors.New("policy sync PVC patch requires a UID and resourceVersion")
	}
	patch := map[string]any{
		"metadata": map[string]any{"uid": pvc.UID, "resourceVersion": pvc.ResourceVersion, "annotations": annotations},
	}
	if vac != "" {
		patch["spec"] = map[string]string{"volumeAttributesClassName": vac}
	}
	return json.Marshal(patch)
}
