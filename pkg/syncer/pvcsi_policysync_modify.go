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
	previous := request.result()
	if previous != nil && previous.State == policysync.PolicySyncResultFailed {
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
	if previous != nil && (previous.GuestPVCName != pvc.Name || previous.GuestPVCNamespace != pvc.Namespace) {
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
	currentMapping, err := w.currentVACMapping(ctx, currentVAC)
	if err != nil {
		return err
	}
	if currentMapping == request.hint.TargetVAC {
		return w.reportGuestVAC(ctx, request, pvc, currentVAC)
	}
	if processed || request.item.Status.State == policysync.VolumeSyncStateInProgress {
		return w.reportFailure(ctx, request, pvc, policysync.ReasonStaleSupervisorHint,
			"guest PVC no longer requests a VAC that maps to the target")
	}
	if pvc.Status.ModifyVolumeStatus != nil || crypto.IsVACChangePending(pvc) ||
		(currentVAC != "" && (currentMapping == "" || currentMapping != request.hint.PreviousVAC)) {
		return w.reportFailure(ctx, request, pvc, policysync.ReasonModifyInProgress,
			"guest PVC has a pending VAC change or requests an unrelated VAC")
	}

	classes, err := w.guest.StorageV1().VolumeAttributesClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	target, reason := selectGuestPolicySyncVAC(classes.Items, request.hint.TargetVAC)
	if reason != "" {
		return w.reportFailure(ctx, request, pvc, reason,
			fmt.Sprintf("cannot select a guest VAC mapping to Supervisor VAC %q", request.hint.TargetVAC))
	}
	return w.patchGuestVAC(ctx, request, pv, pvc, target)
}

func (r *guestPolicySyncRequest) hasExpectedVAC() bool {
	vac := ptr.Deref(r.pvc.Spec.VolumeAttributesClassName, "")
	return r.pvc.Status.Phase == corev1.ClaimBound && r.pvc.Spec.VolumeName != "" &&
		(vac == r.hint.PreviousVAC || vac == r.hint.TargetVAC)
}

func (r *guestPolicySyncRequest) result() *policysync.PolicySyncResult {
	result, err := policysync.ParsePolicySyncResult(r.pvc.Annotations[common.AnnPolicySyncResult])
	if err != nil || result.SweepUID != r.hint.SweepUID {
		return nil
	}
	return result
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
	var match *corev1.PersistentVolume
	opts := metav1.ListOptions{Limit: 500}
	for {
		page, err := w.guest.CoreV1().PersistentVolumes().List(ctx, opts)
		if err != nil {
			return nil, err
		}
		for i := range page.Items {
			pv := &page.Items[i]
			if !isGuestPolicySyncPV(pv) || pv.Spec.CSI.VolumeHandle != handle {
				continue
			}
			if match != nil {
				return nil, fmt.Errorf("%w: multiple guest PVs reference the Supervisor PVC", errGuestPolicySyncBinding)
			}
			match = pv
		}
		if page.Continue == "" {
			break
		}
		opts.Continue = page.Continue
	}
	if match == nil {
		return nil, fmt.Errorf("%w: no guest PV references the Supervisor PVC", errGuestPolicySyncBinding)
	}
	return match, nil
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

func (w *guestPolicySyncWatcher) guestVolumeAttached(ctx context.Context, pvName string) (bool, error) {
	attachments, err := w.guest.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
	if err != nil {
		return false, err
	}
	// A pending attach or an attachment being deleted still represents a volume in use.
	for i := range attachments.Items {
		if ptr.Deref(attachments.Items[i].Spec.Source.PersistentVolumeName, "") == pvName {
			return true, nil
		}
	}
	return false, nil
}

func (w *guestPolicySyncWatcher) currentVACMapping(ctx context.Context, name string) (string, error) {
	if name == "" {
		return "", nil
	}
	vac, err := w.guest.StorageV1().VolumeAttributesClasses().Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return guestPolicySyncVACMapping(vac), nil
}

func guestPolicySyncVACMapping(vac *storagev1.VolumeAttributesClass) string {
	if vac.DriverName != common.VSphereCSIDriverName || vac.DeletionTimestamp != nil {
		return ""
	}
	var target string
	found := false
	for key, value := range vac.Parameters {
		if strings.EqualFold(key, common.AttributeSupervisorVolumeAttributesClass) {
			if found && value != target {
				return ""
			}
			target, found = value, true
		}
	}
	return target
}

func selectGuestPolicySyncVAC(classes []storagev1.VolumeAttributesClass, target string) (
	*storagev1.VolumeAttributesClass, string) {
	var match *storagev1.VolumeAttributesClass
	ambiguous := false
	for i := range classes {
		vac := &classes[i]
		if guestPolicySyncVACMapping(vac) != target {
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

func (w *guestPolicySyncWatcher) patchGuestVAC(ctx context.Context, request *guestPolicySyncRequest,
	pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim, target *storagev1.VolumeAttributesClass) error {
	vac, err := w.guest.StorageV1().VolumeAttributesClasses().Get(ctx, target.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if vac.UID != target.UID || guestPolicySyncVACMapping(vac) != request.hint.TargetVAC {
		return fmt.Errorf("guest VAC %q changed during policy sync", target.Name)
	}
	// Recheck uniqueness before the first write. A new static alias may not have
	// reached the shared index yet. Observation and replay use the shared index.
	livePV, err := w.findGuestPVLive(ctx, request.pvc.Name)
	if errors.Is(err, errGuestPolicySyncBinding) {
		return w.reportFailure(ctx, request, pvc, policysync.ReasonStaleSupervisorHint, err.Error())
	}
	if err != nil {
		return err
	}
	livePVC, err := w.readBoundGuestClaim(ctx, livePV)
	if err != nil {
		return err
	}
	if livePV.UID != pv.UID || livePVC.UID != pvc.UID || livePVC.ResourceVersion != pvc.ResourceVersion {
		return errors.New("guest volume binding or claim changed during policy sync")
	}
	optedOut, err := w.guestOptedOut(ctx, livePVC)
	if err != nil {
		return err
	}
	if optedOut {
		return w.reportFailure(ctx, request, livePVC, policysync.ReasonGuestOptedOut,
			"policy sync is disabled on the guest PVC or its namespace")
	}
	attached, err := w.guestVolumeAttached(ctx, livePV.Name)
	if err != nil {
		return err
	}
	if attached {
		return w.reportFailure(ctx, request, livePVC, policysync.ReasonAttached, "guest PV has a VolumeAttachment")
	}
	live, err := w.readRequest(ctx, request.pvc.Name)
	if err != nil || !request.sameHint(live) {
		return err
	}
	if live.hintError != nil || !live.hasExpectedVAC() || live.result() != nil ||
		live.item.Status.State != policysync.VolumeSyncStateAwaitingGuest {
		return nil
	}

	patch, err := guestPolicySyncPVCPatch(livePVC, map[string]string{
		common.AnnVolumePolicySync:            request.hint.Sweep,
		common.AnnVolumePolicySyncUID:         request.hint.SweepUID,
		common.AnnVolumePolicySyncPreviousVAC: ptr.Deref(livePVC.Spec.VolumeAttributesClassName, ""),
	}, target.Name)
	if err != nil {
		return err
	}
	updated, err := w.guest.CoreV1().PersistentVolumeClaims(livePVC.Namespace).Patch(
		ctx, livePVC.Name, k8stypes.MergePatchType, patch, metav1.PatchOptions{})
	if apierrors.IsForbidden(err) || apierrors.IsInvalid(err) || apierrors.IsBadRequest(err) {
		return w.reportFailure(ctx, request, livePVC, policysync.ReasonGuestWebhookDenied, err.Error())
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
	return w.reportGuestVAC(ctx, request, updated, target.Name)
}

func (w *guestPolicySyncWatcher) reportGuestVAC(ctx context.Context, request *guestPolicySyncRequest,
	pvc *corev1.PersistentVolumeClaim, guestVAC string) error {
	status := pvc.Status.ModifyVolumeStatus
	if status != nil && status.TargetVolumeAttributesClassName == guestVAC &&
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
	return w.reportResult(ctx, request, pvc, policysync.PolicySyncResultApplied, "", "")
}

func (w *guestPolicySyncWatcher) reportFailure(ctx context.Context, request *guestPolicySyncRequest,
	pvc *corev1.PersistentVolumeClaim, reason, message string) error {
	return w.reportResult(ctx, request, pvc, policysync.PolicySyncResultFailed, reason, message)
}

func (w *guestPolicySyncWatcher) reportResult(ctx context.Context, request *guestPolicySyncRequest,
	pvc *corev1.PersistentVolumeClaim, state policysync.PolicySyncResultState, reason, message string) error {
	live, err := w.readRequest(ctx, request.pvc.Name)
	if err != nil || !request.sameHint(live) {
		return err
	}
	if state == policysync.PolicySyncResultApplied && (live.hintError != nil || !live.hasExpectedVAC()) {
		return nil
	}
	result := policysync.PolicySyncResult{
		SweepUID: request.hint.SweepUID, State: state, Reason: reason,
		Message: policysync.TruncateMessage(message), Time: metav1.Now(),
	}
	if pvc != nil {
		result.GuestPVCName, result.GuestPVCNamespace = pvc.Name, pvc.Namespace
	}
	if old := live.result(); old != nil &&
		(old.State == policysync.PolicySyncResultFailed ||
			(old.State == result.State && old.GuestPVCName == result.GuestPVCName &&
				old.GuestPVCNamespace == result.GuestPVCNamespace)) {
		return nil
	}

	raw, err := policysync.MarshalPolicySyncResult(result)
	if err != nil {
		return err
	}
	patch, err := guestPolicySyncPVCPatch(live.pvc, map[string]string{common.AnnPolicySyncResult: raw}, "")
	if err != nil {
		return err
	}
	_, err = w.supervisor.CoreV1().PersistentVolumeClaims(w.namespace).Patch(
		ctx, live.pvc.Name, k8stypes.MergePatchType, patch, metav1.PatchOptions{})
	return err
}

func guestPolicySyncPVCPatch(pvc *corev1.PersistentVolumeClaim, annotations map[string]string, vac string) (
	[]byte, error) {
	patch := map[string]any{
		"metadata": map[string]any{"uid": pvc.UID, "resourceVersion": pvc.ResourceVersion, "annotations": annotations},
	}
	if vac != "" {
		patch["spec"] = map[string]string{"volumeAttributesClassName": vac}
	}
	return json.Marshal(patch)
}
