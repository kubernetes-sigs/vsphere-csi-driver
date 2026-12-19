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

package wcpguest

import (
	"context"
	"errors"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	policysync "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

// Older resizers omit the PV name. Resolve the handle only if it is unique.
func (c *controller) modifyGuestPV(ctx context.Context, name, handle string) (*corev1.PersistentVolume, error) {
	volumes := c.guestClient.CoreV1().PersistentVolumes()
	if name != "" {
		return volumes.Get(ctx, name, metav1.GetOptions{})
	}
	var match *corev1.PersistentVolume
	opts := metav1.ListOptions{Limit: 500}
	for {
		list, err := volumes.List(ctx, opts)
		if err != nil {
			return nil, err
		}
		for i := range list.Items {
			pv := &list.Items[i]
			if pv.Spec.CSI != nil && pv.Spec.CSI.Driver == common.VSphereCSIDriverName &&
				pv.Spec.CSI.VolumeHandle == handle {
				if match != nil {
					return nil, common.ErrGuestModifySuperseded
				}
				match = pv
			}
		}
		if list.Continue == "" {
			return match, nil
		}
		opts.Continue = list.Continue
	}
}

// Verify the current guest request even on retries and already-completed RPCs.
// The resizer can retry an uncertain operation with its old target parameters.
func (c *controller) checkGuestModification(ctx context.Context, backing *corev1.PersistentVolumeClaim,
	params map[string]string, target string) (*common.GuestModification, error) {
	if c.guestClient == nil {
		return nil, status.Error(codes.Unavailable, "guest client unavailable")
	}
	pv, err := c.modifyGuestPV(ctx, params[common.AttributePvName], backing.Name)
	if err != nil {
		return nil, guestModificationError(err)
	}
	if pv == nil || pv.DeletionTimestamp != nil || pv.Status.Phase != corev1.VolumeBound ||
		pv.Spec.CSI == nil || pv.Spec.CSI.Driver != common.VSphereCSIDriverName ||
		pv.Spec.CSI.VolumeHandle != backing.Name || pv.Spec.ClaimRef == nil {
		return nil, status.Error(codes.FailedPrecondition, "guest PV no longer matches the volume")
	}
	ref := pv.Spec.ClaimRef
	if name, ok := params[common.AttributePvcName]; ok && name != ref.Name {
		return nil, status.Error(codes.FailedPrecondition, "guest claim name changed")
	}
	if ns, ok := params[common.AttributePvcNamespace]; ok && ns != ref.Namespace {
		return nil, status.Error(codes.FailedPrecondition, "guest claim namespace changed")
	}
	pvc, err := c.guestClient.CoreV1().PersistentVolumeClaims(ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
	if err != nil {
		return nil, guestModificationError(err)
	}
	name := ptr.Deref(pvc.Spec.VolumeAttributesClassName, "")
	if pvc.UID != ref.UID || pvc.DeletionTimestamp != nil || pvc.Status.Phase != corev1.ClaimBound ||
		pvc.Spec.VolumeName != pv.Name || name == "" {
		return nil, status.Error(codes.FailedPrecondition, "guest claim binding or requested VAC changed")
	}
	vac, err := c.guestClient.StorageV1().VolumeAttributesClasses().Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, guestModificationError(err)
	}
	if common.GuestSupervisorVAC(vac) != target {
		return nil, status.Error(codes.FailedPrecondition, "guest claim no longer requests this Supervisor VAC")
	}
	if backing.Labels[common.LabelPolicySyncPending] == "true" {
		hint, parseErr := policysync.ParsePolicySyncHint(backing.Annotations[common.AnnPolicySyncTarget])
		if parseErr == nil && hint.TargetVAC == target {
			raw, recorded := backing.Annotations[common.AnnPolicySyncGuestIntent]
			if recorded {
				intent, err := policysync.ParsePolicySyncGuestIntent(raw)
				if err != nil || intent.SweepUID != hint.SweepUID || intent.GuestPVUID != string(pv.UID) ||
					intent.GuestPVCUID != string(pvc.UID) || intent.TargetVAC != vac.Name ||
					intent.TargetVACUID != string(vac.UID) {
					return nil, status.Error(codes.FailedPrecondition, "guest binding or VAC changed after policy sync")
				}
			}
			current := ptr.Deref(backing.Spec.VolumeAttributesClassName, "")
			if current != hint.PreviousVAC && current != target {
				return nil, status.Error(codes.FailedPrecondition, "Supervisor VAC changed after policy sync")
			}
		}
	}
	pin, err := common.PinGuestModification(ctx, c.guestClient, pv, backing, target, "", "")
	if err != nil {
		return nil, guestModificationError(err)
	}
	if policyID := pin.PolicyID(); policyID != "" {
		svVAC, err := c.supervisorClient.StorageV1().VolumeAttributesClasses().Get(ctx, target, metav1.GetOptions{})
		if err != nil {
			return nil, guestModificationError(err)
		}
		if !common.PolicySyncVACMatches(svVAC, policyID) {
			return nil, status.Error(codes.InvalidArgument, common.PolicySyncVACMismatch)
		}
	}
	return pin, nil
}

// Only a definitive rejection of the requested class should make the guest
// modification Infeasible. The same webhook can deny a change while waiting
// for an intent (403) or failing to look up an encryption policy (422).
func isPermanentSupervisorVACDenial(err error) bool {
	name, reason := common.AdmissionWebhookDenial(err)
	if name != "validation.csi.vsphere.vmware.com" {
		return false
	}
	if apierrors.IsForbidden(err) {
		return reason == common.PolicySyncVACMismatch
	}
	// validatePVCRequestForCrypto returns 422 for both field.Invalid and
	// field.InternalError. Only the former identifies an incompatible VAC.
	return apierrors.IsInvalid(err) && strings.HasPrefix(reason, "spec.volumeAttributesClassName: Invalid value:")
}

func guestModificationError(err error) error {
	if errors.Is(err, common.ErrGuestModifySuperseded) || apierrors.IsNotFound(err) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	if apierrors.IsConflict(err) {
		return status.Error(codes.Aborted, err.Error())
	}
	return status.Errorf(codes.Internal, "check guest volume modification: %v", err)
}
