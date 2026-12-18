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

package common

import (
	"context"
	"encoding/json"
	"errors"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"
)

// The PV survives a guest controller restart and is independent of the backing
// claim. A replacement Supervisor PVC cannot inherit the original preconditions.
const annGuestModifyVolume = "csi.vsphere.volume/modify-volume-preconditions"

// ErrGuestModifySuperseded indicates a different backing claim or an intervening VAC change.
var ErrGuestModifySuperseded = errors.New("guest volume modification no longer matches the backing PVC")

type guestModifyPreconditions struct {
	SupervisorUID types.UID `json:"supervisorPVCUID"`
	GuestUID      types.UID `json:"guestPVCUID"`
	Previous      string    `json:"previousVAC"`
	Target        string    `json:"targetVAC"`
	PolicyID      string    `json:"policyID,omitempty"`
	SweepUID      string    `json:"sweepUID,omitempty"`
}

// HasGuestModification reports whether a previous attempt already reached
// the guest write for this sweep. Losing its Supervisor intent cannot authorize
// a second attempt with a fresh guest resourceVersion.
func HasGuestModification(pv *corev1.PersistentVolume, sweepUID string) bool {
	var saved guestModifyPreconditions
	return sweepUID != "" && json.Unmarshal([]byte(pv.Annotations[annGuestModifyVolume]), &saved) == nil &&
		saved.SweepUID == sweepUID
}

// PinGuestModification saves the original preconditions before the first write.
// A new request can change the target, but the backing UID is fixed for the PV's
// lifetime. A retry must not learn a different starting VAC from a fresh GET.
func PinGuestModification(ctx context.Context, guest clientset.Interface, pv *corev1.PersistentVolume,
	backing *corev1.PersistentVolumeClaim, target, sweepUID, policyID string) (string, error) {
	if pv.UID == "" || pv.ResourceVersion == "" || pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.UID == "" ||
		backing.UID == "" || backing.DeletionTimestamp != nil {
		return "", ErrGuestModifySuperseded
	}
	current := ptr.Deref(backing.Spec.VolumeAttributesClassName, "")
	next := guestModifyPreconditions{SupervisorUID: backing.UID, GuestUID: pv.Spec.ClaimRef.UID,
		Previous: current, Target: target, PolicyID: policyID, SweepUID: sweepUID}
	if raw, exists := pv.Annotations[annGuestModifyVolume]; exists {
		var saved guestModifyPreconditions
		if json.Unmarshal([]byte(raw), &saved) != nil || saved.SupervisorUID != next.SupervisorUID {
			return "", ErrGuestModifySuperseded
		}
		if saved.GuestUID == next.GuestUID && saved.Target == target && (sweepUID == "" || saved.SweepUID == sweepUID) {
			if current != saved.Previous && current != target {
				return "", ErrGuestModifySuperseded
			}
			if policyID == "" || saved.PolicyID == policyID {
				return saved.PolicyID, nil
			}
		}
	}
	raw, err := json.Marshal(next)
	if err != nil {
		return "", err
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"uid": pv.UID, "resourceVersion": pv.ResourceVersion,
		"annotations": map[string]string{annGuestModifyVolume: string(raw)},
	}})
	if err != nil {
		return "", err
	}
	updated, err := guest.CoreV1().PersistentVolumes().Patch(
		ctx, pv.Name, types.MergePatchType, patch, metav1.PatchOptions{})
	if err != nil {
		return "", err
	}
	if updated.UID != pv.UID || updated.Annotations[annGuestModifyVolume] != string(raw) {
		return "", ErrGuestModifySuperseded
	}
	return policyID, nil
}
