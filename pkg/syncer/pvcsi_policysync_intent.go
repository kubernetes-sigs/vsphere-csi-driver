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
	"errors"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/utils/ptr"

	policysync "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

// An invalid or unrelated intent must never be treated as permission to start over.
// Only the Supervisor can retire the intent along with its hint.
func (r *guestPolicySyncRequest) guestIntent(pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim) (
	*policysync.PolicySyncGuestIntent, error) {
	if r.item.Spec.GuestPVCUID == "" || r.item.Spec.GuestPVCUID != string(pvc.UID) ||
		(r.item.Status.GuestPVCName != "" && r.item.Status.GuestPVCName != pvc.Name) ||
		(r.item.Status.GuestPVCNamespace != "" && r.item.Status.GuestPVCNamespace != pvc.Namespace) {
		return nil, errors.New("guest claim no longer matches the claim identified during the scan")
	}
	raw, exists := r.pvc.Annotations[common.AnnPolicySyncGuestIntent]
	if !exists {
		if common.HasGuestModification(pv, r.hint.SweepUID) {
			return nil, errors.New("missing Supervisor intent after pvCSI prepared the guest change")
		}
		return nil, nil
	}
	intent, err := policysync.ParsePolicySyncGuestIntent(raw)
	if err != nil {
		return nil, err
	}
	if intent.SweepUID != r.hint.SweepUID || intent.ItemUID != string(r.item.UID) ||
		intent.GuestClusterID != r.item.Spec.GuestClusterID || intent.GuestPVUID != string(pv.UID) ||
		intent.GuestPVCUID != string(pvc.UID) || intent.GuestPVCNamespace != pvc.Namespace ||
		intent.GuestPVCName != pvc.Name {
		return nil, errors.New("policy sync guest intent no longer matches the request or guest binding")
	}
	return intent, nil
}

// recordGuestIntent uses the resourceVersion of the Supervisor PVC on which we saw
// the confirmed hint and no intent or result. On conflict or a lost response the
// next reconciliation reads the winning record before making any guest changes.
func (w *guestPolicySyncWatcher) recordGuestIntent(ctx context.Context, request *guestPolicySyncRequest,
	pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim, target *storagev1.VolumeAttributesClass) error {
	raw, err := policysync.MarshalPolicySyncGuestIntent(policysync.PolicySyncGuestIntent{
		SweepUID:                request.hint.SweepUID,
		ItemUID:                 string(request.item.UID),
		GuestClusterID:          request.item.Spec.GuestClusterID,
		GuestPVUID:              string(pv.UID),
		GuestPVCNamespace:       pvc.Namespace,
		GuestPVCName:            pvc.Name,
		GuestPVCUID:             string(pvc.UID),
		GuestPVCResourceVersion: pvc.ResourceVersion,
		PreviousVAC:             ptr.Deref(pvc.Spec.VolumeAttributesClassName, ""),
		TargetVAC:               target.Name,
		TargetVACUID:            string(target.UID),
	})
	if err != nil {
		return err
	}
	updated, err := w.patchSupervisorAnnotation(ctx, request.pvc, common.AnnPolicySyncGuestIntent, raw)
	if err != nil {
		return err
	}
	if updated.UID != request.pvc.UID || updated.Annotations[common.AnnPolicySyncGuestIntent] != raw ||
		updated.Annotations[common.AnnPolicySyncTarget] != request.pvc.Annotations[common.AnnPolicySyncTarget] {
		return errors.New("policy sync hint or guest intent missing or changed on the Supervisor PVC")
	}
	// The final live check must still see this exact intent, even on the first attempt.
	request.pvc = updated
	return nil
}
