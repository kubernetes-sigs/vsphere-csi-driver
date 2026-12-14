/*
Copyright 2019 The Kubernetes Authors.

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
	"fmt"
	"reflect"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

func boundSupervisorClaim(pv *v1.PersistentVolume, claim *v1.PersistentVolumeClaim) bool {
	return claim.Name == pv.Spec.CSI.VolumeHandle && claim.DeletionTimestamp == nil &&
		claim.Status.Phase == v1.ClaimBound && claim.Spec.VolumeName != ""
}

func reconcileGuestLinkedCloneFallback(ctx context.Context, guestClient kubernetes.Interface,
	pvc *v1.PersistentVolumeClaim, pv *v1.PersistentVolume, supervisorPVC *v1.PersistentVolumeClaim) (bool, error) {
	if !common.IsBoundGuestClonePV(pvc, pv) || !boundSupervisorClaim(pv, supervisorPVC) {
		return false, nil
	}

	_, guestRecord := pvc.Annotations[common.AnnKeyLinkedCloneFallback]
	_, pvRecord := pv.Annotations[common.AnnKeyLinkedCloneFallback]
	sourceKey := common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID
	sourceUID := pv.Spec.CSI.VolumeAttributes[sourceKey]
	label, labeled := pv.Labels[sourceKey]
	fallback := common.IsLinkedCloneFallback(supervisorPVC)
	labelMatches := label == sourceUID && labeled == (sourceUID != "")
	if !fallback && !guestRecord && !pvRecord && labelMatches {
		return false, nil
	}
	if fallback && common.IsLinkedCloneFallback(pvc) && !labeled &&
		((sourceUID == "" && !pvRecord) || (sourceUID != "" && pv.Annotations[common.AnnKeyLinkedCloneFallback] == "true")) {
		return true, nil
	}

	// Check that the cached PVC binding still holds before changing the PV.
	livePVC, err := guestClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(ctx, pvc.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !common.IsBoundGuestClonePV(livePVC, pv) {
		return false, nil
	}
	matched, err := updateGuestLinkedClonePV(ctx, guestClient, pv, livePVC, func(live *v1.PersistentVolume) bool {
		return setGuestLinkedCloneMetadata(live, fallback)
	})
	if err != nil || !matched {
		return false, err
	}
	return common.UpdateGuestPVCLinkedCloneFallback(ctx, guestClient, pvc.Namespace, pvc.Name, string(pvc.UID),
		pv.Name, fallback)
}

// A replayed add must never remove protection. Only skip a missing label if
// the live binding and Supervisor record confirm the historical fallback.
func protectGuestLinkedCloneSnapshot(ctx context.Context, guest, supervisor kubernetes.Interface,
	namespace string, observed *v1.PersistentVolume) error {
	_, err := updateGuestLinkedClonePV(ctx, guest, observed, nil, func(pv *v1.PersistentVolume) bool {
		key := common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID
		source := pv.Spec.CSI.VolumeAttributes[key]
		if source == "" || pv.Labels[key] == source {
			return false
		}
		if pv.Annotations[common.AnnKeyLinkedCloneFallback] == "true" && namespace != "" && pv.Spec.ClaimRef != nil {
			ref := pv.Spec.ClaimRef
			claim, err := guest.CoreV1().PersistentVolumeClaims(ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
			if err == nil && common.IsBoundGuestClonePV(claim, pv) {
				var sv *v1.PersistentVolumeClaim
				sv, err = supervisor.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pv.Spec.CSI.VolumeHandle,
					metav1.GetOptions{})
				if err == nil && boundSupervisorClaim(pv, sv) && common.IsLinkedCloneFallback(sv) {
					return false
				}
			}
			if err != nil {
				logger.GetLogger(ctx).Warnf("Cannot confirm fallback for PV %s, protecting its source snapshot: %v", pv.Name, err)
			}
		}
		if pv.Labels == nil {
			pv.Labels = make(map[string]string)
		}
		pv.Labels[key] = source
		return true
	})
	return err
}

// Only full sync may change the fallback marker or remove a dependency.
func setGuestLinkedCloneMetadata(pv *v1.PersistentVolume, fallback bool) bool {
	sourceKey := common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID
	sourceUID := pv.Spec.CSI.VolumeAttributes[sourceKey]
	marker, marked := pv.Annotations[common.AnnKeyLinkedCloneFallback]
	wantMarker := fallback && sourceUID != ""
	label, labeled := pv.Labels[sourceKey]
	wantLabel := sourceUID != "" && !fallback
	markerMatches := (!wantMarker && !marked) || (wantMarker && marker == "true")
	labelMatches := (!wantLabel && !labeled) || (wantLabel && label == sourceUID)
	if markerMatches && labelMatches {
		return false
	}
	if wantMarker {
		if pv.Annotations == nil {
			pv.Annotations = make(map[string]string)
		}
		pv.Annotations[common.AnnKeyLinkedCloneFallback] = "true"
	} else {
		delete(pv.Annotations, common.AnnKeyLinkedCloneFallback)
	}
	if wantLabel {
		if pv.Labels == nil {
			pv.Labels = make(map[string]string)
		}
		pv.Labels[sourceKey] = sourceUID
	} else {
		delete(pv.Labels, sourceKey)
	}
	return true
}

// Re-evaluate the live PV on every retry so replay and full sync cannot overwrite each other's work.
func updateGuestLinkedClonePV(ctx context.Context, guestClient kubernetes.Interface,
	observed *v1.PersistentVolume, pvc *v1.PersistentVolumeClaim, mutate func(*v1.PersistentVolume) bool) (bool, error) {
	volumes := guestClient.CoreV1().PersistentVolumes()
	matched := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		matched = false
		pv, err := volumes.Get(ctx, observed.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if pv.UID != observed.UID || pv.DeletionTimestamp != nil || !reflect.DeepEqual(pv.Spec.CSI, observed.Spec.CSI) ||
			(pvc != nil && !common.IsBoundGuestClonePV(pvc, pv)) {
			return nil
		}
		if !mutate(pv) {
			matched = true
			return nil
		}
		_, err = volumes.Update(ctx, pv, metav1.UpdateOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		matched = err == nil
		return err
	})
	if err != nil {
		return false, fmt.Errorf("reconcile snapshot dependency on guest PV %s: %w", observed.Name, err)
	}
	return matched, nil
}
