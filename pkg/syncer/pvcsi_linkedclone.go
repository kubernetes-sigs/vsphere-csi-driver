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
	"k8s.io/utils/ptr"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

func reconcileGuestLinkedCloneFallback(ctx context.Context, guestClient kubernetes.Interface,
	pvc *v1.PersistentVolumeClaim, pv *v1.PersistentVolume, supervisorPVC *v1.PersistentVolumeClaim) (bool, error) {
	if !common.IsBoundGuestClonePV(pvc, pv) || supervisorPVC.Name != pv.Spec.CSI.VolumeHandle ||
		supervisorPVC.DeletionTimestamp != nil || supervisorPVC.Status.Phase != v1.ClaimBound ||
		supervisorPVC.Spec.VolumeName == "" {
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
	matched, err := reconcileGuestLinkedClonePV(ctx, guestClient, pv, livePVC, ptr.To(fallback))
	if err != nil || !matched {
		return false, err
	}
	return common.UpdateGuestPVCLinkedCloneFallback(ctx, guestClient, pvc.Namespace, pvc.Name, string(pvc.UID),
		pv.Name, fallback)
}

// On PV add, only publish protection for PVs without a fallback marker. Full sync
// verifies the Supervisor decision before removing protection or changing markers.
// Both paths check the live PV so replay cannot undo a concurrent full-sync repair.
func reconcileGuestLinkedClonePV(ctx context.Context, guestClient kubernetes.Interface,
	observed *v1.PersistentVolume, pvc *v1.PersistentVolumeClaim, fallback *bool) (bool, error) {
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
		sourceKey := common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID
		sourceUID := pv.Spec.CSI.VolumeAttributes[sourceKey]
		marker, marked := pv.Annotations[common.AnnKeyLinkedCloneFallback]
		if fallback == nil && (marker == "true" || sourceUID == "") {
			matched = true
			return nil
		}
		wantMarker := fallback != nil && *fallback && sourceUID != ""
		label, labeled := pv.Labels[sourceKey]
		wantLabel := sourceUID != "" && (fallback == nil || !*fallback)
		markerMatches := fallback == nil || (!wantMarker && !marked) || (wantMarker && marker == "true")
		labelMatches := (!wantLabel && !labeled) || (wantLabel && label == sourceUID)
		if markerMatches && labelMatches {
			matched = true
			return nil
		}
		if wantMarker {
			if pv.Annotations == nil {
				pv.Annotations = make(map[string]string)
			}
			pv.Annotations[common.AnnKeyLinkedCloneFallback] = "true"
		} else if fallback != nil {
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
