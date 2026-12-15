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

package common

import (
	"context"
	"fmt"
	"strings"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
)

// IsBoundGuestClonePV checks the binding and provisioning identity used by pvCSI.
// The Supervisor PVC name ends in the guest claim UID even after a guest cluster migration.
func IsBoundGuestClonePV(pvc *v1.PersistentVolumeClaim, pv *v1.PersistentVolume) bool {
	ref := pv.Spec.ClaimRef
	return pvc.UID != "" && pvc.DeletionTimestamp == nil && pv.DeletionTimestamp == nil &&
		pvc.Status.Phase == v1.ClaimBound && pv.Status.Phase == v1.VolumeBound &&
		pvc.Spec.VolumeName == pv.Name && pv.Name == "pvc-"+string(pvc.UID) &&
		ref != nil && ref.UID == pvc.UID && ref.Name == pvc.Name && ref.Namespace == pvc.Namespace &&
		pv.Spec.CSI != nil && pv.Spec.CSI.Driver == csitypes.Name &&
		pv.Spec.CSI.VolumeAttributes[AttributeDiskType] == DiskTypeBlockVolume &&
		strings.HasSuffix(pv.Spec.CSI.VolumeHandle, "-"+string(pvc.UID))
}

// UpdateGuestPVCLinkedCloneFallback uses Get and Update for compatibility with older pvCSI RBAC.
// volumeName is empty during provisioning. Full sync supplies the expected bound PV name.
func UpdateGuestPVCLinkedCloneFallback(ctx context.Context, client kubernetes.Interface,
	namespace, name, uid, volumeName string, fallback bool) (bool, error) {
	if namespace == "" || name == "" || uid == "" {
		return false, fmt.Errorf("missing guest PVC identity: namespace %q, name %q, UID %q", namespace, name, uid)
	}
	claims := client.CoreV1().PersistentVolumeClaims(namespace)
	matched := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		matched = false
		pvc, err := claims.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if string(pvc.UID) != uid || pvc.DeletionTimestamp != nil ||
			(volumeName != "" && (pvc.Status.Phase != v1.ClaimBound || pvc.Spec.VolumeName != volumeName)) {
			return nil
		}
		value, present := pvc.Annotations[AnnKeyLinkedCloneFallback]
		if (fallback && value == "true") || (!fallback && !present) {
			matched = true
			return nil
		}
		if fallback {
			if pvc.Annotations == nil {
				pvc.Annotations = make(map[string]string)
			}
			pvc.Annotations[AnnKeyLinkedCloneFallback] = "true"
		} else {
			delete(pvc.Annotations, AnnKeyLinkedCloneFallback)
		}
		_, err = claims.Update(ctx, pvc, metav1.UpdateOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		matched = err == nil
		return err
	})
	return matched, err
}
