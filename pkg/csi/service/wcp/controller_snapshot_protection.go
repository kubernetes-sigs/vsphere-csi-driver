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

package wcp

import (
	"context"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"google.golang.org/grpc/codes"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// isSnapshotProtectionOn reports whether attached-disk snapshot protection is active for CreateSnapshot.
// The capability alone is not enough: the protection relies on the attach-state backfill and the attach
// annotations, which exist only when batch attach (the shared disk FSS) is on too.
func isSnapshotProtectionOn(ctx context.Context) bool {
	return isAttachedDiskSnapshotProtectionEnabled &&
		commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.SharedDiskFss)
}

// resolveSnapshotSourcePVC returns the PVC that owns volumeID, read from the API server.
//
// The PVC is read from the API server rather than the informer cache so that its resourceVersion is
// current for a later conditional write. The volume ID to PVC map is only a hint: it can still hold a
// deleted PVC whose name has been reused, so the PVC's PV must name this volume and this PVC as its claim.
//
// Every failure returns codes.Unavailable. Nothing has been written at this point, so the caller can
// safely retry.
func (c *controller) resolveSnapshotSourcePVC(ctx context.Context, volumeID string) (
	*v1.PersistentVolumeClaim, error) {
	log := logger.GetLogger(ctx)

	pvcName, pvcNamespace, ok := commonco.ContainerOrchestratorUtility.GetPVCNameFromCSIVolumeID(volumeID)
	if !ok {
		return nil, logger.LogNewErrorCodef(log, codes.Unavailable,
			"no PVC is known for volume %q yet, retry later", volumeID)
	}

	pvc, err := c.k8sClient.CoreV1().PersistentVolumeClaims(pvcNamespace).Get(ctx, pvcName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, logger.LogNewErrorCodef(log, codes.Unavailable,
				"PVC %s/%s of volume %q was not found, retry later", pvcNamespace, pvcName, volumeID)
		}
		return nil, logger.LogNewErrorCodef(log, codes.Unavailable,
			"failed to get PVC %s/%s of volume %q: %v", pvcNamespace, pvcName, volumeID, err)
	}

	pvName := pvc.Spec.VolumeName
	if pvName == "" {
		return nil, logger.LogNewErrorCodef(log, codes.Unavailable,
			"PVC %s/%s of volume %q is not bound to a PV yet, retry later", pvcNamespace, pvcName, volumeID)
	}

	pv, err := c.k8sClient.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
	if err != nil {
		return nil, logger.LogNewErrorCodef(log, codes.Unavailable,
			"failed to get PV %q of PVC %s/%s for volume %q: %v", pvName, pvcNamespace, pvcName, volumeID, err)
	}

	if pv.Spec.CSI == nil || !common.SameVolumeID(pv.Spec.CSI.VolumeHandle, volumeID) {
		return nil, logger.LogNewErrorCodef(log, codes.Unavailable,
			"PV %q of PVC %s/%s does not belong to volume %q, the PVC name was probably reused, retry later",
			pvName, pvcNamespace, pvcName, volumeID)
	}

	claim := pv.Spec.ClaimRef
	if claim == nil || claim.Namespace != pvc.Namespace || claim.Name != pvc.Name || claim.UID != pvc.UID {
		return nil, logger.LogNewErrorCodef(log, codes.Unavailable,
			"PV %q of volume %q is not claimed by PVC %s/%s (uid %s), retry later",
			pvName, volumeID, pvcNamespace, pvcName, pvc.UID)
	}

	log.Infof("Resolved volume %q to PVC %s/%s through PV %q at resourceVersion %s",
		volumeID, pvcNamespace, pvcName, pvName, pvc.ResourceVersion)
	return pvc, nil
}
