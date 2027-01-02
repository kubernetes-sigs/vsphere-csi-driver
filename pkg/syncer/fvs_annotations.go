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
	"fmt"
	"maps"

	cnstypes "github.com/vmware/govmomi/cns/types"
	v1 "k8s.io/api/core/v1"

	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// getSupervisorNamespace is replaced in unit tests, as the namespace is read from a mounted file.
var getSupervisorNamespace = cnsconfig.GetSupervisorNamespace

// syncFVSAnnotationsOnPVCUpdate propagates the File Volume Service annotations of an updated, Bound PVC one
// hop towards the FileVolume CR: from a guest PVC to its Supervisor PVC, or from a Supervisor PVC to its
// FileVolume. It acts when those annotations changed, and when the PVC has just become Bound, because
// CreateVolume does not see a change made while it was running. Full sync retries failures.
func syncFVSAnnotationsOnPVCUpdate(ctx context.Context, oldPvc, newPvc *v1.PersistentVolumeClaim,
	pv *v1.PersistentVolume, metadataSyncer *metadataSyncInformer) {
	log := logger.GetLogger(ctx)
	if !IsVsanFileVolumeServiceEnabled {
		return
	}
	if oldPvc.Status.Phase == v1.ClaimBound &&
		maps.Equal(common.FVSAnnotations(oldPvc.Annotations), common.FVSAnnotations(newPvc.Annotations)) {
		return
	}

	source := func(context.Context) (*v1.PersistentVolumeClaim, error) { return newPvc, nil }
	var err error
	switch metadataSyncer.clusterFlavor {
	case cnstypes.CnsClusterFlavorGuest:
		if !common.IsFVSPersistentVolumeClaim(newPvc) {
			return
		}
		var supervisorNamespace string
		supervisorNamespace, err = getSupervisorNamespace(ctx)
		if err == nil {
			err = common.PropagateFVSAnnotationsToPVC(ctx, metadataSyncer.supervisorClient, supervisorNamespace,
				pv.Spec.CSI.VolumeHandle, source)
		}
	case cnstypes.CnsClusterFlavorWorkload:
		if !isFVSPersistentVolume(pv) {
			return
		}
		err = syncFVSAnnotationsToFileVolume(ctx, metadataSyncer, pv, source)
	}
	if err != nil {
		log.Errorf("PVCUpdated: PVC %s/%s: %v", newPvc.Namespace, newPvc.Name, err)
	}
}

// boundPVCGetter returns a getter that reads the PVC bound to pv from the informer cache. It fails if the PVC
// was recreated, because the new one belongs to another volume.
func boundPVCGetter(metadataSyncer *metadataSyncInformer, pv *v1.PersistentVolume) common.PVCGetter {
	claim := pv.Spec.ClaimRef
	return func(context.Context) (*v1.PersistentVolumeClaim, error) {
		pvc, err := metadataSyncer.pvcLister.PersistentVolumeClaims(claim.Namespace).Get(claim.Name)
		if err != nil {
			return nil, err
		}
		if pvc.UID != claim.UID {
			return nil, fmt.Errorf("the PVC was recreated: its UID is %q, the PV is bound to UID %q",
				pvc.UID, claim.UID)
		}
		return pvc, nil
	}
}

// reconcileGuestFVSAnnotations propagates the File Volume Service annotations of the guest PVC bound to pv to
// its Supervisor PVC, for changes whose update event was missed or failed. It writes separately from the rest
// of the guest full sync, so that a rejected annotation does not hold back the other metadata.
func reconcileGuestFVSAnnotations(ctx context.Context, metadataSyncer *metadataSyncInformer,
	pv *v1.PersistentVolume, supervisorNamespace string) {
	if !IsVsanFileVolumeServiceEnabled || !common.IsFVSStorageClassName(pv.Spec.StorageClassName) {
		return
	}
	if err := common.PropagateFVSAnnotationsToPVC(ctx, metadataSyncer.supervisorClient, supervisorNamespace,
		pv.Spec.CSI.VolumeHandle, boundPVCGetter(metadataSyncer, pv)); err != nil {
		logger.GetLogger(ctx).Warnf("FullSync: PVC %s/%s: %v",
			pv.Spec.ClaimRef.Namespace, pv.Spec.ClaimRef.Name, err)
	}
}

// syncFVSAnnotationsToFileVolume propagates the annotations of a Supervisor PVC to the FileVolume CR of its PV.
func syncFVSAnnotationsToFileVolume(ctx context.Context, metadataSyncer *metadataSyncInformer,
	pv *v1.PersistentVolume, source common.PVCGetter) error {
	if metadataSyncer.fileVolumeClient == nil {
		return fmt.Errorf("the FileVolume client is not initialized")
	}
	namespace, name, err := common.ParseFVSVolumeHandle(pv.Spec.CSI.VolumeHandle)
	if err != nil {
		return err
	}
	return common.PropagateFVSAnnotationsToFileVolume(ctx, metadataSyncer.fileVolumeClient, namespace, name, source)
}

// reconcileFVSAnnotations propagates the File Volume Service annotations of every Bound Supervisor PVC to its
// FileVolume CR, for changes whose update event was missed or failed. A failure does not stop the others.
func reconcileFVSAnnotations(ctx context.Context, metadataSyncer *metadataSyncInformer) {
	log := logger.GetLogger(ctx)
	pvs, err := getPVsInBoundAvailableOrReleased(ctx, metadataSyncer)
	if err != nil {
		log.Errorf("reconcileFVSAnnotations: failed to list PVs: %v", err)
		return
	}
	for _, pv := range pvs {
		if !isFVSPersistentVolume(pv) || pv.Status.Phase != v1.VolumeBound || pv.Spec.ClaimRef == nil {
			continue
		}
		if err := syncFVSAnnotationsToFileVolume(ctx, metadataSyncer, pv,
			boundPVCGetter(metadataSyncer, pv)); err != nil {
			log.Warnf("reconcileFVSAnnotations: PVC %s/%s: %v",
				pv.Spec.ClaimRef.Namespace, pv.Spec.ClaimRef.Name, err)
		}
	}
}
