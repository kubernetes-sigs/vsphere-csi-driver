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

	cnstypes "github.com/vmware/govmomi/cns/types"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	fvv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/filevolume/v1alpha1"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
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
	if oldPvc.Status.Phase == v1.ClaimBound && common.FVSAnnotationsEqual(oldPvc.Annotations, newPvc.Annotations) {
		return
	}

	var err error
	switch metadataSyncer.clusterFlavor {
	case cnstypes.CnsClusterFlavorGuest:
		if !common.IsFVSPersistentVolumeClaim(newPvc) {
			return
		}
		var supervisorNamespace string
		supervisorNamespace, err = getSupervisorNamespace(ctx)
		if err == nil {
			err = syncFVSAnnotationsToSupervisorPVC(ctx, metadataSyncer, newPvc, supervisorNamespace,
				pv.Spec.CSI.VolumeHandle)
		}
	case cnstypes.CnsClusterFlavorWorkload:
		if !isFVSPersistentVolume(pv) {
			return
		}
		err = syncFVSAnnotationsToFileVolume(ctx, metadataSyncer, newPvc, pv.Spec.CSI.VolumeHandle)
	}
	if err != nil {
		log.Errorf("PVCUpdated: failed to propagate the File Volume Service annotations of PVC %s/%s: %v",
			newPvc.Namespace, newPvc.Name, err)
	}
}

// computeFVSAnnotations returns the annotations that target needs to match pvc, and whether they differ from
// the current ones. It logs the keys that cannot be propagated.
func computeFVSAnnotations(ctx context.Context, pvc *v1.PersistentVolumeClaim, target metav1.Object) (
	map[string]string, bool) {
	annotations, changed, conflicts := common.SyncFVSAnnotations(pvc.Annotations, target.GetAnnotations())
	if len(conflicts) > 0 {
		logger.GetLogger(ctx).Warnf("not propagating annotations %v of PVC %s/%s: %s/%s already has them with "+
			"different values that were not propagated from the PVC",
			conflicts, pvc.Namespace, pvc.Name, target.GetNamespace(), target.GetName())
	}
	return annotations, changed
}

// syncFVSAnnotationsToSupervisorPVC propagates the annotations of a guest PVC to its Supervisor PVC.
func syncFVSAnnotationsToSupervisorPVC(ctx context.Context, metadataSyncer *metadataSyncInformer,
	pvc *v1.PersistentVolumeClaim, supervisorNamespace, supervisorPVCName string) error {
	pvcClient := metadataSyncer.supervisorClient.CoreV1().PersistentVolumeClaims(supervisorNamespace)
	svPVC, err := pvcClient.Get(ctx, supervisorPVCName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get Supervisor PVC %s/%s: %w", supervisorNamespace, supervisorPVCName, err)
	}
	annotations, changed := computeFVSAnnotations(ctx, pvc, svPVC)
	if !changed {
		return nil
	}
	updated := svPVC.DeepCopy()
	updated.Annotations = annotations
	patch, err := client.MergeFrom(svPVC).Data(updated)
	if err != nil {
		return fmt.Errorf("build patch for Supervisor PVC %s/%s: %w", supervisorNamespace, supervisorPVCName, err)
	}
	if _, err = pvcClient.Patch(ctx, supervisorPVCName, k8stypes.MergePatchType, patch,
		metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("patch Supervisor PVC %s/%s: %w", supervisorNamespace, supervisorPVCName, err)
	}
	logger.GetLogger(ctx).Infof("propagated the File Volume Service annotations of PVC %s/%s to Supervisor PVC %s/%s",
		pvc.Namespace, pvc.Name, supervisorNamespace, supervisorPVCName)
	return nil
}

// applyGuestFVSAnnotations sets on svPVC, in memory, the File Volume Service annotations of the guest PVC bound
// to pv, and reports whether svPVC changed. The guest full sync patches svPVC afterwards.
func applyGuestFVSAnnotations(ctx context.Context, metadataSyncer *metadataSyncInformer,
	pv *v1.PersistentVolume, svPVC *v1.PersistentVolumeClaim) bool {
	if !IsVsanFileVolumeServiceEnabled {
		return false
	}
	claim := pv.Spec.ClaimRef
	pvc, err := metadataSyncer.pvcLister.PersistentVolumeClaims(claim.Namespace).Get(claim.Name)
	if err != nil {
		logger.GetLogger(ctx).Warnf("FullSync: failed to get guest PVC %s/%s to propagate its File Volume Service "+
			"annotations: %v", claim.Namespace, claim.Name, err)
		return false
	}
	// A different UID means the PVC was recreated and belongs to another volume.
	if pvc.UID != claim.UID || !common.IsFVSPersistentVolumeClaim(pvc) {
		return false
	}
	annotations, changed := computeFVSAnnotations(ctx, pvc, svPVC)
	if changed {
		svPVC.Annotations = annotations
	}
	return changed
}

// syncFVSAnnotationsToFileVolume propagates the annotations of a Supervisor PVC to its FileVolume CR.
func syncFVSAnnotationsToFileVolume(ctx context.Context, metadataSyncer *metadataSyncInformer,
	pvc *v1.PersistentVolumeClaim, volumeHandle string) error {
	if metadataSyncer.fileVolumeClient == nil {
		return fmt.Errorf("the FileVolume client is not initialized")
	}
	namespace, name, err := common.ParseFVSVolumeHandle(volumeHandle)
	if err != nil {
		return err
	}
	fv := &fvv1alpha1.FileVolume{}
	if err := metadataSyncer.fileVolumeClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name},
		fv); err != nil {
		return fmt.Errorf("get FileVolume %s/%s: %w", namespace, name, err)
	}
	annotations, changed := computeFVSAnnotations(ctx, pvc, fv)
	if !changed {
		return nil
	}
	updated := fv.DeepCopy()
	updated.Annotations = annotations
	if err := k8s.PatchObject(ctx, metadataSyncer.fileVolumeClient, fv, updated); err != nil {
		return fmt.Errorf("patch FileVolume %s/%s: %w", namespace, name, err)
	}
	logger.GetLogger(ctx).Infof("propagated the File Volume Service annotations of PVC %s/%s to FileVolume %s/%s",
		pvc.Namespace, pvc.Name, namespace, name)
	return nil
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
		claim := pv.Spec.ClaimRef
		pvc, err := metadataSyncer.pvcLister.PersistentVolumeClaims(claim.Namespace).Get(claim.Name)
		if err != nil {
			log.Warnf("reconcileFVSAnnotations: failed to get PVC %s/%s of PV %q: %v",
				claim.Namespace, claim.Name, pv.Name, err)
			continue
		}
		if pvc.UID != claim.UID {
			// The PVC was recreated and belongs to another volume.
			continue
		}
		if err := syncFVSAnnotationsToFileVolume(ctx, metadataSyncer, pvc, pv.Spec.CSI.VolumeHandle); err != nil {
			log.Warnf("reconcileFVSAnnotations: PVC %s/%s: %v", pvc.Namespace, pvc.Name, err)
		}
	}
}
