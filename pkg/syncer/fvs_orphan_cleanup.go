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
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	clientset "k8s.io/client-go/kubernetes"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	fvv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/filevolume/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// fvsOrphanGracePeriod is the minimum age of a FileVolume before it can be reclaimed as an orphan.
// It must exceed the CreateVolume wait (fvsWaitMax, 5 minutes) so a FileVolume whose PVC is still being
// provisioned, or whose PV object has not been created yet, is never touched.
var fvsOrphanGracePeriod = 15 * time.Minute

// fvsCSIFieldManager is the server-side field manager recorded on FileVolumes that the CSI controller created
// (the controller's client user agent).
const fvsCSIFieldManager = "vsphere-csi"

// isCreatedByCSI reports whether the CSI controller created this FileVolume. FileVolumes created by anything
// else (kubectl, tests, adoption flows) may carry a spec.pvcUID that never matched a real PVC and must never
// be reclaimed here.
func isCreatedByCSI(fv *fvv1alpha1.FileVolume) bool {
	for _, mf := range fv.ManagedFields {
		if mf.Manager == fvsCSIFieldManager && mf.Operation == metav1.ManagedFieldsOperationUpdate {
			return true
		}
	}
	return false
}

// isReclaimCandidate reports whether a FileVolume is eligible for the orphan check: created by the CSI
// controller, bound to a PVC UID, not already deleting, and past the grace period.
func isReclaimCandidate(fv *fvv1alpha1.FileVolume, now time.Time) bool {
	return isCreatedByCSI(fv) &&
		fv.Spec.PvcUID != "" &&
		fv.DeletionTimestamp.IsZero() &&
		now.Sub(fv.CreationTimestamp.Time) > fvsOrphanGracePeriod
}

// reclaimOrphanedFileVolumes deletes FileVolume CRs that no PVC or PV refers to any more.
//
// CreateVolume creates the FileVolume (named after the PVC UID) and then waits for it to become Ready.
// If the PVC is deleted while it is still Pending, the external-provisioner abandons the call, no PV is ever
// created and DeleteVolume is never invoked, so nothing else would ever delete the FileVolume (UBMCNS-2862).
//
// A FileVolume is an orphan when all of the following hold:
//   - it was created by the CSI controller and names a PVC (spec.pvcUID set),
//   - it is not already being deleted and is older than fvsOrphanGracePeriod,
//   - no PVC has a UID equal to spec.pvcUID,
//   - no PV has a volume handle pointing at it (a Retain-policy PV legitimately outlives its PVC).
//
// The informer caches are used to find candidates cheaply. API-server calls are only made when there is at
// least one candidate, to confirm against live state before deleting.
func reclaimOrphanedFileVolumes(ctx context.Context, k8sclient clientset.Interface,
	metadataSyncer *metadataSyncInformer) {
	log := logger.GetLogger(ctx)
	if metadataSyncer.fileVolumeClient == nil || metadataSyncer.pvcLister == nil || metadataSyncer.pvLister == nil {
		return
	}

	fvList := &fvv1alpha1.FileVolumeList{}
	if err := metadataSyncer.fileVolumeClient.List(ctx, fvList); err != nil {
		log.Warnf("reclaimOrphanedFileVolumes: failed to list FileVolumes: %v", err)
		return
	}
	now := time.Now()
	var candidates []*fvv1alpha1.FileVolume
	for i := range fvList.Items {
		fv := &fvList.Items[i]
		if isReclaimCandidate(fv, now) {
			candidates = append(candidates, fv)
		}
	}
	if len(candidates) == 0 {
		return
	}

	pvcs, err := metadataSyncer.pvcLister.List(labels.Everything())
	if err != nil {
		log.Warnf("reclaimOrphanedFileVolumes: failed to list PVCs from cache: %v", err)
		return
	}
	pvs, err := metadataSyncer.pvLister.List(labels.Everything())
	if err != nil {
		log.Warnf("reclaimOrphanedFileVolumes: failed to list PVs from cache: %v", err)
		return
	}
	pvcUIDs := make(map[string]struct{}, len(pvcs))
	for _, pvc := range pvcs {
		pvcUIDs[string(pvc.UID)] = struct{}{}
	}
	fvHandles := make(map[string]struct{})
	for _, pv := range pvs {
		if pv.Spec.CSI != nil && common.IsFVSVolumeHandle(pv.Spec.CSI.VolumeHandle) {
			fvHandles[pv.Spec.CSI.VolumeHandle] = struct{}{}
		}
	}

	var orphans []*fvv1alpha1.FileVolume
	for _, fv := range candidates {
		if _, ok := pvcUIDs[fv.Spec.PvcUID]; ok {
			continue
		}
		if _, ok := fvHandles[common.FVSVolumeIDPrefix+fv.Namespace+":"+fv.Name]; ok {
			continue
		}
		orphans = append(orphans, fv)
	}
	if len(orphans) == 0 {
		return
	}

	// Confirm against the API server: the informer caches may lag behind.
	livePVCs, err := k8sclient.CoreV1().PersistentVolumeClaims(metav1.NamespaceAll).List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Warnf("reclaimOrphanedFileVolumes: failed to list PVCs from API server: %v", err)
		return
	}
	livePVs, err := k8sclient.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Warnf("reclaimOrphanedFileVolumes: failed to list PVs from API server: %v", err)
		return
	}
	livePVCUIDs := make(map[types.UID]struct{}, len(livePVCs.Items))
	for i := range livePVCs.Items {
		livePVCUIDs[livePVCs.Items[i].UID] = struct{}{}
	}
	for i := range livePVs.Items {
		pv := &livePVs.Items[i]
		if pv.Spec.CSI != nil && common.IsFVSVolumeHandle(pv.Spec.CSI.VolumeHandle) {
			fvHandles[pv.Spec.CSI.VolumeHandle] = struct{}{}
		}
	}

	for _, fv := range orphans {
		if _, ok := livePVCUIDs[types.UID(fv.Spec.PvcUID)]; ok {
			continue
		}
		if _, ok := fvHandles[common.FVSVolumeIDPrefix+fv.Namespace+":"+fv.Name]; ok {
			continue
		}
		log.Infof("reclaimOrphanedFileVolumes: deleting orphaned FileVolume %s/%s: PVC UID %q no longer exists "+
			"and no PV references it", fv.Namespace, fv.Name, fv.Spec.PvcUID)
		// The UID precondition ensures a FileVolume recreated under the same name is never deleted.
		err := metadataSyncer.fileVolumeClient.Delete(ctx, fv, ctrlclient.Preconditions{UID: &fv.UID})
		if err != nil && !apierrors.IsNotFound(err) {
			log.Errorf("reclaimOrphanedFileVolumes: failed to delete FileVolume %s/%s: %v",
				fv.Namespace, fv.Name, err)
		}
	}
}
