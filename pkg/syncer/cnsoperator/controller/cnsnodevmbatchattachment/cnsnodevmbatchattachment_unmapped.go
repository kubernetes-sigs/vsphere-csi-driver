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

package cnsnodevmbatchattachment

// This file decides what to do with "unmapped" disks: FCDs attached to the VM that CSI's
// volumeID-to-PVC cache does not know (the cache only holds Bound PVs).

import (
	"context"
	"fmt"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// staleVolumeAction says what to do with a disk that is still attached to the VM and has a status
// entry whose PVC is no longer in spec, when CSI's volumeID-to-PVC cache has no PVC for that disk.
type staleVolumeAction int

const (
	// staleVolumeWait: the PVC still exists and the cache is just behind. Keep the entry and retry
	// later.
	staleVolumeWait staleVolumeAction = iota
	// staleVolumeDetach: the disk is a leftover of ours (its PVC was deleted, or its PV is gone).
	// Detach it, and leave any PVC with the same name untouched, as it is a different PVC.
	staleVolumeDetach
	// staleVolumeOrphan: the disk's PV is claimed by someone else, or by no one, so it may be in use
	// elsewhere. Keep the entry with an error, and do not retry, as waiting will not change this.
	staleVolumeOrphan
)

// classifyStaleUnmappedVolume decides what to do with an attached disk (volumeID) whose status entry
// (volumeName, pvc) is stale, but which the volumeID-to-PVC cache does not know.
//
// The PV has its claimRef, which names the PVC it was bound to, with that PVC's UID.
// So we look up the PV and check its claimRef:
//
//	no PV at all                                          -> see classifyStaleVolumeWithoutPV
//	more than one PV                                      -> orphan (we cannot tell which one owns it)
//	claimRef is the entry's PVC, and the PVC is gone      -> detach
//	  (NotFound, or a new PVC with the same name, which has a different UID)
//	claimRef is the entry's PVC, and the PVC still exists -> wait (only the cache is behind)
//	no claimRef, or claimRef is another PVC                -> orphan (may be in use, do not detach)
//
// Disks we have no record of are never detached here.
//
// If reading the PV or the PVC fails for any reason other than NotFound, wait and retry.
func classifyStaleUnmappedVolume(ctx context.Context, k8sClient kubernetes.Interface, pvs *pvLookup,
	namespace, volumeName, pvc, volumeID string) (staleVolumeAction, error) {
	log := logger.GetLogger(ctx)

	waitErr := fmt.Errorf("not removing status entry %s of PVC %s, as its volume %s is "+
		"still attached to the VM but no PV maps to it yet", volumeName, pvc, volumeID)

	pvList, err := pvs.get(ctx, volumeID)
	if err != nil {
		return staleVolumeWait, fmt.Errorf("%w: failed to find the PV of the volume: %w", waitErr, err)
	}
	if len(pvList) == 0 {
		return classifyStaleVolumeWithoutPV(ctx, k8sClient, namespace, volumeName, pvc, volumeID, waitErr)
	}
	if len(pvList) > 1 {
		// We cannot tell which PV owns the disk now, so it may be in use elsewhere.
		return staleVolumeOrphan, fmt.Errorf("volume %s of status entry %s of PVC %s is attached to the VM, "+
			"but it has more than one PV %v. It is not detached", volumeID, volumeName, pvc, pvNames(pvList))
	}
	pv := pvList[0]
	claimRef := pv.Spec.ClaimRef
	if claimRef == nil || claimRef.Namespace != namespace || claimRef.Name != pvc {
		return staleVolumeOrphan, fmt.Errorf("volume %s of status entry %s of PVC %s is attached to the VM, "+
			"but its PV %s is not claimed by PVC %s/%s. It is not detached", volumeID, volumeName, pvc,
			pv.Name, namespace, pvc)
	}

	pvcObj, err := k8sClient.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pvc, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		log.Infof("PVC %s of volume %s, PV %s, has been deleted. Detaching the volume.", pvc, volumeID, pv.Name)
		return staleVolumeDetach, nil
	}
	if err != nil {
		return staleVolumeWait, fmt.Errorf("%w: failed to get PVC %s: %w", waitErr, pvc, err)
	}
	if claimRef.UID != "" && pvcObj.UID != claimRef.UID {
		log.Infof("PVC %s has UID %s, but PV %s of volume %s was claimed by UID %s, so the PVC of the volume "+
			"has been deleted. Detaching the volume.", pvc, pvcObj.UID, pv.Name, volumeID, claimRef.UID)
		return staleVolumeDetach, nil
	}
	return staleVolumeWait, waitErr
}

// classifyStaleVolumeWithoutPV handles a stale entry whose disk has no PV at all. The status entry
// is our own record that this instance attached the disk for pvc, so if nothing in Kubernetes uses
// the disk any more, it is a leftover (for example, its PV was force-deleted while it was attached)
// and is detached. The entry's PVC decides:
//
//	PVC is NotFound                          -> detach
//	PVC is bound to another PV, which exists -> detach (a recreated PVC; it is not touched)
//	PVC's PV does not exist (PVC is Lost)    -> detach (the PV was force-deleted; the PVC is not touched)
//	PVC exists, but is not bound             -> wait (it may still bind, e.g. a registration of this disk)
//
// A Lost PVC never binds again by itself, so waiting would never end. Its PVC is not cleaned up
// here: it keeps this VM's used-by annotation and finalizer, and cleanupOrphanedBatchAttachPVCs
// removes the finalizer once the PVC is deleted.
//
// If reading the PVC or its PV fails for any reason other than NotFound, wait and retry.
func classifyStaleVolumeWithoutPV(ctx context.Context, k8sClient kubernetes.Interface,
	namespace, volumeName, pvc, volumeID string, waitErr error) (staleVolumeAction, error) {
	log := logger.GetLogger(ctx)

	pvcObj, err := k8sClient.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pvc, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		log.Infof("Volume %s of status entry %s is attached to the VM, but neither its PV nor its PVC %s "+
			"exists. Detaching it, as this instance attached it.", volumeID, volumeName, pvc)
		return staleVolumeDetach, nil
	}
	if err != nil {
		return staleVolumeWait, fmt.Errorf("%w: failed to get PVC %s: %w", waitErr, pvc, err)
	}
	if pvcObj.Spec.VolumeName == "" {
		return staleVolumeWait, fmt.Errorf("%w: no PV exists for it, and PVC %s is not bound", waitErr, pvc)
	}
	// A direct Get, not the list: a NotFound here is up to date.
	otherPV, err := k8sClient.CoreV1().PersistentVolumes().Get(ctx, pvcObj.Spec.VolumeName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		log.Infof("Volume %s of status entry %s is attached to the VM and has no PV, and PV %s of PVC %s "+
			"does not exist either (the PVC is Lost). Detaching it, as this instance attached it.",
			volumeID, volumeName, pvcObj.Spec.VolumeName, pvc)
		return staleVolumeDetach, nil
	}
	if err != nil {
		return staleVolumeWait, fmt.Errorf("%w: failed to get PV %s of PVC %s: %w", waitErr,
			pvcObj.Spec.VolumeName, pvc, err)
	}
	if otherPV.Spec.CSI != nil && common.SameVolumeID(otherPV.Spec.CSI.VolumeHandle, volumeID) {
		// The list missed the PV, but it exists and is bound to the entry's PVC: still in use.
		return staleVolumeWait, waitErr
	}
	log.Infof("Volume %s of status entry %s is attached to the VM and has no PV, and PVC %s is now bound to "+
		"PV %s of another volume. Detaching it, as this instance attached it.", volumeID, volumeName, pvc,
		otherPV.Name)
	return staleVolumeDetach, nil
}

// pvLookup finds the PVs of a volume. It is created once per reconcile, so that the PVs are listed
// from the API server at most once, however many disks need a lookup.
//
// A volume normally has one PV, but it can have more: for example a Released PV of a deleted PVC
// (reclaim policy Retain) and a new static PV that registers the same disk by volumeID. So all PVs
// of the volume are returned, and the callers never detach a disk that has more than one. The
// volumeID-to-PV-name cache is not used for this, as it keeps only one PV name per volume.
//
// Cost: the PVs are listed only when there is an unmapped disk to look at (normally none), and at
// most once per reconcile. The list is served from the API server's watch cache, not from etcd.
type pvLookup struct {
	k8sClient kubernetes.Interface
	// byVolumeID: canonical volume ID -> all PVs of that volume, filled by the first list. Handles
	// that differ only in case are one volume.
	byVolumeID map[string][]*v1.PersistentVolume
	// listErr is the error of the first list, returned to every later lookup.
	listErr error
	// listed is true once the PVs have been listed (with or without an error).
	listed bool
}

func newPVLookup(k8sClient kubernetes.Interface) *pvLookup {
	return &pvLookup{k8sClient: k8sClient}
}

// get returns all PVs of volumeID, or none if there is no PV for it. The PVs are listed on the
// first call only.
func (l *pvLookup) get(ctx context.Context, volumeID string) ([]*v1.PersistentVolume, error) {
	if !l.listed {
		l.listed = true
		// ResourceVersion "0": served from the API server's watch cache, not from etcd. It can be a
		// little behind, which is fine here. Decisions that a missing PV leads to are checked again
		// with a direct Get where it matters (see classifyStaleVolumeWithoutPV).
		pvList, err := l.k8sClient.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{ResourceVersion: "0"})
		if err != nil {
			l.listErr = err
		} else {
			l.byVolumeID = make(map[string][]*v1.PersistentVolume, len(pvList.Items))
			for i := range pvList.Items {
				if csi := pvList.Items[i].Spec.CSI; csi != nil {
					key := common.CanonicalVolumeID(csi.VolumeHandle)
					l.byVolumeID[key] = append(l.byVolumeID[key], &pvList.Items[i])
				}
			}
		}
	}
	if l.listErr != nil {
		return nil, l.listErr
	}
	return l.byVolumeID[common.CanonicalVolumeID(volumeID)], nil
}

// pvNames returns the names of pvs, for log and error messages.
func pvNames(pvs []*v1.PersistentVolume) []string {
	names := make([]string, 0, len(pvs))
	for _, pv := range pvs {
		names = append(names, pv.Name)
	}
	return names
}

// isUnmappedVolumeOfInstance is used while the instance is being deleted. It returns true if a disk
// on the VM that the volumeID-to-PVC cache does not know belongs to this instance, so it should be
// detached.
//
// The disk's PV is checked first, as it says who owns the disk now:
//   - More than one PV (see pvLookup): we cannot tell who owns the disk, so it is left attached.
//   - One PV: the disk belongs to the instance only if the PV's claimRef is a PVC in the
//     instance's namespace. A status entry or spec PVC of the instance does not count then: the
//     entry may be old, and the disk may now be claimed by a PVC in another namespace (for example
//     a re-import that the cache has not picked up yet).
//   - No PV: the disk belongs to the instance if a status entry has it as CnsVolumeID, or a spec
//     PVC resolves to it.
//   - The PV lookup failed: we cannot tell, as a PV may exist that gives the disk to someone else.
//     The disk is left attached and the error is returned, so that the caller retries (and does not
//     finish the deletion without this disk).
//
// Any other disk is left attached. Right after a restart the cache can be empty, so such a disk may
// belong to another namespace, be in the middle of a registration, or have been attached by hand.
// Detaching it could make CNS register it as one of our volumes, and if it can never be detached it
// would block deletion of the instance.
func isUnmappedVolumeOfInstance(ctx context.Context, pvs *pvLookup,
	instance *v1alpha1.CnsNodeVMBatchAttachment, volumeID string) (bool, error) {
	log := logger.GetLogger(ctx)

	pvList, err := pvs.get(ctx, volumeID)
	if err != nil {
		return false, fmt.Errorf("not detaching volume %s, for which no PVC is known, from the VM of "+
			"instance %s yet, as its PV could not be looked up: %w", volumeID, instance.Name, err)
	}
	if len(pvList) > 1 {
		log.Warnf("Not detaching volume %s from the VM of instance %s, as it has more than one PV %v",
			volumeID, instance.Name, pvNames(pvList))
		return false, nil
	}
	if len(pvList) == 1 {
		pv := pvList[0]
		if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace != instance.Namespace {
			log.Warnf("Not detaching volume %s from the VM of instance %s, as its PV %s is not claimed by a "+
				"PVC in namespace %s", volumeID, instance.Name, pv.Name, instance.Namespace)
			return false, nil
		}
		return true, nil
	}

	for _, entry := range instance.Status.VolumeStatus {
		if common.SameVolumeID(entry.PersistentVolumeClaim.CnsVolumeID, volumeID) {
			return true, nil
		}
	}
	for _, volume := range instance.Spec.Volumes {
		specVolumeID, ok := commonco.ContainerOrchestratorUtility.GetVolumeIDFromPVCName(instance.Namespace,
			volume.PersistentVolumeClaim.ClaimName)
		if ok && common.SameVolumeID(specVolumeID, volumeID) {
			return true, nil
		}
	}

	log.Warnf("Not detaching volume %s from the VM of instance %s, as no PV exists for it and the "+
		"instance has no record of it", volumeID, instance.Name)
	return false, nil
}
