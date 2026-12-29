/*
Copyright 2025 The Kubernetes Authors.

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

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	snapv1client "github.com/kubernetes-csi/external-snapshotter/client/v8/clientset/versioned/typed/volumesnapshot/v1"
	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	cnstypes "github.com/vmware/govmomi/cns/types"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"

	vimtypes "github.com/vmware/govmomi/vim25/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	cnsopv1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/pvclock"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
	cnsoperatorutil "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/util"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/conditions"
)

var (
	GetVMFromVcenter        = cnsoperatorutil.GetVMFromVcenter
	GetVMFromVcenterByMoRef = getVMFromVcenterByMoRef

	// removePvcFinalizerFn is a package-level function variable so tests can
	// inject a fake implementation without architecture-specific monkey patching.
	removePvcFinalizerFn = removePvcFinalizer
	// releaseOrphanedReservationFn is a package-level function variable so tests can
	// replace it.
	releaseOrphanedReservationFn = releaseOrphanedReservation

	// reservePvcForAttachFn is a variable so tests can fake the reservation of a PVC before attach.
	reservePvcForAttachFn = reservePvcForAttach

	// reservePvcWithAttachIntentFn is a variable so tests can fake the reservation of a PVC with the
	// disk mode of the attach.
	reservePvcWithAttachIntentFn = reservePvcWithAttachIntent
	// lowerAttachIntentFn is a variable so tests can fake the lowering of a PVC's used-by value.
	lowerAttachIntentFn = lowerAttachIntent

	// listAttachedFcdsForVMFn is a variable so tests can fake the disks attached to a VM without
	// a vCenter.
	listAttachedFcdsForVMFn = listAttachedFcdsForVM
)

const (
	detachSuffix = ":detaching"
	// PVCEncryptionClassAnnotationName is a PVC annotation indicating the associated EncryptionClass
	PVCEncryptionClassAnnotationName = "csi.vsphere.encryption-class"
	MaxConditionMessageLength        = 32768

	// maxConcurrentPVCFinalizers caps the number of PVCs whose protection
	// finalizers are removed in parallel during VM deletion. Keeping this below
	// the total PVC count (255) prevents flooding the API server
	maxConcurrentPVCFinalizers = 20
)

// FCDBackingDetails reflects the parameters with which a given FCD is attached to a VM.
type FCDBackingDetails struct {
	DiskMode      string
	SharingMode   string
	ControllerKey int32
	UnitNumber    int32
}

// failedDiskInSlot returns the first disk (by volumeID, sorted) among failedVolumeIDs that is
// attached in the same slot (controller and unit number) as target, or "" if there is none. A disk
// cannot be attached in a slot that another disk still occupies.
func failedDiskInSlot(target FCDBackingDetails, failedVolumeIDs map[string]bool,
	attached map[string]FCDBackingDetails) string {
	for _, volumeID := range slices.Sorted(maps.Keys(failedVolumeIDs)) {
		backing, ok := attached[common.CanonicalVolumeID(volumeID)]
		if ok && backing.ControllerKey == target.ControllerKey && backing.UnitNumber == target.UnitNumber {
			return volumeID
		}
	}
	return ""
}

// specBackingOfPVC returns the slot (controller and unit number) where spec wants PVC pvc attached.
func specBackingOfPVC(instance *v1alpha1.CnsNodeVMBatchAttachment, pvc string) (FCDBackingDetails, bool) {
	for _, volume := range instance.Spec.Volumes {
		claim := volume.PersistentVolumeClaim
		if claim.ClaimName != pvc || claim.ControllerKey == nil || claim.UnitNumber == nil {
			continue
		}
		return FCDBackingDetails{ControllerKey: *claim.ControllerKey, UnitNumber: *claim.UnitNumber}, true
	}
	return FCDBackingDetails{}, false
}

// trimMessage safely truncates a message to the Kubernetes status.conditions max length.
func trimMessage(err error) error {
	if err == nil {
		return nil
	}

	msg := err.Error()
	runes := []rune(msg)

	if len(runes) > MaxConditionMessageLength {
		trimmed := string(runes[:MaxConditionMessageLength-3]) + "..."
		return fmt.Errorf("%s", trimmed)
	}

	return err
}

// removePvcProtectionFinalizersForTrackedPVCs walks every PVC named in the batch attachment
// spec and status (see getPvcsFromSpecAndStatus). For each, it calls removePvcFinalizer, which
// handles missing PVCs (NotFound) and whether cns.vmware.com/pvc-protection is present.
// Volume status is updated to detached on success or detach-failed on error.
//
// PVCs are processed concurrently (up to maxConcurrentPVCFinalizers at a time)
// because each PVC holds its own lock and the API calls are independent.
// All PVCs are attempted even if some fail; the first error is returned so the
// caller can retry the remaining failures on the next reconcile.
func removePvcProtectionFinalizersForTrackedPVCs(ctx context.Context,
	instance *v1alpha1.CnsNodeVMBatchAttachment,
	k8sClient kubernetes.Interface,
	cnsOperatorClient client.Client) error {
	log := logger.GetLogger(ctx)

	type pvcResult struct {
		pvcName    string
		volumeName string
		err        error
	}

	pvcs := getPvcsFromSpecAndStatus(ctx, instance)
	results := make(chan pvcResult, len(pvcs))
	sem := make(chan struct{}, maxConcurrentPVCFinalizers)

	var wg sync.WaitGroup
	for pvcName, volumeName := range pvcs {
		pvcName, volumeName := pvcName, volumeName
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			err := removePvcFinalizerFn(ctx, k8sClient, cnsOperatorClient,
				pvcName, instance.Namespace, instance.Spec.InstanceUUID)
			results <- pvcResult{pvcName, volumeName, err}
		}()
	}

	go func() { wg.Wait(); close(results) }()

	var firstErr error
	for r := range results {
		if r.err != nil {
			updateInstanceVolumeStatus(ctx, instance, r.volumeName, r.pvcName, "", "", r.err,
				v1alpha1.ConditionDetached, v1alpha1.ReasonDetachFailed)
			log.Errorf("failed to remove protection finalizer from PVC %s before removing batch attachment finalizer: %v",
				r.pvcName, r.err)
			if firstErr == nil {
				firstErr = r.err
			}
		} else {
			updateInstanceVolumeStatus(ctx, instance, r.volumeName, r.pvcName, "", "", nil,
				v1alpha1.ConditionDetached, "")
		}
	}
	return firstErr
}

// removeFinalizerFromCRDInstance will remove the CNS Finalizer, cns.vmware.com,
// from a given nodevmbatchattachment instance only after attempting to clear
// cns.vmware.com/pvc-protection from every PVC listed in spec and status.
func removeFinalizerFromCRDInstance(ctx context.Context,
	instance *v1alpha1.CnsNodeVMBatchAttachment,
	c client.Client,
	k8sClient kubernetes.Interface,
	cnsOperatorClient client.Client) error {
	log := logger.GetLogger(ctx)

	// First ensure that none of the PVCs have CNS PVC protection finalizer.
	if err := removePvcProtectionFinalizersForTrackedPVCs(ctx, instance, k8sClient, cnsOperatorClient); err != nil {
		return err
	}

	finalizersOnInstance := instance.Finalizers
	for i, finalizer := range instance.Finalizers {
		if finalizer == cnsoperatortypes.CNSFinalizer {
			log.Infof("Removing %q finalizer from CnsNodeVMBatchAttachment instance with name: %q on namespace: %q",
				cnsoperatortypes.CNSFinalizer, instance.Name, instance.Namespace)
			finalizersOnInstance = append(instance.Finalizers[:i], instance.Finalizers[i+1:]...)
			break
		}
	}
	return k8s.PatchFinalizers(ctx, c, instance, finalizersOnInstance)
}

// volumeToDetach is one disk to detach. Disks to detach are keyed by volumeID, not by PVC name,
// because two disks can have the same PVC name: the disk of a deleted PVC, and the disk of a new
// PVC created with the same name.
type volumeToDetach struct {
	// pvc is the name of the PVC (in the instance's namespace) the disk was attached for. It is
	// used to find status entries and in logs. Empty if no PVC is known.
	pvc string
	// cleanUpPVC is true if pvc really is this disk's PVC. Then, after the detach, we remove this
	// VM's used-by annotation and the protection finalizer from the PVC. It is false when the PVC
	// with that name is now a different PVC, or when several disks map to the same PVC name and we
	// cannot tell which one it is bound to. (This is about the PVC, not about a Released PV.)
	cleanUpPVC bool
}

// label describes the disk in messages: "<pvc> (<volumeID>)", or just the volumeID if there is
// no PVC.
func (v volumeToDetach) label(volumeID string) string {
	if v.pvc == "" {
		return volumeID
	}
	return fmt.Sprintf("%s (%s)", v.pvc, volumeID)
}

// detachResult is the outcome of comparing the disks on the VM with the instance spec.
type detachResult struct {
	// volumesToDetach: volumeID -> disk to detach.
	volumesToDetach map[string]volumeToDetach
	// pvcsNotDetached: PVC -> error, for PVCs whose detach cannot be done in this reconcile.
	pvcsNotDetached map[string]error
	// volumesNotDetached: volumeID -> PVC, for the attached disks behind pvcsNotDetached, when the
	// disk is known. Use it to act on that disk only, not on every disk with the same PVC name.
	volumesNotDetached map[string]string
	// volumeErrsNotDetached: volumeID -> error of that disk, for the disks in volumesNotDetached
	// whose PVC could not be read. Several disks can share a PVC name, so each keeps its own error.
	volumeErrsNotDetached map[string]error
	// unknownVolumes: volumeID -> error, for attached disks whose PVC could not be found.
	unknownVolumes map[string]error
}

// getVolumesToDetachFromInstance finds out which are the volumes to detach by finding out which are
// the volumes present in attachedFCDs but not in spec of the instance.
//
// For each attached disk, its PVC is looked up in CSI's volumeID-to-PVC cache (which only holds
// Bound PVs). The disk is NOT detached when:
//   - the cache has no PVC for it: we cannot tell if it is in use. It goes into unknownVolumes and
//     is checked again next time.
//   - its PVC is in another namespace: this instance did not attach it.
//   - its PVC is in spec but could not be resolved: it may be the disk the spec means.
//   - reading the PVC fails, or the PVC was deleted while the disk is still in spec with a changed
//     backing: the PVC goes into pvcsNotDetached with the error.
//
// The disk IS detached when it is not in spec (or its backing changed) and its PVC is fine, or
// when its PVC was deleted. If a new PVC now has the same name (it is bound to another volume),
// the disk is detached without touching that new PVC.
//
// One problem disk never stops the others from being detached.
func getVolumesToDetachFromInstance(ctx context.Context,
	instance *v1alpha1.CnsNodeVMBatchAttachment,
	k8sClient kubernetes.Interface,
	attachedFCDs map[string]FCDBackingDetails,
	volumeIdsInSpec map[string]FCDBackingDetails,
	unresolvedSpecPVCs map[string]error) detachResult {
	log := logger.GetLogger(ctx)

	// volumeID -> disk to detach.
	volumesToDetach := make(map[string]volumeToDetach)
	// PVC -> error, for PVCs whose disk is not detached in this reconcile (see above).
	pvcsNotDetached := make(map[string]error)
	// volumeID -> PVC, for the disks behind pvcsNotDetached.
	volumesNotDetached := make(map[string]string)
	// volumeID -> error, for the disks in volumesNotDetached.
	volumeErrsNotDetached := make(map[string]error)
	// volumeID -> error, for attached disks whose PVC is not in the cache.
	unknownVolumes := make(map[string]error)

	// Find the disks that are attached but no longer wanted by the spec.
	for attachedFcdId, attachedFcdIdBacking := range attachedFCDs {
		// Get PVC name for the given FCD.
		pvcName, pvcNs, exists := commonco.ContainerOrchestratorUtility.GetPVCNameFromCSIVolumeID(attachedFcdId)
		if !exists {
			// Leave it attached and check again on the next reconcile.
			unknownVolumes[attachedFcdId] = fmt.Errorf("failed to find PVC for volumeID %s in cluster", attachedFcdId)
			log.Error(unknownVolumes[attachedFcdId])
			continue
		}

		if pvcNs != instance.Namespace {
			// This instance only attaches PVCs from its own namespace, so it did not attach this disk.
			// Leave it alone. (A PVC with the same name in our namespace is a different PVC.)
			log.Infof("Not detaching volume %s of PVC %s/%s, as the PVC is not in namespace %s of instance %s",
				attachedFcdId, pvcNs, pvcName, instance.Namespace, instance.Name)
			continue
		}

		if _, unresolved := unresolvedSpecPVCs[pvcName]; unresolved {
			log.Infof("Not detaching volume %s of PVC %s, as the PVC is in spec but its volumeID "+
				"could not be found", attachedFcdId, pvcName)
			continue
		}

		addPVCToDetachList := false

		volumeInSpec, inSpec := volumeIdsInSpec[common.CanonicalVolumeID(attachedFcdId)]
		if !inSpec {
			// If PVC is not present in CR spec but is attached to the VM, then add it to PVCs to detach list.
			addPVCToDetachList = true
		} else if volumeInSpec.ControllerKey != attachedFcdIdBacking.ControllerKey ||
			volumeInSpec.UnitNumber != attachedFcdIdBacking.UnitNumber ||
			volumeInSpec.SharingMode != attachedFcdIdBacking.SharingMode ||
			volumeInSpec.DiskMode != attachedFcdIdBacking.DiskMode {
			// If PVC is present in spec, but its device backing has changed, then add it to PVCs to detach list.
			addPVCToDetachList = true
		}

		if addPVCToDetachList {
			// Read the PVC.
			pvcObj, err := commonco.ContainerOrchestratorUtility.GetPvcObjectByName(ctx, pvcName, pvcNs)
			if apierrors.IsNotFound(err) {
				// The informer cache may be behind, so ask the API server.
				pvcObj, err = k8sClient.CoreV1().PersistentVolumeClaims(pvcNs).Get(ctx, pvcName, metav1.GetOptions{})
			}
			if apierrors.IsNotFound(err) && !inSpec {
				// The PVC was deleted and the disk is not in spec: detach it.
				log.Infof("PVC %s of volume %s has been deleted. Detaching the volume as it is not in spec.",
					pvcName, attachedFcdId)
				volumesToDetach[attachedFcdId] = volumeToDetach{pvc: pvcName, cleanUpPVC: true}
				continue
			}
			if err != nil {
				volumeErr := fmt.Errorf("failed to find PVC obj for PVC name %s in namespace %s "+
					"to detach volume %s: %w", pvcName, pvcNs, attachedFcdId, err)
				log.Error(volumeErr)
				// Join, not overwrite: another disk with the same PVC name may have failed too.
				pvcsNotDetached[pvcName] = errors.Join(pvcsNotDetached[pvcName], volumeErr)
				volumesNotDetached[attachedFcdId] = pvcName
				volumeErrsNotDetached[attachedFcdId] = volumeErr
				continue
			}
			if pvcObjBoundToOtherVolume(pvcObj, attachedFcdId) && !inSpec {
				// The disk's PVC was deleted and a new PVC was created with the same name. Detach the
				// disk as for a deleted PVC. Skip the checks below: they would look at the new PVC,
				// which says nothing about this disk.
				log.Infof("PVC %s is bound to another volume than volume %s, so the PVC of the volume has been "+
					"deleted. Detaching the volume as it is not in spec.", pvcName, attachedFcdId)
				volumesToDetach[attachedFcdId] = volumeToDetach{pvc: pvcName}
				continue
			}

			// This check is required only for RWO volumes because before 9.1 we never supported RWX block volumes.
			// If an RWO PVC does not have usedby-vm annotation,
			// it means that it wasn't attached via the CnsNodeVMBatchAttachment CR.
			// So this PVC should not be detached by CnsNodeVMBatchAttach CR either.
			//
			// Note that this condition is applicable only when the PVC has the CNS PVC finalizer.
			// This is required to avoid the case where a PVC was attached via batch attach but reconciler failed to add
			// used-by annotation (and hence the CNS finalizer also). If a PVC was attached via the old CNSNodeVMAttachment,
			// it will definitely have the CNS finalizer as after 9.1, we do not continue attach via the old CR.
			//
			// Example of a situation we are trying to avoid with this check:
			// Let's say a PVC was attached to a VM with batchattach. However, at the time of adding usedby annotation and
			// CNS finalizer, some error occurred.
			// Before the next reconciliation kicks in, devops user goes and quickly detaches and re-attaches this PVC to the VM
			// but with a different unit number.
			// In this case, the PVC must get detached first and then re-attached. Batch attach should not skip detaching the PVC
			// just because it does not have the used-by annotaion.
			if !isSharedPvc(*pvcObj) && !pvcHasUsedByAnnotaion(ctx, pvcObj) &&
				controllerutil.ContainsFinalizer(pvcObj, cnsoperatortypes.CNSPvcFinalizer) {
				log.Debugf("PVC %s does not have usedby-vm annotation. PVC not attached via CnsNodeVMBatchAttachment.", pvcName)
				continue
			}
			// A disk still in spec is detached only because its backing changed, and is attached
			// again right after. Keep its PVC protected in between: do not clean up the PVC.
			volumesToDetach[attachedFcdId] = volumeToDetach{pvc: pvcName, cleanUpPVC: !inSpec}
		}
	}
	log.Infof("Obtained volumes to detach %+v for instance %s", volumesToDetach, instance.Name)
	return detachResult{volumesToDetach: volumesToDetach, pvcsNotDetached: pvcsNotDetached,
		volumesNotDetached: volumesNotDetached, volumeErrsNotDetached: volumeErrsNotDetached,
		unknownVolumes: unknownVolumes}
}

// isConditionFailed returns true if the given condition type has status set to False.
func isConditionFailed(conditionType string, conds []metav1.Condition) bool {
	if conds == nil {
		return true
	}

	for _, cond := range conds {
		if cond.Type == conditionType {
			return cond.Status == metav1.ConditionFalse
		}
	}
	return false
}

// getVolumesToAttach adds those PVCs to attach list which satisfy either of the following:
// 1. The volumes which are present in instance spec but not in attachedFCDs list.
// 2. The volumes which are present in instance spec and in attachedFCDs list but have different backing details.
// 3. The volumes whose status entry is missing in the CR or is in error state.
// PVCs whose volumeID could not be found are not in pvcNameToVolumeIDInSpec, so they are skipped.
func getVolumesToAttach(ctx context.Context,
	instance *v1alpha1.CnsNodeVMBatchAttachment,
	attachedFCDs map[string]FCDBackingDetails,
	volumeIdsInSpec map[string]FCDBackingDetails,
	pvcNameToVolumeIDInSpec map[string]string) (pvcsToAttach map[string]string) {
	log := logger.GetLogger(ctx)

	// Map contains volumes which need to be attached.
	pvcsToAttach = make(map[string]string)

	// pvcsInStatus contains the PVCs which are present in the volume status.
	// Its value is true if there is an error in the status.
	pvcsInStatus := make(map[string]bool)
	for _, volumeStatus := range instance.Status.VolumeStatus {
		// A ":detaching" entry is for a disk being detached, not for the PVC's current disk.
		if strings.HasSuffix(volumeStatus.Name, detachSuffix) {
			continue
		}
		pvcsInStatus[volumeStatus.PersistentVolumeClaim.ClaimName] = false
		attachedConditionType := string(v1alpha1.ConditionAttached)
		pvcsInStatus[volumeStatus.PersistentVolumeClaim.ClaimName] = isConditionFailed(attachedConditionType,
			volumeStatus.PersistentVolumeClaim.Conditions)
	}

	// Find volumes to pvcsToAttach list here.
	// PVCs whose volumeID could not be found are not in pvcNameToVolumeIDInSpec. Their error makes
	// the reconcile retry, so they are attached later.
	for pvcName, volumeIDForPVC := range pvcNameToVolumeIDInSpec {
		attachedFcdIDBacking, found := attachedFCDs[common.CanonicalVolumeID(volumeIDForPVC)]
		specBacking := volumeIdsInSpec[common.CanonicalVolumeID(volumeIDForPVC)]
		if !found {
			// If PVC is present in instance spec but is not attached to the VM, then add it to PVCs to attach list.
			pvcsToAttach[pvcName] = volumeIDForPVC
		} else if specBacking.ControllerKey != attachedFcdIDBacking.ControllerKey ||
			specBacking.UnitNumber != attachedFcdIDBacking.UnitNumber ||
			specBacking.SharingMode != attachedFcdIDBacking.SharingMode ||
			specBacking.DiskMode != attachedFcdIDBacking.DiskMode {
			// If PVC is already attached to VM, but its device backing has changed, then add it to PVCs to attach list,
			// as it needs to be re-attached with new details.
			// This volume will first be added to detach list so that it can be detached and then it will be
			// re-attached.
			pvcsToAttach[pvcName] = volumeIDForPVC
		} else if hasError,
			pvcExistsInStatus := pvcsInStatus[pvcName]; !pvcExistsInStatus || hasError {
			log.Infof("PVC %s is missing or is not successful in Status. Adding it to attach list.", pvcName)
			pvcsToAttach[pvcName] = volumeIDForPVC
		}
	}

	log.Infof("Obtained volumes to attach %+v for instance %s", pvcsToAttach, instance.Name)
	return pvcsToAttach
}

// isSharedPvc returns true for PVCs which allow multi attach.
func isSharedPvc(pvcObj v1.PersistentVolumeClaim) bool {
	for _, accessMode := range pvcObj.Spec.AccessModes {
		if accessMode == v1.ReadWriteMany || accessMode == v1.ReadOnlyMany {
			return true
		}
	}
	return false
}

// removeStaleEntriesFromInstanceStatus removes the entries in instance status for which there is
// no entry in instance spec and that volume is not being detached also.
//
// Consider the following example:
//
// Volumes in spec: pvc-1, pvc-2
// Volumes in status: pvc-1, pvc-2
// Volumes on vCenter: pvc-1, pvc-2
//
// pvc-2 is removed from spec to trigger detach. Current status:
// Volumes in spec: pvc-1
// Volumes in status: pvc-1, pvc-2
// Volumes on vCenter: pvc-1, pvc-2
//
// Reconciliation 1:
// pvc-2 is detched from the VM but CSI failed to remove this entry from instance status.
// Status after reconciliation 1:
// Volumes in spec: pvc-1
// Volumes in status: pvc-1, pvc-2
// Volumes on vCenter: pvc-1
//
// The request is requeued.
// Reconciliation 2:
// This time spec and vCenter are in sync but status is incorrect.
// So CSI should remove the extra entry.
// Status after reconciliation 2:
// Volumes in spec: pvc-1
// Volumes in status: pvc-1
// Volumes on vCenter: pvc-1
//
// Entries that are NOT removed:
//   - Entries of spec PVCs that could not be resolved: we do not know if their disk is attached.
//   - Entries of disks being detached: they are removed once the detach is done.
//
// Special cases:
//   - Volume renamed in spec, same PVC (disk-a -> disk-b for pvc-1): only the old entry disk-a is
//     removed. pvc-1 is still in use, so it keeps its finalizer and its disk-b entry.
//   - The entry's disk is still attached, but the cache does not know it:
//     classifyStaleUnmappedVolume looks at the PV and decides:
//     detach -> returned in unmappedToDetach; the entry stays until the detach succeeds.
//     wait   -> entry kept, PVC returned in failedPVCs so the reconcile retries.
//     orphan -> entry kept with an error, no retry (a person has to look at it).
//     The disks with a wait are also returned in waitingVolumes (volumeID -> PVC), so that only
//     that disk is held back, not another disk with the same PVC name.
//     A disk with no PV at all is detached if its PVC is gone too, or now belongs to another
//     disk (see classifyStaleVolumeWithoutPV).
//
// For a normal stale entry, the PVC is cleaned up first (used-by annotation and finalizer). If that
// fails, the entry is kept with the error and the PVC is returned in failedPVCs, so it is retried
// next time. Other PVCs are still cleaned up.
func removeStaleEntriesFromInstanceStatus(ctx context.Context,
	k8sClient kubernetes.Interface,
	cnsOperatorClient client.Client,
	instance *v1alpha1.CnsNodeVMBatchAttachment,
	volumesToDetach map[string]volumeToDetach, pvcsNotDetached map[string]error,
	volumeNamesInSpec map[string]string, unresolvedSpecPVCs map[string]error,
	unmappedVolumesOnVM map[string]bool) (failedPVCs map[string]error, waitingVolumes map[string]string,
	unmappedToDetach map[string]volumeToDetach) {
	scan := scanStatusEntries(ctx, instance, volumesToDetach, pvcsNotDetached, volumeNamesInSpec,
		unresolvedSpecPVCs, unmappedVolumesOnVM)

	// Classify the unmapped disks first: a PVC with a waiting disk keeps its protection below.
	unmappedToDetach, waitingVolumes, failedPVCs = classifyUnmappedEntries(ctx, k8sClient, instance,
		scan.unmapped)

	removeStaleEntriesOfSpecPVCs(ctx, instance, scan.staleEntriesOfSpecPVCs)

	// PVCs whose finalizer the detach of their disk removes once it is done.
	pvcsCleanedUpByDetach := make(map[string]bool)
	for _, volume := range volumesToDetach {
		if volume.pvc != "" && volume.cleanUpPVC {
			pvcsCleanedUpByDetach[volume.pvc] = true
		}
	}
	removeStaleEntriesAndCleanUpPVCs(ctx, k8sClient, cnsOperatorClient, instance, scan.staleEntries,
		pvcsCleanedUpByDetach, failedPVCs)
	return failedPVCs, waitingVolumes, unmappedToDetach
}

// staleEntryScan is how scanStatusEntries sorted the status entries. Entries that are still
// needed are in none of its fields.
type staleEntryScan struct {
	// unmapped: entries not in spec whose disk is still attached, but unknown to the cache. They are
	// classified by classifyUnmappedEntries.
	unmapped []v1alpha1.VolumeStatus
	// staleEntriesOfSpecPVCs: names of stale entries whose PVC is still in spec under another
	// volume name.
	staleEntriesOfSpecPVCs []string
	// staleEntries: PVC -> names of its stale entries, for PVCs that are not in spec.
	staleEntries map[string][]string
}

// scanStatusEntries sorts the status entries of the instance (see removeStaleEntriesFromInstanceStatus).
// It does not change the instance.
func scanStatusEntries(ctx context.Context, instance *v1alpha1.CnsNodeVMBatchAttachment,
	volumesToDetach map[string]volumeToDetach, pvcsNotDetached map[string]error,
	volumeNamesInSpec map[string]string, unresolvedSpecPVCs map[string]error,
	unmappedVolumesOnVM map[string]bool) staleEntryScan {
	log := logger.GetLogger(ctx)

	// Entries of disks being detached are not stale. They are matched by volumeID. Two exceptions
	// are matched by PVC name instead: PVCs whose detach did not complete (their volumeID is not
	// known), and entries that have no CnsVolumeID.
	pvcsOfVolumesToDetach := make(map[string]bool)
	for _, volume := range volumesToDetach {
		if volume.pvc != "" {
			pvcsOfVolumesToDetach[volume.pvc] = true
		}
	}
	pvcsInSpec := make(map[string]bool)
	for _, pvc := range volumeNamesInSpec {
		pvcsInSpec[pvc] = true
	}

	scan := staleEntryScan{staleEntries: make(map[string][]string)}
	for _, volumeStatus := range instance.Status.VolumeStatus {
		pvc := volumeStatus.PersistentVolumeClaim.ClaimName
		// The entry is current if spec still has this volume name for this PVC. If spec now uses the
		// name for a different PVC, the entry belongs to the old PVC and may be stale.
		if specPVC, existsInSpec := volumeNamesInSpec[volumeStatus.Name]; existsInSpec && specPVC == pvc {
			continue
		}
		// The entry's name is not in spec for its PVC (the PVC itself may still be in spec under
		// another volume name, see pvcsInSpec below). Keep it if its disk is being detached.
		// The entry may have been written with the volume ID as the PV handle spells it, while the
		// maps are keyed by the VM's (canonical) IDs.
		entryVolumeID := common.CanonicalVolumeID(volumeStatus.PersistentVolumeClaim.CnsVolumeID)
		_, detaching := volumesToDetach[entryVolumeID]
		_, pvcNotDetached := pvcsNotDetached[pvc]
		if detaching || pvcNotDetached || (entryVolumeID == "" && pvcsOfVolumesToDetach[pvc]) {
			continue
		}
		if _, unresolved := unresolvedSpecPVCs[pvc]; unresolved {
			log.Infof("Keeping status entry %s of PVC %s, as the volumeID of the PVC could not be found",
				volumeStatus.Name, pvc)
			continue
		}
		// Check this before the spec PVC check below: a disk that is still attached must be looked at
		// even if its PVC name is now in spec for another disk.
		if unmappedVolumesOnVM[entryVolumeID] {
			scan.unmapped = append(scan.unmapped, volumeStatus)
			continue
		}
		// The PVC is still in spec under another volume name: remove the entry, but keep the PVC's
		// protection, as the PVC is still used by this VM.
		if pvcsInSpec[pvc] {
			scan.staleEntriesOfSpecPVCs = append(scan.staleEntriesOfSpecPVCs, volumeStatus.Name)
			continue
		}
		// Not in spec and not being detached: the entry is stale.
		scan.staleEntries[pvc] = append(scan.staleEntries[pvc], volumeStatus.Name)
	}
	return scan
}

// classifyUnmappedEntries decides, for each entry of an attached disk that the cache does not
// know, whether to detach the disk, wait, or leave it attached (see classifyStaleUnmappedVolume).
//
// Several entries can share a disk (e.g. its PV was rebound to another PVC name), so each entry is
// classified on its own, and the disk is detached only if every one of its entries says detach.
// The PVs are listed once for all entries (see pvLookup).
//
// It returns the disks to detach, the waiting disks (volumeID -> PVC), and the PVCs of the
// waiting disks with their errors. An orphan entry gets its error in status.
func classifyUnmappedEntries(ctx context.Context, k8sClient kubernetes.Interface,
	instance *v1alpha1.CnsNodeVMBatchAttachment, entries []v1alpha1.VolumeStatus) (
	unmappedToDetach map[string]volumeToDetach, waitingVolumes map[string]string, failedPVCs map[string]error) {
	log := logger.GetLogger(ctx)

	unmappedToDetach = make(map[string]volumeToDetach)
	waitingVolumes = make(map[string]string)
	failedPVCs = make(map[string]error)
	// detachCandidates: volumeID -> PVC of the first entry that says detach.
	detachCandidates := make(map[string]string)
	// keepAttached: disks that at least one entry says to wait for, or to leave attached.
	keepAttached := make(map[string]bool)
	pvs := newPVLookup(k8sClient)

	for _, entry := range entries {
		// Canonical, so that entries of one disk written in different spellings are classified
		// together, and the result matches the VM's IDs.
		pvc := entry.PersistentVolumeClaim.ClaimName
		volumeID := common.CanonicalVolumeID(entry.PersistentVolumeClaim.CnsVolumeID)
		action, err := classifyStaleUnmappedVolume(ctx, k8sClient, pvs, instance.Namespace, entry.Name, pvc,
			volumeID)
		switch action {
		case staleVolumeDetach:
			if _, ok := detachCandidates[volumeID]; !ok {
				detachCandidates[volumeID] = pvc
			}
		case staleVolumeOrphan:
			keepAttached[volumeID] = true
			log.Warn(err)
			updateInstanceVolumeStatus(ctx, instance, entry.Name, pvc, "", "", err,
				v1alpha1.ConditionDetached, v1alpha1.ReasonDetachFailed)
		default:
			keepAttached[volumeID] = true
			failedPVCs[pvc] = err
			waitingVolumes[volumeID] = pvc
			log.Info(err)
		}
	}

	for volumeID, pvc := range detachCandidates {
		if keepAttached[volumeID] {
			// Its entry is kept, and the disk is looked at again on the next reconcile.
			log.Infof("Not detaching volume %s of stale status entry of PVC %s, as another status entry "+
				"of the volume says to keep it attached", volumeID, pvc)
			continue
		}
		// Do not clean up the PVC: any PVC with this name now is not this disk's PVC.
		unmappedToDetach[volumeID] = volumeToDetach{pvc: pvc}
	}
	return unmappedToDetach, waitingVolumes, failedPVCs
}

// removeStaleEntriesOfSpecPVCs removes stale entries whose PVC is still in spec under another
// volume name. Their PVC is not cleaned up, as it is still used by this VM.
func removeStaleEntriesOfSpecPVCs(ctx context.Context, instance *v1alpha1.CnsNodeVMBatchAttachment,
	volumeNames []string) {
	log := logger.GetLogger(ctx)
	for _, volumeName := range volumeNames {
		log.Infof("Removing status entry %s from instance %s, as it is not in spec. Its PVC is still in "+
			"spec under another volume name, so its finalizer is not removed.", volumeName, instance.Name)
		deleteVolumeEntryFromStatus(volumeName, instance)
	}
}

// removeStaleEntriesAndCleanUpPVCs removes the stale entries of PVCs that are not in spec
// (staleEntries: PVC -> entry names), and cleans up each PVC first (this VM's used-by annotation
// and the finalizer). This covers an earlier reconcile where the detach succeeded but removing the
// finalizer failed.
//
// The PVC is not cleaned up while it still owns a disk on this VM: a disk of it is waiting (it is
// in failedPVCs), or is being detached now and the detach cleans up the PVC itself
// (pvcsCleanedUpByDetach). Its stale entries are still removed.
//
// If the cleanup fails, the entries are kept with the error, and the PVC is added to failedPVCs so
// that it is retried. Other PVCs are still cleaned up.
func removeStaleEntriesAndCleanUpPVCs(ctx context.Context, k8sClient kubernetes.Interface,
	cnsOperatorClient client.Client, instance *v1alpha1.CnsNodeVMBatchAttachment,
	staleEntries map[string][]string, pvcsCleanedUpByDetach map[string]bool, failedPVCs map[string]error) {
	log := logger.GetLogger(ctx)

	for _, pvc := range slices.Sorted(maps.Keys(staleEntries)) {
		if _, waiting := failedPVCs[pvc]; waiting || pvcsCleanedUpByDetach[pvc] {
			log.Infof("Removing stale entries %v of PVC %s from instance %s. The finalizer of the PVC is "+
				"kept, as the PVC still has a disk attached to the VM.", staleEntries[pvc], pvc, instance.Name)
			for _, volumeName := range staleEntries[pvc] {
				deleteVolumeEntryFromStatus(volumeName, instance)
			}
			continue
		}
		err := removePvcFinalizer(ctx, k8sClient, cnsOperatorClient, pvc, instance.Namespace,
			instance.Spec.InstanceUUID)
		if err != nil {
			err = fmt.Errorf("failed to remove finalizer %s from PVC %s of stale status entry: %w",
				cnsoperatortypes.CNSPvcFinalizer, pvc, err)
			log.Error(err)
			failedPVCs[pvc] = err
			for _, volumeName := range staleEntries[pvc] {
				updateInstanceVolumeStatus(ctx, instance, volumeName, pvc, "", "", err,
					v1alpha1.ConditionDetached, v1alpha1.ReasonDetachFailed)
			}
			continue
		}

		log.Infof("Status for a PVC %s found in instance %s but it is not present in Spec. "+
			"Removing its stale entries %v from instance", pvc, instance.Name, staleEntries[pvc])
		// Remove only the stale entries, not every entry of this PVC name: another disk with the
		// same PVC name may still have its ":detaching" entry.
		for _, volumeName := range staleEntries[pvc] {
			deleteVolumeEntryFromStatus(volumeName, instance)
		}
	}
}

// deleteVolumeEntriesByVolumeIDFromStatus removes every status entry whose CnsVolumeID is volumeID.
func deleteVolumeEntriesByVolumeIDFromStatus(volumeID string, instance *v1alpha1.CnsNodeVMBatchAttachment) {
	instance.Status.VolumeStatus = slices.DeleteFunc(instance.Status.VolumeStatus,
		func(e v1alpha1.VolumeStatus) bool {
			return common.SameVolumeID(e.PersistentVolumeClaim.CnsVolumeID, volumeID)
		})
}

// getVolumesToDetach returns list of volumes to detach by taking a diff of
// volumes in spec and in attachedFCDs list.
// It also returns the PVCs whose detach cannot be finished in this reconcile, with their errors.
func getVolumesToDetachForVmFromVC(ctx context.Context,
	instance *v1alpha1.CnsNodeVMBatchAttachment,
	k8sClient kubernetes.Interface,
	cnsOperatorClient client.Client,
	attachedFCDs map[string]FCDBackingDetails,
	unmappedVolumeIDs map[string]bool,
	volumeIdsInSpec map[string]FCDBackingDetails,
	volumeNamesInSpec map[string]string,
	unresolvedSpecPVCs map[string]error) detachResult {
	// Find out the volumes to detach by taking a diff between
	// the instance spec and the FCDs currently attached to the VM on vCenter.
	detach := getVolumesToDetachFromInstance(ctx, instance, k8sClient, attachedFCDs,
		volumeIdsInSpec, unresolvedSpecPVCs)
	volumesToDetach, pvcsNotDetached := detach.volumesToDetach, detach.pvcsNotDetached

	// Rename the entries of the disks being detached to ":detaching".
	var pending []pendingDetach
	for _, volumeID := range slices.Sorted(maps.Keys(volumesToDetach)) {
		pending = append(pending, pendingDetach{pvc: volumesToDetach[volumeID].pvc, volumeID: volumeID})
	}
	updatePvcStatusEntryName(ctx, instance, pending)
	// The disks behind pvcsNotDetached are not renamed: whether they are detached is only decided
	// once their PVC can be read (e.g. the legacy-attach check may still skip them). Their entries keep
	// their names, and only the entries of that disk (by volumeID) get the error. Another disk with
	// the same PVC name is not touched. A disk without an entry only has its error in Ready.
	for _, volumeID := range slices.Sorted(maps.Keys(detach.volumesNotDetached)) {
		// Use the disk's own error, not the PVC's, which may name another disk with the same PVC name.
		// No PVC: do not fall back to an entry found by PVC name, which may be another disk's.
		markDetachFailed(ctx, instance, volumeID, volumeToDetach{}, detach.volumeErrsNotDetached[volumeID],
			v1alpha1.ReasonDetachFailed)
	}

	// All attached disks the cache does not know: those filtered out when listing the VM's disks,
	// plus those whose PVC disappeared from the cache after that.
	unmappedVolumesOnVM := maps.Clone(unmappedVolumeIDs)
	if unmappedVolumesOnVM == nil {
		unmappedVolumesOnVM = make(map[string]bool)
	}
	for volumeID := range detach.unknownVolumes {
		unmappedVolumesOnVM[volumeID] = true
	}

	// Clean up entries left over from earlier reconciles.
	pvcsStaleEntryNotRemoved, waitingVolumes, unmappedToDetach := removeStaleEntriesFromInstanceStatus(ctx,
		k8sClient, cnsOperatorClient, instance, volumesToDetach, pvcsNotDetached, volumeNamesInSpec,
		unresolvedSpecPVCs, unmappedVolumesOnVM)
	// Also detach the disks of deleted PVCs that the stale-entry check found.
	maps.Copy(volumesToDetach, unmappedToDetach)

	// A PVC whose stale entry could not be cleaned up has not finished detaching either.
	for pvc, err := range pvcsStaleEntryNotRemoved {
		pvcsNotDetached[pvc] = err
	}
	// Disks kept waiting for the cache are recorded by volumeID, so that they hold back only an
	// attach of that disk (or into its slot), not the attach of another disk with the same PVC name.
	// They are added after the entries were renamed and given their errors above: a waiting disk
	// keeps its entry as it is.
	volumesNotDetached := detach.volumesNotDetached
	maps.Copy(volumesNotDetached, waitingVolumes)
	return detachResult{volumesToDetach: volumesToDetach, pvcsNotDetached: pvcsNotDetached,
		volumesNotDetached: volumesNotDetached, volumeErrsNotDetached: detach.volumeErrsNotDetached,
		unknownVolumes: detach.unknownVolumes}
}

// pendingDetach is a disk waiting to be detached and the PVC it was attached for. volumeID is
// always set, as only disks with a known volumeID are detached. pvc can be empty if it is not known.
type pendingDetach struct {
	pvc      string
	volumeID string
}

// updatePvcStatusEntryName renames the status entries of disks being detached to a new, unique name
// that ends with ":detaching". The name is made unique through detachingEntryName, e.g.
// "<name>:detaching", or "<name>:<pvc>:detaching" if that is already used by another entry.
// This is required to avoid the case where disk-1 was associated with pvc-1 and got attached.
// disk-1 is then associated with pvc-2.
// This means, PVC-1 should get detached and PVC-2 should get attached to the VM.
// But they both have the same entry in the status which is wrong. By adding the suffix,
// the volume name entry for the PVC getting detached becomes unique.
//
// Which entries belong to a disk: those whose CnsVolumeID is the disk, plus entries of its PVC
// that have no CnsVolumeID. An entry that is the PVC's spec entry (same name and PVC as in spec) is
// matched only by its CnsVolumeID, as without one it may belong to a recreated PVC of the same name.
// Every pending detach has its volumeID, as only disks with a known volumeID are detached. A disk
// whose volumeID is unknown is not detached, so its entries are never renamed here.
//
// Entries of the same PVC name but for a different disk are not renamed. Example:
//   - PVC data (vol-old) is attached as disk-1. data is deleted and recreated (vol-new), and
//     vol-new is attached as disk-1 too. Status: disk-1 (data, vol-new).
//   - Now vol-old is detached. Renaming disk-1 would wrongly mark vol-new as detaching.
//   - So disk-1 stays as it is, and vol-old gets its own new ":detaching" entry.
//
// If the disk already has a ":detaching" entry from an earlier attempt, nothing else is renamed.
func updatePvcStatusEntryName(ctx context.Context,
	instance *v1alpha1.CnsNodeVMBatchAttachment, pending []pendingDetach) {
	log := logger.GetLogger(ctx)

	for _, p := range pending {
		isEntryOfVolume := func(e v1alpha1.VolumeStatus) bool {
			entryVolumeID := e.PersistentVolumeClaim.CnsVolumeID
			// Defensive: volumeID is always set today. Without this check, an empty volumeID would
			// match every entry that has no CnsVolumeID.
			if p.volumeID != "" && common.SameVolumeID(entryVolumeID, p.volumeID) {
				return true
			}
			// An entry matched by PVC name only is never the PVC's spec entry: if the PVC was
			// recreated, that entry is the new PVC's (e.g. written while it was not bound yet).
			return p.pvc != "" && e.PersistentVolumeClaim.ClaimName == p.pvc &&
				entryVolumeID == "" && !isSpecEntryOfPVC(instance, e.Name, p.pvc)
		}

		hasEntry := false
		alreadyDetaching := false
		// entryOfOtherVolume: an entry with the same PVC name but for a different disk.
		entryOfOtherVolume := ""
		for _, e := range instance.Status.VolumeStatus {
			if isEntryOfVolume(e) {
				hasEntry = true
				alreadyDetaching = alreadyDetaching || strings.HasSuffix(e.Name, detachSuffix)
			} else if p.pvc != "" && e.PersistentVolumeClaim.ClaimName == p.pvc {
				entryOfOtherVolume = e.Name
			}
		}

		// No entry belongs to this disk.
		if !hasEntry {
			// No entry of its PVC either (e.g. a disk attached out of band, or detached by volumeID
			// with no PVC): there is nothing to rename and no other entry its errors could end up
			// on. The disk is still detached; a failure only shows in Ready. No entry is added: it
			// would have no name to base it on, and VM Operator would show a volume it never knew.
			if entryOfOtherVolume == "" {
				continue
			}
			// Another disk with the same PVC name has an entry (e.g. the live entry of a recreated
			// PVC). Do not rename that entry. Give this disk its own ":detaching" entry with its
			// volumeID instead, so its detach errors (matched by volumeID) do not end up on the
			// other disk's entry.
			name := detachingEntryName(instance, entryOfOtherVolume, p.pvc)
			log.Infof("Adding status entry %s for volume %s of PVC %s being detached", name, p.volumeID, p.pvc)
			instance.Status.VolumeStatus = append(instance.Status.VolumeStatus, v1alpha1.VolumeStatus{
				Name: name,
				PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
					ClaimName:   p.pvc,
					CnsVolumeID: p.volumeID,
					Conditions:  []metav1.Condition{},
				},
			})
			continue
		}
		if alreadyDetaching {
			log.Infof("Volume %s of PVC %s already has a status entry with suffix %s. Not renaming its "+
				"other entries.", p.volumeID, p.pvc, detachSuffix)
			continue
		}

		for i := range instance.Status.VolumeStatus {
			e := instance.Status.VolumeStatus[i]
			if !isEntryOfVolume(e) {
				continue
			}
			// The name must be unique: another disk may already have "<name>:detaching", e.g. an
			// earlier PVC of this volume name whose detach has not completed. status.volumes is
			// keyed by name, so a duplicate would make every status update fail.
			newVolumeName := detachingEntryName(instance, e.Name, e.PersistentVolumeClaim.ClaimName)
			instance.Status.VolumeStatus[i].Name = newVolumeName
			log.Infof("Updating status name entry to %s for detaching volume %s of PVC %s",
				newVolumeName, p.volumeID, e.PersistentVolumeClaim.ClaimName)
		}
	}
}

// updateInstanceStatus updates the given nodevmbatchattachment instance's status.
func updateInstanceStatus(ctx context.Context, cnsoperatorclient client.Client,
	instance *v1alpha1.CnsNodeVMBatchAttachment) error {
	log := logger.GetLogger(ctx)
	err := cnsoperatorclient.Status().Update(ctx, instance)
	if err != nil {
		log.Errorf("failed to update CnsNodeVMBatchAttachment instance: %q on namespace: %q. Error: %+v",
			instance.Name, instance.Namespace, err)
		return err
	}
	return nil
}

// deleteVolumeFromStatus is called after the disk volumeID of PVC pvc was detached. It removes the
// status entries of that disk, and nothing else.
//
// An entry is removed if:
//   - its CnsVolumeID is volumeID, or
//   - it has no CnsVolumeID, is for pvc, and is not pvc's entry in spec. (Such an entry was written
//     before the volumeID was known, e.g. a failed detach of pvc. pvc's spec entry is kept, as it is
//     for a new attach of pvc.)
//
// An entry for pvc with a different CnsVolumeID is kept: it is for another disk that has the same
// PVC name (e.g. the disk of an earlier PVC with that name), which may still be attached.
func deleteVolumeFromStatus(pvc, volumeID string, instance *v1alpha1.CnsNodeVMBatchAttachment) {
	instance.Status.VolumeStatus = slices.DeleteFunc(instance.Status.VolumeStatus,
		func(e v1alpha1.VolumeStatus) bool {
			if e.PersistentVolumeClaim.CnsVolumeID != "" {
				return common.SameVolumeID(e.PersistentVolumeClaim.CnsVolumeID, volumeID)
			}
			return e.PersistentVolumeClaim.ClaimName == pvc && !isSpecEntryOfPVC(instance, e.Name, pvc)
		})
}

// isSpecEntryOfPVC returns true if the spec has a volume named name for pvc. Such an entry, if it
// has no CnsVolumeID, may belong to a recreated PVC of the same name that is not attached yet, so
// it must not be matched to an old disk of that PVC name by the name alone.
func isSpecEntryOfPVC(instance *v1alpha1.CnsNodeVMBatchAttachment, name, pvc string) bool {
	for _, volume := range instance.Spec.Volumes {
		if volume.Name == name && volume.PersistentVolumeClaim.ClaimName == pvc {
			return true
		}
	}
	return false
}

// pvcBoundToOtherVolume returns true if the PVC with this name is bound to a different volume than
// volumeID. That means volumeID's PVC was deleted and a new PVC was created with the same name, so
// the new PVC must not be changed because of volumeID. It returns false if the PVC or volumeID's PV
// is not known.
func pvcBoundToOtherVolume(ctx context.Context, k8sClient kubernetes.Interface,
	pvcName, namespace, volumeID string) bool {
	pvc, err := commonco.ContainerOrchestratorUtility.GetPvcObjectByName(ctx, pvcName, namespace)
	if apierrors.IsNotFound(err) {
		pvc, err = k8sClient.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pvcName, metav1.GetOptions{})
	}
	if err != nil {
		return false
	}
	return pvcObjBoundToOtherVolume(pvc, volumeID)
}

// pvcObjBoundToOtherVolume is pvcBoundToOtherVolume for a PVC object you already have.
func pvcObjBoundToOtherVolume(pvc *v1.PersistentVolumeClaim, volumeID string) bool {
	if pvc == nil || pvc.Spec.VolumeName == "" {
		return false
	}
	pvName, ok := commonco.ContainerOrchestratorUtility.GetPVNameFromCSIVolumeID(volumeID)
	if !ok || pvName == "" {
		return false
	}
	return pvc.Spec.VolumeName != pvName
}

// deleteVolumeEntryFromStatus removes the status entry with this volume name.
func deleteVolumeEntryFromStatus(volumeName string, instance *v1alpha1.CnsNodeVMBatchAttachment) {
	instance.Status.VolumeStatus = slices.DeleteFunc(instance.Status.VolumeStatus,
		func(e v1alpha1.VolumeStatus) bool {
			return e.Name == volumeName
		})
}

// specVolumeMaps are lookup tables built from the instance spec.
type specVolumeMaps struct {
	// volumeIdsInSpec: volumeID -> backing the spec asks for.
	volumeIdsInSpec map[string]FCDBackingDetails
	// volumeNamesInSpec: volume name -> PVC, including unresolved PVCs.
	volumeNamesInSpec map[string]string
	// pvcNameToVolumeIDInSpec: PVC -> volumeID.
	pvcNameToVolumeIDInSpec map[string]string
	// unresolvedPVCs: PVC -> error, for PVCs whose volumeID could not be found.
	unresolvedPVCs map[string]error
}

// getVolumeMetadataMaps returns the volumes in instance spec.
// It returns four maps:
// 1. volumeID to FCD backing details
// 2. VolumeName to PVC name
// 3. PVC name to volumeID
// 4. PVC name to error, for the PVCs whose volumeID could not be found
// A PVC whose volumeID cannot be found (it does not exist, or is not bound yet) is left out of maps
// 1 and 3, so the other volumes can still be handled. It is kept in map 2, so its status entry is
// not mistaken for a stale one.
func getVolumeMetadataMaps(ctx context.Context,
	instance *v1alpha1.CnsNodeVMBatchAttachment) specVolumeMaps {
	log := logger.GetLogger(ctx)

	volumeIdsInSpec := make(map[string]FCDBackingDetails)
	volumeNamesInSpec := make(map[string]string)
	pvcNameToVolumeIDInSpec := make(map[string]string)
	unresolvedPVCs := make(map[string]error)
	for _, volume := range instance.Spec.Volumes {
		volumeNamesInSpec[volume.Name] = volume.PersistentVolumeClaim.ClaimName
		volumeId, ok := commonco.ContainerOrchestratorUtility.GetVolumeIDFromPVCName(
			instance.Namespace, volume.PersistentVolumeClaim.ClaimName)
		if !ok {
			err := &unresolvedPVCError{pvc: volume.PersistentVolumeClaim.ClaimName}
			log.Error(err)
			unresolvedPVCs[volume.PersistentVolumeClaim.ClaimName] = err
			continue
		}
		volumeIdsInSpec[common.CanonicalVolumeID(volumeId)] = FCDBackingDetails{
			ControllerKey: *volume.PersistentVolumeClaim.ControllerKey,
			UnitNumber:    *volume.PersistentVolumeClaim.UnitNumber,
			SharingMode:   string(volume.PersistentVolumeClaim.SharingMode),
			DiskMode:      string(volume.PersistentVolumeClaim.DiskMode)}
		pvcNameToVolumeIDInSpec[volume.PersistentVolumeClaim.ClaimName] = volumeId
	}
	return specVolumeMaps{volumeIdsInSpec: volumeIdsInSpec, volumeNamesInSpec: volumeNamesInSpec,
		pvcNameToVolumeIDInSpec: pvcNameToVolumeIDInSpec, unresolvedPVCs: unresolvedPVCs}
}

// unresolvedPVCError is the error for a spec PVC whose volumeID cannot be found, for example because
// the PVC is not bound yet. Do not change its text: VM Operator looks for "failed to find volumeID for
// PVC" in the condition messages.
type unresolvedPVCError struct {
	pvc string
}

func (e *unresolvedPVCError) Error() string {
	return "failed to find volumeID for PVC " + e.pvc
}

// unresolvedPVCErrors returns the unresolvedPVCErrors in err, which may be joined with errors.Join, and
// whether err holds nothing else. A nil err holds nothing else.
func unresolvedPVCErrors(err error) ([]*unresolvedPVCError, bool) {
	if err == nil {
		return nil, true
	}
	if e, ok := err.(*unresolvedPVCError); ok {
		return []*unresolvedPVCError{e}, true
	}
	joined, ok := err.(interface{ Unwrap() []error })
	if !ok {
		return nil, false
	}
	var found []*unresolvedPVCError
	only := true
	for _, e := range joined.Unwrap() {
		inner, innerOnly := unresolvedPVCErrors(e)
		found = append(found, inner...)
		only = only && innerOnly
	}
	return found, only
}

// onlyUnresolvedPVCsPending returns true, and the error to record on the instance, when, according to
// the spec and the status, the only thing left to do for the instance is to wait for PVCs whose
// volumeID cannot be found yet (for example a boot disk PVC that VM Operator added to the spec and that
// is not bound yet). That is the case when
//   - at least one PVC in the spec is unresolved,
//   - every other PVC in the spec is attached according to its status entry (same volume name and PVC),
//     and that entry is for the volume the PVC resolves to now (the PVC was not recreated), and
//   - every status entry is for a volume name and PVC that are in the spec. Any other entry still needs
//     a detach, including an entry for a volume name the spec now gives to another PVC.
//
// The status does not show everything the full reconcile checks, for example the backing of an attached
// disk or disks on the VM that the status does not know. The caller therefore only relies on this after
// a full reconcile of the same generation (see canSkipFullReconcile).
func onlyUnresolvedPVCsPending(ctx context.Context,
	instance *v1alpha1.CnsNodeVMBatchAttachment) (bool, error) {
	// This runs before getVmObject, so it must not touch the parts of the spec that are only
	// guaranteed to be set further into the reconcile. It deliberately does not call
	// getVolumeMetadataMaps, which dereferences ControllerKey and UnitNumber.
	unresolvedPVCs := make(map[string]error)
	for _, volume := range instance.Spec.Volumes {
		pvcName := volume.PersistentVolumeClaim.ClaimName
		volumeID, ok := commonco.ContainerOrchestratorUtility.GetVolumeIDFromPVCName(instance.Namespace, pvcName)
		if !ok {
			unresolvedPVCs[pvcName] = &unresolvedPVCError{pvc: pvcName}
			continue
		}
		// A PVC that resolves but is not attached yet, or whose PVC was recreated and now resolves to
		// another volume, is real work; run the full reconcile.
		if !isAttachedInStatusAs(instance, volume.Name, pvcName, volumeID) {
			return false, nil
		}
	}
	if len(unresolvedPVCs) == 0 {
		return false, nil
	}
	// A status entry whose volume name and PVC are not in the spec still needs a detach.
	for i := range instance.Status.VolumeStatus {
		entry := &instance.Status.VolumeStatus[i]
		if !isSpecEntryOfPVC(instance, entry.Name, entry.PersistentVolumeClaim.ClaimName) {
			return false, nil
		}
	}
	// Sort so the joined message is stable across retries; it is written to a condition.
	errs := make([]error, 0, len(unresolvedPVCs))
	for _, pvcName := range slices.Sorted(maps.Keys(unresolvedPVCs)) {
		errs = append(errs, unresolvedPVCs[pvcName])
	}
	return true, errors.Join(errs...)
}

// isAttachedInStatusAs returns true if the status entry of volume name and pvc is Attached=True and is
// for volumeID.
func isAttachedInStatusAs(instance *v1alpha1.CnsNodeVMBatchAttachment, name, pvc, volumeID string) bool {
	for i := range instance.Status.VolumeStatus {
		entry := &instance.Status.VolumeStatus[i]
		if entry.Name != name || entry.PersistentVolumeClaim.ClaimName != pvc {
			continue
		}
		return conditions.IsTrue(&entry.PersistentVolumeClaim, v1alpha1.ConditionAttached) &&
			common.SameVolumeID(entry.PersistentVolumeClaim.CnsVolumeID, volumeID)
	}
	return false
}

// getAllPvcsAttachedToVM is used while the instance is being deleted. It returns every disk on the
// VM whose PVC is in the instance's namespace (keyed by volumeID). Disks of other namespaces were
// not attached by this instance, so they are skipped.
//
// If several disks map to the same PVC name (e.g. the disk of a deleted PVC and the disk of a new
// PVC with the same name), we cannot tell which one the PVC is bound to. So none of them cleans up
// the PVC; removeFinalizerFromCRDInstance cleans it up after all of them are detached, if the PVC
// is in the spec or status of the instance.
func getAllPvcsAttachedToVM(ctx context.Context,
	attachedFCDList map[string]FCDBackingDetails, namespace string) map[string]volumeToDetach {
	log := logger.GetLogger(ctx)

	// volumeIDsOfPVC: PVC name -> attached disks that map to it.
	volumeIDsOfPVC := make(map[string][]string)
	for volumeID := range attachedFCDList {
		pvcName, pvcNs, found := commonco.ContainerOrchestratorUtility.GetPVCNameFromCSIVolumeID(volumeID)
		if !found {
			// The caller handles disks the cache does not know (unmappedVolumeIDs).
			log.Warnf("failed to find PVC name for volumeID %s", volumeID)
			continue
		}
		if pvcNs != namespace {
			log.Infof("Not detaching volume %s of PVC %s/%s, as the PVC is not in namespace %s",
				volumeID, pvcNs, pvcName, namespace)
			continue
		}
		volumeIDsOfPVC[pvcName] = append(volumeIDsOfPVC[pvcName], volumeID)
	}

	volumesAttachedToVM := make(map[string]volumeToDetach)
	for pvcName, volumeIDs := range volumeIDsOfPVC {
		if len(volumeIDs) > 1 {
			log.Infof("Volumes %v all map to PVC %s. Detaching them without updating the PVC.", volumeIDs, pvcName)
		}
		for _, volumeID := range volumeIDs {
			volumesAttachedToVM[volumeID] = volumeToDetach{pvc: pvcName, cleanUpPVC: len(volumeIDs) == 1}
		}
	}
	return volumesAttachedToVM
}

// listAttachedFcdsForVM returns list of FCDs (present in the K8s cluster)
// which are attached to given VM on vCenter.
// It also returns unmappedVolumeIDs: disks on the VM that CSI's volumeID-to-PVC cache does not
// know. They are either not used by this cluster, or their PV is not in the cache (yet).
func listAttachedFcdsForVM(ctx context.Context,
	vm *cnsvsphere.VirtualMachine) (attachedFCDs map[string]FCDBackingDetails,
	unmappedVolumeIDs map[string]bool, err error) {
	log := logger.GetLogger(ctx)
	attachedFCDs = make(map[string]FCDBackingDetails)
	unmappedVolumeIDs = make(map[string]bool)
	// Verify if the volume id is on the VM backing virtual disk devices.
	vmDevices, err := vm.Device(ctx)
	if err != nil {
		log.Errorf("failed to get devices from vm: %s", vm.InventoryPath)
		return attachedFCDs, unmappedVolumeIDs, err
	}
	if len(vmDevices) == 0 {
		return attachedFCDs, unmappedVolumeIDs, nil
	}
	for _, device := range vmDevices {
		virtualDisk, virtualDiskExists := device.(*vimtypes.VirtualDisk)
		if !virtualDiskExists {
			continue
		}
		if virtualDisk.VDiskId == nil {
			log.Debugf("failed to obtain virtual disk for device %+v", device)
			continue
		}

		// If the given volumeID does not exist in K8s cluster,
		// do not add it to attachedFCDs list because it is not being consumed
		// by any PVC.
		_, _, existsOnK8s := commonco.ContainerOrchestratorUtility.GetPVCNameFromCSIVolumeID(virtualDisk.VDiskId.Id)
		if !existsOnK8s {
			unmappedVolumeIDs[virtualDisk.VDiskId.Id] = true
			continue
		}

		device := virtualDisk.GetVirtualDevice()

		controllerKey := device.ControllerKey

		unitNumber := int32(-1)
		if device.UnitNumber != nil {
			unitNumber = *device.UnitNumber
		}

		var diskMode, sharingMode string
		if backing, ok := virtualDisk.Backing.(*vimtypes.VirtualDiskFlatVer2BackingInfo); ok {
			diskMode = backing.DiskMode
			sharingMode = backing.Sharing
		} else {
			log.Debugf("failed to get diskMode and sharingMode for virtual disk")
		}

		log.Debugf("Adding volume with ID %s to attachedFCDs list", virtualDisk.VDiskId.Id)
		attachedFCDs[virtualDisk.VDiskId.Id] = FCDBackingDetails{
			ControllerKey: controllerKey,
			UnitNumber:    unitNumber,
			SharingMode:   sharingMode,
			DiskMode:      diskMode}

	}
	return attachedFCDs, unmappedVolumeIDs, nil
}

// attachBatch is a CNS batch attach request, plus the lookups to map its results back to the spec.
type attachBatch struct {
	// pvcsInSpec: PVC -> volume name in spec.
	pvcsInSpec map[string]string
	// volumeIdsInSpec: volumeID -> PVC.
	volumeIdsInSpec map[string]string
	// batchAttachRequest: one attach request per volume.
	batchAttachRequest []volumes.BatchAttachRequest
	// unresolvedPVCs: PVC -> error, for PVCs left out because they could not be found or their
	// encryption state could not be determined.
	unresolvedPVCs map[string]error
	// pvcIdentities: PVC -> the PVC UID and volumeID the request was built for. It is checked again
	// when the PVC is reserved, in case the PVC was deleted and recreated in the meantime.
	pvcIdentities map[string]pvcIdentity
}

// pvcIdentity identifies the claim and the disk a batch attach request entry was built for.
type pvcIdentity struct {
	uid      types.UID
	volumeID string
}

// constructBatchAttachRequest goes through all volumes in volumes to attach list and
// constructs the batchAttach request for each of them.
// A PVC that cannot be found, or whose encryption state cannot be determined, is left out (and
// returned in unresolvedPVCs), so the others are still attached.
func constructBatchAttachRequest(ctx context.Context,
	cryptoClient crypto.Client,
	volumesToAttach map[string]string,
	instance *v1alpha1.CnsNodeVMBatchAttachment) attachBatch {
	log := logger.GetLogger(ctx)
	log.Infof("Constructing batch attach request for instance %s", instance.Name)

	batchAttachRequest := make([]volumes.BatchAttachRequest, 0)
	unresolvedPVCs := make(map[string]error)
	pvcIdentities := make(map[string]pvcIdentity)

	// Initialize these 2 maps which will be required for easy lookup later on.
	// This map has mapping of PVC to VolumeName
	pvcsInSpec := make(map[string]string)
	// This map has mapping of volumeID to PVC.
	volumeIdsInSpec := make(map[string]string)

	for pvcName, volumeID := range volumesToAttach {
		for _, volume := range instance.Spec.Volumes {
			if volume.PersistentVolumeClaim.ClaimName != pvcName {
				continue
			}

			pvcObj, err := commonco.ContainerOrchestratorUtility.GetPvcObjectByName(ctx, pvcName, instance.Namespace)
			if err != nil {
				err := fmt.Errorf("failed to find the PVC object %q in namespace %q: %w. "+
					"Verify the PVC exists and the CnsNodeVMBatchAttachment spec references a valid PVC name",
					pvcName, instance.Namespace, err)
				log.With("pvc", pvcName).With("namespace", instance.Namespace).
					Error(err)
				unresolvedPVCs[pvcName] = err
				continue
			}

			isPvcEncrypted, err := isPvcEncrypted(ctx, cryptoClient, pvcObj)
			if err != nil {
				err := fmt.Errorf("failed to determine whether PVC %q in namespace %q is encrypted: %w",
					pvcName, instance.Namespace, err)
				log.With("pvc", pvcName).With("namespace", instance.Namespace).
					Error(err)
				unresolvedPVCs[pvcName] = err
				continue
			}
			log.Infof("PVC %s has encryption enabled: %t", pvcName, isPvcEncrypted)

			// Needed later to map the batch attach results back to the spec.
			pvcsInSpec[volume.PersistentVolumeClaim.ClaimName] = volume.Name
			volumeIdsInSpec[common.CanonicalVolumeID(volumeID)] = volume.PersistentVolumeClaim.ClaimName
			pvcIdentities[pvcName] = pvcIdentity{uid: pvcObj.UID, volumeID: volumeID}

			diskBackingType := pvcObj.GetAnnotations()[common.AnnKeyBackingDiskType]
			if diskBackingType == "" {
				diskBackingType = string(cnstypes.CnsVolumeBackingTypeFlatVer2BackingInfo)
			}
			log.Infof("Setting backing disk type to %s for PVC %s", diskBackingType, pvcName)

			// Populate values for attach request.
			currentBatchAttachRequest := volumes.BatchAttachRequest{
				VolumeID:        volumeID,
				SharingMode:     string(volume.PersistentVolumeClaim.SharingMode),
				DiskMode:        string(volume.PersistentVolumeClaim.DiskMode),
				ControllerKey:   volume.PersistentVolumeClaim.ControllerKey,
				UnitNumber:      volume.PersistentVolumeClaim.UnitNumber,
				BackingType:     diskBackingType,
				VolumeEncrypted: &isPvcEncrypted,
			}
			batchAttachRequest = append(batchAttachRequest, currentBatchAttachRequest)
		}
	}
	return attachBatch{pvcsInSpec: pvcsInSpec, volumeIdsInSpec: volumeIdsInSpec,
		batchAttachRequest: batchAttachRequest, unresolvedPVCs: unresolvedPVCs, pvcIdentities: pvcIdentities}
}

// getPvcsFromSpecAndStatus returns all the PVCs in spec as well as in status of the given instance.
func getPvcsFromSpecAndStatus(ctx context.Context,
	instance *v1alpha1.CnsNodeVMBatchAttachment) map[string]string {

	listOfPvcsToRemoveFinalzer := make(map[string]string, 0)

	for _, volume := range instance.Spec.Volumes {
		listOfPvcsToRemoveFinalzer[volume.PersistentVolumeClaim.ClaimName] = volume.Name
	}
	for _, volume := range instance.Status.VolumeStatus {
		listOfPvcsToRemoveFinalzer[volume.PersistentVolumeClaim.ClaimName] = volume.Name
	}
	return listOfPvcsToRemoveFinalzer
}

// isPvcEncrypted returns true if the PVC has the csi.vsphere.encryption-class annotation and
// the storage policy backing its volume supports encryption.
//
// The annotation alone does not mean the volume is encrypted: it can be set on a PVC whose
// storage policy does not encrypt, ahead of a change to one that does, and has no effect
// until then. See crypto.IsEncryptedStoragePolicyForPVC for which policy is used.
func isPvcEncrypted(ctx context.Context, cryptoClient crypto.Client,
	pvc *v1.PersistentVolumeClaim) (bool, error) {
	if crypto.GetEncryptionClassNameForPVC(pvc) == "" {
		return false, nil
	}

	// The capability is only consulted for PVCs that have a VolumeAttributesClass set.
	vacPolicyMutabilityEnabled := pvc.Spec.VolumeAttributesClassName != nil &&
		commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.VMPVCStoragePolicyMutability)

	encrypted, _, _, err := crypto.IsEncryptedStoragePolicyForPVC(
		ctx, cryptoClient, cryptoClient, pvc, vacPolicyMutabilityEnabled)
	// A missing VolumeAttributesClass means there is no encryption policy on the volume.
	return encrypted, client.IgnoreNotFound(err)
}

// getVmObject find the VM object on vCenter.
// If VM retrieval from vCenter fails with NotFound error,
// then it is not considered an error because VM CR is probably being deleted.
func getVmObject(ctx context.Context, vmOperatorClient client.Client, configInfo *config.ConfigurationInfo,
	instance *v1alpha1.CnsNodeVMBatchAttachment) (*cnsvsphere.VirtualMachine, error) {
	log := logger.GetLogger(ctx)

	// Get vm from vCenter.
	vm, err := GetVMFromVcenter(ctx, instance.Spec.InstanceUUID, configInfo)
	if err != nil {
		if err == cnsvsphere.ErrVMNotFound {
			log.Infof("VM %s not found on VC", instance.Spec.InstanceUUID)
			moRef, err := getVmUniqueID(ctx, vmOperatorClient, instance)
			if err != nil || moRef == "" {
				return nil, err
			}
			return GetVMFromVcenterByMoRef(ctx, instance.Spec.InstanceUUID, moRef, configInfo)
		}
		return nil, err
	}

	log.Infof("Obtained VM object for VM %s from VC", vm.UUID)
	return vm, nil
}

func getVMFromVcenterByMoRef(ctx context.Context, instanceUUID, vmMoRef string,
	configInfo *config.ConfigurationInfo) (*cnsvsphere.VirtualMachine, error) {
	vc, err := cnsoperatorutil.GetConnectedVirtualCenter(ctx, configInfo)
	if err != nil {
		return nil, err
	}
	return common.GetSavedAttachmentVM(ctx, vc, map[string]string{
		common.AttributeVmMoRef:             vmMoRef,
		common.AttributeVmUUID:              instanceUUID,
		common.AttributeVCenterInstanceUUID: vc.Client.ServiceContent.About.InstanceUuid,
	}, true)
}

func getVmUniqueID(ctx context.Context, vmOperatorClient client.Client,
	instance *v1alpha1.CnsNodeVMBatchAttachment) (string, error) {
	vm := &vmoperatortypes.VirtualMachine{}
	if err := vmOperatorClient.Get(ctx, types.NamespacedName{Name: instance.Name, Namespace: instance.Namespace},
		vm); err != nil {
		return "", client.IgnoreNotFound(err)
	}
	for _, owner := range instance.OwnerReferences {
		if owner.UID == vm.UID {
			return vm.Status.UniqueID, nil
		}
	}
	return "", nil
}

// getVolumesToAttachAndDetach returns what to attach (PVC -> volumeID) and what to detach
// (volumeID -> disk).
//
// A PVC that cannot be handled now (for example it does not exist or is not bound) is left out of
// both, so the rest still go ahead. Its error is recorded in its status and returned in volumeErr,
// so the reconcile retries it.
//
// err is only returned when the lists cannot be built at all.
func getVolumesToAttachAndDetach(ctx context.Context, instance *v1alpha1.CnsNodeVMBatchAttachment,
	vm *cnsvsphere.VirtualMachine, k8sClient kubernetes.Interface,
	cnsOperatorClient client.Client) (pvcsToAttach map[string]string,
	volumesToDetach map[string]volumeToDetach, attachedFCDs map[string]FCDBackingDetails,
	volumeErr error, err error) {
	pvcsToAttach, volumesToDetach, attachedFCDs, _, volumeErr, err = getVolumesToAttachAndDetachWithDisksOnVM(
		ctx, instance, vm, k8sClient, cnsOperatorClient)
	return pvcsToAttach, volumesToDetach, attachedFCDs, volumeErr, err
}

// getVolumesToAttachAndDetachWithDisksOnVM is getVolumesToAttachAndDetach that also returns
// disksOnVM.
func getVolumesToAttachAndDetachWithDisksOnVM(ctx context.Context, instance *v1alpha1.CnsNodeVMBatchAttachment,
	vm *cnsvsphere.VirtualMachine, k8sClient kubernetes.Interface,
	cnsOperatorClient client.Client) (pvcsToAttach map[string]string,
	volumesToDetach map[string]volumeToDetach, attachedFCDs map[string]FCDBackingDetails,
	disksOnVM map[string]bool, volumeErr error, err error) {
	log := logger.GetLogger(ctx)

	pvcsToAttach = make(map[string]string, 0)

	// Query vCenter to find the list of FCDs which are attached to the VM.
	attachedFcdList, unmappedVolumeIDs, err := listAttachedFcdsForVMFn(ctx, vm)
	if err != nil {
		log.Errorf("failed to find the FCDs attached to VM %s. Err: %s", vm, err)
		return map[string]string{}, map[string]volumeToDetach{}, nil, nil, nil, err
	}
	log.Infof("List of attached FCDs %+v to VM %s", attachedFcdList, instance.Spec.InstanceUUID)
	disksOnVM = make(map[string]bool, len(attachedFcdList)+len(unmappedVolumeIDs))
	// Keyed canonically, as volume IDs may be spelled in either case.
	for volumeID := range attachedFcdList {
		disksOnVM[common.CanonicalVolumeID(volumeID)] = true
	}
	for volumeID := range unmappedVolumeIDs {
		disksOnVM[common.CanonicalVolumeID(volumeID)] = true
	}

	if instance.DeletionTimestamp != nil {
		log.Debugf("Instance %s is being deleted, adding all volumes attached to the VM to volumesToDetach list.",
			instance.Name)
		volumesToDetach = getAllPvcsAttachedToVM(ctx, attachedFcdList, instance.Namespace)
		// Also detach disks the cache does not know, but only if they belong to this instance (see
		// isUnmappedVolumeOfInstance). Detaching keeps the disk's data. No PVC is known for these
		// disks, so the detach does not clean up any PVC (see detachVolumes).
		// A disk whose PV could not be looked up is left attached for now, and its error is
		// returned, so that the deletion is not finished without it and the reconcile retries.
		pvs := newPVLookup(k8sClient)
		var lookupErr error
		for _, volumeID := range slices.Sorted(maps.Keys(unmappedVolumeIDs)) {
			ours, err := isUnmappedVolumeOfInstance(ctx, pvs, instance, volumeID)
			if err != nil {
				log.Warn(err)
				lookupErr = errors.Join(lookupErr, err)
				continue
			}
			if !ours {
				continue
			}
			log.Infof("Detaching volume %s, for which no PVC is known, as instance %s is being deleted",
				volumeID, instance.Name)
			volumesToDetach[volumeID] = volumeToDetach{}
		}
		log.Debugf("Volumes to detach list %+v for instance %s", volumesToDetach, instance.Name)
		return pvcsToAttach, volumesToDetach, attachedFcdList, disksOnVM, lookupErr, nil
	}

	// Get all PVCs and their corresponding volumeID mapping from instance spec.
	specVolumes := getVolumeMetadataMaps(ctx, instance)
	volumeIdsInSpec, volumeNamesInSpec, pvcNameToVolumeIDInSpec, unresolvedSpecPVCs := specVolumes.volumeIdsInSpec,
		specVolumes.volumeNamesInSpec, specVolumes.pvcNameToVolumeIDInSpec, specVolumes.unresolvedPVCs

	// Find the volumes to detach from the vCenter.
	detach := getVolumesToDetach(ctx, k8sClient, cnsOperatorClient,
		instance, vm, attachedFcdList, unmappedVolumeIDs, volumeIdsInSpec, volumeNamesInSpec, unresolvedSpecPVCs)
	volumesToDetach, pvcsNotDetached, unknownVolumes := detach.volumesToDetach, detach.pvcsNotDetached,
		detach.unknownVolumes
	// PVC -> volumeIDs of its disks that could not be detached, where the disk is known.
	volumeIDsNotDetachedOfPVC := make(map[string]map[string]bool)
	for volumeID, pvc := range detach.volumesNotDetached {
		if volumeIDsNotDetachedOfPVC[pvc] == nil {
			volumeIDsNotDetachedOfPVC[pvc] = make(map[string]bool)
		}
		volumeIDsNotDetachedOfPVC[pvc][common.CanonicalVolumeID(volumeID)] = true
	}

	// Find the volumes to attach from the vCenter.
	pvcsToAttach = getVolumesToAttach(ctx, instance,
		attachedFcdList, volumeIdsInSpec, pvcNameToVolumeIDInSpec)

	for _, pvc := range slices.Sorted(maps.Keys(unresolvedSpecPVCs)) {
		volumeErr = errors.Join(volumeErr, unresolvedSpecPVCs[pvc])
		// An attached PVC can be unresolvable for a short time, e.g. while the cache fills after a
		// restart. Its disk stays attached, so keep Attached=True. Marking it failed would block the
		// VM's power-on in VM Operator and make the next reconcile attach it again. The error still
		// goes into the Ready condition, where VM Operator looks for the cache-miss text.
		if isPvcAttachedInStatus(instance, pvc) {
			log.Infof("Keeping Attached status of PVC %s, as its volume is not detached although its "+
				"volumeID could not be found", pvc)
			continue
		}
		markAttachFailed(ctx, instance, pvc, "", unresolvedSpecPVCs[pvc])
	}
	// PVCs whose detach did not finish (their errors are already in status).
	for _, pvc := range slices.Sorted(maps.Keys(pvcsNotDetached)) {
		volumeErr = errors.Join(volumeErr, pvcsNotDetached[pvc])
		// Do not attach such a PVC now. If its disk is still attached with the old backing, it
		// cannot be attached with the new one. And if only the finalizer removal failed, the next
		// reconcile retries it, which would strip the finalizer from a PVC we just attached.
		//
		// If the disks that could not be detached are known, skip the attach only if it is one of
		// them, or if one of them is still in the slot (controller and unit) where the PVC is to be
		// attached. The disk of another PVC with the same name (e.g. a deleted one) must not block
		// the attach, unless it is in the way.
		if volumeID, ok := pvcsToAttach[pvc]; ok {
			failedIDs := volumeIDsNotDetachedOfPVC[pvc]
			// volumeID is spelled as the PV handle; failedIDs and volumeIdsInSpec are keyed canonically.
			canonicalID := common.CanonicalVolumeID(volumeID)
			// The disk that blocks the attach, or "" if the failed disks are not known.
			blocking := ""
			if failedIDs[canonicalID] {
				blocking = canonicalID
			} else if len(failedIDs) > 0 {
				blocking = failedDiskInSlot(volumeIdsInSpec[canonicalID], failedIDs, attachedFcdList)
				if blocking == "" {
					continue
				}
			}
			log.Infof("Skipping attach for PVC %s as its detach did not complete", pvc)
			delete(pvcsToAttach, pvc)
			if failedIDs[canonicalID] {
				// The disk to attach is the one that could not be detached: it is still attached
				// (with its old backing). Its entry already has the error and must keep showing it as
				// attached, so do not mark its attach as failed.
				continue
			}
			// Name the error of the disk that blocks the attach, if it has its own.
			blockingErr := pvcsNotDetached[pvc]
			if err, ok := detach.volumeErrsNotDetached[blocking]; ok && blocking != "" {
				blockingErr = err
			}
			markAttachFailed(ctx, instance, pvc, volumeID,
				skippedAttachError(pvc, volumeID, blocking, blockingErr))
		}
	}
	// Attached disks whose PVC could not be found have no status entry for their error. Their error
	// only makes the reconcile retry, so they are looked at again.
	for _, volumeID := range slices.Sorted(maps.Keys(unknownVolumes)) {
		volumeErr = errors.Join(volumeErr, unknownVolumes[volumeID])
	}
	return pvcsToAttach, volumesToDetach, attachedFcdList, disksOnVM, volumeErr, nil
}

// getVolumesToDetach queries vCenter to find the list of FCDs
// which have to be detached from the VM.
func getVolumesToDetach(ctx context.Context,
	k8sClient kubernetes.Interface,
	cnsOperatorClient client.Client,
	instance *v1alpha1.CnsNodeVMBatchAttachment,
	vm *cnsvsphere.VirtualMachine, attachedFcdList map[string]FCDBackingDetails,
	unmappedVolumeIDs map[string]bool,
	volumeIdsInSpec map[string]FCDBackingDetails, volumeNamesInSpec map[string]string,
	unresolvedSpecPVCs map[string]error) detachResult {
	// Find volumes to be detached from the VM by takinga diff with FCDs attached to VM on vCenter.
	return getVolumesToDetachForVmFromVC(ctx, instance, k8sClient,
		cnsOperatorClient, attachedFcdList, unmappedVolumeIDs, volumeIdsInSpec, volumeNamesInSpec, unresolvedSpecPVCs)
}

// pvcHasUsedByAnnotaion goes through all annotations on the PVC to find out if the PVC is used by any VM or not.
func pvcHasUsedByAnnotaion(ctx context.Context, pvc *v1.PersistentVolumeClaim) bool {
	log := logger.GetLogger(ctx)

	if pvc.Annotations == nil {
		log.Infof("No annotation found on PVC %s", pvc.Name)
		return false
	}

	for key := range pvc.Annotations {
		if strings.HasPrefix(key, cnsoperatortypes.UsedByVMAnnotationPrefix) {
			log.Infof("Annotation with prefix %s found on PVC %s", cnsoperatortypes.UsedByVMAnnotationPrefix, pvc.Name)
			return true
		}
	}

	log.Infof("PVC %s does not contain any annotations with prefix %s",
		pvc.Name, cnsoperatortypes.UsedByVMAnnotationPrefix)
	return false
}

// errPvcBeingDeleted is returned by reservePvcForAttach for a PVC that is being deleted.
var errPvcBeingDeleted = errors.New("PVC is being deleted")

// errPvcChanged is returned by reservePvcForAttach when the PVC is no longer the one the attach
// request was built for, for example because it was deleted and recreated with the same name.
var errPvcChanged = errors.New("PVC no longer matches the volume to attach")

// reservePvcForAttach adds this VM's used-by annotation and the CNS PVC protection finalizer to the
// PVC in a single patch, before its disk is attached. Then the PVC cannot be deleted while an
// attach of its disk may be in flight, even if CSI crashes right after the attach.
//
// A PVC that is being deleted is not reserved, and errPvcBeingDeleted is returned, so that its disk
// is not attached.
//
// The attach request was built from the informer cache, by PVC name. So that a PVC deleted and
// recreated with the same name is not reserved in place of the one the request was built for,
// each attempt checks that the live PVC has the expected UID, and that its bound PV points back to
// that UID and has the volume handle that is going to be attached.
// If not, errPvcChanged is returned and the disk is left out of the attach.
func reservePvcForAttach(ctx context.Context, k8sClient kubernetes.Interface,
	pvcName string, namespace string, vmInstanceUUID string, want pvcIdentity) error {
	log := logger.GetLogger(ctx)

	// Acquire lock on PVC
	defer pvclock.LockPVC(ctx, namespace, pvcName)()

	annotationKey := cnsoperatortypes.UsedByVMAnnotationPrefix + vmInstanceUUID
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		pvc, err := k8sClient.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pvcName, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("failed to get PVC %s in namespace %s: %w", pvcName, namespace, err)
		}
		if pvc.DeletionTimestamp != nil {
			return fmt.Errorf("not attaching PVC %s in namespace %s: %w", pvcName, namespace, errPvcBeingDeleted)
		}
		if err := verifyPvcIdentity(ctx, pvc, want); err != nil {
			return err
		}

		_, hasAnnotation := pvc.Annotations[annotationKey]
		hasFinalizer := controllerutil.ContainsFinalizer(pvc, cnsoperatortypes.CNSPvcFinalizer)
		if hasAnnotation && hasFinalizer {
			log.Infof("PVC %s already has annotation %s and finalizer %s", pvcName, annotationKey,
				cnsoperatortypes.CNSPvcFinalizer)
			return nil
		}

		metadata := map[string]interface{}{
			"resourceVersion": pvc.ResourceVersion,
			"annotations":     map[string]interface{}{annotationKey: ""},
		}
		if !hasFinalizer {
			metadata["finalizers"] = append(slices.Clone(pvc.Finalizers), cnsoperatortypes.CNSPvcFinalizer)
		}
		patchBytes, err := json.Marshal(map[string]interface{}{"metadata": metadata})
		if err != nil {
			return fmt.Errorf("failed to marshal patch for PVC %s: %w", pvcName, err)
		}
		_, err = k8sClient.CoreV1().PersistentVolumeClaims(namespace).Patch(ctx, pvcName,
			types.MergePatchType, patchBytes, metav1.PatchOptions{})
		if err != nil {
			// A conflict is returned as is, so that RetryOnConflict retries it.
			if apierrors.IsConflict(err) {
				return err
			}
			return fmt.Errorf("failed to add annotation %s and finalizer %s to PVC %s in namespace %s: %w",
				annotationKey, cnsoperatortypes.CNSPvcFinalizer, pvcName, namespace, err)
		}
		log.Infof("Added annotation %s and finalizer %s to PVC %s", annotationKey,
			cnsoperatortypes.CNSPvcFinalizer, pvcName)
		return nil
	})
}

// verifyPvcIdentity checks that pvc is the claim the attach request was built for: it has the
// expected UID, and its bound PV points back to that UID and has the volume handle to be attached.
func verifyPvcIdentity(ctx context.Context, pvc *v1.PersistentVolumeClaim, want pvcIdentity) error {
	if pvc.UID != want.uid {
		return fmt.Errorf("PVC %s in namespace %s has UID %s, expected %s, so it was recreated: %w",
			pvc.Name, pvc.Namespace, pvc.UID, want.uid, errPvcChanged)
	}
	if pvc.Spec.VolumeName == "" {
		return fmt.Errorf("PVC %s in namespace %s is not bound to a PV: %w", pvc.Name, pvc.Namespace,
			errPvcChanged)
	}
	pv, err := commonco.ContainerOrchestratorUtility.GetPvObjectByName(ctx, pvc.Spec.VolumeName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("PV %s of PVC %s in namespace %s was not found: %w", pvc.Spec.VolumeName,
				pvc.Name, pvc.Namespace, errPvcChanged)
		}
		return fmt.Errorf("failed to get PV %s of PVC %s in namespace %s: %w", pvc.Spec.VolumeName,
			pvc.Name, pvc.Namespace, err)
	}
	if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.UID != pvc.UID {
		return fmt.Errorf("PV %s does not point back to PVC %s (UID %s) in namespace %s: %w", pv.Name,
			pvc.Name, pvc.UID, pvc.Namespace, errPvcChanged)
	}
	if pv.Spec.CSI == nil ||
		common.CanonicalVolumeID(pv.Spec.CSI.VolumeHandle) != common.CanonicalVolumeID(want.volumeID) {
		return fmt.Errorf("PV %s of PVC %s in namespace %s does not have volume handle %s: %w", pv.Name,
			pvc.Name, pvc.Namespace, want.volumeID, errPvcChanged)
	}
	return nil
}

// sweepOrphanedPvcReservations removes this VM's used-by annotation (and the CNS PVC protection
// finalizer, if no one else uses the PVC) from PVCs that were reserved for an attach that never
// got recorded. This happens when CSI crashes, or the status update at the end of the reconcile
// fails, after reservePvcForAttach but before the volume's status entry was written.
//
// A PVC is cleaned up when it has this VM's used-by annotation, is in neither the spec nor the
// status of the instance, and its disk is not in disksOnVM (all disks on the VM, including the
// ones the cache does not know).
func sweepOrphanedPvcReservations(ctx context.Context, k8sClient kubernetes.Interface,
	cnsOperatorClient client.Client, instance *v1alpha1.CnsNodeVMBatchAttachment,
	disksOnVM map[string]bool, listFromAPIServer bool) error {
	log := logger.GetLogger(ctx)

	annotationKey := cnsoperatortypes.UsedByVMAnnotationPrefix + instance.Spec.InstanceUUID
	tracked := getPvcsFromSpecAndStatus(ctx, instance)

	var pvcs []*v1.PersistentVolumeClaim
	if listFromAPIServer {
		pvcList, err := k8sClient.CoreV1().PersistentVolumeClaims(instance.Namespace).List(ctx,
			metav1.ListOptions{})
		if err != nil {
			return fmt.Errorf("failed to list PVCs in namespace %s to clean up the PVCs reserved for VM %s: %w",
				instance.Namespace, instance.Spec.InstanceUUID, err)
		}
		pvcs = make([]*v1.PersistentVolumeClaim, len(pvcList.Items))
		for i := range pvcList.Items {
			pvcs[i] = &pvcList.Items[i]
		}
	} else {
		pvcs = commonco.ContainerOrchestratorUtility.ListPVCs(ctx, instance.Namespace)
	}

	var sweepErr error
	for _, pvc := range pvcs {
		if _, ok := pvc.Annotations[annotationKey]; !ok {
			continue
		}
		if _, ok := tracked[pvc.Name]; ok {
			continue
		}
		volumeID, known, err := findOrphanPvcDisk(ctx, k8sClient, pvc, disksOnVM, listFromAPIServer)
		if err != nil {
			sweepErr = errors.Join(sweepErr, fmt.Errorf("failed to find the disk of PVC %s, which was reserved "+
				"for an attach to VM %s that was never recorded: %w", pvc.Name, instance.Spec.InstanceUUID, err))
			continue
		}
		if !known {
			log.Infof("PVC %s has annotation %s but is not in spec or status of instance %s. Not cleaning "+
				"it up, as its volumeID could not be found, so its disk may be attached.",
				pvc.Name, annotationKey, instance.Name)
			continue
		}
		if volumeID != "" && disksOnVM[common.CanonicalVolumeID(volumeID)] {
			continue
		}
		log.Infof("PVC %s has annotation %s but is not in spec or status of instance %s, and its volume %q "+
			"is not attached to the VM. Removing the annotation and the finalizer.",
			pvc.Name, annotationKey, instance.Name, volumeID)
		if err := releaseOrphanedReservationFn(ctx, k8sClient, cnsOperatorClient, pvc.Name, pvc.Namespace,
			instance.Spec.InstanceUUID, pvc.UID); err != nil {
			sweepErr = errors.Join(sweepErr, fmt.Errorf("failed to clean up PVC %s, which was reserved for "+
				"an attach to VM %s that was never recorded: %w", pvc.Name, instance.Spec.InstanceUUID, err))
		}
	}
	return sweepErr
}

// findOrphanPvcDisk returns the volumeID of the disk of pvc, which the sweep checks against the disks
// on the VM.
func findOrphanPvcDisk(ctx context.Context, k8sClient kubernetes.Interface, pvc *v1.PersistentVolumeClaim,
	disksOnVM map[string]bool, fromAPIServer bool) (volumeID string, known bool, err error) {
	if id, ok := commonco.ContainerOrchestratorUtility.GetVolumeIDFromPVCName(pvc.Namespace,
		pvc.Name); ok && id != "" {
		return id, true, nil
	}
	// If there are no disks on the VM, no disk can belong to the PVC, whatever it is.
	if len(disksOnVM) == 0 || pvc.Spec.VolumeName == "" {
		return "", true, nil
	}
	var pv *v1.PersistentVolume
	if fromAPIServer {
		pv, err = k8sClient.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	} else {
		pv, err = commonco.ContainerOrchestratorUtility.GetPvObjectByName(ctx, pvc.Spec.VolumeName)
	}
	if err != nil {
		if apierrors.IsNotFound(err) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("failed to get PV %s of PVC %s: %w", pvc.Spec.VolumeName, pvc.Name, err)
	}
	if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.UID != pvc.UID {
		return "", false, nil
	}
	if pv.Spec.CSI == nil {
		// Not a CSI volume, so not a disk this driver attaches.
		return "", true, nil
	}
	return pv.Spec.CSI.VolumeHandle, true, nil
}

// waitingForSnapshotError is returned when a volume is not attached because a snapshot of its disk is
// still being taken and the disk mode of the attach would conflict with it.
type waitingForSnapshotError struct {
	namespace string
	pvcName   string
	// vscNames are the VolumeSnapshotContents whose snapshots are still being taken.
	vscNames []string
}

func (e *waitingForSnapshotError) Error() string {
	return fmt.Sprintf("not attaching the disk of PVC %s/%s yet: waiting for the snapshot of "+
		"VolumeSnapshotContent %s to finish", e.namespace, e.pvcName, strings.Join(e.vscNames, ", "))
}

// attachIntentPatch is the change that a PVC needs before its disk is attached, when the attach records
// its disk mode.
type attachIntentPatch struct {
	// setValue tells whether value is written under the VM's used-by annotation key.
	setValue bool
	value    string
	// removeMarkers are the snapshot marker keys to remove.
	removeMarkers []string
	// addFinalizer tells whether the CNS PVC protection finalizer is added.
	addFinalizer bool
}

func (p attachIntentPatch) isEmpty() bool {
	return !p.setValue && len(p.removeMarkers) == 0 && !p.addFinalizer
}

// attachIntentReservationPatch returns the change that a PVC needs before its disk is attached to the VM
// whose used-by annotation key is key, when the attach records its disk mode. desiredValue is the value
// that key must hold for this attach. isMarkerStale tells whether the snapshot marker of the named
// VolumeSnapshotContent no longer protects a running snapshot.
//
// The CNS PVC protection finalizer is added if it is missing. If key already holds desiredValue, nothing
// else changes: the snapshot check was done when the value was written. If key holds a value that blocks
// snapshots and desiredValue does not, the value is kept (see keepsStricterAttachIntent). Otherwise the
// value is written, replacing an absent, empty or different one. A value that blocks snapshots is written
// only if no snapshot of the disk is running, because such a snapshot would conflict with the attach. In
// that case the stale snapshot markers are removed in the same patch, and if any marker is live, nothing
// is written and the names of the VolumeSnapshotContents are returned. Values that do not block snapshots
// do not look at the markers.
//
// A PVC that is being deleted is not reserved, and errPvcBeingDeleted is returned.
func attachIntentReservationPatch(pvc *v1.PersistentVolumeClaim, key, desiredValue string,
	isMarkerStale func(vscName string) bool) (attachIntentPatch, []string, error) {
	if pvc.DeletionTimestamp != nil {
		return attachIntentPatch{}, nil, fmt.Errorf("not attaching PVC %s in namespace %s: %w",
			pvc.Name, pvc.Namespace, errPvcBeingDeleted)
	}
	patch := attachIntentPatch{
		addFinalizer: !controllerutil.ContainsFinalizer(pvc, cnsoperatortypes.CNSPvcFinalizer),
	}
	if value, ok := pvc.Annotations[key]; ok && (value == desiredValue || keepsStricterAttachIntent(value,
		desiredValue)) {
		return patch, nil, nil
	}

	var staleMarkers, liveVSCs []string
	if attachintent.IsBlocking(desiredValue) {
		for _, annotationKey := range slices.Sorted(maps.Keys(pvc.Annotations)) {
			vscName, isMarker := attachintent.VSCNameFromSnapshottingKey(annotationKey)
			if !isMarker {
				continue
			}
			if isMarkerStale(vscName) {
				staleMarkers = append(staleMarkers, annotationKey)
			} else {
				liveVSCs = append(liveVSCs, vscName)
			}
		}
	}
	if len(liveVSCs) > 0 {
		return attachIntentPatch{}, liveVSCs, nil
	}
	patch.setValue = true
	patch.value = desiredValue
	patch.removeMarkers = staleMarkers
	return patch, nil, nil
}

// attachIntentMergePatch returns the merge patch that applies patch to pvc under the used-by annotation
// key, conditional on the resourceVersion of pvc. Snapshot markers are removed by setting them to null.
func attachIntentMergePatch(pvc *v1.PersistentVolumeClaim, key string, patch attachIntentPatch) ([]byte, error) {
	annotations := make(map[string]interface{}, len(patch.removeMarkers)+1)
	if patch.setValue {
		annotations[key] = patch.value
	}
	for _, marker := range patch.removeMarkers {
		annotations[marker] = nil
	}
	metadata := map[string]interface{}{"resourceVersion": pvc.ResourceVersion}
	if len(annotations) > 0 {
		metadata["annotations"] = annotations
	}
	if patch.addFinalizer {
		metadata["finalizers"] = append(slices.Clone(pvc.Finalizers), cnsoperatortypes.CNSPvcFinalizer)
	}
	return json.Marshal(map[string]interface{}{"metadata": metadata})
}

// keepsStricterAttachIntent returns true if the used-by value stored on the PVC blocks snapshots and the
// value of the attach does not. The stored value is then kept until the disk is seen attached with the
// new disk mode (see lowerAttachIntent): an earlier attach with the stored mode may still be running, for
// example when CNS returned no result for it, and lowering the value now would let a snapshot overlap it.
func keepsStricterAttachIntent(storedValue, desiredValue string) bool {
	return attachintent.IsBlocking(storedValue) && !attachintent.IsBlocking(desiredValue)
}

// reservePvcWithAttachIntent is reservePvcForAttach for the case where the attach records its disk mode:
// it reserves the PVC for the VM with vmInstanceUUID by writing desiredValue in the VM's used-by
// annotation and adding the CNS PVC protection finalizer, in a single patch (see
// attachIntentReservationPatch). If a snapshot of the disk is running and desiredValue blocks snapshots,
// nothing is written and a *waitingForSnapshotError is returned, so the disk is not attached yet.
//
// Like reservePvcForAttach, it does not reserve a PVC that is being deleted (errPvcBeingDeleted), or
// one that is no longer the claim the attach request was built for (errPvcChanged).
//
// keptStricter is true if the PVC keeps a value that blocks snapshots while desiredValue does not. The
// caller lowers it with lowerAttachIntent once the disk is attached with the new disk mode.
//
// It holds the PVC lock, reads the PVC from the API server and patches it conditionally on the
// resourceVersion it read. On a conflict it reads the PVC again and repeats the snapshot check, so a
// snapshot that starts in between is always seen. It is idempotent: a PVC that is already reserved
// with desiredValue is not written.
func reservePvcWithAttachIntent(ctx context.Context, k8sClient kubernetes.Interface,
	vscGetter snapv1client.VolumeSnapshotContentsGetter, pvcName string, namespace string,
	vmInstanceUUID string, want pvcIdentity, desiredValue string) (keptStricter bool, err error) {
	log := logger.GetLogger(ctx)

	key, err := attachintent.UsedByVMKey(vmInstanceUUID)
	if err != nil {
		return false, fmt.Errorf("failed to build the used-by annotation key for VM %s: %w", vmInstanceUUID, err)
	}
	isMarkerStale := func(vscName string) bool {
		return attachintent.IsSnapshotMarkerStale(ctx, vscGetter, vscName)
	}

	defer pvclock.LockPVC(ctx, namespace, pvcName)()

	log.Infof("Reserving PVC %s/%s (annotation %s=%q and finalizer %s) before attaching its disk to VM %s",
		namespace, pvcName, key, desiredValue, cnsoperatortypes.CNSPvcFinalizer, vmInstanceUUID)
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		keptStricter = false
		pvc, err := k8sClient.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pvcName, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("failed to get PVC %s in namespace %s: %w", pvcName, namespace, err)
		}
		if pvc.DeletionTimestamp == nil {
			if err := verifyPvcIdentity(ctx, pvc, want); err != nil {
				return err
			}
		}
		patch, liveVSCs, err := attachIntentReservationPatch(pvc, key, desiredValue, isMarkerStale)
		if err != nil {
			return err
		}
		if len(liveVSCs) > 0 {
			log.Infof("PVC %s/%s has snapshots in progress (VolumeSnapshotContents %v) and the value %q "+
				"for VM %s would conflict with them. Not reserving it, the attach waits.",
				namespace, pvcName, liveVSCs, desiredValue, vmInstanceUUID)
			return &waitingForSnapshotError{namespace: namespace, pvcName: pvcName, vscNames: liveVSCs}
		}
		storedValue, hasKey := pvc.Annotations[key]
		keptStricter = hasKey && keepsStricterAttachIntent(storedValue, desiredValue)
		if keptStricter {
			log.Infof("PVC %s/%s keeps the value %q for VM %s instead of %q until its disk is attached with "+
				"the new disk mode, as an earlier attach with the stored mode may still be running",
				namespace, pvcName, storedValue, vmInstanceUUID, desiredValue)
		}
		if patch.isEmpty() {
			log.Infof("PVC %s/%s is already reserved for VM %s (annotation %s=%q and finalizer %s)",
				namespace, pvcName, vmInstanceUUID, key, pvc.Annotations[key], cnsoperatortypes.CNSPvcFinalizer)
			return nil
		}
		patchBytes, err := attachIntentMergePatch(pvc, key, patch)
		if err != nil {
			return fmt.Errorf("failed to marshal patch for PVC %s: %w", pvcName, err)
		}
		_, err = k8sClient.CoreV1().PersistentVolumeClaims(namespace).Patch(ctx, pvcName,
			types.MergePatchType, patchBytes, metav1.PatchOptions{})
		if err != nil {
			// A conflict is returned as is, so that RetryOnConflict reads the PVC again and repeats the check.
			if apierrors.IsConflict(err) {
				return err
			}
			return fmt.Errorf("failed to reserve PVC %s in namespace %s for VM %s with value %q: %w",
				pvcName, namespace, vmInstanceUUID, desiredValue, err)
		}
		if len(patch.removeMarkers) > 0 {
			log.Infof("Removed stale snapshot markers %v from PVC %s/%s with the reservation for VM %s",
				patch.removeMarkers, namespace, pvcName, vmInstanceUUID)
		}
		reservedValue := pvc.Annotations[key]
		if patch.setValue {
			reservedValue = desiredValue
		}
		log.Infof("PVC %s/%s is reserved for VM %s with value %q", namespace, pvcName, vmInstanceUUID,
			reservedValue)
		return nil
	})
	if err != nil {
		return false, err
	}
	return keptStricter, nil
}

// attachIntentLoweringPatch returns the change that lowers the used-by value under key to desiredValue
// once the disk is attached with the disk mode of desiredValue: only a stored value that blocks
// snapshots is replaced, and only by a value that does not. Any other case returns an empty patch. A
// missing key is not added, as the PVC is reserved only before an attach.
func attachIntentLoweringPatch(pvc *v1.PersistentVolumeClaim, key, desiredValue string) k8s.PVCAnnotationPatch {
	var patch k8s.PVCAnnotationPatch
	if value, ok := pvc.Annotations[key]; ok && keepsStricterAttachIntent(value, desiredValue) {
		patch.Set = map[string]string{key: desiredValue}
	}
	return patch
}

// lowerAttachIntent replaces a used-by value that blocks snapshots with desiredValue, which does not, on
// the PVC for the VM with vmInstanceUUID. It must be called only once the disk is known to be attached
// with the disk mode of desiredValue, so that no attach with the stricter mode can still be running.
// Lowering never needs the snapshot check, as it only allows more snapshots.
//
// It holds the PVC lock, reads the PVC from the API server and patches it conditionally on the
// resourceVersion it read, retrying on a conflict. A PVC that does not need the change is not written.
func lowerAttachIntent(ctx context.Context, k8sClient kubernetes.Interface, pvcName string, namespace string,
	vmInstanceUUID string, desiredValue string) error {
	log := logger.GetLogger(ctx)

	key, err := attachintent.UsedByVMKey(vmInstanceUUID)
	if err != nil {
		return fmt.Errorf("failed to build the used-by annotation key for VM %s: %w", vmInstanceUUID, err)
	}

	defer pvclock.LockPVC(ctx, namespace, pvcName)()

	_, err = k8s.ConditionallyPatchPVCAnnotations(ctx, k8sClient, namespace, pvcName,
		func(ctx context.Context, pvc *v1.PersistentVolumeClaim) (k8s.PVCAnnotationPatch, error) {
			patch := attachIntentLoweringPatch(pvc, key, desiredValue)
			if !patch.IsEmpty() {
				log.Infof("Lowering the value of annotation %s on PVC %s/%s from %q to %q, as its disk is attached "+
					"to VM %s with the new disk mode", key, namespace, pvcName, pvc.Annotations[key], desiredValue,
					vmInstanceUUID)
			}
			return patch, nil
		})
	if apierrors.IsNotFound(err) {
		log.Infof("PVC %s/%s not found while lowering its used-by value for VM %s", namespace, pvcName,
			vmInstanceUUID)
		return nil
	}
	if err != nil {
		log.Errorf("failed to lower the used-by value of PVC %s/%s for VM %s to %q. Err: %s",
			namespace, pvcName, vmInstanceUUID, desiredValue, err)
		return fmt.Errorf("failed to lower the used-by value of PVC %s/%s for VM %s to %q: %w",
			namespace, pvcName, vmInstanceUUID, desiredValue, err)
	}
	return nil
}

// removePvcFinalizer removes the given VM's used-by annotation from the PVC and, if no one else
// uses the PVC, also the CNS PVC protection finalizer, in a single patch.
func removePvcFinalizer(ctx context.Context,
	k8sClient kubernetes.Interface,
	cnsOperatorClient client.Client,
	pvcName string, namespace string, vmInstanceUUID string) error {
	return releasePvc(ctx, k8sClient, cnsOperatorClient, pvcName, namespace, vmInstanceUUID, releaseCheck{})
}

// releaseOrphanedReservation is removePvcFinalizer for a PVC that the orphan sweep found, by a
// candidate object, to hold a reservation of this VM that was never recorded. The release is by
// name, so it checks the live PVC first: it must have the candidate's UID, and must still carry this
// VM's used-by annotation. Otherwise the PVC was deleted and replaced, or the reservation was
// released already, and nothing is patched, so that the finalizer of the new PVC is left alone.
func releaseOrphanedReservation(ctx context.Context,
	k8sClient kubernetes.Interface,
	cnsOperatorClient client.Client,
	pvcName string, namespace string, vmInstanceUUID string, candidateUID types.UID) error {
	return releasePvc(ctx, k8sClient, cnsOperatorClient, pvcName, namespace, vmInstanceUUID,
		releaseCheck{uid: candidateUID, requireAnnotation: true})
}

// releaseCheck is what the live PVC must match for releasePvc to release it. If it does not, the
// PVC is left alone and releasePvc returns nil.
type releaseCheck struct {
	// uid, if not empty, is the UID the PVC must have.
	uid types.UID
	// requireAnnotation means that the PVC must carry this VM's used-by annotation.
	requireAnnotation bool
}

// releasePvc is a common helper for removePvcFinalizer and releaseOrphanedReservation.
func releasePvc(ctx context.Context,
	k8sClient kubernetes.Interface,
	cnsOperatorClient client.Client,
	pvcName string, namespace string, vmInstanceUUID string, check releaseCheck) error {
	log := logger.GetLogger(ctx)

	// Acquire lock on PVC
	defer pvclock.LockPVC(ctx, namespace, pvcName)()

	annotationKey := cnsoperatortypes.UsedByVMAnnotationPrefix + vmInstanceUUID
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		pvc, err := k8sClient.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pvcName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				log.Infof("PVC %s has already been deleted. No action to be taken", pvcName)
				return nil
			}
			log.Errorf("failed to get PVC %s in namespace %s. Err: %s", pvcName, namespace, err)
			return err
		}

		if check.uid != "" && pvc.UID != check.uid {
			log.Infof("PVC %s in namespace %s has UID %s, not %s, so it was replaced since it was found to "+
				"hold an orphaned reservation. Not releasing it.", pvcName, namespace, pvc.UID, check.uid)
			return nil
		}

		_, hasAnnotation := pvc.Annotations[annotationKey]

		// The sweep picked this PVC because it carried this VM's annotation, but it decided that from
		// a list that may be stale. If the live PVC no longer has the annotation, this VM holds no
		// reservation on it: another path (detach, stale-entry cleanup, CR deletion) has already
		// released it. Any finalizer left on it now may belong to something else,
		// such as a reservation by a different VM, so the sweep must not strip it.
		if check.requireAnnotation && !hasAnnotation {
			log.Infof("PVC %s in namespace %s no longer has annotation %s. Not releasing it.", pvcName,
				namespace, annotationKey)
			return nil
		}

		removeFinalizer := controllerutil.ContainsFinalizer(pvc, cnsoperatortypes.CNSPvcFinalizer)
		if removeFinalizer && pvcHasOtherUsedByAnnotation(pvc, annotationKey) {
			log.Infof("PVC %s is still being used by other VMs. Not removing finalizer.", pvcName)
			removeFinalizer = false
		}

		if removeFinalizer {
			// Also check for cnsnodevmattachment
			cnsNodeVMAttachmentList := &cnsopv1.CnsNodeVmAttachmentList{}
			err = cnsOperatorClient.List(ctx, cnsNodeVMAttachmentList,
				client.InNamespace(pvc.Namespace),
				client.MatchingLabels{common.PvcUIDLabelKey: string(pvc.UID)},
			)
			if err != nil {
				log.Errorf("failed to verify if the PVC %s is attached via CnsNodeVMAttachment", pvc.Name)
				return err
			}
			if len(cnsNodeVMAttachmentList.Items) != 0 {
				log.Infof("PVC is attached to a VM via CnsNodeVMAttachment CR. Skip removing finalizer")
				removeFinalizer = false
			}
		}

		if !hasAnnotation && !removeFinalizer {
			log.Infof("Nothing to remove from PVC %s for VM %s", pvcName, vmInstanceUUID)
			return nil
		}

		metadata := map[string]interface{}{"resourceVersion": pvc.ResourceVersion}
		if hasAnnotation {
			metadata["annotations"] = map[string]interface{}{annotationKey: nil}
		}
		if removeFinalizer {
			log.Infof("VM %s was the last attached VM for the PVC %s. Removing finalizer %s",
				vmInstanceUUID, pvcName, cnsoperatortypes.CNSPvcFinalizer)
			metadata["finalizers"] = slices.DeleteFunc(slices.Clone(pvc.Finalizers), func(f string) bool {
				return f == cnsoperatortypes.CNSPvcFinalizer
			})
		}
		patchBytes, err := json.Marshal(map[string]interface{}{"metadata": metadata})
		if err != nil {
			return fmt.Errorf("failed to marshal patch for PVC %s: %w", pvcName, err)
		}
		_, err = k8sClient.CoreV1().PersistentVolumeClaims(namespace).Patch(ctx, pvcName,
			types.MergePatchType, patchBytes, metav1.PatchOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				log.Infof("PVC %s has already been deleted. No action to be taken", pvcName)
				return nil
			}
			if !apierrors.IsConflict(err) {
				log.Errorf("failed to patch PVC %s. Err: %s", pvcName, err)
			}
			return err
		}
		log.Infof("Removed annotation %s from PVC %s (finalizer removed: %t)", annotationKey, pvcName,
			removeFinalizer)
		return nil
	})
	return err
}

// pvcHasOtherUsedByAnnotation returns true if the PVC has a used-by annotation other than ownKey.
func pvcHasOtherUsedByAnnotation(pvc *v1.PersistentVolumeClaim, ownKey string) bool {
	for key := range pvc.Annotations {
		if key != ownKey && strings.HasPrefix(key, cnsoperatortypes.UsedByVMAnnotationPrefix) {
			return true
		}
	}
	return false
}

// updateInstanceVolumeStatusByVolumeName finds the PVC entry with matching PVC name.
func updateInstanceVolumeStatusByPvc(
	ctx context.Context,
	instance *v1alpha1.CnsNodeVMBatchAttachment,
	volumeName, pvc string,
	volumeID, diskUUID string,
	trimmedError error,
	conditionType, reason string) {
	log := logger.GetLogger(ctx)

	// A Detached condition belongs on the PVC's ":detaching" entry if it has one, not on its
	// current entry.
	detachingIndex := -1
	if conditionType == v1alpha1.ConditionDetached {
		detachingIndex = slices.IndexFunc(instance.Status.VolumeStatus, func(e v1alpha1.VolumeStatus) bool {
			return e.PersistentVolumeClaim.ClaimName == pvc && strings.HasSuffix(e.Name, detachSuffix)
		})
	}

	for i, volumeStatus := range instance.Status.VolumeStatus {

		if volumeStatus.PersistentVolumeClaim.ClaimName != pvc || (detachingIndex >= 0 && i != detachingIndex) {
			continue
		}

		if volumeID != "" {
			volumeStatus.PersistentVolumeClaim.CnsVolumeID = volumeID
		}
		if diskUUID != "" {
			volumeStatus.PersistentVolumeClaim.DiskUUID = diskUUID
		}

		// Ensure conditions are initialized
		if volumeStatus.PersistentVolumeClaim.Conditions == nil {
			volumeStatus.PersistentVolumeClaim.Conditions = []metav1.Condition{}
		}

		// Apply condition
		if trimmedError != nil {
			conditions.MarkError(&volumeStatus.PersistentVolumeClaim, conditionType, reason, trimmedError)
		} else {
			conditions.MarkTrue(&volumeStatus.PersistentVolumeClaim, conditionType)
		}

		instance.Status.VolumeStatus[i] = volumeStatus
		return
	}
	log.Infof("Could not find matching entry in status for PVC %s", pvc)
}

// updateInstanceVolumeStatusByVolumeName finds the PVC entry with matching volumeName.
func updateInstanceVolumeStatusByVolumeName(
	ctx context.Context,
	instance *v1alpha1.CnsNodeVMBatchAttachment,
	volumeName, pvc string,
	volumeID, diskUUID string,
	trimmedError error,
	conditionType, reason string) {
	log := logger.GetLogger(ctx)

	for i, volumeStatus := range instance.Status.VolumeStatus {

		if volumeStatus.Name != volumeName {
			continue
		}
		previousPVC := volumeStatus.PersistentVolumeClaim.ClaimName
		previousVolumeID := volumeStatus.PersistentVolumeClaim.CnsVolumeID
		otherPVC := previousPVC != "" && previousPVC != pvc
		// A PVC deleted and recreated with the same name has a new volume: the entry is then for the
		// old disk, even though the PVC name matches.
		// The IDs are compared ignoring case: an entry written before may spell the ID as the PV
		// handle does, while CNS returns it in lower case.
		otherVolume := previousVolumeID != "" && volumeID != "" && !common.SameVolumeID(previousVolumeID, volumeID)
		if otherPVC || otherVolume {
			// This entry is for another disk (of the old PVC, or of the old volume of this PVC
			// name), which may still be attached. Do not overwrite it: its volumeID and conditions
			// are that disk's, and that disk would lose the only record that lets it be detached.
			// Rename it to ":detaching" and add a new entry for this volume.
			movedName := detachingEntryName(instance, volumeName, previousPVC)
			log.Infof("Status entry %s belongs to PVC %s, volume %s, not to PVC %s, volume %s. "+
				"Renaming it to %s.", volumeName, previousPVC, previousVolumeID, pvc, volumeID, movedName)
			instance.Status.VolumeStatus[i].Name = movedName
			break
		}

		volumeStatus.PersistentVolumeClaim.ClaimName = pvc
		if volumeID != "" {
			volumeStatus.PersistentVolumeClaim.CnsVolumeID = volumeID
		}
		if diskUUID != "" {
			volumeStatus.PersistentVolumeClaim.DiskUUID = diskUUID
		}

		// Ensure conditions are initialized
		if volumeStatus.PersistentVolumeClaim.Conditions == nil {
			volumeStatus.PersistentVolumeClaim.Conditions = []metav1.Condition{}
		}

		// Apply condition
		if trimmedError != nil {
			conditions.MarkError(&volumeStatus.PersistentVolumeClaim, conditionType, reason, trimmedError)
		} else {
			conditions.MarkTrue(&volumeStatus.PersistentVolumeClaim, conditionType)
		}

		instance.Status.VolumeStatus[i] = volumeStatus
		return
	}
	log.Infof("Adding a new entry for volumeName %s with PVC %s", volumeName, pvc)

	// Not found — create a new entry
	newVolumeStatus := v1alpha1.VolumeStatus{
		Name: volumeName,
		PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
			ClaimName:   pvc,
			CnsVolumeID: volumeID,
			DiskUUID:    diskUUID,
			Conditions:  []metav1.Condition{},
		},
	}

	if trimmedError != nil {
		conditions.MarkError(&newVolumeStatus.PersistentVolumeClaim, conditionType, reason, trimmedError)
	} else {
		conditions.MarkTrue(&newVolumeStatus.PersistentVolumeClaim, conditionType)
	}

	instance.Status.VolumeStatus = append(instance.Status.VolumeStatus, newVolumeStatus)

}

// detachingEntryName returns a new, unused name for a status entry whose disk is being detached.
// volumeName is the entry's current name (the volume name in the VM spec, e.g. disk-1), and pvc is
// the PVC the entry is for (e.g. pvc-A).
//
// The name must not be used by any other entry: status.volumes is keyed by name, so the API
// server rejects every status update of the instance while two entries share a name. A name can
// already be taken when an earlier disk of the same volume name has not finished detaching (e.g.
// disk-1 was changed from pvc-B to pvc-A, and pvc-B's detach is blocked by a VM snapshot).
//
// The first name not in use is returned, in this order:
//   - "<volumeName>:detaching"            e.g. disk-1:detaching
//   - "<volumeName>:<pvc>:detaching"      e.g. disk-1:pvc-A:detaching
//   - "<volumeName>:<pvc>:<n>:detaching"  e.g. disk-1:pvc-A:1:detaching, then :2:, and so on
//
// Every name ends with detachSuffix. VM Operator shows an entry that is not for a spec volume as a
// detaching volume, and appends detachSuffix only if the name does not already end with it.
func detachingEntryName(instance *v1alpha1.CnsNodeVMBatchAttachment, volumeName, pvc string) string {
	inUse := func(name string) bool {
		return slices.ContainsFunc(instance.Status.VolumeStatus, func(e v1alpha1.VolumeStatus) bool {
			return e.Name == name
		})
	}
	if name := volumeName + detachSuffix; !inUse(name) {
		return name
	}
	prefix := volumeName + ":" + pvc
	if name := prefix + detachSuffix; !inUse(name) {
		return name
	}
	for n := 1; ; n++ {
		if name := fmt.Sprintf("%s:%d%s", prefix, n, detachSuffix); !inUse(name) {
			return name
		}
	}
}

// updateInstanceVolumeStatus updates the status for a given volume in the instance.
func updateInstanceVolumeStatus(
	ctx context.Context,
	instance *v1alpha1.CnsNodeVMBatchAttachment,
	volumeName, pvc string,
	volumeID, diskUUID string,
	err error,
	conditionType, reason string) {

	trimmedError := trimMessage(err)

	// If volumeName is provided, iterate over the status using volumeName as it is unique.
	if volumeName != "" {
		updateInstanceVolumeStatusByVolumeName(ctx, instance, volumeName, pvc, volumeID, diskUUID,
			trimmedError, conditionType, reason)
		return
	}

	// The only time this will be called is during detach when the volume is removed from the spec
	// and hence there is no way to know its volumeName.
	updateInstanceVolumeStatusByPvc(ctx, instance, volumeName, pvc, volumeID, diskUUID,
		trimmedError, conditionType, reason)
}

// isVmInSameNamespace checks whether the VM with the given name and instanceUUID
// exists in the same namespace as the batchattach instance and the PVCs.
//
// The CnsNodeVMBatchAttachment name equals the VM CR name by convention, so a
// targeted Get replaces the previous namespace-wide List + UUID scan. This cuts
// the API-server load from O(n) (all VMs in namespace) to O(1) per reconcile,
// which is significant under high thread counts with many VMs per namespace.
func isVmInSameNamespace(ctx context.Context, vmOperatorClient client.Client,
	vmName string, instanceUUID string, namespace string) (bool, error) {
	vm, err := getVmInSameNamespace(ctx, vmOperatorClient, vmName, instanceUUID, namespace)
	return vm != nil, err
}

// getVmInSameNamespace returns the VirtualMachine with the given name in the given namespace, if its
// instance UUID is instanceUUID. It returns nil, and no error, when the VM does not exist or has a
// different instance UUID, so that a VM that is not this attachment's VM is never used.
func getVmInSameNamespace(ctx context.Context, vmOperatorClient client.Client,
	vmName string, instanceUUID string, namespace string) (*vmoperatortypes.VirtualMachine, error) {
	log := logger.GetLogger(ctx)
	vm := &vmoperatortypes.VirtualMachine{}
	err := vmOperatorClient.Get(ctx, types.NamespacedName{Name: vmName, Namespace: namespace}, vm)
	if err != nil {
		if apierrors.IsNotFound(err) {
			log.Infof("VM CR %s not found in namespace %s", vmName, namespace)
			return nil, nil
		}
		log.Errorf("failed to get VM CR %s in namespace %s: %+v", vmName, namespace, err)
		return nil, err
	}
	// UUID text is case insensitive; isVmCrPresent compares it the same way.
	if !strings.EqualFold(strings.TrimSpace(vm.Status.InstanceUUID), strings.TrimSpace(instanceUUID)) {
		log.Infof("VM CR %s found in namespace %s but InstanceUUID %s does not match expected %s",
			vmName, namespace, vm.Status.InstanceUUID, instanceUUID)
		return nil, nil
	}
	log.Infof("VM CR %s with instance UUID %s found in namespace %s", vmName, instanceUUID, namespace)
	return vm, nil
}
