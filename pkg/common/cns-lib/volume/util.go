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

package volume

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/davecgh/go-spew/spew"
	uuidlib "github.com/google/uuid"
	"github.com/vmware/govmomi/cns"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/property"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"

	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	csifault "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fault"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// BatchAttachRequest has details for each volume in order to call CNS Attach volume in batch.
type BatchAttachRequest struct {
	// ControllerKey is the object key for the controller object for this device.
	ControllerKey *int32
	//  UnitNumber of this device on its controller.
	UnitNumber *int32

	VolumeEncrypted *bool
	// The volume ID for the given PVC.
	VolumeID string
	// SharingMode indicates the sharing mode if the virtual disk while attaching.
	SharingMode string
	// DiskMode is the desired mode to use when attaching the volume
	DiskMode string
	// BackingType enumerates types of backing for batch attach operations.
	BackingType string
}

// BatchAttachResult is the result of calling batch CNS Attach for multiple volumes.
type BatchAttachResult struct {
	// Error that may have occurred during attach call.
	Error error
	// Diskuuid is the ID obtained when volume is attached to a VM.
	DiskUUID string
	// The volume ID for the given PVC.
	VolumeID string
	// Type of fault that may have occurred.
	FaultType string
}

// validateManager checks the VirtualCenter an operation loaded from its manager with vc().
func validateManager(ctx context.Context, vc *cnsvsphere.VirtualCenter) error {
	log := logger.GetLogger(ctx)
	if vc == nil {
		return logger.LogNewError(log, "virtual Center connection not established")
	}
	return nil
}

// IsDiskAttached checks if the volume is attached to the VM.
// If the volume is attached to the VM, return disk uuid of the volume,
// else return empty string.
func IsDiskAttached(ctx context.Context, vm *cnsvsphere.VirtualMachine, volumeID string,
	checkNVMeController bool) (string, error) {
	log := logger.GetLogger(ctx)
	// Verify if the volume id is on the VM backing virtual disk devices.
	vmDevices, err := vm.Device(ctx)
	if err != nil {
		log.Errorf("failed to get devices from vm: %s", vm.InventoryPath)
		return "", err
	}
	if len(vmDevices) == 0 {
		return "", logger.LogNewErrorf(log, "virtual devices list is empty for the vm: %s", vm.InventoryPath)
	}
	// Build a map of NVME Controller key : NVME controller name.
	// This is needed to check if disk in contention is attached to a NVME
	// controller. The virtual disk devices do not contain the controller type
	// information, but only contain the controller key information.
	nvmeControllerKeyToNameMap := make(map[int32]string)
	for _, device := range vmDevices {
		if vmDevices.TypeName(device) == "VirtualNVMEController" {
			var controllerName string
			if device.GetVirtualDevice().DeviceInfo.GetDescription() != nil {
				controllerName = device.GetVirtualDevice().DeviceInfo.GetDescription().Label
			}
			nvmeControllerKeyToNameMap[device.GetVirtualDevice().Key] = controllerName
		}
	}
	// Iterate through all the virtual disk devices and verify if virtual disk
	// is attached to NVME controller if checkNVMeController is enabled and
	// return NVME UUID by converting the backing UUID, else return the backing
	// UUID (SCSI format UUID).
	for _, device := range vmDevices {
		if virtualDisk, ok := device.(*types.VirtualDisk); ok {
			if virtualDisk.VDiskId != nil && virtualDisk.VDiskId.Id == volumeID {
				virtualDevice := device.GetVirtualDevice()
				if checkNVMeController {
					if value, ok := nvmeControllerKeyToNameMap[virtualDevice.ControllerKey]; ok {
						log.Debug("Found that the disk %q is attached to NVMe controller on vm %q", volumeID, vm)
						if strings.Contains(value, "NVME") {
							if backing, ok := virtualDevice.Backing.(*types.VirtualDiskFlatVer2BackingInfo); ok {
								uuid, err := getNvmeUUID(ctx, backing.Uuid)
								if err != nil {
									log.Errorf("failed to convert uuid to NvmeV13UUID for the vm: %s", vm.InventoryPath)
									return "", err
								}
								log.Debugf("Successfully converted diskUUID %s to NvmeV13UUID %s for volume %s on vm %+v",
									backing.Uuid, uuid, volumeID, vm)
								return uuid, nil
							}
						}
					}
				}
				if backing, ok := virtualDevice.Backing.(*types.VirtualDiskFlatVer2BackingInfo); ok {
					log.Infof("Found diskUUID %s for volume %s on vm %+v", backing.Uuid, volumeID, vm)
					return backing.Uuid, nil
				}
			}
		}

	}

	log.Debugf("Volume %s is not attached to VM: %+v", volumeID, vm)
	return "", nil
}

// getNvmeUUID returns the NVME formatted UUID.
func getNvmeUUID(ctx context.Context, uuid string) (string, error) {
	log := logger.GetLogger(ctx)
	uuidBytes, err := uuidlib.Parse(uuid)
	if err != nil {
		log.Errorf("Error while parsing uuid with err=%v", err)
		return "", err
	}
	var nvmeUUID uuidlib.UUID
	nvmeUUID[0] = uuidBytes[8]
	nvmeUUID[1] = uuidBytes[9]
	nvmeUUID[2] = uuidBytes[10]
	nvmeUUID[3] = uuidBytes[11]
	nvmeUUID[4] = uuidBytes[12]
	nvmeUUID[5] = uuidBytes[13]
	nvmeUUID[6] = uuidBytes[14]
	nvmeUUID[7] = uuidBytes[15]
	nvmeUUID[8] = ((uuidBytes[0] & 0xF) << 4) | ((uuidBytes[1] & 0xF0) >> 4)
	nvmeUUID[9] = ((uuidBytes[1] & 0xF) << 4) | ((uuidBytes[2] & 0xF0) >> 4)
	nvmeUUID[10] = ((uuidBytes[2] & 0xF) << 4) | ((uuidBytes[3] & 0xF0) >> 4)
	nvmeUUID[11] = (uuidBytes[3] & 0xF) | (uuidBytes[0] & 0xF0)
	nvmeUUID[12] = uuidBytes[4]
	nvmeUUID[13] = uuidBytes[5]
	nvmeUUID[14] = uuidBytes[6]
	nvmeUUID[15] = uuidBytes[7]
	return nvmeUUID.String(), nil
}

// IsDiskAttachedToVMs checks if the volume is attached to any of the input VMs.
// If the volume is attached to the VM, return disk uuid of the volume, else
// return empty string.
func IsDiskAttachedToVMs(ctx context.Context, volumeID string, vms []*cnsvsphere.VirtualMachine,
	checkNVMeController bool) (string, error) {
	for _, vm := range vms {
		diskUUID, err := IsDiskAttached(ctx, vm, volumeID, checkNVMeController)
		if diskUUID != "" || err != nil {
			return diskUUID, err
		}
	}
	return "", nil
}

// updateQueryResult helps update CnsQueryResult to populate
// volume.Metadata.EntityMetadata.ClusterID with value from
// volume.Metadata.ContainerCluster.ClusterId. This is required to make
// driver code compatible to vSphere 67 release.
//
// The vCenter version is read through ClientVersion because the client can be gone by the time a
// long query returns (Disconnect on SIGTERM or a configuration reload). The version is then
// unknown, and on 6.7u3 returning the result unchanged would hand callers entities with an empty
// ClusterID that look valid, so it returns an error and the caller retries on the new connection.
//
// vc is the VirtualCenter the query ran against, as the caller loaded it with defaultManager.vc().
func updateQueryResult(ctx context.Context, vc *cnsvsphere.VirtualCenter, res *cnstypes.CnsQueryResult) (
	*cnstypes.CnsQueryResult, error) {
	version, hasClient := vc.ClientVersion()
	if !hasClient {
		return nil, fmt.Errorf("vCenter %q has no active client after the query returned, "+
			"cannot tell whether the result needs its cluster ID populated", vc.Config.Host)
	}
	if version == cns.ReleaseVSAN67u3 {
		log := logger.GetLogger(ctx)
		for volumeIndex, volume := range res.Volumes {
			for metadataIndex, metadata := range volume.Metadata.EntityMetadata {
				if cnsK8sMetaEntityMetadata, ok := metadata.(*cnstypes.CnsKubernetesEntityMetadata); ok {
					cnsK8sMetaEntityMetadata.ClusterID = volume.Metadata.ContainerCluster.ClusterId
					volume.Metadata.EntityMetadata[metadataIndex] = cnsK8sMetaEntityMetadata
				} else {
					log.Debugf("metadata: %v is not of type CnsKubernetesEntityMetadata", metadata)
				}
			}
			res.Volumes[volumeIndex] = volume
		}
	}
	return res, nil
}

// setupConnection connects to CNS and updates VSphereUser to session user.
//
// It returns the CNS client the caller must use for the create; see ConnectCnsClient.
func setupConnection(ctx context.Context, virtualCenter *cnsvsphere.VirtualCenter,
	spec *cnstypes.CnsVolumeCreateSpec) (*cns.Client, error) {
	log := logger.GetLogger(ctx)
	// Set up the VC connection.
	vimClient, cnsClient, err := virtualCenter.ConnectCnsClients(ctx)
	if err != nil {
		log.Errorf("ConnectCns failed with err: %+v", err)
		return nil, err
	}
	// If the VSphereUser in the CreateSpec is different from session user,
	// update the CreateSpec.
	s, err := vimClient.SessionManager.UserSession(ctx)
	if err != nil {
		log.Errorf("failed to get usersession with err: %v", err)
		return nil, err
	}
	// Refer to this issue - https://github.com/vmware/govmomi/issues/2922
	// Session Manager -> UserSession can return nil user session with nil error
	// so handling the case for nil session.
	if s == nil {
		return nil, errors.New("nil session obtained from session manager")
	}
	if s.UserName != spec.Metadata.ContainerCluster.VSphereUser {
		log.Debugf("Update VSphereUser from %s to %s", spec.Metadata.ContainerCluster.VSphereUser, s.UserName)
		spec.Metadata.ContainerCluster.VSphereUser = s.UserName
	}
	return cnsClient, nil
}

// getPendingCreateVolumeTaskFromMap returns the CreateVolume task for a volume
// stored in the volumeTaskMap.
func getPendingCreateVolumeTaskFromMap(ctx context.Context, volNameFromInputSpec string) *object.Task {
	var task *object.Task
	log := logger.GetLogger(ctx)
	volumeTaskMapLock.Lock()
	taskDetailsInMap, ok := volumeTaskMap[volNameFromInputSpec]
	volumeTaskMapLock.Unlock()
	if ok {
		task = taskDetailsInMap.task
		log.Infof("CreateVolume task still pending for Volume: %q, with taskInfo: %+v",
			volNameFromInputSpec, task)
	}
	return task
}

// invokeCNSCreateVolume truncates the input volume name and invokes a
// CreateVolume operation for that volume on CNS.
func invokeCNSCreateVolume(ctx context.Context, virtualCenter *cnsvsphere.VirtualCenter, cnsClient *cns.Client,
	spec *cnstypes.CnsVolumeCreateSpec) (*object.Task, error) {
	var cnsCreateSpecList []cnstypes.CnsVolumeCreateSpec
	log := logger.GetLogger(ctx)
	// Truncate the volume name to make sure the name is within 80 characters
	// before calling CNS.
	if len(spec.Name) > maxLengthOfVolumeNameInCNS {
		volNameAfterTruncate := spec.Name[0 : maxLengthOfVolumeNameInCNS-1]
		log.Infof("Create Volume with name %s is too long, truncate it to %s", spec.Name, volNameAfterTruncate)
		spec.Name = volNameAfterTruncate
		log.Debugf("CNS Create Volume is called with %v", spew.Sdump(*spec))
	}
	cnsCreateSpecList = append(cnsCreateSpecList, *spec)
	task, err := cnsClient.CreateVolume(ctx, cnsCreateSpecList)
	if err != nil {
		log.Errorf("CNS CreateVolume failed from vCenter %q with err: %v", virtualCenter.Config.Host, err)
		return nil, err
	}
	return task, nil
}

// isStaticallyProvisioned returns true if the input spec is for a statically
// provisioned volume.
func isStaticallyProvisioned(spec *cnstypes.CnsVolumeCreateSpec) bool {
	var isStaticallyProvisionedBlockVolume bool
	var isStaticallyProvisionedFileVolume bool
	if spec.VolumeType == string(cnstypes.CnsVolumeTypeBlock) {
		blockBackingDetails, ok := spec.BackingObjectDetails.(*cnstypes.CnsBlockBackingDetails)
		if ok && (blockBackingDetails.BackingDiskId != "" || blockBackingDetails.BackingDiskUrlPath != "") {
			isStaticallyProvisionedBlockVolume = true
		}
	}
	if spec.VolumeType == string(cnstypes.CnsVolumeTypeFile) {
		fileBackingDetails, ok := spec.BackingObjectDetails.(*cnstypes.CnsVsanFileShareBackingDetails)
		if ok && fileBackingDetails.BackingFileId != "" {
			isStaticallyProvisionedFileVolume = true
		}
	}
	return isStaticallyProvisionedBlockVolume || isStaticallyProvisionedFileVolume
}

// getTaskResultFromTaskInfo returns the task result for a given task.
func getTaskResultFromTaskInfo(ctx context.Context, taskInfo *types.TaskInfo) (cnstypes.BaseCnsVolumeOperationResult,
	error) {
	log := logger.GetLogger(ctx)
	// Get the taskResult.
	taskResult, err := cns.GetTaskResult(ctx, taskInfo)
	if err != nil {
		log.Errorf("failed to get task result for task with ID: %q, opId: %q error: %+v",
			taskInfo.Task.Value, taskInfo.ActivationId, err)
		return nil, err
	}
	return taskResult, nil
}

// validateCreateVolumeResponseFault validates if the CreateVolume task fault.
// If it failed with an AlreadyRegistered fault, then it returns the
// CnsVolumeInfo object. Otherwise, it returns an error.
func validateCreateVolumeResponseFault(ctx context.Context, name string,
	resp *cnstypes.CnsVolumeOperationResult) (*CnsVolumeInfo, error) {
	log := logger.GetLogger(ctx)
	fault, ok := resp.Fault.Fault.(*cnstypes.CnsAlreadyRegisteredFault)
	if ok {
		log.Infof("Volume is already registered with CNS. VolumeName: %q, volumeID: %q",
			name, fault.VolumeId.Id)
		return &CnsVolumeInfo{
			DatastoreURL: "",
			VolumeID:     fault.VolumeId,
		}, nil
	}

	if lcFault, ok := resp.Fault.Fault.(*cnstypes.CnsLinkedCloneNotSupportedFault); ok {
		// Return a short, single-line error instead of a dump of the whole fault. The caller creates a full clone
		// instead and logs this error as the reason, and it is stored in the CnsVolumeOperationRequest. It is not
		// logged here: the fallback is an expected outcome, and an error-level log would raise a false alert.
		return nil, fmt.Errorf("linked clone is not supported (%s): %s",
			csifault.VimFaultCnsLinkedCloneNotSupported, linkedCloneNotSupportedReason(resp.Fault, lcFault))
	}

	log.Errorf("CreateVolume fault details for volume %q: %s", name, spew.Sdump(resp.Fault))
	return nil, logger.LogNewErrorf(log, "failed to create volume with fault: volume %q, CNS fault (%s)",
		name, describeFault(resp.Fault))

}

// maxLinkedCloneNotSupportedReasonLen bounds the reason in the error returned for a
// CnsLinkedCloneNotSupportedFault. The error is logged when the caller creates a full clone instead, and it is stored
// in the CnsVolumeOperationRequest, so it must stay small.
const maxLinkedCloneNotSupportedReasonLen = 400

// linkedCloneNotSupportedReason returns a short, single-line reason why a linked clone could not be created, from a
// CnsLinkedCloneNotSupportedFault. CNS carries the original FCD NotSupported fault as the fault cause, so prefer its
// messages (for example "Crypto ops are not supported when creating Linked Clone FCD."), then the cause's localized
// message, then the CNS reason.
func linkedCloneNotSupportedReason(fault *types.LocalizedMethodFault,
	lcFault *cnstypes.CnsLinkedCloneNotSupportedFault) string {
	var msgs []string
	if cause := lcFault.FaultCause; cause != nil {
		if notSupported, ok := cause.Fault.(*types.NotSupported); ok {
			for _, m := range notSupported.FaultMessage {
				if m.Message != "" {
					msgs = append(msgs, m.Message)
				}
			}
		}
		if len(msgs) == 0 && cause.LocalizedMessage != "" {
			msgs = append(msgs, cause.LocalizedMessage)
		}
	}
	if len(msgs) == 0 && lcFault.Reason != "" {
		msgs = append(msgs, lcFault.Reason)
	}
	if len(msgs) == 0 && fault.LocalizedMessage != "" {
		msgs = append(msgs, fault.LocalizedMessage)
	}
	if len(msgs) == 0 {
		return "CNS did not provide a reason"
	}
	// Collapse whitespace so the reason is a single line, then cap its length.
	reason := strings.Join(strings.Fields(strings.Join(msgs, " - ")), " ")
	if runes := []rune(reason); len(runes) > maxLinkedCloneNotSupportedReasonLen {
		reason = string(runes[:maxLinkedCloneNotSupportedReasonLen]) + "..."
	}
	return reason
}

// errVirtualCenterRetired marks a failure that comes from the VirtualCenter an
// operation started with having been logged out by a configuration reload (its
// client is gone). It says nothing about what happened on CNS.
var errVirtualCenterRetired = errors.New("the vCenter instance was retired by a configuration reload")

// isNotAuthenticatedErr reports whether err is a NotAuthenticated fault, that is a
// call made on a session that has ended.
func isNotAuthenticatedErr(err error) bool {
	// govmomi's checks do not look through wrapping, and callers wrap with %w.
	for ; err != nil; err = errors.Unwrap(err) {
		if soap.IsSoapFault(err) {
			switch soap.ToSoapFault(err).VimFault().(type) {
			case types.NotAuthenticated, *types.NotAuthenticated:
				return true
			}
			return false
		}
		if soap.IsVimFault(err) {
			_, ok := soap.ToVimFault(err).(*types.NotAuthenticated)
			return ok
		}
	}
	return false
}

// getCnsVolumeInfoFromTaskResult retrieves the datastoreURL and returns the
// CnsVolumeInfo object.
func getCnsVolumeInfoFromTaskResult(ctx context.Context, virtualCenter *cnsvsphere.VirtualCenter, volumeName string,
	volumeID cnstypes.CnsVolumeId, taskResult cnstypes.BaseCnsVolumeOperationResult) (*CnsVolumeInfo, string, error) {
	log := logger.GetLogger(ctx)
	var datastoreURL string
	var placementClusters []types.ManagedObjectReference
	var placementHost *types.ManagedObjectReference
	volumeCreateResult := interface{}(taskResult).(*cnstypes.CnsVolumeCreateResult)
	log.Debugf("volumeCreateResult.PlacementResults :%v", volumeCreateResult.PlacementResults)
	if volumeCreateResult.PlacementResults != nil {
		var datastoreMoRef *types.ManagedObjectReference
		for _, placementResult := range volumeCreateResult.PlacementResults {
			// For the datastore which the volume is provisioned, placementFaults
			// will not be set.
			if len(placementResult.PlacementFaults) == 0 {
				// For host-local volumes, CNS reports the selected host in the winning
				// placement result. Capture it so the caller can build PV node affinity.
				if placementResult.Host != nil {
					placementHost = placementResult.Host
					log.Debugf("placementHost:%v for volume:%q", placementHost, volumeID)
				}
				if len(placementResult.Clusters) != 0 {
					placementClusters = placementResult.Clusters
					log.Debugf("placementClusters:%v for volume:%q", placementClusters, volumeID)
				} else {
					datastoreMoRef = &placementResult.Datastore
					var dsMo mo.Datastore
					// Read under ClientMutex: Disconnect can set virtualCenter.Client to nil at any
					// time. The extra hold is a pointer read, next to a vCenter round trip.
					vimClient := virtualCenter.VimClient()
					if vimClient == nil {
						err := fmt.Errorf("%w: vCenter %q has no active client to read the datastore of volume %q",
							errVirtualCenterRetired, virtualCenter.Config.Host, volumeID.Id)
						log.Error(err)
						return nil, csifault.CSIInternalFault, err
					}
					pc := property.DefaultCollector(vimClient)
					err := pc.RetrieveOne(ctx, *datastoreMoRef, []string{"summary"}, &dsMo)
					faultType := ""
					if err != nil {
						faultType = ExtractFaultTypeFromErr(ctx, err)
						// Wrapped, not flattened through LogNewErrorf: callers
						// distinguish a lookup that ran out of context (the
						// volume exists, resume it) from one that failed on its
						// own (see isContextFailure).
						wrapped := fmt.Errorf("failed to retrieve datastore summary property: %w", err)
						log.Error(wrapped)
						return nil, faultType, wrapped
					}
					datastoreURL = dsMo.Summary.Url
					log.Debugf("datastoreURL: %q for volume:%q", datastoreURL, volumeID)
				}
				break
			}
		}
	}
	log.Infof("Volume created successfully. VolumeName: %q, volumeID: %q",
		volumeName, volumeID.Id)
	return &CnsVolumeInfo{
		DatastoreURL: datastoreURL,
		VolumeID:     volumeID,
		Clusters:     placementClusters,
		Host:         placementHost,
	}, "", nil
}

// ExtractFaultTypeFromErr extracts the fault type from err.
// Return the vim fault type if the input err is a SoapFault, and can exract the fault type of VimFault.
// Otherwise, it returns fault type as "csi.fault.Internal".
func ExtractFaultTypeFromErr(ctx context.Context, err error) string {
	log := logger.GetLogger(ctx)
	var faultType string
	if soap.IsSoapFault(err) {
		soapFault := soap.ToSoapFault(err)
		// faultType has the format like "type.XXX", XXX is the specific VimFault type.
		// For example, when VimFault in the error is NotFound, faultType will be "type.NotFound".
		faultType = reflect.TypeOf(soapFault.VimFault()).String()
		log.Infof("Extract vimfault type: +%v. SoapFault Info: +%v from err +%v", faultType, soapFault, err)
		slice := strings.Split(faultType, ".")
		vimFaultType := csifault.VimFaultPrefix + slice[1]
		return vimFaultType
	}
	log.Infof("err %+v is not a SoapFault\n", err)
	return csifault.CSIInternalFault
}

// ExtractFaultTypeFromVolumeResponseResult extracts the fault type from CnsVolumeOperationResult.
// Return the vim fault type is CnsVolumeOperationResult.Fault is set, and can extract the fault type of VimFault.
// Return "" if CnsVolumeOperationResult.Fault not set.
func ExtractFaultTypeFromVolumeResponseResult(ctx context.Context,
	resp *cnstypes.CnsVolumeOperationResult) string {
	log := logger.GetLogger(ctx)
	log.Debugf("Extracting fault type from response: %+v", resp)
	var faultType string
	fault := resp.Fault
	if fault != nil {
		// faultType has the format like "*type.XXX", XXX is the specific VimFault type.
		// For example, when CnsVolumeOperationrResult failed with ResourceInUse, faultType will be "*type.ResourceInUse".
		if fault.Fault != nil {
			faultType = reflect.TypeOf(fault.Fault).String()
			log.Infof("Extract vimfault type: %+v  vimFault: %+v Fault: %+v from resp: %+v",
				faultType, fault.Fault, fault, resp)
			slice := strings.Split(faultType, ".")
			vimFaultType := csifault.VimFaultPrefix + slice[1]
			log.Infof("returning fault: %q", vimFaultType)
			return vimFaultType
		} else {
			faultType = reflect.TypeOf(fault).String()
			log.Infof("Extract fault: %q from resp: %+v",
				faultType, resp)
			log.Infof("returning fault: %q", faultType)
			return faultType
		}
	}
	log.Info("No fault in resp %+v", resp)
	return ""
}

// invokeCNSCreateSnapshot is replaced in unit tests.
var invokeCNSCreateSnapshot = callCNSCreateSnapshot

// callCNSCreateSnapshot invokes CreateSnapshot operation for that volume on CNS.
func callCNSCreateSnapshot(ctx context.Context, virtualCenter *cnsvsphere.VirtualCenter, cnsClient *cns.Client,
	volumeID string, snapshotName string, snapshotID string) (*object.Task, error) {
	log := logger.GetLogger(ctx)
	var cnsSnapshotCreateSpecList []cnstypes.CnsSnapshotCreateSpec
	cnsSnapshotCreateSpec := cnstypes.CnsSnapshotCreateSpec{
		VolumeId: cnstypes.CnsVolumeId{
			Id: volumeID,
		},
		Description: snapshotName,
	}
	if snapshotID != "" {
		cnsSnapshotCreateSpec.SnapshotId = &cnstypes.CnsSnapshotId{Id: snapshotID}
	}
	cnsSnapshotCreateSpecList = append(cnsSnapshotCreateSpecList, cnsSnapshotCreateSpec)

	log.Infof("Calling CnsClient.CreateSnapshots: VolumeID [%q] Description [%q]"+
		" cnsSnapshotCreateSpecList [%#v]", volumeID, snapshotName, cnsSnapshotCreateSpecList)
	task, err := cnsClient.CreateSnapshots(ctx, cnsSnapshotCreateSpecList)
	if err != nil {
		log.Errorf("CNS CreateSnapshots failed from vCenter %q with err: %v", virtualCenter.Config.Host, err)
		return nil, err
	}

	return task, err
}

// invokeCNSDeleteSnapshot invokes DeleteSnapshot operation for that volume on CNS.
func invokeCNSDeleteSnapshot(ctx context.Context, virtualCenter *cnsvsphere.VirtualCenter, cnsClient *cns.Client,
	volumeID string, snapshotID string) (*object.Task, error) {
	log := logger.GetLogger(ctx)
	var cnsSnapshotDeleteSpecList []cnstypes.CnsSnapshotDeleteSpec
	cnsSnapshotDeleteSpec := cnstypes.CnsSnapshotDeleteSpec{
		VolumeId: cnstypes.CnsVolumeId{
			Id: volumeID,
		},
		SnapshotId: cnstypes.CnsSnapshotId{
			Id: snapshotID,
		},
	}
	cnsSnapshotDeleteSpecList = append(cnsSnapshotDeleteSpecList, cnsSnapshotDeleteSpec)

	// Call the CNS DeleteSnapshots
	log.Infof("Calling CnsClient.DeleteSnapshots: VolumeID [%q] SnapshotID [%q] "+
		"cnsSnapshotDeleteSpecList [%#v]", volumeID, snapshotID, cnsSnapshotDeleteSpec)
	deleteSnapshotsTask, err := cnsClient.DeleteSnapshots(ctx, cnsSnapshotDeleteSpecList)
	if err != nil {
		log.Errorf("CNS DeleteSnapshots failed from vCenter %q with err: %v", virtualCenter.Config.Host, err)
		return nil, err
	}

	return deleteSnapshotsTask, err
}

// getPendingCreateSnapshotTaskFromMap returns the CreateSnapshot task for a snapshot
// stored in the snapshotTaskMap.
func getPendingCreateSnapshotTaskFromMap(ctx context.Context, snapshotName string) *object.Task {
	var task *object.Task
	log := logger.GetLogger(ctx)
	snapshotTaskMapLock.Lock()
	taskDetailsInMap, ok := snapshotTaskMap[snapshotName]
	snapshotTaskMapLock.Unlock()
	if ok {
		task = taskDetailsInMap.task
		log.Infof("CreateSnapshot task still pending for Snapshot: %q, with taskInfo: %+v",
			snapshotName, task)
	}
	return task
}

// validateVolumeCapacity queries the CNS volume and validates the returned size with
// input size.
// Returns true if the volume capacity is greater than or equal to the input size.
func validateVolumeCapacity(ctx context.Context, m *defaultManager, vc *cnsvsphere.VirtualCenter,
	volumeID string, size int64) bool {
	log := logger.GetLogger(ctx)
	queryFilter := cnstypes.CnsQueryFilter{
		VolumeIds: []cnstypes.CnsVolumeId{{Id: volumeID}},
	}
	querySelection := cnstypes.CnsQuerySelection{
		Names: []string{
			string(cnstypes.QuerySelectionNameTypeBackingObjectDetails),
		},
	}
	queryResult, queryAllVolumeErr := m.queryAllVolume(ctx, vc, queryFilter, querySelection)
	if queryAllVolumeErr != nil {
		log.Debugf("failed to query CNS for volume %s with error: %v. Cannot "+
			"determine volume capacity.", volumeID, queryAllVolumeErr)
		return false
	}
	return len(queryResult.Volumes) > 0 &&
		queryResult.Volumes[0].BackingObjectDetails.GetCnsBackingObjectDetails().CapacityInMb >= size
}

// validateSnapshotDeleted queries the CNS snapshot and validates whether the specific snapshot is deleted
// returns true if the specific snapshot is deleted
func validateSnapshotDeleted(ctx context.Context, m *defaultManager, vc *cnsvsphere.VirtualCenter,
	volumeID string, snapshotID string) bool {
	log := logger.GetLogger(ctx)

	snapshotQueryFilter := cnstypes.CnsSnapshotQueryFilter{
		SnapshotQuerySpecs: []cnstypes.CnsSnapshotQuerySpec{
			{VolumeId: cnstypes.CnsVolumeId{Id: volumeID}, SnapshotId: &cnstypes.CnsSnapshotId{Id: snapshotID}},
		},
		Cursor: &cnstypes.CnsCursor{Offset: 0, Limit: 1},
	}

	querySnapshotResult, querySnapshotErr := m.querySnapshots(ctx, vc, snapshotQueryFilter)
	if querySnapshotErr != nil {
		log.Errorf("failed to validate for snapshot %s on volume %s with error: %v. "+
			"Cannot determine whether the snapshot is deleted or not", snapshotID, volumeID, querySnapshotErr)
		return false
	}

	if len(querySnapshotResult.Entries) == 0 {
		log.Infof("failed to validate for snapshot %s on volume %s as the "+
			"querySnapshotResult.Entries is empty", snapshotID, volumeID)
		return false
	}

	if querySnapshotResult.Entries[0].Error == nil {
		log.Infof("result of CNS query CNS for snapshot %s on volume %s "+
			"does not contain any error", snapshotID, volumeID)
		return false
	}

	faultInQuerySnapshotResult := querySnapshotResult.Entries[0].Error.Fault
	log.Infof("fault in the result of query CNS for snapshot %s on volume %s: %v",
		snapshotID, volumeID, spew.Sdump(querySnapshotResult.Entries[0].Error.Fault))

	return cnsvsphere.IsCnsSnapshotNotFoundError(soap.WrapVimFault(faultInQuerySnapshotResult))
}

// lookupCreatedSnapshot is replaced in unit tests.
var lookupCreatedSnapshot = queryCreatedSnapshotByName

// queryCreatedSnapshotByName looks for the snapshot named snapshotName on the volume. found is false only when
// CNS answered and the snapshot is not there. A failed query returns an error, because then nothing is known
// about the snapshot.
func queryCreatedSnapshotByName(ctx context.Context, m *defaultManager, vc *cnsvsphere.VirtualCenter, volumeID string,
	snapshotName string) (snapshot *cnstypes.CnsSnapshot, found bool, err error) {
	log := logger.GetLogger(ctx)

	snapshotQuerySpec := cnstypes.CnsSnapshotQuerySpec{
		VolumeId: cnstypes.CnsVolumeId{
			Id: volumeID,
		},
	}
	snapshotQueryFilter := cnstypes.CnsSnapshotQueryFilter{
		SnapshotQuerySpecs: []cnstypes.CnsSnapshotQuerySpec{snapshotQuerySpec},
		Cursor: &cnstypes.CnsCursor{
			Offset: 0,
			Limit:  int64(128),
		},
	}

	snapshotQueryResult, err := m.querySnapshots(ctx, vc, snapshotQueryFilter)
	if err != nil {
		return nil, false, fmt.Errorf("failed to query the snapshots of volume %q: %w", volumeID, err)
	}
	if snapshotQueryResult == nil {
		log.Info("Observed empty SnapshotQueryResult")
		return nil, false, nil
	}
	if len(snapshotQueryResult.Entries) == 0 {
		log.Infof("QuerySnapshots retrieved no results for the spec: %+v", snapshotQuerySpec)
		return nil, false, nil
	}
	for _, snapshotInfo := range snapshotQueryResult.Entries {
		if snapshotInfo.Snapshot.Description == snapshotName {
			return &snapshotInfo.Snapshot, true, nil
		}
	}
	return nil, false, nil
}

// IsNotFoundFault returns true if a given faultType value is vim.fault.NotFound
func IsNotFoundFault(ctx context.Context, faultType string) bool {
	log := logger.GetLogger(ctx)
	log.Infof("Checking fault type: %q is vim.fault.NotFound", faultType)
	return faultType == "vim.fault.NotFound"

}

// IsNotSupportedFault returns true if a given fault is NotSupported fault
func IsNotSupportedFault(ctx context.Context, fault *types.LocalizedMethodFault) bool {
	log := logger.GetLogger(ctx)
	if cnsFault, ok := fault.Fault.(*cnstypes.CnsFault); ok {
		if cause := cnsFault.FaultCause; cause != nil {
			if innerfault, ok := cause.Fault.(*types.NotSupported); ok {
				log.Info("observed NotSupported fault")
				return true
			} else {
				log.Infof("observed fault: %T", innerfault)
				return false
			}
		} else {
			log.Errorf("observed fault with nil cause")
		}
	} else {
		log.Errorf("can not typecast fault to CnsFault")
	}
	return false
}

func IsNotSupportedFaultType(ctx context.Context, faultType string) bool {
	log := logger.GetLogger(ctx)
	log.Infof("Checking fault type: %q is vim25:NotSupported", faultType)
	return faultType == "vim25:NotSupported"
}

// IsCnsVolumeAlreadyExistsFault returns true if a given faultType value is vim.fault.CnsVolumeAlreadyExistsFault.
//
// CNS CreateVolume throws this fault when a volume with the requested VolumeId
// already exists (either just created by this call, or left over from an
// earlier attempt that used the same deterministic VolumeId), but that volume
// lives on a datastore, cluster, or host outside the placement scope requested
// in the current CnsVolumeCreateSpec:
//   - the volume's datastore is not in the requested Datastores list, or
//   - none of the clusters backing the volume's datastore are in the requested
//     ActiveClusters (multiple clusters per vSphere Zone), or
//   - the volume's host is not in the requested Hosts (host-local placement).
//
// CNS cannot silently reuse such a volume, since doing so would place the
// workload's data outside the domain/zone/host actually requested, so it fails
// the request instead. Callers respond by deleting the out-of-scope volume and
// retrying CreateVolume so a fresh volume lands within the current request's
// scope — see createVolumeWithTransaction in manager.go and
// CreateBlockVolumeUtilForMultiVC in vsphereutil.go.
func IsCnsVolumeAlreadyExistsFault(ctx context.Context, faultType string) bool {
	log := logger.GetLogger(ctx)
	log.Infof("Checking fault type: %q is vim.fault.CnsVolumeAlreadyExistsFault", faultType)
	return faultType == "vim.fault.CnsVolumeAlreadyExistsFault"
}

// IsCnsLinkedCloneNotSupportedFault returns true if a given faultType value is
// vim.fault.CnsLinkedCloneNotSupportedFault.
//
// CNS CreateVolume returns it, instead of a CnsFault with a NotSupported cause, when it cannot create a volume as a
// linked clone of a snapshot because FCD rejected the request as unsupported. Callers create a full clone instead.
// Not every vCenter returns it, so callers must keep handling the generic "vim25:NotSupported" fault, which they
// handle as before, for the ones that do not.
func IsCnsLinkedCloneNotSupportedFault(ctx context.Context, faultType string) bool {
	log := logger.GetLogger(ctx)
	log.Debugf("Checking fault type: %q is %s", faultType, csifault.VimFaultCnsLinkedCloneNotSupported)
	return faultType == csifault.VimFaultCnsLinkedCloneNotSupported
}

// IsCnsNotRegisteredFault checks if the fault is CnsNotRegisteredFault
func IsCnsNotRegisteredFault(ctx context.Context, fault *types.LocalizedMethodFault) bool {
	log := logger.GetLogger(ctx)
	if fault == nil || fault.Fault == nil {
		log.Infof("fault is nil or fault.Fault is nil. Not a CnsNotRegisteredFault")
		return false
	}
	if _, ok := fault.Fault.(*cnstypes.CnsNotRegisteredFault); ok {
		log.Infof("observed CnsNotRegisteredFault")
		return true
	}
	return false
}

// terminalFaultMessageKeys maps vCenter fault message keys to a description of the cause, for
// faults which cannot be resolved by retrying the same operation. vCenter often reports these
// using generic fault types such as InvalidDeviceSpec, which are also used for transient
// reasons, so faults are classified by message key and not by fault type.
var terminalFaultMessageKeys = map[string]string{
	"removeDiskAfterVMSnapshot": "the disk is part of a VM snapshot",
}

// TerminalError is an error caused by a fault which cannot be resolved by retrying
// the same operation right away. It can be resolved once its cause goes away,
// for example when the VM snapshot holding the disk is deleted.
type TerminalError struct {
	// Cause describes why the operation cannot succeed.
	Cause string
	Err   error
}

func (e *TerminalError) Error() string {
	return fmt.Sprintf("%s (terminal fault: %s)", e.Err, e.Cause)
}

func (e *TerminalError) Unwrap() error {
	return e.Err
}

// IsTerminalError returns true if retrying err right away cannot succeed, so callers should
// retry it only at a long interval. An error joined with errors.Join is terminal only if
// every error in it is terminal, so that a joined transient error still gets the regular retry.
func IsTerminalError(err error) bool {
	switch e := err.(type) {
	case nil:
		return false
	case *TerminalError:
		return true
	case interface{ Unwrap() []error }:
		found := false
		for _, joinedErr := range e.Unwrap() {
			if joinedErr == nil {
				continue
			}
			if !IsTerminalError(joinedErr) {
				return false
			}
			found = true
		}
		return found
	}
	return IsTerminalError(errors.Unwrap(err))
}

// GetTerminalFaultCause returns the cause of the fault and true if the fault is terminal.
// CNS reports vCenter task failures as a CnsFault whose FaultCause holds the actual fault,
// so the whole FaultCause chain is checked.
func GetTerminalFaultCause(fault *types.LocalizedMethodFault) (string, bool) {
	for fault != nil && fault.Fault != nil {
		methodFault := fault.Fault.GetMethodFault()
		if methodFault == nil {
			return "", false
		}
		for _, msg := range methodFault.FaultMessage {
			for key, cause := range terminalFaultMessageKeys {
				if strings.Contains(msg.Key, key) {
					return cause, true
				}
			}
		}
		fault = methodFault.FaultCause
	}
	return "", false
}

// wrapIfTerminalFault wraps err in a TerminalError if the fault is terminal.
func wrapIfTerminalFault(fault *types.LocalizedMethodFault, err error) error {
	if cause, ok := GetTerminalFaultCause(fault); ok {
		return &TerminalError{Cause: cause, Err: err}
	}
	return err
}
