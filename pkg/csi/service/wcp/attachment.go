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
	"errors"
	"slices"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/vmware/govmomi/vim25/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/wait"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	csifault "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fault"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// getPodVMForUnpublish searches by UUID first and uses the reference saved at attach
// time only when that search finds nothing.
func getPodVMForUnpublish(ctx context.Context, vc *vsphere.VirtualCenter, datacenter string,
	metadata map[string]string) (*vsphere.VirtualMachine, error) {
	log := logger.GetLogger(ctx).With("datacenter", datacenter, "vmUUID", metadata[common.AttributeVmUUID])
	uuid := metadata[common.AttributeVmUUID]
	if uuid == "" {
		return nil, status.Error(codes.FailedPrecondition, "attachment has no PodVM identity")
	}
	vm, err := getVMByInstanceUUIDInDatacenter(ctx, vc, datacenter, uuid)
	if errors.Is(err, vsphere.ErrVMNotFound) {
		if metadata[common.AttributeVmMoRef] == "" && metadata[common.AttributeVCenterInstanceUUID] == "" {
			return nil, nil
		}
		return common.GetSavedAttachmentVM(ctx, vc, metadata, true)
	}
	if err != nil {
		log.Errorw("Cannot look up PodVM", "error", err)
		return nil, status.Errorf(codes.Unavailable, "cannot look up PodVM: %v", err)
	}
	if vm == nil {
		return nil, status.Error(codes.Unavailable, "PodVM UUID lookup returned no VM")
	}
	identity, err := common.AttachmentVMIdentity(vc, vm)
	if err != nil {
		log.Errorw("Cannot identify PodVM", "vmMoRef", vm.Reference(), "error", err)
		return nil, status.Errorf(codes.Unavailable, "cannot identify PodVM: %v", err)
	}
	return common.GetSavedAttachmentVM(ctx, vc, identity, true)
}

// checkPodVMAttachment returns a VM only after reading its devices successfully.
// nil, false, nil means the exact saved VM reference is gone.
func checkPodVMAttachment(ctx context.Context, vc *vsphere.VirtualCenter, datacenter string,
	metadata map[string]string, volumeID string) (*vsphere.VirtualMachine, bool, error) {
	vm, err := getPodVMForUnpublish(ctx, vc, datacenter, metadata)
	if err != nil || vm == nil {
		return nil, false, err
	}
	log := logger.GetLogger(ctx).With("volumeID", volumeID, "vmMoRef", vm.Reference())
	devices, err := vm.Device(ctx)
	if err != nil {
		log.Errorw("Cannot verify volume on PodVM", "error", err)
		return nil, false, status.Errorf(codes.Unavailable, "cannot verify volume on PodVM: %v", err)
	}
	if len(devices) == 0 {
		log.Error("Device list is empty for PodVM")
		return nil, false, status.Error(codes.Unavailable, "device list is empty for PodVM")
	}
	// Presence depends on the FCD ID, not the availability or format of the
	// backing UUID. A matching disk with unreadable backing is still attached.
	for _, device := range devices {
		if disk, ok := device.(*types.VirtualDisk); ok && disk.VDiskId != nil && disk.VDiskId.Id == volumeID {
			return vm, true, nil
		}
	}
	return vm, false, nil
}

type podAttachmentCheck func(context.Context) (*vsphere.VirtualMachine, bool, error)

// waitForPodVMDetach never carries an earlier attached observation across a
// failed check. Unknown state ends this RPC with an error for the attacher to
// retry; only a verified attachment is eligible for the timeout fallback.
func waitForPodVMDetach(ctx context.Context, interval, timeout time.Duration,
	check podAttachmentCheck) (*vsphere.VirtualMachine, error) {
	var attachedVM *vsphere.VirtualMachine
	err := wait.PollUntilContextTimeout(ctx, interval, timeout, true, func(ctx context.Context) (bool, error) {
		attachedVM = nil
		vm, attached, err := check(ctx)
		if err != nil {
			return false, err
		}
		if !attached {
			return true, nil
		}
		attachedVM = vm
		return false, nil
	})
	return attachedVM, err
}

func (c *controller) unpublishPodVolume(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest,
	csiDetachEnabled bool) (string, error) {
	log := logger.GetLogger(ctx).With("volumeID", req.VolumeId, "nodeID", req.NodeId)
	finish := func() (string, error) {
		if err := commonco.ContainerOrchestratorUtility.ClearFakeAttached(ctx, req.VolumeId); err != nil {
			return csifault.CSIInternalFault, err
		}
		return "", nil
	}
	va, err := commonco.ContainerOrchestratorUtility.GetVolumeAttachment(ctx, req.VolumeId, req.NodeId)
	if apierrors.IsNotFound(err) {
		// Preserve the existing idempotent cleanup when the VA is already gone.
		log.Info("VolumeAttachment is already removed")
		return finish()
	}
	if err != nil {
		log.Errorw("Cannot read VolumeAttachment", "error", err)
		return csifault.CSIInternalFault, status.Errorf(codes.Unavailable, "cannot read VolumeAttachment: %v", err)
	}
	if va == nil {
		return csifault.CSIInternalFault, status.Error(codes.Unavailable, "VolumeAttachment lookup returned no object")
	}
	metadata := va.Status.AttachmentMetadata
	if metadata[common.AttributeFakeAttached] == "true" {
		// Fake attaches do not publish a real PodVM attachment identity.
		return finish()
	}
	if metadata[common.AttributeVmUUID] == "" {
		if !va.Status.Attached {
			return finish()
		}
		return csifault.CSIInternalFault, status.Error(codes.FailedPrecondition, "attachment has no PodVM UUID")
	}
	vcdcMap, err := getDatacenterFromConfig(c.manager.CnsConfig)
	if err != nil {
		log.Errorw("Cannot get configured datacenter", "error", err)
		return csifault.CSIInternalFault, status.Errorf(codes.Internal, "cannot get configured datacenter: %v", err)
	}
	var vcHost, datacenter string
	for host, dc := range vcdcMap {
		vcHost, datacenter = host, dc
	}
	log = log.With("vCenter", vcHost, "datacenter", datacenter, "vmUUID", metadata[common.AttributeVmUUID])
	vc, err := c.manager.VcenterManager.GetVirtualCenter(ctx, commontypes.NewFQDN(vcHost))
	if err != nil {
		log.Errorw("Cannot get vCenter", "error", err)
		return csifault.CSIInternalFault, status.Errorf(codes.Unavailable, "cannot get vCenter: %v", err)
	}
	if err := vc.Connect(ctx); err != nil {
		log.Errorw("Cannot connect to vCenter", "error", err)
		return csifault.CSIInternalFault, status.Errorf(codes.Unavailable, "cannot connect to vCenter: %v", err)
	}
	if csiDetachEnabled {
		vm, err := getPodVMForUnpublish(ctx, vc, datacenter, metadata)
		if err != nil {
			return csifault.CSIInternalFault, err
		}
		if vm != nil {
			if fault, err := common.DetachVolumeUtil(ctx, c.manager.VolumeManager, vm, req.VolumeId); err != nil {
				log.Errorw("Failed to detach volume", "vmMoRef", vm.Reference(), "error", err)
				return fault, status.Errorf(codes.Internal, "failed to detach volume: %v", err)
			}
		}
		return finish()
	}

	check := func(ctx context.Context) (*vsphere.VirtualMachine, bool, error) {
		return checkPodVMAttachment(ctx, vc, datacenter, metadata, req.VolumeId)
	}
	vm, err := waitForPodVMDetach(ctx, 5*time.Second, 4*time.Minute, check)
	if err == nil {
		return finish()
	}
	if vm == nil || ctx.Err() != nil {
		if _, ok := status.FromError(err); ok {
			return csifault.CSIInternalFault, err
		}
		log.Errorw("Could not verify volume detach", "error", err)
		return csifault.CSIInternalFault, status.Errorf(codes.Unavailable, "could not verify volume detach: %v", err)
	}
	// The poll's own deadline expired with the disk still attached. Recheck
	// before considering the existing powered-off VM or relocation fallbacks.
	vm, attached, err := check(ctx)
	if err != nil {
		return csifault.CSIInternalFault, err
	}
	if !attached {
		return finish()
	}
	fault, err := c.detachPodVMAfterTimeout(ctx, req, vm)
	if err != nil {
		return fault, err
	}
	return finish()
}

// detachPodVMAfterTimeout handles a verified, still-attached PodVM after polling.
// A different VA is useful only when the PodVM's actual host confirms relocation.
func (c *controller) detachPodVMAfterTimeout(ctx context.Context,
	req *csi.ControllerUnpublishVolumeRequest, vm *vsphere.VirtualMachine) (string, error) {
	log := logger.GetLogger(ctx).With("volumeID", req.VolumeId, "nodeID", req.NodeId, "vmMoRef", vm.Reference())
	nodes := commonco.ContainerOrchestratorUtility.GetNodesForVolumes(ctx, []string{req.VolumeId})[req.VolumeId]
	if len(nodes) == 0 {
		log.Error("Cannot determine nodes for still-attached volume")
		return csifault.CSIInternalFault, status.Error(codes.Unavailable, "cannot determine nodes for still-attached volume")
	}
	if len(nodes) == 1 && nodes[0] == req.NodeId {
		powerState, err := vm.PowerState(ctx)
		if err != nil {
			log.Errorw("Cannot read PodVM power state", "error", err)
			return csifault.CSIInternalFault, status.Errorf(codes.Unavailable, "cannot read PodVM power state: %v", err)
		}
		if powerState != types.VirtualMachinePowerStatePoweredOff {
			log.Errorw("Volume is still attached to PodVM", "powerState", powerState)
			return csifault.CSIDiskNotDetachedFault, status.Error(codes.Unavailable, "volume is still attached to PodVM")
		}
		if fault, err := common.DetachVolumeUtil(ctx, c.manager.VolumeManager, vm, req.VolumeId); err != nil {
			log.Errorw("Failed to detach volume from powered-off PodVM", "error", err)
			return fault, status.Errorf(codes.Internal, "failed to detach volume from powered-off PodVM: %v", err)
		}
		return "", nil
	}
	// A different VA alone does not prove the original PodVM moved. Confirm
	// its current ESXi host before completing cleanup on the old node.
	host, err := vm.HostSystem(ctx)
	if err != nil {
		log.Errorw("Cannot read PodVM host", "error", err)
		return csifault.CSIInternalFault, status.Errorf(codes.Unavailable, "cannot read PodVM host: %v", err)
	}
	owners, err := commonco.ContainerOrchestratorUtility.GetNodeIDtoNameMap(ctx)
	if err != nil {
		log.Errorw("Cannot read ESXi host ownership", "error", err)
		return csifault.CSIInternalFault, status.Errorf(codes.Unavailable, "cannot read ESXi host ownership: %v", err)
	}
	if owner := owners[host.Reference().Value]; owner != req.NodeId && slices.Contains(nodes, owner) {
		log.Infow("PodVM moved; completing unpublish on previous node", "currentNodeID", owner)
		return "", nil
	}
	log.Errorw("Volume remains attached and PodVM relocation is not verified", "hostMoRef", host.Reference(),
		"attachmentNodes", nodes)
	return csifault.CSIDiskNotDetachedFault, status.Error(codes.Unavailable,
		"volume remains attached and PodVM relocation is not verified")
}
