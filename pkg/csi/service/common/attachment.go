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

package common

import (
	"context"
	"errors"
	"strings"

	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// AttachmentVMIdentity returns the VM and vCenter identity to persist in PublishContext.
func AttachmentVMIdentity(vc *vsphere.VirtualCenter, vm *vsphere.VirtualMachine) (map[string]string, error) {
	if vm.UUID == "" || vm.Reference().Type != "VirtualMachine" || vm.Reference().Value == "" ||
		vc.Client.ServiceContent.About.InstanceUuid == "" {
		return nil, errors.New("cannot persist incomplete attachment VM identity")
	}
	return map[string]string{
		AttributeVmMoRef:             vm.Reference().Value,
		AttributeVmUUID:              vm.UUID,
		AttributeVCenterInstanceUUID: vc.Client.ServiceContent.About.InstanceUuid,
	}, nil
}

// GetSavedAttachmentVM validates a persisted VM reference against the connected vCenter.
// A nil VM with no error means the exact reference no longer exists. instanceUUID
// selects the PodVM instance UUID for WCP, rather than the BIOS UUID for vanilla.
func GetSavedAttachmentVM(ctx context.Context, vc *vsphere.VirtualCenter,
	metadata map[string]string, instanceUUID bool) (*vsphere.VirtualMachine, error) {
	vmID := metadata[AttributeVmMoRef]
	vmUUID := metadata[AttributeVmUUID]
	vcUUID := metadata[AttributeVCenterInstanceUUID]
	log := logger.GetLogger(ctx).With("vmMoRef", vmID, "vmUUID", vmUUID, "vCenterInstanceUUID", vcUUID)
	if vmID == "" || vmUUID == "" || vcUUID == "" {
		return nil, status.Error(codes.FailedPrecondition, "attachment has incomplete VM identity")
	}
	if vc.Client.ServiceContent.About.InstanceUuid != vcUUID {
		return nil, status.Error(codes.FailedPrecondition, "attachment belongs to a different vCenter instance")
	}
	ref := types.ManagedObjectReference{Type: "VirtualMachine", Value: vmID}
	vm := object.NewVirtualMachine(vc.Client.Client, ref)
	var properties mo.VirtualMachine
	uuidProperty := "config.uuid"
	if instanceUUID {
		uuidProperty = "config.instanceUuid"
	}
	err := vm.Properties(ctx, ref, []string{uuidProperty, "runtime.connectionState"}, &properties)
	if err != nil {
		if isAttachmentVMDeleted(err, ref) {
			// Preserve idempotent cleanup for a deleted VM, as CNS DetachVolume
			// already does for ManagedObjectNotFound on its exact target.
			return nil, nil
		}
		log.Errorw("Cannot inspect saved VM", "error", err)
		return nil, status.Errorf(codes.Unavailable, "cannot inspect saved VM: %v", err)
	}
	var actualUUID string
	if properties.Config != nil {
		actualUUID = properties.Config.Uuid
		if instanceUUID {
			actualUUID = properties.Config.InstanceUuid
		}
	}
	if properties.Runtime.ConnectionState != types.VirtualMachineConnectionStateConnected || actualUUID == "" {
		log.Errorw("Saved VM is not accessible", "connectionState", properties.Runtime.ConnectionState,
			"actualVMUUID", actualUUID)
		return nil, status.Error(codes.Unavailable, "saved VM is not accessible")
	}
	if !strings.EqualFold(actualUUID, vmUUID) {
		log.Errorw("Saved VM UUID does not match attachment", "actualVMUUID", actualUUID)
		return nil, status.Error(codes.FailedPrecondition, "saved VM UUID does not match attachment")
	}
	return &vsphere.VirtualMachine{
		VirtualMachine:    vm,
		VirtualCenterHost: vc.Config.Host,
		UUID:              vmUUID,
	}, nil
}

// PropertyCollector can report a fault either as an RPC SOAP fault or in a
// property's MissingSet (a wrapped VimFault). Only the exact target is evidence
// of deletion; a missing collector or another VM is not.
func isAttachmentVMDeleted(err error, ref types.ManagedObjectReference) bool {
	if vsphere.IsManagedObjectNotFound(err, ref) {
		return true
	}
	if soap.IsVimFault(err) {
		if fault, ok := soap.ToVimFault(err).(*types.ManagedObjectNotFound); ok {
			return fault.Obj.Type == ref.Type && fault.Obj.Value == ref.Value
		}
	}
	return false
}
