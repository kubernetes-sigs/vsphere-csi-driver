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
	"testing"

	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

func TestSavedAttachmentVM(t *testing.T) {
	t.Run("BIOS UUID", func(t *testing.T) { testSavedAttachmentVM(t, false) })
	t.Run("instance UUID", func(t *testing.T) { testSavedAttachmentVM(t, true) })
}

func testSavedAttachmentVM(t *testing.T, instanceUUID bool) {
	model := simulator.VPX()
	model.Machine = 1
	err := model.Run(func(ctx context.Context, client *vim25.Client) error {
		vms, err := find.NewFinder(client).VirtualMachineList(ctx, "/*/vm/*")
		if err != nil {
			return err
		}
		vm := vms[0]
		vc := &vsphere.VirtualCenter{
			Client: &govmomi.Client{Client: client},
			Config: &vsphere.VirtualCenterConfig{Host: commontypes.NewFQDN("vc.example")},
		}
		simVM := simulator.Map(ctx).Get(vm.Reference()).(*simulator.VirtualMachine)
		uuid := simVM.Config.Uuid
		if instanceUUID {
			uuid = simVM.Config.InstanceUuid
		}
		identity, err := AttachmentVMIdentity(vc, &vsphere.VirtualMachine{VirtualMachine: vm, UUID: uuid})
		if err != nil {
			return err
		}
		for _, tc := range []struct {
			name     string
			state    types.VirtualMachineConnectionState
			noConfig bool
			vmUUID   string
			vcUUID   string
			code     codes.Code
		}{
			{name: "connected", state: types.VirtualMachineConnectionStateConnected},
			{name: "inaccessible", state: types.VirtualMachineConnectionStateInaccessible, code: codes.Unavailable},
			{name: "disconnected", state: types.VirtualMachineConnectionStateDisconnected, code: codes.Unavailable},
			{name: "invalid", state: types.VirtualMachineConnectionStateInvalid, code: codes.Unavailable},
			{name: "missing config", state: types.VirtualMachineConnectionStateConnected,
				noConfig: true, code: codes.Unavailable},
			{name: "different VM", state: types.VirtualMachineConnectionStateConnected,
				vmUUID: "different", code: codes.FailedPrecondition},
			{name: "different vCenter", vcUUID: "different", code: codes.FailedPrecondition},
		} {
			t.Run(tc.name, func(t *testing.T) {
				oldState, oldConfig := simVM.Runtime.ConnectionState, simVM.Config
				defer func() { simVM.Runtime.ConnectionState, simVM.Config = oldState, oldConfig }()
				simVM.Runtime.ConnectionState = tc.state
				if tc.noConfig {
					simVM.Config = nil
				}
				metadata := make(map[string]string)
				for k, v := range identity {
					metadata[k] = v
				}
				if tc.vmUUID != "" {
					metadata[AttributeVmUUID] = tc.vmUUID
				}
				if tc.vcUUID != "" {
					metadata[AttributeVCenterInstanceUUID] = tc.vcUUID
				}
				found, err := GetSavedAttachmentVM(ctx, vc, metadata, instanceUUID)
				if status.Code(err) != tc.code {
					logger.GetLogger(t.Context()).Errorw("Unexpected saved VM lookup result", "test", t.Name(),
						"vm", found, "error", err, "expectedCode", tc.code)
					t.FailNow()
				}
				if tc.code == codes.OK && (found == nil || found.Reference() != vm.Reference()) {
					logger.GetLogger(t.Context()).Errorw("Expected original VM", "test", t.Name(), "vm", found)
					t.FailNow()
				}
				if tc.code != codes.OK && found != nil {
					logger.GetLogger(t.Context()).Errorw("Unexpected VM on error", "test", t.Name(), "vm", found)
					t.FailNow()
				}
			})
		}
		t.Run("partial metadata", func(t *testing.T) {
			_, err := GetSavedAttachmentVM(ctx, vc, map[string]string{AttributeVmMoRef: vm.Reference().Value}, instanceUUID)
			if status.Code(err) != codes.FailedPrecondition {
				logger.GetLogger(t.Context()).Errorw("Expected incomplete identity failure", "test", t.Name(), "error", err)
				t.FailNow()
			}
		})
		t.Run("deleted", func(t *testing.T) {
			simulator.Map(ctx).Remove(simulator.NewContext(), vm.Reference())
			found, err := GetSavedAttachmentVM(ctx, vc, identity, instanceUUID)
			if err != nil || found != nil {
				logger.GetLogger(t.Context()).Errorw("Expected successful cleanup for deleted VM", "test", t.Name(),
					"vm", found, "error", err)
				t.FailNow()
			}
		})
		return nil
	})
	if err != nil {
		logger.GetLogger(t.Context()).Errorw("Test operation failed", "test", t.Name(), "error", err)
		t.FailNow()
	}
}

func TestAttachmentVMDeletedFault(t *testing.T) {
	ref := types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-1"}
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"exact VM", soap.WrapVimFault(&types.ManagedObjectNotFound{Obj: ref}), true},
		{"other VM", soap.WrapVimFault(&types.ManagedObjectNotFound{
			Obj: types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-2"}}), false},
		{"access denied", soap.WrapVimFault(&types.NoPermission{}), false},
		{"lookup miss", vsphere.ErrVMNotFound, false},
		{"timeout", context.DeadlineExceeded, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isAttachmentVMDeleted(tc.err, ref); got != tc.want {
				logger.GetLogger(t.Context()).Errorw("Unexpected deleted-VM classification", "test", t.Name(),
					"actual", got, "expected", tc.want)
				t.FailNow()
			}
		})
	}
}
