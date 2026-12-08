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

package vanilla

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	storagev1 "k8s.io/api/storage/v1"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/node"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
)

type simulatorNodes struct {
	NodeManagerInterface
	dcs []*object.Datacenter
}

func (n simulatorNodes) GetNodeVMByNameOrUUID(context.Context, string) (*vsphere.VirtualMachine, error) {
	return nil, node.ErrNodeNotFound
}

func (n simulatorNodes) GetNodeVMByUuid(ctx context.Context, uuid string) (*vsphere.VirtualMachine, error) {
	for _, dc := range n.dcs {
		vm, err := (&vsphere.Datacenter{Datacenter: dc}).GetVirtualMachineByUUID(ctx, uuid, false)
		if err == nil {
			return vm, nil
		}
		if err != vsphere.ErrVMNotFound {
			return nil, err
		}
	}
	return nil, vsphere.ErrVMNotFound
}

type simulatorVCs struct {
	vsphere.VirtualCenterManager
	vc *vsphere.VirtualCenter
}

func (v simulatorVCs) GetVirtualCenter(context.Context, commontypes.FQDN) (*vsphere.VirtualCenter, error) {
	return v.vc, nil
}

func TestVanillaGetVMForUnpublishWithInaccessibleVMWhoseUUIDLookupReturnsNothing(t *testing.T) {
	oldCO := commonco.ContainerOrchestratorUtility
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = oldCO })

	model := simulator.VPX()
	model.Machine = 1
	err := model.Run(func(ctx context.Context, client *vim25.Client) error {
		finder := find.NewFinder(client)
		vms, err := finder.VirtualMachineList(ctx, "/*/vm/*")
		require.NoError(t, err)
		dcs, err := finder.DatacenterList(ctx, "*")
		require.NoError(t, err)
		vm := vms[0]
		simVM := simulator.Map(ctx).Get(vm.Reference()).(*simulator.VirtualMachine)
		host := commontypes.NewFQDN("vc.example")
		vc := unittestcommon.NewSimulatedVirtualCenter(t, ctx, client, host)
		biosUUID := simVM.Config.Uuid
		identity, err := common.AttachmentVMIdentity(vc, &vsphere.VirtualMachine{VirtualMachine: vm, UUID: biosUUID})
		require.NoError(t, err)
		c := &controller{
			nodeMgr:  simulatorNodes{dcs: dcs},
			managers: &common.Managers{VcenterManager: simulatorVCs{vc: vc}},
		}

		t.Run("inaccessible VM is retried, recovered VM is returned", func(t *testing.T) {
			commonco.ContainerOrchestratorUtility = attachmentTestCO{va: &storagev1.VolumeAttachment{
				Status: storagev1.VolumeAttachmentStatus{AttachmentMetadata: identity},
			}}

			restore := unittestcommon.MakeSimulatedVMInaccessible(ctx, client, vm.Reference())
			got, err := c.getVMForUnpublish(ctx, "volume", biosUUID, host)
			assert.Equal(t, codes.Unavailable, status.Code(err),
				"an inaccessible VM must not be reported as deleted; vm %v error %v", got, err)
			assert.Nil(t, got)

			restore()
			got, err = c.getVMForUnpublish(ctx, "volume", biosUUID, host)
			assert.NoError(t, err)
			if assert.NotNil(t, got, "a recovered VM must be returned for detach") {
				assert.Equal(t, vm.Reference(), got.Reference())
			}
		})

		t.Run("VM registered again under a new MoRef is found by UUID", func(t *testing.T) {
			moved := map[string]string{}
			for k, v := range identity {
				moved[k] = v
			}
			moved[common.AttributeVmMoRef] = "vm-registered-before"
			commonco.ContainerOrchestratorUtility = attachmentTestCO{va: &storagev1.VolumeAttachment{
				Status: storagev1.VolumeAttachmentStatus{AttachmentMetadata: moved},
			}}

			got, err := c.getVMForUnpublish(ctx, "volume", biosUUID, host)

			assert.NoError(t, err)
			if assert.NotNil(t, got, "the VM must be found by UUID, not released") {
				assert.Equal(t, vm.Reference(), got.Reference())
			}
		})

		t.Run("VM that is really deleted completes the unpublish", func(t *testing.T) {
			commonco.ContainerOrchestratorUtility = attachmentTestCO{va: &storagev1.VolumeAttachment{
				Status: storagev1.VolumeAttachmentStatus{AttachmentMetadata: identity},
			}}
			defer unittestcommon.MakeSimulatedVMInaccessible(ctx, client, vm.Reference())()
			simulator.Map(ctx).Remove(simulator.NewContext(), vm.Reference())

			got, err := c.getVMForUnpublish(ctx, "volume", biosUUID, host)

			assert.NoError(t, err)
			assert.Nil(t, got, "exact reference is gone, so there is nothing left to detach from")
		})
		return nil
	})
	require.NoError(t, err)
}
