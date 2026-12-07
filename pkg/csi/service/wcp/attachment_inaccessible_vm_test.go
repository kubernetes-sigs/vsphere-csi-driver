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
	"fmt"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	storagev1 "k8s.io/api/storage/v1"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
)

func TestWCPUnpublishWithInaccessiblePodVMWhoseUUIDLookupReturnsNothing(t *testing.T) {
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
		instanceUUID := simVM.Config.InstanceUuid
		identity, err := common.AttachmentVMIdentity(vc, &vsphere.VirtualMachine{VirtualMachine: vm, UUID: instanceUUID})
		require.NoError(t, err)

		for _, direct := range []bool{true, false} {
			t.Run(fmt.Sprintf("directDetach=%t", direct), func(t *testing.T) {
				co := &podAttachmentTestCO{direct: direct, va: &storagev1.VolumeAttachment{
					Status: storagev1.VolumeAttachmentStatus{AttachmentMetadata: identity},
				}}
				commonco.ContainerOrchestratorUtility = co
				volumes := &podAttachmentTestVolumes{}
				c := &controller{manager: &common.Manager{
					CnsConfig: &cnsconfig.Config{VirtualCenter: map[commontypes.FQDN]*cnsconfig.VirtualCenterConfig{
						host: {Datacenters: dcs[0].Reference().Value},
					}},
					VcenterManager: podAttachmentTestVCs{vc: vc}, VolumeManager: volumes,
				}}
				req := &csi.ControllerUnpublishVolumeRequest{VolumeId: "not-attached-volume", NodeId: "esxi-node"}

				restore := unittestcommon.MakeSimulatedVMInaccessible(ctx, client, vm.Reference())
				resp, err := c.ControllerUnpublishVolume(ctx, req)
				assert.Equal(t, codes.Unavailable, status.Code(err),
					"an inaccessible PodVM must not be reported as detached; response %v error %v", resp, err)
				assert.Zero(t, volumes.calls, "must not detach from an unverified VM")
				assert.Zero(t, co.cleared, "must not clear attachment state before the VM is verified")

				restore()
				resp, err = c.ControllerUnpublishVolume(ctx, req)
				assert.NoError(t, err)
				assert.NotNil(t, resp)
				assert.Equal(t, 1, co.cleared, "recovered VM must complete the unpublish")
			})
		}
		return nil
	})
	require.NoError(t, err)
}
