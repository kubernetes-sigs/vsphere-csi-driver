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
	"errors"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/vim25/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/node"
	cnsvolume "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

type attachmentTestCO struct {
	commonco.COCommonInterface
	va  *storagev1.VolumeAttachment
	err error
}

func (co attachmentTestCO) GetVolumeAttachment(context.Context, string, string) (*storagev1.VolumeAttachment, error) {
	return co.va, co.err
}

type attachmentTestNodes struct {
	NodeManagerInterface
	vm  *vsphere.VirtualMachine
	err error
}

func (n attachmentTestNodes) GetNodeVMByNameOrUUID(context.Context, string) (*vsphere.VirtualMachine, error) {
	return nil, node.ErrNodeNotFound
}

func (n attachmentTestNodes) GetNodeVMByUuid(context.Context, string) (*vsphere.VirtualMachine, error) {
	return n.vm, n.err
}

func TestLegacyAttachmentVM(t *testing.T) {
	oldCO := commonco.ContainerOrchestratorUtility
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = oldCO })
	for _, tc := range []struct {
		name     string
		vaErr    error
		vmErr    error
		wantNil  bool
		wantCode codes.Code
	}{
		{name: "existing legacy VM"},
		{name: "missing VM is gone", vmErr: vsphere.ErrVMNotFound, wantNil: true},
		{name: "lookup failure", vmErr: errors.New("permission denied"), wantCode: codes.Unavailable},
		{name: "missing VA and VM", vaErr: apierrors.NewNotFound(storagev1.Resource("volumeattachments"), "va"),
			vmErr: vsphere.ErrVMNotFound, wantNil: true},
		{name: "API failure", vaErr: errors.New("API unavailable"), wantCode: codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			commonco.ContainerOrchestratorUtility = attachmentTestCO{va: &storagev1.VolumeAttachment{}, err: tc.vaErr}
			expected := &vsphere.VirtualMachine{UUID: "node-uuid"}
			c := &controller{nodeMgr: attachmentTestNodes{vm: expected, err: tc.vmErr}}
			got, err := c.getVMForUnpublish(context.Background(), "volume", "node-uuid", commontypes.NewFQDN("vc"))
			if status.Code(err) != tc.wantCode {
				logger.GetLogger(t.Context()).Errorw("Unexpected legacy attachment result", "test", t.Name(),
					"error", err, "expectedCode", tc.wantCode)
				t.FailNow()
			}
			if err == nil && !tc.wantNil && got != expected {
				logger.GetLogger(t.Context()).Errorw("expected legacy lookup VM", "test", t.Name())
				t.FailNow()
			}
		})
	}
}

type attachmentTestVolumes struct {
	cnsvolume.Manager
	detaches int
	err      error
}

func (v *attachmentTestVolumes) DetachVolume(context.Context, *vsphere.VirtualMachine, string) (string, error) {
	v.detaches++
	return "", v.err
}

func TestControllerUnpublishAttachmentIdentity(t *testing.T) {
	oldCO := commonco.ContainerOrchestratorUtility
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = oldCO })
	for _, tc := range []struct {
		name         string
		vmErr        error
		detachErr    error
		metadata     map[string]string
		wantCode     codes.Code
		wantDetaches int
	}{
		{name: "legacy attached VM", wantDetaches: 1},
		{name: "legacy missing VM completes", vmErr: vsphere.ErrVMNotFound},
		{name: "legacy lookup API failure", vmErr: errors.New("lookup failed"), wantCode: codes.Unavailable},
		{name: "detach failure", detachErr: errors.New("host inaccessible"), wantCode: codes.Internal, wantDetaches: 1},
		{name: "metadata from another node", metadata: map[string]string{
			common.AttributeVmMoRef: "vm-123", common.AttributeVmUUID: "another-node",
		}, wantCode: codes.FailedPrecondition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			commonco.ContainerOrchestratorUtility = attachmentTestCO{va: &storagev1.VolumeAttachment{
				Status: storagev1.VolumeAttachmentStatus{AttachmentMetadata: tc.metadata},
			}}
			host := commontypes.NewFQDN("vc.example")
			volumes := &attachmentTestVolumes{err: tc.detachErr}
			config := &cnsconfig.Config{}
			config.Global.VCenterIP = host
			c := &controller{
				nodeMgr: attachmentTestNodes{vm: &vsphere.VirtualMachine{
					UUID: "node-uuid", VirtualMachine: object.NewVirtualMachine(nil,
						types.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-123"}),
				}, err: tc.vmErr},
				managers: &common.Managers{
					CnsConfig:      config,
					VcenterConfigs: map[commontypes.FQDN]*vsphere.VirtualCenterConfig{host: {Host: host}},
					VolumeManagers: map[commontypes.FQDN]cnsvolume.Manager{host: volumes},
				},
			}
			resp, err := c.ControllerUnpublishVolume(context.Background(),
				&csi.ControllerUnpublishVolumeRequest{VolumeId: "volume-id", NodeId: "node-uuid"})
			if status.Code(err) != tc.wantCode || volumes.detaches != tc.wantDetaches {
				logger.GetLogger(t.Context()).Errorw("Unexpected unpublish result", "test", t.Name(),
					"response", resp, "error", err, "detachCalls", volumes.detaches,
					"expectedCode", tc.wantCode, "expectedDetachCalls", tc.wantDetaches)
				t.FailNow()
			}
			if (err == nil) != (resp != nil) {
				logger.GetLogger(t.Context()).Errorw("Unexpected response and error combination", "test", t.Name(),
					"response", resp, "error", err)
				t.FailNow()
			}
		})
	}
}
