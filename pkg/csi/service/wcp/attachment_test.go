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
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/session"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vapi/rest"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	cnsvolume "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

type podAttachmentTestCO struct {
	commonco.COCommonInterface
	va         *storagev1.VolumeAttachment
	err        error
	direct     bool
	cleared    int
	clearErr   error
	nodes      []string
	hostOwners map[string]string
	ownersErr  error
}

func (co *podAttachmentTestCO) GetVolumeAttachment(context.Context, string, string) (
	*storagev1.VolumeAttachment, error) {
	return co.va, co.err
}

func (co *podAttachmentTestCO) IsFSSEnabled(context.Context, string) bool {
	return co.direct
}

func (co *podAttachmentTestCO) ClearFakeAttached(context.Context, string) error {
	co.cleared++
	return co.clearErr
}

func (co *podAttachmentTestCO) GetNodesForVolumes(_ context.Context, volumes []string) map[string][]string {
	return map[string][]string{volumes[0]: co.nodes}
}

func (co *podAttachmentTestCO) GetNodeIDtoNameMap(context.Context) (map[string]string, error) {
	return co.hostOwners, co.ownersErr
}

type podAttachmentTestVCs struct {
	vsphere.VirtualCenterManager
	vc *vsphere.VirtualCenter
}

func (v podAttachmentTestVCs) GetVirtualCenter(context.Context, commontypes.FQDN) (*vsphere.VirtualCenter, error) {
	return v.vc, nil
}

type podAttachmentTestVolumes struct {
	cnsvolume.Manager
	calls int
	err   error
}

func (v *podAttachmentTestVolumes) DetachVolume(context.Context, *vsphere.VirtualMachine, string) (string, error) {
	v.calls++
	return "", v.err
}

func TestWCPUnpublishAttachmentIdentity(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "vsphere.conf")
	if err := os.WriteFile(configPath, []byte("[Global]\ncluster-id = \"attachment-test\"\n"+
		"[VirtualCenter \"vc.example\"]\nuser = \"user@vsphere.local\"\npassword = \"pass\"\n"), 0600); err != nil {
		logger.GetLogger(t.Context()).Errorw("Test operation failed", "test", t.Name(), "error", err)
		t.FailNow()
	}
	t.Setenv("VSPHERE_CSI_CONFIG", configPath)
	t.Setenv("CLUSTER_FLAVOR", "")
	oldCO := commonco.ContainerOrchestratorUtility
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = oldCO })
	model := simulator.VPX()
	err := model.Run(func(ctx context.Context, client *vim25.Client) error {
		finder := find.NewFinder(client)
		vms, err := finder.VirtualMachineList(ctx, "/*/vm/*")
		if err != nil {
			return err
		}
		dcs, err := finder.DatacenterList(ctx, "*")
		if err != nil {
			return err
		}
		vm := vms[0]
		simVM := simulator.Map(ctx).Get(vm.Reference()).(*simulator.VirtualMachine)
		restClient := rest.NewClient(client)
		if err := restClient.Login(ctx, simulator.DefaultLogin); err != nil {
			return err
		}
		host := commontypes.NewFQDN("vc.example")
		vc := &vsphere.VirtualCenter{
			Client:     &govmomi.Client{Client: client, SessionManager: session.NewManager(client)},
			RestClient: restClient, ClientMutex: &sync.Mutex{},
			Config: &vsphere.VirtualCenterConfig{Host: host},
		}
		identity, err := common.AttachmentVMIdentity(vc, &vsphere.VirtualMachine{
			VirtualMachine: vm, UUID: simVM.Config.InstanceUuid,
		})
		if err != nil {
			return err
		}
		t.Run("disk presence without backing UUID", func(t *testing.T) {
			original := simVM.Config.Hardware.Device
			defer func() { simVM.Config.Hardware.Device = original }()
			simVM.Config.Hardware.Device = append(append([]types.BaseVirtualDevice(nil), original...),
				&types.VirtualDisk{VDiskId: &types.ID{Id: "attached-volume"}})
			found, attached, err := checkPodVMAttachment(ctx, vc, dcs[0].Reference().Value, identity, "attached-volume")
			if err != nil || !attached || found == nil {
				logger.GetLogger(t.Context()).Errorw("Expected matching disk with no backing", "test", t.Name(),
					"vm", found, "attached", attached, "error", err)
				t.FailNow()
			}
			simVM.Config.Hardware.Device = nil
			found, attached, err = checkPodVMAttachment(ctx, vc, dcs[0].Reference().Value, identity, "attached-volume")
			if status.Code(err) != codes.Unavailable || attached || found != nil {
				logger.GetLogger(t.Context()).Errorw("Empty devices must remain unknown", "test", t.Name(),
					"vm", found, "attached", attached, "error", err)
				t.FailNow()
			}
		})
		for _, direct := range []bool{true, false} {
			name := "polling"
			if direct {
				name = "direct"
			}
			t.Run(name, func(t *testing.T) {
				for _, tc := range []struct {
					name       string
					state      types.VirtualMachineConnectionState
					legacy     bool
					missingVM  bool
					wrongVC    bool
					wrongUUID  bool
					staleMoRef bool
					partial    bool
					fake       bool
					noIdentity bool
					attached   bool
					vaErr      error
					clearErr   error
					detachErr  error
					wantCode   codes.Code
				}{
					{name: "saved reference", state: types.VirtualMachineConnectionStateConnected},
					{name: "legacy reference", state: types.VirtualMachineConnectionStateConnected, legacy: true},
					{name: "detach failure", state: types.VirtualMachineConnectionStateConnected,
						detachErr: errors.New("host inaccessible"), wantCode: codes.Internal},
					{name: "inaccessible", state: types.VirtualMachineConnectionStateInaccessible, wantCode: codes.Unavailable},
					{name: "legacy inaccessible", legacy: true,
						state: types.VirtualMachineConnectionStateInaccessible, wantCode: codes.Unavailable},
					{name: "disconnected", state: types.VirtualMachineConnectionStateDisconnected, wantCode: codes.Unavailable},
					{name: "legacy lookup miss is gone", legacy: true, missingVM: true},
					{name: "re-registered VM found by UUID", state: types.VirtualMachineConnectionStateConnected,
						staleMoRef: true},
					{name: "wrong vCenter, VM found by UUID", state: types.VirtualMachineConnectionStateConnected,
						wrongVC: true},
					{name: "wrong vCenter, VM not found by UUID", missingVM: true, wrongVC: true,
						wantCode: codes.FailedPrecondition},
					{name: "wrong instance UUID", state: types.VirtualMachineConnectionStateConnected,
						wrongUUID: true, wantCode: codes.FailedPrecondition},
					{name: "partial metadata", missingVM: true, partial: true, wantCode: codes.FailedPrecondition},
					{name: "never attached, no identity", noIdentity: true},
					{name: "attached, no identity", noIdentity: true, attached: true, wantCode: codes.FailedPrecondition},
					{name: "fake attachment", fake: true},
					{name: "removed attachment", vaErr: apierrors.NewNotFound(storagev1.Resource("volumeattachments"), "va")},
					{name: "API error", vaErr: errors.New("API unavailable"), wantCode: codes.Unavailable},
					{name: "fake cleanup failure", fake: true, clearErr: status.Error(codes.Internal, "cleanup failed"),
						wantCode: codes.Internal},
				} {
					if tc.detachErr != nil && !direct {
						continue
					}
					t.Run(tc.name, func(t *testing.T) {
						oldState := simVM.Runtime.ConnectionState
						defer func() { simVM.Runtime.ConnectionState = oldState }()
						simVM.Runtime.ConnectionState = tc.state
						metadata := make(map[string]string)
						for k, v := range identity {
							metadata[k] = v
						}
						if tc.legacy {
							delete(metadata, common.AttributeVmMoRef)
							delete(metadata, common.AttributeVCenterInstanceUUID)
						}
						if tc.missingVM || tc.wrongUUID {
							metadata[common.AttributeVmUUID] = "missing-uuid"
						}
						if tc.wrongVC {
							metadata[common.AttributeVCenterInstanceUUID] = "other-vcenter"
						}
						if tc.staleMoRef {
							metadata[common.AttributeVmMoRef] = "vm-registered-before"
						}
						if tc.partial {
							delete(metadata, common.AttributeVCenterInstanceUUID)
						}
						if tc.fake || tc.noIdentity {
							metadata = make(map[string]string)
						}
						if tc.fake {
							metadata[common.AttributeFakeAttached] = "true"
						}
						co := &podAttachmentTestCO{
							direct: direct, err: tc.vaErr, clearErr: tc.clearErr,
							va: &storagev1.VolumeAttachment{Status: storagev1.VolumeAttachmentStatus{
								Attached: tc.attached, AttachmentMetadata: metadata}},
						}
						commonco.ContainerOrchestratorUtility = co
						volumes := &podAttachmentTestVolumes{err: tc.detachErr}
						c := &controller{manager: &common.Manager{
							CnsConfig: &cnsconfig.Config{VirtualCenter: map[commontypes.FQDN]*cnsconfig.VirtualCenterConfig{
								host: {Datacenters: dcs[0].Reference().Value},
							}},
							VcenterManager: podAttachmentTestVCs{vc: vc}, VolumeManager: volumes,
						}}
						resp, err := c.ControllerUnpublishVolume(ctx,
							&csi.ControllerUnpublishVolumeRequest{VolumeId: "not-attached-volume", NodeId: "esxi-node"})
						if status.Code(err) != tc.wantCode {
							logger.GetLogger(t.Context()).Errorw("Unexpected unpublish result", "test", t.Name(),
								"response", resp, "error", err, "expectedCode", tc.wantCode)
							t.FailNow()
						}
						wantDetaches := 0
						if direct && (tc.name == "saved reference" || tc.name == "legacy reference" || tc.staleMoRef ||
							tc.name == "wrong vCenter, VM found by UUID" || tc.detachErr != nil) {
							wantDetaches = 1
						}
						if volumes.calls != wantDetaches {
							logger.GetLogger(t.Context()).Errorw("Unexpected detach call count", "test", t.Name(),
								"detachCalls", volumes.calls, "expectedDetachCalls", wantDetaches)
							t.FailNow()
						}
						if tc.wantCode == codes.OK && (resp == nil || co.cleared != 1) {
							logger.GetLogger(t.Context()).Errorw("Successful unpublish did not complete cleanup", "test", t.Name(),
								"response", resp, "cleanupCalls", co.cleared)
							t.FailNow()
						}
						if tc.wantCode != codes.OK && tc.clearErr == nil && co.cleared != 0 {
							logger.GetLogger(t.Context()).Errorw("cleared attachment state despite failed verification", "test", t.Name())
							t.FailNow()
						}
					})
				}
			})
		}
		// Delete the actual reference. Both modes must finish without issuing
		// detach, even though UUID lookup could no longer resolve this VM.
		simulator.Map(ctx).Remove(simulator.NewContext(), vm.Reference())
		for _, direct := range []bool{true, false} {
			co := &podAttachmentTestCO{direct: direct,
				va: &storagev1.VolumeAttachment{Status: storagev1.VolumeAttachmentStatus{AttachmentMetadata: identity}}}
			commonco.ContainerOrchestratorUtility = co
			volumes := &podAttachmentTestVolumes{}
			c := &controller{manager: &common.Manager{
				CnsConfig: &cnsconfig.Config{VirtualCenter: map[commontypes.FQDN]*cnsconfig.VirtualCenterConfig{
					host: {Datacenters: dcs[0].Reference().Value},
				}},
				VcenterManager: podAttachmentTestVCs{vc: vc}, VolumeManager: volumes,
			}}
			_, err := c.ControllerUnpublishVolume(ctx,
				&csi.ControllerUnpublishVolumeRequest{VolumeId: "volume", NodeId: "esxi-node"})
			if err != nil || co.cleared != 1 || volumes.calls != 0 {
				logger.GetLogger(t.Context()).Errorw("Unexpected deleted VM cleanup result", "test", t.Name(),
					"directDetach", direct, "error", err, "cleanupCalls", co.cleared, "detachCalls", volumes.calls)
				t.FailNow()
			}
		}
		return nil
	})
	if err != nil {
		logger.GetLogger(t.Context()).Errorw("Test operation failed", "test", t.Name(), "error", err)
		t.FailNow()
	}
}

func TestWCPPollDiscardsStaleAttachment(t *testing.T) {
	vm := &vsphere.VirtualMachine{UUID: "pod-vm"}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"lookup becomes inaccessible", status.Error(codes.Unavailable, "VM inaccessible")},
		{"device read fails", status.Error(codes.Unavailable, "cannot read devices")},
		{"identity changes", status.Error(codes.FailedPrecondition, "UUID mismatch")},
		{"VM deleted", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checks := 0
			found, err := waitForPodVMDetach(context.Background(), time.Millisecond, time.Second,
				func(context.Context) (*vsphere.VirtualMachine, bool, error) {
					checks++
					if checks == 1 {
						return vm, true, nil
					}
					return nil, false, tc.err
				})
			if found != nil || !errors.Is(err, tc.err) || checks != 2 {
				logger.GetLogger(t.Context()).Errorw("Unexpected detach polling result", "test", t.Name(),
					"vm", found, "error", err, "checks", checks)
				t.FailNow()
			}
		})
	}
	t.Run("timeout while attached", func(t *testing.T) {
		found, err := waitForPodVMDetach(context.Background(), time.Millisecond, 10*time.Millisecond,
			func(context.Context) (*vsphere.VirtualMachine, bool, error) { return vm, true, nil })
		if found != vm || !errors.Is(err, context.DeadlineExceeded) {
			logger.GetLogger(t.Context()).Errorw("Expected verified VM on timeout", "test", t.Name(), "vm", found, "error", err)
			t.FailNow()
		}
	})
}

func TestWCPDetachTimeoutFallback(t *testing.T) {
	oldCO := commonco.ContainerOrchestratorUtility
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = oldCO })
	err := simulator.VPX().Run(func(ctx context.Context, client *vim25.Client) error {
		vms, err := find.NewFinder(client).VirtualMachineList(ctx, "/*/vm/*")
		if err != nil {
			return err
		}
		vm := &vsphere.VirtualMachine{VirtualMachine: vms[0]}
		simVM := simulator.Map(ctx).Get(vm.Reference()).(*simulator.VirtualMachine)
		originalHost := simVM.Summary.Runtime.Host
		for _, tc := range []struct {
			name        string
			nodes       []string
			actualNode  string
			poweredOff  bool
			missingHost bool
			ownersErr   error
			detachErr   error
			wantCode    codes.Code
			wantDetach  int
		}{
			{name: "powered off", nodes: []string{"old"}, poweredOff: true, wantDetach: 1},
			{name: "powered on", nodes: []string{"old"}, wantCode: codes.Unavailable},
			{name: "detach fails", nodes: []string{"old"}, poweredOff: true, detachErr: errors.New("detach failed"),
				wantCode: codes.Internal, wantDetach: 1},
			{name: "no nodes", wantCode: codes.Unavailable},
			{name: "another VA without relocation", nodes: []string{"new"}, actualNode: "old", wantCode: codes.Unavailable},
			{name: "multiple VAs without relocation", nodes: []string{"old", "new"}, actualNode: "old",
				wantCode: codes.Unavailable},
			{name: "verified relocation", nodes: []string{"new"}, actualNode: "new"},
			{name: "unknown host mapping", nodes: []string{"new"}, wantCode: codes.Unavailable},
			{name: "host ownership unavailable", nodes: []string{"new"}, actualNode: "new",
				ownersErr: errors.New("NodeMapping unavailable"), wantCode: codes.Unavailable},
			{name: "missing host", nodes: []string{"new"}, missingHost: true, wantCode: codes.Unavailable},
		} {
			t.Run(tc.name, func(t *testing.T) {
				simVM.Summary.Runtime.Host = originalHost
				simVM.Summary.Runtime.PowerState = types.VirtualMachinePowerStatePoweredOn
				if tc.poweredOff {
					simVM.Summary.Runtime.PowerState = types.VirtualMachinePowerStatePoweredOff
				}
				co := &podAttachmentTestCO{nodes: tc.nodes, hostOwners: make(map[string]string), ownersErr: tc.ownersErr}
				if tc.actualNode != "" {
					co.hostOwners[originalHost.Value] = tc.actualNode
				}
				if tc.missingHost {
					simVM.Summary.Runtime.Host = nil
				}
				commonco.ContainerOrchestratorUtility = co
				volumes := &podAttachmentTestVolumes{err: tc.detachErr}
				c := &controller{manager: &common.Manager{VolumeManager: volumes}}
				_, err := c.detachPodVMAfterTimeout(ctx,
					&csi.ControllerUnpublishVolumeRequest{VolumeId: "volume", NodeId: "old"}, vm)
				if status.Code(err) != tc.wantCode || volumes.calls != tc.wantDetach {
					logger.GetLogger(t.Context()).Errorw("Unexpected detach timeout fallback result", "test", t.Name(),
						"error", err, "detachCalls", volumes.calls, "expectedCode", tc.wantCode, "expectedDetachCalls", tc.wantDetach)
					t.FailNow()
				}
			})
		}
		return nil
	})
	if err != nil {
		logger.GetLogger(t.Context()).Errorw("Test operation failed", "test", t.Name(), "error", err)
		t.FailNow()
	}
}
