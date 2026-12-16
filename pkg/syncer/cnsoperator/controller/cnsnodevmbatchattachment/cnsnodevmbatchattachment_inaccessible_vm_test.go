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

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

const ownerUID = types.UID("owner-vm-cr-uid")

func restoreVMLookups(t *testing.T) {
	t.Helper()
	byUUID, byMoRef := GetVMFromVcenter, GetVMFromVcenterByMoRef
	t.Cleanup(func() { GetVMFromVcenter, GetVMFromVcenterByMoRef = byUUID, byMoRef })
}

func newOwnedEnv(t *testing.T, deleting bool, instanceUUID, vmCrUID, uniqueID string) (*Reconciler, reconcile.Request) {
	t.Helper()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.InstanceUUID = instanceUUID
	instance.OwnerReferences = []metav1.OwnerReference{{Kind: "VirtualMachine", Name: instance.Name, UID: ownerUID}}
	r := setTestEnvironment(&instance, deleting)
	key := types.NamespacedName{Name: instance.Name, Namespace: instance.Namespace}
	vm := &vmoperatortypes.VirtualMachine{}
	require.NoError(t, r.vmOperatorClient.Get(context.TODO(), key, vm))
	require.NoError(t, r.vmOperatorClient.Delete(context.TODO(), vm))
	require.NoError(t, r.vmOperatorClient.Create(context.TODO(), &vmoperatortypes.VirtualMachine{
		ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, UID: types.UID(vmCrUID)},
		Status:     vmoperatortypes.VirtualMachineStatus{UniqueID: uniqueID},
	}))
	return r, reconcile.Request{NamespacedName: key}
}

func TestGetVmObject(t *testing.T) {
	uuidVM := &cnsvsphere.VirtualMachine{UUID: "by-uuid"}
	moRefVM := &cnsvsphere.VirtualMachine{UUID: "by-moref"}
	errLookup := fmt.Errorf("vCenter unavailable")
	errInaccessible := fmt.Errorf("saved VM is not accessible")
	notFound := cnsvsphere.ErrVMNotFound

	for _, tc := range []struct {
		name                  string
		vmCrUID, uniqueID     string
		uuidVM, moRefVM       *cnsvsphere.VirtualMachine
		uuidErr, moRefErr     error
		wantVM                *cnsvsphere.VirtualMachine
		wantErr               error
		wantUUIDs, wantMoRefs int
	}{
		{name: "UUID search finds the VM", vmCrUID: string(ownerUID), uniqueID: "vm-1", uuidVM: uuidVM,
			wantVM: uuidVM, wantUUIDs: 1},
		{name: "UUID search error", vmCrUID: string(ownerUID), uuidErr: errLookup, wantErr: errLookup, wantUUIDs: 1},
		{name: "UUID miss, no recorded reference", vmCrUID: string(ownerUID), uuidErr: notFound, wantUUIDs: 1},
		{name: "UUID miss, VM CR is not the owner", vmCrUID: "other", uniqueID: "vm-1", uuidErr: notFound,
			wantUUIDs: 1},
		{name: "UUID miss, reference found", vmCrUID: string(ownerUID), uniqueID: "vm-1", uuidErr: notFound,
			moRefVM: moRefVM, wantVM: moRefVM, wantUUIDs: 1, wantMoRefs: 1},
		{name: "UUID miss, VM inaccessible", vmCrUID: string(ownerUID), uniqueID: "vm-1", uuidErr: notFound,
			moRefErr: errInaccessible, wantErr: errInaccessible, wantUUIDs: 1, wantMoRefs: 1},
		{name: "UUID miss, reference gone", vmCrUID: string(ownerUID), uniqueID: "vm-1", uuidErr: notFound,
			wantUUIDs: 1, wantMoRefs: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restoreVMLookups(t)
			uuids, moRefs := 0, 0
			GetVMFromVcenter = func(context.Context, string, *config.ConfigurationInfo) (*cnsvsphere.VirtualMachine,
				error) {
				uuids++
				return tc.uuidVM, tc.uuidErr
			}
			GetVMFromVcenterByMoRef = func(_ context.Context, _, moRef string, _ *config.ConfigurationInfo) (
				*cnsvsphere.VirtualMachine, error) {
				moRefs++
				assert.Equal(t, tc.uniqueID, moRef)
				return tc.moRefVM, tc.moRefErr
			}
			r, _ := newOwnedEnv(t, false, "test-uuid", tc.vmCrUID, tc.uniqueID)
			instance := setupTestCnsNodeVMBatchAttachment()
			instance.OwnerReferences = []metav1.OwnerReference{{Kind: "VirtualMachine", UID: ownerUID}}

			vm, err := getVmObject(context.TODO(), r.vmOperatorClient, &config.ConfigurationInfo{}, &instance)

			assert.Equal(t, tc.wantErr, err)
			assert.Equal(t, tc.wantVM, vm)
			assert.Equal(t, tc.wantUUIDs, uuids)
			assert.Equal(t, tc.wantMoRefs, moRefs)
		})
	}
}

func TestDeleteWhileVMIsInaccessible(t *testing.T) {
	released := func(r *Reconciler, req reconcile.Request) bool {
		cr := &v1alpha1.CnsNodeVMBatchAttachment{}
		err := r.client.Get(context.TODO(), req.NamespacedName, cr)
		return apierrors.IsNotFound(err) || !controllerutil.ContainsFinalizer(cr, cnsoperatortypes.CNSFinalizer)
	}
	model := simulator.VPX()
	model.Machine = 1
	require.NoError(t, model.Run(func(ctx context.Context, client *vim25.Client) error {
		vms, err := find.NewFinder(client).VirtualMachineList(ctx, "/*/vm/*")
		require.NoError(t, err)
		ref := vms[0].Reference()
		instanceUUID := simulator.Map(ctx).Get(ref).(*simulator.VirtualMachine).Config.InstanceUuid

		restoreVMLookups(t)
		origClientFunc := newClientFunc
		t.Cleanup(func() { newClientFunc = origClientFunc })
		newClientFunc = func(context.Context) (kubernetes.Interface, error) { return getClientSetWithPvc(), nil }
		origCO := commonco.ContainerOrchestratorUtility
		t.Cleanup(func() { commonco.ContainerOrchestratorUtility = origCO })
		commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}
		GetVMFromVcenter = func(context.Context, string, *config.ConfigurationInfo) (*cnsvsphere.VirtualMachine,
			error) {
			return nil, cnsvsphere.ErrVMNotFound
		}
		GetVMFromVcenterByMoRef = func(ctx context.Context, uuid, moRef string, _ *config.ConfigurationInfo) (
			*cnsvsphere.VirtualMachine, error) {
			vc := &cnsvsphere.VirtualCenter{Client: &govmomi.Client{Client: client}, Config: &cnsvsphere.VirtualCenterConfig{}}
			return common.GetSavedAttachmentVM(ctx, vc, map[string]string{
				common.AttributeVmMoRef: moRef, common.AttributeVmUUID: uuid,
				common.AttributeVCenterInstanceUUID: client.ServiceContent.About.InstanceUuid,
			}, true)
		}

		t.Run("held while inaccessible, released after recovery", func(t *testing.T) {
			r, req := newOwnedEnv(t, true, instanceUUID, string(ownerUID), ref.Value)
			restore := unittestcommon.MakeSimulatedVMInaccessible(ctx, client, ref)

			_, err := r.Reconcile(ctx, req)
			require.NoError(t, err)
			assert.False(t, released(r, req), "released while the VM is inaccessible")

			restore()
			_, err = r.Reconcile(ctx, req)
			require.NoError(t, err)
			assert.True(t, released(r, req))
		})

		t.Run("released when the VM is really deleted", func(t *testing.T) {
			r, req := newOwnedEnv(t, true, instanceUUID, string(ownerUID), ref.Value)
			defer unittestcommon.MakeSimulatedVMInaccessible(ctx, client, ref)()
			simulator.Map(ctx).Remove(simulator.NewContext(), ref)

			_, err := r.Reconcile(ctx, req)
			require.NoError(t, err)
			assert.True(t, released(r, req))
		})
		return nil
	}))
}
