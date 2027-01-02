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

package syncer

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agiledragon/gomonkey/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clientset "k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo"
)

// apiVolumeInfoService serves CnsVolumeInfos from a fake API server, so that a patch is applied to them as
// it would be in a cluster.
type apiVolumeInfoService struct {
	cnsvolumeinfo.VolumeInfoService
	t       *testing.T
	cvis    dynamic.ResourceInterface
	patches atomic.Int32
}

func (s *apiVolumeInfoService) ListAllVolumeInfos() []interface{} {
	list, err := s.cvis.List(context.Background(), metav1.ListOptions{})
	require.NoError(s.t, err)
	objs := make([]interface{}, 0, len(list.Items))
	for i := range list.Items {
		objs = append(objs, &list.Items[i])
	}
	return objs
}

func (s *apiVolumeInfoService) PatchVolumeInfo(ctx context.Context, volumeID string, patch []byte, _ int) error {
	s.patches.Add(1)
	_, err := s.cvis.Patch(ctx, volumeID, k8stypes.MergePatchType, patch, metav1.PatchOptions{})
	return err
}

// The whole chain: what CNS reports, through CsiFullSync, to the CnsVolumeInfo, and through the informer and
// the reconciler to the Used value of the snapshot StoragePolicyUsage.
func TestSharedCapacityFromCNSToStoragePolicyUsage(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	setLinkedCloneSharedQuota(t, true)

	co, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	require.NoError(t, err)
	savedCO, savedM2, savedService := commonco.ContainerOrchestratorUtility, isStorageQuotaM2FSSEnabled,
		volumeInfoService
	savedPVs, savedClient := getPVsInBoundAvailableOrReleased, k8sNewClient
	t.Cleanup(func() {
		commonco.ContainerOrchestratorUtility, isStorageQuotaM2FSSEnabled, volumeInfoService = savedCO, savedM2,
			savedService
		getPVsInBoundAvailableOrReleased, k8sNewClient = savedPVs, savedClient
	})
	commonco.ContainerOrchestratorUtility = co
	isStorageQuotaM2FSSEnabled = true

	// Two relocated linked clones and one ordinary volume.
	names := []string{"clone-a", "clone-b", "plain"}
	var pvs []*v1.PersistentVolume
	var cvis []*unstructured.Unstructured
	for _, name := range names {
		pvs = append(pvs, &v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: "pv-" + name},
			Spec: v1.PersistentVolumeSpec{PersistentVolumeSource: v1.PersistentVolumeSource{
				CSI: &v1.CSIPersistentVolumeSource{Driver: "csi.vsphere.vmware.com", VolumeHandle: name}}},
			Status: v1.PersistentVolumeStatus{Phase: v1.VolumeAvailable},
		})
		cvi := testCVI(name, "gold", "", testPolicyID, "", false, "")
		require.NoError(t, unstructured.SetNestedField(cvi.Object, name != "plain", "spec", "isLinkedClone"))
		cvis = append(cvis, cvi)
	}
	getPVsInBoundAvailableOrReleased = func(context.Context, *metadataSyncInformer) ([]*v1.PersistentVolume, error) {
		return pvs, nil
	}
	k8sNewClient = func(context.Context) (clientset.Interface, error) { return k8sfake.NewClientset(), nil }
	patches := gomonkey.ApplyFunc(cnsvsphere.GetVirtualCenterInstanceForVCenterHost,
		func(context.Context, commontypes.FQDN, bool) (*cnsvsphere.VirtualCenter, error) {
			return &cnsvsphere.VirtualCenter{Client: &govmomi.Client{Client: &vim25.Client{
				Client:         &soap.Client{Version: "8.0.0"},
				ServiceContent: types.ServiceContent{About: types.AboutInfo{ApiVersion: "8.0.0.0"}},
			}}}, nil
		})
	defer patches.Reset()

	metadataSyncer, cns := setupMetadataSyncerForFullSync(t, k8sfake.NewClientset(), pvs, nil)
	metadataSyncer.clusterFlavor = cnstypes.CnsClusterFlavorWorkload
	metadataSyncer.configInfo.GetCfg().Global.ClusterID = ""
	metadataSyncer.configInfo.GetCfg().Global.SupervisorID = "supervisor-id"

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{testCVIResource: "CNSVolumeInfoList"})
	service := &apiVolumeInfoService{t: t, cvis: dyn.Resource(testCVIResource).Namespace("vmware-system-csi")}
	volumeInfoService = service
	// Created through the resource, as the fake client would guess another plural for objects passed to it.
	for _, cvi := range cvis {
		_, err := service.cvis.Create(ctx, cvi, metav1.CreateOptions{})
		require.NoError(t, err)
	}

	e := newSPUTestEnv(t, interceptor.Funcs{}, testSPU("0"))
	informer := dynamicinformer.NewFilteredDynamicInformer(dyn, testCVIResource, "vmware-system-csi", 0,
		cnsvolumeinfo.SPUSnapshotIndexers(), nil).Informer()
	r, err := newSPUSnapshotReconciler(e.client, informer, e.queue, nil)
	require.NoError(t, err)
	go informer.Run(ctx.Done())
	go r.run(ctx, 2)

	// report sets what CNS answers with for each volume, nil for a CNS without the field.
	report := func(shared map[string]*int64) {
		for _, name := range names {
			vol := cns.cnsVolumeIndex[name]
			vol.BackingObjectDetails = &cnstypes.CnsBlockBackingDetails{
				AggregatedSnapshotCapacityInMb: -1,
				SharedCapacityInMb:             shared[name],
			}
			cns.mu.Lock()
			cns.cnsVolumeIndex[name] = vol
			cns.mu.Unlock()
		}
	}
	mb := func(v int64) *int64 { return &v }
	fullSync := func(step string, shared map[string]*int64, wantUsed int64, wantPatches int32) {
		t.Helper()
		report(shared)
		before := service.patches.Load()
		require.NoError(t, CsiFullSync(ctx, metadataSyncer, commontypes.NewFQDN("test-vcenter")), step)
		assert.Equal(t, wantPatches, service.patches.Load()-before, "%s: patches", step)
		require.Eventually(t, func() bool {
			return e.spu(t).Status.ResourceTypeLevelQuotaUsage.Used.Value() == wantUsed
		}, 10*time.Second, 5*time.Millisecond, "%s: Used", step)
	}

	fullSync("first report", map[string]*int64{"clone-a": mb(6), "clone-b": mb(6), "plain": mb(-1)},
		12*testMi, 2)
	fullSync("unchanged", map[string]*int64{"clone-a": mb(6), "clone-b": mb(6), "plain": mb(-1)},
		12*testMi, 0)
	fullSync("one clone's share grows", map[string]*int64{"clone-a": mb(12), "clone-b": mb(-1)},
		12*testMi, 2)
	fullSync("CNS without the field", nil, 12*testMi, 0)
	fullSync("nothing shared any more", map[string]*int64{"clone-a": mb(-1), "clone-b": mb(-1)}, 0, 1)
	fullSync("shared again", map[string]*int64{"clone-a": mb(3), "clone-b": mb(1)}, 4*testMi, 2)

	// Neither switch lets full sync write.
	setLinkedCloneSharedQuota(t, false)
	report(map[string]*int64{"clone-a": mb(100)})
	before := service.patches.Load()
	require.NoError(t, CsiFullSync(ctx, metadataSyncer, commontypes.NewFQDN("test-vcenter")))
	setLinkedCloneSharedQuota(t, true)
	isStorageQuotaM2FSSEnabled = false
	require.NoError(t, CsiFullSync(ctx, metadataSyncer, commontypes.NewFQDN("test-vcenter")))
	assert.Equal(t, before, service.patches.Load())
}
