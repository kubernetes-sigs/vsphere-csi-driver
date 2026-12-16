/*
Copyright 2025 The Kubernetes Authors.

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

package cnsregistervolume

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/agiledragon/gomonkey/v2"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/stretchr/testify/assert"
	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha5"
	"github.com/vmware/govmomi"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/pbm"
	pbmtypes "github.com/vmware/govmomi/pbm/types"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/mo"
	vim25types "github.com/vmware/govmomi/vim25/types"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	restclient "k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/record"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	cnsregistervolumev1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsregistervolume/v1alpha1"
	cnsstoragepolicyquotasv1alpha3 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagepolicy/v1alpha3"
	cnsvolume "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	commoncotypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeoperationrequest"
	cnsvolumeoprequestv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeoperationrequest/v1alpha1"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

type mockVolumeManager struct {
	createVolumeFunc func(ctx context.Context, spec *cnstypes.CnsVolumeCreateSpec,
		ctxParams interface{}) (*cnsvolume.CnsVolumeInfo, string, error)
	unregisterVolume func(ctx context.Context, volumeID string,
		unregisterDisk bool) (string, error)
	unprotectVolumeFromVMDeletionFunc func(ctx context.Context, volumeID string) error
	// queryVolumeAsyncFunc, when set, replaces the default QueryVolumeAsync result. Tests that need a
	// specific volume from common.QueryVolumeByID should set it rather than gomonkey-patch
	// QueryVolumeByID: that wrapper is inlined into its callers unless tests run with -gcflags=all=-l,
	// in which case the patch is silently bypassed.
	queryVolumeAsyncFunc func(ctx context.Context, queryFilter cnstypes.CnsQueryFilter,
		querySelection *cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error)
}

func (m *mockVolumeManager) UnregisterVolume(ctx context.Context, volumeID string,
	unregisterDisk bool) (string, error) {
	if m.unregisterVolume != nil {
		return m.unregisterVolume(ctx, volumeID, unregisterDisk)
	}
	return "", nil
}

func (m *mockVolumeManager) AttachVolume(ctx context.Context, vm *cnsvsphere.VirtualMachine,
	volumeID string, checkNVMeController bool) (string, string, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) DetachVolume(ctx context.Context, vm *cnsvsphere.VirtualMachine,
	volumeID string) (string, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) DeleteVolume(ctx context.Context, volumeID string, deleteDisk bool) (string, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) UpdateVolumeMetadata(ctx context.Context,
	spec *cnstypes.CnsVolumeMetadataUpdateSpec) error {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) UpdateVolumeCrypto(ctx context.Context, spec *cnstypes.CnsVolumeCryptoUpdateSpec) error {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) QueryVolumeInfo(ctx context.Context,
	volumeIDList []cnstypes.CnsVolumeId) (*cnstypes.CnsQueryVolumeInfoResult, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) QueryAllVolume(ctx context.Context, queryFilter cnstypes.CnsQueryFilter,
	querySelection cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) QueryVolume(ctx context.Context,
	queryFilter cnstypes.CnsQueryFilter) (*cnstypes.CnsQueryResult, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) RelocateVolume(ctx context.Context,
	relocateSpecList ...cnstypes.BaseCnsVolumeRelocateSpec) (*object.Task, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) ExpandVolume(ctx context.Context, volumeID string,
	size int64, extraParams interface{}) (string, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) ResetManager(ctx context.Context, vcenter *cnsvsphere.VirtualCenter) error {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) QueryFCDAllocatedBlocks(ctx context.Context,
	volumeID, snapshotID string, startingOffset uint64) ([]cnsvolume.DiskArea, uint64, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) QueryFCDChangedBlocks(ctx context.Context,
	volumeID, targetSnapshotID, baseChangeID string, startingOffset uint64) (
	[]cnsvolume.DiskArea, uint64, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) ConfigureVolumeACLs(ctx context.Context, spec cnstypes.CnsVolumeACLConfigureSpec) error {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) RegisterDisk(ctx context.Context, path string, name string) (string, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) RetrieveVStorageObject(ctx context.Context,
	volumeID string) (*vim25types.VStorageObject, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) ProtectVolumeFromVMDeletion(ctx context.Context, volumeID string) error {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) UnprotectVolumeFromVMDeletion(ctx context.Context, volumeID string) error {
	if m.unprotectVolumeFromVMDeletionFunc != nil {
		return m.unprotectVolumeFromVMDeletionFunc(ctx, volumeID)
	}
	return nil
}

func (m *mockVolumeManager) SetVolumeControlFlags(ctx context.Context, volumeID string, controlFlags []string) error {
	return nil
}

func (m *mockVolumeManager) ClearVolumeControlFlags(ctx context.Context, volumeID string, controlFlags []string) error {
	return nil
}

func (m *mockVolumeManager) CreateSnapshot(ctx context.Context, volumeID string,
	desc string, extraParams interface{}) (*cnsvolume.CnsSnapshotInfo, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) DeleteSnapshot(ctx context.Context, volumeID string,
	snapshotID string, extraParams interface{}) (*cnsvolume.CnsSnapshotInfo, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) QuerySnapshots(ctx context.Context,
	snapshotQueryFilter cnstypes.CnsSnapshotQueryFilter) (*cnstypes.CnsSnapshotQueryResult, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) MonitorCreateVolumeTask(ctx context.Context,
	volumeOperationDetails **cnsvolumeoperationrequest.VolumeOperationRequestDetails,
	task *object.Task, volNameFromInputSpec, clusterID string) (*cnsvolume.CnsVolumeInfo, string, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) GetOperationStore() cnsvolumeoperationrequest.VolumeOperationRequest {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) IsListViewReady() bool {
	//TODO implement me
	panic("implement me")
}

func (m *mockVolumeManager) SetListViewNotReady(ctx context.Context) {

}

func (m *mockVolumeManager) BatchAttachVolumes(ctx context.Context,
	vm *cnsvsphere.VirtualMachine,
	volumeIDs []cnsvolume.BatchAttachRequest) ([]cnsvolume.BatchAttachResult, string, error) {
	return []cnsvolume.BatchAttachResult{}, "", nil
}

func (m *mockVolumeManager) QueryVolumeAsync(ctx context.Context, queryFilter cnstypes.CnsQueryFilter,
	querySelection *cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error) {
	if m.queryVolumeAsyncFunc != nil {
		return m.queryVolumeAsyncFunc(ctx, queryFilter, querySelection)
	}
	return &cnstypes.CnsQueryResult{
		Volumes: []cnstypes.CnsVolume{
			{
				VolumeId:        cnstypes.CnsVolumeId{Id: "dummy-volume-id"},
				DatastoreUrl:    "dummy-ds-url",
				StoragePolicyId: "dummy-storage-policy-id",
			},
		},
	}, nil

}

func (m *mockVolumeManager) CreateVolume(ctx context.Context, spec *cnstypes.CnsVolumeCreateSpec,
	ctxParams interface{}) (*cnsvolume.CnsVolumeInfo, string, error) {
	if m.createVolumeFunc != nil {
		return m.createVolumeFunc(ctx, spec, ctxParams)
	}
	return nil, "", nil
}

func (m *mockVolumeManager) SyncVolume(ctx context.Context,
	syncVolumeSpecs []cnstypes.CnsSyncVolumeSpec) (string, error) {
	return "", nil
}

func (m *mockVolumeManager) ReRegisterVolume(ctx context.Context, volumeID string) error {
	return nil
}

type mockCOCommon struct{}

func (m *mockCOCommon) ListPVCsUsedByVM(ctx context.Context, namespace,
	vmInstanceUUID string) ([]*corev1.PersistentVolumeClaim, error) {
	return nil, nil
}

func (m *mockCOCommon) ListPVCs(ctx context.Context, namespace string) []*corev1.PersistentVolumeClaim {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) GetPVCNamespacedNameByUID(uid string) (types.NamespacedName, bool) {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) EnableFSS(ctx context.Context, featureName string) error {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) DisableFSS(ctx context.Context, featureName string) error {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) HandleLateEnablementOfCapability(ctx context.Context,
	clusterFlavor cnstypes.CnsClusterFlavor, capability, gcPort, gcEndpoint string) {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) IsDPOServiceInstalled(ctx context.Context) (bool, error) {
	return true, nil
}

func (m *mockCOCommon) HandleLateInstallationOfDPOService(ctx context.Context) {
}

// fssEnabledOverride lets individual tests control the result of mockCOCommon.IsFSSEnabled.
// When nil (the default), IsFSSEnabled returns true to preserve existing test behavior.
// Tests that set it must reset it (defer) to avoid leaking state across specs.
var fssEnabledOverride func(featureName string) bool

func (m *mockCOCommon) IsFSSEnabled(ctx context.Context, featureName string) bool {
	if fssEnabledOverride != nil {
		return fssEnabledOverride(featureName)
	}
	// Host-local registration is disabled by default so existing specs are unaffected by the
	// host-local detection path; host-local tests opt in explicitly via fssEnabledOverride.
	if featureName == common.HostLocalStorageSupport {
		return false
	}
	return true
}

func (m *mockCOCommon) IsCNSCSIFSSEnabled(ctx context.Context, featureName string) bool {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) IsPVCSIFSSEnabled(ctx context.Context, featureName string) bool {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) IsFakeAttachAllowed(ctx context.Context, volumeID string,
	volumeManager cnsvolume.Manager) (bool, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) MarkFakeAttached(ctx context.Context, volumeID string) error {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) ClearFakeAttached(ctx context.Context, volumeID string) error {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) InitTopologyServiceInController(ctx context.Context) (commoncotypes.ControllerTopologyService,
	error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) InitTopologyServiceInNode(ctx context.Context) (commoncotypes.NodeTopologyService, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) GetNodesForVolumes(ctx context.Context, volumeIds []string) map[string][]string {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) GetNodeIDtoNameMap(ctx context.Context) (map[string]string, error) {
	result := make(map[string]string)
	for node, host := range nodeNameToHostMoIDMapOverride {
		result[host] = node
	}
	return result, nil
}

// nodeNameToHostMoIDMapOverride lets host-local tests supply a fixed node-name -> host-MoID map.
var nodeNameToHostMoIDMapOverride map[string]string

func (m *mockCOCommon) IsPodVMV2EnabledAtStartup(ctx context.Context) bool {
	return podVMV2EnabledOverride
}

// podVMV2EnabledOverride lets tests turn on the supports_podvm_v2 capability.
var podVMV2EnabledOverride bool

func (m *mockCOCommon) GetNodeNameToHostMoIDMap(ctx context.Context) map[string]string {
	return nodeNameToHostMoIDMapOverride
}

func (m *mockCOCommon) GetFakeAttachedVolumes(ctx context.Context, volumeIDs []string) map[string]bool {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) GetVolumeAttachment(ctx context.Context,
	volumeId string, nodeName string) (*storagev1.VolumeAttachment, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) GetAllVolumes() []string {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) GetAllK8sVolumes() []string {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) AnnotateVolumeSnapshot(ctx context.Context, volumeSnapshotName string,
	volumeSnapshotNamespace string, annotations map[string]string) (bool, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) GetConfigMap(ctx context.Context, name string, namespace string) (map[string]string, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) CreateConfigMap(ctx context.Context, name string, namespace string,
	data map[string]string, isImmutable bool) error {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) GetCSINodeTopologyInstancesList() []interface{} {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) GetCSINodeTopologyInstanceByName(nodeName string) (item interface{}, exists bool, err error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) GetPVNameFromCSIVolumeID(volumeID string) (string, bool) {
	return "", false
}

func (m *mockCOCommon) GetPVCNameFromCSIVolumeID(volumeID string) (string, string, bool) {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) InitializeCSINodes(ctx context.Context) error {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) StartZonesInformer(ctx context.Context,
	restClientConfig *restclient.Config, namespace string) error {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) PreLinkedCloneCreateAction(ctx context.Context, pvcNamespace string,
	pvcName string) error {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) GetLinkedCloneVolumeSnapshotSourceUUID(ctx context.Context,
	pvcName string, pvcNamespace string) (string, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) GetVolumeSnapshotPVCSource(ctx context.Context, volumeSnapshotNamespace string,
	volumeSnapshotName string) (*corev1.PersistentVolumeClaim, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) IsLinkedCloneRequest(ctx context.Context, pvcName string, pvcNamespace string) (bool, error) {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) UpdatePersistentVolumeLabel(ctx context.Context, pvName string, key string, value string) error {
	//TODO implement me
	panic("implement me")
}

func (m *mockCOCommon) GetZonesForNamespace(ns string) map[string]struct{} {
	return map[string]struct{}{"zone-a": {}}
}

func (m *mockCOCommon) GetActiveClustersForNamespaceInRequestedZones(ctx context.Context,
	ns string, zones []string) ([]string, error) {
	return []string{"cluster-a"}, nil
}

func (m *mockCOCommon) GetPvcObjectByName(ctx context.Context, pvcName string,
	namespace string) (*corev1.PersistentVolumeClaim, error) {
	return nil, nil
}

func (m *mockCOCommon) GetPvObjectByName(ctx context.Context, pvName string) (*corev1.PersistentVolume, error) {
	return nil, nil
}

func (m *mockCOCommon) GetVolumeIDFromPVCName(namespace string, pvcName string) (string, bool) {
	return "vol-1", true
}

var _ = Describe("Reconcile Accessibility Logic", func() {
	var (
		scheme   *runtime.Scheme
		r        *ReconcileCnsRegisterVolume
		ctx      context.Context
		patches  *gomonkey.Patches
		instance cnsregistervolumev1alpha1.CnsRegisterVolume
	)

	commonco.ContainerOrchestratorUtility = &mockCOCommon{}

	BeforeEach(func() {
		scheme = runtime.NewScheme()
		_ = clientgoscheme.AddToScheme(scheme)
		scheme.AddKnownTypes(schema.GroupVersion{
			Group:   "cnsoperator.vmware.com",
			Version: "v1alpha1",
		}, &cnsregistervolumev1alpha1.CnsRegisterVolume{}, &cnsregistervolumev1alpha1.CnsRegisterVolumeList{})

		ctx = context.Background()

		crv := &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-volume",
				Namespace: "test-ns",
			},
			Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
				PvcName:    "test-pvc",
				VolumeID:   "dummy-volume-id",
				AccessMode: "ReadWriteOnce",
			},
		}
		// Create fake client with instance preloaded
		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(&instance).
			WithStatusSubresource(&instance, crv).
			Build()
		_ = fakeClient.Create(ctx, crv)

		mockVolMgr := &mockVolumeManager{
			createVolumeFunc: func(ctx context.Context, spec *cnstypes.CnsVolumeCreateSpec,
				ctxParams interface{}) (*cnsvolume.CnsVolumeInfo, string, error) {
				return &cnsvolume.CnsVolumeInfo{
					VolumeID: cnstypes.CnsVolumeId{Id: "fake-volume-id"},
				}, "", nil
			},
		}
		r = &ReconcileCnsRegisterVolume{
			recorder:      record.NewFakeRecorder(100),
			configInfo:    testConfigInfo(),
			client:        fakeClient,
			scheme:        scheme,
			volumeManager: mockVolMgr,
		}
		patches = gomonkey.NewPatches()
	})

	AfterEach(func() {
		patches.Reset()
	})

	It("should disallow registering volume not accessible to active clusters on namespace", func() {
		patches.ApplyFunc(cnsvsphere.GetVirtualCenterInstanceForVCenterConfig, func(ctx context.Context,
			config *cnsvsphere.VirtualCenterConfig, reinitialize bool) (*cnsvsphere.VirtualCenter, error) {
			return &cnsvsphere.VirtualCenter{}, nil
		})

		patches.ApplyFunc(common.QueryVolumeByID, func(ctx context.Context, vm cnsvolume.Manager,
			volumeID string, querySelection *cnstypes.CnsQuerySelection) (*cnstypes.CnsVolume, error) {
			return &cnstypes.CnsVolume{
					VolumeId:        cnstypes.CnsVolumeId{Id: volumeID},
					DatastoreUrl:    "dummy-ds-url",
					StoragePolicyId: "dummy-storage-policy-id",
					BackingObjectDetails: &cnstypes.CnsBlockBackingDetails{
						CnsBackingObjectDetails: cnstypes.CnsBackingObjectDetails{
							CapacityInMb: 1024,
						},
					},
				},
				nil
		})

		patches.ApplyFunc(common.GetClusterComputeResourceMoIds, func(ctx context.Context) ([]string, bool, error) {
			return []string{"cluster-a", "cluster-b"}, true, nil
		})

		patches.ApplyMethod(
			reflect.TypeOf(&mockCOCommon{}), // concrete type pointer
			"GetZonesForNamespace",
			func(_ *mockCOCommon, ns string) map[string]struct{} {
				return map[string]struct{}{"zone-b": {}}
			})

		patches.ApplyMethod(reflect.TypeOf(&mockCOCommon{}), "GetActiveClustersForNamespaceInRequestedZones",
			func(_ commonco.COCommonInterface, ctx context.Context, ns string, zones []string) ([]string, error) {
				return []string{"cluster-a"}, nil
			})

		patches.ApplyFunc(isDatastoreAccessibleToAZClusters,
			func(ctx context.Context, vc *cnsvsphere.VirtualCenter, azToClusters map[string][]string, ds string) bool {
				return false
			})

		patches.ApplyFunc(setInstanceError, func(ctx context.Context, r *ReconcileCnsRegisterVolume,
			instance *cnsregistervolumev1alpha1.CnsRegisterVolume, msg string, _ ...*metav1.Condition) {
			// no-op
		})

		patches.ApplyFunc(cnsvsphere.GetVirtualCenterInstanceForVCenterConfig, func(ctx context.Context,
			config *cnsvsphere.VirtualCenterConfig, reinitialize bool) (*cnsvsphere.VirtualCenter, error) {
			return &cnsvsphere.VirtualCenter{
				Config: &cnsvsphere.VirtualCenterConfig{
					Host: commontypes.NewFQDN("dummy-vcenter"),
				},
			}, nil
		})

		patches.ApplyFunc(constructCreateSpecForInstance, func(
			ctx context.Context,
			r *ReconcileCnsRegisterVolume,
			instance *cnsregistervolumev1alpha1.CnsRegisterVolume,
			host commontypes.FQDN,
			isTKGSHAEnabled bool,
		) (*cnstypes.CnsVolumeCreateSpec, error) {
			return &cnstypes.CnsVolumeCreateSpec{
				Name:       "fake-volume",
				VolumeType: "BLOCK",
			}, nil
		})

		patches.ApplyFunc(
			common.DeleteVolumeUtil,
			func(ctx context.Context, volumeManager cnsvolume.Manager, volumeID string,
				forceDelete bool) (string, error) {
				return "", nil
			},
		)

		req := reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      "test-volume",
				Namespace: "test-ns",
			},
		}

		defer wireAsyncCnsTaskSuccess(r)()
		result, err := reconcileUntilSettled(ctx, r, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(reconcile.Result{RequeueAfter: 0}))
	})

	It("should add vm name and storage policy reservation labels to PVC when both present on CR", func() {
		// Test the getPersistentVolumeClaimSpec function directly
		instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-volume-with-labels",
				Namespace: "test-ns",
				Labels: map[string]string{
					cnsoperatortypes.LabelVirtualMachineName:           "test-vm-name",
					cnsoperatortypes.LabelStoragePolicyReservationName: "test-storage-policy-reservation-name",
				},
			},
			Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
				PvcName:    "test-pvc-with-labels",
				VolumeID:   "dummy-volume-id",
				AccessMode: "ReadWriteOnce",
			},
		}

		// Test getPersistentVolumeClaimSpec function directly
		pvcSpec, err := getPersistentVolumeClaimSpec(ctx, "test-pvc", "test-ns", 1024,
			"test-storage-class", corev1.ReadWriteOnce, corev1.PersistentVolumeFilesystem, "test-pv", nil, instance)

		Expect(err).NotTo(HaveOccurred())
		Expect(pvcSpec).NotTo(BeNil())
		Expect(pvcSpec.Labels).To(HaveKeyWithValue(cnsoperatortypes.LabelVirtualMachineName, "test-vm-name"))
		Expect(pvcSpec.Labels).To(HaveKeyWithValue(cnsoperatortypes.LabelStoragePolicyReservationName,
			"test-storage-policy-reservation-name"))
	})

	It("should not add labels to PVC when not present on CR", func() {
		// Test the getPersistentVolumeClaimSpec function directly without labels
		instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-volume-without-labels",
				Namespace: "test-ns",
				// No labels set
			},
			Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
				PvcName:    "test-pvc-without-labels",
				VolumeID:   "dummy-volume-id",
				AccessMode: "ReadWriteOnce",
			},
		}

		// Test getPersistentVolumeClaimSpec function directly
		pvcSpec, err := getPersistentVolumeClaimSpec(ctx, "test-pvc", "test-ns", 1024,
			"test-storage-class", corev1.ReadWriteOnce, corev1.PersistentVolumeFilesystem, "test-pv", nil, instance)

		Expect(err).NotTo(HaveOccurred())
		Expect(pvcSpec).NotTo(BeNil())
		Expect(pvcSpec.Labels).NotTo(HaveKey(cnsoperatortypes.LabelVirtualMachineName))
		Expect(pvcSpec.Labels).NotTo(HaveKey(cnsoperatortypes.LabelStoragePolicyReservationName))
	})

	It("should not add vm name label when only that label is present on CR", func() {
		// Test the getPersistentVolumeClaimSpec function directly with only vm name label
		instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-volume-with-vm-label",
				Namespace: "test-ns",
				Labels: map[string]string{
					cnsoperatortypes.LabelVirtualMachineName: "test-vm-name",
					// Missing storage policy reservation label
				},
			},
			Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
				PvcName:    "test-pvc-with-vm-label",
				VolumeID:   "dummy-volume-id",
				AccessMode: "ReadWriteOnce",
			},
		}

		// Test getPersistentVolumeClaimSpec function directly
		pvcSpec, err := getPersistentVolumeClaimSpec(ctx, "test-pvc", "test-ns", 1024,
			"test-storage-class", corev1.ReadWriteOnce, corev1.PersistentVolumeFilesystem, "test-pv", nil, instance)

		Expect(err).NotTo(HaveOccurred())
		Expect(pvcSpec).NotTo(BeNil())
		Expect(pvcSpec.Labels).NotTo(HaveKey(cnsoperatortypes.LabelVirtualMachineName))
		Expect(pvcSpec.Labels).NotTo(HaveKey(cnsoperatortypes.LabelStoragePolicyReservationName))
	})

	// DiskURLPath registrations that fail the active-clusters accessibility check
	// must call UnregisterVolume(unregDisk=true) to demote the FCD back to a plain VMDK.
	It("DiskURLPath + active clusters not accessible: should call UnregisterVolume(unregDisk=true)", func() {
		diskURLCR := &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "disk-url-accessible-test",
				Namespace: "test-ns",
			},
			Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
				PvcName:     "test-pvc",
				DiskURLPath: "https://vc/test.vmdk",
				AccessMode:  "ReadWriteOnce",
			},
		}
		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(diskURLCR).
			WithStatusSubresource(diskURLCR).
			Build()

		var unregCalled bool
		var unregDiskArg bool
		diskURLMgr := &mockVolumeManager{
			createVolumeFunc: func(ctx context.Context, spec *cnstypes.CnsVolumeCreateSpec,
				ctxParams interface{}) (*cnsvolume.CnsVolumeInfo, string, error) {
				return &cnsvolume.CnsVolumeInfo{
					VolumeID: cnstypes.CnsVolumeId{Id: "fcd-from-diskurl"},
				}, "", nil
			},
			unregisterVolume: func(_ context.Context, volumeID string, unregDisk bool) (string, error) {
				unregCalled = true
				unregDiskArg = unregDisk
				return "", nil
			},
		}
		diskURLReconciler := &ReconcileCnsRegisterVolume{
			recorder:      record.NewFakeRecorder(100),
			configInfo:    testConfigInfo(),
			client:        fakeClient,
			scheme:        scheme,
			volumeManager: diskURLMgr,
		}

		patches.ApplyFunc(cnsvsphere.GetVirtualCenterInstanceForVCenterConfig, func(ctx context.Context,
			config *cnsvsphere.VirtualCenterConfig, reinitialize bool) (*cnsvsphere.VirtualCenter, error) {
			return &cnsvsphere.VirtualCenter{Config: &cnsvsphere.VirtualCenterConfig{Host: commontypes.NewFQDN("vc")}}, nil
		})
		patches.ApplyFunc(common.QueryVolumeByID, func(ctx context.Context, vm cnsvolume.Manager,
			volumeID string, querySelection *cnstypes.CnsQuerySelection) (*cnstypes.CnsVolume, error) {
			return &cnstypes.CnsVolume{
				VolumeId:        cnstypes.CnsVolumeId{Id: volumeID},
				DatastoreUrl:    "dummy-ds-url",
				StoragePolicyId: "dummy-storage-policy-id",
				BackingObjectDetails: &cnstypes.CnsBlockBackingDetails{
					CnsBackingObjectDetails: cnstypes.CnsBackingObjectDetails{CapacityInMb: 1024},
				},
			}, nil
		})
		patches.ApplyFunc(common.GetClusterComputeResourceMoIds, func(ctx context.Context) ([]string, bool, error) {
			return []string{"cluster-a", "cluster-b"}, true, nil
		})
		patches.ApplyMethod(reflect.TypeOf(&mockCOCommon{}), "GetZonesForNamespace",
			func(_ *mockCOCommon, ns string) map[string]struct{} {
				return map[string]struct{}{"zone-b": {}}
			})
		patches.ApplyMethod(reflect.TypeOf(&mockCOCommon{}), "GetActiveClustersForNamespaceInRequestedZones",
			func(_ commonco.COCommonInterface, ctx context.Context, ns string, zones []string) ([]string, error) {
				return []string{"cluster-a"}, nil
			})
		patches.ApplyFunc(isDatastoreAccessibleToAZClusters,
			func(ctx context.Context, vc *cnsvsphere.VirtualCenter,
				azToClusters map[string][]string, ds string) bool {
				return false
			})
		patches.ApplyFunc(constructCreateSpecForInstance, func(ctx context.Context,
			r *ReconcileCnsRegisterVolume, instance *cnsregistervolumev1alpha1.CnsRegisterVolume,
			host commontypes.FQDN, isTKGSHAEnabled bool) (*cnstypes.CnsVolumeCreateSpec, error) {
			return &cnstypes.CnsVolumeCreateSpec{Name: "fake-volume", VolumeType: "BLOCK"}, nil
		})
		patches.ApplyFunc(setInstanceError, func(ctx context.Context, r *ReconcileCnsRegisterVolume,
			instance *cnsregistervolumev1alpha1.CnsRegisterVolume, msg string, _ ...*metav1.Condition) {
		})

		req := reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      "disk-url-accessible-test",
				Namespace: "test-ns",
			},
		}
		defer wireAsyncCnsTaskSuccess(diskURLReconciler)()
		result, err := reconcileUntilSettled(ctx, diskURLReconciler, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(reconcile.Result{RequeueAfter: 0}))
		Expect(unregCalled).To(BeTrue(), "UnregisterVolume must be called for DiskURLPath accessibility failure")
		Expect(unregDiskArg).To(BeTrue(), "unregDisk must be true so FCD is demoted back to VMDK")
	})

	// A "delete-<volumeID>" CnsVolumeOperationRequest left by an earlier CSI DeleteVolume must be
	// cleared when the same volume ID is registered again, otherwise the next real delete of the
	// registered volume is skipped and the FCD leaks.
	It("should clear a stale delete-<volumeID> CnsVolumeOperationRequest when registering the volume", func() {
		const reusedID = "fcd-reused-id"
		Expect(cnsvolumeoprequestv1alpha1.AddToScheme(scheme)).To(Succeed())
		csiNamespace := cnsvolumeoperationrequest.GetCSINamespace()
		staleRecord := &cnsvolumeoprequestv1alpha1.CnsVolumeOperationRequest{
			ObjectMeta: metav1.ObjectMeta{Name: "delete-" + reusedID, Namespace: csiNamespace},
		}
		otherRecord := &cnsvolumeoprequestv1alpha1.CnsVolumeOperationRequest{
			ObjectMeta: metav1.ObjectMeta{Name: "delete-some-other-volume", Namespace: csiNamespace},
		}
		registerCR := &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{Name: "stale-delete-record-test", Namespace: "test-ns"},
			Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
				PvcName:     "test-pvc",
				DiskURLPath: "https://vc/test.vmdk",
				AccessMode:  "ReadWriteOnce",
			},
		}
		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(registerCR, staleRecord, otherRecord).
			WithStatusSubresource(registerCR).
			Build()
		reconciler := &ReconcileCnsRegisterVolume{
			recorder:   record.NewFakeRecorder(100),
			client:     fakeClient,
			scheme:     scheme,
			configInfo: testConfigInfo(),
			volumeManager: &mockVolumeManager{
				createVolumeFunc: func(ctx context.Context, spec *cnstypes.CnsVolumeCreateSpec,
					ctxParams interface{}) (*cnsvolume.CnsVolumeInfo, string, error) {
					return &cnsvolume.CnsVolumeInfo{VolumeID: cnstypes.CnsVolumeId{Id: reusedID}}, "", nil
				},
				unregisterVolume: func(_ context.Context, volumeID string, unregDisk bool) (string, error) {
					return "", nil
				},
			},
		}

		patches.ApplyFunc(cnsvsphere.GetVirtualCenterInstanceForVCenterConfig, func(ctx context.Context,
			config *cnsvsphere.VirtualCenterConfig, reinitialize bool) (*cnsvsphere.VirtualCenter, error) {
			return &cnsvsphere.VirtualCenter{Config: &cnsvsphere.VirtualCenterConfig{Host: commontypes.NewFQDN("vc")}}, nil
		})
		patches.ApplyFunc(common.QueryVolumeByID, func(ctx context.Context, vm cnsvolume.Manager,
			volumeID string, querySelection *cnstypes.CnsQuerySelection) (*cnstypes.CnsVolume, error) {
			return &cnstypes.CnsVolume{
				VolumeId:        cnstypes.CnsVolumeId{Id: volumeID},
				DatastoreUrl:    "dummy-ds-url",
				StoragePolicyId: "dummy-storage-policy-id",
				BackingObjectDetails: &cnstypes.CnsBlockBackingDetails{
					CnsBackingObjectDetails: cnstypes.CnsBackingObjectDetails{CapacityInMb: 1024},
				},
			}, nil
		})
		patches.ApplyFunc(common.GetClusterComputeResourceMoIds, func(ctx context.Context) ([]string, bool, error) {
			return []string{"cluster-a", "cluster-b"}, true, nil
		})
		patches.ApplyMethod(reflect.TypeOf(&mockCOCommon{}), "GetZonesForNamespace",
			func(_ *mockCOCommon, ns string) map[string]struct{} {
				return map[string]struct{}{"zone-b": {}}
			})
		patches.ApplyMethod(reflect.TypeOf(&mockCOCommon{}), "GetActiveClustersForNamespaceInRequestedZones",
			func(_ commonco.COCommonInterface, ctx context.Context, ns string, zones []string) ([]string, error) {
				return []string{"cluster-a"}, nil
			})
		patches.ApplyFunc(isDatastoreAccessibleToAZClusters,
			func(ctx context.Context, vc *cnsvsphere.VirtualCenter,
				azToClusters map[string][]string, ds string) bool {
				return false
			})
		patches.ApplyFunc(constructCreateSpecForInstance, func(ctx context.Context,
			r *ReconcileCnsRegisterVolume, instance *cnsregistervolumev1alpha1.CnsRegisterVolume,
			host commontypes.FQDN, isTKGSHAEnabled bool) (*cnstypes.CnsVolumeCreateSpec, error) {
			return &cnstypes.CnsVolumeCreateSpec{Name: "fake-volume", VolumeType: "BLOCK"}, nil
		})
		patches.ApplyFunc(setInstanceError, func(ctx context.Context, r *ReconcileCnsRegisterVolume,
			instance *cnsregistervolumev1alpha1.CnsRegisterVolume, msg string, _ ...*metav1.Condition) {
		})

		defer wireAsyncCnsTaskSuccess(reconciler)()
		_, err := reconcileUntilSettled(ctx, reconciler, reconcile.Request{
			NamespacedName: types.NamespacedName{Name: registerCR.Name, Namespace: registerCR.Namespace},
		})
		Expect(err).NotTo(HaveOccurred())

		err = fakeClient.Get(ctx, types.NamespacedName{Name: staleRecord.Name, Namespace: csiNamespace},
			&cnsvolumeoprequestv1alpha1.CnsVolumeOperationRequest{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "stale delete record must be removed on registration")
		err = fakeClient.Get(ctx, types.NamespacedName{Name: otherRecord.Name, Namespace: csiNamespace},
			&cnsvolumeoprequestv1alpha1.CnsVolumeOperationRequest{})
		Expect(err).NotTo(HaveOccurred(), "records of other volumes must be left alone")
	})

	// DiskURLPath registrations that fail PVC topology validation
	// must call UnregisterVolume(unregDisk=true) — not DeleteVolumeUtil — to demote the FCD.
	It("DiskURLPath + PVC topology validation failure: should call UnregisterVolume(unregDisk=true)", func() {
		storageClassName := "test-sc"
		diskURLCR := &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "disk-url-topo-test",
				Namespace: "test-ns",
			},
			Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
				PvcName:     "test-pvc",
				DiskURLPath: "https://vc/test.vmdk",
				AccessMode:  "ReadWriteOnce",
			},
		}
		// The suite runs with syncer.IsPodVMOnStretchSupervisorFSSEnabled = true, so namespace
		// assignment (read by resolveStorageClassNameForRegistration, since the PVC below declares
		// a StorageClass) is expressed via a StoragePolicyQuota CR rather than a ResourceQuota.
		_ = cnsstoragepolicyquotasv1alpha3.AddToScheme(scheme)
		spq := &cnsstoragepolicyquotasv1alpha3.StoragePolicyQuota{
			ObjectMeta: metav1.ObjectMeta{Name: "test-sc-spq", Namespace: "test-ns"},
			Spec:       cnsstoragepolicyquotasv1alpha3.StoragePolicyQuotaSpec{StoragePolicyId: "dummy-storage-policy-id"},
			Status: cnsstoragepolicyquotasv1alpha3.StoragePolicyQuotaStatus{
				SCLevelQuotaStatuses: []cnsstoragepolicyquotasv1alpha3.SCLevelQuotaStatus{
					{StorageClassName: storageClassName},
				},
			},
		}
		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(diskURLCR, spq).
			WithStatusSubresource(diskURLCR).
			Build()

		var unregCalled bool
		var unregDiskArg bool
		diskURLMgr := &mockVolumeManager{
			createVolumeFunc: func(ctx context.Context, spec *cnstypes.CnsVolumeCreateSpec,
				ctxParams interface{}) (*cnsvolume.CnsVolumeInfo, string, error) {
				return &cnsvolume.CnsVolumeInfo{
					VolumeID: cnstypes.CnsVolumeId{Id: "fcd-from-diskurl"},
				}, "", nil
			},
			unregisterVolume: func(_ context.Context, volumeID string, unregDisk bool) (string, error) {
				unregCalled = true
				unregDiskArg = unregDisk
				return "", nil
			},
		}

		// Create k8sclient with an existing PVC whose storage class matches
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "test-pvc", Namespace: "test-ns"},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName: &storageClassName,
			},
		}
		sc := &storagev1.StorageClass{
			ObjectMeta: metav1.ObjectMeta{Name: storageClassName},
			Parameters: map[string]string{scParamStoragePolicyID: "dummy-storage-policy-id"},
		}
		k8sclientFake := k8sfake.NewClientset(pvc, sc)

		diskURLReconciler := &ReconcileCnsRegisterVolume{
			recorder:      record.NewFakeRecorder(100),
			configInfo:    testConfigInfo(),
			client:        fakeClient,
			scheme:        scheme,
			volumeManager: diskURLMgr,
			k8sclient:     k8sclientFake,
		}

		patches.ApplyFunc(cnsvsphere.GetVirtualCenterInstanceForVCenterConfig, func(ctx context.Context,
			config *cnsvsphere.VirtualCenterConfig, reinitialize bool) (*cnsvsphere.VirtualCenter, error) {
			return &cnsvsphere.VirtualCenter{Config: &cnsvsphere.VirtualCenterConfig{Host: commontypes.NewFQDN("vc")}}, nil
		})
		patches.ApplyFunc(common.QueryVolumeByID, func(ctx context.Context, vm cnsvolume.Manager,
			volumeID string, querySelection *cnstypes.CnsQuerySelection) (*cnstypes.CnsVolume, error) {
			return &cnstypes.CnsVolume{
				VolumeId:        cnstypes.CnsVolumeId{Id: volumeID},
				DatastoreUrl:    "dummy-ds-url",
				StoragePolicyId: "dummy-storage-policy-id",
				BackingObjectDetails: &cnstypes.CnsBlockBackingDetails{
					CnsBackingObjectDetails: cnstypes.CnsBackingObjectDetails{CapacityInMb: 1024},
				},
			}, nil
		})
		patches.ApplyFunc(common.GetClusterComputeResourceMoIds, func(ctx context.Context) ([]string, bool, error) {
			return []string{"cluster-a"}, false, nil
		})
		patches.ApplyFunc(isDatastoreAccessibleToCluster, func(ctx context.Context,
			vc *cnsvsphere.VirtualCenter, clusterID, ds string) bool {
			return true
		})
		patches.ApplyFunc(isDatastoreAccessibleToAZClusters,
			func(ctx context.Context, vc *cnsvsphere.VirtualCenter,
				azToClusters map[string][]string, ds string) bool {
				return true
			})
		patches.ApplyFunc(constructCreateSpecForInstance, func(ctx context.Context,
			r *ReconcileCnsRegisterVolume, instance *cnsregistervolumev1alpha1.CnsRegisterVolume,
			host commontypes.FQDN, isTKGSHAEnabled bool) (*cnstypes.CnsVolumeCreateSpec, error) {
			return &cnstypes.CnsVolumeCreateSpec{Name: "fake", VolumeType: "BLOCK"}, nil
		})
		patches.ApplyFunc(getK8sStorageClassNameWithImmediateBindingModeForPolicy,
			func(ctx context.Context, k8sClient kubernetes.Interface, c ctrlclient.Client,
				storagePolicyID, namespace string, isPodVMOnStretchSupervisor bool) (string, error) {
				return storageClassName, nil
			})
		patches.ApplyFunc(clearKeepAfterDeleteVmIfNonRemovable,
			func(ctx context.Context, c ctrlclient.Client, vm cnsvolume.Manager,
				pvc *corev1.PersistentVolumeClaim, namespace, volumeID string) (*corev1.PersistentVolumeClaim, error) {
				return pvc, nil
			})
		// Force topology validation to fail (simulates zone mismatch — the root cause of bug 3733250)
		topologyMgr = &mockTopologyService{}
		patches.ApplyFunc(validatePVCTopologyCompatibility,
			func(ctx context.Context, k8sclient kubernetes.Interface, pvc *corev1.PersistentVolumeClaim,
				datastoreURL string, topoMgr commoncotypes.ControllerTopologyService,
				vc *cnsvsphere.VirtualCenter, datastoreAccessibleTopology []map[string]string, isHostLocal bool,
				hostLocalHostMoID string) error {
				return fmt.Errorf("topology conflict: zone mismatch")
			})
		patches.ApplyFunc(setInstanceError, func(ctx context.Context, r *ReconcileCnsRegisterVolume,
			instance *cnsregistervolumev1alpha1.CnsRegisterVolume, msg string, _ ...*metav1.Condition) {
		})

		req := reconcile.Request{
			NamespacedName: types.NamespacedName{Name: "disk-url-topo-test", Namespace: "test-ns"},
		}
		defer wireAsyncCnsTaskSuccess(diskURLReconciler)()
		_, err := reconcileUntilSettled(ctx, diskURLReconciler, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(unregCalled).To(BeTrue(),
			"UnregisterVolume must be called for DiskURLPath when topology validation fails")
		Expect(unregDiskArg).To(BeTrue(),
			"unregDisk must be true so the FCD is demoted back to a plain VMDK")
	})
})

var _ = Describe("checkExistingPVCDataSourceRef", func() {
	var (
		ctx       context.Context
		k8sclient *k8sfake.Clientset
		namespace string
		pvcName   string
	)

	BeforeEach(func() {
		ctx = context.Background()
		k8sclient = k8sfake.NewClientset()
		namespace = "test-namespace"
		pvcName = "test-pvc"
	})

	Context("when PVC does not exist", func() {
		It("should return nil without error", func() {
			pvc, err := checkExistingPVCDataSourceRef(ctx, k8sclient, pvcName, namespace)
			Expect(err).To(BeNil())
			Expect(pvc).To(BeNil())
		})
	})

	Context("when PVC exists without DataSourceRef", func() {
		BeforeEach(func() {
			pvc := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      pvcName,
					Namespace: namespace,
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					DataSourceRef: nil,
				},
			}
			_, err := k8sclient.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
			Expect(err).To(BeNil())
		})

		It("should return the PVC without error", func() {
			pvc, err := checkExistingPVCDataSourceRef(ctx, k8sclient, pvcName, namespace)
			Expect(err).To(BeNil())
			Expect(pvc).ToNot(BeNil())
			Expect(pvc.Name).To(Equal(pvcName))
			Expect(pvc.Spec.DataSourceRef).To(BeNil())
		})
	})

	Context("when PVC exists with VolumeSnapshot DataSourceRef", func() {
		BeforeEach(func() {
			apiGroup := "snapshot.storage.k8s.io"
			pvc := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      pvcName,
					Namespace: namespace,
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					DataSourceRef: &corev1.TypedObjectReference{
						APIGroup: &apiGroup,
						Kind:     "VolumeSnapshot",
						Name:     "test-snapshot",
					},
				},
			}
			_, err := k8sclient.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
			Expect(err).To(BeNil())
		})

		It("should return an error since VolumeSnapshots are not supported for CNSRegisterVolume", func() {
			pvc, err := checkExistingPVCDataSourceRef(ctx, k8sclient, pvcName, namespace)
			Expect(err).ToNot(BeNil())
			Expect(pvc).To(BeNil())
		})
	})

	Context("when PVC exists with supported DataSourceRef", func() {
		BeforeEach(func() {
			apiGroup := "vmoperator.vmware.com"
			pvc := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      pvcName,
					Namespace: namespace,
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					DataSourceRef: &corev1.TypedObjectReference{
						APIGroup: &apiGroup,
						Kind:     "VirtualMachine",
						Name:     "test-vm",
					},
				},
			}
			_, err := k8sclient.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
			Expect(err).To(BeNil())
		})

		It("should return the PVC without error", func() {
			pvc, err := checkExistingPVCDataSourceRef(ctx, k8sclient, pvcName, namespace)
			Expect(err).To(BeNil())
			Expect(pvc).ToNot(BeNil())
			Expect(pvc.Name).To(Equal(pvcName))
			Expect(pvc.Spec.DataSourceRef.Kind).To(Equal("VirtualMachine"))
			Expect(*pvc.Spec.DataSourceRef.APIGroup).To(Equal("vmoperator.vmware.com"))
		})
	})

	Context("when PVC exists with unsupported DataSourceRef", func() {
		BeforeEach(func() {
			apiGroup := "unsupported.example.com"
			pvc := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      pvcName,
					Namespace: namespace,
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					DataSourceRef: &corev1.TypedObjectReference{
						APIGroup: &apiGroup,
						Kind:     "UnsupportedKind",
						Name:     "test-resource",
					},
				},
			}
			_, err := k8sclient.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
			Expect(err).To(BeNil())
		})

		It("should return an error", func() {
			pvc, err := checkExistingPVCDataSourceRef(ctx, k8sclient, pvcName, namespace)
			Expect(err).ToNot(BeNil())
			Expect(pvc).To(BeNil())
		})
	})

	Context("when PVC exists with empty APIGroup DataSourceRef", func() {
		BeforeEach(func() {
			pvc := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      pvcName,
					Namespace: namespace,
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					DataSourceRef: &corev1.TypedObjectReference{
						APIGroup: nil,
						Kind:     "SomeKind",
						Name:     "test-resource",
					},
				},
			}
			_, err := k8sclient.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
			Expect(err).To(BeNil())
		})

		It("should return an error for unsupported empty APIGroup", func() {
			pvc, err := checkExistingPVCDataSourceRef(ctx, k8sclient, pvcName, namespace)
			Expect(err).ToNot(BeNil())
			Expect(pvc).To(BeNil())
		})
	})

	Context("when PVC exists with DataSourceRef and volumeMode set", func() {
		BeforeEach(func() {
			apiGroup := "vmoperator.vmware.com"
			volumeMode := corev1.PersistentVolumeBlock
			pvc := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      pvcName,
					Namespace: namespace,
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					DataSourceRef: &corev1.TypedObjectReference{
						APIGroup: &apiGroup,
						Kind:     "VirtualMachine",
						Name:     "test-vm",
					},
					VolumeMode: &volumeMode,
				},
			}
			_, err := k8sclient.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
			Expect(err).To(BeNil())
		})

		It("should return the PVC with volumeMode set", func() {
			pvc, err := checkExistingPVCDataSourceRef(ctx, k8sclient, pvcName, namespace)
			Expect(err).To(BeNil())
			Expect(pvc).ToNot(BeNil())
			Expect(pvc.Name).To(Equal(pvcName))
			Expect(pvc.Spec.DataSourceRef).ToNot(BeNil())
			Expect(pvc.Spec.VolumeMode).ToNot(BeNil())
			Expect(*pvc.Spec.VolumeMode).To(Equal(corev1.PersistentVolumeBlock))
		})
	})
})

var _ = Describe("PV capacity from PVC with DataSourceRef", func() {
	const pvcStorageRequestBytes = int64(8529897472)

	var (
		ctx       context.Context
		k8sclient *k8sfake.Clientset
		namespace string
		pvcName   string
	)

	BeforeEach(func() {
		ctx = context.Background()
		k8sclient = k8sfake.NewClientset()
		namespace = "test-namespace"
		pvcName = "test-pvc"
	})

	Context("when PVC has DataSourceRef (vmoperator.vmware.com/VirtualMachine) and storage request 8529897472", func() {
		BeforeEach(func() {
			apiGroup := "vmoperator.vmware.com"
			storageRequest := resource.NewQuantity(pvcStorageRequestBytes, resource.BinarySI)
			pvc := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      pvcName,
					Namespace: namespace,
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					DataSourceRef: &corev1.TypedObjectReference{
						APIGroup: &apiGroup,
						Kind:     "VirtualMachine",
						Name:     "test-vm",
					},
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceStorage: *storageRequest,
						},
					},
				},
			}
			_, err := k8sclient.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
			Expect(err).To(BeNil())
		})

		It("checkExistingPVCDataSourceRef returns the PVC with storage request 8529897472", func() {
			pvc, err := checkExistingPVCDataSourceRef(ctx, k8sclient, pvcName, namespace)
			Expect(err).To(BeNil())
			Expect(pvc).ToNot(BeNil())
			Expect(pvc.Spec.DataSourceRef).ToNot(BeNil())
			Expect(*pvc.Spec.DataSourceRef.APIGroup).To(Equal("vmoperator.vmware.com"))
			Expect(pvc.Spec.DataSourceRef.Kind).To(Equal("VirtualMachine"))
			Expect(pvc.Spec.Resources.Requests).ToNot(BeNil())
			storageReq, ok := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
			Expect(ok).To(BeTrue())
			Expect(storageReq.Value()).To(Equal(pvcStorageRequestBytes))
		})

		It("getPersistentVolumeSpec with PVC capacity produces PV with same capacity so PVC and PV can bind", func() {
			pvc, err := k8sclient.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pvcName, metav1.GetOptions{})
			Expect(err).To(BeNil())
			Expect(pvc.Spec.Resources.Requests).ToNot(BeNil())
			pvcCapacity := pvc.Spec.Resources.Requests[corev1.ResourceStorage]

			pvName := "static-pv-test"
			volumeID := "volume-id-123"
			claimRef := &corev1.ObjectReference{
				Kind:       "PersistentVolumeClaim",
				APIVersion: "v1",
				Namespace:  namespace,
				Name:       pvcName,
			}
			pvSpec := getPersistentVolumeSpec(pvName, volumeID, pvcCapacity,
				corev1.ReadWriteOnce, corev1.PersistentVolumeFilesystem, "test-sc",
				claimRef, namespace, "test-cr")

			Expect(pvSpec.Spec.Capacity).ToNot(BeNil())
			pvCapacityQty, ok := pvSpec.Spec.Capacity[corev1.ResourceStorage]
			Expect(ok).To(BeTrue())
			Expect(pvCapacityQty.Value()).To(Equal(pvcStorageRequestBytes),
				"PV capacity should match PVC request (8529897472) so they can bind")
		})
	})
})

var _ = Describe("validatePVCCapacityMatchesBackendFCD", func() {
	var (
		namespace string
		pvcName   string
	)

	BeforeEach(func() {
		namespace = "test-namespace"
		pvcName = "test-pvc"
	})

	Context("when PVC capacity in MB equals backend FCD size", func() {
		It("returns nil", func() {
			// 2048 Mi = 2048 * 1024 * 1024 bytes
			storageRequest := resource.NewQuantity(2048*1024*1024, resource.BinarySI)
			pvc := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      pvcName,
					Namespace: namespace,
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceStorage: *storageRequest,
						},
					},
				},
			}
			err := validatePVCCapacityMatchesBackendFCD(pvc, 2048)
			Expect(err).To(BeNil())
		})
	})

	Context("when PVC capacity in MB equals backend FCD size + 1", func() {
		It("returns nil (allows rounding)", func() {
			// 2049 Mi - RoundUpSize(2049*1024*1024, 1024*1024) = 2049
			storageRequest := resource.NewQuantity(2049*1024*1024, resource.BinarySI)
			pvc := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      pvcName,
					Namespace: namespace,
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceStorage: *storageRequest,
						},
					},
				},
			}
			err := validatePVCCapacityMatchesBackendFCD(pvc, 2048)
			Expect(err).To(BeNil())
		})
	})

	Context("when PVC capacity in MB does not match backend FCD size", func() {
		It("returns error with PVC name", func() {
			// 1000 Mi - does not match backend 2048 or 2049
			storageRequest := resource.NewQuantity(1000*1024*1024, resource.BinarySI)
			pvc := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      pvcName,
					Namespace: namespace,
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceStorage: *storageRequest,
						},
					},
				},
			}
			err := validatePVCCapacityMatchesBackendFCD(pvc, 2048)
			Expect(err).NotTo(BeNil())
			Expect(err.Error()).To(ContainSubstring("size is not matching with backend FCD size"))
			Expect(err.Error()).To(ContainSubstring(namespace + "/" + pvcName))
		})
	})
})

var _ = Describe("validatePVCTopologyCompatibility", func() {
	var (
		ctx                         context.Context
		pvc                         *corev1.PersistentVolumeClaim
		volumeDatastoreURL          string
		mockTopologyMgr             *mockTopologyService
		mockVC                      *cnsvsphere.VirtualCenter
		datastoreAccessibleTopology []map[string]string
		mockK8sClient               *k8sfake.Clientset
	)

	BeforeEach(func() {
		ctx = context.Background()
		volumeDatastoreURL = "dummy-datastore-url"
		mockTopologyMgr = &mockTopologyService{}
		mockVC = &cnsvsphere.VirtualCenter{}
		datastoreAccessibleTopology = []map[string]string{
			{"topology.kubernetes.io/zone": "zone-1"},
		}

		pvc = &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-pvc",
				Namespace: "test-namespace",
			},
		}

		// Create a fake Kubernetes client
		mockK8sClient = k8sfake.NewClientset()
	})

	Context("when PVC has no topology annotation", func() {
		It("should return nil without error", func() {
			// Add the PVC to the fake client so it can be updated
			_, err := mockK8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Create(ctx, pvc, metav1.CreateOptions{})
			Expect(err).To(BeNil())

			err = validatePVCTopologyCompatibility(ctx, mockK8sClient, pvc, volumeDatastoreURL, mockTopologyMgr, mockVC,
				datastoreAccessibleTopology, false, "")
			Expect(err).To(BeNil())
		})
	})

	Context("when PVC has empty topology annotation", func() {
		BeforeEach(func() {
			pvc.Annotations = map[string]string{
				"csi.vsphere.volume-accessible-topology": "",
			}
		})

		It("should return nil without error", func() {
			// Add the PVC to the fake client so it can be updated
			_, err := mockK8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Create(ctx, pvc, metav1.CreateOptions{})
			Expect(err).To(BeNil())

			err = validatePVCTopologyCompatibility(ctx, mockK8sClient, pvc, volumeDatastoreURL, mockTopologyMgr, mockVC,
				datastoreAccessibleTopology, false, "")
			Expect(err).To(BeNil())
		})
	})

	Context("when PVC has invalid topology annotation", func() {
		BeforeEach(func() {
			pvc.Annotations = map[string]string{
				"csi.vsphere.volume-accessible-topology": "invalid-json",
			}
		})

		It("should return error for invalid JSON", func() {
			err := validatePVCTopologyCompatibility(ctx, mockK8sClient, pvc, volumeDatastoreURL, mockTopologyMgr, mockVC,
				datastoreAccessibleTopology, false, "")
			Expect(err).ToNot(BeNil())
			Expect(err.Error()).To(ContainSubstring("failed to parse topology annotation"))
		})
	})

	Context("when topology manager fails", func() {
		BeforeEach(func() {
			pvc.Annotations = map[string]string{
				"csi.vsphere.volume-accessible-topology": `[{"topology.kubernetes.io/zone":"zone-a"}]`,
			}
			mockTopologyMgr.shouldFail = true
		})

		It("should return error from topology manager", func() {
			err := validatePVCTopologyCompatibility(ctx, mockK8sClient, pvc, volumeDatastoreURL, mockTopologyMgr, mockVC,
				datastoreAccessibleTopology, false, "")
			Expect(err).ToNot(BeNil())
			Expect(err.Error()).To(ContainSubstring("failed to get topology for volume datastore"))
		})
	})

	Context("when topologies are compatible", func() {
		BeforeEach(func() {
			pvc.Annotations = map[string]string{
				"csi.vsphere.volume-accessible-topology": `[{"topology.kubernetes.io/zone":"zone-a"}]`,
			}
			mockTopologyMgr.returnTopology = []map[string]string{
				{"topology.kubernetes.io/zone": "zone-a"},
			}
		})

		It("should return nil without error", func() {
			err := validatePVCTopologyCompatibility(ctx, mockK8sClient, pvc, volumeDatastoreURL, mockTopologyMgr, mockVC,
				datastoreAccessibleTopology, false, "")
			Expect(err).To(BeNil())
		})
	})

	Context("when topologies are incompatible", func() {
		BeforeEach(func() {
			pvc.Annotations = map[string]string{
				"csi.vsphere.volume-accessible-topology": `[{"topology.kubernetes.io/zone":"zone-a"}]`,
			}
			mockTopologyMgr.returnTopology = []map[string]string{
				{"topology.kubernetes.io/zone": "zone-b"},
			}
		})

		It("should return error for incompatible zones", func() {
			err := validatePVCTopologyCompatibility(ctx, mockK8sClient, pvc, volumeDatastoreURL, mockTopologyMgr, mockVC,
				datastoreAccessibleTopology, false, "")
			Expect(err).ToNot(BeNil())
			Expect(err.Error()).To(ContainSubstring("is not compatible with volume placement"))
		})
	})

	Context("when PVC exists without topology annotation and annotation needs to be added", func() {
		var originalPVC *corev1.PersistentVolumeClaim

		BeforeEach(func() {
			// Create a PVC with some existing annotations but no topology annotation
			originalPVC = &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "existing-pvc",
					Namespace: "test-namespace",
					Annotations: map[string]string{
						"some.other/annotation": "existing-value",
						"another/annotation":    "another-value",
					},
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				},
			}
			pvc = originalPVC
		})

		It("should add topology annotation to existing PVC and return nil", func() {
			// Verify PVC initially has no topology annotation
			_, exists := pvc.Annotations["csi.vsphere.volume-accessible-topology"]
			Expect(exists).To(BeFalse())

			// Add the PVC to the fake client so it can be updated
			_, err := mockK8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Create(ctx, pvc, metav1.CreateOptions{})
			Expect(err).To(BeNil())

			// Call the function
			err = validatePVCTopologyCompatibility(ctx, mockK8sClient, pvc, volumeDatastoreURL, mockTopologyMgr, mockVC,
				datastoreAccessibleTopology, false, "")
			Expect(err).To(BeNil())

			// Verify topology annotation was added
			topologyAnnotation, exists := pvc.Annotations["csi.vsphere.volume-accessible-topology"]
			Expect(exists).To(BeTrue())
			Expect(topologyAnnotation).ToNot(BeEmpty())

			// Verify the annotation contains the expected topology data
			expectedAnnotation := `[{"topology.kubernetes.io/zone":"zone-1"}]`
			Expect(topologyAnnotation).To(Equal(expectedAnnotation))

			// Verify existing annotations are preserved
			Expect(pvc.Annotations["some.other/annotation"]).To(Equal("existing-value"))
			Expect(pvc.Annotations["another/annotation"]).To(Equal("another-value"))
		})

		It("should handle PVC with nil annotations map", func() {
			// Create PVC with nil annotations
			pvcWithNilAnnotations := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "pvc-nil-annotations",
					Namespace:   "test-namespace",
					Annotations: nil,
				},
			}

			// Add the PVC to the fake client so it can be updated
			_, err := mockK8sClient.CoreV1().PersistentVolumeClaims(pvcWithNilAnnotations.Namespace).Create(ctx,
				pvcWithNilAnnotations, metav1.CreateOptions{})
			Expect(err).To(BeNil())

			// Call the function
			err = validatePVCTopologyCompatibility(ctx, mockK8sClient, pvcWithNilAnnotations, volumeDatastoreURL,
				mockTopologyMgr, mockVC, datastoreAccessibleTopology, false, "")
			Expect(err).To(BeNil())

			// Verify annotations map was created and topology annotation was added
			Expect(pvcWithNilAnnotations.Annotations).ToNot(BeNil())
			topologyAnnotation, exists := pvcWithNilAnnotations.Annotations["csi.vsphere.volume-accessible-topology"]
			Expect(exists).To(BeTrue())
			Expect(topologyAnnotation).To(Equal(`[{"topology.kubernetes.io/zone":"zone-1"}]`))
		})

		It("should handle complex topology data with multiple zones", func() {
			// Use more complex topology data
			complexTopology := []map[string]string{
				{"topology.kubernetes.io/zone": "zone-a", "topology.kubernetes.io/region": "us-west"},
				{"topology.kubernetes.io/zone": "zone-b", "topology.kubernetes.io/region": "us-west"},
			}

			// Add the PVC to the fake client so it can be updated
			_, err := mockK8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Create(ctx, pvc, metav1.CreateOptions{})
			Expect(err).To(BeNil())

			err = validatePVCTopologyCompatibility(ctx, mockK8sClient, pvc, volumeDatastoreURL, mockTopologyMgr, mockVC,
				complexTopology, false, "")
			Expect(err).To(BeNil())

			// Verify the complex topology was properly serialized
			topologyAnnotation := pvc.Annotations["csi.vsphere.volume-accessible-topology"]
			Expect(topologyAnnotation).ToNot(BeEmpty())

			// Parse the annotation to verify it contains both topology segments
			var parsedTopology []map[string]string
			err = json.Unmarshal([]byte(topologyAnnotation), &parsedTopology)
			Expect(err).To(BeNil())
			Expect(len(parsedTopology)).To(Equal(2))
			Expect(parsedTopology[0]).To(Equal(map[string]string{
				"topology.kubernetes.io/zone":   "zone-a",
				"topology.kubernetes.io/region": "us-west",
			}))
			Expect(parsedTopology[1]).To(Equal(map[string]string{
				"topology.kubernetes.io/zone":   "zone-b",
				"topology.kubernetes.io/region": "us-west",
			}))
		})

	})

	Context("when the in-memory PVC's resourceVersion is stale relative to the server", func() {
		// Reproduces the bug-3740243 precondition: an earlier write in the same reconcile pass
		// (e.g. clearKeepAfterDeleteVmIfNonRemovable) already bumped the PVC's resourceVersion on
		// the server, but the in-memory pvc object here still carries the old one. A full-object
		// Update against that stale resourceVersion would be rejected with a 409 Conflict; this
		// test fails if the code regresses to Update and passes only when a merge patch is used.
		It("should still succeed by patching instead of updating", func() {
			_, err := mockK8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Create(ctx, pvc, metav1.CreateOptions{})
			Expect(err).To(BeNil())

			mockK8sClient.PrependReactor("update", "persistentvolumeclaims",
				func(action k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewConflict(
						corev1.Resource("persistentvolumeclaims"), pvc.Name,
						fmt.Errorf("the object has been modified; please apply your changes to the "+
							"latest version and try again"))
				})

			err = validatePVCTopologyCompatibility(ctx, mockK8sClient, pvc, volumeDatastoreURL, mockTopologyMgr, mockVC,
				datastoreAccessibleTopology, false, "")
			Expect(err).To(BeNil())

			topologyAnnotation, exists := pvc.Annotations["csi.vsphere.volume-accessible-topology"]
			Expect(exists).To(BeTrue())
			Expect(topologyAnnotation).To(Equal(`[{"topology.kubernetes.io/zone":"zone-1"}]`))
		})
	})
})

var _ = Describe("isTopologyCompatible", func() {
	It("should return true when all volume segments exist in PVC segments", func() {
		pvcTopologySegments := []map[string]string{
			{"topology.kubernetes.io/zone": "zone-a"},
			{"topology.kubernetes.io/zone": "zone-b"},
		}
		volumeTopologySegments := []map[string]string{
			{"topology.kubernetes.io/zone": "zone-a"},
		}
		Expect(isTopologyCompatible(pvcTopologySegments, volumeTopologySegments)).To(BeTrue())
	})

	It("should return true when volume has multiple segments all existing in PVC", func() {
		pvcTopologySegments := []map[string]string{
			{"topology.kubernetes.io/zone": "zone-a", "topology.kubernetes.io/region": "us-west"},
			{"topology.kubernetes.io/zone": "zone-b", "topology.kubernetes.io/region": "us-west"},
		}
		volumeTopologySegments := []map[string]string{
			{"topology.kubernetes.io/zone": "zone-a"},
			{"topology.kubernetes.io/zone": "zone-b"},
		}
		Expect(isTopologyCompatible(pvcTopologySegments, volumeTopologySegments)).To(BeTrue())
	})

	It("should return false when volume segment does not exist in any PVC segment", func() {
		pvcTopologySegments := []map[string]string{
			{"topology.kubernetes.io/zone": "zone-a"},
		}
		volumeTopologySegments := []map[string]string{
			{"topology.kubernetes.io/zone": "zone-b"},
		}
		Expect(isTopologyCompatible(pvcTopologySegments, volumeTopologySegments)).To(BeFalse())
	})

	It("should return true when some volume segments exist in PVC segments", func() {
		pvcTopologySegments := []map[string]string{
			{"topology.kubernetes.io/zone": "zone-a"},
		}
		volumeTopologySegments := []map[string]string{
			{"topology.kubernetes.io/zone": "zone-a"},
			{"topology.kubernetes.io/zone": "zone-b"}, // This doesn't exist in PVC
		}
		Expect(isTopologyCompatible(pvcTopologySegments, volumeTopologySegments)).To(BeTrue())
	})

	It("should return true for empty PVC segments with non-empty volume segments", func() {
		pvcTopologySegments := []map[string]string{}
		volumeTopologySegments := []map[string]string{
			{"topology.kubernetes.io/zone": "zone-a"},
		}
		Expect(isTopologyCompatible(pvcTopologySegments, volumeTopologySegments)).To(BeTrue())
	})
})

// validatePVCStorageClass is a helper function to test the storage class validation logic
func validatePVCStorageClass(pvc *corev1.PersistentVolumeClaim, expectedStorageClassName,
	storagePolicyID string) error {
	if pvc == nil {
		return nil // No PVC to validate
	}

	if pvc.Spec.StorageClassName != nil && *pvc.Spec.StorageClassName != expectedStorageClassName {
		return fmt.Errorf("existing PVC %s has storage class %s, but storage policy %s maps to storage class %s",
			pvc.Name, *pvc.Spec.StorageClassName, storagePolicyID, expectedStorageClassName)
	} else if pvc.Spec.StorageClassName == nil {
		return fmt.Errorf("existing PVC %s has no storage class specified, but storage policy %s requires storage class %s",
			pvc.Name, storagePolicyID, expectedStorageClassName)
	}

	return nil
}

var _ = Describe("PVC Storage Class Validation", func() {
	var (
		expectedSCName  string
		storagePolicyID string
		pvcName         string
	)

	BeforeEach(func() {
		expectedSCName = "expected-storage-class"
		storagePolicyID = "test-storage-policy-id"
		pvcName = "test-pvc"
	})

	Context("when PVC exists with matching storage class", func() {
		It("should pass validation without error", func() {
			pvc := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name: pvcName,
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: &expectedSCName,
				},
			}

			err := validatePVCStorageClass(pvc, expectedSCName, storagePolicyID)
			Expect(err).To(BeNil())
		})
	})

	Context("when PVC exists with different storage class", func() {
		It("should return error for storage class mismatch", func() {
			differentSCName := "different-storage-class"
			pvc := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name: pvcName,
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: &differentSCName,
				},
			}

			err := validatePVCStorageClass(pvc, expectedSCName, storagePolicyID)
			Expect(err).ToNot(BeNil())
			Expect(err.Error()).To(ContainSubstring("has storage class different-storage-class"))
			Expect(err.Error()).To(ContainSubstring(
				"but storage policy test-storage-policy-id maps to storage class expected-storage-class"))
		})
	})

	Context("when PVC exists with nil storage class", func() {
		It("should return error for missing storage class", func() {
			pvc := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name: pvcName,
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: nil,
				},
			}

			err := validatePVCStorageClass(pvc, expectedSCName, storagePolicyID)
			Expect(err).ToNot(BeNil())
			Expect(err.Error()).To(ContainSubstring("has no storage class specified"))
			Expect(err.Error()).To(ContainSubstring(
				"but storage policy test-storage-policy-id requires storage class expected-storage-class"))
		})
	})

	Context("when PVC does not exist", func() {
		It("should skip storage class validation and return nil", func() {
			err := validatePVCStorageClass(nil, expectedSCName, storagePolicyID)
			Expect(err).To(BeNil())
		})
	})
})

// mockTopologyService implements commoncotypes.ControllerTopologyService for testing
type mockTopologyService struct {
	shouldFail     bool
	returnTopology []map[string]string
}

func (m *mockTopologyService) GetTopologyInfoFromNodes(ctx context.Context,
	reqParams interface{}) ([]map[string]string, error) {
	if m.shouldFail {
		return nil, fmt.Errorf("mock topology service failure")
	}
	if m.returnTopology != nil {
		return m.returnTopology, nil
	}
	return []map[string]string{
		{"topology.kubernetes.io/zone": "default-zone"},
	}, nil
}

func (m *mockTopologyService) GetSharedDatastoresInTopology(ctx context.Context,
	reqParams interface{}) ([]*cnsvsphere.DatastoreInfo, error) {
	return nil, fmt.Errorf("not implemented")
}

func (m *mockTopologyService) GetAZClustersMap(ctx context.Context) map[string][]string {
	return map[string][]string{
		"zone-a": {"cluster-1"},
		"zone-b": {"cluster-2"},
	}
}

func (m *mockTopologyService) ZonesWithMultipleClustersExist(ctx context.Context) bool {
	return false
}

// GetAccessibleZonesForDatastore returns all zones where the specified datastore is accessible.
func (m *mockTopologyService) GetAccessibleZonesForDatastore(ctx context.Context,
	datastoreURL string, vc *cnsvsphere.VirtualCenter) ([]string, error) {
	return []string{"default-zone"}, nil
}

func TestCnsRegisterVolumeController(t *testing.T) {
	backOffDuration = make(map[types.NamespacedName]time.Duration)

	// Set required FSS to true for unit test
	workloadDomainIsolationEnabled = true
	syncer.IsPodVMOnStretchSupervisorFSSEnabled = true
	isMultipleClustersPerVsphereZoneEnabled = true

	RegisterFailHandler(Fail)
	RunSpecs(t, "CnsRegisterVolumeController Suite")
}

func TestValidateCnsRegisterVolumeSpecWithDiskUrlPath(t *testing.T) {
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: "test-ns",
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:     "pvc-1",
			DiskURLPath: "som-url",
			AccessMode:  corev1.ReadWriteMany,
			VolumeMode:  corev1.PersistentVolumeFilesystem,
		},
	}

	isSharedDiskEnabled = true
	err := validateCnsRegisterVolumeSpec(context.TODO(), instance)
	assert.Error(t, err)
	assert.Equal(t, "DiskURLPath cannot be used with accessMode: ReadWriteMany and volumeMode: Filesystem", err.Error())
}

func TestValidateCnsRegisterVolumeSpecWithVolumeIdAndNoAccessMode(t *testing.T) {
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: "test-ns",
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:    "pvc-1",
			VolumeID:   "123456",
			VolumeMode: corev1.PersistentVolumeFilesystem,
		},
	}

	isSharedDiskEnabled = true
	err := validateCnsRegisterVolumeSpec(context.TODO(), instance)
	assert.Error(t, err)
	assert.Equal(t, "AccessMode cannot be empty when volumeID is specified", err.Error())
}

func TestValidateCnsRegisterVolumeSpecWithVolumeIdAndAccessMode(t *testing.T) {
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: "test-ns",
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:    "pvc-1",
			VolumeID:   "123456",
			AccessMode: corev1.ReadWriteMany,
			VolumeMode: corev1.PersistentVolumeFilesystem,
		},
	}

	isSharedDiskEnabled = true
	commonco.ContainerOrchestratorUtility = &mockCOCommon{}
	err := validateCnsRegisterVolumeSpec(context.TODO(), instance)
	assert.NoError(t, err)
}

// TestValidateCnsRegisterVolumeSpecWithBothVolumeIDAndDiskURLPathCapabilityEnabled verifies that
// both VolumeID and DiskURLPath are accepted when the VSphereDPLPModernApp WCP capability
// is active (VKSRegisterVolume restore path via ss-metadata-manager).
func TestValidateCnsRegisterVolumeSpecWithBothVolumeIDAndDiskURLPathCapabilityEnabled(t *testing.T) {
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: "test-ns",
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:     "pvc-1",
			VolumeID:    "fcd-uuid-123456",
			DiskURLPath: "https://vc-ip/folder/path/disk.vmdk?dcPath=dc&dsName=ds",
			AccessMode:  corev1.ReadWriteOnce,
		},
	}

	origSharedDisk, origCapability := isSharedDiskEnabled, isVSphereDPLPModernAppEnabled
	t.Cleanup(func() {
		isSharedDiskEnabled, isVSphereDPLPModernAppEnabled = origSharedDisk, origCapability
	})
	isSharedDiskEnabled = false
	isVSphereDPLPModernAppEnabled = true
	err := validateCnsRegisterVolumeSpec(context.TODO(), instance)
	assert.NoError(t, err)
}

// TestValidateCnsRegisterVolumeSpecWithBothVolumeIDAndDiskURLPathCapabilityDisabled verifies that
// both VolumeID and DiskURLPath are rejected when the VSphereDPLPModernApp WCP capability
// is absent, preserving the original behaviour on older Supervisors.
func TestValidateCnsRegisterVolumeSpecWithBothVolumeIDAndDiskURLPathCapabilityDisabled(t *testing.T) {
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: "test-ns",
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:     "pvc-1",
			VolumeID:    "fcd-uuid-123456",
			DiskURLPath: "https://vc-ip/folder/path/disk.vmdk?dcPath=dc&dsName=ds",
			AccessMode:  corev1.ReadWriteOnce,
		},
	}

	origSharedDisk, origCapability := isSharedDiskEnabled, isVSphereDPLPModernAppEnabled
	t.Cleanup(func() {
		isSharedDiskEnabled, isVSphereDPLPModernAppEnabled = origSharedDisk, origCapability
	})
	isSharedDiskEnabled = false
	isVSphereDPLPModernAppEnabled = false
	err := validateCnsRegisterVolumeSpec(context.TODO(), instance)
	assert.EqualError(t, err, "VolumeID and DiskURLPath cannot be specified together")
}

// TestConstructCreateSpecForInstanceWithBothVolumeIDAndDiskURLPathCapabilityEnabled verifies that
// when both VolumeID and DiskURLPath are set and the VSphereDPLPModernApp WCP capability
// is active, the UUID goes on CnsVolumeCreateSpec.VolumeId (not BackingObjectDetails.BackingDiskId
// — CNS rejects BackingDiskId combined with BackingDiskUrlPath, see Bugzilla 3766210) and
// BackingObjectDetails carries only BackingDiskUrlPath.
func TestConstructCreateSpecForInstanceWithBothVolumeIDAndDiskURLPathCapabilityEnabled(t *testing.T) {
	volumeID := "fcd-uuid-123456"
	diskURL := "https://vc-ip/folder/path/disk.vmdk?dcPath=dc&dsName=ds"
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: "test-ns",
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:     "pvc-1",
			VolumeID:    volumeID,
			DiskURLPath: diskURL,
			AccessMode:  corev1.ReadWriteOnce,
		},
	}

	cfg := &config.Config{
		VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
			commontypes.NewFQDN("test-host"): {User: "test-user"},
		},
	}
	cfg.Global.ClusterID = "test-cluster"
	r := &ReconcileCnsRegisterVolume{
		recorder:   record.NewFakeRecorder(100),
		configInfo: config.NewConfigurationInfo(cfg),
	}

	origCapability := isVSphereDPLPModernAppEnabled
	t.Cleanup(func() { isVSphereDPLPModernAppEnabled = origCapability })
	isVSphereDPLPModernAppEnabled = true
	spec, err := constructCreateSpecForInstance(context.TODO(), r, instance, commontypes.NewFQDN("test-host"), false)
	assert.NoError(t, err)
	if assert.NotNil(t, spec.VolumeId, "VolumeId should be set") {
		assert.Equal(t, volumeID, spec.VolumeId.Id, "VolumeId.Id should be VolumeID")
	}
	backing, ok := spec.BackingObjectDetails.(*cnstypes.CnsBlockBackingDetails)
	assert.True(t, ok, "BackingObjectDetails should be *CnsBlockBackingDetails")
	assert.Equal(t, "", backing.BackingDiskId, "BackingDiskId must NOT be set alongside BackingDiskUrlPath")
	assert.Equal(t, diskURL, backing.BackingDiskUrlPath, "BackingDiskUrlPath should be DiskURLPath")
}

// TestConstructCreateSpecForInstanceWithBothVolumeIDAndDiskURLPathCapabilityDisabled verifies that
// when both VolumeID and DiskURLPath are set but the VSphereDPLPModernApp WCP capability
// is absent (older vCenter), the spec falls back to VolumeID-only to avoid sending an unsupported
// API call to the vCenter.
func TestConstructCreateSpecForInstanceWithBothVolumeIDAndDiskURLPathCapabilityDisabled(t *testing.T) {
	volumeID := "fcd-uuid-123456"
	diskURL := "https://vc-ip/folder/path/disk.vmdk?dcPath=dc&dsName=ds"
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: "test-ns",
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:     "pvc-1",
			VolumeID:    volumeID,
			DiskURLPath: diskURL,
			AccessMode:  corev1.ReadWriteOnce,
		},
	}

	cfg := &config.Config{
		VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
			commontypes.NewFQDN("test-host"): {User: "test-user"},
		},
	}
	cfg.Global.ClusterID = "test-cluster"
	r := &ReconcileCnsRegisterVolume{
		recorder:   record.NewFakeRecorder(100),
		configInfo: config.NewConfigurationInfo(cfg),
	}

	origCapability := isVSphereDPLPModernAppEnabled
	t.Cleanup(func() { isVSphereDPLPModernAppEnabled = origCapability })
	isVSphereDPLPModernAppEnabled = false
	spec, err := constructCreateSpecForInstance(context.TODO(), r, instance, commontypes.NewFQDN("test-host"), false)
	assert.NoError(t, err)
	assert.Nil(t, spec.VolumeId, "VolumeId should not be set on the legacy VolumeID-only path")
	backing, ok := spec.BackingObjectDetails.(*cnstypes.CnsBlockBackingDetails)
	assert.True(t, ok, "BackingObjectDetails should be *CnsBlockBackingDetails")
	assert.Equal(t, volumeID, backing.BackingDiskId, "BackingDiskId should be VolumeID")
	assert.Empty(t, backing.BackingDiskUrlPath, "BackingDiskUrlPath should be empty — capability not active")
}

// TestConstructCreateSpecForInstanceWithVolumeIDOnly verifies the single-VolumeID path is unchanged.
func TestConstructCreateSpecForInstanceWithVolumeIDOnly(t *testing.T) {
	volumeID := "fcd-uuid-only"
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: "test-ns",
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:    "pvc-1",
			VolumeID:   volumeID,
			AccessMode: corev1.ReadWriteOnce,
		},
	}

	cfg := &config.Config{
		VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
			commontypes.NewFQDN("test-host"): {User: "test-user"},
		},
	}
	cfg.Global.ClusterID = "test-cluster"
	r := &ReconcileCnsRegisterVolume{
		recorder:   record.NewFakeRecorder(100),
		configInfo: config.NewConfigurationInfo(cfg),
	}

	spec, err := constructCreateSpecForInstance(context.TODO(), r, instance, commontypes.NewFQDN("test-host"), false)
	assert.NoError(t, err)
	backing, ok := spec.BackingObjectDetails.(*cnstypes.CnsBlockBackingDetails)
	assert.True(t, ok, "BackingObjectDetails should be *CnsBlockBackingDetails")
	assert.Equal(t, volumeID, backing.BackingDiskId, "BackingDiskId should be VolumeID")
	assert.Empty(t, backing.BackingDiskUrlPath, "BackingDiskUrlPath should be empty")
}

// TestConstructCreateSpecForInstanceWithDiskURLPathOnly verifies the single-DiskURLPath path is unchanged.
func TestConstructCreateSpecForInstanceWithDiskURLPathOnly(t *testing.T) {
	diskURL := "https://vc-ip/folder/path/disk.vmdk?dcPath=dc&dsName=ds"
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: "test-ns",
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:     "pvc-1",
			DiskURLPath: diskURL,
		},
	}

	cfg := &config.Config{
		VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
			commontypes.NewFQDN("test-host"): {User: "test-user"},
		},
	}
	cfg.Global.ClusterID = "test-cluster"
	r := &ReconcileCnsRegisterVolume{
		recorder:   record.NewFakeRecorder(100),
		configInfo: config.NewConfigurationInfo(cfg),
	}

	spec, err := constructCreateSpecForInstance(context.TODO(), r, instance, commontypes.NewFQDN("test-host"), false)
	assert.NoError(t, err)
	backing, ok := spec.BackingObjectDetails.(*cnstypes.CnsBlockBackingDetails)
	assert.True(t, ok, "BackingObjectDetails should be *CnsBlockBackingDetails")
	assert.Empty(t, backing.BackingDiskId, "BackingDiskId should be empty")
	assert.Equal(t, diskURL, backing.BackingDiskUrlPath, "BackingDiskUrlPath should be DiskURLPath")
}

// TestConstructCreateSpecForInstanceWithoutStorageClassName verifies that Profile is left unset
// when Spec.StorageClassName is not specified.
func TestConstructCreateSpecForInstanceWithoutStorageClassName(t *testing.T) {
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: "test-ns",
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:    "pvc-1",
			VolumeID:   "fcd-uuid",
			AccessMode: corev1.ReadWriteOnce,
		},
	}

	cfg := &config.Config{
		VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
			commontypes.NewFQDN("test-host"): {User: "test-user"},
		},
	}
	cfg.Global.ClusterID = "test-cluster"
	r := &ReconcileCnsRegisterVolume{
		recorder:   record.NewFakeRecorder(100),
		configInfo: config.NewConfigurationInfo(cfg),
		k8sclient:  k8sfake.NewClientset(),
	}

	spec, err := constructCreateSpecForInstance(context.TODO(), r, instance, commontypes.NewFQDN("test-host"), false)
	assert.NoError(t, err)
	assert.Nil(t, spec.Profile, "Profile should not be set when StorageClassName is empty")
}

// TestConstructCreateSpecForInstanceWithStorageClassName verifies that Profile is populated with
// the storage policy ID from the referenced StorageClass's storagePolicyID parameter.
func TestConstructCreateSpecForInstanceWithStorageClassName(t *testing.T) {
	scName := "test-sc"
	policyID := "test-policy-id"
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: "test-ns",
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:          "pvc-1",
			VolumeID:         "fcd-uuid",
			AccessMode:       corev1.ReadWriteOnce,
			StorageClassName: scName,
		},
	}
	sc := &storagev1.StorageClass{
		ObjectMeta: metav1.ObjectMeta{Name: scName},
		Parameters: map[string]string{"storagePolicyID": policyID},
	}

	cfg := &config.Config{
		VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
			commontypes.NewFQDN("test-host"): {User: "test-user"},
		},
	}
	cfg.Global.ClusterID = "test-cluster"
	r := &ReconcileCnsRegisterVolume{
		recorder:   record.NewFakeRecorder(100),
		configInfo: config.NewConfigurationInfo(cfg),
		k8sclient:  k8sfake.NewClientset(sc),
	}

	spec, err := constructCreateSpecForInstance(context.TODO(), r, instance, commontypes.NewFQDN("test-host"), false)
	assert.NoError(t, err)
	if assert.Len(t, spec.Profile, 1, "Profile should contain a single entry") {
		profile, ok := spec.Profile[0].(*vim25types.VirtualMachineDefinedProfileSpec)
		assert.True(t, ok, "Profile entry should be *VirtualMachineDefinedProfileSpec")
		assert.Equal(t, policyID, profile.ProfileId, "ProfileId should be the StorageClass's storagePolicyID")
	}
}

// TestConstructCreateSpecForInstanceWithMissingStorageClass verifies that an error is returned when
// the referenced StorageClass does not exist.
func TestConstructCreateSpecForInstanceWithMissingStorageClass(t *testing.T) {
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: "test-ns",
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:          "pvc-1",
			VolumeID:         "fcd-uuid",
			AccessMode:       corev1.ReadWriteOnce,
			StorageClassName: "does-not-exist",
		},
	}

	cfg := &config.Config{
		VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
			commontypes.NewFQDN("test-host"): {User: "test-user"},
		},
	}
	cfg.Global.ClusterID = "test-cluster"
	r := &ReconcileCnsRegisterVolume{
		recorder:   record.NewFakeRecorder(100),
		configInfo: config.NewConfigurationInfo(cfg),
		k8sclient:  k8sfake.NewClientset(),
	}

	spec, err := constructCreateSpecForInstance(context.TODO(), r, instance, commontypes.NewFQDN("test-host"), false)
	assert.Error(t, err)
	assert.Nil(t, spec)
}

// TestConstructCreateSpecForInstanceWithStorageClassMissingPolicyIDParam verifies that an error is
// returned when the referenced StorageClass has no storagePolicyID parameter.
func TestConstructCreateSpecForInstanceWithStorageClassMissingPolicyIDParam(t *testing.T) {
	scName := "test-sc-no-policy"
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: "test-ns",
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:          "pvc-1",
			VolumeID:         "fcd-uuid",
			AccessMode:       corev1.ReadWriteOnce,
			StorageClassName: scName,
		},
	}
	sc := &storagev1.StorageClass{
		ObjectMeta: metav1.ObjectMeta{Name: scName},
	}

	cfg := &config.Config{
		VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
			commontypes.NewFQDN("test-host"): {User: "test-user"},
		},
	}
	cfg.Global.ClusterID = "test-cluster"
	r := &ReconcileCnsRegisterVolume{
		recorder:   record.NewFakeRecorder(100),
		configInfo: config.NewConfigurationInfo(cfg),
		k8sclient:  k8sfake.NewClientset(sc),
	}

	spec, err := constructCreateSpecForInstance(context.TODO(), r, instance, commontypes.NewFQDN("test-host"), false)
	assert.Error(t, err)
	assert.Nil(t, spec)
}

// TestIsStoragePolicyAssignedToNamespaceViaResourceQuota covers the non-stretched-supervisor path,
// where namespace assignment is expressed via a ResourceQuota entry named
// "<storage-class-name>.storageclass.storage.k8s.io/requests.storage".
func TestIsStoragePolicyAssignedToNamespaceViaResourceQuota(t *testing.T) {
	scName := "sc-with-quota"
	namespace := "test-ns"

	quota := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: namespace + "-storagequota", Namespace: namespace},
		Spec: corev1.ResourceQuotaSpec{
			Hard: corev1.ResourceList{
				corev1.ResourceName(scName + scResourceNameSuffix): resource.MustParse("5Gi"),
			},
		},
	}

	t.Run("assigned when a matching ResourceQuota entry exists", func(t *testing.T) {
		k8sclient := k8sfake.NewClientset(quota)
		assigned, err := isStoragePolicyAssignedToNamespace(context.TODO(), k8sclient, nil,
			"policy-1", scName, namespace, false)
		assert.NoError(t, err)
		assert.True(t, assigned)
	})

	t.Run("not assigned when no ResourceQuota matches the storage class", func(t *testing.T) {
		k8sclient := k8sfake.NewClientset(quota)
		assigned, err := isStoragePolicyAssignedToNamespace(context.TODO(), k8sclient, nil,
			"policy-1", "other-sc", namespace, false)
		assert.NoError(t, err)
		assert.False(t, assigned)
	})

	t.Run("not assigned when the storage class name is empty", func(t *testing.T) {
		k8sclient := k8sfake.NewClientset(quota)
		assigned, err := isStoragePolicyAssignedToNamespace(context.TODO(), k8sclient, nil,
			"policy-1", "", namespace, false)
		assert.NoError(t, err)
		assert.False(t, assigned)
	})
}

// TestIsStoragePolicyAssignedToNamespaceViaStoragePolicyQuotaCR covers the Pod VM on stretched
// supervisor path, where namespace assignment is expressed via a StoragePolicyQuota CR whose
// SCLevelQuotaStatuses names the storage class.
func TestIsStoragePolicyAssignedToNamespaceViaStoragePolicyQuotaCR(t *testing.T) {
	namespace := "test-ns"
	scName := "sc-with-spq"
	storagePolicyID := "policy-1"

	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = cnsstoragepolicyquotasv1alpha3.AddToScheme(scheme)

	spq := &cnsstoragepolicyquotasv1alpha3.StoragePolicyQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "spq-1", Namespace: namespace},
		Spec:       cnsstoragepolicyquotasv1alpha3.StoragePolicyQuotaSpec{StoragePolicyId: storagePolicyID},
		Status: cnsstoragepolicyquotasv1alpha3.StoragePolicyQuotaStatus{
			SCLevelQuotaStatuses: []cnsstoragepolicyquotasv1alpha3.SCLevelQuotaStatus{
				{StorageClassName: scName},
			},
		},
	}

	t.Run("assigned when a matching StoragePolicyQuota CR names the storage class", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(spq).Build()
		assigned, err := isStoragePolicyAssignedToNamespace(context.TODO(), nil, fakeClient,
			storagePolicyID, scName, namespace, true)
		assert.NoError(t, err)
		assert.True(t, assigned)
	})

	t.Run("not assigned when the StoragePolicyQuota CR is for a different policy", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(spq).Build()
		assigned, err := isStoragePolicyAssignedToNamespace(context.TODO(), nil, fakeClient,
			"other-policy", scName, namespace, true)
		assert.NoError(t, err)
		assert.False(t, assigned)
	})

	t.Run("not assigned when no StoragePolicyQuota CR exists in the namespace", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).Build()
		assigned, err := isStoragePolicyAssignedToNamespace(context.TODO(), nil, fakeClient,
			storagePolicyID, scName, namespace, true)
		assert.NoError(t, err)
		assert.False(t, assigned)
	})
}

// TestReconcileRejectsUnassignedStorageClassPolicy verifies that when Spec.StorageClassName's storage
// policy is not assigned to the instance's namespace, Reconcile fails fast — before ever contacting
// vCenter or constructing a CNS create spec — rather than discovering the mismatch only after a CNS
// volume has already been created with the unauthorized policy.
func TestReconcileRejectsUnassignedStorageClassPolicy(t *testing.T) {
	backOffDuration = make(map[types.NamespacedName]time.Duration)

	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	scheme.AddKnownTypes(schema.GroupVersion{Group: "cnsoperator.vmware.com", Version: "v1alpha1"},
		&cnsregistervolumev1alpha1.CnsRegisterVolume{}, &cnsregistervolumev1alpha1.CnsRegisterVolumeList{})

	crv := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "test-volume", Namespace: "test-ns"},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:          "test-pvc",
			VolumeID:         "dummy-volume-id",
			AccessMode:       "ReadWriteOnce",
			StorageClassName: "unauthorized-sc",
		},
	}
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(crv).WithStatusSubresource(crv).Build()

	sc := &storagev1.StorageClass{
		ObjectMeta: metav1.ObjectMeta{Name: "unauthorized-sc"},
		Parameters: map[string]string{"storagePolicyID": "policy-x"},
	}
	// No ResourceQuota exists in the namespace granting access to "unauthorized-sc".
	k8sclientFake := k8sfake.NewClientset(sc)

	commonco.ContainerOrchestratorUtility = &mockCOCommon{}

	origStretch := syncer.IsPodVMOnStretchSupervisorFSSEnabled
	syncer.IsPodVMOnStretchSupervisorFSSEnabled = false
	defer func() { syncer.IsPodVMOnStretchSupervisorFSSEnabled = origStretch }()

	r := &ReconcileCnsRegisterVolume{
		recorder:  record.NewFakeRecorder(100),
		client:    fakeClient,
		scheme:    scheme,
		k8sclient: k8sclientFake,
		configInfo: config.NewConfigurationInfo(&config.Config{
			VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
				commontypes.NewFQDN("vc"): {User: "test-user", VCenterPort: "443"}},
		}),
	}

	patches := gomonkey.NewPatches()
	defer patches.Reset()

	vcCalled := false
	patches.ApplyFunc(cnsvsphere.GetVirtualCenterInstanceForVCenterConfig, func(_ context.Context,
		_ *cnsvsphere.VirtualCenterConfig, _ bool) (*cnsvsphere.VirtualCenter, error) {
		vcCalled = true
		return newFakeVCWithClient(), nil
	})

	createSpecCalled := false
	patches.ApplyFunc(constructCreateSpecForInstance, func(_ context.Context, _ *ReconcileCnsRegisterVolume,
		_ *cnsregistervolumev1alpha1.CnsRegisterVolume, _ commontypes.FQDN, _ bool) (*cnstypes.CnsVolumeCreateSpec, error) {
		createSpecCalled = true
		return &cnstypes.CnsVolumeCreateSpec{Name: "fake-volume", VolumeType: "BLOCK"}, nil
	})

	setErrCalled := false
	var capturedMsg string
	patches.ApplyFunc(setInstanceError, func(_ context.Context, _ *ReconcileCnsRegisterVolume,
		_ *cnsregistervolumev1alpha1.CnsRegisterVolume, msg string, _ ...*metav1.Condition) {
		setErrCalled = true
		capturedMsg = msg
	})

	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: "test-volume", Namespace: "test-ns"}}
	result, err := r.Reconcile(context.Background(), req)

	assert.NoError(t, err)
	assert.Equal(t, reconcile.Result{RequeueAfter: time.Second}, result)
	assert.True(t, setErrCalled,
		"setInstanceError should be called when the StorageClass's policy isn't assigned to the namespace")
	assert.Contains(t, capturedMsg, "unauthorized-sc")
	assert.False(t, vcCalled, "Reconcile should reject before ever contacting vCenter")
	assert.False(t, createSpecCalled, "Reconcile should reject before constructing the CNS create spec")
}

// TestReconcileReusesSpecifiedStorageClassNameWithoutLateDiscovery verifies that once Spec.StorageClassName
// has been validated up front (see TestReconcileRejectsUnassignedStorageClassPolicy), Reconcile reuses it
// directly for the resulting PV's storage class rather than re-deriving/re-validating it via
// getK8sStorageClassNameWithImmediateBindingModeForPolicy after the CNS volume is created.
func TestReconcileReusesSpecifiedStorageClassNameWithoutLateDiscovery(t *testing.T) {
	backOffDuration = make(map[types.NamespacedName]time.Duration)

	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	scheme.AddKnownTypes(schema.GroupVersion{Group: "cnsoperator.vmware.com", Version: "v1alpha1"},
		&cnsregistervolumev1alpha1.CnsRegisterVolume{}, &cnsregistervolumev1alpha1.CnsRegisterVolumeList{})

	scName := "authorized-sc"
	crv := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "test-volume", Namespace: "test-ns"},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:          "test-pvc",
			VolumeID:         "dummy-volume-id",
			AccessMode:       "ReadWriteOnce",
			StorageClassName: scName,
		},
	}
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(crv).WithStatusSubresource(crv).Build()

	sc := &storagev1.StorageClass{
		ObjectMeta: metav1.ObjectMeta{Name: scName},
		Parameters: map[string]string{"storagePolicyID": "policy-1"},
	}
	// ResourceQuota grants the namespace access to scName, so the early guard passes.
	quota := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "test-ns-storagequota", Namespace: "test-ns"},
		Spec: corev1.ResourceQuotaSpec{
			Hard: corev1.ResourceList{
				corev1.ResourceName(scName + scResourceNameSuffix): resource.MustParse("5Gi"),
			},
		},
	}
	k8sclientFake := k8sfake.NewClientset(sc, quota)

	commonco.ContainerOrchestratorUtility = &mockCOCommon{}

	origStretch := syncer.IsPodVMOnStretchSupervisorFSSEnabled
	syncer.IsPodVMOnStretchSupervisorFSSEnabled = false
	defer func() { syncer.IsPodVMOnStretchSupervisorFSSEnabled = origStretch }()

	r := &ReconcileCnsRegisterVolume{
		recorder:  record.NewFakeRecorder(100),
		client:    fakeClient,
		scheme:    scheme,
		k8sclient: k8sclientFake,
		configInfo: config.NewConfigurationInfo(&config.Config{
			VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
				commontypes.NewFQDN("vc"): {User: "test-user", VCenterPort: "443"}},
		}),
		volumeManager: &mockVolumeManager{
			createVolumeFunc: func(_ context.Context, _ *cnstypes.CnsVolumeCreateSpec,
				_ interface{}) (*cnsvolume.CnsVolumeInfo, string, error) {
				return &cnsvolume.CnsVolumeInfo{VolumeID: cnstypes.CnsVolumeId{Id: "dummy-volume-id"}}, "", nil
			},
		},
	}

	patches := gomonkey.NewPatches()
	defer patches.Reset()

	patches.ApplyFunc(cnsvsphere.GetVirtualCenterInstanceForVCenterConfig, func(_ context.Context,
		_ *cnsvsphere.VirtualCenterConfig, _ bool) (*cnsvsphere.VirtualCenter, error) {
		return newFakeVCWithClient(), nil
	})
	patches.ApplyFunc(constructCreateSpecForInstance, func(_ context.Context, _ *ReconcileCnsRegisterVolume,
		_ *cnsregistervolumev1alpha1.CnsRegisterVolume, _ commontypes.FQDN, _ bool) (*cnstypes.CnsVolumeCreateSpec, error) {
		return &cnstypes.CnsVolumeCreateSpec{Name: "fake-volume", VolumeType: "BLOCK"}, nil
	})
	patches.ApplyFunc(common.QueryVolumeByID, func(_ context.Context, _ cnsvolume.Manager,
		volumeID string, _ *cnstypes.CnsQuerySelection) (*cnstypes.CnsVolume, error) {
		return &cnstypes.CnsVolume{
			VolumeId:        cnstypes.CnsVolumeId{Id: volumeID},
			DatastoreUrl:    "dummy-ds-url",
			StoragePolicyId: "policy-1",
			BackingObjectDetails: &cnstypes.CnsBlockBackingDetails{
				CnsBackingObjectDetails: cnstypes.CnsBackingObjectDetails{CapacityInMb: 1024},
			},
		}, nil
	})
	patches.ApplyFunc(isDatastoreAccessibleToCluster, func(_ context.Context,
		_ *cnsvsphere.VirtualCenter, _ string, _ string) bool {
		return true
	})

	lateDiscoveryCalled := false
	patches.ApplyFunc(getK8sStorageClassNameWithImmediateBindingModeForPolicy,
		func(_ context.Context, _ kubernetes.Interface, _ ctrlclient.Client,
			_, _ string, _ bool) (string, error) {
			lateDiscoveryCalled = true
			return "should-not-be-used", nil
		})

	// Stop the reconcile right after the StorageClass has been resolved and fetched (line 607),
	// so a successful call here proves storageClassName resolved to scName without error.
	reachedPVCCheck := false
	patches.ApplyFunc(checkExistingPVCDataSourceRef, func(_ context.Context, _ kubernetes.Interface,
		_ string, _ string) (*corev1.PersistentVolumeClaim, error) {
		reachedPVCCheck = true
		return nil, fmt.Errorf("stop reconcile here for the test")
	})

	setErrCalled := false
	var capturedMsg string
	patches.ApplyFunc(setInstanceError, func(_ context.Context, _ *ReconcileCnsRegisterVolume,
		_ *cnsregistervolumev1alpha1.CnsRegisterVolume, msg string, _ ...*metav1.Condition) {
		setErrCalled = true
		capturedMsg = msg
	})

	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: "test-volume", Namespace: "test-ns"}}
	defer wireAsyncCnsTaskSuccess(r)()
	_, err := reconcileUntilSettled(context.Background(), r, req)

	assert.NoError(t, err)
	assert.False(t, lateDiscoveryCalled,
		"the late storage-class discovery must be skipped when StorageClassName was explicitly specified")
	assert.True(t, reachedPVCCheck,
		"reconcile should fetch the specified StorageClass successfully and proceed past it")
	assert.True(t, setErrCalled)
	assert.Contains(t, capturedMsg, "stop reconcile here for the test")
}

func TestIsBlockVolumeRegisterRequestWithSharedBlockVolume(t *testing.T) {
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: "test-ns",
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:    "pvc-1",
			VolumeID:   "123456",
			VolumeMode: corev1.PersistentVolumeBlock,
			AccessMode: corev1.ReadWriteMany,
		},
	}

	isSharedDiskEnabled = true
	isBlockVolume := isBlockVolumeRegisterRequest(t.Context(), instance)
	assert.Equal(t, true, isBlockVolume)
}

func TestIsBlockVolumeRegisterRequestWithFileVolume(t *testing.T) {
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: "test-ns",
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:    "pvc-1",
			VolumeID:   "123456",
			AccessMode: corev1.ReadWriteMany,
			VolumeMode: corev1.PersistentVolumeFilesystem,
		},
	}

	isSharedDiskEnabled = true
	isBlockVolume := isBlockVolumeRegisterRequest(t.Context(), instance)
	assert.Equal(t, false, isBlockVolume)
}

func TestGetPersistentVolumeSpecWhenVolumeModeIsEmpty(t *testing.T) {
	var (
		volumeName = "vol-1"
		volumeID   = "123456"
		capacity   = 256
		accessMode = corev1.ReadWriteMany
		scName     = "testsc"
	)

	isSharedDiskEnabled = true
	commonco.ContainerOrchestratorUtility = &mockCOCommon{}
	capacityQty := resource.MustParse(strconv.FormatInt(int64(capacity), 10) + "Mi")
	pv := getPersistentVolumeSpec(volumeName, volumeID, capacityQty, accessMode, "", scName, nil, "default", "test-cr")
	assert.Equal(t, corev1.PersistentVolumeFilesystem, *pv.Spec.VolumeMode)
}

func TestGetPersistentVolumeSpecWithVolumeMode(t *testing.T) {
	var (
		volumeName = "vol-1"
		volumeID   = "123456"
		capacity   = 256
		accessMode = corev1.ReadWriteMany
		scName     = "testsc"
		volumeMode = corev1.PersistentVolumeBlock
	)

	isSharedDiskEnabled = true
	capacityQty := resource.MustParse(strconv.FormatInt(int64(capacity), 10) + "Mi")
	pv := getPersistentVolumeSpec(volumeName, volumeID, capacityQty, accessMode, volumeMode, scName,
		nil, "default", "test-cr")
	assert.Equal(t, volumeMode, *pv.Spec.VolumeMode)
}

func TestGetPersistentVolumeSpecWhenVolumeModeIsEmptyWithoutSharedDisk(t *testing.T) {
	var (
		volumeName = "vol-1"
		volumeID   = "123456"
		capacity   = 256
		accessMode = corev1.ReadWriteOnce
		scName     = "testsc"
	)

	isSharedDiskEnabled = false
	capacityQty := resource.MustParse(strconv.FormatInt(int64(capacity), 10) + "Mi")
	pv := getPersistentVolumeSpec(volumeName, volumeID, capacityQty, accessMode, "", scName, nil, "default", "test-cr")
	// volumeMode should be set to Filesystem even when isSharedDiskEnabled is false
	assert.NotNil(t, pv.Spec.VolumeMode, "VolumeMode should be set even when isSharedDiskEnabled is false")
	assert.Equal(t, corev1.PersistentVolumeFilesystem, *pv.Spec.VolumeMode)
}

func TestGetPersistentVolumeSpecWithVolumeModeWithoutSharedDisk(t *testing.T) {
	var (
		volumeName = "vol-1"
		volumeID   = "123456"
		capacity   = 256
		accessMode = corev1.ReadWriteOnce
		scName     = "testsc"
		volumeMode = corev1.PersistentVolumeBlock
	)

	isSharedDiskEnabled = false
	capacityQty := resource.MustParse(strconv.FormatInt(int64(capacity), 10) + "Mi")
	pv := getPersistentVolumeSpec(volumeName, volumeID, capacityQty, accessMode, volumeMode, scName,
		nil, "default", "test-cr")
	// volumeMode should be set to Block even when isSharedDiskEnabled is false
	assert.NotNil(t, pv.Spec.VolumeMode, "VolumeMode should be set even when isSharedDiskEnabled is false")
	assert.Equal(t, volumeMode, *pv.Spec.VolumeMode)
}

// TestPVCapacityFromPVCWithDataSourceRef verifies that when a PVC has DataSourceRef
// (apiGroup: vmoperator.vmware.com, kind: VirtualMachine) and storage request 8529897472,
// the PV spec uses the same capacity so PVC and PV can bind.
func TestPVCapacityFromPVCWithDataSourceRef(t *testing.T) {
	ctx := context.Background()
	k8sclient := k8sfake.NewClientset()
	namespace := "test-namespace"
	pvcName := "vm-1234-c17c0bb5"
	const pvcStorageRequestBytes = int64(8529897472)

	apiGroup := "vmoperator.vmware.com"
	storageRequest := resource.NewQuantity(pvcStorageRequestBytes, resource.BinarySI)
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: namespace,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			DataSourceRef: &corev1.TypedObjectReference{
				APIGroup: &apiGroup,
				Kind:     "VirtualMachine",
				Name:     "test-vm",
			},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: *storageRequest,
				},
			},
		},
	}
	_, err := k8sclient.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
	assert.NoError(t, err)

	// Verify checkExistingPVCDataSourceRef returns PVC with correct request
	existingPVC, err := checkExistingPVCDataSourceRef(ctx, k8sclient, pvcName, namespace)
	assert.NoError(t, err)
	assert.NotNil(t, existingPVC)
	assert.NotNil(t, existingPVC.Spec.DataSourceRef)
	assert.Equal(t, "vmoperator.vmware.com", *existingPVC.Spec.DataSourceRef.APIGroup)
	assert.Equal(t, "VirtualMachine", existingPVC.Spec.DataSourceRef.Kind)
	assert.NotNil(t, existingPVC.Spec.Resources.Requests)
	reqStorage, ok := existingPVC.Spec.Resources.Requests[corev1.ResourceStorage]
	assert.True(t, ok)
	assert.Equal(t, pvcStorageRequestBytes, reqStorage.Value())

	// PV spec with capacity from PVC request must have same capacity so they can bind
	pvcCapacity := existingPVC.Spec.Resources.Requests[corev1.ResourceStorage]
	pvName := "static-pv-46849247-6eaa-4eb1-a143-7e9326e31195"
	volumeID := "volume-id-123"
	claimRef := &corev1.ObjectReference{
		Kind:       "PersistentVolumeClaim",
		APIVersion: "v1",
		Namespace:  namespace,
		Name:       pvcName,
	}
	pvSpec := getPersistentVolumeSpec(pvName, volumeID, pvcCapacity,
		corev1.ReadWriteOnce, corev1.PersistentVolumeFilesystem, "test-sc",
		claimRef, namespace, "test-cr")

	assert.NotNil(t, pvSpec.Spec.Capacity)
	pvCapacityQty, ok := pvSpec.Spec.Capacity[corev1.ResourceStorage]
	assert.True(t, ok)
	assert.Equal(t, pvcStorageRequestBytes, pvCapacityQty.Value(),
		"PV capacity must match PVC request (8529897472) so they can bind")
}

func TestVolumeModeInheritanceFromExistingPVCWithDataSourceRef(t *testing.T) {
	ctx := context.Background()
	k8sclient := k8sfake.NewClientset()
	namespace := "test-namespace"
	pvcName := "test-pvc"

	// Create a PVC with DataSourceRef and volumeMode set to Block
	apiGroup := "vmoperator.vmware.com"
	volumeMode := corev1.PersistentVolumeBlock
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: namespace,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			DataSourceRef: &corev1.TypedObjectReference{
				APIGroup: &apiGroup,
				Kind:     "VirtualMachine",
				Name:     "test-vm",
			},
			VolumeMode: &volumeMode,
		},
	}
	_, err := k8sclient.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
	assert.NoError(t, err)

	// Test case 1: CnsRegisterVolume without volumeMode should inherit from PVC
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: namespace,
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:    pvcName,
			VolumeID:   "123456",
			AccessMode: corev1.ReadWriteOnce,
			// VolumeMode is not set
		},
	}

	// Simulate the logic from the Reconcile function
	existingPVC, err := checkExistingPVCDataSourceRef(ctx, k8sclient, instance.Spec.PvcName, instance.Namespace)
	assert.NoError(t, err)
	assert.NotNil(t, existingPVC)

	// Apply the volumeMode validation and inheritance logic
	mismatchDetected := false
	if existingPVC != nil && existingPVC.Spec.DataSourceRef != nil && existingPVC.Spec.VolumeMode != nil {
		if instance.Spec.VolumeMode == "" {
			instance.Spec.VolumeMode = *existingPVC.Spec.VolumeMode
		} else if instance.Spec.VolumeMode != *existingPVC.Spec.VolumeMode {
			mismatchDetected = true
		}
	}

	// Verify that volumeMode was inherited and no mismatch detected
	assert.False(t, mismatchDetected)
	assert.Equal(t, corev1.PersistentVolumeBlock, instance.Spec.VolumeMode)
}

func TestVolumeModeNotInheritedWhenAlreadySet(t *testing.T) {
	ctx := context.Background()
	k8sclient := k8sfake.NewClientset()
	namespace := "test-namespace"
	pvcName := "test-pvc"

	// Create a PVC with DataSourceRef and volumeMode set to Block
	apiGroup := "vmoperator.vmware.com"
	volumeMode := corev1.PersistentVolumeBlock
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: namespace,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			DataSourceRef: &corev1.TypedObjectReference{
				APIGroup: &apiGroup,
				Kind:     "VirtualMachine",
				Name:     "test-vm",
			},
			VolumeMode: &volumeMode,
		},
	}
	_, err := k8sclient.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
	assert.NoError(t, err)

	// Test case 2: CnsRegisterVolume with volumeMode already set should NOT be overridden
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: namespace,
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:    pvcName,
			VolumeID:   "123456",
			AccessMode: corev1.ReadWriteOnce,
			VolumeMode: corev1.PersistentVolumeFilesystem, // Already set to Filesystem
		},
	}

	originalVolumeMode := instance.Spec.VolumeMode

	// Simulate the logic from the Reconcile function
	existingPVC, err := checkExistingPVCDataSourceRef(ctx, k8sclient, instance.Spec.PvcName, instance.Namespace)
	assert.NoError(t, err)
	assert.NotNil(t, existingPVC)

	// Apply the volumeMode validation and inheritance logic
	mismatchDetected := false
	if existingPVC != nil && existingPVC.Spec.DataSourceRef != nil && existingPVC.Spec.VolumeMode != nil {
		if instance.Spec.VolumeMode == "" {
			instance.Spec.VolumeMode = *existingPVC.Spec.VolumeMode
		} else if instance.Spec.VolumeMode != *existingPVC.Spec.VolumeMode {
			mismatchDetected = true
		}
	}

	// Verify that mismatch was detected since PVC has Block but instance has Filesystem
	assert.True(t, mismatchDetected)
	// Verify that volumeMode was NOT changed (still has original Filesystem)
	assert.Equal(t, originalVolumeMode, instance.Spec.VolumeMode)
	assert.Equal(t, corev1.PersistentVolumeFilesystem, instance.Spec.VolumeMode)
}

func TestVolumeModeNotInheritedWhenNoDataSourceRef(t *testing.T) {
	ctx := context.Background()
	k8sclient := k8sfake.NewClientset()
	namespace := "test-namespace"
	pvcName := "test-pvc"

	// Create a PVC without DataSourceRef but with volumeMode set
	volumeMode := corev1.PersistentVolumeBlock
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: namespace,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			DataSourceRef: nil, // No DataSourceRef
			VolumeMode:    &volumeMode,
		},
	}
	_, err := k8sclient.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
	assert.NoError(t, err)

	// Test case 3: CnsRegisterVolume should NOT inherit volumeMode when PVC has no DataSourceRef
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: namespace,
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:    pvcName,
			VolumeID:   "123456",
			AccessMode: corev1.ReadWriteOnce,
			// VolumeMode is not set
		},
	}

	// Simulate the logic from the Reconcile function
	existingPVC, err := checkExistingPVCDataSourceRef(ctx, k8sclient, instance.Spec.PvcName, instance.Namespace)
	assert.NoError(t, err)
	assert.NotNil(t, existingPVC)

	// Apply the volumeMode validation and inheritance logic
	mismatchDetected := false
	if existingPVC != nil && existingPVC.Spec.DataSourceRef != nil && existingPVC.Spec.VolumeMode != nil {
		if instance.Spec.VolumeMode == "" {
			instance.Spec.VolumeMode = *existingPVC.Spec.VolumeMode
		} else if instance.Spec.VolumeMode != *existingPVC.Spec.VolumeMode {
			mismatchDetected = true
		}
	}

	// Verify that no mismatch detected and volumeMode was NOT inherited (should remain empty)
	// because PVC has no DataSourceRef
	assert.False(t, mismatchDetected)
	assert.Equal(t, corev1.PersistentVolumeMode(""), instance.Spec.VolumeMode)
}

func TestVolumeModeNotInheritedWhenPVCVolumeModeIsNil(t *testing.T) {
	ctx := context.Background()
	k8sclient := k8sfake.NewClientset()
	namespace := "test-namespace"
	pvcName := "test-pvc"

	// Create a PVC with DataSourceRef but VolumeMode is nil (not set)
	apiGroup := "vmoperator.vmware.com"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: namespace,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			DataSourceRef: &corev1.TypedObjectReference{
				APIGroup: &apiGroup,
				Kind:     "VirtualMachine",
				Name:     "test-vm",
			},
			VolumeMode: nil, // VolumeMode is nil
		},
	}
	_, err := k8sclient.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
	assert.NoError(t, err)

	// Test case: CnsRegisterVolume should NOT inherit when PVC's volumeMode is nil
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: namespace,
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:    pvcName,
			VolumeID:   "123456",
			AccessMode: corev1.ReadWriteOnce,
			// VolumeMode is not set
		},
	}

	// Simulate the logic from the Reconcile function
	existingPVC, err := checkExistingPVCDataSourceRef(ctx, k8sclient, instance.Spec.PvcName, instance.Namespace)
	assert.NoError(t, err)
	assert.NotNil(t, existingPVC)

	// Apply the volumeMode validation and inheritance logic
	mismatchDetected := false
	if existingPVC != nil && existingPVC.Spec.DataSourceRef != nil && existingPVC.Spec.VolumeMode != nil {
		if instance.Spec.VolumeMode == "" {
			instance.Spec.VolumeMode = *existingPVC.Spec.VolumeMode
		} else if instance.Spec.VolumeMode != *existingPVC.Spec.VolumeMode {
			mismatchDetected = true
		}
	}

	// Verify that no mismatch detected and volumeMode was NOT inherited (should remain empty)
	// because PVC's volumeMode is nil
	assert.False(t, mismatchDetected)
	assert.Equal(t, corev1.PersistentVolumeMode(""), instance.Spec.VolumeMode)
}

func TestVolumeModeMatchesExistingPVC(t *testing.T) {
	ctx := context.Background()
	k8sclient := k8sfake.NewClientset()
	namespace := "test-namespace"
	pvcName := "test-pvc"

	// Create a PVC with DataSourceRef and volumeMode set to Block
	apiGroup := "vmoperator.vmware.com"
	volumeMode := corev1.PersistentVolumeBlock
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: namespace,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			DataSourceRef: &corev1.TypedObjectReference{
				APIGroup: &apiGroup,
				Kind:     "VirtualMachine",
				Name:     "test-vm",
			},
			VolumeMode: &volumeMode,
		},
	}
	_, err := k8sclient.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
	assert.NoError(t, err)

	// Test case: Both have volumeMode set to Block - should succeed
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: namespace,
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:    pvcName,
			VolumeID:   "123456",
			AccessMode: corev1.ReadWriteOnce,
			VolumeMode: corev1.PersistentVolumeBlock, // Matches PVC
		},
	}

	// Simulate the logic from the Reconcile function
	existingPVC, err := checkExistingPVCDataSourceRef(ctx, k8sclient, instance.Spec.PvcName, instance.Namespace)
	assert.NoError(t, err)
	assert.NotNil(t, existingPVC)

	// Apply the volumeMode validation logic
	mismatchDetected := false
	if existingPVC != nil && existingPVC.Spec.DataSourceRef != nil && existingPVC.Spec.VolumeMode != nil {
		if instance.Spec.VolumeMode == "" {
			instance.Spec.VolumeMode = *existingPVC.Spec.VolumeMode
		} else if instance.Spec.VolumeMode != *existingPVC.Spec.VolumeMode {
			mismatchDetected = true
		}
	}

	// Verify that no mismatch was detected
	assert.False(t, mismatchDetected)
	assert.Equal(t, corev1.PersistentVolumeBlock, instance.Spec.VolumeMode)
}

func TestPVRecreationWhenVolumeModeIncorrect(t *testing.T) {
	ctx := context.Background()
	k8sclient := k8sfake.NewClientset()
	namespace := "test-namespace"
	pvcName := "test-pvc"
	pvName := "pvc-12345678-1234-1234-1234-123456789012"
	volumeID := "test-volume-id"
	storageClassName := "test-sc"

	// Enable shared disk feature to ensure volumeMode is set in PV spec
	isSharedDiskEnabled = true
	defer func() {
		isSharedDiskEnabled = false
	}()

	// Create a PVC with DataSourceRef and volumeMode set to Block
	apiGroup := "vmoperator.vmware.com"
	volumeMode := corev1.PersistentVolumeBlock
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: namespace,
			UID:       "12345678-1234-1234-1234-123456789012",
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			DataSourceRef: &corev1.TypedObjectReference{
				APIGroup: &apiGroup,
				Kind:     "VirtualMachine",
				Name:     "test-vm",
			},
			VolumeMode:       &volumeMode,
			StorageClassName: &storageClassName,
		},
	}
	_, err := k8sclient.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
	assert.NoError(t, err)

	// Create CnsRegisterVolume with volumeMode set to Block (inherited or explicitly set)
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: namespace,
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:    pvcName,
			VolumeID:   volumeID,
			AccessMode: corev1.ReadWriteOnce,
			VolumeMode: corev1.PersistentVolumeBlock, // Expect Block
		},
	}

	// Create an existing PV with INCORRECT volumeMode (Filesystem instead of Block)
	incorrectVolumeMode := corev1.PersistentVolumeFilesystem
	existingPV := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: pvName,
		},
		Spec: corev1.PersistentVolumeSpec{
			Capacity: corev1.ResourceList{
				corev1.ResourceStorage: resource.MustParse("1Gi"),
			},
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver:       "csi.vsphere.vmware.com",
					VolumeHandle: volumeID,
				},
			},
			AccessModes: []corev1.PersistentVolumeAccessMode{
				corev1.ReadWriteOnce,
			},
			VolumeMode:       &incorrectVolumeMode, // Wrong: Filesystem instead of Block
			StorageClassName: storageClassName,
			ClaimRef: &corev1.ObjectReference{
				Kind:       "PersistentVolumeClaim",
				APIVersion: "v1",
				Namespace:  namespace,
				Name:       pvcName,
			},
		},
	}
	_, err = k8sclient.CoreV1().PersistentVolumes().Create(ctx, existingPV, metav1.CreateOptions{})
	assert.NoError(t, err)

	// Verify PV exists with incorrect volumeMode
	pvBefore, err := k8sclient.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
	assert.NoError(t, err)
	assert.NotNil(t, pvBefore.Spec.VolumeMode)
	assert.Equal(t, corev1.PersistentVolumeFilesystem, *pvBefore.Spec.VolumeMode)

	// Mock volumeManager for CNS untag operation
	patches := gomonkey.NewPatches()
	defer patches.Reset()

	// Mock DeleteVolumeUtil to simulate CNS untag (deleteDisk=false)
	patches.ApplyFunc(common.DeleteVolumeUtil,
		func(ctx context.Context, volumeManager cnsvolume.Manager, volumeID string, deleteDisk bool) (string, error) {
			// Verify deleteDisk is false (to preserve underlying disk)
			assert.False(t, deleteDisk, "deleteDisk should be false to preserve underlying volume")
			return "", nil
		})

	// Create a minimal reconciler with mocked volumeManager
	reconciler := &ReconcileCnsRegisterVolume{
		recorder:      record.NewFakeRecorder(100),
		configInfo:    testConfigInfo(),
		volumeManager: nil, // Will be mocked
	}

	// Call validateAndFixPVVolumeMode
	accessMode := corev1.ReadWriteOnce
	timeout := time.Second * 10
	pvCapacity := *resource.NewQuantity(int64(1024)*common.MbInBytes, resource.BinarySI)

	pvAfter, err := validateAndFixPVVolumeMode(ctx, k8sclient, reconciler, instance,
		pvBefore, pvName, volumeID, pvCapacity, accessMode, storageClassName, nil, "", timeout, false)

	// Verify the function succeeded
	assert.NoError(t, err)
	assert.NotNil(t, pvAfter)

	// Verify the PV was recreated with correct volumeMode
	assert.NotNil(t, pvAfter.Spec.VolumeMode)
	assert.Equal(t, corev1.PersistentVolumeBlock, *pvAfter.Spec.VolumeMode,
		"PV should have been recreated with Block volumeMode")

	// Verify the old PV with incorrect volumeMode no longer exists in the cluster
	// (by checking that the new PV returned has the correct volumeMode)
	pvFinal, err := k8sclient.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
	assert.NoError(t, err)
	assert.NotNil(t, pvFinal.Spec.VolumeMode)
	assert.Equal(t, corev1.PersistentVolumeBlock, *pvFinal.Spec.VolumeMode)

	// Verify other PV properties are preserved
	assert.Equal(t, volumeID, pvFinal.Spec.CSI.VolumeHandle)
	assert.Equal(t, storageClassName, pvFinal.Spec.StorageClassName)
	assert.Equal(t, corev1.ReadWriteOnce, pvFinal.Spec.AccessModes[0])
}

func TestIsPVClaimedByOtherPVC(t *testing.T) {
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "register-vol", Namespace: "ns-a"},
		Spec:       cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{PvcName: "my-pvc"},
	}
	tests := []struct {
		name     string
		claimRef *corev1.ObjectReference
		expected bool
	}{
		{name: "nil claimRef", claimRef: nil, expected: false},
		{name: "same name and namespace",
			claimRef: &corev1.ObjectReference{Namespace: "ns-a", Name: "my-pvc"}, expected: false},
		{name: "different name",
			claimRef: &corev1.ObjectReference{Namespace: "ns-a", Name: "other-pvc"}, expected: true},
		{name: "same name, different namespace",
			claimRef: &corev1.ObjectReference{Namespace: "ns-b", Name: "my-pvc"}, expected: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pv := &corev1.PersistentVolume{Spec: corev1.PersistentVolumeSpec{ClaimRef: tt.claimRef}}
			assert.Equal(t, tt.expected, isPVClaimedByOtherPVC(pv, instance))
		})
	}
}

func TestPVNotRecreatedWhenClaimedByPVCInOtherNamespace(t *testing.T) {
	ctx := context.Background()
	k8sclient := k8sfake.NewClientset()
	pvcName := "test-pvc"
	pvName := "static-pv-test-volume-id"
	volumeID := "test-volume-id"
	storageClassName := "test-sc"

	isSharedDiskEnabled = true
	defer func() {
		isSharedDiskEnabled = false
	}()

	// CnsRegisterVolume in namespace A expects Block.
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: "ns-a",
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:    pvcName,
			VolumeID:   volumeID,
			AccessMode: corev1.ReadWriteOnce,
			VolumeMode: corev1.PersistentVolumeBlock,
		},
	}

	// Existing PV with Filesystem volumeMode, claimed by a PVC with the same
	// name in namespace B.
	fsVolumeMode := corev1.PersistentVolumeFilesystem
	existingPV := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: pvName,
		},
		Spec: corev1.PersistentVolumeSpec{
			Capacity: corev1.ResourceList{
				corev1.ResourceStorage: resource.MustParse("1Gi"),
			},
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver:       "csi.vsphere.vmware.com",
					VolumeHandle: volumeID,
				},
			},
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			VolumeMode:       &fsVolumeMode,
			StorageClassName: storageClassName,
			ClaimRef: &corev1.ObjectReference{
				Kind:       "PersistentVolumeClaim",
				APIVersion: "v1",
				Namespace:  "ns-b",
				Name:       pvcName,
			},
		},
	}
	pvBefore, err := k8sclient.CoreV1().PersistentVolumes().Create(ctx, existingPV, metav1.CreateOptions{})
	assert.NoError(t, err)

	patches := gomonkey.NewPatches()
	defer patches.Reset()
	untagCalled := false
	patches.ApplyFunc(common.DeleteVolumeUtil,
		func(ctx context.Context, volumeManager cnsvolume.Manager, volumeID string, deleteDisk bool) (string, error) {
			untagCalled = true
			return "", nil
		})
	var instanceErr string
	patches.ApplyFunc(setInstanceError, func(ctx context.Context, r *ReconcileCnsRegisterVolume,
		instance *cnsregistervolumev1alpha1.CnsRegisterVolume, errMsg string, _ ...*metav1.Condition) {
		instanceErr = errMsg
	})

	reconciler := &ReconcileCnsRegisterVolume{recorder: record.NewFakeRecorder(100)}
	pvCapacity := *resource.NewQuantity(int64(1024)*common.MbInBytes, resource.BinarySI)
	pvAfter, err := validateAndFixPVVolumeMode(ctx, k8sclient, reconciler, instance,
		pvBefore, pvName, volumeID, pvCapacity, corev1.ReadWriteOnce, storageClassName, nil, "", time.Second, false)

	assert.Error(t, err)
	assert.Nil(t, pvAfter)
	assert.False(t, untagCalled, "CNS volume must not be untagged")
	assert.Contains(t, instanceErr, "ns-b/"+pvcName)

	// PV must be untouched and still claimed by namespace B.
	pvFinal, err := k8sclient.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
	assert.NoError(t, err)
	assert.Equal(t, corev1.PersistentVolumeFilesystem, *pvFinal.Spec.VolumeMode)
	assert.Equal(t, "ns-b", pvFinal.Spec.ClaimRef.Namespace)
}

func TestPVRecreationWithoutSharedDiskEnabled(t *testing.T) {
	ctx := context.Background()
	k8sclient := k8sfake.NewClientset()
	namespace := "test-namespace"
	pvcName := "test-pvc"
	pvName := "pvc-12345678-1234-1234-1234-123456789012"
	volumeID := "test-volume-id"
	storageClassName := "test-sc"

	// Explicitly disable shared disk feature to test that volumeMode still works
	isSharedDiskEnabled = false

	// Create a PVC with DataSourceRef and volumeMode set to Block
	apiGroup := "vmoperator.vmware.com"
	volumeMode := corev1.PersistentVolumeBlock
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: namespace,
			UID:       "12345678-1234-1234-1234-123456789012",
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			DataSourceRef: &corev1.TypedObjectReference{
				APIGroup: &apiGroup,
				Kind:     "VirtualMachine",
				Name:     "test-vm",
			},
			VolumeMode:       &volumeMode,
			StorageClassName: &storageClassName,
		},
	}
	_, err := k8sclient.CoreV1().PersistentVolumeClaims(namespace).Create(ctx, pvc, metav1.CreateOptions{})
	assert.NoError(t, err)

	// Create CnsRegisterVolume with volumeMode set to Block
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "register-vol",
			Namespace: namespace,
		},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:    pvcName,
			VolumeID:   volumeID,
			AccessMode: corev1.ReadWriteOnce,
			VolumeMode: corev1.PersistentVolumeBlock, // Expect Block
		},
	}

	// Create an existing PV with INCORRECT volumeMode (Filesystem instead of Block)
	incorrectVolumeMode := corev1.PersistentVolumeFilesystem
	existingPV := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: pvName,
		},
		Spec: corev1.PersistentVolumeSpec{
			Capacity: corev1.ResourceList{
				corev1.ResourceStorage: resource.MustParse("1Gi"),
			},
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver:       "csi.vsphere.vmware.com",
					VolumeHandle: volumeID,
				},
			},
			AccessModes: []corev1.PersistentVolumeAccessMode{
				corev1.ReadWriteOnce,
			},
			VolumeMode:       &incorrectVolumeMode, // Wrong: Filesystem instead of Block
			StorageClassName: storageClassName,
			ClaimRef: &corev1.ObjectReference{
				Kind:       "PersistentVolumeClaim",
				APIVersion: "v1",
				Namespace:  namespace,
				Name:       pvcName,
			},
		},
	}
	_, err = k8sclient.CoreV1().PersistentVolumes().Create(ctx, existingPV, metav1.CreateOptions{})
	assert.NoError(t, err)

	// Mock volumeManager for CNS untag operation
	patches := gomonkey.NewPatches()
	defer patches.Reset()

	// Mock DeleteVolumeUtil to simulate CNS untag (deleteDisk=false)
	patches.ApplyFunc(common.DeleteVolumeUtil,
		func(ctx context.Context, volumeManager cnsvolume.Manager, volumeID string, deleteDisk bool) (string, error) {
			assert.False(t, deleteDisk, "deleteDisk should be false to preserve underlying volume")
			return "", nil
		})

	// Create a minimal reconciler with mocked volumeManager
	reconciler := &ReconcileCnsRegisterVolume{
		recorder:      record.NewFakeRecorder(100),
		configInfo:    testConfigInfo(),
		volumeManager: nil, // Will be mocked
	}

	// Call validateAndFixPVVolumeMode
	accessMode := corev1.ReadWriteOnce
	timeout := time.Second * 10
	pvCapacity := *resource.NewQuantity(int64(1024)*common.MbInBytes, resource.BinarySI)

	pvAfter, err := validateAndFixPVVolumeMode(ctx, k8sclient, reconciler, instance,
		existingPV, pvName, volumeID, pvCapacity, accessMode, storageClassName, nil, "", timeout, false)

	// Verify the function succeeded
	assert.NoError(t, err)
	assert.NotNil(t, pvAfter)

	// Verify the PV was recreated with correct volumeMode even without shared disk enabled
	assert.NotNil(t, pvAfter.Spec.VolumeMode)
	assert.Equal(t, corev1.PersistentVolumeBlock, *pvAfter.Spec.VolumeMode,
		"PV should have been recreated with Block volumeMode even when shared disk is disabled")

	// Verify the PV in cluster has correct volumeMode
	pvFinal, err := k8sclient.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
	assert.NoError(t, err)
	assert.NotNil(t, pvFinal.Spec.VolumeMode)
	assert.Equal(t, corev1.PersistentVolumeBlock, *pvFinal.Spec.VolumeMode)
}

var _ = Describe("patchCnsRegisterVolumeStatus Tests", func() {
	var (
		ctx               context.Context
		cnsOperatorClient *fake.ClientBuilder
		oldInstance       *cnsregistervolumev1alpha1.CnsRegisterVolume
		newInstance       *cnsregistervolumev1alpha1.CnsRegisterVolume
	)

	BeforeEach(func() {
		ctx = context.Background()

		// Create base instance
		oldInstance = &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-volume",
				Namespace: "test-ns",
				UID:       "test-uid-123",
			},
			Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
				VolumeID: "test-volume-id",
			},
			Status: cnsregistervolumev1alpha1.CnsRegisterVolumeStatus{
				Registered: false,
				Error:      "",
			},
		}

		// Setup fake client
		scheme := runtime.NewScheme()
		_ = clientgoscheme.AddToScheme(scheme)
		scheme.AddKnownTypes(schema.GroupVersion{
			Group:   "cnsoperator.vmware.com",
			Version: "v1alpha1",
		}, &cnsregistervolumev1alpha1.CnsRegisterVolume{}, &cnsregistervolumev1alpha1.CnsRegisterVolumeList{})

		cnsOperatorClient = fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(oldInstance).
			WithStatusSubresource(oldInstance)
	})

	Context("patchCnsRegisterVolumeStatus function", func() {
		It("should successfully patch status when registered changes", func() {
			client := cnsOperatorClient.Build()

			newInstance = oldInstance.DeepCopy()
			newInstance.Status.Registered = true

			err := patchCnsRegisterVolumeStatus(ctx, client, oldInstance, newInstance)
			Expect(err).To(BeNil())

			// Verify the status was updated
			updated := &cnsregistervolumev1alpha1.CnsRegisterVolume{}
			err = client.Get(ctx, types.NamespacedName{
				Name:      oldInstance.Name,
				Namespace: oldInstance.Namespace,
			}, updated)
			Expect(err).To(BeNil())
			Expect(updated.Status.Registered).To(BeTrue())
		})

		It("should successfully patch status when error message changes", func() {
			client := cnsOperatorClient.Build()

			newInstance = oldInstance.DeepCopy()
			newInstance.Status.Error = "test error message"

			err := patchCnsRegisterVolumeStatus(ctx, client, oldInstance, newInstance)
			Expect(err).To(BeNil())

			// Verify the error was updated
			updated := &cnsregistervolumev1alpha1.CnsRegisterVolume{}
			err = client.Get(ctx, types.NamespacedName{
				Name:      oldInstance.Name,
				Namespace: oldInstance.Namespace,
			}, updated)
			Expect(err).To(BeNil())
			Expect(updated.Status.Error).To(Equal("test error message"))
		})

		It("should successfully patch when both registered and error change", func() {
			client := cnsOperatorClient.Build()

			newInstance = oldInstance.DeepCopy()
			newInstance.Status.Registered = true
			newInstance.Status.Error = "partial success"

			err := patchCnsRegisterVolumeStatus(ctx, client, oldInstance, newInstance)
			Expect(err).To(BeNil())

			// Verify both fields were updated
			updated := &cnsregistervolumev1alpha1.CnsRegisterVolume{}
			err = client.Get(ctx, types.NamespacedName{
				Name:      oldInstance.Name,
				Namespace: oldInstance.Namespace,
			}, updated)
			Expect(err).To(BeNil())
			Expect(updated.Status.Registered).To(BeTrue())
			Expect(updated.Status.Error).To(Equal("partial success"))
		})

		It("should handle empty patch gracefully", func() {
			client := cnsOperatorClient.Build()

			// Both objects are identical
			newInstance = oldInstance.DeepCopy()

			err := patchCnsRegisterVolumeStatus(ctx, client, oldInstance, newInstance)
			Expect(err).To(BeNil())
		})

		It("should handle multiple sequential patches", func() {
			client := cnsOperatorClient.Build()

			// First patch
			newInstance = oldInstance.DeepCopy()
			newInstance.Status.Error = "first error"
			err := patchCnsRegisterVolumeStatus(ctx, client, oldInstance, newInstance)
			Expect(err).To(BeNil())

			// Get updated instance
			updated := &cnsregistervolumev1alpha1.CnsRegisterVolume{}
			err = client.Get(ctx, types.NamespacedName{
				Name:      oldInstance.Name,
				Namespace: oldInstance.Namespace,
			}, updated)
			Expect(err).To(BeNil())

			// Second patch
			newInstance2 := updated.DeepCopy()
			newInstance2.Status.Error = "second error"
			newInstance2.Status.Registered = true
			err = patchCnsRegisterVolumeStatus(ctx, client, updated, newInstance2)
			Expect(err).To(BeNil())

			// Verify final state
			final := &cnsregistervolumev1alpha1.CnsRegisterVolume{}
			err = client.Get(ctx, types.NamespacedName{
				Name:      oldInstance.Name,
				Namespace: oldInstance.Namespace,
			}, final)
			Expect(err).To(BeNil())
			Expect(final.Status.Error).To(Equal("second error"))
			Expect(final.Status.Registered).To(BeTrue())
		})

		It("should not modify metadata when patching status", func() {
			client := cnsOperatorClient.Build()

			// Add some labels to the original
			oldInstance.Labels = map[string]string{"original": "label"}
			err := client.Update(ctx, oldInstance)
			Expect(err).To(BeNil())

			// Patch only status
			newInstance = oldInstance.DeepCopy()
			newInstance.Status.Registered = true
			// Try to change labels in newInstance (should not affect actual object)
			newInstance.Labels = map[string]string{"modified": "label"}

			err = patchCnsRegisterVolumeStatus(ctx, client, oldInstance, newInstance)
			Expect(err).To(BeNil())

			// Verify status changed but labels remain original
			updated := &cnsregistervolumev1alpha1.CnsRegisterVolume{}
			err = client.Get(ctx, types.NamespacedName{
				Name:      oldInstance.Name,
				Namespace: oldInstance.Namespace,
			}, updated)
			Expect(err).To(BeNil())
			Expect(updated.Status.Registered).To(BeTrue())
			// Labels should remain as original since we're patching status only
			Expect(updated.Labels).To(HaveKey("original"))
		})

		It("should handle clearing error message", func() {
			client := cnsOperatorClient.Build()

			// Set initial error
			oldInstance.Status.Error = "initial error"
			err := client.Status().Update(ctx, oldInstance)
			Expect(err).To(BeNil())

			// Clear the error
			newInstance = oldInstance.DeepCopy()
			newInstance.Status.Error = ""
			newInstance.Status.Registered = true

			err = patchCnsRegisterVolumeStatus(ctx, client, oldInstance, newInstance)
			Expect(err).To(BeNil())

			// Verify error was cleared
			updated := &cnsregistervolumev1alpha1.CnsRegisterVolume{}
			err = client.Get(ctx, types.NamespacedName{
				Name:      oldInstance.Name,
				Namespace: oldInstance.Namespace,
			}, updated)
			Expect(err).To(BeNil())
			Expect(updated.Status.Error).To(Equal(""))
			Expect(updated.Status.Registered).To(BeTrue())
		})
	})

	Context("setInstanceError integration", func() {
		var (
			reconciler  *ReconcileCnsRegisterVolume
			broadcaster record.EventBroadcaster
		)

		BeforeEach(func() {
			client := cnsOperatorClient.Build()
			broadcaster = record.NewBroadcaster()
			recorder := broadcaster.NewRecorder(clientgoscheme.Scheme, corev1.EventSource{Component: "test"})

			reconciler = &ReconcileCnsRegisterVolume{
				configInfo: testConfigInfo(),
				client:     client,
				recorder:   recorder,
			}
		})

		It("should update instance error using patchCnsRegisterVolumeStatus", func() {
			errorMsg := "test error from setInstanceError"

			// Call setInstanceError
			setInstanceError(ctx, reconciler, oldInstance, errorMsg)

			// Verify the error was set
			updated := &cnsregistervolumev1alpha1.CnsRegisterVolume{}
			err := reconciler.client.Get(ctx, types.NamespacedName{
				Name:      oldInstance.Name,
				Namespace: oldInstance.Namespace,
			}, updated)
			Expect(err).To(BeNil())
			Expect(updated.Status.Error).To(Equal(errorMsg))
			Expect(updated.Status.Registered).To(BeFalse())
		})
	})

	Context("setInstanceSuccess integration", func() {
		var (
			reconciler  *ReconcileCnsRegisterVolume
			broadcaster record.EventBroadcaster
		)

		BeforeEach(func() {
			client := cnsOperatorClient.Build()
			broadcaster = record.NewBroadcaster()
			recorder := broadcaster.NewRecorder(clientgoscheme.Scheme, corev1.EventSource{Component: "test"})

			reconciler = &ReconcileCnsRegisterVolume{
				configInfo: testConfigInfo(),
				client:     client,
				recorder:   recorder,
			}
		})

		It("should update instance to success using patchCnsRegisterVolumeStatus", func() {
			pvcName := "test-pvc"
			pvcUID := types.UID("test-pvc-uid")
			successMsg := "Volume registered successfully"

			// Call setInstanceSuccess
			err := setInstanceSuccess(ctx, reconciler, oldInstance, pvcName, pvcUID, successMsg)
			Expect(err).To(BeNil())

			// Verify the status was updated
			updated := &cnsregistervolumev1alpha1.CnsRegisterVolume{}
			err = reconciler.client.Get(ctx, types.NamespacedName{
				Name:      oldInstance.Name,
				Namespace: oldInstance.Namespace,
			}, updated)
			Expect(err).To(BeNil())
			Expect(updated.Status.Registered).To(BeTrue())
			Expect(updated.Status.Error).To(Equal(""))
			// Verify owner reference was set
			Expect(updated.OwnerReferences).To(HaveLen(1))
			Expect(updated.OwnerReferences[0].Name).To(Equal(pvcName))
			Expect(updated.OwnerReferences[0].UID).To(Equal(pvcUID))
		})
	})
})

func TestSetBackingDiskAnnotationNoChangeNeeded(t *testing.T) {
	ctx := context.Background()

	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pvc",
			Namespace: "default",
			Annotations: map[string]string{
				common.AnnKeyBackingDiskType: "backing-disk-type-1",
			},
		},
	}

	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			BackingType: "backing-disk-type-1",
		},
	}

	client := k8sfake.NewClientset(pvc)

	out, err := setBackingDiskAnnotation(ctx, client, instance, pvc)

	assert.NoError(t, err)
	assert.Equal(t, "backing-disk-type-1", out.Annotations[common.AnnKeyBackingDiskType])

	// No patch should happen
	actions := client.Actions()
	assert.Len(t, actions, 0)
}

func TestSetBackingDiskAnnotationUpdateRequired(t *testing.T) {
	ctx := context.Background()

	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "test-pvc",
			Namespace:   "default",
			Annotations: map[string]string{common.AnnKeyBackingDiskType: "backing-disk-type-1"},
		},
	}

	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			BackingType: "backing-disk-type-2",
		},
	}

	client := k8sfake.NewClientset(pvc)

	out, err := setBackingDiskAnnotation(ctx, client, instance, pvc)
	assert.NoError(t, err)
	assert.NotNil(t, out)

	actions := client.Actions()
	assert.Len(t, actions, 1)

	patchAction, ok := actions[0].(k8stesting.PatchAction)
	assert.True(t, ok, "expected PatchAction")

	assert.Equal(t, "persistentvolumeclaims", patchAction.GetResource().Resource)
	assert.Equal(t, "test-pvc", patchAction.GetName())

	var patch map[string]map[string]map[string]string
	err = json.Unmarshal(patchAction.GetPatch(), &patch)
	assert.NoError(t, err)

	assert.Equal(t, "backing-disk-type-2", patch["metadata"]["annotations"][common.AnnKeyBackingDiskType])
}

func TestSetBackingDiskAnnotationNoAnnotationsInitially(t *testing.T) {
	ctx := context.Background()

	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pvc",
			Namespace: "default",
		},
	}

	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			BackingType: "backing-disk-type-1",
		},
	}

	client := k8sfake.NewClientset(pvc)

	out, err := setBackingDiskAnnotation(ctx, client, instance, pvc)
	assert.NoError(t, err)
	assert.NotNil(t, out)

	actions := client.Actions()
	assert.Len(t, actions, 1)

	patchAction, ok := actions[0].(k8stesting.PatchAction)
	assert.True(t, ok)

	var patch map[string]map[string]map[string]string
	err = json.Unmarshal(patchAction.GetPatch(), &patch)
	assert.NoError(t, err)

	assert.Equal(t, "backing-disk-type-1", patch["metadata"]["annotations"][common.AnnKeyBackingDiskType])
}

func TestProtectInstance(t *testing.T) {
	ctx := context.Background()

	t.Run("WhenFinalizerAlreadyPresent", func(t *testing.T) {
		// Setup
		instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "test-instance",
				Namespace:  "default",
				Finalizers: []string{cnsoperatortypes.CNSRegisterVolumeFinalizer},
			},
		}

		scheme := runtime.NewScheme()
		_ = clientgoscheme.AddToScheme(scheme)
		scheme.AddKnownTypes(schema.GroupVersion{
			Group:   "cnsoperator.vmware.com",
			Version: "v1alpha1",
		}, &cnsregistervolumev1alpha1.CnsRegisterVolume{})
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(instance).Build()

		// Execute
		err := protectInstance(ctx, c, instance)

		// Assert
		assert.Nil(t, err, "Expected no error")
		assert.Contains(t, instance.Finalizers, cnsoperatortypes.CNSRegisterVolumeFinalizer,
			"Expected finalizer to be present")
	})

	t.Run("WhenSuccessful", func(t *testing.T) {
		// Setup
		instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-instance",
				Namespace: "default",
			},
		}

		scheme := runtime.NewScheme()
		_ = clientgoscheme.AddToScheme(scheme)
		scheme.AddKnownTypes(schema.GroupVersion{
			Group:   "cnsoperator.vmware.com",
			Version: "v1alpha1",
		}, &cnsregistervolumev1alpha1.CnsRegisterVolume{})
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(instance).Build()

		// Execute
		err := protectInstance(ctx, c, instance)

		// Assert
		assert.Nil(t, err, "Expected no error")
		assert.Contains(t, instance.Finalizers, cnsoperatortypes.CNSRegisterVolumeFinalizer,
			"Expected finalizer to be added")
	})
}

func TestRemoveFinalizer(t *testing.T) {
	ctx := context.Background()

	t.Run("WhenFinalizerDoesNotExist", func(t *testing.T) {
		// Setup
		instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-instance",
				Namespace: "default",
			},
		}

		scheme := runtime.NewScheme()
		_ = clientgoscheme.AddToScheme(scheme)
		scheme.AddKnownTypes(schema.GroupVersion{
			Group:   "cnsoperator.vmware.com",
			Version: "v1alpha1",
		}, &cnsregistervolumev1alpha1.CnsRegisterVolume{})
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(instance).Build()

		// Execute
		err := removeFinalizer(ctx, c, instance)

		// Assert
		assert.Nil(t, err, "Expected no error")
		assert.NotContains(t, instance.Finalizers, cnsoperatortypes.CNSRegisterVolumeFinalizer,
			"Expected finalizer to not be present")
	})

	t.Run("WhenSuccessful", func(t *testing.T) {
		// Setup
		instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "test-instance",
				Namespace:  "default",
				Finalizers: []string{cnsoperatortypes.CNSRegisterVolumeFinalizer},
			},
		}

		scheme := runtime.NewScheme()
		_ = clientgoscheme.AddToScheme(scheme)
		scheme.AddKnownTypes(schema.GroupVersion{
			Group:   "cnsoperator.vmware.com",
			Version: "v1alpha1",
		}, &cnsregistervolumev1alpha1.CnsRegisterVolume{})
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(instance).Build()

		// Execute
		err := removeFinalizer(ctx, c, instance)

		// Assert
		assert.Nil(t, err, "Expected no error")
		assert.NotContains(t, instance.Finalizers, cnsoperatortypes.CNSRegisterVolumeFinalizer,
			"Expected finalizer to be removed")
	})
}

func TestReconcileDelete(t *testing.T) {
	ctx := context.Background()

	t.Run("WhenAlreadyRegistered", func(t *testing.T) {
		// Setup
		now := metav1.Now()
		instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "test-instance",
				Namespace:         "default",
				DeletionTimestamp: &now,
				Finalizers:        []string{cnsoperatortypes.CNSRegisterVolumeFinalizer},
			},
			Status: cnsregistervolumev1alpha1.CnsRegisterVolumeStatus{
				Registered: true,
			},
		}

		scheme := runtime.NewScheme()
		_ = clientgoscheme.AddToScheme(scheme)
		scheme.AddKnownTypes(schema.GroupVersion{
			Group:   "cnsoperator.vmware.com",
			Version: "v1alpha1",
		}, &cnsregistervolumev1alpha1.CnsRegisterVolume{})
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(instance).Build()

		// k8sclient not needed for this test since it returns early when already registered
		k8sclient := k8sfake.NewClientset()

		mockVolMgr := &mockVolumeManager{}
		r := &ReconcileCnsRegisterVolume{
			recorder:      record.NewFakeRecorder(100),
			configInfo:    testConfigInfo(),
			client:        c,
			volumeManager: mockVolMgr,
			k8sclient:     k8sclient,
		}

		request := reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      instance.Name,
				Namespace: instance.Namespace,
			},
		}

		// Execute
		result, err := r.reconcileDelete(ctx, instance, request, time.Second)

		// Assert
		assert.Nil(t, err, "Expected no error")
		assert.Equal(t, reconcile.Result{}, result, "Expected empty result")
		assert.NotContains(t, instance.Finalizers, cnsoperatortypes.CNSRegisterVolumeFinalizer,
			"Expected finalizer to be removed")
	})

	t.Run("WhenNotRegisteredAndNoResourcesCreated", func(t *testing.T) {
		// Setup
		now := metav1.Now()
		instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "test-instance",
				Namespace:         "default",
				DeletionTimestamp: &now,
				Finalizers:        []string{cnsoperatortypes.CNSRegisterVolumeFinalizer},
			},
			Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
				VolumeID: "test-volume-id",
				PvcName:  "test-pvc",
			},
			Status: cnsregistervolumev1alpha1.CnsRegisterVolumeStatus{
				Registered: false,
			},
		}

		scheme := runtime.NewScheme()
		_ = clientgoscheme.AddToScheme(scheme)
		scheme.AddKnownTypes(schema.GroupVersion{
			Group:   "cnsoperator.vmware.com",
			Version: "v1alpha1",
		}, &cnsregistervolumev1alpha1.CnsRegisterVolume{})
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(instance).Build()

		// Create fake k8s client
		k8sclient := k8sfake.NewClientset()

		// Mock k8s.NewClient to return our fake client
		patches := gomonkey.ApplyFunc(k8s.NewClient,
			func(ctx context.Context) (kubernetes.Interface, error) {
				return k8sclient, nil
			})
		defer patches.Reset()

		// Mock DeleteVolumeUtil to return success (volume not found is handled as success)
		patches.ApplyFunc(common.DeleteVolumeUtil,
			func(ctx context.Context, volMgr cnsvolume.Manager, volumeID string, deleteDisk bool) (string, error) {
				return "", nil
			})

		mockVolMgr := &mockVolumeManager{}
		r := &ReconcileCnsRegisterVolume{
			recorder:      record.NewFakeRecorder(100),
			configInfo:    testConfigInfo(),
			client:        c,
			volumeManager: mockVolMgr,
			k8sclient:     k8sclient,
		}

		request := reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      instance.Name,
				Namespace: instance.Namespace,
			},
		}

		// Execute
		result, err := r.reconcileDelete(ctx, instance, request, time.Second)

		// Assert
		assert.Nil(t, err, "Expected no error")
		assert.Equal(t, reconcile.Result{}, result, "Expected empty result")
		assert.NotContains(t, instance.Finalizers, cnsoperatortypes.CNSRegisterVolumeFinalizer,
			"Expected finalizer to be removed")
	})

	t.Run("WhenNotRegisteredAndPVExists", func(t *testing.T) {
		// Setup
		now := metav1.Now()
		volumeID := "test-volume-id"
		pvName := staticPvNamePrefix + volumeID

		instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "test-instance",
				Namespace:         "default",
				DeletionTimestamp: &now,
				Finalizers:        []string{cnsoperatortypes.CNSRegisterVolumeFinalizer},
			},
			Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
				VolumeID: volumeID,
				PvcName:  "test-pvc",
			},
			Status: cnsregistervolumev1alpha1.CnsRegisterVolumeStatus{
				Registered: false,
			},
		}

		// Create an unbound PV
		pv := &corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name: pvName,
			},
			Spec: corev1.PersistentVolumeSpec{
				PersistentVolumeSource: corev1.PersistentVolumeSource{
					CSI: &corev1.CSIPersistentVolumeSource{
						VolumeHandle: volumeID,
					},
				},
			},
			Status: corev1.PersistentVolumeStatus{
				Phase: corev1.VolumeAvailable,
			},
		}

		scheme := runtime.NewScheme()
		_ = clientgoscheme.AddToScheme(scheme)
		scheme.AddKnownTypes(schema.GroupVersion{
			Group:   "cnsoperator.vmware.com",
			Version: "v1alpha1",
		}, &cnsregistervolumev1alpha1.CnsRegisterVolume{})
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(instance).Build()

		// Create fake k8s client with PV
		k8sclient := k8sfake.NewClientset(pv)

		// Mock k8s.NewClient to return our fake client
		patches := gomonkey.ApplyFunc(k8s.NewClient,
			func(ctx context.Context) (kubernetes.Interface, error) {
				return k8sclient, nil
			})
		defer patches.Reset()

		// Mock DeleteVolumeUtil
		patches.ApplyFunc(common.DeleteVolumeUtil,
			func(ctx context.Context, volMgr cnsvolume.Manager, volID string, deleteDisk bool) (string, error) {
				assert.Equal(t, volumeID, volID, "Expected correct volume ID")
				assert.False(t, deleteDisk, "Expected deleteDisk to be false")
				return "", nil
			})

		mockVolMgr := &mockVolumeManager{}
		r := &ReconcileCnsRegisterVolume{
			recorder:      record.NewFakeRecorder(100),
			configInfo:    testConfigInfo(),
			client:        c,
			volumeManager: mockVolMgr,
			k8sclient:     k8sclient,
		}

		request := reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      instance.Name,
				Namespace: instance.Namespace,
			},
		}

		// Execute
		result, err := r.reconcileDelete(ctx, instance, request, time.Second)

		// Assert
		assert.Nil(t, err, "Expected no error")
		assert.Equal(t, reconcile.Result{}, result, "Expected empty result")
		assert.NotContains(t, instance.Finalizers, cnsoperatortypes.CNSRegisterVolumeFinalizer,
			"Expected finalizer to be removed")

		// Verify PV was deleted
		_, err = k8sclient.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
		assert.True(t, apierrors.IsNotFound(err), "Expected PV to be deleted (NotFound error)")
	})

	t.Run("WhenPVCIsBound_ShouldSkipAllCleanup", func(t *testing.T) {
		// Setup
		now := metav1.Now()
		instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "test-instance",
				Namespace:         "default",
				DeletionTimestamp: &now,
				Finalizers:        []string{cnsoperatortypes.CNSRegisterVolumeFinalizer},
			},
			Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
				DiskURLPath: "https://test.vmdk",
				PvcName:     "test-pvc",
			},
			Status: cnsregistervolumev1alpha1.CnsRegisterVolumeStatus{
				Registered: false,
			},
		}

		// Create a bound PVC
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-pvc",
				Namespace: "default",
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				VolumeName: "test-pv",
			},
			Status: corev1.PersistentVolumeClaimStatus{
				Phase: corev1.ClaimBound,
			},
		}

		scheme := runtime.NewScheme()
		_ = clientgoscheme.AddToScheme(scheme)
		scheme.AddKnownTypes(schema.GroupVersion{
			Group:   "cnsoperator.vmware.com",
			Version: "v1alpha1",
		}, &cnsregistervolumev1alpha1.CnsRegisterVolume{})
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(instance).Build()

		// Create fake k8s client with PVC
		k8sclient := k8sfake.NewClientset(pvc)

		// Mock k8s.NewClient to return our fake client
		patches := gomonkey.ApplyFunc(k8s.NewClient,
			func(ctx context.Context) (kubernetes.Interface, error) {
				return k8sclient, nil
			})
		defer patches.Reset()

		mockVolMgr := &mockVolumeManager{}
		r := &ReconcileCnsRegisterVolume{
			recorder:      record.NewFakeRecorder(100),
			configInfo:    testConfigInfo(),
			client:        c,
			volumeManager: mockVolMgr,
			k8sclient:     k8sclient,
		}

		request := reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      instance.Name,
				Namespace: instance.Namespace,
			},
		}

		// Execute
		result, err := r.reconcileDelete(ctx, instance, request, time.Second)

		// Assert
		assert.Nil(t, err, "Expected no error")
		assert.Equal(t, reconcile.Result{}, result, "Expected empty result")
		assert.NotContains(t, instance.Finalizers, cnsoperatortypes.CNSRegisterVolumeFinalizer,
			"Expected finalizer to be removed")
	})

	t.Run("WhenPVIsBoundViaSearch_ShouldSkipAllCleanup", func(t *testing.T) {
		// Setup
		now := metav1.Now()
		instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "test-instance",
				Namespace:         "default",
				DeletionTimestamp: &now,
				Finalizers:        []string{cnsoperatortypes.CNSRegisterVolumeFinalizer},
			},
			Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
				DiskURLPath: "https://test.vmdk",
				PvcName:     "test-pvc",
			},
			Status: cnsregistervolumev1alpha1.CnsRegisterVolumeStatus{
				Registered: false,
			},
		}

		// Create a bound PV with ClaimRef and the labels
		pv := &corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name: "test-pv",
				Labels: map[string]string{
					"cns.vmware.com/created-by":                  "cnsregistervolume",
					"cns.vmware.com/cnsregistervolume-namespace": "default",
					"cns.vmware.com/cnsregistervolume-name":      "test-instance",
				},
			},
			Spec: corev1.PersistentVolumeSpec{
				PersistentVolumeSource: corev1.PersistentVolumeSource{
					CSI: &corev1.CSIPersistentVolumeSource{
						Driver:       "csi.vsphere.vmware.com",
						VolumeHandle: "test-volume-id",
					},
				},
				ClaimRef: &corev1.ObjectReference{
					Name:      "test-pvc",
					Namespace: "default",
				},
			},
			Status: corev1.PersistentVolumeStatus{
				Phase: corev1.VolumeBound,
			},
		}

		scheme := runtime.NewScheme()
		_ = clientgoscheme.AddToScheme(scheme)
		scheme.AddKnownTypes(schema.GroupVersion{
			Group:   "cnsoperator.vmware.com",
			Version: "v1alpha1",
		}, &cnsregistervolumev1alpha1.CnsRegisterVolume{})
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(instance).Build()

		// Create fake k8s client with PV
		k8sclient := k8sfake.NewClientset(pv)

		// Mock k8s.NewClient to return our fake client
		patches := gomonkey.ApplyFunc(k8s.NewClient,
			func(ctx context.Context) (kubernetes.Interface, error) {
				return k8sclient, nil
			})
		defer patches.Reset()

		mockVolMgr := &mockVolumeManager{}
		r := &ReconcileCnsRegisterVolume{
			recorder:      record.NewFakeRecorder(100),
			configInfo:    testConfigInfo(),
			client:        c,
			volumeManager: mockVolMgr,
			k8sclient:     k8sclient,
		}

		request := reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      instance.Name,
				Namespace: instance.Namespace,
			},
		}

		// Execute
		result, err := r.reconcileDelete(ctx, instance, request, time.Second)

		// Assert
		assert.Nil(t, err, "Expected no error")
		assert.Equal(t, reconcile.Result{}, result, "Expected empty result")
		assert.NotContains(t, instance.Finalizers, cnsoperatortypes.CNSRegisterVolumeFinalizer,
			"Expected finalizer to be removed")

		// Verify PV was NOT deleted (still bound)
		pvCheck, err := k8sclient.CoreV1().PersistentVolumes().Get(ctx, "test-pv", metav1.GetOptions{})
		assert.NoError(t, err, "Expected PV to still exist")
		assert.NotNil(t, pvCheck)
	})

	t.Run("WhenDiskURLPathSpecified_ShouldDeleteUnboundPV", func(t *testing.T) {
		// Setup
		now := metav1.Now()
		instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "test-instance",
				Namespace:         "default",
				DeletionTimestamp: &now,
				Finalizers:        []string{cnsoperatortypes.CNSRegisterVolumeFinalizer},
			},
			Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
				DiskURLPath: "https://test.vmdk",
				PvcName:     "test-pvc",
			},
			Status: cnsregistervolumev1alpha1.CnsRegisterVolumeStatus{
				Registered: false,
			},
		}

		// Create an unbound PV with ClaimRef and the labels
		pv := &corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name: "test-pv-unbound",
				Labels: map[string]string{
					"cns.vmware.com/created-by":                  "cnsregistervolume",
					"cns.vmware.com/cnsregistervolume-namespace": "default",
					"cns.vmware.com/cnsregistervolume-name":      "test-instance",
				},
			},
			Spec: corev1.PersistentVolumeSpec{
				PersistentVolumeSource: corev1.PersistentVolumeSource{
					CSI: &corev1.CSIPersistentVolumeSource{
						Driver:       "csi.vsphere.vmware.com",
						VolumeHandle: "test-volume-id",
					},
				},
				ClaimRef: &corev1.ObjectReference{
					Name:      "test-pvc",
					Namespace: "default",
				},
			},
			Status: corev1.PersistentVolumeStatus{
				Phase: corev1.VolumeAvailable,
			},
		}

		scheme := runtime.NewScheme()
		_ = clientgoscheme.AddToScheme(scheme)
		scheme.AddKnownTypes(schema.GroupVersion{
			Group:   "cnsoperator.vmware.com",
			Version: "v1alpha1",
		}, &cnsregistervolumev1alpha1.CnsRegisterVolume{})
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(instance).Build()

		// Create fake k8s client with PV
		k8sclient := k8sfake.NewClientset(pv)

		// Mock k8s.NewClient to return our fake client
		patches := gomonkey.ApplyFunc(k8s.NewClient,
			func(ctx context.Context) (kubernetes.Interface, error) {
				return k8sclient, nil
			})
		defer patches.Reset()

		// Track that UnregisterVolume was called (for DiskURLPath case)
		unregisterCalled := false
		mockVolMgr := &mockVolumeManager{
			unregisterVolume: func(ctx context.Context, volumeID string, unregDisk bool) (string, error) {
				assert.Equal(t, "test-volume-id", volumeID, "Expected correct volume ID")
				assert.True(t, unregDisk, "Expected unregDisk to be true for DiskURLPath")
				unregisterCalled = true
				return "", nil
			},
		}

		r := &ReconcileCnsRegisterVolume{
			recorder:      record.NewFakeRecorder(100),
			configInfo:    testConfigInfo(),
			client:        c,
			volumeManager: mockVolMgr,
			k8sclient:     k8sclient,
		}

		request := reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      instance.Name,
				Namespace: instance.Namespace,
			},
		}

		// Execute
		result, err := r.reconcileDelete(ctx, instance, request, time.Second)

		// Assert
		assert.Nil(t, err, "Expected no error")
		assert.Equal(t, reconcile.Result{}, result, "Expected empty result")
		assert.NotContains(t, instance.Finalizers, cnsoperatortypes.CNSRegisterVolumeFinalizer,
			"Expected finalizer to be removed")
		assert.True(t, unregisterCalled, "Expected UnregisterVolume to be called for DiskURLPath")

		// Verify PV was deleted
		_, err = k8sclient.CoreV1().PersistentVolumes().Get(ctx, "test-pv-unbound", metav1.GetOptions{})
		assert.True(t, apierrors.IsNotFound(err), "Expected PV to be deleted (NotFound error)")
	})
}

// clearKeepAfterDeleteVmIfNonRemovable tests
//
// These tests cover the helper that, after FCD registration, clears the
// keepAfterDeleteVm control flag on the FCD via the VSLM endpoint
// (UnprotectVolumeFromVMDeletion) when:
//   - the PVC has a DataSourceRef pointing at vmoperator.vmware.com/VirtualMachine, AND
//   - the matching volume entry on the VM has removable=false.

// vmImportTestSetup constructs a fake controller-runtime client with the
// vm-operator scheme registered, optionally seeded with the supplied VM and PVC, plus
// a mockVolumeManager whose UnprotectVolumeFromVMDeletion hook records calls.
func vmImportTestSetup(t *testing.T, vm *vmoperatortypes.VirtualMachine, pvc *corev1.PersistentVolumeClaim,
	clearErr error) (ctrlclient.Client, *mockVolumeManager, *[]string) {
	t.Helper()
	scheme := runtime.NewScheme()
	assert.NoError(t, clientgoscheme.AddToScheme(scheme))
	assert.NoError(t, vmoperatortypes.AddToScheme(scheme))

	builder := fake.NewClientBuilder().WithScheme(scheme)
	if vm != nil {
		builder = builder.WithObjects(vm)
	}
	if pvc != nil {
		builder = builder.WithObjects(pvc)
	}
	c := builder.Build()

	calls := &[]string{}
	mockVM := &mockVolumeManager{
		unprotectVolumeFromVMDeletionFunc: func(_ context.Context, volumeID string) error {
			*calls = append(*calls, volumeID)
			return clearErr
		},
	}
	return c, mockVM, calls
}

func vmWithVolume(vmName, namespace, claimName string, removable *bool) *vmoperatortypes.VirtualMachine {
	return &vmoperatortypes.VirtualMachine{
		ObjectMeta: metav1.ObjectMeta{Name: vmName, Namespace: namespace},
		Spec: vmoperatortypes.VirtualMachineSpec{
			Volumes: []vmoperatortypes.VirtualMachineVolume{
				{
					Name: claimName,
					VirtualMachineVolumeSource: vmoperatortypes.VirtualMachineVolumeSource{
						PersistentVolumeClaim: &vmoperatortypes.PersistentVolumeClaimVolumeSource{
							PersistentVolumeClaimVolumeSource: corev1.PersistentVolumeClaimVolumeSource{
								ClaimName: claimName,
							},
						},
					},
					Removable: removable,
				},
			},
		},
	}
}

func vmImportPVC(pvcName, namespace, vmName string) *corev1.PersistentVolumeClaim {
	apiGroup := "vmoperator.vmware.com"
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: pvcName, Namespace: namespace},
		Spec: corev1.PersistentVolumeClaimSpec{
			DataSourceRef: &corev1.TypedObjectReference{
				APIGroup: &apiGroup,
				Kind:     "VirtualMachine",
				Name:     vmName,
			},
		},
	}
}

func TestClearKeepAfterDeleteVm_RemovableFalse_ClearCalled(t *testing.T) {
	ctx := context.Background()
	ns := "test-ns"
	pvcName := "test-pvc"
	vmName := "test-vm"
	removable := false
	vm := vmWithVolume(vmName, ns, pvcName, &removable)
	pvc := vmImportPVC(pvcName, ns, vmName)
	c, mockVM, calls := vmImportTestSetup(t, vm, pvc, nil)

	updatedPVC, err := clearKeepAfterDeleteVmIfNonRemovable(ctx, c, mockVM, pvc, ns, "vol-1")
	assert.NoError(t, err)

	assert.Equal(t, []string{"vol-1"}, *calls,
		"UnprotectVolumeFromVMDeletion must be called exactly once for the registered volume")
	assert.NotNil(t, updatedPVC, "returned PVC must not be nil")
	assert.Equal(t, "true", updatedPVC.Annotations[common.AnnVMDeleteProtectionCleared],
		"returned PVC must carry the AnnVMDeleteProtectionCleared annotation")
	assert.NotEqual(t, pvc.ResourceVersion, updatedPVC.ResourceVersion,
		"returned PVC must have a refreshed resourceVersion after the patch")
}

func TestClearKeepAfterDeleteVm_RemovableTrue_NoOp(t *testing.T) {
	ctx := context.Background()
	ns := "test-ns"
	pvcName := "test-pvc"
	vmName := "test-vm"
	removable := true
	vm := vmWithVolume(vmName, ns, pvcName, &removable)
	c, mockVM, calls := vmImportTestSetup(t, vm, nil, nil)

	_, err := clearKeepAfterDeleteVmIfNonRemovable(ctx, c, mockVM,
		vmImportPVC(pvcName, ns, vmName), ns, "vol-1")
	assert.NoError(t, err)

	assert.Empty(t, *calls, "UnprotectVolumeFromVMDeletion must not be called when removable=true")
}

func TestClearKeepAfterDeleteVm_RemovableNil_NoOp(t *testing.T) {
	ctx := context.Background()
	ns := "test-ns"
	pvcName := "test-pvc"
	vmName := "test-vm"
	vm := vmWithVolume(vmName, ns, pvcName, nil)
	c, mockVM, calls := vmImportTestSetup(t, vm, nil, nil)

	_, err := clearKeepAfterDeleteVmIfNonRemovable(ctx, c, mockVM,
		vmImportPVC(pvcName, ns, vmName), ns, "vol-1")
	assert.NoError(t, err)

	assert.Empty(t, *calls, "UnprotectVolumeFromVMDeletion must not be called when removable is nil (default true)")
}

func TestClearKeepAfterDeleteVm_NoDataSourceRef_NoOp(t *testing.T) {
	ctx := context.Background()
	ns := "test-ns"
	pvcName := "test-pvc"
	c, mockVM, calls := vmImportTestSetup(t, nil, nil, nil)

	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: pvcName, Namespace: ns},
		Spec:       corev1.PersistentVolumeClaimSpec{DataSourceRef: nil},
	}

	_, err := clearKeepAfterDeleteVmIfNonRemovable(ctx, c, mockVM, pvc, ns, "vol-1")
	assert.NoError(t, err)

	assert.Empty(t, *calls, "UnprotectVolumeFromVMDeletion must not be called without DataSourceRef")
}

func TestClearKeepAfterDeleteVm_NilPVC_NoOp(t *testing.T) {
	ctx := context.Background()
	c, mockVM, calls := vmImportTestSetup(t, nil, nil, nil)

	_, err := clearKeepAfterDeleteVmIfNonRemovable(ctx, c, mockVM, nil, "test-ns", "vol-1")
	assert.NoError(t, err)

	assert.Empty(t, *calls, "UnprotectVolumeFromVMDeletion must not be called when pvc is nil")
}

func TestClearKeepAfterDeleteVm_NonVMDataSourceRef_NoOp(t *testing.T) {
	ctx := context.Background()
	ns := "test-ns"
	pvcName := "test-pvc"
	c, mockVM, calls := vmImportTestSetup(t, nil, nil, nil)

	otherGroup := "snapshot.storage.k8s.io"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: pvcName, Namespace: ns},
		Spec: corev1.PersistentVolumeClaimSpec{
			DataSourceRef: &corev1.TypedObjectReference{
				APIGroup: &otherGroup,
				Kind:     "VolumeSnapshot",
				Name:     "snap-1",
			},
		},
	}

	_, err := clearKeepAfterDeleteVmIfNonRemovable(ctx, c, mockVM, pvc, ns, "vol-1")
	assert.NoError(t, err)

	assert.Empty(t, *calls, "UnprotectVolumeFromVMDeletion must not be called for non-VirtualMachine DataSourceRef")
}

func TestClearKeepAfterDeleteVm_VMNotFound_ReturnsError(t *testing.T) {
	ctx := context.Background()
	ns := "test-ns"
	pvcName := "test-pvc"
	vmName := "missing-vm"
	c, mockVM, calls := vmImportTestSetup(t, nil, nil, nil)

	_, err := clearKeepAfterDeleteVmIfNonRemovable(ctx, c, mockVM,
		vmImportPVC(pvcName, ns, vmName), ns, "vol-1")
	assert.Error(t, err, "missing VM CR must surface as an error so the reconciler requeues")

	assert.Empty(t, *calls, "UnprotectVolumeFromVMDeletion must not be called when VM lookup fails")
}

func TestClearKeepAfterDeleteVm_ClearAPIError_ReturnsError(t *testing.T) {
	ctx := context.Background()
	ns := "test-ns"
	pvcName := "test-pvc"
	vmName := "test-vm"
	removable := false
	vm := vmWithVolume(vmName, ns, pvcName, &removable)
	c, mockVM, calls := vmImportTestSetup(t, vm, nil, fmt.Errorf("boom"))

	_, err := clearKeepAfterDeleteVmIfNonRemovable(ctx, c, mockVM,
		vmImportPVC(pvcName, ns, vmName), ns, "vol-1")
	assert.Error(t, err, "underlying VSLM error must surface so the reconciler requeues")

	assert.Len(t, *calls, 1, "UnprotectVolumeFromVMDeletion must have been attempted exactly once")
}

func TestClearKeepAfterDeleteVm_PVCClaimNameMismatch_NoOp(t *testing.T) {
	ctx := context.Background()
	ns := "test-ns"
	pvcName := "test-pvc"
	vmName := "test-vm"
	// VM has a non-removable volume but for a different PVC; our PVC is not on the VM
	// (e.g. multi-volume VM). The helper must only react to the matching entry.
	removable := false
	vm := vmWithVolume(vmName, ns, "other-pvc", &removable)
	c, mockVM, calls := vmImportTestSetup(t, vm, nil, nil)

	_, err := clearKeepAfterDeleteVmIfNonRemovable(ctx, c, mockVM,
		vmImportPVC(pvcName, ns, vmName), ns, "vol-1")
	assert.NoError(t, err)

	assert.Empty(t, *calls, "UnprotectVolumeFromVMDeletion must not be called when no VM volume matches the PVC")
}

// TestClearAndTopologyChain_NoConflict runs clearKeepAfterDeleteVmIfNonRemovable followed by
// validatePVCTopologyCompatibility for real (not mocked), mirroring the exact call chain in
// Reconcile (cnsregistervolume_controller.go ~596-641). It reproduces bug-3740243's precondition —
// a PVC with a non-removable VM DataSourceRef and no topology annotation yet — and asserts the
// second call succeeds using the PVC object returned by the first, instead of the stale one.
func TestClearAndTopologyChain_NoConflict(t *testing.T) {
	ctx := context.Background()
	ns := "test-ns"
	pvcName := "test-pvc"
	vmName := "test-vm"
	removable := false
	vm := vmWithVolume(vmName, ns, pvcName, &removable)
	pvc := vmImportPVC(pvcName, ns, vmName)
	c, mockVM, calls := vmImportTestSetup(t, vm, pvc, nil)

	updatedPVC, err := clearKeepAfterDeleteVmIfNonRemovable(ctx, c, mockVM, pvc, ns, "vol-1")
	assert.NoError(t, err)
	assert.Equal(t, []string{"vol-1"}, *calls)
	assert.Equal(t, "true", updatedPVC.Annotations[common.AnnVMDeleteProtectionCleared])

	k8sclientFake := k8sfake.NewClientset(updatedPVC)
	mockTopologyMgr := &mockTopologyService{}
	mockVC := &cnsvsphere.VirtualCenter{}
	datastoreAccessibleTopology := []map[string]string{
		{"topology.kubernetes.io/zone": "zone-1"},
	}

	err = validatePVCTopologyCompatibility(ctx, k8sclientFake, updatedPVC, "dummy-datastore-url",
		mockTopologyMgr, mockVC, datastoreAccessibleTopology, false, "")
	assert.NoError(t, err, `chained call must not surface "PVC topology validation failed"`)
	assert.Equal(t, `[{"topology.kubernetes.io/zone":"zone-1"}]`,
		updatedPVC.Annotations[common.AnnVolumeAccessibleTopology])
}

// TestCleanupCNSVolume_DiskURLPath verifies that cleanupCNSVolume routes to
// UnregisterVolume(unregDisk=true) for DiskURLPath registrations so the FCD is
// demoted back to a plain VMDK.
func TestCleanupCNSVolume_DiskURLPath(t *testing.T) {
	ctx := context.Background()
	var calledVolumeID string
	var calledUnregDisk bool
	mock := &mockVolumeManager{
		unregisterVolume: func(_ context.Context, volumeID string, unregDisk bool) (string, error) {
			calledVolumeID = volumeID
			calledUnregDisk = unregDisk
			return "", nil
		},
	}
	r := &ReconcileCnsRegisterVolume{volumeManager: mock, recorder: record.NewFakeRecorder(100)}
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			DiskURLPath: "https://vc/disk.vmdk",
		},
	}

	skipped, err := r.cleanupCNSVolume(ctx, instance, "vol-disk-url")

	assert.NoError(t, err)
	assert.False(t, skipped)
	assert.Equal(t, "vol-disk-url", calledVolumeID)
	assert.True(t, calledUnregDisk, "DiskURLPath cleanup must call UnregisterVolume with unregDisk=true")
}

// TestCleanupCNSVolume_VolumeID verifies that cleanupCNSVolume routes to
// DeleteVolumeUtil(deleteDisk=false) for VolumeID registrations, preserving the FCD.
func TestCleanupCNSVolume_VolumeID(t *testing.T) {
	ctx := context.Background()
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			VolumeID: "existing-fcd-id",
		},
	}
	mock := &mockVolumeManager{}
	r := &ReconcileCnsRegisterVolume{volumeManager: mock, recorder: record.NewFakeRecorder(100)}

	var deletedVolumeID string
	var deleteDisk bool
	patches := gomonkey.ApplyFunc(common.DeleteVolumeUtil,
		func(_ context.Context, _ cnsvolume.Manager, volumeID string, forceDelete bool) (string, error) {
			deletedVolumeID = volumeID
			deleteDisk = forceDelete
			return "", nil
		},
	)
	defer patches.Reset()

	skipped, err := r.cleanupCNSVolume(ctx, instance, "existing-fcd-id")

	assert.NoError(t, err)
	assert.False(t, skipped)
	assert.Equal(t, "existing-fcd-id", deletedVolumeID)
	assert.False(t, deleteDisk, "VolumeID cleanup must call DeleteVolumeUtil with deleteDisk=false")
}

func TestClearKeepAfterDeleteVm_AnnotationUpdateFailure_ReturnsError(t *testing.T) {
	ctx := context.Background()
	ns := "test-ns"
	pvcName := "test-pvc"
	vmName := "test-vm"
	removable := false
	vm := vmWithVolume(vmName, ns, pvcName, &removable)

	// Create scheme with required types
	scheme := runtime.NewScheme()
	assert.NoError(t, clientgoscheme.AddToScheme(scheme))
	assert.NoError(t, vmoperatortypes.AddToScheme(scheme))

	pvc := vmImportPVC(pvcName, ns, vmName)

	// Create a fake client with an interceptor that fails on PVC Patch
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(vm, pvc).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(
				ctx context.Context,
				client ctrlclient.WithWatch,
				obj ctrlclient.Object,
				patch ctrlclient.Patch,
				opts ...ctrlclient.PatchOption,
			) error {
				if _, ok := obj.(*corev1.PersistentVolumeClaim); ok {
					return fmt.Errorf("simulated update failure")
				}
				return client.Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()

	calls := &[]string{}
	mockVM := &mockVolumeManager{
		unprotectVolumeFromVMDeletionFunc: func(_ context.Context, volumeID string) error {
			*calls = append(*calls, volumeID)
			return nil
		},
	}

	updatedPVC, err := clearKeepAfterDeleteVmIfNonRemovable(ctx, c, mockVM, pvc, ns, "vol-1")

	// The error should be returned so the reconciler can retry
	assert.Error(t, err, "annotation update failure must return an error")
	assert.Contains(t, err.Error(), "simulated update failure")
	assert.Same(t, pvc, updatedPVC, "on failure the original pvc pointer must be returned unchanged")

	// VSLM call should have been made before the annotation update failed
	assert.Equal(t, []string{"vol-1"}, *calls,
		"UnprotectVolumeFromVMDeletion should be called before annotation update")
}

// --- Host-local volume registration tests ---

// TestBuildNodeAffinityFromSegments verifies that PV node affinity is built with both the
// zone and hostname keys as required node-selector terms, and that an empty input yields nil.
func TestBuildNodeAffinityFromSegments(t *testing.T) {
	// Empty input -> nil affinity.
	assert.Nil(t, buildNodeAffinityFromSegments(nil))
	assert.Nil(t, buildNodeAffinityFromSegments([]map[string]string{}))

	segments := []map[string]string{
		{
			corev1.LabelTopologyZone: "zone-a",
			corev1.LabelHostname:     "esx-node-1",
		},
	}
	affinity := buildNodeAffinityFromSegments(segments)
	assert.NotNil(t, affinity)
	assert.NotNil(t, affinity.Required)
	assert.Len(t, affinity.Required.NodeSelectorTerms, 1)

	// Collect the match expressions into a key->value map for order-independent assertions.
	got := map[string]string{}
	for _, expr := range affinity.Required.NodeSelectorTerms[0].MatchExpressions {
		assert.Equal(t, corev1.NodeSelectorOpIn, expr.Operator)
		assert.Len(t, expr.Values, 1)
		got[expr.Key] = expr.Values[0]
	}
	assert.Equal(t, "zone-a", got[corev1.LabelTopologyZone])
	assert.Equal(t, "esx-node-1", got[corev1.LabelHostname])
}

// newFakeVCWithClient returns a VirtualCenter with a non-nil client so that object.NewHostSystem
// can be constructed in tests (the host method itself is patched, so no network call is made).
func newFakeVCWithClient() *cnsvsphere.VirtualCenter {
	return &cnsvsphere.VirtualCenter{
		Config: &cnsvsphere.VirtualCenterConfig{Host: commontypes.NewFQDN("dummy-vcenter")},
		Client: &govmomi.Client{Client: &vim25.Client{}},
	}
}

func TestBuildClusterToZoneMap(t *testing.T) {
	azClustersMap := map[string][]string{
		"zone-a": {"cluster-a1", "cluster-a2"},
		"zone-b": {"cluster-b1"},
	}
	got := buildClusterToZoneMap(azClustersMap)
	assert.Equal(t, "zone-a", got["cluster-a1"])
	assert.Equal(t, "zone-a", got["cluster-a2"])
	assert.Equal(t, "zone-b", got["cluster-b1"])
	assert.Len(t, got, 3)

	assert.Empty(t, buildClusterToZoneMap(nil))
}

// newHostLocalDatastoreInfo builds a DatastoreInfo backed by a real object.Datastore so that
// getHostLocalAccessibleTopology's property-collector calls can be gomonkey-patched.
func newHostLocalDatastoreInfo(vc *cnsvsphere.VirtualCenter, url string) *cnsvsphere.DatastoreInfo {
	dsRef := vim25types.ManagedObjectReference{Type: "Datastore", Value: "ds-1"}
	return &cnsvsphere.DatastoreInfo{
		Datastore: &cnsvsphere.Datastore{Datastore: object.NewDatastore(vc.Client.Client, dsRef)},
		Info:      &vim25types.DatastoreInfo{Url: url},
	}
}

// patchDatastoreAndHostProperties patches object.Common.Properties (promoted onto both Datastore
// and HostSystem) to return the given Datastore.host mounts and host.parent cluster.
func patchDatastoreAndHostProperties(patches *gomonkey.Patches, hostMounts []string, clusterMoID string) {
	patches.ApplyMethod(reflect.TypeOf(object.Common{}), "Properties",
		func(_ object.Common, _ context.Context, _ vim25types.ManagedObjectReference,
			ps []string, dst any) error {
			for _, p := range ps {
				switch p {
				case "host":
					d := dst.(*mo.Datastore)
					for _, hostMoID := range hostMounts {
						d.Host = append(d.Host, vim25types.DatastoreHostMount{
							Key: vim25types.ManagedObjectReference{Type: "HostSystem", Value: hostMoID},
						})
					}
				case "parent":
					h := dst.(*mo.HostSystem)
					if clusterMoID != "" {
						h.Parent = &vim25types.ManagedObjectReference{
							Type: "ClusterComputeResource", Value: clusterMoID,
						}
					}
				}
			}
			return nil
		})
}

// TestGetHostLocalAccessibleTopology verifies the derivation: host from the datastore's only host
// mount and zone from the host's cluster; without PodVM v2 the hostname comes from the
// node-name<->host-MoID map, and with PodVM v2 only the zone and the host MoID are returned.
func TestGetHostLocalAccessibleTopology(t *testing.T) {
	ctx := context.Background()
	commonco.ContainerOrchestratorUtility = &mockCOCommon{}
	vc := newFakeVCWithClient()
	clusterToZone := map[string]string{"cluster-a": "zone-a"}

	t.Run("resolves zone+hostname from datastore host[0] and cluster", func(t *testing.T) {
		nodeNameToHostMoIDMapOverride = map[string]string{"esx-node-2": "host-22"}
		defer func() { nodeNameToHostMoIDMapOverride = nil }()

		patches := gomonkey.NewPatches()
		defer patches.Reset()
		patchDatastoreAndHostProperties(patches, []string{"host-22"}, "cluster-a")

		topology, hostMoID, err := getHostLocalAccessibleTopology(ctx, vc,
			newHostLocalDatastoreInfo(vc, "hl-ds-url"), clusterToZone)
		assert.NoError(t, err)
		assert.Equal(t, []map[string]string{{
			corev1.LabelTopologyZone: "zone-a", corev1.LabelHostname: "esx-node-2",
		}}, topology)
		assert.Empty(t, hostMoID, "the host MoID is only returned with PodVM v2")
	})

	t.Run("with PodVM v2 resolves zone and host MoID without a Supervisor Node for the host", func(t *testing.T) {
		podVMV2EnabledOverride = true
		defer func() { podVMV2EnabledOverride = false }()
		// No Node maps to host-22: the host may belong to a VirtualNode, or to no Node yet.
		nodeNameToHostMoIDMapOverride = map[string]string{"esx-node-1": "host-11"}
		defer func() { nodeNameToHostMoIDMapOverride = nil }()

		patches := gomonkey.NewPatches()
		defer patches.Reset()
		patchDatastoreAndHostProperties(patches, []string{"host-22"}, "cluster-a")

		topology, hostMoID, err := getHostLocalAccessibleTopology(ctx, vc,
			newHostLocalDatastoreInfo(vc, "hl-ds-url"), clusterToZone)
		assert.NoError(t, err)
		assert.Equal(t, []map[string]string{{corev1.LabelTopologyZone: "zone-a"}}, topology,
			"the topology must hold only the zone, never the hostname")
		assert.Equal(t, "host-22", hostMoID)
	})

	t.Run("errors when datastore has no host mounts", func(t *testing.T) {
		for _, podVMV2 := range []bool{false, true} {
			podVMV2EnabledOverride = podVMV2
			patches := gomonkey.NewPatches()
			patchDatastoreAndHostProperties(patches, nil, "cluster-a")

			_, _, err := getHostLocalAccessibleTopology(ctx, vc, newHostLocalDatastoreInfo(vc, "hl-ds-url"),
				clusterToZone)
			assert.ErrorContains(t, err, "has no host mounts", "podVMV2=%v", podVMV2)
			patches.Reset()
		}
		podVMV2EnabledOverride = false
	})

	t.Run("with PodVM v2 errors when datastore is mounted by more than one host", func(t *testing.T) {
		podVMV2EnabledOverride = true
		defer func() { podVMV2EnabledOverride = false }()

		patches := gomonkey.NewPatches()
		defer patches.Reset()
		patchDatastoreAndHostProperties(patches, []string{"host-22", "host-23"}, "cluster-a")

		_, _, err := getHostLocalAccessibleTopology(ctx, vc, newHostLocalDatastoreInfo(vc, "hl-ds-url"), clusterToZone)
		assert.ErrorContains(t, err, "exactly one ESX host")
	})

	t.Run("without PodVM v2 resolves host[0] when datastore is mounted by more than one host", func(t *testing.T) {
		nodeNameToHostMoIDMapOverride = map[string]string{"esx-node-2": "host-22", "esx-node-3": "host-23"}
		defer func() { nodeNameToHostMoIDMapOverride = nil }()

		patches := gomonkey.NewPatches()
		defer patches.Reset()
		patchDatastoreAndHostProperties(patches, []string{"host-22", "host-23"}, "cluster-a")

		topology, hostMoID, err := getHostLocalAccessibleTopology(ctx, vc,
			newHostLocalDatastoreInfo(vc, "hl-ds-url"), clusterToZone)
		assert.NoError(t, err)
		assert.Equal(t, []map[string]string{{
			corev1.LabelTopologyZone: "zone-a", corev1.LabelHostname: "esx-node-2",
		}}, topology, "without PodVM v2 the first host mount is used, as before")
		assert.Empty(t, hostMoID)
	})

	t.Run("errors when host has no matching node", func(t *testing.T) {
		nodeNameToHostMoIDMapOverride = map[string]string{"esx-node-1": "host-11"}
		defer func() { nodeNameToHostMoIDMapOverride = nil }()

		patches := gomonkey.NewPatches()
		defer patches.Reset()
		patchDatastoreAndHostProperties(patches, []string{"host-22"}, "cluster-a")

		_, _, err := getHostLocalAccessibleTopology(ctx, vc, newHostLocalDatastoreInfo(vc, "hl-ds-url"), clusterToZone)
		assert.Error(t, err)
	})

	t.Run("errors when host cluster has no zone mapping", func(t *testing.T) {
		nodeNameToHostMoIDMapOverride = map[string]string{"esx-node-2": "host-22"}
		defer func() { nodeNameToHostMoIDMapOverride = nil }()

		patches := gomonkey.NewPatches()
		defer patches.Reset()
		patchDatastoreAndHostProperties(patches, []string{"host-22"}, "cluster-a")

		// clusterToZone does not contain cluster-a -> registration must fail.
		_, _, err := getHostLocalAccessibleTopology(ctx, vc, newHostLocalDatastoreInfo(vc, "hl-ds-url"),
			map[string]string{"cluster-x": "zone-x"})
		assert.Error(t, err)
	})
}

// TestSetHostLocalPVMetadata verifies that a host-local PV spec gets the scheduler's host pin
// annotation and the CSI volume attribute, without losing existing annotations or attributes.
func TestSetHostLocalPVMetadata(t *testing.T) {
	pv := getPersistentVolumeSpec("pv-1", "vol-1", resource.MustParse("1Gi"), corev1.ReadWriteOnce,
		corev1.PersistentVolumeFilesystem, "sc-1", nil, "ns", "cr")
	pv.Spec.CSI.VolumeAttributes = map[string]string{"existing": "attr"}

	setHostLocalPVMetadata(pv, "host-22")

	assert.Equal(t, "host-22", pv.Annotations[common.AnnPodVMHostPinned])
	assert.Equal(t, cnsoperatortypes.VSphereCSIDriverName, pv.Annotations["pv.kubernetes.io/provisioned-by"])
	assert.Equal(t, "host-22", pv.Spec.CSI.VolumeAttributes[common.AnnESXiHostMoID])
	assert.Equal(t, "attr", pv.Spec.CSI.VolumeAttributes["existing"])
}

// TestEnsureHostLocalPinOnPV verifies that a missing pin on an existing PV is added with a patch, a
// matching pin is left alone, and a pin naming a different host is rejected rather than moved.
func TestEnsureHostLocalPinOnPV(t *testing.T) {
	ctx := context.Background()
	newPV := func(annotations map[string]string) *corev1.PersistentVolume {
		return &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv-1", Annotations: annotations}}
	}

	t.Run("adds a missing pin", func(t *testing.T) {
		pv := newPV(map[string]string{"keep": "me"})
		client := k8sfake.NewClientset(pv)

		got, err := ensureHostLocalPinOnPV(ctx, client, pv, "host-22")
		assert.NoError(t, err)
		assert.Equal(t, "host-22", got.Annotations[common.AnnPodVMHostPinned])
		stored, err := client.CoreV1().PersistentVolumes().Get(ctx, "pv-1", metav1.GetOptions{})
		assert.NoError(t, err)
		assert.Equal(t, "host-22", stored.Annotations[common.AnnPodVMHostPinned])
		assert.Equal(t, "me", stored.Annotations["keep"])
	})

	t.Run("leaves a matching pin untouched", func(t *testing.T) {
		pv := newPV(map[string]string{common.AnnPodVMHostPinned: "host-22"})
		client := k8sfake.NewClientset(pv)

		_, err := ensureHostLocalPinOnPV(ctx, client, pv, "host-22")
		assert.NoError(t, err)
		for _, action := range client.Actions() {
			assert.NotEqual(t, "patch", action.GetVerb(), "a matching pin must not be rewritten")
		}
	})

	t.Run("rejects a pin naming a different host", func(t *testing.T) {
		pv := newPV(map[string]string{common.AnnPodVMHostPinned: "host-99"})
		client := k8sfake.NewClientset(pv)

		_, err := ensureHostLocalPinOnPV(ctx, client, pv, "host-22")
		assert.Error(t, err)
		stored, getErr := client.CoreV1().PersistentVolumes().Get(ctx, "pv-1", metav1.GetOptions{})
		assert.NoError(t, getErr)
		assert.Equal(t, "host-99", stored.Annotations[common.AnnPodVMHostPinned])
	})
}

// TestValidatePVCTopologyCompatibilityHostLocalMirror verifies how a reused PVC gets the host
// mirror annotation of a host-local volume.
func TestValidatePVCTopologyCompatibilityHostLocalMirror(t *testing.T) {
	ctx := context.Background()
	zoneOnly := []map[string]string{{corev1.LabelTopologyZone: "zone-a"}}
	newPVC := func(annotations map[string]string) *corev1.PersistentVolumeClaim {
		return &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-1", Namespace: "ns", Annotations: annotations},
		}
	}
	patchCount := func(client *k8sfake.Clientset) int {
		n := 0
		for _, action := range client.Actions() {
			if action.GetVerb() == "patch" {
				n++
			}
		}
		return n
	}

	t.Run("writes topology and host mirror in one patch when both are missing", func(t *testing.T) {
		pvc := newPVC(nil)
		client := k8sfake.NewClientset(pvc)

		err := validatePVCTopologyCompatibility(ctx, client, pvc, "ds-url", nil, nil, zoneOnly, true, "host-22")
		assert.NoError(t, err)
		assert.Equal(t, 1, patchCount(client))
		stored, err := client.CoreV1().PersistentVolumeClaims("ns").Get(ctx, "pvc-1", metav1.GetOptions{})
		assert.NoError(t, err)
		assert.Equal(t, `[{"topology.kubernetes.io/zone":"zone-a"}]`, stored.Annotations[common.AnnVolumeAccessibleTopology])
		assert.Equal(t, "host-22", stored.Annotations[common.AnnESXiHostMoID])
	})

	t.Run("adds only the host mirror when a compatible topology is present", func(t *testing.T) {
		topology := `[{"topology.kubernetes.io/zone":"zone-a"}]`
		pvc := newPVC(map[string]string{common.AnnVolumeAccessibleTopology: topology})
		client := k8sfake.NewClientset(pvc)

		err := validatePVCTopologyCompatibility(ctx, client, pvc, "ds-url", nil, nil, zoneOnly, true, "host-22")
		assert.NoError(t, err)
		assert.Equal(t, 1, patchCount(client))
		stored, err := client.CoreV1().PersistentVolumeClaims("ns").Get(ctx, "pvc-1", metav1.GetOptions{})
		assert.NoError(t, err)
		assert.Equal(t, topology, stored.Annotations[common.AnnVolumeAccessibleTopology])
		assert.Equal(t, "host-22", stored.Annotations[common.AnnESXiHostMoID])
	})

	t.Run("does not patch when topology and mirror are already set", func(t *testing.T) {
		pvc := newPVC(map[string]string{
			common.AnnVolumeAccessibleTopology: `[{"topology.kubernetes.io/zone":"zone-a"}]`,
			common.AnnESXiHostMoID:             "host-22",
		})
		client := k8sfake.NewClientset(pvc)

		err := validatePVCTopologyCompatibility(ctx, client, pvc, "ds-url", nil, nil, zoneOnly, true, "host-22")
		assert.NoError(t, err)
		assert.Equal(t, 0, patchCount(client))
	})

	t.Run("accepts a PVC with the earlier zone and hostname topology", func(t *testing.T) {
		pvc := newPVC(map[string]string{
			common.AnnVolumeAccessibleTopology: `[{"topology.kubernetes.io/zone":"zone-a",` +
				`"kubernetes.io/hostname":"esx-node-2"}]`,
		})
		client := k8sfake.NewClientset(pvc)

		err := validatePVCTopologyCompatibility(ctx, client, pvc, "ds-url", nil, nil, zoneOnly, true, "host-22")
		assert.NoError(t, err)
	})

	t.Run("rejects a PVC that records a different host", func(t *testing.T) {
		pvc := newPVC(map[string]string{common.AnnESXiHostMoID: "host-99"})
		client := k8sfake.NewClientset(pvc)

		err := validatePVCTopologyCompatibility(ctx, client, pvc, "ds-url", nil, nil, zoneOnly, true, "host-22")
		assert.Error(t, err)
		assert.Equal(t, 0, patchCount(client))
	})

	t.Run("rejects a PVC in a different zone without adding the mirror", func(t *testing.T) {
		pvc := newPVC(map[string]string{
			common.AnnVolumeAccessibleTopology: `[{"topology.kubernetes.io/zone":"zone-b"}]`,
		})
		client := k8sfake.NewClientset(pvc)

		err := validatePVCTopologyCompatibility(ctx, client, pvc, "ds-url", nil, nil, zoneOnly, true, "host-22")
		assert.Error(t, err)
		assert.Equal(t, 0, patchCount(client))
	})
}

// TestCheckDatastorePolicyCompatibility verifies the PBM compatibility gate (requirement 1).
func TestCheckDatastorePolicyCompatibility(t *testing.T) {
	ctx := context.Background()
	vc := newFakeVCWithClient()
	dsInfo := newHostLocalDatastoreInfo(vc, "hl-ds-url") // MoRef value == "ds-1"

	t.Run("compatible when datastore MoRef is in the compatible set", func(t *testing.T) {
		patches := gomonkey.NewPatches()
		defer patches.Reset()
		patches.ApplyMethod(reflect.TypeOf(&cnsvsphere.VirtualCenter{}), "PbmCheckCompatibility",
			func(_ *cnsvsphere.VirtualCenter, _ context.Context, _ []vim25types.ManagedObjectReference,
				_ string) (pbm.PlacementCompatibilityResult, error) {
				return pbm.PlacementCompatibilityResult{
					{Hub: pbmtypes.PbmPlacementHub{HubType: "Datastore", HubId: "ds-1"}},
				}, nil
			})
		compatible, err := checkDatastorePolicyCompatibility(ctx, vc, dsInfo, "policy-1")
		assert.NoError(t, err)
		assert.True(t, compatible)
	})

	t.Run("incompatible when datastore MoRef is absent or has errors", func(t *testing.T) {
		patches := gomonkey.NewPatches()
		defer patches.Reset()
		patches.ApplyMethod(reflect.TypeOf(&cnsvsphere.VirtualCenter{}), "PbmCheckCompatibility",
			func(_ *cnsvsphere.VirtualCenter, _ context.Context, _ []vim25types.ManagedObjectReference,
				_ string) (pbm.PlacementCompatibilityResult, error) {
				// A different datastore is compatible; ds-1 carries an error so it is excluded.
				return pbm.PlacementCompatibilityResult{
					{Hub: pbmtypes.PbmPlacementHub{HubType: "Datastore", HubId: "ds-other"}},
					{
						Hub:   pbmtypes.PbmPlacementHub{HubType: "Datastore", HubId: "ds-1"},
						Error: []vim25types.LocalizedMethodFault{{LocalizedMessage: "not compatible"}},
					},
				}, nil
			})
		compatible, err := checkDatastorePolicyCompatibility(ctx, vc, dsInfo, "policy-1")
		assert.NoError(t, err)
		assert.False(t, compatible)
	})
}

// newStorageLocalityProfile builds the SPBM profile vCenter returns for a policy carrying the
// com.vmware.storage.volumeallocation/StorageLocality capability with the given property value
// (HostLocalStorage or None).
func newStorageLocalityProfile(value string) *pbmtypes.PbmCapabilityProfile {
	return &pbmtypes.PbmCapabilityProfile{
		PbmProfile: pbmtypes.PbmProfile{ProfileId: pbmtypes.PbmProfileId{UniqueId: "host-local-policy-id"}},
		Constraints: &pbmtypes.PbmCapabilitySubProfileConstraints{
			SubProfiles: []pbmtypes.PbmCapabilitySubProfile{
				{Capability: []pbmtypes.PbmCapabilityInstance{
					{
						Id: pbmtypes.PbmCapabilityMetadataUniqueId{
							Namespace: "com.vmware.storage.volumeallocation",
							Id:        "StorageLocality",
						},
						Constraint: []pbmtypes.PbmCapabilityConstraintInstance{
							{PropertyInstance: []pbmtypes.PbmCapabilityPropertyInstance{
								{Id: "StorageLocality", Value: value},
							}},
						},
					},
				}},
			},
		},
	}
}

// newHostLocalReconcileFixture wires a reconciler and the patches common to a host-local reconcile
// test: capability enabled, VC instance, create spec, volume query (host-local policy), datastore
// resolution, and setInstanceError/cleanup observers.
//
// storageLocality is the StorageLocality property value of the storage policy the volume uses
// ("HostLocalStorage" or "None"). Rather than stubbing IsHostLocalStoragePolicy, the fixture stubs
// PbmRetrieveContentRaw with the SPBM profile such a policy produces, so the reconcile exercises the
// real detection chain: IsHostLocalStoragePolicy -> ProfilesContainHostLocal ->
// IsHostLocalStorageCapabilityPolicy. Patching PbmRetrieveContentRaw also keeps ConnectPbm out of
// the path, so the fake VC client is sufficient.
//
// Callers add PBM/topology behavior and must `defer func(){ fssEnabledOverride = nil }()`.
func newHostLocalReconcileFixture(patches *gomonkey.Patches, storageLocality string) (
	*ReconcileCnsRegisterVolume, *bool, *bool) {
	// Initialize backOffDuration map to prevent nil map assignment panic when a test runs alone.
	backOffDuration = make(map[types.NamespacedName]time.Duration)

	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	scheme.AddKnownTypes(schema.GroupVersion{Group: "cnsoperator.vmware.com", Version: "v1alpha1"},
		&cnsregistervolumev1alpha1.CnsRegisterVolume{}, &cnsregistervolumev1alpha1.CnsRegisterVolumeList{})

	crv := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "test-volume", Namespace: "test-ns"},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName: "test-pvc", VolumeID: "dummy-volume-id", AccessMode: "ReadWriteOnce",
		},
	}
	// WithStatusSubresource mirrors the real CRD, which declares subresources.status;
	// without it the controller's Status().Patch calls cannot be exercised here.
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(crv).WithStatusSubresource(crv).Build()

	commonco.ContainerOrchestratorUtility = &mockCOCommon{}
	fssEnabledOverride = func(_ string) bool { return true }

	r := &ReconcileCnsRegisterVolume{
		client: fakeClient,
		scheme: scheme,
		// A real recorder is required: the failure paths record a Warning event
		// once the status write succeeds.
		recorder: record.NewFakeRecorder(10),
		// Empty clientset: a reconcile that gets past the host-local block stops at the storage
		// class lookup rather than dereferencing a nil client.
		k8sclient: k8sfake.NewSimpleClientset(),
		configInfo: config.NewConfigurationInfo(&config.Config{
			VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
				commontypes.NewFQDN("vc"): {User: "test-user", VCenterPort: "443"}},
		}),
		volumeManager: &mockVolumeManager{
			createVolumeFunc: func(_ context.Context, _ *cnstypes.CnsVolumeCreateSpec,
				_ interface{}) (*cnsvolume.CnsVolumeInfo, string, error) {
				return &cnsvolume.CnsVolumeInfo{VolumeID: cnstypes.CnsVolumeId{Id: "dummy-volume-id"}}, "", nil
			},
			queryVolumeAsyncFunc: func(_ context.Context, queryFilter cnstypes.CnsQueryFilter,
				_ *cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error) {
				volumeID := "dummy-volume-id"
				if len(queryFilter.VolumeIds) > 0 {
					volumeID = queryFilter.VolumeIds[0].Id
				}
				return &cnstypes.CnsQueryResult{Volumes: []cnstypes.CnsVolume{{
					VolumeId:        cnstypes.CnsVolumeId{Id: volumeID},
					DatastoreUrl:    "host-local-ds-url",
					StoragePolicyId: "host-local-policy-id",
					BackingObjectDetails: &cnstypes.CnsBlockBackingDetails{
						CnsBackingObjectDetails: cnstypes.CnsBackingObjectDetails{CapacityInMb: 1024},
					},
				}}}, nil
			},
		},
	}

	patches.ApplyFunc(cnsvsphere.GetVirtualCenterInstanceForVCenterConfig, func(_ context.Context,
		_ *cnsvsphere.VirtualCenterConfig, _ bool) (*cnsvsphere.VirtualCenter, error) {
		return newFakeVCWithClient(), nil
	})
	patches.ApplyFunc(constructCreateSpecForInstance, func(_ context.Context, _ *ReconcileCnsRegisterVolume,
		_ *cnsregistervolumev1alpha1.CnsRegisterVolume, _ commontypes.FQDN, _ bool) (*cnstypes.CnsVolumeCreateSpec, error) {
		return &cnstypes.CnsVolumeCreateSpec{Name: "fake-volume", VolumeType: "BLOCK"}, nil
	})
	patches.ApplyMethod(reflect.TypeOf(&cnsvsphere.VirtualCenter{}), "PbmRetrieveContentRaw",
		func(_ *cnsvsphere.VirtualCenter, _ context.Context, _ []string) ([]pbmtypes.BasePbmProfile, error) {
			return []pbmtypes.BasePbmProfile{newStorageLocalityProfile(storageLocality)}, nil
		})
	patches.ApplyFunc(cnsvsphere.GetDatastoreInfoByURL, func(_ context.Context, vc *cnsvsphere.VirtualCenter,
		_ []string, url string) (*cnsvsphere.DatastoreInfo, error) {
		return newHostLocalDatastoreInfo(vc, url), nil
	})

	setErrCalled := false
	// Observe the error via the event it records rather than by replacing
	// setInstanceError: stubbing that out would also swallow the status write, so
	// the conditions explaining the failure would never reach the object and a
	// test could not assert on them.
	patches.ApplyFunc(recordEvent, func(_ context.Context, _ *ReconcileCnsRegisterVolume,
		_ *cnsregistervolumev1alpha1.CnsRegisterVolume, eventtype string, _ string) {
		if eventtype == corev1.EventTypeWarning {
			setErrCalled = true
		}
	})
	// cleanupCNSVolume (unexported) calls untagCNSVolume -> common.DeleteVolumeUtil for a non-DiskURLPath
	// registration; patch DeleteVolumeUtil to observe the cleanup and avoid touching a real volume manager.
	cleanupCalled := false
	patches.ApplyFunc(common.DeleteVolumeUtil, func(_ context.Context, _ cnsvolume.Manager,
		_ string, _ bool) (string, error) {
		cleanupCalled = true
		return "", nil
	})

	return r, &setErrCalled, &cleanupCalled
}

// TestReconcileHostLocalPBMIncompatible verifies that a host-local volume whose datastore is not
// PBM-compatible with the policy fails registration permanently (no requeue) and is cleaned up.
func TestReconcileHostLocalPBMIncompatible(t *testing.T) {
	ctx := context.Background()
	patches := gomonkey.NewPatches()
	defer patches.Reset()

	r, setErrCalled, cleanupCalled := newHostLocalReconcileFixture(patches, "HostLocalStorage")
	defer wireAsyncCnsTaskSuccess(r)()
	defer func() { fssEnabledOverride = nil }()

	checkDatastorePolicyCompatibilityFn = func(_ context.Context, _ *cnsvsphere.VirtualCenter,
		_ *cnsvsphere.DatastoreInfo, _ string) (bool, error) {
		return false, nil
	}
	defer func() { checkDatastorePolicyCompatibilityFn = checkDatastorePolicyCompatibility }()

	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: "test-volume", Namespace: "test-ns"}}
	result, err := reconcileUntilSettled(ctx, r, req)

	assert.NoError(t, err)
	assert.Equal(t, reconcile.Result{}, result)
	assert.True(t, *setErrCalled, "setInstanceError should be called for a PBM-incompatible host-local volume")
	assert.True(t, *cleanupCalled, "cleanupCNSVolume should be called for a PBM-incompatible host-local volume")
}

// TestReconcileHostLocalDetectedFromNewSchemaPolicy verifies that a storage policy carrying the
// com.vmware.storage.volumeallocation/StorageLocality = HostLocalStorage capability is recognized
// through the real detection chain (IsHostLocalStoragePolicy -> ProfilesContainHostLocal ->
// IsHostLocalStorageCapabilityPolicy) and drives the host-local branch of the reconcile: the
// datastore is PBM-checked against the policy and the PV topology is derived from the host the
// datastore is mounted on, instead of the shared-datastore accessibility path.
func TestReconcileHostLocalDetectedFromNewSchemaPolicy(t *testing.T) {
	ctx := context.Background()
	patches := gomonkey.NewPatches()
	defer patches.Reset()

	r, _, cleanupCalled := newHostLocalReconcileFixture(patches, "HostLocalStorage")
	defer wireAsyncCnsTaskSuccess(r)()
	defer func() { fssEnabledOverride = nil }()

	compatChecked := false
	checkDatastorePolicyCompatibilityFn = func(_ context.Context, _ *cnsvsphere.VirtualCenter,
		_ *cnsvsphere.DatastoreInfo, _ string) (bool, error) {
		compatChecked = true
		return true, nil
	}
	defer func() { checkDatastorePolicyCompatibilityFn = checkDatastorePolicyCompatibility }()

	placementResolved := false
	getHostLocalAccessibleTopologyFn = func(_ context.Context, _ *cnsvsphere.VirtualCenter,
		_ *cnsvsphere.DatastoreInfo, _ map[string]string) ([]map[string]string, string, error) {
		placementResolved = true
		return []map[string]string{{corev1.LabelTopologyZone: "zone-a", corev1.LabelHostname: "esx-node-1"}}, "", nil
	}
	defer func() { getHostLocalAccessibleTopologyFn = getHostLocalAccessibleTopology }()

	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: "test-volume", Namespace: "test-ns"}}
	_, err := reconcileUntilSettled(ctx, r, req)

	assert.NoError(t, err)
	assert.True(t, compatChecked,
		"host-local branch should PBM-check the datastore against the StorageLocality policy")
	assert.True(t, placementResolved,
		"host-local branch should derive the PV topology from the datastore's host")
	// The reconcile continues past the host-local block and stops at the storage class lookup (no
	// StorageClass exists in the fixture), which requeues without cleanup. So a cleanup here would
	// mean the host-local block itself rejected the volume.
	assert.False(t, *cleanupCalled, "host-local block should accept the volume and not clean it up")
}

// TestReconcileHostLocalCreatesPinnedPVAndPVC verifies the objects a host-local registration
// creates when the PodVM v2 capability is enabled: a PV with zone-only node affinity,
// the scheduler's host pin annotation and the host volume attribute, and a PVC whose zone-only
// topology annotation comes with the host mirror.
func TestReconcileHostLocalCreatesPinnedPVAndPVC(t *testing.T) {
	ctx := context.Background()
	podVMV2EnabledOverride = true
	defer func() { podVMV2EnabledOverride = false }()
	patches := gomonkey.NewPatches()
	defer patches.Reset()

	r, _, cleanupCalled := newHostLocalReconcileFixture(patches, "HostLocalStorage")
	defer wireAsyncCnsTaskSuccess(r)()
	defer func() { fssEnabledOverride = nil }()

	checkDatastorePolicyCompatibilityFn = func(_ context.Context, _ *cnsvsphere.VirtualCenter,
		_ *cnsvsphere.DatastoreInfo, _ string) (bool, error) {
		return true, nil
	}
	defer func() { checkDatastorePolicyCompatibilityFn = checkDatastorePolicyCompatibility }()
	getHostLocalAccessibleTopologyFn = func(_ context.Context, _ *cnsvsphere.VirtualCenter,
		_ *cnsvsphere.DatastoreInfo, _ map[string]string) ([]map[string]string, string, error) {
		return []map[string]string{{corev1.LabelTopologyZone: "zone-a"}}, "host-22", nil
	}
	defer func() { getHostLocalAccessibleTopologyFn = getHostLocalAccessibleTopology }()

	k8sclient := k8sfake.NewClientset(&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "hl-sc"}})
	r.k8sclient = k8sclient
	patches.ApplyFunc(resolveStorageClassNameForRegistration, func(_ context.Context, _ kubernetes.Interface,
		_ ctrlclient.Client, _ *cnsregistervolumev1alpha1.CnsRegisterVolume, _ *corev1.PersistentVolumeClaim,
		_, _ string, _ bool) (string, error) {
		return "hl-sc", nil
	})

	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: "test-volume", Namespace: "test-ns"}}
	_, err := reconcileUntilSettled(ctx, r, req)
	assert.NoError(t, err)
	assert.False(t, *cleanupCalled, "a valid host-local registration must not be cleaned up")

	pvs, err := k8sclient.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	assert.NoError(t, err)
	if !assert.Len(t, pvs.Items, 1) {
		return
	}
	pv := pvs.Items[0]
	assert.Equal(t, "host-22", pv.Annotations[common.AnnPodVMHostPinned])
	assert.Equal(t, "host-22", pv.Spec.CSI.VolumeAttributes[common.AnnESXiHostMoID])
	if assert.NotNil(t, pv.Spec.NodeAffinity) && assert.NotNil(t, pv.Spec.NodeAffinity.Required) {
		assert.Equal(t, []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{{
			Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"zone-a"},
		}}}}, pv.Spec.NodeAffinity.Required.NodeSelectorTerms, "PV affinity must hold only the zone")
	}

	pvc, err := k8sclient.CoreV1().PersistentVolumeClaims("test-ns").Get(ctx, "test-pvc", metav1.GetOptions{})
	assert.NoError(t, err)
	assert.Equal(t, `[{"topology.kubernetes.io/zone":"zone-a"}]`, pvc.Annotations[common.AnnVolumeAccessibleTopology])
	assert.Equal(t, "host-22", pvc.Annotations[common.AnnESXiHostMoID])
}

// TestReconcileHostLocalWithoutPodVMV2KeepsHostnameAffinity verifies that with the PodVM v2
// capability disabled a host-local registration keeps the existing contract: zone + hostname PV
// affinity and PVC topology, and no host pin or host mirror.
func TestReconcileHostLocalWithoutPodVMV2KeepsHostnameAffinity(t *testing.T) {
	ctx := context.Background()
	patches := gomonkey.NewPatches()
	defer patches.Reset()

	r, _, cleanupCalled := newHostLocalReconcileFixture(patches, "HostLocalStorage")
	defer wireAsyncCnsTaskSuccess(r)()
	defer func() { fssEnabledOverride = nil }()

	checkDatastorePolicyCompatibilityFn = func(_ context.Context, _ *cnsvsphere.VirtualCenter,
		_ *cnsvsphere.DatastoreInfo, _ string) (bool, error) {
		return true, nil
	}
	defer func() { checkDatastorePolicyCompatibilityFn = checkDatastorePolicyCompatibility }()
	getHostLocalAccessibleTopologyFn = func(_ context.Context, _ *cnsvsphere.VirtualCenter,
		_ *cnsvsphere.DatastoreInfo, _ map[string]string) ([]map[string]string, string, error) {
		return []map[string]string{{corev1.LabelTopologyZone: "zone-a", corev1.LabelHostname: "esx-node-2"}}, "", nil
	}
	defer func() { getHostLocalAccessibleTopologyFn = getHostLocalAccessibleTopology }()

	k8sclient := k8sfake.NewClientset(&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "hl-sc"}})
	r.k8sclient = k8sclient
	patches.ApplyFunc(resolveStorageClassNameForRegistration, func(_ context.Context, _ kubernetes.Interface,
		_ ctrlclient.Client, _ *cnsregistervolumev1alpha1.CnsRegisterVolume, _ *corev1.PersistentVolumeClaim,
		_, _ string, _ bool) (string, error) {
		return "hl-sc", nil
	})

	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: "test-volume", Namespace: "test-ns"}}
	_, err := reconcileUntilSettled(ctx, r, req)
	assert.NoError(t, err)
	assert.False(t, *cleanupCalled, "a valid host-local registration must not be cleaned up")

	pvs, err := k8sclient.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	assert.NoError(t, err)
	if !assert.Len(t, pvs.Items, 1) {
		return
	}
	pv := pvs.Items[0]
	assert.NotContains(t, pv.Annotations, common.AnnPodVMHostPinned)
	assert.NotContains(t, pv.Spec.CSI.VolumeAttributes, common.AnnESXiHostMoID)
	if assert.NotNil(t, pv.Spec.NodeAffinity) && assert.NotNil(t, pv.Spec.NodeAffinity.Required) &&
		assert.Len(t, pv.Spec.NodeAffinity.Required.NodeSelectorTerms, 1) {
		got := map[string]string{}
		for _, expr := range pv.Spec.NodeAffinity.Required.NodeSelectorTerms[0].MatchExpressions {
			got[expr.Key] = expr.Values[0]
		}
		assert.Equal(t, map[string]string{corev1.LabelTopologyZone: "zone-a", corev1.LabelHostname: "esx-node-2"}, got)
	}

	pvc, err := k8sclient.CoreV1().PersistentVolumeClaims("test-ns").Get(ctx, "test-pvc", metav1.GetOptions{})
	assert.NoError(t, err)
	assert.JSONEq(t, `[{"topology.kubernetes.io/zone":"zone-a","kubernetes.io/hostname":"esx-node-2"}]`,
		pvc.Annotations[common.AnnVolumeAccessibleTopology])
	assert.NotContains(t, pvc.Annotations, common.AnnESXiHostMoID)
}

// newHostLocalReusedPVFixture builds a host-local reconcile fixture with the PodVM v2 capability
// enabled, resolving the volume to host-22 in zone-a, whose clientset already holds existingPV.
// It also returns whether the CNS volume was cleaned up. Callers must defer the returned cleanup.
func newHostLocalReusedPVFixture(patches *gomonkey.Patches, existingPV *corev1.PersistentVolume) (
	*ReconcileCnsRegisterVolume, *k8sfake.Clientset, *bool, func()) {
	podVMV2EnabledOverride = true
	r, _, cnsCleanupCalled := newHostLocalReconcileFixture(patches, "HostLocalStorage")
	restoreTask := wireAsyncCnsTaskSuccess(r)
	checkDatastorePolicyCompatibilityFn = func(_ context.Context, _ *cnsvsphere.VirtualCenter,
		_ *cnsvsphere.DatastoreInfo, _ string) (bool, error) {
		return true, nil
	}
	getHostLocalAccessibleTopologyFn = func(_ context.Context, _ *cnsvsphere.VirtualCenter,
		_ *cnsvsphere.DatastoreInfo, _ map[string]string) ([]map[string]string, string, error) {
		return []map[string]string{{corev1.LabelTopologyZone: "zone-a"}}, "host-22", nil
	}
	k8sclient := k8sfake.NewClientset(&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "hl-sc"}},
		existingPV)
	r.k8sclient = k8sclient
	patches.ApplyFunc(resolveStorageClassNameForRegistration, func(_ context.Context, _ kubernetes.Interface,
		_ ctrlclient.Client, _ *cnsregistervolumev1alpha1.CnsRegisterVolume, _ *corev1.PersistentVolumeClaim,
		_, _ string, _ bool) (string, error) {
		return "hl-sc", nil
	})
	return r, k8sclient, cnsCleanupCalled, func() {
		restoreTask()
		podVMV2EnabledOverride = false
		fssEnabledOverride = nil
		checkDatastorePolicyCompatibilityFn = checkDatastorePolicyCompatibility
		getHostLocalAccessibleTopologyFn = getHostLocalAccessibleTopology
	}
}

// newPrePodVMV2HostLocalPV returns the PV that a host-local registration created before the PodVM
// v2 capability was enabled: {zone, hostname} node affinity, no host pin and no host attribute.
func newPrePodVMV2HostLocalPV(claimNamespace string, phase corev1.PersistentVolumePhase) *corev1.PersistentVolume {
	pv := getPersistentVolumeSpec(staticPvNamePrefix+"dummy-volume-id", "dummy-volume-id",
		resource.MustParse("1Gi"), corev1.ReadWriteOnce, "", "hl-sc",
		&corev1.ObjectReference{Kind: "PersistentVolumeClaim", APIVersion: "v1",
			Namespace: claimNamespace, Name: "test-pvc"},
		claimNamespace, "test-volume")
	pv.Spec.NodeAffinity = buildNodeAffinityFromSegments([]map[string]string{{
		corev1.LabelTopologyZone: "zone-a", corev1.LabelHostname: "esx-node-2",
	}})
	pv.Status.Phase = phase
	return pv
}

// drainEvents returns the events recorded so far by a FakeRecorder.
func drainEvents(recorder record.EventRecorder) []string {
	var events []string
	for {
		select {
		case e := <-recorder.(*record.FakeRecorder).Events:
			events = append(events, e)
		default:
			return events
		}
	}
}

// TestReconcileHostLocalReusedPVWithHostnameAffinityWarns verifies what registering a volume again
// does to a host-local PV created before PodVM v2 was enabled: it adds the host pin, cannot change
// the immutable {zone, hostname} affinity or volume attributes, and records a Warning event on the
// CR so that a pod left Pending by the hostname term has a visible reason.
func TestReconcileHostLocalReusedPVWithHostnameAffinityWarns(t *testing.T) {
	ctx := context.Background()
	patches := gomonkey.NewPatches()
	defer patches.Reset()
	r, k8sclient, _, cleanup := newHostLocalReusedPVFixture(patches,
		newPrePodVMV2HostLocalPV("test-ns", corev1.VolumeAvailable))
	defer cleanup()

	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: "test-volume", Namespace: "test-ns"}}
	_, err := reconcileUntilSettled(ctx, r, req)
	assert.NoError(t, err)

	pv, err := k8sclient.CoreV1().PersistentVolumes().Get(ctx, staticPvNamePrefix+"dummy-volume-id",
		metav1.GetOptions{})
	assert.NoError(t, err)
	assert.Equal(t, "host-22", pv.Annotations[common.AnnPodVMHostPinned], "the missing pin must be added")
	assert.Equal(t, []string{"esx-node-2"}, pvHostnameAffinity(pv), "the affinity cannot be rewritten")
	assert.NotContains(t, pv.Spec.CSI.VolumeAttributes, common.AnnESXiHostMoID,
		"the volume attributes cannot be rewritten")

	var warnings []string
	for _, e := range drainEvents(r.recorder) {
		if strings.HasPrefix(e, corev1.EventTypeWarning+" HostLocalPVHostnameAffinity ") {
			warnings = append(warnings, e)
		}
	}
	if assert.NotEmpty(t, warnings, "a Warning event must explain the leftover hostname affinity") {
		assert.Contains(t, warnings[0], "esx-node-2")
	}
}

// TestReconcileHostLocalDuplicateRequestDoesNotPinPV verifies that a registration whose PV is
// already bound to a PVC in another namespace fails with "Duplicate Request" before the host pin
// repair runs, so that PV is neither patched nor warned about.
func TestReconcileHostLocalDuplicateRequestDoesNotPinPV(t *testing.T) {
	ctx := context.Background()
	patches := gomonkey.NewPatches()
	defer patches.Reset()
	r, k8sclient, _, cleanup := newHostLocalReusedPVFixture(patches,
		newPrePodVMV2HostLocalPV("other-ns", corev1.VolumeBound))
	defer cleanup()

	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: "test-volume", Namespace: "test-ns"}}
	_, err := reconcileUntilSettled(ctx, r, req)
	assert.NoError(t, err)

	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{}
	assert.NoError(t, r.client.Get(ctx, req.NamespacedName, instance))
	assert.Equal(t, "Duplicate Request", instance.Status.Error)

	pv, err := k8sclient.CoreV1().PersistentVolumes().Get(ctx, staticPvNamePrefix+"dummy-volume-id",
		metav1.GetOptions{})
	assert.NoError(t, err)
	assert.NotContains(t, pv.Annotations, common.AnnPodVMHostPinned,
		"a PV bound to another PVC must not be patched")
	for _, e := range drainEvents(r.recorder) {
		assert.NotContains(t, e, "HostLocalPVHostnameAffinity")
	}
}

// TestReconcileHostLocalReusedPVPinMismatchKeepsCNSVolume verifies that an existing PV pinned to a
// different host fails the registration without cleaning up the CNS volume, unlike a host mismatch
// on the PVC: the PV references the volume and may be in use, so it must stay registered in CNS.
func TestReconcileHostLocalReusedPVPinMismatchKeepsCNSVolume(t *testing.T) {
	ctx := context.Background()
	patches := gomonkey.NewPatches()
	defer patches.Reset()
	existingPV := newPrePodVMV2HostLocalPV("test-ns", corev1.VolumeAvailable)
	existingPV.Annotations[common.AnnPodVMHostPinned] = "host-99"
	r, k8sclient, cnsCleanupCalled, cleanup := newHostLocalReusedPVFixture(patches, existingPV)
	defer cleanup()

	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: "test-volume", Namespace: "test-ns"}}
	_, err := reconcileUntilSettled(ctx, r, req)
	assert.NoError(t, err)

	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{}
	assert.NoError(t, r.client.Get(ctx, req.NamespacedName, instance))
	assert.Contains(t, instance.Status.Error, "host-99")
	assert.False(t, instance.Status.Registered)
	assert.False(t, *cnsCleanupCalled, "the CNS volume of an existing PV must not be cleaned up")

	pv, err := k8sclient.CoreV1().PersistentVolumes().Get(ctx, staticPvNamePrefix+"dummy-volume-id",
		metav1.GetOptions{})
	assert.NoError(t, err)
	assert.Equal(t, "host-99", pv.Annotations[common.AnnPodVMHostPinned], "the existing pin must not be moved")
}

// TestPVHostnameAffinity verifies that only kubernetes.io/hostname terms of the required node
// affinity are reported.
func TestPVHostnameAffinity(t *testing.T) {
	assert.Nil(t, pvHostnameAffinity(&corev1.PersistentVolume{}))
	pv := &corev1.PersistentVolume{}
	pv.Spec.NodeAffinity = buildNodeAffinityFromSegments([]map[string]string{{corev1.LabelTopologyZone: "zone-a"}})
	assert.Nil(t, pvHostnameAffinity(pv), "zone-only affinity has no hostname term")
	pv.Spec.NodeAffinity = buildNodeAffinityFromSegments([]map[string]string{{
		corev1.LabelTopologyZone: "zone-a", corev1.LabelHostname: "esx-node-2",
	}})
	assert.Equal(t, []string{"esx-node-2"}, pvHostnameAffinity(pv))
}

// TestReconcileHostLocalNotDetectedForStorageLocalityNone verifies that StorageLocality = None (the
// capability's default, meaning no locality preference) is not treated as host-local: the
// host-local branch is skipped entirely and the reconcile falls through to the pre-existing
// shared-datastore path.
func TestReconcileHostLocalNotDetectedForStorageLocalityNone(t *testing.T) {
	ctx := context.Background()
	patches := gomonkey.NewPatches()
	defer patches.Reset()

	r, _, _ := newHostLocalReconcileFixture(patches, "None")
	defer wireAsyncCnsTaskSuccess(r)()
	defer func() { fssEnabledOverride = nil }()

	// Pin the non-host-local route to the shared-datastore accessibility gate and observe it.
	origStretch := syncer.IsPodVMOnStretchSupervisorFSSEnabled
	syncer.IsPodVMOnStretchSupervisorFSSEnabled = false
	defer func() { syncer.IsPodVMOnStretchSupervisorFSSEnabled = origStretch }()

	sharedDatastoreGateChecked := false
	patches.ApplyFunc(isDatastoreAccessibleToCluster, func(_ context.Context, _ *cnsvsphere.VirtualCenter,
		_ string, _ string) bool {
		sharedDatastoreGateChecked = true
		return true
	})

	compatChecked := false
	checkDatastorePolicyCompatibilityFn = func(_ context.Context, _ *cnsvsphere.VirtualCenter,
		_ *cnsvsphere.DatastoreInfo, _ string) (bool, error) {
		compatChecked = true
		return true, nil
	}
	defer func() { checkDatastorePolicyCompatibilityFn = checkDatastorePolicyCompatibility }()

	topologyResolved := false
	getHostLocalAccessibleTopologyFn = func(_ context.Context, _ *cnsvsphere.VirtualCenter,
		_ *cnsvsphere.DatastoreInfo, _ map[string]string) ([]map[string]string, string, error) {
		topologyResolved = true
		return nil, "", nil
	}
	defer func() { getHostLocalAccessibleTopologyFn = getHostLocalAccessibleTopology }()

	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: "test-volume", Namespace: "test-ns"}}
	_, err := reconcileUntilSettled(ctx, r, req)

	assert.NoError(t, err)
	assert.False(t, compatChecked, "StorageLocality None must not enter the host-local branch")
	assert.False(t, topologyResolved, "StorageLocality None must not derive host-local topology")
	assert.True(t, sharedDatastoreGateChecked,
		"StorageLocality None should fall through to the shared-datastore accessibility gate")
}

// TestReconcileHostLocalTopologyError verifies that when the host-local topology cannot be derived
// (e.g. no cluster-derived zone), the reconcile fails permanently and the CNS volume is cleaned up.
func TestReconcileHostLocalTopologyError(t *testing.T) {
	ctx := context.Background()
	patches := gomonkey.NewPatches()
	defer patches.Reset()

	r, setErrCalled, cleanupCalled := newHostLocalReconcileFixture(patches, "HostLocalStorage")
	defer wireAsyncCnsTaskSuccess(r)()
	defer func() { fssEnabledOverride = nil }()

	checkDatastorePolicyCompatibilityFn = func(_ context.Context, _ *cnsvsphere.VirtualCenter,
		_ *cnsvsphere.DatastoreInfo, _ string) (bool, error) {
		return true, nil
	}
	defer func() { checkDatastorePolicyCompatibilityFn = checkDatastorePolicyCompatibility }()

	getHostLocalAccessibleTopologyFn = func(_ context.Context, _ *cnsvsphere.VirtualCenter,
		_ *cnsvsphere.DatastoreInfo, _ map[string]string) ([]map[string]string, string, error) {
		return nil, "", fmt.Errorf("no zone mapping found for the host's cluster")
	}
	defer func() { getHostLocalAccessibleTopologyFn = getHostLocalAccessibleTopology }()

	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: "test-volume", Namespace: "test-ns"}}
	result, err := reconcileUntilSettled(ctx, r, req)

	assert.NoError(t, err)
	assert.Equal(t, reconcile.Result{}, result)
	assert.True(t, *setErrCalled, "setInstanceError should be called when host-local topology cannot be derived")
	assert.True(t, *cleanupCalled, "cleanupCNSVolume should be called when host-local topology cannot be derived")
}

// testConfigInfo returns a config with a single vCenter entry, which is required to look up the vCenter
// instance via GetVirtualCenterInstanceForVCenterConfig.
func testConfigInfo() *config.ConfigurationInfo {
	return config.NewConfigurationInfo(&config.Config{
		VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
			commontypes.NewFQDN("vc"): {User: "test-user", VCenterPort: "443"}},
	})
}

func TestClearStaleDeleteOperationRecord(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	assert.NoError(t, cnsvolumeoprequestv1alpha1.AddToScheme(scheme))

	newRecord := func(name, namespace string) *cnsvolumeoprequestv1alpha1.CnsVolumeOperationRequest {
		return &cnsvolumeoprequestv1alpha1.CnsVolumeOperationRequest{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		}
	}
	exists := func(c ctrlclient.Client, name, namespace string) bool {
		err := c.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace},
			&cnsvolumeoprequestv1alpha1.CnsVolumeOperationRequest{})
		return err == nil
	}

	t.Run("deletes the record in the default CSI namespace", func(t *testing.T) {
		t.Setenv(cnsvolumeoperationrequest.EnvCSINamespace, "")
		ns := cnsvolumeoperationrequest.GetCSINamespace()
		c := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(newRecord("delete-vol-1", ns), newRecord("delete-vol-2", ns)).Build()
		r := &ReconcileCnsRegisterVolume{client: c, recorder: record.NewFakeRecorder(100)}

		r.clearStaleDeleteOperationRecord(ctx, "vol-1")

		assert.False(t, exists(c, "delete-vol-1", ns))
		assert.True(t, exists(c, "delete-vol-2", ns), "other volumes' records must be untouched")
	})

	t.Run("honours the CSI_NAMESPACE override", func(t *testing.T) {
		t.Setenv(cnsvolumeoperationrequest.EnvCSINamespace, "custom-csi-ns")
		c := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(newRecord("delete-vol-1", "custom-csi-ns"), newRecord("delete-vol-1", "other-ns")).Build()
		r := &ReconcileCnsRegisterVolume{client: c, recorder: record.NewFakeRecorder(100)}

		r.clearStaleDeleteOperationRecord(ctx, "vol-1")

		assert.False(t, exists(c, "delete-vol-1", "custom-csi-ns"))
		assert.True(t, exists(c, "delete-vol-1", "other-ns"), "records in other namespaces must be untouched")
	})

	t.Run("a missing record is not an error", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(scheme).Build()
		r := &ReconcileCnsRegisterVolume{client: c, recorder: record.NewFakeRecorder(100)}
		assert.NotPanics(t, func() { r.clearStaleDeleteOperationRecord(ctx, "vol-absent") })
	})

	t.Run("a delete failure is swallowed (best effort) and only Delete is used", func(t *testing.T) {
		var deleteCalls int
		c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(ctx context.Context, cl ctrlclient.WithWatch, obj ctrlclient.Object,
				opts ...ctrlclient.DeleteOption) error {
				deleteCalls++
				return apierrors.NewInternalError(fmt.Errorf("boom"))
			},
			Get: func(ctx context.Context, cl ctrlclient.WithWatch, key ctrlclient.ObjectKey,
				obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
				t.Errorf("Get must not be used: reads would start an informer over every CVOR")
				return nil
			},
			List: func(ctx context.Context, cl ctrlclient.WithWatch, list ctrlclient.ObjectList,
				opts ...ctrlclient.ListOption) error {
				t.Errorf("List must not be used: reads would start an informer over every CVOR")
				return nil
			},
		}).Build()
		r := &ReconcileCnsRegisterVolume{client: c, recorder: record.NewFakeRecorder(100)}

		assert.NotPanics(t, func() { r.clearStaleDeleteOperationRecord(ctx, "vol-1") })
		assert.Equal(t, 1, deleteCalls)
	})
}

// TestConstructCreateSpecForInstanceKeepsUserVolumeIDSpelling verifies that the
// ID sent to CNS is the one the user wrote. A CNS that predates
// case-insensitive volume IDs matches them exactly and echoes the stored case.
func TestConstructCreateSpecForInstanceKeepsUserVolumeIDSpelling(t *testing.T) {
	const volumeID = "A1B2C3D4-0000-4000-8000-0123456789AB"
	instance := &cnsregistervolumev1alpha1.CnsRegisterVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "register-vol", Namespace: "test-ns"},
		Spec: cnsregistervolumev1alpha1.CnsRegisterVolumeSpec{
			PvcName:    "pvc-1",
			VolumeID:   volumeID,
			AccessMode: corev1.ReadWriteOnce,
		},
	}
	cfg := &config.Config{
		VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
			commontypes.NewFQDN("test-host"): {User: "test-user"},
		},
	}
	cfg.Global.ClusterID = "test-cluster"
	r := &ReconcileCnsRegisterVolume{
		recorder:   record.NewFakeRecorder(100),
		configInfo: config.NewConfigurationInfo(cfg),
	}
	origCapability := isVSphereDPLPModernAppEnabled
	t.Cleanup(func() { isVSphereDPLPModernAppEnabled = origCapability })
	isVSphereDPLPModernAppEnabled = false

	spec, err := constructCreateSpecForInstance(context.TODO(), r, instance, commontypes.NewFQDN("test-host"), false)
	assert.NoError(t, err)
	backing, ok := spec.BackingObjectDetails.(*cnstypes.CnsBlockBackingDetails)
	assert.True(t, ok)
	assert.Equal(t, volumeID, backing.BackingDiskId, "CNS must be sent the ID as the user wrote it")
	// The PV name is local and must be valid, i.e. lowercase.
	assert.Equal(t, staticPvNamePrefix+"a1b2c3d4-0000-4000-8000-0123456789ab", spec.Name)
}
