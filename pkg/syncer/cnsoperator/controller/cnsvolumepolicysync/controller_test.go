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

package cnsvolumepolicysync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	cnstypes "github.com/vmware/govmomi/cns/types"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	apitypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/informers"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	storagelisters "k8s.io/client-go/listers/storage/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/flowcontrol"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apigate"
	metadatav1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumemetadata/v1alpha1"
	policysyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	storagepolicyv1alpha3 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagepolicy/v1alpha3"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	commonconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

type fakeCNSVolumeManager struct {
	volumes.MockManager
	mu               sync.Mutex
	volumesByID      map[string]cnstypes.CnsVolume
	queryAllErr      error
	queryAsyncErr    error
	queryAsyncErrFor string
	useQueryFallback bool
	queriedVolumeIDs []string
	clusterQueries   int
}

func (f *fakeCNSVolumeManager) QueryAllVolume(
	_ context.Context,
	filter cnstypes.CnsQueryFilter,
	_ cnstypes.CnsQuerySelection,
) (*cnstypes.CnsQueryResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.queryAllErr != nil {
		return nil, f.queryAllErr
	}
	res := &cnstypes.CnsQueryResult{}
	if len(filter.VolumeIds) > 0 {
		for _, id := range filter.VolumeIds {
			f.queriedVolumeIDs = append(f.queriedVolumeIDs, id.Id)
			if vol, ok := f.volumesByID[common.CanonicalVolumeID(id.Id)]; ok {
				res.Volumes = append(res.Volumes, vol)
			}
		}
		return res, nil
	}
	f.clusterQueries++
	for _, vol := range f.volumesByID {
		res.Volumes = append(res.Volumes, vol)
	}
	return res, nil
}

func (f *fakeCNSVolumeManager) QueryVolumeAsync(
	ctx context.Context,
	filter cnstypes.CnsQueryFilter,
	sel *cnstypes.CnsQuerySelection,
) (*cnstypes.CnsQueryResult, error) {
	f.mu.Lock()
	if f.useQueryFallback {
		f.mu.Unlock()
		return nil, cnsvsphere.ErrNotSupported
	}
	if f.queryAsyncErr != nil && (f.queryAsyncErrFor == "" ||
		len(filter.VolumeIds) == 1 && filter.VolumeIds[0].Id == f.queryAsyncErrFor) {
		err := f.queryAsyncErr
		f.mu.Unlock()
		return nil, err
	}
	f.mu.Unlock()
	s := cnstypes.CnsQuerySelection{}
	if sel != nil {
		s = *sel
	}
	return f.QueryAllVolume(ctx, filter, s)
}

func (f *fakeCNSVolumeManager) QueryVolume(
	ctx context.Context,
	filter cnstypes.CnsQueryFilter,
) (*cnstypes.CnsQueryResult, error) {
	return f.QueryAllVolume(ctx, filter, cnstypes.CnsQuerySelection{})
}

type testHarness struct {
	t           *testing.T
	reconciler  *Reconciler
	ctrlClient  client.WithWatch
	k8sClient   *k8sfake.Clientset
	vmClient    client.Client
	dynClient   *dynamicfake.FakeDynamicClient
	volMgr      *fakeCNSVolumeManager
	recorder    *record.FakeRecorder
	eventCh     chan event.GenericEvent
	currentTime time.Time
	stopCh      chan struct{}
}

func newTestHarness(
	t *testing.T,
	k8sObjs []runtime.Object,
	ctrlObjs []client.Object,
	cnsVols []cnstypes.CnsVolume,
) *testHarness {
	t.Helper()
	scheme := testScheme(t)

	// Always seed default StorageClass, VACs, and StoragePolicyQuota in ns-a unless overridden.
	scA := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "sc-a"},
		Provisioner: common.VSphereCSIDriverName,
		Parameters:  map[string]string{"storagePolicyID": "policy-a"},
	}
	vacA := &storagev1.VolumeAttributesClass{
		ObjectMeta: metav1.ObjectMeta{Name: "vac-a"},
		DriverName: common.VSphereCSIDriverName,
		Parameters: map[string]string{"storagePolicyID": "policy-a"},
	}
	vacB := &storagev1.VolumeAttributesClass{
		ObjectMeta: metav1.ObjectMeta{Name: "vac-b"},
		DriverName: common.VSphereCSIDriverName,
		Parameters: map[string]string{"storagePolicyID": "policy-b"},
	}
	spqB := &storagepolicyv1alpha3.StoragePolicyQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "spq-b", Namespace: "ns-a"},
		Spec:       storagepolicyv1alpha3.StoragePolicyQuotaSpec{StoragePolicyId: "policy-b"},
	}

	// Give pre-existing item fixtures the same controller reference that the scan sets.
	parents := make(map[string]*policysyncv1alpha1.CnsVolumePolicySync)
	for _, obj := range ctrlObjs {
		if sweep, ok := obj.(*policysyncv1alpha1.CnsVolumePolicySync); ok {
			parents[string(sweep.UID)] = sweep
		}
	}
	for _, obj := range ctrlObjs {
		item, ok := obj.(*policysyncv1alpha1.CnsVolumePolicySyncItem)
		if !ok || len(item.OwnerReferences) != 0 {
			continue
		}
		if sweep := parents[item.Spec.SyncUID]; sweep != nil {
			require.NoError(t, controllerutil.SetControllerReference(sweep, item, scheme))
		}
	}

	allCtrlObjs := append([]client.Object{scA, vacA, vacB, spqB}, ctrlObjs...)
	ctrlClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(allCtrlObjs...).
		WithStatusSubresource(&policysyncv1alpha1.CnsVolumePolicySync{}).
		Build()

	vmScheme := runtime.NewScheme()
	require.NoError(t, vmoperatortypes.AddToScheme(vmScheme))
	vmClient := fake.NewClientBuilder().WithScheme(vmScheme).Build()

	k8sClient := k8sfake.NewSimpleClientset(k8sObjs...)
	factory := informers.NewSharedInformerFactory(k8sClient, 0)
	pvLister := factory.Core().V1().PersistentVolumes().Lister()
	pvcLister := factory.Core().V1().PersistentVolumeClaims().Lister()
	vaLister := factory.Storage().V1().VolumeAttachments().Lister()

	stopCh := make(chan struct{})
	t.Cleanup(func() { close(stopCh) })
	factory.Start(stopCh)
	factory.WaitForCacheSync(stopCh)

	dynScheme := runtime.NewScheme()
	gvrToListKind := map[schema.GroupVersionResource]string{
		apigate.VolumeMigrationsGVR:              "VolumeMigrationList",
		apigate.VirtualMachineInfraMigrationsGVR: "VirtualMachineInfraMigrationList",
		apigate.StoragePolicyChangesGVR:          "StoragePolicyChangeList",
	}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(dynScheme, gvrToListKind)

	volMap := make(map[string]cnstypes.CnsVolume, len(cnsVols))
	for _, v := range cnsVols {
		volMap[common.CanonicalVolumeID(v.VolumeId.Id)] = v
	}
	volMgr := &fakeCNSVolumeManager{volumesByID: volMap}

	cfg := &commonconfig.Config{}
	cfg.Global.SupervisorID = "vSphereSupervisorID-test-sv"
	cfgInfo := &commonconfig.ConfigurationInfo{}
	cfgInfo.SetCfg(cfg)

	recorder := record.NewFakeRecorder(100)
	eventCh := make(chan event.GenericEvent, 64)

	tracker := newSPCTracker(dynClient, nil, stopCh)
	tracker.discoveryClient = k8sClient.Discovery()
	tracker.servedCheckFunc = func(
		_ context.Context,
		_ discovery.DiscoveryInterface,
		_ schema.GroupVersionResource,
	) (bool, error) {
		return true, nil
	}

	h := &testHarness{
		t:           t,
		ctrlClient:  ctrlClient,
		k8sClient:   k8sClient,
		vmClient:    vmClient,
		dynClient:   dynClient,
		volMgr:      volMgr,
		recorder:    recorder,
		eventCh:     eventCh,
		currentTime: time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC),
		stopCh:      stopCh,
	}

	h.reconciler = &Reconciler{
		client:               ctrlClient,
		apiReader:            ctrlClient,
		scheme:               scheme,
		configInfo:           cfgInfo,
		volumeManager:        volMgr,
		k8sClient:            k8sClient,
		pvLister:             pvLister,
		pvcLister:            pvcLister,
		vaLister:             vaLister,
		vmOperatorClient:     vmClient,
		spcTracker:           tracker,
		recorder:             recorder,
		csiNamespace:         "vmware-system-csi",
		eventCh:              eventCh,
		allowVKSPath:         false,
		itemCreateLimiter:    flowcontrol.NewFakeAlwaysRateLimiter(),
		statusUpdateThrottle: -1, // Disable 5s throttle in unit tests unless explicitly tested.
		nowFunc:              func() time.Time { return h.currentTime },
		patchPVC: func(ctx context.Context, pvc *corev1.PersistentVolumeClaim, patch []byte) error {
			_, err := k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Patch(ctx, pvc.Name,
				apitypes.MergePatchType, patch, metav1.PatchOptions{})
			return err
		},
		lastStatusWrite:    make(map[apitypes.UID]time.Time),
		scanAttempts:       make(map[apitypes.UID]int),
		quotaEventsEmitted: make(map[string]struct{}),
	}

	return h
}

func makeBoundPair(
	ns, pvcName, pvcUID, pvName, volID, prevVAC string,
) (*corev1.PersistentVolumeClaim, *corev1.PersistentVolume) {
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:            pvcName,
			Namespace:       ns,
			UID:             apitypes.UID(pvcUID),
			ResourceVersion: "1",
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: strPtr("sc-a"),
			VolumeName:       pvName,
		},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase: corev1.ClaimBound,
		},
	}
	if prevVAC != "" {
		pvc.Spec.VolumeAttributesClassName = strPtr(prevVAC)
		pvc.Status.CurrentVolumeAttributesClassName = strPtr(prevVAC)
	}
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: pvName},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{Namespace: ns, Name: pvcName, UID: apitypes.UID(pvcUID)},
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver:       common.VSphereCSIDriverName,
					VolumeHandle: volID,
				},
			},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	}
	return pvc, pv
}

func makeBlockCNSVol(volID, policyID string) cnstypes.CnsVolume {
	return cnstypes.CnsVolume{
		VolumeId:         cnstypes.CnsVolumeId{Id: volID},
		StoragePolicyId:  policyID,
		ComplianceStatus: "compliant",
		VolumeType:       string(cnstypes.CnsVolumeTypeBlock),
	}
}

func (h *testHarness) reconcile(name string) (reconcile.Result, error) {
	return h.reconciler.Reconcile(context.Background(), reconcile.Request{
		NamespacedName: apitypes.NamespacedName{Name: name},
	})
}

func (h *testHarness) getSync(name string) *policysyncv1alpha1.CnsVolumePolicySync {
	h.t.Helper()
	out := &policysyncv1alpha1.CnsVolumePolicySync{}
	require.NoError(h.t, h.ctrlClient.Get(context.Background(), apitypes.NamespacedName{Name: name}, out))
	return out
}

func (h *testHarness) listItems(syncUID string) []policysyncv1alpha1.CnsVolumePolicySyncItem {
	h.t.Helper()
	list := &policysyncv1alpha1.CnsVolumePolicySyncItemList{}
	require.NoError(h.t, h.ctrlClient.List(context.Background(), list,
		client.MatchingLabels{policysyncv1alpha1.LabelSyncUID: syncUID}))
	return list.Items
}

func assertSummaryInvariant(t *testing.T, s policysyncv1alpha1.SyncSummary) {
	t.Helper()
	assert.Equal(t, s.Scanned, s.InSync+s.Planned+s.InProgress+s.Succeeded+s.Failed+s.Skipped+s.Unresolved,
		"scanned must equal sum of all buckets: %+v", s)
}

func TestDryRunSweepAllVolumes(t *testing.T) {
	pvcDrift, pvDrift := makeBoundPair("ns-a", "pvc-drift", "uid-drift", "pv-drift", "vol-drift", "")
	pvcSync, pvSync := makeBoundPair("ns-a", "pvc-sync", "uid-sync", "pv-sync", "vol-sync", "")
	pvcVKS, pvVKS := makeBoundPair("ns-a", "pvc-vks", "uid-vks", "pv-vks", "vol-vks", "")
	pvcVKS.Labels = map[string]string{"vks-1/TKGService": "gc-uid-1"}

	syncCR := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "dry-run-1", UID: "sync-uid-dry"},
		Spec:       policysyncv1alpha1.CnsVolumePolicySyncSpec{DryRun: true, AllVolumes: true},
	}

	h := newTestHarness(t,
		[]runtime.Object{pvcDrift, pvDrift, pvcSync, pvSync, pvcVKS, pvVKS},
		[]client.Object{syncCR},
		[]cnstypes.CnsVolume{
			makeBlockCNSVol("vol-drift", "policy-b"),
			makeBlockCNSVol("vol-sync", "policy-a"),
			makeBlockCNSVol("vol-vks", "policy-b"),
		},
	)

	// Reconcile 1 adds finalizer; Reconcile 2 scans and completes dry run.
	res, err := h.reconcile("dry-run-1")
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter)

	_, err = h.reconcile("dry-run-1")
	require.NoError(t, err)

	got := h.getSync("dry-run-1")
	assert.Equal(t, policysyncv1alpha1.SyncPhaseCompleted, got.Status.Phase)
	assert.True(t, meta.IsStatusConditionTrue(got.Status.Conditions, policysyncv1alpha1.ConditionScanComplete))
	assert.True(t, meta.IsStatusConditionTrue(got.Status.Conditions, policysyncv1alpha1.ConditionReady))
	assert.Equal(t, int32(3), got.Status.Summary.Scanned)
	assert.Equal(t, int32(1), got.Status.Summary.InSync)
	assert.Equal(t, int32(1), got.Status.Summary.Planned)
	assert.Equal(t, int32(1), got.Status.Summary.Skipped)
	assertSummaryInvariant(t, got.Status.Summary)
	require.Len(t, got.Status.GuestClusters, 1)
	assert.Equal(t, "vks-1", got.Status.GuestClusters[0].Name)
	assert.Equal(t, int32(1), got.Status.GuestClusters[0].Skipped)

	// Dry run must NOT patch any PVC.
	gotPVC, err := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").Get(
		context.Background(), "pvc-drift", metav1.GetOptions{})
	require.NoError(t, err)
	assert.Nil(t, gotPVC.Spec.VolumeAttributesClassName)
	assert.Empty(t, gotPVC.Annotations[common.AnnVolumePolicySync])
}

func markClassHostLocal(h *testHarness, class client.Object) {
	h.t.Helper()
	ctx := context.Background()
	require.NoError(h.t, h.ctrlClient.Get(ctx, client.ObjectKeyFromObject(class), class))
	annotations := class.GetAnnotations()
	if annotations == nil {
		annotations = make(map[string]string)
	}
	annotations[common.AnnHostLocalPolicy] = "true"
	class.SetAnnotations(annotations)
	require.NoError(h.t, h.ctrlClient.Update(ctx, class))
}

func TestDryRunHostLocalPolicies(t *testing.T) {
	for _, tc := range []struct {
		name        string
		previousVAC string
		class       client.Object
		wantSkipped bool
	}{
		{
			name: "host-local source StorageClass", wantSkipped: true,
			class: &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "sc-a"}},
		},
		{
			name: "host-local source VAC", previousVAC: "vac-a", wantSkipped: true,
			class: &storagev1.VolumeAttributesClass{ObjectMeta: metav1.ObjectMeta{Name: "vac-a"}},
		},
		{
			name: "host-local target VAC", previousVAC: "vac-a", wantSkipped: true,
			class: &storagev1.VolumeAttributesClass{ObjectMeta: metav1.ObjectMeta{Name: "vac-b"}},
		},
		{
			name: "source VAC takes precedence over host-local StorageClass", previousVAC: "vac-a",
			class: &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "sc-a"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc, pv := makeBoundPair("ns-a", "data", "pvc-uid", "sv-pv", "vol-1", tc.previousVAC)
			sweep := &policysyncv1alpha1.CnsVolumePolicySync{
				ObjectMeta: metav1.ObjectMeta{Name: "dry-run", UID: "dry-run-uid",
					Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer}},
				Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{DryRun: true, AllVolumes: true},
			}
			h := newTestHarness(t, []runtime.Object{pvc, pv}, []client.Object{sweep},
				[]cnstypes.CnsVolume{makeBlockCNSVol("vol-1", "policy-b")})
			markClassHostLocal(h, tc.class)
			_, err := h.reconcile(sweep.Name)
			require.NoError(t, err)
			items := h.listItems(string(sweep.UID))
			require.Len(t, items, 1)
			if tc.wantSkipped {
				assert.Equal(t, policysyncv1alpha1.VolumeSyncStateSkipped, items[0].Status.State)
				assert.Equal(t, policysyncv1alpha1.ReasonHostLocalPolicy, items[0].Status.Reason)
			} else {
				assert.Equal(t, policysyncv1alpha1.VolumeSyncStatePlanned, items[0].Status.State)
			}
		})
	}
}

func TestDryRunRecognizesGuestMetadataWithoutPVCMarkers(t *testing.T) {
	pvc, pv := makeBoundPair("ns-a", "data", "pvc-uid", "sv-pv", "vol-1", "")
	sweep := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "dry-run", UID: "dry-run-uid",
			Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer}},
		Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{DryRun: true, AllVolumes: true},
	}
	guestPV := &metadatav1alpha1.CnsVolumeMetadata{
		ObjectMeta: metav1.ObjectMeta{Name: "guest-uid-pv-uid", Namespace: pvc.Namespace},
		Spec: metadatav1alpha1.CnsVolumeMetadataSpec{
			GuestClusterID: "guest-uid",
			EntityType:     metadatav1alpha1.CnsOperatorEntityTypePV,
			VolumeNames:    []string{pvc.Name},
		},
	}
	h := newTestHarness(t, []runtime.Object{pvc, pv}, []client.Object{sweep, guestPV},
		[]cnstypes.CnsVolume{makeBlockCNSVol("vol-1", "policy-b")})
	_, err := h.reconcile(sweep.Name)
	require.NoError(t, err)
	items := h.listItems(string(sweep.UID))
	require.Len(t, items, 1)
	assert.Equal(t, policysyncv1alpha1.VolumeSyncStateSkipped, items[0].Status.State)
	assert.Equal(t, policysyncv1alpha1.ReasonGuestClusterUnavailable, items[0].Status.Reason)
}

func TestScopedVolumeIDsAndUnmatched(t *testing.T) {
	pvc1, pv1 := makeBoundPair("ns-a", "pvc-1", "uid-1", "pv-1", "Vol-Match-1", "")
	pvc2, pv2 := makeBoundPair("ns-a", "pvc-2", "uid-2", "pv-2", "vol-untouched", "")

	syncCR := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "scoped-1", UID: "sync-uid-scoped"},
		Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{
			DryRun: true,
			VolumeIDs: []string{
				"VOL-MATCH-1",
				"vol-match-1", // duplicate in different case
				"vol-unknown-1",
			},
		},
	}

	h := newTestHarness(t,
		[]runtime.Object{pvc1, pv1, pvc2, pv2},
		[]client.Object{syncCR},
		[]cnstypes.CnsVolume{
			makeBlockCNSVol("vol-match-1", "policy-b"),
			makeBlockCNSVol("vol-untouched", "policy-b"),
		},
	)

	_, err := h.reconcile("scoped-1")
	require.NoError(t, err)
	_, err = h.reconcile("scoped-1")
	require.NoError(t, err)

	got := h.getSync("scoped-1")
	assert.Equal(t, policysyncv1alpha1.SyncPhaseCompleted, got.Status.Phase)
	assert.Equal(t, int32(1), got.Status.Summary.Scanned)
	assert.Equal(t, int32(1), got.Status.Summary.Planned)
	assert.Equal(t, int32(1), got.Status.Summary.Unmatched)
	assert.Equal(t, []string{"vol-unknown-1"}, got.Status.UnmatchedVolumeIDs)
	assertSummaryInvariant(t, got.Status.Summary)

	// CNS must only have been queried for the matched volume (never cluster-wide and never unknown ID).
	assert.Equal(t, 0, h.volMgr.clusterQueries)
	assert.Equal(t, []string{"Vol-Match-1"}, h.volMgr.queriedVolumeIDs)
	// PVC outside volumeIDs gets no item.
	items := h.listItems("sync-uid-scoped")
	require.Len(t, items, 1)
	assert.Equal(t, "pvc-1", items[0].Spec.PVCName)
}

func TestModifyWindowAndFullLifecycle(t *testing.T) {
	var k8sObjs []runtime.Object
	var cnsVols []cnstypes.CnsVolume
	for i := 1; i <= 4; i++ {
		pvc, pv := makeBoundPair("ns-a", fmt.Sprintf("pvc-%d", i), fmt.Sprintf("uid-%d", i),
			fmt.Sprintf("pv-%d", i), fmt.Sprintf("vol-%d", i), "")
		k8sObjs = append(k8sObjs, pvc, pv)
		cnsVols = append(cnsVols, makeBlockCNSVol(fmt.Sprintf("vol-%d", i), "policy-b"))
	}

	syncCR := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "window-sweep", UID: "sync-uid-win"},
		Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{
			AllVolumes:                 true,
			MaxConcurrentModifications: 2,
		},
	}

	h := newTestHarness(t, k8sObjs, []client.Object{syncCR}, cnsVols)

	// Add finalizer, then scan + start first 2 items.
	_, err := h.reconcile("window-sweep")
	require.NoError(t, err)
	_, err = h.reconcile("window-sweep")
	require.NoError(t, err)

	// A subsequent reconcile sees the item writes while the PVC informer still shows
	// the pre-patch PVCs. Neither active item should release its slot.
	pvcLister := h.reconciler.pvcLister
	stalePVCs := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	for _, obj := range k8sObjs {
		if pvc, ok := obj.(*corev1.PersistentVolumeClaim); ok {
			require.NoError(t, stalePVCs.Add(pvc))
		}
	}
	h.reconciler.pvcLister = corelisters.NewPersistentVolumeClaimLister(stalePVCs)
	_, err = h.reconcile("window-sweep")
	require.NoError(t, err)
	h.reconciler.pvcLister = pvcLister

	got := h.getSync("window-sweep")
	assert.Equal(t, policysyncv1alpha1.SyncPhaseModifying, got.Status.Phase)
	assert.Equal(t, int32(2), got.Status.Summary.InProgress)
	assert.Equal(t, int32(2), got.Status.Summary.Planned)
	assertSummaryInvariant(t, got.Status.Summary)

	// Verify pvc-1 and pvc-2 were patched, while pvc-3 and pvc-4 remain untouched.
	for _, name := range []string{"pvc-1", "pvc-2"} {
		p, getErr := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").Get(context.Background(), name, metav1.GetOptions{})
		require.NoError(t, getErr)
		require.NotNil(t, p.Spec.VolumeAttributesClassName)
		assert.Equal(t, "vac-b", *p.Spec.VolumeAttributesClassName)
		assert.Empty(t, p.Annotations)
		assert.Empty(t, p.Labels)

		// Simulate csi-resizer completing the modification.
		p.Status.CurrentVolumeAttributesClassName = strPtr("vac-b")
		p.Status.ModifyVolumeStatus = nil
		_, err = h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").UpdateStatus(
			context.Background(), p, metav1.UpdateOptions{})
		require.NoError(t, err)
	}
	p3, err := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").Get(
		context.Background(), "pvc-3", metav1.GetOptions{})
	require.NoError(t, err)
	assert.Nil(t, p3.Spec.VolumeAttributesClassName)

	// Wait briefly for fake informer cache to observe status updates on pvc-1/pvc-2.
	require.Eventually(t, func() bool {
		p, getErr := h.reconciler.pvcLister.PersistentVolumeClaims("ns-a").Get("pvc-2")
		return getErr == nil && p.Status.CurrentVolumeAttributesClassName != nil &&
			*p.Status.CurrentVolumeAttributesClassName == "vac-b"
	}, 2*time.Second, 10*time.Millisecond)

	// Next reconcile marks pvc-1/pvc-2 Succeeded and immediately starts pvc-3/pvc-4.
	_, err = h.reconcile("window-sweep")
	require.NoError(t, err)
	got = h.getSync("window-sweep")
	assert.Equal(t, int32(2), got.Status.Summary.Succeeded)
	assert.Equal(t, int32(2), got.Status.Summary.InProgress)
	assert.Equal(t, int32(0), got.Status.Summary.Planned)

	// Complete pvc-3 and pvc-4.
	for _, name := range []string{"pvc-3", "pvc-4"} {
		p, getErr := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").Get(
			context.Background(), name, metav1.GetOptions{})
		require.NoError(t, getErr)
		p.Status.CurrentVolumeAttributesClassName = strPtr("vac-b")
		_, err = h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").UpdateStatus(
			context.Background(), p, metav1.UpdateOptions{})
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool {
		p, getErr := h.reconciler.pvcLister.PersistentVolumeClaims("ns-a").Get("pvc-4")
		return getErr == nil && p.Status.CurrentVolumeAttributesClassName != nil &&
			*p.Status.CurrentVolumeAttributesClassName == "vac-b"
	}, 2*time.Second, 10*time.Millisecond)

	_, err = h.reconcile("window-sweep")
	require.NoError(t, err)
	got = h.getSync("window-sweep")
	assert.Equal(t, policysyncv1alpha1.SyncPhaseCompleted, got.Status.Phase)
	assert.Equal(t, int32(4), got.Status.Summary.Succeeded)
	assert.Equal(t, int32(0), got.Status.Summary.InProgress)
	assertSummaryInvariant(t, got.Status.Summary)

	// Verify item state labels match status.state on every item.
	for _, it := range h.listItems("sync-uid-win") {
		assert.Equal(t, string(it.Status.State), it.Labels[policysyncv1alpha1.LabelState])
		assert.False(t, it.Status.LastTransitionTime.IsZero())
	}
}

func TestRecheckRacesBeforePatch(t *testing.T) {
	tests := []struct {
		name            string
		useStorageClass bool
		mutate          func(h *testHarness, pvc *corev1.PersistentVolumeClaim)
		wantReason      string
	}{
		{
			name: "source StorageClass is marked host-local after scan", useStorageClass: true,
			mutate: func(h *testHarness, _ *corev1.PersistentVolumeClaim) {
				markClassHostLocal(h, &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "sc-a"}})
			},
			wantReason: policysyncv1alpha1.ReasonHostLocalPolicy,
		},
		{
			name: "source VAC is marked host-local after scan",
			mutate: func(h *testHarness, _ *corev1.PersistentVolumeClaim) {
				markClassHostLocal(h, &storagev1.VolumeAttributesClass{ObjectMeta: metav1.ObjectMeta{Name: "vac-a"}})
			},
			wantReason: policysyncv1alpha1.ReasonHostLocalPolicy,
		},
		{
			name: "target VAC is marked host-local after scan",
			mutate: func(h *testHarness, _ *corev1.PersistentVolumeClaim) {
				markClassHostLocal(h, &storagev1.VolumeAttributesClass{ObjectMeta: metav1.ObjectMeta{Name: "vac-b"}})
			},
			wantReason: policysyncv1alpha1.ReasonHostLocalPolicy,
		},
		{
			name: "PVC becomes attached before the VolumeAttachment informer sees it",
			mutate: func(h *testHarness, _ *corev1.PersistentVolumeClaim) {
				_, err := h.k8sClient.StorageV1().VolumeAttachments().Create(context.Background(), &storagev1.VolumeAttachment{
					ObjectMeta: metav1.ObjectMeta{Name: "va-race"},
					Spec: storagev1.VolumeAttachmentSpec{
						Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: strPtr("pv-1")},
					},
					Status: storagev1.VolumeAttachmentStatus{Attached: true},
				}, metav1.CreateOptions{})
				require.NoError(t, err)
				h.reconciler.vaLister = storagelisters.NewVolumeAttachmentLister(
					cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{}))
			},
			wantReason: policysyncv1alpha1.ReasonAttached,
		},
		{
			name: "PVC edited to target VAC counts as AlreadyInSync not PVCChanged",
			mutate: func(h *testHarness, pvc *corev1.PersistentVolumeClaim) {
				pvc.Spec.VolumeAttributesClassName = strPtr("vac-b")
				_, err := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").Update(
					context.Background(), pvc, metav1.UpdateOptions{})
				require.NoError(t, err)
			},
			wantReason: policysyncv1alpha1.ReasonAlreadyInSync,
		},
		{
			name: "CNS policy reverted back to PVC policy counts as AlreadyInSync",
			mutate: func(h *testHarness, _ *corev1.PersistentVolumeClaim) {
				h.volMgr.volumesByID["vol-1"] = makeBlockCNSVol("vol-1", "policy-a")
			},
			wantReason: policysyncv1alpha1.ReasonAlreadyInSync,
		},
		{
			name: "SPC starts covering PVC",
			mutate: func(h *testHarness, _ *corev1.PersistentVolumeClaim) {
				spc := &unstructured.Unstructured{
					Object: map[string]interface{}{
						"apiVersion": apigate.StoragePolicyChangesGVR.GroupVersion().String(),
						"kind":       "StoragePolicyChange",
						"metadata":   map[string]interface{}{"name": "spc-race", "namespace": "ns-a"},
						"spec": map[string]interface{}{
							"volumes": []interface{}{map[string]interface{}{"name": "pvc-1"}},
						},
					},
				}
				_, err := h.dynClient.Resource(apigate.StoragePolicyChangesGVR).Namespace("ns-a").Create(
					context.Background(), spc, metav1.CreateOptions{})
				require.NoError(t, err)
				// The SPC is committed but the informer has not received its event.
				h.reconciler.spcTracker.indexer = cache.NewIndexer(cache.MetaNamespaceKeyFunc,
					cache.Indexers{spcByPVCIndex: indexSPCByPVC})
			},
			wantReason: policysyncv1alpha1.ReasonManagedByStoragePolicyChange,
		},
		{
			name: "registered guest volume before PVC markers are backfilled",
			mutate: func(h *testHarness, pvc *corev1.PersistentVolumeClaim) {
				require.NoError(t, h.ctrlClient.Create(context.Background(), &metadatav1alpha1.CnsVolumeMetadata{
					ObjectMeta: metav1.ObjectMeta{Name: "guest-uid-pv-uid", Namespace: pvc.Namespace},
					Spec: metadatav1alpha1.CnsVolumeMetadataSpec{
						GuestClusterID: "guest-uid",
						EntityType:     metadatav1alpha1.CnsOperatorEntityTypePV,
						VolumeNames:    []string{pvc.Name},
					},
				}))
			},
			wantReason: policysyncv1alpha1.ReasonGuestClusterUnavailable,
		},
		{
			name: "target policy is removed from the namespace",
			mutate: func(h *testHarness, pvc *corev1.PersistentVolumeClaim) {
				require.NoError(t, h.ctrlClient.Delete(context.Background(), &storagepolicyv1alpha3.StoragePolicyQuota{
					ObjectMeta: metav1.ObjectMeta{Name: "spq-b", Namespace: pvc.Namespace},
				}))
			},
			wantReason: policysyncv1alpha1.ReasonPolicyNotAssignedToNamespace,
		},
		{
			name: "live PV no longer points at scanned volume",
			mutate: func(h *testHarness, pvc *corev1.PersistentVolumeClaim) {
				ctx := context.Background()
				pvs := h.k8sClient.CoreV1().PersistentVolumes()
				require.NoError(t, pvs.Delete(ctx, pvc.Spec.VolumeName, metav1.DeleteOptions{}))
				_, replacement := makeBoundPair(pvc.Namespace, pvc.Name, string(pvc.UID), pvc.Spec.VolumeName, "vol-other", "vac-a")
				_, err := pvs.Create(ctx, replacement, metav1.CreateOptions{})
				require.NoError(t, err)
			},
			wantReason: policysyncv1alpha1.ReasonPVCChanged,
		},
		{
			name: "ModifyInProgress starts before patch",
			mutate: func(h *testHarness, pvc *corev1.PersistentVolumeClaim) {
				pvc.Status.ModifyVolumeStatus = &corev1.ModifyVolumeStatus{
					Status: corev1.PersistentVolumeClaimModifyVolumePending,
				}
				_, err := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").UpdateStatus(
					context.Background(), pvc, metav1.UpdateOptions{})
				require.NoError(t, err)
			},
			wantReason: policysyncv1alpha1.ReasonModifyInProgress,
		},
		{
			name: "requested VAC differs from current VAC before ModifyVolumeStatus is set",
			mutate: func(h *testHarness, pvc *corev1.PersistentVolumeClaim) {
				pvc.Status.CurrentVolumeAttributesClassName = strPtr("vac-b")
				_, err := h.k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).UpdateStatus(
					context.Background(), pvc, metav1.UpdateOptions{})
				require.NoError(t, err)
			},
			wantReason: policysyncv1alpha1.ReasonModifyInProgress,
		},
		{
			name: "target VAC is recreated with a different storage policy",
			mutate: func(h *testHarness, _ *corev1.PersistentVolumeClaim) {
				ctx := context.Background()
				vac := &storagev1.VolumeAttributesClass{ObjectMeta: metav1.ObjectMeta{Name: "vac-b"}}
				require.NoError(t, h.ctrlClient.Delete(ctx, vac))
				vac.DriverName = common.VSphereCSIDriverName
				vac.Parameters = map[string]string{"storagePolicyID": "policy-c"}
				require.NoError(t, h.ctrlClient.Create(ctx, vac))
			},
			wantReason: policysyncv1alpha1.ReasonTargetVACChanged,
		},
		{
			name: "target VAC is deleted",
			mutate: func(h *testHarness, _ *corev1.PersistentVolumeClaim) {
				vac := &storagev1.VolumeAttributesClass{ObjectMeta: metav1.ObjectMeta{Name: "vac-b"}}
				require.NoError(t, h.ctrlClient.Delete(context.Background(), vac))
			},
			wantReason: policysyncv1alpha1.ReasonTargetVACChanged,
		},
		{
			name: "guest cluster annotation is backfilled",
			mutate: func(h *testHarness, pvc *corev1.PersistentVolumeClaim) {
				pvc.Annotations = map[string]string{common.AnnKeyGuestClusterPvc: `{"clusterName":"vks-1"}`}
				_, err := h.k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Update(
					context.Background(), pvc, metav1.UpdateOptions{})
				require.NoError(t, err)
			},
			wantReason: policysyncv1alpha1.ReasonGuestClusterUnavailable,
		},
		{
			name: "PVC becomes a VM-owned disk",
			mutate: func(h *testHarness, pvc *corev1.PersistentVolumeClaim) {
				pvc.OwnerReferences = []metav1.OwnerReference{{Kind: common.OwnerKindVirtualMachine, Name: "vm-1"}}
				_, err := h.k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Update(
					context.Background(), pvc, metav1.UpdateOptions{})
				require.NoError(t, err)
			},
			wantReason: policysyncv1alpha1.ReasonVKSNodeVolume,
		},
		{
			name: "DevOps VAC edit before ModifyVolumeStatus is set -> PVCChanged",
			mutate: func(h *testHarness, pvc *corev1.PersistentVolumeClaim) {
				pvc.Spec.VolumeAttributesClassName = strPtr("vac-other")
				_, err := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").Update(
					context.Background(), pvc, metav1.UpdateOptions{})
				require.NoError(t, err)
			},
			wantReason: policysyncv1alpha1.ReasonPVCChanged,
		},
		{
			name: "CNS policy changes to a third policy -> CNSPolicyChanged (via QueryVolume fallback)",
			mutate: func(h *testHarness, _ *corev1.PersistentVolumeClaim) {
				h.volMgr.useQueryFallback = true
				h.volMgr.volumesByID["vol-1"] = makeBlockCNSVol("vol-1", "policy-c")
			},
			wantReason: policysyncv1alpha1.ReasonCNSPolicyChanged,
		},
		{
			name: "PVC deleted before patch -> PVCDeleted",
			mutate: func(h *testHarness, _ *corev1.PersistentVolumeClaim) {
				require.NoError(t, h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").Delete(
					context.Background(), "pvc-1", metav1.DeleteOptions{}))
			},
			wantReason: policysyncv1alpha1.ReasonPVCDeleted,
		},
		{
			name: "PVC deleted and recreated with new UID -> PVCReplaced",
			mutate: func(h *testHarness, pvc *corev1.PersistentVolumeClaim) {
				require.NoError(t, h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").Delete(
					context.Background(), "pvc-1", metav1.DeleteOptions{}))
				recreated := pvc.DeepCopy()
				recreated.UID = "uid-new"
				_, err := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").Create(
					context.Background(), recreated, metav1.CreateOptions{})
				require.NoError(t, err)
			},
			wantReason: policysyncv1alpha1.ReasonPVCReplaced,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			previousVAC := "vac-a"
			if tc.useStorageClass {
				previousVAC = ""
			}
			pvc, pv := makeBoundPair("ns-a", "pvc-1", "uid-1", "pv-1", "vol-1", previousVAC)
			syncCR := &policysyncv1alpha1.CnsVolumePolicySync{
				ObjectMeta: metav1.ObjectMeta{
					Name:       "race-sweep",
					UID:        "sync-uid-race",
					Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
				},
				Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true},
				Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
					Phase:   policysyncv1alpha1.SyncPhaseModifying,
					Summary: policysyncv1alpha1.SyncSummary{Scanned: 1},
					Conditions: []metav1.Condition{{
						Type:   policysyncv1alpha1.ConditionScanComplete,
						Status: metav1.ConditionTrue,
						Reason: policysyncv1alpha1.ReasonScanned,
					}},
				},
			}
			item := &policysyncv1alpha1.CnsVolumePolicySyncItem{
				ObjectMeta: metav1.ObjectMeta{
					Name:      policysyncv1alpha1.ItemName("sync-uid-race", "uid-1"),
					Namespace: "ns-a",
					Labels: map[string]string{
						policysyncv1alpha1.LabelSync:    "race-sweep",
						policysyncv1alpha1.LabelSyncUID: "sync-uid-race",
						policysyncv1alpha1.LabelState:   string(policysyncv1alpha1.VolumeSyncStatePlanned),
					},
				},
				Spec: policysyncv1alpha1.CnsVolumePolicySyncItemSpec{
					SyncName:            "race-sweep",
					SyncUID:             "sync-uid-race",
					PVCName:             "pvc-1",
					PVCUID:              "uid-1",
					VolumeID:            "vol-1",
					FromStoragePolicyID: "policy-a",
					ToStoragePolicyID:   "policy-b",
					PreviousVAC:         previousVAC,
					TargetVAC:           "vac-b",
				},
				Status: policysyncv1alpha1.CnsVolumePolicySyncItemStatus{
					State:              policysyncv1alpha1.VolumeSyncStatePlanned,
					LastTransitionTime: metav1.Now(),
				},
			}

			h := newTestHarness(t,
				[]runtime.Object{pvc, pv},
				[]client.Object{syncCR, item},
				[]cnstypes.CnsVolume{makeBlockCNSVol("vol-1", "policy-b")},
			)

			// Run the mutation between scan and modify.
			tc.mutate(h, pvc.DeepCopy())

			_, err := h.reconcile("race-sweep")
			require.NoError(t, err)

			items := h.listItems("sync-uid-race")
			require.Len(t, items, 1)
			assert.Equal(t, policysyncv1alpha1.VolumeSyncStateSkipped, items[0].Status.State)
			assert.Equal(t, tc.wantReason, items[0].Status.Reason)
			assert.Equal(t, string(policysyncv1alpha1.VolumeSyncStateSkipped), items[0].Labels[policysyncv1alpha1.LabelState])
			for _, action := range h.k8sClient.Actions() {
				assert.False(t, action.Matches("patch", "persistentvolumeclaims"))
			}
		})
	}
}

func TestPatchErrorsAndConflictHandling(t *testing.T) {
	setupModifying := func(t *testing.T) *testHarness {
		pvc, pv := makeBoundPair("ns-a", "pvc-1", "uid-1", "pv-1", "vol-1", "")
		syncCR := &policysyncv1alpha1.CnsVolumePolicySync{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "err-sweep",
				UID:        "sync-uid-err",
				Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true},
			Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
				Phase:   policysyncv1alpha1.SyncPhaseModifying,
				Summary: policysyncv1alpha1.SyncSummary{Scanned: 1},
				Conditions: []metav1.Condition{{
					Type:   policysyncv1alpha1.ConditionScanComplete,
					Status: metav1.ConditionTrue,
					Reason: policysyncv1alpha1.ReasonScanned,
				}},
			},
		}
		item := &policysyncv1alpha1.CnsVolumePolicySyncItem{
			ObjectMeta: metav1.ObjectMeta{
				Name:      policysyncv1alpha1.ItemName("sync-uid-err", "uid-1"),
				Namespace: "ns-a",
				Labels: map[string]string{
					policysyncv1alpha1.LabelSync:    "err-sweep",
					policysyncv1alpha1.LabelSyncUID: "sync-uid-err",
					policysyncv1alpha1.LabelState:   string(policysyncv1alpha1.VolumeSyncStatePlanned),
				},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncItemSpec{
				SyncName:            "err-sweep",
				SyncUID:             "sync-uid-err",
				PVCName:             "pvc-1",
				PVCUID:              "uid-1",
				VolumeID:            "vol-1",
				FromStoragePolicyID: "policy-a",
				ToStoragePolicyID:   "policy-b",
				TargetVAC:           "vac-b",
			},
			Status: policysyncv1alpha1.CnsVolumePolicySyncItemStatus{
				State:              policysyncv1alpha1.VolumeSyncStatePlanned,
				LastTransitionTime: metav1.Now(),
			},
		}
		return newTestHarness(t,
			[]runtime.Object{pvc, pv},
			[]client.Object{syncCR, item},
			[]cnstypes.CnsVolume{makeBlockCNSVol("vol-1", "policy-b")},
		)
	}

	t.Run("409 conflict on unrelated update retries with a fresh version and original deadline", func(t *testing.T) {
		h := setupModifying(t)
		initialTime := h.currentTime
		gvr := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
		var versions []string
		h.k8sClient.PrependReactor("patch", gvr.Resource,
			func(action k8stesting.Action) (bool, runtime.Object, error) {
				patch := action.(k8stesting.PatchAction)
				var body struct {
					Metadata struct {
						ResourceVersion string `json:"resourceVersion"`
					} `json:"metadata"`
				}
				require.NoError(t, json.Unmarshal(patch.GetPatch(), &body))
				versions = append(versions, body.Metadata.ResourceVersion)
				if len(versions) == 1 {
					obj, err := h.k8sClient.Tracker().Get(gvr, "ns-a", patch.GetName())
					require.NoError(t, err)
					pvc := obj.(*corev1.PersistentVolumeClaim)
					pvc.ResourceVersion = "2"
					pvc.Annotations = map[string]string{"example.com/owner": "other-writer"}
					require.NoError(t, h.k8sClient.Tracker().Update(gvr, pvc, pvc.Namespace))
					h.currentTime = h.currentTime.Add(time.Minute)
					return true, nil, apierrors.NewConflict(gvr.GroupResource(), pvc.Name, errors.New("rv mismatch"))
				}
				return false, nil, nil
			})
		_, err := h.reconcile("err-sweep")
		require.NoError(t, err)
		assert.Equal(t, []string{"1", "2"}, versions)
		items := h.listItems("sync-uid-err")
		require.Len(t, items, 1)
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStateInProgress, items[0].Status.State)
		assert.Equal(t, "2", items[0].Annotations[patchResourceVersionAnnotation])
		require.NotNil(t, items[0].Status.ModifyRequestedTime)
		assert.True(t, initialTime.Equal(items[0].Status.ModifyRequestedTime.Time))
	})

	t.Run("409 conflict after DevOps edit re-checks and skips as PVCChanged", func(t *testing.T) {
		h := setupModifying(t)
		pvcGVR := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
		h.k8sClient.PrependReactor("patch", "persistentvolumeclaims",
			func(_ k8stesting.Action) (bool, runtime.Object, error) {
				// Use Tracker() directly inside a fake reactor to avoid re-entering Fake.Invokes lock.
				obj, getErr := h.k8sClient.Tracker().Get(pvcGVR, "ns-a", "pvc-1")
				if getErr == nil {
					p := obj.(*corev1.PersistentVolumeClaim).DeepCopy()
					p.Spec.VolumeAttributesClassName = strPtr("vac-devops")
					_ = h.k8sClient.Tracker().Update(pvcGVR, p, "ns-a")
				}
				return true, nil, apierrors.NewConflict(
					schema.GroupResource{Resource: "persistentvolumeclaims"}, "pvc-1", errors.New("rv mismatch"))
			})
		_, err := h.reconcile("err-sweep")
		require.NoError(t, err)
		items := h.listItems("sync-uid-err")
		require.Len(t, items, 1)
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStateSkipped, items[0].Status.State)
		assert.Equal(t, policysyncv1alpha1.ReasonPVCChanged, items[0].Status.Reason)
	})

	t.Run("3 consecutive 409 conflicts fail with PatchFailed", func(t *testing.T) {
		h := setupModifying(t)
		attempts := 0
		h.k8sClient.PrependReactor("patch", "persistentvolumeclaims",
			func(_ k8stesting.Action) (bool, runtime.Object, error) {
				attempts++
				return true, nil, apierrors.NewConflict(
					schema.GroupResource{Resource: "persistentvolumeclaims"}, "pvc-1", errors.New("rv mismatch"))
			})
		_, err := h.reconcile("err-sweep")
		require.NoError(t, err)
		assert.Equal(t, 3, attempts)
		items := h.listItems("sync-uid-err")
		require.Len(t, items, 1)
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStateFailed, items[0].Status.State)
		assert.Equal(t, policysyncv1alpha1.ReasonPatchFailed, items[0].Status.Reason)
	})

	t.Run("claim deleted during PATCH reports Unresolved/PVCDeleted", func(t *testing.T) {
		h := setupModifying(t)
		gvr := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
		h.k8sClient.PrependReactor("patch", gvr.Resource, func(action k8stesting.Action) (bool, runtime.Object, error) {
			name := action.(k8stesting.PatchAction).GetName()
			require.NoError(t, h.k8sClient.Tracker().Delete(gvr, "ns-a", name))
			return true, nil, apierrors.NewNotFound(gvr.GroupResource(), name)
		})
		_, err := h.reconcile("err-sweep")
		require.NoError(t, err)
		items := h.listItems("sync-uid-err")
		require.Len(t, items, 1)
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStateUnresolved, items[0].Status.State)
		assert.Equal(t, policysyncv1alpha1.ReasonPVCDeleted, items[0].Status.Reason)
	})

	t.Run("quota webhook 403 maps to QuotaExceeded and emits parent Warning Event", func(t *testing.T) {
		h := setupModifying(t)
		h.k8sClient.PrependReactor("patch", "persistentvolumeclaims",
			func(_ k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewForbidden(
					schema.GroupResource{Resource: "persistentvolumeclaims"}, "pvc-1",
					errors.New(`admission webhook "validate-quota-on-update.k8s.io" denied the request: insufficient storage quota`))
			})
		_, err := h.reconcile("err-sweep")
		require.NoError(t, err)
		items := h.listItems("sync-uid-err")
		require.Len(t, items, 1)
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStateFailed, items[0].Status.State)
		assert.Equal(t, policysyncv1alpha1.ReasonQuotaExceeded, items[0].Status.Reason)
		assert.Contains(t, items[0].Status.Message, "insufficient storage quota")

		// Confirm Warning Event on parent.
		var foundQuotaEvent bool
		for len(h.recorder.Events) > 0 {
			ev := <-h.recorder.Events
			if containsSubstr(ev, eventReasonQuotaExceeded) {
				foundQuotaEvent = true
			}
		}
		assert.True(t, foundQuotaEvent, "expected PolicySyncQuotaExceeded Warning Event on parent")
	})

	t.Run("non-quota 403 or 422 admission denial maps to non-retryable WebhookDenied", func(t *testing.T) {
		h := setupModifying(t)
		attempts := 0
		h.k8sClient.PrependReactor("patch", "persistentvolumeclaims",
			func(_ k8stesting.Action) (bool, runtime.Object, error) {
				attempts++
				return true, nil, &apierrors.StatusError{
					ErrStatus: metav1.Status{
						Status:  metav1.StatusFailure,
						Code:    http.StatusUnprocessableEntity,
						Reason:  metav1.StatusReasonInvalid,
						Message: `admission webhook "validation.csi.vsphere.vmware.com" denied the request: encryption mismatch`,
					},
				}
			})
		_, err := h.reconcile("err-sweep")
		require.NoError(t, err)
		assert.Equal(t, 1, attempts, "4xx webhook denials must not be retried")
		items := h.listItems("sync-uid-err")
		require.Len(t, items, 1)
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStateFailed, items[0].Status.State)
		assert.Equal(t, policysyncv1alpha1.ReasonWebhookDenied, items[0].Status.Reason)
	})
}

func containsSubstr(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexString(s, sub) >= 0)
}

func indexString(s, sub string) int {
	for i := 0; i <= len(s)-len(sub); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

func TestTrackingCrashResumeOvertakenInfeasibleAndStillWaiting(t *testing.T) {
	t.Run("crash before patch resumes at the recorded PVC version", func(t *testing.T) {
		pvc, pv := makeBoundPair("ns-a", "pvc-1", "uid-1", "pv-1", "vol-1", "vac-a")
		pvc.Annotations = map[string]string{"example.com/keep": "prior-value"}
		pvc.Labels = map[string]string{"example.com/keep": "prior-value"}
		now := metav1.NewTime(time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC))
		syncCR := &policysyncv1alpha1.CnsVolumePolicySync{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "resume-sweep",
				UID:        "sync-uid-res",
				Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true, ModifyWaitMinutes: 30},
			Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
				Phase:   policysyncv1alpha1.SyncPhaseModifying,
				Summary: policysyncv1alpha1.SyncSummary{Scanned: 1},
				Conditions: []metav1.Condition{{
					Type:   policysyncv1alpha1.ConditionScanComplete,
					Status: metav1.ConditionTrue,
					Reason: policysyncv1alpha1.ReasonScanned,
				}},
			},
		}
		item := &policysyncv1alpha1.CnsVolumePolicySyncItem{
			ObjectMeta: metav1.ObjectMeta{
				Name:        policysyncv1alpha1.ItemName("sync-uid-res", "uid-1"),
				Namespace:   "ns-a",
				Annotations: map[string]string{patchResourceVersionAnnotation: pvc.ResourceVersion},
				Labels: map[string]string{
					policysyncv1alpha1.LabelSync:    "resume-sweep",
					policysyncv1alpha1.LabelSyncUID: "sync-uid-res",
					policysyncv1alpha1.LabelState:   string(policysyncv1alpha1.VolumeSyncStateInProgress),
				},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncItemSpec{
				SyncName:            "resume-sweep",
				SyncUID:             "sync-uid-res",
				PVCName:             "pvc-1",
				PVCUID:              "uid-1",
				VolumeID:            "vol-1",
				FromStoragePolicyID: "policy-a",
				ToStoragePolicyID:   "policy-b",
				PreviousVAC:         "vac-a",
				TargetVAC:           "vac-b",
			},
			Status: policysyncv1alpha1.CnsVolumePolicySyncItemStatus{
				State:               policysyncv1alpha1.VolumeSyncStateInProgress,
				ModifyRequestedTime: &now,
				LastTransitionTime:  now,
			},
		}

		h := newTestHarness(t,
			[]runtime.Object{pvc, pv},
			[]client.Object{syncCR, item},
			[]cnstypes.CnsVolume{makeBlockCNSVol("vol-1", "policy-b")},
		)

		_, err := h.reconcile("resume-sweep")
		require.NoError(t, err)

		// Must NOT be Overtaken; PVC must now be patched to vac-b.
		items := h.listItems("sync-uid-res")
		require.Len(t, items, 1)
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStateInProgress, items[0].Status.State)
		gotPVC, err := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").Get(
			context.Background(), "pvc-1", metav1.GetOptions{})
		require.NoError(t, err)
		require.NotNil(t, gotPVC.Spec.VolumeAttributesClassName)
		assert.Equal(t, "vac-b", *gotPVC.Spec.VolumeAttributesClassName)
		assert.Equal(t, pvc.Annotations, gotPVC.Annotations)
		assert.Equal(t, pvc.Labels, gotPVC.Labels)
	})

	t.Run("Overtaken when another writer restores previous VAC after patch landed", func(t *testing.T) {
		pvc, pv := makeBoundPair("ns-a", "pvc-1", "uid-1", "pv-1", "vol-1", "vac-a")
		pvc.ResourceVersion = "3"
		now := metav1.NewTime(time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC))
		syncCR := &policysyncv1alpha1.CnsVolumePolicySync{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "overtake-sweep",
				UID:        "sync-uid-ov",
				Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true, ModifyWaitMinutes: 30},
			Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
				Phase:   policysyncv1alpha1.SyncPhaseModifying,
				Summary: policysyncv1alpha1.SyncSummary{Scanned: 1},
				Conditions: []metav1.Condition{{
					Type:   policysyncv1alpha1.ConditionScanComplete,
					Status: metav1.ConditionTrue,
					Reason: policysyncv1alpha1.ReasonScanned,
				}},
			},
		}
		item := &policysyncv1alpha1.CnsVolumePolicySyncItem{
			ObjectMeta: metav1.ObjectMeta{
				Name:        policysyncv1alpha1.ItemName("sync-uid-ov", "uid-1"),
				Namespace:   "ns-a",
				Annotations: map[string]string{patchResourceVersionAnnotation: "1"},
				Labels: map[string]string{
					policysyncv1alpha1.LabelSync:    "overtake-sweep",
					policysyncv1alpha1.LabelSyncUID: "sync-uid-ov",
					policysyncv1alpha1.LabelState:   string(policysyncv1alpha1.VolumeSyncStateInProgress),
				},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncItemSpec{
				SyncName: "overtake-sweep", SyncUID: "sync-uid-ov",
				PVCName: "pvc-1", PVCUID: "uid-1", VolumeID: "vol-1",
				PreviousVAC: "vac-a", TargetVAC: "vac-b",
			},
			Status: policysyncv1alpha1.CnsVolumePolicySyncItemStatus{
				State: policysyncv1alpha1.VolumeSyncStateInProgress, ModifyRequestedTime: &now, LastTransitionTime: now,
			},
		}

		h := newTestHarness(t, []runtime.Object{pvc, pv}, []client.Object{syncCR, item}, nil)
		_, err := h.reconcile("overtake-sweep")
		require.NoError(t, err)

		items := h.listItems("sync-uid-ov")
		require.Len(t, items, 1)
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStateUnresolved, items[0].Status.State)
		assert.Equal(t, policysyncv1alpha1.ReasonOvertaken, items[0].Status.Reason)
		assert.Contains(t, items[0].Status.Message, "vac-a")
	})

	t.Run("Infeasible ModifyVolumeStatus transitions to Failed/Infeasible", func(t *testing.T) {
		pvc, pv := makeBoundPair("ns-a", "pvc-1", "uid-1", "pv-1", "vol-1", "vac-a")
		pvc.Spec.VolumeAttributesClassName = strPtr("vac-b")
		pvc.Status.ModifyVolumeStatus = &corev1.ModifyVolumeStatus{
			Status:                          corev1.PersistentVolumeClaimModifyVolumeInfeasible,
			TargetVolumeAttributesClassName: "vac-b",
		}
		pvc.Status.Conditions = []corev1.PersistentVolumeClaimCondition{{
			Type:    pvcConditionModifyVolumeError,
			Status:  corev1.ConditionTrue,
			Message: "policy incompatible with datastore",
		}}
		now := metav1.NewTime(time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC))
		syncCR := &policysyncv1alpha1.CnsVolumePolicySync{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "inf-sweep",
				UID:        "sync-uid-inf",
				Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true},
			Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
				Phase:   policysyncv1alpha1.SyncPhaseModifying,
				Summary: policysyncv1alpha1.SyncSummary{Scanned: 1},
				Conditions: []metav1.Condition{{
					Type:   policysyncv1alpha1.ConditionScanComplete,
					Status: metav1.ConditionTrue,
					Reason: policysyncv1alpha1.ReasonScanned,
				}},
			},
		}
		item := &policysyncv1alpha1.CnsVolumePolicySyncItem{
			ObjectMeta: metav1.ObjectMeta{
				Name:      policysyncv1alpha1.ItemName("sync-uid-inf", "uid-1"),
				Namespace: "ns-a",
				Labels: map[string]string{
					policysyncv1alpha1.LabelSync:    "inf-sweep",
					policysyncv1alpha1.LabelSyncUID: "sync-uid-inf",
					policysyncv1alpha1.LabelState:   string(policysyncv1alpha1.VolumeSyncStateInProgress),
				},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncItemSpec{
				SyncName: "inf-sweep", SyncUID: "sync-uid-inf",
				PVCName: "pvc-1", PVCUID: "uid-1", VolumeID: "vol-1",
				PreviousVAC: "vac-a", TargetVAC: "vac-b",
			},
			Status: policysyncv1alpha1.CnsVolumePolicySyncItemStatus{
				State: policysyncv1alpha1.VolumeSyncStateInProgress, ModifyRequestedTime: &now, LastTransitionTime: now,
			},
		}

		h := newTestHarness(t, []runtime.Object{pvc, pv}, []client.Object{syncCR, item}, nil)
		_, err := h.reconcile("inf-sweep")
		require.NoError(t, err)

		items := h.listItems("sync-uid-inf")
		require.Len(t, items, 1)
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStateFailed, items[0].Status.State)
		assert.Equal(t, policysyncv1alpha1.ReasonInfeasible, items[0].Status.Reason)
		assert.Equal(t, "policy incompatible with datastore", items[0].Status.Message)
		assert.Equal(t, policysyncv1alpha1.SyncPhaseCompleted, h.getSync("inf-sweep").Status.Phase)
	})

	t.Run("StillWaiting past modifyWaitMinutes frees slot and includes VolumeMigration detail", func(t *testing.T) {
		pvc1, pv1 := makeBoundPair("ns-a", "pvc-1", "uid-1", "pv-1", "vol-1", "")
		pvc1.Spec.VolumeAttributesClassName = strPtr("vac-b")
		pvc1.Annotations = map[string]string{
			common.AnnMigrationCRKind: common.MigrationCRKindVolume,
			common.AnnMigrationCRName: "vmig-1",
		}
		pvc1.Status.ModifyVolumeStatus = &corev1.ModifyVolumeStatus{
			Status:                          corev1.PersistentVolumeClaimModifyVolumeInProgress,
			TargetVolumeAttributesClassName: "vac-b",
		}

		pvc2, pv2 := makeBoundPair("ns-a", "pvc-2", "uid-2", "pv-2", "vol-2", "")

		reqTime := metav1.NewTime(time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC))
		syncCR := &policysyncv1alpha1.CnsVolumePolicySync{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "wait-sweep",
				UID:        "sync-uid-wait",
				Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{
				AllVolumes:                 true,
				MaxConcurrentModifications: 1,
				ModifyWaitMinutes:          5,
			},
			Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
				Phase:   policysyncv1alpha1.SyncPhaseModifying,
				Summary: policysyncv1alpha1.SyncSummary{Scanned: 2},
				Conditions: []metav1.Condition{{
					Type:   policysyncv1alpha1.ConditionScanComplete,
					Status: metav1.ConditionTrue,
					Reason: policysyncv1alpha1.ReasonScanned,
				}},
			},
		}
		item1 := &policysyncv1alpha1.CnsVolumePolicySyncItem{
			ObjectMeta: metav1.ObjectMeta{
				Name:      policysyncv1alpha1.ItemName("sync-uid-wait", "uid-1"),
				Namespace: "ns-a",
				Labels: map[string]string{
					policysyncv1alpha1.LabelSync:    "wait-sweep",
					policysyncv1alpha1.LabelSyncUID: "sync-uid-wait",
					policysyncv1alpha1.LabelState:   string(policysyncv1alpha1.VolumeSyncStateInProgress),
				},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncItemSpec{
				SyncName: "wait-sweep", SyncUID: "sync-uid-wait",
				PVCName: "pvc-1", PVCUID: "uid-1", VolumeID: "vol-1",
				FromStoragePolicyID: "policy-a", ToStoragePolicyID: "policy-b", TargetVAC: "vac-b",
			},
			Status: policysyncv1alpha1.CnsVolumePolicySyncItemStatus{
				State: policysyncv1alpha1.VolumeSyncStateInProgress, ModifyRequestedTime: &reqTime, LastTransitionTime: reqTime,
			},
		}
		item2 := &policysyncv1alpha1.CnsVolumePolicySyncItem{
			ObjectMeta: metav1.ObjectMeta{
				Name:      policysyncv1alpha1.ItemName("sync-uid-wait", "uid-2"),
				Namespace: "ns-a",
				Labels: map[string]string{
					policysyncv1alpha1.LabelSync:    "wait-sweep",
					policysyncv1alpha1.LabelSyncUID: "sync-uid-wait",
					policysyncv1alpha1.LabelState:   string(policysyncv1alpha1.VolumeSyncStatePlanned),
				},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncItemSpec{
				SyncName: "wait-sweep", SyncUID: "sync-uid-wait",
				PVCName: "pvc-2", PVCUID: "uid-2", VolumeID: "vol-2",
				FromStoragePolicyID: "policy-a", ToStoragePolicyID: "policy-b", TargetVAC: "vac-b",
			},
			Status: policysyncv1alpha1.CnsVolumePolicySyncItemStatus{
				State: policysyncv1alpha1.VolumeSyncStatePlanned, LastTransitionTime: reqTime,
			},
		}

		h := newTestHarness(t,
			[]runtime.Object{pvc1, pv1, pvc2, pv2},
			[]client.Object{syncCR, item1, item2},
			[]cnstypes.CnsVolume{makeBlockCNSVol("vol-2", "policy-b")},
		)

		vmig := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": apigate.VolumeMigrationsGVR.GroupVersion().String(),
				"kind":       common.MigrationCRKindVolume,
				"metadata":   map[string]interface{}{"name": "vmig-1", "namespace": "ns-a"},
				"status": map[string]interface{}{
					"conditions": []interface{}{
						map[string]interface{}{
							"type": "Ready", "status": "False", "reason": "BlockedByOtherMigration", "message": "waiting in queue",
						},
					},
				},
			},
		}
		_, err := h.dynClient.Resource(apigate.VolumeMigrationsGVR).Namespace("ns-a").Create(
			context.Background(), vmig, metav1.CreateOptions{})
		require.NoError(t, err)

		// Advance clock past 5 minutes.
		h.currentTime = reqTime.Time.Add(6 * time.Minute)

		_, err = h.reconcile("wait-sweep")
		require.NoError(t, err)

		// item1 must be Unresolved/StillWaiting and item2 must now have taken the freed slot.
		got1 := &policysyncv1alpha1.CnsVolumePolicySyncItem{}
		require.NoError(t, h.ctrlClient.Get(context.Background(),
			apitypes.NamespacedName{Namespace: "ns-a", Name: item1.Name}, got1))
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStateUnresolved, got1.Status.State)
		assert.Equal(t, policysyncv1alpha1.ReasonStillWaiting, got1.Status.Reason)
		assert.Contains(t, got1.Status.Message, "BlockedByOtherMigration")
		assert.Contains(t, got1.Status.Message, "modifyVolumeStatus=InProgress")

		got2 := &policysyncv1alpha1.CnsVolumePolicySyncItem{}
		require.NoError(t, h.ctrlClient.Get(context.Background(),
			apitypes.NamespacedName{Namespace: "ns-a", Name: item2.Name}, got2))
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStateInProgress, got2.Status.State)
	})
}

func TestCacheLagCompletionGuard(t *testing.T) {
	// Scanned=2, InSync=0, ScanComplete=True, but only 1 item is visible in the cache so far.
	// The sweep must NOT mark Completed prematurely (A3).
	syncCR := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "lag-sweep",
			UID:        "sync-uid-lag",
			Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
		},
		Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{DryRun: true, AllVolumes: true},
		Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
			Phase:   policysyncv1alpha1.SyncPhaseScanning,
			Summary: policysyncv1alpha1.SyncSummary{Scanned: 2, InSync: 0},
			Conditions: []metav1.Condition{{
				Type:   policysyncv1alpha1.ConditionScanComplete,
				Status: metav1.ConditionTrue,
				Reason: policysyncv1alpha1.ReasonScanned,
			}},
		},
	}
	item1 := &policysyncv1alpha1.CnsVolumePolicySyncItem{
		ObjectMeta: metav1.ObjectMeta{
			Name:      policysyncv1alpha1.ItemName("sync-uid-lag", "uid-1"),
			Namespace: "ns-a",
			Labels: map[string]string{
				policysyncv1alpha1.LabelSync:    "lag-sweep",
				policysyncv1alpha1.LabelSyncUID: "sync-uid-lag",
				policysyncv1alpha1.LabelState:   string(policysyncv1alpha1.VolumeSyncStatePlanned),
			},
		},
		Spec: policysyncv1alpha1.CnsVolumePolicySyncItemSpec{
			SyncName: "lag-sweep", SyncUID: "sync-uid-lag", PVCName: "p1", PVCUID: "uid-1",
		},
		Status: policysyncv1alpha1.CnsVolumePolicySyncItemStatus{
			State: policysyncv1alpha1.VolumeSyncStatePlanned, LastTransitionTime: metav1.Now(),
		},
	}

	item2 := item1.DeepCopy()
	item2.Name = policysyncv1alpha1.ItemName("sync-uid-lag", "uid-2")
	item2.Spec.PVCName = "p2"
	item2.Spec.PVCUID = "uid-2"
	scheme := testScheme(t)
	require.NoError(t, controllerutil.SetControllerReference(syncCR, item1, scheme))
	require.NoError(t, controllerutil.SetControllerReference(syncCR, item2, scheme))

	t.Run("item exists in the API server while the cache catches up", func(t *testing.T) {
		h := newTestHarness(t, nil, []client.Object{syncCR, item1}, nil)
		h.reconciler.apiReader = fake.NewClientBuilder().WithScheme(h.reconciler.scheme).
			WithObjects(h.getSync(syncCR.Name), item1.DeepCopy(), item2.DeepCopy()).Build()

		res, err := h.reconcile("lag-sweep")
		require.NoError(t, err)
		assert.Equal(t, cacheLagCompletionRequeue, res.RequeueAfter)
		assert.Equal(t, policysyncv1alpha1.SyncPhaseScanning, h.getSync("lag-sweep").Status.Phase)

		require.NoError(t, h.ctrlClient.Create(context.Background(), item2.DeepCopy()))
		_, err = h.reconcile("lag-sweep")
		require.NoError(t, err)
		assert.Equal(t, policysyncv1alpha1.SyncPhaseCompleted, h.getSync("lag-sweep").Status.Phase)
	})

	t.Run("permanently missing item fails the sweep and unblocks the queue", func(t *testing.T) {
		next := &policysyncv1alpha1.CnsVolumePolicySync{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "next-sweep",
				UID:        "next-sweep-uid",
				Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{DryRun: true, AllVolumes: true},
		}
		h := newTestHarness(t, nil, []client.Object{syncCR, item1, item2, next}, nil)
		require.NoError(t, h.ctrlClient.Delete(context.Background(), item2.DeepCopy()))

		_, err := h.reconcile("lag-sweep")
		require.NoError(t, err)
		status := h.getSync("lag-sweep").Status
		assert.Equal(t, policysyncv1alpha1.SyncPhaseFailed, status.Phase)
		assert.NotNil(t, status.CompletionTime)
		ready := meta.FindStatusCondition(status.Conditions, policysyncv1alpha1.ConditionReady)
		require.NotNil(t, ready)
		assert.Equal(t, policysyncv1alpha1.ReasonItemsMissing, ready.Reason)
		assert.Equal(t, policysyncv1alpha1.SyncSummary{Scanned: 2, Planned: 1, Unresolved: 1}, status.Summary)
		items := h.listItems(string(syncCR.UID))
		require.Len(t, items, 1)
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStatePlanned, items[0].Status.State)
		require.Len(t, h.eventCh, 1)
		assert.Equal(t, next.Name, (<-h.eventCh).Object.GetName())
		_, err = h.reconcile(next.Name)
		require.NoError(t, err)
		assert.Equal(t, policysyncv1alpha1.SyncPhaseCompleted, h.getSync(next.Name).Status.Phase)
	})
}

func TestMissingItemsDuringModification(t *testing.T) {
	for _, tc := range []struct {
		name       string
		loseActive bool
		want       policysyncv1alpha1.SyncSummary
	}{
		{
			name: "another namespace loses all its items",
			want: policysyncv1alpha1.SyncSummary{Scanned: 5, Skipped: 1, Unresolved: 4},
		},
		{
			name:       "active item deleted and response lost during abort",
			loseActive: true,
			want:       policysyncv1alpha1.SyncSummary{Scanned: 5, Skipped: 3, Unresolved: 2},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			sweep := &policysyncv1alpha1.CnsVolumePolicySync{
				ObjectMeta: metav1.ObjectMeta{Name: "sweep", UID: "sweep-uid",
					Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer}},
				Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true, MaxConcurrentModifications: 2},
			}
			quota := &storagepolicyv1alpha3.StoragePolicyQuota{
				ObjectMeta: metav1.ObjectMeta{Name: "spq-b", Namespace: "ns-b"},
				Spec:       storagepolicyv1alpha3.StoragePolicyQuotaSpec{StoragePolicyId: "policy-b"},
			}
			var objects []runtime.Object
			var volumes []cnstypes.CnsVolume
			for i, ns := range []string{"ns-a", "ns-a", "ns-a", "ns-b", "ns-b"} {
				id := fmt.Sprint(i)
				pvc, pv := makeBoundPair(ns, "pvc-"+id, "uid-"+id, "pv-"+id, "vol-"+id, "")
				if i == 4 {
					// A skipped guest item is already final. Its rollup should disappear only if ns-b is lost.
					pvc.Labels = map[string]string{"vks-1/TKGService": "gc-uid-1"}
				}
				objects = append(objects, pvc, pv)
				volumes = append(volumes, makeBlockCNSVol("vol-"+id, "policy-b"))
			}
			h := newTestHarness(t, objects, []client.Object{sweep, quota}, volumes)
			_, err := h.reconcile(sweep.Name)
			require.NoError(t, err)
			before := h.getSync(sweep.Name).Status
			require.Equal(t, policysyncv1alpha1.SyncSummary{Scanned: 5, Planned: 2, InProgress: 2, Skipped: 1},
				before.Summary)
			require.Len(t, before.GuestClusters, 1)

			survivors := make(map[string]policysyncv1alpha1.VolumeSyncState)
			for _, item := range h.listItems(string(sweep.UID)) {
				if (tc.loseActive && item.Spec.PVCName == "pvc-0") || (!tc.loseActive && item.Namespace == "ns-b") {
					require.NoError(t, h.ctrlClient.Delete(ctx, &item))
					continue
				}
				survivors[item.Name] = item.Status.State
			}
			h.k8sClient.ClearActions()
			if tc.loseActive {
				// Lose the response after the first item write. A retry must preserve that result.
				lost := errors.New("lost update response")
				h.reconciler.client = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
					Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
						require.NoError(t, c.Update(ctx, obj, opts...))
						return lost
					},
				})
				_, err = h.reconcile(sweep.Name)
				require.ErrorIs(t, err, lost)
				assert.Equal(t, policysyncv1alpha1.SyncPhaseModifying, h.getSync(sweep.Name).Status.Phase)
				h.reconciler.client = h.ctrlClient
			}

			_, err = h.reconcile(sweep.Name)
			require.NoError(t, err)
			status := h.getSync(sweep.Name).Status
			assert.Equal(t, policysyncv1alpha1.SyncPhaseFailed, status.Phase)
			ready := meta.FindStatusCondition(status.Conditions, policysyncv1alpha1.ConditionReady)
			require.NotNil(t, ready)
			assert.Equal(t, policysyncv1alpha1.ReasonItemsMissing, ready.Reason)
			assert.Equal(t, tc.want, status.Summary)
			assertSummaryInvariant(t, status.Summary)
			if tc.loseActive {
				assert.Equal(t, before.GuestClusters, status.GuestClusters)
			} else {
				assert.Empty(t, status.GuestClusters)
			}
			items := h.listItems(string(sweep.UID))
			require.Len(t, items, len(survivors))
			for _, item := range items {
				assert.Equal(t, string(item.Status.State), item.Labels[policysyncv1alpha1.LabelState])
				switch survivors[item.Name] {
				case policysyncv1alpha1.VolumeSyncStateSkipped:
					assert.Equal(t, policysyncv1alpha1.VolumeSyncStateSkipped, item.Status.State)
					assert.Equal(t, policysyncv1alpha1.ReasonGuestClusterUnavailable, item.Status.Reason)
					continue
				case policysyncv1alpha1.VolumeSyncStateInProgress:
					assert.Equal(t, policysyncv1alpha1.VolumeSyncStateUnresolved, item.Status.State)
				case policysyncv1alpha1.VolumeSyncStatePlanned:
					assert.Equal(t, policysyncv1alpha1.VolumeSyncStateSkipped, item.Status.State)
				default:
					t.Fatalf("unexpected item %s with prior state %q", item.Name, survivors[item.Name])
				}
				assert.Equal(t, policysyncv1alpha1.ReasonSweepAborted, item.Status.Reason)
			}
			for _, action := range h.k8sClient.Actions() {
				assert.NotEqual(t, "patch", action.GetVerb(), "abort must not patch another PVC")
			}
		})
	}
}

func TestFindBlockingSweepWithStaleCache(t *testing.T) {
	// Both sweeps have the same timestamp. The pending sweep wins the name
	// tie-break only if we miss the other sweep's transition to Modifying.
	created := metav1.NewTime(time.Now().Truncate(time.Second))
	pending := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "uid-a", CreationTimestamp: created},
	}
	stale := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "z", UID: "uid-z", CreationTimestamp: created},
		Status:     policysyncv1alpha1.CnsVolumePolicySyncStatus{Phase: policysyncv1alpha1.SyncPhasePending},
	}
	active := stale.DeepCopy()
	active.Status.Phase = policysyncv1alpha1.SyncPhaseModifying
	scheme := testScheme(t)
	r := &Reconciler{
		client:    fake.NewClientBuilder().WithScheme(scheme).WithObjects(stale).Build(),
		apiReader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(active).Build(),
	}

	blocker, err := r.findBlockingSweep(t.Context(), pending)
	require.NoError(t, err)
	assert.Equal(t, active.Name, blocker)
}

func TestSingletonQueueTTLAndFinalizerCleanup(t *testing.T) {
	t0 := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	ttlZero := int32(0)
	ttlHour := int32(3600)

	t.Run("singleton queues newer sweep behind active sweep and wakes it on completion", func(t *testing.T) {
		pvc, pv := makeBoundPair("ns-a", "pvc-1", "uid-1", "pv-1", "vol-1", "")
		sync1 := &policysyncv1alpha1.CnsVolumePolicySync{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "sync-1",
				UID:               "uid-s1",
				CreationTimestamp: metav1.NewTime(t0),
				Finalizers:        []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true, DryRun: true},
		}
		sync2 := &policysyncv1alpha1.CnsVolumePolicySync{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "sync-2",
				UID:               "uid-s2",
				CreationTimestamp: metav1.NewTime(t0.Add(time.Minute)),
				Finalizers:        []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true, DryRun: true},
		}

		h := newTestHarness(t,
			[]runtime.Object{pvc, pv},
			[]client.Object{sync1, sync2},
			[]cnstypes.CnsVolume{makeBlockCNSVol("vol-1", "policy-a")},
		)

		// Reconcile sync-2 first -> must enter Pending because sync-1 is older.
		res, err := h.reconcile("sync-2")
		require.NoError(t, err)
		assert.Equal(t, pendingRequeuePeriod, res.RequeueAfter)
		got2 := h.getSync("sync-2")
		assert.Equal(t, policysyncv1alpha1.SyncPhasePending, got2.Status.Phase)
		cond := meta.FindStatusCondition(got2.Status.Conditions, policysyncv1alpha1.ConditionReady)
		require.NotNil(t, cond)
		assert.Equal(t, policysyncv1alpha1.ReasonAnotherSyncInProgress, cond.Reason)

		// Reconcile sync-1 -> completes and enqueues sync-2 on eventCh.
		_, err = h.reconcile("sync-1")
		require.NoError(t, err)
		assert.Equal(t, policysyncv1alpha1.SyncPhaseCompleted, h.getSync("sync-1").Status.Phase)

		select {
		case ev := <-h.eventCh:
			assert.Equal(t, "sync-2", ev.Object.GetName())
		default:
			t.Fatal("expected sync-2 to be enqueued when sync-1 completed")
		}

		// Now sync-2 runs and completes.
		_, err = h.reconcile("sync-2")
		require.NoError(t, err)
		assert.Equal(t, policysyncv1alpha1.SyncPhaseCompleted, h.getSync("sync-2").Status.Phase)
	})

	t.Run("TTL deletes Completed sweep at completionTime + ttl", func(t *testing.T) {
		syncHour := &policysyncv1alpha1.CnsVolumePolicySync{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "ttl-hour",
				UID:        "uid-ttl-h",
				Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{
				AllVolumes:              true,
				DryRun:                  true,
				TTLSecondsAfterFinished: &ttlHour,
			},
			Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
				Phase:          policysyncv1alpha1.SyncPhaseCompleted,
				CompletionTime: &metav1.Time{Time: t0},
			},
		}
		syncZero := &policysyncv1alpha1.CnsVolumePolicySync{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "ttl-zero",
				UID:        "uid-ttl-0",
				Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{
				AllVolumes:              true,
				DryRun:                  true,
				TTLSecondsAfterFinished: &ttlZero,
			},
			Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
				Phase:          policysyncv1alpha1.SyncPhaseCompleted,
				CompletionTime: &metav1.Time{Time: t0},
			},
		}

		h := newTestHarness(t, nil, []client.Object{syncHour, syncZero}, nil)
		h.currentTime = t0.Add(10 * time.Minute)

		// ttl-zero deletes immediately (sets DeletionTimestamp because finalizer is present).
		_, err := h.reconcile("ttl-zero")
		require.NoError(t, err)
		gotZero := h.getSync("ttl-zero")
		assert.False(t, gotZero.DeletionTimestamp.IsZero())

		// ttl-hour requeues for remaining 50m without deleting yet.
		res, err := h.reconcile("ttl-hour")
		require.NoError(t, err)
		assert.Equal(t, 50*time.Minute, res.RequeueAfter)
		assert.True(t, h.getSync("ttl-hour").DeletionTimestamp.IsZero())

		// Advance past 1h -> deletes.
		h.currentTime = t0.Add(61 * time.Minute)
		_, err = h.reconcile("ttl-hour")
		require.NoError(t, err)
		assert.False(t, h.getSync("ttl-hour").DeletionTimestamp.IsZero())
	})

}

func TestGuestClustersTruncation(t *testing.T) {
	items := make([]policysyncv1alpha1.CnsVolumePolicySyncItem, 260)
	for i := range items {
		items[i] = policysyncv1alpha1.CnsVolumePolicySyncItem{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ns-a"},
			Spec:       policysyncv1alpha1.CnsVolumePolicySyncItemSpec{GuestCluster: fmt.Sprintf("vks-%03d", i)},
			Status:     policysyncv1alpha1.CnsVolumePolicySyncItemStatus{State: policysyncv1alpha1.VolumeSyncStateSkipped},
		}
	}
	summary, gcs, truncated, allFinal := computeSummaryAndGuestClusters(
		policysyncv1alpha1.SyncSummary{Scanned: 260}, items, false)
	assert.True(t, allFinal)
	assert.True(t, truncated)
	assert.Len(t, gcs, maxGuestClusterRefs)
	assert.Equal(t, int32(260), summary.Skipped)
	assertSummaryInvariant(t, summary)

}

func TestInterruptedScanResumeAndScanFailure(t *testing.T) {
	t.Run("A3: interrupted scan preserves scanned invariant for pre-existing items", func(t *testing.T) {
		// pvc-1 already has an item from pass 1 (even though CNS now reports policy-a!).
		// pvc-2 is new and in sync.
		// item-deleted was created on pass 1 for a PVC that was deleted before pass 2.
		pvc1, pv1 := makeBoundPair("ns-a", "pvc-1", "uid-1", "pv-1", "vol-1", "")
		pvc2, pv2 := makeBoundPair("ns-a", "pvc-2", "uid-2", "pv-2", "vol-2", "")

		syncCR := &policysyncv1alpha1.CnsVolumePolicySync{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "resume-scan",
				UID:        "uid-rscan",
				Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{DryRun: true, AllVolumes: true},
			Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
				Phase: policysyncv1alpha1.SyncPhaseScanning,
			},
		}
		preItem1 := &policysyncv1alpha1.CnsVolumePolicySyncItem{
			ObjectMeta: metav1.ObjectMeta{
				Name:      policysyncv1alpha1.ItemName("uid-rscan", "uid-1"),
				Namespace: "ns-a",
				Labels: map[string]string{
					policysyncv1alpha1.LabelSync:    "resume-scan",
					policysyncv1alpha1.LabelSyncUID: "uid-rscan",
					policysyncv1alpha1.LabelState:   string(policysyncv1alpha1.VolumeSyncStatePlanned),
				},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncItemSpec{
				SyncName: "resume-scan", SyncUID: "uid-rscan", PVCName: "pvc-1", PVCUID: "uid-1",
			},
			Status: policysyncv1alpha1.CnsVolumePolicySyncItemStatus{
				State: policysyncv1alpha1.VolumeSyncStatePlanned, LastTransitionTime: metav1.Now(),
			},
		}
		preItemDeleted := &policysyncv1alpha1.CnsVolumePolicySyncItem{
			ObjectMeta: metav1.ObjectMeta{
				Name:      policysyncv1alpha1.ItemName("uid-rscan", "uid-gone"),
				Namespace: "ns-a",
				Labels: map[string]string{
					policysyncv1alpha1.LabelSync:    "resume-scan",
					policysyncv1alpha1.LabelSyncUID: "uid-rscan",
					policysyncv1alpha1.LabelState:   string(policysyncv1alpha1.VolumeSyncStatePlanned),
				},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncItemSpec{
				SyncName: "resume-scan", SyncUID: "uid-rscan", PVCName: "pvc-gone", PVCUID: "uid-gone",
			},
			Status: policysyncv1alpha1.CnsVolumePolicySyncItemStatus{
				State: policysyncv1alpha1.VolumeSyncStatePlanned, LastTransitionTime: metav1.Now(),
			},
		}

		h := newTestHarness(t,
			[]runtime.Object{pvc1, pv1, pvc2, pv2},
			[]client.Object{syncCR, preItem1, preItemDeleted},
			[]cnstypes.CnsVolume{
				makeBlockCNSVol("vol-1", "policy-a"),
				makeBlockCNSVol("vol-2", "policy-a"),
			},
		)

		_, err := h.reconcile("resume-scan")
		require.NoError(t, err)

		got := h.getSync("resume-scan")
		assert.Equal(t, policysyncv1alpha1.SyncPhaseCompleted, got.Status.Phase)
		assert.Equal(t, int32(3), got.Status.Summary.Scanned)
		assert.Equal(t, int32(1), got.Status.Summary.InSync)
		assert.Equal(t, int32(2), got.Status.Summary.Planned)
		assertSummaryInvariant(t, got.Status.Summary)
	})

	t.Run("repeated CNS scan failures mark sweep Failed after maxScanRetries", func(t *testing.T) {
		pvc, pv := makeBoundPair("ns-a", "pvc-1", "uid-1", "pv-1", "vol-1", "")
		syncCR := &policysyncv1alpha1.CnsVolumePolicySync{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "fail-scan",
				UID:        "uid-fscan",
				Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true},
		}

		h := newTestHarness(t, []runtime.Object{pvc, pv}, []client.Object{syncCR}, nil)
		h.volMgr.queryAllErr = errors.New("vCenter unreachable")

		for attempt := 1; attempt < maxScanRetries; attempt++ {
			res, err := h.reconcile("fail-scan")
			require.NoError(t, err)
			assert.Positive(t, res.RequeueAfter)
			assert.Equal(t, policysyncv1alpha1.SyncPhaseScanning, h.getSync("fail-scan").Status.Phase)
		}

		_, err := h.reconcile("fail-scan")
		require.NoError(t, err)
		got := h.getSync("fail-scan")
		assert.Equal(t, policysyncv1alpha1.SyncPhaseFailed, got.Status.Phase)
		assert.NotNil(t, got.Status.CompletionTime)
		cond := meta.FindStatusCondition(got.Status.Conditions, policysyncv1alpha1.ConditionReady)
		require.NotNil(t, cond)
		assert.Equal(t, policysyncv1alpha1.ReasonScanFailed, cond.Reason)
	})

	t.Run("InProgress PVC deleted or replaced transitions to Unresolved", func(t *testing.T) {
		pvcReplaced, pvReplaced := makeBoundPair("ns-a", "pvc-rep", "uid-new", "pv-rep", "vol-rep", "")
		now := metav1.NewTime(time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC))
		syncCR := &policysyncv1alpha1.CnsVolumePolicySync{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "inprog-del",
				UID:        "uid-ipd",
				Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true},
			Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
				Phase:   policysyncv1alpha1.SyncPhaseModifying,
				Summary: policysyncv1alpha1.SyncSummary{Scanned: 2},
				Conditions: []metav1.Condition{{
					Type:   policysyncv1alpha1.ConditionScanComplete,
					Status: metav1.ConditionTrue,
					Reason: policysyncv1alpha1.ReasonScanned,
				}},
			},
		}
		itemDel := &policysyncv1alpha1.CnsVolumePolicySyncItem{
			ObjectMeta: metav1.ObjectMeta{
				Name:      policysyncv1alpha1.ItemName("uid-ipd", "uid-del"),
				Namespace: "ns-a",
				Labels: map[string]string{
					policysyncv1alpha1.LabelSync:    "inprog-del",
					policysyncv1alpha1.LabelSyncUID: "uid-ipd",
					policysyncv1alpha1.LabelState:   string(policysyncv1alpha1.VolumeSyncStateInProgress),
				},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncItemSpec{
				SyncName: "inprog-del", SyncUID: "uid-ipd", PVCName: "pvc-missing", PVCUID: "uid-del", TargetVAC: "vac-b",
			},
			Status: policysyncv1alpha1.CnsVolumePolicySyncItemStatus{
				State: policysyncv1alpha1.VolumeSyncStateInProgress, ModifyRequestedTime: &now, LastTransitionTime: now,
			},
		}
		itemRep := &policysyncv1alpha1.CnsVolumePolicySyncItem{
			ObjectMeta: metav1.ObjectMeta{
				Name:      policysyncv1alpha1.ItemName("uid-ipd", "uid-old"),
				Namespace: "ns-a",
				Labels: map[string]string{
					policysyncv1alpha1.LabelSync:    "inprog-del",
					policysyncv1alpha1.LabelSyncUID: "uid-ipd",
					policysyncv1alpha1.LabelState:   string(policysyncv1alpha1.VolumeSyncStateInProgress),
				},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncItemSpec{
				SyncName: "inprog-del", SyncUID: "uid-ipd", PVCName: "pvc-rep", PVCUID: "uid-old", TargetVAC: "vac-b",
			},
			Status: policysyncv1alpha1.CnsVolumePolicySyncItemStatus{
				State: policysyncv1alpha1.VolumeSyncStateInProgress, ModifyRequestedTime: &now, LastTransitionTime: now,
			},
		}

		h := newTestHarness(t,
			[]runtime.Object{pvcReplaced, pvReplaced},
			[]client.Object{syncCR, itemDel, itemRep},
			nil,
		)
		_, err := h.reconcile("inprog-del")
		require.NoError(t, err)

		gotDel := &policysyncv1alpha1.CnsVolumePolicySyncItem{}
		require.NoError(t, h.ctrlClient.Get(context.Background(),
			apitypes.NamespacedName{Namespace: "ns-a", Name: itemDel.Name}, gotDel))
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStateUnresolved, gotDel.Status.State)
		assert.Equal(t, policysyncv1alpha1.ReasonPVCDeleted, gotDel.Status.Reason)

		gotRep := &policysyncv1alpha1.CnsVolumePolicySyncItem{}
		require.NoError(t, h.ctrlClient.Get(context.Background(),
			apitypes.NamespacedName{Namespace: "ns-a", Name: itemRep.Name}, gotRep))
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStateUnresolved, gotRep.Status.State)
		assert.Equal(t, policysyncv1alpha1.ReasonPVCReplaced, gotRep.Status.Reason)

		gotSync := h.getSync("inprog-del")
		assert.Equal(t, policysyncv1alpha1.SyncPhaseCompleted, gotSync.Status.Phase)
		assert.Equal(t, int32(2), gotSync.Status.Summary.Unresolved)
		assertSummaryInvariant(t, gotSync.Status.Summary)
	})
}

func TestGuestClusterNameLabelValidation(t *testing.T) {
	for _, tc := range []struct {
		name             string
		guestClusterName string
		wantSpecName     string
	}{
		{name: "invalid name", guestClusterName: "invalid name"},
		{
			name:             "valid cluster name too long for a label value",
			guestClusterName: strings.Repeat("a", 40) + "." + strings.Repeat("b", 30),
			wantSpecName:     strings.Repeat("a", 40) + "." + strings.Repeat("b", 30),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc, pv := makeBoundPair("ns-a", "pvc-1", "uid-1", "pv-1", "vol-1", "")
			pvc.Annotations = map[string]string{
				common.AnnKeyGuestClusterPvc: fmt.Sprintf(`{"clusterName":%q}`, tc.guestClusterName),
			}
			sweep := &policysyncv1alpha1.CnsVolumePolicySync{
				ObjectMeta: metav1.ObjectMeta{
					Name:       "guest-sweep",
					UID:        "guest-sweep-uid",
					Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
				},
				Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true},
			}
			h := newTestHarness(t, []runtime.Object{pvc, pv}, []client.Object{sweep},
				[]cnstypes.CnsVolume{makeBlockCNSVol("vol-1", "policy-b")})
			_, err := h.reconcile(sweep.Name)
			require.NoError(t, err)
			assert.Equal(t, policysyncv1alpha1.SyncPhaseCompleted, h.getSync(sweep.Name).Status.Phase)
			items := h.listItems(string(sweep.UID))
			require.Len(t, items, 1)
			assert.Equal(t, policysyncv1alpha1.ReasonGuestClusterUnavailable, items[0].Status.Reason)
			assert.Equal(t, tc.wantSpecName, items[0].Spec.GuestCluster)
			assert.NotContains(t, items[0].Labels, policysyncv1alpha1.LabelGuestCluster)
		})
	}
}

func TestScopedSweepRejectsMismatchedClaimUID(t *testing.T) {
	_, oldPV := makeBoundPair("ns-a", "data", "old-uid", "static-pv", "old-disk", "vac-a")
	pvc, pv := makeBoundPair("ns-a", "data", "new-uid", "static-pv", "new-disk", "vac-a")
	sweep := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "scoped", UID: "scoped-uid",
			Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer}},
		Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{VolumeIDs: []string{"old-disk"}},
	}
	h := newTestHarness(t, []runtime.Object{pvc, pv}, []client.Object{sweep},
		[]cnstypes.CnsVolume{makeBlockCNSVol("old-disk", "policy-b")})

	// The cached PV still describes the old binding, but both names have been reused.
	cacheIndex := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	require.NoError(t, cacheIndex.Add(oldPV))
	h.reconciler.pvLister = corelisters.NewPersistentVolumeLister(cacheIndex)
	_, err := h.reconcile(sweep.Name)
	require.NoError(t, err)
	assert.Equal(t, []string{"old-disk"}, h.getSync(sweep.Name).Status.UnmatchedVolumeIDs)
	assert.Empty(t, h.listItems(string(sweep.UID)))
}

func TestSweepContinuesAfterVolumeErrors(t *testing.T) {
	newSweep := func(t *testing.T, maxConcurrent int32) *testHarness {
		t.Helper()
		pvc1, pv1 := makeBoundPair("ns-a", "pvc-1", "uid-1", "pv-1", "vol-1", "vac-a")
		pvc2, pv2 := makeBoundPair("ns-a", "pvc-2", "uid-2", "pv-2", "vol-2", "vac-a")
		sweep := &policysyncv1alpha1.CnsVolumePolicySync{
			ObjectMeta: metav1.ObjectMeta{Name: "modify", UID: "modify-uid",
				Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer}},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{
				AllVolumes: true, MaxConcurrentModifications: maxConcurrent,
			},
		}
		return newTestHarness(t, []runtime.Object{pvc1, pv1, pvc2, pv2}, []client.Object{sweep},
			[]cnstypes.CnsVolume{makeBlockCNSVol("vol-1", "policy-b"), makeBlockCNSVol("vol-2", "policy-b")})
	}
	ctx := context.Background()

	t.Run("persistent recheck error is bounded and other work starts", func(t *testing.T) {
		h := newSweep(t, 1)
		h.volMgr.queryAsyncErrFor = "vol-1"
		h.volMgr.queryAsyncErr = errors.New("CNS query failed")
		_, err := h.reconcile("modify")
		require.NoError(t, err)
		pvcs := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a")
		pvc, err := pvcs.Get(ctx, "pvc-2", metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, "vac-b", derefString(pvc.Spec.VolumeAttributesClassName))
		pvc.Status.CurrentVolumeAttributesClassName = strPtr("vac-b")
		_, err = pvcs.UpdateStatus(ctx, pvc, metav1.UpdateOptions{})
		require.NoError(t, err)

		for i := 0; i < maxItemRecheckAttempts; i++ {
			h.currentTime = h.currentTime.Add(time.Minute)
			_, err = h.reconcile("modify")
			require.NoError(t, err)
		}
		sweep := h.getSync("modify")
		assert.Equal(t, policysyncv1alpha1.SyncPhaseCompleted, sweep.Status.Phase)
		assert.EqualValues(t, 1, sweep.Status.Summary.Failed)
		assert.EqualValues(t, 1, sweep.Status.Summary.Succeeded)
		for _, item := range h.listItems("modify-uid") {
			if item.Spec.PVCName == "pvc-1" {
				assert.Equal(t, policysyncv1alpha1.ReasonRecheckFailed, item.Status.Reason)
			}
		}
	})

	t.Run("committed patch with a lost response keeps its slot", func(t *testing.T) {
		h := newSweep(t, 1)
		pvcGVR := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
		patches := 0
		h.k8sClient.PrependReactor("patch", pvcGVR.Resource, func(action k8stesting.Action) (bool, runtime.Object, error) {
			patches++
			if patches != 1 {
				return false, nil, nil
			}
			obj, err := h.k8sClient.Tracker().Get(pvcGVR, "ns-a", action.(k8stesting.PatchAction).GetName())
			require.NoError(t, err)
			pvc := obj.(*corev1.PersistentVolumeClaim)
			pvc.Spec.VolumeAttributesClassName = strPtr("vac-b")
			require.NoError(t, h.k8sClient.Tracker().Update(pvcGVR, pvc, pvc.Namespace))
			return true, nil, apierrors.NewTimeoutError("response lost", 0)
		})
		for range 2 {
			result, err := h.reconcile("modify")
			require.NoError(t, err)
			assert.Positive(t, result.RequeueAfter)
			assert.Equal(t, 1, patches)
			summary := h.getSync("modify").Status.Summary
			assert.EqualValues(t, 1, summary.InProgress)
			assert.Zero(t, summary.Failed)
		}
	})

	t.Run("lost PVC patch reply followed by a revert never refreshes the version", func(t *testing.T) {
		h := newSweep(t, 1)
		gvr := corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
		var patchedNames []string
		h.k8sClient.PrependReactor("patch", gvr.Resource, func(action k8stesting.Action) (bool, runtime.Object, error) {
			patch := action.(k8stesting.PatchAction)
			patchedNames = append(patchedNames, patch.GetName())
			if len(patchedNames) != 1 {
				return false, nil, nil
			}
			var body map[string]any
			require.NoError(t, json.Unmarshal(patch.GetPatch(), &body))
			assert.Equal(t, map[string]any{
				"metadata": map[string]any{"uid": "uid-1", "resourceVersion": "1"},
				"spec":     map[string]any{"volumeAttributesClassName": "vac-b"},
			}, body)
			obj, err := h.k8sClient.Tracker().Get(gvr, "ns-a", patch.GetName())
			require.NoError(t, err)
			pvc := obj.(*corev1.PersistentVolumeClaim)
			pvc.Spec.VolumeAttributesClassName = strPtr("vac-b")
			pvc.ResourceVersion = "2"
			require.NoError(t, h.k8sClient.Tracker().Update(gvr, pvc, pvc.Namespace))
			return true, nil, apierrors.NewTimeoutError("response lost after commit", 0)
		})
		_, err := h.reconcile("modify")
		require.NoError(t, err)
		pvcs := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a")
		reverted, err := pvcs.Get(ctx, "pvc-1", metav1.GetOptions{})
		require.NoError(t, err)
		reverted.Spec.VolumeAttributesClassName = strPtr("vac-a")
		reverted.ResourceVersion = "3"
		_, err = pvcs.Update(ctx, reverted, metav1.UpdateOptions{})
		require.NoError(t, err)

		_, err = h.reconcile("modify")
		require.NoError(t, err)
		assert.Equal(t, []string{"pvc-1", "pvc-2"}, patchedNames)
		items := h.listItems("modify-uid")
		require.Len(t, items, 2)
		for _, item := range items {
			if item.Spec.PVCName == "pvc-1" {
				assert.Equal(t, policysyncv1alpha1.VolumeSyncStateUnresolved, item.Status.State)
				assert.Equal(t, policysyncv1alpha1.ReasonOvertaken, item.Status.Reason)
				assert.Equal(t, "1", item.Annotations[patchResourceVersionAnnotation])
			}
		}
	})

	for _, slots := range []int32{1, 2} {
		t.Run(fmt.Sprintf("an intent update committed with a lost reply with %d slots", slots), func(t *testing.T) {
			h := newSweep(t, slots)
			var stale []policysyncv1alpha1.CnsVolumePolicySyncItem
			var patches []string
			h.k8sClient.PrependReactor("patch", "persistentvolumeclaims",
				func(action k8stesting.Action) (bool, runtime.Object, error) {
					patches = append(patches, action.(k8stesting.PatchAction).GetName())
					return false, nil, nil
				})
			h.reconciler.client = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
				Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					item, ok := obj.(*policysyncv1alpha1.CnsVolumePolicySyncItem)
					if !ok || item.Status.State != policysyncv1alpha1.VolumeSyncStateInProgress || stale != nil {
						return c.Update(ctx, obj, opts...)
					}
					stale = h.listItems("modify-uid")
					require.NoError(t, c.Update(ctx, obj.DeepCopyObject().(client.Object), opts...))
					return apierrors.NewTimeoutError("intent response lost after commit", 0)
				},
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if items, ok := list.(*policysyncv1alpha1.CnsVolumePolicySyncItemList); ok && stale != nil {
						items.Items = stale
						return nil
					}
					return c.List(ctx, list, opts...)
				},
			})
			_, err := h.reconcile("modify")
			require.ErrorIs(t, err, errPatchIntentUpdate)
			assert.Empty(t, patches, "do not patch or start another item before resolving the intent")
			assert.NotEmpty(t, h.getSync("modify").Status.StartingItem)
			_, err = h.reconcile("modify")
			require.NoError(t, err)
			assert.Equal(t, []string{"pvc-1", "pvc-2"}[:slots], patches)
			assert.EqualValues(t, slots, h.getSync("modify").Status.Summary.InProgress)
		})
	}

	t.Run("a delayed intent still reserves the only slot across restart", func(t *testing.T) {
		h := newSweep(t, 1)
		// The first recheck fails, so the old worker starts the second item.
		h.volMgr.queryAsyncErrFor = "vol-1"
		h.volMgr.queryAsyncErr = errors.New("CNS is unavailable for one volume")
		var pending *policysyncv1alpha1.CnsVolumePolicySyncItem
		h.reconciler.client = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				item, ok := obj.(*policysyncv1alpha1.CnsVolumePolicySyncItem)
				if ok && item.Status.State == policysyncv1alpha1.VolumeSyncStateInProgress {
					pending = item.DeepCopy()
					return apierrors.NewTimeoutError("intent is still in flight", 0)
				}
				return c.Update(ctx, obj, opts...)
			},
		})
		_, err := h.reconcile("modify")
		require.ErrorIs(t, err, errPatchIntentUpdate)
		require.NotNil(t, pending)
		require.Equal(t, "pvc-2", pending.Spec.PVCName)
		require.Equal(t, pending.Name, h.getSync("modify").Status.StartingItem)

		// A new worker has no retry state. Now the first item is eligible and
		// the reserved item fails recheck, but its original Update can still win.
		h.reconciler = &Reconciler{
			client: h.ctrlClient, apiReader: h.ctrlClient, volumeManager: h.volMgr,
			k8sClient: h.k8sClient, patchPVC: h.reconciler.patchPVC, spcTracker: h.reconciler.spcTracker,
			vmOperatorClient: h.vmClient, nowFunc: h.reconciler.nowFunc, statusUpdateThrottle: -1,
		}
		h.volMgr.queryAsyncErrFor = "vol-2"
		_, err = h.reconcile("modify")
		require.NoError(t, err)
		require.Equal(t, pending.Name, h.getSync("modify").Status.StartingItem)
		require.NoError(t, h.ctrlClient.Update(ctx, pending))
		h.volMgr.queryAsyncErr = nil
		_, err = h.reconcile("modify")
		require.NoError(t, err)
		assert.EqualValues(t, 1, h.getSync("modify").Status.Summary.InProgress)
		assert.Empty(t, h.getSync("modify").Status.StartingItem)
		for name, want := range map[string]string{"pvc-1": "vac-a", "pvc-2": "vac-b"} {
			pvc, err := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").Get(ctx, name, metav1.GetOptions{})
			require.NoError(t, err)
			assert.Equal(t, want, derefString(pvc.Spec.VolumeAttributesClassName), name)
		}
	})

	for _, code := range []int{http.StatusForbidden, http.StatusInternalServerError} {
		t.Run(fmt.Sprintf("persistent %d on every write to the reserved item", code), func(t *testing.T) {
			h := newSweep(t, 10)
			var blocked string
			h.reconciler.client = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
				Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					item, ok := obj.(*policysyncv1alpha1.CnsVolumePolicySyncItem)
					if !ok || item.Spec.PVCName != "pvc-1" {
						return c.Update(ctx, obj, opts...)
					}
					blocked = item.Name
					err := errors.New("item writes disabled")
					if code == http.StatusForbidden {
						return apierrors.NewForbidden(schema.GroupResource{Resource: "cnsvolumepolicysyncitems"}, item.Name, err)
					}
					return apierrors.NewInternalError(err)
				},
			})
			_, err := h.reconcile("modify")
			require.ErrorIs(t, err, errPatchIntentUpdate)
			require.NotEmpty(t, blocked)
			next := &policysyncv1alpha1.CnsVolumePolicySync{
				ObjectMeta: metav1.ObjectMeta{Name: "next", UID: "next-uid",
					Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer}},
				Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{DryRun: true, AllVolumes: true},
			}
			require.NoError(t, h.ctrlClient.Create(ctx, next))
			_, err = h.reconcile("next")
			require.NoError(t, err)
			require.Equal(t, policysyncv1alpha1.SyncPhasePending, h.getSync("next").Status.Phase)

			h.currentTime = h.currentTime.Add(startRetryWindow - time.Second)
			result, err := h.reconcile("modify")
			require.NoError(t, err)
			require.Equal(t, time.Second, result.RequeueAfter)
			require.Equal(t, blocked, h.getSync("modify").Status.StartingItem)
			h.currentTime = h.currentTime.Add(time.Second)
			_, err = h.reconcile("modify")
			require.NoError(t, err)
			status := h.getSync("modify").Status
			require.Equal(t, policysyncv1alpha1.SyncPhaseFailed, status.Phase)
			require.NotNil(t, status.CompletionTime)
			require.Empty(t, status.StartingItem)
			ready := meta.FindStatusCondition(status.Conditions, policysyncv1alpha1.ConditionReady)
			require.NotNil(t, ready)
			require.Equal(t, policysyncv1alpha1.ReasonStartTimedOut, ready.Reason)
			require.Contains(t, ready.Message, "ns-a/"+blocked)
			require.Contains(t, ready.Message, "item writes disabled")
			require.EqualValues(t, 1, status.Summary.Skipped)
			require.EqualValues(t, 1, status.Summary.Planned)
			for _, action := range h.k8sClient.Actions() {
				require.False(t, action.Matches("patch", "persistentvolumeclaims"))
			}
			require.Len(t, h.eventCh, 1)
			require.Equal(t, "next", (<-h.eventCh).Object.GetName())
			_, err = h.reconcile("next")
			require.NoError(t, err)
			require.Equal(t, policysyncv1alpha1.SyncPhaseCompleted, h.getSync("next").Status.Phase)
		})
	}

	t.Run("a new reservation gets its own retry window", func(t *testing.T) {
		h := newSweep(t, 1)
		h.reconciler.client = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if item, ok := obj.(*policysyncv1alpha1.CnsVolumePolicySyncItem); ok &&
					item.Status.State == policysyncv1alpha1.VolumeSyncStateInProgress {
					return apierrors.NewInternalError(errors.New("intent unavailable"))
				}
				return c.Update(ctx, obj, opts...)
			},
		})
		_, err := h.reconcile("modify")
		require.ErrorIs(t, err, errPatchIntentUpdate)
		first := h.getSync("modify")
		h.currentTime = h.currentTime.Add(startRetryWindow)
		_, err = h.reconcile("modify")
		require.ErrorIs(t, err, errPatchIntentUpdate)
		second := h.getSync("modify")
		require.NotEqual(t, first.Status.StartingItem, second.Status.StartingItem)
		require.Equal(t, startRetryWindow, startDeadline(second).Sub(h.currentTime))

		h.reconciler.client = h.ctrlClient
		_, err = h.reconcile("modify")
		require.NoError(t, err)
		parent := h.getSync("modify")
		require.Empty(t, parent.Status.StartingItem)
		require.True(t, startDeadline(parent).IsZero())
		require.EqualValues(t, 1, parent.Status.Summary.Failed)
		require.EqualValues(t, 1, parent.Status.Summary.InProgress)
	})

	t.Run("a settled PVC finishes the stopping sweep before its deadline and starts TTL", func(t *testing.T) {
		h := newSweep(t, 2)
		sweep := h.getSync("modify")
		ttl := int32(60)
		sweep.Spec.TTLSecondsAfterFinished = &ttl
		require.NoError(t, h.ctrlClient.Update(ctx, sweep))
		h.reconciler.client = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if item, ok := obj.(*policysyncv1alpha1.CnsVolumePolicySyncItem); ok && item.Spec.PVCName == "pvc-2" {
					return apierrors.NewInternalError(errors.New("item unavailable"))
				}
				return c.Update(ctx, obj, opts...)
			},
		})
		_, err := h.reconcile("modify")
		require.ErrorIs(t, err, errPatchIntentUpdate)
		h.currentTime = h.currentTime.Add(startRetryWindow)
		result, err := h.reconcile("modify")
		require.NoError(t, err)
		require.Equal(t, effectiveModifyWaitDuration(sweep)-startRetryWindow, result.RequeueAfter)
		require.Nil(t, h.getSync("modify").Status.CompletionTime)

		pvcs := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a")
		pvc, err := pvcs.Get(ctx, "pvc-1", metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, "modify", h.reconciler.activeSweepForPVC(pvc))
		pvc.Status.CurrentVolumeAttributesClassName = strPtr("vac-b")
		_, err = pvcs.UpdateStatus(ctx, pvc, metav1.UpdateOptions{})
		require.NoError(t, err)
		result, err = h.reconcile("modify")
		require.NoError(t, err)
		require.Equal(t, time.Minute, result.RequeueAfter)
		require.Empty(t, h.reconciler.activeSweepForPVC(pvc))
		status := h.getSync("modify").Status
		require.Equal(t, policysyncv1alpha1.SyncPhaseFailed, status.Phase)
		require.EqualValues(t, 1, status.Summary.Succeeded)
		h.currentTime = h.currentTime.Add(time.Minute)
		_, err = h.reconcile("modify")
		require.NoError(t, err)
		require.False(t, h.getSync("modify").DeletionTimestamp.IsZero())
	})

	t.Run("definitive intent rejection fails the item and releases the slot", func(t *testing.T) {
		h := newSweep(t, 1)
		denials := 0
		h.reconciler.client = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				item, ok := obj.(*policysyncv1alpha1.CnsVolumePolicySyncItem)
				if ok && item.Spec.PVCName == "pvc-1" && item.Status.State == policysyncv1alpha1.VolumeSyncStateInProgress {
					denials++
					return apierrors.NewForbidden(schema.GroupResource{Resource: "cnsvolumepolicysyncitems"},
						item.Name, errors.New("policy denies adding the annotation"))
				}
				return c.Update(ctx, obj, opts...)
			},
		})
		for range 2 {
			_, err := h.reconcile("modify")
			require.NoError(t, err)
		}
		assert.Equal(t, 1, denials)
		assert.EqualValues(t, 1, h.getSync("modify").Status.Summary.Failed)
		for _, item := range h.listItems("modify-uid") {
			pvc, err := h.k8sClient.CoreV1().PersistentVolumeClaims(item.Namespace).Get(
				ctx, item.Spec.PVCName, metav1.GetOptions{})
			require.NoError(t, err)
			if item.Spec.PVCName == "pvc-1" {
				assert.Equal(t, policysyncv1alpha1.ReasonPatchFailed, item.Status.Reason)
				assert.Contains(t, item.Status.Message, "policy denies")
				assert.Equal(t, "vac-a", derefString(pvc.Spec.VolumeAttributesClassName))
			} else {
				assert.Equal(t, policysyncv1alpha1.VolumeSyncStateInProgress, item.Status.State)
				assert.Equal(t, "vac-b", derefString(pvc.Spec.VolumeAttributesClassName))
			}
		}
	})

	t.Run("a rejected retry cannot release a slot taken by a late intent", func(t *testing.T) {
		h := newSweep(t, 1)
		var pending *policysyncv1alpha1.CnsVolumePolicySyncItem
		h.reconciler.client = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				item, ok := obj.(*policysyncv1alpha1.CnsVolumePolicySyncItem)
				if !ok || item.Spec.PVCName != "pvc-1" || item.Status.State != policysyncv1alpha1.VolumeSyncStateInProgress {
					return c.Update(ctx, obj, opts...)
				}
				if pending == nil {
					pending = item.DeepCopy()
					return apierrors.NewTimeoutError("intent is still in flight", 0)
				}
				// The original update wins before the worker can mark the rejection Failed.
				require.NoError(t, c.Update(ctx, pending))
				return apierrors.NewForbidden(schema.GroupResource{Resource: "cnsvolumepolicysyncitems"},
					item.Name, errors.New("policy now denies the retry"))
			},
		})
		_, err := h.reconcile("modify")
		require.ErrorIs(t, err, errPatchIntentUpdate)
		_, err = h.reconcile("modify")
		require.True(t, apierrors.IsConflict(err), "expected a stale Planned version, got %v", err)
		require.Equal(t, pending.Name, h.getSync("modify").Status.StartingItem)
		_, err = h.reconcile("modify")
		require.NoError(t, err)
		assert.EqualValues(t, 1, h.getSync("modify").Status.Summary.InProgress)
		for name, want := range map[string]string{"pvc-1": "vac-b", "pvc-2": "vac-a"} {
			pvc, err := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").Get(ctx, name, metav1.GetOptions{})
			require.NoError(t, err)
			assert.Equal(t, want, derefString(pvc.Spec.VolumeAttributesClassName), name)
		}
	})

	t.Run("an unconfirmed intent reserves its place while it can still commit", func(t *testing.T) {
		h := newSweep(t, 2)
		timedOut := false
		h.reconciler.client = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if item, ok := obj.(*policysyncv1alpha1.CnsVolumePolicySyncItem); ok &&
					item.Status.State == policysyncv1alpha1.VolumeSyncStateInProgress && !timedOut {
					timedOut = true
					return apierrors.NewTimeoutError("request still pending", 0)
				}
				return c.Update(ctx, obj, opts...)
			},
		})
		_, err := h.reconcile("modify")
		require.ErrorIs(t, err, errPatchIntentUpdate)
		require.NotEmpty(t, h.getSync("modify").Status.StartingItem)
		h.volMgr.queryAsyncErrFor = "vol-1"
		h.volMgr.queryAsyncErr = errors.New("temporarily unable to recheck the reserved volume")
		result, err := h.reconcile("modify")
		require.NoError(t, err)
		assert.Positive(t, result.RequeueAfter)
		assert.EqualValues(t, 2, h.getSync("modify").Status.Summary.Planned)
		pvc, err := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").Get(ctx, "pvc-2", metav1.GetOptions{})
		require.NoError(t, err)
		assert.Equal(t, "vac-a", derefString(pvc.Spec.VolumeAttributesClassName))

		h.volMgr.queryAsyncErr = nil
		h.currentTime = h.currentTime.Add(itemRecheckBackoff)
		_, err = h.reconcile("modify")
		require.NoError(t, err)
		assert.EqualValues(t, 2, h.getSync("modify").Status.Summary.InProgress)
		assert.Empty(t, h.getSync("modify").Status.StartingItem)
	})

	t.Run("live terminal item prevents recovery from a stale active item", func(t *testing.T) {
		h := newSweep(t, 1)
		patches := 0
		h.k8sClient.PrependReactor("patch", "persistentvolumeclaims",
			func(k8stesting.Action) (bool, runtime.Object, error) {
				patches++
				return true, nil, apierrors.NewTimeoutError("patch response lost", 0)
			})
		_, err := h.reconcile("modify")
		require.NoError(t, err)
		h.reconciler.apiReader = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
				opts ...client.GetOption,
			) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if item, ok := obj.(*policysyncv1alpha1.CnsVolumePolicySyncItem); ok &&
					item.Status.State == policysyncv1alpha1.VolumeSyncStateInProgress {
					item.Status.State = policysyncv1alpha1.VolumeSyncStateFailed
					item.Labels[policysyncv1alpha1.LabelState] = string(item.Status.State)
					item.Status.Reason = policysyncv1alpha1.ReasonPatchFailed
					return c.Update(ctx, item)
				}
				return nil
			},
		})
		_, err = h.reconcile("modify")
		require.NoError(t, err)
		assert.Equal(t, 1, patches)
	})

	t.Run("a blocked retry keeps its slot while the previous patch can still commit", func(t *testing.T) {
		h := newSweep(t, 1)
		patches := 0
		h.k8sClient.PrependReactor("patch", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
			patches++
			if patches == 1 {
				return true, nil, apierrors.NewTimeoutError("response lost", 0)
			}
			return false, nil, nil
		})
		_, err := h.reconcile("modify")
		require.NoError(t, err)

		// A new attachment blocks the retry. The original PATCH might still commit against RV 1.
		_, err = h.k8sClient.StorageV1().VolumeAttachments().Create(ctx, &storagev1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Name: "attachment"},
			Spec: storagev1.VolumeAttachmentSpec{
				Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: strPtr("pv-1")},
			},
		}, metav1.CreateOptions{})
		require.NoError(t, err)
		_, err = h.reconcile("modify")
		require.NoError(t, err)
		assert.Equal(t, 1, patches)
		assert.EqualValues(t, 1, h.getSync("modify").Status.Summary.InProgress)

		// Once the PVC has a newer RV, the original request can no longer apply.
		pvcs := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a")
		pvc, err := pvcs.Get(ctx, "pvc-1", metav1.GetOptions{})
		require.NoError(t, err)
		pvc.ResourceVersion = "2"
		_, err = pvcs.Update(ctx, pvc, metav1.UpdateOptions{})
		require.NoError(t, err)
		_, err = h.reconcile("modify")
		require.NoError(t, err)
		assert.Equal(t, 2, patches)
		assert.EqualValues(t, 1, h.getSync("modify").Status.Summary.Unresolved)
	})

	t.Run("deletion stops later patches in the same batch", func(t *testing.T) {
		h := newSweep(t, 2)
		patches := 0
		h.k8sClient.PrependReactor("patch", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
			patches++
			if patches == 1 {
				require.NoError(t, h.ctrlClient.Delete(ctx, h.getSync("modify")))
			}
			return false, nil, nil
		})
		_, err := h.reconcile("modify")
		require.NoError(t, err)
		assert.Equal(t, 1, patches)
		require.NotNil(t, h.getSync("modify").DeletionTimestamp)
		_, err = h.reconcile("modify")
		require.NoError(t, err)
	})
}

func TestTrackingOvertakenBeforeTerminalStatus(t *testing.T) {
	for _, tc := range []struct {
		name         string
		specVAC      string
		currentVAC   string
		modifyStatus *corev1.ModifyVolumeStatus
		wantState    policysyncv1alpha1.VolumeSyncState
		wantReason   string
	}{
		{
			name: "a different request fails", specVAC: "vac-c", currentVAC: "vac-a",
			modifyStatus: &corev1.ModifyVolumeStatus{TargetVolumeAttributesClassName: "vac-c",
				Status: corev1.PersistentVolumeClaimModifyVolumeInfeasible},
			wantState: policysyncv1alpha1.VolumeSyncStateUnresolved, wantReason: policysyncv1alpha1.ReasonOvertaken,
		},
		{
			name: "the requested VAC was reverted", specVAC: "vac-a", currentVAC: "vac-b",
			wantState: policysyncv1alpha1.VolumeSyncStateUnresolved, wantReason: policysyncv1alpha1.ReasonOvertaken,
		},
		{
			name: "an older failure is still present", specVAC: "vac-b", currentVAC: "vac-a",
			modifyStatus: &corev1.ModifyVolumeStatus{TargetVolumeAttributesClassName: "vac-c",
				Status: corev1.PersistentVolumeClaimModifyVolumeInfeasible},
			wantState: policysyncv1alpha1.VolumeSyncStateInProgress,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pvc, pv := makeBoundPair("ns-a", "pvc-1", "uid-1", "pv-1", "vol-1", "vac-a")
			pvc.ResourceVersion = "2"
			pvc.Spec.VolumeAttributesClassName = strPtr(tc.specVAC)
			pvc.Status.CurrentVolumeAttributesClassName = strPtr(tc.currentVAC)
			pvc.Status.ModifyVolumeStatus = tc.modifyStatus
			sweep := &policysyncv1alpha1.CnsVolumePolicySync{ObjectMeta: metav1.ObjectMeta{UID: "sweep-uid"}}
			item := &policysyncv1alpha1.CnsVolumePolicySyncItem{
				ObjectMeta: metav1.ObjectMeta{Name: "item", Namespace: pvc.Namespace,
					Annotations: map[string]string{patchResourceVersionAnnotation: "1"}},
				Spec: policysyncv1alpha1.CnsVolumePolicySyncItemSpec{
					PVCName: pvc.Name, PVCUID: string(pvc.UID), PreviousVAC: "vac-a", TargetVAC: "vac-b",
				},
				Status: policysyncv1alpha1.CnsVolumePolicySyncItemStatus{
					State: policysyncv1alpha1.VolumeSyncStateInProgress,
				},
			}
			h := newTestHarness(t, []runtime.Object{pvc, pv}, nil, nil)
			item.Status.LastTransitionTime = metav1.NewTime(h.currentTime)
			require.NoError(t, h.ctrlClient.Create(context.Background(), item))
			_, err := h.reconciler.trackInProgressItem(context.Background(), sweep, item)
			require.NoError(t, err)
			assert.Equal(t, tc.wantState, item.Status.State)
			assert.Equal(t, tc.wantReason, item.Status.Reason)
		})
	}
}
