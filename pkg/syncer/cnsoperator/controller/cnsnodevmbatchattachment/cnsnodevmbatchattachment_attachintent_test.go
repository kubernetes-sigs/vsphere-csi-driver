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
	"errors"
	"testing"

	snapv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	snapfake "github.com/kubernetes-csi/external-snapshotter/client/v8/clientset/versioned/fake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	k8sFake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fakesnapshot"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

const (
	liveVSCName  = "snapcontent-live"
	staleVSCName = "snapcontent-done"
)

var (
	liveMarkerKey  = attachintent.SnapshottingPrefix + liveVSCName
	staleMarkerKey = attachintent.SnapshottingPrefix + staleVSCName
	capwVKSLabels  = map[string]string{attachintent.CAPWClusterRoleLabelKey: "worker"}
)

// testUsedByKey is the used-by annotation key of the VM of the test instance.
var testUsedByKey = reservationTestAnnotation

// reservationAtAttach is what a PVC had on the API server when its disk was attached.
type reservationAtAttach struct {
	// usedBy is the value of the VM's used-by annotation, or "<missing>".
	usedBy    string
	finalizer bool
}

// reservationCheckingVolumeManager records, for each volume it is asked to attach, the used-by annotation
// and finalizer that the PVC had on the API server at the time of the attach call. It returns the
// configured results.
type reservationCheckingVolumeManager struct {
	unittestcommon.MockVolumeManager
	k8sClient kubernetes.Interface
	// volumeIDToPVC maps the volumeIDs of the test to their PVC names.
	volumeIDToPVC map[string]string
	atAttach      map[string]reservationAtAttach
	attachedIDs   []string
	// failVolumes are the volumeIDs whose per-volume result is an error.
	failVolumes map[string]bool
	// batchErr, when set, makes the call return no results and this error.
	batchErr error
}

func (m *reservationCheckingVolumeManager) BatchAttachVolumes(ctx context.Context, vm *cnsvsphere.VirtualMachine,
	requests []volumes.BatchAttachRequest) ([]volumes.BatchAttachResult, string, error) {
	if m.atAttach == nil {
		m.atAttach = make(map[string]reservationAtAttach)
	}
	for _, request := range requests {
		m.attachedIDs = append(m.attachedIDs, request.VolumeID)
		pvc, err := m.k8sClient.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx,
			m.volumeIDToPVC[request.VolumeID], metav1.GetOptions{})
		if err != nil {
			return nil, "", err
		}
		value, ok := pvc.Annotations[testUsedByKey]
		if !ok {
			value = "<missing>"
		}
		m.atAttach[request.VolumeID] = reservationAtAttach{usedBy: value,
			finalizer: controllerutil.ContainsFinalizer(pvc, cnsoperatortypes.CNSPvcFinalizer)}
	}
	if m.batchErr != nil {
		return nil, "", m.batchErr
	}
	results := make([]volumes.BatchAttachResult, 0, len(requests))
	for _, request := range requests {
		result := volumes.BatchAttachResult{VolumeID: request.VolumeID, DiskUUID: "disk-uuid-" + request.VolumeID}
		if m.failVolumes[request.VolumeID] {
			result.Error = errors.New("CNS failed to attach " + request.VolumeID)
		}
		results = append(results, result)
	}
	return results, "", nil
}

// newReservationTestSetup returns an instance with disk-1/pvc-1 (vol-1) and disk-2/pvc-2 (vol-2) in
// spec and no status, a reconciler whose volume manager checks the reservation at attach time, and a
// clientset holding pvcs, each bound to the PV of its volume.
func newReservationTestSetup(t *testing.T, pvcs ...*v1.PersistentVolumeClaim) (*v1alpha1.CnsNodeVMBatchAttachment,
	*Reconciler, *reservationCheckingVolumeManager, *k8sFake.Clientset) {
	t.Helper()
	instance := newReservationTestInstance()
	r := setTestEnvironment(&instance, false)

	cached := make(map[string]*v1.PersistentVolumeClaim)
	live := make([]*v1.PersistentVolumeClaim, 0, len(pvcs))
	for _, pvc := range pvcs {
		cached[testNamespace+"/"+pvc.Name] = pvc.DeepCopy()
		live = append(live, pvc.DeepCopy())
	}
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{pvcs: cached})
	clientset := k8sFake.NewClientset(bindPVCs(t, map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"},
		live...)...)

	volumeManager := &reservationCheckingVolumeManager{
		k8sClient:     clientset,
		volumeIDToPVC: map[string]string{"vol-1": "pvc-1", "vol-2": "pvc-2"},
	}
	r.volumeManager = volumeManager
	return &instance, r, volumeManager, clientset
}

// boundTestPVC makes pvc a claim bound to the PV of volume volume-<name>, makes the PV available, and
// returns the PVC with the identity an attach request for it is built with.
func boundTestPVC(t *testing.T, pvc *v1.PersistentVolumeClaim) (*v1.PersistentVolumeClaim, pvcIdentity) {
	t.Helper()
	pvc, pv, want := reservationBoundPVC(pvc)
	usePVs(t, pv)
	return pvc, want
}

func getTestPVC(t *testing.T, clientset kubernetes.Interface, name string) *v1.PersistentVolumeClaim {
	t.Helper()
	pvc, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(context.TODO(), name,
		metav1.GetOptions{})
	require.NoError(t, err)
	return pvc
}

// countPVCPatches returns the number of patch actions sent for the PVC.
func countPVCPatches(clientset *k8sFake.Clientset, name string) int {
	count := 0
	for _, action := range clientset.Actions() {
		patch, ok := action.(k8stesting.PatchAction)
		if ok && patch.GetResource().Resource == "persistentvolumeclaims" && patch.GetName() == name {
			count++
		}
	}
	return count
}

// deletingPVC returns a PVC that is being deleted.
func deletingPVC(name string, finalizers ...string) *v1.PersistentVolumeClaim {
	pvc := batchTestPVC(name, false, finalizers...)
	now := metav1.Now()
	pvc.DeletionTimestamp = &now
	return pvc
}

// withAttachIntent enables attached-disk snapshot protection (the capability and the FSS) for the test.
func withAttachIntent(t *testing.T) {
	t.Helper()
	orig := isAttachedDiskSnapshotProtectionEnabled
	isAttachedDiskSnapshotProtectionEnabled = true
	t.Cleanup(func() { isAttachedDiskSnapshotProtectionEnabled = orig })
}

// liveVSC returns a VolumeSnapshotContent whose snapshot is still being taken.
func liveVSC(name string) *snapv1.VolumeSnapshotContent {
	return &snapv1.VolumeSnapshotContent{ObjectMeta: metav1.ObjectMeta{Name: name,
		Annotations: map[string]string{attachintent.VolumeSnapshotBeingCreatedAnnotation: "yes"}}}
}

// readyVSC returns a VolumeSnapshotContent whose snapshot is finished.
func readyVSC(name string) *snapv1.VolumeSnapshotContent {
	ready := true
	return &snapv1.VolumeSnapshotContent{ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: &snapv1.VolumeSnapshotContentStatus{ReadyToUse: &ready}}
}

// setTestVMLabels sets the labels of the VirtualMachine that the reconciler's VM client returns.
func setTestVMLabels(t *testing.T, r *Reconciler, labels map[string]string) {
	t.Helper()
	vm := &vmoperatortypes.VirtualMachine{}
	key := crclient.ObjectKey{Namespace: testNamespace, Name: testCnsNodeVMBatchAttachmentName}
	require.NoError(t, r.vmOperatorClient.Get(context.TODO(), key, vm))
	vm.Labels = labels
	require.NoError(t, r.vmOperatorClient.Update(context.TODO(), vm))
}

// vmCRfromClient reads the VM CR of the test instance the way Reconcile does, so a phase called
// directly in a test is given the same object. Use it instead of testVMCR when the test set labels
// on the VM with setTestVMLabels, as those labels are what mark a VKS node.
func vmCRfromClient(t *testing.T, r *Reconciler) *vmoperatortypes.VirtualMachine {
	t.Helper()
	vm, err := getVmInSameNamespace(context.TODO(), r.vmOperatorClient, testCnsNodeVMBatchAttachmentName,
		"test-uuid", testNamespace)
	require.NoError(t, err)
	require.NotNil(t, vm)
	return vm
}

// pvcWithAnnotations returns a test PVC with the given annotations and finalizers.
func pvcWithAnnotations(name string, annotations map[string]string, finalizers ...string) *v1.PersistentVolumeClaim {
	pvc := batchTestPVC(name, false, finalizers...)
	pvc.Annotations = annotations
	return pvc
}

func TestAttachIntentReservationPatch(t *testing.T) {
	key := testUsedByKey
	dependent := string(attachintent.DependentPersistent)
	vksDependent := dependent + "," + attachintent.VKSNodeSuffix
	independent := string(attachintent.IndependentPersistent)
	dependentNonPersistent := string(attachintent.DependentNonPersistent)
	staleness := map[string]bool{liveVSCName: false, staleVSCName: true}

	tests := []struct {
		name          string
		pvc           *v1.PersistentVolumeClaim
		desired       string
		wantSet       map[string]string
		wantRemove    []string
		wantFinalizer bool
		wantLive      []string
		wantChecked   []string
	}{
		{
			name:          "absent key: value and finalizer are added",
			pvc:           pvcWithAnnotations("pvc-1", nil),
			desired:       dependent,
			wantSet:       map[string]string{key: dependent},
			wantFinalizer: true,
		},
		{
			name: "value already equal: nothing to write, markers are not checked",
			pvc: pvcWithAnnotations("pvc-1", map[string]string{key: dependent, liveMarkerKey: ""},
				cnsoperatortypes.CNSPvcFinalizer),
			desired: dependent,
		},
		{
			name:          "value already equal, finalizer missing: only the finalizer is added",
			pvc:           pvcWithAnnotations("pvc-1", map[string]string{key: dependent}),
			desired:       dependent,
			wantFinalizer: true,
		},
		{
			name:    "empty value written by an older release is overwritten",
			pvc:     pvcWithAnnotations("pvc-1", map[string]string{key: ""}, cnsoperatortypes.CNSPvcFinalizer),
			desired: dependent,
			wantSet: map[string]string{key: dependent},
		},
		{
			name:    "a different value is overwritten",
			pvc:     pvcWithAnnotations("pvc-1", map[string]string{key: independent}, cnsoperatortypes.CNSPvcFinalizer),
			desired: dependent,
			wantSet: map[string]string{key: dependent},
		},
		{
			name:          "blocking value kept for a non-blocking attach: only the finalizer, markers are not checked",
			pvc:           pvcWithAnnotations("pvc-1", map[string]string{key: dependent, liveMarkerKey: ""}),
			desired:       independent,
			wantFinalizer: true,
		},
		{
			name: "blocking value kept for a VKS node attach",
			pvc: pvcWithAnnotations("pvc-1", map[string]string{key: dependent},
				cnsoperatortypes.CNSPvcFinalizer),
			desired: vksDependent,
		},
		{
			name: "VKS node value raised to a blocking value after the marker check",
			pvc: pvcWithAnnotations("pvc-1", map[string]string{key: vksDependent, staleMarkerKey: ""},
				cnsoperatortypes.CNSPvcFinalizer),
			desired:     dependent,
			wantSet:     map[string]string{key: dependent},
			wantRemove:  []string{staleMarkerKey},
			wantChecked: []string{staleVSCName},
		},
		{
			name: "blocking value replaced by another blocking value after the marker check",
			pvc: pvcWithAnnotations("pvc-1", map[string]string{key: dependent},
				cnsoperatortypes.CNSPvcFinalizer),
			desired: dependentNonPersistent,
			wantSet: map[string]string{key: dependentNonPersistent},
		},
		{
			name: "blocking value with a live marker: nothing is written",
			pvc: pvcWithAnnotations("pvc-1", map[string]string{liveMarkerKey: "", staleMarkerKey: ""},
				cnsoperatortypes.CNSPvcFinalizer),
			desired:     dependent,
			wantLive:    []string{liveVSCName},
			wantChecked: []string{staleVSCName, liveVSCName},
		},
		{
			name:          "blocking value with only stale markers: value written and stale markers removed",
			pvc:           pvcWithAnnotations("pvc-1", map[string]string{staleMarkerKey: "", "other": "x"}),
			desired:       dependent,
			wantSet:       map[string]string{key: dependent},
			wantRemove:    []string{staleMarkerKey},
			wantFinalizer: true,
			wantChecked:   []string{staleVSCName},
		},
		{
			name: "VKS node value does not wait for a live marker and leaves it alone",
			pvc: pvcWithAnnotations("pvc-1", map[string]string{liveMarkerKey: "", staleMarkerKey: ""},
				cnsoperatortypes.CNSPvcFinalizer),
			desired: vksDependent,
			wantSet: map[string]string{key: vksDependent},
		},
		{
			name:    "independent value does not wait for a live marker",
			pvc:     pvcWithAnnotations("pvc-1", map[string]string{liveMarkerKey: ""}, cnsoperatortypes.CNSPvcFinalizer),
			desired: independent,
			wantSet: map[string]string{key: independent},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var checked []string
			isMarkerStale := func(vscName string) bool {
				checked = append(checked, vscName)
				return staleness[vscName]
			}
			patch, live, err := attachIntentReservationPatch(tc.pvc, key, tc.desired, isMarkerStale)
			require.NoError(t, err)
			assert.Equal(t, tc.wantLive, live)
			var gotSet map[string]string
			if patch.setValue {
				gotSet = map[string]string{key: patch.value}
			}
			assert.Equal(t, tc.wantSet, gotSet)
			assert.Equal(t, tc.wantRemove, patch.removeMarkers)
			assert.Equal(t, tc.wantFinalizer, patch.addFinalizer)
			assert.Equal(t, tc.wantChecked, checked)
		})
	}

	t.Run("a PVC that is being deleted is not reserved", func(t *testing.T) {
		_, _, err := attachIntentReservationPatch(deletingPVC("pvc-1"), key, dependent,
			func(string) bool { return true })
		assert.ErrorIs(t, err, errPvcBeingDeleted)
	})
}

func TestReservePvcWithAttachIntent(t *testing.T) {
	ctx := context.TODO()
	dependent := string(attachintent.DependentPersistent)

	t.Run("live marker: nothing is written and the attach waits", func(t *testing.T) {
		pvc, want := boundTestPVC(t, pvcWithAnnotations("pvc-1", map[string]string{liveMarkerKey: ""}))
		clientset := k8sFake.NewClientset(pvc)
		snapClient := fakesnapshot.NewClientset(liveVSC(liveVSCName))
		_, err := reservePvcWithAttachIntent(ctx, clientset, snapClient.SnapshotV1(), "pvc-1", testNamespace,
			"test-uuid", want, dependent)
		var waitErr *waitingForSnapshotError
		require.ErrorAs(t, err, &waitErr)
		assert.Equal(t, []string{liveVSCName}, waitErr.vscNames)
		assert.Contains(t, err.Error(), liveVSCName)
		assert.Equal(t, 0, countPVCPatches(clientset, "pvc-1"))
	})

	t.Run("stale marker of a deleted VSC: removed in the same patch as the value", func(t *testing.T) {
		pvc, want := boundTestPVC(t, pvcWithAnnotations("pvc-1", map[string]string{staleMarkerKey: ""}))
		clientset := k8sFake.NewClientset(pvc)
		snapClient := fakesnapshot.NewClientset()
		_, err := reservePvcWithAttachIntent(ctx, clientset, snapClient.SnapshotV1(), "pvc-1",
			testNamespace, "test-uuid", want, dependent)
		require.NoError(t, err)
		pvc = getTestPVC(t, clientset, "pvc-1")
		assert.Equal(t, dependent, pvc.Annotations[testUsedByKey])
		assert.NotContains(t, pvc.Annotations, staleMarkerKey)
		assert.Contains(t, pvc.Finalizers, cnsoperatortypes.CNSPvcFinalizer)
		assert.Equal(t, 1, countPVCPatches(clientset, "pvc-1"))
	})

	t.Run("VSC read error counts as a live snapshot", func(t *testing.T) {
		pvc, want := boundTestPVC(t, pvcWithAnnotations("pvc-1", map[string]string{liveMarkerKey: ""}))
		clientset := k8sFake.NewClientset(pvc)
		snapClient := fakesnapshot.NewClientset()
		snapClient.PrependReactor("get", "volumesnapshotcontents",
			func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("api server unavailable")
			})
		_, err := reservePvcWithAttachIntent(ctx, clientset, snapClient.SnapshotV1(), "pvc-1", testNamespace,
			"test-uuid", want, dependent)
		var waitErr *waitingForSnapshotError
		assert.ErrorAs(t, err, &waitErr)
		assert.Equal(t, 0, countPVCPatches(clientset, "pvc-1"))
	})

	t.Run("a snapshot that starts between the read and the patch is seen on the retry", func(t *testing.T) {
		pvc, want := boundTestPVC(t, pvcWithAnnotations("pvc-1", nil))
		clientset := k8sFake.NewClientset(pvc)
		snapClient := fakesnapshot.NewClientset(liveVSC(liveVSCName))
		first := true
		clientset.PrependReactor("patch", "persistentvolumeclaims",
			func(k8stesting.Action) (bool, runtime.Object, error) {
				if !first {
					return false, nil, nil
				}
				first = false
				// CreateSnapshot writes its marker after the reservation read the PVC. The fake clientset
				// is locked while reactors run, so the tracker is used directly.
				gvr := schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}
				obj, err := clientset.Tracker().Get(gvr, testNamespace, "pvc-1")
				if err != nil {
					return true, nil, err
				}
				pvc := obj.(*v1.PersistentVolumeClaim).DeepCopy()
				pvc.Annotations = map[string]string{liveMarkerKey: ""}
				if err := clientset.Tracker().Update(gvr, pvc, testNamespace); err != nil {
					return true, nil, err
				}
				return true, nil, apierrors.NewConflict(
					schema.GroupResource{Resource: "persistentvolumeclaims"}, "pvc-1", errors.New("changed"))
			})
		_, err := reservePvcWithAttachIntent(ctx, clientset, snapClient.SnapshotV1(), "pvc-1", testNamespace,
			"test-uuid", want, dependent)
		var waitErr *waitingForSnapshotError
		require.ErrorAs(t, err, &waitErr)
		assert.NotContains(t, getTestPVC(t, clientset, "pvc-1").Annotations, testUsedByKey)
	})

	t.Run("value already present: no write", func(t *testing.T) {
		pvc, want := boundTestPVC(t, pvcWithAnnotations("pvc-1", map[string]string{testUsedByKey: dependent},
			cnsoperatortypes.CNSPvcFinalizer))
		clientset := k8sFake.NewClientset(pvc)
		_, err := reservePvcWithAttachIntent(ctx, clientset, fakesnapshot.NewClientset().SnapshotV1(),
			"pvc-1", testNamespace, "test-uuid", want, dependent)
		require.NoError(t, err)
		assert.Equal(t, 0, countPVCPatches(clientset, "pvc-1"))
	})

	t.Run("blocking value kept for a non-blocking attach: reported, not written", func(t *testing.T) {
		pvc, want := boundTestPVC(t, pvcWithAnnotations("pvc-1", map[string]string{testUsedByKey: dependent},
			cnsoperatortypes.CNSPvcFinalizer))
		clientset := k8sFake.NewClientset(pvc)
		keptStricter, err := reservePvcWithAttachIntent(ctx, clientset, fakesnapshot.NewClientset().SnapshotV1(),
			"pvc-1", testNamespace, "test-uuid", want, string(attachintent.IndependentPersistent))
		require.NoError(t, err)
		assert.True(t, keptStricter)
		assert.Equal(t, dependent, getTestPVC(t, clientset, "pvc-1").Annotations[testUsedByKey])
		assert.Equal(t, 0, countPVCPatches(clientset, "pvc-1"))
	})

	t.Run("a PVC recreated with the same name is not reserved", func(t *testing.T) {
		pvc, want := boundTestPVC(t, pvcWithAnnotations("pvc-1", nil))
		want.uid = "uid-of-the-deleted-pvc"
		clientset := k8sFake.NewClientset(pvc)
		_, err := reservePvcWithAttachIntent(ctx, clientset, fakesnapshot.NewClientset().SnapshotV1(), "pvc-1",
			testNamespace, "test-uuid", want, dependent)
		assert.ErrorIs(t, err, errPvcChanged)
		assert.Equal(t, 0, countPVCPatches(clientset, "pvc-1"))
	})

	t.Run("a PVC that is being deleted is not reserved", func(t *testing.T) {
		clientset := k8sFake.NewClientset(deletingPVC("pvc-1", "kubernetes.io/pvc-protection"))
		want := pvcIdentity{}
		_, err := reservePvcWithAttachIntent(ctx, clientset, fakesnapshot.NewClientset().SnapshotV1(), "pvc-1",
			testNamespace, "test-uuid", want, dependent)
		assert.ErrorIs(t, err, errPvcBeingDeleted)
		assert.Equal(t, 0, countPVCPatches(clientset, "pvc-1"))
	})
}

// newAttachIntentTestSetup is newReservationTestSetup with the protection enabled, the given VM labels and a
// snapshot client holding vscs.
func newAttachIntentTestSetup(t *testing.T, vmLabels map[string]string, vscs []runtime.Object,
	pvcs ...*v1.PersistentVolumeClaim) (*v1alpha1.CnsNodeVMBatchAttachment, *Reconciler,
	*reservationCheckingVolumeManager, *k8sFake.Clientset, *snapfake.Clientset) {
	t.Helper()
	withAttachIntent(t)
	instance, r, volumeManager, clientset := newReservationTestSetup(t, pvcs...)
	setTestVMLabels(t, r, vmLabels)
	snapClient := fakesnapshot.NewClientset(vscs...)
	r.snapshotClient = snapClient
	return instance, r, volumeManager, clientset, snapClient
}

func TestProcessBatchAttachWaitsForSnapshotOnDependentAttach(t *testing.T) {
	instance, r, volumeManager, clientset, _ := newAttachIntentTestSetup(t, nil,
		[]runtime.Object{liveVSC(liveVSCName)},
		pvcWithAnnotations("pvc-1", map[string]string{liveMarkerKey: ""}), batchTestPVC("pvc-2", false))

	err := r.processBatchAttach(context.TODO(), clientset, testVM(), testVMCR(), instance,
		map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"})

	var waitErr *waitingForSnapshotError
	require.ErrorAs(t, err, &waitErr, "the reconcile fails so it is retried")
	assert.Equal(t, []string{"vol-2"}, volumeManager.attachedIDs, "only the volume without a snapshot is attached")
	assert.Equal(t, map[string]reservationAtAttach{"vol-2": {usedBy: "dependent_persistent", finalizer: true}},
		volumeManager.atAttach)
	assertVolumeCondition(t, instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonWaitingForSnapshot, liveVSCName)
	assertVolumeCondition(t, instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	pvc1 := getTestPVC(t, clientset, "pvc-1")
	assert.NotContains(t, pvc1.Annotations, testUsedByKey, "nothing is written on the waiting PVC")
	assert.Contains(t, pvc1.Annotations, liveMarkerKey)
}

func TestProcessBatchAttachRemovesStaleMarkerWithTheValue(t *testing.T) {
	instance, r, volumeManager, clientset, _ := newAttachIntentTestSetup(t, nil,
		[]runtime.Object{readyVSC(staleVSCName)},
		pvcWithAnnotations("pvc-1", map[string]string{staleMarkerKey: ""}))
	instance.Spec.Volumes = instance.Spec.Volumes[:1]

	require.NoError(t, r.processBatchAttach(context.TODO(), clientset, testVM(), testVMCR(), instance,
		map[string]string{"pvc-1": "vol-1"}))
	assert.Equal(t, map[string]reservationAtAttach{"vol-1": {usedBy: "dependent_persistent", finalizer: true}},
		volumeManager.atAttach)
	pvc1 := getTestPVC(t, clientset, "pvc-1")
	assert.NotContains(t, pvc1.Annotations, staleMarkerKey)
	assert.Equal(t, 1, countPVCPatches(clientset, "pvc-1"), "the value and the marker removal are one patch")
}

func TestProcessBatchAttachVKSNodeDoesNotWaitForSnapshot(t *testing.T) {
	instance, r, volumeManager, clientset, snapClient := newAttachIntentTestSetup(t, capwVKSLabels,
		[]runtime.Object{liveVSC(liveVSCName)},
		pvcWithAnnotations("pvc-1", map[string]string{liveMarkerKey: ""}))
	instance.Spec.Volumes = instance.Spec.Volumes[:1]

	require.NoError(t, r.processBatchAttach(context.TODO(), clientset, testVM(), vmCRfromClient(t, r), instance,
		map[string]string{"pvc-1": "vol-1"}))
	assert.Equal(t, map[string]reservationAtAttach{
		"vol-1": {usedBy: "dependent_persistent,vks-node", finalizer: true}}, volumeManager.atAttach)
	assert.Contains(t, getTestPVC(t, clientset, "pvc-1").Annotations, liveMarkerKey, "the live marker stays")
	assert.Empty(t, snapClient.Actions(), "no VolumeSnapshotContent is read for a VKS node attach")
}

func TestProcessBatchAttachIndependentDiskDoesNotWaitForSnapshot(t *testing.T) {
	instance, r, volumeManager, clientset, snapClient := newAttachIntentTestSetup(t, nil,
		[]runtime.Object{liveVSC(liveVSCName)},
		pvcWithAnnotations("pvc-1", map[string]string{liveMarkerKey: ""}))
	instance.Spec.Volumes = instance.Spec.Volumes[:1]
	instance.Spec.Volumes[0].PersistentVolumeClaim.DiskMode = v1alpha1.IndependentPersistent

	require.NoError(t, r.processBatchAttach(context.TODO(), clientset, testVM(), testVMCR(), instance,
		map[string]string{"pvc-1": "vol-1"}))
	assert.Equal(t, map[string]reservationAtAttach{"vol-1": {usedBy: "independent_persistent", finalizer: true}},
		volumeManager.atAttach)
	assert.Empty(t, snapClient.Actions())
}

func TestProcessBatchAttachOverwritesDifferentValue(t *testing.T) {
	instance, r, volumeManager, clientset, _ := newAttachIntentTestSetup(t, nil, nil,
		pvcWithAnnotations("pvc-1", map[string]string{testUsedByKey: "independent_persistent"},
			cnsoperatortypes.CNSPvcFinalizer))
	instance.Spec.Volumes = instance.Spec.Volumes[:1]

	require.NoError(t, r.processBatchAttach(context.TODO(), clientset, testVM(), testVMCR(), instance,
		map[string]string{"pvc-1": "vol-1"}))
	assert.Equal(t, map[string]reservationAtAttach{"vol-1": {usedBy: "dependent_persistent", finalizer: true}},
		volumeManager.atAttach, "the value written before the attach is the mode of this attach")
}

func TestProcessBatchAttachProtectionDisabledIgnoresMarkers(t *testing.T) {
	// The protection is disabled by default in tests: the PVC is reserved as before, with an empty value, and
	// snapshot markers play no part.
	instance, r, volumeManager, clientset := newReservationTestSetup(t,
		pvcWithAnnotations("pvc-1", map[string]string{liveMarkerKey: ""}))
	instance.Spec.Volumes = instance.Spec.Volumes[:1]
	require.False(t, isAttachedDiskSnapshotProtectionEnabled)

	require.NoError(t, r.processBatchAttach(context.TODO(), clientset, testVM(), testVMCR(), instance,
		map[string]string{"pvc-1": "vol-1"}))
	assert.Equal(t, map[string]reservationAtAttach{"vol-1": {usedBy: "", finalizer: true}}, volumeManager.atAttach)
}

func TestProcessBatchAttachProtectionEnabledWithoutSnapshotClient(t *testing.T) {
	withAttachIntent(t)
	instance, r, volumeManager, clientset := newReservationTestSetup(t, batchTestPVC("pvc-1", false))
	instance.Spec.Volumes = instance.Spec.Volumes[:1]
	r.snapshotClient = nil

	err := r.processBatchAttach(context.TODO(), clientset, testVM(), testVMCR(), instance,
		map[string]string{"pvc-1": "vol-1"})
	require.Error(t, err)
	assert.Empty(t, volumeManager.attachedIDs, "a running snapshot cannot be ruled out, so nothing is attached")
	assertVolumeCondition(t, instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, "not initialized")
}

func TestGetVmInSameNamespaceReturnsLabels(t *testing.T) {
	instance := setupTestCnsNodeVMBatchAttachment()
	r := setTestEnvironment(&instance, false)
	setTestVMLabels(t, r, capwVKSLabels)

	vm, err := getVmInSameNamespace(context.TODO(), r.vmOperatorClient, testCnsNodeVMBatchAttachmentName,
		"TEST-UUID", testNamespace)
	require.NoError(t, err)
	require.NotNil(t, vm)
	assert.True(t, attachintent.IsVKSNode(vm.Labels))

	vm, err = getVmInSameNamespace(context.TODO(), r.vmOperatorClient, testCnsNodeVMBatchAttachmentName,
		"other-uuid", testNamespace)
	require.NoError(t, err)
	assert.Nil(t, vm, "a VM with another instance UUID is not returned, so its labels are never used")
}

var (
	dependentValue   = string(attachintent.DependentPersistent)
	independentValue = string(attachintent.IndependentPersistent)
)

// recordLowering replaces lowerAttachIntentFn for the test. Each call is recorded (PVC -> value) and
// returns err; with a nil err, the real lowering runs.
func recordLowering(t *testing.T, err error) map[string]string {
	t.Helper()
	calls := make(map[string]string)
	orig := lowerAttachIntentFn
	t.Cleanup(func() { lowerAttachIntentFn = orig })
	lowerAttachIntentFn = func(ctx context.Context, k8sClient kubernetes.Interface, pvcName, namespace,
		vmInstanceUUID, desiredValue string) error {
		calls[pvcName] = desiredValue
		if err != nil {
			return err
		}
		return orig(ctx, k8sClient, pvcName, namespace, vmInstanceUUID, desiredValue)
	}
	return calls
}

// setVolumeIDs makes the informer lookup of the test resolve PVCs to volumeIDs (PVC name -> volumeID).
func setVolumeIDs(t *testing.T, pvcToVolumeID map[string]string) {
	t.Helper()
	o, ok := commonco.ContainerOrchestratorUtility.(*pvcLookupOrchestrator)
	require.True(t, ok)
	o.volumeIDs = make(map[string]string, len(pvcToVolumeID))
	for pvc, volumeID := range pvcToVolumeID {
		o.volumeIDs[testNamespace+"/"+pvc] = volumeID
	}
}

// independentBacking returns the backing of a disk attached as described by batchVolumeSpec, but in
// independent persistent mode.
func independentBacking(unitNumber int32) FCDBackingDetails {
	backing := batchBacking(unitNumber)
	backing.DiskMode = string(v1alpha1.IndependentPersistent)
	return backing
}

func TestAttachIntentLoweringPatch(t *testing.T) {
	key := testUsedByKey
	vksDependent := dependentValue + "," + attachintent.VKSNodeSuffix
	tests := []struct {
		name    string
		stored  map[string]string
		desired string
		wantSet map[string]string
	}{
		{"blocking value lowered to independent", map[string]string{key: dependentValue}, independentValue,
			map[string]string{key: independentValue}},
		{"blocking value lowered to VKS node", map[string]string{key: dependentValue}, vksDependent,
			map[string]string{key: vksDependent}},
		{"missing key is not added", nil, independentValue, nil},
		{"empty value is left alone", map[string]string{key: ""}, independentValue, nil},
		{"non-blocking value is left alone", map[string]string{key: vksDependent}, independentValue, nil},
		{"blocking value is never replaced by another blocking value",
			map[string]string{key: dependentValue}, string(attachintent.DependentNonPersistent), nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			patch := attachIntentLoweringPatch(pvcWithAnnotations("pvc-1", tc.stored), key, tc.desired)
			assert.Equal(t, tc.wantSet, patch.Set)
			assert.Empty(t, patch.Remove)
		})
	}
}

func TestLowerAttachIntent(t *testing.T) {
	ctx := context.TODO()

	t.Run("blocking value is lowered and nothing else changes", func(t *testing.T) {
		clientset := k8sFake.NewClientset(pvcWithAnnotations("pvc-1",
			map[string]string{testUsedByKey: dependentValue, liveMarkerKey: ""}, cnsoperatortypes.CNSPvcFinalizer))
		require.NoError(t, lowerAttachIntent(ctx, clientset, "pvc-1", testNamespace, "test-uuid", independentValue))
		pvc := getTestPVC(t, clientset, "pvc-1")
		assert.Equal(t, independentValue, pvc.Annotations[testUsedByKey])
		assert.Contains(t, pvc.Annotations, liveMarkerKey, "lowering does not touch snapshot markers")
		assert.Equal(t, 1, countPVCPatches(clientset, "pvc-1"))
	})

	t.Run("value that does not block is not written", func(t *testing.T) {
		clientset := k8sFake.NewClientset(pvcWithAnnotations("pvc-1",
			map[string]string{testUsedByKey: independentValue}))
		require.NoError(t, lowerAttachIntent(ctx, clientset, "pvc-1", testNamespace, "test-uuid", independentValue))
		assert.Equal(t, 0, countPVCPatches(clientset, "pvc-1"))
	})

	t.Run("a conflict re-reads the PVC and decides again", func(t *testing.T) {
		clientset := k8sFake.NewClientset(pvcWithAnnotations("pvc-1", map[string]string{testUsedByKey: dependentValue}))
		first := true
		clientset.PrependReactor("patch", "persistentvolumeclaims",
			func(k8stesting.Action) (bool, runtime.Object, error) {
				if !first {
					return false, nil, nil
				}
				first = false
				// The detach removed the key after the read. The fake clientset is locked while
				// reactors run, so the tracker is used directly.
				gvr := schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}
				obj, err := clientset.Tracker().Get(gvr, testNamespace, "pvc-1")
				if err != nil {
					return true, nil, err
				}
				pvc := obj.(*v1.PersistentVolumeClaim).DeepCopy()
				pvc.Annotations = nil
				if err := clientset.Tracker().Update(gvr, pvc, testNamespace); err != nil {
					return true, nil, err
				}
				return true, nil, apierrors.NewConflict(
					schema.GroupResource{Resource: "persistentvolumeclaims"}, "pvc-1", errors.New("changed"))
			})
		require.NoError(t, lowerAttachIntent(ctx, clientset, "pvc-1", testNamespace, "test-uuid", independentValue))
		assert.NotContains(t, getTestPVC(t, clientset, "pvc-1").Annotations, testUsedByKey,
			"a key removed in between is not added back")
	})

	t.Run("a PVC that is gone is not an error", func(t *testing.T) {
		clientset := k8sFake.NewClientset()
		assert.NoError(t, lowerAttachIntent(ctx, clientset, "pvc-1", testNamespace, "test-uuid", independentValue))
	})

	t.Run("an API error is returned", func(t *testing.T) {
		clientset := k8sFake.NewClientset(pvcWithAnnotations("pvc-1", map[string]string{testUsedByKey: dependentValue}))
		clientset.PrependReactor("patch", "persistentvolumeclaims",
			func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("etcd unavailable")
			})
		err := lowerAttachIntent(ctx, clientset, "pvc-1", testNamespace, "test-uuid", independentValue)
		assert.ErrorContains(t, err, "etcd unavailable")
	})
}

// newModeChangeTestSetup returns a one-volume setup with the protection enabled, where pvc-1 holds the blocking
// value from an earlier dependent attach and the spec now asks for an independent attach.
func newModeChangeTestSetup(t *testing.T) (*v1alpha1.CnsNodeVMBatchAttachment, *Reconciler,
	*reservationCheckingVolumeManager, *k8sFake.Clientset) {
	t.Helper()
	instance, r, volumeManager, clientset, _ := newAttachIntentTestSetup(t, nil, nil,
		pvcWithAnnotations("pvc-1", map[string]string{testUsedByKey: dependentValue},
			cnsoperatortypes.CNSPvcFinalizer))
	instance.Spec.Volumes = instance.Spec.Volumes[:1]
	instance.Spec.Volumes[0].PersistentVolumeClaim.DiskMode = v1alpha1.IndependentPersistent
	return instance, r, volumeManager, clientset
}

func TestProcessBatchAttachKeepsBlockingValueWhileEarlierAttachIsUnknown(t *testing.T) {
	// An earlier dependent attach got no result from CNS, so its task may still be running. The spec now
	// asks for an independent attach, and CNS again returns no result. The blocking value must stay, so a
	// snapshot cannot overlap a dependent attach that may still complete.
	instance, r, volumeManager, clientset := newModeChangeTestSetup(t)
	volumeManager.batchErr = errors.New("task monitoring lost")
	lowered := recordLowering(t, nil)

	err := r.processBatchAttach(context.TODO(), clientset, testVM(), testVMCR(), instance,
		map[string]string{"pvc-1": "vol-1"})
	require.Error(t, err)
	assert.Equal(t, map[string]reservationAtAttach{"vol-1": {usedBy: dependentValue, finalizer: true}},
		volumeManager.atAttach, "the blocking value is kept while the attach is sent")
	assert.Empty(t, lowered)
	assert.Equal(t, dependentValue, getTestPVC(t, clientset, "pvc-1").Annotations[testUsedByKey])
	assert.Equal(t, 0, countPVCPatches(clientset, "pvc-1"))
}

func TestProcessBatchAttachKeepsBlockingValueWhenAttachFails(t *testing.T) {
	instance, r, volumeManager, clientset := newModeChangeTestSetup(t)
	volumeManager.failVolumes = map[string]bool{"vol-1": true}
	lowered := recordLowering(t, nil)

	_ = r.processBatchAttach(context.TODO(), clientset, testVM(), testVMCR(), instance,
		map[string]string{"pvc-1": "vol-1"})
	assertVolumeCondition(t, instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, "CNS failed to attach")
	assert.Empty(t, lowered)
	assert.Equal(t, dependentValue, getTestPVC(t, clientset, "pvc-1").Annotations[testUsedByKey])
}

func TestProcessBatchAttachLowersValueOnceAttached(t *testing.T) {
	instance, r, volumeManager, clientset := newModeChangeTestSetup(t)

	require.NoError(t, r.processBatchAttach(context.TODO(), clientset, testVM(), testVMCR(), instance,
		map[string]string{"pvc-1": "vol-1"}))
	assert.Equal(t, map[string]reservationAtAttach{"vol-1": {usedBy: dependentValue, finalizer: true}},
		volumeManager.atAttach, "the value is lowered only after the attach")
	assert.Equal(t, independentValue, getTestPVC(t, clientset, "pvc-1").Annotations[testUsedByKey])
	assertVolumeCondition(t, instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
}

func TestProcessBatchAttachLoweringFailureKeepsVolumeAttached(t *testing.T) {
	instance, r, _, clientset := newModeChangeTestSetup(t)
	recordLowering(t, errors.New("etcd unavailable"))

	err := r.processBatchAttach(context.TODO(), clientset, testVM(), testVMCR(), instance,
		map[string]string{"pvc-1": "vol-1"})
	require.ErrorContains(t, err, "etcd unavailable", "the reconcile fails so the lowering is retried")
	assertVolumeCondition(t, instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	assert.Equal(t, dependentValue, getTestPVC(t, clientset, "pvc-1").Annotations[testUsedByKey])
}

func TestLowerAttachIntentsOfAttachedDisks(t *testing.T) {
	vksDependent := dependentValue + "," + attachintent.VKSNodeSuffix
	tests := []struct {
		name        string
		vmLabels    map[string]string
		stored      string
		specMode    v1alpha1.DiskMode
		attached    map[string]FCDBackingDetails
		wantLowered map[string]string
	}{
		{
			name:        "disk attached with the independent spec mode: lowered",
			stored:      dependentValue,
			specMode:    v1alpha1.IndependentPersistent,
			attached:    map[string]FCDBackingDetails{"vol-1": independentBacking(1)},
			wantLowered: map[string]string{"pvc-1": independentValue},
		},
		{
			name:        "disk still attached with the dependent mode: kept",
			stored:      dependentValue,
			specMode:    v1alpha1.IndependentPersistent,
			attached:    map[string]FCDBackingDetails{"vol-1": batchBacking(1)},
			wantLowered: map[string]string{},
		},
		{
			name:        "disk not attached: kept",
			stored:      dependentValue,
			specMode:    v1alpha1.IndependentPersistent,
			attached:    map[string]FCDBackingDetails{},
			wantLowered: map[string]string{},
		},
		{
			name:        "dependent persistent disk of a VKS node: lowered to the VKS node value",
			vmLabels:    capwVKSLabels,
			stored:      dependentValue,
			specMode:    v1alpha1.Persistent,
			attached:    map[string]FCDBackingDetails{"vol-1": batchBacking(1)},
			wantLowered: map[string]string{"pvc-1": vksDependent},
		},
		{
			name:        "dependent persistent disk of a VM that is not a VKS node: kept",
			stored:      dependentValue,
			specMode:    v1alpha1.Persistent,
			attached:    map[string]FCDBackingDetails{"vol-1": batchBacking(1)},
			wantLowered: map[string]string{},
		},
		{
			name:        "value that does not block: nothing to do",
			stored:      independentValue,
			specMode:    v1alpha1.IndependentPersistent,
			attached:    map[string]FCDBackingDetails{"vol-1": independentBacking(1)},
			wantLowered: map[string]string{},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			instance, r, _, clientset, _ := newAttachIntentTestSetup(t, tc.vmLabels, nil,
				pvcWithAnnotations("pvc-1", map[string]string{testUsedByKey: tc.stored},
					cnsoperatortypes.CNSPvcFinalizer))
			instance.Spec.Volumes = instance.Spec.Volumes[:1]
			instance.Spec.Volumes[0].PersistentVolumeClaim.DiskMode = tc.specMode
			setVolumeIDs(t, map[string]string{"pvc-1": "vol-1"})
			lowered := recordLowering(t, nil)

			require.NoError(t, r.lowerAttachIntentsOfAttachedDisks(context.TODO(), clientset, instance, tc.attached,
				vmCRfromClient(t, r)))
			assert.Equal(t, tc.wantLowered, lowered)
			if len(tc.wantLowered) == 0 {
				assert.Empty(t, clientset.Actions(), "a PVC that needs no change costs no API call")
			} else {
				assert.Equal(t, tc.wantLowered["pvc-1"], getTestPVC(t, clientset, "pvc-1").Annotations[testUsedByKey])
			}
		})
	}
}

func TestReconcileRetriesLoweringOfAttachedDisk(t *testing.T) {
	// The disk is attached with the independent spec mode and its status is Attached, so it is not attached
	// again. The PVC still holds the blocking value because the lowering after the attach failed. The next
	// reconcile lowers it.
	instance, r, volumeManager, clientset := newModeChangeTestSetup(t)
	setVolumeIDs(t, map[string]string{"pvc-1": "vol-1"})

	err := r.reconcileInstanceWithoutDeletionTimestamp(context.TODO(), clientset, instance,
		map[string]volumeToDetach{}, map[string]string{}, map[string]FCDBackingDetails{"vol-1": independentBacking(1)},
		testVM(), testVMCR())
	require.NoError(t, err)
	assert.Empty(t, volumeManager.attachedIDs)
	assert.Equal(t, independentValue, getTestPVC(t, clientset, "pvc-1").Annotations[testUsedByKey])
}

func TestReconcileDoesNotLowerWithProtectionDisabled(t *testing.T) {
	instance, r, _, clientset := newReservationTestSetup(t,
		pvcWithAnnotations("pvc-1", map[string]string{testUsedByKey: dependentValue}, cnsoperatortypes.CNSPvcFinalizer))
	instance.Spec.Volumes = instance.Spec.Volumes[:1]
	instance.Spec.Volumes[0].PersistentVolumeClaim.DiskMode = v1alpha1.IndependentPersistent
	setVolumeIDs(t, map[string]string{"pvc-1": "vol-1"})
	require.False(t, isAttachedDiskSnapshotProtectionEnabled)

	require.NoError(t, r.reconcileInstanceWithoutDeletionTimestamp(context.TODO(), clientset, instance,
		map[string]volumeToDetach{}, map[string]string{}, map[string]FCDBackingDetails{"vol-1": independentBacking(1)},
		testVM(), testVMCR()))
	assert.Empty(t, clientset.Actions())
}

// A volume is removed from the VM and its PVC is added back under a new volume name with another disk mode.
// vm-operator allows this at any time, as only the disk mode of an existing volume entry is immutable. The
// batch spec then asks for the same disk with a new mode. If the earlier dependent attach got no result from
// CNS, its task may still be running and the disk is not on the VM yet. The blocking value must stay until the
// attach with the new mode is confirmed, so a snapshot cannot overlap the dependent attach.
func TestReconcileKeepsBlockingValueWhenVolumeIsReaddedWithAnotherMode(t *testing.T) {
	ctx := context.TODO()
	withAttachIntent(t)
	instance := newReservationTestInstance()
	instance.Spec.Volumes = instance.Spec.Volumes[:1]
	r := setTestEnvironment(&instance, false)
	r.snapshotClient = fakesnapshot.NewClientset()
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{testNamespace + "/pvc-1": "vol-1"},
		pvcNames:  map[string]string{"vol-1": testNamespace + "/pvc-1"},
		pvcs:      map[string]*v1.PersistentVolumeClaim{testNamespace + "/pvc-1": batchTestPVC("pvc-1", false)},
	})
	clientset := k8sFake.NewClientset(bindPVCs(t, map[string]string{"pvc-1": "vol-1"},
		batchTestPVC("pvc-1", false))...)
	stubBatchAttachmentReconcileClients(t, clientset)
	// The disk is never seen on the VM: the earlier attach task has not finished.
	stubAttachedFCDs(t, map[string]FCDBackingDetails{})
	volumeManager := &reservationCheckingVolumeManager{k8sClient: clientset,
		volumeIDToPVC: map[string]string{"vol-1": "pvc-1"}, batchErr: errors.New("task monitoring lost")}
	r.volumeManager = volumeManager
	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: instance.Name, Namespace: instance.Namespace}}
	current := func() *v1alpha1.CnsNodeVMBatchAttachment {
		t.Helper()
		got := &v1alpha1.CnsNodeVMBatchAttachment{}
		require.NoError(t, r.client.Get(ctx, req.NamespacedName, got))
		return got
	}

	// 1. Dependent attach. CNS returns no result, so whether the disk gets attached is not known.
	_, err := r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, dependentValue, getTestPVC(t, clientset, "pvc-1").Annotations[testUsedByKey])
	assertVolumeCondition(t, current(), "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, "no attach result")

	// 2. The volume is removed and the PVC is added back as disk-1b in independent persistent mode. CNS again
	// returns no result.
	updated := current()
	readded := batchVolumeSpec("disk-1b", "pvc-1", 1)
	readded.PersistentVolumeClaim.DiskMode = v1alpha1.IndependentPersistent
	updated.Spec.Volumes = []v1alpha1.VolumeSpec{readded}
	require.NoError(t, r.client.Update(ctx, updated))

	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, reservationAtAttach{usedBy: dependentValue, finalizer: true}, volumeManager.atAttach["vol-1"],
		"the independent attach is sent while the PVC keeps the blocking value")
	pvc := getTestPVC(t, clientset, "pvc-1")
	assert.Equal(t, dependentValue, pvc.Annotations[testUsedByKey],
		"the blocking value stays while the earlier dependent attach may still complete")
	assert.Contains(t, pvc.Finalizers, cnsoperatortypes.CNSPvcFinalizer)
	got := current()
	assert.Nil(t, findVolumeStatus(got, "disk-1"), "the entry of the removed volume name is dropped")
	assertVolumeCondition(t, got, "disk-1b", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, "no attach result")

	// 3. CNS reports the independent attach. Only now is the value lowered.
	volumeManager.batchErr = nil
	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, independentValue, getTestPVC(t, clientset, "pvc-1").Annotations[testUsedByKey])
	assertVolumeCondition(t, current(), "disk-1b", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
}

// The opposite direction: a volume attached in independent mode is removed and its PVC is added back in
// dependent mode while a snapshot of the disk is still being taken. Raising the value needs no confirmation
// of the attach, but it must wait for the snapshot. Once the snapshot is done, the blocking value is written
// before the attach, in the same patch as the removal of the stale marker, and nothing is lowered.
func TestReconcileRaisesValueWhenVolumeIsReaddedInDependentMode(t *testing.T) {
	ctx := context.TODO()
	withAttachIntent(t)
	instance := newReservationTestInstance()
	instance.Spec.Volumes = instance.Spec.Volumes[:1]
	instance.Spec.Volumes[0].PersistentVolumeClaim.DiskMode = v1alpha1.IndependentPersistent
	r := setTestEnvironment(&instance, false)
	snapClient := fakesnapshot.NewClientset(liveVSC(liveVSCName))
	r.snapshotClient = snapClient
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{testNamespace + "/pvc-1": "vol-1"},
		pvcNames:  map[string]string{"vol-1": testNamespace + "/pvc-1"},
		pvcs:      map[string]*v1.PersistentVolumeClaim{testNamespace + "/pvc-1": batchTestPVC("pvc-1", false)},
	})
	clientset := k8sFake.NewClientset(bindPVCs(t, map[string]string{"pvc-1": "vol-1"},
		batchTestPVC("pvc-1", false))...)
	stubBatchAttachmentReconcileClients(t, clientset)
	stubAttachedFCDs(t, map[string]FCDBackingDetails{})
	volumeManager := &reservationCheckingVolumeManager{k8sClient: clientset,
		volumeIDToPVC: map[string]string{"vol-1": "pvc-1"}}
	r.volumeManager = volumeManager
	lowered := recordLowering(t, nil)
	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: instance.Name, Namespace: instance.Namespace}}
	current := func() *v1alpha1.CnsNodeVMBatchAttachment {
		t.Helper()
		got := &v1alpha1.CnsNodeVMBatchAttachment{}
		require.NoError(t, r.client.Get(ctx, req.NamespacedName, got))
		return got
	}

	// 1. Independent attach.
	_, err := r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, independentValue, getTestPVC(t, clientset, "pvc-1").Annotations[testUsedByKey])

	// 2. A snapshot starts, then the volume is removed and the PVC is added back as disk-1b in dependent mode.
	// The attach waits and the value is not changed.
	pvc := getTestPVC(t, clientset, "pvc-1")
	pvc.Annotations[liveMarkerKey] = ""
	_, err = clientset.CoreV1().PersistentVolumeClaims(testNamespace).Update(ctx, pvc, metav1.UpdateOptions{})
	require.NoError(t, err)
	updated := current()
	updated.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1b", "pvc-1", 1)}
	require.NoError(t, r.client.Update(ctx, updated))
	attachCalls := len(volumeManager.attachedIDs)

	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.Len(t, volumeManager.attachedIDs, attachCalls, "the dependent attach is not sent")
	assert.Equal(t, independentValue, getTestPVC(t, clientset, "pvc-1").Annotations[testUsedByKey])
	assertVolumeCondition(t, current(), "disk-1b", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonWaitingForSnapshot, liveVSCName)

	// 3. The snapshot is done. The blocking value is written before the attach, with the marker removal.
	ready := readyVSC(liveVSCName)
	_, err = snapClient.SnapshotV1().VolumeSnapshotContents().Update(ctx, ready, metav1.UpdateOptions{})
	require.NoError(t, err)
	patchesBefore := countPVCPatches(clientset, "pvc-1")

	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, reservationAtAttach{usedBy: dependentValue, finalizer: true}, volumeManager.atAttach["vol-1"],
		"the blocking value is on the PVC when CNS receives the attach")
	pvc = getTestPVC(t, clientset, "pvc-1")
	assert.Equal(t, dependentValue, pvc.Annotations[testUsedByKey])
	assert.NotContains(t, pvc.Annotations, liveMarkerKey)
	assert.Equal(t, patchesBefore+1, countPVCPatches(clientset, "pvc-1"),
		"the value and the marker removal are one patch")
	assertVolumeCondition(t, current(), "disk-1b", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	assert.Empty(t, lowered, "raising a value never goes through the lowering")
}
