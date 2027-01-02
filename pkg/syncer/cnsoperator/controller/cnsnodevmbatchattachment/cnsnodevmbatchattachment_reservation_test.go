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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	k8sFake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	cnsopapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	cnsopv1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/conditions"
	unittestcommon "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

const reservationTestVM = "test-uuid"

var reservationTestAnnotation = cnsoperatortypes.UsedByVMAnnotationPrefix + reservationTestVM

// handlePV returns a PV with the given name and CSI volume handle.
func handlePV(name, volumeID string) *v1.PersistentVolume {
	return &v1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1.PersistentVolumeSpec{PersistentVolumeSource: v1.PersistentVolumeSource{
			CSI: &v1.CSIPersistentVolumeSource{VolumeHandle: volumeID}}},
	}
}

// boundPVFor returns a PV bound to pvc, with the given CSI volume handle. pvc must have its UID and
// Spec.VolumeName set.
func boundPVFor(pvc *v1.PersistentVolumeClaim, volumeID string) *v1.PersistentVolume {
	return &v1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: pvc.Spec.VolumeName},
		Spec: v1.PersistentVolumeSpec{
			ClaimRef: &v1.ObjectReference{Name: pvc.Name, Namespace: pvc.Namespace, UID: pvc.UID},
			PersistentVolumeSource: v1.PersistentVolumeSource{
				CSI: &v1.CSIPersistentVolumeSource{VolumeHandle: volumeID},
			},
		},
	}
}

// usePVs makes the PVs available through GetPvObjectByName, which reservePvcForAttach reads them with,
// for the duration of the test. If a pvcLookupOrchestrator is installed, the PVs are set on it.
func usePVs(t *testing.T, pvs ...*v1.PersistentVolume) {
	t.Helper()
	if o, ok := commonco.ContainerOrchestratorUtility.(*pvcLookupOrchestrator); ok {
		o.FakeK8SOrchestrator.SetPVs(pvs)
		return
	}
	original := commonco.ContainerOrchestratorUtility
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = original })
	fakeOrchestrator := &unittestcommon.FakeK8SOrchestrator{}
	fakeOrchestrator.SetPVs(pvs)
	commonco.ContainerOrchestratorUtility = fakeOrchestrator
}

// bindPVCs binds each PVC to a PV with the volume handle volumeIDs[pvc name], makes the PVs available
// (see usePVs), and returns the PVCs to be put on a fake clientset. The PVCs have no UID, which
// matches the PVC objects of the tests that return PVCs without one.
func bindPVCs(t *testing.T, volumeIDs map[string]string, pvcs ...*v1.PersistentVolumeClaim) []runtime.Object {
	t.Helper()
	objs := make([]runtime.Object, 0, len(pvcs))
	pvs := make([]*v1.PersistentVolume, 0, len(pvcs))
	for _, pvc := range pvcs {
		pvc.Spec.VolumeName = "pv-" + pvc.Name
		objs = append(objs, pvc)
		pvs = append(pvs, boundPVFor(pvc, volumeIDs[pvc.Name]))
	}
	usePVs(t, pvs...)
	return objs
}

// reservationBoundPVC makes pvc a bound claim and returns it with its PV and the identity an attach request
// for it is built with.
func reservationBoundPVC(pvc *v1.PersistentVolumeClaim) (*v1.PersistentVolumeClaim, *v1.PersistentVolume, pvcIdentity) {
	pvc.UID = types.UID("uid-" + pvc.Name)
	pvc.Spec.VolumeName = "pv-" + pvc.Name
	volumeID := "volume-" + pvc.Name
	return pvc, boundPVFor(pvc, volumeID), pvcIdentity{uid: pvc.UID, volumeID: volumeID}
}

// A PVC is reserved with this VM's annotation and the CNS finalizer in one patch, and the other
// annotations and finalizers on the PVC are kept.
func TestReservePvcForAttachAddsAnnotationAndFinalizer(t *testing.T) {
	ctx := context.TODO()
	pvc, pv, want := reservationBoundPVC(batchTestPVC("pvc-1", false, "other-finalizer"))
	pvc.Annotations = map[string]string{"other": "value"}
	usePVs(t, pv)
	clientset := k8sFake.NewClientset(pvc)

	require.NoError(t, reservePvcForAttach(ctx, clientset, "pvc-1", testNamespace, reservationTestVM, want))

	got, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-1", metav1.GetOptions{})
	require.NoError(t, err)
	assert.Contains(t, got.Annotations, reservationTestAnnotation)
	assert.Equal(t, "value", got.Annotations["other"])
	assert.ElementsMatch(t, []string{"other-finalizer", cnsoperatortypes.CNSPvcFinalizer}, got.Finalizers)
}

// A PVC that already has the CNS finalizer (e.g. a shared PVC attached to another VM) only gets
// this VM's annotation, and the finalizer is not added twice.
func TestReservePvcForAttachWithExistingFinalizer(t *testing.T) {
	ctx := context.TODO()
	pvc, pv, want := reservationBoundPVC(batchTestPVC("pvc-1", false, cnsoperatortypes.CNSPvcFinalizer))
	pvc.Annotations = map[string]string{cnsoperatortypes.UsedByVMAnnotationPrefix + "other-vm": ""}
	usePVs(t, pv)
	clientset := k8sFake.NewClientset(pvc)

	require.NoError(t, reservePvcForAttach(ctx, clientset, "pvc-1", testNamespace, reservationTestVM, want))

	got, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-1", metav1.GetOptions{})
	require.NoError(t, err)
	assert.Contains(t, got.Annotations, reservationTestAnnotation)
	assert.Contains(t, got.Annotations, cnsoperatortypes.UsedByVMAnnotationPrefix+"other-vm")
	assert.Equal(t, []string{cnsoperatortypes.CNSPvcFinalizer}, got.Finalizers)
}

// A PVC that is being deleted is not reserved, even if it already has the CNS finalizer, in which
// case the API server would accept the patch.
func TestReservePvcForAttachRejectsPvcBeingDeleted(t *testing.T) {
	ctx := context.TODO()
	pvc, pv, want := reservationBoundPVC(batchTestPVC("pvc-1", false, cnsoperatortypes.CNSPvcFinalizer))
	now := metav1.Now()
	pvc.DeletionTimestamp = &now
	usePVs(t, pv)
	clientset := k8sFake.NewClientset(pvc)

	err := reservePvcForAttach(ctx, clientset, "pvc-1", testNamespace, reservationTestVM, want)
	require.ErrorIs(t, err, errPvcBeingDeleted)

	got, getErr := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-1", metav1.GetOptions{})
	require.NoError(t, getErr)
	assert.NotContains(t, got.Annotations, reservationTestAnnotation)
}

func TestReservePvcForAttachPvcNotFound(t *testing.T) {
	err := reservePvcForAttach(context.TODO(), k8sFake.NewClientset(), "pvc-1", testNamespace,
		reservationTestVM, pvcIdentity{uid: "uid-pvc-1", volumeID: "volume-pvc-1"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not found")
}

// A PVC that does not match the claim and disk the attach request was built for is not reserved,
// so that a PVC recreated with the same name does not get the reservation of the old disk.
func TestReservePvcForAttachRejectsChangedPvc(t *testing.T) {
	ctx := context.TODO()
	cases := map[string]func(pvc *v1.PersistentVolumeClaim, pv *v1.PersistentVolume, want *pvcIdentity){
		"PVC recreated with a new UID": func(pvc *v1.PersistentVolumeClaim, pv *v1.PersistentVolume,
			want *pvcIdentity) {
			want.uid = "uid-of-the-deleted-pvc"
		},
		"PVC not bound": func(pvc *v1.PersistentVolumeClaim, pv *v1.PersistentVolume, want *pvcIdentity) {
			pvc.Spec.VolumeName = ""
		},
		"PV not found": func(pvc *v1.PersistentVolumeClaim, pv *v1.PersistentVolume, want *pvcIdentity) {
			pvc.Spec.VolumeName = "no-such-pv"
		},
		"PV claimed by another PVC": func(pvc *v1.PersistentVolumeClaim, pv *v1.PersistentVolume,
			want *pvcIdentity) {
			pv.Spec.ClaimRef.UID = "uid-of-another-pvc"
		},
		"PV without claimRef": func(pvc *v1.PersistentVolumeClaim, pv *v1.PersistentVolume, want *pvcIdentity) {
			pv.Spec.ClaimRef = nil
		},
		"PV has another volume handle": func(pvc *v1.PersistentVolumeClaim, pv *v1.PersistentVolume,
			want *pvcIdentity) {
			want.volumeID = "volume-of-the-deleted-pvc"
		},
		"PV is not a CSI volume": func(pvc *v1.PersistentVolumeClaim, pv *v1.PersistentVolume,
			want *pvcIdentity) {
			pv.Spec.CSI = nil
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			pvc, pv, want := reservationBoundPVC(batchTestPVC("pvc-1", false))
			mutate(pvc, pv, &want)
			usePVs(t, pv)
			clientset := k8sFake.NewClientset(pvc)

			err := reservePvcForAttach(ctx, clientset, "pvc-1", testNamespace, reservationTestVM, want)
			require.ErrorIs(t, err, errPvcChanged)

			got, getErr := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-1",
				metav1.GetOptions{})
			require.NoError(t, getErr)
			assert.NotContains(t, got.Annotations, reservationTestAnnotation)
			assert.Empty(t, got.Finalizers)
		})
	}
}

// The volume handle is compared case-insensitively, as the volumeID maps are.
func TestReservePvcForAttachMatchesVolumeIDCaseInsensitively(t *testing.T) {
	pvc, pv, want := reservationBoundPVC(batchTestPVC("pvc-1", false))
	want.volumeID = strings.ToUpper(want.volumeID)
	usePVs(t, pv)
	clientset := k8sFake.NewClientset(pvc)

	require.NoError(t, reservePvcForAttach(context.TODO(), clientset, "pvc-1", testNamespace,
		reservationTestVM, want))
}

// failingBatchVolumeManager fails the whole batch call without a result for any volume.
type failingBatchVolumeManager struct {
	recordingVolumeManager
}

func (m *failingBatchVolumeManager) BatchAttachVolumes(ctx context.Context, vm *cnsvsphere.VirtualMachine,
	requests []volumes.BatchAttachRequest) ([]volumes.BatchAttachResult, string, error) {
	for _, request := range requests {
		m.attachedIDs = append(m.attachedIDs, request.VolumeID)
	}
	return nil, "", errors.New("batch call failed")
}

// silentBatchVolumeManager returns neither results nor an error for the batch call.
type silentBatchVolumeManager struct {
	recordingVolumeManager
}

func (m *silentBatchVolumeManager) BatchAttachVolumes(ctx context.Context, vm *cnsvsphere.VirtualMachine,
	requests []volumes.BatchAttachRequest) ([]volumes.BatchAttachResult, string, error) {
	return nil, "", nil
}

// A volume without a result is marked AttachFailed, also if its status entry was Attached: it is
// only in the request because its disk is not attached as the spec asks, so the old Attached must not
// stay. The message of one PVC does not mention another PVC, with or without an error of the batch call.
func TestProcessBatchAttachNoResultMarksEveryVolumeFailedWithItsOwnMessage(t *testing.T) {
	for _, tc := range []struct {
		name         string
		manager      volumes.Manager
		wantBatchErr string
	}{
		{name: "the batch call fails", manager: &failingBatchVolumeManager{}, wantBatchErr: "batch call failed"},
		{name: "the batch call returns nothing", manager: &silentBatchVolumeManager{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.TODO()
			instance := newReservationTestInstance()
			// pvc-1 was Attached before, for example in another slot.
			instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-1", "pvc-1", "vol-1")}
			r := setTestEnvironment(&instance, false)
			r.volumeManager = tc.manager
			useReservationTestPVCs(t)
			stubReservePvcForAttach(t, nil)

			err := r.processBatchAttach(ctx, k8sFake.NewClientset(), testVM(), testVMCR(), &instance,
				map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"})
			require.Error(t, err)

			for _, v := range []struct{ volumeName, pvc, other string }{
				{"disk-1", "pvc-1", "pvc-2"}, {"disk-2", "pvc-2", "pvc-1"}} {
				assertVolumeCondition(t, &instance, v.volumeName, v.pvc, v1alpha1.ConditionAttached,
					metav1.ConditionFalse, v1alpha1.ReasonAttachFailed, "no attach result for volume")
				cond := conditions.Get(&findVolumeStatus(&instance, v.volumeName).PersistentVolumeClaim,
					v1alpha1.ConditionAttached)
				require.NotNil(t, cond)
				assert.Contains(t, cond.Message, "PVC "+v.pvc, v.volumeName)
				assert.NotContains(t, cond.Message, v.other, "%s must not mention %s", v.volumeName, v.other)
				assert.Contains(t, cond.Message, tc.wantBatchErr)
			}
		})
	}
}

func newReservationTestInstance() v1alpha1.CnsNodeVMBatchAttachment {
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "pvc-1", 1),
		batchVolumeSpec("disk-2", "pvc-2", 2)}
	instance.Status.VolumeStatus = nil
	return instance
}

func useReservationTestPVCs(t *testing.T) {
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		pvcs: map[string]*v1.PersistentVolumeClaim{
			"test-ns/pvc-1": batchTestPVC("pvc-1", false),
			"test-ns/pvc-2": batchTestPVC("pvc-2", false),
		},
	})
}

// protectionRecordingVolumeManager records, for each volume of a batch attach call, whether its PVC
// had this VM's annotation and the CNS finalizer on the API server when the call started.
type protectionRecordingVolumeManager struct {
	recordingVolumeManager
	clientset kubernetes.Interface
	// pvcOfVolume: volumeID -> PVC name.
	pvcOfVolume map[string]string
	// protectedAtAttach: volumeID -> whether the PVC was protected when the call started.
	protectedAtAttach map[string]bool
}

func (m *protectionRecordingVolumeManager) BatchAttachVolumes(ctx context.Context,
	vm *cnsvsphere.VirtualMachine, requests []volumes.BatchAttachRequest) ([]volumes.BatchAttachResult,
	string, error) {
	m.protectedAtAttach = make(map[string]bool, len(requests))
	for _, request := range requests {
		pvc, err := m.clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx,
			m.pvcOfVolume[request.VolumeID], metav1.GetOptions{})
		_, hasAnnotation := pvc.Annotations[reservationTestAnnotation]
		m.protectedAtAttach[request.VolumeID] = err == nil && hasAnnotation &&
			controllerutil.ContainsFinalizer(pvc, cnsoperatortypes.CNSPvcFinalizer)
	}
	return m.recordingVolumeManager.BatchAttachVolumes(ctx, vm, requests)
}

// A PVC is reserved before its disk is attached: when CNS receives the attach, the PVC already has this
// VM's annotation and the finalizer. A PVC that cannot be reserved (here, one that is being deleted)
// is not attached and is marked AttachFailed, and the other PVCs are still attached.
func TestProcessBatchAttachReservesBeforeAttach(t *testing.T) {
	ctx := context.TODO()
	instance := newReservationTestInstance()
	r := setTestEnvironment(&instance, false)
	useReservationTestPVCs(t)
	deleting := batchTestPVC("pvc-2", false, cnsoperatortypes.CNSPvcFinalizer)
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	clientset := k8sFake.NewClientset(bindPVCs(t, map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"},
		batchTestPVC("pvc-1", false), deleting)...)
	volumeManager := &protectionRecordingVolumeManager{clientset: clientset,
		pvcOfVolume: map[string]string{"vol-1": "pvc-1", "vol-2": "pvc-2"}}
	r.volumeManager = volumeManager

	err := r.processBatchAttach(ctx, clientset, testVM(), testVMCR(), &instance,
		map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"})
	require.ErrorIs(t, err, errPvcBeingDeleted)

	assert.Equal(t, []string{"vol-1"}, volumeManager.attachedIDs, "pvc-2 must not be attached")
	assert.Equal(t, map[string]bool{"vol-1": true}, volumeManager.protectedAtAttach,
		"pvc-1 must have the annotation and the finalizer when CNS receives the attach")
	assertVolumeCondition(t, &instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	assertVolumeCondition(t, &instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, errPvcBeingDeleted.Error())
	got, getErr := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-2", metav1.GetOptions{})
	require.NoError(t, getErr)
	assert.NotContains(t, got.Annotations, reservationTestAnnotation, "the PVC being deleted is not reserved")
}

// A PVC that was deleted and recreated with the same name after the attach request was built is not
// reserved and its old disk is not attached. The other PVCs are still attached.
func TestProcessBatchAttachSkipsRecreatedPVC(t *testing.T) {
	ctx := context.TODO()
	instance := newReservationTestInstance()
	r := setTestEnvironment(&instance, false)
	volumeManager := &recordingVolumeManager{}
	r.volumeManager = volumeManager
	// The request is built from these PVCs. They carry the UID the disks belong to.
	cached1, cached2 := batchTestPVC("pvc-1", false), batchTestPVC("pvc-2", false)
	cached1.UID, cached2.UID = "uid-1", "uid-2"
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		pvcs: map[string]*v1.PersistentVolumeClaim{"test-ns/pvc-1": cached1, "test-ns/pvc-2": cached2},
	})
	// On the API server pvc-1 is unchanged, but pvc-2 was recreated, so it has another UID and another PV.
	live1, live2 := batchTestPVC("pvc-1", false), batchTestPVC("pvc-2", false)
	live1.UID, live2.UID = "uid-1", "uid-2-recreated"
	clientset := k8sFake.NewClientset(bindPVCs(t, map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2-new"},
		live1, live2)...)

	err := r.processBatchAttach(ctx, clientset, testVM(), testVMCR(), &instance,
		map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"})
	require.ErrorIs(t, err, errPvcChanged)

	assert.Equal(t, []string{"vol-1"}, volumeManager.attachedIDs, "the disk of the old pvc-2 must not be attached")
	assertVolumeCondition(t, &instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, errPvcChanged.Error())
	got, getErr := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-2", metav1.GetOptions{})
	require.NoError(t, getErr)
	assert.NotContains(t, got.Annotations, reservationTestAnnotation, "the recreated PVC must not be reserved")
	assert.Empty(t, got.Finalizers)
}

// If no PVC can be reserved, CNS is not called.
func TestProcessBatchAttachNoAttachWhenNothingReserved(t *testing.T) {
	ctx := context.TODO()
	instance := newReservationTestInstance()
	r := setTestEnvironment(&instance, false)
	volumeManager := &recordingVolumeManager{}
	r.volumeManager = volumeManager
	useReservationTestPVCs(t)
	reserveErr := errors.New("patch failed")
	stubReservePvcForAttach(t, map[string]error{"pvc-1": reserveErr, "pvc-2": reserveErr})

	err := r.processBatchAttach(ctx, k8sFake.NewClientset(), testVM(), testVMCR(), &instance,
		map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"})
	require.ErrorIs(t, err, reserveErr)
	assert.Empty(t, volumeManager.attachedIDs)
	assertVolumeCondition(t, &instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, "patch failed")
}

// A volume without a result from the batch call gets an AttachFailed entry, so that its reserved
// PVC is cleaned up by the stale-entry path once it leaves spec. The reservation is not undone.
func TestProcessBatchAttachMarksVolumesWithoutResultFailed(t *testing.T) {
	ctx := context.TODO()
	instance := newReservationTestInstance()
	r := setTestEnvironment(&instance, false)
	r.volumeManager = &failingBatchVolumeManager{}
	useReservationTestPVCs(t)
	clientset := k8sFake.NewClientset(bindPVCs(t, map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"},
		batchTestPVC("pvc-1", false), batchTestPVC("pvc-2", false))...)
	removed := stubRemovePvcFinalizer(t)

	err := r.processBatchAttach(ctx, clientset, testVM(), testVMCR(), &instance,
		map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"})
	require.Error(t, err)

	for _, v := range []struct{ volumeName, pvc string }{{"disk-1", "pvc-1"}, {"disk-2", "pvc-2"}} {
		assertVolumeCondition(t, &instance, v.volumeName, v.pvc, v1alpha1.ConditionAttached,
			metav1.ConditionFalse, v1alpha1.ReasonAttachFailed, "no attach result")
		got, getErr := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, v.pvc, metav1.GetOptions{})
		require.NoError(t, getErr)
		assert.Contains(t, got.Finalizers, cnsoperatortypes.CNSPvcFinalizer, "the reservation must stay")
		assert.Contains(t, got.Annotations, reservationTestAnnotation, "the reservation must stay")
	}
	assert.Empty(t, removed.names(), "the finalizer must not be removed on attach failure")
}

// recordedPVCs records the PVCs passed to the stubbed removePvcFinalizer.
type recordedPVCs struct {
	mu   sync.Mutex
	pvcs []string
	// uids are the candidate UIDs the sweep released the PVCs with.
	uids map[string]types.UID
}

func (r *recordedPVCs) names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.pvcs...)
}

func stubRemovePvcFinalizer(t *testing.T) *recordedPVCs {
	t.Helper()
	recorded := &recordedPVCs{}
	original, originalOrphan := removePvcFinalizerFn, releaseOrphanedReservationFn
	removePvcFinalizerFn = func(ctx context.Context, k8sClient kubernetes.Interface,
		cnsOperatorClient client.Client, pvcName string, namespace string, vmInstanceUUID string) error {
		recorded.mu.Lock()
		defer recorded.mu.Unlock()
		recorded.pvcs = append(recorded.pvcs, pvcName)
		return nil
	}
	releaseOrphanedReservationFn = func(ctx context.Context, k8sClient kubernetes.Interface,
		cnsOperatorClient client.Client, pvcName string, namespace string, vmInstanceUUID string,
		candidateUID types.UID) error {
		recorded.mu.Lock()
		defer recorded.mu.Unlock()
		recorded.pvcs = append(recorded.pvcs, pvcName)
		if recorded.uids == nil {
			recorded.uids = map[string]types.UID{}
		}
		recorded.uids[pvcName] = candidateUID
		return nil
	}
	t.Cleanup(func() { removePvcFinalizerFn, releaseOrphanedReservationFn = original, originalOrphan })
	return recorded
}

// The sweep cleans up only PVCs with this VM's annotation that are in neither spec nor status, and
// whose disk is known not to be attached.
func TestSweepOrphanedPvcReservations(t *testing.T) {
	ctx := context.TODO()
	instance := newReservationTestInstance()
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{{Name: "disk-3",
		PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{ClaimName: "in-status"}}}

	otherVMPVC := batchTestPVC("other-vm", false, cnsoperatortypes.CNSPvcFinalizer)
	otherVMPVC.Annotations = map[string]string{cnsoperatortypes.UsedByVMAnnotationPrefix + "other-vm": ""}
	o := &pvcLookupOrchestrator{volumeIDs: map[string]string{
		"test-ns/orphan":     "vol-orphan",
		"test-ns/attached":   "vol-attached",
		"test-ns/pvc-1":      "vol-1",
		"test-ns/in-status":  "vol-in-status",
		"test-ns/other-vm":   "vol-other",
		"test-ns/unreserved": "vol-unreserved",
		// "unresolved" has no volumeID.
	}}
	usePvcLookupOrchestrator(t, o)
	orphan := batchTestPVC("orphan", true, cnsoperatortypes.CNSPvcFinalizer)
	orphan.UID = "uid-orphan"
	// "unresolved" has no volumeID in the cache, and is bound to a PV that does not exist, so its disk
	// cannot be found.
	unresolved := batchTestPVC("unresolved", true, cnsoperatortypes.CNSPvcFinalizer)
	unresolved.Spec.VolumeName = "pv-unresolved"
	o.FakeK8SOrchestrator.SetPVCs([]*v1.PersistentVolumeClaim{
		orphan,
		batchTestPVC("attached", true, cnsoperatortypes.CNSPvcFinalizer),
		batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer),
		batchTestPVC("in-status", true, cnsoperatortypes.CNSPvcFinalizer),
		unresolved,
		batchTestPVC("unreserved", false),
		otherVMPVC,
	})
	removed := stubRemovePvcFinalizer(t)

	err := sweepOrphanedPvcReservations(ctx, k8sFake.NewClientset(), nil, &instance,
		map[string]bool{"vol-attached": true}, false)
	require.NoError(t, err)
	assert.Equal(t, []string{"orphan"}, removed.names())
	assert.Equal(t, types.UID("uid-orphan"), removed.uids["orphan"],
		"the sweep must release the PVC it found, identified by its UID")
}

// When the volume cache has no volumeID for an orphan PVC, as for a PVC that was bound just now, the
// sweep uses the disks on the VM and the live binding of the PVC to find its disk. A PVC whose disk
// cannot be found is skipped. A transient error is returned, so that the cleanup is retried.
func TestSweepOrphanedPvcReservationsWhenVolumeCacheMisses(t *testing.T) {
	const uid = types.UID("uid-orphan")
	attachedDisks := map[string]bool{"vol-on-vm": true}
	boundTo := func(pvName string) func(*v1.PersistentVolumeClaim) {
		return func(pvc *v1.PersistentVolumeClaim) { pvc.Spec.VolumeName = pvName }
	}
	pvOf := func(volumeID string, claimUID types.UID) *v1.PersistentVolume {
		pv := handlePV("pv-orphan", volumeID)
		pv.Spec.ClaimRef = &v1.ObjectReference{Name: "orphan", Namespace: testNamespace, UID: claimUID}
		return pv
	}
	cases := []struct {
		name          string
		disksOnVM     map[string]bool
		pvc           func(*v1.PersistentVolumeClaim)
		pv            *v1.PersistentVolume
		fromAPIServer bool
		pvGetError    error
		wantReleased  bool
		wantErr       string
	}{
		{name: "no disks on the VM: nothing can be attached", disksOnVM: map[string]bool{},
			pvc: boundTo("pv-orphan"), wantReleased: true},
		{name: "not bound: no disk", disksOnVM: attachedDisks, wantReleased: true},
		{name: "its disk is not on the VM", disksOnVM: attachedDisks, pvc: boundTo("pv-orphan"),
			pv: pvOf("vol-orphan", uid), wantReleased: true},
		{name: "its disk is on the VM", disksOnVM: attachedDisks, pvc: boundTo("pv-orphan"),
			pv: pvOf("vol-on-vm", uid)},
		{name: "the PV points to another claim", disksOnVM: attachedDisks, pvc: boundTo("pv-orphan"),
			pv: pvOf("vol-orphan", "uid-of-another-claim")},
		{name: "the PV is not found", disksOnVM: attachedDisks, pvc: boundTo("pv-orphan")},
		{name: "the PV is not a CSI volume", disksOnVM: attachedDisks, pvc: boundTo("pv-orphan"),
			pv: func() *v1.PersistentVolume {
				pv := pvOf("vol-orphan", uid)
				pv.Spec.CSI = nil
				return pv
			}(), wantReleased: true},
		{name: "the PV is read from the API server on deletion", disksOnVM: attachedDisks,
			pvc: boundTo("pv-orphan"), pv: pvOf("vol-orphan", uid), fromAPIServer: true, wantReleased: true},
		{name: "a failure to read the PV is returned", disksOnVM: attachedDisks, pvc: boundTo("pv-orphan"),
			pv: pvOf("vol-orphan", uid), fromAPIServer: true, pvGetError: errors.New("pv get failed"),
			wantErr: "pv get failed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			instance := newReservationTestInstance()
			instance.Spec.Volumes = nil
			// The cache has no volumeID for the PVC.
			o := &pvcLookupOrchestrator{}
			usePvcLookupOrchestrator(t, o)
			orphan := batchTestPVC("orphan", true, cnsoperatortypes.CNSPvcFinalizer)
			orphan.UID = uid
			if tc.pvc != nil {
				tc.pvc(orphan)
			}
			o.FakeK8SOrchestrator.SetPVCs([]*v1.PersistentVolumeClaim{orphan})
			clientset := k8sFake.NewClientset(orphan.DeepCopy())
			if tc.pv != nil {
				if tc.fromAPIServer {
					// Only the API server has the PV. The informer cache does not.
					require.NoError(t, clientset.Tracker().Add(tc.pv))
				} else {
					o.FakeK8SOrchestrator.SetPVs([]*v1.PersistentVolume{tc.pv})
				}
			}
			if tc.pvGetError != nil {
				clientset.PrependReactor("get", "persistentvolumes",
					func(action k8stesting.Action) (bool, runtime.Object, error) {
						return true, nil, tc.pvGetError
					})
			}
			removed := stubRemovePvcFinalizer(t)

			err := sweepOrphanedPvcReservations(context.TODO(), clientset, nil, &instance, tc.disksOnVM,
				tc.fromAPIServer)
			if tc.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			if tc.wantReleased {
				assert.Equal(t, []string{"orphan"}, removed.names())
			} else {
				assert.Empty(t, removed.names())
			}
		})
	}
}

// When the VM no longer exists, nothing is attached, so every orphaned reservation is cleaned up.
func TestSweepOrphanedPvcReservationsVMDeleted(t *testing.T) {
	instance := newReservationTestInstance()
	instance.Spec.Volumes = nil
	o := &pvcLookupOrchestrator{volumeIDs: map[string]string{"test-ns/orphan": "vol-orphan"}}
	usePvcLookupOrchestrator(t, o)
	o.FakeK8SOrchestrator.SetPVCs([]*v1.PersistentVolumeClaim{
		batchTestPVC("orphan", true, cnsoperatortypes.CNSPvcFinalizer)})
	removed := stubRemovePvcFinalizer(t)

	require.NoError(t, sweepOrphanedPvcReservations(context.TODO(), k8sFake.NewClientset(), nil,
		&instance, map[string]bool{}, false))
	assert.Equal(t, []string{"orphan"}, removed.names())
}

// The informer cache can be behind a reservation that was just written. When the instance is being
// deleted, the sweep lists the PVCs from the API server, so it finds that reservation, and a failure
// to list them is returned, so that the cleanup is retried.
func TestSweepOrphanedPvcReservationsListsFromAPIServer(t *testing.T) {
	instance := newReservationTestInstance()
	instance.Spec.Volumes = nil
	o := &pvcLookupOrchestrator{volumeIDs: map[string]string{"test-ns/orphan": "vol-orphan"}}
	usePvcLookupOrchestrator(t, o)
	// The informer has the PVC, but without this VM's annotation yet.
	o.FakeK8SOrchestrator.SetPVCs([]*v1.PersistentVolumeClaim{
		batchTestPVC("orphan", false, cnsoperatortypes.CNSPvcFinalizer)})
	orphan := batchTestPVC("orphan", true, cnsoperatortypes.CNSPvcFinalizer)
	orphan.UID = "uid-orphan"

	t.Run("a reservation the informer does not have yet is found", func(t *testing.T) {
		removed := stubRemovePvcFinalizer(t)
		clientset := k8sFake.NewClientset(orphan.DeepCopy())

		require.NoError(t, sweepOrphanedPvcReservations(context.TODO(), clientset, nil, &instance,
			map[string]bool{}, false))
		assert.Empty(t, removed.names(), "the informer copy has no annotation")

		require.NoError(t, sweepOrphanedPvcReservations(context.TODO(), clientset, nil, &instance,
			map[string]bool{}, true))
		assert.Equal(t, []string{"orphan"}, removed.names())
		assert.Equal(t, types.UID("uid-orphan"), removed.uids["orphan"])
	})

	t.Run("a failure to list the PVCs is returned", func(t *testing.T) {
		removed := stubRemovePvcFinalizer(t)
		clientset := k8sFake.NewClientset(orphan.DeepCopy())
		clientset.PrependReactor("list", "persistentvolumeclaims",
			func(action k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("list failed")
			})

		err := sweepOrphanedPvcReservations(context.TODO(), clientset, nil, &instance, map[string]bool{}, true)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "list failed")
		assert.Empty(t, removed.names())
	})
}

// The sweep releases a PVC only if it is still the PVC it found: with the same UID, and still
// carrying this VM's annotation. A PVC that was deleted and replaced, or whose reservation was
// released already, is left alone, including its finalizer.
func TestReleaseOrphanedReservation(t *testing.T) {
	ctx := context.TODO()
	cases := []struct {
		name          string
		live          func() *v1.PersistentVolumeClaim
		wantReleased  bool
		wantFinalizer bool
	}{
		{name: "same PVC with this VM's annotation is released", wantReleased: true,
			live: func() *v1.PersistentVolumeClaim {
				return batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer)
			}},
		{name: "PVC replaced by one with another UID is left alone", wantFinalizer: true,
			live: func() *v1.PersistentVolumeClaim {
				pvc := batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer)
				pvc.UID = "uid-of-the-replacement"
				return pvc
			}},
		{name: "same PVC without this VM's annotation keeps its finalizer", wantFinalizer: true,
			live: func() *v1.PersistentVolumeClaim {
				return batchTestPVC("pvc-1", false, cnsoperatortypes.CNSPvcFinalizer)
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pvc := tc.live()
			if pvc.UID == "" {
				pvc.UID = "uid-candidate"
			}
			clientset := k8sFake.NewClientset(pvc)

			require.NoError(t, releaseOrphanedReservation(ctx, clientset, newRemovalTestCnsOperatorClient(t),
				"pvc-1", testNamespace, reservationTestVM, "uid-candidate"))

			got, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-1",
				metav1.GetOptions{})
			require.NoError(t, err)
			if tc.wantReleased {
				assert.NotContains(t, got.Annotations, reservationTestAnnotation)
			}
			assert.Equal(t, tc.wantFinalizer, controllerutil.ContainsFinalizer(got, cnsoperatortypes.CNSPvcFinalizer))
		})
	}
}

// When the instance is deleted, the sweep that ran before the detach skips an orphan PVC whose disk
// was still attached. If the detach does not clean up that PVC (here its disk is detached without
// cleanUpPVC, as when two disks map to one PVC name), the sweep runs again after the detach, without
// the detached disks, before the finalizer of the instance is removed.
func TestReconcileWithDeletionTimestampSweepsAfterDetach(t *testing.T) {
	newInstance := func() v1alpha1.CnsNodeVMBatchAttachment {
		instance := setupTestCnsNodeVMBatchAttachment()
		instance.Spec.Volumes = nil
		instance.Status.VolumeStatus = nil
		instance.Finalizers = []string{cnsoperatortypes.CNSFinalizer}
		return instance
	}
	// useOrphans returns a clientset with the PVCs, as the sweep lists them from the API server.
	useOrphans := func(t *testing.T) *k8sFake.Clientset {
		o := &pvcLookupOrchestrator{volumeIDs: map[string]string{
			"test-ns/orphan": "vol-orphan", "test-ns/stays": "vol-stays"}}
		usePvcLookupOrchestrator(t, o)
		o.FakeK8SOrchestrator.SetPVCs([]*v1.PersistentVolumeClaim{
			batchTestPVC("orphan", true, cnsoperatortypes.CNSPvcFinalizer),
			batchTestPVC("stays", true, cnsoperatortypes.CNSPvcFinalizer),
		})
		return k8sFake.NewClientset(batchTestPVC("orphan", true, cnsoperatortypes.CNSPvcFinalizer),
			batchTestPVC("stays", true, cnsoperatortypes.CNSPvcFinalizer))
	}
	// vol-orphan is detached, vol-stays is on the VM and stays there.
	disksOnVM := func() map[string]bool { return map[string]bool{"vol-orphan": true, "vol-stays": true} }

	t.Run("the PVC of a detached disk is cleaned up", func(t *testing.T) {
		instance := newInstance()
		r := setTestEnvironment(&instance, false)
		r.volumeManager = &terminalFaultMockVolumeManager{}
		clientset := useOrphans(t)
		released := stubRemovePvcFinalizer(t)

		err := r.reconcileInstanceWithDeletionTimestamp(context.TODO(), clientset, &instance,
			map[string]volumeToDetach{"vol-orphan": {}}, disksOnVM(), testVM(), testVMCR())
		require.NoError(t, err)
		assert.Equal(t, []string{"orphan"}, released.names(), "only the PVC of the detached disk is released")
		assert.NotContains(t, instance.Finalizers, cnsoperatortypes.CNSFinalizer)
	})

	t.Run("the instance keeps its finalizer if the sweep fails", func(t *testing.T) {
		instance := newInstance()
		r := setTestEnvironment(&instance, false)
		r.volumeManager = &terminalFaultMockVolumeManager{}
		clientset := useOrphans(t)
		stubRemovePvcFinalizer(t)
		releaseOrphanedReservationFn = func(ctx context.Context, k8sClient kubernetes.Interface,
			cnsOperatorClient client.Client, pvcName string, namespace string, vmInstanceUUID string,
			candidateUID types.UID) error {
			return errors.New("patch failed")
		}

		err := r.reconcileInstanceWithDeletionTimestamp(context.TODO(), clientset, &instance,
			map[string]volumeToDetach{"vol-orphan": {}}, disksOnVM(), testVM(), testVMCR())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "patch failed")
		assert.Contains(t, instance.Finalizers, cnsoperatortypes.CNSFinalizer)
	})

	t.Run("the sweep does not run again if nothing was detached", func(t *testing.T) {
		instance := newInstance()
		r := setTestEnvironment(&instance, false)
		r.volumeManager = &terminalFaultMockVolumeManager{}
		clientset := useOrphans(t)
		released := stubRemovePvcFinalizer(t)

		err := r.reconcileInstanceWithDeletionTimestamp(context.TODO(), clientset, &instance,
			nil, map[string]bool{}, testVM(), testVMCR())
		require.NoError(t, err)
		assert.Empty(t, released.names())
	})
}

// If the sweep fails on a reconcile that otherwise succeeds, the instance is requeued with a backoff
// that grows, as a status update does not trigger a reconcile. The backoff is cleared once the sweep
// succeeds. The volumes in spec are not affected.
func TestReconcileRequeuesWithBackoffWhenSweepFails(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = nil
	instance.Status.VolumeStatus = nil
	instance.Finalizers = []string{cnsoperatortypes.CNSFinalizer}
	r := setTestEnvironment(&instance, false)
	r.volumeManager = &recordingVolumeManager{}
	o := &pvcLookupOrchestrator{volumeIDs: map[string]string{"test-ns/orphan": "vol-orphan"}}
	usePvcLookupOrchestrator(t, o)
	o.FakeK8SOrchestrator.SetPVCs([]*v1.PersistentVolumeClaim{
		batchTestPVC("orphan", true, cnsoperatortypes.CNSPvcFinalizer)})
	stubAttachedFCDs(t, nil)
	stubBatchAttachmentReconcileClients(t, k8sFake.NewClientset())
	released := stubRemovePvcFinalizer(t)
	sweepFails := true
	releaseOrphanedReservationFn = func(ctx context.Context, k8sClient kubernetes.Interface,
		cnsOperatorClient client.Client, pvcName string, namespace string, vmInstanceUUID string,
		candidateUID types.UID) error {
		if sweepFails {
			return errors.New("patch failed")
		}
		released.pvcs = append(released.pvcs, pvcName)
		return nil
	}
	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: instance.Name, Namespace: instance.Namespace}}
	backOffDurationMapMutex.Lock()
	delete(backOffDuration, req.NamespacedName)
	backOffDurationMapMutex.Unlock()
	t.Cleanup(func() {
		backOffDurationMapMutex.Lock()
		delete(backOffDuration, req.NamespacedName)
		backOffDurationMapMutex.Unlock()
	})

	for _, wantRequeue := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second} {
		res, err := r.Reconcile(ctx, req)
		require.NoError(t, err)
		assert.Equal(t, reconcile.Result{RequeueAfter: wantRequeue}, res)
	}
	updated := &v1alpha1.CnsNodeVMBatchAttachment{}
	require.NoError(t, r.client.Get(ctx, req.NamespacedName, updated))
	ready := readyCondition(updated)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionTrue, ready.Status, "the volumes in spec are not affected")

	sweepFails = false
	res, err := r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, reconcile.Result{}, res, "no requeue once the sweep succeeds")
	assert.Equal(t, []string{"orphan"}, released.names())
	backOffDurationMapMutex.Lock()
	_, exists := backOffDuration[req.NamespacedName]
	backOffDurationMapMutex.Unlock()
	assert.False(t, exists, "the backoff is cleared once the sweep succeeds")
}

// newRemovalTestCnsOperatorClient returns a cnsOperatorClient holding the given legacy attachments.
func newRemovalTestCnsOperatorClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	s := runtime.NewScheme()
	require.NoError(t, cnsopapis.AddToScheme(s))
	return fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).Build()
}

// The last VM's annotation and the finalizer are removed together, and the other annotations and
// finalizers are kept.
func TestRemovePvcFinalizerRemovesAnnotationAndFinalizerTogether(t *testing.T) {
	ctx := context.TODO()
	pvc := batchTestPVC("pvc-1", true, "other-finalizer", cnsoperatortypes.CNSPvcFinalizer)
	pvc.Annotations["other"] = "value"
	clientset := k8sFake.NewClientset(pvc)

	require.NoError(t, removePvcFinalizer(ctx, clientset, newRemovalTestCnsOperatorClient(t),
		"pvc-1", testNamespace, reservationTestVM))

	got, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-1", metav1.GetOptions{})
	require.NoError(t, err)
	assert.NotContains(t, got.Annotations, reservationTestAnnotation)
	assert.Equal(t, "value", got.Annotations["other"])
	assert.Equal(t, []string{"other-finalizer"}, got.Finalizers)
}

// While another VM uses the PVC, only this VM's annotation is removed.
func TestRemovePvcFinalizerKeepsFinalizerForOtherVM(t *testing.T) {
	ctx := context.TODO()
	otherKey := cnsoperatortypes.UsedByVMAnnotationPrefix + "other-vm"
	pvc := batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer)
	pvc.Annotations[otherKey] = ""
	clientset := k8sFake.NewClientset(pvc)

	require.NoError(t, removePvcFinalizer(ctx, clientset, newRemovalTestCnsOperatorClient(t),
		"pvc-1", testNamespace, reservationTestVM))

	got, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-1", metav1.GetOptions{})
	require.NoError(t, err)
	assert.NotContains(t, got.Annotations, reservationTestAnnotation)
	assert.Contains(t, got.Annotations, otherKey)
	assert.Equal(t, []string{cnsoperatortypes.CNSPvcFinalizer}, got.Finalizers)
}

// While the PVC is attached through a legacy CnsNodeVmAttachment, the finalizer is kept.
func TestRemovePvcFinalizerKeepsFinalizerForLegacyAttachment(t *testing.T) {
	ctx := context.TODO()
	pvc := batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer)
	pvc.UID = "pvc-uid"
	clientset := k8sFake.NewClientset(pvc)
	legacy := &cnsopv1.CnsNodeVmAttachment{ObjectMeta: metav1.ObjectMeta{Name: "legacy", Namespace: testNamespace,
		Labels: map[string]string{common.PvcUIDLabelKey: "pvc-uid"}}}

	require.NoError(t, removePvcFinalizer(ctx, clientset, newRemovalTestCnsOperatorClient(t, legacy),
		"pvc-1", testNamespace, reservationTestVM))

	got, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-1", metav1.GetOptions{})
	require.NoError(t, err)
	assert.NotContains(t, got.Annotations, reservationTestAnnotation)
	assert.Equal(t, []string{cnsoperatortypes.CNSPvcFinalizer}, got.Finalizers)
}

// A PVC with neither this VM's annotation nor the finalizer is not patched.
func TestRemovePvcFinalizerNothingToRemove(t *testing.T) {
	ctx := context.TODO()
	clientset := k8sFake.NewClientset(batchTestPVC("pvc-1", false))

	require.NoError(t, removePvcFinalizer(ctx, clientset, newRemovalTestCnsOperatorClient(t),
		"pvc-1", testNamespace, reservationTestVM))
	for _, action := range clientset.Actions() {
		assert.NotEqual(t, "patch", action.GetVerb(), "no patch must be sent")
	}
}

func TestRemovePvcFinalizerPvcNotFound(t *testing.T) {
	require.NoError(t, removePvcFinalizer(context.TODO(), k8sFake.NewClientset(),
		newRemovalTestCnsOperatorClient(t), "pvc-1", testNamespace, reservationTestVM))
}
