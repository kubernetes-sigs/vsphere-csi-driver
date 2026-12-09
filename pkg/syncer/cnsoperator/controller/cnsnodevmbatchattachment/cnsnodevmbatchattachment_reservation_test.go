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

package cnsnodevmbatchattachment

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	k8sFake "k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	cnsopapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	cnsopv1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

const reservationTestVM = "test-uuid"

var reservationTestAnnotation = cnsoperatortypes.UsedByVMAnnotationPrefix + reservationTestVM

// A PVC is reserved with this VM's annotation and the CNS finalizer in one patch, and the other
// annotations and finalizers on the PVC are kept.
func TestReservePvcForAttachAddsAnnotationAndFinalizer(t *testing.T) {
	ctx := context.TODO()
	VolumeLock = &sync.Map{}
	pvc := batchTestPVC("pvc-1", false, "other-finalizer")
	pvc.Annotations = map[string]string{"other": "value"}
	clientset := k8sFake.NewClientset(pvc)

	require.NoError(t, reservePvcForAttach(ctx, clientset, "pvc-1", testNamespace, reservationTestVM))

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
	VolumeLock = &sync.Map{}
	pvc := batchTestPVC("pvc-1", false, cnsoperatortypes.CNSPvcFinalizer)
	pvc.Annotations = map[string]string{cnsoperatortypes.UsedByVMAnnotationPrefix + "other-vm": ""}
	clientset := k8sFake.NewClientset(pvc)

	require.NoError(t, reservePvcForAttach(ctx, clientset, "pvc-1", testNamespace, reservationTestVM))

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
	VolumeLock = &sync.Map{}
	pvc := batchTestPVC("pvc-1", false, cnsoperatortypes.CNSPvcFinalizer)
	now := metav1.Now()
	pvc.DeletionTimestamp = &now
	clientset := k8sFake.NewClientset(pvc)

	err := reservePvcForAttach(ctx, clientset, "pvc-1", testNamespace, reservationTestVM)
	require.ErrorIs(t, err, errPvcBeingDeleted)

	got, getErr := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-1", metav1.GetOptions{})
	require.NoError(t, getErr)
	assert.NotContains(t, got.Annotations, reservationTestAnnotation)
}

func TestReservePvcForAttachPvcNotFound(t *testing.T) {
	VolumeLock = &sync.Map{}
	err := reservePvcForAttach(context.TODO(), k8sFake.NewClientset(), "pvc-1", testNamespace,
		reservationTestVM)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not found")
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

// A PVC is reserved before its disk is attached. A PVC that cannot be reserved is not attached
// and is marked AttachFailed, and the other PVCs are still attached.
func TestProcessBatchAttachReservesBeforeAttach(t *testing.T) {
	ctx := context.TODO()
	instance := newReservationTestInstance()
	r := setTestEnvironment(&instance, false)
	volumeManager := &recordingVolumeManager{}
	r.volumeManager = volumeManager
	useReservationTestPVCs(t)
	called := stubReservePvcForAttach(t, map[string]error{"pvc-2": errPvcBeingDeleted})

	err := r.processBatchAttach(ctx, k8sFake.NewClientset(), testVM(), &instance,
		map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"})
	require.ErrorIs(t, err, errPvcBeingDeleted)

	_, reserved1 := called.Load("pvc-1")
	_, reserved2 := called.Load("pvc-2")
	assert.True(t, reserved1)
	assert.True(t, reserved2)
	assert.Equal(t, []string{"vol-1"}, volumeManager.attachedIDs, "pvc-2 must not be attached")
	assertVolumeCondition(t, &instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	assertVolumeCondition(t, &instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, errPvcBeingDeleted.Error())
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

	err := r.processBatchAttach(ctx, k8sFake.NewClientset(), testVM(), &instance,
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
	clientset := k8sFake.NewClientset(batchTestPVC("pvc-1", false), batchTestPVC("pvc-2", false))
	removed := stubRemovePvcFinalizer(t)

	err := r.processBatchAttach(ctx, clientset, testVM(), &instance,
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
}

func (r *recordedPVCs) names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.pvcs...)
}

func stubRemovePvcFinalizer(t *testing.T) *recordedPVCs {
	t.Helper()
	recorded := &recordedPVCs{}
	original := removePvcFinalizerFn
	removePvcFinalizerFn = func(ctx context.Context, patchClient client.Client, k8sClient kubernetes.Interface,
		cnsOperatorClient client.Client, pvcName string, namespace string, vmInstanceUUID string) error {
		recorded.mu.Lock()
		defer recorded.mu.Unlock()
		recorded.pvcs = append(recorded.pvcs, pvcName)
		return nil
	}
	t.Cleanup(func() { removePvcFinalizerFn = original })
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
	o.FakeK8SOrchestrator.SetPVCs([]*v1.PersistentVolumeClaim{
		batchTestPVC("orphan", true, cnsoperatortypes.CNSPvcFinalizer),
		batchTestPVC("attached", true, cnsoperatortypes.CNSPvcFinalizer),
		batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer),
		batchTestPVC("in-status", true, cnsoperatortypes.CNSPvcFinalizer),
		batchTestPVC("unresolved", true, cnsoperatortypes.CNSPvcFinalizer),
		batchTestPVC("unreserved", false),
		otherVMPVC,
	})
	removed := stubRemovePvcFinalizer(t)

	err := sweepOrphanedPvcReservations(ctx, nil, k8sFake.NewClientset(), nil, &instance,
		map[string]bool{"vol-attached": true})
	require.NoError(t, err)
	assert.Equal(t, []string{"orphan"}, removed.names())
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

	require.NoError(t, sweepOrphanedPvcReservations(context.TODO(), nil, k8sFake.NewClientset(), nil,
		&instance, map[string]bool{}))
	assert.Equal(t, []string{"orphan"}, removed.names())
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
	VolumeLock = &sync.Map{}
	pvc := batchTestPVC("pvc-1", true, "other-finalizer", cnsoperatortypes.CNSPvcFinalizer)
	pvc.Annotations["other"] = "value"
	clientset := k8sFake.NewClientset(pvc)

	require.NoError(t, removePvcFinalizer(ctx, nil, clientset, newRemovalTestCnsOperatorClient(t),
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
	VolumeLock = &sync.Map{}
	otherKey := cnsoperatortypes.UsedByVMAnnotationPrefix + "other-vm"
	pvc := batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer)
	pvc.Annotations[otherKey] = ""
	clientset := k8sFake.NewClientset(pvc)

	require.NoError(t, removePvcFinalizer(ctx, nil, clientset, newRemovalTestCnsOperatorClient(t),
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
	VolumeLock = &sync.Map{}
	pvc := batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer)
	pvc.UID = "pvc-uid"
	clientset := k8sFake.NewClientset(pvc)
	legacy := &cnsopv1.CnsNodeVmAttachment{ObjectMeta: metav1.ObjectMeta{Name: "legacy", Namespace: testNamespace,
		Labels: map[string]string{common.PvcUIDLabelKey: "pvc-uid"}}}

	require.NoError(t, removePvcFinalizer(ctx, nil, clientset, newRemovalTestCnsOperatorClient(t, legacy),
		"pvc-1", testNamespace, reservationTestVM))

	got, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-1", metav1.GetOptions{})
	require.NoError(t, err)
	assert.NotContains(t, got.Annotations, reservationTestAnnotation)
	assert.Equal(t, []string{cnsoperatortypes.CNSPvcFinalizer}, got.Finalizers)
}

// A PVC with neither this VM's annotation nor the finalizer is not patched.
func TestRemovePvcFinalizerNothingToRemove(t *testing.T) {
	ctx := context.TODO()
	VolumeLock = &sync.Map{}
	clientset := k8sFake.NewClientset(batchTestPVC("pvc-1", false))

	require.NoError(t, removePvcFinalizer(ctx, nil, clientset, newRemovalTestCnsOperatorClient(t),
		"pvc-1", testNamespace, reservationTestVM))
	for _, action := range clientset.Actions() {
		assert.NotEqual(t, "patch", action.GetVerb(), "no patch must be sent")
	}
}

func TestRemovePvcFinalizerPvcNotFound(t *testing.T) {
	VolumeLock = &sync.Map{}
	require.NoError(t, removePvcFinalizer(context.TODO(), nil, k8sFake.NewClientset(),
		newRemovalTestCnsOperatorClient(t), "pvc-1", testNamespace, reservationTestVM))
}
