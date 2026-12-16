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
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	cnsopv1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

const testUsedByKey = cnsoperatortypes.UsedByVMAnnotationPrefix + "test-uuid"

// ListPVCsUsedByVM returns usedByPVCs (the PVCs of the namespace that have the VM's used-by
// annotation) or usedByErr, if either is set, and otherwise uses FakeK8SOrchestrator.
func (o *pvcLookupOrchestrator) ListPVCsUsedByVM(ctx context.Context, namespace,
	vmInstanceUUID string) ([]*v1.PersistentVolumeClaim, error) {
	if o.usedByErr != nil {
		return nil, o.usedByErr
	}
	if o.usedByPVCs == nil {
		return o.FakeK8SOrchestrator.ListPVCsUsedByVM(ctx, namespace, vmInstanceUUID)
	}
	var pvcs []*v1.PersistentVolumeClaim
	for _, pvc := range o.usedByPVCs {
		if _, ok := pvc.Annotations[cnsoperatortypes.UsedByVMAnnotationPrefix+vmInstanceUUID]; ok &&
			pvc.Namespace == namespace {
			pvcs = append(pvcs, pvc)
		}
	}
	return pvcs, nil
}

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
// clientset holding pvcs.
func newReservationTestSetup(t *testing.T, pvcs ...*v1.PersistentVolumeClaim) (*v1alpha1.CnsNodeVMBatchAttachment,
	*Reconciler, *reservationCheckingVolumeManager, *k8sFake.Clientset) {
	t.Helper()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "pvc-1", 1),
		batchVolumeSpec("disk-2", "pvc-2", 2)}
	instance.Status.VolumeStatus = nil
	r := setTestEnvironment(&instance, false)

	cached := make(map[string]*v1.PersistentVolumeClaim)
	objects := make([]runtime.Object, 0, len(pvcs))
	for _, pvc := range pvcs {
		cached[testNamespace+"/"+pvc.Name] = pvc.DeepCopy()
		objects = append(objects, pvc.DeepCopy())
	}
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{pvcs: cached})
	clientset := k8sFake.NewClientset(objects...)

	volumeManager := &reservationCheckingVolumeManager{
		k8sClient:     clientset,
		volumeIDToPVC: map[string]string{"vol-1": "pvc-1", "vol-2": "pvc-2"},
	}
	r.volumeManager = volumeManager
	return &instance, r, volumeManager, clientset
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
func deletingPVC(name string, usedBy bool, finalizers ...string) *v1.PersistentVolumeClaim {
	pvc := batchTestPVC(name, usedBy, finalizers...)
	now := metav1.Now()
	pvc.DeletionTimestamp = &now
	return pvc
}

func TestPvcReservationPatch(t *testing.T) {
	setKey := k8s.PVCAnnotationPatch{Set: map[string]string{testUsedByKey: ""}}
	addFinalizer := []string{cnsoperatortypes.CNSPvcFinalizer}
	tests := []struct {
		name        string
		annotations map[string]string
		finalizers  []string
		expected    k8s.PVCMetadataPatch
	}{
		{
			name:     "no annotations and no finalizer",
			expected: k8s.PVCMetadataPatch{Annotations: setKey, AddFinalizers: addFinalizer},
		},
		{
			name:        "key absent, other VM and other annotations present",
			annotations: map[string]string{cnsoperatortypes.UsedByVMAnnotationPrefix + "other-vm": "", "x": "y"},
			finalizers:  []string{cnsoperatortypes.CNSPvcFinalizer},
			expected:    k8s.PVCMetadataPatch{Annotations: setKey},
		},
		{
			name:        "key present with an empty value, finalizer absent",
			annotations: map[string]string{testUsedByKey: ""},
			expected:    k8s.PVCMetadataPatch{AddFinalizers: addFinalizer},
		},
		{
			name:        "key present with a disk mode and finalizer present",
			annotations: map[string]string{testUsedByKey: "dependent_persistent"},
			finalizers:  []string{"other", cnsoperatortypes.CNSPvcFinalizer},
			expected:    k8s.PVCMetadataPatch{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pvc := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Annotations: tt.annotations,
				Finalizers: tt.finalizers}}
			patch, err := pvcReservationPatch(pvc, testUsedByKey)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, patch)
		})
	}

	t.Run("a PVC that is being deleted is not reserved", func(t *testing.T) {
		_, err := pvcReservationPatch(deletingPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer), testUsedByKey)
		assert.ErrorIs(t, err, errPvcBeingDeleted)
	})
}

func TestReservePvcForAttach(t *testing.T) {
	ctx := context.TODO()

	t.Run("adds the key and the finalizer in one patch and keeps other metadata", func(t *testing.T) {
		pvc := batchTestPVC("pvc-1", false, "other")
		pvc.Annotations = map[string]string{"keep": "yes"}
		clientset := k8sFake.NewClientset(pvc)
		require.NoError(t, reservePvcForAttach(ctx, clientset, "pvc-1", testNamespace, "test-uuid"))
		got := getTestPVC(t, clientset, "pvc-1")
		assert.Equal(t, map[string]string{"keep": "yes", testUsedByKey: ""}, got.Annotations)
		assert.Equal(t, []string{"other", cnsoperatortypes.CNSPvcFinalizer}, got.Finalizers)
		assert.Equal(t, 1, countPVCPatches(clientset, "pvc-1"))
	})

	for name, value := range map[string]string{"empty value": "", "disk mode": "dependent_persistent"} {
		t.Run("a PVC already reserved with "+name+" is not written", func(t *testing.T) {
			pvc := batchTestPVC("pvc-1", false, cnsoperatortypes.CNSPvcFinalizer)
			pvc.Annotations = map[string]string{testUsedByKey: value}
			clientset := k8sFake.NewClientset(pvc)
			require.NoError(t, reservePvcForAttach(ctx, clientset, "pvc-1", testNamespace, "test-uuid"))
			assert.Equal(t, 0, countPVCPatches(clientset, "pvc-1"))
			assert.Equal(t, value, getTestPVC(t, clientset, "pvc-1").Annotations[testUsedByKey])
		})
	}

	t.Run("a key with a disk mode is kept when only the finalizer is added", func(t *testing.T) {
		pvc := batchTestPVC("pvc-1", false)
		pvc.Annotations = map[string]string{testUsedByKey: "independent_persistent"}
		clientset := k8sFake.NewClientset(pvc)
		require.NoError(t, reservePvcForAttach(ctx, clientset, "pvc-1", testNamespace, "test-uuid"))
		got := getTestPVC(t, clientset, "pvc-1")
		assert.Equal(t, "independent_persistent", got.Annotations[testUsedByKey])
		assert.Equal(t, []string{cnsoperatortypes.CNSPvcFinalizer}, got.Finalizers)
	})

	t.Run("a conflict re-reads the PVC and retries", func(t *testing.T) {
		clientset := k8sFake.NewClientset(batchTestPVC("pvc-1", false))
		var conflicts atomic.Int32
		clientset.PrependReactor("patch", "persistentvolumeclaims",
			func(action k8stesting.Action) (bool, runtime.Object, error) {
				if conflicts.Add(1) == 1 {
					return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumeclaims"},
						"pvc-1", errors.New("the object has been modified"))
				}
				return false, nil, nil
			})
		require.NoError(t, reservePvcForAttach(ctx, clientset, "pvc-1", testNamespace, "test-uuid"))
		assert.Equal(t, int32(2), conflicts.Load())
		gets := 0
		for _, action := range clientset.Actions() {
			if action.GetVerb() == "get" && action.GetResource().Resource == "persistentvolumeclaims" {
				gets++
			}
		}
		assert.Equal(t, 2, gets, "the PVC is read again after the conflict")
		got := getTestPVC(t, clientset, "pvc-1")
		assert.Contains(t, got.Annotations, testUsedByKey)
		assert.Contains(t, got.Finalizers, cnsoperatortypes.CNSPvcFinalizer)
	})

	t.Run("a PVC that is not found returns an error", func(t *testing.T) {
		err := reservePvcForAttach(ctx, k8sFake.NewClientset(), "pvc-1", testNamespace, "test-uuid")
		require.Error(t, err)
		assert.True(t, apierrors.IsNotFound(err), "the NotFound error is wrapped: %v", err)
	})

	t.Run("a PVC that is being deleted is not reserved", func(t *testing.T) {
		clientset := k8sFake.NewClientset(deletingPVC("pvc-1", false, "kubernetes.io/pvc-protection"))
		err := reservePvcForAttach(ctx, clientset, "pvc-1", testNamespace, "test-uuid")
		assert.ErrorIs(t, err, errPvcBeingDeleted)
		assert.Equal(t, 0, countPVCPatches(clientset, "pvc-1"))
	})
}

func TestProcessBatchAttachReservesPVCsBeforeAttach(t *testing.T) {
	instance, r, volumeManager, clientset := newReservationTestSetup(t,
		batchTestPVC("pvc-1", false), batchTestPVC("pvc-2", false, cnsoperatortypes.CNSPvcFinalizer))

	err := r.processBatchAttach(context.TODO(), clientset, testVM(), instance,
		map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"})
	require.NoError(t, err)
	assert.Equal(t, map[string]reservationAtAttach{"vol-1": {usedBy: "", finalizer: true},
		"vol-2": {usedBy: "", finalizer: true}}, volumeManager.atAttach,
		"each PVC has the VM's used-by annotation and the finalizer when CNS is called")
	assertVolumeCondition(t, instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	assertVolumeCondition(t, instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	assert.Equal(t, 1, countPVCPatches(clientset, "pvc-1"), "pvc-1 is written once, before the attach")
	assert.Equal(t, 1, countPVCPatches(clientset, "pvc-2"), "pvc-2 is written once, before the attach")
}

func TestProcessBatchAttachKeepsExistingUsedByValue(t *testing.T) {
	pvc1 := batchTestPVC("pvc-1", false, cnsoperatortypes.CNSPvcFinalizer)
	pvc1.Annotations = map[string]string{testUsedByKey: "independent_persistent"}
	instance, r, volumeManager, clientset := newReservationTestSetup(t, pvc1,
		batchTestPVC("pvc-2", false, cnsoperatortypes.CNSPvcFinalizer))
	instance.Spec.Volumes = instance.Spec.Volumes[:1]

	err := r.processBatchAttach(context.TODO(), clientset, testVM(), instance, map[string]string{"pvc-1": "vol-1"})
	require.NoError(t, err)
	assert.Equal(t, map[string]reservationAtAttach{"vol-1": {usedBy: "independent_persistent", finalizer: true}},
		volumeManager.atAttach)
	assert.Equal(t, "independent_persistent", getTestPVC(t, clientset, "pvc-1").Annotations[testUsedByKey],
		"the value is not blanked after the attach")
	assert.Equal(t, 0, countPVCPatches(clientset, "pvc-1"), "the PVC is not written at all")
}

func TestProcessBatchAttachLeavesOutPVCThatCannotBeReserved(t *testing.T) {
	instance, r, volumeManager, clientset := newReservationTestSetup(t,
		batchTestPVC("pvc-1", false, cnsoperatortypes.CNSPvcFinalizer),
		batchTestPVC("pvc-2", false, cnsoperatortypes.CNSPvcFinalizer))
	clientset.PrependReactor("patch", "persistentvolumeclaims", failPVCRequest("pvc-2"))

	err := r.processBatchAttach(context.TODO(), clientset, testVM(), instance,
		map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "pvc-2")
	assert.Equal(t, []string{"vol-1"}, volumeManager.attachedIDs, "pvc-2 is not attached")
	assertVolumeCondition(t, instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	assertVolumeCondition(t, instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, "before attaching its disk")
}

func TestProcessBatchAttachDoesNotAttachPVCBeingDeleted(t *testing.T) {
	instance, r, volumeManager, clientset := newReservationTestSetup(t,
		batchTestPVC("pvc-1", false), deletingPVC("pvc-2", false, "kubernetes.io/pvc-protection"))

	err := r.processBatchAttach(context.TODO(), clientset, testVM(), instance,
		map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"})
	require.ErrorIs(t, err, errPvcBeingDeleted)
	assert.Equal(t, []string{"vol-1"}, volumeManager.attachedIDs, "the disk of the deleting PVC is not attached")
	assertVolumeCondition(t, instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, "is being deleted")
	got := getTestPVC(t, clientset, "pvc-2")
	assert.NotContains(t, got.Annotations, testUsedByKey)
	assert.NotContains(t, got.Finalizers, cnsoperatortypes.CNSPvcFinalizer)
}

func TestProcessBatchAttachFailureKeepsReservation(t *testing.T) {
	instance, r, volumeManager, clientset := newReservationTestSetup(t,
		batchTestPVC("pvc-1", false, cnsoperatortypes.CNSPvcFinalizer), batchTestPVC("pvc-2", false))
	volumeManager.failVolumes = map[string]bool{"vol-2": true}

	// A failed per-volume result is reported in the status entry, not as an error of the call.
	require.NoError(t, r.processBatchAttach(context.TODO(), clientset, testVM(), instance,
		map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"}))
	assertVolumeCondition(t, instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, "CNS failed to attach vol-2")
	got := getTestPVC(t, clientset, "pvc-2")
	assert.Contains(t, got.Annotations, testUsedByKey, "the annotation is kept after a failed attach")
	assert.Contains(t, got.Finalizers, cnsoperatortypes.CNSPvcFinalizer,
		"the finalizer is kept after a failed attach, as the disk may be attached")
}

func TestProcessBatchAttachMarksVolumesWithoutResult(t *testing.T) {
	instance, r, volumeManager, clientset := newReservationTestSetup(t,
		batchTestPVC("pvc-1", false, cnsoperatortypes.CNSPvcFinalizer),
		batchTestPVC("pvc-2", false, cnsoperatortypes.CNSPvcFinalizer))
	volumeManager.batchErr = errors.New("timed out waiting for the CNS task")
	// disk-1 was attached by an earlier reconcile.
	updateInstanceVolumeStatus(context.TODO(), instance, "disk-1", "pvc-1", "vol-1", "disk-uuid-vol-1", nil,
		v1alpha1.ConditionAttached, "")

	err := r.processBatchAttach(context.TODO(), clientset, testVM(), instance,
		map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "timed out waiting for the CNS task")
	assertVolumeCondition(t, instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	assertVolumeCondition(t, instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, "no attach result for volume vol-2 of PVC pvc-2")
	assertVolumeCondition(t, instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, "timed out waiting for the CNS task")
	assert.Contains(t, getTestPVC(t, clientset, "pvc-2").Annotations, testUsedByKey)
}

// TestStaleEntryOfVolumeWithoutResultReleasesPVC shows that the AttachFailed entry written for a
// volume with no attach result lets the stale-entry path release the PVC once the volume leaves the
// spec.
func TestStaleEntryOfVolumeWithoutResultReleasesPVC(t *testing.T) {
	instance, r, volumeManager, clientset := newReservationTestSetup(t,
		batchTestPVC("pvc-1", false, cnsoperatortypes.CNSPvcFinalizer), batchTestPVC("pvc-2", false))
	instance.Spec.Volumes = instance.Spec.Volumes[1:]
	volumeManager.batchErr = errors.New("timed out waiting for the CNS task")
	require.Error(t, r.processBatchAttach(context.TODO(), clientset, testVM(), instance,
		map[string]string{"pvc-2": "vol-2"}))
	require.Contains(t, getTestPVC(t, clientset, "pvc-2").Annotations, testUsedByKey)

	// The volume leaves the spec before the next reconcile, and its disk is not on the VM.
	instance.Spec.Volumes = nil
	failedPVCs, _, _ := removeStaleEntriesFromInstanceStatus(context.TODO(), clientset,
		r.cnsOperatorClient, instance, map[string]volumeToDetach{}, map[string]error{}, map[string]string{},
		map[string]error{}, map[string]bool{})
	assert.Empty(t, failedPVCs)
	got := getTestPVC(t, clientset, "pvc-2")
	assert.NotContains(t, got.Annotations, testUsedByKey)
	assert.NotContains(t, got.Finalizers, cnsoperatortypes.CNSPvcFinalizer)
	assert.Nil(t, findVolumeStatus(instance, "disk-2"), "the stale entry is removed")
}

func TestRemovePvcFinalizerReleasesPVC(t *testing.T) {
	ctx := context.TODO()
	otherKey := cnsoperatortypes.UsedByVMAnnotationPrefix + "other-vm"
	newCnsOperatorClient := func(objects ...crclient.Object) crclient.Client {
		return fake.NewClientBuilder().WithScheme(schemeForCnsBatchAttachTests()).WithObjects(objects...).Build()
	}

	t.Run("the last VM removes the key and the finalizer in one patch", func(t *testing.T) {
		pvc := batchTestPVC("pvc-1", true, "other", cnsoperatortypes.CNSPvcFinalizer)
		pvc.Annotations["keep"] = "yes"
		clientset := k8sFake.NewClientset(pvc)
		require.NoError(t, removePvcFinalizer(ctx, clientset, newCnsOperatorClient(), "pvc-1", testNamespace,
			"test-uuid"))
		got := getTestPVC(t, clientset, "pvc-1")
		assert.Equal(t, map[string]string{"keep": "yes"}, got.Annotations)
		assert.Equal(t, []string{"other"}, got.Finalizers)
		assert.Equal(t, 1, countPVCPatches(clientset, "pvc-1"))
	})

	t.Run("the finalizer is kept while another VM uses the PVC", func(t *testing.T) {
		pvc := batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer)
		pvc.Annotations[otherKey] = ""
		clientset := k8sFake.NewClientset(pvc)
		require.NoError(t, removePvcFinalizer(ctx, clientset, newCnsOperatorClient(), "pvc-1", testNamespace,
			"test-uuid"))
		got := getTestPVC(t, clientset, "pvc-1")
		assert.Equal(t, map[string]string{otherKey: ""}, got.Annotations)
		assert.Equal(t, []string{cnsoperatortypes.CNSPvcFinalizer}, got.Finalizers)
	})

	t.Run("the finalizer is kept while a CnsNodeVmAttachment names the PVC", func(t *testing.T) {
		pvc := batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer)
		pvc.UID = "pvc-uid-1"
		clientset := k8sFake.NewClientset(pvc)
		attachment := &cnsopv1.CnsNodeVmAttachment{ObjectMeta: metav1.ObjectMeta{Name: "attachment-1",
			Namespace: testNamespace, Labels: map[string]string{common.PvcUIDLabelKey: "pvc-uid-1"}}}
		require.NoError(t, removePvcFinalizer(ctx, clientset, newCnsOperatorClient(attachment), "pvc-1",
			testNamespace, "test-uuid"))
		got := getTestPVC(t, clientset, "pvc-1")
		assert.NotContains(t, got.Annotations, testUsedByKey)
		assert.Equal(t, []string{cnsoperatortypes.CNSPvcFinalizer}, got.Finalizers)
	})

	t.Run("a VM that reserves the PVC during the release keeps the finalizer", func(t *testing.T) {
		clientset := k8sFake.NewClientset(batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer))
		var patches atomic.Int32
		clientset.PrependReactor("patch", "persistentvolumeclaims",
			func(action k8stesting.Action) (bool, runtime.Object, error) {
				if patches.Add(1) > 1 {
					return false, nil, nil
				}
				// Another VM reserves the PVC after it was read, so the first patch conflicts.
				obj, err := clientset.Tracker().Get(v1.SchemeGroupVersion.WithResource("persistentvolumeclaims"),
					testNamespace, "pvc-1")
				require.NoError(t, err)
				pvc := obj.(*v1.PersistentVolumeClaim).DeepCopy()
				pvc.Annotations[otherKey] = ""
				require.NoError(t, clientset.Tracker().Update(
					v1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), pvc, testNamespace))
				return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumeclaims"},
					"pvc-1", errors.New("the object has been modified"))
			})
		require.NoError(t, removePvcFinalizer(ctx, clientset, newCnsOperatorClient(), "pvc-1", testNamespace,
			"test-uuid"))
		got := getTestPVC(t, clientset, "pvc-1")
		assert.Equal(t, map[string]string{otherKey: ""}, got.Annotations)
		assert.Equal(t, []string{cnsoperatortypes.CNSPvcFinalizer}, got.Finalizers)
	})

	t.Run("a PVC that is not found counts as released", func(t *testing.T) {
		assert.NoError(t, removePvcFinalizer(ctx, k8sFake.NewClientset(), newCnsOperatorClient(), "pvc-1",
			testNamespace, "test-uuid"))
	})
}

// newSweepTestSetup returns an instance with pvc-1 in spec and pvc-2 in status only, and a clientset
// and orchestrator holding pvcs, all of which are reported as having the VM's used-by annotation.
// volumeIDs maps PVC names to their volumeIDs.
func newSweepTestSetup(t *testing.T, volumeIDs map[string]string,
	pvcs ...*v1.PersistentVolumeClaim) (*v1alpha1.CnsNodeVMBatchAttachment, *k8sFake.Clientset, crclient.Client) {
	t.Helper()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "pvc-1", 1)}
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-2", "pvc-2", "vol-2")}

	objects := make([]runtime.Object, 0, len(pvcs))
	for _, pvc := range pvcs {
		objects = append(objects, pvc.DeepCopy())
	}
	namespacedIDs := make(map[string]string)
	for pvc, volumeID := range volumeIDs {
		namespacedIDs[testNamespace+"/"+pvc] = volumeID
	}
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{volumeIDs: namespacedIDs, usedByPVCs: pvcs})
	cnsOperatorClient := fake.NewClientBuilder().WithScheme(schemeForCnsBatchAttachTests()).Build()
	return &instance, k8sFake.NewClientset(objects...), cnsOperatorClient
}

func TestSweepOrphanedPvcReservations(t *testing.T) {
	ctx := context.TODO()
	reserved := func(name string) *v1.PersistentVolumeClaim {
		return batchTestPVC(name, true, cnsoperatortypes.CNSPvcFinalizer)
	}
	otherVM := batchTestPVC("other-vm", false, cnsoperatortypes.CNSPvcFinalizer)
	otherVM.Annotations = map[string]string{cnsoperatortypes.UsedByVMAnnotationPrefix + "other-vm": ""}

	instance, clientset, cnsOperatorClient := newSweepTestSetup(t, map[string]string{
		"pvc-1": "vol-1", "pvc-2": "vol-2", "on-vm": "VOL-ON-VM", "orphan": "vol-orphan", "other-vm": "vol-other"},
		reserved("pvc-1"), reserved("pvc-2"), reserved("on-vm"), reserved("unresolvable"), reserved("orphan"),
		otherVM)

	require.NoError(t, sweepOrphanedPvcReservations(ctx, clientset, cnsOperatorClient, instance,
		map[string]bool{"vol-on-vm": true}))

	for _, name := range []string{"pvc-1", "pvc-2", "on-vm", "unresolvable"} {
		got := getTestPVC(t, clientset, name)
		assert.Contains(t, got.Annotations, testUsedByKey, "%s keeps its annotation", name)
		assert.Contains(t, got.Finalizers, cnsoperatortypes.CNSPvcFinalizer, "%s keeps its finalizer", name)
		assert.Equal(t, 0, countPVCPatches(clientset, name), "%s is not written", name)
	}
	got := getTestPVC(t, clientset, "orphan")
	assert.NotContains(t, got.Annotations, testUsedByKey, "the leaked reservation is released")
	assert.NotContains(t, got.Finalizers, cnsoperatortypes.CNSPvcFinalizer, "the leaked reservation is released")
	assert.Equal(t, 0, countPVCPatches(clientset, "other-vm"), "the PVC of another VM is not touched")
}

func TestSweepOrphanedPvcReservationsReturnsErrors(t *testing.T) {
	ctx := context.TODO()

	t.Run("the PVCs cannot be listed", func(t *testing.T) {
		instance, clientset, cnsOperatorClient := newSweepTestSetup(t, nil)
		commonco.ContainerOrchestratorUtility.(*pvcLookupOrchestrator).usedByErr = errors.New("informer not synced")
		err := sweepOrphanedPvcReservations(ctx, clientset, cnsOperatorClient, instance, map[string]bool{})
		assert.ErrorContains(t, err, "informer not synced")
	})

	t.Run("a PVC cannot be released", func(t *testing.T) {
		instance, clientset, cnsOperatorClient := newSweepTestSetup(t, map[string]string{"orphan": "vol-orphan"},
			batchTestPVC("orphan", true, cnsoperatortypes.CNSPvcFinalizer))
		clientset.PrependReactor("patch", "persistentvolumeclaims", failPVCRequest("orphan"))
		err := sweepOrphanedPvcReservations(ctx, clientset, cnsOperatorClient, instance, map[string]bool{})
		assert.ErrorContains(t, err, "orphan")
	})
}

// TestReconcileDeletionKeepsFinalizerWhenSweepFails verifies that an instance that is being deleted
// keeps its finalizer while a PVC reserved for its VM cannot be released, as nothing else would
// release it once the instance is gone.
func TestReconcileDeletionKeepsFinalizerWhenSweepFails(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = nil
	instance.Status.VolumeStatus = nil
	r := setTestEnvironment(&instance, true)
	r.volumeManager = &recordingVolumeManager{}
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{usedByErr: errors.New("informer not synced")})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{})
	clientset := k8sFake.NewClientset()
	stubBatchAttachmentReconcileClients(t, clientset)

	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: instance.Name, Namespace: instance.Namespace}}
	res, err := r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.NotZero(t, res.RequeueAfter, "the deletion must be retried")

	updated := &v1alpha1.CnsNodeVMBatchAttachment{}
	require.NoError(t, r.client.Get(ctx, req.NamespacedName, updated))
	assert.Contains(t, updated.Finalizers, cnsoperatortypes.CNSFinalizer, "the finalizer must be kept")
}
