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
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/object"

	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	k8sFake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/record"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	vim25types "github.com/vmware/govmomi/vim25/types"
	cbtconfigv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cbtconfig/v1alpha1"
	cnsopapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	cnsopv1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/conditions"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"

	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	"k8s.io/apimachinery/pkg/runtime"
	v1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
)

var (
	testBufferSize                   = 1024
	testCnsNodeVMBatchAttachmentName = "test-cnsnodevmbatchattachemnt"
	testNamespace                    = "test-ns"
)

// setupTestCnsNodeVMBatchAttachment created CnsNodeVMBatchAttachment CR with volumes for testing.
func setupTestCnsNodeVMBatchAttachment() v1alpha1.CnsNodeVMBatchAttachment {
	var (
		testNodeUUID                 = "test-uuid"
		disk1                        = "disk-1"
		disk2                        = "disk-2"
		pvc1                         = "pvc-1"
		pvc2                         = "pvc-2"
		testCnsNodeVMBatchAttachment = v1alpha1.CnsNodeVMBatchAttachment{
			ObjectMeta: metav1.ObjectMeta{
				Name:            testCnsNodeVMBatchAttachmentName,
				Namespace:       testNamespace,
				ResourceVersion: "1",
			},
			Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
				InstanceUUID: testNodeUUID,
				Volumes: []v1alpha1.VolumeSpec{
					{
						Name: disk1,
						PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimSpec{
							ClaimName: pvc1,
						},
					},
					{
						Name: disk2,
						PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimSpec{
							ClaimName: pvc2,
						},
					},
				},
			},
			Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
				VolumeStatus: []v1alpha1.VolumeStatus{
					{
						Name: disk1,
						PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
							ClaimName:   pvc1,
							DiskUUID:    "123456",
							CnsVolumeID: "67890",
						},
					},
					{
						Name: disk2,
						PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
							ClaimName:   pvc2,
							DiskUUID:    "123456",
							CnsVolumeID: "67890",
						},
					},
				},
			},
		}
	)

	return testCnsNodeVMBatchAttachment

}

func setTestEnvironment(testCnsNodeVMBatchAttachment *v1alpha1.CnsNodeVMBatchAttachment,
	setDeletionTimestamp bool) *Reconciler {
	cnsNodeVmBatchAttachment := testCnsNodeVMBatchAttachment.DeepCopy()

	if setDeletionTimestamp {
		currentTime := time.Now()
		// Convert current time to v1.Time and take the address to assign to a pointer
		k8sTime := metav1.NewTime(currentTime)
		k8sTimePtr := &k8sTime
		cnsNodeVmBatchAttachment.DeletionTimestamp = k8sTimePtr
		cnsNodeVmBatchAttachment.Finalizers = []string{"cns.vmware.com"}
	}

	SchemeGroupVersion := schema.GroupVersion{
		Group:   "cns.vmware.com",
		Version: "v1alpha1",
	}

	// Register operator types with the runtime scheme.
	s := scheme.Scheme
	s.AddKnownTypes(SchemeGroupVersion, cnsNodeVmBatchAttachment)
	metav1.AddToGroupVersion(s, SchemeGroupVersion)
	_ = cnsopapis.AddToScheme(s)
	_ = vmoperatortypes.AddToScheme(s)

	cnsOperatorClient := fake.NewClientBuilder().WithScheme(s).WithObjects().Build()

	vm1 := &vmoperatortypes.VirtualMachine{
		ObjectMeta: metav1.ObjectMeta{
			Name:      testCnsNodeVMBatchAttachmentName,
			Namespace: testNamespace,
		},
		Status: vmoperatortypes.VirtualMachineStatus{
			InstanceUUID: "test-uuid",
		},
	}

	vmClient := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(vm1).
		Build()

	fakeClient := fake.NewClientBuilder().
		WithStatusSubresource(cnsNodeVmBatchAttachment).
		WithScheme(s).
		WithRuntimeObjects(cnsNodeVmBatchAttachment).
		Build()

	r := &Reconciler{
		client:            fakeClient,
		scheme:            s,
		configInfo:        &config.ConfigurationInfo{},
		recorder:          record.NewFakeRecorder(testBufferSize),
		instanceLock:      sync.Map{},
		cnsOperatorClient: cnsOperatorClient,
		vmOperatorClient:  vmClient,
	}

	backOffDuration = make(map[types.NamespacedName]time.Duration)

	return r

}

func getClientSetWithPvc() *k8sFake.Clientset {
	// Define a RWO PVC
	pvc1 := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pvc-1",
			Namespace: "test-ns",
		},
		Spec: v1.PersistentVolumeClaimSpec{
			AccessModes: []v1.PersistentVolumeAccessMode{
				v1.ReadWriteOnce,
			},
			Resources: v1.VolumeResourceRequirements{
				Requests: v1.ResourceList{
					v1.ResourceStorage: resource.MustParse("1Gi"),
				},
			},
		},
	}

	// Define pvc-2
	pvc2 := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pvc-2",
			Namespace: "test-ns",
		},
		Spec: v1.PersistentVolumeClaimSpec{
			AccessModes: []v1.PersistentVolumeAccessMode{
				v1.ReadWriteOnce,
			},
			Resources: v1.VolumeResourceRequirements{
				Requests: v1.ResourceList{
					v1.ResourceStorage: resource.MustParse("2Gi"),
				},
			},
		},
	}

	// Initialize fake clientset with the PVC
	clientset := k8sFake.NewClientset(pvc1, pvc2)

	return clientset
}

func TestCnsNodeVMBatchAttachmentWhenVmOnVcenterReturnsError(t *testing.T) {
	t.Run("TestCnsNodeVMBatchAttachmentWhenVmOnVcenterReturnsError", func(t *testing.T) {
		testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
		testCnsNodeVMBatchAttachment.Spec.InstanceUUID = "test-2"

		r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)

		req := reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      testCnsNodeVMBatchAttachmentName,
				Namespace: testNamespace,
			},
		}

		GetVMFromVcenter = MockGetVMFromVcenter
		commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

		res, err := r.Reconcile(context.TODO(), req)
		assert.NoError(t, err)

		expectedReconcileResult := reconcile.Result{RequeueAfter: time.Second}
		assert.Equal(t, expectedReconcileResult, res)

		updatedCnsNodeVMBatchAttachment := &v1alpha1.CnsNodeVMBatchAttachment{}
		if err := r.client.Get(context.TODO(), req.NamespacedName, updatedCnsNodeVMBatchAttachment); err != nil {
			t.Fatalf("failed to get cnsnodevmbatchattachemnt instance")
		}

		expectedReconcileError := fmt.Errorf("some error occurred while getting VM")
		assert.EqualError(t, expectedReconcileError, updatedCnsNodeVMBatchAttachment.Status.Conditions[0].Message)
	})
}

func TestReconcileRepairsZeroBackOffDuration(t *testing.T) {
	testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
	testCnsNodeVMBatchAttachment.Spec.InstanceUUID = "test-2"
	r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)
	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      testCnsNodeVMBatchAttachmentName,
			Namespace: testNamespace,
		},
	}
	backOffDuration[req.NamespacedName] = 0

	GetVMFromVcenter = MockGetVMFromVcenter
	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	res, err := r.Reconcile(context.TODO(), req)
	require.NoError(t, err)
	assert.Equal(t, reconcile.Result{RequeueAfter: time.Second}, res)
	assert.Equal(t, 2*time.Second, backOffDuration[req.NamespacedName])
}

func TestReconcileRemovesBackOffDurationWhenInstanceNotFound(t *testing.T) {
	instance := setupTestCnsNodeVMBatchAttachment()
	r := setTestEnvironment(&instance, false)
	req := reconcile.Request{
		NamespacedName: types.NamespacedName{Name: "does-not-exist", Namespace: testNamespace},
	}
	backOffDuration[req.NamespacedName] = 4 * time.Minute

	res, err := r.Reconcile(context.TODO(), req)
	require.NoError(t, err)
	assert.Equal(t, reconcile.Result{}, res)
	backOffDurationMapMutex.Lock()
	_, exists := backOffDuration[req.NamespacedName]
	backOffDurationMapMutex.Unlock()
	assert.False(t, exists)
}

func TestRecordNormalEventDoesNotCreateBackOffDuration(t *testing.T) {
	instance := setupTestCnsNodeVMBatchAttachment()
	r := setTestEnvironment(&instance, false)
	namespacedName := types.NamespacedName{Name: instance.Name, Namespace: instance.Namespace}
	delete(backOffDuration, namespacedName)

	recordEvent(context.TODO(), r, &instance, v1.EventTypeNormal, "test success")

	_, exists := backOffDuration[namespacedName]
	assert.False(t, exists)
}

func TestRecordWarningEventInitializesMissingBackOffDuration(t *testing.T) {
	instance := setupTestCnsNodeVMBatchAttachment()
	r := setTestEnvironment(&instance, false)
	namespacedName := types.NamespacedName{Name: instance.Name, Namespace: instance.Namespace}

	recordEvent(context.TODO(), r, &instance, v1.EventTypeWarning, "test warning")

	assert.Equal(t, 2*time.Second, backOffDuration[namespacedName])
}

func TestCnsNodeVMBatchAttachmentWhenVmOnVcenterReturnsNotFoundErrorAndInstanceIsNotDeleted(t *testing.T) {
	t.Run("TestCnsNodeVMBatchAttachmentWhenVmOnVcenterReturnsNotFoundErrorAndInstanceIsNotDeleted",
		func(t *testing.T) {
			testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
			nodeUUID := "test-3"
			testCnsNodeVMBatchAttachment.Spec.InstanceUUID = nodeUUID

			r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)

			req := reconcile.Request{
				NamespacedName: types.NamespacedName{
					Name:      testCnsNodeVMBatchAttachmentName,
					Namespace: testNamespace,
				},
			}

			GetVMFromVcenter = MockGetVMFromVcenter
			commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

			// Override with fake client
			newClientFunc = func(ctx context.Context) (kubernetes.Interface, error) {
				fakeK8sClient := getClientSetWithPvc()
				return fakeK8sClient, nil
			}

			res, err := r.Reconcile(context.TODO(), req)
			assert.NoError(t, err)

			expectedReconcileResult := reconcile.Result{RequeueAfter: time.Second}
			assert.Equal(t, expectedReconcileResult, res)

			updatedCnsNodeVMBatchAttachment := &v1alpha1.CnsNodeVMBatchAttachment{}
			if err := r.client.Get(context.TODO(), req.NamespacedName, updatedCnsNodeVMBatchAttachment); err != nil {
				t.Fatalf("failed to get cnsnodevmbatchattachemnt instance")
			}

			expectedReconcileError := fmt.Errorf("VM with instance UUID %s was not found in vCenter, "+
				"but CnsNodeVMBatchAttachment %s is not being deleted", nodeUUID, testCnsNodeVMBatchAttachmentName)
			expectedErrorMsg := expectedReconcileError.Error()
			assert.Equal(t, expectedErrorMsg, updatedCnsNodeVMBatchAttachment.Status.Conditions[0].Message)
		})
}

func TestReconcileWithDeletionTimestamp(t *testing.T) {
	t.Run("TestReconcileWithDeletionTimestamp", func(t *testing.T) {

		testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
		r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)
		mockVolumeManager := &unittestcommon.MockVolumeManager{}
		commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}
		r.volumeManager = mockVolumeManager

		volumesToDetach := map[string]string{
			"pvc-1": "123-456",
			"pvc-2": "789-012",
		}
		clientset := getClientSetWithPvc()

		vm := &cnsvsphere.VirtualMachine{}
		err := r.reconcileInstanceWithDeletionTimestamp(context.TODO(),
			clientset,
			&testCnsNodeVMBatchAttachment, detachPVCs(volumesToDetach), nil, vm)
		assert.NoError(t, err)
	})
}

func TestReconcileWithDeletionTimestampWhenDetachFails(t *testing.T) {
	t.Run("TestReconcileWithDeletionTimestampWhenDetachFails", func(t *testing.T) {
		testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
		r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)
		mockVolumeManager := &unittestcommon.MockVolumeManager{}
		r.volumeManager = mockVolumeManager

		volumesToDetach := map[string]string{
			"pvc-1": "fail-detach",
			"pvc-2": "789-012",
		}

		vmObj := &object.VirtualMachine{}
		vm := &cnsvsphere.VirtualMachine{
			VirtualMachine: vmObj,
		}

		clientset := getClientSetWithPvc()

		commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}
		err := r.reconcileInstanceWithDeletionTimestamp(context.TODO(),
			clientset,
			&testCnsNodeVMBatchAttachment, detachPVCs(volumesToDetach), nil, vm)
		if err == nil {
			t.Fatal("Expected reconcile error")
		}

		expectedError := fmt.Errorf("failed to detach volumes: pvc-1 (fail-detach)")
		assert.EqualError(t, expectedError, err.Error())
	})
}

// detachTrackingMockVolumeManager records DetachVolume calls.
type detachTrackingMockVolumeManager struct {
	unittestcommon.MockVolumeManager
	detachedIDs []string
}

func (m *detachTrackingMockVolumeManager) DetachVolume(ctx context.Context, vm *cnsvsphere.VirtualMachine,
	volumeID string) (string, error) {
	m.detachedIDs = append(m.detachedIDs, volumeID)
	return "", nil
}

func TestProcessDetachRejectsVmNotInSameNamespace(t *testing.T) {
	tests := []struct {
		name         string
		instanceName string
		instanceUUID string
	}{
		{
			// VM CR with the instance name exists in the namespace but has a different InstanceUUID,
			// e.g. InstanceUUID belongs to a VM in another namespace.
			name:         "InstanceUUIDMismatch",
			instanceName: testCnsNodeVMBatchAttachmentName,
			instanceUUID: "uuid-of-vm-in-other-namespace",
		},
		{
			// No VM CR with the instance name exists in the namespace.
			name:         "VmCrNotFound",
			instanceName: "vm-not-in-namespace",
			instanceUUID: "test-uuid",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
			testCnsNodeVMBatchAttachment.Name = tt.instanceName
			testCnsNodeVMBatchAttachment.Spec.InstanceUUID = tt.instanceUUID
			r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)
			mockVolumeManager := &detachTrackingMockVolumeManager{}
			r.volumeManager = mockVolumeManager
			commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

			volumesToDetach := map[string]string{
				"pvc-1": "123-456",
			}
			vm := &cnsvsphere.VirtualMachine{}
			clientset := getClientSetWithPvc()

			failed, err := r.processDetach(context.TODO(), clientset, vm, &testCnsNodeVMBatchAttachment,
				detachPVCs(volumesToDetach))
			expectedError := fmt.Errorf("failed to find VM with instance UUID %s in namespace %s",
				tt.instanceUUID, testNamespace)
			assert.EqualError(t, err, expectedError.Error())
			assert.Empty(t, mockVolumeManager.detachedIDs, "DetachVolume must not be called")
			assert.Equal(t, []string{"123-456"}, slices.Sorted(maps.Keys(failed)),
				"every volume must be reported as not detached when processDetach fails early")
		})
	}
}

func TestProcessDetachWithNoVolumesSkipsNamespaceCheck(t *testing.T) {
	testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
	// No VM CR exists for this instance; with nothing to detach the namespace check must not run.
	testCnsNodeVMBatchAttachment.Name = "vm-not-in-namespace"
	r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)
	mockVolumeManager := &detachTrackingMockVolumeManager{}
	r.volumeManager = mockVolumeManager

	_, err := r.processDetach(context.TODO(), getClientSetWithPvc(), &cnsvsphere.VirtualMachine{},
		&testCnsNodeVMBatchAttachment, map[string]volumeToDetach{})
	assert.NoError(t, err)
	assert.Empty(t, mockVolumeManager.detachedIDs)
}

func TestReconcileWithoutDeletionTimestamp(t *testing.T) {

	t.Run("TestReconcileWithoutDeletionTimestamp", func(t *testing.T) {
		testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
		r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)
		mockVolumeManager := &unittestcommon.MockVolumeManager{}
		r.volumeManager = mockVolumeManager
		commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

		volumesToDetach := map[string]string{
			"pvc-1": "123-456",
		}

		volumesToAttach := map[string]string{}

		vm := &cnsvsphere.VirtualMachine{}
		clientset := getClientSetWithPvc()

		err := r.reconcileInstanceWithoutDeletionTimestamp(context.TODO(),
			clientset,
			&testCnsNodeVMBatchAttachment, detachPVCs(volumesToDetach), volumesToAttach, nil, vm)
		assert.NoError(t, err)
	})
}

func TestReconcileWithoutDeletionTimestampWithNoVolumestoAttach(t *testing.T) {

	t.Run("TestReconcileWithoutDeletionTimestampWithNoVolumestoAttach", func(t *testing.T) {
		testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
		testCnsNodeVMBatchAttachment.Spec.Volumes = []v1alpha1.VolumeSpec{}
		r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)
		mockVolumeManager := &unittestcommon.MockVolumeManager{}
		r.volumeManager = mockVolumeManager
		commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}
		volumesToDetach := map[string]string{}
		vm := &cnsvsphere.VirtualMachine{}
		clientset := getClientSetWithPvc()
		volumesToAttach := map[string]string{}

		err := r.reconcileInstanceWithoutDeletionTimestamp(context.TODO(),
			clientset,
			&testCnsNodeVMBatchAttachment, detachPVCs(volumesToDetach), volumesToAttach, nil, vm)
		assert.NoError(t, err)
	})
}

// stubReservePvcForAttach makes reservePvcForAttach return errs[pvc] (nil if absent) for the
// duration of the test, and records the PVCs it was called for.
func stubReservePvcForAttach(t *testing.T, errs map[string]error) *sync.Map {
	t.Helper()
	called := &sync.Map{}
	original := reservePvcForAttachFn
	reservePvcForAttachFn = func(ctx context.Context, k8sClient kubernetes.Interface,
		pvcName string, namespace string, vmInstanceUUID string, want pvcIdentity) error {
		called.Store(pvcName, true)
		return errs[pvcName]
	}
	t.Cleanup(func() { reservePvcForAttachFn = original })
	return called
}

func TestReconcileWithoutDeletionTimestampWhenAttachFails(t *testing.T) {
	stubReservePvcForAttach(t, nil)

	t.Run("TestReconcileWithoutDeletionTimestamp", func(t *testing.T) {
		testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
		r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)
		commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

		volumesToDetach := map[string]string{
			"pvc-1": "123-456",
		}
		volumesToAttach := map[string]string{"fail-attach-pvc-3": "fail-attach"}

		// Update PVC to fail-attach-pvc-3 to mock failure in attach
		for i, volume := range testCnsNodeVMBatchAttachment.Spec.Volumes {
			if volume.PersistentVolumeClaim.ClaimName == "pvc-2" {
				volume.PersistentVolumeClaim.ClaimName = "fail-attach-pvc-3"
				testCnsNodeVMBatchAttachment.Spec.Volumes[i] = volume
				break
			}
		}

		vm := &cnsvsphere.VirtualMachine{}
		clientset := getClientSetWithPvc()

		mockVolumeManager := &unittestcommon.MockVolumeManager{}
		r.volumeManager = mockVolumeManager

		err := r.reconcileInstanceWithoutDeletionTimestamp(context.TODO(),
			clientset,
			&testCnsNodeVMBatchAttachment, detachPVCs(volumesToDetach), volumesToAttach, nil, vm)
		if err == nil {
			t.Fatal("Expected reconcile error")
		}
		expectedErrorMsg := fmt.Errorf("failed to attach volume")
		assert.EqualError(t, expectedErrorMsg, err.Error())
	})
}

func TestPvcHasUsedByAnnotation(t *testing.T) {
	ctx := context.TODO()

	tests := []struct {
		name        string
		annotations map[string]string
		expected    bool
	}{
		{
			name:        "No annotations",
			annotations: nil,
			expected:    false,
		},
		{
			name: "Annotations without matching prefix",
			annotations: map[string]string{
				"some.other/annotation": "value",
			},
			expected: false,
		},
		{
			name: "Annotations with matching prefix",
			annotations: map[string]string{
				cnsoperatortypes.UsedByVMAnnotationPrefix + "vm-uuid": "attached",
			},
			expected: true,
		},
		{
			name: "Multiple annotations, one with matching prefix",
			annotations: map[string]string{
				"foo": "bar",
				cnsoperatortypes.UsedByVMAnnotationPrefix + "another-vm": "attached",
				"something.else": "value",
			},
			expected: true,
		},
		{
			name: "Multiple annotations, none with matching prefix",
			annotations: map[string]string{
				"foo":               "bar",
				"cns.vmware.com/no": "value",
			},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pvc := &v1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "test-pvc",
					Annotations: tt.annotations,
				},
			}

			result := pvcHasUsedByAnnotaion(ctx, pvc)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestIsSharedPvc(t *testing.T) {
	tests := []struct {
		name     string
		accesses []v1.PersistentVolumeAccessMode
		expected bool
	}{
		{
			name:     "ReadWriteOnce - not shared",
			accesses: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
			expected: false,
		},
		{
			name:     "ReadOnlyMany - shared",
			accesses: []v1.PersistentVolumeAccessMode{v1.ReadOnlyMany},
			expected: true,
		},
		{
			name:     "ReadWriteMany - shared",
			accesses: []v1.PersistentVolumeAccessMode{v1.ReadWriteMany},
			expected: true,
		},
		{
			name:     "Multiple modes including ReadWriteMany",
			accesses: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce, v1.ReadWriteMany},
			expected: true,
		},
		{
			name:     "Multiple modes including ReadOnlyMany",
			accesses: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce, v1.ReadOnlyMany},
			expected: true,
		},
		{
			name:     "Empty access modes - not shared",
			accesses: []v1.PersistentVolumeAccessMode{},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pvc := v1.PersistentVolumeClaim{
				Spec: v1.PersistentVolumeClaimSpec{
					AccessModes: tt.accesses,
				},
			}

			result := isSharedPvc(pvc)
			if result != tt.expected {
				t.Errorf("Expected %v, got %v", tt.expected, result)
			}
		})
	}
}

func TestUpdatePvcStatusEntryName_AddsSuffix(t *testing.T) {
	ctx := context.TODO()

	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				{
					Name: "vol1",
					PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
						ClaimName: "pvc-1",
					},
				},
			},
		},
	}

	pvcsToDetach := map[string]string{
		"pvc-1": "",
	}

	updatePvcStatusEntryName(ctx, instance, pendingOf(pvcsToDetach))

	got := instance.Status.VolumeStatus[0].Name
	want := "vol1" + detachSuffix

	if got != want {
		t.Fatalf("expected volume name %q, got %q", want, got)
	}
}

func TestUpdatePvcStatusEntryName_SkipsIfAlreadyHasSuffix(t *testing.T) {
	ctx := context.TODO()

	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				{
					Name: "vol1" + detachSuffix,
					PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
						ClaimName: "pvc-1",
					},
				},
			},
		},
	}

	pvcsToDetach := map[string]string{
		"pvc-1": "",
	}

	updatePvcStatusEntryName(ctx, instance, pendingOf(pvcsToDetach))

	got := instance.Status.VolumeStatus[0].Name
	want := "vol1" + detachSuffix // should remain unchanged

	if got != want {
		t.Fatalf("expected volume name to remain %q, got %q", want, got)
	}
}

// The detaching entry may come after the regular entry in the status. A single pass which
// records detaching PVCs while iterating would rename the regular entry before seeing the
// detaching one, and create a duplicate name.
func TestUpdatePvcStatusEntryName_NoDuplicateWhenDetachingEntryComesLater(t *testing.T) {
	ctx := context.TODO()

	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				{
					Name:                  "vol1",
					PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{ClaimName: "pvc-1"},
				},
				{
					Name:                  "vol1" + detachSuffix,
					PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{ClaimName: "pvc-1"},
				},
			},
		},
	}

	updatePvcStatusEntryName(ctx, instance, pendingOf(map[string]string{"pvc-1": "vol-1"}))

	if got := instance.Status.VolumeStatus[0].Name; got != "vol1" {
		t.Fatalf("expected first entry to remain %q, got %q", "vol1", got)
	}
	if got := instance.Status.VolumeStatus[1].Name; got != "vol1"+detachSuffix {
		t.Fatalf("expected second entry %q, got %q", "vol1"+detachSuffix, got)
	}
}

func TestUpdatePvcStatusEntryName_SkipsNonTargetPVC(t *testing.T) {
	ctx := context.TODO()

	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				{
					Name: "vol1",
					PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
						ClaimName: "pvc-1",
					},
				},
			},
		},
	}

	pvcsToDetach := map[string]string{
		"some-other-pvc": "vol-other",
	}

	updatePvcStatusEntryName(ctx, instance, pendingOf(pvcsToDetach))

	got := instance.Status.VolumeStatus[0].Name
	want := "vol1" // unchanged

	if got != want {
		t.Fatalf("expected volume name %q (unchanged), got %q", want, got)
	}
}

func TestUpdatePvcStatusEntryName_NoDuplicateWhenDetachingEntryExists(t *testing.T) {
	ctx := context.TODO()

	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				{
					Name:                  "vol1" + detachSuffix,
					PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{ClaimName: "pvc-1"},
				},
				{
					Name:                  "vol1",
					PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{ClaimName: "pvc-1"},
				},
			},
		},
	}

	updatePvcStatusEntryName(ctx, instance, pendingOf(map[string]string{"pvc-1": "vol-1"}))

	if got := instance.Status.VolumeStatus[0].Name; got != "vol1"+detachSuffix {
		t.Fatalf("expected first entry %q, got %q", "vol1"+detachSuffix, got)
	}
	if got := instance.Status.VolumeStatus[1].Name; got != "vol1" {
		t.Fatalf("expected second entry to remain %q, got %q", "vol1", got)
	}
}

// disk-1 was pvc-B, whose detach did not complete, so it is still disk-1:detaching. pvc-A was then
// attached as disk-1 and is now detached too. Its entry must not also be named disk-1:detaching, as
// status.volumes is keyed by name and the API server would reject every status update.
func TestUpdatePvcStatusEntryName_UniqueWhenOtherPVCHasDetachingName(t *testing.T) {
	ctx := context.TODO()
	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				attachedVolumeStatus("disk-1"+detachSuffix, "pvc-B", "vol-B"),
				attachedVolumeStatus("disk-1", "pvc-A", "vol-A"),
			},
		},
	}

	updatePvcStatusEntryName(ctx, instance, []pendingDetach{{pvc: "pvc-A", volumeID: "vol-A"}})

	require.Len(t, instance.Status.VolumeStatus, 2)
	assert.Equal(t, "disk-1"+detachSuffix, instance.Status.VolumeStatus[0].Name)
	assert.Equal(t, "pvc-B", instance.Status.VolumeStatus[0].PersistentVolumeClaim.ClaimName)
	assert.Equal(t, "disk-1:pvc-A"+detachSuffix, instance.Status.VolumeStatus[1].Name)
	assert.Equal(t, "pvc-A", instance.Status.VolumeStatus[1].PersistentVolumeClaim.ClaimName)
}

func findVolumeDetachedCondition(vol v1alpha1.VolumeStatus) *metav1.Condition {
	for i := range vol.PersistentVolumeClaim.Conditions {
		if vol.PersistentVolumeClaim.Conditions[i].Type == v1alpha1.ConditionDetached {
			return &vol.PersistentVolumeClaim.Conditions[i]
		}
	}
	return nil
}

func schemeForCnsBatchAttachTests() *runtime.Scheme {
	s := runtime.NewScheme()
	_ = v1.AddToScheme(s)
	_ = cnsopapis.AddToScheme(s)
	return s
}

func TestRemovePvcProtectionFinalizersForTrackedPVCs_AllSucceed(t *testing.T) {
	ctx := context.Background()
	base := setupTestCnsNodeVMBatchAttachment()
	instance := base.DeepCopy()

	s := schemeForCnsBatchAttachTests()
	clientset := k8sFake.NewClientset()
	cnsOperatorClient := fake.NewClientBuilder().WithScheme(s).Build()

	origRemovePvcFinalizerFn := removePvcFinalizerFn
	defer func() { removePvcFinalizerFn = origRemovePvcFinalizerFn }()
	removePvcFinalizerFn = func(ctx context.Context,
		k8sClient kubernetes.Interface, cnsOpClient crclient.Client,
		pvcName, namespace, vmInstanceUUID string) error {
		assert.Equal(t, testNamespace, namespace)
		assert.Equal(t, base.Spec.InstanceUUID, vmInstanceUUID)
		assert.Contains(t, []string{"pvc-1", "pvc-2"}, pvcName)
		return nil
	}

	err := removePvcProtectionFinalizersForTrackedPVCs(ctx, instance, clientset, cnsOperatorClient)
	assert.NoError(t, err)

	for _, vol := range instance.Status.VolumeStatus {
		cond := findVolumeDetachedCondition(vol)
		assert.NotNil(t, cond, "volume %q should have %s condition", vol.Name, v1alpha1.ConditionDetached)
		assert.Equal(t, metav1.ConditionTrue, cond.Status)
	}
}

func TestRemovePvcProtectionFinalizersForTrackedPVCs_RemoveFinalizerErrorUpdatesStatus(t *testing.T) {
	ctx := context.Background()
	base := setupTestCnsNodeVMBatchAttachment()
	base.Spec.Volumes = base.Spec.Volumes[:1]
	base.Status.VolumeStatus = base.Status.VolumeStatus[:1]
	instance := base.DeepCopy()

	s := schemeForCnsBatchAttachTests()
	clientset := k8sFake.NewClientset()
	cnsOperatorClient := fake.NewClientBuilder().WithScheme(s).Build()

	wantErr := errors.New("mock removePvcFinalizer failure")
	origRemovePvcFinalizerFn := removePvcFinalizerFn
	defer func() { removePvcFinalizerFn = origRemovePvcFinalizerFn }()
	removePvcFinalizerFn = func(ctx context.Context,
		k8sClient kubernetes.Interface, cnsOpClient crclient.Client,
		pvcName, namespace, vmInstanceUUID string) error {
		return wantErr
	}

	err := removePvcProtectionFinalizersForTrackedPVCs(ctx, instance, clientset, cnsOperatorClient)
	assert.ErrorIs(t, err, wantErr)

	require.Len(t, instance.Status.VolumeStatus, 1)
	cond := findVolumeDetachedCondition(instance.Status.VolumeStatus[0])
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, v1alpha1.ReasonDetachFailed, cond.Reason)
}

func TestRemovePvcProtectionFinalizersForTrackedPVCs_NoTrackedPVCs(t *testing.T) {
	ctx := context.Background()
	base := setupTestCnsNodeVMBatchAttachment()
	base.Spec.Volumes = nil
	base.Status.VolumeStatus = nil
	instance := base.DeepCopy()

	s := schemeForCnsBatchAttachTests()
	clientset := k8sFake.NewClientset()
	cnsOperatorClient := fake.NewClientBuilder().WithScheme(s).Build()

	removed := stubRemovePvcFinalizer(t)

	err := removePvcProtectionFinalizersForTrackedPVCs(ctx, instance, clientset, cnsOperatorClient)
	assert.NoError(t, err)
	assert.Empty(t, removed.names(), "removePvcFinalizer should not run when there are no tracked PVCs")
}

func TestRemovePvcFinalizer_WhenPVCIsAlreadyDeleted(t *testing.T) {
	ctx := context.Background()

	namespace := "test-ns"
	pvcName := "not-found-error"
	vmInstanceUUID := "vm-111"

	scheme := runtime.NewScheme()
	_ = v1.AddToScheme(scheme)
	_ = cnsopapis.AddToScheme(scheme)

	// fake k8s clientset
	clientset := k8sFake.NewClientset()

	// fake controller-runtime client for cnsOperatorClient (empty list)
	cnsOperatorClient := fake.NewClientBuilder().WithScheme(scheme).Build()

	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}
	// ---------------------------------------
	// Run function
	err := removePvcFinalizer(ctx, clientset, cnsOperatorClient,
		pvcName, namespace, vmInstanceUUID)
	// ---------------------------------------

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
}

func TestGetVolumesToDetachFromInstanceWhenAVolumeIsRemoved(t *testing.T) {
	ctx := context.Background()
	instance := setupTestCnsNodeVMBatchAttachment()

	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	attachedFCDs := map[string]FCDBackingDetails{
		"with-used-by-annotation-1": {ControllerKey: 1000, UnitNumber: 1,
			SharingMode: "None", DiskMode: "persistent"},
		"with-used-by-annotation-2": {ControllerKey: 1001, UnitNumber: 2,
			SharingMode: "None", DiskMode: "persistent"},
	}
	volumeIdsInSpec := map[string]FCDBackingDetails{
		"with-used-by-annotation-2": {ControllerKey: 1001, UnitNumber: 2,
			SharingMode: "None", DiskMode: "persistent"},
	}

	detach := getVolumesToDetachFromInstance(ctx, &instance, k8sFake.NewClientset(),
		attachedFCDs, volumeIdsInSpec, nil)
	pvcsToDetach, unresolved := detach.volumesToDetach, detach.pvcsNotDetached
	assert.Empty(t, unresolved)
	assert.Empty(t, detach.unknownVolumes)
	assert.Equal(t, detachPVCs(map[string]string{"with-used-by-annotation": "with-used-by-annotation-1"}), pvcsToDetach)
}

func TestGetVolumesToDetachFromInstanceWhenNothingHasChanged(t *testing.T) {
	ctx := context.Background()
	instance := setupTestCnsNodeVMBatchAttachment()

	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	attachedFCDs := map[string]FCDBackingDetails{
		"with-used-by-annotation-2": {ControllerKey: 1001,
			UnitNumber: 2, SharingMode: "None", DiskMode: "persistent"},
	}
	volumeIdsInSpec := map[string]FCDBackingDetails{
		"with-used-by-annotation-2": {ControllerKey: 1001,
			UnitNumber: 2, SharingMode: "None", DiskMode: "persistent"},
	}

	detach := getVolumesToDetachFromInstance(ctx, &instance, k8sFake.NewClientset(),
		attachedFCDs, volumeIdsInSpec, nil)
	pvcsToDetach, unresolved := detach.volumesToDetach, detach.pvcsNotDetached
	assert.Empty(t, unresolved)
	assert.Empty(t, detach.unknownVolumes)
	assert.Equal(t, detachPVCs(map[string]string{}), pvcsToDetach)
}

func TestGetVolumesToDetachFromInstanceWhenControllerKeyIsChanged(t *testing.T) {
	ctx := context.Background()
	instance := setupTestCnsNodeVMBatchAttachment()

	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	attachedFCDs := map[string]FCDBackingDetails{
		"with-used-by-annotation-2": {ControllerKey: 1000,
			UnitNumber: 2, SharingMode: "None", DiskMode: "persistent"},
	}
	volumeIdsInSpec := map[string]FCDBackingDetails{
		"with-used-by-annotation-2": {ControllerKey: 1001,
			UnitNumber: 2, SharingMode: "None", DiskMode: "persistent"},
	}

	detach := getVolumesToDetachFromInstance(ctx, &instance, k8sFake.NewClientset(),
		attachedFCDs, volumeIdsInSpec, nil)
	pvcsToDetach, unresolved := detach.volumesToDetach, detach.pvcsNotDetached
	assert.Empty(t, unresolved)
	assert.Empty(t, detach.unknownVolumes)
	assert.Equal(t,
		backingChangePVCs(map[string]string{"with-used-by-annotation": "with-used-by-annotation-2"}),
		pvcsToDetach)
}

func TestGetVolumesToDetachFromInstanceWhenUnitNumberIsChanged(t *testing.T) {
	ctx := context.Background()
	instance := setupTestCnsNodeVMBatchAttachment()

	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	attachedFCDs := map[string]FCDBackingDetails{
		"with-used-by-annotation-2": {ControllerKey: 1000,
			UnitNumber: 2, SharingMode: "None", DiskMode: "persistent"},
	}
	volumeIdsInSpec := map[string]FCDBackingDetails{
		"with-used-by-annotation-2": {ControllerKey: 1000,
			UnitNumber: 4, SharingMode: "None", DiskMode: "persistent"},
	}

	detach := getVolumesToDetachFromInstance(ctx, &instance, k8sFake.NewClientset(),
		attachedFCDs, volumeIdsInSpec, nil)
	pvcsToDetach, unresolved := detach.volumesToDetach, detach.pvcsNotDetached
	assert.Empty(t, unresolved)
	assert.Empty(t, detach.unknownVolumes)
	assert.Equal(t,
		backingChangePVCs(map[string]string{"with-used-by-annotation": "with-used-by-annotation-2"}),
		pvcsToDetach)
}

func TestGetVolumesToDetachFromInstanceWhenSharingIsChanged(t *testing.T) {
	ctx := context.Background()
	instance := setupTestCnsNodeVMBatchAttachment()

	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	attachedFCDs := map[string]FCDBackingDetails{
		"with-used-by-annotation-2": {ControllerKey: 1000,
			UnitNumber: 2, SharingMode: "None", DiskMode: "persistent"},
	}
	volumeIdsInSpec := map[string]FCDBackingDetails{
		"with-used-by-annotation-2": {ControllerKey: 1000,
			UnitNumber: 2, SharingMode: "SharingMultiWriter",
			DiskMode: "persistent"},
	}

	detach := getVolumesToDetachFromInstance(ctx, &instance, k8sFake.NewClientset(),
		attachedFCDs, volumeIdsInSpec, nil)
	pvcsToDetach, unresolved := detach.volumesToDetach, detach.pvcsNotDetached
	assert.Empty(t, unresolved)
	assert.Empty(t, detach.unknownVolumes)
	assert.Equal(t,
		backingChangePVCs(map[string]string{"with-used-by-annotation": "with-used-by-annotation-2"}),
		pvcsToDetach)
}

func TestGetVolumesToDetachFromInstanceWhenDiskModeIsChanged(t *testing.T) {
	ctx := context.Background()
	instance := setupTestCnsNodeVMBatchAttachment()

	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	attachedFCDs := map[string]FCDBackingDetails{
		"with-used-by-annotation-2": {ControllerKey: 1000,
			UnitNumber: 2, SharingMode: "None", DiskMode: "persistent"},
	}
	volumeIdsInSpec := map[string]FCDBackingDetails{
		"with-used-by-annotation-2": {ControllerKey: 1000,
			UnitNumber: 2, SharingMode: "None",
			DiskMode: "independent_persistent"},
	}

	detach := getVolumesToDetachFromInstance(ctx, &instance, k8sFake.NewClientset(),
		attachedFCDs, volumeIdsInSpec, nil)
	pvcsToDetach, unresolved := detach.volumesToDetach, detach.pvcsNotDetached
	assert.Empty(t, unresolved)
	assert.Empty(t, detach.unknownVolumes)
	assert.Equal(t,
		backingChangePVCs(map[string]string{"with-used-by-annotation": "with-used-by-annotation-2"}),
		pvcsToDetach)
}

func TestGetVolumesToDetachFromInstanceWhenUsedByAndPvcFinalizerIsMissing(t *testing.T) {
	ctx := context.Background()
	instance := setupTestCnsNodeVMBatchAttachment()
	// FakeK8SOrchestrator puts the PVCs of these volumes in no-finalizer-namespace.
	instance.Namespace = "no-finalizer-namespace"

	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	attachedFCDs := map[string]FCDBackingDetails{
		"no-finalizer-no-usedby-1": {ControllerKey: 1000,
			UnitNumber: 2, SharingMode: "None", DiskMode: "persistent"},
	}
	volumeIdsInSpec := map[string]FCDBackingDetails{
		"no-finalizer-no-usedby-1": {ControllerKey: 1000,
			UnitNumber: 3, SharingMode: "None",
			DiskMode: "independent_persistent"},
	}

	detach := getVolumesToDetachFromInstance(ctx, &instance, k8sFake.NewClientset(),
		attachedFCDs, volumeIdsInSpec, nil)
	pvcsToDetach, unresolved := detach.volumesToDetach, detach.pvcsNotDetached
	assert.Empty(t, unresolved)
	assert.Empty(t, detach.unknownVolumes)
	assert.Equal(t,
		backingChangePVCs(map[string]string{"no-finalizer-no-usedby-1": "no-finalizer-no-usedby-1"}),
		pvcsToDetach)
}

func TestGetVolumesToDetachFromInstanceWhenOnlyPvcFinalizerIsMissing(t *testing.T) {
	ctx := context.Background()
	instance := setupTestCnsNodeVMBatchAttachment()
	// FakeK8SOrchestrator puts the PVCs of these volumes in no-finalizer-namespace.
	instance.Namespace = "no-finalizer-namespace"

	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	attachedFCDs := map[string]FCDBackingDetails{
		"no-finalizer": {ControllerKey: 1000,
			UnitNumber: 2, SharingMode: "None", DiskMode: "persistent"},
	}
	volumeIdsInSpec := map[string]FCDBackingDetails{
		"no-finalizer": {ControllerKey: 1000,
			UnitNumber: 3, SharingMode: "None",
			DiskMode: "independent_persistent"},
	}

	detach := getVolumesToDetachFromInstance(ctx, &instance, k8sFake.NewClientset(),
		attachedFCDs, volumeIdsInSpec, nil)
	pvcsToDetach, unresolved := detach.volumesToDetach, detach.pvcsNotDetached
	assert.Empty(t, unresolved)
	assert.Empty(t, detach.unknownVolumes)
	assert.Equal(t,
		backingChangePVCs(map[string]string{"no-finalizer-1": "no-finalizer"}),
		pvcsToDetach)
}

func TestGetVolumesToDetachFromInstanceWhenOnlyUsedByIsMissingFinalizerIsPresent(t *testing.T) {
	ctx := context.Background()
	instance := setupTestCnsNodeVMBatchAttachment()

	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	attachedFCDs := map[string]FCDBackingDetails{
		"12345": {ControllerKey: 1000,
			UnitNumber: 2, SharingMode: "None", DiskMode: "persistent"},
	}
	volumeIdsInSpec := map[string]FCDBackingDetails{
		"12345": {ControllerKey: 1000,
			UnitNumber: 3, SharingMode: "None",
			DiskMode: "independent_persistent"},
	}

	detach := getVolumesToDetachFromInstance(ctx, &instance, k8sFake.NewClientset(),
		attachedFCDs, volumeIdsInSpec, nil)
	pvcsToDetach, unresolved := detach.volumesToDetach, detach.pvcsNotDetached
	assert.Empty(t, unresolved)
	assert.Empty(t, detach.unknownVolumes)
	assert.Equal(t, detachPVCs(map[string]string{}), pvcsToDetach)
}

func TestGetVolumesToAttach(t *testing.T) {
	ctx := context.Background()

	var controllerKey int32 = 100
	var unitNumber int32 = 1

	makeVolSpec := func(pvcName string, sharing v1alpha1.SharingMode, disk v1alpha1.DiskMode) v1alpha1.VolumeSpec {
		return v1alpha1.VolumeSpec{
			Name: pvcName + "-vol",
			PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimSpec{
				ClaimName:     pvcName,
				ControllerKey: &controllerKey,
				UnitNumber:    &unitNumber,
				SharingMode:   sharing,
				DiskMode:      disk,
			},
		}
	}

	validBacking := FCDBackingDetails{
		ControllerKey: controllerKey,
		UnitNumber:    unitNumber,
		SharingMode:   string(v1alpha1.SharingNone),
		DiskMode:      string(v1alpha1.Persistent),
	}

	tests := []struct {
		name                    string
		instance                *v1alpha1.CnsNodeVMBatchAttachment
		attachedFCDs            map[string]FCDBackingDetails
		pvcNameToVolumeIDInSpec map[string]string
		want                    map[string]string
	}{
		{
			name: "missing volumeID mapping → skipped, others still attached",
			instance: &v1alpha1.CnsNodeVMBatchAttachment{
				Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
					Volumes: []v1alpha1.VolumeSpec{
						makeVolSpec("pvc1", v1alpha1.SharingNone, v1alpha1.Persistent),
						makeVolSpec("pvc2", v1alpha1.SharingNone, v1alpha1.Persistent),
					},
				},
			},
			pvcNameToVolumeIDInSpec: map[string]string{"pvc2": "vol-2"},
			attachedFCDs:            map[string]FCDBackingDetails{},
			want:                    map[string]string{"pvc2": "vol-2"},
		},
		{
			name: "PVC in spec but not attached → attach",
			instance: &v1alpha1.CnsNodeVMBatchAttachment{
				Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
					Volumes: []v1alpha1.VolumeSpec{
						makeVolSpec("pvc1", v1alpha1.SharingNone, v1alpha1.Persistent),
					},
				},
				Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
					VolumeStatus: []v1alpha1.VolumeStatus{
						{PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{ClaimName: "pvc1"}},
					},
				},
			},
			pvcNameToVolumeIDInSpec: map[string]string{"pvc1": "vol-1"},
			attachedFCDs:            map[string]FCDBackingDetails{},
			want:                    map[string]string{"pvc1": "vol-1"},
		},
		{
			name: "backing mismatch → reattach",
			instance: &v1alpha1.CnsNodeVMBatchAttachment{
				Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
					Volumes: []v1alpha1.VolumeSpec{
						makeVolSpec("pvc1", v1alpha1.SharingNone, v1alpha1.Persistent),
					},
				},
				Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
					VolumeStatus: []v1alpha1.VolumeStatus{
						{PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{ClaimName: "pvc1"}},
					},
				},
			},
			pvcNameToVolumeIDInSpec: map[string]string{"pvc1": "vol-1"},
			attachedFCDs: map[string]FCDBackingDetails{
				"vol-1": {
					ControllerKey: 999, // mismatch to force reattach
					UnitNumber:    unitNumber,
					SharingMode:   string(v1alpha1.SharingNone),
					DiskMode:      string(v1alpha1.Persistent),
				},
			},
			want: map[string]string{"pvc1": "vol-1"},
		},
		{
			name: "attached and status missing → attach",
			instance: &v1alpha1.CnsNodeVMBatchAttachment{
				Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
					Volumes: []v1alpha1.VolumeSpec{
						makeVolSpec("pvc1", v1alpha1.SharingNone, v1alpha1.Persistent),
					},
				},
				Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
					VolumeStatus: []v1alpha1.VolumeStatus{},
				},
			},
			pvcNameToVolumeIDInSpec: map[string]string{"pvc1": "vol-1"},
			attachedFCDs:            map[string]FCDBackingDetails{"vol-1": validBacking},
			want:                    map[string]string{"pvc1": "vol-1"},
		},
		{
			name: "attached but status has error → attach",
			instance: &v1alpha1.CnsNodeVMBatchAttachment{
				Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
					Volumes: []v1alpha1.VolumeSpec{
						makeVolSpec("pvc1", v1alpha1.SharingNone, v1alpha1.Persistent),
					},
				},
				Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
					VolumeStatus: []v1alpha1.VolumeStatus{
						{
							PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
								ClaimName: "pvc1",
								Conditions: []metav1.Condition{
									{
										Type:               v1alpha1.ConditionAttached,
										Status:             metav1.ConditionFalse,
										Reason:             v1alpha1.ReasonAttachFailed,
										Message:            "some-error",
										LastTransitionTime: metav1.Now(),
									},
								},
							},
						},
					},
				},
			},
			pvcNameToVolumeIDInSpec: map[string]string{"pvc1": "vol-1"},
			attachedFCDs:            map[string]FCDBackingDetails{"vol-1": validBacking},
			want:                    map[string]string{"pvc1": "vol-1"},
		},
		{
			name: "attached and status OK → no attach",
			instance: &v1alpha1.CnsNodeVMBatchAttachment{
				Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
					Volumes: []v1alpha1.VolumeSpec{
						makeVolSpec("pvc1", v1alpha1.SharingNone, v1alpha1.Persistent),
					},
				},
				Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
					VolumeStatus: []v1alpha1.VolumeStatus{
						{
							PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
								ClaimName: "pvc1",
								Conditions: []metav1.Condition{
									{
										Type:   v1alpha1.ConditionAttached,
										Status: metav1.ConditionTrue,
									},
								},
							},
						},
					},
				},
			},
			pvcNameToVolumeIDInSpec: map[string]string{"pvc1": "vol-1"},
			attachedFCDs:            map[string]FCDBackingDetails{"vol-1": validBacking},
			want:                    map[string]string{},
		},
		{
			name: "attached but status has error with multiple conditions → attach",
			instance: &v1alpha1.CnsNodeVMBatchAttachment{
				Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
					Volumes: []v1alpha1.VolumeSpec{
						makeVolSpec("pvc1", v1alpha1.SharingNone, v1alpha1.Persistent),
					},
				},
				Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
					VolumeStatus: []v1alpha1.VolumeStatus{
						{
							PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
								ClaimName: "pvc1",
								Conditions: []metav1.Condition{
									{
										Type:               v1alpha1.ConditionAttached,
										Status:             metav1.ConditionFalse,
										Reason:             v1alpha1.ReasonAttachFailed,
										Message:            "some-error-attach",
										LastTransitionTime: metav1.Now(),
									},
									{
										Type:               v1alpha1.ConditionDetached,
										Status:             metav1.ConditionFalse,
										Reason:             v1alpha1.ReasonAttachFailed,
										Message:            "some-error-detach",
										LastTransitionTime: metav1.Now(),
									},
								},
							},
						},
					},
				},
			},
			pvcNameToVolumeIDInSpec: map[string]string{"pvc1": "vol-1"},
			attachedFCDs:            map[string]FCDBackingDetails{"vol-1": validBacking},
			want:                    map[string]string{"pvc1": "vol-1"},
		},
		{
			name: "attached but status has error for detach and not attach → no attach",
			instance: &v1alpha1.CnsNodeVMBatchAttachment{
				Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
					Volumes: []v1alpha1.VolumeSpec{
						makeVolSpec("pvc1", v1alpha1.SharingNone, v1alpha1.Persistent),
					},
				},
				Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
					VolumeStatus: []v1alpha1.VolumeStatus{
						{
							PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
								ClaimName: "pvc1",
								Conditions: []metav1.Condition{
									{
										Type:               v1alpha1.ConditionDetached,
										Status:             metav1.ConditionFalse,
										Reason:             v1alpha1.ReasonAttachFailed,
										Message:            "some-error-detach",
										LastTransitionTime: metav1.Now(),
									},
									{
										Type:               v1alpha1.ConditionAttached,
										Status:             metav1.ConditionTrue,
										Reason:             v1alpha1.ConditionReady,
										Message:            "",
										LastTransitionTime: metav1.Now(),
									},
								},
							},
						},
					},
				},
			},
			pvcNameToVolumeIDInSpec: map[string]string{"pvc1": "vol-1"},
			attachedFCDs:            map[string]FCDBackingDetails{"vol-1": validBacking},
			want:                    map[string]string{},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Build volumeIdsInSpec from the spec, as getVolumeMetadataMaps does.
			volumeIdsInSpec := make(map[string]FCDBackingDetails)
			for _, v := range tc.instance.Spec.Volumes {
				if id, ok := tc.pvcNameToVolumeIDInSpec[v.PersistentVolumeClaim.ClaimName]; ok {
					volumeIdsInSpec[id] = FCDBackingDetails{
						ControllerKey: *v.PersistentVolumeClaim.ControllerKey,
						UnitNumber:    *v.PersistentVolumeClaim.UnitNumber,
						SharingMode:   string(v.PersistentVolumeClaim.SharingMode),
						DiskMode:      string(v.PersistentVolumeClaim.DiskMode)}
				}
			}
			got := getVolumesToAttach(ctx,
				tc.instance,
				tc.attachedFCDs,
				volumeIdsInSpec,
				tc.pvcNameToVolumeIDInSpec,
			)

			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("volumesToAttach mismatch: got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestIsPvcEncrypted(t *testing.T) {
	const (
		encryptedSC  = "encrypted-sc"
		plainSC      = "plain-sc"
		encryptedVAC = "encrypted-vac"
		plainVAC     = "plain-vac"
	)
	ctx := context.Background()

	newSC := func(name, profileID string) *storagev1.StorageClass {
		return &storagev1.StorageClass{
			ObjectMeta:  metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid")},
			Provisioner: csitypes.Name,
			Parameters:  map[string]string{"storagePolicyID": profileID},
		}
	}
	newVAC := func(name, profileID string) *storagev1.VolumeAttributesClass {
		return &storagev1.VolumeAttributesClass{
			ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid")},
			DriverName: csitypes.Name,
			Parameters: map[string]string{"storagePolicyID": profileID},
		}
	}
	encSC, encVAC := newSC(encryptedSC, "encrypted-sc-profile"), newVAC(encryptedVAC, "encrypted-vac-profile")

	newPVC := func(annotated bool, scName string, vac, currentVAC *string) *v1.PersistentVolumeClaim {
		pvc := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc", Namespace: "ns"},
			Spec: v1.PersistentVolumeClaimSpec{
				StorageClassName:          &scName,
				VolumeAttributesClassName: vac,
			},
			Status: v1.PersistentVolumeClaimStatus{CurrentVolumeAttributesClassName: currentVAC},
		}
		if annotated {
			pvc.Annotations = map[string]string{PVCEncryptionClassAnnotationName: "enc-class"}
		}
		return pvc
	}

	tests := []struct {
		name string
		pvc  *v1.PersistentVolumeClaim
		// vacMutability is the state of the VMPVCStoragePolicyMutability capability.
		vacMutability bool
		getErr        error
		want          bool
		wantErr       bool
	}{
		{
			name: "no annotation on an encryption StorageClass",
			pvc:  newPVC(false, encryptedSC, nil, nil),
			want: false,
		},
		{
			name: "annotation on an encryption StorageClass",
			pvc:  newPVC(true, encryptedSC, nil, nil),
			want: true,
		},
		{
			name: "annotation on a StorageClass that does not encrypt",
			pvc:  newPVC(true, plainSC, nil, nil),
			want: false,
		},
		{
			name: "annotation on a StorageClass that does not exist",
			pvc:  newPVC(true, "missing-sc", nil, nil),
			want: false,
		},
		{
			name:          "annotation, current VolumeAttributesClass encrypts",
			pvc:           newPVC(true, plainSC, new(encryptedVAC), new(encryptedVAC)),
			vacMutability: true,
			want:          true,
		},
		{
			name:          "annotation, current VolumeAttributesClass does not encrypt",
			pvc:           newPVC(true, encryptedSC, new(plainVAC), new(plainVAC)),
			vacMutability: true,
			want:          false,
		},
		{
			name:          "annotation, requested encryption VolumeAttributesClass has not taken effect",
			pvc:           newPVC(true, plainSC, new(encryptedVAC), nil),
			vacMutability: true,
			want:          false,
		},
		{
			name:          "annotation, current VolumeAttributesClass does not exist",
			pvc:           newPVC(true, encryptedSC, new("missing-vac"), new("missing-vac")),
			vacMutability: true,
			want:          false,
		},
		{
			name: "annotation, VolumeAttributesClass ignored when the capability is disabled",
			pvc:  newPVC(true, plainSC, new(encryptedVAC), new(encryptedVAC)),
			want: false,
		},
		{
			name:    "annotation, policy lookup fails",
			pvc:     newPVC(true, encryptedSC, nil, nil),
			getErr:  errors.New("apiserver unavailable"),
			wantErr: true,
		},
		{
			name:   "no annotation, policy is not looked up",
			pvc:    newPVC(false, encryptedSC, nil, nil),
			getErr: errors.New("apiserver unavailable"),
			want:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			orchestrator, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
			require.NoError(t, err)
			if tt.vacMutability {
				require.NoError(t, orchestrator.EnableFSS(ctx, common.VMPVCStoragePolicyMutability))
			}
			prevOrchestrator := commonco.ContainerOrchestratorUtility
			commonco.ContainerOrchestratorUtility = orchestrator
			t.Cleanup(func() { commonco.ContainerOrchestratorUtility = prevOrchestrator })

			k8sClient := fake.NewClientBuilder().
				WithScheme(scheme.Scheme).
				WithObjects(encSC, newSC(plainSC, "plain-sc-profile"), encVAC, newVAC(plainVAC, "plain-vac-profile")).
				WithInterceptorFuncs(interceptor.Funcs{
					Get: func(ctx context.Context, c crclient.WithWatch, key crclient.ObjectKey,
						obj crclient.Object, opts ...crclient.GetOption) error {
						if tt.getErr != nil {
							return tt.getErr
						}
						return c.Get(ctx, key, obj, opts...)
					},
				}).
				Build()
			// Mark the encryption classes through a client without the injected error.
			cryptoClient := crypto.NewClient(ctx, k8sClient)
			getErr := tt.getErr
			tt.getErr = nil
			require.NoError(t, cryptoClient.MarkEncryptedStorageClass(ctx, encSC, true))
			require.NoError(t, cryptoClient.MarkEncryptedVAC(ctx, encVAC, true))
			tt.getErr = getErr

			got, err := isPvcEncrypted(ctx, cryptoClient, tt.pvc)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// TestConstructBatchAttachRequestEncryption verifies that VolumeEncrypted follows the storage
// policy backing the volume and not the encryption-class annotation alone, and that a PVC whose
// encryption state cannot be determined is left out of the request.
func TestConstructBatchAttachRequestEncryption(t *testing.T) {
	const ns = "test-ns"
	ctx := context.Background()

	encSC := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "encrypted-sc", UID: "encrypted-sc-uid"},
		Provisioner: csitypes.Name,
		Parameters:  map[string]string{"storagePolicyID": "encrypted-sc-profile"},
	}
	newPVC := func(name, scName string) *v1.PersistentVolumeClaim {
		return &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   ns,
				Annotations: map[string]string{PVCEncryptionClassAnnotationName: "enc-class"},
			},
			Spec: v1.PersistentVolumeClaimSpec{StorageClassName: &scName},
		}
	}
	newInstance := func(pvcNames ...string) *v1alpha1.CnsNodeVMBatchAttachment {
		instance := &v1alpha1.CnsNodeVMBatchAttachment{
			ObjectMeta: metav1.ObjectMeta{Name: "test-instance", Namespace: ns},
		}
		for _, pvcName := range pvcNames {
			instance.Spec.Volumes = append(instance.Spec.Volumes, v1alpha1.VolumeSpec{
				Name:                  "vol-" + pvcName,
				PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimSpec{ClaimName: pvcName},
			})
		}
		return instance
	}

	orchestrator := &unittestcommon.FakeK8SOrchestrator{}
	orchestrator.SetPVCs([]*v1.PersistentVolumeClaim{
		newPVC("annotated-encrypted", "encrypted-sc"),
		newPVC("annotated-plain", "plain-sc"),
	})
	commonco.ContainerOrchestratorUtility = orchestrator

	t.Run("VolumeEncrypted follows the storage policy", func(t *testing.T) {
		cryptoClient := crypto.NewClient(ctx,
			fake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(encSC).Build())
		require.NoError(t, cryptoClient.MarkEncryptedStorageClass(ctx, encSC, true))

		batch := constructBatchAttachRequest(ctx, cryptoClient,
			map[string]string{"annotated-encrypted": "vol-id-1", "annotated-plain": "vol-id-2"},
			newInstance("annotated-encrypted", "annotated-plain"))

		assert.Empty(t, batch.unresolvedPVCs)
		got := map[string]bool{}
		for _, req := range batch.batchAttachRequest {
			require.NotNil(t, req.VolumeEncrypted)
			got[req.VolumeID] = *req.VolumeEncrypted
		}
		assert.Equal(t, map[string]bool{"vol-id-1": true, "vol-id-2": false}, got)
	})

	t.Run("PVC is left out when its policy lookup fails", func(t *testing.T) {
		lookupErr := errors.New("apiserver unavailable")
		cryptoClient := crypto.NewClient(ctx, fake.NewClientBuilder().WithScheme(scheme.Scheme).
			WithInterceptorFuncs(interceptor.Funcs{
				Get: func(ctx context.Context, c crclient.WithWatch, key crclient.ObjectKey,
					obj crclient.Object, opts ...crclient.GetOption) error {
					return lookupErr
				},
			}).Build())

		batch := constructBatchAttachRequest(ctx, cryptoClient,
			map[string]string{"annotated-plain": "vol-id-2"}, newInstance("annotated-plain"))

		require.Contains(t, batch.unresolvedPVCs, "annotated-plain")
		assert.ErrorIs(t, batch.unresolvedPVCs["annotated-plain"], lookupErr)
		assert.Empty(t, batch.batchAttachRequest)
		assert.Empty(t, batch.pvcsInSpec)
		assert.Empty(t, batch.volumeIdsInSpec)
	})
}

func TestGetPvcsFromSpecAndStatus(t *testing.T) {
	tests := []struct {
		name     string
		instance *v1alpha1.CnsNodeVMBatchAttachment
		want     map[string]string
	}{
		{
			name: "PVCs only in spec",
			instance: &v1alpha1.CnsNodeVMBatchAttachment{
				Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
					Volumes: []v1alpha1.VolumeSpec{
						{
							Name: "vol-1",
							PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimSpec{
								ClaimName: "pvc-a",
							},
						},
						{
							Name: "vol-2",
							PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimSpec{
								ClaimName: "pvc-b",
							},
						},
					},
				},
			},
			want: map[string]string{
				"pvc-a": "vol-1",
				"pvc-b": "vol-2",
			},
		},
		{
			name: "PVCs only in status",
			instance: &v1alpha1.CnsNodeVMBatchAttachment{
				Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
					VolumeStatus: []v1alpha1.VolumeStatus{
						{
							Name: "vol-1",
							PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
								ClaimName: "pvc-x",
							},
						},
						{
							Name: "vol-2",
							PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
								ClaimName: "pvc-y",
							},
						},
					},
				},
			},
			want: map[string]string{
				"pvc-x": "vol-1",
				"pvc-y": "vol-2",
			},
		},
		{
			name: "PVCs in both spec and status",
			instance: &v1alpha1.CnsNodeVMBatchAttachment{
				Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
					Volumes: []v1alpha1.VolumeSpec{
						{
							Name: "vol-1",
							PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimSpec{
								ClaimName: "pvc-a",
							},
						},
					},
				},
				Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
					VolumeStatus: []v1alpha1.VolumeStatus{
						{
							Name: "vol-2",
							PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
								ClaimName: "pvc-b",
							},
						},
					},
				},
			},
			want: map[string]string{
				"pvc-a": "vol-1",
				"pvc-b": "vol-2",
			},
		},
		{
			name: "Duplicate PVCs across spec and status",
			instance: &v1alpha1.CnsNodeVMBatchAttachment{
				Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
					Volumes: []v1alpha1.VolumeSpec{
						{
							Name: "vol-1",
							PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimSpec{
								ClaimName: "pvc-dup",
							},
						},
					},
				},
				Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
					VolumeStatus: []v1alpha1.VolumeStatus{
						{
							Name: "vol-1",
							PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
								ClaimName: "pvc-dup",
							},
						},
					},
				},
			},
			want: map[string]string{
				"pvc-dup": "vol-1",
			},
		},
		{
			name:     "Empty spec and status",
			instance: &v1alpha1.CnsNodeVMBatchAttachment{},
			want:     map[string]string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := getPvcsFromSpecAndStatus(context.Background(), tt.instance)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("getPvcsFromSpecAndStatus() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestGetAllPvcsAttachedToVMSuccess(t *testing.T) {
	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	attachedFCD := map[string]FCDBackingDetails{
		"vol-1": {},
		"vol-2": {},
	}

	got := getAllPvcsAttachedToVM(context.Background(), attachedFCD, "mock-namespace")
	want := detachPVCs(map[string]string{
		"mock-pvc-1": "vol-1",
		"mock-pvc":   "vol-2",
	})

	assert.Equal(t, want, got)
}

func TestGetAllPvcsAttachedToVM_EmptyInput(t *testing.T) {

	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	attachedFCD := map[string]FCDBackingDetails{}

	got := getAllPvcsAttachedToVM(context.Background(), attachedFCD, "mock-namespace")
	want := map[string]volumeToDetach{}

	assert.Equal(t, want, got)
}

func TestGetAllPvcsAttachedToVM_PVCNotFound(t *testing.T) {

	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	attachedFCD := map[string]FCDBackingDetails{
		"invalid": {},
	}
	got := getAllPvcsAttachedToVM(context.Background(), attachedFCD, "mock-namespace")
	want := map[string]volumeToDetach{}

	assert.Equal(t, want, got)
}
func TestRemovePvcFinalizer_WhenCnsNodeVmAttachmentExists(t *testing.T) {
	ctx := context.Background()

	namespace := "test-ns"
	pvcName := "mypvc"
	vmInstanceUUID := "vm-111"

	// Prepare PVC with finalizer
	pvc := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:       pvcName,
			Namespace:  namespace,
			UID:        types.UID("pvc-uid-123"),
			Finalizers: []string{cnsoperatortypes.CNSPvcFinalizer},
		},
	}

	// Prepare a fake CnsNodeVmAttachment with label referencing PVC UID
	cnsAttachment := &cnsopv1.CnsNodeVmAttachment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "attachment-1",
			Namespace: namespace,
			Labels: map[string]string{
				common.PvcUIDLabelKey: string(pvc.UID), // <-- required for matching
			},
		},
	}

	// Setup schemes
	scheme := runtime.NewScheme()
	_ = v1.AddToScheme(scheme)
	_ = cnsopapis.AddToScheme(scheme)

	// Fake clients
	cnsOperatorClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cnsAttachment).Build()
	clientset := k8sFake.NewClientset(pvc)

	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	// Call removePvcFinalizer
	err := removePvcFinalizer(ctx, clientset, cnsOperatorClient, pvcName, namespace, vmInstanceUUID)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	// Verify PVC still has the finalizer
	fetchedPVC, _ := clientset.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pvcName, metav1.GetOptions{})
	if !controllerutil.ContainsFinalizer(fetchedPVC, cnsoperatortypes.CNSPvcFinalizer) {
		t.Errorf("expected finalizer to remain because CnsNodeVmAttachment exists")
	}
}

func MockGetVMFromVcenter(ctx context.Context, nodeUUID string,
	configInfo *config.ConfigurationInfo) (*cnsvsphere.VirtualMachine, error) {
	var vm *cnsvsphere.VirtualMachine
	if nodeUUID == "test-2" {
		return vm, fmt.Errorf("some error occurred while getting VM")
	}
	if nodeUUID == "test-3" {
		return vm, cnsvsphere.ErrVMNotFound
	}
	return &cnsvsphere.VirtualMachine{}, nil
}

func TestUpdateInstanceVolume_AddsNewVolumeStatus_WhenNotFound(t *testing.T) {
	instance := &v1alpha1.CnsNodeVMBatchAttachment{}

	updateInstanceVolumeStatus(
		context.TODO(),
		instance,
		"vol1", "pvc1",
		"vol-id-123", "uuid-456",
		nil,
		v1alpha1.ConditionAttached, "Success",
	)

	assert.Len(t, instance.Status.VolumeStatus, 1)
	vs := instance.Status.VolumeStatus[0]
	assert.Equal(t, "vol1", vs.Name)
	assert.Equal(t, "pvc1", vs.PersistentVolumeClaim.ClaimName)
	assert.Equal(t, "vol-id-123", vs.PersistentVolumeClaim.CnsVolumeID)
	assert.Equal(t, "uuid-456", vs.PersistentVolumeClaim.DiskUUID)
	assert.Equal(t, "", vs.PersistentVolumeClaim.Conditions[0].Message)
	assert.Equal(t, "True", vs.PersistentVolumeClaim.Conditions[0].Reason)
	assert.Equal(t, metav1.ConditionTrue, vs.PersistentVolumeClaim.Conditions[0].Status)
	assert.Equal(t, v1alpha1.ConditionAttached, vs.PersistentVolumeClaim.Conditions[0].Type)
}

func TestUpdateInstanceVolume_UpdatesExistingVolumeStatus(t *testing.T) {
	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				{
					Name: "vol1",
					PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
						ClaimName: "pvc1",
					},
				},
			},
		},
	}

	updateInstanceVolumeStatus(
		context.TODO(),
		instance,
		"vol1", "pvc1",
		"new-vol-id", "new-uuid",
		nil,
		v1alpha1.ConditionAttached, "Success",
	)

	assert.Len(t, instance.Status.VolumeStatus, 1)
	vs := instance.Status.VolumeStatus[0]
	assert.Equal(t, "new-vol-id", vs.PersistentVolumeClaim.CnsVolumeID)
	assert.Equal(t, "new-uuid", vs.PersistentVolumeClaim.DiskUUID)
	assert.Equal(t, "", vs.PersistentVolumeClaim.Conditions[0].Message)
	assert.Equal(t, "True", vs.PersistentVolumeClaim.Conditions[0].Reason)
	assert.Equal(t, metav1.ConditionTrue, vs.PersistentVolumeClaim.Conditions[0].Status)
	assert.Equal(t, v1alpha1.ConditionAttached, vs.PersistentVolumeClaim.Conditions[0].Type)
}

func TestUpdateInstanceVolume_MarksErrorCondition_WhenErrorProvided(t *testing.T) {
	instance := &v1alpha1.CnsNodeVMBatchAttachment{}

	err := errors.New("failed to attach")
	updateInstanceVolumeStatus(
		context.TODO(),
		instance,
		"vol2", "pvc2",
		"", "",
		err,
		v1alpha1.ConditionAttached, v1alpha1.ReasonAttachFailed,
	)

	assert.Len(t, instance.Status.VolumeStatus, 1)
	vs := instance.Status.VolumeStatus[0]
	assert.Equal(t, "pvc2", vs.PersistentVolumeClaim.ClaimName)
	assert.Equal(t, "failed to attach", vs.PersistentVolumeClaim.Conditions[0].Message)
	assert.Equal(t, v1alpha1.ReasonAttachFailed, vs.PersistentVolumeClaim.Conditions[0].Reason)
	assert.Equal(t, metav1.ConditionFalse, vs.PersistentVolumeClaim.Conditions[0].Status)
	assert.Equal(t, v1alpha1.ConditionAttached, vs.PersistentVolumeClaim.Conditions[0].Type)

}

func TestUpdateInstanceVolume_WhenVolumeNameIsEmpty(t *testing.T) {
	instance := &v1alpha1.CnsNodeVMBatchAttachment{}

	updateInstanceVolumeStatus(
		context.TODO(),
		instance,
		"", "pvc-xyz",
		"vol-id-123", "uuid-456",
		nil,
		v1alpha1.ConditionAttached, "Success",
	)

	assert.Len(t, instance.Status.VolumeStatus, 0)
}

func TestUpdateInstanceVolumeStatusByPvc_SetsSuccessCondition_WhenNoError(t *testing.T) {
	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				{
					PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
						ClaimName: "mypvc",
					},
				},
			},
		},
	}

	updateInstanceVolumeStatusByPvc(
		context.TODO(),
		instance,
		"vol1",
		"mypvc",
		"vol-id-123",
		"disk-uuid-123",
		nil,
		v1alpha1.ConditionAttached,
		"",
	)

	assert.Len(t, instance.Status.VolumeStatus, 1)
	vs := instance.Status.VolumeStatus[0]

	assert.Equal(t, "mypvc", vs.PersistentVolumeClaim.ClaimName)
	assert.Equal(t, "vol-id-123", vs.PersistentVolumeClaim.CnsVolumeID)
	assert.Equal(t, "disk-uuid-123", vs.PersistentVolumeClaim.DiskUUID)

	// Condition
	assert.Len(t, vs.PersistentVolumeClaim.Conditions, 1)
	cond := vs.PersistentVolumeClaim.Conditions[0]
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, v1alpha1.ConditionAttached, cond.Type)
	assert.Equal(t, "True", cond.Reason)
}

func TestUpdateInstanceVolumeStatusByPvc_MarksErrorCondition_WhenErrorProvided(t *testing.T) {
	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				{
					PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
						ClaimName: "pvc2",
					},
				},
			},
		},
	}

	err := errors.New("failed to attach")

	updateInstanceVolumeStatusByPvc(
		context.TODO(),
		instance,
		"vol2",
		"pvc2",
		"",
		"",
		err,
		v1alpha1.ConditionAttached,
		v1alpha1.ReasonAttachFailed,
	)

	assert.Len(t, instance.Status.VolumeStatus, 1)
	vs := instance.Status.VolumeStatus[0]

	assert.Equal(t, "pvc2", vs.PersistentVolumeClaim.ClaimName)

	assert.Len(t, vs.PersistentVolumeClaim.Conditions, 1)
	cond := vs.PersistentVolumeClaim.Conditions[0]
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, v1alpha1.ConditionAttached, cond.Type)
	assert.Equal(t, v1alpha1.ReasonAttachFailed, cond.Reason)
	assert.Equal(t, "failed to attach", cond.Message)
}

func TestUpdateInstanceVolumeStatusByPvc_InitializesConditions_WhenNil(t *testing.T) {
	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				{
					PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
						ClaimName:  "mypvc",
						Conditions: nil, // explicitly nil
					},
				},
			},
		},
	}

	updateInstanceVolumeStatusByPvc(
		context.TODO(),
		instance,
		"vol",
		"mypvc",
		"",
		"",
		nil,
		v1alpha1.ConditionAttached,
		"",
	)

	vs := instance.Status.VolumeStatus[0]
	assert.NotNil(t, vs.PersistentVolumeClaim.Conditions)
	assert.NotEmpty(t, vs.PersistentVolumeClaim.Conditions)
}

func TestUpdateInstanceVolumeStatusByPvc_DoesNothing_WhenPVCNotFound(t *testing.T) {
	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				{
					PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
						ClaimName: "other",
					},
				},
			},
		},
	}

	// capture original snapshot
	original := instance.Status.VolumeStatus[0]

	updateInstanceVolumeStatusByPvc(
		context.TODO(),
		instance,
		"vol",
		"nonexistent-pvc",
		"new-id",
		"new-disk",
		nil,
		v1alpha1.ConditionAttached,
		"",
	)

	// Expect unchanged
	assert.Equal(t, original, instance.Status.VolumeStatus[0])
}

func TestConstructBatchAttachRequest(t *testing.T) {
	ctx := context.Background()

	volumeEncryptedFalse := false
	tests := []struct {
		name               string
		volumesToAttach    map[string]string
		instance           *v1alpha1.CnsNodeVMBatchAttachment
		expectedUnresolved []string
		expectedPvcs       map[string]string
		expectedVolumeIDs  map[string]string
		expectedRequests   []volumes.BatchAttachRequest
	}{
		{
			name: "successfully construct batch attach request",
			volumesToAttach: map[string]string{
				"with-sparse-backing-type": "vol-id-1",
			},
			instance: &v1alpha1.CnsNodeVMBatchAttachment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-instance",
					Namespace: "test-ns",
				},
				Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
					Volumes: []v1alpha1.VolumeSpec{
						{
							Name: "volume-1",
							PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimSpec{
								ClaimName:     "with-sparse-backing-type",
								SharingMode:   v1alpha1.SharingNone,
								DiskMode:      v1alpha1.IndependentPersistent,
								ControllerKey: vim25types.NewInt32(1000),
								UnitNumber:    vim25types.NewInt32(1),
							},
						},
					},
				},
			},
			expectedPvcs: map[string]string{
				"with-sparse-backing-type": "volume-1",
			},
			expectedVolumeIDs: map[string]string{
				"vol-id-1": "with-sparse-backing-type",
			},
			expectedRequests: []volumes.BatchAttachRequest{
				{
					VolumeID:        "vol-id-1",
					SharingMode:     string(v1alpha1.SharingNone),
					DiskMode:        string(v1alpha1.IndependentPersistent),
					ControllerKey:   vim25types.NewInt32(1000),
					UnitNumber:      vim25types.NewInt32(1),
					BackingType:     "Sparse",
					VolumeEncrypted: &volumeEncryptedFalse,
				},
			},
		},
		{
			name: "successfully construct batch attach request when backingdisktype is missing",
			volumesToAttach: map[string]string{
				"pvc-1": "vol-id-1",
			},
			instance: &v1alpha1.CnsNodeVMBatchAttachment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-instance",
					Namespace: "test-ns",
				},
				Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
					Volumes: []v1alpha1.VolumeSpec{
						{
							Name: "volume-1",
							PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimSpec{
								ClaimName:     "pvc-1",
								SharingMode:   v1alpha1.SharingNone,
								DiskMode:      v1alpha1.IndependentPersistent,
								ControllerKey: vim25types.NewInt32(1000),
								UnitNumber:    vim25types.NewInt32(1),
							},
						},
					},
				},
			},
			expectedPvcs: map[string]string{
				"pvc-1": "volume-1",
			},
			expectedVolumeIDs: map[string]string{
				"vol-id-1": "pvc-1",
			},
			expectedRequests: []volumes.BatchAttachRequest{
				{
					VolumeID:        "vol-id-1",
					SharingMode:     string(v1alpha1.SharingNone),
					DiskMode:        string(v1alpha1.IndependentPersistent),
					ControllerKey:   vim25types.NewInt32(1000),
					UnitNumber:      vim25types.NewInt32(1),
					BackingType:     string(cnstypes.CnsVolumeBackingTypeFlatVer2BackingInfo),
					VolumeEncrypted: &volumeEncryptedFalse,
				},
			},
		},
		{
			name: "PVC object not found is left out and the other PVC is still in the request",
			volumesToAttach: map[string]string{
				"pvc-1":           "vol-id-1",
				"not-found-error": "vol-id-2",
			},
			instance: &v1alpha1.CnsNodeVMBatchAttachment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-instance",
					Namespace: "test-ns",
				},
				Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
					Volumes: []v1alpha1.VolumeSpec{
						{
							Name: "volume-1",
							PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimSpec{
								ClaimName:     "pvc-1",
								SharingMode:   v1alpha1.SharingNone,
								DiskMode:      v1alpha1.IndependentPersistent,
								ControllerKey: vim25types.NewInt32(1000),
								UnitNumber:    vim25types.NewInt32(1),
							},
						},
						{
							Name: "volume-2",
							PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimSpec{
								ClaimName:     "not-found-error",
								SharingMode:   v1alpha1.SharingNone,
								DiskMode:      v1alpha1.IndependentPersistent,
								ControllerKey: vim25types.NewInt32(1000),
								UnitNumber:    vim25types.NewInt32(2),
							},
						},
					},
				},
			},
			expectedUnresolved: []string{"not-found-error"},
			expectedPvcs: map[string]string{
				"pvc-1": "volume-1",
			},
			expectedVolumeIDs: map[string]string{
				"vol-id-1": "pvc-1",
			},
			expectedRequests: []volumes.BatchAttachRequest{
				{
					VolumeID:        "vol-id-1",
					SharingMode:     string(v1alpha1.SharingNone),
					DiskMode:        string(v1alpha1.IndependentPersistent),
					ControllerKey:   vim25types.NewInt32(1000),
					UnitNumber:      vim25types.NewInt32(1),
					BackingType:     string(cnstypes.CnsVolumeBackingTypeFlatVer2BackingInfo),
					VolumeEncrypted: &volumeEncryptedFalse,
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

			batch := constructBatchAttachRequest(ctx, nil, tt.volumesToAttach, tt.instance)
			pvcs, volumeIDs, requests, unresolved := batch.pvcsInSpec, batch.volumeIdsInSpec,
				batch.batchAttachRequest, batch.unresolvedPVCs

			assert.ElementsMatch(t, tt.expectedUnresolved, slices.Collect(maps.Keys(unresolved)))
			for _, pvcErr := range unresolved {
				assert.True(t, apierrors.IsNotFound(pvcErr), "the PVC lookup error must be kept: %v", pvcErr)
			}

			if !reflect.DeepEqual(pvcs, tt.expectedPvcs) {
				t.Errorf("pvcsInSpec = %v, want %v", pvcs, tt.expectedPvcs)
			}

			if !reflect.DeepEqual(volumeIDs, tt.expectedVolumeIDs) {
				t.Errorf("volumeIdsInSpec = %v, want %v", volumeIDs, tt.expectedVolumeIDs)
			}

			assert.EqualValues(t, tt.expectedRequests, requests)

		})
	}
}

func TestIsVmInSameNamespace_Found(t *testing.T) {
	ctx := context.Background()

	namespace := "test-ns"
	instanceUUID := "uuid-123"

	vm := &vmoperatortypes.VirtualMachine{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-vm",
			Namespace: namespace,
		},
		Status: vmoperatortypes.VirtualMachineStatus{
			InstanceUUID: instanceUUID,
		},
	}

	scheme := runtime.NewScheme()
	if err := vmoperatortypes.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add scheme: %v", err)
	}

	vmClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(vm).
		Build()

	found, err := isVmInSameNamespace(ctx, vmClient, "test-vm", instanceUUID, namespace)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !found {
		t.Fatalf("expected VM to be found, got false")
	}
}

func TestIsVmInSameNamespace_NotFound(t *testing.T) {
	ctx := context.Background()

	namespace := "test-ns"
	instanceUUID := "missing-uuid"

	vm := &vmoperatortypes.VirtualMachine{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "other-vm",
			Namespace: namespace,
		},
		Status: vmoperatortypes.VirtualMachineStatus{
			InstanceUUID: "different-uuid",
		},
	}

	scheme := runtime.NewScheme()
	if err := vmoperatortypes.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add scheme: %v", err)
	}

	vmClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(vm).
		Build()

	// "other-vm" exists but its UUID ("different-uuid") does not match
	// "missing-uuid", so the function must return false.
	found, err := isVmInSameNamespace(ctx, vmClient, "other-vm", instanceUUID, namespace)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if found {
		t.Fatalf("expected VM not to be found, got true")
	}
}

// batchTrackingMockVolumeManager records CBT flag calls for SyncVolumeCBTState tests.
type batchTrackingMockVolumeManager struct {
	unittestcommon.MockVolumeManager
	setCalled   bool
	clearCalled bool
}

func (m *batchTrackingMockVolumeManager) SetVolumeControlFlags(ctx context.Context,
	volumeID string, controlFlags []string) error {
	m.setCalled = true
	return nil
}

func (m *batchTrackingMockVolumeManager) ClearVolumeControlFlags(ctx context.Context,
	volumeID string, controlFlags []string) error {
	m.clearCalled = true
	return nil
}

type sharedDiskBatchVolumeManager struct {
	unittestcommon.MockVolumeManager
	enabledIDs  []string
	disabledIDs []string
	attachedIDs []string
}

func (m *sharedDiskBatchVolumeManager) SetVolumeControlFlags(ctx context.Context,
	volumeID string, controlFlags []string) error {
	m.enabledIDs = append(m.enabledIDs, volumeID)
	return nil
}

func (m *sharedDiskBatchVolumeManager) ClearVolumeControlFlags(ctx context.Context,
	volumeID string, controlFlags []string) error {
	m.disabledIDs = append(m.disabledIDs, volumeID)
	return nil
}

func (m *sharedDiskBatchVolumeManager) BatchAttachVolumes(ctx context.Context,
	vm *cnsvsphere.VirtualMachine, requests []volumes.BatchAttachRequest) ([]volumes.BatchAttachResult, string, error) {
	results := make([]volumes.BatchAttachResult, 0, len(requests))
	for _, request := range requests {
		m.attachedIDs = append(m.attachedIDs, request.VolumeID)
		results = append(results, volumes.BatchAttachResult{VolumeID: request.VolumeID})
	}
	return results, "", nil
}

func TestProcessBatchAttachSkipsCBTForSharedDisks(t *testing.T) {
	ctx := context.Background()
	stubReservePvcForAttach(t, nil)
	originalCO := commonco.ContainerOrchestratorUtility
	originalBackupEnabled := isCSIBackupAPIEnabled
	t.Cleanup(func() {
		commonco.ContainerOrchestratorUtility = originalCO
		isCSIBackupAPIEnabled = originalBackupEnabled
	})
	isCSIBackupAPIEnabled = true

	for _, state := range []cbtconfigv1alpha1.CBTState{
		cbtconfigv1alpha1.CBTStateActive, cbtconfigv1alpha1.CBTStateInactive,
	} {
		for _, sharingModes := range [][]v1alpha1.SharingMode{
			{v1alpha1.SharingMultiWriter, v1alpha1.SharingMultiWriter},
			{v1alpha1.SharingMultiWriter, v1alpha1.SharingNone},
			{v1alpha1.SharingNone, ""},
		} {
			t.Run(fmt.Sprintf("%s/%v", state, sharingModes), func(t *testing.T) {
				instance := setupTestCnsNodeVMBatchAttachment()
				orchestrator, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
				require.NoError(t, err)
				commonco.ContainerOrchestratorUtility = orchestrator
				var pvcs []*v1.PersistentVolumeClaim
				toAttach := make(map[string]string)
				var expectedCBTIDs, expectedAttachIDs []string
				for i := range instance.Spec.Volumes {
					claim := &instance.Spec.Volumes[i].PersistentVolumeClaim
					claim.SharingMode = sharingModes[i]
					volumeID := fmt.Sprintf("vol-%d", i)
					toAttach[claim.ClaimName] = volumeID
					pvcs = append(pvcs, &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
						Name: claim.ClaimName, Namespace: instance.Namespace,
					}})
					expectedAttachIDs = append(expectedAttachIDs, volumeID)
					if sharingModes[i] != v1alpha1.SharingMultiWriter {
						expectedCBTIDs = append(expectedCBTIDs, volumeID)
					}
				}
				orchestrator.(*unittestcommon.FakeK8SOrchestrator).SetPVCs(pvcs)
				s := runtime.NewScheme()
				require.NoError(t, vmoperatortypes.AddToScheme(s))
				vm := &vmoperatortypes.VirtualMachine{
					ObjectMeta: metav1.ObjectMeta{Name: instance.Name, Namespace: instance.Namespace},
					Status:     vmoperatortypes.VirtualMachineStatus{InstanceUUID: instance.Spec.InstanceUUID},
				}
				manager := &sharedDiskBatchVolumeManager{}
				r := &Reconciler{
					vmOperatorClient: fake.NewClientBuilder().WithScheme(s).WithObjects(vm).Build(),
					volumeManager:    manager,
					cbtClient: newBatchCBTTestClient(t,
						batchCBTConfigObject("default", instance.Namespace, &state)),
				}
				require.NoError(t, r.processBatchAttach(ctx, k8sFake.NewSimpleClientset(), nil, &instance, toAttach))
				assert.ElementsMatch(t, expectedAttachIDs, manager.attachedIDs)
				if state == cbtconfigv1alpha1.CBTStateActive {
					assert.ElementsMatch(t, expectedCBTIDs, manager.enabledIDs)
					assert.Empty(t, manager.disabledIDs)
				} else {
					assert.ElementsMatch(t, expectedCBTIDs, manager.disabledIDs)
					assert.Empty(t, manager.enabledIDs)
				}
			})
		}
	}
}

// newBatchCBTTestClient returns a crclient.Client pre-populated with the given CBTConfig objects.
func newBatchCBTTestClient(t *testing.T, objs ...crclient.Object) crclient.Client {
	t.Helper()
	s := runtime.NewScheme()
	if err := cbtconfigv1alpha1.AddToScheme(s); err != nil {
		t.Fatalf("failed to add CBTConfig scheme: %v", err)
	}
	return fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).Build()
}

// batchCBTConfigObject builds a typed CBTConfig CR for use with crclient/fake.
func batchCBTConfigObject(name, namespace string,
	statusState *cbtconfigv1alpha1.CBTState) *cbtconfigv1alpha1.CBTConfig {
	specState := cbtconfigv1alpha1.CBTStateActive
	obj := &cbtconfigv1alpha1.CBTConfig{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec:       cbtconfigv1alpha1.CBTConfigSpec{State: specState},
	}
	if statusState != nil {
		obj.Status = &cbtconfigv1alpha1.CBTConfigStatus{State: statusState}
	}
	return obj
}

// TestSyncCBTBeforeBatchAttach_NoCBTConfig skips flag changes when CBTStateForNamespace
// reports no CBTConfig CR in the namespace (configured=false).
func TestSyncCBTBeforeBatchAttach_NoCBTConfigSkipsFlagChange(t *testing.T) {
	ctx := context.Background()

	mockVM := &batchTrackingMockVolumeManager{}
	c := newBatchCBTTestClient(t)
	common.SyncVolumeCBTState(ctx, c, "unknown-ns", mockVM, "vol-1", "vol-2")

	assert.False(t, mockVM.setCalled)
	assert.False(t, mockVM.clearCalled)
}

func TestSyncCBTBeforeBatchAttach_CBTActive(t *testing.T) {
	ctx := context.Background()

	active := cbtconfigv1alpha1.CBTStateActive
	c := newBatchCBTTestClient(t, batchCBTConfigObject("default", "ns-cbt", &active))
	mockVM := &batchTrackingMockVolumeManager{}
	common.SyncVolumeCBTState(ctx, c, "ns-cbt", mockVM, "vol-a", "vol-b")

	assert.True(t, mockVM.setCalled)
	assert.False(t, mockVM.clearCalled)
}

func TestSyncCBTBeforeBatchAttach_CBTInactive(t *testing.T) {
	ctx := context.Background()

	inactive := cbtconfigv1alpha1.CBTStateInactive
	c := newBatchCBTTestClient(t, batchCBTConfigObject("default", "ns-off", &inactive))
	mockVM := &batchTrackingMockVolumeManager{}
	common.SyncVolumeCBTState(ctx, c, "ns-off", mockVM, "vol-x", "vol-y")

	assert.False(t, mockVM.setCalled)
	assert.True(t, mockVM.clearCalled)
}

// TestSyncCBTBeforeBatchAttach_ClientNil verifies that a nil cbtClient is a no-op.
func TestSyncCBTBeforeBatchAttach_ClientNil(t *testing.T) {
	ctx := context.Background()

	mockVM := &batchTrackingMockVolumeManager{}
	r := &Reconciler{
		volumeManager: mockVM,
		cbtClient:     nil,
	}

	// Guard in the call site: nil client means SyncVolumeCBTState is never called.
	if r.cbtClient != nil {
		common.SyncVolumeCBTState(ctx, r.cbtClient, "any-ns", mockVM, "vol-1", "vol-2")
	}

	assert.False(t, mockVM.setCalled)
	assert.False(t, mockVM.clearCalled)
}

// terminalFaultMockVolumeManager fails DetachVolume with a terminal error for the volume IDs
// in terminalIDs, with a transient error for the IDs in failedIDs, and succeeds otherwise.
type terminalFaultMockVolumeManager struct {
	unittestcommon.MockVolumeManager
	terminalIDs map[string]bool
	failedIDs   map[string]bool
	detachCalls map[string]int
}

func (m *terminalFaultMockVolumeManager) DetachVolume(ctx context.Context, vm *cnsvsphere.VirtualMachine,
	volumeID string) (string, error) {
	if m.detachCalls == nil {
		m.detachCalls = make(map[string]int)
	}
	m.detachCalls[volumeID]++
	if m.terminalIDs[volumeID] {
		return "vim.fault.InvalidDeviceSpec", &volumes.TerminalError{
			Cause: "the disk is part of a VM snapshot",
			Err:   fmt.Errorf("failed to detach cns volume: %q", volumeID),
		}
	}
	if m.failedIDs[volumeID] {
		return "vim.fault.InvalidDeviceSpec", fmt.Errorf("failed to detach cns volume: %q", volumeID)
	}
	return "", nil
}

func testVM() *cnsvsphere.VirtualMachine {
	return &cnsvsphere.VirtualMachine{VirtualMachine: &object.VirtualMachine{}}
}

func TestProcessDetachWhenAllDetachesFailWithTerminalFaults(t *testing.T) {
	testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
	r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)
	r.volumeManager = &terminalFaultMockVolumeManager{terminalIDs: map[string]bool{"123-456": true}}
	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}
	// The status entry of pvc-1 is for the disk being detached.
	testCnsNodeVMBatchAttachment.Status.VolumeStatus[0].PersistentVolumeClaim.CnsVolumeID = "123-456"

	failed, err := r.processDetach(context.TODO(), getClientSetWithPvc(), testVM(),
		&testCnsNodeVMBatchAttachment, detachPVCs(map[string]string{"pvc-1": "123-456"}))
	require.Error(t, err)
	assert.True(t, volumes.IsTerminalError(err))
	assert.Equal(t, []string{"123-456"}, slices.Sorted(maps.Keys(failed)))

	var cond *metav1.Condition
	for _, vol := range testCnsNodeVMBatchAttachment.Status.VolumeStatus {
		if vol.PersistentVolumeClaim.ClaimName == "pvc-1" {
			cond = findVolumeDetachedCondition(vol)
		}
	}
	require.NotNil(t, cond, "expected a VolumeDetached condition for pvc-1")
	assert.Equal(t, v1alpha1.ReasonDetachFailedTerminal, cond.Reason)
}

func TestProcessDetachWhenOnlySomeDetachesFailWithTerminalFaults(t *testing.T) {
	testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
	r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)
	r.volumeManager = &terminalFaultMockVolumeManager{
		terminalIDs: map[string]bool{"123-456": true},
		failedIDs:   map[string]bool{"789-012": true},
	}
	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	failed, err := r.processDetach(context.TODO(), getClientSetWithPvc(), testVM(),
		&testCnsNodeVMBatchAttachment, detachPVCs(map[string]string{"pvc-1": "123-456", "pvc-2": "789-012"}))
	require.Error(t, err)
	assert.False(t, volumes.IsTerminalError(err),
		"the reconcile must be retried when some detaches failed with transient faults")
	assert.Equal(t, []string{"123-456", "789-012"}, slices.Sorted(maps.Keys(failed)))
}

func TestReconcileWithoutDeletionTimestampSkipsAttachAfterTerminalDetachFailure(t *testing.T) {
	testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
	r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)
	r.volumeManager = &terminalFaultMockVolumeManager{terminalIDs: map[string]bool{"123-456": true}}
	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	// getVolumesToDetachForVmFromVC has already renamed the entry of the disk being detached.
	testCnsNodeVMBatchAttachment.Status.VolumeStatus[0].Name = "disk-1" + detachSuffix
	testCnsNodeVMBatchAttachment.Status.VolumeStatus[0].PersistentVolumeClaim.CnsVolumeID = "123-456"

	volumesToAttach := map[string]string{"pvc-1": "123-456"}
	err := r.reconcileInstanceWithoutDeletionTimestamp(context.TODO(), getClientSetWithPvc(),
		&testCnsNodeVMBatchAttachment, detachPVCs(map[string]string{"pvc-1": "123-456"}), volumesToAttach, nil, testVM())
	require.Error(t, err)
	assert.True(t, volumes.IsTerminalError(err), "a skipped attach must not make the error non-terminal")
	assert.Empty(t, volumesToAttach, "attach must be skipped for a PVC whose detach failed with a terminal fault")

	// The skipped attach must be visible under the spec volume name, where readers such as
	// VM Operator look it up. The detach error stays on the detaching entry.
	var attachedCond, detachedCond *metav1.Condition
	for _, vol := range testCnsNodeVMBatchAttachment.Status.VolumeStatus {
		switch vol.Name {
		case "disk-1":
			assert.Equal(t, "pvc-1", vol.PersistentVolumeClaim.ClaimName)
			for i, cond := range vol.PersistentVolumeClaim.Conditions {
				if cond.Type == v1alpha1.ConditionAttached {
					attachedCond = &vol.PersistentVolumeClaim.Conditions[i]
				}
			}
		case "disk-1" + detachSuffix:
			detachedCond = findVolumeDetachedCondition(vol)
		}
	}
	require.NotNil(t, attachedCond, "expected an Attached condition under the spec volume name")
	assert.Equal(t, metav1.ConditionFalse, attachedCond.Status)
	assert.Equal(t, v1alpha1.ReasonAttachFailed, attachedCond.Reason)
	assert.Contains(t, attachedCond.Message, "is not attached yet with its new backing, as its detach did not "+
		`complete: failed to detach cns volume: "123-456"`,
		"the skipped attach must give the reason the detach did not complete")
	require.NotNil(t, detachedCond, "expected the detach error on the detaching entry")
	assert.Equal(t, v1alpha1.ReasonDetachFailedTerminal, detachedCond.Reason)
}

func TestCompleteReconciliationWithErrorRequeuesTerminalErrorsAfterMaxBackOff(t *testing.T) {
	testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
	r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)
	namespacedName := types.NamespacedName{Name: testCnsNodeVMBatchAttachment.Name,
		Namespace: testCnsNodeVMBatchAttachment.Namespace}
	terminalErr := &volumes.TerminalError{Cause: "the disk is part of a VM snapshot",
		Err: errors.New("failed to detach volumes: pvc-1")}

	res, reconcileErr := r.completeReconciliationWithError(context.TODO(), &testCnsNodeVMBatchAttachment,
		namespacedName, time.Second, errors.Join(nil, terminalErr))
	require.NoError(t, reconcileErr)
	assert.Equal(t, reconcile.Result{RequeueAfter: cnsoperatortypes.MaxBackOffDurationForReconciler}, res,
		"terminal errors must be requeued after the max backoff")

	recorder := r.recorder.(*record.FakeRecorder)
	select {
	case event := <-recorder.Events:
		assert.Contains(t, event, terminalFaultEventReason)
	default:
		t.Fatal("expected a terminal fault event")
	}

	// A terminal error joined with a transient one must use the regular backoff.
	res, reconcileErr = r.completeReconciliationWithError(context.TODO(), &testCnsNodeVMBatchAttachment,
		namespacedName, time.Second, errors.Join(errors.New("attach failed"), terminalErr))
	require.NoError(t, reconcileErr)
	assert.Equal(t, time.Second, res.RequeueAfter)

	// An instance being deleted is requeued after the max backoff too.
	now := metav1.Now()
	testCnsNodeVMBatchAttachment.DeletionTimestamp = &now
	res, reconcileErr = r.completeReconciliationWithError(context.TODO(), &testCnsNodeVMBatchAttachment,
		namespacedName, time.Second, terminalErr)
	require.NoError(t, reconcileErr)
	assert.Equal(t, cnsoperatortypes.MaxBackOffDurationForReconciler, res.RequeueAfter)
}

func TestProcessDetachSkipsTerminallyFailedVolumeUntilMaxBackOff(t *testing.T) {
	t.Run("skips terminal detach during cooldown by volumeID and retries after max backoff", func(t *testing.T) {
		testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
		r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)
		volMgr := &terminalFaultMockVolumeManager{
			terminalIDs: map[string]bool{"123-456": true},
			failedIDs:   map[string]bool{"789-012": true},
		}
		r.volumeManager = volMgr
		commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}
		testCnsNodeVMBatchAttachment.Status.VolumeStatus[0].PersistentVolumeClaim.CnsVolumeID = "123-456"
		testCnsNodeVMBatchAttachment.Status.VolumeStatus[1].PersistentVolumeClaim.CnsVolumeID = "789-012"

		toDetach := detachPVCs(map[string]string{"pvc-1": "123-456", "pvc-2": "789-012"})

		// Call 1: both volumes call DetachVolume once; overall error is non-terminal due to pvc-2.
		failed, err := r.processDetach(context.TODO(), getClientSetWithPvc(), testVM(),
			&testCnsNodeVMBatchAttachment, toDetach)
		require.Error(t, err)
		assert.False(t, volumes.IsTerminalError(err))
		assert.Equal(t, []string{"123-456", "789-012"}, slices.Sorted(maps.Keys(failed)))
		assert.Equal(t, 1, volMgr.detachCalls["123-456"])
		assert.Equal(t, 1, volMgr.detachCalls["789-012"])

		cond1 := findVolumeDetachedCondition(testCnsNodeVMBatchAttachment.Status.VolumeStatus[0])
		require.NotNil(t, cond1)
		assert.Equal(t, v1alpha1.ReasonDetachFailedTerminal, cond1.Reason)
		t1 := cond1.LastTransitionTime
		expectedErrMsg := cond1.Message

		// Call 2: immediately within MaxBackOffDurationForReconciler; 123-456 is skipped while 789-012 retries.
		failed, err = r.processDetach(context.TODO(), getClientSetWithPvc(), testVM(),
			&testCnsNodeVMBatchAttachment, toDetach)
		require.Error(t, err)
		assert.False(t, volumes.IsTerminalError(err))
		assert.Equal(t, []string{"123-456", "789-012"}, slices.Sorted(maps.Keys(failed)))
		assert.Equal(t, expectedErrMsg, failed["123-456"].Error())
		assert.Equal(t, 1, volMgr.detachCalls["123-456"],
			"terminally failed volume must not be retried before cooldown expires")
		assert.Equal(t, 2, volMgr.detachCalls["789-012"])
		cond2 := findVolumeDetachedCondition(testCnsNodeVMBatchAttachment.Status.VolumeStatus[0])
		require.NotNil(t, cond2)
		assert.Equal(t, t1, cond2.LastTransitionTime)

		// Call 3: transient failure on 789-012 resolves; 123-456 is still skipped and error is now terminal.
		volMgr.failedIDs["789-012"] = false
		failed, err = r.processDetach(context.TODO(), getClientSetWithPvc(), testVM(),
			&testCnsNodeVMBatchAttachment, toDetach)
		require.Error(t, err)
		assert.True(t, volumes.IsTerminalError(err),
			"when only the cooldown-skipped terminal volume fails, overall error must be terminal")
		assert.Equal(t, []string{"123-456"}, slices.Sorted(maps.Keys(failed)))
		assert.Equal(t, 1, volMgr.detachCalls["123-456"])
		assert.Equal(t, 3, volMgr.detachCalls["789-012"])

		// Call 4: backdate LastTransitionTime past MaxBackOffDurationForReconciler so
		// DetachVolume retries and refreshes LastTransitionTime.
		backdatedTime := time.Now().UTC().Truncate(time.Second).Add(
			-cnsoperatortypes.MaxBackOffDurationForReconciler - 2*time.Second)
		backdated := metav1.NewTime(backdatedTime)
		pvcStatus := &testCnsNodeVMBatchAttachment.Status.VolumeStatus[0].PersistentVolumeClaim
		for i := range pvcStatus.Conditions {
			if pvcStatus.Conditions[i].Type == v1alpha1.ConditionDetached {
				pvcStatus.Conditions[i].LastTransitionTime = backdated
			}
		}

		failed, err = r.processDetach(context.TODO(), getClientSetWithPvc(), testVM(),
			&testCnsNodeVMBatchAttachment, detachPVCs(map[string]string{"pvc-1": "123-456"}))
		require.Error(t, err)
		assert.True(t, volumes.IsTerminalError(err))
		assert.Equal(t, []string{"123-456"}, slices.Sorted(maps.Keys(failed)))
		assert.Equal(t, 2, volMgr.detachCalls["123-456"],
			"terminally failed volume must retry once MaxBackOffDurationForReconciler elapses")
		cond4 := findVolumeDetachedCondition(testCnsNodeVMBatchAttachment.Status.VolumeStatus[0])
		require.NotNil(t, cond4)
		assert.True(t, cond4.LastTransitionTime.After(backdated.Time),
			"LastTransitionTime must be refreshed after an actual terminal retry")

		// Call 5: immediate retry after refreshed LastTransitionTime skips DetachVolume again.
		failed, err = r.processDetach(context.TODO(), getClientSetWithPvc(), testVM(),
			&testCnsNodeVMBatchAttachment, detachPVCs(map[string]string{"pvc-1": "123-456"}))
		require.Error(t, err)
		assert.True(t, volumes.IsTerminalError(err))
		assert.Equal(t, []string{"123-456"}, slices.Sorted(maps.Keys(failed)))
		assert.Equal(t, 2, volMgr.detachCalls["123-456"],
			"terminally failed volume must stay in cooldown after refreshed failure")
	})

	t.Run("skips terminal detach via detaching fallback entry when CnsVolumeID is empty", func(t *testing.T) {
		testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
		r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)
		volMgr := &terminalFaultMockVolumeManager{
			terminalIDs: map[string]bool{"123-456": true},
			failedIDs:   map[string]bool{"789-012": true},
		}
		r.volumeManager = volMgr
		commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

		// Simulate renamed :detaching entry whose CnsVolumeID has not been populated yet.
		testCnsNodeVMBatchAttachment.Status.VolumeStatus[0].Name = "disk-1" + detachSuffix
		testCnsNodeVMBatchAttachment.Status.VolumeStatus[0].PersistentVolumeClaim.CnsVolumeID = ""
		testCnsNodeVMBatchAttachment.Status.VolumeStatus[1].PersistentVolumeClaim.CnsVolumeID = "789-012"

		toDetach := detachPVCs(map[string]string{"pvc-1": "123-456", "pvc-2": "789-012"})
		_, err := r.processDetach(context.TODO(), getClientSetWithPvc(), testVM(),
			&testCnsNodeVMBatchAttachment, toDetach)
		require.Error(t, err)
		assert.Equal(t, 1, volMgr.detachCalls["123-456"])
		assert.Equal(t, 1, volMgr.detachCalls["789-012"])

		cond := findVolumeDetachedCondition(testCnsNodeVMBatchAttachment.Status.VolumeStatus[0])
		require.NotNil(t, cond)
		assert.Equal(t, v1alpha1.ReasonDetachFailedTerminal, cond.Reason)

		failed, err := r.processDetach(context.TODO(), getClientSetWithPvc(), testVM(),
			&testCnsNodeVMBatchAttachment, toDetach)
		require.Error(t, err)
		assert.Equal(t, []string{"123-456", "789-012"}, slices.Sorted(maps.Keys(failed)))
		assert.Equal(t, 1, volMgr.detachCalls["123-456"],
			"fallback :detaching entry must also suppress immediate retries during cooldown")
		assert.Equal(t, 2, volMgr.detachCalls["789-012"])
	})
}

// When the status update fails, a terminal error must still be requeued after the max backoff,
// so that the failing operations are not issued again only to retry the status update.
func TestCompleteReconciliationWithErrorStatusUpdateFailure(t *testing.T) {
	testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
	r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)
	namespacedName := types.NamespacedName{Name: testCnsNodeVMBatchAttachment.Name,
		Namespace: testCnsNodeVMBatchAttachment.Namespace}
	terminalErr := &volumes.TerminalError{Cause: "the disk is part of a VM snapshot",
		Err: errors.New("failed to detach volumes: pvc-1")}

	// A stale resourceVersion makes the status update fail with a conflict.
	stale := testCnsNodeVMBatchAttachment.DeepCopy()
	stale.ResourceVersion = "999"
	res, reconcileErr := r.completeReconciliationWithError(context.TODO(), stale,
		namespacedName, time.Second, terminalErr)
	require.NoError(t, reconcileErr)
	assert.Equal(t, cnsoperatortypes.MaxBackOffDurationForReconciler, res.RequeueAfter)

	// A transient error still uses the regular backoff.
	stale = testCnsNodeVMBatchAttachment.DeepCopy()
	stale.ResourceVersion = "999"
	res, reconcileErr = r.completeReconciliationWithError(context.TODO(), stale,
		namespacedName, time.Second, errors.New("attach failed"))
	require.NoError(t, reconcileErr)
	assert.Equal(t, time.Second, res.RequeueAfter)
}

// When processDetach fails before detaching anything, for example on the VM namespace check,
// a PVC whose backing changed is still attached with its old backing, so its attach with the
// new backing must be skipped too.
func TestReconcileWithoutDeletionTimestampSkipsAttachWhenDetachFailsEarly(t *testing.T) {
	testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
	// No VM with this instance UUID exists in the namespace, so the namespace check fails.
	testCnsNodeVMBatchAttachment.Spec.InstanceUUID = "uuid-not-in-namespace"
	r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)
	mockVolumeManager := &detachTrackingMockVolumeManager{}
	r.volumeManager = mockVolumeManager
	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	volumesToAttach := map[string]string{"pvc-1": "123-456"}
	err := r.reconcileInstanceWithoutDeletionTimestamp(context.TODO(), getClientSetWithPvc(),
		&testCnsNodeVMBatchAttachment, detachPVCs(map[string]string{"pvc-1": "123-456"}), volumesToAttach, nil, testVM())
	require.Error(t, err)
	assert.False(t, volumes.IsTerminalError(err))
	assert.Empty(t, mockVolumeManager.detachedIDs, "DetachVolume must not be called")
	assert.Empty(t, volumesToAttach, "attach must be skipped for a PVC which was not detached")
}

func TestReconcileWithoutDeletionTimestampSkipsAttachAfterTransientDetachFailure(t *testing.T) {
	testCnsNodeVMBatchAttachment := setupTestCnsNodeVMBatchAttachment()
	r := setTestEnvironment(&testCnsNodeVMBatchAttachment, false)
	r.volumeManager = &terminalFaultMockVolumeManager{failedIDs: map[string]bool{"123-456": true}}
	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	volumesToAttach := map[string]string{"pvc-1": "123-456"}
	err := r.reconcileInstanceWithoutDeletionTimestamp(context.TODO(), getClientSetWithPvc(),
		&testCnsNodeVMBatchAttachment, detachPVCs(map[string]string{"pvc-1": "123-456"}), volumesToAttach, nil, testVM())
	require.Error(t, err)
	assert.False(t, volumes.IsTerminalError(err))
	assert.Empty(t, volumesToAttach, "attach must be skipped for a PVC whose detach failed")
}

// UUID text is case insensitive: a VM CR holding an upper-case instance UUID
// must match a lower-case (or padded) expected value, as isVmCrPresent does.
func TestIsVmInSameNamespaceIgnoresInstanceUUIDCase(t *testing.T) {
	ctx := context.Background()
	namespace := "test-ns"

	vm := &vmoperatortypes.VirtualMachine{
		ObjectMeta: metav1.ObjectMeta{Name: "test-vm", Namespace: namespace},
		Status: vmoperatortypes.VirtualMachineStatus{
			InstanceUUID: "50123ABC-1111-2222-3333-444455556666",
		},
	}
	scheme := runtime.NewScheme()
	if err := vmoperatortypes.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add scheme: %v", err)
	}
	vmClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(vm).Build()

	found, err := isVmInSameNamespace(ctx, vmClient, "test-vm", " 50123abc-1111-2222-3333-444455556666 ", namespace)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !found {
		t.Errorf("expected the VM to be found regardless of instance UUID case")
	}

	found, err = isVmInSameNamespace(ctx, vmClient, "test-vm", "50123abc-1111-2222-3333-444455556667", namespace)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if found {
		t.Errorf("a different instance UUID must still not match")
	}
}

// pvcLookupOrchestrator is a FakeK8SOrchestrator whose PVC lookups are backed by maps, so that tests
// can make individual PVCs unresolvable.
type pvcLookupOrchestrator struct {
	*unittestcommon.FakeK8SOrchestrator
	// volumeIDs maps the namespace/name of a PVC to the volumeID of the PV bound to it.
	volumeIDs map[string]string
	// pvcNames maps a volumeID to the namespace/name of the PVC its PV is bound to.
	pvcNames map[string]string
	// pvcs are the PVC objects in the informer cache, by namespace/name.
	pvcs map[string]*v1.PersistentVolumeClaim
	// pvNames maps a volumeID to the name of its PV. If it is nil, FakeK8SOrchestrator is used.
	pvNames map[string]string
}

func (o *pvcLookupOrchestrator) GetPVNameFromCSIVolumeID(volumeID string) (string, bool) {
	if o.pvNames == nil {
		return o.FakeK8SOrchestrator.GetPVNameFromCSIVolumeID(volumeID)
	}
	pvName, ok := o.pvNames[volumeID]
	return pvName, ok
}

func (o *pvcLookupOrchestrator) GetVolumeIDFromPVCName(namespace string, pvcName string) (string, bool) {
	volumeID, ok := o.volumeIDs[namespace+"/"+pvcName]
	return volumeID, ok
}

func (o *pvcLookupOrchestrator) GetPVCNameFromCSIVolumeID(volumeID string) (string, string, bool) {
	namespacedName, ok := o.pvcNames[volumeID]
	if !ok {
		return "", "", false
	}
	namespace, name, _ := strings.Cut(namespacedName, "/")
	return name, namespace, true
}

func (o *pvcLookupOrchestrator) GetPvcObjectByName(ctx context.Context, pvcName string,
	namespace string) (*v1.PersistentVolumeClaim, error) {
	if pvc, ok := o.pvcs[namespace+"/"+pvcName]; ok {
		return pvc, nil
	}
	return nil, apierrors.NewNotFound(v1.Resource("persistentvolumeclaims"), pvcName)
}

// usePvcLookupOrchestrator installs a pvcLookupOrchestrator for the duration of the test.
func usePvcLookupOrchestrator(t *testing.T, o *pvcLookupOrchestrator) {
	t.Helper()
	original := commonco.ContainerOrchestratorUtility
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = original })
	o.FakeK8SOrchestrator = &unittestcommon.FakeK8SOrchestrator{}
	commonco.ContainerOrchestratorUtility = o
}

// stubAttachedFCDs makes listAttachedFcdsForVMFn return fcds for the duration of the test.
func stubAttachedFCDs(t *testing.T, fcds map[string]FCDBackingDetails) {
	t.Helper()
	original := listAttachedFcdsForVMFn
	t.Cleanup(func() { listAttachedFcdsForVMFn = original })
	listAttachedFcdsForVMFn = func(ctx context.Context,
		vm *cnsvsphere.VirtualMachine) (map[string]FCDBackingDetails, map[string]bool, error) {
		return fcds, nil, nil
	}
}

// stubAttachedFCDsWithUnmapped is like stubAttachedFCDs, and also lists the attached volumes that
// no PV maps to.
func stubAttachedFCDsWithUnmapped(t *testing.T, fcds map[string]FCDBackingDetails, unmapped map[string]bool) {
	t.Helper()
	original := listAttachedFcdsForVMFn
	t.Cleanup(func() { listAttachedFcdsForVMFn = original })
	listAttachedFcdsForVMFn = func(ctx context.Context,
		vm *cnsvsphere.VirtualMachine) (map[string]FCDBackingDetails, map[string]bool, error) {
		return fcds, unmapped, nil
	}
}

// batchVolumeSpec returns a spec entry attaching pvc as a non-shared persistent disk.
func batchVolumeSpec(volumeName, pvc string, unitNumber int32) v1alpha1.VolumeSpec {
	return v1alpha1.VolumeSpec{
		Name: volumeName,
		PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimSpec{
			ClaimName:     pvc,
			ControllerKey: vim25types.NewInt32(1000),
			UnitNumber:    vim25types.NewInt32(unitNumber),
			SharingMode:   v1alpha1.SharingNone,
			DiskMode:      v1alpha1.Persistent,
		},
	}
}

// batchBacking returns the backing of a disk attached as described by batchVolumeSpec.
func batchBacking(unitNumber int32) FCDBackingDetails {
	return FCDBackingDetails{ControllerKey: 1000, UnitNumber: unitNumber,
		SharingMode: string(v1alpha1.SharingNone), DiskMode: string(v1alpha1.Persistent)}
}

// attachedVolumeStatus returns the status entry of a successfully attached volume.
func attachedVolumeStatus(volumeName, pvc, volumeID string) v1alpha1.VolumeStatus {
	return v1alpha1.VolumeStatus{
		Name: volumeName,
		PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
			ClaimName:   pvc,
			CnsVolumeID: volumeID,
			Conditions: []metav1.Condition{{Type: v1alpha1.ConditionAttached, Status: metav1.ConditionTrue,
				Reason: v1alpha1.ConditionAttached, LastTransitionTime: metav1.Now()}},
		},
	}
}

// batchTestPVC returns an RWO PVC in testNamespace, used by the VM under test if usedBy is set.
func batchTestPVC(name string, usedBy bool, finalizers ...string) *v1.PersistentVolumeClaim {
	pvc := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, Finalizers: finalizers},
		Spec:       v1.PersistentVolumeClaimSpec{AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce}},
	}
	if usedBy {
		pvc.Annotations = map[string]string{cnsoperatortypes.UsedByVMAnnotationPrefix + "test-uuid": ""}
	}
	return pvc
}

// findVolumeStatus returns the status entry with the given volume name, or nil.
func findVolumeStatus(instance *v1alpha1.CnsNodeVMBatchAttachment, volumeName string) *v1alpha1.VolumeStatus {
	for i := range instance.Status.VolumeStatus {
		if instance.Status.VolumeStatus[i].Name == volumeName {
			return &instance.Status.VolumeStatus[i]
		}
	}
	return nil
}

// assertVolumeCondition asserts that the status entry with the given volume name is for pvc and has
// a condition of the given type with the given status and reason, whose message contains msg.
func assertVolumeCondition(t *testing.T, instance *v1alpha1.CnsNodeVMBatchAttachment, volumeName, pvc string,
	conditionType string, status metav1.ConditionStatus, reason, msg string) {
	t.Helper()
	volume := findVolumeStatus(instance, volumeName)
	require.NotNil(t, volume, "expected a status entry %s", volumeName)
	assert.Equal(t, pvc, volume.PersistentVolumeClaim.ClaimName)
	for _, cond := range volume.PersistentVolumeClaim.Conditions {
		if cond.Type != conditionType {
			continue
		}
		assert.Equal(t, status, cond.Status, "status of %s on %s", conditionType, volumeName)
		if reason != "" {
			assert.Equal(t, reason, cond.Reason, "reason of %s on %s", conditionType, volumeName)
		}
		assert.Contains(t, cond.Message, msg, "message of %s on %s", conditionType, volumeName)
		return
	}
	t.Errorf("expected a %s condition on status entry %s", conditionType, volumeName)
}

// recordingVolumeManager records the volumes it attaches and detaches, and reports success.
type recordingVolumeManager struct {
	unittestcommon.MockVolumeManager
	attachedIDs []string
	detachedIDs []string
}

func (m *recordingVolumeManager) DetachVolume(ctx context.Context, vm *cnsvsphere.VirtualMachine,
	volumeID string) (string, error) {
	m.detachedIDs = append(m.detachedIDs, volumeID)
	return "", nil
}

func (m *recordingVolumeManager) BatchAttachVolumes(ctx context.Context, vm *cnsvsphere.VirtualMachine,
	requests []volumes.BatchAttachRequest) ([]volumes.BatchAttachResult, string, error) {
	results := make([]volumes.BatchAttachResult, 0, len(requests))
	for _, request := range requests {
		m.attachedIDs = append(m.attachedIDs, request.VolumeID)
		results = append(results, volumes.BatchAttachResult{VolumeID: request.VolumeID,
			DiskUUID: "disk-uuid-" + request.VolumeID})
	}
	return results, "", nil
}

// vmOperatorCacheMissText is the text by which VM Operator detects that a PVC in the spec of an
// instance has no volumeID yet (csiErrFindFailPrefix in vm-operator pkg/util/vmopv1/storage.go).
// VM Operator looks for it in the messages of the instance conditions and of the volume conditions.
const vmOperatorCacheMissText = "failed to find volumeID for PVC"

// stubBatchAttachmentReconcileClients provides the Kubernetes client and VM for a test reconcile.
func stubBatchAttachmentReconcileClients(t *testing.T, clientset *k8sFake.Clientset) {
	t.Helper()
	originalNewClientFunc, originalGetVMFromVcenter := newClientFunc, GetVMFromVcenter
	t.Cleanup(func() { newClientFunc, GetVMFromVcenter = originalNewClientFunc, originalGetVMFromVcenter })
	newClientFunc = func(ctx context.Context) (kubernetes.Interface, error) { return clientset, nil }
	GetVMFromVcenter = func(ctx context.Context, nodeUUID string,
		configInfo *config.ConfigurationInfo) (*cnsvsphere.VirtualMachine, error) {
		return testVM(), nil
	}
}

// setupUnresolvablePVCReconcile sets up the reconcile of an instance whose spec has pvc-1, which
// is attached, pvc-3, which does not exist, and pvc-4, which is to be attached. pvc-2 was
// removed from spec and is to be detached.
func setupUnresolvablePVCReconcile(t *testing.T, volumeManager volumes.Manager) (*Reconciler,
	reconcile.Request, *k8sFake.Clientset) {
	t.Helper()
	instance := v1alpha1.CnsNodeVMBatchAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: testCnsNodeVMBatchAttachmentName, Namespace: testNamespace,
			ResourceVersion: "1", Finalizers: []string{cnsoperatortypes.CNSFinalizer}},
		Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
			InstanceUUID: "test-uuid",
			Volumes: []v1alpha1.VolumeSpec{
				batchVolumeSpec("disk-1", "pvc-1", 1),
				batchVolumeSpec("disk-3", "pvc-3", 3),
				batchVolumeSpec("disk-4", "pvc-4", 4),
			},
		},
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				attachedVolumeStatus("disk-1", "pvc-1", "vol-1"),
				attachedVolumeStatus("disk-2", "pvc-2", "vol-2"),
			},
		},
	}
	r := setTestEnvironment(&instance, false)
	r.volumeManager = volumeManager

	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/pvc-1": "vol-1", "test-ns/pvc-2": "vol-2", "test-ns/pvc-4": "vol-4"},
		pvcNames:  map[string]string{"vol-1": "test-ns/pvc-1", "vol-2": "test-ns/pvc-2", "vol-4": "test-ns/pvc-4"},
		pvcs: map[string]*v1.PersistentVolumeClaim{
			"test-ns/pvc-1": batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer),
			"test-ns/pvc-2": batchTestPVC("pvc-2", true),
			"test-ns/pvc-4": batchTestPVC("pvc-4", false),
		},
	})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-1": batchBacking(1), "vol-2": batchBacking(2)})
	clientset := k8sFake.NewClientset(bindPVCs(t, map[string]string{"pvc-2": "vol-2", "pvc-4": "vol-4"},
		batchTestPVC("pvc-2", true), batchTestPVC("pvc-4", false, cnsoperatortypes.CNSPvcFinalizer))...)
	stubBatchAttachmentReconcileClients(t, clientset)

	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: instance.Name, Namespace: instance.Namespace}}
	return r, req, clientset
}

// readyCondition returns the Ready condition of the given instance, or nil.
func readyCondition(instance *v1alpha1.CnsNodeVMBatchAttachment) *metav1.Condition {
	for i, cond := range instance.Status.Conditions {
		if cond.Type == v1alpha1.ConditionReady {
			return &instance.Status.Conditions[i]
		}
	}
	return nil
}

// A spec PVC whose volumeID cannot be found, for example because it was not created yet, must not
// block the reconcile: the volume removed from spec is still detached and the new volume attached.
// The error is recorded in the status of that PVC, and the instance is requeued to retry it.
func TestReconcileDoesNotBlockOnUnresolvablePVC(t *testing.T) {
	ctx := context.TODO()
	volumeManager := &recordingVolumeManager{}
	r, req, clientset := setupUnresolvablePVCReconcile(t, volumeManager)

	res, err := r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, reconcile.Result{RequeueAfter: time.Second}, res,
		"the instance must be requeued with the regular backoff to retry the unresolvable PVC")

	assert.Equal(t, []string{"vol-2"}, volumeManager.detachedIDs, "the volume removed from spec must be detached")
	assert.Equal(t, []string{"vol-4"}, volumeManager.attachedIDs, "only the resolvable new volume must be attached")

	pvc2, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-2", metav1.GetOptions{})
	require.NoError(t, err)
	assert.False(t, pvcHasUsedByAnnotaion(ctx, pvc2), "the detached PVC must no longer be used by the VM")
	pvc4, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-4", metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, pvcHasUsedByAnnotaion(ctx, pvc4), "the attached PVC must be used by the VM")

	updated := &v1alpha1.CnsNodeVMBatchAttachment{}
	require.NoError(t, r.client.Get(ctx, req.NamespacedName, updated))
	ready := readyCondition(updated)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionFalse, ready.Status)
	// The message is the same as when the unresolvable PVC failed the whole reconcile.
	assert.Equal(t, vmOperatorCacheMissText+" pvc-3", ready.Message)

	assertVolumeCondition(t, updated, "disk-3", "pvc-3", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, vmOperatorCacheMissText+" pvc-3")
	for _, cond := range findVolumeStatus(updated, "disk-3").PersistentVolumeClaim.Conditions {
		assert.Equal(t, vmOperatorCacheMissText+" pvc-3", cond.Message)
	}
	assertVolumeCondition(t, updated, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	assertVolumeCondition(t, updated, "disk-4", "pvc-4", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	assert.Nil(t, findVolumeStatus(updated, "disk-2"), "the entry of the detached volume must be removed")
	assert.Nil(t, findVolumeStatus(updated, "disk-2"+detachSuffix), "the entry of the detached volume must be removed")
}

func TestReconcilePreservesAttachedStatusDuringPVCVolumeIDCacheMiss(t *testing.T) {
	ctx := context.Background()
	const volumeName, pvcName, volumeID, diskUUID = "disk-1", "pvc-1", "vol-1", "disk-uuid-1"
	volumeStatus := attachedVolumeStatus(volumeName, pvcName, volumeID)
	volumeStatus.PersistentVolumeClaim.DiskUUID = diskUUID
	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: testCnsNodeVMBatchAttachmentName, Namespace: testNamespace,
			ResourceVersion: "1", Finalizers: []string{cnsoperatortypes.CNSFinalizer}},
		Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
			InstanceUUID: "test-uuid",
			Volumes:      []v1alpha1.VolumeSpec{batchVolumeSpec(volumeName, pvcName, 1)},
		},
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{VolumeStatus: []v1alpha1.VolumeStatus{volumeStatus}},
	}
	pvc := batchTestPVC(pvcName, true, cnsoperatortypes.CNSPvcFinalizer)
	pvcKey := testNamespace + "/" + pvcName
	orchestrator := &pvcLookupOrchestrator{
		volumeIDs: make(map[string]string),
		pvcNames:  map[string]string{volumeID: pvcKey},
		pvcs:      map[string]*v1.PersistentVolumeClaim{pvcKey: pvc},
	}
	usePvcLookupOrchestrator(t, orchestrator)
	stubAttachedFCDs(t, map[string]FCDBackingDetails{volumeID: batchBacking(1)})
	stubBatchAttachmentReconcileClients(t, k8sFake.NewClientset(pvc))
	r := setTestEnvironment(instance, false)
	volumeManager := &recordingVolumeManager{}
	r.volumeManager = volumeManager
	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: instance.Name, Namespace: instance.Namespace}}

	result, err := r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, time.Second, result.RequeueAfter)
	updated := &v1alpha1.CnsNodeVMBatchAttachment{}
	require.NoError(t, r.client.Get(ctx, req.NamespacedName, updated))
	ready := readyCondition(updated)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionFalse, ready.Status)
	assert.Equal(t, vmOperatorCacheMissText+" "+pvcName, ready.Message)
	assertVolumeCondition(t, updated, volumeName, pvcName, v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	attached := findVolumeStatus(updated, volumeName).PersistentVolumeClaim
	assert.Equal(t, volumeID, attached.CnsVolumeID)
	assert.Equal(t, diskUUID, attached.DiskUUID)
	assert.Empty(t, volumeManager.attachedIDs)
	assert.Empty(t, volumeManager.detachedIDs)

	// The lookup recovers while the disk is still attached to the same backing.
	orchestrator.volumeIDs[pvcKey] = volumeID
	result, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, reconcile.Result{}, result)
	require.NoError(t, r.client.Get(ctx, req.NamespacedName, updated))
	ready = readyCondition(updated)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionTrue, ready.Status)
	assertVolumeCondition(t, updated, volumeName, pvcName, v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	assert.Empty(t, volumeManager.attachedIDs, "recovering the lookup must not resubmit the already-attached disk")
	assert.Empty(t, volumeManager.detachedIDs)
}

// longAttachErrorVolumeManager fails every batch attach with an error as long as the longest
// condition message.
type longAttachErrorVolumeManager struct {
	recordingVolumeManager
}

func (m *longAttachErrorVolumeManager) BatchAttachVolumes(ctx context.Context, vm *cnsvsphere.VirtualMachine,
	requests []volumes.BatchAttachRequest) ([]volumes.BatchAttachResult, string, error) {
	return nil, "", errors.New(strings.Repeat("x", MaxConditionMessageLength))
}

// The Ready condition message is trimmed to MaxConditionMessageLength. The error of an unresolvable
// PVC must survive the trimming, as VM Operator looks for it there.
func TestReconcileKeepsUnresolvablePVCErrorInTrimmedReadyCondition(t *testing.T) {
	ctx := context.TODO()
	r, req, _ := setupUnresolvablePVCReconcile(t, &longAttachErrorVolumeManager{})

	_, err := r.Reconcile(ctx, req)
	require.NoError(t, err)

	updated := &v1alpha1.CnsNodeVMBatchAttachment{}
	require.NoError(t, r.client.Get(ctx, req.NamespacedName, updated))
	ready := readyCondition(updated)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionFalse, ready.Status)
	assert.Len(t, []rune(ready.Message), MaxConditionMessageLength, "the message must have been trimmed")
	assert.Contains(t, ready.Message, vmOperatorCacheMissText+" pvc-3")
}

// failPVCRequest returns a reactor which fails the requests for the PVC with the given name with
// an internal server error.
func failPVCRequest(name string) k8stesting.ReactionFunc {
	return func(action k8stesting.Action) (bool, runtime.Object, error) {
		if named, ok := action.(interface{ GetName() string }); !ok || named.GetName() != name {
			return false, nil, nil
		}
		return true, nil, apierrors.NewInternalError(errors.New("etcdserver: request timed out"))
	}
}

// A PVC which cannot be looked up must be neither attached nor detached, while the other volumes are.
func TestGetVolumesToAttachAndDetachSkipsUnresolvablePVCs(t *testing.T) {
	ctx := context.TODO()
	instance := v1alpha1.CnsNodeVMBatchAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: testCnsNodeVMBatchAttachmentName, Namespace: testNamespace,
			ResourceVersion: "1"},
		Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
			InstanceUUID: "test-uuid",
			Volumes: []v1alpha1.VolumeSpec{
				// pvc-1 is attached at unit number 9 and has to be moved to unit number 1, but it has
				// been deleted. As the spec still refers to it, it is not detached.
				batchVolumeSpec("disk-1", "pvc-1", 1),
				// The volumeID of pvc-3 cannot be found, although an attached disk maps back to it.
				batchVolumeSpec("disk-3", "pvc-3", 3),
				// disk-2 now refers to pvc-6, which does not exist yet.
				batchVolumeSpec("disk-2", "pvc-6", 6),
			},
		},
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				attachedVolumeStatus("disk-1", "pvc-1", "vol-1"),
				// pvc-2, pvc-5 and pvc-7 were removed from spec. pvc-2 has been deleted, and pvc-7
				// cannot be read from the API server.
				attachedVolumeStatus("disk-2", "pvc-2", "vol-2"),
				attachedVolumeStatus("disk-5", "pvc-5", "vol-5"),
				attachedVolumeStatus("disk-7", "pvc-7", "vol-7"),
				// Left behind by an earlier detach of pvc-3 with a previous backing.
				attachedVolumeStatus("disk-3"+detachSuffix, "pvc-3", "vol-3"),
			},
		},
	}
	r := setTestEnvironment(&instance, false)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/pvc-1": "vol-1", "test-ns/pvc-2": "vol-2", "test-ns/pvc-5": "vol-5",
			"test-ns/pvc-7": "vol-7"},
		pvcNames: map[string]string{"vol-1": "test-ns/pvc-1", "vol-2": "test-ns/pvc-2", "vol-3": "test-ns/pvc-3",
			"vol-5": "test-ns/pvc-5", "vol-7": "test-ns/pvc-7"},
		pvcs: map[string]*v1.PersistentVolumeClaim{
			"test-ns/pvc-3": batchTestPVC("pvc-3", true, cnsoperatortypes.CNSPvcFinalizer),
			"test-ns/pvc-5": batchTestPVC("pvc-5", true, cnsoperatortypes.CNSPvcFinalizer),
		},
	})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-1": batchBacking(9), "vol-2": batchBacking(2),
		"vol-3": batchBacking(3), "vol-5": batchBacking(5), "vol-7": batchBacking(7),
		// The PV of vol-gone was deleted after the attached volumes were listed.
		"vol-gone": batchBacking(11)})
	clientset := k8sFake.NewClientset(batchTestPVC("pvc-3", true, cnsoperatortypes.CNSPvcFinalizer))
	clientset.PrependReactor("get", "persistentvolumeclaims", failPVCRequest("pvc-7"))

	pvcsToAttach, pvcsToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	assert.Equal(t, detachPVCs(map[string]string{"pvc-2": "vol-2", "pvc-5": "vol-5"}), pvcsToDetach,
		"the volumes removed from spec must be detached, including the one whose PVC has been deleted")
	assert.Empty(t, pvcsToAttach, "pvc-1 must not be attached with its new backing as it was not detached")
	require.Error(t, volumeErr)
	assert.False(t, volumes.IsTerminalError(volumeErr))
	for _, pvc := range []string{"pvc-1", "pvc-3", "pvc-6", "pvc-7"} {
		assert.Contains(t, volumeErr.Error(), pvc)
	}
	assert.NotContains(t, volumeErr.Error(), "pvc-2")
	assert.Contains(t, volumeErr.Error(), "failed to find PVC for volumeID vol-gone in cluster",
		"a volume whose PVC disappeared must requeue the instance")

	// pvc-1 could not be read, so it is not decided yet whether its disk is detached. Its entry is not
	// renamed: it keeps showing the disk as attached (it is, with its old backing) and gets the error.
	assert.Nil(t, findVolumeStatus(&instance, "disk-1"+detachSuffix), "pvc-1's entry must not be renamed")
	assertVolumeCondition(t, &instance, "disk-1", "pvc-1", v1alpha1.ConditionDetached,
		metav1.ConditionFalse, v1alpha1.ReasonDetachFailed, "failed to find PVC obj for PVC name pvc-1")
	assertVolumeCondition(t, &instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue,
		"", "")
	// pvc-2 is being detached, and the failed attach of pvc-6 is recorded in a separate entry under
	// the volume name disk-2, which pvc-2 had.
	assert.NotNil(t, findVolumeStatus(&instance, "disk-2"+detachSuffix))
	assertVolumeCondition(t, &instance, "disk-2", "pvc-6", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, "failed to find volumeID for PVC pvc-6")
	// pvc-3 failed to attach, and its earlier detaching entry is not removed as stale.
	assertVolumeCondition(t, &instance, "disk-3", "pvc-3", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, "failed to find volumeID for PVC pvc-3")
	assert.NotNil(t, findVolumeStatus(&instance, "disk-3"+detachSuffix))
	pvc3, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-3", metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, pvcHasUsedByAnnotaion(ctx, pvc3), "the PVC protection of pvc-3 must not be removed")
	// pvc-5 is being detached. pvc-7 could not be read, so its entry is not renamed, and gets the error.
	assert.NotNil(t, findVolumeStatus(&instance, "disk-5"+detachSuffix))
	assert.Nil(t, findVolumeStatus(&instance, "disk-7"+detachSuffix))
	assertVolumeCondition(t, &instance, "disk-7", "pvc-7", v1alpha1.ConditionDetached,
		metav1.ConditionFalse, v1alpha1.ReasonDetachFailed, "failed to find PVC obj for PVC name pvc-7")
}

// A PVC that is already attached keeps its Attached=True status when its volumeID cannot be found for
// a while, and is not attached again once its volumeID can be found. A PVC not yet attached is
// still marked as failed to attach. The errors of both are reported.
func TestGetVolumesToAttachAndDetachKeepsAttachedStatusOfUnresolvablePVC(t *testing.T) {
	ctx := context.TODO()
	instance := v1alpha1.CnsNodeVMBatchAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: testCnsNodeVMBatchAttachmentName, Namespace: testNamespace,
			ResourceVersion: "1"},
		Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
			InstanceUUID: "test-uuid",
			Volumes: []v1alpha1.VolumeSpec{
				batchVolumeSpec("disk-1", "pvc-1", 1),
				batchVolumeSpec("disk-2", "pvc-2", 2),
			},
		},
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				attachedVolumeStatus("disk-1", "pvc-1", "vol-1"),
			},
		},
	}
	r := setTestEnvironment(&instance, false)
	// The volumeIDs of pvc-1 and pvc-2 cannot be found, but the attached disk of pvc-1 maps back to it.
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{},
		pvcNames:  map[string]string{"vol-1": "test-ns/pvc-1"},
	})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-1": batchBacking(1)})
	clientset := k8sFake.NewClientset(batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer))

	pvcsToAttach, pvcsToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	assert.Empty(t, pvcsToAttach)
	assert.Empty(t, pvcsToDetach, "the attached volume of pvc-1 must not be detached")
	require.Error(t, volumeErr)
	assert.Contains(t, volumeErr.Error(), vmOperatorCacheMissText+" pvc-1",
		"the error of an attached PVC must still be reported")
	assert.Contains(t, volumeErr.Error(), vmOperatorCacheMissText+" pvc-2")
	assertVolumeCondition(t, &instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue,
		"", "")
	assertVolumeCondition(t, &instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, vmOperatorCacheMissText+" pvc-2")

	// Once the volumeID of pvc-1 can be found again, its volume is not attached again.
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/pvc-1": "vol-1"},
		pvcNames:  map[string]string{"vol-1": "test-ns/pvc-1"},
	})
	pvcsToAttach, pvcsToDetach, _, _, err = getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	assert.Empty(t, pvcsToDetach)
	assert.NotContains(t, pvcsToAttach, "pvc-1", "the attached volume of pvc-1 must not be attached again")
}

// When the PVC object of a volume to detach is not in the informer cache, the API server is checked.
// A PVC found there is handled as usual. The volume of a deleted PVC is detached unless the spec
// still refers to it.
func TestGetVolumesToDetachFromInstanceWhenPVCIsNotInCache(t *testing.T) {
	ctx := context.TODO()
	tests := []struct {
		name string
		// volumeInSpec is set if the volume is in spec with another backing.
		volumeInSpec   bool
		apiPVC         *v1.PersistentVolumeClaim
		apiFails       bool
		wantDetach     bool
		wantUnresolved bool
	}{
		{name: "PVC on API server used by the VM is detached", apiPVC: batchTestPVC("pvc-x", true),
			wantDetach: true},
		{name: "PVC on API server attached via CnsNodeVmAttachment is not detached",
			apiPVC: batchTestPVC("pvc-x", false, cnsoperatortypes.CNSPvcFinalizer)},
		{name: "volume of deleted PVC is detached", wantDetach: true},
		{name: "volume of deleted PVC in spec is not detached", volumeInSpec: true, wantUnresolved: true},
		{name: "PVC which cannot be read from API server is not detached", apiFails: true, wantUnresolved: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			instance := setupTestCnsNodeVMBatchAttachment()
			usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{pvcNames: map[string]string{"vol-x": "test-ns/pvc-x"}})
			clientset := k8sFake.NewClientset()
			if tt.apiPVC != nil {
				clientset = k8sFake.NewClientset(tt.apiPVC)
			}
			if tt.apiFails {
				clientset.PrependReactor("get", "persistentvolumeclaims", failPVCRequest("pvc-x"))
			}
			volumeIdsInSpec := map[string]FCDBackingDetails{}
			if tt.volumeInSpec {
				volumeIdsInSpec["vol-x"] = batchBacking(1)
			}

			detach := getVolumesToDetachFromInstance(ctx, &instance, clientset,
				map[string]FCDBackingDetails{"vol-x": batchBacking(2)}, volumeIdsInSpec, nil)
			pvcsToDetach, unresolved := detach.volumesToDetach, detach.pvcsNotDetached
			if tt.wantDetach {
				assert.Equal(t, detachPVCs(map[string]string{"pvc-x": "vol-x"}), pvcsToDetach)
			} else {
				assert.Empty(t, pvcsToDetach)
			}
			if tt.wantUnresolved {
				assert.Contains(t, unresolved, "pvc-x")
			} else {
				assert.Empty(t, unresolved)
			}
			assert.Empty(t, detach.unknownVolumes)
		})
	}
}

// An attached volume whose PVC can no longer be found, as its PV was deleted after the volumes were
// listed, must not be detached. It must be reported, so that the instance is requeued to look at it
// again, and the other volumes must still be detached.
func TestGetVolumesToDetachFromInstanceReportsVolumeWithoutPVC(t *testing.T) {
	instance := setupTestCnsNodeVMBatchAttachment()
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		pvcNames: map[string]string{"vol-5": "test-ns/pvc-5"},
		pvcs:     map[string]*v1.PersistentVolumeClaim{"test-ns/pvc-5": batchTestPVC("pvc-5", true)},
	})

	detach := getVolumesToDetachFromInstance(context.TODO(), &instance, k8sFake.NewClientset(),
		map[string]FCDBackingDetails{"vol-5": batchBacking(5), "vol-gone": batchBacking(6)}, nil, nil)
	pvcsToDetach, unresolved := detach.volumesToDetach, detach.pvcsNotDetached
	assert.Equal(t, detachPVCs(map[string]string{"pvc-5": "vol-5"}), pvcsToDetach)
	assert.Empty(t, unresolved)
	require.Contains(t, detach.unknownVolumes, "vol-gone")
	assert.EqualError(t, detach.unknownVolumes["vol-gone"], "failed to find PVC for volumeID vol-gone in cluster")
}

// When the finalizer of the PVC of a stale status entry cannot be removed, the other volumes must
// still be attached and detached. The entry is kept with the error, so that removing the finalizer
// is retried.
// The stale entry of a PVC that is still in spec is removed without removing the PVC's finalizer,
// as the PVC is still used by the VM. So that PVC is attached again.
func TestGetVolumesToAttachAndDetachContinuesWhenStaleEntryCleanupFails(t *testing.T) {
	ctx := context.TODO()
	instance := v1alpha1.CnsNodeVMBatchAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: testCnsNodeVMBatchAttachmentName, Namespace: testNamespace,
			ResourceVersion: "1"},
		Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
			InstanceUUID: "test-uuid",
			Volumes: []v1alpha1.VolumeSpec{
				batchVolumeSpec("disk-4", "pvc-4", 4),
				// pvc-8 was detached to change its backing, and its detaching entry is left behind.
				batchVolumeSpec("disk-8", "pvc-8", 8),
			},
		},
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				// pvc-5 was removed from spec.
				attachedVolumeStatus("disk-5", "pvc-5", "vol-5"),
				attachedVolumeStatus("disk-8"+detachSuffix, "pvc-8", "vol-8"),
				// pvc-9 was detached, but its entry could not be removed.
				attachedVolumeStatus("disk-9", "pvc-9", "vol-9"),
				// pvc-10 was detached, but its finalizer could not be removed.
				attachedVolumeStatus("disk-10", "pvc-10", "vol-10"),
			},
		},
	}
	r := setTestEnvironment(&instance, false)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/pvc-4": "vol-4", "test-ns/pvc-5": "vol-5", "test-ns/pvc-8": "vol-8"},
		pvcNames:  map[string]string{"vol-5": "test-ns/pvc-5"},
		pvcs: map[string]*v1.PersistentVolumeClaim{
			"test-ns/pvc-5": batchTestPVC("pvc-5", true, cnsoperatortypes.CNSPvcFinalizer),
			"test-ns/pvc-8": batchTestPVC("pvc-8", true, cnsoperatortypes.CNSPvcFinalizer),
		},
	})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-5": batchBacking(5)})
	clientset := k8sFake.NewClientset(batchTestPVC("pvc-8", true, cnsoperatortypes.CNSPvcFinalizer),
		batchTestPVC("pvc-10", true, cnsoperatortypes.CNSPvcFinalizer))
	clientset.PrependReactor("patch", "persistentvolumeclaims", failPVCRequest("pvc-10"))

	pvcsToAttach, pvcsToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err, "a failed stale entry cleanup must not fail the whole reconcile")
	assert.Equal(t, detachPVCs(map[string]string{"pvc-5": "vol-5"}), pvcsToDetach)
	assert.Equal(t, map[string]string{"pvc-4": "vol-4", "pvc-8": "vol-8"}, pvcsToAttach)
	require.Error(t, volumeErr)
	assert.False(t, volumes.IsTerminalError(volumeErr))
	assert.Contains(t, volumeErr.Error(), "from PVC pvc-10")
	assert.NotContains(t, volumeErr.Error(), "pvc-8")

	assertVolumeCondition(t, &instance, "disk-10", "pvc-10", v1alpha1.ConditionDetached,
		metav1.ConditionFalse, v1alpha1.ReasonDetachFailed, "failed to remove finalizer")
	assert.Nil(t, findVolumeStatus(&instance, "disk-8"+detachSuffix),
		"the detaching entry of pvc-8 must be removed, as pvc-8 is in spec under disk-8")
	pvc8, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-8", metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, pvcHasUsedByAnnotaion(ctx, pvc8), "the PVC protection of pvc-8 must not be removed")
	assert.Contains(t, pvc8.Finalizers, cnsoperatortypes.CNSPvcFinalizer)
	assert.Nil(t, findVolumeStatus(&instance, "disk-9"), "the stale entry of pvc-9 must still be removed")
	assert.NotNil(t, findVolumeStatus(&instance, "disk-5"+detachSuffix))
}

// A stale status entry whose PVC is still in spec under another volume name is removed by itself,
// and the PVC keeps its finalizer and its other entries. Its attached volume is not attached again.
func TestRemoveStaleEntryOfRenamedVolumeKeepsPVCProtection(t *testing.T) {
	ctx := context.TODO()
	instance := v1alpha1.CnsNodeVMBatchAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: testCnsNodeVMBatchAttachmentName, Namespace: testNamespace,
			ResourceVersion: "1"},
		Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
			InstanceUUID: "test-uuid",
			// The volume disk-a of pvc-1 was renamed to disk-b, with the same backing.
			Volumes: []v1alpha1.VolumeSpec{batchVolumeSpec("disk-b", "pvc-1", 1)},
		},
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				attachedVolumeStatus("disk-a", "pvc-1", "vol-1"),
				attachedVolumeStatus("disk-b", "pvc-1", "vol-1"),
			},
		},
	}
	r := setTestEnvironment(&instance, false)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/pvc-1": "vol-1"},
		pvcNames:  map[string]string{"vol-1": "test-ns/pvc-1"},
	})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-1": batchBacking(1)})
	clientset := k8sFake.NewClientset(batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer))

	pvcsToAttach, pvcsToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	require.NoError(t, volumeErr)
	assert.Empty(t, pvcsToDetach)
	assert.Empty(t, pvcsToAttach, "the attached volume of pvc-1 must not be attached again")
	assert.Nil(t, findVolumeStatus(&instance, "disk-a"), "the entry under the old volume name must be removed")
	assertVolumeCondition(t, &instance, "disk-b", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	pvc1, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-1", metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, pvcHasUsedByAnnotaion(ctx, pvc1), "the PVC protection of pvc-1 must not be removed")
	assert.Contains(t, pvc1.Finalizers, cnsoperatortypes.CNSPvcFinalizer)
}

// After a restart, the PV of a volume removed from spec may not be in CSI's volumeID-to-PVC cache
// yet, so the attached volume is not listed in attachedFCDs. Its status entry must be kept, and its
// PVC must keep its protection, as the volume is still attached. The instance is requeued.
func TestRemoveStaleEntriesKeepsEntryOfAttachedVolumeWithoutPV(t *testing.T) {
	ctx := context.TODO()
	instance := v1alpha1.CnsNodeVMBatchAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: testCnsNodeVMBatchAttachmentName, Namespace: testNamespace,
			ResourceVersion: "1"},
		Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
			InstanceUUID: "test-uuid",
			Volumes:      []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "pvc-1", 1)},
		},
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				attachedVolumeStatus("disk-1", "pvc-1", "vol-1"),
				// pvc-2 was removed from spec, and vol-2 is still attached.
				attachedVolumeStatus("disk-2", "pvc-2", "vol-2"),
				// pvc-3 was removed from spec, and vol-3 has been detached. pvc-3 has been deleted since.
				attachedVolumeStatus("disk-3", "pvc-3", "vol-3"),
			},
		},
	}
	r := setTestEnvironment(&instance, false)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/pvc-1": "vol-1"},
		pvcNames:  map[string]string{"vol-1": "test-ns/pvc-1"},
	})
	stubAttachedFCDsWithUnmapped(t, map[string]FCDBackingDetails{"vol-1": batchBacking(1)},
		map[string]bool{"vol-2": true})
	pvc2Obj := batchTestPVC("pvc-2", true, cnsoperatortypes.CNSPvcFinalizer)
	pvc2Obj.UID = "uid-2"
	clientset := k8sFake.NewClientset(batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer),
		pvc2Obj, batchTestPV("pv-2", "vol-2", "pvc-2", "uid-2", v1.VolumeBound))

	pvcsToAttach, pvcsToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	assert.Empty(t, pvcsToDetach)
	assert.Empty(t, pvcsToAttach)
	require.Error(t, volumeErr, "the instance must be requeued to look at vol-2 again")
	assert.Contains(t, volumeErr.Error(), "volume vol-2 is still attached")

	assertVolumeCondition(t, &instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	pvc2, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "pvc-2", metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, pvcHasUsedByAnnotaion(ctx, pvc2), "the PVC protection of pvc-2 must not be removed")
	assert.Contains(t, pvc2.Finalizers, cnsoperatortypes.CNSPvcFinalizer)
	assert.Nil(t, findVolumeStatus(&instance, "disk-3"), "the stale entry of the detached pvc-3 must be removed")
}

// A PVC whose object cannot be found must be left out of the batch attach, and the other volumes
// must still be attached.
func TestProcessBatchAttachSkipsPVCWhoseObjectIsNotFound(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "pvc-1", 1),
		batchVolumeSpec("disk-2", "pvc-2", 2)}
	instance.Status.VolumeStatus = nil
	r := setTestEnvironment(&instance, false)
	volumeManager := &recordingVolumeManager{}
	r.volumeManager = volumeManager
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		pvcs: map[string]*v1.PersistentVolumeClaim{"test-ns/pvc-1": batchTestPVC("pvc-1", false)},
	})
	clientset := k8sFake.NewClientset(bindPVCs(t, map[string]string{"pvc-1": "vol-1"},
		batchTestPVC("pvc-1", false, cnsoperatortypes.CNSPvcFinalizer))...)

	err := r.processBatchAttach(ctx, clientset, testVM(), &instance,
		map[string]string{"pvc-1": "vol-1", "pvc-2": "vol-2"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), `failed to find the PVC object "pvc-2"`)
	assert.Equal(t, []string{"vol-1"}, volumeManager.attachedIDs)
	assertVolumeCondition(t, &instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	assertVolumeCondition(t, &instance, "disk-2", "pvc-2", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, `failed to find the PVC object "pvc-2"`)

	// When no PVC object is found, CNS is not called at all.
	volumeManager.attachedIDs = nil
	err = r.processBatchAttach(ctx, clientset, testVM(), &instance, map[string]string{"pvc-2": "vol-2"})
	require.Error(t, err)
	assert.Empty(t, volumeManager.attachedIDs)
}

// swappedVolumeNameInstance returns an instance whose volume disk-2 was moved from pvc-old, whose
// attach failed earlier, to pvc-new, which is not bound yet.
func swappedVolumeNameInstance() v1alpha1.CnsNodeVMBatchAttachment {
	oldEntry := attachedVolumeStatus("disk-2", "pvc-old", "vol-old")
	oldEntry.PersistentVolumeClaim.Conditions = []metav1.Condition{{Type: v1alpha1.ConditionAttached,
		Status: metav1.ConditionFalse, Reason: v1alpha1.ReasonAttachFailed, Message: "some CNS error",
		LastTransitionTime: metav1.Now()}}
	return v1alpha1.CnsNodeVMBatchAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: testCnsNodeVMBatchAttachmentName, Namespace: testNamespace,
			ResourceVersion: "1"},
		Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
			InstanceUUID: "test-uuid",
			Volumes:      []v1alpha1.VolumeSpec{batchVolumeSpec("disk-2", "pvc-new", 2)},
		},
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{oldEntry},
		},
	}
}

// When spec uses a volume name for another PVC, the entry of the previous PVC under that name is
// cleaned up as stale, and the new PVC gets a new entry, without the volumeID and conditions of the
// previous PVC.
func TestStaleEntryOfPreviousPVCOfVolumeNameIsRemoved(t *testing.T) {
	ctx := context.TODO()
	instance := swappedVolumeNameInstance()
	r := setTestEnvironment(&instance, false)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{})
	// pvc-old has been deleted, so removing its finalizer has nothing to do.
	clientset := k8sFake.NewClientset()

	pvcsToAttach, pvcsToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	assert.Empty(t, pvcsToAttach)
	assert.Empty(t, pvcsToDetach)
	require.Error(t, volumeErr)
	assert.Contains(t, volumeErr.Error(), vmOperatorCacheMissText+" pvc-new")

	require.Len(t, instance.Status.VolumeStatus, 1, "the entry of pvc-old must be removed")
	entry := findVolumeStatus(&instance, "disk-2")
	require.NotNil(t, entry)
	assert.Equal(t, "pvc-new", entry.PersistentVolumeClaim.ClaimName)
	assert.Empty(t, entry.PersistentVolumeClaim.CnsVolumeID, "the volumeID of pvc-old must not be kept")
	require.Len(t, entry.PersistentVolumeClaim.Conditions, 1)
	assertVolumeCondition(t, &instance, "disk-2", "pvc-new", v1alpha1.ConditionAttached, metav1.ConditionFalse,
		v1alpha1.ReasonAttachFailed, vmOperatorCacheMissText+" pvc-new")
}

// When the entry of the previous PVC of a volume name must be kept, as the finalizer of that PVC
// could not be removed, it is moved aside as a detaching entry instead of being rewritten for the
// new PVC. So removing the finalizer is retried on the next reconcile.
func TestKeptEntryOfPreviousPVCOfVolumeNameIsMovedAside(t *testing.T) {
	ctx := context.TODO()
	instance := swappedVolumeNameInstance()
	r := setTestEnvironment(&instance, false)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{})
	clientset := k8sFake.NewClientset(batchTestPVC("pvc-old", true, cnsoperatortypes.CNSPvcFinalizer))
	clientset.PrependReactor("patch", "persistentvolumeclaims", failPVCRequest("pvc-old"))

	_, _, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(), clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	require.Error(t, volumeErr)
	assert.Contains(t, volumeErr.Error(), "from PVC pvc-old")
	assert.Contains(t, volumeErr.Error(), vmOperatorCacheMissText+" pvc-new")

	require.Len(t, instance.Status.VolumeStatus, 2)
	assertVolumeCondition(t, &instance, "disk-2"+detachSuffix, "pvc-old", v1alpha1.ConditionDetached,
		metav1.ConditionFalse, v1alpha1.ReasonDetachFailed, "failed to remove finalizer")
	assert.Equal(t, "vol-old", findVolumeStatus(&instance, "disk-2"+detachSuffix).PersistentVolumeClaim.CnsVolumeID)
	entry := findVolumeStatus(&instance, "disk-2")
	require.NotNil(t, entry)
	assert.Equal(t, "pvc-new", entry.PersistentVolumeClaim.ClaimName)
	assert.Empty(t, entry.PersistentVolumeClaim.CnsVolumeID)
	require.Len(t, entry.PersistentVolumeClaim.Conditions, 1)
}

// An entry moved aside gets the detaching name of its volume name ("<volumeName>:detaching"). If that
// is already used, the name is also qualified with its PVC ("<volumeName>:<pvc>:detaching"). If that
// is used as well, a number is added ("<volumeName>:<pvc>:<n>:detaching", with n = 1, 2, ...).
func TestDetachingEntryName(t *testing.T) {
	instance := &v1alpha1.CnsNodeVMBatchAttachment{}
	assert.Equal(t, "disk-2"+detachSuffix, detachingEntryName(instance, "disk-2", "pvc-old"))

	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-2"+detachSuffix, "pvc-x", "")}
	assert.Equal(t, "disk-2:pvc-old"+detachSuffix, detachingEntryName(instance, "disk-2", "pvc-old"))

	instance.Status.VolumeStatus = append(instance.Status.VolumeStatus,
		attachedVolumeStatus("disk-2:pvc-old"+detachSuffix, "pvc-old", "vol-1"))
	assert.Equal(t, "disk-2:pvc-old:1"+detachSuffix, detachingEntryName(instance, "disk-2", "pvc-old"))

	instance.Status.VolumeStatus = append(instance.Status.VolumeStatus,
		attachedVolumeStatus("disk-2:pvc-old:1"+detachSuffix, "pvc-old", "vol-2"))
	assert.Equal(t, "disk-2:pvc-old:2"+detachSuffix, detachingEntryName(instance, "disk-2", "pvc-old"))
}

// Two volumes of the same PVC name are detached in the same reconcile: vol-old, of a deleted PVC
// data, and vol-new, of the new PVC data, which was removed from spec too. Both are detached, as the
// volumes to detach are keyed by volumeID. Only vol-new cleans up data, as data is not the PVC of
// vol-old. Each entry is renamed to a detaching entry of its own volume.
func TestTwoVolumesOfSamePVCNameAreBothDetached(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = nil
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{
		attachedVolumeStatus("disk-1", "data", "vol-old"),
		attachedVolumeStatus("disk-2", "data", "vol-new"),
	}
	r := setTestEnvironment(&instance, false)
	newPVC := boundPVC("data", "pv-new", true, cnsoperatortypes.CNSPvcFinalizer)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/data": "vol-new"},
		pvcNames:  map[string]string{"vol-new": "test-ns/data", "vol-old": "test-ns/data"},
		pvcs:      map[string]*v1.PersistentVolumeClaim{"test-ns/data": newPVC},
		pvNames:   map[string]string{"vol-new": "pv-new", "vol-old": "pv-old"},
	})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-old": batchBacking(1), "vol-new": batchBacking(2)})
	clientset := k8sFake.NewClientset(newPVC.DeepCopy())

	_, volumesToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	require.NoError(t, volumeErr)
	assert.Equal(t, map[string]volumeToDetach{
		"vol-old": {pvc: "data"},
		"vol-new": {pvc: "data", cleanUpPVC: true},
	}, volumesToDetach)

	names := make(map[string]string)
	for _, e := range instance.Status.VolumeStatus {
		names[e.PersistentVolumeClaim.CnsVolumeID] = e.Name
	}
	assert.Equal(t, map[string]string{"vol-old": "disk-1" + detachSuffix, "vol-new": "disk-2" + detachSuffix}, names)
}

// A disk on the VM whose PVC is in another namespace was not attached by the instance, which attaches
// only the PVCs of its own namespace. It is not detached, even if its PVC has been deleted, and the
// PVC with the same name in the namespace of the instance is not touched.
func TestGetVolumesToAttachAndDetachIgnoresVolumeOfPVCInOtherNamespace(t *testing.T) {
	ctx := context.TODO()
	instance := v1alpha1.CnsNodeVMBatchAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: testCnsNodeVMBatchAttachmentName, Namespace: testNamespace,
			ResourceVersion: "1"},
		Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
			InstanceUUID: "test-uuid",
			Volumes:      []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "data", 1)},
		},
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-1", "data", "vol-1")},
		},
	}
	r := setTestEnvironment(&instance, false)
	// vol-other belongs to the PVC other-ns/data, which has been deleted.
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/data": "vol-1"},
		pvcNames:  map[string]string{"vol-1": "test-ns/data", "vol-other": "other-ns/data"},
		pvcs: map[string]*v1.PersistentVolumeClaim{
			"test-ns/data": batchTestPVC("data", true, cnsoperatortypes.CNSPvcFinalizer),
		},
	})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-1": batchBacking(1), "vol-other": batchBacking(2)})
	clientset := k8sFake.NewClientset(batchTestPVC("data", true, cnsoperatortypes.CNSPvcFinalizer))

	pvcsToAttach, pvcsToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	require.NoError(t, volumeErr)
	assert.Empty(t, pvcsToDetach, "the volume of the PVC in another namespace must not be detached")
	assert.Empty(t, pvcsToAttach)
	assertVolumeCondition(t, &instance, "disk-1", "data", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	data, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "data", metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, pvcHasUsedByAnnotaion(ctx, data), "the PVC protection of test-ns/data must not be removed")
	assert.Contains(t, data.Finalizers, cnsoperatortypes.CNSPvcFinalizer)
}

// When the instance is deleted, only the volumes of the PVCs in its namespace are detached.
func TestGetAllPvcsAttachedToVMSkipsPVCsInOtherNamespaces(t *testing.T) {
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		pvcNames: map[string]string{"vol-1": "test-ns/data", "vol-other": "other-ns/other"},
	})
	got := getAllPvcsAttachedToVM(context.Background(),
		map[string]FCDBackingDetails{"vol-1": {}, "vol-other": {}}, testNamespace)
	assert.Equal(t, detachPVCs(map[string]string{"data": "vol-1"}), got)
}

// If two attached volumes map to the same PVC name, for example the volume of a deleted PVC and the
// volume of a new PVC with the same name, both are detached without cleaning up the PVC, so that
// neither of them updates the PVC before both are detached.
func TestGetAllPvcsAttachedToVMDetachesVolumesOfSamePVCName(t *testing.T) {
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		pvcNames: map[string]string{"vol-new": "test-ns/data", "vol-old": "test-ns/data", "vol-1": "test-ns/other"},
	})
	got := getAllPvcsAttachedToVM(context.Background(),
		map[string]FCDBackingDetails{"vol-old": {}, "vol-new": {}, "vol-1": {}}, testNamespace)
	assert.Equal(t, map[string]volumeToDetach{
		"vol-1":   {pvc: "other", cleanUpPVC: true},
		"vol-new": {pvc: "data"},
		"vol-old": {pvc: "data"},
	}, got)
}

// When the instance is deleted and two attached volumes map to the same PVC name, the PVC keeps its
// protection if one of the detaches fails.
func TestReconcileWithDeletionTimestampKeepsProtectionOfPVCOfTwoVolumes(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = nil
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-1", "data", "zzz-new")}
	instance.Finalizers = []string{cnsoperatortypes.CNSFinalizer}
	r := setTestEnvironment(&instance, false)
	r.volumeManager = &terminalFaultMockVolumeManager{failedIDs: map[string]bool{"zzz-new": true}}
	newPVC := boundPVC("data", "pv-new", true, cnsoperatortypes.CNSPvcFinalizer)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/data": "zzz-new"},
		pvcNames:  map[string]string{"zzz-new": "test-ns/data", "aaa-old": "test-ns/data"},
		pvcs:      map[string]*v1.PersistentVolumeClaim{"test-ns/data": newPVC},
		// The PV of aaa-old is not known, so it cannot be told that data is bound to another volume.
		pvNames: map[string]string{"zzz-new": "pv-new"},
	})
	clientset := k8sFake.NewClientset(newPVC.DeepCopy())
	volumesToDetach := getAllPvcsAttachedToVM(ctx,
		map[string]FCDBackingDetails{"aaa-old": {}, "zzz-new": {}}, testNamespace)

	err := r.reconcileInstanceWithDeletionTimestamp(ctx, clientset, &instance, volumesToDetach, nil, testVM())
	require.Error(t, err)
	assert.Contains(t, instance.Finalizers, cnsoperatortypes.CNSFinalizer)
	data, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "data", metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, pvcHasUsedByAnnotaion(ctx, data), "data must keep its protection while zzz-new is attached")
	assert.Contains(t, data.Finalizers, cnsoperatortypes.CNSPvcFinalizer)
}

// boundPVC returns batchTestPVC bound to the PV pvName.
func boundPVC(name, pvName string, usedBy bool, finalizers ...string) *v1.PersistentVolumeClaim {
	pvc := batchTestPVC(name, usedBy, finalizers...)
	pvc.Spec.VolumeName = pvName
	return pvc
}

// The PVC data of vol-old was deleted while vol-old was attached, and a new PVC data, bound to
// vol-new, was attached while vol-old was not known yet, for example after a restart. Once vol-old
// is known, it is detached, but the new PVC keeps its protection and its status entry, as it is not
// the PVC of vol-old.
func TestDetachOfVolumeOfPreviousPVCWithSameNameKeepsNewPVC(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "data", 1)}
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-1", "data", "vol-new")}
	r := setTestEnvironment(&instance, false)
	r.volumeManager = &terminalFaultMockVolumeManager{}
	newPVC := boundPVC("data", "pv-new", true, cnsoperatortypes.CNSPvcFinalizer)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/data": "vol-new"},
		pvcNames:  map[string]string{"vol-new": "test-ns/data", "vol-old": "test-ns/data"},
		pvcs:      map[string]*v1.PersistentVolumeClaim{"test-ns/data": newPVC},
		pvNames:   map[string]string{"vol-new": "pv-new", "vol-old": "pv-old"},
	})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-new": batchBacking(1), "vol-old": batchBacking(2)})
	clientset := k8sFake.NewClientset(newPVC.DeepCopy())

	pvcsToAttach, pvcsToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	require.NoError(t, volumeErr)
	assert.Equal(t, map[string]volumeToDetach{"vol-old": {pvc: "data"}}, pvcsToDetach)
	assert.Empty(t, pvcsToAttach, "vol-new must not be attached again")
	assertVolumeCondition(t, &instance, "disk-1", "data", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	assert.Equal(t, "vol-new", findVolumeStatus(&instance, "disk-1").PersistentVolumeClaim.CnsVolumeID,
		"the entry of vol-new must not be renamed")
	detaching := findVolumeStatus(&instance, "disk-1"+detachSuffix)
	require.NotNil(t, detaching, "vol-old must get its own detaching entry")
	assert.Equal(t, "vol-old", detaching.PersistentVolumeClaim.CnsVolumeID)

	err = r.reconcileInstanceWithoutDeletionTimestamp(ctx, clientset, &instance, pvcsToDetach, pvcsToAttach, nil, testVM())
	require.NoError(t, err)
	assert.Nil(t, findVolumeStatus(&instance, "disk-1"+detachSuffix), "the entry of vol-old must be removed")
	assertVolumeCondition(t, &instance, "disk-1", "data", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	data, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "data", metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, pvcHasUsedByAnnotaion(ctx, data), "the PVC protection of the new PVC must not be removed")
	assert.Contains(t, data.Finalizers, cnsoperatortypes.CNSPvcFinalizer)
}

// When the new PVC with the name of a deleted PVC is not attached yet, the volume of the deleted PVC
// is detached and the volume of the new PVC is attached, as before.
func TestVolumeOfPreviousPVCWithSameNameIsReplacedByVolumeOfNewPVC(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "data", 1)}
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-1", "data", "vol-old")}
	r := setTestEnvironment(&instance, false)
	newPVC := boundPVC("data", "pv-new", false)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/data": "vol-new"},
		pvcNames:  map[string]string{"vol-new": "test-ns/data", "vol-old": "test-ns/data"},
		pvcs:      map[string]*v1.PersistentVolumeClaim{"test-ns/data": newPVC},
		pvNames:   map[string]string{"vol-new": "pv-new", "vol-old": "pv-old"},
	})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-old": batchBacking(1)})
	clientset := k8sFake.NewClientset(newPVC.DeepCopy())

	pvcsToAttach, pvcsToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	require.NoError(t, volumeErr)
	assert.Equal(t, map[string]volumeToDetach{"vol-old": {pvc: "data"}}, pvcsToDetach)
	assert.Equal(t, map[string]string{"data": "vol-new"}, pvcsToAttach)
	detaching := findVolumeStatus(&instance, "disk-1"+detachSuffix)
	require.NotNil(t, detaching, "the entry of vol-old must be renamed")
	assert.Equal(t, "vol-old", detaching.PersistentVolumeClaim.CnsVolumeID)
}

// A Detached condition recorded by PVC name goes to the detaching entry of the PVC, not to its
// other entry.
func TestUpdateInstanceVolumeStatusRecordsDetachErrorInDetachingEntry(t *testing.T) {
	instance := &v1alpha1.CnsNodeVMBatchAttachment{Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
		VolumeStatus: []v1alpha1.VolumeStatus{
			attachedVolumeStatus("disk-1", "data", "vol-new"),
			attachedVolumeStatus("disk-1"+detachSuffix, "data", "vol-old"),
		},
	}}
	updateInstanceVolumeStatus(context.TODO(), instance, "", "data", "", "", errors.New("detach failed"),
		v1alpha1.ConditionDetached, v1alpha1.ReasonDetachFailed)
	assertVolumeCondition(t, instance, "disk-1"+detachSuffix, "data", v1alpha1.ConditionDetached,
		metav1.ConditionFalse, v1alpha1.ReasonDetachFailed, "detach failed")
	assert.Nil(t, findVolumeDetachedCondition(*findVolumeStatus(instance, "disk-1")),
		"the entry of vol-new must not get the detach error")
}

// Whether a PVC in spec is missing or failed in status is decided from its entry, not from a
// detaching entry of another volume of the PVC.
func TestGetVolumesToAttachIgnoresDetachingEntries(t *testing.T) {
	failedOldEntry := attachedVolumeStatus("disk-1"+detachSuffix, "data", "vol-old")
	failedOldEntry.PersistentVolumeClaim.Conditions = []metav1.Condition{{Type: v1alpha1.ConditionAttached,
		Status: metav1.ConditionFalse, Reason: v1alpha1.ReasonAttachFailed, Message: "old error",
		LastTransitionTime: metav1.Now()}}
	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
			Volumes: []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "data", 1)},
		},
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{VolumeStatus: []v1alpha1.VolumeStatus{
			attachedVolumeStatus("disk-1", "data", "vol-new"),
			failedOldEntry,
		}},
	}
	got := getVolumesToAttach(context.TODO(), instance,
		map[string]FCDBackingDetails{"vol-new": batchBacking(1)},
		map[string]FCDBackingDetails{"vol-new": batchBacking(1)},
		map[string]string{"data": "vol-new"})
	assert.Empty(t, got, "an attached volume must not be attached again because of a detaching entry")
}

// The PVC data of vol-old was deleted while vol-old was attached, and a new PVC data, bound to
// vol-new, is used by another VM. vol-old is detached, as the new PVC, which has no usedby annotation
// of this VM, tells nothing about vol-old.
func TestVolumeOfPreviousPVCWithSameNameIsDetachedWhenNewPVCIsNotUsedByVM(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = nil
	instance.Status.VolumeStatus = nil
	r := setTestEnvironment(&instance, false)
	newPVC := boundPVC("data", "pv-new", false, cnsoperatortypes.CNSPvcFinalizer)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/data": "vol-new"},
		pvcNames:  map[string]string{"vol-new": "test-ns/data", "vol-old": "test-ns/data"},
		pvcs:      map[string]*v1.PersistentVolumeClaim{"test-ns/data": newPVC},
		pvNames:   map[string]string{"vol-new": "pv-new", "vol-old": "pv-old"},
	})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-old": batchBacking(2)})
	clientset := k8sFake.NewClientset(newPVC.DeepCopy())

	pvcsToAttach, pvcsToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	require.NoError(t, volumeErr)
	assert.Empty(t, pvcsToAttach)
	assert.Equal(t, map[string]volumeToDetach{"vol-old": {pvc: "data"}}, pvcsToDetach)
}

// When the instance is deleted, the FCDs attached to the VM for which no PVC is known, for example
// right after a restart, are detached too, by volume ID, but only if they belong to the instance:
// its status records the volume, or the PV of the volume is claimed by a PVC in its namespace.
// Other FCDs, such as disks of other namespaces or disks with no PV, are left attached.
func TestGetVolumesToAttachAndDetachOnDeletionDetachesUnmappedVolumes(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     []v1alpha1.VolumeStatus
		objects    []runtime.Object
		pvNames    map[string]string
		wantDetach bool
	}{
		{
			name:       "recorded in status, cold cache and no PV",
			status:     []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-2", "data-2", "vol-unmapped")},
			pvNames:    map[string]string{},
			wantDetach: true,
		},
		{
			name:       "PV claimed by a PVC in the namespace of the instance",
			objects:    []runtime.Object{batchTestPV("pv-u", "vol-unmapped", "other", "uid-u", v1.VolumeBound)},
			pvNames:    map[string]string{"vol-unmapped": "pv-u"},
			wantDetach: true,
		},
		{
			name:       "PV not in the PV name cache, found by listing",
			objects:    []runtime.Object{batchTestPV("pv-u", "vol-unmapped", "other", "uid-u", v1.VolumeReleased)},
			pvNames:    map[string]string{},
			wantDetach: true,
		},
		{
			name: "PV claimed by a PVC in another namespace",
			objects: []runtime.Object{func() runtime.Object {
				pv := batchTestPV("pv-u", "vol-unmapped", "other", "uid-u", v1.VolumeBound)
				pv.Spec.ClaimRef.Namespace = "other-ns"
				return pv
			}()},
			pvNames: map[string]string{"vol-unmapped": "pv-u"},
		},
		{
			name:    "PV without claimRef",
			objects: []runtime.Object{batchTestPV("pv-u", "vol-unmapped", "", "", v1.VolumeAvailable)},
			pvNames: map[string]string{"vol-unmapped": "pv-u"},
		},
		{
			name:    "no PV, for example a disk attached out of band",
			pvNames: map[string]string{},
		},
		{
			// The status entry is old: the disk is now claimed by a PVC in another namespace.
			name:   "recorded in status, but PV claimed by a PVC in another namespace",
			status: []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-2", "data-2", "vol-unmapped")},
			objects: []runtime.Object{func() runtime.Object {
				pv := batchTestPV("pv-u", "vol-unmapped", "other", "uid-u", v1.VolumeBound)
				pv.Spec.ClaimRef.Namespace = "other-ns"
				return pv
			}()},
			pvNames: map[string]string{"vol-unmapped": "pv-u"},
		},
		{
			name:    "recorded in status, but PV without claimRef",
			status:  []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-2", "data-2", "vol-unmapped")},
			objects: []runtime.Object{batchTestPV("pv-u", "vol-unmapped", "", "", v1.VolumeAvailable)},
			pvNames: map[string]string{"vol-unmapped": "pv-u"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			instance := setupTestCnsNodeVMBatchAttachment()
			instance.Status.VolumeStatus = append(instance.Status.VolumeStatus, tc.status...)
			r := setTestEnvironment(&instance, false)
			now := metav1.Now()
			instance.DeletionTimestamp = &now
			usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
				pvcNames: map[string]string{"vol-1": "test-ns/data"},
				pvNames:  tc.pvNames,
			})
			stubAttachedFCDsWithUnmapped(t, map[string]FCDBackingDetails{"vol-1": batchBacking(1)},
				map[string]bool{"vol-unmapped": true})

			pvcsToAttach, pvcsToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(context.TODO(), &instance,
				testVM(), k8sFake.NewClientset(tc.objects...), r.cnsOperatorClient)
			require.NoError(t, err)
			require.NoError(t, volumeErr)
			assert.Empty(t, pvcsToAttach)
			want := detachPVCs(map[string]string{"data": "vol-1"})
			if tc.wantDetach {
				want["vol-unmapped"] = volumeToDetach{}
			}
			assert.Equal(t, want, pvcsToDetach)
		})
	}
}

// A volume for which no PVC is known is detached without touching any PVC or status entry. If its
// detach fails, the finalizer of the instance is kept.
func TestReconcileWithDeletionTimestampDetachesUnmappedVolumes(t *testing.T) {
	for _, tc := range []struct {
		name          string
		failedIDs     map[string]bool
		wantErr       bool
		wantFinalizer bool
	}{
		{name: "detach succeeds"},
		{name: "detach fails", failedIDs: map[string]bool{"vol-unmapped": true}, wantErr: true, wantFinalizer: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			instance := setupTestCnsNodeVMBatchAttachment()
			instance.Spec.Volumes = nil
			instance.Status.VolumeStatus = nil
			instance.Finalizers = []string{cnsoperatortypes.CNSFinalizer}
			r := setTestEnvironment(&instance, false)
			r.volumeManager = &terminalFaultMockVolumeManager{failedIDs: tc.failedIDs}
			commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

			err := r.reconcileInstanceWithDeletionTimestamp(context.TODO(), getClientSetWithPvc(), &instance,
				map[string]volumeToDetach{"vol-unmapped": {}}, nil, testVM())
			if tc.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "vol-unmapped")
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantFinalizer, slices.Contains(instance.Finalizers, cnsoperatortypes.CNSFinalizer))
			assert.Empty(t, instance.Status.VolumeStatus, "no status entry must be added for the unmapped volume")
		})
	}
}

// When both cache lookups miss, as they do right after a restart or for a Released PV, the disks
// are not in the attached FCDs at all, but only in the unmapped volumeIDs. pvc-1 is in spec and
// attached, and pvc-2 was removed from spec while its disk is still attached. Neither disk is
// detached, no PVC loses its protection, and both status entries are kept. Once the lookups
// recover, pvc-2 is detached and its protection is removed, while pvc-1 stays attached.
func TestReconcileKeepsProtectionWhenBothCacheLookupsMiss(t *testing.T) {
	ctx := context.Background()
	status1 := attachedVolumeStatus("disk-1", "pvc-1", "vol-1")
	status1.PersistentVolumeClaim.DiskUUID = "disk-uuid-1"
	status2 := attachedVolumeStatus("disk-2", "pvc-2", "vol-2")
	status2.PersistentVolumeClaim.DiskUUID = "disk-uuid-2"
	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: testCnsNodeVMBatchAttachmentName, Namespace: testNamespace,
			ResourceVersion: "1", Finalizers: []string{cnsoperatortypes.CNSFinalizer}},
		Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
			InstanceUUID: "test-uuid",
			Volumes:      []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "pvc-1", 1)},
		},
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{VolumeStatus: []v1alpha1.VolumeStatus{status1, status2}},
	}
	pvc1 := batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer)
	pvc2 := batchTestPVC("pvc-2", true, cnsoperatortypes.CNSPvcFinalizer)
	orchestrator := &pvcLookupOrchestrator{
		volumeIDs: map[string]string{},
		pvcNames:  map[string]string{},
		pvcs: map[string]*v1.PersistentVolumeClaim{
			testNamespace + "/pvc-1": pvc1, testNamespace + "/pvc-2": pvc2,
		},
	}
	usePvcLookupOrchestrator(t, orchestrator)
	// listAttachedFcdsForVM leaves out the disks for which no PVC is known.
	attached := map[string]FCDBackingDetails{}
	unmapped := map[string]bool{"vol-1": true, "vol-2": true}
	original := listAttachedFcdsForVMFn
	t.Cleanup(func() { listAttachedFcdsForVMFn = original })
	listAttachedFcdsForVMFn = func(ctx context.Context,
		vm *cnsvsphere.VirtualMachine) (map[string]FCDBackingDetails, map[string]bool, error) {
		return attached, unmapped, nil
	}
	// The PVC protection is patched with the resource version of the PVC read from the clientset.
	withVersion := func(pvc *v1.PersistentVolumeClaim) *v1.PersistentVolumeClaim {
		pvc = pvc.DeepCopy()
		pvc.ResourceVersion = "1"
		return pvc
	}
	clientset := k8sFake.NewClientset(withVersion(pvc1), withVersion(pvc2))
	stubBatchAttachmentReconcileClients(t, clientset)
	r := setTestEnvironment(instance, false)
	volumeManager := &recordingVolumeManager{}
	r.volumeManager = volumeManager
	// The usedby annotation and the finalizer are patched through the clientset.
	require.NoError(t, r.client.Create(ctx, pvc1.DeepCopy()))
	require.NoError(t, r.client.Create(ctx, pvc2.DeepCopy()))
	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: instance.Name, Namespace: instance.Namespace}}

	assertProtected := func(pvcName string, want bool) {
		t.Helper()
		pvc, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, pvcName, metav1.GetOptions{})
		require.NoError(t, err)
		assert.Equal(t, want, pvcHasUsedByAnnotaion(ctx, pvc), "usedby annotation of %s", pvcName)
		// The annotation and the finalizer are removed in one patch through the clientset.
		assert.Equal(t, want, slices.Contains(pvc.Finalizers, cnsoperatortypes.CNSPvcFinalizer),
			"finalizer of %s", pvcName)
	}

	_, err := r.Reconcile(ctx, req)
	require.NoError(t, err)
	updated := &v1alpha1.CnsNodeVMBatchAttachment{}
	require.NoError(t, r.client.Get(ctx, req.NamespacedName, updated))
	assert.Empty(t, volumeManager.detachedIDs, "no disk must be detached while no PVC is known for it")
	assert.Empty(t, volumeManager.attachedIDs)
	assertVolumeCondition(t, updated, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	require.NotNil(t, findVolumeStatus(updated, "disk-2"), "the entry of the attached disk of pvc-2 must be kept")
	assertProtected("pvc-1", true)
	assertProtected("pvc-2", true)
	ready := readyCondition(updated)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionFalse, ready.Status, "the instance must be requeued")

	// The lookups recover.
	orchestrator.volumeIDs[testNamespace+"/pvc-1"] = "vol-1"
	orchestrator.pvcNames["vol-1"] = testNamespace + "/pvc-1"
	orchestrator.pvcNames["vol-2"] = testNamespace + "/pvc-2"
	attached = map[string]FCDBackingDetails{"vol-1": batchBacking(1), "vol-2": batchBacking(2)}
	unmapped = map[string]bool{}

	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	require.NoError(t, r.client.Get(ctx, req.NamespacedName, updated))
	assert.Equal(t, []string{"vol-2"}, volumeManager.detachedIDs)
	assert.Empty(t, volumeManager.attachedIDs, "pvc-1 is already attached")
	assertVolumeCondition(t, updated, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
	assert.Nil(t, findVolumeStatus(updated, "disk-2"))
	assert.Nil(t, findVolumeStatus(updated, "disk-2"+detachSuffix))
	assertProtected("pvc-1", true)
	assertProtected("pvc-2", false)
}

// batchTestPV returns a CSI PV of volumeID, claimed by the PVC claim of testNamespace with the
// given UID, or with no claimRef if claim is empty.
func batchTestPV(name, volumeID, claim string, uid types.UID, phase v1.PersistentVolumePhase) *v1.PersistentVolume {
	pv := &v1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1.PersistentVolumeSpec{
			PersistentVolumeSource: v1.PersistentVolumeSource{
				CSI: &v1.CSIPersistentVolumeSource{Driver: "csi.vsphere.vmware.com", VolumeHandle: volumeID},
			},
		},
		Status: v1.PersistentVolumeStatus{Phase: phase},
	}
	if claim != "" {
		pv.Spec.ClaimRef = &v1.ObjectReference{Namespace: testNamespace, Name: claim, UID: uid}
	}
	return pv
}

// staleUnmappedInstance returns an instance whose spec has only disk-1 (pvc-1, vol-1), and whose
// status still has the entry disk-2 of data for vol-old, which data attached before it was removed
// from spec.
func staleUnmappedInstance() v1alpha1.CnsNodeVMBatchAttachment {
	return v1alpha1.CnsNodeVMBatchAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: testCnsNodeVMBatchAttachmentName, Namespace: testNamespace,
			ResourceVersion: "1"},
		Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
			InstanceUUID: "test-uuid",
			Volumes:      []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "pvc-1", 1)},
		},
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{
				attachedVolumeStatus("disk-1", "pvc-1", "vol-1"),
				attachedVolumeStatus("disk-2", "data", "vol-old"),
			},
		},
	}
}

// After a restart, the volumeID-to-PVC cache misses the PV of a deleted PVC, as the PV is not Bound.
// The PV still has its claimRef, so the volume of the stale entry is detached by volume ID if its PVC
// was deleted, or deleted and created again. If the PVC is the one the PV was bound to, only the
// cache is behind, so the entry is kept and the instance is requeued. If the volume cannot be tied
// to the PVC of the entry, the entry is kept with the error, and the instance is not requeued.
func TestGetVolumesToAttachAndDetachStaleEntryOfUnmappedVolume(t *testing.T) {
	recreatedPVC := batchTestPVC("data", false)
	recreatedPVC.UID = "uid-new"
	livePVC := batchTestPVC("data", true, cnsoperatortypes.CNSPvcFinalizer)
	livePVC.UID = "uid-old"

	for _, tc := range []struct {
		name        string
		objects     []runtime.Object
		pvNames     map[string]string
		wantDetach  bool
		wantRequeue bool
		wantOrphan  string
	}{
		{
			name:       "Released PV, PVC deleted",
			objects:    []runtime.Object{batchTestPV("pv-old", "vol-old", "data", "uid-old", v1.VolumeReleased)},
			pvNames:    map[string]string{"vol-old": "pv-old"},
			wantDetach: true,
		},
		{
			name:       "Failed PV, PVC deleted",
			objects:    []runtime.Object{batchTestPV("pv-old", "vol-old", "data", "uid-old", v1.VolumeFailed)},
			pvNames:    map[string]string{"vol-old": "pv-old"},
			wantDetach: true,
		},
		{
			name: "PVC deleted and created again with the same name",
			objects: []runtime.Object{batchTestPV("pv-old", "vol-old", "data", "uid-old", v1.VolumeReleased),
				recreatedPVC},
			pvNames:    map[string]string{"vol-old": "pv-old"},
			wantDetach: true,
		},
		{
			name:       "PV not in the PV name cache yet, found by listing",
			objects:    []runtime.Object{batchTestPV("pv-old", "vol-old", "data", "uid-old", v1.VolumeReleased)},
			pvNames:    map[string]string{},
			wantDetach: true,
		},
		{
			name: "PVC still exists with the UID of the claimRef",
			objects: []runtime.Object{batchTestPV("pv-old", "vol-old", "data", "uid-old", v1.VolumeBound),
				livePVC},
			pvNames:     map[string]string{"vol-old": "pv-old"},
			wantRequeue: true,
		},
		{
			// The status entry shows this instance attached vol-old, and nothing in Kubernetes uses
			// it any more, so it is a leftover.
			name:       "no PV, PVC deleted",
			pvNames:    map[string]string{},
			wantDetach: true,
		},
		{
			name: "no PV, PVC created again and bound to another PV",
			objects: []runtime.Object{boundPVC("data", "pv-new", false),
				batchTestPV("pv-new", "vol-new", "data", "uid-new", v1.VolumeBound)},
			pvNames:    map[string]string{},
			wantDetach: true,
		},
		{
			name:        "no PV, PVC exists but is not bound",
			objects:     []runtime.Object{batchTestPVC("data", true, cnsoperatortypes.CNSPvcFinalizer)},
			pvNames:     map[string]string{},
			wantRequeue: true,
		},
		{
			// The PV was force-deleted while the disk was attached, so the PVC is Lost. It never binds
			// again by itself, so waiting would never end.
			name: "no PV, PVC Lost (its PV does not exist)",
			objects: []runtime.Object{func() runtime.Object {
				pvc := boundPVC("data", "pv-missing", true, cnsoperatortypes.CNSPvcFinalizer)
				pvc.Status.Phase = v1.ClaimLost
				return pvc
			}()},
			pvNames:    map[string]string{},
			wantDetach: true,
		},
		{
			name:       "PV without claimRef",
			objects:    []runtime.Object{batchTestPV("pv-old", "vol-old", "", "", v1.VolumeAvailable)},
			pvNames:    map[string]string{"vol-old": "pv-old"},
			wantOrphan: "is not claimed by PVC",
		},
		{
			name:       "PV claimed by another PVC",
			objects:    []runtime.Object{batchTestPV("pv-old", "vol-old", "other", "uid-x", v1.VolumeBound)},
			pvNames:    map[string]string{"vol-old": "pv-old"},
			wantOrphan: "is not claimed by PVC",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.TODO()
			instance := staleUnmappedInstance()
			r := setTestEnvironment(&instance, false)
			usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
				volumeIDs: map[string]string{"test-ns/pvc-1": "vol-1"},
				pvcNames:  map[string]string{"vol-1": "test-ns/pvc-1"},
				pvNames:   tc.pvNames,
			})
			stubAttachedFCDsWithUnmapped(t, map[string]FCDBackingDetails{"vol-1": batchBacking(1)},
				map[string]bool{"vol-old": true})
			objects := append([]runtime.Object{batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer)},
				tc.objects...)
			clientset := k8sFake.NewClientset(objects...)

			pvcsToAttach, pvcsToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
				clientset, r.cnsOperatorClient)
			require.NoError(t, err)
			assert.Empty(t, pvcsToAttach)

			if tc.wantDetach {
				assert.Equal(t, map[string]volumeToDetach{"vol-old": {pvc: "data"}}, pvcsToDetach)
			} else {
				assert.Empty(t, pvcsToDetach)
			}
			if tc.wantRequeue {
				require.Error(t, volumeErr)
				assert.Contains(t, volumeErr.Error(), "volume vol-old is still attached")
			} else {
				require.NoError(t, volumeErr)
			}
			require.NotNil(t, findVolumeStatus(&instance, "disk-2"), "the entry is kept until the volume is detached")
			if tc.wantOrphan != "" {
				assertVolumeCondition(t, &instance, "disk-2", "data", v1alpha1.ConditionDetached,
					metav1.ConditionFalse, v1alpha1.ReasonDetachFailed, tc.wantOrphan)
			}
			if tc.wantRequeue {
				pvc, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "data",
					metav1.GetOptions{})
				require.NoError(t, err)
				assert.Contains(t, pvc.Finalizers, cnsoperatortypes.CNSPvcFinalizer,
					"the protection of the live PVC must be kept")
			}
		})
	}
}

// When the instance is not being deleted, a volume detached by volume ID has its status entries
// removed once its detach succeeds, and gets the error on them if it fails.
func TestReconcileWithoutDeletionTimestampDetachesUnmappedVolumeOfDeletedPVC(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failedIDs map[string]bool
	}{
		{name: "detach succeeds"},
		{name: "detach fails", failedIDs: map[string]bool{"vol-old": true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			instance := staleUnmappedInstance()
			r := setTestEnvironment(&instance, false)
			r.volumeManager = &terminalFaultMockVolumeManager{failedIDs: tc.failedIDs}
			commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

			err := r.reconcileInstanceWithoutDeletionTimestamp(context.TODO(), getClientSetWithPvc(), &instance,
				map[string]volumeToDetach{"vol-old": {pvc: "data"}}, map[string]string{}, nil, testVM())
			if tc.failedIDs != nil {
				require.Error(t, err)
				assertVolumeCondition(t, &instance, "disk-2", "data", v1alpha1.ConditionDetached,
					metav1.ConditionFalse, v1alpha1.ReasonDetachFailed, "")
			} else {
				require.NoError(t, err)
				assert.Nil(t, findVolumeStatus(&instance, "disk-2"), "the entry of the detached volume is removed")
			}
			assert.NotNil(t, findVolumeStatus(&instance, "disk-1"))
		})
	}
}

// detachPVCs returns the volumes to detach for the given PVC-to-volumeID pairs, each cleaning up its PVC
// after the detach.
func detachPVCs(pvcToVolumeID map[string]string) map[string]volumeToDetach {
	volumes := make(map[string]volumeToDetach, len(pvcToVolumeID))
	for pvc, volumeID := range pvcToVolumeID {
		volumes[volumeID] = volumeToDetach{pvc: pvc, cleanUpPVC: true}
	}
	return volumes
}

// backingChangePVCs is detachPVCs for disks that are still in spec and detached only because their
// backing changed: their PVCs are not cleaned up, as they are attached again right after.
func backingChangePVCs(pvcToVolumeID map[string]string) map[string]volumeToDetach {
	volumes := detachPVCs(pvcToVolumeID)
	for volumeID, volume := range volumes {
		volume.cleanUpPVC = false
		volumes[volumeID] = volume
	}
	return volumes
}

// pendingOf returns the pending detaches for the given PVC-to-volumeID pairs, sorted by PVC.
func pendingOf(pvcToVolumeID map[string]string) []pendingDetach {
	var pending []pendingDetach
	for _, pvc := range slices.Sorted(maps.Keys(pvcToVolumeID)) {
		pending = append(pending, pendingDetach{pvc: pvc, volumeID: pvcToVolumeID[pvc]})
	}
	return pending
}

// A failed detach of vol-old, the volume of a deleted PVC data, does not skip the attach of vol-new,
// the volume of the new PVC data: they are different disks, and the new PVC is not changed by the
// detach of vol-old.
func TestFailedDetachOfVolumeOfPreviousPVCDoesNotSkipAttachOfNewPVC(t *testing.T) {
	instance := setupTestCnsNodeVMBatchAttachment()
	r := setTestEnvironment(&instance, false)
	r.volumeManager = &terminalFaultMockVolumeManager{failedIDs: map[string]bool{"vol-old": true}}
	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	volumesToAttach := map[string]string{"pvc-1": "vol-new"}
	err := r.reconcileInstanceWithoutDeletionTimestamp(context.TODO(), getClientSetWithPvc(), &instance,
		map[string]volumeToDetach{"vol-old": {pvc: "pvc-1"}}, volumesToAttach, nil, testVM())
	require.Error(t, err)
	assert.Equal(t, map[string]string{"pvc-1": "vol-new"}, volumesToAttach,
		"the attach of the new PVC must not be skipped")
}

// While vol-old of a deleted PVC data is being detached, a stale entry of another volume of the PVC
// name data, which is no longer attached, is still removed, and the detaching entry of vol-old is kept.
func TestStaleEntryOfOtherVolumeOfPVCNameIsRemovedWhileVolumeIsDetached(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = nil
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{
		attachedVolumeStatus("disk-1", "data", "vol-old"),
		// vol-gone was detached, but its entry could not be removed then.
		attachedVolumeStatus("disk-2", "data", "vol-gone"),
	}
	r := setTestEnvironment(&instance, false)
	newPVC := boundPVC("data", "pv-new", false)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/data": "vol-new"},
		pvcNames:  map[string]string{"vol-new": "test-ns/data", "vol-old": "test-ns/data"},
		pvcs:      map[string]*v1.PersistentVolumeClaim{"test-ns/data": newPVC},
		pvNames:   map[string]string{"vol-new": "pv-new", "vol-old": "pv-old"},
	})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-old": batchBacking(1)})
	clientset := k8sFake.NewClientset(newPVC.DeepCopy())

	_, volumesToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	require.NoError(t, volumeErr)
	assert.Equal(t, map[string]volumeToDetach{"vol-old": {pvc: "data"}}, volumesToDetach)
	assert.Nil(t, findVolumeStatus(&instance, "disk-2"), "the stale entry of vol-gone must be removed")
	require.NotNil(t, findVolumeStatus(&instance, "disk-1"+detachSuffix),
		"the detaching entry of vol-old must be kept")
}

// The detach error names each failed disk by its PVC and volumeID, or by its volumeID alone if no
// PVC is known.
func TestProcessDetachErrorNamesPVCAndVolumeID(t *testing.T) {
	instance := setupTestCnsNodeVMBatchAttachment()
	r := setTestEnvironment(&instance, false)
	r.volumeManager = &terminalFaultMockVolumeManager{failedIDs: map[string]bool{"vol-1": true, "vol-2": true}}
	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}

	_, err := r.processDetach(context.TODO(), getClientSetWithPvc(), testVM(), &instance,
		map[string]volumeToDetach{"vol-1": {pvc: "data", cleanUpPVC: true}, "vol-2": {}})
	require.EqualError(t, err, "failed to detach volumes: data (vol-1), vol-2")
}

// A failed detach of a disk with no status entry of its own must not be recorded on the entry of a
// different disk with the same PVC name. vol-old belonged to a deleted PVC data; disk-1 is the live
// entry of the new data (vol-new), and disk-2:detaching belongs to vol-other.
func TestMarkDetachFailedDoesNotTouchEntryOfOtherDiskWithSamePVCName(t *testing.T) {
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{
		attachedVolumeStatus("disk-1", "data", "vol-new"),
		attachedVolumeStatus("disk-2"+detachSuffix, "data", "vol-other"),
	}

	markDetachFailed(context.TODO(), &instance, "vol-old", volumeToDetach{pvc: "data"},
		errors.New("detach failed"), v1alpha1.ReasonDetachFailed)

	for _, e := range instance.Status.VolumeStatus {
		for _, c := range e.PersistentVolumeClaim.Conditions {
			assert.NotEqual(t, v1alpha1.ConditionDetached, c.Type,
				"entry %s of another disk must not get the detach error of vol-old", e.Name)
		}
	}
}

// If the disk's entry has no CnsVolumeID yet, the detach error is recorded on that entry of the PVC.
func TestMarkDetachFailedUsesEntryOfPVCWithoutVolumeID(t *testing.T) {
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{
		attachedVolumeStatus("disk-1", "data", "vol-new"),
		attachedVolumeStatus("disk-2", "data", ""),
	}

	markDetachFailed(context.TODO(), &instance, "vol-old", volumeToDetach{pvc: "data"},
		errors.New("detach failed"), v1alpha1.ReasonDetachFailed)

	assertVolumeCondition(t, &instance, "disk-2", "data", v1alpha1.ConditionDetached, metav1.ConditionFalse,
		v1alpha1.ReasonDetachFailed, "detach failed")
	for _, c := range findVolumeStatus(&instance, "disk-1").PersistentVolumeClaim.Conditions {
		assert.NotEqual(t, v1alpha1.ConditionDetached, c.Type, "disk-1 is the entry of vol-new")
	}
}

// The PVs are listed from the API server at most once per reconcile, however many unknown disks
// need a lookup.
func TestUnmappedVolumesListPVsOnce(t *testing.T) {
	countPVLists := func(clientset *k8sFake.Clientset) int {
		n := 0
		for _, a := range clientset.Actions() {
			if a.GetVerb() == "list" && a.GetResource().Resource == "persistentvolumes" {
				n++
			}
		}
		return n
	}
	unmapped := map[string]bool{"vol-a": true, "vol-b": true, "vol-c": true}
	pvObjects := []runtime.Object{
		batchTestPV("pv-a", "vol-a", "data-a", "uid-a", v1.VolumeReleased),
		batchTestPV("pv-b", "vol-b", "data-b", "uid-b", v1.VolumeReleased),
	}

	t.Run("instance being deleted", func(t *testing.T) {
		instance := setupTestCnsNodeVMBatchAttachment()
		instance.Status.VolumeStatus = nil
		r := setTestEnvironment(&instance, false)
		now := metav1.Now()
		instance.DeletionTimestamp = &now
		usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{pvNames: map[string]string{}})
		stubAttachedFCDsWithUnmapped(t, map[string]FCDBackingDetails{}, unmapped)
		clientset := k8sFake.NewClientset(pvObjects...)

		_, volumesToDetach, _, _, err := getVolumesToAttachAndDetach(context.TODO(), &instance, testVM(),
			clientset, r.cnsOperatorClient)
		require.NoError(t, err)
		assert.Equal(t, map[string]volumeToDetach{"vol-a": {}, "vol-b": {}}, volumesToDetach)
		assert.Equal(t, 1, countPVLists(clientset))
	})

	t.Run("stale entries", func(t *testing.T) {
		instance := setupTestCnsNodeVMBatchAttachment()
		instance.Spec.Volumes = nil
		instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{
			attachedVolumeStatus("disk-a", "data-a", "vol-a"),
			attachedVolumeStatus("disk-b", "data-b", "vol-b"),
			attachedVolumeStatus("disk-c", "data-c", "vol-c"),
		}
		r := setTestEnvironment(&instance, false)
		usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{pvNames: map[string]string{}})
		stubAttachedFCDsWithUnmapped(t, map[string]FCDBackingDetails{}, unmapped)
		clientset := k8sFake.NewClientset(pvObjects...)

		_, volumesToDetach, _, _, err := getVolumesToAttachAndDetach(context.TODO(), &instance, testVM(),
			clientset, r.cnsOperatorClient)
		require.NoError(t, err)
		// vol-c has neither a PV nor a PVC, so it is a leftover of this instance and is detached too.
		assert.Equal(t, map[string]volumeToDetach{"vol-a": {pvc: "data-a"}, "vol-b": {pvc: "data-b"},
			"vol-c": {pvc: "data-c"}}, volumesToDetach)
		assert.Equal(t, 1, countPVLists(clientset))
	})
}

// staleEntryGapEnv sets up a VM on which vol-old is still attached but unmapped (the cache does not
// know it). The PV of vol-old is Bound to the live PVC data, which has this VM's protection, so only
// the cache is behind.
func staleEntryGapEnv(t *testing.T, instance *v1alpha1.CnsNodeVMBatchAttachment) (*Reconciler, *k8sFake.Clientset) {
	t.Helper()
	r := setTestEnvironment(instance, false)
	livePVC := batchTestPVC("data", true, cnsoperatortypes.CNSPvcFinalizer)
	livePVC.UID = "uid-data"
	livePVC.Spec.VolumeName = "pv-old"
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		pvcs:    map[string]*v1.PersistentVolumeClaim{"test-ns/data": livePVC},
		pvNames: map[string]string{"vol-old": "pv-old"},
	})
	stubAttachedFCDsWithUnmapped(t, map[string]FCDBackingDetails{}, map[string]bool{"vol-old": true})
	clientset := k8sFake.NewClientset(livePVC.DeepCopy(),
		batchTestPV("pv-old", "vol-old", "data", "uid-data", v1.VolumeBound))
	return r, clientset
}

// (1) data is in spec under disk-2, and its entry disk-1:detaching is for vol-old, which is still
// attached and unmapped. The entry must be kept, as its disk is still attached.
func TestStaleEntryOfSpecPVCWithAttachedUnmappedDiskIsKept(t *testing.T) {
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-2", "data", 2)}
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{
		attachedVolumeStatus("disk-1"+detachSuffix, "data", "vol-old"),
	}
	r, _ := staleEntryGapEnv(t, &instance)
	// data now resolves to vol-new, so it is not unresolved and reaches the spec PVC check.
	newPVC := batchTestPVC("data", true, cnsoperatortypes.CNSPvcFinalizer)
	newPVC.UID = "uid-data"
	newPVC.Spec.VolumeName = "pv-new"
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/data": "vol-new"},
		pvcNames:  map[string]string{"vol-new": "test-ns/data"},
		pvcs:      map[string]*v1.PersistentVolumeClaim{"test-ns/data": newPVC},
		pvNames:   map[string]string{"vol-old": "pv-old", "vol-new": "pv-new"},
	})
	stubAttachedFCDsWithUnmapped(t, map[string]FCDBackingDetails{"vol-new": batchBacking(2)},
		map[string]bool{"vol-old": true})
	clientset := k8sFake.NewClientset(newPVC.DeepCopy(),
		batchTestPV("pv-old", "vol-old", "data", "uid-data", v1.VolumeBound),
		batchTestPV("pv-new", "vol-new", "data", "uid-data", v1.VolumeBound))

	_, volumesToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(context.TODO(), &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	assert.Empty(t, volumesToDetach)
	require.Error(t, volumeErr, "the instance must be requeued to look at vol-old again")
	assert.NotNil(t, findVolumeStatus(&instance, "disk-1"+detachSuffix),
		"the entry of the still-attached vol-old must be kept")
}

// (2) data is not in spec. disk-1:detaching is kept, as its disk vol-old is still attached and data
// still exists. disk-2 is a truly stale entry of data for a disk that is gone. disk-2 is removed,
// but data keeps its protection and disk-1:detaching is kept.
func TestStaleEntryDoesNotUnprotectPVCWithKeptEntry(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = nil
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{
		attachedVolumeStatus("disk-1"+detachSuffix, "data", "vol-old"),
		attachedVolumeStatus("disk-2", "data", "vol-gone"),
	}
	r, clientset := staleEntryGapEnv(t, &instance)

	_, _, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(), clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	require.Error(t, volumeErr)
	assert.Nil(t, findVolumeStatus(&instance, "disk-2"), "the stale entry must be removed")
	assert.NotNil(t, findVolumeStatus(&instance, "disk-1"+detachSuffix), "the kept entry must stay")
	data, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "data", metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, pvcHasUsedByAnnotaion(ctx, data), "data must keep its protection while vol-old is attached")
}

// A stale entry of a PVC whose disk is being detached right now must not remove the PVC's protection
// before that detach: the detach cleans up the PVC itself, once the disk is off the VM.
func TestStaleEntryDoesNotUnprotectPVCBeingDetached(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = nil
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{
		attachedVolumeStatus("disk-1", "data", "vol-1"),
		attachedVolumeStatus("disk-2", "data", "vol-gone"),
	}
	r := setTestEnvironment(&instance, false)
	dataPVC := boundPVC("data", "pv-1", true, cnsoperatortypes.CNSPvcFinalizer)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/data": "vol-1"},
		pvcNames:  map[string]string{"vol-1": "test-ns/data"},
		pvcs:      map[string]*v1.PersistentVolumeClaim{"test-ns/data": dataPVC},
		pvNames:   map[string]string{"vol-1": "pv-1"},
	})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-1": batchBacking(1)})
	clientset := k8sFake.NewClientset(dataPVC.DeepCopy())

	_, volumesToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	require.NoError(t, volumeErr)
	assert.Equal(t, map[string]volumeToDetach{"vol-1": {pvc: "data", cleanUpPVC: true}}, volumesToDetach)
	assert.Nil(t, findVolumeStatus(&instance, "disk-2"), "the stale entry must be removed")
	data, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "data", metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, pvcHasUsedByAnnotaion(ctx, data), "data must keep its protection until vol-1 is detached")
}

// Fix A: PVC data was deleted and recreated with the same name, and spec still has disk-1 -> data.
// Writing the status of the new volume under disk-1 must not overwrite the entry of the old disk,
// which may still be attached: that entry is moved to disk-1:detaching.
func TestStatusOfNewVolumeOfSamePVCNameDoesNotOverwriteEntryOfOldDisk(t *testing.T) {
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-1", "data", "vol-old")}

	updateInstanceVolumeStatus(context.TODO(), &instance, "disk-1", "data", "vol-new", "uuid-new", nil,
		v1alpha1.ConditionAttached, "")

	old := findVolumeStatus(&instance, "disk-1"+detachSuffix)
	require.NotNil(t, old, "the entry of the old disk must be kept")
	assert.Equal(t, "vol-old", old.PersistentVolumeClaim.CnsVolumeID)
	current := findVolumeStatus(&instance, "disk-1")
	require.NotNil(t, current)
	assert.Equal(t, "vol-new", current.PersistentVolumeClaim.CnsVolumeID)
	assert.Equal(t, "uuid-new", current.PersistentVolumeClaim.DiskUUID)
}

// Fix A: an update for the same volume (or one that does not know the volumeID) still updates the
// entry in place.
func TestStatusOfSameVolumeUpdatesEntryInPlace(t *testing.T) {
	for _, volumeID := range []string{"vol-1", ""} {
		instance := setupTestCnsNodeVMBatchAttachment()
		instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-1", "data", "vol-1")}

		updateInstanceVolumeStatus(context.TODO(), &instance, "disk-1", "data", volumeID, "", errors.New("boom"),
			v1alpha1.ConditionAttached, v1alpha1.ReasonAttachFailed)

		require.Len(t, instance.Status.VolumeStatus, 1, "volumeID %q", volumeID)
		assert.Equal(t, "disk-1", instance.Status.VolumeStatus[0].Name)
		assert.Equal(t, "vol-1", instance.Status.VolumeStatus[0].PersistentVolumeClaim.CnsVolumeID)
	}
}

// Fix B: after vol-new of data is detached, only its entries are removed. The entry of vol-old,
// another disk with the PVC name data that is still attached, is kept. An entry of data without a
// volumeID that is not in spec is removed with it.
func TestRemoveFinalizerAndStatusEntryKeepsEntryOfOtherDiskWithSamePVCName(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-9", "other", 9)}
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{
		attachedVolumeStatus("disk-1"+detachSuffix, "data", "vol-old"),
		attachedVolumeStatus("disk-1", "data", "vol-new"),
		attachedVolumeStatus("disk-2", "data", ""),
	}
	r := setTestEnvironment(&instance, false)
	dataPVC := boundPVC("data", "pv-new", true, cnsoperatortypes.CNSPvcFinalizer)
	// The finalizer patch uses an optimistic lock, so both fake clients need the same version.
	dataPVC.ResourceVersion = "1"
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		pvcs:    map[string]*v1.PersistentVolumeClaim{"test-ns/data": dataPVC},
		pvNames: map[string]string{"vol-new": "pv-new"},
	})
	clientset := k8sFake.NewClientset(dataPVC.DeepCopy())

	failed := map[string]error{}
	removeFinalizerAndStatusEntry(ctx, clientset, r.cnsOperatorClient, &instance, "vol-new",
		volumeToDetach{pvc: "data", cleanUpPVC: true}, failed)

	require.Empty(t, failed)
	assert.Nil(t, findVolumeStatus(&instance, "disk-1"), "the entry of the detached volume is removed")
	assert.Nil(t, findVolumeStatus(&instance, "disk-2"), "the entry of data without a volumeID is removed")
	kept := findVolumeStatus(&instance, "disk-1"+detachSuffix)
	require.NotNil(t, kept, "the entry of the other, still attached disk must be kept")
	assert.Equal(t, "vol-old", kept.PersistentVolumeClaim.CnsVolumeID)
}

// Fix B: the spec entry of the PVC is kept even if it has no volumeID yet.
func TestRemoveFinalizerAndStatusEntryKeepsSpecEntryOfPVC(t *testing.T) {
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-3", "data", 3)}
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{
		attachedVolumeStatus("disk-1"+detachSuffix, "data", "vol-1"),
		attachedVolumeStatus("disk-3", "data", ""),
	}

	deleteVolumeFromStatus("data", "vol-1", &instance)

	assert.Nil(t, findVolumeStatus(&instance, "disk-1"+detachSuffix))
	assert.NotNil(t, findVolumeStatus(&instance, "disk-3"), "the spec entry of data must be kept")
}

// R5: a disk whose backing changed is detached and attached again. Its PVC must keep the used-by
// annotation and the finalizer through the detach.
func TestBackingChangeDetachKeepsPVCProtection(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "data", 2)}
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-1", "data", "vol-1")}
	r := setTestEnvironment(&instance, false)
	r.volumeManager = &terminalFaultMockVolumeManager{}
	dataPVC := boundPVC("data", "pv-1", true, cnsoperatortypes.CNSPvcFinalizer)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/data": "vol-1"},
		pvcNames:  map[string]string{"vol-1": "test-ns/data"},
		pvcs:      map[string]*v1.PersistentVolumeClaim{"test-ns/data": dataPVC},
		pvNames:   map[string]string{"vol-1": "pv-1"},
	})
	// Attached at unit 1, spec wants unit 2.
	stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-1": batchBacking(1)})
	clientset := k8sFake.NewClientset(dataPVC.DeepCopy())

	_, volumesToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	require.NoError(t, volumeErr)
	require.Equal(t, map[string]volumeToDetach{"vol-1": {pvc: "data"}}, volumesToDetach)

	failed, _ := r.detachVolumes(ctx, clientset, testVM(), volumesToDetach, &instance)
	require.Empty(t, failed)
	data, err := clientset.CoreV1().PersistentVolumeClaims(testNamespace).Get(ctx, "data", metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, pvcHasUsedByAnnotaion(ctx, data), "data must keep its used-by annotation")
	assert.Contains(t, data.Finalizers, cnsoperatortypes.CNSPvcFinalizer, "data must keep its finalizer")
	for _, e := range instance.Status.VolumeStatus {
		assert.NotEqual(t, "vol-1", e.PersistentVolumeClaim.CnsVolumeID, "the entry of the detached disk is removed")
	}
}

// data (vol-new) is attached under disk-1. vol-old, the disk of an earlier PVC named data, is still
// attached and not in spec, with or without a status entry of its own. Reading PVC data fails (the
// informer lags and the API Get fails), so it is not decided yet whether vol-old is detached. No
// entry is renamed or added: disk-1 must stay the live, attached entry of vol-new, and only
// vol-old's own entry, if it has one, gets the error.
func TestPVCReadErrorForOldDiskDoesNotTouchLiveEntryOfSamePVCName(t *testing.T) {
	for _, tc := range []struct {
		name     string
		oldEntry bool
	}{
		{name: "old disk has no entry", oldEntry: false},
		{name: "old disk has its own entry", oldEntry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.TODO()
			instance := setupTestCnsNodeVMBatchAttachment()
			instance.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "data", 1)}
			instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-1", "data", "vol-new")}
			if tc.oldEntry {
				instance.Status.VolumeStatus = append(instance.Status.VolumeStatus,
					attachedVolumeStatus("disk-1"+detachSuffix, "data", "vol-old"))
			}
			r := setTestEnvironment(&instance, false)
			usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
				volumeIDs: map[string]string{"test-ns/data": "vol-new"},
				pvcNames:  map[string]string{"vol-new": "test-ns/data", "vol-old": "test-ns/data"},
				// No PVC objects: the informer lags, so the API server is asked, and that fails.
				pvNames: map[string]string{"vol-new": "pv-new", "vol-old": "pv-old"},
			})
			stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-new": batchBacking(1), "vol-old": batchBacking(2)})
			clientset := k8sFake.NewClientset()
			clientset.PrependReactor("get", "persistentvolumeclaims", failPVCRequest("data"))

			pvcsToAttach, volumesToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
				clientset, r.cnsOperatorClient)
			require.NoError(t, err)
			require.Error(t, volumeErr, "the failed read must requeue")
			assert.Empty(t, pvcsToAttach, "vol-new is already attached")
			assert.Empty(t, volumesToDetach)

			live := findVolumeStatus(&instance, "disk-1")
			require.NotNil(t, live, "the live entry of vol-new must not be renamed")
			assert.Equal(t, "vol-new", live.PersistentVolumeClaim.CnsVolumeID)
			attached := conditions.Get(&live.PersistentVolumeClaim, v1alpha1.ConditionAttached)
			require.NotNil(t, attached)
			assert.Equal(t, metav1.ConditionTrue, attached.Status, "vol-new must stay Attached")
			assert.Nil(t, conditions.Get(&live.PersistentVolumeClaim, v1alpha1.ConditionDetached),
				"the error must not be written to vol-new's entry")

			if !tc.oldEntry {
				require.Len(t, instance.Status.VolumeStatus, 1, "no entry must be added for vol-old")
				return
			}
			require.Len(t, instance.Status.VolumeStatus, 2)
			old := findVolumeStatus(&instance, "disk-1"+detachSuffix)
			require.NotNil(t, old, "vol-old's entry keeps its name")
			assert.Equal(t, "vol-old", old.PersistentVolumeClaim.CnsVolumeID)
			detached := conditions.Get(&old.PersistentVolumeClaim, v1alpha1.ConditionDetached)
			require.NotNil(t, detached, "vol-old's entry must get the error")
			assert.Equal(t, metav1.ConditionFalse, detached.Status)
		})
	}
}

// As above, but vol-new is not attached yet. Its attach must go ahead: the failure belongs to vol-old.
func TestPVCReadErrorForOldDiskDoesNotSkipAttachOfNewDisk(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "data", 1)}
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{
		attachedVolumeStatus("disk-1"+detachSuffix, "data", "vol-old"),
	}
	r := setTestEnvironment(&instance, false)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/data": "vol-new"},
		pvcNames:  map[string]string{"vol-new": "test-ns/data", "vol-old": "test-ns/data"},
		pvNames:   map[string]string{"vol-new": "pv-new", "vol-old": "pv-old"},
	})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-old": batchBacking(2)})
	clientset := k8sFake.NewClientset()
	clientset.PrependReactor("get", "persistentvolumeclaims", failPVCRequest("data"))

	pvcsToAttach, _, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	require.Error(t, volumeErr)
	assert.Equal(t, map[string]string{"data": "vol-new"}, pvcsToAttach)
}

// PVC data (vol-old) was attached as disk-1 at unit 1, then deleted and recreated (vol-new). The
// spec still wants disk-1 at unit 1. The detach of vol-old fails, so vol-old still occupies unit 1:
// the attach of vol-new is skipped (vCenter would reject it), with the reason on disk-1. When vol-old
// is in another slot, the attach of vol-new goes ahead. The slot is taken from the disks listed at
// the start of the reconcile, so vCenter is not asked again.
func TestFailedDetachOfDiskInSameSlotSkipsAttachOfNewDisk(t *testing.T) {
	for _, tc := range []struct {
		name     string
		oldUnit  int32
		wantSkip bool
	}{
		{name: "old disk in the same slot", oldUnit: 1, wantSkip: true},
		{name: "old disk in another slot", oldUnit: 5, wantSkip: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			instance := setupTestCnsNodeVMBatchAttachment()
			instance.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "data", 1)}
			instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{
				attachedVolumeStatus("disk-1"+detachSuffix, "data", "vol-old"),
			}
			r := setTestEnvironment(&instance, false)
			r.volumeManager = &terminalFaultMockVolumeManager{failedIDs: map[string]bool{"vol-old": true}}
			commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}
			// vCenter must not be asked for the disks again.
			orig := listAttachedFcdsForVMFn
			t.Cleanup(func() { listAttachedFcdsForVMFn = orig })
			listAttachedFcdsForVMFn = func(context.Context, *cnsvsphere.VirtualMachine) (
				map[string]FCDBackingDetails, map[string]bool, error) {
				t.Fatal("the disks of the VM must not be listed again")
				return nil, nil, nil
			}
			attached := map[string]FCDBackingDetails{"vol-old": batchBacking(tc.oldUnit)}

			volumesToAttach := map[string]string{"data": "vol-new"}
			err := r.reconcileInstanceWithoutDeletionTimestamp(context.TODO(), getClientSetWithPvc(), &instance,
				map[string]volumeToDetach{"vol-old": {pvc: "data"}}, volumesToAttach, attached, testVM())
			require.Error(t, err)
			if !tc.wantSkip {
				assert.Equal(t, map[string]string{"data": "vol-new"}, volumesToAttach)
				return
			}
			assert.Empty(t, volumesToAttach, "the attach of vol-new must be skipped")
			wantMsg := "volume vol-new of PVC data is not attached yet, as volume vol-old, which is still in its " +
				"slot, could not be detached"
			assertVolumeCondition(t, &instance, "disk-1", "data", v1alpha1.ConditionAttached,
				metav1.ConditionFalse, v1alpha1.ReasonAttachFailed, wantMsg)
			assert.NotNil(t, findVolumeStatus(&instance, "disk-1"+detachSuffix), "vol-old's entry is kept")
		})
	}
}

// Same as above for a disk whose PVC could not be read: vol-old (of an earlier PVC data) is still
// in the slot where vol-new of the new PVC data is to be attached, so the attach is skipped.
func TestPVCReadErrorForOldDiskInSameSlotSkipsAttachOfNewDisk(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "data", 1)}
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{
		attachedVolumeStatus("disk-1"+detachSuffix, "data", "vol-old"),
	}
	r := setTestEnvironment(&instance, false)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/data": "vol-new"},
		pvcNames:  map[string]string{"vol-new": "test-ns/data", "vol-old": "test-ns/data"},
		pvNames:   map[string]string{"vol-new": "pv-new", "vol-old": "pv-old"},
	})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-old": batchBacking(1)})
	clientset := k8sFake.NewClientset()
	clientset.PrependReactor("get", "persistentvolumeclaims", failPVCRequest("data"))

	pvcsToAttach, _, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	require.Error(t, volumeErr)
	assert.Empty(t, pvcsToAttach, "vol-old is still in unit 1, so vol-new cannot be attached there")
	assertVolumeCondition(t, &instance, "disk-1", "data", v1alpha1.ConditionAttached,
		metav1.ConditionFalse, v1alpha1.ReasonAttachFailed,
		"volume vol-new of PVC data is not attached yet, as volume vol-old, which is still in its slot, "+
			"could not be detached")
}

// failPVList makes every PV list of clientset fail, as when the API server times out.
func failPVList(clientset *k8sFake.Clientset) {
	clientset.PrependReactor("list", "persistentvolumes",
		func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("the PV list timed out")
		})
}

// disk-1 (data, vol-old) is still attached, and the cache does not know vol-old after a restart.
// The spec has disk-2 -> data, which resolves to vol-new and is not attached yet. The PV lookup of
// vol-old fails, so vol-old has to wait. Only vol-old is held back: vol-new is attached, disk-2 gets
// no AttachFailed, and the wait error is in Ready so the instance is requeued.
func TestUnmappedWaitOfOldDiskDoesNotBlockAttachOfNewDiskOfSamePVCName(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-2", "data", 2)}
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-1", "data", "vol-old")}
	r := setTestEnvironment(&instance, false)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/data": "vol-new"},
		pvcNames:  map[string]string{"vol-new": "test-ns/data"},
	})
	stubAttachedFCDsWithUnmapped(t, map[string]FCDBackingDetails{}, map[string]bool{"vol-old": true})
	clientset := k8sFake.NewClientset()
	failPVList(clientset)

	pvcsToAttach, volumesToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"data": "vol-new"}, pvcsToAttach, "vol-new must still be attached")
	assert.Empty(t, volumesToDetach)
	require.Error(t, volumeErr, "the wait of vol-old must requeue the instance")
	assert.Contains(t, volumeErr.Error(), "vol-old")
	if entry := findVolumeStatus(&instance, "disk-2"); entry != nil {
		assert.Nil(t, conditions.Get(&entry.PersistentVolumeClaim, v1alpha1.ConditionAttached),
			"disk-2 must not be marked AttachFailed")
	}
	assert.NotNil(t, findVolumeStatus(&instance, "disk-1"), "the entry of vol-old is kept while it waits")
}

// The volume name of data changed from disk-1 to disk-2, and data still resolves to vol-old, which is
// attached but not known to the cache. vol-old has to wait, and the attach of vol-old itself is held
// back (it is attached already), without marking its attach as failed.
func TestUnmappedWaitOfDiskHoldsBackAttachOfSameDisk(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = []v1alpha1.VolumeSpec{batchVolumeSpec("disk-2", "data", 2)}
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-1", "data", "vol-old")}
	r := setTestEnvironment(&instance, false)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		volumeIDs: map[string]string{"test-ns/data": "vol-old"},
	})
	stubAttachedFCDsWithUnmapped(t, map[string]FCDBackingDetails{}, map[string]bool{"vol-old": true})
	clientset := k8sFake.NewClientset()
	failPVList(clientset)

	pvcsToAttach, _, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	require.Error(t, volumeErr)
	assert.Empty(t, pvcsToAttach, "vol-old is still attached, so it is not attached again")
	if entry := findVolumeStatus(&instance, "disk-2"); entry != nil {
		assert.Nil(t, conditions.Get(&entry.PersistentVolumeClaim, v1alpha1.ConditionAttached),
			"the still-attached disk must not be marked AttachFailed")
	}
}

// The PV list is served from the API server's watch cache (ResourceVersion "0"), not from etcd, as
// it can repeat on every retry of a disk that keeps waiting.
func TestPVLookupListsFromWatchCache(t *testing.T) {
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{})
	clientset := k8sFake.NewClientset()
	var resourceVersions []string
	clientset.PrependReactor("list", "persistentvolumes", func(action k8stesting.Action) (bool, runtime.Object, error) {
		resourceVersions = append(resourceVersions, action.(k8stesting.ListActionImpl).ListOptions.ResourceVersion)
		return false, nil, nil
	})

	pv, err := newPVLookup(clientset).get(context.TODO(), "vol-x")
	require.NoError(t, err)
	assert.Nil(t, pv)
	assert.Equal(t, []string{"0"}, resourceVersions)
}

// The instance is being deleted. vol-x is attached, not known to the cache, and has an old status
// entry of this instance, but it may since have been registered for a PVC in another namespace. The
// PV list times out, so we cannot tell: vol-x must not be detached, and the error must be returned,
// so that the deletion is not finished without it. The other disks are still detached.
func TestOnDeletionUnmappedDiskIsNotDetachedWhenPVLookupFails(t *testing.T) {
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Status.VolumeStatus = append(instance.Status.VolumeStatus,
		attachedVolumeStatus("disk-x", "data-x", "vol-x"))
	r := setTestEnvironment(&instance, false)
	now := metav1.Now()
	instance.DeletionTimestamp = &now
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		pvcNames: map[string]string{"vol-1": "test-ns/data"},
		pvNames:  map[string]string{},
	})
	stubAttachedFCDsWithUnmapped(t, map[string]FCDBackingDetails{"vol-1": batchBacking(1)},
		map[string]bool{"vol-x": true})
	clientset := k8sFake.NewClientset()
	failPVList(clientset)

	_, volumesToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(context.TODO(), &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	assert.Equal(t, detachPVCs(map[string]string{"data": "vol-1"}), volumesToDetach,
		"vol-x must not be detached; vol-1 still is")
	require.Error(t, volumeErr, "the failed lookup must be returned, so that the deletion is retried")
	assert.Contains(t, volumeErr.Error(), "vol-x")
}

// Full reconcile of the case above: vol-1 is detached, vol-x is left attached, and the finalizer of
// the instance is kept, so that the deletion is retried until vol-x can be checked.
func TestReconcileDeletionKeepsFinalizerWhenPVLookupFails(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Status.VolumeStatus = append(instance.Status.VolumeStatus,
		attachedVolumeStatus("disk-x", "data-x", "vol-x"))
	r := setTestEnvironment(&instance, true)
	volumeManager := &recordingVolumeManager{}
	r.volumeManager = volumeManager
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		pvcNames: map[string]string{"vol-1": "test-ns/data"},
		pvNames:  map[string]string{},
	})
	stubAttachedFCDsWithUnmapped(t, map[string]FCDBackingDetails{"vol-1": batchBacking(1)},
		map[string]bool{"vol-x": true})
	clientset := k8sFake.NewClientset()
	failPVList(clientset)
	stubBatchAttachmentReconcileClients(t, clientset)

	req := reconcile.Request{NamespacedName: types.NamespacedName{Name: instance.Name, Namespace: instance.Namespace}}
	res, err := r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.NotZero(t, res.RequeueAfter, "the deletion must be retried")
	assert.Equal(t, []string{"vol-1"}, volumeManager.detachedIDs, "only vol-1 is detached")

	updated := &v1alpha1.CnsNodeVMBatchAttachment{}
	require.NoError(t, r.client.Get(ctx, req.NamespacedName, updated))
	assert.Contains(t, updated.Finalizers, cnsoperatortypes.CNSFinalizer, "the finalizer must be kept")
}

// csiPV returns a PV of volumeID, claimed by namespace/pvc with uid, in the given phase.
func csiPV(name, volumeID, namespace, pvc string, uid types.UID, phase v1.PersistentVolumePhase) *v1.PersistentVolume {
	return &v1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1.PersistentVolumeSpec{
			PersistentVolumeSource: v1.PersistentVolumeSource{CSI: &v1.CSIPersistentVolumeSource{
				Driver: "csi.vsphere.vmware.com", VolumeHandle: volumeID}},
			ClaimRef: &v1.ObjectReference{Kind: "PersistentVolumeClaim", Namespace: namespace, Name: pvc, UID: uid},
		},
		Status: v1.PersistentVolumeStatus{Phase: phase},
	}
}

// A disk can have more than one PV, e.g. a Released PV of a deleted PVC and a new static PV that
// registers the same disk by volumeID. We cannot tell which PV owns the disk, so the stale entry
// (disk-x, data) of vol-x is never detached, whatever the PVs say. Each case is run with the PVs
// in both list orders, as the result must not depend on it.
func TestStaleUnmappedVolumeWithMoreThanOnePV(t *testing.T) {
	const ns = "test-ns"
	tests := []struct {
		name string
		pvs  []*v1.PersistentVolume
		pvc  *v1.PersistentVolumeClaim
		want staleVolumeAction
	}{
		{
			name: "both PVs claim the deleted PVC data",
			pvs: []*v1.PersistentVolume{
				csiPV("pvc-old", "vol-x", ns, "data", "uid-old", v1.VolumeReleased),
				csiPV("static-pv-vol-x", "vol-x", ns, "data", "uid-older", v1.VolumeReleased),
			},
			want: staleVolumeOrphan,
		},
		{
			name: "both PVs claim PVC data, which was recreated with another UID",
			pvs: []*v1.PersistentVolume{
				csiPV("pvc-old", "vol-x", ns, "data", "uid-old", v1.VolumeReleased),
				csiPV("static-pv-vol-x", "vol-x", ns, "data", "uid-older", v1.VolumeReleased),
			},
			pvc:  &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: ns, UID: "uid-new"}},
			want: staleVolumeOrphan,
		},
		{
			name: "PVC data still exists with the UID of one of the PVs",
			pvs: []*v1.PersistentVolume{
				csiPV("pvc-old", "vol-x", ns, "data", "uid-old", v1.VolumeReleased),
				csiPV("static-pv-vol-x", "vol-x", ns, "data", "uid-new", v1.VolumeReleased),
			},
			pvc:  &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: ns, UID: "uid-new"}},
			want: staleVolumeOrphan,
		},
		{
			name: "the new static PV is claimed by a PVC in another namespace",
			pvs: []*v1.PersistentVolume{
				csiPV("pvc-old", "vol-x", ns, "data", "uid-old", v1.VolumeReleased),
				csiPV("static-pv-vol-x", "vol-x", "other-ns", "imp", "", v1.VolumeAvailable),
			},
			want: staleVolumeOrphan,
		},
		{
			name: "one of the PVs is Bound",
			pvs: []*v1.PersistentVolume{
				csiPV("pvc-old", "vol-x", ns, "data", "uid-old", v1.VolumeReleased),
				csiPV("static-pv-vol-x", "vol-x", ns, "data", "uid-older", v1.VolumeBound),
			},
			want: staleVolumeOrphan,
		},
	}
	for _, tt := range tests {
		for _, reversed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/reversed=%v", tt.name, reversed), func(t *testing.T) {
				usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{pvNames: map[string]string{}})
				pvs := []*v1.PersistentVolume{tt.pvs[0], tt.pvs[1]}
				if reversed {
					pvs[0], pvs[1] = pvs[1], pvs[0]
				}
				var objects []runtime.Object
				for _, pv := range pvs {
					objects = append(objects, pv.DeepCopy())
				}
				if tt.pvc != nil {
					objects = append(objects, tt.pvc)
				}
				clientset := k8sFake.NewClientset(objects...)

				got, _ := classifyStaleUnmappedVolume(context.TODO(), clientset, newPVLookup(clientset),
					ns, "disk-x", "data", "vol-x")
				assert.Equal(t, tt.want, got)
			})
		}
	}
}

// On deletion, an unmapped disk with more than one PV is never detached, whatever the PVs say.
func TestOnDeletionUnmappedVolumeWithMoreThanOnePV(t *testing.T) {
	instance := setupTestCnsNodeVMBatchAttachment()
	ns := instance.Namespace
	tests := []struct {
		name string
		pvs  []*v1.PersistentVolume
		want bool
	}{
		{
			name: "both PVs claim PVC data in the instance's namespace",
			pvs: []*v1.PersistentVolume{
				csiPV("pvc-old", "vol-x", ns, "data", "uid-old", v1.VolumeReleased),
				csiPV("static-pv-vol-x", "vol-x", ns, "data", "", v1.VolumeAvailable),
			},
		},
		{
			name: "the new static PV is claimed by a PVC in another namespace",
			pvs: []*v1.PersistentVolume{
				csiPV("pvc-old", "vol-x", ns, "data", "uid-old", v1.VolumeReleased),
				csiPV("static-pv-vol-x", "vol-x", "other-ns", "imp", "", v1.VolumeAvailable),
			},
		},
		{
			name: "the PVs claim different PVCs in the instance's namespace",
			pvs: []*v1.PersistentVolume{
				csiPV("pvc-old", "vol-x", ns, "data", "uid-old", v1.VolumeReleased),
				csiPV("static-pv-vol-x", "vol-x", ns, "imp", "", v1.VolumeAvailable),
			},
		},
		{
			name: "one of the PVs is Bound",
			pvs: []*v1.PersistentVolume{
				csiPV("pvc-old", "vol-x", ns, "data", "uid-old", v1.VolumeReleased),
				csiPV("static-pv-vol-x", "vol-x", ns, "data", "uid-new", v1.VolumeBound),
			},
		},
	}
	for _, tt := range tests {
		for _, reversed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/reversed=%v", tt.name, reversed), func(t *testing.T) {
				usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{pvNames: map[string]string{}})
				pvs := []*v1.PersistentVolume{tt.pvs[0], tt.pvs[1]}
				if reversed {
					pvs[0], pvs[1] = pvs[1], pvs[0]
				}
				clientset := k8sFake.NewClientset(pvs[0].DeepCopy(), pvs[1].DeepCopy())

				got, err := isUnmappedVolumeOfInstance(context.TODO(), newPVLookup(clientset), &instance, "vol-x")
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			})
		}
	}
}

// specEntryOfRecreatedPVC returns an instance whose spec has disk-2 -> data, for a recreated PVC
// data. Its spec entry disk-2 has no CnsVolumeID and carries the error written while data was not
// bound yet. vol-old, the disk of the deleted PVC data, is still attached and has no entry.
func specEntryOfRecreatedPVC() *v1alpha1.CnsNodeVMBatchAttachment {
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = []v1alpha1.VolumeSpec{{Name: "disk-2",
		PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimSpec{ClaimName: "data"}}}
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{{Name: "disk-2",
		PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{ClaimName: "data",
			Conditions: []metav1.Condition{{Type: v1alpha1.ConditionAttached, Status: metav1.ConditionFalse,
				Reason: v1alpha1.ReasonAttachFailed, Message: "failed to find volumeID for PVC data"}}}}}
	return &instance
}

// The detach of vol-old must not rename the spec entry disk-2 of the recreated PVC data. vol-old
// gets its own ":detaching" entry instead.
func TestDetachOfOldDiskDoesNotRenameSpecEntryOfRecreatedPVC(t *testing.T) {
	instance := specEntryOfRecreatedPVC()

	updatePvcStatusEntryName(context.TODO(), instance, pendingOf(map[string]string{"data": "vol-old"}))

	require.NotNil(t, findVolumeStatus(instance, "disk-2"), "the spec entry of data must keep its name")
	assert.Empty(t, findVolumeStatus(instance, "disk-2").PersistentVolumeClaim.CnsVolumeID)
	detaching := findVolumeStatus(instance, "disk-2"+detachSuffix)
	require.NotNil(t, detaching, "vol-old must get its own detaching entry")
	assert.Equal(t, "vol-old", detaching.PersistentVolumeClaim.CnsVolumeID)
}

// A failed detach of vol-old must not be recorded on the spec entry disk-2 of the recreated PVC data.
func TestDetachErrorOfOldDiskIsNotRecordedOnSpecEntryOfRecreatedPVC(t *testing.T) {
	instance := specEntryOfRecreatedPVC()

	markDetachFailed(context.TODO(), instance, "vol-old", volumeToDetach{pvc: "data"},
		errors.New("detach failed"), v1alpha1.ReasonDetachFailed)

	for _, c := range findVolumeStatus(instance, "disk-2").PersistentVolumeClaim.Conditions {
		assert.NotEqual(t, v1alpha1.ConditionDetached, c.Type, "disk-2 is the spec entry of the new data")
	}
}

// Two stale entries share the unmapped disk vol-x: disk-a (data-a) and disk-b (data-b). Its PV was
// claimed by data-a, which is deleted, so disk-a on its own says detach. But data-b is not the
// PV's claimant, so disk-b says leave it attached. Each entry is classified on its own, so vol-x is
// not detached, whatever the order of the entries, and disk-b gets its own error.
func TestStaleEntriesOfSameUnmappedDiskAreClassifiedEach(t *testing.T) {
	entryA := attachedVolumeStatus("disk-a", "data-a", "vol-x")
	entryB := attachedVolumeStatus("disk-b", "data-b", "vol-x")
	for _, entries := range [][]v1alpha1.VolumeStatus{{entryA, entryB}, {entryB, entryA}} {
		t.Run(entries[0].Name+"-first", func(t *testing.T) {
			instance := setupTestCnsNodeVMBatchAttachment()
			instance.Spec.Volumes = nil
			instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{entries[0], entries[1]}
			r := setTestEnvironment(&instance, false)
			usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{pvNames: map[string]string{}})
			stubAttachedFCDsWithUnmapped(t, map[string]FCDBackingDetails{}, map[string]bool{"vol-x": true})
			clientset := k8sFake.NewClientset(batchTestPV("pv-x", "vol-x", "data-a", "uid-a", v1.VolumeReleased))

			_, volumesToDetach, _, _, _ := getVolumesToAttachAndDetach(context.TODO(), &instance, testVM(),
				clientset, r.cnsOperatorClient)
			assert.NotContains(t, volumesToDetach, "vol-x")
			entry := findVolumeStatus(&instance, "disk-b")
			require.NotNil(t, entry)
			cond := conditions.Get(&entry.PersistentVolumeClaim, v1alpha1.ConditionDetached)
			require.NotNil(t, cond, "disk-b must get its own error")
			assert.Contains(t, cond.Message, "status entry disk-b of PVC data-b")
		})
	}
}

// Two disks, vol-a and vol-b, both map to PVC data, which is not in spec. Reading PVC data fails
// for both. Each disk's entry must get its own error, naming its own volume, and the error of the
// reconcile must name both disks.
func TestPVCReadErrorOfDisksWithSamePVCNameKeepsErrorPerDisk(t *testing.T) {
	ctx := context.TODO()
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Spec.Volumes = nil
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{
		attachedVolumeStatus("disk-1", "data", "vol-a"),
		attachedVolumeStatus("disk-2", "data", "vol-b"),
	}
	r := setTestEnvironment(&instance, false)
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
		pvcNames: map[string]string{"vol-a": "test-ns/data", "vol-b": "test-ns/data"},
		pvNames:  map[string]string{"vol-a": "pv-a", "vol-b": "pv-b"},
	})
	stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-a": batchBacking(1), "vol-b": batchBacking(2)})
	clientset := k8sFake.NewClientset()
	clientset.PrependReactor("get", "persistentvolumeclaims", failPVCRequest("data"))

	_, volumesToDetach, _, volumeErr, err := getVolumesToAttachAndDetach(ctx, &instance, testVM(),
		clientset, r.cnsOperatorClient)
	require.NoError(t, err)
	assert.Empty(t, volumesToDetach)
	require.Error(t, volumeErr)
	assert.Contains(t, volumeErr.Error(), "to detach volume vol-a")
	assert.Contains(t, volumeErr.Error(), "to detach volume vol-b")

	for entry, own := range map[string]string{"disk-1": "vol-a", "disk-2": "vol-b"} {
		other := map[string]string{"vol-a": "vol-b", "vol-b": "vol-a"}[own]
		status := findVolumeStatus(&instance, entry)
		require.NotNil(t, status, entry)
		detached := conditions.Get(&status.PersistentVolumeClaim, v1alpha1.ConditionDetached)
		require.NotNil(t, detached, "%s must get its error", entry)
		assert.Contains(t, detached.Message, "to detach volume "+own, entry)
		assert.NotContains(t, detached.Message, other, "%s must not get the error of %s", entry, other)
	}
}

// TestPvcAnnotationPatchDoesNotRestoreRemovedKeys verifies that a key removed on the
// server after the cached PVC was read is not brought back by reserving or releasing the PVC.
func TestPvcAnnotationPatchDoesNotRestoreRemovedKeys(t *testing.T) {
	ctx := context.TODO()
	vmUUID := "test-vm-uuid"
	usedByKey := cnsoperatortypes.UsedByVMAnnotationPrefix + vmUUID
	staleKey := "cns.vmware.com/snapshotting-snapcontent-1"

	cached := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-pvc", Namespace: "default",
			Annotations: map[string]string{staleKey: "", "keep": "yes"},
		},
	}
	cached.UID = "test-pvc-uid"
	cached.Spec.VolumeName = "test-pv"
	pv := boundPVFor(cached, "test-volume-id")
	want := pvcIdentity{uid: cached.UID, volumeID: "test-volume-id"}
	// The server copy no longer has the marker.
	server := cached.DeepCopy()
	server.Annotations = map[string]string{"keep": "yes"}

	t.Run("add", func(t *testing.T) {
		usePVs(t, pv)
		client := k8sFake.NewClientset(server.DeepCopy())
		assert.NoError(t, reservePvcForAttach(ctx, client, cached.Name, cached.Namespace, vmUUID, want))
		got, err := client.CoreV1().PersistentVolumeClaims("default").Get(ctx, "test-pvc", metav1.GetOptions{})
		assert.NoError(t, err)
		assert.NotContains(t, got.Annotations, staleKey)
		assert.Contains(t, got.Annotations, usedByKey)
		assert.Equal(t, "yes", got.Annotations["keep"])
	})

	t.Run("remove", func(t *testing.T) {
		withKey := server.DeepCopy()
		withKey.Annotations[usedByKey] = ""
		client := k8sFake.NewClientset(withKey)
		cnsOperatorClient := fake.NewClientBuilder().WithScheme(schemeForCnsBatchAttachTests()).Build()
		assert.NoError(t, removePvcFinalizer(ctx, client, cnsOperatorClient, cached.Name, cached.Namespace, vmUUID))
		got, err := client.CoreV1().PersistentVolumeClaims("default").Get(ctx, "test-pvc", metav1.GetOptions{})
		assert.NoError(t, err)
		assert.NotContains(t, got.Annotations, usedByKey)
		assert.NotContains(t, got.Annotations, staleKey)
		assert.Equal(t, "yes", got.Annotations["keep"])
	})
}

func TestDetachCooldownUsesLastDetachingFallback(t *testing.T) {
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{
		attachedVolumeStatus("first"+detachSuffix, "data", ""),
		attachedVolumeStatus("second"+detachSuffix, "data", ""),
	}
	first := &instance.Status.VolumeStatus[0].PersistentVolumeClaim
	conditions.MarkError(first, v1alpha1.ConditionDetached, v1alpha1.ReasonDetachFailed, errors.New("older failure"))
	manager := &terminalFaultMockVolumeManager{terminalIDs: map[string]bool{"vol": true}}
	r := &Reconciler{volumeManager: manager}
	toDetach := map[string]volumeToDetach{"vol": {pvc: "data"}}
	for i := 0; i < 2; i++ {
		_, terminal := r.detachVolumes(context.Background(), nil, testVM(), toDetach, &instance)
		require.Contains(t, terminal, "vol")
	}
	assert.Equal(t, 1, manager.detachCalls["vol"])
	assert.Equal(t, v1alpha1.ReasonDetachFailed, findVolumeDetachedCondition(instance.Status.VolumeStatus[0]).Reason)
	assert.Equal(t, v1alpha1.ReasonDetachFailedTerminal,
		findVolumeDetachedCondition(instance.Status.VolumeStatus[1]).Reason)
}

func TestNewSpecGenerationRetriesTerminalDetach(t *testing.T) {
	instance := setupTestCnsNodeVMBatchAttachment()
	instance.Generation = 1
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{attachedVolumeStatus("disk", "data", "vol")}
	manager := &terminalFaultMockVolumeManager{terminalIDs: map[string]bool{"vol": true}}
	r := &Reconciler{volumeManager: manager}
	toDetach := map[string]volumeToDetach{"vol": {pvc: "data"}}
	_, terminal := r.detachVolumes(context.Background(), nil, testVM(), toDetach, &instance)
	require.Contains(t, terminal, "vol")
	_, terminal = r.detachVolumes(context.Background(), nil, testVM(), toDetach, &instance)
	require.Contains(t, terminal, "vol")
	require.Equal(t, 1, manager.detachCalls["vol"], "the same request should remain in cooldown")

	// The PVC was re-added and removed before the controller observed either update.
	instance.Generation += 2
	delete(manager.terminalIDs, "vol")
	failed, _ := r.detachVolumes(context.Background(), nil, testVM(), toDetach, &instance)
	assert.Empty(t, failed)
	assert.Equal(t, 2, manager.detachCalls["vol"])
}
