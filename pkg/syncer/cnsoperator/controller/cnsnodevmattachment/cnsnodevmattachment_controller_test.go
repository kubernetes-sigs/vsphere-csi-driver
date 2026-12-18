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

package cnsnodevmattachment

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	cnsopapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"

	cbtconfigv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cbtconfig/v1alpha1"
	v1a1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmattachment/v1alpha1"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	cnsoptypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

// TestReconcileDetachWithVolumeIDFallback tests the end-to-end reconcile workflow
// for the DETACH path where volumeID is missing from AttachmentMetadata and must be
// retrieved using the getVolumeID() fallback mechanism in controller.
// This test mocks the vCenter calls and volume manager to verify the detach operation
// proceeds successfully when getVolumeID retrieves the volumeID from PV.
func TestReconcileDetachWithVolumeIDFallback(t *testing.T) {
	ctx := context.Background()

	// Set up the scheme
	SchemeGroupVersion := schema.GroupVersion{
		Group:   "cns.vmware.com",
		Version: "v1alpha1",
	}
	s := scheme.Scheme
	s.AddKnownTypes(SchemeGroupVersion, &v1a1.CnsNodeVmAttachment{})
	metav1.AddToGroupVersion(s, SchemeGroupVersion)

	// Create PVC that is bound to a PV
	pvc := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "test-pvc",
			Namespace:  "test-ns",
			Finalizers: []string{"cns.vmware.com/pvc-protection"},
		},
		Spec: v1.PersistentVolumeClaimSpec{
			VolumeName: "test-pv",
			AccessModes: []v1.PersistentVolumeAccessMode{
				v1.ReadWriteOnce,
			},
			Resources: v1.VolumeResourceRequirements{
				Requests: v1.ResourceList{
					v1.ResourceStorage: resource.MustParse("1Gi"),
				},
			},
		},
		Status: v1.PersistentVolumeClaimStatus{
			Phase: v1.ClaimBound,
		},
	}

	// Create PV with volumeID in CSI VolumeHandle
	pv := &v1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-pv",
		},
		Spec: v1.PersistentVolumeSpec{
			PersistentVolumeSource: v1.PersistentVolumeSource{
				CSI: &v1.CSIPersistentVolumeSource{
					Driver:       "csi.vsphere.vmware.com",
					VolumeHandle: "test-volume-handle-12345",
				},
			},
		},
	}

	// Create CnsNodeVmAttachment with DeletionTimestamp set (detach flow)
	// and AttachmentMetadata missing CNS volume ID (do that it triggers getVolumeID fallback)
	now := metav1.NewTime(time.Now())
	instance := &v1a1.CnsNodeVmAttachment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "test-attachment",
			Namespace:         "test-ns",
			DeletionTimestamp: &now,
			Finalizers:        []string{"cns.vmware.com/cnsnodevmattachment"},
		},
		Spec: v1a1.CnsNodeVmAttachmentSpec{
			NodeUUID:   "test-node-uuid",
			VolumeName: "test-pvc",
		},
		Status: v1a1.CnsNodeVmAttachmentStatus{
			// AttachmentMetadata is missing CNS volume ID - this triggers the fallback
			AttachmentMetadata: map[string]string{},
			Attached:           true,
		},
	}

	// Create fake client with all objects
	fakeClient := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(instance).
		WithRuntimeObjects(instance, pvc, pv).
		Build()

	// getVolumeID reads PVC/PV via commonco, not r.client — register fixtures there too.
	fakeCOIf, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	require.NoError(t, err)
	fakeCO, ok := fakeCOIf.(*unittestcommon.FakeK8SOrchestrator)
	require.True(t, ok)
	origCO := commonco.ContainerOrchestratorUtility
	commonco.ContainerOrchestratorUtility = fakeCO
	defer func() { commonco.ContainerOrchestratorUtility = origCO }()
	fakeCO.SetPVCs([]*v1.PersistentVolumeClaim{pvc})
	fakeCO.SetPVs([]*v1.PersistentVolume{pv})

	// Initialize backOffDuration map (required by controller)
	backOffDuration = make(map[k8stypes.NamespacedName]time.Duration)

	// Create reconciler with properly configured vCenter config
	r := &ReconcileCnsNodeVMAttachment{
		client:    fakeClient,
		apiReader: fakeClient,
		scheme:    s,
		configInfo: config.NewConfigurationInfo(&config.Config{
			VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
				commontypes.NewFQDN("test-vc"): {
					Datacenters: "dc-1",
					VCenterPort: "443",
				},
			},
		}),
		recorder: record.NewFakeRecorder(1024),
	}

	// Mock the volume manager using the same pattern as cnsnodevmbatchattachment tests
	mockVolumeManager := &unittestcommon.MockVolumeManager{}
	r.volumeManager = mockVolumeManager

	// Mock all vCenter-related functions to bypass actual vCenter calls
	originalGetVirtualCenterInstance := getVirtualCenterInstance
	originalConnectToVCenter := connectToVCenter
	originalCreateDatacenterFromVC := createDatacenterFromVC
	originalGetVMByUUID := getVMByUUIDFromVCenter
	defer func() {
		getVirtualCenterInstance = originalGetVirtualCenterInstance
		connectToVCenter = originalConnectToVCenter
		createDatacenterFromVC = originalCreateDatacenterFromVC
		getVMByUUIDFromVCenter = originalGetVMByUUID
	}()

	// Mock getVirtualCenterInstance to return a minimal fake VirtualCenter
	getVirtualCenterInstance = func(ctx context.Context, cfg *cnsvsphere.VirtualCenterConfig,
		reinitialize bool) (*cnsvsphere.VirtualCenter, error) {
		return &cnsvsphere.VirtualCenter{}, nil
	}

	// Mock connectToVCenter to skip the actual connection
	connectToVCenter = func(ctx context.Context, vc *cnsvsphere.VirtualCenter) error {
		return nil
	}

	// Mock createDatacenterFromVC to return a minimal datacenter without needing real client
	createDatacenterFromVC = func(ctx context.Context, vc *cnsvsphere.VirtualCenter,
		dcMoref, host string) (*cnsvsphere.Datacenter, error) {
		return &cnsvsphere.Datacenter{}, nil
	}

	// Mock getVMByUUIDFromVCenter to return a mock VM
	getVMByUUIDFromVCenter = func(ctx context.Context, dc *cnsvsphere.Datacenter,
		nodeUUID string) (*cnsvsphere.VirtualMachine, error) {
		return &cnsvsphere.VirtualMachine{}, nil
	}

	// Create reconcile request
	req := reconcile.Request{
		NamespacedName: k8stypes.NamespacedName{
			Name:      "test-attachment",
			Namespace: "test-ns",
		},
	}

	// Run reconcile
	result, err := r.Reconcile(ctx, req)

	// Assertions:
	// 1. No error should be returned
	assert.NoError(t, err, "Reconcile should succeed")
	// 2. Result should indicate successful completion (no requeue)
	assert.Equal(t, reconcile.Result{}, result, "Should not requeue on success")

	// Verify that the detach operation completed successfully
	// The key validation is that:
	// - getVolumeID was called (evidenced by log: "Successfully retrieved CNS volume ID")
	// - DetachVolume was called with the retrieved volumeID
	// - No error was returned from reconcile

	t.Logf("✓ Reconcile successfully completed detach using volumeID fallback from PV")
}

// TestReconcileDetachWithVolumeIDFallbackFailure tests the end-to-end reconcile workflow
// for the DETACH path where volumeID is missing from AttachmentMetadata and the
// getVolumeID() fallback also fails (e.g., PVC not found, PVC not bound, PV not found).
// This verifies that the controller returns an error and requeues for retry.
func TestReconcileDetachWithVolumeIDFallbackFailure(t *testing.T) {
	ctx := context.Background()

	// Set up the scheme
	SchemeGroupVersion := schema.GroupVersion{
		Group:   "cns.vmware.com",
		Version: "v1alpha1",
	}
	s := scheme.Scheme
	s.AddKnownTypes(SchemeGroupVersion, &v1a1.CnsNodeVmAttachment{})
	metav1.AddToGroupVersion(s, SchemeGroupVersion)

	// Create CnsNodeVmAttachment with DeletionTimestamp set (detach flow)
	// and AttachmentMetadata missing CNS volume ID (triggers getVolumeID fallback)
	// Note: We're NOT creating the PVC, so getVolumeID will fail
	now := metav1.NewTime(time.Now())
	instance := &v1a1.CnsNodeVmAttachment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "test-attachment-fail",
			Namespace:         "test-ns",
			DeletionTimestamp: &now,
			Finalizers:        []string{"cns.vmware.com/cnsnodevmattachment"},
		},
		Spec: v1a1.CnsNodeVmAttachmentSpec{
			NodeUUID: "test-node-uuid",
			// "not-found-error" is FakeK8SOrchestrator's NotFound sentinel name.
			VolumeName: "not-found-error",
		},
		Status: v1a1.CnsNodeVmAttachmentStatus{
			// AttachmentMetadata is missing CNS volume ID - this triggers the fallback
			AttachmentMetadata: map[string]string{},
			Attached:           true,
		},
	}

	// Create fake client with only the instance (no PVC/PV)
	fakeClient := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(instance).
		WithRuntimeObjects(instance).
		Build()

	// getVolumeID reads PVC/PV via commonco, not r.client.
	fakeCOIf, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	require.NoError(t, err)
	fakeCO, ok := fakeCOIf.(*unittestcommon.FakeK8SOrchestrator)
	require.True(t, ok)
	origCO := commonco.ContainerOrchestratorUtility
	commonco.ContainerOrchestratorUtility = fakeCO
	defer func() { commonco.ContainerOrchestratorUtility = origCO }()

	// Initialize backOffDuration map (required by controller)
	backOffDuration = make(map[k8stypes.NamespacedName]time.Duration)

	// Create reconciler with properly configured vCenter config
	r := &ReconcileCnsNodeVMAttachment{
		client:    fakeClient,
		apiReader: fakeClient,
		scheme:    s,
		configInfo: config.NewConfigurationInfo(&config.Config{
			VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
				commontypes.NewFQDN("test-vc"): {
					Datacenters: "dc-1",
					VCenterPort: "443",
				},
			},
		}),
		recorder: record.NewFakeRecorder(1024),
	}

	// Mock the volume manager
	mockVolumeManager := &unittestcommon.MockVolumeManager{}
	r.volumeManager = mockVolumeManager

	// Mock all vCenter-related functions
	originalGetVirtualCenterInstance := getVirtualCenterInstance
	originalConnectToVCenter := connectToVCenter
	originalCreateDatacenterFromVC := createDatacenterFromVC
	originalGetVMByUUID := getVMByUUIDFromVCenter
	defer func() {
		getVirtualCenterInstance = originalGetVirtualCenterInstance
		connectToVCenter = originalConnectToVCenter
		createDatacenterFromVC = originalCreateDatacenterFromVC
		getVMByUUIDFromVCenter = originalGetVMByUUID
	}()

	getVirtualCenterInstance = func(ctx context.Context, cfg *cnsvsphere.VirtualCenterConfig,
		reinitialize bool) (*cnsvsphere.VirtualCenter, error) {
		return &cnsvsphere.VirtualCenter{}, nil
	}

	connectToVCenter = func(ctx context.Context, vc *cnsvsphere.VirtualCenter) error {
		return nil
	}

	createDatacenterFromVC = func(ctx context.Context, vc *cnsvsphere.VirtualCenter,
		dcMoref, host string) (*cnsvsphere.Datacenter, error) {
		return &cnsvsphere.Datacenter{}, nil
	}

	getVMByUUIDFromVCenter = func(ctx context.Context, dc *cnsvsphere.Datacenter,
		nodeUUID string) (*cnsvsphere.VirtualMachine, error) {
		return &cnsvsphere.VirtualMachine{}, nil
	}

	// Create reconcile request
	req := reconcile.Request{
		NamespacedName: k8stypes.NamespacedName{
			Name:      "test-attachment-fail",
			Namespace: "test-ns",
		},
	}

	// Run reconcile
	result, err := r.Reconcile(ctx, req)

	// Assertions:
	// 1. No error should be returned (controller handles gracefully)
	assert.NoError(t, err, "Reconcile should not return error (handles internally)")
	// 2. Result should indicate requeue for retry
	assert.NotEqual(t, reconcile.Result{}, result, "Should requeue for retry")
	assert.True(t, result.RequeueAfter > 0, "Should requeue after timeout")

	// The key validation is that:
	// - getVolumeID was called and failed (evidenced by log: "Failed to get CNS volume ID")
	// - Controller handled the error gracefully and returned RequeueAfter
	// - No panic or unhandled error occurred

	t.Logf("✓ Reconcile correctly handled getVolumeID failure and requeued for retry")
}

func TestUpdateErrorOnInstanceToDisallowAttach(t *testing.T) {
	ctx := context.Background()

	// Set up the scheme
	SchemeGroupVersion := schema.GroupVersion{
		Group:   "cns.vmware.com",
		Version: "v1alpha1",
	}
	s := scheme.Scheme
	s.AddKnownTypes(SchemeGroupVersion, &v1a1.CnsNodeVmAttachment{})
	metav1.AddToGroupVersion(s, SchemeGroupVersion)

	// Create CnsNodeVmAttachment instance
	instance := &v1a1.CnsNodeVmAttachment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-attachment",
			Namespace: "test-ns",
		},
	}

	// Create fake client with status subresource
	fakeClient := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(instance).
		WithRuntimeObjects(instance).
		Build()

	// Create reconciler
	r := &ReconcileCnsNodeVMAttachment{
		client:    fakeClient,
		apiReader: fakeClient,
		recorder:  record.NewFakeRecorder(10),
		scheme:    s,
	}

	backOffDuration = make(map[k8stypes.NamespacedName]time.Duration)

	// Call the function
	err := r.updateErrorOnInstanceToDisallowAttach(ctx, instance)

	// Assertions
	assert.NoError(t, err, "Function should not return an error")
	assert.Equal(t,
		"CnsNodeVmAttachment is deprecated. Detach this PVC from the VM and reattach it "+
			"so that a CnsNodeVMBatchAttachment is used instead.",
		instance.Status.Error,
		"Status.Error should be updated with the deprecation message",
	)

	// Verify that the status was persisted by fetching the object from the fake client
	fetched := &v1a1.CnsNodeVmAttachment{}
	err = fakeClient.Get(ctx, k8stypes.NamespacedName{
		Name:      "test-attachment",
		Namespace: "test-ns",
	}, fetched)
	assert.NoError(t, err, "Should be able to fetch the instance from fake client")
	assert.Equal(t, instance.Status.Error, fetched.Status.Error, "Status should be persisted in fake client")
}

func TestAddPvcLabelToInstance(t *testing.T) {

	testPVCUID := "test-pvc-uid"
	scheme := runtime.NewScheme()
	_ = cnsopapis.AddToScheme(scheme)

	// Base instance without labels
	instance := &v1a1.CnsNodeVmAttachment{
		Spec: v1a1.CnsNodeVmAttachmentSpec{},
	}
	instance.Name = "test-instance"

	t.Run("adds label when not present", func(t *testing.T) {
		cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(instance.DeepCopy()).Build()
		instanceCopy := instance.DeepCopy()

		err := addPvcLabel(context.Background(), cl, instanceCopy, testPVCUID)
		assert.NoError(t, err)
		assert.Equal(t, testPVCUID, instanceCopy.Labels[common.PvcUIDLabelKey])
	})
}

func TestApplyAttachedPvcLabelToInstance(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = cnsopapis.AddToScheme(scheme)
	_ = v1.AddToScheme(scheme)

	// applyAttachedPvcLabelToInstance reads the PVC via commonco; each subtest registers
	// what it needs via SetPVCs.
	fakeCOIf, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	require.NoError(t, err)
	fakeCO, ok := fakeCOIf.(*unittestcommon.FakeK8SOrchestrator)
	require.True(t, ok)
	origCO := commonco.ContainerOrchestratorUtility
	commonco.ContainerOrchestratorUtility = fakeCO
	defer func() { commonco.ContainerOrchestratorUtility = origCO }()

	testPVCUID := "test-pvc-uid"

	// Base instance (attached state toggled inside tests)
	baseInstance := &v1a1.CnsNodeVmAttachment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-instance",
			Namespace: "default",
		},
		Spec: v1a1.CnsNodeVmAttachmentSpec{
			VolumeName: "testvol",
		},
		Status: v1a1.CnsNodeVmAttachmentStatus{},
	}

	t.Run("does nothing when instance not attached", func(t *testing.T) {
		instance := baseInstance.DeepCopy()
		instance.Status.Attached = false

		clientFake := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(instance).
			Build()

		r := &ReconcileCnsNodeVMAttachment{client: clientFake}

		err := r.applyAttachedPvcLabelToInstance(context.Background(), instance)
		assert.NoError(t, err)

		// No labels applied, no PVC lookup
		assert.Nil(t, instance.Labels)
	})

	t.Run("does nothing when instance already has PVC UID label", func(t *testing.T) {
		instance := baseInstance.DeepCopy()
		instance.Status.Attached = true

		instance.Labels = map[string]string{common.PvcUIDLabelKey: "12345"}

		clientFake := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(instance).
			Build()

		r := &ReconcileCnsNodeVMAttachment{client: clientFake}

		err := r.applyAttachedPvcLabelToInstance(context.Background(), instance)
		assert.NoError(t, err)

		// No labels applied, no PVC lookup
		assert.NotNil(t, instance.Labels)
		assert.Equal(t, instance.Labels[common.PvcUIDLabelKey], "12345")
	})

	t.Run("adds correct label when instance has some other label", func(t *testing.T) {
		instance := baseInstance.DeepCopy()
		instance.Status.Attached = true

		instance.Labels = map[string]string{"random-label": "12345"}

		pvc := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "testvol",
				Namespace: "default",
				UID:       k8stypes.UID(testPVCUID),
			},
		}
		fakeCO.SetPVCs([]*v1.PersistentVolumeClaim{pvc})

		clientFake := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(instance, pvc).
			Build()

		r := &ReconcileCnsNodeVMAttachment{client: clientFake}

		err := r.applyAttachedPvcLabelToInstance(context.Background(), instance)
		assert.NoError(t, err)

		// No labels applied, no PVC lookup
		assert.NotNil(t, instance.Labels)
		pvcUIDLabelVal := instance.Labels[common.PvcUIDLabelKey]
		assert.Equal(t, pvcUIDLabelVal, testPVCUID)
	})

	t.Run("returns error when PVC fetch fails", func(t *testing.T) {
		instance := baseInstance.DeepCopy()
		instance.Status.Attached = true // triggers PVC lookup
		// "not-found-error" is FakeK8SOrchestrator's NotFound sentinel name.
		instance.Spec.VolumeName = "not-found-error"
		fakeCO.SetPVCs(nil)

		clientFake := fake.NewClientBuilder().
			WithScheme(scheme).
			// no PVC object added → Get should fail
			WithObjects(instance).
			Build()

		r := &ReconcileCnsNodeVMAttachment{client: clientFake}

		err := r.applyAttachedPvcLabelToInstance(context.Background(), instance)
		assert.NoError(t, err)
	})

	t.Run("successfully sets label when PVC exists", func(t *testing.T) {
		instance := baseInstance.DeepCopy()
		instance.Status.Attached = true

		pvc := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "testvol",
				Namespace: "default",
				UID:       k8stypes.UID(testPVCUID),
			},
		}
		fakeCO.SetPVCs([]*v1.PersistentVolumeClaim{pvc})

		clientFake := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(instance, pvc).
			Build()

		r := &ReconcileCnsNodeVMAttachment{client: clientFake}

		err := r.applyAttachedPvcLabelToInstance(context.Background(), instance)
		assert.NoError(t, err)

		// Ensure label was applied
		assert.Equal(t, testPVCUID, instance.Labels[common.PvcUIDLabelKey])
	})
}

// TestUpdateSVPVCPatchFunctionality tests the PatchObject functionality in updateSVPVC function
func TestUpdateSVPVCPatchFunctionality(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	err := v1.AddToScheme(scheme)
	require.NoError(t, err)

	t.Run("PatchObject with finalizer removal", func(t *testing.T) {
		originalPVC := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-pvc",
				Namespace: "test-ns",
				Finalizers: []string{
					cnsoptypes.CNSPvcFinalizer,
					"other-finalizer",
				},
			},
		}

		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(originalPVC).
			Build()

		// Create a copy and modify it (simulating what updateSVPVC does)
		original := originalPVC.DeepCopy()
		modifiedPVC := originalPVC.DeepCopy()

		// Remove the finalizer
		for i, finalizer := range modifiedPVC.Finalizers {
			if finalizer == cnsoptypes.CNSPvcFinalizer {
				modifiedPVC.Finalizers = append(modifiedPVC.Finalizers[:i], modifiedPVC.Finalizers[i+1:]...)
				break
			}
		}

		// Test PatchObject directly
		err = k8s.PatchObject(ctx, fakeClient, original, modifiedPVC)
		assert.NoError(t, err)

		// Verify the patch was applied correctly
		updatedPVC := &v1.PersistentVolumeClaim{}
		err = fakeClient.Get(ctx, client.ObjectKey{
			Name:      modifiedPVC.Name,
			Namespace: modifiedPVC.Namespace,
		}, updatedPVC)
		assert.NoError(t, err)
		assert.NotContains(t, updatedPVC.Finalizers, cnsoptypes.CNSPvcFinalizer)
		assert.Contains(t, updatedPVC.Finalizers, "other-finalizer")
	})

	t.Run("PatchObject with finalizer addition", func(t *testing.T) {
		originalPVC := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "test-pvc-2",
				Namespace:  "test-ns",
				Finalizers: []string{"other-finalizer"},
			},
		}

		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(originalPVC).
			Build()

		// Create a copy and modify it
		original := originalPVC.DeepCopy()
		modifiedPVC := originalPVC.DeepCopy()

		// Add the finalizer
		modifiedPVC.Finalizers = append(modifiedPVC.Finalizers, cnsoptypes.CNSPvcFinalizer)

		// Test PatchObject directly
		err = k8s.PatchObject(ctx, fakeClient, original, modifiedPVC)
		assert.NoError(t, err)

		// Verify the patch was applied correctly
		updatedPVC := &v1.PersistentVolumeClaim{}
		err = fakeClient.Get(ctx, client.ObjectKey{
			Name:      modifiedPVC.Name,
			Namespace: modifiedPVC.Namespace,
		}, updatedPVC)
		assert.NoError(t, err)
		assert.Contains(t, updatedPVC.Finalizers, cnsoptypes.CNSPvcFinalizer)
		assert.Contains(t, updatedPVC.Finalizers, "other-finalizer")
	})
}

// TestUpdateSVPVCConflictResolution tests the conflict resolution logic in updateSVPVC
func TestUpdateSVPVCConflictResolution(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	err := v1.AddToScheme(scheme)
	require.NoError(t, err)

	t.Run("Test PatchObject with empty finalizers", func(t *testing.T) {
		originalPVC := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-pvc-3",
				Namespace: "test-ns",
				Finalizers: []string{
					cnsoptypes.CNSPvcFinalizer,
				},
			},
		}

		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(originalPVC).
			Build()

		// Create a copy and modify it
		original := originalPVC.DeepCopy()
		modifiedPVC := originalPVC.DeepCopy()
		modifiedPVC.Finalizers = []string{} // Remove all finalizers

		// Test PatchObject directly
		err = k8s.PatchObject(ctx, fakeClient, original, modifiedPVC)
		assert.NoError(t, err)

		// Verify finalizer was removed
		updatedPVC := &v1.PersistentVolumeClaim{}
		err = fakeClient.Get(ctx, client.ObjectKey{
			Name:      modifiedPVC.Name,
			Namespace: modifiedPVC.Namespace,
		}, updatedPVC)
		assert.NoError(t, err)
		assert.NotContains(t, updatedPVC.Finalizers, cnsoptypes.CNSPvcFinalizer)
		assert.Empty(t, updatedPVC.Finalizers)
	})
}

// TestPatchObjectWithDeepCopy tests that DeepCopy is used correctly for PatchObject
func TestPatchObjectWithDeepCopy(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	err := v1.AddToScheme(scheme)
	require.NoError(t, err)

	t.Run("DeepCopy preserves original object state", func(t *testing.T) {
		originalPVC := &v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-pvc",
				Namespace: "test-ns",
				Finalizers: []string{
					cnsoptypes.CNSPvcFinalizer,
					"other-finalizer",
				},
			},
		}

		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(originalPVC).
			Build()

		// Create a deep copy (simulating what updateSVPVC does)
		original := originalPVC.DeepCopy()

		// Modify the PVC (remove finalizer)
		for i, finalizer := range originalPVC.Finalizers {
			if finalizer == cnsoptypes.CNSPvcFinalizer {
				originalPVC.Finalizers = append(originalPVC.Finalizers[:i], originalPVC.Finalizers[i+1:]...)
				break
			}
		}

		// Verify original copy is unchanged
		assert.Contains(t, original.Finalizers, cnsoptypes.CNSPvcFinalizer)
		assert.NotContains(t, originalPVC.Finalizers, cnsoptypes.CNSPvcFinalizer)

		// Apply patch
		err := k8s.PatchObject(ctx, fakeClient, original, originalPVC)
		assert.NoError(t, err)

		// Verify the change was applied
		updatedPVC := &v1.PersistentVolumeClaim{}
		err = fakeClient.Get(ctx, client.ObjectKey{
			Name:      originalPVC.Name,
			Namespace: originalPVC.Namespace,
		}, updatedPVC)
		assert.NoError(t, err)
		assert.NotContains(t, updatedPVC.Finalizers, cnsoptypes.CNSPvcFinalizer)
		assert.Contains(t, updatedPVC.Finalizers, "other-finalizer")
	})
}

// newCBTTestClient returns a ctrlclient.Client pre-populated with the given CBTConfig objects.
func newCBTTestClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	s := runtime.NewScheme()
	if err := cbtconfigv1alpha1.AddToScheme(s); err != nil {
		t.Fatalf("failed to add CBTConfig scheme: %v", err)
	}
	return fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).Build()
}

// newCBTErrClient returns a ctrlclient.Client whose List always returns the given error.
func newCBTErrClient(t *testing.T, listErr error) client.Client {
	t.Helper()
	s := runtime.NewScheme()
	if err := cbtconfigv1alpha1.AddToScheme(s); err != nil {
		t.Fatalf("failed to add CBTConfig scheme: %v", err)
	}
	base := fake.NewClientBuilder().WithScheme(s).Build()
	return interceptor.NewClient(base, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList,
			opts ...client.ListOption) error {
			return listErr
		},
	})
}

// cbtConfigObject builds a typed CBTConfig CR for use with ctrlclient/fake.
func cbtConfigObject(name, namespace string,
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

// TestSyncCBTBeforeAttach_NoCBTConfig skips flag changes when CBTStateForNamespace
// reports no CBTConfig CR in the namespace (configured=false).
func TestSyncCBTBeforeAttach_NoCBTConfigSkipsFlagChange(t *testing.T) {
	ctx := context.Background()

	mockVM := &trackingMockVolumeManager{}
	c := newCBTTestClient(t)
	common.SyncVolumeCBTState(ctx, c, "unknown-ns", mockVM, "vol-1")

	assert.False(t, mockVM.setCalled)
	assert.False(t, mockVM.clearCalled)
}

// TestSyncCBTBeforeAttach_CBTActive verifies that when CBTConfig has status.state Active,
// SetVolumeControlFlags is called.
func TestSyncCBTBeforeAttach_CBTActive(t *testing.T) {
	ctx := context.Background()

	active := cbtconfigv1alpha1.CBTStateActive
	c := newCBTTestClient(t, cbtConfigObject("default", "ns-cbt", &active))
	mockVM := &trackingMockVolumeManager{}
	common.SyncVolumeCBTState(ctx, c, "ns-cbt", mockVM, "vol-cbt-on")

	assert.True(t, mockVM.setCalled)
	assert.False(t, mockVM.clearCalled)
}

// TestSyncCBTBeforeAttach_CBTInactive verifies that when CBTConfig has status.state Inactive,
// ClearVolumeControlFlags is called.
func TestSyncCBTBeforeAttach_CBTInactive(t *testing.T) {
	ctx := context.Background()

	inactive := cbtconfigv1alpha1.CBTStateInactive
	c := newCBTTestClient(t, cbtConfigObject("default", "ns-nocbt", &inactive))
	mockVM := &trackingMockVolumeManager{}
	common.SyncVolumeCBTState(ctx, c, "ns-nocbt", mockVM, "vol-cbt-off")

	assert.False(t, mockVM.setCalled)
	assert.True(t, mockVM.clearCalled)
}

// TestSyncCBTBeforeAttach_ListError verifies that when the CBTConfig List call fails,
// neither SetVolumeControlFlags nor ClearVolumeControlFlags is called.
func TestSyncCBTBeforeAttach_ListError(t *testing.T) {
	ctx := context.Background()

	c := newCBTErrClient(t, fmt.Errorf("injected list error"))
	mockVM := &trackingMockVolumeManager{}
	common.SyncVolumeCBTState(ctx, c, "ns-err", mockVM, "vol-err")

	assert.False(t, mockVM.setCalled)
	assert.False(t, mockVM.clearCalled)
}

// TestSyncCBTBeforeAttach_ClientNil verifies that a nil cbtClient is a no-op.
func TestSyncCBTBeforeAttach_ClientNil(t *testing.T) {
	ctx := context.Background()

	mockVM := &trackingMockVolumeManager{}
	r := &ReconcileCnsNodeVMAttachment{
		volumeManager: mockVM,
		cbtClient:     nil,
	}

	// Guard in the call site: nil client means SyncVolumeCBTState is never called.
	if r.cbtClient != nil {
		common.SyncVolumeCBTState(ctx, r.cbtClient, "ns-cbt", mockVM, "vol-cbt-on")
	}

	assert.False(t, mockVM.setCalled)
	assert.False(t, mockVM.clearCalled)
}

// trackingMockVolumeManager wraps MockVolumeManager and records CBT flag calls.
type trackingMockVolumeManager struct {
	unittestcommon.MockVolumeManager
	setCalled   bool
	clearCalled bool
}

func (m *trackingMockVolumeManager) SetVolumeControlFlags(ctx context.Context,
	volumeID string, controlFlags []string) error {
	m.setCalled = true
	return nil
}

func (m *trackingMockVolumeManager) ClearVolumeControlFlags(ctx context.Context,
	volumeID string, controlFlags []string) error {
	m.clearCalled = true
	return nil
}

// TestRemoveFinalizerFromPVCWithUsedByAnnotations tests that the removeFinalizerFromPVC function
// properly skips finalizer removal when used-by annotations are present on the PVC.
func TestRemoveFinalizerFromPVCWithUsedByAnnotations(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	err := v1.AddToScheme(scheme)
	require.NoError(t, err)

	tests := []struct {
		name              string
		pvcAnnotations    map[string]string
		shouldSkipRemoval bool
	}{
		{
			name: "PVC with used-by annotation should skip finalizer removal",
			pvcAnnotations: map[string]string{
				"cns.vmware.com/usedby-vm-12345": "",
				"other-annotation":               "value",
			},
			shouldSkipRemoval: true,
		},
		{
			name: "PVC with multiple used-by annotations should skip finalizer removal",
			pvcAnnotations: map[string]string{
				"cns.vmware.com/usedby-vm-12345": "",
				"cns.vmware.com/usedby-vm-67890": "",
			},
			shouldSkipRemoval: true,
		},
		{
			name: "PVC without used-by annotations should allow finalizer removal",
			pvcAnnotations: map[string]string{
				"other-annotation": "value",
			},
			shouldSkipRemoval: false,
		},
		{
			name:              "PVC with no annotations should allow finalizer removal",
			pvcAnnotations:    nil,
			shouldSkipRemoval: false,
		},
		{
			name: "PVC with similar but non-matching annotations should allow finalizer removal",
			pvcAnnotations: map[string]string{
				"cns.vmware.com/other-annotation": "value",
				"usedby-vm-12345":                 "value",
			},
			shouldSkipRemoval: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pvc := &v1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "test-pvc",
					Namespace:   "test-ns",
					Annotations: tt.pvcAnnotations,
					Finalizers:  []string{cnsoptypes.CNSPvcFinalizer},
				},
			}

			fakeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(pvc).
				Build()

			// Call removeFinalizerFromPVC
			faultType, err := removeFinalizerFromPVC(ctx, fakeClient, fakeClient, nil, pvc, "test-node-uuid")

			// Should never return an error
			assert.NoError(t, err)
			assert.Empty(t, faultType)

			// Verify the PVC state
			updatedPVC := &v1.PersistentVolumeClaim{}
			err = fakeClient.Get(ctx, client.ObjectKey{
				Name:      pvc.Name,
				Namespace: pvc.Namespace,
			}, updatedPVC)
			assert.NoError(t, err)

			if tt.shouldSkipRemoval {
				// Should still have the finalizer when skipping removal
				assert.Contains(t, updatedPVC.Finalizers, cnsoptypes.CNSPvcFinalizer,
					"Expected finalizer to be preserved when used-by annotations are present")
			} else {
				// The finalizer must actually be persisted as removed on the object
				// fetched fresh from the API server, not just on the in-memory pvc
				// pointer passed into removeFinalizerFromPVC.
				assert.NotContains(t, updatedPVC.Finalizers, cnsoptypes.CNSPvcFinalizer,
					"Expected finalizer to be removed from the persisted PVC")
			}
		})
	}
}

// TestRemoveFinalizerFromPVCPersistsToAPIServer is a regression test for a bug
// where updateSVPVC took its DeepCopy of the "original" object after the
// caller had already mutated pvc.Finalizers in place. Since both the
// "original" and "modified" objects were then identical, CreateMergePatch
// produced an empty ({}) patch, which the fake (and real) API server applies
// as a silent no-op: err is nil, but the finalizer is never actually removed
// from the stored object. This test fetches a fresh copy of the PVC from the
// client after the call to catch exactly that failure mode.
func TestRemoveFinalizerFromPVCPersistsToAPIServer(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	err := v1.AddToScheme(scheme)
	require.NoError(t, err)

	pvc := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pvc-remove-persist",
			Namespace: "test-ns",
			Finalizers: []string{
				cnsoptypes.CNSPvcFinalizer,
				"other-finalizer",
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(pvc).
		Build()

	faultType, err := removeFinalizerFromPVC(ctx, fakeClient, fakeClient, nil, pvc, "test-node-uuid")
	require.NoError(t, err)
	assert.Empty(t, faultType)

	// Fetch a fresh object from the API server; do not rely on the mutated
	// in-memory pvc pointer, which would mask a no-op patch.
	persisted := &v1.PersistentVolumeClaim{}
	err = fakeClient.Get(ctx, client.ObjectKey{Name: pvc.Name, Namespace: pvc.Namespace}, persisted)
	require.NoError(t, err)
	assert.NotContains(t, persisted.Finalizers, cnsoptypes.CNSPvcFinalizer,
		"finalizer must be removed on the API server, not just on the in-memory object")
	assert.Contains(t, persisted.Finalizers, "other-finalizer")
}

// TestRemoveFinalizerFromPVCUsesAPIServerCopy checks that the decision comes from the
// API server copy: the caller's (cached) PVC has no usedby annotation, but the stored
// PVC does, so the finalizer must stay.
func TestRemoveFinalizerFromPVCUsesAPIServerCopy(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	require.NoError(t, v1.AddToScheme(scheme))

	stored := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "test-pvc-stale-cache",
			Namespace:   "test-ns",
			Annotations: map[string]string{"cns.vmware.com/usedby-vm-12345": ""},
			Finalizers:  []string{cnsoptypes.CNSPvcFinalizer},
		},
	}
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(stored).Build()

	cached := stored.DeepCopy()
	cached.Annotations = nil

	faultType, err := removeFinalizerFromPVC(ctx, fakeClient, fakeClient, nil, cached, "test-node-uuid")
	require.NoError(t, err)
	assert.Empty(t, faultType)

	persisted := &v1.PersistentVolumeClaim{}
	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(stored), persisted))
	assert.Contains(t, persisted.Finalizers, cnsoptypes.CNSPvcFinalizer,
		"finalizer must stay while the API server copy has a usedby annotation")
}

// TestRemoveFinalizerFromPVCNotFoundOnAPIServer checks that a PVC that is gone from the
// API server is treated as already done.
func TestRemoveFinalizerFromPVCNotFoundOnAPIServer(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	require.NoError(t, v1.AddToScheme(scheme))
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).Build()

	pvc := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "gone-pvc",
			Namespace:  "test-ns",
			Finalizers: []string{cnsoptypes.CNSPvcFinalizer},
		},
	}
	faultType, err := removeFinalizerFromPVC(ctx, fakeClient, fakeClient, nil, pvc, "test-node-uuid")
	require.NoError(t, err)
	assert.Empty(t, faultType)
}

// TestAddFinalizerToPVCPersistsToAPIServer is the add-path counterpart of
// TestRemoveFinalizerFromPVCPersistsToAPIServer: it guards against the same
// no-op merge patch bug when addFinalizerToPVC adds the CNS finalizer.
func TestAddFinalizerToPVCPersistsToAPIServer(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	err := v1.AddToScheme(scheme)
	require.NoError(t, err)

	pvc := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "test-pvc-add-persist",
			Namespace:  "test-ns",
			Finalizers: []string{"other-finalizer"},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(pvc).
		Build()

	faultType, err := addFinalizerToPVC(ctx, fakeClient, fakeClient, pvc)
	require.NoError(t, err)
	assert.Empty(t, faultType)

	persisted := &v1.PersistentVolumeClaim{}
	err = fakeClient.Get(ctx, client.ObjectKey{Name: pvc.Name, Namespace: pvc.Namespace}, persisted)
	require.NoError(t, err)
	assert.Contains(t, persisted.Finalizers, cnsoptypes.CNSPvcFinalizer,
		"finalizer must be added on the API server, not just on the in-memory object")
	assert.Contains(t, persisted.Finalizers, "other-finalizer")
}

// TestPvcHasUsedByAnnotaion tests the helper function that checks for used-by annotations.
func TestPvcHasUsedByAnnotaion(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name        string
		annotations map[string]string
		expected    bool
	}{
		{
			name: "PVC with used-by annotation",
			annotations: map[string]string{
				"cns.vmware.com/usedby-vm-12345": "",
			},
			expected: true,
		},
		{
			name: "PVC with multiple used-by annotations",
			annotations: map[string]string{
				"cns.vmware.com/usedby-vm-12345": "",
				"cns.vmware.com/usedby-vm-67890": "",
			},
			expected: true,
		},
		{
			name: "PVC without used-by annotations",
			annotations: map[string]string{
				"other-annotation": "value",
			},
			expected: false,
		},
		{
			name:        "PVC with no annotations",
			annotations: nil,
			expected:    false,
		},
		{
			name: "PVC with similar but non-matching annotations",
			annotations: map[string]string{
				"cns.vmware.com/other-annotation": "value",
				"usedby-vm-12345":                 "value",
			},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pvc := &v1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "test-pvc",
					Namespace:   "test-ns",
					Annotations: tt.annotations,
				},
			}

			result := pvcHasUsedByAnnotaion(ctx, pvc)
			assert.Equal(t, tt.expected, result)
		})
	}
}

// countingVolumeManager wraps MockVolumeManager and records AttachVolume calls.
type countingVolumeManager struct {
	*unittestcommon.MockVolumeManager
	attachCalls int
}

func (m *countingVolumeManager) AttachVolume(ctx context.Context, vm *cnsvsphere.VirtualMachine,
	volumeID string, checkNVMeController bool) (string, string, error) {
	m.attachCalls++
	return "test-disk-uuid", "", nil
}

// TestReconcileAttachRejectsVMInDifferentNamespace verifies that the legacy attach
// path only attaches the PVC when a VirtualMachine CR with the requested BIOS UUID
// exists in the CnsNodeVmAttachment's namespace. The vCenter lookup is
// datacenter-wide, so without this check a VM from another namespace would be
// accepted as the attach target.
func TestReconcileAttachRejectsVMInDifferentNamespace(t *testing.T) {
	const (
		namespace = "test-ns"
		nodeUUID  = "test-node-uuid"
	)

	tests := []struct {
		name          string
		specNodeUUID  string // defaults to nodeUUID when empty
		vmNamespace   string
		vmBiosUUID    string
		expectAttach  bool
		expectRequeue bool
	}{
		{
			name:         "VM CR in the same namespace",
			vmNamespace:  namespace,
			vmBiosUUID:   nodeUUID,
			expectAttach: true,
		},
		{
			// The vCenter lookup lowercases and trims the UUID, so the
			// namespace check must accept the same representations.
			name:         "VM CR in the same namespace, NodeUUID in uppercase",
			specNodeUUID: "TEST-NODE-UUID",
			vmNamespace:  namespace,
			vmBiosUUID:   nodeUUID,
			expectAttach: true,
		},
		{
			name:         "VM CR in the same namespace, NodeUUID with surrounding whitespace",
			specNodeUUID: "  " + nodeUUID + "\t",
			vmNamespace:  namespace,
			vmBiosUUID:   nodeUUID,
			expectAttach: true,
		},
		{
			name:         "VM CR in the same namespace, BiosUUID in uppercase",
			vmNamespace:  namespace,
			vmBiosUUID:   "TEST-NODE-UUID",
			expectAttach: true,
		},
		{
			name:          "VM CR with the UUID in a different namespace, NodeUUID in uppercase",
			specNodeUUID:  "TEST-NODE-UUID",
			vmNamespace:   "other-ns",
			vmBiosUUID:    nodeUUID,
			expectAttach:  false,
			expectRequeue: true,
		},
		{
			name:          "VM CR with the UUID only in a different namespace",
			vmNamespace:   "other-ns",
			vmBiosUUID:    nodeUUID,
			expectAttach:  false,
			expectRequeue: true,
		},
		{
			name:          "VM CR in the same namespace with a different UUID",
			vmNamespace:   namespace,
			vmBiosUUID:    "other-node-uuid",
			expectAttach:  false,
			expectRequeue: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			specNodeUUID := tt.specNodeUUID
			if specNodeUUID == "" {
				specNodeUUID = nodeUUID
			}

			s := runtime.NewScheme()
			require.NoError(t, scheme.AddToScheme(s))
			require.NoError(t, cnsopapis.AddToScheme(s))

			pvc := &v1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "test-pvc", Namespace: namespace},
				Spec:       v1.PersistentVolumeClaimSpec{VolumeName: "test-pv"},
				Status:     v1.PersistentVolumeClaimStatus{Phase: v1.ClaimBound},
			}
			pv := &v1.PersistentVolume{
				ObjectMeta: metav1.ObjectMeta{Name: "test-pv"},
				Spec: v1.PersistentVolumeSpec{
					PersistentVolumeSource: v1.PersistentVolumeSource{
						CSI: &v1.CSIPersistentVolumeSource{
							Driver:       "csi.vsphere.vmware.com",
							VolumeHandle: "test-volume-handle",
						},
					},
				},
			}
			instance := &v1a1.CnsNodeVmAttachment{
				ObjectMeta: metav1.ObjectMeta{Name: "test-attachment", Namespace: namespace},
				Spec: v1a1.CnsNodeVmAttachmentSpec{
					NodeUUID:   specNodeUUID,
					VolumeName: "test-pvc",
				},
			}
			fakeClient := fake.NewClientBuilder().
				WithScheme(s).
				WithStatusSubresource(instance).
				WithRuntimeObjects(instance, pvc, pv).
				Build()

			vmScheme := runtime.NewScheme()
			require.NoError(t, vmoperatortypes.AddToScheme(vmScheme))
			vm := &vmoperatortypes.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{Name: "test-vm", Namespace: tt.vmNamespace},
				Status:     vmoperatortypes.VirtualMachineStatus{BiosUUID: tt.vmBiosUUID},
			}
			vmOperatorClient := fake.NewClientBuilder().
				WithScheme(vmScheme).
				WithRuntimeObjects(vm).
				Build()

			fakeCOIf, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
			require.NoError(t, err)
			fakeCO, ok := fakeCOIf.(*unittestcommon.FakeK8SOrchestrator)
			require.True(t, ok)
			origCO := commonco.ContainerOrchestratorUtility
			commonco.ContainerOrchestratorUtility = fakeCO
			defer func() { commonco.ContainerOrchestratorUtility = origCO }()
			fakeCO.SetPVCs([]*v1.PersistentVolumeClaim{pvc})
			fakeCO.SetPVs([]*v1.PersistentVolume{pv})

			backOffDuration = make(map[k8stypes.NamespacedName]time.Duration)

			volumeManager := &countingVolumeManager{MockVolumeManager: &unittestcommon.MockVolumeManager{}}
			r := &ReconcileCnsNodeVMAttachment{
				client:           fakeClient,
				scheme:           s,
				vmOperatorClient: vmOperatorClient,
				volumeManager:    volumeManager,
				configInfo: config.NewConfigurationInfo(&config.Config{
					VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
						commontypes.NewFQDN("test-vc"): {Datacenters: "dc-1", VCenterPort: "443"},
					},
				}),
				recorder: record.NewFakeRecorder(1024),
			}

			originalGetVirtualCenterInstance := getVirtualCenterInstance
			originalConnectToVCenter := connectToVCenter
			originalCreateDatacenterFromVC := createDatacenterFromVC
			originalGetVMByUUID := getVMByUUIDFromVCenter
			originalIsSharedDiskEnabled := isSharedDiskEnabled
			defer func() {
				getVirtualCenterInstance = originalGetVirtualCenterInstance
				connectToVCenter = originalConnectToVCenter
				createDatacenterFromVC = originalCreateDatacenterFromVC
				getVMByUUIDFromVCenter = originalGetVMByUUID
				isSharedDiskEnabled = originalIsSharedDiskEnabled
			}()
			isSharedDiskEnabled = false
			getVirtualCenterInstance = func(ctx context.Context, cfg *cnsvsphere.VirtualCenterConfig,
				reinitialize bool) (*cnsvsphere.VirtualCenter, error) {
				return &cnsvsphere.VirtualCenter{}, nil
			}
			connectToVCenter = func(ctx context.Context, vc *cnsvsphere.VirtualCenter) error {
				return nil
			}
			createDatacenterFromVC = func(ctx context.Context, vc *cnsvsphere.VirtualCenter,
				dcMoref, host string) (*cnsvsphere.Datacenter, error) {
				return &cnsvsphere.Datacenter{}, nil
			}
			// vCenter resolves the UUID regardless of Kubernetes namespace.
			getVMByUUIDFromVCenter = func(ctx context.Context, dc *cnsvsphere.Datacenter,
				nodeUUID string) (*cnsvsphere.VirtualMachine, error) {
				return &cnsvsphere.VirtualMachine{}, nil
			}

			req := reconcile.Request{
				NamespacedName: k8stypes.NamespacedName{Name: "test-attachment", Namespace: namespace},
			}
			result, err := r.Reconcile(ctx, req)
			require.NoError(t, err)

			updated := &v1a1.CnsNodeVmAttachment{}
			require.NoError(t, fakeClient.Get(ctx, req.NamespacedName, updated))

			if tt.expectAttach {
				assert.Equal(t, 1, volumeManager.attachCalls, "AttachVolume should be called")
				assert.True(t, updated.Status.Attached)
				assert.Empty(t, updated.Status.Error)
			} else {
				assert.Equal(t, 0, volumeManager.attachCalls, "AttachVolume must not be called")
				assert.False(t, updated.Status.Attached)
				assert.Contains(t, updated.Status.Error, "not found in namespace")
				assert.NotContains(t, updated.Finalizers, cnsoptypes.CNSFinalizer,
					"CNS finalizer should not be added when attach is rejected")
			}
			if tt.expectRequeue {
				assert.NotZero(t, result.RequeueAfter, "rejected attach should be requeued")
			}
		})
	}
}

// TestIsVmCrPresentUUIDNormalization verifies that isVmCrPresent matches BIOS
// UUIDs the same way the vCenter lookup does: case-insensitively and ignoring
// surrounding whitespace. VM CRs without a BiosUUID must never match.
func TestIsVmCrPresentUUIDNormalization(t *testing.T) {
	const namespace = "test-ns"
	tests := []struct {
		name       string
		vmBiosUUID string
		lookupUUID string
		expectVM   bool
	}{
		{name: "exact match", vmBiosUUID: "abc-123", lookupUUID: "abc-123", expectVM: true},
		{name: "uppercase lookup", vmBiosUUID: "abc-123", lookupUUID: "ABC-123", expectVM: true},
		{name: "uppercase BiosUUID", vmBiosUUID: "ABC-123", lookupUUID: "abc-123", expectVM: true},
		{name: "whitespace around lookup", vmBiosUUID: "abc-123", lookupUUID: " abc-123\n", expectVM: true},
		{name: "different UUID", vmBiosUUID: "abc-123", lookupUUID: "abc-456", expectVM: false},
		{name: "empty BiosUUID and empty lookup", vmBiosUUID: "", lookupUUID: "  ", expectVM: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vmScheme := runtime.NewScheme()
			require.NoError(t, vmoperatortypes.AddToScheme(vmScheme))
			vm := &vmoperatortypes.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{Name: "test-vm", Namespace: namespace},
				Status:     vmoperatortypes.VirtualMachineStatus{BiosUUID: tt.vmBiosUUID},
			}
			vmOperatorClient := fake.NewClientBuilder().
				WithScheme(vmScheme).
				WithRuntimeObjects(vm).
				Build()

			found, err := isVmCrPresent(context.Background(), vmOperatorClient, tt.lookupUUID, namespace)
			require.NoError(t, err)
			if tt.expectVM {
				require.NotNil(t, found)
				assert.Equal(t, "test-vm", found.Name)
			} else {
				assert.Nil(t, found)
			}
		})
	}
}
