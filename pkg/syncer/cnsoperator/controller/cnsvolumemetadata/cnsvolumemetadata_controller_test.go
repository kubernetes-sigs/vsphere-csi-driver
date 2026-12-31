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

package cnsvolumemetadata

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	cnstypes "github.com/vmware/govmomi/cns/types"
	vim25types "github.com/vmware/govmomi/vim25/types"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlruntimefake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	cnsoperatorapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	cnsvolumemetadatav1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumemetadata/v1alpha1"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

func TestCnsVolumeMetadata_PatchOperations(t *testing.T) {
	ctx := context.Background()

	// Setup scheme
	testScheme := runtime.NewScheme()
	err := cnsoperatorapis.AddToScheme(testScheme)
	assert.NoError(t, err)

	tests := []struct {
		name      string
		setupFunc func() (client.Client, *cnsvolumemetadatav1alpha1.CnsVolumeMetadata,
			*cnsvolumemetadatav1alpha1.CnsVolumeMetadata)
		expectError  bool
		validateFunc func(t *testing.T, client client.Client, original *cnsvolumemetadatav1alpha1.CnsVolumeMetadata)
	}{
		{
			name: "Patch finalizer addition",
			setupFunc: func() (client.Client, *cnsvolumemetadatav1alpha1.CnsVolumeMetadata,
				*cnsvolumemetadatav1alpha1.CnsVolumeMetadata) {
				original := &cnsvolumemetadatav1alpha1.CnsVolumeMetadata{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-volume",
						Namespace: "test-namespace",
					},
					Spec: cnsvolumemetadatav1alpha1.CnsVolumeMetadataSpec{
						VolumeNames:    []string{"volume1"},
						EntityType:     cnsvolumemetadatav1alpha1.CnsOperatorEntityTypePV,
						GuestClusterID: "test-cluster",
						EntityName:     "test-entity",
						EntityReferences: []cnsvolumemetadatav1alpha1.CnsOperatorEntityReference{
							{
								EntityType: "PERSISTENT_VOLUME",
								EntityName: "test-pv",
								ClusterID:  "test-cluster",
							},
						},
					},
				}

				fakeClient := ctrlruntimefake.NewClientBuilder().
					WithScheme(testScheme).
					WithObjects(original).
					Build()

				modified := original.DeepCopy()
				modified.Finalizers = append(modified.Finalizers, cnsoperatortypes.CNSFinalizer)

				return fakeClient, original, modified
			},
			expectError: false,
			validateFunc: func(t *testing.T, client client.Client, original *cnsvolumemetadatav1alpha1.CnsVolumeMetadata) {
				// Retrieve the updated instance
				retrieved := &cnsvolumemetadatav1alpha1.CnsVolumeMetadata{}
				key := types.NamespacedName{Name: original.Name, Namespace: original.Namespace}
				err := client.Get(ctx, key, retrieved)
				assert.NoError(t, err)

				// Verify finalizer was added
				assert.Contains(t, retrieved.Finalizers, cnsoperatortypes.CNSFinalizer)
			},
		},
		{
			name: "Patch status update",
			setupFunc: func() (client.Client, *cnsvolumemetadatav1alpha1.CnsVolumeMetadata,
				*cnsvolumemetadatav1alpha1.CnsVolumeMetadata) {
				original := &cnsvolumemetadatav1alpha1.CnsVolumeMetadata{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-volume-status",
						Namespace: "test-namespace",
					},
					Spec: cnsvolumemetadatav1alpha1.CnsVolumeMetadataSpec{
						VolumeNames:    []string{"volume1"},
						EntityType:     cnsvolumemetadatav1alpha1.CnsOperatorEntityTypePV,
						GuestClusterID: "test-cluster",
						EntityName:     "test-entity",
						EntityReferences: []cnsvolumemetadatav1alpha1.CnsOperatorEntityReference{
							{
								EntityType: "PERSISTENT_VOLUME",
								EntityName: "test-pv",
								ClusterID:  "test-cluster",
							},
						},
					},
					Status: cnsvolumemetadatav1alpha1.CnsVolumeMetadataStatus{
						VolumeStatus: []cnsvolumemetadatav1alpha1.CnsVolumeMetadataVolumeStatus{
							{
								VolumeName: "volume1",
								Updated:    false,
							},
						},
					},
				}

				fakeClient := ctrlruntimefake.NewClientBuilder().
					WithScheme(testScheme).
					WithObjects(original).
					Build()

				modified := original.DeepCopy()
				modified.Status.VolumeStatus[0].Updated = true
				modified.Status.VolumeStatus[0].ErrorMessage = "Test error message"

				return fakeClient, original, modified
			},
			expectError: false,
			validateFunc: func(t *testing.T, client client.Client, original *cnsvolumemetadatav1alpha1.CnsVolumeMetadata) {
				// Retrieve the updated instance
				retrieved := &cnsvolumemetadatav1alpha1.CnsVolumeMetadata{}
				key := types.NamespacedName{Name: original.Name, Namespace: original.Namespace}
				err := client.Get(ctx, key, retrieved)
				assert.NoError(t, err)

				// Verify status was updated
				assert.True(t, retrieved.Status.VolumeStatus[0].Updated)
				assert.Equal(t, "Test error message", retrieved.Status.VolumeStatus[0].ErrorMessage)
			},
		},
		{
			name: "Patch finalizer removal",
			setupFunc: func() (client.Client, *cnsvolumemetadatav1alpha1.CnsVolumeMetadata,
				*cnsvolumemetadatav1alpha1.CnsVolumeMetadata) {
				original := &cnsvolumemetadatav1alpha1.CnsVolumeMetadata{
					ObjectMeta: metav1.ObjectMeta{
						Name:       "test-volume-finalizer-remove",
						Namespace:  "test-namespace",
						Finalizers: []string{cnsoperatortypes.CNSFinalizer, "other-finalizer"},
					},
					Spec: cnsvolumemetadatav1alpha1.CnsVolumeMetadataSpec{
						VolumeNames:    []string{"volume1"},
						EntityType:     cnsvolumemetadatav1alpha1.CnsOperatorEntityTypePV,
						GuestClusterID: "test-cluster",
						EntityName:     "test-entity",
						EntityReferences: []cnsvolumemetadatav1alpha1.CnsOperatorEntityReference{
							{
								EntityType: "PERSISTENT_VOLUME",
								EntityName: "test-pv",
								ClusterID:  "test-cluster",
							},
						},
					},
				}

				fakeClient := ctrlruntimefake.NewClientBuilder().
					WithScheme(testScheme).
					WithObjects(original).
					Build()

				modified := original.DeepCopy()
				// Remove the CNS finalizer
				for i, finalizer := range modified.Finalizers {
					if finalizer == cnsoperatortypes.CNSFinalizer {
						modified.Finalizers = append(modified.Finalizers[:i], modified.Finalizers[i+1:]...)
						break
					}
				}

				return fakeClient, original, modified
			},
			expectError: false,
			validateFunc: func(t *testing.T, client client.Client, original *cnsvolumemetadatav1alpha1.CnsVolumeMetadata) {
				// Retrieve the updated instance
				retrieved := &cnsvolumemetadatav1alpha1.CnsVolumeMetadata{}
				key := types.NamespacedName{Name: original.Name, Namespace: original.Namespace}
				err := client.Get(ctx, key, retrieved)
				assert.NoError(t, err)

				// Verify CNS finalizer was removed but other finalizer remains
				assert.NotContains(t, retrieved.Finalizers, cnsoperatortypes.CNSFinalizer)
				assert.Contains(t, retrieved.Finalizers, "other-finalizer")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeClient, original, modified := tt.setupFunc()

			// Execute the patch operation using our common utility
			err := k8s.PatchObject(ctx, fakeClient, original, modified)

			// Validate results
			if tt.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)

				// Run custom validation if provided
				if tt.validateFunc != nil {
					tt.validateFunc(t, fakeClient, original)
				}
			}
		})
	}
}

func TestCnsVolumeMetadata_PatchErrorHandling(t *testing.T) {
	ctx := context.Background()

	// Setup scheme
	testScheme := runtime.NewScheme()
	err := cnsoperatorapis.AddToScheme(testScheme)
	assert.NoError(t, err)

	t.Run("Patch non-existent object", func(t *testing.T) {
		// Create fake client without the object
		fakeClient := ctrlruntimefake.NewClientBuilder().
			WithScheme(testScheme).
			Build()

		original := &cnsvolumemetadatav1alpha1.CnsVolumeMetadata{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "non-existent-volume",
				Namespace: "test-namespace",
			},
		}

		modified := original.DeepCopy()
		modified.Finalizers = append(modified.Finalizers, cnsoperatortypes.CNSFinalizer)

		// Execute the patch operation - should fail
		err := k8s.PatchObject(ctx, fakeClient, original, modified)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "not found")
	})

	t.Run("Patch with invalid object", func(t *testing.T) {
		// Create an object with invalid data that would cause marshaling issues
		original := &cnsvolumemetadatav1alpha1.CnsVolumeMetadata{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-volume",
				Namespace: "test-namespace",
			},
		}

		fakeClient := ctrlruntimefake.NewClientBuilder().
			WithScheme(testScheme).
			WithObjects(original).
			Build()

		// Create a modified version
		modified := original.DeepCopy()
		modified.Status.VolumeStatus = []cnsvolumemetadatav1alpha1.CnsVolumeMetadataVolumeStatus{
			{
				VolumeName: "volume1",
				Updated:    true,
			},
		}

		// This should succeed as the objects are valid
		err := k8s.PatchObject(ctx, fakeClient, original, modified)
		assert.NoError(t, err)

		// Verify the patch was applied
		retrieved := &cnsvolumemetadatav1alpha1.CnsVolumeMetadata{}
		key := types.NamespacedName{Name: original.Name, Namespace: original.Namespace}
		err = fakeClient.Get(ctx, key, retrieved)
		assert.NoError(t, err)
		assert.True(t, retrieved.Status.VolumeStatus[0].Updated)
	})
}

// newTestUpdateSpec builds an update spec the way updateCnsMetadata does, with
// the labels sorted by key.
func newTestUpdateSpec(volumeID string, labels []vim25types.KeyValue, clusterDistribution string,
	referredClusterID string) *cnstypes.CnsVolumeMetadataUpdateSpec {
	metadata := &cnstypes.CnsKubernetesEntityMetadata{
		CnsEntityMetadata: cnstypes.CnsEntityMetadata{
			EntityName: "test-pvc",
			Labels:     labels,
			ClusterID:  "test-guest-cluster",
		},
		EntityType: string(cnstypes.CnsKubernetesEntityTypePVC),
		Namespace:  "test-guest-namespace",
		ReferredEntity: []cnstypes.CnsKubernetesEntityReference{
			{
				EntityType: string(cnstypes.CnsKubernetesEntityTypePV),
				EntityName: "test-pv",
				ClusterID:  referredClusterID,
			},
		},
	}
	cluster := cnstypes.CnsContainerCluster{
		ClusterType:         string(cnstypes.CnsClusterTypeKubernetes),
		ClusterId:           "test-guest-cluster",
		VSphereUser:         "test-user",
		ClusterFlavor:       string(cnstypes.CnsClusterFlavorGuest),
		ClusterDistribution: clusterDistribution,
	}
	return &cnstypes.CnsVolumeMetadataUpdateSpec{
		VolumeId: cnstypes.CnsVolumeId{Id: volumeID},
		Metadata: cnstypes.CnsVolumeMetadata{
			ContainerCluster:      cluster,
			ContainerClusterArray: []cnstypes.CnsContainerCluster{cluster},
			EntityMetadata:        []cnstypes.BaseCnsEntityMetadata{metadata},
		},
	}
}

func TestComputeAppliedMetadataHash(t *testing.T) {
	labels := []vim25types.KeyValue{{Key: "app", Value: "db"}, {Key: "tier", Value: "backend"}}
	baseHash, err := computeAppliedMetadataHash(newTestUpdateSpec("volume-1", labels, "TKGService", "test-guest-cluster"))
	assert.NoError(t, err)
	assert.Contains(t, baseHash, appliedMetadataHashVersion)

	t.Run("Same spec gives the same hash", func(t *testing.T) {
		sameLabels := []vim25types.KeyValue{{Key: "app", Value: "db"}, {Key: "tier", Value: "backend"}}
		hash, err := computeAppliedMetadataHash(
			newTestUpdateSpec("volume-1", sameLabels, "TKGService", "test-guest-cluster"))
		assert.NoError(t, err)
		assert.Equal(t, baseHash, hash)
	})

	changed := map[string]*cnstypes.CnsVolumeMetadataUpdateSpec{
		"label value": newTestUpdateSpec("volume-1",
			[]vim25types.KeyValue{{Key: "app", Value: "web"}, {Key: "tier", Value: "backend"}},
			"TKGService", "test-guest-cluster"),
		"label removed": newTestUpdateSpec("volume-1",
			[]vim25types.KeyValue{{Key: "app", Value: "db"}}, "TKGService", "test-guest-cluster"),
		"volume handle":        newTestUpdateSpec("volume-2", labels, "TKGService", "test-guest-cluster"),
		"cluster distribution": newTestUpdateSpec("volume-1", labels, "", "test-guest-cluster"),
		"referred cluster ID":  newTestUpdateSpec("volume-1", labels, "TKGService", "test-supervisor-id"),
	}
	for name, updateSpec := range changed {
		t.Run("Change in "+name+" gives a different hash", func(t *testing.T) {
			hash, err := computeAppliedMetadataHash(updateSpec)
			assert.NoError(t, err)
			assert.NotEqual(t, baseHash, hash)
		})
	}
}

func TestGetAppliedMetadataHashes(t *testing.T) {
	instance := &cnsvolumemetadatav1alpha1.CnsVolumeMetadata{
		Status: cnsvolumemetadatav1alpha1.CnsVolumeMetadataStatus{
			VolumeStatus: []cnsvolumemetadatav1alpha1.CnsVolumeMetadataVolumeStatus{
				{VolumeName: "applied", Updated: true, AppliedMetadataHash: "v1:abc"},
				// Last update failed. A stale hash must not be trusted.
				{VolumeName: "failed", Updated: false, AppliedMetadataHash: "v1:def"},
				// Updated by a controller that did not record the hash.
				{VolumeName: "legacy", Updated: true},
			},
		},
	}
	assert.Equal(t, map[string]string{"applied": "v1:abc"}, getAppliedMetadataHashes(instance))
	assert.Empty(t, getAppliedMetadataHashes(&cnsvolumemetadatav1alpha1.CnsVolumeMetadata{}))
}

func TestAppliedMetadataResyncInterval(t *testing.T) {
	first := appliedMetadataResyncInterval("instance-a", "volume-1")
	second := appliedMetadataResyncInterval("instance-a", "volume-1")
	assert.Equal(t, first, second)
	assert.GreaterOrEqual(t, first, minAppliedMetadataResyncInterval)
	assert.Less(t, first, minAppliedMetadataResyncInterval+appliedMetadataResyncJitter)

	instance := &cnsvolumemetadatav1alpha1.CnsVolumeMetadata{
		ObjectMeta: metav1.ObjectMeta{Name: "instance-a"},
		Status: cnsvolumemetadatav1alpha1.CnsVolumeMetadataStatus{
			VolumeStatus: []cnsvolumemetadatav1alpha1.CnsVolumeMetadataVolumeStatus{
				{
					VolumeName:                     "volume-1",
					Updated:                        true,
					AppliedMetadataHash:            "v1:abc",
					AppliedMetadataHashUpdatedTime: metav1.NewTime(time.Now()),
				},
			},
		},
	}
	delay := nextAppliedMetadataResync(instance)
	assert.Greater(t, delay, minAppliedMetadataResyncInterval-time.Minute)
	assert.LessOrEqual(t, delay, minAppliedMetadataResyncInterval+appliedMetadataResyncJitter)
}

func TestForceResyncRequest(t *testing.T) {
	withAnnotation := func(value string) *cnsvolumemetadatav1alpha1.CnsVolumeMetadata {
		return &cnsvolumemetadatav1alpha1.CnsVolumeMetadata{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{ForceResyncAnnotation: value}},
		}
	}
	without := &cnsvolumemetadatav1alpha1.CnsVolumeMetadata{}

	assert.True(t, isForceResyncRequested(withAnnotation("")))
	assert.False(t, isForceResyncRequested(without))

	assert.True(t, isForceResyncNewlyRequested(without, withAnnotation("1")), "annotation added")
	assert.True(t, isForceResyncNewlyRequested(withAnnotation("1"), withAnnotation("2")), "annotation value changed")
	assert.False(t, isForceResyncNewlyRequested(withAnnotation("1"), withAnnotation("1")), "annotation carried over")
	assert.False(t, isForceResyncNewlyRequested(withAnnotation("1"), without), "annotation removed")
	assert.False(t, isForceResyncNewlyRequested(without, without), "annotation never set")
}

// TestCnsVolumeMetadata_PatchAppliedMetadataHash verifies that the status patch
// built from a snapshot taken before the status is modified persists the applied
// metadata hash and removes the force resync annotation.
func TestCnsVolumeMetadata_PatchAppliedMetadataHash(t *testing.T) {
	ctx := context.Background()
	testScheme := runtime.NewScheme()
	assert.NoError(t, cnsoperatorapis.AddToScheme(testScheme))

	instance := &cnsvolumemetadatav1alpha1.CnsVolumeMetadata{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "test-volume",
			Namespace:   "test-namespace",
			Finalizers:  []string{cnsoperatortypes.CNSFinalizer},
			Annotations: map[string]string{ForceResyncAnnotation: "true"},
		},
		Spec: cnsvolumemetadatav1alpha1.CnsVolumeMetadataSpec{
			VolumeNames:    []string{"volume1"},
			EntityType:     cnsvolumemetadatav1alpha1.CnsOperatorEntityTypePVC,
			GuestClusterID: "test-cluster",
			EntityName:     "test-entity",
		},
	}
	fakeClient := ctrlruntimefake.NewClientBuilder().WithScheme(testScheme).WithObjects(instance).Build()

	original := instance.DeepCopy()
	instance.Status.VolumeStatus = []cnsvolumemetadatav1alpha1.CnsVolumeMetadataVolumeStatus{
		{VolumeName: "volume1", Updated: true, AppliedMetadataHash: "v1:abc"},
	}
	delete(instance.Annotations, ForceResyncAnnotation)
	assert.NoError(t, k8s.PatchObject(ctx, fakeClient, original, instance))

	updated := &cnsvolumemetadatav1alpha1.CnsVolumeMetadata{}
	assert.NoError(t, fakeClient.Get(ctx, types.NamespacedName{Name: "test-volume", Namespace: "test-namespace"},
		updated))
	assert.Equal(t, map[string]string{"volume1": "v1:abc"}, getAppliedMetadataHashes(updated))
	assert.False(t, isForceResyncRequested(updated))
	assert.Equal(t, []string{cnsoperatortypes.CNSFinalizer}, updated.Finalizers)
}

func TestLiveCRForSameEntityExists(t *testing.T) {
	ctx := context.Background()
	testScheme := runtime.NewScheme()
	assert.NoError(t, cnsoperatorapis.AddToScheme(testScheme))

	oldInstance := &cnsvolumemetadatav1alpha1.CnsVolumeMetadata{
		ObjectMeta: metav1.ObjectMeta{Name: "old-pod", Namespace: "test-namespace"},
		Spec: cnsvolumemetadatav1alpha1.CnsVolumeMetadataSpec{
			VolumeNames: []string{"volume-1"},
			EntityName:  "pod-1", EntityType: cnsvolumemetadatav1alpha1.CnsOperatorEntityTypePOD,
			GuestClusterID: "test-cluster", Namespace: "test-guest-namespace",
		},
	}
	liveInstance := &cnsvolumemetadatav1alpha1.CnsVolumeMetadata{
		ObjectMeta: metav1.ObjectMeta{Name: "new-pod", Namespace: "test-namespace"},
		Spec: cnsvolumemetadatav1alpha1.CnsVolumeMetadataSpec{
			VolumeNames: []string{"volume-1"},
			EntityName:  "pod-1", EntityType: cnsvolumemetadatav1alpha1.CnsOperatorEntityTypePOD,
			GuestClusterID: "test-cluster", Namespace: "test-guest-namespace",
		},
	}
	liveInstance.Spec.EntityName = "pod-1"

	fakeClient := ctrlruntimefake.NewClientBuilder().WithScheme(testScheme).
		WithObjects(oldInstance, liveInstance).Build()
	r := &ReconcileCnsVolumeMetadata{client: fakeClient}

	exists, err := r.liveCRForSameEntityExists(ctx, oldInstance, "volume-1")
	assert.NoError(t, err)
	assert.True(t, exists)

	differentVolume := liveInstance.DeepCopy()
	differentVolume.Name = "new-pod-on-other-volume"
	differentVolume.Spec.VolumeNames = []string{"volume-2"}
	differentVolumeClient := ctrlruntimefake.NewClientBuilder().WithScheme(testScheme).
		WithObjects(oldInstance, differentVolume).Build()
	r = &ReconcileCnsVolumeMetadata{client: differentVolumeClient}
	exists, err = r.liveCRForSameEntityExists(ctx, oldInstance, "volume-1")
	assert.NoError(t, err)
	assert.False(t, exists)

	deletingLiveInstance := liveInstance.DeepCopy()
	now := metav1.Now()
	deletingLiveInstance.Name = "deleting-pod"
	deletingLiveInstance.DeletionTimestamp = &now
	deletingLiveInstance.Finalizers = []string{cnsoperatortypes.CNSFinalizer}
	deletingClient := ctrlruntimefake.NewClientBuilder().WithScheme(testScheme).
		WithObjects(oldInstance, deletingLiveInstance).Build()
	r = &ReconcileCnsVolumeMetadata{client: deletingClient}
	exists, err = r.liveCRForSameEntityExists(ctx, oldInstance, "volume-1")
	assert.NoError(t, err)
	assert.False(t, exists)
}
