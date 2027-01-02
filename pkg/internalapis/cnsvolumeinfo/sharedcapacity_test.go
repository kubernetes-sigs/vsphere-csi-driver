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

package cnsvolumeinfo

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	cnsvolumeinfov1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo/v1alpha1"
)

// newSharedCapacityService returns a VolumeInfo service whose informer store and API server both hold cvi.
func newSharedCapacityService(t *testing.T,
	cvi *cnsvolumeinfov1alpha1.CNSVolumeInfo) (*volumeInfo, client.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, cnsvolumeinfov1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cvi.DeepCopy()).Build()
	object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(cvi)
	require.NoError(t, err)
	informer := cache.NewSharedIndexInformer(&cache.ListWatch{}, &unstructured.Unstructured{}, 0, cache.Indexers{})
	require.NoError(t, informer.GetStore().Add(&unstructured.Unstructured{Object: object}))
	return &volumeInfo{k8sClient: c, volumeInfoInformer: informer}, c
}

func TestPatchVolumeInfoSharedCapacity(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name  string
		patch string
		want  *resource.Quantity
	}{
		{
			name:  "set",
			patch: `{"spec":{"sharedcapacity":"6Gi"}}`,
			want:  resource.NewQuantity(6<<30, resource.BinarySI),
		},
		{
			name:  "zero is kept and is not the same as unset",
			patch: `{"spec":{"sharedcapacity":"0"}}`,
			want:  resource.NewQuantity(0, resource.BinarySI),
		},
		{
			name:  "unrelated patch leaves it unset",
			patch: `{"spec":{"isLinkedClone":true}}`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cvi := newSnapshotCVI(100)
			service, c := newSharedCapacityService(t, cvi)

			require.NoError(t, service.PatchVolumeInfo(ctx, testSnapshotVolumeID, []byte(test.patch), 1))

			got := &cnsvolumeinfov1alpha1.CNSVolumeInfo{}
			require.NoError(t, c.Get(ctx, types.NamespacedName{Namespace: csiNamespace, Name: testSnapshotVolumeID}, got))
			if test.want == nil {
				assert.Nil(t, got.Spec.SharedCapacity)
			} else {
				require.NotNil(t, got.Spec.SharedCapacity)
				assert.Equal(t, test.want.Value(), got.Spec.SharedCapacity.Value())
			}
			assert.Equal(t, cvi.Spec.AggregatedSnapshotSize.Value(), got.Spec.AggregatedSnapshotSize.Value(),
				"the snapshot size must not change")
		})
	}
}

func TestGetVolumeInfoForVolumeIDReadsSharedCapacity(t *testing.T) {
	cvi := &cnsvolumeinfov1alpha1.CNSVolumeInfo{
		ObjectMeta: metav1.ObjectMeta{Name: testSnapshotVolumeID, Namespace: csiNamespace},
		Spec: cnsvolumeinfov1alpha1.CNSVolumeInfoSpec{
			VolumeID:       testSnapshotVolumeID,
			SharedCapacity: resource.NewQuantity(1<<30, resource.BinarySI),
		},
	}
	service, _ := newSharedCapacityService(t, cvi)

	got, err := service.GetVolumeInfoForVolumeID(context.Background(), testSnapshotVolumeID)

	require.NoError(t, err)
	require.NotNil(t, got.Spec.SharedCapacity)
	assert.Equal(t, int64(1<<30), got.Spec.SharedCapacity.Value())
}

func TestCNSVolumeInfoDeepCopySharedCapacity(t *testing.T) {
	spec := &cnsvolumeinfov1alpha1.CNSVolumeInfoSpec{SharedCapacity: resource.NewQuantity(10, resource.BinarySI)}

	copied := spec.DeepCopy()
	copied.SharedCapacity.Add(*resource.NewQuantity(1, resource.BinarySI))

	assert.Equal(t, int64(10), spec.SharedCapacity.Value())
}
