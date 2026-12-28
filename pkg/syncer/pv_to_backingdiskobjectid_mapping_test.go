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

package syncer

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	testclient "k8s.io/client-go/kubernetes/fake"
)

// TestUpdatePVtoBackingDiskObjectIdMappingStatus_DoesNotModifyCachedPVC verifies that the PVC passed in, which
// comes from the informer cache and is read by other goroutines, is left unchanged while the update reaches the
// API server.
func TestUpdatePVtoBackingDiskObjectIdMappingStatus_DoesNotModifyCachedPVC(t *testing.T) {
	ctx := context.Background()
	cached := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "test-pvc-cached",
			Namespace:   "default",
			Annotations: map[string]string{annPVtoBackingDiskObjectId: "pv-uid:old"},
		},
	}
	want := cached.DeepCopy()
	k8sclient := testclient.NewClientset(cached.DeepCopy())

	updated, err := updatePVtoBackingDiskObjectIdMappingStatus(ctx, k8sclient, cached, "pv-uid:new")

	require.NoError(t, err)
	require.True(t, updated)
	require.Equal(t, want, cached, "the cached PVC must not be modified")
	got, err := k8sclient.CoreV1().PersistentVolumeClaims(cached.Namespace).Get(
		ctx, cached.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "pv-uid:new", got.Annotations[annPVtoBackingDiskObjectId])
}
