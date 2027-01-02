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

package common

import (
	"context"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	fvsapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/filevolume"
	fvv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/filevolume/v1alpha1"
)

func TestSyncFVSAnnotations(t *testing.T) {
	const (
		keyA      = "fvs.vcf.broadcom.com/a"
		keyB      = "fvs.vcf.broadcom.com/b"
		createdBy = "fvs.vcf.broadcom.com/created-by"
	)
	type m = map[string]string
	tests := []struct {
		name           string
		source, target m
		owned          []string
		want           m
		wantConflicts  []string
	}{
		{name: "nothing to propagate", want: m{}},
		{
			name:   "add, keeping other annotations of the target",
			source: m{keyB: "2", keyA: "1"},
			target: m{"other": "x"},
			want:   m{"other": "x", keyA: "1", keyB: "2"},
		},
		{
			name: "only the exact prefix is propagated",
			source: m{"other": "x", "fvs.vcf.broadcom.com": "x", "fvs.vcf.broadcom.com.example.com/a": "x",
				"x.fvs.vcf.broadcom.com/a": "x"},
			want: m{},
		},
		{
			name:   "change",
			source: m{keyA: "2"},
			target: m{keyA: "1"},
			owned:  []string{keyA},
			want:   m{keyA: "2"},
		},
		{
			name:   "change to an empty value",
			source: m{keyA: ""},
			target: m{keyA: "1"},
			owned:  []string{keyA},
			want:   m{keyA: ""},
		},
		{
			name:   "remove an owned key, keeping a key the target has from elsewhere",
			target: m{keyA: "1", keyB: "service"},
			owned:  []string{keyA},
			want:   m{keyB: "service"},
		},
		{
			name:          "conflict with a key the target has from elsewhere",
			source:        m{keyA: "user", keyB: "2"},
			target:        m{keyA: "service"},
			want:          m{keyA: "service", keyB: "2"},
			wantConflicts: []string{keyA},
		},
		{
			name:   "equal value from elsewhere is not a conflict",
			source: m{keyA: "1"},
			target: m{keyA: "1"},
			want:   m{keyA: "1"},
		},
		{
			name:   "created-by and unrelated annotations are never changed or removed",
			source: m{createdBy: "user", "other": "y"},
			target: m{createdBy: "csi", "other": "x"},
			owned:  []string{createdBy, "other"},
			want:   m{createdBy: "csi", "other": "x"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source, target := maps.Clone(tt.source), maps.Clone(tt.target)
			owned := func(key string) bool { return slices.Contains(tt.owned, key) }
			got, changed, conflicts := syncFVSAnnotations(tt.source, tt.target, owned)
			require.Equal(t, tt.want, got)
			require.Equal(t, !maps.Equal(tt.want, tt.target), changed)
			require.Equal(t, tt.wantConflicts, conflicts)
			require.Equal(t, source, tt.source, "source must not be modified")
			require.Equal(t, target, tt.target, "target must not be modified")

			// A second pass must be a no-op, or full sync would patch forever.
			again, changed, _ := syncFVSAnnotations(tt.source, got, owned)
			require.False(t, changed)
			require.Equal(t, got, again)
		})
	}
}

// newFileVolumeClientForTest returns a client that tracks field ownership like the API server, with one FileVolume
// that the driver created with the given annotations.
func newFileVolumeClientForTest(t *testing.T, key ctrlclient.ObjectKey,
	annotations map[string]string) ctrlclient.WithWatch {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, fvsapis.AddToScheme(scheme))
	client := ctrlfake.NewClientBuilder().WithScheme(scheme).WithReturnManagedFields().Build()
	require.NoError(t, client.Create(context.Background(), &fvv1alpha1.FileVolume{ObjectMeta: metav1.ObjectMeta{
		Namespace: key.Namespace, Name: key.Name, Annotations: annotations}},
		ctrlclient.FieldOwner(FileVolumeFieldOwner)))
	return client
}

// TestPropagateFVSAnnotationsToFileVolume_Ownership verifies, with the ownership recorded in managedFields, that
// the driver changes and removes only the annotations that it set itself.
func TestPropagateFVSAnnotationsToFileVolume_Ownership(t *testing.T) {
	type m = map[string]string
	const (
		keyA, keyB = "fvs.vcf.broadcom.com/a", "fvs.vcf.broadcom.com/b"
		keyC       = "fvs.vcf.broadcom.com/c"
		createdBy  = "fvs.vcf.broadcom.com/created-by"
	)
	ctx := context.Background()
	key := ctrlclient.ObjectKey{Namespace: "inst-ns", Name: "fv"}
	client := newFileVolumeClientForTest(t, key, m{createdBy: "csi", keyA: "1"})
	get := func() *fvv1alpha1.FileVolume {
		fv := &fvv1alpha1.FileVolume{}
		require.NoError(t, client.Get(ctx, key, fv))
		return fv
	}
	propagate := func(annotations m) m {
		require.NoError(t, PropagateFVSAnnotationsToFileVolume(ctx, client, key.Namespace, key.Name,
			func(context.Context) (*v1.PersistentVolumeClaim, error) {
				return &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Annotations: annotations}}, nil
			}))
		return get().Annotations
	}
	setByService := func(annotationKey, value string) {
		fv := get()
		patch := ctrlclient.MergeFrom(fv.DeepCopy())
		fv.Annotations[annotationKey] = value
		require.NoError(t, client.Patch(ctx, fv, patch, ctrlclient.FieldOwner("fvs")))
	}

	setByService(keyB, "service")
	require.Equal(t, m{createdBy: "csi", keyA: "2", keyB: "service", keyC: "1"},
		propagate(m{keyA: "2", keyB: "user", keyC: "1"}), "change a key set at creation, add one, keep the service's")
	require.Equal(t, m{createdBy: "csi", keyA: "2", keyB: "service"},
		propagate(m{keyA: "2"}), "remove a key that was added by a patch")

	// A key that the service has changed belongs to the service from then on.
	setByService(keyA, "service")
	require.Equal(t, m{createdBy: "csi", keyA: "service", keyB: "service"}, propagate(m{keyA: "2"}))
	require.Equal(t, m{createdBy: "csi", keyA: "service", keyB: "service"}, propagate(nil))
}

func TestAnnotationsSetBy(t *testing.T) {
	fv := &fvv1alpha1.FileVolume{}
	entry := func(manager, fields string) metav1.ManagedFieldsEntry {
		return metav1.ManagedFieldsEntry{Manager: manager, FieldsV1: metav1.NewFieldsV1(fields)}
	}
	fv.ManagedFields = []metav1.ManagedFieldsEntry{
		entry("csi", `{"f:metadata":{"f:annotations":{".":{},"f:x/a":{}}},"f:spec":{"f:size":{}}}`),
		entry("csi", `{"f:metadata":{"f:annotations":{"f:x/b":{}}}}`),
		entry("fvs", `{"f:metadata":{"f:annotations":{"f:x/c":{}}}}`),
		{Manager: "csi"},
	}
	keys, err := annotationsSetBy(fv, "csi")
	require.NoError(t, err)
	require.Equal(t, map[string]struct{}{"x/a": {}, "x/b": {}}, keys)

	fv.ManagedFields = []metav1.ManagedFieldsEntry{entry("csi", "not json")}
	_, err = annotationsSetBy(fv, "csi")
	require.Error(t, err)
}

// TestPropagateFVSAnnotationsToFileVolume_ConcurrentPropagation verifies that a propagation that was computed
// from an older PVC does not overwrite a newer one.
func TestPropagateFVSAnnotationsToFileVolume_ConcurrentPropagation(t *testing.T) {
	type m = map[string]string
	const keyA = "fvs.vcf.broadcom.com/a"
	ctx := context.Background()
	key := ctrlclient.ObjectKey{Namespace: "inst-ns", Name: "fv"}
	pvc := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Annotations: m{keyA: "older"}}}
	source := func(context.Context) (*v1.PersistentVolumeClaim, error) { return pvc.DeepCopy(), nil }

	base := newFileVolumeClientForTest(t, key, nil)
	patches := 0
	client := interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(ctx context.Context, cl ctrlclient.WithWatch, obj ctrlclient.Object, patch ctrlclient.Patch,
			opts ...ctrlclient.PatchOption) error {
			patches++
			if patches == 1 {
				pvc.Annotations = m{keyA: "newer"}
				require.NoError(t, PropagateFVSAnnotationsToFileVolume(ctx, base, key.Namespace, key.Name, source))
			}
			return cl.Patch(ctx, obj, patch, opts...)
		},
	})

	require.NoError(t, PropagateFVSAnnotationsToFileVolume(ctx, client, key.Namespace, key.Name, source))
	fv := &fvv1alpha1.FileVolume{}
	require.NoError(t, base.Get(ctx, key, fv))
	require.Equal(t, m{keyA: "newer"}, fv.Annotations)
}

// TestPropagateFVSAnnotationsToPVC_Conflict verifies that the patch is conditional on the resourceVersion that
// was read, and that a conflict is retried.
func TestPropagateFVSAnnotationsToPVC_Conflict(t *testing.T) {
	const keyA = "fvs.vcf.broadcom.com/a"
	ctx := context.Background()
	client := k8sfake.NewClientset(&v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Namespace: "sv-ns", Name: "sv-pvc", ResourceVersion: "7"}})
	patches := 0
	client.PrependReactor("patch", "persistentvolumeclaims",
		func(action k8stesting.Action) (bool, runtime.Object, error) {
			patches++
			require.Contains(t, string(action.(k8stesting.PatchAction).GetPatch()), `"resourceVersion":"7"`)
			if patches == 1 {
				return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumeclaims"},
					"sv-pvc", nil)
			}
			return false, nil, nil
		})

	require.NoError(t, PropagateFVSAnnotationsToPVC(ctx, client, "sv-ns", "sv-pvc",
		func(context.Context) (*v1.PersistentVolumeClaim, error) {
			return &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
				Annotations: map[string]string{keyA: "1"}}}, nil
		}))
	require.Equal(t, 2, patches)
	pvc, err := client.CoreV1().PersistentVolumeClaims("sv-ns").Get(ctx, "sv-pvc", metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, map[string]string{keyA: "1"}, pvc.Annotations)
}
