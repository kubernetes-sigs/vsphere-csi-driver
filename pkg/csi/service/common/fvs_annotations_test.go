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
		record    = "csi.vsphere.volume/propagated-fvs-annotations"
	)
	type m = map[string]string
	tests := []struct {
		name           string
		source, target m
		want           m
		wantConflicts  []string
	}{
		{name: "nothing to propagate", source: nil, target: nil, want: m{}},
		{
			name:   "add, keeping other annotations of the target",
			source: m{keyB: "2", keyA: "1"},
			target: m{"other": "x"},
			want:   m{"other": "x", keyA: "1", keyB: "2", record: keyA + "," + keyB},
		},
		{
			name: "only the exact prefix is propagated",
			source: m{"other": "x", "fvs.vcf.broadcom.com": "x", "fvs.vcf.broadcom.com.example.com/a": "x",
				"x.fvs.vcf.broadcom.com/a": "x", record: keyA},
			want: m{},
		},
		{
			name:   "change",
			source: m{keyA: "2"},
			target: m{keyA: "1", record: keyA},
			want:   m{keyA: "2", record: keyA},
		},
		{
			name:   "change to an empty value",
			source: m{keyA: ""},
			target: m{keyA: "1", record: keyA},
			want:   m{keyA: "", record: keyA},
		},
		{
			name:   "remove one of two",
			source: m{keyB: "2"},
			target: m{keyA: "1", keyB: "2", record: keyA + "," + keyB},
			want:   m{keyB: "2", record: keyB},
		},
		{
			name:   "remove the last one, keeping a key the target has from elsewhere",
			source: nil,
			target: m{keyA: "1", keyB: "service", record: keyA},
			want:   m{keyB: "service"},
		},
		{
			name:   "restore a propagated key that was removed from the target",
			source: m{keyA: "1"},
			target: m{record: keyA},
			want:   m{keyA: "1", record: keyA},
		},
		{
			name:          "conflict with a key the target has from elsewhere",
			source:        m{keyA: "user", keyB: "2"},
			target:        m{keyA: "service"},
			want:          m{keyA: "service", keyB: "2", record: keyB},
			wantConflicts: []string{keyA},
		},
		{
			name:   "equal value from elsewhere is neither a conflict nor taken over",
			source: m{keyA: "1"},
			target: m{keyA: "1"},
			want:   m{keyA: "1"},
		},
		{
			name:   "created-by of the source does not reach the target",
			source: m{createdBy: "user"},
			target: m{createdBy: "csi"},
			want:   m{createdBy: "csi"},
		},
		{
			name:   "an edited record cannot remove created-by or unrelated annotations",
			source: nil,
			target: m{createdBy: "csi", "other": "x", record: createdBy + ",other"},
			want:   m{createdBy: "csi", "other": "x"},
		},
		{
			name:   "already in sync",
			source: m{keyA: "1"},
			target: m{keyA: "1", record: keyA},
			want:   m{keyA: "1", record: keyA},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source, target := maps.Clone(tt.source), maps.Clone(tt.target)
			got, changed, conflicts := SyncFVSAnnotations(tt.source, tt.target)
			require.Equal(t, tt.want, got)
			require.Equal(t, !maps.Equal(tt.want, tt.target), changed)
			require.Equal(t, tt.wantConflicts, conflicts)
			require.Equal(t, source, tt.source, "source must not be modified")
			require.Equal(t, target, tt.target, "target must not be modified")

			// A second pass must be a no-op, or full sync would patch forever.
			again, changed, _ := SyncFVSAnnotations(tt.source, got)
			require.False(t, changed)
			require.Equal(t, got, again)
		})
	}
}

func TestFVSAnnotationsEqual(t *testing.T) {
	type m = map[string]string
	require.True(t, FVSAnnotationsEqual(nil, m{"other": "x", "fvs.vcf.broadcom.com/created-by": "x"}))
	require.True(t, FVSAnnotationsEqual(m{"fvs.vcf.broadcom.com/a": "1"}, m{"fvs.vcf.broadcom.com/a": "1"}))
	require.False(t, FVSAnnotationsEqual(m{"fvs.vcf.broadcom.com/a": "1"}, m{"fvs.vcf.broadcom.com/a": "2"}))
	require.False(t, FVSAnnotationsEqual(m{"fvs.vcf.broadcom.com/a": "1"}, nil))
}

// TestPropagateFVSAnnotationsToFileVolume_ConcurrentPropagation verifies that a propagation that was computed
// from an older PVC does not overwrite a newer one: the record would lose key b, which could then never be
// changed or removed again.
func TestPropagateFVSAnnotationsToFileVolume_ConcurrentPropagation(t *testing.T) {
	type m = map[string]string
	const keyA, keyB = "fvs.vcf.broadcom.com/a", "fvs.vcf.broadcom.com/b"
	ctx := context.Background()
	key := ctrlclient.ObjectKey{Namespace: "inst-ns", Name: "fv"}
	pvc := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Annotations: m{keyA: "1"}}}
	source := func(context.Context) (*v1.PersistentVolumeClaim, error) { return pvc.DeepCopy(), nil }

	scheme := runtime.NewScheme()
	require.NoError(t, fvsapis.AddToScheme(scheme))
	base := ctrlfake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&fvv1alpha1.FileVolume{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name}}).Build()
	patches := 0
	client := interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(ctx context.Context, cl ctrlclient.WithWatch, obj ctrlclient.Object, patch ctrlclient.Patch,
			opts ...ctrlclient.PatchOption) error {
			patches++
			if patches == 1 {
				pvc.Annotations = m{keyA: "1", keyB: "2"}
				require.NoError(t, PropagateFVSAnnotationsToFileVolume(ctx, base, key.Namespace, key.Name, source))
			}
			return cl.Patch(ctx, obj, patch, opts...)
		},
	})

	require.NoError(t, PropagateFVSAnnotationsToFileVolume(ctx, client, key.Namespace, key.Name, source))
	fv := &fvv1alpha1.FileVolume{}
	require.NoError(t, base.Get(ctx, key, fv))
	require.Equal(t, m{keyA: "1", keyB: "2", AnnKeyPropagatedFVSAnnotations: keyA + "," + keyB}, fv.Annotations)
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
	require.Equal(t, map[string]string{keyA: "1", AnnKeyPropagatedFVSAnnotations: keyA}, pvc.Annotations)
}
