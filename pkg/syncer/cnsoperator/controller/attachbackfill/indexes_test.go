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

package attachbackfill

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	cnsoperatorapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	legacyv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmattachment/v1alpha1"
	batchv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

func batchCR(ns, name string, specPVCs, statusPVCs []string) *batchv1alpha1.CnsNodeVMBatchAttachment {
	cr := &batchv1alpha1.CnsNodeVMBatchAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}
	for _, pvc := range specPVCs {
		cr.Spec.Volumes = append(cr.Spec.Volumes, batchv1alpha1.VolumeSpec{
			Name:                  "vol-" + pvc,
			PersistentVolumeClaim: batchv1alpha1.PersistentVolumeClaimSpec{ClaimName: pvc},
		})
	}
	for _, pvc := range statusPVCs {
		cr.Status.VolumeStatus = append(cr.Status.VolumeStatus, batchv1alpha1.VolumeStatus{
			Name:                  "vol-" + pvc,
			PersistentVolumeClaim: batchv1alpha1.PersistentVolumeClaimStatus{ClaimName: pvc},
		})
	}
	return cr
}

func legacyCR(ns, name, pvc string) *legacyv1alpha1.CnsNodeVmAttachment {
	return &legacyv1alpha1.CnsNodeVmAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec:       legacyv1alpha1.CnsNodeVmAttachmentSpec{VolumeName: pvc},
	}
}

func newFakeClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, cnsoperatorapis.AddToScheme(scheme))
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithIndex(&batchv1alpha1.CnsNodeVMBatchAttachment{}, BatchAttachmentClaimNameIndex,
			batchAttachmentClaimNames).
		WithIndex(&legacyv1alpha1.CnsNodeVmAttachment{}, LegacyAttachmentVolumeNameIndex,
			legacyAttachmentVolumeName).
		Build()
}

func names[T any](items []T, get func(T) string) []string {
	out := make([]string, 0, len(items))
	for _, item := range items {
		out = append(out, get(item))
	}
	return out
}

func TestBatchAttachmentClaimNames(t *testing.T) {
	tests := []struct {
		name string
		cr   *batchv1alpha1.CnsNodeVMBatchAttachment
		want []string
	}{
		{"spec only", batchCR("ns1", "a", []string{"p1", "p2"}, nil), []string{"p1", "p2"}},
		{"status only", batchCR("ns1", "a", nil, []string{"p1"}), []string{"p1"}},
		{"spec and status overlap once", batchCR("ns1", "a", []string{"p1"}, []string{"p1", "p2"}),
			[]string{"p1", "p2"}},
		{"empty claim name skipped", batchCR("ns1", "a", []string{""}, []string{""}), []string{}},
		{"no volumes", batchCR("ns1", "a", nil, nil), []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.ElementsMatch(t, tt.want, batchAttachmentClaimNames(tt.cr))
		})
	}
	assert.Nil(t, batchAttachmentClaimNames(legacyCR("ns1", "a", "p1")), "wrong type is not indexed")
}

func TestLegacyAttachmentVolumeName(t *testing.T) {
	assert.Equal(t, []string{"p1"}, legacyAttachmentVolumeName(legacyCR("ns1", "a", "p1")))
	assert.Nil(t, legacyAttachmentVolumeName(legacyCR("ns1", "a", "")))
	assert.Nil(t, legacyAttachmentVolumeName(batchCR("ns1", "a", nil, nil)), "wrong type is not indexed")
}

func TestListBatchAttachmentsForPVC(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	c := newFakeClient(t,
		batchCR("ns1", "spec-only", []string{"data-1"}, nil),
		batchCR("ns1", "status-only", nil, []string{"data-1"}),
		batchCR("ns1", "shared-1", []string{"shared"}, []string{"shared"}),
		batchCR("ns1", "shared-2", []string{"shared"}, nil),
		batchCR("ns1", "other-pvc", []string{"logs-1"}, nil),
		batchCR("ns2", "other-ns", []string{"data-1"}, nil),
	)
	getName := func(cr batchv1alpha1.CnsNodeVMBatchAttachment) string { return cr.Name }

	tests := []struct {
		name, ns, pvc string
		want          []string
	}{
		{"from spec and status", "ns1", "data-1", []string{"spec-only", "status-only"}},
		{"shared disk returns every CR once", "ns1", "shared", []string{"shared-1", "shared-2"}},
		{"namespace is respected", "ns2", "data-1", []string{"other-ns"}},
		{"no CR names the PVC", "ns1", "missing", []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ListBatchAttachmentsForPVC(ctx, c, tt.ns, tt.pvc)
			require.NoError(t, err)
			assert.ElementsMatch(t, tt.want, names(got, getName))
		})
	}
}

func TestListLegacyAttachmentsForPVC(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	c := newFakeClient(t,
		legacyCR("ns1", "vm-a-vol1", "cache-1"),
		legacyCR("ns1", "vm-b-vol1", "cache-1"),
		legacyCR("ns1", "vm-a-vol2", "other"),
		legacyCR("ns2", "vm-c-vol1", "cache-1"),
	)
	getName := func(cr legacyv1alpha1.CnsNodeVmAttachment) string { return cr.Name }

	got, err := ListLegacyAttachmentsForPVC(ctx, c, "ns1", "cache-1")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"vm-a-vol1", "vm-b-vol1"}, names(got, getName))

	got, err = ListLegacyAttachmentsForPVC(ctx, c, "ns1", "missing")
	require.NoError(t, err)
	assert.Empty(t, got)
}

// TestListAttachmentsForPVCOverlap checks that a PVC named by both kinds is found through each index.
func TestListAttachmentsForPVCOverlap(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	c := newFakeClient(t,
		batchCR("ns1", "vm-a", []string{"p1"}, nil),
		legacyCR("ns1", "vm-a-vol1", "p1"),
	)
	batch, err := ListBatchAttachmentsForPVC(ctx, c, "ns1", "p1")
	require.NoError(t, err)
	require.Len(t, batch, 1)
	assert.Equal(t, "vm-a", batch[0].Name)
	legacy, err := ListLegacyAttachmentsForPVC(ctx, c, "ns1", "p1")
	require.NoError(t, err)
	require.Len(t, legacy, 1)
	assert.Equal(t, "vm-a-vol1", legacy[0].Name)
}

// TestListWithoutIndexFails documents that the helpers need the index to be registered.
func TestListWithoutIndexFails(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	scheme := runtime.NewScheme()
	require.NoError(t, cnsoperatorapis.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	_, err := ListBatchAttachmentsForPVC(ctx, c, "ns1", "p1")
	assert.Error(t, err)
	_, err = ListLegacyAttachmentsForPVC(ctx, c, "ns1", "p1")
	assert.Error(t, err)
}

type recordingIndexer struct {
	registered map[string]string // index key -> object type
	failOn     string
}

func (r *recordingIndexer) IndexField(_ context.Context, obj client.Object, field string,
	_ client.IndexerFunc) error {
	if field == r.failOn {
		return errors.New("index failure")
	}
	if r.registered == nil {
		r.registered = map[string]string{}
	}
	switch obj.(type) {
	case *batchv1alpha1.CnsNodeVMBatchAttachment:
		r.registered[field] = "batch"
	case *legacyv1alpha1.CnsNodeVmAttachment:
		r.registered[field] = "legacy"
	}
	return nil
}

func TestRegisterIndexes(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())

	t.Run("registers both kinds", func(t *testing.T) {
		r := &recordingIndexer{}
		require.NoError(t, registerIndexes(ctx, r))
		assert.Equal(t, map[string]string{
			BatchAttachmentClaimNameIndex:   "batch",
			LegacyAttachmentVolumeNameIndex: "legacy",
		}, r.registered)
	})
	t.Run("batch index error is returned", func(t *testing.T) {
		assert.Error(t, registerIndexes(ctx, &recordingIndexer{failOn: BatchAttachmentClaimNameIndex}))
	})
	t.Run("legacy index error is returned", func(t *testing.T) {
		assert.Error(t, registerIndexes(ctx, &recordingIndexer{failOn: LegacyAttachmentVolumeNameIndex}))
	})
}
