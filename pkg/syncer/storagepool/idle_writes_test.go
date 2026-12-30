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

package storagepool

import (
	"context"
	"testing"

	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/storagepool/cns/v1alpha1"
)

func newTestState() *intendedState {
	return &intendedState{
		dsType:           spTypePrefix + "vmfs",
		spName:           "sp-1",
		url:              "ds:///vmfs/volumes/abc/",
		capacity:         resource.NewQuantity(100, resource.DecimalSI),
		freeSpace:        resource.NewQuantity(50, resource.DecimalSI),
		allocatableSpace: resource.NewQuantity(50, resource.DecimalSI),
		accessible:       true,
		nodes:            []string{"n1"},
		compatSC:         []string{"sc1"},
	}
}

func TestUpdateStoragePoolSkipsNoOpWrite(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	updates := 0
	c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object,
			opts ...client.UpdateOption) error {
			updates++
			return cl.Update(ctx, obj, opts...)
		},
	}).Build()

	state := newTestState()
	sp, err := state.createStoragePool(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}

	// Identical intended state: no write expected.
	if _, err = state.updateStoragePool(t.Context(), c, *sp); err != nil {
		t.Fatal(err)
	}
	if updates != 0 {
		t.Fatalf("expected no Update for an unchanged StoragePool, got %d", updates)
	}

	// Changed free space: write expected.
	state.freeSpace = resource.NewQuantity(10, resource.DecimalSI)
	if _, err = state.updateStoragePool(t.Context(), c, *sp); err != nil {
		t.Fatal(err)
	}
	if updates != 1 {
		t.Fatalf("expected one Update after a capacity change, got %d", updates)
	}
}

func TestUpdateStoragePoolWritesWhenLabelsOrParametersDiffer(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(sp *v1alpha1.StoragePool)
	}{
		{"label differs", func(sp *v1alpha1.StoragePool) { sp.Labels[spTypeLabelKey] = "other" }},
		{"datastoreUrl differs", func(sp *v1alpha1.StoragePool) { sp.Spec.Parameters["datastoreUrl"] = "ds:///old/" }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := v1alpha1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			updates := 0
			c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
				Update: func(ctx context.Context, cl client.WithWatch, obj client.Object,
					opts ...client.UpdateOption) error {
					updates++
					return cl.Update(ctx, obj, opts...)
				},
			}).Build()

			state := newTestState()
			sp, err := state.createStoragePool(t.Context(), c)
			if err != nil {
				t.Fatal(err)
			}
			tc.mutate(sp)
			if _, err = state.updateStoragePool(t.Context(), c, *sp); err != nil {
				t.Fatal(err)
			}
			if updates != 1 {
				t.Fatalf("expected one Update when %s, got %d", tc.name, updates)
			}
		})
	}
}

func TestNeedsRefreshStorageClassCacheIgnoresMetadataChanges(t *testing.T) {
	newSC := func(policy string, annotations map[string]string) *storagev1.StorageClass {
		return &storagev1.StorageClass{
			ObjectMeta:  metav1.ObjectMeta{Name: "sc1", Annotations: annotations},
			Provisioner: "csi.vsphere.vmware.com",
			Parameters:  map[string]string{"storagePolicyID": policy},
		}
	}
	w := &StorageClassWatch{policyToScMap: map[string]map[string]*storagev1.StorageClass{
		"p1": {"sc1": newSC("p1", nil)},
	}}
	ctx := t.Context()

	if w.needsRefreshStorageClassCache(ctx, newSC("p1", map[string]string{"a": "b"}), watch.Modified) {
		t.Error("annotation-only change must not trigger a refresh")
	}
	if !w.needsRefreshStorageClassCache(ctx, newSC("p1", nil), watch.Deleted) {
		t.Error("delete of a cached StorageClass must trigger a refresh")
	}
	if !w.needsRefreshStorageClassCache(ctx, newSC("p2", nil), watch.Modified) {
		t.Error("a StorageClass with an uncached policy must trigger a refresh")
	}
	if w.needsRefreshStorageClassCache(ctx, newSC("p1", nil), watch.Added) {
		t.Error("an already cached StorageClass must not trigger a refresh on Added")
	}
}
