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

package migration

import (
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/cache"
)

func TestVolumeMigrationFromDeleteEvent(t *testing.T) {
	cr := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "cns.vmware.com/v1alpha1",
		"kind":       "CnsVSphereVolumeMigration",
		"metadata":   map[string]interface{}{"name": "migration-1"},
		"spec": map[string]interface{}{
			"volumepath": "[datastore1] kubevols/disk-1.vmdk",
			"volumeid":   "volume-1",
		},
	}}
	tests := []struct {
		name    string
		obj     interface{}
		wantErr bool
	}{
		{name: "object", obj: cr},
		{name: "tombstone", obj: cache.DeletedFinalStateUnknown{Key: "migration-1", Obj: cr}},
		{name: "tombstone of another type", obj: cache.DeletedFinalStateUnknown{Key: "pod", Obj: &v1.Pod{}}, wantErr: true},
		{name: "another type", obj: &v1.Pod{}, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := volumeMigrationFromDeleteEvent(tc.obj)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("volumeMigrationFromDeleteEvent() returned %v, want an error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("volumeMigrationFromDeleteEvent() = %v", err)
			}
			if got.Spec.VolumePath != "[datastore1] kubevols/disk-1.vmdk" || got.Spec.VolumeID != "volume-1" {
				t.Errorf("volumeMigrationFromDeleteEvent() spec = %+v", got.Spec)
			}
		})
	}
}
