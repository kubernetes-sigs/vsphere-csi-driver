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

package storageclass

import (
	"strconv"
	"testing"

	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

func TestStoragePolicyChangedPredicate(t *testing.T) {
	version := 0
	// Every object gets a new ResourceVersion, so two objects only look like a resync when one is
	// a copy of the other.
	sc := func(policy string, annotations map[string]string) *storagev1.StorageClass {
		version++
		return &storagev1.StorageClass{
			ObjectMeta:  metav1.ObjectMeta{Name: "sc", Annotations: annotations, ResourceVersion: strconv.Itoa(version)},
			Provisioner: "csi.vsphere.vmware.com",
			Parameters:  map[string]string{"storagePolicyID": policy},
		}
	}
	p := storagePolicyChanged()

	if p.Update(event.UpdateEvent{ObjectOld: sc("p1", nil), ObjectNew: sc("p1", map[string]string{"x": "y"})}) {
		t.Error("annotation-only update must be filtered out")
	}
	if !p.Update(event.UpdateEvent{ObjectOld: sc("p1", nil), ObjectNew: sc("p2", nil)}) {
		t.Error("policy change must be reconciled")
	}
	if !p.Create(event.CreateEvent{Object: sc("p1", nil)}) {
		t.Error("create must be reconciled")
	}
	if !p.Delete(event.DeleteEvent{Object: sc("p1", nil)}) {
		t.Error("delete must be reconciled")
	}
	if !p.Generic(event.GenericEvent{Object: sc("p1", nil)}) {
		t.Error("generic events must be reconciled")
	}

	// A periodic resync delivers an update where old and new are the same object.
	resynced := sc("p1", nil)
	if !p.Update(event.UpdateEvent{ObjectOld: resynced, ObjectNew: resynced.DeepCopy()}) {
		t.Error("periodic resync must be reconciled")
	}
	changed := sc("p1", nil)
	if p.Update(event.UpdateEvent{ObjectOld: resynced, ObjectNew: changed}) {
		t.Error("annotation-only update with a new ResourceVersion must be filtered out")
	}

	// Deleted and recreated with the same name and policy while the watch was disconnected.
	recreated := sc("p1", nil)
	recreated.UID = "new-uid"
	if !p.Update(event.UpdateEvent{ObjectOld: resynced, ObjectNew: recreated}) {
		t.Error("a recreated StorageClass must be reconciled")
	}
}
