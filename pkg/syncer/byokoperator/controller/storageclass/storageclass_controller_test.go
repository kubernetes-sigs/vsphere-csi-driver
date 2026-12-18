package storageclass

import (
	"testing"

	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

func TestStoragePolicyChangedPredicate(t *testing.T) {
	sc := func(policy string, annotations map[string]string) *storagev1.StorageClass {
		return &storagev1.StorageClass{
			ObjectMeta:  metav1.ObjectMeta{Name: "sc", Annotations: annotations},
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
}
