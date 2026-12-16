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

package k8sorchestrator

import (
	"strings"
	"sync"
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
)

const (
	caseTestLowerID = "a1b2c3d4-0000-4000-8000-0123456789ab"
	caseTestUpperID = "A1B2C3D4-0000-4000-8000-0123456789AB"
)

func TestVolumeIDToPvcMapIgnoresCase(t *testing.T) {
	m := &volumeIDToPvcMap{RWMutex: &sync.RWMutex{}, items: make(map[string]string)}

	m.add(caseTestUpperID, "ns/pvc")
	if got, ok := m.get(caseTestLowerID); !ok || got != "ns/pvc" {
		t.Fatalf("get(lower) = %q, %v; want ns/pvc, true", got, ok)
	}
	if got, ok := m.get(caseTestUpperID); !ok || got != "ns/pvc" {
		t.Fatalf("get(UPPER) = %q, %v; want ns/pvc, true", got, ok)
	}
	if all := m.getAll(); len(all) != 1 || all[0] != caseTestLowerID {
		t.Fatalf("getAll() = %v, want the canonical lowercase ID once", all)
	}
	m.remove(caseTestLowerID)
	if _, ok := m.get(caseTestUpperID); ok {
		t.Fatal("entry still present after remove with the other spelling")
	}
}

func TestVolumeIDToNameMapIgnoresCaseOfCSIHandles(t *testing.T) {
	m := &volumeIDToNameMap{RWMutex: &sync.RWMutex{}, items: make(map[string]string)}

	m.addCSIVolume(caseTestUpperID, "name", true)
	if got, ok := m.get(caseTestLowerID); !ok || got != "name" {
		t.Fatalf("get(lower) = %q, %v; want name, true", got, ok)
	}
	if !m.removeCSIVolume(caseTestUpperID, "name") {
		t.Fatal("removeCSIVolume of the owning PV returned false")
	}
	if _, ok := m.get(caseTestLowerID); ok {
		t.Fatal("entry still present after remove")
	}
}

// A VCP volume path is not a CNS volume ID: it is kept and found as written.
func TestVolumeIDToNameMapKeepsVCPVolumePathAsWritten(t *testing.T) {
	m := &volumeIDToNameMap{RWMutex: &sync.RWMutex{}, items: make(map[string]string)}
	const path = "[vsanDatastore] kubevols/Kube-Dyn-Vol.vmdk"

	m.add(path, "vcp-pv")
	if got, ok := m.get(path); !ok || got != "vcp-pv" {
		t.Fatalf("get(path) = %q, %v; want vcp-pv, true", got, ok)
	}
	if all := m.getAll(); len(all) != 1 || all[0] != path {
		t.Fatalf("getAll() = %v, want the path as written", all)
	}
	if _, ok := m.get(strings.ToLower(path)); ok {
		t.Fatal("a path that differs in case must not be found")
	}
}

func newCaseTestPV(name, handle string, phase v1.PersistentVolumePhase, claim string) *v1.PersistentVolume {
	pv := &v1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1.PersistentVolumeSpec{
			PersistentVolumeSource: v1.PersistentVolumeSource{
				CSI: &v1.CSIPersistentVolumeSource{Driver: csitypes.Name, VolumeHandle: handle},
			},
		},
		Status: v1.PersistentVolumeStatus{Phase: phase},
	}
	if claim != "" {
		pv.Spec.ClaimRef = &v1.ObjectReference{Namespace: "ns", Name: claim}
	}
	return pv
}

func setUpCaseTestOrchestrator(t *testing.T) {
	saved := k8sOrchestratorInstance
	t.Cleanup(func() { k8sOrchestratorInstance = saved })
	k8sOrchestratorInstance = &K8sOrchestrator{
		volumeIDToPvcMap:  &volumeIDToPvcMap{RWMutex: &sync.RWMutex{}, items: make(map[string]string)},
		pvcToVolumeIDMap:  &pvcToVolumeIDMap{RWMutex: &sync.RWMutex{}, items: make(map[string]string)},
		volumeIDToNameMap: &volumeIDToNameMap{RWMutex: &sync.RWMutex{}, items: make(map[string]string)},
	}
}

// Two PVs of one volume whose handles differ only in case share one key. Deleting the Released PV
// must not drop the Bound PV's mappings, and the Released PV must not take over the PV name.
func TestPVDeletedKeepsMappingsOfOtherPVOfSameVolume(t *testing.T) {
	setUpCaseTestOrchestrator(t)
	oldPV := newCaseTestPV("old-pv", caseTestLowerID, v1.VolumeReleased, "old-pvc")
	newPV := newCaseTestPV("new-pv", caseTestUpperID, v1.VolumeBound, "new-pvc")

	pvAdded(newPV)
	pvAdded(oldPV)
	if got, _ := k8sOrchestratorInstance.volumeIDToNameMap.get(caseTestLowerID); got != "new-pv" {
		t.Fatalf("PV name after adding a Released PV of the same volume = %q, want new-pv", got)
	}

	pvDeleted(oldPV)
	if got, ok := k8sOrchestratorInstance.volumeIDToPvcMap.get(caseTestLowerID); !ok || got != "ns/new-pvc" {
		t.Fatalf("PVC of the volume after deleting old-pv = %q, %v; want ns/new-pvc, true", got, ok)
	}
	if got, ok := k8sOrchestratorInstance.volumeIDToNameMap.get(caseTestLowerID); !ok || got != "new-pv" {
		t.Fatalf("PV name after deleting old-pv = %q, %v; want new-pv, true", got, ok)
	}

	pvDeleted(newPV)
	if _, ok := k8sOrchestratorInstance.volumeIDToPvcMap.get(caseTestLowerID); ok {
		t.Fatal("volume still mapped to a PVC after its last PV was deleted")
	}
	if _, ok := k8sOrchestratorInstance.volumeIDToNameMap.get(caseTestLowerID); ok {
		t.Fatal("volume still mapped to a PV name after its last PV was deleted")
	}
}

// A PV that was never bound has no ClaimRef. Deleting it must not panic.
func TestPVDeletedWithoutClaimRef(t *testing.T) {
	setUpCaseTestOrchestrator(t)
	pv := newCaseTestPV("unbound-pv", caseTestUpperID, v1.VolumeAvailable, "")
	pvAdded(pv)
	pvDeleted(pv)
	if _, ok := k8sOrchestratorInstance.volumeIDToNameMap.get(caseTestLowerID); ok {
		t.Fatal("entry of the deleted PV is still present")
	}
}
