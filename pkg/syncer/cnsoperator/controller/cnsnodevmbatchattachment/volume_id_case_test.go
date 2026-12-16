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

package cnsnodevmbatchattachment

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sFake "k8s.io/client-go/kubernetes/fake"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
)

const (
	caseLowerID = "a1b2c3d4-0000-4000-8000-0123456789ab"
	caseUpperID = "A1B2C3D4-0000-4000-8000-0123456789AB"
)

// oldFailedEntry is a status entry as the older code wrote it: markAttachFailed recorded the volume
// ID spelled as the PV handle, here in capital letters.
func oldFailedEntry(volumeName, pvc string) v1alpha1.VolumeStatus {
	return v1alpha1.VolumeStatus{
		Name: volumeName,
		PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{
			ClaimName:   pvc,
			CnsVolumeID: caseUpperID,
			Conditions: []metav1.Condition{{Type: v1alpha1.ConditionAttached, Status: metav1.ConditionFalse,
				Reason: v1alpha1.ReasonAttachFailed, LastTransitionTime: metav1.Now()}},
		},
	}
}

// The VM reports the attached disk with the lowercase volume ID, while the PVC may carry the ID in
// capital letters. The volume is attached already and must not be attached again.
func TestGetVolumesToAttachIgnoresCaseOfVolumeID(t *testing.T) {
	lower := "a1b2c3d4-0000-4000-8000-0123456789ab"
	upper := strings.ToUpper(lower)
	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
			Volumes: []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "data", 1)},
		},
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{VolumeStatus: []v1alpha1.VolumeStatus{
			attachedVolumeStatus("disk-1", "data", lower),
		}},
	}

	got := getVolumesToAttach(context.TODO(), instance,
		map[string]FCDBackingDetails{lower: batchBacking(1)},
		map[string]FCDBackingDetails{lower: batchBacking(1)},
		map[string]string{"data": upper})
	assert.Empty(t, got, "a volume attached under its lowercase ID must not be attached again")
}

// Re-attach of a PVC whose old entry has the ID in capital letters: CNS reports the lowercase ID.
// The entry is the same disk, so it is updated in place, not renamed to ":detaching".
func TestReattachUpdatesOldEntryWrittenWithOtherSpelling(t *testing.T) {
	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
			Volumes: []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "data", 1)},
		},
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{VolumeStatus: []v1alpha1.VolumeStatus{
			oldFailedEntry("disk-1", "data"),
		}},
	}

	updateInstanceVolumeStatus(context.TODO(), instance, "disk-1", "data", caseLowerID, "disk-uuid", nil,
		v1alpha1.ConditionAttached, "")

	require.Len(t, instance.Status.VolumeStatus, 1, "no second entry and no :detaching entry")
	entry := instance.Status.VolumeStatus[0]
	assert.Equal(t, "disk-1", entry.Name)
	assert.Equal(t, caseLowerID, entry.PersistentVolumeClaim.CnsVolumeID)
	assert.True(t, apimeta.IsStatusConditionTrue(entry.PersistentVolumeClaim.Conditions, v1alpha1.ConditionAttached))
}

// The PVC was removed from spec while its disk is still attached but not yet in the cache (e.g.
// right after the upgrade restart). Its old entry must go to the unmapped-disk check, not be treated
// as stale, which would remove the PVC finalizer while the disk is attached.
func TestScanStatusEntriesSendsOldEntryOfUnmappedDiskToClassification(t *testing.T) {
	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{VolumeStatus: []v1alpha1.VolumeStatus{
			oldFailedEntry("disk-1", "data"),
		}},
	}

	scan := scanStatusEntries(context.TODO(), instance, map[string]volumeToDetach{}, map[string]error{},
		map[string]string{}, map[string]error{}, map[string]bool{caseLowerID: true})

	require.Len(t, scan.unmapped, 1)
	assert.Equal(t, "disk-1", scan.unmapped[0].Name)
	assert.Empty(t, scan.staleEntries, "the entry must not be treated as stale")
}

// An old entry of a disk that is being detached (by its lowercase ID) is kept, not treated as stale.
func TestScanStatusEntriesKeepsOldEntryOfDiskBeingDetached(t *testing.T) {
	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{VolumeStatus: []v1alpha1.VolumeStatus{
			oldFailedEntry("disk-1", "data"),
		}},
	}

	scan := scanStatusEntries(context.TODO(), instance,
		map[string]volumeToDetach{caseLowerID: {pvc: "data"}}, map[string]error{},
		map[string]string{}, map[string]error{}, map[string]bool{})

	assert.Empty(t, scan.unmapped)
	assert.Empty(t, scan.staleEntries)
}

// Detach of the lowercase ID: the old entry is renamed, gets the detach error, and is removed after
// the detach, like an entry written with the lowercase ID.
func TestDetachHandlesOldEntryWrittenWithOtherSpelling(t *testing.T) {
	newInstance := func() *v1alpha1.CnsNodeVMBatchAttachment {
		return &v1alpha1.CnsNodeVMBatchAttachment{
			Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{VolumeStatus: []v1alpha1.VolumeStatus{
				oldFailedEntry("disk-1", "data"),
			}},
		}
	}

	instance := newInstance()
	updatePvcStatusEntryName(context.TODO(), instance, []pendingDetach{{pvc: "data", volumeID: caseLowerID}})
	require.Len(t, instance.Status.VolumeStatus, 1, "renamed, not given a second entry")
	assert.Equal(t, "disk-1"+detachSuffix, instance.Status.VolumeStatus[0].Name)

	instance = newInstance()
	markDetachFailed(context.TODO(), instance, caseLowerID, volumeToDetach{pvc: "data"},
		errors.New("detach failed"), v1alpha1.ReasonDetachFailed)
	detachConditions := instance.Status.VolumeStatus[0].PersistentVolumeClaim.Conditions
	assert.True(t, apimeta.IsStatusConditionFalse(detachConditions, v1alpha1.ConditionDetached),
		"the detach error is recorded on the old entry")

	instance = newInstance()
	deleteVolumeFromStatus("data", caseLowerID, instance)
	assert.Empty(t, instance.Status.VolumeStatus)

	instance = newInstance()
	deleteVolumeEntriesByVolumeIDFromStatus(caseLowerID, instance)
	assert.Empty(t, instance.Status.VolumeStatus)
}

// A failed detach of the disk (VM's lowercase ID) holds back the attach of the same disk, whose PV
// handle is in capital letters. The disk is wanted in another slot, so only the ID match blocks it.
func TestSkipAttachesBlockedByFailedDetachesIgnoresCase(t *testing.T) {
	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
			Volumes: []v1alpha1.VolumeSpec{batchVolumeSpec("disk-1", "data", 2)},
		},
	}
	volumesToAttach := map[string]string{"data": caseUpperID}

	r := &Reconciler{}
	r.skipAttachesBlockedByFailedDetaches(context.TODO(), instance,
		map[string]FCDBackingDetails{caseLowerID: batchBacking(1)}, volumesToAttach,
		map[string]error{caseLowerID: errors.New("detach failed")})

	assert.Empty(t, volumesToAttach, "the attach of the disk whose detach failed must be skipped")
}

// failedDiskInSlot finds a failed disk in the target slot whatever the spelling of its ID.
func TestFailedDiskInSlotIgnoresCase(t *testing.T) {
	got := failedDiskInSlot(batchBacking(1), map[string]bool{caseUpperID: true},
		map[string]FCDBackingDetails{caseLowerID: batchBacking(1)})
	assert.Equal(t, caseUpperID, got)
}

// While the instance is deleted, an attached disk with no PV that is known only from an old entry
// in capital letters belongs to the instance, and a PV whose handle is in capital letters is found
// for the VM's lowercase ID.
func TestIsUnmappedVolumeOfInstanceIgnoresCase(t *testing.T) {
	instance := &v1alpha1.CnsNodeVMBatchAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: "vm-1", Namespace: testNamespace},
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{VolumeStatus: []v1alpha1.VolumeStatus{
			oldFailedEntry("disk-1", "data"),
		}},
	}

	ours, err := isUnmappedVolumeOfInstance(context.TODO(), newPVLookup(k8sFake.NewClientset()), instance,
		caseLowerID)
	require.NoError(t, err)
	assert.True(t, ours, "a disk known from an old status entry belongs to the instance")

	pv := &v1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-other-ns"},
		Spec: v1.PersistentVolumeSpec{
			PersistentVolumeSource: v1.PersistentVolumeSource{
				CSI: &v1.CSIPersistentVolumeSource{VolumeHandle: caseUpperID},
			},
			ClaimRef: &v1.ObjectReference{Namespace: "other-ns", Name: "data"},
		},
	}
	ours, err = isUnmappedVolumeOfInstance(context.TODO(), newPVLookup(k8sFake.NewClientset(pv)), instance,
		caseLowerID)
	require.NoError(t, err)
	assert.False(t, ours, "the PV (handle in capital letters) gives the disk to another namespace")
}
