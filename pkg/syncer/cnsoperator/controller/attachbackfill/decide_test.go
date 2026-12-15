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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	legacyv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmattachment/v1alpha1"
	batchv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
)

const (
	testPVC      = "data-1"
	testVolumeID = "vol-id-1"
	uuidA        = "50000000-0000-0000-0000-00000000000a"
	uuidB        = "50000000-0000-0000-0000-00000000000b"
	biosA        = "42000000-0000-0000-0000-00000000000a"
	biosC        = "42000000-0000-0000-0000-00000000000c"
)

func keyVM(uuid string) string     { return attachintent.UsedByVMPrefix + uuid }
func keyLegacy(uuid string) string { return attachintent.UsedByLegacyPrefix + uuid }

type batchOpt func(*batchv1alpha1.CnsNodeVMBatchAttachment)

// newBatchCR builds a batch attachment for the VM with the given instance UUID. The CR is named
// like the VM, as the VM operator names it.
func newBatchCR(name, instanceUUID string, opts ...batchOpt) batchv1alpha1.CnsNodeVMBatchAttachment {
	cr := batchv1alpha1.CnsNodeVMBatchAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns1", Name: name},
		Spec:       batchv1alpha1.CnsNodeVMBatchAttachmentSpec{InstanceUUID: instanceUUID},
	}
	for _, opt := range opts {
		opt(&cr)
	}
	return cr
}

func inSpec(pvc string, mode batchv1alpha1.DiskMode) batchOpt {
	return func(cr *batchv1alpha1.CnsNodeVMBatchAttachment) {
		cr.Spec.Volumes = append(cr.Spec.Volumes, batchv1alpha1.VolumeSpec{
			Name:                  "vol-" + pvc,
			PersistentVolumeClaim: batchv1alpha1.PersistentVolumeClaimSpec{ClaimName: pvc, DiskMode: mode},
		})
	}
}

func inStatus(pvc, volumeID string) batchOpt {
	return func(cr *batchv1alpha1.CnsNodeVMBatchAttachment) {
		cr.Status.VolumeStatus = append(cr.Status.VolumeStatus, batchv1alpha1.VolumeStatus{
			Name: "vol-" + pvc,
			PersistentVolumeClaim: batchv1alpha1.PersistentVolumeClaimStatus{
				ClaimName: pvc, CnsVolumeID: volumeID},
		})
	}
}

func batchDeleting() batchOpt {
	return func(cr *batchv1alpha1.CnsNodeVMBatchAttachment) {
		cr.DeletionTimestamp = ptr.To(metav1.NewTime(time.Now()))
		cr.Finalizers = []string{"test/finalizer"}
	}
}

type legacyOpt func(*legacyv1alpha1.CnsNodeVmAttachment)

// newLegacyCR builds a legacy attachment owned by the VM with the given name.
func newLegacyCR(name, nodeUUID, vmName string, opts ...legacyOpt) legacyv1alpha1.CnsNodeVmAttachment {
	cr := legacyv1alpha1.CnsNodeVmAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns1", Name: name},
		Spec:       legacyv1alpha1.CnsNodeVmAttachmentSpec{NodeUUID: nodeUUID, VolumeName: testPVC},
	}
	if vmName != "" {
		cr.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: "vmoperator.vmware.com/v1alpha2", Kind: "VirtualMachine",
			Name: vmName, UID: "vm-uid", Controller: ptr.To(true),
		}}
	}
	for _, opt := range opts {
		opt(&cr)
	}
	return cr
}

func legacyVolume(volumeID string) legacyOpt {
	return func(cr *legacyv1alpha1.CnsNodeVmAttachment) {
		cr.Status.AttachmentMetadata = map[string]string{legacyv1alpha1.AttributeCnsVolumeID: volumeID}
	}
}

func legacyDeleting() legacyOpt {
	return func(cr *legacyv1alpha1.CnsNodeVmAttachment) {
		cr.DeletionTimestamp = ptr.To(metav1.NewTime(time.Now()))
		cr.Finalizers = []string{"test/finalizer"}
	}
}

func vksLabels() map[string]string {
	return map[string]string{attachintent.CAPWClusterRoleLabelKey: "worker"}
}

func pvcWith(annotations map[string]string) *v1.PersistentVolumeClaim {
	return &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns1", Name: testPVC, Annotations: annotations},
	}
}

func TestClassifyBatchRules(t *testing.T) {
	tests := []struct {
		name        string
		cr          batchv1alpha1.CnsNodeVMBatchAttachment
		wantRequeue bool
		wantKey     string
		wantMode    attachintent.Mode
	}{
		{
			name: "in spec only: attach pending",
			cr: newBatchCR("vm-a", uuidA,
				inSpec(testPVC, batchv1alpha1.Persistent)),
			wantKey: keyVM(uuidA), wantMode: attachintent.DependentPersistent,
		},
		{
			name: "in spec and attached",
			cr: newBatchCR("vm-a", uuidA,
				inSpec(testPVC, batchv1alpha1.Persistent), inStatus(testPVC, testVolumeID)),
			wantKey: keyVM(uuidA), wantMode: attachintent.DependentPersistent,
		},
		{
			name: "in spec, status entry has no volume ID yet",
			cr: newBatchCR("vm-a", uuidA,
				inSpec(testPVC, batchv1alpha1.IndependentPersistent), inStatus(testPVC, "")),
			wantKey: keyVM(uuidA), wantMode: attachintent.IndependentPersistent,
		},
		{
			name: "in status only: detach pending",
			cr: newBatchCR("vm-a", uuidA,
				inStatus(testPVC, testVolumeID)),
			wantRequeue: true,
		},
		{
			name: "in status only with an empty volume ID: detach pending",
			cr: newBatchCR("vm-a", uuidA,
				inStatus(testPVC, "")),
			wantRequeue: true,
		},
		{
			name: "status entry of an earlier PVC with the same name is ignored",
			cr: newBatchCR("vm-a", uuidA,
				inStatus(testPVC, "some-other-volume")),
		},
		{
			name: "status entry of an earlier PVC does not stop a new attach",
			cr: newBatchCR("vm-a", uuidA,
				inSpec(testPVC, batchv1alpha1.Persistent), inStatus(testPVC, "some-other-volume")),
			wantKey: keyVM(uuidA), wantMode: attachintent.DependentPersistent,
		},
		{
			name: "volume ID is compared ignoring case",
			cr: newBatchCR("vm-a", uuidA,
				inStatus(testPVC, "VOL-ID-1")),
			wantRequeue: true,
		},
		{
			name: "being deleted, in spec",
			cr: newBatchCR("vm-a", uuidA,
				inSpec(testPVC, batchv1alpha1.Persistent), batchDeleting()),
			wantRequeue: true,
		},
		{
			name: "being deleted, in status",
			cr: newBatchCR("vm-a", uuidA,
				inStatus(testPVC, testVolumeID), batchDeleting()),
			wantRequeue: true,
		},
		{
			name: "being deleted, names only an earlier PVC with the same name",
			cr: newBatchCR("vm-a", uuidA,
				inStatus(testPVC, "some-other-volume"), batchDeleting()),
		},
		{
			name: "empty instance UUID",
			cr: newBatchCR("vm-a", "",
				inSpec(testPVC, batchv1alpha1.Persistent)),
			wantRequeue: true,
		},
		{
			name: "unknown disk mode",
			cr: newBatchCR("vm-a", uuidA,
				inSpec(testPVC, "bogus")),
			wantRequeue: true,
		},
		{
			name: "nonpersistent is dependent",
			cr: newBatchCR("vm-a", uuidA,
				inSpec(testPVC, batchv1alpha1.NonPersistent)),
			wantKey: keyVM(uuidA), wantMode: attachintent.DependentNonPersistent,
		},
		{
			name: "independent nonpersistent",
			cr: newBatchCR("vm-a", uuidA,
				inSpec(testPVC, batchv1alpha1.IndependentNonPersistent)),
			wantKey: keyVM(uuidA), wantMode: attachintent.IndependentNonPersistent,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := classify(testPVC, testVolumeID, []batchv1alpha1.CnsNodeVMBatchAttachment{tt.cr}, nil)
			if tt.wantRequeue {
				assert.True(t, got.requeue, "expected a requeue")
				assert.NotEmpty(t, got.reason)
				assert.Empty(t, got.candidates)
				return
			}
			assert.False(t, got.requeue, got.reason)
			if tt.wantKey == "" {
				assert.Empty(t, got.candidates)
				return
			}
			require.Len(t, got.candidates, 1)
			assert.Equal(t, tt.wantKey, got.candidates[0].key)
			assert.Equal(t, tt.wantMode, got.candidates[0].mode)
			assert.Equal(t, kindBatch, got.candidates[0].kind)
			assert.Equal(t, tt.cr.Name, got.candidates[0].vmName)
		})
	}
}

func TestClassifyLegacyRules(t *testing.T) {
	tests := []struct {
		name        string
		cr          legacyv1alpha1.CnsNodeVmAttachment
		wantRequeue bool
		wantKey     string
		wantVMName  string
	}{
		{
			name:    "never attached: still blocks, an old release may have attached",
			cr:      newLegacyCR("vm-c-vol1", biosC, "vm-c"),
			wantKey: keyLegacy(biosC), wantVMName: "vm-c",
		},
		{
			name:    "attached to this volume",
			cr:      newLegacyCR("vm-c-vol1", biosC, "vm-c", legacyVolume(testVolumeID)),
			wantKey: keyLegacy(biosC), wantVMName: "vm-c",
		},
		{
			name:    "no owner: the VM cannot be named",
			cr:      newLegacyCR("vm-c-vol1", biosC, ""),
			wantKey: keyLegacy(biosC), wantVMName: "",
		},
		{
			name: "attached to an earlier PVC with the same name: ignored",
			cr:   newLegacyCR("vm-c-vol1", biosC, "vm-c", legacyVolume("some-other-volume")),
		},
		{
			name:        "being deleted",
			cr:          newLegacyCR("vm-c-vol1", biosC, "vm-c", legacyDeleting()),
			wantRequeue: true,
		},
		{
			name:        "being deleted wins over a recorded volume of this PVC",
			cr:          newLegacyCR("vm-c-vol1", biosC, "vm-c", legacyVolume(testVolumeID), legacyDeleting()),
			wantRequeue: true,
		},
		{
			name: "being deleted, but of an earlier PVC with the same name: ignored",
			cr: newLegacyCR("vm-c-vol1", biosC, "vm-c",
				legacyVolume("some-other-volume"), legacyDeleting()),
		},
		{
			name:        "empty node UUID",
			cr:          newLegacyCR("vm-c-vol1", "", "vm-c"),
			wantRequeue: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := classify(testPVC, testVolumeID, nil, []legacyv1alpha1.CnsNodeVmAttachment{tt.cr})
			if tt.wantRequeue {
				assert.True(t, got.requeue, "expected a requeue")
				assert.Empty(t, got.candidates)
				return
			}
			assert.False(t, got.requeue, got.reason)
			if tt.wantKey == "" {
				assert.Empty(t, got.candidates)
				return
			}
			require.Len(t, got.candidates, 1)
			c := got.candidates[0]
			assert.Equal(t, tt.wantKey, c.key)
			assert.Equal(t, attachintent.DependentPersistent, c.mode)
			assert.Equal(t, kindLegacy, c.kind)
			assert.Equal(t, tt.wantVMName, c.vmName)
		})
	}
}

func TestClassifyRequeueWinsOverCandidates(t *testing.T) {
	good := newBatchCR("vm-a", uuidA, inSpec(testPVC, batchv1alpha1.Persistent))
	detaching := newBatchCR("vm-b", uuidB, inStatus(testPVC, testVolumeID))
	got := classify(testPVC, testVolumeID,
		[]batchv1alpha1.CnsNodeVMBatchAttachment{good, detaching}, nil)
	assert.True(t, got.requeue)
	assert.Empty(t, got.candidates)

	legacyDetach := newLegacyCR("vm-c-vol1", biosC, "vm-c", legacyDeleting())
	got = classify(testPVC, testVolumeID, []batchv1alpha1.CnsNodeVMBatchAttachment{good},
		[]legacyv1alpha1.CnsNodeVmAttachment{legacyDetach})
	assert.True(t, got.requeue, "a legacy detach must requeue even when a batch CR is fine")
}

func TestClassifyNoAttachments(t *testing.T) {
	got := classify(testPVC, testVolumeID, nil, nil)
	assert.False(t, got.requeue)
	assert.Empty(t, got.candidates)
}

func TestVMNamesToRead(t *testing.T) {
	batchDep := candidate{kind: kindBatch, vmName: "vm-a", mode: attachintent.DependentPersistent}
	batchInd := candidate{kind: kindBatch, vmName: "vm-b", mode: attachintent.IndependentPersistent}
	batchNonPersistent := candidate{kind: kindBatch, vmName: "vm-d", mode: attachintent.DependentNonPersistent}
	legacy := candidate{kind: kindLegacy, vmName: "vm-c", mode: attachintent.DependentPersistent}
	legacyNoOwner := candidate{kind: kindLegacy, vmName: "", mode: attachintent.DependentPersistent}

	tests := []struct {
		name       string
		candidates []candidate
		want       []string
	}{
		{"dependent persistent batch needs the VM", []candidate{batchDep}, []string{"vm-a"}},
		{"independent batch needs no VM", []candidate{batchInd}, nil},
		{"dependent nonpersistent needs no VM", []candidate{batchNonPersistent}, nil},
		{"legacy needs its VM", []candidate{legacy}, []string{"vm-c"}},
		{"legacy without an owner has no VM to read", []candidate{legacyNoOwner}, nil},
		{"with a legacy CR every batch VM is read, for precedence",
			[]candidate{batchInd, batchNonPersistent, legacy}, []string{"vm-b", "vm-c", "vm-d"}},
		{"duplicates are removed",
			[]candidate{batchDep, {kind: kindBatch, vmName: "vm-a", mode: attachintent.DependentPersistent}},
			[]string{"vm-a"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := vmNamesToRead(tt.candidates)
			assert.ElementsMatch(t, tt.want, got)
		})
	}
}

func batchCandidateFor(vmName, instanceUUID string, mode attachintent.Mode) candidate {
	return candidate{kind: kindBatch, crName: vmName, key: keyVM(instanceUUID), mode: mode,
		vmName: vmName, uuid: instanceUUID}
}

func legacyCandidateFor(crName, vmName, nodeUUID string) candidate {
	return candidate{kind: kindLegacy, crName: crName, key: keyLegacy(nodeUUID),
		mode: attachintent.DependentPersistent, vmName: vmName, uuid: nodeUUID}
}

func TestDecideValues(t *testing.T) {
	vmA := vmFacts{Found: true, InstanceUUID: uuidA, BiosUUID: biosA}
	vmAVKS := vmFacts{Found: true, InstanceUUID: uuidA, BiosUUID: biosA, Labels: vksLabels()}

	tests := []struct {
		name        string
		annotations map[string]string
		candidates  []candidate
		vms         map[string]vmFacts
		want        map[string]string
	}{
		{
			name:       "dependent persistent on a plain VM",
			candidates: []candidate{batchCandidateFor("vm-a", uuidA, attachintent.DependentPersistent)},
			vms:        map[string]vmFacts{"vm-a": vmA},
			want:       map[string]string{keyVM(uuidA): "dependent_persistent"},
		},
		{
			name:       "dependent persistent on a VKS node",
			candidates: []candidate{batchCandidateFor("vm-a", uuidA, attachintent.DependentPersistent)},
			vms:        map[string]vmFacts{"vm-a": vmAVKS},
			want:       map[string]string{keyVM(uuidA): "dependent_persistent,vks-node"},
		},
		{
			name:       "VKS flag is not added to other modes",
			candidates: []candidate{batchCandidateFor("vm-a", uuidA, attachintent.DependentNonPersistent)},
			vms:        map[string]vmFacts{"vm-a": vmAVKS},
			want:       map[string]string{keyVM(uuidA): "dependent_nonpersistent"},
		},
		{
			name:       "independent needs no VM",
			candidates: []candidate{batchCandidateFor("vm-b", uuidB, attachintent.IndependentPersistent)},
			want:       map[string]string{keyVM(uuidB): "independent_persistent"},
		},
		{
			name:       "VM not found: no flag",
			candidates: []candidate{batchCandidateFor("vm-a", uuidA, attachintent.DependentPersistent)},
			vms:        map[string]vmFacts{"vm-a": {}},
			want:       map[string]string{keyVM(uuidA): "dependent_persistent"},
		},
		{
			name:       "VM has another instance UUID: no flag",
			candidates: []candidate{batchCandidateFor("vm-a", uuidA, attachintent.DependentPersistent)},
			vms: map[string]vmFacts{"vm-a": {Found: true, InstanceUUID: uuidB, BiosUUID: biosA,
				Labels: vksLabels()}},
			want: map[string]string{keyVM(uuidA): "dependent_persistent"},
		},
		{
			name:       "VM instance UUID is compared ignoring case",
			candidates: []candidate{batchCandidateFor("vm-a", uuidA, attachintent.DependentPersistent)},
			vms: map[string]vmFacts{"vm-a": {Found: true, InstanceUUID: "50000000-0000-0000-0000-00000000000A",
				Labels: vksLabels()}},
			want: map[string]string{keyVM(uuidA): "dependent_persistent,vks-node"},
		},
		{
			name:        "an existing value is kept",
			annotations: map[string]string{keyVM(uuidA): "independent_persistent"},
			candidates:  []candidate{batchCandidateFor("vm-a", uuidA, attachintent.DependentPersistent)},
			vms:         map[string]vmFacts{"vm-a": vmA},
			want:        map[string]string{},
		},
		{
			name:        "an empty value is filled in",
			annotations: map[string]string{keyVM(uuidA): ""},
			candidates:  []candidate{batchCandidateFor("vm-a", uuidA, attachintent.DependentPersistent)},
			vms:         map[string]vmFacts{"vm-a": vmA},
			want:        map[string]string{keyVM(uuidA): "dependent_persistent"},
		},
		{
			name: "no candidates: only the synced marker",
			want: map[string]string{},
		},
		{
			name:       "legacy on a plain VM",
			candidates: []candidate{legacyCandidateFor("vm-c-vol1", "vm-c", biosC)},
			vms:        map[string]vmFacts{"vm-c": {Found: true, BiosUUID: biosC}},
			want:       map[string]string{keyLegacy(biosC): "dependent_persistent"},
		},
		{
			name:       "legacy on a VKS node",
			candidates: []candidate{legacyCandidateFor("vm-c-vol1", "vm-c", biosC)},
			vms:        map[string]vmFacts{"vm-c": {Found: true, BiosUUID: biosC, Labels: vksLabels()}},
			want:       map[string]string{keyLegacy(biosC): "dependent_persistent,vks-node"},
		},
		{
			name:       "legacy: owner has another BIOS UUID, no flag",
			candidates: []candidate{legacyCandidateFor("vm-c-vol1", "vm-c", biosC)},
			vms:        map[string]vmFacts{"vm-c": {Found: true, BiosUUID: biosA, Labels: vksLabels()}},
			want:       map[string]string{keyLegacy(biosC): "dependent_persistent"},
		},
		{
			name:       "legacy: owner not found, no flag",
			candidates: []candidate{legacyCandidateFor("vm-c-vol1", "vm-c", biosC)},
			vms:        map[string]vmFacts{"vm-c": {}},
			want:       map[string]string{keyLegacy(biosC): "dependent_persistent"},
		},
		{
			name:       "legacy: no owner, no flag",
			candidates: []candidate{legacyCandidateFor("vm-c-vol1", "", biosC)},
			want:       map[string]string{keyLegacy(biosC): "dependent_persistent"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := decide(pvcWith(tt.annotations), tt.candidates, tt.vms)
			require.NoError(t, err)
			want := map[string]string{attachintent.AttachStateSyncedKey: attachintent.AttachStateSyncedValue}
			for k, v := range tt.want {
				want[k] = v
			}
			assert.Equal(t, want, got.set)
		})
	}
}

func TestDecideLegacyPrecedence(t *testing.T) {
	batch := batchCandidateFor("vm-a", uuidA, attachintent.DependentPersistent)
	legacy := legacyCandidateFor("vm-a-vol1", "vm-a", biosA)
	synced := attachintent.AttachStateSyncedKey

	tests := []struct {
		name string
		vms  map[string]vmFacts
		want map[string]string
	}{
		{
			name: "batch CR of the same VM wins",
			vms:  map[string]vmFacts{"vm-a": {Found: true, InstanceUUID: uuidA, BiosUUID: biosA}},
			want: map[string]string{keyVM(uuidA): "dependent_persistent", synced: "true"},
		},
		{
			name: "same VM, VKS node: batch key carries the flag, legacy key is dropped",
			vms: map[string]vmFacts{"vm-a": {Found: true, InstanceUUID: uuidA, BiosUUID: biosA,
				Labels: vksLabels()}},
			want: map[string]string{keyVM(uuidA): "dependent_persistent,vks-node", synced: "true"},
		},
		{
			name: "batch VM not found: both keys, the safe side",
			vms:  map[string]vmFacts{"vm-a": {}},
			want: map[string]string{keyVM(uuidA): "dependent_persistent",
				keyLegacy(biosA): "dependent_persistent", synced: "true"},
		},
		{
			name: "batch VM has another BIOS UUID: separate VMs, both keys",
			vms:  map[string]vmFacts{"vm-a": {Found: true, InstanceUUID: uuidA, BiosUUID: biosC}},
			want: map[string]string{keyVM(uuidA): "dependent_persistent",
				keyLegacy(biosA): "dependent_persistent", synced: "true"},
		},
		{
			name: "batch VM has another instance UUID: not trusted, both keys",
			vms:  map[string]vmFacts{"vm-a": {Found: true, InstanceUUID: uuidB, BiosUUID: biosA}},
			want: map[string]string{keyVM(uuidA): "dependent_persistent",
				keyLegacy(biosA): "dependent_persistent", synced: "true"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := decide(pvcWith(nil), []candidate{batch, legacy}, tt.vms)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got.set)
		})
	}

	t.Run("a legacy CR and a batch CR on different VMs are separate attachments", func(t *testing.T) {
		other := legacyCandidateFor("vm-c-vol1", "vm-c", biosC)
		vms := map[string]vmFacts{
			"vm-a": {Found: true, InstanceUUID: uuidA, BiosUUID: biosA},
			"vm-c": {Found: true, BiosUUID: biosC},
		}
		got, err := decide(pvcWith(nil), []candidate{batch, other}, vms)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{keyVM(uuidA): "dependent_persistent",
			keyLegacy(biosC): "dependent_persistent", synced: "true"}, got.set)
	})
}

func TestDecideRequeuesWhenTheVMHasNoUUIDYet(t *testing.T) {
	tests := []struct {
		name       string
		candidates []candidate
		vms        map[string]vmFacts
		annotation map[string]string
		wantRetry  bool
	}{
		{
			name:       "batch, dependent persistent",
			candidates: []candidate{batchCandidateFor("vm-a", uuidA, attachintent.DependentPersistent)},
			vms:        map[string]vmFacts{"vm-a": {Found: true, Labels: vksLabels()}},
			wantRetry:  true,
		},
		{
			name:       "legacy",
			candidates: []candidate{legacyCandidateFor("vm-c-vol1", "vm-c", biosC)},
			vms:        map[string]vmFacts{"vm-c": {Found: true, InstanceUUID: uuidA, Labels: vksLabels()}},
			wantRetry:  true,
		},
		{
			name:       "batch, independent needs no flag",
			candidates: []candidate{batchCandidateFor("vm-a", uuidA, attachintent.IndependentPersistent)},
			vms:        map[string]vmFacts{"vm-a": {Found: true}},
		},
		{
			name:       "batch, value already set",
			candidates: []candidate{batchCandidateFor("vm-a", uuidA, attachintent.DependentPersistent)},
			vms:        map[string]vmFacts{"vm-a": {Found: true}},
			annotation: map[string]string{keyVM(uuidA): "dependent_persistent"},
		},
		{
			name:       "VM not found is not a requeue",
			candidates: []candidate{batchCandidateFor("vm-a", uuidA, attachintent.DependentPersistent)},
			vms:        map[string]vmFacts{"vm-a": {}},
		},
		{
			name:       "VM reports another UUID is not a requeue",
			candidates: []candidate{batchCandidateFor("vm-a", uuidA, attachintent.DependentPersistent)},
			vms:        map[string]vmFacts{"vm-a": {Found: true, InstanceUUID: uuidB}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := decide(pvcWith(tt.annotation), tt.candidates, tt.vms)
			var requeue *requeueError
			assert.Equal(t, tt.wantRetry, errors.As(err, &requeue), "err: %v", err)
		})
	}
}
