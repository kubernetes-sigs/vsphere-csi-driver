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
	"strings"
	"testing"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
)

// unresolvedSpecVolume returns a spec entry for pvc. ControllerKey and UnitNumber are set because
// getVolumeMetadataMaps dereferences them for every PVC whose volumeID it can resolve.
func unresolvedSpecVolume(name, pvc string) v1alpha1.VolumeSpec {
	controllerKey, unitNumber := int32(1000), int32(0)
	return v1alpha1.VolumeSpec{
		Name: name,
		PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimSpec{
			ClaimName:     pvc,
			ControllerKey: &controllerKey,
			UnitNumber:    &unitNumber,
		},
	}
}

// notAttachedVolumeStatus returns a status entry for pvc without the attached condition, which is
// what an entry looks like while its attach is still outstanding.
func notAttachedVolumeStatus(name, pvc string) v1alpha1.VolumeStatus {
	return v1alpha1.VolumeStatus{
		Name:                  name,
		PersistentVolumeClaim: v1alpha1.PersistentVolumeClaimStatus{ClaimName: pvc},
	}
}

func batchAttachmentFor(volumes []v1alpha1.VolumeSpec, status []v1alpha1.VolumeStatus,
) *v1alpha1.CnsNodeVMBatchAttachment {
	return &v1alpha1.CnsNodeVMBatchAttachment{
		Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
			InstanceUUID: "test-uuid",
			Volumes:      volumes,
		},
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{VolumeStatus: status},
	}
}

// TestOnlyUnresolvedPVCsPending covers the early exit that keeps a reconcile which can neither attach
// nor detach anything from listing the VM's disks on vCenter. Only the first case may skip that work;
// every other case still has something to do and must run the full reconcile.
func TestOnlyUnresolvedPVCsPending(t *testing.T) {
	const (
		boundPVC    = "pvc-bound"
		bootDiskPVC = "pvc-boot-disk"
		secondPVC   = "pvc-boot-disk-2"
		staleVolume = "disk-removed"
	)

	for _, tt := range []struct {
		name string
		// volumeIDs are the PVCs the orchestrator can resolve, keyed by namespace/name.
		volumeIDs map[string]string
		instance  *v1alpha1.CnsNodeVMBatchAttachment
		want      bool
		// wantErrContains are substrings every returned error must contain.
		wantErrContains []string
	}{
		{
			// The boot-disk PVC that VM Operator adds after power-on is not bound yet, and the data
			// PVC it was created with is already attached. Nothing can be done until the PVC binds.
			name:      "unresolved PVC and every other PVC attached",
			volumeIDs: map[string]string{testNamespace + "/" + boundPVC: "vol-bound"},
			instance: batchAttachmentFor(
				[]v1alpha1.VolumeSpec{
					unresolvedSpecVolume("disk-0", boundPVC),
					unresolvedSpecVolume("disk-1", bootDiskPVC),
				},
				[]v1alpha1.VolumeStatus{attachedVolumeStatus("disk-0", boundPVC, "vol-bound")},
			),
			want:            true,
			wantErrContains: []string{"failed to find volumeID for PVC", bootDiskPVC},
		},
		{
			// Every PVC resolves, so this is an ordinary reconcile.
			name: "no unresolved PVCs",
			volumeIDs: map[string]string{
				testNamespace + "/" + boundPVC:    "vol-bound",
				testNamespace + "/" + bootDiskPVC: "vol-boot",
			},
			instance: batchAttachmentFor(
				[]v1alpha1.VolumeSpec{
					unresolvedSpecVolume("disk-0", boundPVC),
					unresolvedSpecVolume("disk-1", bootDiskPVC),
				},
				[]v1alpha1.VolumeStatus{attachedVolumeStatus("disk-0", boundPVC, "vol-bound")},
			),
			want: false,
		},
		{
			// The resolved PVC still has to be attached, so the reconcile has real work to do.
			name:      "resolved PVC not attached yet",
			volumeIDs: map[string]string{testNamespace + "/" + boundPVC: "vol-bound"},
			instance: batchAttachmentFor(
				[]v1alpha1.VolumeSpec{
					unresolvedSpecVolume("disk-0", boundPVC),
					unresolvedSpecVolume("disk-1", bootDiskPVC),
				},
				[]v1alpha1.VolumeStatus{notAttachedVolumeStatus("disk-0", boundPVC)},
			),
			want: false,
		},
		{
			// The resolved PVC has no status entry at all; its attach is outstanding.
			name:      "resolved PVC missing from status",
			volumeIDs: map[string]string{testNamespace + "/" + boundPVC: "vol-bound"},
			instance: batchAttachmentFor(
				[]v1alpha1.VolumeSpec{
					unresolvedSpecVolume("disk-0", boundPVC),
					unresolvedSpecVolume("disk-1", bootDiskPVC),
				},
				nil,
			),
			want: false,
		},
		{
			// A volume was removed from the spec but is still in the status, so it needs a detach.
			// Skipping the reconcile here would strand the disk on the VM.
			name:      "status holds a volume that is no longer in the spec",
			volumeIDs: map[string]string{testNamespace + "/" + boundPVC: "vol-bound"},
			instance: batchAttachmentFor(
				[]v1alpha1.VolumeSpec{
					unresolvedSpecVolume("disk-0", boundPVC),
					unresolvedSpecVolume("disk-1", bootDiskPVC),
				},
				[]v1alpha1.VolumeStatus{
					attachedVolumeStatus("disk-0", boundPVC, "vol-bound"),
					attachedVolumeStatus(staleVolume, "pvc-removed", "vol-removed"),
				},
			),
			want: false,
		},
		{
			// More than one PVC is unresolved; every one of them must be reported.
			name:      "several unresolved PVCs are all reported",
			volumeIDs: map[string]string{testNamespace + "/" + boundPVC: "vol-bound"},
			instance: batchAttachmentFor(
				[]v1alpha1.VolumeSpec{
					unresolvedSpecVolume("disk-0", boundPVC),
					unresolvedSpecVolume("disk-1", bootDiskPVC),
					unresolvedSpecVolume("disk-2", secondPVC),
				},
				[]v1alpha1.VolumeStatus{attachedVolumeStatus("disk-0", boundPVC, "vol-bound")},
			),
			want:            true,
			wantErrContains: []string{bootDiskPVC, secondPVC},
		},
		{
			// Only unresolved PVCs, nothing attached yet: there is still nothing the reconcile can
			// do, because no volumeID is known for any of them.
			name:      "every PVC in the spec is unresolved",
			volumeIDs: nil,
			instance: batchAttachmentFor(
				[]v1alpha1.VolumeSpec{unresolvedSpecVolume("disk-1", bootDiskPVC)},
				nil,
			),
			want:            true,
			wantErrContains: []string{bootDiskPVC},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{volumeIDs: tt.volumeIDs})
			tt.instance.Namespace = testNamespace

			got, err := onlyUnresolvedPVCsPending(context.TODO(), tt.instance)

			if got != tt.want {
				t.Fatalf("onlyUnresolvedPVCsPending() = %v, want %v (err %v)", got, tt.want, err)
			}
			if !tt.want {
				if err != nil {
					t.Errorf("expected no error when the full reconcile has to run, got %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("expected the unresolved-PVC error to be returned so VM Operator still sees it")
			}
			for _, want := range tt.wantErrContains {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err.Error(), want)
				}
			}
		})
	}
}

// TestOnlyUnresolvedPVCsPendingErrorIsStable checks that the joined error does not change between
// calls. The error text ends up in a condition message, so an unstable order would rewrite the
// status of every affected instance on each retry.
func TestOnlyUnresolvedPVCsPendingErrorIsStable(t *testing.T) {
	usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{})
	instance := batchAttachmentFor(
		[]v1alpha1.VolumeSpec{
			unresolvedSpecVolume("disk-1", "pvc-c"),
			unresolvedSpecVolume("disk-2", "pvc-a"),
			unresolvedSpecVolume("disk-3", "pvc-b"),
		},
		nil,
	)
	instance.Namespace = testNamespace

	pending, first := onlyUnresolvedPVCsPending(context.TODO(), instance)
	if !pending || first == nil {
		t.Fatalf("expected the instance to be pending with an error, got pending=%v err=%v", pending, first)
	}
	for i := 0; i < 5; i++ {
		_, again := onlyUnresolvedPVCsPending(context.TODO(), instance)
		if again == nil || again.Error() != first.Error() {
			t.Fatalf("error text changed between calls:\nfirst: %v\nagain: %v", first, again)
		}
	}
	// slices.Sorted over the PVC names puts pvc-a before pvc-b before pvc-c.
	if a, b := strings.Index(first.Error(), "pvc-a"), strings.Index(first.Error(), "pvc-b"); a > b {
		t.Errorf("expected the PVC names to be sorted, got %q", first.Error())
	}
}
