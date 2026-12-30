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
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sFake "k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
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
			// The spec gave volume name disk-1 to a new PVC that is not bound yet, while the status
			// entry of disk-1 is still for the old PVC. The old PVC's disk must be detached.
			name:      "volume name given to a new unbound PVC",
			volumeIDs: map[string]string{testNamespace + "/" + boundPVC: "vol-bound"},
			instance: batchAttachmentFor(
				[]v1alpha1.VolumeSpec{
					unresolvedSpecVolume("disk-0", boundPVC),
					unresolvedSpecVolume("disk-1", bootDiskPVC),
				},
				[]v1alpha1.VolumeStatus{
					attachedVolumeStatus("disk-0", boundPVC, "vol-bound"),
					attachedVolumeStatus("disk-1", "pvc-old", "vol-old"),
				},
			),
			want: false,
		},
		{
			// The attached PVC was deleted and recreated with the same name, so it now resolves to
			// another volume. The new volume must be attached and the old disk detached.
			name:      "attached PVC was recreated and resolves to another volume",
			volumeIDs: map[string]string{testNamespace + "/" + boundPVC: "vol-new"},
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

func TestUnresolvedPVCErrors(t *testing.T) {
	a, b := &unresolvedPVCError{pvc: "pvc-a"}, &unresolvedPVCError{pvc: "pvc-b"}
	other := fmt.Errorf("failed to attach")
	for _, tt := range []struct {
		name     string
		err      error
		wantPVCs []string
		wantOnly bool
	}{
		{name: "nil", err: nil, wantOnly: true},
		{name: "one unresolved PVC", err: a, wantPVCs: []string{"pvc-a"}, wantOnly: true},
		{name: "joined unresolved PVCs", err: errors.Join(a, b), wantPVCs: []string{"pvc-a", "pvc-b"},
			wantOnly: true},
		{name: "nested joins", err: errors.Join(errors.Join(a), b), wantPVCs: []string{"pvc-a", "pvc-b"},
			wantOnly: true},
		{name: "unresolved PVC joined with another error", err: errors.Join(a, other),
			wantPVCs: []string{"pvc-a"}, wantOnly: false},
		{name: "only another error", err: other, wantOnly: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			found, only := unresolvedPVCErrors(tt.err)
			var pvcs []string
			for _, e := range found {
				pvcs = append(pvcs, e.pvc)
			}
			assert.Equal(t, tt.wantPVCs, pvcs)
			assert.Equal(t, tt.wantOnly, only)
		})
	}
	assert.Equal(t, vmOperatorCacheMissText+" pvc-a", a.Error(), "VM Operator matches this text")
}

// TestCanSkipFullReconcile checks the conditions under which a reconcile may rely on the last full
// reconcile instead of listing the disks of the VM on vCenter.
func TestCanSkipFullReconcile(t *testing.T) {
	const bootDiskPVC = "pvc-boot-disk"
	key := types.NamespacedName{Namespace: testNamespace, Name: testCnsNodeVMBatchAttachmentName}
	newInstance := func() *v1alpha1.CnsNodeVMBatchAttachment {
		instance := batchAttachmentFor(
			[]v1alpha1.VolumeSpec{
				unresolvedSpecVolume("disk-0", "pvc-bound"),
				unresolvedSpecVolume("disk-1", bootDiskPVC),
			},
			[]v1alpha1.VolumeStatus{attachedVolumeStatus("disk-0", "pvc-bound", "vol-bound")},
		)
		instance.Name, instance.Namespace = key.Name, key.Namespace
		instance.UID, instance.Generation = "uid-1", 3
		instance.Finalizers = []string{cnsoperatortypes.CNSFinalizer}
		return instance
	}
	recent := unresolvedOnlyReconcile{uid: "uid-1", generation: 3, at: time.Now()}

	for _, tt := range []struct {
		name   string
		last   *unresolvedOnlyReconcile
		modify func(*v1alpha1.CnsNodeVMBatchAttachment)
		want   bool
	}{
		{name: "full reconcile of the same generation failed only on unresolved PVCs", last: &recent,
			want: true},
		{name: "no full reconcile recorded, e.g. after a syncer restart", last: nil, want: false},
		{name: "spec changed since the full reconcile", last: &recent,
			modify: func(i *v1alpha1.CnsNodeVMBatchAttachment) { i.Generation = 4 }, want: false},
		{name: "instance was recreated with the same name", last: &recent,
			modify: func(i *v1alpha1.CnsNodeVMBatchAttachment) { i.UID = "uid-2" }, want: false},
		{name: "full reconcile is too old",
			last: &unresolvedOnlyReconcile{uid: "uid-1", generation: 3,
				at: time.Now().Add(-fullReconcileInterval - time.Second)},
			want: false},
		{name: "finalizer missing", last: &recent,
			modify: func(i *v1alpha1.CnsNodeVMBatchAttachment) { i.Finalizers = nil }, want: false},
		{name: "instance being deleted", last: &recent,
			modify: func(i *v1alpha1.CnsNodeVMBatchAttachment) {
				now := metav1.Now()
				i.DeletionTimestamp = &now
			}, want: false},
		{name: "status shows work to do", last: &recent,
			modify: func(i *v1alpha1.CnsNodeVMBatchAttachment) {
				i.Status.VolumeStatus = []v1alpha1.VolumeStatus{notAttachedVolumeStatus("disk-0", "pvc-bound")}
			}, want: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			usePvcLookupOrchestrator(t, &pvcLookupOrchestrator{
				volumeIDs: map[string]string{testNamespace + "/pvc-bound": "vol-bound"}})
			r := &Reconciler{}
			if tt.last != nil {
				r.unresolvedOnlyReconciles.Store(key, *tt.last)
			}
			instance := newInstance()
			if tt.modify != nil {
				tt.modify(instance)
			}

			got, err := r.canSkipFullReconcile(context.TODO(), key, instance)

			assert.Equal(t, tt.want, got)
			if got {
				require.Error(t, err)
				assert.Contains(t, err.Error(), vmOperatorCacheMissText+" "+bootDiskPVC)
			}
		})
	}
}

// skipTestSetup is the reconcile of an instance whose spec has pvc-1, which is attached, and pvc-boot,
// which is not bound yet. fullReconciles counts the reconciles that listed the VM's disks.
type skipTestSetup struct {
	r              *Reconciler
	req            reconcile.Request
	fullReconciles int
	// vmGone makes the VM lookup report that the VM is not on vCenter.
	vmGone bool
}

func setupSkipTest(t *testing.T, volumeManager volumes.Manager, extraSpec []v1alpha1.VolumeSpec,
	extraVolumeIDs map[string]string, extraPVCs ...*v1.PersistentVolumeClaim) *skipTestSetup {
	t.Helper()
	instance := v1alpha1.CnsNodeVMBatchAttachment{
		// No finalizer yet: the first, full, reconcile must add it before any reconcile is skipped.
		ObjectMeta: metav1.ObjectMeta{Name: testCnsNodeVMBatchAttachmentName, Namespace: testNamespace,
			ResourceVersion: "1", UID: "uid-1", Generation: 1},
		Spec: v1alpha1.CnsNodeVMBatchAttachmentSpec{
			InstanceUUID: "test-uuid",
			Volumes: append([]v1alpha1.VolumeSpec{
				batchVolumeSpec("disk-1", "pvc-1", 1),
				batchVolumeSpec("disk-boot", "pvc-boot", 2),
			}, extraSpec...),
		},
		Status: v1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-1", "pvc-1", "vol-1")},
		},
	}
	r := setTestEnvironment(&instance, false)
	r.volumeManager = volumeManager

	volumeIDs := map[string]string{"pvc-1": "vol-1"}
	for pvc, volumeID := range extraVolumeIDs {
		volumeIDs[pvc] = volumeID
	}
	orchestrator := &pvcLookupOrchestrator{
		volumeIDs: map[string]string{},
		pvcNames:  map[string]string{},
		pvcs:      map[string]*v1.PersistentVolumeClaim{},
	}
	pvcs := append([]*v1.PersistentVolumeClaim{batchTestPVC("pvc-1", true, cnsoperatortypes.CNSPvcFinalizer)},
		extraPVCs...)
	for _, pvc := range pvcs {
		key := testNamespace + "/" + pvc.Name
		orchestrator.volumeIDs[key] = volumeIDs[pvc.Name]
		orchestrator.pvcNames[volumeIDs[pvc.Name]] = key
		orchestrator.pvcs[key] = pvc.DeepCopy()
	}
	usePvcLookupOrchestrator(t, orchestrator)
	stubAttachedFCDs(t, map[string]FCDBackingDetails{"vol-1": batchBacking(1)})
	clientset := k8sFake.NewClientset(bindPVCs(t, volumeIDs, pvcs...)...)
	stubBatchAttachmentReconcileClients(t, clientset)

	s := &skipTestSetup{r: r,
		req: reconcile.Request{NamespacedName: types.NamespacedName{Name: instance.Name, Namespace: instance.Namespace}}}
	lookup, listFCDs := GetVMFromVcenter, listAttachedFcdsForVMFn
	t.Cleanup(func() { GetVMFromVcenter, listAttachedFcdsForVMFn = lookup, listFCDs })
	GetVMFromVcenter = func(ctx context.Context, nodeUUID string,
		configInfo *config.ConfigurationInfo) (*cnsvsphere.VirtualMachine, error) {
		if s.vmGone {
			return nil, cnsvsphere.ErrVMNotFound
		}
		return lookup(ctx, nodeUUID, configInfo)
	}
	listAttachedFcdsForVMFn = func(ctx context.Context,
		vm *cnsvsphere.VirtualMachine) (map[string]FCDBackingDetails, map[string]bool, error) {
		s.fullReconciles++
		return listFCDs(ctx, vm)
	}
	return s
}

func (s *skipTestSetup) reconcile(t *testing.T) *v1alpha1.CnsNodeVMBatchAttachment {
	t.Helper()
	_, err := s.r.Reconcile(context.TODO(), s.req)
	require.NoError(t, err)
	return s.get(t)
}

func (s *skipTestSetup) get(t *testing.T) *v1alpha1.CnsNodeVMBatchAttachment {
	t.Helper()
	instance := &v1alpha1.CnsNodeVMBatchAttachment{}
	require.NoError(t, s.r.client.Get(context.TODO(), s.req.NamespacedName, instance))
	return instance
}

// assertWaitsForBootDisk checks what VM Operator sees while pvc-boot is not bound: the cache-miss text
// in the Ready condition and in the status entry of pvc-boot, and pvc-1 still attached.
func assertWaitsForBootDisk(t *testing.T, instance *v1alpha1.CnsNodeVMBatchAttachment) {
	t.Helper()
	ready := readyCondition(instance)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionFalse, ready.Status)
	assert.Equal(t, vmOperatorCacheMissText+" pvc-boot", ready.Message)
	assertVolumeCondition(t, instance, "disk-boot", "pvc-boot", v1alpha1.ConditionAttached,
		metav1.ConditionFalse, v1alpha1.ReasonAttachFailed, vmOperatorCacheMissText+" pvc-boot")
	assertVolumeCondition(t, instance, "disk-1", "pvc-1", v1alpha1.ConditionAttached, metav1.ConditionTrue, "", "")
}

// While a boot disk PVC is not bound, a reconcile is skipped only after a full reconcile of the same
// generation failed for that reason alone. A spec change, an expired interval or a syncer restart give
// a full reconcile again.
func TestReconcileSkipsOnlyAfterFullReconcileOfSameGeneration(t *testing.T) {
	ctx := context.TODO()
	s := setupSkipTest(t, &recordingVolumeManager{}, nil, nil)

	instance := s.reconcile(t)
	assert.Equal(t, 1, s.fullReconciles, "the first reconcile must be a full one")
	assert.True(t, controllerutil.ContainsFinalizer(instance, cnsoperatortypes.CNSFinalizer),
		"the full reconcile must add the finalizer, so a deletion while the PVC is unbound still detaches")
	// Adding the finalizer reloads the instance from the API server, which drops the status entry of
	// pvc-boot recorded before it, so the first reconcile only leaves the error in the Ready condition.
	// The next reconcile writes the entry, also when it skips the full reconcile.
	ready := readyCondition(instance)
	require.NotNil(t, ready)
	assert.Equal(t, vmOperatorCacheMissText+" pvc-boot", ready.Message)

	instance = s.reconcile(t)
	assert.Equal(t, 1, s.fullReconciles, "a retry with nothing else to do must not list the VM's disks")
	assertWaitsForBootDisk(t, instance)

	// A lost status update: the skipped reconcile writes the entry of pvc-boot again.
	instance.Status.VolumeStatus = []v1alpha1.VolumeStatus{attachedVolumeStatus("disk-1", "pvc-1", "vol-1")}
	require.NoError(t, s.r.client.Status().Update(ctx, instance))
	instance = s.reconcile(t)
	assert.Equal(t, 1, s.fullReconciles)
	assertWaitsForBootDisk(t, instance)

	// A spec change, e.g. a new disk mode for pvc-1, gives a new generation and a full reconcile.
	instance.Generation = 2
	require.NoError(t, s.r.client.Update(ctx, instance))
	require.Equal(t, int64(2), s.get(t).Generation)
	s.reconcile(t)
	assert.Equal(t, 2, s.fullReconciles, "a spec change must get a full reconcile")
	s.reconcile(t)
	assert.Equal(t, 2, s.fullReconciles)

	// Once fullReconcileInterval has passed, the next reconcile is a full one again.
	setFullReconcileInterval(t, 0)
	s.reconcile(t)
	setFullReconcileInterval(t, time.Hour)
	assert.Equal(t, 3, s.fullReconciles, "a full reconcile must run after fullReconcileInterval")
	s.reconcile(t)
	assert.Equal(t, 3, s.fullReconciles)

	// After a syncer restart nothing is recorded, so the first reconcile is a full one.
	s.r.forgetUnresolvedOnlyReconcile(s.req.NamespacedName)
	instance = s.reconcile(t)
	assert.Equal(t, 4, s.fullReconciles, "the first reconcile after a restart must be a full one")
	assertWaitsForBootDisk(t, instance)
}

// setFullReconcileInterval sets fullReconcileInterval for the rest of the test.
func setFullReconcileInterval(t *testing.T, interval time.Duration) {
	t.Helper()
	original := fullReconcileInterval
	t.Cleanup(func() { fullReconcileInterval = original })
	fullReconcileInterval = interval
}

// A VM that disappears from vCenter while a PVC is unbound must be reported, not hidden behind the
// unbound PVC error of a skipped reconcile.
func TestReconcileReportsVMNotFoundInsteadOfSkipping(t *testing.T) {
	s := setupSkipTest(t, &recordingVolumeManager{}, nil, nil)
	s.reconcile(t)
	assertWaitsForBootDisk(t, s.reconcile(t))
	require.Equal(t, 1, s.fullReconciles, "the second reconcile must be skipped")

	s.vmGone = true
	ready := readyCondition(s.reconcile(t))
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionFalse, ready.Status)
	assert.Contains(t, ready.Message, "VM with instance UUID test-uuid was not found in vCenter")

	// Once the VM is back, the next reconcile is a full one.
	s.vmGone = false
	assertWaitsForBootDisk(t, s.reconcile(t))
	assert.Equal(t, 2, s.fullReconciles, "the reconcile after the VM came back must be a full one")
}

// failingAttachVolumeManager fails every batch attach.
type failingAttachVolumeManager struct {
	recordingVolumeManager
}

func (m *failingAttachVolumeManager) BatchAttachVolumes(ctx context.Context, vm *cnsvsphere.VirtualMachine,
	requests []volumes.BatchAttachRequest) ([]volumes.BatchAttachResult, string, error) {
	for _, request := range requests {
		m.attachedIDs = append(m.attachedIDs, request.VolumeID)
	}
	return nil, "", fmt.Errorf("attach failed")
}

// A full reconcile that also failed for another reason, here an attach of pvc-2, must not let the next
// reconcile skip: that one has to retry the attach.
func TestReconcileDoesNotSkipAfterOtherFailures(t *testing.T) {
	volumeManager := &failingAttachVolumeManager{}
	s := setupSkipTest(t, volumeManager, []v1alpha1.VolumeSpec{batchVolumeSpec("disk-2", "pvc-2", 3)},
		map[string]string{"pvc-2": "vol-2"}, batchTestPVC("pvc-2", false))

	s.reconcile(t)
	s.reconcile(t)
	s.reconcile(t)
	assert.Equal(t, 3, s.fullReconciles, "every reconcile must be a full one while the attach keeps failing")
	assert.Equal(t, []string{"vol-2", "vol-2", "vol-2"}, volumeManager.attachedIDs,
		"every reconcile must retry the failed attach")
}
