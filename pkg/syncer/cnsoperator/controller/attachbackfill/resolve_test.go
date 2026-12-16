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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha5"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	cnsoperatorapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	legacyv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmattachment/v1alpha1"
	batchv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/pvclock"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

var testKey = types.NamespacedName{Namespace: "ns1", Name: testPVC}

func resolveScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, cnsoperatorapis.AddToScheme(scheme))
	require.NoError(t, vmoperatortypes.AddToScheme(scheme))
	return scheme
}

// newCtrlClient returns a fake client with the attachment indexes. It serves as the cache and as
// the API server unless a test needs them to differ.
func newCtrlClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	return fake.NewClientBuilder().WithScheme(resolveScheme(t)).WithObjects(objs...).
		WithIndex(&batchv1alpha1.CnsNodeVMBatchAttachment{}, BatchAttachmentClaimNameIndex,
			batchAttachmentClaimNames).
		WithIndex(&legacyv1alpha1.CnsNodeVmAttachment{}, LegacyAttachmentVolumeNameIndex,
			legacyAttachmentVolumeName).
		Build()
}

func boundPVC(annotations map[string]string) *v1.PersistentVolumeClaim {
	pvc := pvcWith(annotations)
	pvc.Spec.VolumeName = "pv-1"
	pvc.Status.Phase = v1.ClaimBound
	return pvc
}

func testPVLookup(_ context.Context, name string) (*v1.PersistentVolume, error) {
	if name != "pv-1" {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "persistentvolumes"}, name)
	}
	return &v1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1.PersistentVolumeSpec{PersistentVolumeSource: v1.PersistentVolumeSource{
			CSI: &v1.CSIPersistentVolumeSource{VolumeHandle: testVolumeID}}},
	}, nil
}

func newTestVM(name, instanceUUID, biosUUID string, labels map[string]string) *vmoperatortypes.VirtualMachine {
	return &vmoperatortypes.VirtualMachine{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns1", Name: name, Labels: labels},
		Status:     vmoperatortypes.VirtualMachineStatus{InstanceUUID: instanceUUID, BiosUUID: biosUUID},
	}
}

func ptrBatch(cr batchv1alpha1.CnsNodeVMBatchAttachment) client.Object { return &cr }

func ptrLegacy(cr legacyv1alpha1.CnsNodeVmAttachment) client.Object { return &cr }

// resolverFor builds a Resolver over the fake clients and returns it with the PVC clientset.
func resolverFor(t *testing.T, pvc *v1.PersistentVolumeClaim, ctrl client.Client) (*Resolver, *k8sfake.Clientset) {
	t.Helper()
	k8sClient := k8sfake.NewClientset()
	if pvc != nil {
		k8sClient = k8sfake.NewClientset(pvc)
	}
	r, err := NewResolver(ctrl, ctrl, ctrl, k8sClient, testPVLookup)
	require.NoError(t, err)
	return r, k8sClient
}

func annotationsOf(t *testing.T, k8sClient *k8sfake.Clientset) map[string]string {
	t.Helper()
	pvc, err := k8sClient.CoreV1().PersistentVolumeClaims("ns1").Get(context.Background(), testPVC,
		metav1.GetOptions{})
	require.NoError(t, err)
	return pvc.Annotations
}

func patchCount(k8sClient *k8sfake.Clientset) int {
	count := 0
	for _, action := range k8sClient.Actions() {
		if action.Matches("patch", "persistentvolumeclaims") {
			count++
		}
	}
	return count
}

func TestNewResolverRequiresEveryDependency(t *testing.T) {
	ctrl := newCtrlClient(t)
	k8sClient := k8sfake.NewClientset()
	_, err := NewResolver(nil, ctrl, ctrl, k8sClient, testPVLookup)
	assert.Error(t, err)
	_, err = NewResolver(ctrl, nil, ctrl, k8sClient, testPVLookup)
	assert.Error(t, err)
	_, err = NewResolver(ctrl, ctrl, nil, k8sClient, testPVLookup)
	assert.Error(t, err)
	_, err = NewResolver(ctrl, ctrl, ctrl, nil, testPVLookup)
	assert.Error(t, err)
	_, err = NewResolver(ctrl, ctrl, ctrl, k8sClient, nil)
	assert.Error(t, err)
	_, err = NewResolver(ctrl, ctrl, ctrl, k8sClient, testPVLookup)
	assert.NoError(t, err)
}

// A shared disk is attached to two VMs, one dependent and one independent. One patch fills in the
// empty value the old release left, adds the missing key and marks the PVC as synced.
func TestResolveBatchAttachmentsOfSharedPVC(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	ctrl := newCtrlClient(t,
		ptrBatch(newBatchCR("vm-a", uuidA, inSpec(testPVC, batchv1alpha1.Persistent),
			inStatus(testPVC, testVolumeID))),
		ptrBatch(newBatchCR("vm-b", uuidB, inSpec(testPVC, batchv1alpha1.IndependentPersistent),
			inStatus(testPVC, testVolumeID))),
		newTestVM("vm-a", uuidA, biosA, nil),
	)
	r, k8sClient := resolverFor(t, boundPVC(map[string]string{keyVM(uuidA): ""}), ctrl)

	res, err := r.Resolve(ctx, testKey)
	outcome := res.Outcome
	require.NoError(t, err)
	assert.Equal(t, OutcomeSynced, outcome)
	assert.Equal(t, map[string]string{
		keyVM(uuidA):                      "dependent_persistent",
		keyVM(uuidB):                      "independent_persistent",
		attachintent.AttachStateSyncedKey: "true",
	}, annotationsOf(t, k8sClient))
	assert.Equal(t, 1, patchCount(k8sClient), "keys and the synced marker are written in one patch")
}

func TestResolveKeepsAnExistingValueAndOtherAnnotations(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	ctrl := newCtrlClient(t,
		ptrBatch(newBatchCR("vm-a", uuidA, inSpec(testPVC, batchv1alpha1.Persistent))),
		newTestVM("vm-a", uuidA, biosA, nil),
	)
	pvc := boundPVC(map[string]string{keyVM(uuidA): "independent_persistent", "unrelated": "kept"})
	r, k8sClient := resolverFor(t, pvc, ctrl)

	res, err := r.Resolve(ctx, testKey)
	outcome := res.Outcome
	require.NoError(t, err)
	assert.Equal(t, OutcomeSynced, outcome)
	assert.Equal(t, map[string]string{
		keyVM(uuidA):                      "independent_persistent",
		"unrelated":                       "kept",
		attachintent.AttachStateSyncedKey: "true",
	}, annotationsOf(t, k8sClient))
}

// A PVC that no attachment names gets only the synced marker.
func TestResolveUnattachedPVCGetsOnlyTheSyncedMarker(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	r, k8sClient := resolverFor(t, boundPVC(nil), newCtrlClient(t))

	res, err := r.Resolve(ctx, testKey)
	outcome := res.Outcome
	require.NoError(t, err)
	assert.Equal(t, OutcomeSynced, outcome)
	assert.Equal(t, map[string]string{attachintent.AttachStateSyncedKey: "true"}, annotationsOf(t, k8sClient))
}

func TestResolveAlreadySyncedWritesNothing(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	ctrl := newCtrlClient(t, ptrBatch(newBatchCR("vm-a", uuidA, inSpec(testPVC, batchv1alpha1.Persistent))))
	pvc := boundPVC(map[string]string{attachintent.AttachStateSyncedKey: "true"})
	r, k8sClient := resolverFor(t, pvc, ctrl)

	res, err := r.Resolve(ctx, testKey)
	outcome := res.Outcome
	require.NoError(t, err)
	assert.Equal(t, OutcomeAlreadySynced, outcome)
	assert.Zero(t, patchCount(k8sClient))
	assert.Equal(t, map[string]string{attachintent.AttachStateSyncedKey: "true"}, annotationsOf(t, k8sClient))
}

func TestResolvePVCGone(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	r, _ := resolverFor(t, nil, newCtrlClient(t))

	res, err := r.Resolve(ctx, testKey)
	outcome := res.Outcome
	require.NoError(t, err)
	assert.Equal(t, OutcomePVCGone, outcome)
}

// While a detach is under way the batch CR has the volume in its status but not in its spec. The
// resolver must not write the key back after the controller removed it. Once the controller has
// saved the status, the PVC is marked with no key.
func TestResolveDetachInProgressRequeuesThenSettles(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	detaching := newBatchCR("vm-a", uuidA, inStatus(testPVC, testVolumeID))
	ctrl := newCtrlClient(t, ptrBatch(detaching), newTestVM("vm-a", uuidA, biosA, nil))
	r, k8sClient := resolverFor(t, boundPVC(nil), ctrl)

	res, err := r.Resolve(ctx, testKey)
	outcome := res.Outcome
	require.NoError(t, err)
	assert.Equal(t, OutcomeRequeue, outcome)
	assert.Zero(t, patchCount(k8sClient), "nothing is written while a detach is under way")
	assert.Empty(t, annotationsOf(t, k8sClient))

	settled := &batchv1alpha1.CnsNodeVMBatchAttachment{}
	require.NoError(t, ctrl.Get(ctx, types.NamespacedName{Namespace: "ns1", Name: "vm-a"}, settled))
	settled.Status.VolumeStatus = nil
	require.NoError(t, ctrl.Update(ctx, settled))

	res, err = r.Resolve(ctx, testKey)
	outcome = res.Outcome
	require.NoError(t, err)
	assert.Equal(t, OutcomeSynced, outcome)
	assert.Equal(t, map[string]string{attachintent.AttachStateSyncedKey: "true"}, annotationsOf(t, k8sClient))
}

func TestResolveRequeuesWhileAnAttachmentIsBeingDeleted(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	tests := []struct {
		name string
		objs []client.Object
	}{
		{"batch CR being deleted", []client.Object{ptrBatch(newBatchCR("vm-a", uuidA,
			inSpec(testPVC, batchv1alpha1.Persistent), batchDeleting()))}},
		{"legacy CR being deleted", []client.Object{ptrLegacy(newLegacyCR("vm-c-vol1", biosC, "vm-c",
			legacyDeleting()))}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, k8sClient := resolverFor(t, boundPVC(nil), newCtrlClient(t, tt.objs...))
			res, err := r.Resolve(ctx, testKey)
			outcome := res.Outcome
			require.NoError(t, err)
			assert.Equal(t, OutcomeRequeue, outcome)
			assert.Zero(t, patchCount(k8sClient))
		})
	}
}

// A legacy attachment on a VKS node VM is recorded with the flag. The VM is found through the
// owner of the legacy CR.
func TestResolveLegacyAttachmentOnVKSNode(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	ctrl := newCtrlClient(t,
		ptrLegacy(newLegacyCR("vm-c-vol1", biosC, "vm-c")),
		newTestVM("vm-c", "50000000-0000-0000-0000-00000000000c", biosC, vksLabels()),
	)
	r, k8sClient := resolverFor(t, boundPVC(nil), ctrl)

	res, err := r.Resolve(ctx, testKey)
	outcome := res.Outcome
	require.NoError(t, err)
	assert.Equal(t, OutcomeSynced, outcome)
	assert.Equal(t, map[string]string{
		keyLegacy(biosC):                  "dependent_persistent,vks-node",
		attachintent.AttachStateSyncedKey: "true",
	}, annotationsOf(t, k8sClient))
}

func TestResolveLegacyAttachmentVMLookups(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	tests := []struct {
		name string
		cr   legacyv1alpha1.CnsNodeVmAttachment
		vms  []client.Object
	}{
		{"owner VM not found", newLegacyCR("vm-c-vol1", biosC, "vm-c"), nil},
		{"owner VM has another BIOS UUID", newLegacyCR("vm-c-vol1", biosC, "vm-c"),
			[]client.Object{newTestVM("vm-c", uuidB, biosA, vksLabels())}},
		{"no owner", newLegacyCR("vm-c-vol1", biosC, ""),
			[]client.Object{newTestVM("vm-c", uuidB, biosC, vksLabels())}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := newCtrlClient(t, append(tt.vms, ptrLegacy(tt.cr))...)
			r, k8sClient := resolverFor(t, boundPVC(nil), ctrl)
			res, err := r.Resolve(ctx, testKey)
			outcome := res.Outcome
			require.NoError(t, err)
			assert.Equal(t, OutcomeSynced, outcome)
			assert.Equal(t, map[string]string{
				keyLegacy(biosC):                  "dependent_persistent",
				attachintent.AttachStateSyncedKey: "true",
			}, annotationsOf(t, k8sClient), "no flag when the VM is not found or not the same VM")
		})
	}
}

func TestResolveLegacyAttachmentOfAnEarlierPVCWithTheSameNameIsIgnored(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	ctrl := newCtrlClient(t,
		ptrLegacy(newLegacyCR("vm-c-vol1", biosC, "vm-c", legacyVolume("some-other-volume"))),
		ptrBatch(newBatchCR("vm-a", uuidA, inStatus(testPVC, "some-other-volume"))),
	)
	r, k8sClient := resolverFor(t, boundPVC(nil), ctrl)

	res, err := r.Resolve(ctx, testKey)
	outcome := res.Outcome
	require.NoError(t, err)
	assert.Equal(t, OutcomeSynced, outcome)
	assert.Equal(t, map[string]string{attachintent.AttachStateSyncedKey: "true"}, annotationsOf(t, k8sClient))
}

// A batch attachment and a legacy attachment of the same VM name the PVC. The batch attachment
// wins, so only its key is written.
func TestResolveBatchAttachmentTakesPrecedenceOverLegacyOfTheSameVM(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	build := func(batchVM *vmoperatortypes.VirtualMachine) client.Client {
		objs := []client.Object{
			ptrBatch(newBatchCR("vm-a", uuidA, inSpec(testPVC, batchv1alpha1.Persistent))),
			ptrLegacy(newLegacyCR("vm-a-vol1", biosA, "vm-a")),
		}
		if batchVM != nil {
			objs = append(objs, batchVM)
		}
		return newCtrlClient(t, objs...)
	}

	t.Run("same VM", func(t *testing.T) {
		r, k8sClient := resolverFor(t, boundPVC(nil), build(newTestVM("vm-a", uuidA, biosA, nil)))
		res, err := r.Resolve(ctx, testKey)
		outcome := res.Outcome
		require.NoError(t, err)
		assert.Equal(t, OutcomeSynced, outcome)
		assert.Equal(t, map[string]string{
			keyVM(uuidA):                      "dependent_persistent",
			attachintent.AttachStateSyncedKey: "true",
		}, annotationsOf(t, k8sClient))
	})
	t.Run("batch VM not found: both keys", func(t *testing.T) {
		r, k8sClient := resolverFor(t, boundPVC(nil), build(nil))
		res, err := r.Resolve(ctx, testKey)
		outcome := res.Outcome
		require.NoError(t, err)
		assert.Equal(t, OutcomeSynced, outcome)
		assert.Equal(t, map[string]string{
			keyVM(uuidA):                      "dependent_persistent",
			keyLegacy(biosA):                  "dependent_persistent",
			attachintent.AttachStateSyncedKey: "true",
		}, annotationsOf(t, k8sClient))
	})
}

// failingReader fails every read, to model an API server error.
type failingReader struct{ err error }

func (f failingReader) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return f.err
}

func (f failingReader) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return f.err
}

func TestResolveVMReadErrorRequeues(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	ctrl := newCtrlClient(t, ptrBatch(newBatchCR("vm-a", uuidA, inSpec(testPVC, batchv1alpha1.Persistent))))
	k8sClient := k8sfake.NewClientset(boundPVC(nil))
	r, err := NewResolver(ctrl, ctrl, failingReader{err: errors.New("boom")}, k8sClient, testPVLookup)
	require.NoError(t, err)

	res, err := r.Resolve(ctx, testKey)
	outcome := res.Outcome
	require.NoError(t, err)
	assert.Equal(t, OutcomeRequeue, outcome)
	assert.Zero(t, patchCount(k8sClient))
}

// An independent batch attachment also needs its VM, because the VM status tells the attached mode.
func TestResolveVMReadErrorRequeuesForAnIndependentAttachment(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	ctrl := newCtrlClient(t,
		ptrBatch(newBatchCR("vm-b", uuidB, inSpec(testPVC, batchv1alpha1.IndependentPersistent))))
	k8sClient := k8sfake.NewClientset(boundPVC(nil))
	r, err := NewResolver(ctrl, ctrl, failingReader{err: errors.New("boom")}, k8sClient, testPVLookup)
	require.NoError(t, err)

	res, err := r.Resolve(ctx, testKey)
	outcome := res.Outcome
	require.NoError(t, err)
	assert.Equal(t, OutcomeRequeue, outcome)
	assert.Zero(t, patchCount(k8sClient))
}

// The batch spec already says independent, but the volume was added again under a new name and the disk
// is still attached dependent under the earlier name. The VM status tells it, and the key must say
// dependent, so a snapshot is not admitted against a dependent disk.
func TestResolveSpecAheadOfAttachedMode(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	const diskUUID = "6000C29-disk-1"
	vm := newTestVM("vm-a", uuidA, biosA, nil)
	vm.Status.Volumes = []vmoperatortypes.VirtualMachineVolumeStatus{{
		Name: "data:detaching", DiskUUID: diskUUID, DiskMode: vmoperatortypes.VolumeDiskModePersistent}}
	ctrl := newCtrlClient(t,
		ptrBatch(newBatchCR("vm-a", uuidA, inSpec(testPVC, batchv1alpha1.IndependentPersistent),
			inStatus(testPVC, testVolumeID), withDiskUUID(testPVC, diskUUID))),
		vm)
	r, k8sClient := resolverFor(t, boundPVC(nil), ctrl)

	res, err := r.Resolve(ctx, testKey)
	outcome := res.Outcome
	require.NoError(t, err)
	assert.Equal(t, OutcomeSynced, outcome)
	assert.Equal(t, map[string]string{
		keyVM(uuidA):                      "dependent_persistent",
		attachintent.AttachStateSyncedKey: "true",
	}, annotationsOf(t, k8sClient))
}

// The status entry of the new volume name comes first and has no disk UUID, as its attach waits for the
// detach of the disk. The disk UUID of the "<name>:detaching" entry after it still finds the disk.
func TestResolveSpecAheadOfAttachedModeWithAPendingEntryFirst(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	const diskUUID = "6000C29-disk-1"
	vm := newTestVM("vm-a", uuidA, biosA, nil)
	vm.Status.Volumes = []vmoperatortypes.VirtualMachineVolumeStatus{{
		Name: "data", DiskUUID: diskUUID, DiskMode: vmoperatortypes.VolumeDiskModePersistent}}
	ctrl := newCtrlClient(t,
		ptrBatch(newBatchCR("vm-a", uuidA, inSpec(testPVC, batchv1alpha1.IndependentPersistent),
			inStatusEntry("vol-"+testPVC, testPVC, testVolumeID, ""),
			inStatusEntry("data:detaching", testPVC, testVolumeID, diskUUID))),
		vm)
	r, k8sClient := resolverFor(t, boundPVC(nil), ctrl)

	res, err := r.Resolve(ctx, testKey)
	outcome := res.Outcome
	require.NoError(t, err)
	assert.Equal(t, OutcomeSynced, outcome)
	assert.Equal(t, map[string]string{
		keyVM(uuidA):                      "dependent_persistent",
		attachintent.AttachStateSyncedKey: "true",
	}, annotationsOf(t, k8sClient))
}

// When the VM status has not reported the mode yet, the spec mode is written.
func TestResolveFallsBackToTheSpecModeWhenTheAttachedModeIsUnknown(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	vm := newTestVM("vm-a", uuidA, biosA, nil)
	vm.Status.Volumes = []vmoperatortypes.VirtualMachineVolumeStatus{{Name: "vol-" + testPVC}}
	ctrl := newCtrlClient(t,
		ptrBatch(newBatchCR("vm-a", uuidA, inSpec(testPVC, batchv1alpha1.IndependentPersistent),
			inStatus(testPVC, testVolumeID))),
		vm)
	r, k8sClient := resolverFor(t, boundPVC(nil), ctrl)

	res, err := r.Resolve(ctx, testKey)
	outcome := res.Outcome
	require.NoError(t, err)
	assert.Equal(t, OutcomeSynced, outcome)
	assert.Equal(t, "independent_persistent", annotationsOf(t, k8sClient)[keyVM(uuidA)])
}

func TestResolveAttachmentReadErrorIsReturned(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	ctrl := newCtrlClient(t, ptrBatch(newBatchCR("vm-a", uuidA, inSpec(testPVC, batchv1alpha1.Persistent))))
	k8sClient := k8sfake.NewClientset(boundPVC(nil))
	r, err := NewResolver(ctrl, failingReader{err: errors.New("boom")}, ctrl, k8sClient, testPVLookup)
	require.NoError(t, err)

	res, err := r.Resolve(ctx, testKey)
	outcome := res.Outcome
	assert.Error(t, err)
	assert.Equal(t, OutcomeRequeue, outcome)
	assert.Zero(t, patchCount(k8sClient))
}

// The cache can be behind the API server: a CR that was deleted is still in the index.
func TestResolveReadsTheAPIServerNotTheCache(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	cache := newCtrlClient(t, ptrBatch(newBatchCR("vm-a", uuidA, inSpec(testPVC, batchv1alpha1.Persistent))))
	apiServer := newCtrlClient(t) // The CR is already gone.
	k8sClient := k8sfake.NewClientset(boundPVC(nil))
	r, err := NewResolver(cache, apiServer, apiServer, k8sClient, testPVLookup)
	require.NoError(t, err)

	res, err := r.Resolve(ctx, testKey)
	outcome := res.Outcome
	require.NoError(t, err)
	assert.Equal(t, OutcomeSynced, outcome)
	assert.Equal(t, map[string]string{attachintent.AttachStateSyncedKey: "true"}, annotationsOf(t, k8sClient))
}

func TestResolvePVAndBindingProblems(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	attach := ptrBatch(newBatchCR("vm-a", uuidA, inSpec(testPVC, batchv1alpha1.IndependentPersistent)))

	t.Run("PV not in the cache yet", func(t *testing.T) {
		pvc := boundPVC(nil)
		pvc.Spec.VolumeName = "pv-unknown"
		r, k8sClient := resolverFor(t, pvc, newCtrlClient(t, attach))
		res, err := r.Resolve(ctx, testKey)
		outcome := res.Outcome
		require.NoError(t, err)
		assert.Equal(t, OutcomeRequeue, outcome)
		assert.Zero(t, patchCount(k8sClient))
	})
	t.Run("PV is gone and nothing names the PVC", func(t *testing.T) {
		pvc := boundPVC(nil)
		pvc.Spec.VolumeName = "pv-unknown"
		r, k8sClient := resolverFor(t, pvc, newCtrlClient(t))
		res, err := r.Resolve(ctx, testKey)
		outcome := res.Outcome
		require.NoError(t, err)
		assert.Equal(t, OutcomeSynced, outcome)
		assert.Equal(t, map[string]string{attachintent.AttachStateSyncedKey: "true"},
			annotationsOf(t, k8sClient))
	})
	t.Run("unbound PVC that an attachment names", func(t *testing.T) {
		pvc := pvcWith(nil)
		r, k8sClient := resolverFor(t, pvc, newCtrlClient(t, attach))
		res, err := r.Resolve(ctx, testKey)
		outcome := res.Outcome
		require.NoError(t, err)
		assert.Equal(t, OutcomeRequeue, outcome)
		assert.Zero(t, patchCount(k8sClient))
	})
	t.Run("pre-bound PVC that is still pending and an attachment names", func(t *testing.T) {
		pvc := boundPVC(nil)
		pvc.Status.Phase = v1.ClaimPending
		r, k8sClient := resolverFor(t, pvc, newCtrlClient(t, attach))
		res, err := r.Resolve(ctx, testKey)
		outcome := res.Outcome
		require.NoError(t, err)
		assert.Equal(t, OutcomeRequeue, outcome)
		assert.Zero(t, patchCount(k8sClient))
	})
	t.Run("unbound PVC that nothing names", func(t *testing.T) {
		r, k8sClient := resolverFor(t, pvcWith(nil), newCtrlClient(t))
		res, err := r.Resolve(ctx, testKey)
		outcome := res.Outcome
		require.NoError(t, err)
		assert.Equal(t, OutcomeSynced, outcome)
		assert.Equal(t, map[string]string{attachintent.AttachStateSyncedKey: "true"},
			annotationsOf(t, k8sClient))
	})
}

// If the PVC changes between the read and the write, the patch is rejected and the resolver reads
// the PVC and decides again.
func TestResolveRetriesAfterAConflict(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	ctrl := newCtrlClient(t, ptrBatch(newBatchCR("vm-b", uuidB,
		inSpec(testPVC, batchv1alpha1.IndependentPersistent))))
	r, k8sClient := resolverFor(t, boundPVC(nil), ctrl)
	var rejected atomic.Bool
	k8sClient.PrependReactor("patch", "persistentvolumeclaims",
		func(clienttesting.Action) (bool, runtime.Object, error) {
			if rejected.CompareAndSwap(false, true) {
				return true, nil, apierrors.NewConflict(
					schema.GroupResource{Resource: "persistentvolumeclaims"}, testPVC, errors.New("changed"))
			}
			return false, nil, nil
		})

	res, err := r.Resolve(ctx, testKey)
	outcome := res.Outcome
	require.NoError(t, err)
	assert.Equal(t, OutcomeSynced, outcome)
	assert.Equal(t, 2, patchCount(k8sClient))
	assert.Equal(t, "independent_persistent", annotationsOf(t, k8sClient)[keyVM(uuidB)])
}

func TestResolveFailsWhenConflictsPersist(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	r, k8sClient := resolverFor(t, boundPVC(nil), newCtrlClient(t))
	k8sClient.PrependReactor("patch", "persistentvolumeclaims",
		func(clienttesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewConflict(
				schema.GroupResource{Resource: "persistentvolumeclaims"}, testPVC, errors.New("changed"))
		})

	res, err := r.Resolve(ctx, testKey)
	outcome := res.Outcome
	require.Error(t, err)
	assert.True(t, apierrors.IsConflict(err))
	assert.Equal(t, OutcomeRequeue, outcome)
}

// Resolve takes the PVC's lock, so it runs after an attach or detach of the same PVC finishes.
func TestResolveWaitsForThePVCLock(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	r, k8sClient := resolverFor(t, boundPVC(nil), newCtrlClient(t))
	unlock := pvclock.LockPVC(ctx, testKey.Namespace, testKey.Name)

	done := make(chan Outcome, 1)
	go func() {
		res, _ := r.Resolve(ctx, testKey)
		outcome := res.Outcome
		done <- outcome
	}()

	select {
	case <-done:
		t.Fatal("Resolve must wait while another writer holds the PVC lock")
	case <-time.After(100 * time.Millisecond):
	}
	assert.Zero(t, patchCount(k8sClient))

	unlock()
	select {
	case outcome := <-done:
		assert.Equal(t, OutcomeSynced, outcome)
	case <-time.After(5 * time.Second):
		t.Fatal("Resolve did not run after the PVC lock was released")
	}
}

func TestOutcomeString(t *testing.T) {
	assert.Equal(t, "Synced", OutcomeSynced.String())
	assert.Equal(t, "AlreadySynced", OutcomeAlreadySynced.String())
	assert.Equal(t, "Requeue", OutcomeRequeue.String())
	assert.Equal(t, "PVCGone", OutcomePVCGone.String())
	assert.Equal(t, "Outcome(42)", Outcome(42).String())
}
