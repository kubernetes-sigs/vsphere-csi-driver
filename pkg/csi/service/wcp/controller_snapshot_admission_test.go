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

package wcp

import (
	"context"
	"encoding/json"
	"strconv"
	"sync"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

const (
	admissionVolumeID = "snap-vol-a"
	admissionPVCName  = "mock-pvc"
	admissionNS       = "mock-namespace"
	admissionPVName   = "pv-a"
	admissionPVCUID   = types.UID("pvc-uid-1")
	admissionVSC      = "snapcontent-a"
	csiNamespace      = "csi-ns"
)

var (
	pvcResource = schema.GroupVersionResource{Version: "v1", Resource: "persistentvolumeclaims"}

	markerKey          = attachintent.SnapshottingPrefix + admissionVSC
	dependentVMKey     = attachintent.UsedByVMPrefix + "vm-uuid-a"
	otherVMKey         = attachintent.UsedByVMPrefix + "vm-uuid-b"
	legacyKey          = attachintent.UsedByLegacyPrefix + "bios-uuid-c"
	syncedAnnotation   = map[string]string{attachintent.AttachStateSyncedKey: attachintent.AttachStateSyncedValue}
	dependentPersist   = string(attachintent.DependentPersistent)
	dependentVKS       = string(attachintent.DependentPersistent) + "," + attachintent.VKSNodeSuffix
	independentPersist = string(attachintent.IndependentPersistent)
)

// rvPVCClient is a fake clientset whose PVC patches honour a resourceVersion in the patch, the way the API
// server does. The client-go fake does not, and the admission relies on it.
type rvPVCClient struct {
	*fake.Clientset
	mu      sync.Mutex
	patches int
	// beforePatch runs before the n-th patch (1-based) is evaluated. It stands in for another writer.
	beforePatch func(n int)
}

func newRVPVCClient(objects ...runtime.Object) *rvPVCClient {
	c := &rvPVCClient{Clientset: fake.NewClientset(objects...)}
	c.PrependReactor("patch", "persistentvolumeclaims",
		func(action k8stesting.Action) (bool, runtime.Object, error) {
			pa := action.(k8stesting.PatchAction)
			c.mu.Lock()
			c.patches++
			n := c.patches
			c.mu.Unlock()
			if c.beforePatch != nil {
				c.beforePatch(n)
			}
			obj, err := c.applyPatch(pa)
			return true, obj, err
		})
	return c
}

func (c *rvPVCClient) applyPatch(pa k8stesting.PatchAction) (runtime.Object, error) {
	obj, err := c.Tracker().Get(pvcResource, pa.GetNamespace(), pa.GetName())
	if err != nil {
		return nil, err
	}
	pvc := obj.(*v1.PersistentVolumeClaim).DeepCopy()
	var patch struct {
		Metadata struct {
			ResourceVersion string             `json:"resourceVersion"`
			Annotations     map[string]*string `json:"annotations"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(pa.GetPatch(), &patch); err != nil {
		return nil, err
	}
	if rv := patch.Metadata.ResourceVersion; rv != "" && rv != pvc.ResourceVersion {
		return nil, apierrors.NewConflict(pvcResource.GroupResource(), pvc.Name, assert.AnError)
	}
	if pvc.Annotations == nil {
		pvc.Annotations = map[string]string{}
	}
	for k, v := range patch.Metadata.Annotations {
		if v == nil {
			delete(pvc.Annotations, k)
		} else {
			pvc.Annotations[k] = *v
		}
	}
	c.bump(pvc)
	if err := c.Tracker().Update(pvcResource, pvc, pvc.Namespace); err != nil {
		return nil, err
	}
	return pvc, nil
}

func (c *rvPVCClient) bump(pvc *v1.PersistentVolumeClaim) {
	rv, _ := strconv.Atoi(pvc.ResourceVersion)
	pvc.ResourceVersion = strconv.Itoa(rv + 1)
}

// writeAsOtherWriter changes the PVC annotations and moves its resourceVersion on, without going through the
// patch reactor.
func (c *rvPVCClient) writeAsOtherWriter(t *testing.T, annotations map[string]string) {
	obj, err := c.Tracker().Get(pvcResource, admissionNS, admissionPVCName)
	require.NoError(t, err)
	pvc := obj.(*v1.PersistentVolumeClaim).DeepCopy()
	if pvc.Annotations == nil {
		pvc.Annotations = map[string]string{}
	}
	for k, v := range annotations {
		pvc.Annotations[k] = v
	}
	c.bump(pvc)
	require.NoError(t, c.Tracker().Update(pvcResource, pvc, pvc.Namespace))
}

func (c *rvPVCClient) annotations(t *testing.T) map[string]string {
	pvc, err := c.CoreV1().PersistentVolumeClaims(admissionNS).Get(context.Background(), admissionPVCName,
		metav1.GetOptions{})
	require.NoError(t, err)
	return pvc.Annotations
}

func admissionObjects(annotations map[string]string) []runtime.Object {
	return []runtime.Object{
		&v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name: admissionPVCName, Namespace: admissionNS, UID: admissionPVCUID,
				ResourceVersion: "10", Annotations: annotations,
			},
			Spec: v1.PersistentVolumeClaimSpec{VolumeName: admissionPVName},
		},
		&v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: admissionPVName},
			Spec: v1.PersistentVolumeSpec{
				PersistentVolumeSource: v1.PersistentVolumeSource{
					CSI: &v1.CSIPersistentVolumeSource{VolumeHandle: admissionVolumeID},
				},
				ClaimRef: &v1.ObjectReference{Namespace: admissionNS, Name: admissionPVCName, UID: admissionPVCUID},
			},
		},
	}
}

func merge(maps ...map[string]string) map[string]string {
	out := map[string]string{}
	for _, m := range maps {
		for k, v := range m {
			out[k] = v
		}
	}
	return out
}

func snapshotRequest(vscName string) *csi.CreateSnapshotRequest {
	params := map[string]string{}
	if vscName != "" {
		params[common.VolumeSnapshotContentNameKey] = vscName
	}
	return &csi.CreateSnapshotRequest{SourceVolumeId: admissionVolumeID, Name: "snapshot-x", Parameters: params}
}

// newAdmissionController returns a controller over client. When backfillDone is true the backfill ConfigMap
// is present, so the controller sees the backfill as finished.
func newAdmissionController(t *testing.T, client *rvPVCClient, backfillDone bool) *controller {
	original := commonco.ContainerOrchestratorUtility
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = original })
	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}
	if backfillDone {
		require.NoError(t, attachintent.MarkBackfillDone(context.Background(), client, csiNamespace))
	}
	return &controller{
		k8sClient:    client,
		backfillDone: attachintent.NewBackfillDoneReader(client, csiNamespace),
	}
}

// admitSnapshot runs both parts of the admission, as CreateSnapshot does.
func admitSnapshot(c *controller, vscName string) error {
	ctx := context.Background()
	admission, err := c.beginSnapshotAdmission(ctx, snapshotRequest(vscName), admissionVolumeID)
	if err != nil {
		return err
	}
	return admission.admit(ctx, c.k8sClient)
}

func TestSnapshotAdmissionDecisions(t *testing.T) {
	tests := []struct {
		name         string
		annotations  map[string]string
		backfillDone bool
		wantCode     codes.Code
	}{
		{
			name:         "dependent persistent attachment is rejected",
			annotations:  merge(syncedAnnotation, map[string]string{dependentVMKey: dependentPersist}),
			backfillDone: true,
			wantCode:     codes.FailedPrecondition,
		},
		{
			name:         "dependent nonpersistent attachment is rejected",
			annotations:  map[string]string{dependentVMKey: string(attachintent.DependentNonPersistent)},
			backfillDone: true,
			wantCode:     codes.FailedPrecondition,
		},
		{
			name:         "dependent legacy attachment is rejected",
			annotations:  map[string]string{legacyKey: dependentPersist},
			backfillDone: true,
			wantCode:     codes.FailedPrecondition,
		},
		{
			name: "a dependent attachment among allowed ones is rejected",
			annotations: map[string]string{
				dependentVMKey: dependentPersist, otherVMKey: independentPersist,
			},
			backfillDone: true,
			wantCode:     codes.FailedPrecondition,
		},
		{
			name:         "rejection wins over an attachment without a mode",
			annotations:  map[string]string{dependentVMKey: dependentPersist, otherVMKey: ""},
			backfillDone: true,
			wantCode:     codes.FailedPrecondition,
		},
		{
			name:         "VKS node attachment is allowed",
			annotations:  map[string]string{dependentVMKey: dependentVKS},
			backfillDone: true,
			wantCode:     codes.OK,
		},
		{
			name:         "independent attachment is allowed",
			annotations:  map[string]string{dependentVMKey: independentPersist},
			backfillDone: true,
			wantCode:     codes.OK,
		},
		{
			name:         "no attachment is allowed",
			annotations:  nil,
			backfillDone: true,
			wantCode:     codes.OK,
		},
		{
			name:         "attachment without a mode is not available yet",
			annotations:  map[string]string{dependentVMKey: ""},
			backfillDone: true,
			wantCode:     codes.Unavailable,
		},
		{
			name:         "backfill not done and PVC not synced is not available yet",
			annotations:  nil,
			backfillDone: false,
			wantCode:     codes.Unavailable,
		},
		{
			name:         "backfill not done and PVC synced is allowed",
			annotations:  syncedAnnotation,
			backfillDone: false,
			wantCode:     codes.OK,
		},
		{
			name:         "backfill not done, PVC synced and dependent attachment is rejected",
			annotations:  merge(syncedAnnotation, map[string]string{dependentVMKey: dependentPersist}),
			backfillDone: false,
			wantCode:     codes.FailedPrecondition,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := newRVPVCClient(admissionObjects(tt.annotations)...)
			c := newAdmissionController(t, client, tt.backfillDone)

			err := admitSnapshot(c, admissionVSC)

			assert.Equal(t, tt.wantCode, status.Code(err), "err=%v", err)
			_, hasMarker := client.annotations(t)[markerKey]
			assert.Equal(t, tt.wantCode == codes.OK, hasMarker, "marker present")
			if tt.wantCode == codes.FailedPrecondition {
				assert.Contains(t, err.Error(), "independent disk mode")
				assert.Contains(t, err.Error(), "cns.vmware.com/usedby-", "names the blocking attachment")
			}
			if tt.wantCode != codes.OK {
				assert.Zero(t, client.patches, "nothing is written")
			}
		})
	}
}

func TestSnapshotAdmissionRejectionDoesNotNameAllowedAttachments(t *testing.T) {
	client := newRVPVCClient(admissionObjects(map[string]string{
		dependentVMKey: dependentPersist, otherVMKey: independentPersist, legacyKey: dependentVKS,
	})...)
	c := newAdmissionController(t, client, true)

	err := admitSnapshot(c, admissionVSC)

	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Contains(t, err.Error(), dependentVMKey)
	assert.NotContains(t, err.Error(), otherVMKey)
	assert.NotContains(t, err.Error(), legacyKey)
}

func TestSnapshotAdmissionMissingContentName(t *testing.T) {
	client := newRVPVCClient(admissionObjects(syncedAnnotation)...)
	c := newAdmissionController(t, client, true)

	err := admitSnapshot(c, "")

	assert.Equal(t, codes.Internal, status.Code(err), "err=%v", err)
	assert.Zero(t, client.patches)
}

func TestSnapshotAdmissionMarkerShortCut(t *testing.T) {
	// The marker is already there and a dependent attachment is present too: this is a retry of a snapshot
	// that was admitted before the attachment appeared, so it is neither checked nor written again.
	client := newRVPVCClient(admissionObjects(map[string]string{
		markerKey: "", dependentVMKey: dependentPersist,
	})...)
	c := newAdmissionController(t, client, false)

	err := admitSnapshot(c, admissionVSC)

	assert.NoError(t, err)
	assert.Zero(t, client.patches, "nothing is written")
}

func TestSnapshotAdmissionWritesOnlyItsMarker(t *testing.T) {
	client := newRVPVCClient(admissionObjects(map[string]string{
		"keep": "me", otherVMKey: independentPersist, attachintent.AttachStateSyncedKey: "true",
	})...)
	c := newAdmissionController(t, client, false)

	require.NoError(t, admitSnapshot(c, admissionVSC))

	assert.Equal(t, map[string]string{
		"keep": "me", otherVMKey: independentPersist, attachintent.AttachStateSyncedKey: "true", markerKey: "",
	}, client.annotations(t))
}

func TestSnapshotAdmissionPVCReplaced(t *testing.T) {
	client := newRVPVCClient(admissionObjects(syncedAnnotation)...)
	c := newAdmissionController(t, client, true)
	admission, err := c.beginSnapshotAdmission(context.Background(), snapshotRequest(admissionVSC), admissionVolumeID)
	require.NoError(t, err)
	// The PVC is deleted and created again under the same name before the marker is written.
	obj, err := client.Tracker().Get(pvcResource, admissionNS, admissionPVCName)
	require.NoError(t, err)
	replaced := obj.(*v1.PersistentVolumeClaim).DeepCopy()
	replaced.UID = "another-uid"
	require.NoError(t, client.Tracker().Update(pvcResource, replaced, admissionNS))

	err = admission.admit(context.Background(), client)

	assert.Equal(t, codes.Unavailable, status.Code(err), "err=%v", err)
	assert.NotContains(t, client.annotations(t), markerKey)
}

// An attach that writes its key between the snapshot's read and its write wins. The snapshot's write
// conflicts, the snapshot reads again, sees the key and is rejected with nothing written.
func TestSnapshotAdmissionRaceAttachFirst(t *testing.T) {
	client := newRVPVCClient(admissionObjects(syncedAnnotation)...)
	c := newAdmissionController(t, client, true)
	admission, err := c.beginSnapshotAdmission(context.Background(), snapshotRequest(admissionVSC), admissionVolumeID)
	require.NoError(t, err, "no attachment is visible at the first read")
	client.beforePatch = func(n int) {
		if n == 1 {
			client.writeAsOtherWriter(t, map[string]string{dependentVMKey: dependentPersist})
		}
	}

	err = admission.admit(context.Background(), client)

	assert.Equal(t, codes.FailedPrecondition, status.Code(err), "err=%v", err)
	assert.Equal(t, 1, client.patches, "only the conflicting write was attempted")
	assert.NotContains(t, client.annotations(t), markerKey)
}

// A snapshot that writes its marker first wins. An attach that reads the PVC afterwards sees the live
// marker, and a write that was conditional on the version before the marker conflicts.
func TestSnapshotAdmissionRaceSnapshotFirst(t *testing.T) {
	client := newRVPVCClient(admissionObjects(syncedAnnotation)...)
	c := newAdmissionController(t, client, true)
	before, err := client.CoreV1().PersistentVolumeClaims(admissionNS).Get(context.Background(),
		admissionPVCName, metav1.GetOptions{})
	require.NoError(t, err)

	require.NoError(t, admitSnapshot(c, admissionVSC))

	// The attach side read the PVC before the marker was written, and now writes conditional on that version.
	_, err = kubernetes.ConditionallyPatchPVCAnnotations(context.Background(), client, admissionNS,
		admissionPVCName, func(_ context.Context, pvc *v1.PersistentVolumeClaim) (kubernetes.PVCAnnotationPatch, error) {
			assert.Contains(t, pvc.Annotations, markerKey, "the re-read shows the live marker")
			assert.NotEqual(t, before.ResourceVersion, pvc.ResourceVersion)
			return kubernetes.PVCAnnotationPatch{}, nil
		})
	assert.NoError(t, err)
	patch := `{"metadata":{"resourceVersion":"` + before.ResourceVersion +
		`","annotations":{"` + dependentVMKey + `":"` + dependentPersist + `"}}}`
	_, err = client.CoreV1().PersistentVolumeClaims(admissionNS).Patch(context.Background(), admissionPVCName,
		types.MergePatchType, []byte(patch), metav1.PatchOptions{})
	assert.True(t, apierrors.IsConflict(err), "the attach write on the old version conflicts: %v", err)
	assert.NotContains(t, client.annotations(t), dependentVMKey)
}

func TestSnapshotAdmissionConflictsPersist(t *testing.T) {
	client := newRVPVCClient(admissionObjects(syncedAnnotation)...)
	c := newAdmissionController(t, client, true)
	admission, err := c.beginSnapshotAdmission(context.Background(), snapshotRequest(admissionVSC), admissionVolumeID)
	require.NoError(t, err)
	client.beforePatch = func(int) {
		client.writeAsOtherWriter(t, map[string]string{"unrelated": "change"})
	}

	err = admission.admit(context.Background(), client)

	assert.Equal(t, codes.Aborted, status.Code(err), "err=%v", err)
	assert.NotContains(t, client.annotations(t), markerKey)
}

func TestSnapshotAdmissionConflictsClear(t *testing.T) {
	client := newRVPVCClient(admissionObjects(syncedAnnotation)...)
	c := newAdmissionController(t, client, true)
	admission, err := c.beginSnapshotAdmission(context.Background(), snapshotRequest(admissionVSC), admissionVolumeID)
	require.NoError(t, err)
	client.beforePatch = func(n int) {
		if n == 1 {
			client.writeAsOtherWriter(t, map[string]string{"unrelated": "change"})
		}
	}

	err = admission.admit(context.Background(), client)

	assert.NoError(t, err)
	assert.Contains(t, client.annotations(t), markerKey)
	assert.Equal(t, "change", client.annotations(t)["unrelated"])
}
