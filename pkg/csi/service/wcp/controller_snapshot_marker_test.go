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
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	apitypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	k8stesting "k8s.io/client-go/testing"

	cnsvolume "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
)

// admittedSnapshot admits a snapshot on a PVC with the given annotations and returns its controller, client
// and admission, so a test can start from the state right after the marker was written.
func admittedSnapshot(t *testing.T, annotations map[string]string) (*controller, *rvPVCClient, *snapshotAdmission) {
	client := newRVPVCClient(admissionObjects(merge(syncedAnnotation, annotations))...)
	c := newAdmissionController(t, client, false)
	ctx := context.Background()
	admission, err := c.beginSnapshotAdmission(ctx, snapshotRequest(admissionVSC), admissionVolumeID)
	require.NoError(t, err)
	require.NoError(t, admission.admit(ctx, client))
	require.Contains(t, client.annotations(t), markerKey)
	return c, client, admission
}

// failPVCPatches makes every PVC patch fail with err until the returned function is called.
func failPVCPatches(client *rvPVCClient, err error) (restore func()) {
	failing := true
	client.PrependReactor("patch", "persistentvolumeclaims",
		func(k8stesting.Action) (bool, runtime.Object, error) {
			if failing {
				return true, nil, err
			}
			return false, nil, nil
		})
	return func() { failing = false }
}

func TestRemoveMarkerRemovesOnlyItsKey(t *testing.T) {
	c, client, admission := admittedSnapshot(t, map[string]string{"keep": "me", otherVMKey: independentPersist})

	require.NoError(t, admission.removeMarker(context.Background(), c.k8sClient))

	assert.Equal(t, map[string]string{
		"keep": "me", otherVMKey: independentPersist, "cns.vmware.com/attach-state-synced": "true",
	}, client.annotations(t))
}

func TestRemoveMarkerFailsThenSucceedsOnRetry(t *testing.T) {
	c, client, admission := admittedSnapshot(t, nil)
	restore := failPVCPatches(client, errors.New("api server unavailable"))

	err := admission.removeMarker(context.Background(), c.k8sClient)

	require.Error(t, err)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	assert.Contains(t, client.annotations(t), markerKey, "the marker stays until the removal succeeds")

	restore()
	require.NoError(t, admission.removeMarker(context.Background(), c.k8sClient))
	assert.NotContains(t, client.annotations(t), markerKey)
}

func TestRemoveMarkerAlreadyRemoved(t *testing.T) {
	c, client, admission := admittedSnapshot(t, nil)
	// The attach controller removed the marker as stale.
	require.NoError(t, admission.removeMarker(context.Background(), c.k8sClient))
	require.NotContains(t, client.annotations(t), markerKey)

	assert.NoError(t, admission.removeMarker(context.Background(), c.k8sClient))
}

func TestRemoveMarkerPVCGone(t *testing.T) {
	c, client, admission := admittedSnapshot(t, nil)
	failPVCPatches(client, apierrors.NewNotFound(pvcResource.GroupResource(), admissionPVCName))

	assert.NoError(t, admission.removeMarker(context.Background(), c.k8sClient))
}

func TestRemoveMarkerWithoutAdmission(t *testing.T) {
	client := newRVPVCClient(admissionObjects(nil)...)
	var admission *snapshotAdmission

	assert.NoError(t, admission.removeMarker(context.Background(), client))
	assert.Zero(t, client.patches, "protection off writes nothing")
}

func TestCnsSnapshotFailure(t *testing.T) {
	taskFailed := fmt.Errorf("%w: snapshot failed", cnsvolume.ErrTaskFailed)
	monitoring := fmt.Errorf("%w: lost the task", cnsvolume.ErrTaskMonitoring)
	deadline := fmt.Errorf("%w: %w", cnsvolume.ErrTaskMonitoring, context.DeadlineExceeded)

	tests := []struct {
		name           string
		cause          error
		failRemoval    bool
		wantCode       codes.Code
		wantMarkerLeft bool
	}{
		{name: "known failure removes the marker first", cause: taskFailed, wantCode: codes.Internal},
		{name: "known failure with a failed removal is not final", cause: taskFailed, failRemoval: true,
			wantCode: codes.Unavailable, wantMarkerLeft: true},
		{name: "lost task keeps the marker", cause: monitoring, wantCode: codes.Unavailable,
			wantMarkerLeft: true},
		{name: "deadline keeps the marker", cause: deadline, wantCode: codes.DeadlineExceeded,
			wantMarkerLeft: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, client, admission := admittedSnapshot(t, nil)
			if tt.failRemoval {
				failPVCPatches(client, errors.New("api server unavailable"))
			}

			err := c.cnsSnapshotFailure(context.Background(), true, admission, tt.cause, "cns failed: %v", tt.cause)

			assert.Equal(t, tt.wantCode, status.Code(err))
			if tt.wantMarkerLeft {
				assert.Contains(t, client.annotations(t), markerKey)
			} else {
				assert.NotContains(t, client.annotations(t), markerKey)
			}
		})
	}
}

func TestCnsSnapshotFailureProtectionOff(t *testing.T) {
	client := newRVPVCClient(admissionObjects(nil)...)
	c := &controller{k8sClient: client}
	cause := fmt.Errorf("%w: snapshot failed", cnsvolume.ErrTaskFailed)

	err := c.cnsSnapshotFailure(context.Background(), false, nil, cause, "cns failed: %v", cause)

	assert.Equal(t, codes.Internal, status.Code(err))
	assert.Zero(t, client.patches)
}

// ctxCheckingClient fails PVC patches whose context has ended, the way a real API client does, and records
// the deadline each patch was sent with. The client-go fake ignores the context.
type ctxCheckingClient struct {
	kubernetes.Interface
	deadlines *[]time.Time
}

func (c ctxCheckingClient) CoreV1() corev1client.CoreV1Interface {
	return ctxCheckingCoreV1{CoreV1Interface: c.Interface.CoreV1(), deadlines: c.deadlines}
}

type ctxCheckingCoreV1 struct {
	corev1client.CoreV1Interface
	deadlines *[]time.Time
}

func (c ctxCheckingCoreV1) PersistentVolumeClaims(namespace string) corev1client.PersistentVolumeClaimInterface {
	return ctxCheckingPVCs{
		PersistentVolumeClaimInterface: c.CoreV1Interface.PersistentVolumeClaims(namespace),
		deadlines:                      c.deadlines,
	}
}

type ctxCheckingPVCs struct {
	corev1client.PersistentVolumeClaimInterface
	deadlines *[]time.Time
}

func (p ctxCheckingPVCs) Patch(ctx context.Context, name string, pt apitypes.PatchType, data []byte,
	opts metav1.PatchOptions, subresources ...string) (*v1.PersistentVolumeClaim, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	deadline, _ := ctx.Deadline()
	*p.deadlines = append(*p.deadlines, deadline)
	return p.PersistentVolumeClaimInterface.Patch(ctx, name, pt, data, opts, subresources...)
}

func TestRemoveMarkerAfterRequestContextEnded(t *testing.T) {
	_, client, admission := admittedSnapshot(t, nil)
	var deadlines []time.Time
	k8sClient := ctxCheckingClient{Interface: client, deadlines: &deadlines}
	// The CreateSnapshot call hit its deadline: the marker must still come off.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	require.NoError(t, admission.removeMarker(ctx, k8sClient))

	assert.NotContains(t, client.annotations(t), markerKey)
	require.Len(t, deadlines, 1)
	assert.False(t, deadlines[0].IsZero(), "the detached patch must still be bounded")
	assert.WithinDuration(t, start.Add(markerRemoveTimeout), deadlines[0], 5*time.Second)
}
