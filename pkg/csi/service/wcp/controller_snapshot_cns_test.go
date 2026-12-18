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
	cnstypes "github.com/vmware/govmomi/cns/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"

	cnsvolume "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

func TestCreateSnapshotFailureCode(t *testing.T) {
	deadline := fmt.Errorf("%w: time out: %w", cnsvolume.ErrTaskMonitoring, context.DeadlineExceeded)
	canceled := fmt.Errorf("%w: canceled: %w", cnsvolume.ErrTaskMonitoring, context.Canceled)
	known := fmt.Errorf("outer: %w", fmt.Errorf("%w: disk is busy", cnsvolume.ErrTaskFailed))
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	tests := []struct {
		name         string
		ctx          context.Context
		protectionOn bool
		err          error
		want         codes.Code
	}{
		{"protection off keeps Internal for a timeout", context.Background(), false, deadline, codes.Internal},
		{"protection off keeps Internal for a known failure", context.Background(), false, known, codes.Internal},
		{"known CNS failure is final", context.Background(), true, known, codes.Internal},
		{"timeout from the task wait", context.Background(), true, deadline, codes.DeadlineExceeded},
		{"cancellation is not final", context.Background(), true, canceled, codes.Unavailable},
		{"unclassified error is not final", context.Background(), true, errors.New("boom"), codes.Unavailable},
		{"expired request context", expired, true, errors.New("boom"), codes.DeadlineExceeded},
		{"known failure wins over an expired context", expired, true, known, codes.Internal},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := logger.NewContextWithLogger(tc.ctx)
			assert.Equal(t, tc.want, createSnapshotFailureCode(ctx, tc.protectionOn, tc.err))
			err := createSnapshotCallError(ctx, tc.protectionOn, tc.err, "failed: %v", tc.err)
			assert.Equal(t, tc.want, status.Code(err))
		})
	}
}

// A step other than the CNS CreateSnapshot call is never final while protection is on, even when a failed CNS
// query task reports ErrTaskFailed.
func TestSnapshotStepFailureCode(t *testing.T) {
	deadline := fmt.Errorf("%w: time out: %w", cnsvolume.ErrTaskMonitoring, context.DeadlineExceeded)
	failedQueryTask := fmt.Errorf("outer: %w", fmt.Errorf("%w: query failed", cnsvolume.ErrTaskFailed))
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	tests := []struct {
		name         string
		ctx          context.Context
		protectionOn bool
		err          error
		want         codes.Code
	}{
		{"protection off keeps Internal", context.Background(), false, failedQueryTask, codes.Internal},
		{"failed query task is not final", context.Background(), true, failedQueryTask, codes.Unavailable},
		{"timeout from the task wait", context.Background(), true, deadline, codes.DeadlineExceeded},
		{"unclassified error is not final", context.Background(), true, errors.New("boom"), codes.Unavailable},
		{"expired request context", expired, true, failedQueryTask, codes.DeadlineExceeded},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := logger.NewContextWithLogger(tc.ctx)
			assert.Equal(t, tc.want, snapshotStepFailureCode(ctx, tc.protectionOn, tc.err))
			err := snapshotStepError(ctx, tc.protectionOn, tc.err, "failed: %v", tc.err)
			assert.Equal(t, tc.want, status.Code(err))
		})
	}
}

func TestSnapshotAdmissionIsAlreadyAdmitted(t *testing.T) {
	admission := &snapshotAdmission{markerKey: markerKey, pvc: &v1.PersistentVolumeClaim{}}
	assert.False(t, admission.isAlreadyAdmitted())

	admission.pvc.Annotations = map[string]string{markerKey: ""}
	assert.True(t, admission.isAlreadyAdmitted())

	admission.pvc.Annotations = map[string]string{attachMarkerOfOtherSnapshot: ""}
	assert.False(t, admission.isAlreadyAdmitted(), "another snapshot's marker is not this snapshot's")
}

const attachMarkerOfOtherSnapshot = "cns.vmware.com/snapshotting-snapcontent-other"

// failingQueryManager fails the snapshot query, which is the first CNS call of the limit check.
type failingQueryManager struct {
	cnsvolume.Manager
	err error
}

func (m *failingQueryManager) QuerySnapshots(_ context.Context, _ cnstypes.CnsSnapshotQueryFilter) (
	*cnstypes.CnsSnapshotQueryResult, error) {
	return nil, m.err
}

// A failed snapshot query must not be final while protection is on, even when the query task failed, because
// that says nothing about the snapshot.
func TestCheckSnapshotLimitQueryFailure(t *testing.T) {
	failedQueryTask := fmt.Errorf("%w: query failed", cnsvolume.ErrTaskFailed)
	for _, tc := range []struct {
		name         string
		protectionOn bool
		err          error
		want         codes.Code
	}{
		{"protection on", true, errors.New("CNS is down"), codes.Unavailable},
		{"protection on, failed query task", true, failedQueryTask, codes.Unavailable},
		{"protection off", false, errors.New("CNS is down"), codes.Internal},
		{"protection off, failed query task", false, failedQueryTask, codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := logger.NewContextWithLogger(context.Background())
			manager := &common.Manager{VolumeManager: &failingQueryManager{err: tc.err}}
			c := &controller{manager: manager}

			err := c.checkSnapshotLimit(ctx, admissionVolumeID, "snapshot-"+ownSnapshotUID, admissionNS, 3, tc.protectionOn)

			require.Error(t, err)
			assert.Equal(t, tc.want, status.Code(err))
		})
	}
}

// ownSnapshotUID is the VolumeSnapshot UID in the request name "snapshot-<uid>". With FCD transaction support it
// is also the CNS snapshot ID.
const ownSnapshotUID = "7f3a0c55-2c1e-4d6a-9b8e-0a1b2c3d4e5f"

// snapshotListManager returns snapshotIDs as the snapshots of every volume it is queried for.
type snapshotListManager struct {
	cnsvolume.Manager
	snapshotIDs []string
}

func (m *snapshotListManager) QuerySnapshots(_ context.Context, filter cnstypes.CnsSnapshotQueryFilter) (
	*cnstypes.CnsSnapshotQueryResult, error) {
	volumeID := filter.SnapshotQuerySpecs[0].VolumeId
	result := &cnstypes.CnsSnapshotQueryResult{}
	for _, id := range m.snapshotIDs {
		result.Entries = append(result.Entries, cnstypes.CnsSnapshotQueryResultEntry{
			Snapshot: cnstypes.CnsSnapshot{SnapshotId: cnstypes.CnsSnapshotId{Id: id}, VolumeId: volumeID},
		})
	}
	total := int64(len(m.snapshotIDs))
	result.Cursor = cnstypes.CnsCursor{Offset: total, TotalRecords: total}
	return result, nil
}

func (m *snapshotListManager) QueryAllVolume(_ context.Context, filter cnstypes.CnsQueryFilter,
	_ cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error) {
	result := &cnstypes.CnsQueryResult{}
	for _, id := range filter.VolumeIds {
		result.Volumes = append(result.Volumes, cnstypes.CnsVolume{
			VolumeId:             id,
			BackingObjectDetails: &cnstypes.CnsBlockBackingDetails{},
		})
	}
	return result, nil
}

// A retry whose snapshot already exists is not rejected by the limit, so a snapshot that succeeded but whose
// result was lost can still finish. Only a snapshot with this request's derived ID counts as its own.
func TestCheckSnapshotLimitOwnSnapshot(t *testing.T) {
	ownName := "snapshot-" + ownSnapshotUID
	for _, tc := range []struct {
		name         string
		snapshotName string
		snapshotIDs  []string
		wantErr      bool
	}{
		{"own snapshot at the limit", ownName, []string{"a", "b", ownSnapshotUID}, false},
		{"other snapshots at the limit", ownName, []string{"a", "b", "c"}, true},
		{"below the limit", ownName, []string{"a"}, false},
		{"name without the snapshot- prefix", ownSnapshotUID, []string{"a", "b", ownSnapshotUID}, true},
	} {
		for _, protectionOn := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, protection %t", tc.name, protectionOn), func(t *testing.T) {
				ctx := logger.NewContextWithLogger(context.Background())
				manager := &common.Manager{VolumeManager: &snapshotListManager{snapshotIDs: tc.snapshotIDs}}
				c := &controller{manager: manager}

				err := c.checkSnapshotLimit(ctx, admissionVolumeID, tc.snapshotName, admissionNS, 3, protectionOn)

				if tc.wantErr {
					assert.Equal(t, codes.FailedPrecondition, status.Code(err))
				} else {
					assert.NoError(t, err)
				}
			})
		}
	}
}

func TestDerivedCSISnapshotID(t *testing.T) {
	id, ok := derivedCSISnapshotID("vol-1", "snapshot-"+ownSnapshotUID)
	assert.True(t, ok)
	assert.Equal(t, "vol-1"+common.VSphereCSISnapshotIdDelimiter+ownSnapshotUID, id)

	_, ok = derivedCSISnapshotID("vol-1", ownSnapshotUID)
	assert.False(t, ok, "a name without the prefix has no derived ID")
	_, ok = derivedCSISnapshotID("vol-1", "snapshot-")
	assert.False(t, ok, "an empty derived ID is not a snapshot ID")
}
