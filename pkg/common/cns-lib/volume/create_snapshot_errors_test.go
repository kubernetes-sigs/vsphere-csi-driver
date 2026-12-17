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

package volume

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/cns"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/vim25/soap"
	vim25types "github.com/vmware/govmomi/vim25/types"

	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeoperationrequest"
)

const (
	errSnapVolumeID    = "vol-1"
	errSnapRequestName = "snapshot-0b1c2d3e"
	errSnapInstance    = errSnapRequestName + "-" + errSnapVolumeID
)

// stubInvokeCNSCreateSnapshot replaces the CNS call that starts the CreateSnapshot task. It returns a task
// when invokeErr is nil, and counts the calls.
func stubInvokeCNSCreateSnapshot(t *testing.T, invokeErr error) *int {
	t.Helper()
	calls := 0
	saved := invokeCNSCreateSnapshot
	invokeCNSCreateSnapshot = func(_ context.Context, _ *cnsvsphere.VirtualCenter, _ *cns.Client, _ string, _ string,
		_ string) (*object.Task, error) {
		calls++
		if invokeErr != nil {
			return nil, invokeErr
		}
		return object.NewTask(nil, vim25types.ManagedObjectReference{Type: "Task", Value: "task-1"}), nil
	}
	t.Cleanup(func() { invokeCNSCreateSnapshot = saved })
	return &calls
}

func newCreateSnapshotErrorsManager(store *fakeOperationStore, listView ListViewIf) *defaultManager {
	return newDeleteVolumeTestManagerWithListView(store, listView)
}

func pendingSnapshotRecord() *cnsvolumeoperationrequest.VolumeOperationRequestDetails {
	return &cnsvolumeoperationrequest.VolumeOperationRequestDetails{
		Name:     errSnapInstance,
		VolumeID: errSnapVolumeID,
		OperationDetails: &cnsvolumeoperationrequest.OperationDetails{
			TaskStatus: taskInvocationStatusInProgress,
			TaskID:     "task-1",
		},
	}
}

// createSnapshotPaths runs the same scenario on both CreateSnapshot paths that talk to CNS.
func createSnapshotPaths() map[string]func(ctx context.Context, m *defaultManager) error {
	return map[string]func(ctx context.Context, m *defaultManager) error{
		"fallback": func(ctx context.Context, m *defaultManager) error {
			_, err := m.createSnapshotWithImprovedIdempotencyCheck(ctx, m.vc(), nil, errSnapVolumeID, errSnapRequestName, nil)
			return err
		},
		"transaction": func(ctx context.Context, m *defaultManager) error {
			_, _, err := m.createSnapshotWithTransaction(ctx, m.vc(), nil, errSnapVolumeID, errSnapRequestName, nil)
			return err
		},
	}
}

// A CNS task that failed for good must be reported as such, so that the caller may end the request.
func TestCreateSnapshotKnownFailureIsTerminal(t *testing.T) {
	for name, create := range createSnapshotPaths() {
		t.Run(name, func(t *testing.T) {
			ctx := logger.NewContextWithLogger(context.Background())
			stubInvokeCNSCreateSnapshot(t, nil)
			m := newCreateSnapshotErrorsManager(newFakeOperationStore(),
				&fakeListView{addTaskErr: fmt.Errorf("%w: disk is busy", ErrTaskFailed)})

			err := create(ctx, m)

			require.ErrorIs(t, err, ErrTaskFailed)
			assert.NotErrorIs(t, err, ErrTaskMonitoring)
		})
	}
}

// A task that can no longer be observed may still be running, so it must not look like a failed one.
func TestCreateSnapshotTaskMonitoringErrorKeepsTaskRunning(t *testing.T) {
	for name, create := range createSnapshotPaths() {
		t.Run(name, func(t *testing.T) {
			ctx := logger.NewContextWithLogger(context.Background())
			stubInvokeCNSCreateSnapshot(t, nil)
			m := newCreateSnapshotErrorsManager(newFakeOperationStore(),
				&fakeListView{addTaskErr: fmt.Errorf("%w: listview reset", ErrTaskMonitoring)})

			err := create(ctx, m)

			require.ErrorIs(t, err, ErrTaskMonitoring)
			assert.NotErrorIs(t, err, ErrTaskFailed)
		})
	}
}

// The request context reaches the task wait: when its deadline passes, the error says the task may still run
// and carries the deadline, which is what makes the caller return DeadlineExceeded.
func TestCreateSnapshotRequestDeadlineReachesTaskWait(t *testing.T) {
	for name, create := range createSnapshotPaths() {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(logger.NewContextWithLogger(context.Background()), time.Millisecond)
			defer cancel()
			stubInvokeCNSCreateSnapshot(t, nil)
			// The listview accepts the task and never delivers a result.
			m := newCreateSnapshotErrorsManager(newFakeOperationStore(), &fakeListView{})

			err := create(ctx, m)

			require.ErrorIs(t, err, ErrTaskMonitoring)
			assert.ErrorIs(t, err, context.DeadlineExceeded)
			assert.NotErrorIs(t, err, ErrTaskFailed)
		})
	}
}

// A task that an earlier attempt left pending is resumed, not started again, and a timeout while waiting on
// it must say that the task may still run.
func TestCreateSnapshotPendingTaskTimeoutKeepsTaskRunning(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	calls := stubInvokeCNSCreateSnapshot(t, nil)
	store := newFakeOperationStore()
	store.records[errSnapInstance] = pendingSnapshotRecord()
	m := newCreateSnapshotErrorsManager(store, &fakeListView{
		addTaskErr: fmt.Errorf("%w: time out: %w", ErrTaskMonitoring, context.DeadlineExceeded)})

	_, err := m.createSnapshotWithImprovedIdempotencyCheck(ctx, m.vc(), nil, errSnapVolumeID, errSnapRequestName, nil)

	require.ErrorIs(t, err, ErrTaskMonitoring)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Zero(t, *calls, "the pending task is resumed, no new task is started")
}

// A snapshot that CNS created but could not finish is a terminal result, and it must not start another task.
func TestCreateSnapshotPartiallyFailedRecordIsTerminal(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	calls := stubInvokeCNSCreateSnapshot(t, nil)
	store := newFakeOperationStore()
	store.records[errSnapInstance] = &cnsvolumeoperationrequest.VolumeOperationRequestDetails{
		Name:       errSnapInstance,
		VolumeID:   errSnapVolumeID,
		SnapshotID: "snap-1",
		OperationDetails: &cnsvolumeoperationrequest.OperationDetails{
			TaskStatus: taskInvocationStatusPartiallyFailed,
		},
	}
	m := newCreateSnapshotErrorsManager(store, &fakeListView{})

	_, err := m.createSnapshotWithImprovedIdempotencyCheck(ctx, m.vc(), nil, errSnapVolumeID, errSnapRequestName, nil)

	require.ErrorIs(t, err, ErrTaskFailed)
	assert.Zero(t, *calls)
}

// When CNS does not even accept the request, no task exists, and nothing says that one may still run.
func TestCreateSnapshotInvokeFailureHasNoTaskOutcome(t *testing.T) {
	for name, create := range createSnapshotPaths() {
		t.Run(name, func(t *testing.T) {
			ctx := logger.NewContextWithLogger(context.Background())
			stubInvokeCNSCreateSnapshot(t, errors.New("CNS is down"))
			m := newCreateSnapshotErrorsManager(newFakeOperationStore(), &fakeListView{})

			err := create(ctx, m)

			require.Error(t, err)
			assert.NotErrorIs(t, err, ErrTaskFailed)
			assert.NotErrorIs(t, err, ErrTaskMonitoring)
		})
	}
}

// The outer error added by CreateSnapshot keeps the task outcome visible.
func TestWrapCreateSnapshotErrorKeepsCause(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	cause := fmt.Errorf("%w: %w", ErrTaskMonitoring, context.DeadlineExceeded)

	err := wrapCreateSnapshotError(ctx, cause, "failed to create snapshot on %q", "vol-1")

	require.ErrorIs(t, err, ErrTaskMonitoring)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Contains(t, err.Error(), `failed to create snapshot on "vol-1"`)
}

// stubLookupCreatedSnapshot replaces the CNS lookup that runs when the CreateSnapshot task is gone from vCenter.
func stubLookupCreatedSnapshot(t *testing.T, snapshot *cnstypes.CnsSnapshot, found bool, err error) {
	t.Helper()
	saved := lookupCreatedSnapshot
	lookupCreatedSnapshot = func(_ context.Context, _ *defaultManager, _ *cnsvsphere.VirtualCenter, _ string,
		_ string) (*cnstypes.CnsSnapshot, bool, error) {
		return snapshot, found, err
	}
	t.Cleanup(func() { lookupCreatedSnapshot = saved })
}

// taskNotFoundListView reports that vCenter no longer has the CreateSnapshot task.
func taskNotFoundListView() *fakeListView {
	fault := &soap.Fault{}
	fault.Detail.Fault = vim25types.ManagedObjectNotFound{
		Obj: vim25types.ManagedObjectReference{Type: "Task", Value: "task-1"}}
	return &fakeListView{addTaskErr: soap.WrapSoapFault(fault)}
}

// When the task is gone and the lookup fails, whether the snapshot exists is unknown. The failure must not
// look terminal, even when the failed lookup task itself reports ErrTaskFailed, and the record must stay
// pending so that a retry looks again instead of starting another task.
func TestCreateSnapshotTaskNotFoundLookupFailureKeepsTaskPending(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	calls := stubInvokeCNSCreateSnapshot(t, nil)
	stubLookupCreatedSnapshot(t, nil, false, fmt.Errorf("%w: query failed", ErrTaskFailed))
	store := newFakeOperationStore()
	store.records[errSnapInstance] = pendingSnapshotRecord()
	m := newCreateSnapshotErrorsManager(store, taskNotFoundListView())

	_, err := m.createSnapshotWithImprovedIdempotencyCheck(ctx, m.vc(), nil, errSnapVolumeID, errSnapRequestName, nil)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "could not be looked up in CNS")
	assert.NotErrorIs(t, err, ErrTaskFailed)
	assert.NotErrorIs(t, err, ErrTaskMonitoring)
	assert.Zero(t, *calls, "the pending task is resumed, no new task is started")
	assert.Equal(t, taskInvocationStatusInProgress, store.records[errSnapInstance].OperationDetails.TaskStatus)
}

// When the task is gone and CNS answers that the snapshot is not there, the task is known to have failed.
func TestCreateSnapshotTaskNotFoundSnapshotAbsentIsTerminal(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	stubInvokeCNSCreateSnapshot(t, nil)
	stubLookupCreatedSnapshot(t, nil, false, nil)
	store := newFakeOperationStore()
	store.records[errSnapInstance] = pendingSnapshotRecord()
	m := newCreateSnapshotErrorsManager(store, taskNotFoundListView())

	_, err := m.createSnapshotWithImprovedIdempotencyCheck(ctx, m.vc(), nil, errSnapVolumeID, errSnapRequestName, nil)

	require.ErrorIs(t, err, ErrTaskFailed)
	assert.Equal(t, taskInvocationStatusError, store.records[errSnapInstance].OperationDetails.TaskStatus)
}

// A lookup whose CNS query fails returns the error instead of reporting the snapshot as absent.
func TestQueryCreatedSnapshotByNameQueryFailure(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	m := newCreateSnapshotErrorsManager(newFakeOperationStore(), &fakeListView{})

	// No vCenter makes the query fail before it reaches CNS.
	snapshot, found, err := queryCreatedSnapshotByName(ctx, m, nil, errSnapVolumeID, errSnapInstance)

	require.Error(t, err)
	assert.False(t, found)
	assert.Nil(t, snapshot)
}
