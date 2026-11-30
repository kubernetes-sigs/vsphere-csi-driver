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

package cnsregistervolume

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cnstypes "github.com/vmware/govmomi/cns/types"
	vim25types "github.com/vmware/govmomi/vim25/types"
	apitypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	cnsregistervolumev1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsregistervolume/v1alpha1"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/conditions"
)

// fakeListView records registrations and lets a test deliver a task result the
// same way the real listview's WaitForUpdates loop would.
type fakeListView struct {
	mu        sync.Mutex
	channels  map[string]chan volumes.TaskResult
	removed   []string
	marked    []string
	addErr    error
	removeErr error
	addCalls  int

	// removeBlock, when set before the first watch, stalls RemoveTask until
	// it is closed.
	removeBlock chan struct{}
}

func newFakeListView() *fakeListView {
	return &fakeListView{channels: make(map[string]chan volumes.TaskResult)}
}

func (f *fakeListView) AddTask(ctx context.Context, taskMoRef vim25types.ManagedObjectReference,
	ch chan volumes.TaskResult) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.addCalls++
	if f.addErr != nil {
		return f.addErr
	}
	f.channels[taskMoRef.Value] = ch
	return nil
}

func (f *fakeListView) RemoveTask(ctx context.Context, taskMoRef vim25types.ManagedObjectReference) error {
	if f.removeBlock != nil {
		<-f.removeBlock
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removed = append(f.removed, taskMoRef.Value)
	return f.removeErr
}

func (f *fakeListView) MarkTaskForDeletion(ctx context.Context,
	taskMoRef vim25types.ManagedObjectReference) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.marked = append(f.marked, taskMoRef.Value)
	return nil
}

func (f *fakeListView) ResetVirtualCenter(ctx context.Context, vc *cnsvsphere.VirtualCenter) {}
func (f *fakeListView) IsListViewReady() bool                                                { return true }
func (f *fakeListView) SetListViewNotReady(ctx context.Context)                              {}

// deliver pushes a result onto a registered task's channel, imitating
// processTaskUpdate.
func (f *fakeListView) deliver(t *testing.T, taskID string, result volumes.TaskResult) {
	t.Helper()
	f.mu.Lock()
	ch, ok := f.channels[taskID]
	f.mu.Unlock()
	require.True(t, ok, "task %s was never registered with the listview", taskID)
	ch <- result
}

func (f *fakeListView) removedTasks() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string{}, f.removed...)
}

func taskRef(id string) vim25types.ManagedObjectReference {
	return vim25types.ManagedObjectReference{Type: "Task", Value: id}
}

func crKey(name string) apitypes.NamespacedName {
	return apitypes.NamespacedName{Name: name, Namespace: "test-ns"}
}

// waitFor polls cond until it holds or the deadline passes. Used instead of a
// fixed sleep so the tests do not depend on goroutine scheduling speed.
func waitFor(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", msg)
}

// TestTrackerDoesNotBlockCaller is the whole point of the type: registering a
// task must return immediately rather than waiting for the task to finish, so
// the reconciler worker is released.
func TestTrackerDoesNotBlockCaller(t *testing.T) {
	lv := newFakeListView()
	tracker := newCnsTaskTracker(lv, nil, make(chan event.GenericEvent, 10), 40)

	done := make(chan struct{})
	go func() {
		defer close(done)
		assert.NoError(t, tracker.watch(context.Background(), crKey("cr-1"), taskRef("task-1"), "vol-1"))
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("watch blocked waiting for the task; the reconciler worker would be held")
	}

	// The task has not completed, so there is no outcome yet and the check for
	// one must not make any call.
	_, ok := tracker.outcome("task-1")
	assert.False(t, ok, "a running task must not report an outcome")
	assert.True(t, tracker.isWatching("task-1"))
}

// TestTrackerRecordsResultAndWakesCR verifies the push path end to end: the
// listview delivers, the tracker decodes and stores, and the CR is woken.
func TestTrackerRecordsResultAndWakesCR(t *testing.T) {
	lv := newFakeListView()
	events := make(chan event.GenericEvent, 10)
	tracker := newCnsTaskTracker(lv, nil, events, 40)

	require.NoError(t, tracker.watch(context.Background(), crKey("cr-1"), taskRef("task-1"), "vol-1"))

	// A session-style failure: TaskInfo nil with an error.
	lv.deliver(t, "task-1", volumes.TaskResult{TaskInfo: nil, Err: errors.New("vc session lost")})

	waitFor(t, func() bool {
		_, ok := tracker.outcome("task-1")
		return ok
	}, "the task outcome to be recorded")

	out, ok := tracker.outcome("task-1")
	require.True(t, ok)
	assert.Equal(t, volumes.CreateVolumeTaskUnknown, out.state)

	select {
	case ev := <-events:
		assert.Equal(t, "cr-1", ev.Object.GetName())
		assert.Equal(t, "test-ns", ev.Object.GetNamespace())
	case <-time.After(2 * time.Second):
		t.Fatal("the CR was never woken after its task completed")
	}
}

// TestTrackerNeverReportsUnknownAsFailed guards the rule that a lost vCenter
// session is not a failed task. If this regressed, a transient blip would send
// every in-flight CR back to resubmit a second CreateVolume against a disk
// whose first task is still running.
func TestTrackerNeverReportsUnknownAsFailed(t *testing.T) {
	lv := newFakeListView()
	tracker := newCnsTaskTracker(lv, nil, make(chan event.GenericEvent, 10), 40)

	require.NoError(t, tracker.watch(context.Background(), crKey("cr-1"), taskRef("task-1"), "vol-1"))
	// This is exactly what reportErrorOnAllPendingTasks pushes to every pending
	// task when the listview loses its session.
	lv.deliver(t, "task-1", volumes.TaskResult{TaskInfo: nil, Err: errors.New("connection reset")})

	waitFor(t, func() bool { _, ok := tracker.outcome("task-1"); return ok }, "outcome")
	out, _ := tracker.outcome("task-1")
	assert.Equal(t, volumes.CreateVolumeTaskUnknown, out.state)
	assert.NotEqual(t, volumes.CreateVolumeTaskFailed, out.state,
		"a transport failure must never be reported as a failed CNS task")
}

// TestTrackerRemovesTaskOnlyAfterResult verifies the ordering the listview
// requires: processTaskUpdate drops updates for unregistered tasks, so the
// registration must outlive the wait.
func TestTrackerRemovesTaskOnlyAfterResult(t *testing.T) {
	lv := newFakeListView()
	tracker := newCnsTaskTracker(lv, nil, make(chan event.GenericEvent, 10), 40)

	require.NoError(t, tracker.watch(context.Background(), crKey("cr-1"), taskRef("task-1"), "vol-1"))
	assert.Empty(t, lv.removedTasks(), "the task must stay registered while it is running")

	lv.deliver(t, "task-1", volumes.TaskResult{TaskInfo: nil, Err: errors.New("done")})
	waitFor(t, func() bool { return len(lv.removedTasks()) == 1 }, "the task to be removed after its result")
	assert.Equal(t, []string{"task-1"}, lv.removedTasks())
}

// TestTrackerWatchIsIdempotent verifies a repeated reconcile cannot start a
// second watcher, which would race two goroutines on one result.
func TestTrackerWatchIsIdempotent(t *testing.T) {
	lv := newFakeListView()
	tracker := newCnsTaskTracker(lv, nil, make(chan event.GenericEvent, 10), 40)

	for i := 0; i < 5; i++ {
		require.NoError(t, tracker.watch(context.Background(), crKey("cr-1"), taskRef("task-1"), "vol-1"))
	}

	lv.mu.Lock()
	calls := lv.addCalls
	lv.mu.Unlock()
	assert.Equal(t, 1, calls, "the task must be registered with the listview exactly once")
}

// TestTrackerWatchReleasesWatchFlagOnAddFailure verifies that a listview that
// rejects the task does not leave the tracker believing it is being watched,
// which would wedge the CR forever.
func TestTrackerWatchReleasesWatchFlagOnAddFailure(t *testing.T) {
	lv := newFakeListView()
	lv.addErr = errors.New("listview not ready")
	tracker := newCnsTaskTracker(lv, nil, make(chan event.GenericEvent, 10), 40)

	err := tracker.watch(context.Background(), crKey("cr-1"), taskRef("task-1"), "vol-1")
	assert.Error(t, err)
	assert.False(t, tracker.isWatching("task-1"),
		"a failed registration must not leave the task marked as watched")
}

// TestTrackerCapLimitsInFlightTasks verifies the replacement for the implicit
// throttle the 40 blocking workers provide today.
func TestTrackerCapLimitsInFlightTasks(t *testing.T) {
	tracker := newCnsTaskTracker(newFakeListView(), nil, make(chan event.GenericEvent, 10), 3)

	assert.True(t, tracker.tryAcquireSlot(crKey("cr-1")))
	assert.True(t, tracker.tryAcquireSlot(crKey("cr-2")))
	assert.True(t, tracker.tryAcquireSlot(crKey("cr-3")))
	assert.False(t, tracker.tryAcquireSlot(crKey("cr-4")), "the cap must be enforced")
	assert.Equal(t, 3, tracker.inFlight())

	// Releasing one admits the next.
	tracker.releaseSlot(crKey("cr-2"))
	assert.Equal(t, 2, tracker.inFlight())
	assert.True(t, tracker.tryAcquireSlot(crKey("cr-4")))
}

// TestTrackerSlotIsPerCRNotPerCall verifies a CR reconciled repeatedly reuses
// its slot instead of consuming the cap.
func TestTrackerSlotIsPerCRNotPerCall(t *testing.T) {
	tracker := newCnsTaskTracker(newFakeListView(), nil, make(chan event.GenericEvent, 10), 2)

	for i := 0; i < 10; i++ {
		assert.True(t, tracker.tryAcquireSlot(crKey("cr-1")))
	}
	assert.Equal(t, 1, tracker.inFlight(), "one CR must never hold more than one slot")
	assert.True(t, tracker.tryAcquireSlot(crKey("cr-2")))
	assert.False(t, tracker.tryAcquireSlot(crKey("cr-3")))
}

// TestTrackerForgetFreesSlotAndResult verifies the reconciler can consume an
// outcome and return the capacity.
func TestTrackerForgetFreesSlotAndResult(t *testing.T) {
	lv := newFakeListView()
	tracker := newCnsTaskTracker(lv, nil, make(chan event.GenericEvent, 10), 2)

	require.NoError(t, tracker.watch(context.Background(), crKey("cr-1"), taskRef("task-1"), "vol-1"))
	lv.deliver(t, "task-1", volumes.TaskResult{TaskInfo: nil, Err: errors.New("done")})
	waitFor(t, func() bool { _, ok := tracker.outcome("task-1"); return ok }, "outcome")

	assert.Equal(t, 1, tracker.inFlight())
	tracker.forget(crKey("cr-1"), "task-1")

	_, ok := tracker.outcome("task-1")
	assert.False(t, ok, "a consumed outcome must be dropped")
	assert.Equal(t, 0, tracker.inFlight(), "forget must release the capacity slot")
}

// TestTrackerDropsResultForReleasedCR verifies a result arriving after the CR
// released its slot is not retained where nothing will consume it.
func TestTrackerDropsResultForReleasedCR(t *testing.T) {
	lv := newFakeListView()
	tracker := newCnsTaskTracker(lv, nil, make(chan event.GenericEvent, 10), 2)

	require.NoError(t, tracker.watch(context.Background(), crKey("cr-1"), taskRef("task-1"), "vol-1"))
	tracker.releaseCR(crKey("cr-1"))
	assert.Equal(t, 0, tracker.inFlight())

	lv.deliver(t, "task-1", volumes.TaskResult{TaskInfo: nil, Err: errors.New("done")})
	waitFor(t, func() bool { return !tracker.isWatching("task-1") }, "the watch to finish")
	_, ok := tracker.outcome("task-1")
	assert.False(t, ok, "a result for a released CR must be dropped")
}

// TestTrackerConcurrentWatchersAreSafe exercises the tracker the way a burst
// would, to catch lock misuse under -race.
func TestTrackerConcurrentWatchersAreSafe(t *testing.T) {
	lv := newFakeListView()
	tracker := newCnsTaskTracker(lv, nil, make(chan event.GenericEvent, 200), 100)

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			cr := crKey("cr-" + string(rune('a'+i%26)) + string(rune('0'+i/26)))
			id := "task-" + string(rune('a'+i%26)) + string(rune('0'+i/26))
			if tracker.tryAcquireSlot(cr) {
				_ = tracker.watch(context.Background(), cr, taskRef(id), "vol")
			}
		}(i)
	}
	wg.Wait()
	assert.LessOrEqual(t, tracker.inFlight(), 100)
}

// seedOutcome injects a completed task outcome. Same package, so tests can
// stage a result without driving a real listview.
func seedOutcome(tr *cnsTaskTracker, taskID string, out *cnsTaskOutcome) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.results[taskID] = out
}

// fakeCnsTaskID is the task reference handed out by wireAsyncCnsTaskSuccess.
const fakeCnsTaskID = "task-fake-0001"

// wireAsyncCnsTaskSuccess makes the async CNS path resolve through the test's
// own mock volume manager instead of a real vCenter.
//
// Registration is now a multi-pass flow: one reconcile submits the CNS task and
// releases the worker, a later one picks up the result. This helper keeps the
// existing mockVolumeManager.createVolumeFunc as the source of truth for what
// CNS "returns" -- it calls that mock at submit time and stages the result for
// the next pass -- so tests keep asserting on their own fixtures rather than on
// anything invented here.
//
// Returns a restore function; call it with defer.
func wireAsyncCnsTaskSuccess(r *ReconcileCnsRegisterVolume) func() {
	r.taskTracker = newCnsTaskTracker(newFakeListView(), nil,
		make(chan event.GenericEvent, 16), 40)

	orig := submitCreateVolumeTaskFn
	submitCreateVolumeTaskFn = func(ctx context.Context, vc *cnsvsphere.VirtualCenter,
		spec *cnstypes.CnsVolumeCreateSpec) (vim25types.ManagedObjectReference, string, error) {
		volInfo, faultType, err := r.volumeManager.CreateVolume(ctx, spec, nil)
		if err != nil {
			return vim25types.ManagedObjectReference{}, faultType, err
		}
		seedOutcome(r.taskTracker, fakeCnsTaskID, &cnsTaskOutcome{
			state:   volumes.CreateVolumeTaskSucceeded,
			volInfo: volInfo,
		})
		return taskRef(fakeCnsTaskID), "", nil
	}
	return func() { submitCreateVolumeTaskFn = orig }
}

// reconcileUntilSettled consumes the fake task's completion, then returns at
// the first external wait (binding, VSLM, quota, etc.). Those waits need a test
// state change, not a tight retry loop that fills the fake event recorder.
func reconcileUntilSettled(ctx context.Context, r *ReconcileCnsRegisterVolume,
	req reconcile.Request) (reconcile.Result, error) {
	var (
		result reconcile.Result
		err    error
	)
	for i := 0; i < 12; i++ {
		result, err = r.Reconcile(ctx, req)
		if err != nil || result.RequeueAfter == 0 {
			return result, err
		}
		current := &cnsregistervolumev1alpha1.CnsRegisterVolume{}
		if getErr := r.client.Get(ctx, req.NamespacedName, current); getErr != nil {
			return result, getErr
		}
		if current.Status.CnsTaskID == "" {
			return result, nil
		}
	}
	return result, err
}

// The listview can lose a completion for good. The watcher must not wait on it
// forever: on expiry it publishes Unknown, which makes the reconciler read the
// task directly, and frees the subscription.
func TestTrackerBoundsTheWaitForAResult(t *testing.T) {
	lv := newFakeListView()
	events := make(chan event.GenericEvent, 10)
	tracker := newCnsTaskTracker(lv, nil, events, 40)
	tracker.watchTimeout = 10 * time.Millisecond

	require.NoError(t, tracker.watch(context.Background(), crKey("cr-1"), taskRef("task-1"), "vol-1"))
	// No result is ever delivered.
	waitFor(t, func() bool { _, ok := tracker.outcome("task-1"); return ok }, "an outcome after the wait expired")
	out, _ := tracker.outcome("task-1")
	assert.Equal(t, volumes.CreateVolumeTaskUnknown, out.state, "an expired wait concludes nothing about the task")
	assert.Len(t, events, 1, "the CR is woken to resolve the task")
	waitFor(t, func() bool { return !tracker.isWatching("task-1") }, "the subscription to be removed")
	assert.Equal(t, 1, tracker.inFlight(), "the task may still be running, so its slot is kept")
}

// When removing a subscription fails, the listview removes it later by task
// reference, which would take a replacement subscription with it. The task must
// therefore not be subscribed to again; it is read directly until the CR is done.
func TestTrackerDoesNotResubscribeAfterFailedRemoval(t *testing.T) {
	lv := newFakeListView()
	lv.removeErr = errors.New("listview not ready")
	tracker := newCnsTaskTracker(lv, nil, make(chan event.GenericEvent, 10), 40)
	ctx := context.Background()

	require.NoError(t, tracker.watch(ctx, crKey("cr-1"), taskRef("task-1"), "vol-1"))
	lv.deliver(t, "task-1", volumes.TaskResult{TaskInfo: nil, Err: errors.New("session lost")})
	waitFor(t, func() bool {
		lv.mu.Lock()
		defer lv.mu.Unlock()
		return len(lv.marked) == 1
	}, "the task to be marked for deferred removal")

	tracker.forgetResult("task-1") // the reconciler consumes the Unknown outcome
	assert.True(t, tracker.isRetiring("task-1"), "the task stays on direct reads")
	require.NoError(t, tracker.watch(ctx, crKey("cr-1"), taskRef("task-1"), "vol-1"))
	lv.mu.Lock()
	addCalls := lv.addCalls
	lv.mu.Unlock()
	assert.Equal(t, 1, addCalls, "no replacement subscription may be created")

	tracker.forget(crKey("cr-1"), "task-1") // the task has been resolved
	assert.False(t, tracker.isRetiring("task-1"))
	assert.False(t, tracker.isWatching("task-1"))
}

// Slot accounting: a finished task frees its capacity, and task failures are
// recorded and backed off.

// TestTerminalOutcomeFreesCapacityBeforeConsumption is the first half of the
// fix: a slot stops counting against the cap as soon as CNS is done with the
// task, not when the owning CR's next reconcile gets around to it. That gap is
// what kept every slot busy while vCenter sat idle.
func TestTerminalOutcomeFreesCapacityBeforeConsumption(t *testing.T) {
	tracker := newCnsTaskTracker(newFakeListView(), nil, make(chan event.GenericEvent, 10), 1)
	require.True(t, tracker.tryAcquireSlot(crKey("cr-1")))
	tracker.mu.Lock()
	tracker.slots[crKey("cr-1")] = "task-1"
	tracker.mu.Unlock()
	require.False(t, tracker.tryAcquireSlot(crKey("cr-2")), "the cap is full while task-1 runs")

	seedOutcome(tracker, "task-1", &cnsTaskOutcome{state: volumes.CreateVolumeTaskSucceeded})

	assert.Equal(t, 0, tracker.inFlight(), "a finished task is no longer load on vCenter")
	assert.True(t, tracker.tryAcquireSlot(crKey("cr-2")), "the next CR gets the capacity at once")
	tracker.mu.Lock()
	assert.Equal(t, "task-1", tracker.slots[crKey("cr-1")],
		"cr-1 keeps its task reference until it consumes the result")
	tracker.mu.Unlock()
}

// TestUnknownOutcomeKeepsCapacity: Unknown means the task may still be running,
// so its slot must keep counting.
func TestUnknownOutcomeKeepsCapacity(t *testing.T) {
	lv := newFakeListView()
	tracker := newCnsTaskTracker(lv, nil, make(chan event.GenericEvent, 10), 1)
	require.NoError(t, tracker.watch(context.Background(), crKey("cr-1"), taskRef("task-1"), "vol-1"))
	lv.deliver(t, "task-1", volumes.TaskResult{Err: fmt.Errorf("%w: connection reset", volumes.ErrTaskMonitoring)})
	waitFor(t, func() bool { _, ok := tracker.outcome("task-1"); return ok }, "outcome")

	out, _ := tracker.outcome("task-1")
	require.Equal(t, volumes.CreateVolumeTaskUnknown, out.state)
	assert.Equal(t, 1, tracker.inFlight())
	assert.False(t, tracker.tryAcquireSlot(crKey("cr-2")))
}

// TestListViewTaskFailureIsFailed: when vCenter reports the task in the error
// state the listview sends ErrTaskFailed with no TaskInfo. That is a real
// failure, unlike the ErrTaskMonitoring the listview sends for a lost session,
// and is recorded as Failed rather than re-read as Unknown.
func TestListViewTaskFailureIsFailed(t *testing.T) {
	lv := newFakeListView()
	events := make(chan event.GenericEvent, 10)
	tracker := newCnsTaskTracker(lv, nil, events, 1)
	require.NoError(t, tracker.watch(context.Background(), crKey("cr-1"), taskRef("task-1"), "vol-1"))
	lv.deliver(t, "task-1", volumes.TaskResult{
		Err: fmt.Errorf("%w: The operation is not allowed in the current state. (vim.fault.InvalidState)",
			volumes.ErrTaskFailed)})
	waitFor(t, func() bool { _, ok := tracker.outcome("task-1"); return ok }, "outcome")

	out, _ := tracker.outcome("task-1")
	assert.Equal(t, volumes.CreateVolumeTaskFailed, out.state)
	assert.ErrorIs(t, out.err, volumes.ErrTaskFailed)
	assert.Equal(t, 0, tracker.inFlight(), "a failed task frees its slot")
}

// TestWaitingCRPollsForASlot: a CR refused a slot is told why and tries again
// after cnsSlotRetryInterval. Nothing has been sent to CNS.
func TestWaitingCRPollsForASlot(t *testing.T) {
	instance := newCondTestInstance(cnsregistervolumev1alpha1.CnsRegisterVolumeStatus{})
	r, _, _ := newAsyncTestReconciler(t, instance, 1)
	require.True(t, r.taskTracker.tryAcquireSlot(apitypes.NamespacedName{Name: "other", Namespace: "test-ns"}))

	_, result, err := r.submitOrPollCreateVolume(context.Background(), instance, nil, asyncTestSpec(), time.Second)
	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, cnsSlotRetryInterval, result.RequeueAfter)
	assert.Empty(t, instance.Status.CnsTaskID)
	assert.Equal(t, cnsregistervolumev1alpha1.ReasonWaitingForTaskSlot,
		conditions.GetReason(instance, cnsregistervolumev1alpha1.ConditionCnsVolumeRegistered))
}

// TestCapIsNeverExceededUnderContention hammers slot acquisition and release from
// many goroutines (run with -race).
func TestCapIsNeverExceededUnderContention(t *testing.T) {
	const capacity = 5
	tracker := newCnsTaskTracker(newFakeListView(), nil, make(chan event.GenericEvent, 1000), capacity)
	var holders, peak atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			cr := crKey(fmt.Sprintf("cr-%d", i))
			for !tracker.tryAcquireSlot(cr) {
				time.Sleep(time.Millisecond)
			}
			n := holders.Add(1)
			for {
				p := peak.Load()
				if n <= p || peak.CompareAndSwap(p, n) {
					break
				}
			}
			time.Sleep(time.Millisecond)
			holders.Add(-1)
			tracker.forget(cr, "")
		}(i)
	}
	wg.Wait()
	assert.LessOrEqual(t, peak.Load(), int32(capacity))
	assert.Equal(t, 0, tracker.inFlight())
}

// TestConsumingResultTakesNoSlot: once a finished task's capacity has gone to
// the next CR, the owner consuming its result must not take it back.
func TestConsumingResultTakesNoSlot(t *testing.T) {
	instance := newCondTestInstance(cnsregistervolumev1alpha1.CnsRegisterVolumeStatus{CnsTaskID: "task-done"})
	r, _, _ := newAsyncTestReconciler(t, instance, 1)
	r.taskTracker.mu.Lock()
	r.taskTracker.slots[instanceKey(instance)] = "task-done"
	r.taskTracker.mu.Unlock()
	seedOutcome(r.taskTracker, "task-done", &cnsTaskOutcome{
		state: volumes.CreateVolumeTaskFailed, err: errors.New("CnsFault: InvalidState")})
	other := apitypes.NamespacedName{Name: "other", Namespace: "test-ns"}
	require.True(t, r.taskTracker.tryAcquireSlot(other))

	_, result, err := r.submitOrPollCreateVolume(context.Background(), instance, nil, asyncTestSpec(), time.Second)
	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, 1, r.taskTracker.inFlight(), "only the other CR holds capacity")
	r.taskTracker.mu.Lock()
	_, held := r.taskTracker.slots[instanceKey(instance)]
	r.taskTracker.mu.Unlock()
	assert.False(t, held)
}

// TestFailedTaskRecordsWarning: every failed CreateVolume leaves a Warning on
// the CR. In the 1000-volume run none did, which hid 276 host-side failures.
func TestFailedTaskRecordsWarning(t *testing.T) {
	instance := newCondTestInstance(cnsregistervolumev1alpha1.CnsRegisterVolumeStatus{CnsTaskID: "task-1"})
	r, lv, _ := newAsyncTestReconciler(t, instance, 1)
	recorder := record.NewFakeRecorder(8)
	r.recorder = recorder
	require.NoError(t, r.taskTracker.watch(context.Background(), instanceKey(instance), taskRef("task-1"), "vol"))
	lv.deliver(t, "task-1", volumes.TaskResult{
		Err: fmt.Errorf("%w: The operation is not allowed in the current state. (vim.fault.InvalidState)",
			volumes.ErrTaskFailed)})
	waitFor(t, func() bool { _, ok := r.taskTracker.outcome("task-1"); return ok }, "outcome")

	_, result, err := r.submitOrPollCreateVolume(context.Background(), instance, nil, asyncTestSpec(), time.Second)
	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Empty(t, instance.Status.CnsTaskID, "the failed task is cleared so the CR resubmits")
	select {
	case ev := <-recorder.Events:
		assert.True(t, strings.HasPrefix(ev, "Warning CnsRegisterVolumeFailed"), ev)
	default:
		t.Fatal("a failed CNS task recorded no event")
	}
}

// TestRepeatedTaskFailuresStayWithinBudget bounds what the per-CR backoff
// costs a CR that keeps hitting a transient host fault (the duplicate-ddb.uuid
// InvalidState seen in the field, where no disk failed more than 4 times).
// The requeue after each failure is the backoff in force for that pass, which
// doubles per failure from 1s; four failures cost 1+2+4+8 = 15s.
func TestRepeatedTaskFailuresStayWithinBudget(t *testing.T) {
	instance := newCondTestInstance(cnsregistervolumev1alpha1.CnsRegisterVolumeStatus{})
	r, _, _ := newAsyncTestReconciler(t, instance, 1)
	key := instanceKey(instance)
	backOffDuration[key] = time.Second
	var waited time.Duration
	for i := 1; i <= 4; i++ {
		taskID := fmt.Sprintf("task-%d", i)
		require.NoError(t, setInstanceCnsTaskID(context.Background(), r, instance, taskID))
		r.taskTracker.mu.Lock()
		r.taskTracker.slots[key] = taskID
		r.taskTracker.mu.Unlock()
		seedOutcome(r.taskTracker, taskID, &cnsTaskOutcome{
			state: volumes.CreateVolumeTaskFailed, err: errors.New("CnsFault: InvalidState")})
		timeout := backOffDuration[key]
		_, result, err := r.submitOrPollCreateVolume(context.Background(), instance, nil, asyncTestSpec(), timeout)
		require.NoError(t, err)
		require.NotNil(t, result)
		waited += result.RequeueAfter
	}
	assert.LessOrEqual(t, waited, 30*time.Second)
	assert.Equal(t, cnsregistervolumev1alpha1.ReasonCnsTaskFailed,
		conditions.GetReason(instance, cnsregistervolumev1alpha1.ConditionCnsVolumeRegistered))
}
