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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/property"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25/methods"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"

	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// slowReconfigure makes the simulator hold every ReconfigVM task in the running
// state for d, so a task is still pending when a reload happens.
func slowReconfigure(t *testing.T, d time.Duration) {
	t.Helper()
	saved := simulator.TaskDelay
	simulator.TaskDelay = simulator.DelayConfig{MethodDelay: map[string]int{
		"ReconfigVm": int(d / time.Millisecond),
		// Do not hold the VM's lock across the delay, or the property
		// collector cannot read the task meanwhile.
		"LockHandoff": 0,
	}}
	t.Cleanup(func() { simulator.TaskDelay = saved })
}

// requireTaskPending fails unless the task is still queued or running, so a test
// cannot pass because the task finished before the reload.
func requireTaskPending(t *testing.T, vc *cnsvsphere.VirtualCenter, ref types.ManagedObjectReference) {
	t.Helper()
	var task mo.Task
	require.NoError(t, property.DefaultCollector(vc.VimClient()).RetrieveOne(
		context.Background(), ref, []string{"info.state"}, &task))
	require.Contains(t, []types.TaskInfoState{types.TaskInfoStateQueued, types.TaskInfoStateRunning},
		task.Info.State, "the task must still be pending when the reload happens")
}

// reloadFixture is a ListView on the "old" instance of a vCenter, plus a second
// instance (its own session) standing for the one a reconnecting reload creates.
type reloadFixture struct {
	ctx    context.Context
	l      *ListViewImpl
	oldVC  *cnsvsphere.VirtualCenter
	newVC  *cnsvsphere.VirtualCenter
	vm     types.ManagedObjectReference
	newTsk func() types.ManagedObjectReference
}

func newReloadFixture(t *testing.T, beforeListView ...func(oldVC, newVC *cnsvsphere.VirtualCenter)) *reloadFixture {
	t.Helper()
	connect := startSimulator(t)
	oldVC, newVC := connect(), connect()
	// Runs before the listener starts, so a test can wrap a client's transport
	// without racing the listener's calls.
	for _, fn := range beforeListView {
		fn(oldVC, newVC)
	}
	ctx, cancel := context.WithCancel(logger.NewContextWithLogger(context.Background()))
	l, err := NewListViewImpl(ctx, oldVC)
	require.NoError(t, err)
	// The listener must end before the simulator closes; see
	// TestExpiredSessionRebuildsListView.
	t.Cleanup(func() {
		cancel()
		l.SetListViewNotReady(ctx)
	})
	requireEventually(t, l.IsListViewReady, "listview did not become ready")

	vms, err := find.NewFinder(newVC.VimClient()).VirtualMachineList(ctx, "*")
	require.NoError(t, err)
	require.NotEmpty(t, vms)
	f := &reloadFixture{ctx: ctx, l: l, oldVC: oldVC, newVC: newVC, vm: vms[0].Reference()}
	f.newTsk = func() types.ManagedObjectReference {
		// Started on the old instance, like an operation that began before the reload.
		return newReconfigureTask(ctx, t, oldVC, f.vm).Reference()
	}
	return f
}

// TestReloadKeepsPendingTaskAcrossOldSessionLogout is the reproduction of #4547:
// a task is being waited on, a reconnecting reload switches the ListView to the
// new instance, and the old instance is logged out as the reload does last. The
// waiter must get the task's real result, not ErrTaskMonitoring.
func TestReloadKeepsPendingTaskAcrossOldSessionLogout(t *testing.T) {
	slowReconfigure(t, 2*time.Second)
	f := newReloadFixture(t)

	before := f.newTsk()
	beforeCh := make(chan TaskResult, 1)
	require.NoError(t, f.l.AddTask(f.ctx, before, beforeCh))
	requireTaskPending(t, f.newVC, before)
	oldView := f.l.listView.Reference()

	f.l.ResetVirtualCenter(f.ctx, f.newVC)

	require.Same(t, f.newVC, f.l.vc())
	require.NotEqual(t, oldView, f.l.listView.Reference(), "the view must be a new object on the new session")
	require.True(t, f.l.IsListViewReady(), "the view must stay in service across the move")

	// A task registered after the switch, before the old session goes away.
	after := f.newTsk()
	afterCh := make(chan TaskResult, 1)
	require.NoError(t, f.l.AddTask(f.ctx, after, afterCh))

	// The reload's last step.
	require.NoError(t, f.oldVC.Disconnect(f.ctx))

	requireTaskSucceeded(t, beforeCh)
	requireTaskSucceeded(t, afterCh)
	require.NoError(t, f.l.RemoveTask(f.ctx, before))
	require.NoError(t, f.l.RemoveTask(f.ctx, after))
	require.True(t, f.l.IsListViewReady())

	// The new session keeps serving new work.
	next := newReconfigureTask(f.ctx, t, f.newVC, f.vm).Reference()
	nextCh := make(chan TaskResult, 1)
	require.NoError(t, f.l.AddTask(f.ctx, next, nextCh))
	requireTaskSucceeded(t, nextCh)
	require.NoError(t, f.l.RemoveTask(f.ctx, next))
}

// TestReloadWithManyInFlightTasksAndConcurrentOperations moves a view that holds
// many tasks while operations keep registering and removing tasks, with the old
// session logged out right after. Every waiter, before, during and after the
// switch, must get its result.
func TestReloadWithManyInFlightTasksAndConcurrentOperations(t *testing.T) {
	slowReconfigure(t, 1500*time.Millisecond)
	f := newReloadFixture(t)

	const preexisting, concurrent = 40, 20
	type waiter struct {
		ref types.ManagedObjectReference
		ch  chan TaskResult
	}
	var waiters []waiter
	for i := 0; i < preexisting; i++ {
		w := waiter{ref: f.newTsk(), ch: make(chan TaskResult, 1)}
		require.NoError(t, f.l.AddTask(f.ctx, w.ref, w.ch))
		waiters = append(waiters, w)
	}

	var (
		wg  sync.WaitGroup
		mu  sync.Mutex
		bad []error
	)
	// The tasks are created here, on the old instance, before the reload: an
	// operation that creates its task after the old session is logged out fails
	// in its own call (that is #4546), which is not what this test is about. The
	// goroutines below only register them, racing the move.
	var concurrentTasks []waiter
	for i := 0; i < concurrent; i++ {
		concurrentTasks = append(concurrentTasks, waiter{ref: f.newTsk(), ch: make(chan TaskResult, 1)})
	}
	for _, w := range concurrentTasks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// AddTask may wait for the move, but must not fail because of it.
			if err := f.l.AddTask(f.ctx, w.ref, w.ch); err != nil {
				mu.Lock()
				bad = append(bad, fmt.Errorf("AddTask: %w", err))
				mu.Unlock()
				return
			}
			mu.Lock()
			waiters = append(waiters, w)
			mu.Unlock()
		}()
	}
	requireTaskPending(t, f.newVC, waiters[0].ref)
	f.l.ResetVirtualCenter(f.ctx, f.newVC)
	require.NoError(t, f.oldVC.Disconnect(f.ctx))
	wg.Wait()
	require.Empty(t, bad)
	require.Len(t, waiters, preexisting+concurrent)

	for _, w := range waiters {
		requireTaskSucceeded(t, w.ch)
		require.NoError(t, f.l.RemoveTask(f.ctx, w.ref))
	}
	require.Zero(t, f.l.taskMap.Count())
}

// TestReloadOfTheSameInstanceKeepsTheView covers a reload that did not
// reconnect: the instance is the same and so are its session and view.
func TestReloadOfTheSameInstanceKeepsTheView(t *testing.T) {
	f := newReloadFixture(t)
	view := f.l.listView.Reference()
	f.l.ResetVirtualCenter(f.ctx, f.oldVC)
	require.Equal(t, view, f.l.listView.Reference())
	require.Zero(t, f.l.viewGeneration)
	require.True(t, f.l.IsListViewReady())
}

// TestReloadWithoutPendingTasksStillMovesView checks the idle case: nothing to
// carry over, but the old session must not be what the listener depends on.
func TestReloadWithoutPendingTasksStillMovesView(t *testing.T) {
	f := newReloadFixture(t)
	f.l.ResetVirtualCenter(f.ctx, f.newVC)
	require.NoError(t, f.oldVC.Disconnect(f.ctx))

	// The listener must still be on a live wait: a new task is reported.
	task := newReconfigureTask(f.ctx, t, f.newVC, f.vm).Reference()
	ch := make(chan TaskResult, 1)
	require.NoError(t, f.l.AddTask(f.ctx, task, ch))
	requireTaskSucceeded(t, ch)
	require.True(t, f.l.IsListViewReady())
}

// failFirstListViewAdd rejects the first ListView registration it sees and
// passes everything else to the real client.
type failFirstListViewAdd struct {
	inner  soap.RoundTripper
	failed atomic.Bool
}

func (f *failFirstListViewAdd) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	if m, ok := req.(*methods.ModifyListViewBody); ok && len(m.Req.Add) > 0 && f.failed.CompareAndSwap(false, true) {
		return errors.New("injected: ModifyListView failed")
	}
	return f.inner.RoundTrip(ctx, req, res)
}

// TestReloadWhenTheViewCannotMoveFallsBackToRebuild: if the pending tasks cannot
// be put on the new session's view, nothing is moved, as before this change: the
// instance is switched, the listener rebuilds the view on it, and the waiter is
// told the task is no longer monitored (a retryable error), never left hanging.
// The listview must be in service on the new session afterwards.
func TestReloadWhenTheViewCannotMoveFallsBackToRebuild(t *testing.T) {
	slowReconfigure(t, 3*time.Second)
	f := newReloadFixture(t)
	task := f.newTsk()
	ch := make(chan TaskResult, 1)
	require.NoError(t, f.l.AddTask(f.ctx, task, ch))
	oldView := f.l.listView.Reference()

	faulty := &failFirstListViewAdd{inner: f.newVC.VimClient().RoundTripper}
	f.newVC.VimClient().RoundTripper = faulty
	f.l.ResetVirtualCenter(f.ctx, f.newVC)
	require.True(t, faulty.failed.Load(), "the move must have tried to register the pending task")

	require.Same(t, f.newVC, f.l.vc(), "the reload must still switch instances")
	select {
	case result := <-ch:
		require.ErrorIs(t, result.Err, ErrTaskMonitoring)
	case <-time.After(30 * time.Second):
		t.Fatal("the waiter was left hanging")
	}
	require.NoError(t, f.oldVC.Disconnect(f.ctx))

	// The listener rebuilt the view on the new instance, and it works.
	requireEventually(t, func() bool {
		return f.l.IsListViewReady() && f.l.listView.Reference() != oldView
	}, "the listview was not rebuilt on the new instance")
	next := newReconfigureTask(f.ctx, t, f.newVC, f.vm).Reference()
	nextCh := make(chan TaskResult, 1)
	require.NoError(t, f.l.AddTask(f.ctx, next, nextCh))
	requireTaskSucceeded(t, nextCh)
}

// stallOldSession stands for a vCenter that has gone away or slowed to a crawl:
// once armed, it holds the calls a retired session's cleanup makes (cancelling
// the wait, destroying the filter, the collector and the view) until released.
type stallOldSession struct {
	inner   soap.RoundTripper
	armed   atomic.Bool
	release chan struct{}
	once    sync.Once
}

func (s *stallOldSession) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	if s.armed.Load() {
		switch req.(type) {
		case *methods.CancelWaitForUpdatesBody, *methods.DestroyPropertyFilterBody,
			*methods.DestroyPropertyCollectorBody, *methods.DestroyViewBody:
			<-s.release
			return errors.New("injected: the old vCenter did not answer")
		}
	}
	return s.inner.RoundTrip(ctx, req, res)
}

func (s *stallOldSession) releaseAll() { s.once.Do(func() { close(s.release) }) }

func armStallOnOldSession(t *testing.T) (*stallOldSession, func(oldVC, newVC *cnsvsphere.VirtualCenter)) {
	t.Helper()
	stall := &stallOldSession{release: make(chan struct{})}
	t.Cleanup(stall.releaseAll)
	return stall, func(oldVC, _ *cnsvsphere.VirtualCenter) {
		stall.inner = oldVC.VimClient().RoundTripper
		oldVC.VimClient().RoundTripper = stall
	}
}

// TestReloadDoesNotWaitForTheOldSessionsCleanup: when the old vCenter does not
// answer the calls that tear down its collector, view and filter, the listener
// must still be listening on the new view at once. A task that finishes after
// the reload is reported, registrations right after the reload succeed, and the
// reload itself returns without waiting for the old view's destruction.
func TestReloadDoesNotWaitForTheOldSessionsCleanup(t *testing.T) {
	slowReconfigure(t, 2*time.Second)
	stall, install := armStallOnOldSession(t)
	f := newReloadFixture(t, install)

	before := f.newTsk()
	beforeCh := make(chan TaskResult, 1)
	require.NoError(t, f.l.AddTask(f.ctx, before, beforeCh))
	requireTaskPending(t, f.newVC, before)

	stall.armed.Store(true)
	start := time.Now()
	f.l.ResetVirtualCenter(f.ctx, f.newVC)
	require.Less(t, time.Since(start), 10*time.Second, "the reload must not wait for the old view's destruction")

	// New registrations are not held up behind the move or the old cleanup.
	after := f.newTsk()
	afterCh := make(chan TaskResult, 1)
	addStart := time.Now()
	require.NoError(t, f.l.AddTask(f.ctx, after, afterCh))
	require.Less(t, time.Since(addStart), 10*time.Second)

	// Both finish after the reload, and are reported although nothing the old
	// session's cleanup does has returned.
	requireTaskSucceeded(t, beforeCh)
	requireTaskSucceeded(t, afterCh)
	require.True(t, f.l.IsListViewReady())
}

// TestReloadBeforeTheListenerHasBuiltItsViewRebuildsOnTheNewInstance is the case
// where the view is not in service when the reload lands (here: before the
// listener's first pass). The listener must not use a view created on the
// instance that is being retired just because it is the one it already holds.
func TestReloadBeforeTheListenerHasBuiltItsViewRebuildsOnTheNewInstance(t *testing.T) {
	connect := startSimulator(t)
	oldVC, newVC := connect(), connect()
	ctx, cancel := context.WithCancel(logger.NewContextWithLogger(context.Background()))
	l := &ListViewImpl{taskMap: NewTaskMap(), virtualCenter: oldVC, ctx: ctx}
	require.NoError(t, l.createListView(ctx, nil))
	oldView := l.listView.Reference()
	t.Cleanup(func() {
		cancel()
		l.SetListViewNotReady(ctx)
	})

	// A task registered on that view before the reload. It has no listener yet.
	vms, err := find.NewFinder(newVC.VimClient()).VirtualMachineList(ctx, "*")
	require.NoError(t, err)
	stranded := newReconfigureTask(ctx, t, oldVC, vms[0].Reference()).Reference()
	strandedCh := make(chan TaskResult, 1)
	l.taskMap.Upsert(stranded, TaskDetails{Reference: stranded, ResultCh: strandedCh})

	require.False(t, l.IsListViewReady())
	l.ResetVirtualCenter(ctx, newVC)
	go l.listenToTaskUpdates()

	requireEventually(t, func() bool {
		return l.IsListViewReady() && l.listView.Reference() != oldView
	}, "the listview was not rebuilt on the new instance")
	require.NoError(t, oldVC.Disconnect(ctx))

	// Its waiter is told the task is no longer monitored, rather than waiting on
	// a view that has no listener.
	select {
	case result := <-strandedCh:
		require.ErrorIs(t, result.Err, ErrTaskMonitoring)
	case <-time.After(30 * time.Second):
		t.Fatal("the waiter on the replaced view was left hanging")
	}

	// And the view works after the old session is gone.
	next := newReconfigureTask(ctx, t, newVC, vms[0].Reference()).Reference()
	nextCh := make(chan TaskResult, 1)
	require.NoError(t, l.AddTask(ctx, next, nextCh))
	requireTaskSucceeded(t, nextCh)
}

// rewriteUnresolvedGUID makes ModifyListView answer with unresolved references
// that carry a ServerGUID the request did not have.
type rewriteUnresolvedGUID struct{ inner soap.RoundTripper }

func (r *rewriteUnresolvedGUID) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	err := r.inner.RoundTrip(ctx, req, res)
	if _, ok := req.(*methods.ModifyListViewBody); ok && err == nil {
		if out, ok := res.(*methods.ModifyListViewBody); ok && out.Res != nil {
			for i := range out.Res.Returnval {
				out.Res.Returnval[i].ServerGUID = "another-server-guid"
			}
		}
	}
	return err
}

// TestReloadTellsTheWaiterOfATaskTheNewSessionDoesNotKnow: a pending task whose
// object vCenter no longer has is reported to its waiter even when the
// reference vCenter hands back differs from the one sent in ServerGUID.
func TestReloadTellsTheWaiterOfATaskTheNewSessionDoesNotKnow(t *testing.T) {
	slowReconfigure(t, 2*time.Second)
	f := newReloadFixture(t, func(_, newVC *cnsvsphere.VirtualCenter) {
		newVC.VimClient().RoundTripper = &rewriteUnresolvedGUID{inner: newVC.VimClient().RoundTripper}
	})
	good := f.newTsk()
	goodCh := make(chan TaskResult, 1)
	require.NoError(t, f.l.AddTask(f.ctx, good, goodCh))

	gone := types.ManagedObjectReference{Type: "Task", Value: "task-that-no-longer-exists"}
	goneCh := make(chan TaskResult, 1)
	f.l.taskMap.Upsert(gone, TaskDetails{Reference: gone, ResultCh: goneCh})

	f.l.ResetVirtualCenter(f.ctx, f.newVC)

	select {
	case result := <-goneCh:
		require.ErrorIs(t, result.Err, ErrTaskMonitoring)
	case <-time.After(10 * time.Second):
		t.Fatal("the waiter of a task the new session does not know was left hanging")
	}
	requireTaskSucceeded(t, goodCh)
}
