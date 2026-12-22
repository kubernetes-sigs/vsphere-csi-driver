package volume

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vmware/govmomi/property"
	"github.com/vmware/govmomi/view"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"
	"golang.org/x/sync/semaphore"

	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	csifault "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fault"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const (
	// in case of vc connection failure, we wait for a minute
	// to not overwhelm the vc with continuous requests
	waitForUpdatesRetry = 1 * time.Minute
	// Bounds each ListView vCenter call, and each timed wait for viewMu, so one
	// stalled request cannot hold its slot of the lock indefinitely. A single
	// shared hold can still last up to about twice this: an Add that times out
	// is followed, under the same hold, by a cleanup Remove with its own budget
	// (see discardInterruptedAdd).
	listViewCallTimeout = 30 * time.Second
	// `info` is a defined property in a Task object
	// we want to monitor the TaskInfo that includes the status of a task
	infoPropertyName = "info"
)

// ListViewImpl is the struct used to manage a single listView instance.
type ListViewImpl struct {
	// taskMap provides methods to store, retrieve, and delete tasks stored in the in-memory map
	// this map holds a mapping between the task and the channel used to return the response to the caller
	taskMap InMemoryMapIf
	// virtualCenter: holds a reference to the global VC object
	virtualCenter *cnsvsphere.VirtualCenter
	// listView: holds the managed object used to monitor multiple concurrent VC tasks
	listView *view.ListView
	// context.Context: new context for the life of the listview object.
	// it's separate from the context set by CSI ops
	// to the channel created by the caller to receive the task result
	ctx context.Context
	// waitForUpdatesContext and waitForUpdatesCancelFunc allows us to break out of the WaitForUpdates loop
	// use case: session expiry
	waitForUpdatesContext    context.Context
	waitForUpdatesCancelFunc context.CancelFunc
	// shouldStopListening: in case of regular CSI operation, even after receiving a batch of updates,
	// we want to continue listening for subsequent updates.
	// in case of unit tests, we need to stop listening for the test to complete execution
	shouldStopListening bool
	// this mutex is used while logging out expired VC session and creating a new one
	mu sync.RWMutex
	// viewMu orders task registration/removal against view replacement and
	// cleanup, so an operation cannot modify an obsolete ListView generation.
	// Registration and removal hold it shared and run concurrently; only the
	// view lifecycle holds it exclusively. See viewLock.
	viewMu viewLock
	// isReady defines the ready state of the listview + property collector mechanism
	isReady bool
	// viewGeneration counts the times ResetVirtualCenter moved the view to another
	// vCenter session. It is guarded by mu. The listener compares it to the value it
	// saw when it started waiting, to tell a wait that was cancelled for the move
	// from one that failed: the move already carries every pending task over, so
	// failing them would defeat it.
	viewGeneration uint64
	// moveSignal is closed by ResetVirtualCenter when it moves the view, and
	// replaced by a new channel. The listener selects on the one it saw when it
	// started waiting, so it does not have to wait for the cleanup of the old
	// session's collector (which can take minutes if that vCenter has gone away)
	// before it listens on the new view. Guarded by mu.
	moveSignal chan struct{}
	// viewVC is the VirtualCenter the current listView was created on. The
	// listener rebuilds the view when it differs from virtualCenter, whatever
	// state the view and isReady are in. Guarded by mu.
	viewVC *cnsvsphere.VirtualCenter
	// afterViewRLock, if set, is called by AddTask and RemoveTask once they
	// hold viewMu shared, before they talk to vCenter. Tests only: it lets a
	// test change vCenter state at a point the listener cannot overtake.
	afterViewRLock atomic.Pointer[func()]
}

// runAfterViewRLock calls the afterViewRLock test hook, if one is set.
func (l *ListViewImpl) runAfterViewRLock() {
	if hook := l.afterViewRLock.Load(); hook != nil {
		(*hook)()
	}
}

// viewLockSharedSlots bounds how many task registrations and removals may be
// talking to vCenter at once on one ListView.
//
// These used to be fully serialized, each holding the lock across a vCenter
// round trip. Every CNS operation in the process waits on its task through this
// one ListView, so under a burst the lock itself became the throughput ceiling:
// in a 1000-volume registration it was busy about 95% of the time at roughly
// 1000 calls a minute, while vCenter answered each call in under 10ms.
//
// The value comes from Little's law (holders in use = call rate x hold time).
// A burst peaks at roughly 30 registrations and removals a second, and without
// the session check a hold is one round trip, about 28ms, so only one or two
// slots are in use at normal vCenter latency. The bound matters only when
// vCenter slows down: 32 keeps 30 calls a second flowing up to about 1s per
// call before callers queue again. Protecting vCenter from overload is left to
// CNS's own admission limits rather than to this lock.
//
// The vCenter client keeps Go's default of 2 idle connections per host, so
// more than 2 concurrent calls open extra TLS connections that are closed once
// idle again.
const viewLockSharedSlots = 32

// viewLock orders task registration and removal against view replacement.
//
// Registration and removal take it shared, so they no longer queue behind each
// other's vCenter round trips. Replacing, destroying or invalidating the view
// takes it exclusively, which still guarantees that no task is added to or
// removed from a ListView generation that is being torn down. The underlying
// semaphore is FIFO, so a pending exclusive holder is not starved by a stream of
// shared ones.
//
// Every wait honors the caller's context, and a caller whose context has
// already ended never waits. The zero value is ready for use.
type viewLock struct {
	once sync.Once
	sem  *semaphore.Weighted
}

func (v *viewLock) weighted() *semaphore.Weighted {
	v.once.Do(func() { v.sem = semaphore.NewWeighted(viewLockSharedSlots) })
	return v.sem
}

func (v *viewLock) acquire(ctx context.Context, n int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := v.weighted().Acquire(ctx, n); err != nil {
		return err
	}
	// Acquire may win the race against a context that ended while waiting.
	if err := ctx.Err(); err != nil {
		v.weighted().Release(n)
		return err
	}
	return nil
}

// RLock takes the lock shared, for task registration and removal.
func (v *viewLock) RLock(ctx context.Context) error { return v.acquire(ctx, 1) }

// RUnlock releases a shared hold.
func (v *viewLock) RUnlock() { v.weighted().Release(1) }

// Lock takes the lock exclusively, for the view lifecycle.
func (v *viewLock) Lock(ctx context.Context) error { return v.acquire(ctx, viewLockSharedSlots) }

// Unlock releases an exclusive hold.
func (v *viewLock) Unlock() { v.weighted().Release(viewLockSharedSlots) }

// TaskDetails is used to hold state for a task
type TaskDetails struct {
	// channel to return results. the caller (CSI op) is waiting on this channel
	ResultCh  chan TaskResult
	Reference types.ManagedObjectReference
	// MarkedForRemoval helps in retrying the removal of tasks in case of failures
	MarkedForRemoval bool
}

type TaskResult struct {
	TaskInfo *types.TaskInfo
	Err      error
}

var ErrListViewTaskAddition = errors.New("failure to add task to listview")
var ErrSessionNotAuthenticated = errors.New("session is not authenticated")

// ErrTaskMonitoring indicates that the task outcome is unknown because the
// driver could not observe it. It is not a vCenter task failure.
var ErrTaskMonitoring = errors.New("task monitoring interrupted")

// ErrTaskFailed is emitted only for a terminal vCenter task error.
var ErrTaskFailed = errors.New("vCenter task failed")

// NewListViewImpl creates a new listView object and starts a goroutine to listen to property collector task updates
func NewListViewImpl(ctx context.Context, virtualCenter *cnsvsphere.VirtualCenter) (*ListViewImpl, error) {
	log := logger.GetLogger(ctx)
	t := &ListViewImpl{
		taskMap:       NewTaskMap(),
		virtualCenter: virtualCenter,
		ctx:           ctx,
	}
	err := t.createListView(ctx, nil)
	if err != nil {
		return nil, logger.LogNewErrorf(log, "failed to create a ListView: %+v", err)
	}
	go t.listenToTaskUpdates()
	go t.restartContainer()
	return t, nil
}

// restartContainer runs as a goroutine that checks every 30 seconds
// if credentials are valid but listview state is not ready, it will start a timer of 2 minutes.
// after 2 minutes, if listview state is still not ready,
// we've run into some irrecoverable scenario and should restart the container
func (l *ListViewImpl) restartContainer() {
	log := logger.GetLogger(l.ctx)
	ticker := time.NewTicker(30 * time.Second)
	var waitMu sync.Mutex
	waiting := false
	for range ticker.C {
		waitMu.Lock()
		if !waiting && l.connect() == nil && !l.IsListViewReady() {
			log.Debugf("credentials are correct but listview is not ready. " +
				"will wait 2 minutes before restarting the container")
			waiting = true
			waitMu.Unlock()
			time.AfterFunc(2*time.Minute, func() {
				waitMu.Lock()
				defer waitMu.Unlock()
				if !l.IsListViewReady() {
					log.Infof("vCenter credentials are valid but the ListView was not ready within 2 minutes; " +
						"restarting the container")
					os.Exit(1)
				}
				log.Debugf("credentials are correct and listview is ready within 2 minutes")
				waiting = false
			})
		} else {
			waitMu.Unlock()
		}
	}
}

// vc returns the current VirtualCenter. ResetVirtualCenter swaps the pointer
// under l.mu, so the read is guarded -- but only the read: anything slow done
// with the result (a login, a session check, a property collector call) must
// happen after this returns, never with l.mu held. See connect.
func (l *ListViewImpl) vc() *cnsvsphere.VirtualCenter {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.virtualCenter
}

// createListView connects to vCenter and builds the ListView object. Callers
// that have already connected should call newListView instead -- in particular
// anything holding viewMu or l.mu, which must not be held across a login.
func (l *ListViewImpl) createListView(ctx context.Context, tasks []types.ManagedObjectReference) error {
	log := logger.GetLogger(ctx)
	vc := l.vc()
	if err := vc.Connect(ctx); err != nil {
		// Connect's error already names the vCenter.
		return logger.LogNewErrorf(log, "%+v", err)
	} else {
		log.Debugf("connection to vc successful")
	}
	client := vc.VimClient()
	if client == nil {
		return logger.LogNewErrorf(log, "failed to create a ListView on vCenter %q: "+
			"the connection to vCenter returned no client",
			vc.Config.Host.String())
	}
	if err := l.newListView(ctx, client, tasks); err != nil {
		return err
	}
	l.viewVC = vc
	return nil
}

// newListView builds the ListView object on an already connected client.
func (l *ListViewImpl) newListView(ctx context.Context, client *vim25.Client,
	tasks []types.ManagedObjectReference) error {
	log := logger.GetLogger(ctx)
	// doing a direct assignment to t.listView in case of failure
	// leads to NPE while accessing listView elsewhere
	listView, err := view.NewManager(client).CreateListView(ctx, tasks)
	if err != nil {
		return err
	}
	l.listView = listView
	log.Infof("created listView object %+v for virtualCenter: %+v",
		l.listView.Reference(), l.virtualCenter.Config.Host)
	return nil
}

// ResetVirtualCenter points the ListView at virtualCenter after a configuration
// reload.
//
// When the reload reconnected, virtualCenter is a new instance with its own
// session, and the caller logs the previous instance out soon after. The ListView
// object and the property collector the listener waits in belong to the session
// they were created on, so they are moved first: a new view on the new session
// takes over every pending task, and the listener restarts its wait there. Tasks
// registered before the reload, and operations that wait on them, then keep their
// real result instead of failing with ErrTaskMonitoring when the old session ends.
//
// If the move cannot be done, the view is marked not ready, which makes the
// listener rebuild it on the new instance; pending tasks then fail with
// ErrTaskMonitoring, as they would when the old session is logged out.
//
// It does not fail: the reload is not rolled back over a monitoring problem the
// listener recovers from by itself.
func (l *ListViewImpl) ResetVirtualCenter(ctx context.Context, virtualCenter *cnsvsphere.VirtualCenter) {
	log := logger.GetLogger(ctx)
	if virtualCenter == l.vc() {
		// The same instance, reconfigured in place (no reconnect): its session and
		// the view on it are still the ones in use.
		log.Info("ListView already uses this VirtualCenter instance")
		return
	}
	if err := l.moveViewToVirtualCenter(ctx, virtualCenter); err != nil {
		log.Warnf("could not move the ListView to the new vCenter session, rebuilding it instead: %v", err)
		l.mu.Lock()
		l.virtualCenter = virtualCenter
		l.mu.Unlock()
		l.SetListViewNotReady(ctx)
	}
	log.Info("updated VirtualCenter object reference in ListView")
}

// moveViewToVirtualCenter makes virtualCenter the instance the ListView uses and,
// if the view is in service, replaces it with one on virtualCenter's session that
// holds every pending task. The previous view and session stay untouched until
// the new view is in place, so a failure leaves the ListView as it was.
func (l *ListViewImpl) moveViewToVirtualCenter(ctx context.Context, virtualCenter *cnsvsphere.VirtualCenter) error {
	// The caller's context may be near its end; the move gets its own budget. Like
	// every ListView call it is bounded, and nothing below may wait on a vCenter
	// call with l.mu held.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), listViewCallTimeout)
	defer cancel()

	// Connect validates the session and does not need to be held against the view.
	if err := virtualCenter.Connect(ctx); err != nil {
		return fmt.Errorf("failed to connect to the new vCenter instance: %w", err)
	}
	client := virtualCenter.VimClient()
	if client == nil {
		return errors.New("the new vCenter instance has no client")
	}

	// The connection above was the only call that can wait on a slow login. The
	// part that holds viewMu gets a budget of its own, so callers queued behind it
	// are not made to wait for the login as well.
	lockCtx, cancelLock := context.WithTimeout(context.WithoutCancel(ctx), listViewCallTimeout)
	defer cancelLock()
	oldView, err := l.swapView(lockCtx, virtualCenter, client)
	if err != nil {
		return err
	}
	if oldView != nil {
		// Nothing uses the old view any more, so it is destroyed without viewMu
		// and without holding up the caller: the old vCenter may be slow or gone.
		go l.destroyView(oldView)
	}
	return nil
}

// swapView replaces the view with one on client's session, under viewMu held
// exclusively so that no task is added or removed from the view being replaced
// while its tasks are copied. It returns the replaced view, or nil if the view
// was not in service and only the instance was switched. viewMu is released
// before it returns.
func (l *ListViewImpl) swapView(ctx context.Context, virtualCenter *cnsvsphere.VirtualCenter,
	client *vim25.Client) (*view.ListView, error) {
	log := logger.GetLogger(ctx)
	if err := l.viewMu.Lock(ctx); err != nil {
		return nil, fmt.Errorf("failed to acquire the listview lock: %w", err)
	}
	defer l.viewMu.Unlock()

	l.mu.RLock()
	ready, oldView := l.isReady, l.listView
	l.mu.RUnlock()
	if !ready || oldView == nil {
		// The view is not in service. Switching the instance is enough: the
		// listener rebuilds any view that was not created on the instance it
		// names (viewVC), including one it has not yet used.
		l.mu.Lock()
		l.virtualCenter = virtualCenter
		l.mu.Unlock()
		log.Info("ListView is not ready; the listener will build its view on the new vCenter instance")
		return nil, nil
	}

	// A task is identified by Type and Value: the ServerGUID of a reference that
	// vCenter returns may differ from the one sent (see isCurrentView).
	type taskKey struct{ typ, value string }
	var pending []types.ManagedObjectReference
	waiters := make(map[taskKey]chan TaskResult)
	for _, details := range l.taskMap.GetAll() {
		// A task marked for removal has no waiter left; it only waits to be purged.
		if !details.MarkedForRemoval {
			pending = append(pending, details.Reference)
			waiters[taskKey{details.Reference.Type, details.Reference.Value}] = details.ResultCh
		}
	}
	newView, err := view.NewManager(client).CreateListView(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create a ListView on the new session: %w", err)
	}
	if len(pending) > 0 {
		// One call for all pending tasks, however many there are.
		unresolved, err := newView.Add(ctx, pending)
		if err != nil {
			go l.destroyView(newView)
			return nil, fmt.Errorf("failed to add %d pending task(s) to the new ListView: %w", len(pending), err)
		}
		// A task vCenter no longer knows can never produce an update.
		for _, ref := range unresolved {
			ch, ok := waiters[taskKey{ref.Type, ref.Value}]
			if !ok {
				log.Errorf("vCenter reported task %v unresolved, which is not a pending task", ref)
				continue
			}
			l.reportMonitoringErrorOnTask(ref, ch,
				fmt.Errorf("task %v is unknown to vCenter on the new session", ref))
		}
	}

	l.mu.Lock()
	l.virtualCenter = virtualCenter
	l.listView = newView
	l.viewVC = virtualCenter
	l.viewGeneration++
	if l.waitForUpdatesCancelFunc != nil {
		// The listener's wait is on the old session; it restarts on the new one.
		l.waitForUpdatesCancelFunc()
	}
	l.waitForUpdatesContext, l.waitForUpdatesCancelFunc = context.WithCancel(context.Background())
	if l.moveSignal != nil {
		close(l.moveSignal)
	}
	l.moveSignal = make(chan struct{})
	l.mu.Unlock()
	log.Infof("moved %d pending task(s) from ListView %v to ListView %v on the new vCenter session",
		len(pending), oldView.Reference(), newView.Reference())
	return oldView, nil
}

// destroyView removes a ListView object from vCenter, with its own bounded
// context. Failure is only logged: a view ends with the session that created it.
func (l *ListViewImpl) destroyView(listView *view.ListView) {
	ctx, cancel := context.WithTimeout(logger.NewContextWithLogger(context.Background()), listViewCallTimeout)
	defer cancel()
	if err := listView.Destroy(ctx); err != nil {
		logger.GetLogger(ctx).Warnf("failed to destroy ListView %v: %v", listView.Reference(), err)
	}
}

// reportMonitoringErrorOnTask tells one waiter its task can no longer be observed,
// without blocking.
func (l *ListViewImpl) reportMonitoringErrorOnTask(ref types.ManagedObjectReference, ch chan TaskResult, err error) {
	log := logger.GetLogger(context.Background())
	select {
	case ch <- TaskResult{Err: fmt.Errorf("%w: %w", ErrTaskMonitoring, err)}:
		log.Infof("reported error for task %+v", ref)
	default:
		log.Warnf("failed to report error for task %+v: channel blocked", ref)
	}
}

func getListViewWaitFilter(listView *view.ListView) *property.WaitFilter {
	ts := types.TraversalSpec{
		Type: "ListView",
		Path: "view",
		Skip: types.NewBool(false),
	}
	filter := new(property.WaitFilter)

	filter.Add(listView.Reference(), "Task", []string{infoPropertyName}, &ts)
	reportMissingObjectsInResults := true
	filter.Spec.ReportMissingObjectsInResults = &reportMissingObjectsInResults
	return filter
}

// IsListViewReady wraps a read lock to access the state of isReady
func (l *ListViewImpl) IsListViewReady() bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.isReady
}

// AddTask adds task to listView and the internal map
func (l *ListViewImpl) AddTask(ctx context.Context, taskMoRef types.ManagedObjectReference, ch chan TaskResult) error {
	ctx, cancel := context.WithTimeout(ctx, listViewCallTimeout)
	defer cancel()
	if err := l.viewMu.RLock(ctx); err != nil {
		return fmt.Errorf("%w: %w", ErrTaskMonitoring, err)
	}
	defer l.viewMu.RUnlock()
	l.runAfterViewRLock()
	log := logger.GetLogger(ctx)
	log.Infof("AddTask called for %+v", taskMoRef)

	if !l.IsListViewReady() {
		return fmt.Errorf("%w. task: %v, err: listview not ready", ErrListViewTaskAddition, taskMoRef)
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%w: %w", ErrTaskMonitoring, err)
	}

	// There is deliberately no separate session check here. It cost a second
	// vCenter round trip on every registration while holding the lock, and it
	// added nothing: an expired session makes the Add below fail, which takes
	// the same path -- the view is marked not ready and the listener rebuilds
	// it -- and the caller sees the same ErrListViewTaskAddition. The listener's
	// WaitForUpdatesEx loop also notices a dead session on its own.
	l.taskMap.Upsert(taskMoRef, TaskDetails{
		Reference:        taskMoRef,
		MarkedForRemoval: false,
		ResultCh:         ch,
	})
	log.Debugf("task %+v added to map", taskMoRef)
	log.Infof("trying to add task to listview object")

	response, err := l.listView.Add(ctx, []types.ManagedObjectReference{taskMoRef})
	if err != nil {
		l.taskMap.Delete(taskMoRef)
		switch {
		case l.invalidatesView(err):
			// The session or connection is gone; only a rebuild recovers.
			l.SetListViewNotReady(ctx)
		case isInterruptedCall(err):
			// The Add may still have been applied. A task left in the view
			// with no channel would make a later retry of the same task miss
			// its initial update, so take it out again rather than tear down
			// the view every other pending task in the process relies on.
			l.discardInterruptedAdd(ctx, taskMoRef)
		}
		// Any other fault is vCenter rejecting this one call; the view is fine.
		return fmt.Errorf("%w. task: %v, err: %v", ErrListViewTaskAddition, taskMoRef, err)
	}
	if len(response) > 0 {
		for _, unresolvedTaskRef := range response {
			l.taskMap.Delete(unresolvedTaskRef)
			fault := &soap.Fault{
				Code: "ServerFaultCode",
				String: fmt.Sprintf("The object %v has already been deleted "+
					"or has not been completely created", taskMoRef),
			}
			fault.Detail.Fault = types.ManagedObjectNotFound{
				Obj: taskMoRef,
			}
			return soap.WrapSoapFault(fault)
		}
	}

	log.Infof("task %+v added to listView", taskMoRef)
	return nil
}

// RemoveTask removes task from listview and the internal map
func (l *ListViewImpl) RemoveTask(ctx context.Context, taskMoRef types.ManagedObjectReference) error {
	// Cleanup must still be attempted after the request has been canceled, but
	// neither the lock nor the vCenter calls may block indefinitely.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), listViewCallTimeout)
	defer cancel()
	if err := l.viewMu.RLock(ctx); err != nil {
		return fmt.Errorf("%w: %w", ErrTaskMonitoring, err)
	}
	defer l.viewMu.RUnlock()
	l.runAfterViewRLock()
	log := logger.GetLogger(ctx)

	if !l.IsListViewReady() {
		return fmt.Errorf("%w. task: %v, err: listview not ready", ErrListViewTaskAddition, taskMoRef)
	}

	// No separate session check, for the reason given in AddTask: an expired
	// session fails the Remove below, which marks the view not ready.
	log.Infof("trying to remove task from listview object")
	_, err := l.listView.Remove(ctx, []types.ManagedObjectReference{taskMoRef})
	if err != nil {
		// Only a lost session or connection invalidates the view. A task that
		// stays in the view after an interrupted or rejected Remove is
		// harmless: its map entry is kept, so the caller's retry or the
		// marked-for-deletion cleanup removes it later.
		if l.invalidatesView(err) {
			l.SetListViewNotReady(ctx)
		}
		return logger.LogNewErrorf(log, "failed to remove task %v from ListView. error: %+v", taskMoRef, err)
	}
	log.Infof("task %+v removed from listView", taskMoRef)
	l.taskMap.Delete(taskMoRef)
	log.Debugf("task %+v removed from map", taskMoRef)
	return nil
}

// invalidatesView reports whether a failed ListView call means the view can no
// longer be used: the session is not authenticated, the view object itself is
// gone (it belonged to a session that ended), or the request never got a SOAP
// answer at all. Any other fault is vCenter rejecting that one call, and an
// interrupted call (context ended) is not evidence that the session or
// connection is broken -- a slow vCenter produces it too. Tearing the view down
// for those would hand ErrTaskMonitoring to every pending task in the process.
func (l *ListViewImpl) invalidatesView(err error) bool {
	if err == nil || isInterruptedCall(err) {
		return false
	}
	if soap.IsSoapFault(err) {
		switch f := soap.ToSoapFault(err).VimFault().(type) {
		case types.NotAuthenticated, *types.NotAuthenticated:
			return true
		case types.ManagedObjectNotFound:
			return l.isCurrentView(f.Obj)
		case *types.ManagedObjectNotFound:
			return l.isCurrentView(f.Obj)
		}
		return false
	}
	if soap.IsVimFault(err) {
		_, notAuthenticated := soap.ToVimFault(err).(*types.NotAuthenticated)
		return notAuthenticated
	}
	// No SOAP answer: a transport failure (connection refused or reset, TLS,
	// EOF). The listener has to reconnect.
	return true
}

// isCurrentView reports whether ref names the current ListView object. Only
// Type and Value are compared, as cnsvsphere.IsManagedObjectNotFound does: the
// reference in a fault may carry a ServerGUID the one returned by
// CreateListView does not, or the other way round.
func (l *ListViewImpl) isCurrentView(ref types.ManagedObjectReference) bool {
	if l.listView == nil {
		return false
	}
	current := l.listView.Reference()
	return ref.Type == current.Type && ref.Value == current.Value
}

// isInterruptedCall reports whether a call ended because its context did, so
// whether vCenter applied it is unknown.
func isInterruptedCall(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// discardInterruptedAdd removes a task whose Add was interrupted and may have
// been applied anyway. If that cannot be confirmed either, the view is rebuilt,
// which was the only remedy before.
//
// A successful Remove does not prove the task is out of the view. The
// interrupted Add may still be in progress in vCenter, and the Remove goes out
// on another connection, so vCenter can run it first and apply the Add after.
// The task then stays in the view with no map entry, and the next retry of the
// same task gets no initial update and waits until its caller's timeout. That
// fixes itself: the retry's cleanup RemoveTask takes the task out of the view,
// so the retry after it is reported normally. It is rare -- it needs an Add
// that vCenter takes longer than listViewCallTimeout to apply, overtaken by the
// Remove -- and costs one retry of one task. Rebuilding the view instead would
// close the gap, but it fails every pending task in the process.
func (l *ListViewImpl) discardInterruptedAdd(ctx context.Context, taskMoRef types.ManagedObjectReference) {
	log := logger.GetLogger(ctx)
	removeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), listViewCallTimeout)
	defer cancel()
	if _, err := l.listView.Remove(removeCtx, []types.ManagedObjectReference{taskMoRef}); err != nil {
		log.Warnf("could not remove task %v after an interrupted add, rebuilding the listview: %v", taskMoRef, err)
		l.SetListViewNotReady(ctx)
	}
}

// faultTypeName names a task fault the way the rest of the driver reports
// faults, for example "vim.fault.InvalidState".
func faultTypeName(fault *types.LocalizedMethodFault) string {
	if fault == nil || fault.Fault == nil {
		return "unknown fault"
	}
	name := reflect.TypeOf(fault.Fault).String()
	if i := strings.LastIndex(name, "."); i >= 0 {
		name = name[i+1:]
	}
	return csifault.VimFaultPrefix + name
}

func (l *ListViewImpl) SetListViewNotReady(ctx context.Context) {
	log := logger.GetLogger(ctx)
	log.Infof("waiting for lock before setting listview to not ready")
	l.mu.Lock()
	defer l.mu.Unlock()
	log.Infof("acquired lock before setting listview to not ready")
	l.isReady = false
	if l.waitForUpdatesCancelFunc != nil {
		l.waitForUpdatesCancelFunc()
	}
	log.Info("cancelled context")
}

// connect establishes the vCenter session the ListView rides on.
//
// l.mu is deliberately not held here. l.mu guards ListView state (isReady, the
// listView object, the waitForUpdates context); the connection is guarded by
// the VirtualCenter's own ClientMutex, which Connect takes. Holding l.mu as
// well put a lock every AddTask and RemoveTask needs -- while they hold viewMu
// -- behind however long a login takes, so the deadline those calls set for
// themselves bounded nothing.
func (l *ListViewImpl) connect() error {
	ctx, cancel := context.WithTimeout(l.ctx, listViewCallTimeout)
	defer cancel()
	return l.vc().Connect(ctx)
}

// listenToTaskUpdates is a long-running goroutine
// that uses a property collector to listen for task updates
// CSI ops add CNS tasks to listview and wait for a response from CNS
// when update(s) are received by the property collector,
// it spawns a new goroutine to process each task update and return the result to the caller
func (l *ListViewImpl) listenToTaskUpdates() {
	log := logger.GetLogger(l.ctx)
	l.mu.Lock()
	l.waitForUpdatesContext, l.waitForUpdatesCancelFunc = context.WithCancel(context.Background())
	l.mu.Unlock()
	// we need to recreate the listView and the wait filter after any error from vc
	// for the first iteration we already have the listView and filter initialized
	recreateView := false
	for {
		// calling Connect at the beginning to ensure the current session is neither nil nor NotAuthenticated
		if err := l.connect(); err != nil {
			log.Errorf("failed to connect to vCenter. err: %v", err)
			time.Sleep(waitForUpdatesRetry)
			continue
		} else {
			log.Infof("connection to vc successful")
		}

		// Read the client before taking any ListView lock: VimClient waits on
		// the VirtualCenter's ClientMutex, and nothing below may hold viewMu or
		// l.mu while waiting on a connection.
		vc := l.vc()
		vimClient := vc.VimClient()
		if vimClient == nil {
			log.Error("vCenter client is nil after a successful connect")
			time.Sleep(waitForUpdatesRetry)
			continue
		}

		log.Infof("attempting lock before re-creating listview")
		setupCtx, setupCancel := context.WithTimeout(l.ctx, listViewCallTimeout)
		if err := l.viewMu.Lock(setupCtx); err != nil {
			setupCancel()
			log.Errorf("failed to acquire listview lock: %v", err)
			continue
		}
		l.mu.Lock()
		log.Infof("acquired lock before re-creating listview")
		if l.virtualCenter != vc {
			// ResetVirtualCenter switched instances after the client above was read,
			// so it belongs to a session that is about to end. Start over with the
			// new one.
			l.mu.Unlock()
			l.viewMu.Unlock()
			setupCancel()
			continue
		}
		// A view built on another instance than the one in use belongs to a session
		// that ResetVirtualCenter has replaced or is about to end, whatever state
		// the view is in (not yet used, or left over after a failed collector
		// create). Rebuild it, and tell its waiters as a collector failure would.
		staleView := l.listView != nil && l.viewVC != nil && l.viewVC != vc
		if staleView {
			log.Infof("the ListView was created on a previous vCenter instance; rebuilding it")
			recreateView = true
		}
		if recreateView {
			if l.listView != nil {
				destroyListviewErr := l.listView.Destroy(setupCtx)
				if destroyListviewErr != nil {
					// ignoring the error and re-creating the list view
					log.Errorf("failed to destroy listview object. err: %v", destroyListviewErr)
				} else {
					log.Info("successfully destroyed existing listview")
				}
			}
			log.Info("re-creating the listView object")
			// newListView, not createListView: the loop connected above, and
			// re-connecting here would do it with viewMu and l.mu held.
			err := l.newListView(setupCtx, vimClient, nil)
			if err != nil {
				log.Errorf("failed to create a ListView. error: %+v", err)
				l.mu.Unlock()
				l.viewMu.Unlock()
				setupCancel()
				continue
			}
			log.Info("successfully created listview")
			l.viewVC = vc
			if staleView {
				l.reportErrorOnAllPendingTasks(errors.New("the ListView belonged to a previous vCenter session"))
			}

			l.waitForUpdatesContext, l.waitForUpdatesCancelFunc = context.WithCancel(context.Background())
			recreateView = false
		}
		// Built from the current view on every pass: ResetVirtualCenter may have
		// replaced it since the last one.
		filter := getListViewWaitFilter(l.listView)
		// What this wait belongs to, read while the view cannot change.
		waitCtx, generation := l.waitForUpdatesContext, l.viewGeneration
		if l.moveSignal == nil {
			l.moveSignal = make(chan struct{})
		}
		moveSignal := l.moveSignal

		log.Info("Starting listening for task updates...")
		log.Infof("waitForUpdatesContext %v", l.waitForUpdatesContext)
		pc, pcErr := property.DefaultCollector(vimClient).Create(setupCtx)
		if pcErr != nil {
			log.Errorf("failed to create PropertyCollector for WaitForUpdatesEx for ListView. error: %+v", pcErr)
			l.mu.Unlock()
			l.viewMu.Unlock()
			setupCancel()
			continue
		}
		l.isReady = true
		log.Infof("listview ready state is %v", l.isReady)
		l.mu.Unlock()
		l.viewMu.Unlock()
		setupCancel()
		// The wait and the cleanup of its collector run apart from this loop. Both
		// can take a long time on a session whose vCenter has gone away (govmomi
		// cancels the wait and destroys the filter with a context that never
		// ends, and the collector's destroy has its own budget), and none of it may
		// delay listening on the new view after ResetVirtualCenter moved it.
		waitDone := make(chan error, 1)
		go func() {
			err := property.WaitForUpdatesEx(waitCtx, pc, filter, func(updates []types.ObjectUpdate) bool {
				log.Debugf("Got %d property collector update(s)", len(updates))
				for _, update := range updates {
					for _, prop := range update.ChangeSet {
						log.Debugf("Got update for object %v properties %v", update.Obj, prop)
						// we don't need a lock at this line as we aren't accessing any map item
						go l.processTaskUpdate(prop)
					}
				}

				// this return value is used by the WaitForUpdates method.
				// we only want this true while running the unit tests so the test can finish
				return l.shouldStopListening
			})

			// Attempt to clean up the property collector using a new context to
			// ensure it goes through. This call *might* fail if the session's
			// auth has expired, but it is worth trying.
			destroyCtx, destroyCancel := context.WithTimeout(context.Background(), listViewCallTimeout)
			_ = pc.Destroy(destroyCtx)
			destroyCancel()
			waitDone <- err
		}()
		var err error
		select {
		case err = <-waitDone:
		case <-moveSignal:
			log.Info("the ListView was moved to a new vCenter session; listening there without waiting " +
				"for the previous collector to be cleaned up")
			continue
		}

		// if property collector returns any errors,
		// we want to immediately return a fault for all the pending tasks in the map
		// note: this is not a task error but an error from the vc
		if err != nil {
			l.mu.RLock()
			moved := l.viewGeneration != generation
			l.mu.RUnlock()
			if moved {
				// Expected after a reload: the old session ended under the wait
				// that ResetVirtualCenter cancelled.
				log.Infof("WaitForUpdates on the previous vCenter session ended: %v", err)
			} else {
				log.Errorf("WaitForUpdates returned err: %v for vc: %+v", err, l.vc().Config.Host)
			}
			if err := l.viewMu.Lock(l.ctx); err != nil {
				log.Errorf("failed to acquire listview lock after collector failure: %v", err)
				return
			}
			log.Info("waiting for lock before setting listview ready state to false")
			l.mu.Lock()
			log.Info("acquired lock before setting listview ready state to false")
			if l.viewGeneration != generation {
				// ResetVirtualCenter cancelled this wait to move the view to another
				// session, and already put every pending task on the new view. That
				// is not a vCenter failure: nothing is reported, and the next pass
				// waits on the new view.
				l.mu.Unlock()
				l.viewMu.Unlock()
				log.Infof("the ListView was moved to a new vCenter session; restarting the wait there")
				continue
			}
			recreateView = true
			log.Infof("setting listview ready state to false. current ready state: %v", l.isReady)
			l.isReady = false
			log.Infof("listview ready state is %v", l.isReady)
			l.mu.Unlock()
			l.reportErrorOnAllPendingTasks(err)
			l.viewMu.Unlock()
		}
		// use case: unit tests: this will help us stop listening
		// and finish the unit test
		if l.shouldStopListening {
			log.Infof("stopped listening for task updates")
			return
		}
	}
}

// reportErrorOnAllPendingTasks returns failure to all pending tasks in the map in case of vc failure
func (l *ListViewImpl) reportErrorOnAllPendingTasks(err error) {
	log := logger.GetLogger(context.Background())
	for _, taskDetails := range l.taskMap.GetAll() {
		result := TaskResult{
			TaskInfo: nil,
			Err:      fmt.Errorf("%w: %w", ErrTaskMonitoring, err),
		}
		// Non-blocking send
		select {
		case taskDetails.ResultCh <- result:
			log.Infof("reported error for task %+v", taskDetails.Reference)
		default:
			log.Warnf("failed to report error for task %+v: channel blocked", taskDetails.Reference)
		}
	}
}

// processTaskUpdate is processes each task update in a separate goroutine
func (l *ListViewImpl) processTaskUpdate(prop types.PropertyChange) {
	log := logger.GetLogger(l.ctx)
	log.Infof("processTaskUpdate for property change update: %+v", prop)
	taskInfo, ok := prop.Val.(types.TaskInfo)
	if !ok {
		log.Errorf("failed to cast taskInfo for property change update: %+v", prop)
		return
	}
	if taskInfo.State == types.TaskInfoStateQueued || taskInfo.State == types.TaskInfoStateRunning {
		return
	}
	result := TaskResult{}
	taskDetails, ok := l.taskMap.Get(taskInfo.Task)
	if !ok {
		// if vc sends a duplicate success event for a task,
		// and we've already processed an earlier success event for the same task
		// and removed it from our map, we will see this error
		log.Errorf("failed to retrieve receiver channel for task %+v", taskInfo.Task)
		return
	} else if taskInfo.State == types.TaskInfoStateError {
		result.TaskInfo = nil
		// Name the fault type as well: the localized message alone ("The
		// operation is not allowed in the current state") does not say which
		// fault it was, and this text reaches CR status and events.
		var message string
		if taskInfo.Error != nil {
			message = taskInfo.Error.LocalizedMessage
		}
		result.Err = fmt.Errorf("%w: %s (%s)", ErrTaskFailed, message, faultTypeName(taskInfo.Error))
	} else {
		result.TaskInfo = &taskInfo
		result.Err = nil
	}
	// Use a non-blocking send to prevent deadlocks when multiple goroutines
	// try to send to the same channel (e.g., due to duplicate task updates from vSphere)
	select {
	case taskDetails.ResultCh <- result:
		log.Infof("Successfully sent task result for task %+v", taskInfo.Task)
	default:
		// Channel is full/blocked, which means another goroutine already sent the result
		// This can happen when vSphere sends duplicate task update events
		log.Warnf("result channel full for task %+v, ignoring duplicate update", taskInfo.Task)
	}
}

// RemoveTasksMarkedForDeletion goes over the list of tasks in the map
// and removes tasks that have been marked for deletion
func RemoveTasksMarkedForDeletion(l *ListViewImpl) {
	ctx, cancel := context.WithTimeout(logger.NewContextWithLogger(context.Background()), listViewCallTimeout)
	defer cancel()
	// Tasks are marked only after a failed removal, so there is usually
	// nothing to purge, and that case takes no lock at all.
	if !hasTasksMarkedForRemoval(l.taskMap) {
		return
	}
	// Exclusive, unlike RemoveTask. The purge works from a snapshot of the map:
	// under a shared hold an AddTask that re-registers a marked task could run
	// between the snapshot and the purge, which would then remove the fresh
	// registration from both the view and the map, and its waiter would never
	// hear back.
	if err := l.viewMu.Lock(ctx); err != nil {
		return
	}
	defer l.viewMu.Unlock()
	log := logger.GetLogger(ctx)
	if l.listView == nil {
		log.Errorf("ListView is empty. Will attempt to remove invalid tasks in next attempt. ")
		return
	}
	log.Debugf("pending tasks count before purging: %v", l.taskMap.Count())
	var tasksToDelete []types.ManagedObjectReference
	for _, taskDetails := range l.taskMap.GetAll() {
		if taskDetails.MarkedForRemoval {
			if ctx.Err() != nil {
				break
			}
			_, err := l.listView.Remove(ctx, []types.ManagedObjectReference{taskDetails.Reference})
			if err != nil {
				log.Errorf("failed to remove task from ListView. error: %+v", err)
				continue
			}
			tasksToDelete = append(tasksToDelete, taskDetails.Reference)
		}
	}
	for _, task := range tasksToDelete {
		l.taskMap.Delete(task)
	}
	log.Debugf("pending tasks count after purging: %v", l.taskMap.Count())
}

// hasTasksMarkedForRemoval reports whether any task in the map is marked for
// removal.
func hasTasksMarkedForRemoval(taskMap InMemoryMapIf) bool {
	for _, taskDetails := range taskMap.GetAll() {
		if taskDetails.MarkedForRemoval {
			return true
		}
	}
	return false
}

// MarkTaskForDeletion marks a given task MoRef for deletion by setting a boolean flag in the TaskDetails object
func (l *ListViewImpl) MarkTaskForDeletion(ctx context.Context, taskMoRef types.ManagedObjectReference) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), listViewCallTimeout)
	defer cancel()
	if err := l.viewMu.RLock(ctx); err != nil {
		return fmt.Errorf("%w: %w", ErrTaskMonitoring, err)
	}
	defer l.viewMu.RUnlock()
	log := logger.GetLogger(ctx)
	// One map operation: viewMu is only held shared here, so a separate Get
	// and Upsert could write back a stale copy over a concurrent change.
	if !l.taskMap.MarkForRemoval(taskMoRef) {
		return logger.LogNewErrorf(log, "failed to retrieve taskDetails for %+v", taskMoRef)
	}
	log.Infof("%v marked for deletion", taskMoRef)
	return nil
}
