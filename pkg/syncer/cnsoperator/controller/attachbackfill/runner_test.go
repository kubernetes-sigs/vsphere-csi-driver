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
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// fakeResolver records the PVCs it is asked to resolve and answers from a function.
type fakeResolver struct {
	mu     sync.Mutex
	calls  []types.NamespacedName
	answer func(key types.NamespacedName, attempt int) (Outcome, error)
	// reason is returned with every OutcomeRequeue answer.
	reason string
}

func (f *fakeResolver) Resolve(_ context.Context, key types.NamespacedName) (Result, error) {
	f.mu.Lock()
	f.calls = append(f.calls, key)
	attempt := 0
	for _, c := range f.calls {
		if c == key {
			attempt++
		}
	}
	f.mu.Unlock()
	if f.answer == nil {
		return Result{Outcome: OutcomeSynced}, nil
	}
	outcome, err := f.answer(key, attempt)
	res := Result{Outcome: outcome}
	if outcome == OutcomeRequeue {
		res.Reason = f.reason
	}
	return res, err
}

func (f *fakeResolver) called() []types.NamespacedName {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]types.NamespacedName(nil), f.calls...)
}

func pvcLister(t *testing.T, pvcs ...*v1.PersistentVolumeClaim) corelisters.PersistentVolumeClaimLister {
	t.Helper()
	idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc,
		cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for _, pvc := range pvcs {
		require.NoError(t, idx.Add(pvc))
	}
	return corelisters.NewPersistentVolumeClaimLister(idx)
}

func syncedPVC(name string) *v1.PersistentVolumeClaim {
	return &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "ns1", Name: name,
		Annotations: map[string]string{attachintent.AttachStateSyncedKey: attachintent.AttachStateSyncedValue}}}
}

func newTestRunner(t *testing.T, resolver pvcResolver, lister corelisters.PersistentVolumeClaimLister) *runner {
	t.Helper()
	r := newRunner(NewQueue(), resolver, newCtrlClient(t), lister,
		func(context.Context) bool { return true },
		func(context.Context) error { return nil }, make(chan struct{}))
	r.workers = 1
	r.backoff = workqueue.NewTypedItemExponentialFailureRateLimiter[types.NamespacedName](
		time.Millisecond, 5*time.Millisecond)
	r.retryMin, r.retryMax, r.stuckDelay = time.Millisecond, 5*time.Millisecond, 5*time.Millisecond
	return r
}

// runUntil starts the runner and waits until the resolver has been called n times, then stops it.
func runUntil(t *testing.T, r *runner, f *fakeResolver, n int) {
	t.Helper()
	ctx, cancel := context.WithCancel(logger.NewContextWithLogger(context.Background()))
	done := make(chan error, 1)
	go func() { done <- r.Start(ctx) }()
	require.Eventually(t, func() bool { return len(f.called()) >= n }, 5*time.Second, time.Millisecond)
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the runner did not stop after the context was cancelled")
	}
}

func TestRunnerDrainsPriorityQueueBeforeBackground(t *testing.T) {
	f := &fakeResolver{}
	r := newTestRunner(t, f, pvcLister(t))
	r.queue.AddBackground(key("b1"))
	r.queue.AddBackground(key("b2"))
	r.queue.AddPriority(key("p1"))
	r.queue.AddPriority(key("p2"))

	runUntil(t, r, f, 4)

	assert.Equal(t, []types.NamespacedName{key("p1"), key("p2"), key("b1"), key("b2")}, f.called()[:4])
}

func TestRunnerSeedsBackgroundFromBothAttachmentKinds(t *testing.T) {
	f := &fakeResolver{}
	r := newTestRunner(t, f, pvcLister(t))
	r.cacheReader = newCtrlClient(t,
		batchCR("ns1", "cnsba-1", []string{"data-1", "logs-1"}, []string{"data-1"}),
		batchCR("ns1", "cnsba-2", []string{"data-1"}, nil),
		legacyCR("ns1", "vm-c-vol1", "cache-1"),
		legacyCR("ns2", "vm-d-vol1", "cache-1"))

	runUntil(t, r, f, 4)

	assert.ElementsMatch(t, []types.NamespacedName{
		key("data-1"), key("logs-1"), key("cache-1"), {Namespace: "ns2", Name: "cache-1"},
	}, f.called())
}

func TestRunnerSkipsSyncedPVCsWithoutResolving(t *testing.T) {
	f := &fakeResolver{}
	r := newTestRunner(t, f, pvcLister(t, syncedPVC("done-1"), syncedPVC("done-2")))
	r.cacheReader = newCtrlClient(t,
		batchCR("ns1", "cnsba-1", []string{"done-1", "todo-1"}, nil),
		legacyCR("ns1", "vm-c-vol1", "done-2"))
	r.queue.AddPriority(key("prio-1"))

	runUntil(t, r, f, 2)

	assert.ElementsMatch(t, []types.NamespacedName{key("prio-1"), key("todo-1")}, f.called())
	p, b := r.queue.Len()
	assert.Equal(t, 0, p+b)
}

func TestRunnerSkipsSyncedBackgroundKeyTakenByWorker(t *testing.T) {
	f := &fakeResolver{}
	r := newTestRunner(t, f, pvcLister(t, syncedPVC("done-1")))
	// The key is queued directly, so only the worker-side check can skip it.
	r.queue.AddBackground(key("done-1"))
	r.queue.AddBackground(key("todo-1"))

	runUntil(t, r, f, 1)

	assert.Equal(t, []types.NamespacedName{key("todo-1")}, f.called())
}

func TestRunnerResolvesPriorityKeyEvenWhenTheInformerShowsItSynced(t *testing.T) {
	f := &fakeResolver{}
	// The informer can still hold a deleted PVC of the same name that was synced.
	r := newTestRunner(t, f, pvcLister(t, syncedPVC("data")))
	r.queue.AddPriority(key("data"))

	runUntil(t, r, f, 1)

	assert.Equal(t, []types.NamespacedName{key("data")}, f.called())
}

func TestRunnerRequeuesAfterBackoffInSameTier(t *testing.T) {
	f := &fakeResolver{answer: func(k types.NamespacedName, attempt int) (Outcome, error) {
		switch {
		case k == key("p1") && attempt == 1:
			return OutcomeRequeue, nil
		case k == key("b1") && attempt == 1:
			return OutcomeSynced, errors.New("api error")
		}
		return OutcomeSynced, nil
	}}
	r := newTestRunner(t, f, pvcLister(t))
	r.queue.AddPriority(key("p1"))
	r.queue.AddBackground(key("b1"))

	runUntil(t, r, f, 4)

	calls := f.called()
	assert.Equal(t, key("p1"), calls[0])
	// The requeued priority key comes back before the background key's retry.
	count := map[types.NamespacedName]int{}
	for _, c := range calls {
		count[c]++
	}
	assert.Equal(t, 2, count[key("p1")])
	assert.Equal(t, 2, count[key("b1")])
}

func TestRunnerForgetsBackoffAfterSuccess(t *testing.T) {
	f := &fakeResolver{answer: func(_ types.NamespacedName, attempt int) (Outcome, error) {
		if attempt == 1 {
			return OutcomeRequeue, nil
		}
		return OutcomeSynced, nil
	}}
	r := newTestRunner(t, f, pvcLister(t))
	r.queue.AddBackground(key("a"))

	runUntil(t, r, f, 2)

	require.Eventually(t, func() bool { return r.backoff.NumRequeues(key("a")) == 0 },
		time.Second, time.Millisecond)
}

func TestRunnerStopsBeforeCachesSync(t *testing.T) {
	f := &fakeResolver{}
	r := newTestRunner(t, f, pvcLister(t))
	r.waitForCaches = func(context.Context) bool { return false }
	r.queue.AddPriority(key("p1"))

	err := r.Start(logger.NewContextWithLogger(context.Background()))

	assert.NoError(t, err)
	assert.Empty(t, f.called())
}

func TestRunnerStopsWithoutDrainingTheQueue(t *testing.T) {
	release := make(chan struct{})
	f := &fakeResolver{answer: func(types.NamespacedName, int) (Outcome, error) {
		<-release
		return OutcomeSynced, nil
	}}
	r := newTestRunner(t, f, pvcLister(t))
	for i := 0; i < 50; i++ {
		r.queue.AddBackground(types.NamespacedName{Namespace: "ns1", Name: fmt.Sprintf("pvc-%d", i)})
	}
	ctx, cancel := context.WithCancel(logger.NewContextWithLogger(context.Background()))
	done := make(chan error, 1)
	go func() { done <- r.Start(ctx) }()
	require.Eventually(t, func() bool { return len(f.called()) == 1 }, 5*time.Second, time.Millisecond)

	// Cancel while the first PVC is being resolved, then let that call return.
	cancel()
	close(release)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the runner did not stop after the context was cancelled")
	}
	assert.Len(t, f.called(), 1, "the keys left in the queue must not be resolved after the context is cancelled")
}

// pvcStore is a fake PVC informer shared by a resolver and a lister, so that a resolved PVC shows
// up as synced, the way the informer copy does after the real resolver patches it.
type pvcStore struct {
	mu       sync.Mutex
	synced   map[types.NamespacedName]bool
	resolved map[types.NamespacedName]int
	// stopAfter cancels the runner's context once this many PVCs have been resolved. Zero disables it.
	stopAfter int
	cancel    context.CancelFunc
}

func newPVCStore() *pvcStore {
	return &pvcStore{synced: map[types.NamespacedName]bool{}, resolved: map[types.NamespacedName]int{}}
}

func (s *pvcStore) Resolve(_ context.Context, key types.NamespacedName) (Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resolved[key]++
	s.synced[key] = true
	if s.stopAfter > 0 && len(s.resolved) >= s.stopAfter && s.cancel != nil {
		s.cancel()
	}
	return Result{Outcome: OutcomeSynced}, nil
}

func (s *pvcStore) isSynced(key types.NamespacedName) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.synced[key]
}

// lister returns a PVC lister that reports a PVC as synced once the store has resolved it.
func (s *pvcStore) lister(t *testing.T) corelisters.PersistentVolumeClaimLister {
	t.Helper()
	return &storeLister{store: s, inner: pvcLister(t)}
}

type storeLister struct {
	store *pvcStore
	inner corelisters.PersistentVolumeClaimLister
}

func (l *storeLister) List(selector labels.Selector) ([]*v1.PersistentVolumeClaim, error) {
	return l.inner.List(selector)
}

func (l *storeLister) PersistentVolumeClaims(namespace string) corelisters.PersistentVolumeClaimNamespaceLister {
	return &storeNamespaceLister{store: l.store, namespace: namespace, inner: l.inner.PersistentVolumeClaims(namespace)}
}

type storeNamespaceLister struct {
	store     *pvcStore
	namespace string
	inner     corelisters.PersistentVolumeClaimNamespaceLister
}

func (l *storeNamespaceLister) List(selector labels.Selector) ([]*v1.PersistentVolumeClaim, error) {
	return l.inner.List(selector)
}

func (l *storeNamespaceLister) Get(name string) (*v1.PersistentVolumeClaim, error) {
	if l.store.isSynced(types.NamespacedName{Namespace: l.namespace, Name: name}) {
		return syncedPVC(name), nil
	}
	return l.inner.Get(name)
}

// startRunner runs the runner in the background and returns a function that waits for Start to
// return, failing the test if it does not.
func startRunner(t *testing.T, ctx context.Context, r *runner) func() {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- r.Start(ctx) }()
	return func() {
		t.Helper()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("the runner did not return")
		}
	}
}

func doneConfigMaps(t *testing.T, client *fake.Clientset) int {
	t.Helper()
	creates := 0
	for _, a := range client.Actions() {
		if a.Matches("create", "configmaps") {
			creates++
		}
	}
	return creates
}

func TestRunnerResumesAfterInterruptionAndWritesDoneOnce(t *testing.T) {
	store := newPVCStore()
	crs := []client.Object{}
	for i := 0; i < 10; i++ {
		crs = append(crs, legacyCR("ns1", fmt.Sprintf("vm-vol%d", i), fmt.Sprintf("pvc-%d", i)))
	}
	k8s := fake.NewSimpleClientset()
	markDone := func(ctx context.Context) error {
		return attachintent.MarkBackfillDone(ctx, k8s, "vmware-system-csi")
	}
	newRunnerFor := func() *runner {
		r := newTestRunner(t, store, store.lister(t))
		r.cacheReader = newCtrlClient(t, crs...)
		r.markDone = markDone
		return r
	}

	// The first leader is interrupted after 5 PVCs.
	ctx1, cancel1 := context.WithCancel(logger.NewContextWithLogger(context.Background()))
	store.stopAfter, store.cancel = 5, cancel1
	r1 := newRunnerFor()
	startRunner(t, ctx1, r1)()
	assert.Equal(t, 0, doneConfigMaps(t, k8s), "done must not be written for an interrupted backfill")
	assert.False(t, attachintent.NewBackfillDoneReader(k8s, "vmware-system-csi").IsDone(ctx1))
	resolvedBefore := len(store.resolved)
	assert.GreaterOrEqual(t, resolvedBefore, 5)
	assert.Less(t, resolvedBefore, 10)

	// The next leader resolves only what is left and then finishes by itself.
	store.stopAfter = 0
	ctx2, cancel2 := context.WithCancel(logger.NewContextWithLogger(context.Background()))
	defer cancel2()
	r2 := newRunnerFor()
	startRunner(t, ctx2, r2)()

	assert.Equal(t, 1, doneConfigMaps(t, k8s))
	assert.True(t, attachintent.NewBackfillDoneReader(k8s, "vmware-system-csi").IsDone(ctx2))
	assert.Len(t, store.resolved, 10)
	for key, n := range store.resolved {
		assert.Equal(t, 1, n, "PVC %s must be resolved once across both leaders", key)
	}
	select {
	case <-r2.finished:
	default:
		t.Fatal("the finished channel was not closed")
	}
}

func TestRunnerWritesDoneOnlyAfterRequeuedPVCSettles(t *testing.T) {
	var marked atomic.Int32
	f := &fakeResolver{reason: "batch attachment cnsba-1 is being deleted", answer: func(_ types.NamespacedName,
		attempt int) (Outcome, error) {
		if attempt < 3 {
			return OutcomeRequeue, nil
		}
		return OutcomeSynced, nil
	}}
	r := newTestRunner(t, f, pvcLister(t))
	r.markDone = func(context.Context) error {
		// Every attempt of the PVC has happened by the time done is written.
		assert.Len(t, f.called(), 3)
		marked.Add(1)
		return nil
	}
	r.queue.AddBackground(key("a"))

	ctx := logger.NewContextWithLogger(context.Background())
	startRunner(t, ctx, r)()

	assert.Equal(t, int32(1), marked.Load())
}

func TestRunnerWritesDoneForEmptyFill(t *testing.T) {
	f := &fakeResolver{}
	r := newTestRunner(t, f, pvcLister(t, syncedPVC("a")))
	r.cacheReader = newCtrlClient(t, legacyCR("ns1", "vm-vol1", "a"))
	var marked atomic.Int32
	r.markDone = func(context.Context) error { marked.Add(1); return nil }

	startRunner(t, logger.NewContextWithLogger(context.Background()), r)()

	assert.Empty(t, f.called())
	assert.Equal(t, int32(1), marked.Load())
}

type failingListReader struct {
	client.Reader
	failures int
	calls    int
}

func (f *failingListReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	f.calls++
	if f.calls <= f.failures {
		return errors.New("cache not ready")
	}
	return f.Reader.List(ctx, list, opts...)
}

func TestRunnerRetriesFillAndDoesNotFinishBeforeItSucceeds(t *testing.T) {
	f := &fakeResolver{}
	r := newTestRunner(t, f, pvcLister(t))
	reader := &failingListReader{Reader: newCtrlClient(t, legacyCR("ns1", "vm-vol1", "a")), failures: 2}
	r.cacheReader = reader
	var marked atomic.Int32
	r.markDone = func(context.Context) error {
		// Done is only written after the fill listed the CRs and the PVC was resolved.
		assert.Equal(t, []types.NamespacedName{key("a")}, f.called())
		marked.Add(1)
		return nil
	}

	startRunner(t, logger.NewContextWithLogger(context.Background()), r)()

	assert.Equal(t, int32(1), marked.Load())
	assert.Greater(t, reader.calls, 2)
}

func TestRunnerRetriesDoneMarkerWrite(t *testing.T) {
	r := newTestRunner(t, &fakeResolver{}, pvcLister(t))
	var attempts atomic.Int32
	r.markDone = func(context.Context) error {
		if attempts.Add(1) < 3 {
			return errors.New("api error")
		}
		return nil
	}

	startRunner(t, logger.NewContextWithLogger(context.Background()), r)()

	assert.Equal(t, int32(3), attempts.Load())
	select {
	case <-r.finished:
	default:
		t.Fatal("the finished channel was not closed")
	}
}

func TestRunnerDoesNotFinishWhenContextEndsDuringMarkerRetry(t *testing.T) {
	r := newTestRunner(t, &fakeResolver{}, pvcLister(t))
	ctx, cancel := context.WithCancel(logger.NewContextWithLogger(context.Background()))
	r.markDone = func(context.Context) error {
		cancel()
		return errors.New("api error")
	}

	startRunner(t, ctx, r)()

	select {
	case <-r.finished:
		t.Fatal("the finished channel must stay open when done was not written")
	default:
	}
}

func TestRunnerTracksStuckPVCs(t *testing.T) {
	var stuckSeen atomic.Bool
	f := &fakeResolver{reason: "batch attachment cnsba-1 is being deleted", answer: func(_ types.NamespacedName,
		attempt int) (Outcome, error) {
		if attempt < 10 {
			return OutcomeRequeue, nil
		}
		return OutcomeSynced, nil
	}}
	r := newTestRunner(t, f, pvcLister(t))
	r.markDone = func(context.Context) error {
		// By now the PVC has settled, so it is no longer stuck.
		r.mu.Lock()
		defer r.mu.Unlock()
		assert.Empty(t, r.stuck)
		return nil
	}
	r.queue.AddBackground(key("a"))
	go func() {
		for !stuckSeen.Load() {
			r.mu.Lock()
			reason, ok := r.stuck[key("a")]
			r.mu.Unlock()
			if ok {
				assert.Equal(t, "batch attachment cnsba-1 is being deleted", reason)
				stuckSeen.Store(true)
			}
			time.Sleep(time.Millisecond)
		}
	}()

	startRunner(t, logger.NewContextWithLogger(context.Background()), r)()

	assert.True(t, stuckSeen.Load(), "the PVC was never reported as stuck")
}

func TestRunnerStuckSummaryIsBoundedAndSorted(t *testing.T) {
	r := newTestRunner(t, &fakeResolver{}, pvcLister(t))
	assert.Equal(t, "", r.stuckSummaryLocked())
	for i := 0; i < maxStuckLogged+5; i++ {
		r.stuck[key(fmt.Sprintf("pvc-%02d", i))] = "reason"
	}

	summary := r.stuckSummaryLocked()

	assert.Equal(t, maxStuckLogged, strings.Count(summary, "(reason)"))
	assert.Contains(t, summary, "ns1/pvc-00 (reason)")
	assert.NotContains(t, summary, "pvc-24")
}

func TestRunnerProgressLineOnlyOnEveryNthSettledPVC(t *testing.T) {
	r := newTestRunner(t, &fakeResolver{}, pvcLister(t))
	r.stuck[key("stuck-a")] = "reason a"
	r.stuck[key("stuck-b")] = "reason b"
	synced := func(p *progress) { p.synced++ }

	for i := 1; i < progressEvery; i++ {
		_, line := r.settle(key(fmt.Sprintf("pvc-%d", i)), synced)
		require.Empty(t, line, "settled PVC %d must not produce a progress line", i)
	}
	// Settling a stuck PVC on the line boundary reports it as no longer stuck and leaves it out.
	wasStuck, line := r.settle(key("stuck-a"), synced)

	assert.True(t, wasStuck)
	assert.Contains(t, line, fmt.Sprintf("%d PVC(s) settled", progressEvery))
	assert.Contains(t, line, "stuck: 1 [ns1/stuck-b (reason b)]")
	assert.NotContains(t, line, "stuck-a")
}

func TestRunnerCountsSettledPVCsByOutcome(t *testing.T) {
	f := &fakeResolver{answer: func(k types.NamespacedName, _ int) (Outcome, error) {
		switch k.Name {
		case "already":
			return OutcomeAlreadySynced, nil
		case "gone":
			return OutcomePVCGone, nil
		}
		return OutcomeSynced, nil
	}}
	r := newTestRunner(t, f, pvcLister(t, syncedPVC("skip")))
	for _, name := range []string{"a", "already", "gone", "skip"} {
		r.queue.AddBackground(key(name))
	}

	startRunner(t, logger.NewContextWithLogger(context.Background()), r)()

	assert.Equal(t, progress{synced: 1, alreadySynced: 1, gone: 1, skipped: 1}, r.stats)
}
