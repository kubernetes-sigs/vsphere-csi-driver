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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// fakeResolver records the PVCs it is asked to resolve and answers from a function.
type fakeResolver struct {
	mu     sync.Mutex
	calls  []types.NamespacedName
	answer func(key types.NamespacedName, attempt int) (Outcome, error)
}

func (f *fakeResolver) Resolve(_ context.Context, key types.NamespacedName) (Outcome, error) {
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
		return OutcomeSynced, nil
	}
	return f.answer(key, attempt)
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
		func(context.Context) bool { return true })
	r.workers = 1
	r.backoff = workqueue.NewTypedItemExponentialFailureRateLimiter[types.NamespacedName](
		time.Millisecond, 5*time.Millisecond)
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
