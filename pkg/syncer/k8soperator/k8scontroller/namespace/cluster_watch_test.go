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

package namespace

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// switchableMapper is a RESTMapper whose answer for the Cluster kind a test can change while the code under
// test polls it.
type switchableMapper struct {
	meta.RESTMapper
	mu     sync.Mutex
	served bool
	err    error // returned instead of an answer while set
	calls  int
}

func (m *switchableMapper) RESTMapping(gk schema.GroupKind, versions ...string) (*meta.RESTMapping, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	if m.err != nil {
		return nil, m.err
	}
	if !m.served {
		return nil, &meta.NoKindMatchError{GroupKind: gk, SearchedVersions: versions}
	}
	return &meta.RESTMapping{
		GroupVersionKind: clusterGVK,
		Resource:         clusterGVK.GroupVersion().WithResource("clusters"),
		Scope:            meta.RESTScopeNamespace,
	}, nil
}

func (m *switchableMapper) set(served bool, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.served, m.err = served, err
}

func (m *switchableMapper) callCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

// fakeController records the sources it is asked to watch.
type fakeController struct {
	mu      sync.Mutex
	watched []source.Source
	err     error
}

func (c *fakeController) Watch(src source.Source) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.watched = append(c.watched, src)
	return c.err
}

func (c *fakeController) watchCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.watched)
}

// fakeManager records the runnables added to it.
type fakeManager struct {
	runnables []manager.Runnable
}

func (m *fakeManager) Add(r manager.Runnable) error {
	m.runnables = append(m.runnables, r)
	return nil
}

// testSource stands in for the Cluster source; the fakes never start it.
type testSource struct{}

func (testSource) Start(context.Context, workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	return nil
}

func shortRetryInterval(t *testing.T) {
	t.Helper()
	old := clusterWatchRetryInterval
	clusterWatchRetryInterval = 5 * time.Millisecond
	t.Cleanup(func() { clusterWatchRetryInterval = old })
}

// runRunnable starts the single runnable added to mgr and returns a channel that receives its result.
func runRunnable(t *testing.T, ctx context.Context, mgr *fakeManager) <-chan error {
	t.Helper()
	if len(mgr.runnables) != 1 {
		t.Fatalf("manager has %d runnables, want 1", len(mgr.runnables))
	}
	done := make(chan error, 1)
	go func() { done <- mgr.runnables[0].Start(ctx) }()
	return done
}

func waitDone(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("runnable did not return")
		return nil
	}
}

func TestWatchClustersWhenServedAtStartup(t *testing.T) {
	mapper := &switchableMapper{served: true}
	mgr := &fakeManager{}
	c := &fakeController{}
	if err := watchClustersWhenServed(mapper, mgr, c, testSource{}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if c.watchCount() != 1 {
		t.Errorf("Watch called %d times, want 1", c.watchCount())
	}
	if len(mgr.runnables) != 0 {
		t.Errorf("added %d runnables, want none when the kind is served", len(mgr.runnables))
	}
}

// VKS is installed or upgraded after CSI: the watch is added once the kind appears, and the goroutine ends.
func TestWatchClustersWhenServedLater(t *testing.T) {
	shortRetryInterval(t)
	mapper := &switchableMapper{}
	mgr := &fakeManager{}
	c := &fakeController{}
	if err := watchClustersWhenServed(mapper, mgr, c, testSource{}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if c.watchCount() != 0 {
		t.Fatalf("Watch called before the kind is served")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runRunnable(t, ctx, mgr)

	// Let it poll a few times while the kind is still missing.
	deadline := time.Now().Add(5 * time.Second)
	for mapper.callCount() < 4 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if c.watchCount() != 0 {
		t.Fatalf("Watch called while the kind is not served")
	}

	mapper.set(true, nil)
	if err := waitDone(t, done); err != nil {
		t.Fatalf("runnable returned %v", err)
	}
	if c.watchCount() != 1 {
		t.Errorf("Watch called %d times, want 1", c.watchCount())
	}
	// The poll stopped with the runnable: no more lookups.
	calls := mapper.callCount()
	time.Sleep(20 * time.Millisecond)
	if mapper.callCount() != calls {
		t.Errorf("mapper still polled after the watch was added")
	}
}

func TestWatchClustersWhenServedStopsWithTheManager(t *testing.T) {
	shortRetryInterval(t)
	mgr := &fakeManager{}
	c := &fakeController{}
	if err := watchClustersWhenServed(&switchableMapper{}, mgr, c, testSource{}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := runRunnable(t, ctx, mgr)
	cancel()
	if err := waitDone(t, done); err != nil {
		t.Fatalf("runnable returned %v, want nil when the manager stops", err)
	}
	if c.watchCount() != 0 {
		t.Errorf("Watch called %d times, want 0", c.watchCount())
	}
}

// A lookup error while polling is retried, not fatal: the API server may be restarting during an upgrade.
func TestWatchClustersWhenServedRetriesErrors(t *testing.T) {
	shortRetryInterval(t)
	mapper := &switchableMapper{}
	mgr := &fakeManager{}
	c := &fakeController{}
	if err := watchClustersWhenServed(mapper, mgr, c, testSource{}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	mapper.set(false, errors.New("connection refused"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runRunnable(t, ctx, mgr)

	start := mapper.callCount()
	deadline := time.Now().Add(5 * time.Second)
	for mapper.callCount() < start+3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	mapper.set(true, nil)
	if err := waitDone(t, done); err != nil {
		t.Fatalf("runnable returned %v", err)
	}
	if c.watchCount() != 1 {
		t.Errorf("Watch called %d times, want 1", c.watchCount())
	}
}

func TestWatchClustersWhenServedReportsWatchFailure(t *testing.T) {
	shortRetryInterval(t)
	mapper := &switchableMapper{}
	mgr := &fakeManager{}
	c := &fakeController{err: errors.New("boom")}
	if err := watchClustersWhenServed(mapper, mgr, c, testSource{}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	mapper.set(true, nil)
	if err := waitDone(t, runRunnable(t, context.Background(), mgr)); err == nil {
		t.Fatal("expected the Watch error to be returned")
	}
}

// An error other than "no match" at setup still fails setup, as before.
func TestWatchClustersWhenServedSetupError(t *testing.T) {
	mgr := &fakeManager{}
	c := &fakeController{}
	err := watchClustersWhenServed(&switchableMapper{err: errors.New("boom")}, mgr, c, testSource{})
	if err == nil {
		t.Fatal("expected an error")
	}
	if c.watchCount() != 0 || len(mgr.runnables) != 0 {
		t.Errorf("watched %d, added %d runnables; want neither", c.watchCount(), len(mgr.runnables))
	}
}

// With aggregated discovery, controller-runtime's RESTMapper reports a version the server does not serve as
// ErrResourceDiscoveryFailed wrapping a NotFound. That must count as "not served", not as a setup error.
func TestClusterKindServedTreatsDiscoveryNotFoundAsNotServed(t *testing.T) {
	gv := clusterGVK.GroupVersion()
	discoveryErr := &apiutil.ErrResourceDiscoveryFailed{
		gv: apierrors.NewNotFound(schema.GroupResource{Group: gv.Group, Resource: "clusters"}, ""),
	}
	served, err := clusterKindServed(&switchableMapper{err: discoveryErr})
	if err != nil || served {
		t.Errorf("clusterKindServed = %v, %v; want false, nil", served, err)
	}
}
