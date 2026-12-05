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

package k8sorchestrator

import (
	"context"
	"testing"
	"time"

	restclient "k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
)

func TestWaitForZoneInformerSyncTimesOut(t *testing.T) {
	start := time.Now()
	err := waitForZoneInformerSync(context.Background(), func() bool { return false }, 50*time.Millisecond)
	if err == nil {
		t.Fatal("expected an error when the informer never syncs")
	}
	if time.Since(start) > 5*time.Second {
		t.Errorf("wait should have ended near the timeout, took %v", time.Since(start))
	}
}

func TestWaitForZoneInformerSyncSucceeds(t *testing.T) {
	if err := waitForZoneInformerSync(context.Background(), func() bool { return true }, time.Second); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestWaitForZoneInformerSyncStopsWhenContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := waitForZoneInformerSync(ctx, func() bool { return false }, time.Hour); err == nil {
		t.Fatal("expected an error when the context is already canceled")
	}
}

// stubZoneInformer is a SharedIndexInformer whose sync state is fixed. Run blocks until stopCh closes
// and then closes stopped.
type stubZoneInformer struct {
	cache.SharedIndexInformer
	synced  bool
	stopped chan struct{}
}

func newStubZoneInformer(synced bool) *stubZoneInformer {
	return &stubZoneInformer{synced: synced, stopped: make(chan struct{})}
}

func (s *stubZoneInformer) Run(stopCh <-chan struct{}) {
	<-stopCh
	close(s.stopped)
}

func (s *stubZoneInformer) HasSynced() bool { return s.synced }

// A failed attempt must stop its informer and leave the state so the next attempt runs with a new
// informer. This used to reset a sync.Once from inside its own Do, which is a fatal error.
func TestStartZonesInformerRetriesAfterFailure(t *testing.T) {
	zoneInformerLock.Lock()
	defer zoneInformerLock.Unlock()
	oldInformer, oldStarted := zoneInformer, zoneInformerStarted
	zoneInformer, zoneInformerStarted = nil, false
	defer func() { zoneInformer, zoneInformerStarted = oldInformer, oldStarted }()

	ctx := context.Background()
	cfg := &restclient.Config{}

	first := newStubZoneInformer(false)
	err := startZonesInformerLocked(ctx, cfg, "ns", 50*time.Millisecond,
		func(*restclient.Config) (cache.SharedIndexInformer, error) { return first, nil })
	if err == nil {
		t.Fatal("expected an error when the informer never syncs")
	}
	select {
	case <-first.stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the failed attempt's informer was not stopped")
	}
	if zoneInformerStarted || zoneInformer != nil {
		t.Fatalf("a failed attempt must not publish the informer: started=%v informer=%v",
			zoneInformerStarted, zoneInformer)
	}

	second := newStubZoneInformer(true)
	err = startZonesInformerLocked(ctx, cfg, "ns", time.Second,
		func(*restclient.Config) (cache.SharedIndexInformer, error) { return second, nil })
	if err != nil {
		t.Fatalf("retry failed: %v", err)
	}
	if !zoneInformerStarted || zoneInformer != cache.SharedIndexInformer(second) {
		t.Fatal("the retry should publish its informer and mark the zone informer started")
	}
}
