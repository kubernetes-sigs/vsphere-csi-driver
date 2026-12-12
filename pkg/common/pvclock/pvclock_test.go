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

package pvclock

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitForRefs(t *testing.T, l *Locks, key string, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for l.refCount(key) != want {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d references on %q, have %d", want, key, l.refCount(key))
		}
		time.Sleep(time.Millisecond)
	}
}

// TestUnlockWhileWaitersQueuedKeepsExclusion covers the sequence where the
// holder releases while one caller waits and a new caller arrives afterwards.
func TestUnlockWhileWaitersQueuedKeepsExclusion(t *testing.T) {
	l := New()
	const key = "ns/pvc"
	var holders, maxHolders int32

	enter := func() {
		n := atomic.AddInt32(&holders, 1)
		for {
			m := atomic.LoadInt32(&maxHolders)
			if n <= m || atomic.CompareAndSwapInt32(&maxHolders, m, n) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		atomic.AddInt32(&holders, -1)
	}

	unlockA := l.Lock(key)
	var wg sync.WaitGroup
	for i := 2; i <= 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			unlock := l.Lock(key)
			defer unlock()
			enter()
		}()
		waitForRefs(t, l, key, i)
	}
	unlockA()
	wg.Wait()

	if maxHolders > 1 {
		t.Fatalf("saw %d holders at the same time", maxHolders)
	}
	if got := l.refCount(key); got != 0 {
		t.Fatalf("expected no references left, have %d", got)
	}
	if len(l.entries) != 0 {
		t.Fatalf("expected no entries left, have %d", len(l.entries))
	}
}

func TestStressKeepsExclusionAndLeavesNoEntries(t *testing.T) {
	l := New()
	keys := []string{"ns/a", "ns/b", "ns/c"}
	holders := make(map[string]*int32, len(keys))
	for _, k := range keys {
		holders[k] = new(int32)
	}
	var violations int32
	var wg sync.WaitGroup
	for g := 0; g < 50; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				key := keys[(g+i)%len(keys)]
				unlock := l.Lock(key)
				if atomic.AddInt32(holders[key], 1) != 1 {
					atomic.AddInt32(&violations, 1)
				}
				atomic.AddInt32(holders[key], -1)
				unlock()
			}
		}(g)
	}
	wg.Wait()

	if violations != 0 {
		t.Fatalf("mutual exclusion was violated %d times", violations)
	}
	if len(l.entries) != 0 {
		t.Fatalf("expected no entries left, have %d", len(l.entries))
	}
}

func TestDifferentKeysDoNotBlockEachOther(t *testing.T) {
	l := New()
	unlockA := l.Lock("ns/a")
	defer unlockA()

	done := make(chan struct{})
	go func() {
		l.Lock("ns/b")()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("lock on a different key blocked")
	}
}

func TestUnlockTwiceIsNoOp(t *testing.T) {
	l := New()
	unlock := l.Lock("ns/a")
	second := l.Lock("ns/b")
	unlock()
	unlock()
	if got := l.refCount("ns/a"); got != 0 {
		t.Fatalf("expected 0 references on ns/a, have %d", got)
	}
	if got := l.refCount("ns/b"); got != 1 {
		t.Fatalf("expected 1 reference on ns/b, have %d", got)
	}
	second()
}
