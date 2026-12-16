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
	"container/list"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

// queueTier is the tier of the backfill queue that a key waits in.
type queueTier int

const (
	tierBackground queueTier = iota
	tierPriority
)

// queueItem is the state the queue keeps for a key that is waiting.
type queueItem struct {
	tier queueTier
	elem *list.Element
}

// Queue is the work queue of the attach-state backfill. It holds PVC keys in two tiers. Get serves
// the priority tier before the background tier. A key is queued at most once: adding a key to the
// priority tier moves it there from the background tier. The client-go workqueue cannot do this,
// because it cannot move a key between two queues or deduplicate across them.
//
// A key that is added while a worker holds it (between Get and Done) is queued again by Done, in
// the highest tier that was requested. Queue is safe for concurrent use.
type Queue struct {
	mu       sync.Mutex
	cond     *sync.Cond
	priority *list.List
	backgr   *list.List
	waiting  map[types.NamespacedName]*queueItem
	// processing holds the keys that Get handed out and Done has not returned yet.
	processing map[types.NamespacedName]struct{}
	// deferred holds the keys added while processing, with the highest tier requested.
	deferred map[types.NamespacedName]queueTier
	// delayed holds the keys that wait for a timer before they are queued, with the highest tier
	// requested while waiting.
	delayed  map[types.NamespacedName]*delayedItem
	shutdown bool
}

// delayedItem is a key that is queued after a delay.
type delayedItem struct {
	tier  queueTier
	timer *time.Timer
}

// NewQueue returns an empty Queue.
func NewQueue() *Queue {
	q := &Queue{
		priority:   list.New(),
		backgr:     list.New(),
		waiting:    make(map[types.NamespacedName]*queueItem),
		processing: make(map[types.NamespacedName]struct{}),
		deferred:   make(map[types.NamespacedName]queueTier),
		delayed:    make(map[types.NamespacedName]*delayedItem),
	}
	q.cond = sync.NewCond(&q.mu)
	return q
}

// AddPriority queues the key in the priority tier. A key that waits in the background tier is
// moved to the back of the priority tier. A key that already waits in the priority tier keeps its
// place.
func (q *Queue) AddPriority(key types.NamespacedName) {
	q.add(key, tierPriority)
}

// AddBackground queues the key in the background tier. It does nothing if the key is already
// queued in either tier.
func (q *Queue) AddBackground(key types.NamespacedName) {
	q.add(key, tierBackground)
}

func (q *Queue) add(key types.NamespacedName, tier queueTier) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.addLocked(key, tier)
}

// addLocked queues the key now. A pending delayed add of the same key is cancelled, because the key
// is queued by this call. The caller holds q.mu.
func (q *Queue) addLocked(key types.NamespacedName, tier queueTier) {
	if q.shutdown {
		return
	}
	if d, ok := q.delayed[key]; ok {
		d.timer.Stop()
		delete(q.delayed, key)
		tier = max(tier, d.tier)
	}
	if _, busy := q.processing[key]; busy {
		if cur, ok := q.deferred[key]; !ok || tier > cur {
			q.deferred[key] = tier
		}
		return
	}
	q.enqueueLocked(key, tier)
}

// AddAfter queues the key in the given tier once the delay has passed. A key has at most one
// pending delayed add: a second call keeps the earlier timer and only raises its tier. An add that
// happens before the timer fires queues the key at once and cancels the timer. If the key was added
// again while a worker held it, Done queues it anyway, so no timer is started and only the tier of
// that add is raised.
func (q *Queue) AddAfter(key types.NamespacedName, tier queueTier, delay time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.shutdown {
		return
	}
	if cur, ok := q.deferred[key]; ok {
		q.deferred[key] = max(cur, tier)
		return
	}
	if d, ok := q.delayed[key]; ok {
		d.tier = max(d.tier, tier)
		return
	}
	item := &delayedItem{tier: tier}
	item.timer = time.AfterFunc(delay, func() {
		q.mu.Lock()
		defer q.mu.Unlock()
		// The entry is gone when an explicit add or ShutDown took over this key.
		if cur, ok := q.delayed[key]; !ok || cur != item {
			return
		}
		delete(q.delayed, key)
		if _, busy := q.processing[key]; busy {
			if cur, ok := q.deferred[key]; !ok || item.tier > cur {
				q.deferred[key] = item.tier
			}
			return
		}
		q.enqueueLocked(key, item.tier)
	})
	q.delayed[key] = item
}

// enqueueLocked puts the key in the given tier, promoting it when it waits in a lower tier.
// The caller holds q.mu.
func (q *Queue) enqueueLocked(key types.NamespacedName, tier queueTier) {
	if item, ok := q.waiting[key]; ok {
		if tier <= item.tier {
			return
		}
		q.backgr.Remove(item.elem)
		item.tier = tierPriority
		item.elem = q.priority.PushBack(key)
		return
	}
	item := &queueItem{tier: tier}
	if tier == tierPriority {
		item.elem = q.priority.PushBack(key)
	} else {
		item.elem = q.backgr.PushBack(key)
	}
	q.waiting[key] = item
	q.cond.Signal()
}

// Get blocks until a key is available and returns it with the tier it was served from, priority
// tier first. The caller must call Done for the key. After ShutDown, Get returns shutdown=true once
// the queue is empty.
func (q *Queue) Get() (key types.NamespacedName, tier queueTier, shutdown bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.priority.Len() == 0 && q.backgr.Len() == 0 && !q.shutdown {
		q.cond.Wait()
	}
	var front *list.Element
	switch {
	case q.priority.Len() > 0:
		front = q.priority.Front()
		q.priority.Remove(front)
		tier = tierPriority
	case q.backgr.Len() > 0:
		front = q.backgr.Front()
		q.backgr.Remove(front)
		tier = tierBackground
	default:
		return types.NamespacedName{}, tierBackground, true
	}
	key = front.Value.(types.NamespacedName)
	delete(q.waiting, key)
	q.processing[key] = struct{}{}
	return key, tier, false
}

// Done marks the key as no longer being processed. If the key was added again while it was
// processed, it is queued again in the highest tier that was requested.
func (q *Queue) Done(key types.NamespacedName) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.processing, key)
	if tier, ok := q.deferred[key]; ok {
		delete(q.deferred, key)
		if !q.shutdown {
			q.enqueueLocked(key, tier)
		}
	}
}

// Len returns the number of keys waiting in the priority and the background tier.
func (q *Queue) Len() (priority, background int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.priority.Len(), q.backgr.Len()
}

// Delayed returns the number of keys that wait for a retry timer before they are queued.
func (q *Queue) Delayed() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.delayed)
}

// Idle reports whether the queue has no work left: no key waits in either tier, none is being
// processed, none is waiting for a retry timer, and none is held back until its worker is done.
func (q *Queue) Idle() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.waiting) == 0 && len(q.processing) == 0 && len(q.deferred) == 0 && len(q.delayed) == 0
}

// ShutDown stops the queue. New adds are ignored, pending delayed adds are cancelled, and blocked
// Get calls return once the queue is empty.
func (q *Queue) ShutDown() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.shutdown = true
	for key, d := range q.delayed {
		d.timer.Stop()
		delete(q.delayed, key)
	}
	q.cond.Broadcast()
}
