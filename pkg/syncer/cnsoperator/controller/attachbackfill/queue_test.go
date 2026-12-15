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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/types"
)

func key(name string) types.NamespacedName {
	return types.NamespacedName{Namespace: "ns1", Name: name}
}

// drain returns every key currently waiting in the queue, in the order Get serves them.
func drain(t *testing.T, q *Queue) []types.NamespacedName {
	t.Helper()
	var keys []types.NamespacedName
	for {
		p, b := q.Len()
		if p+b == 0 {
			return keys
		}
		k, _ := q.Get()
		q.Done(k)
		keys = append(keys, k)
	}
}

func TestQueueServesPriorityFirst(t *testing.T) {
	q := NewQueue()
	q.AddBackground(key("b1"))
	q.AddBackground(key("b2"))
	q.AddPriority(key("p1"))
	q.AddBackground(key("b3"))
	q.AddPriority(key("p2"))

	assert.Equal(t, []types.NamespacedName{key("p1"), key("p2"), key("b1"), key("b2"), key("b3")}, drain(t, q))
}

func TestQueuePromotesBackgroundKeyToFront(t *testing.T) {
	q := NewQueue()
	q.AddBackground(key("b1"))
	q.AddBackground(key("b2"))
	q.AddBackground(key("b3"))
	q.AddPriority(key("b3"))

	p, b := q.Len()
	assert.Equal(t, 1, p)
	assert.Equal(t, 2, b)
	assert.Equal(t, []types.NamespacedName{key("b3"), key("b1"), key("b2")}, drain(t, q))
}

func TestQueueDeduplicates(t *testing.T) {
	q := NewQueue()
	q.AddBackground(key("a"))
	q.AddBackground(key("a"))
	q.AddPriority(key("p"))
	q.AddPriority(key("p"))
	// A background add never demotes a priority key.
	q.AddBackground(key("p"))

	p, b := q.Len()
	assert.Equal(t, 1, p)
	assert.Equal(t, 1, b)
	assert.Equal(t, []types.NamespacedName{key("p"), key("a")}, drain(t, q))
}

func TestQueueKeyAddedWhileProcessingIsQueuedByDone(t *testing.T) {
	q := NewQueue()
	q.AddBackground(key("a"))
	got, _ := q.Get()
	assert.Equal(t, key("a"), got)

	q.AddBackground(key("a"))
	q.AddPriority(key("a"))
	p, b := q.Len()
	assert.Equal(t, 0, p+b, "a key being processed is not queued until Done")

	q.Done(got)
	p, b = q.Len()
	assert.Equal(t, 1, p, "Done queues the key in the highest tier requested")
	assert.Equal(t, 0, b)
}

func TestQueueShutDownUnblocksGet(t *testing.T) {
	q := NewQueue()
	result := make(chan bool, 1)
	go func() {
		_, shutdown := q.Get()
		result <- shutdown
	}()
	q.ShutDown()
	select {
	case shutdown := <-result:
		assert.True(t, shutdown)
	case <-time.After(5 * time.Second):
		t.Fatal("Get did not return after ShutDown")
	}
	q.AddPriority(key("late"))
	p, b := q.Len()
	assert.Equal(t, 0, p+b, "adds after ShutDown are ignored")
}

func TestQueueGetBlocksUntilAdd(t *testing.T) {
	q := NewQueue()
	result := make(chan types.NamespacedName, 1)
	go func() {
		k, _ := q.Get()
		result <- k
	}()
	q.AddBackground(key("a"))
	select {
	case k := <-result:
		assert.Equal(t, key("a"), k)
	case <-time.After(5 * time.Second):
		t.Fatal("Get did not return after an add")
	}
}
