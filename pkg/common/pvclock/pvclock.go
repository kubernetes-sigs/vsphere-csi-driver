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

// Package pvclock provides the per-PVC lock that every syncer writer of a PVC's
// attach state takes, so that they run one at a time for the same PVC.
package pvclock

import (
	"context"
	"sync"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// Locks hands out one mutex per key. An entry exists only while a caller holds
// or waits on it, so deleting an entry can never leave waiters on one mutex and
// new callers on another.
type Locks struct {
	mu      sync.Mutex
	entries map[string]*entry
}

// entry is the mutex for one key. refs counts the callers that hold or wait on
// mu, and is guarded by Locks.mu.
type entry struct {
	mu   sync.Mutex
	refs int
}

// New returns an empty set of locks.
func New() *Locks {
	return &Locks{entries: make(map[string]*entry)}
}

// shared backs LockPVC. The lock is in memory because every user runs in the
// syncer process.
var shared = New()

// Key returns the lock key for a PVC.
func Key(namespace, name string) string {
	return namespace + "/" + name
}

// Lock blocks until the caller holds key, and returns the function that
// releases it. Calling the returned function more than once has no further effect.
func (l *Locks) Lock(key string) (unlock func()) {
	l.mu.Lock()
	e, ok := l.entries[key]
	if !ok {
		e = &entry{}
		l.entries[key] = e
	}
	// The reference is taken before waiting, so the entry cannot be deleted
	// while this caller is queued on it.
	e.refs++
	l.mu.Unlock()

	e.mu.Lock()

	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			e.refs--
			if e.refs == 0 {
				delete(l.entries, key)
			}
			l.mu.Unlock()
			e.mu.Unlock()
		})
	}
}

// refCount returns the number of callers holding or waiting on key.
func (l *Locks) refCount(key string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if e, ok := l.entries[key]; ok {
		return e.refs
	}
	return 0
}

// LockPVC takes the process-wide lock for one PVC and returns the function
// that releases it. Acquire and release are logged at Info level.
func LockPVC(ctx context.Context, namespace, name string) (unlock func()) {
	log := logger.GetLogger(ctx)
	key := Key(namespace, name)
	release := shared.Lock(key)
	log.Infof("Acquired lock for PVC %s", key)
	return func() {
		release()
		log.Infof("Released lock for PVC %s", key)
	}
}
