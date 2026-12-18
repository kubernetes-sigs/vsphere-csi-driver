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

package syncer

import (
	"context"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/ptr"
)

const guestPolicySyncListBatchDelay = 10 * time.Millisecond

type guestPolicySyncListBatch[T any] struct {
	keys    sets.Set[string]
	done    chan struct{}
	results map[string]T
	err     error
}

type guestPolicySyncLists[T any] struct {
	mu      sync.Mutex
	pending *guestPolicySyncListBatch[T]
}

// read shares a live list among workers already waiting at the same preflight step.
// The batch closes before the first API call. A later caller always gets a fresh
// snapshot, even if a previous list is still running.
func (l *guestPolicySyncLists[T]) read(ctx context.Context, key string,
	list func(context.Context, sets.Set[string]) (map[string]T, error)) (T, error) {
	l.mu.Lock()
	batch := l.pending
	leader := batch == nil
	if leader {
		batch = &guestPolicySyncListBatch[T]{keys: sets.New[string](), done: make(chan struct{})}
		l.pending = batch
	}
	batch.keys.Insert(key)
	l.mu.Unlock()

	if leader {
		timer := time.NewTimer(guestPolicySyncListBatchDelay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
		l.mu.Lock()
		l.pending = nil
		l.mu.Unlock()

		// A canceled leader aborts this list. Other callers retry through the queue.
		if batch.err = ctx.Err(); batch.err == nil {
			batch.results, batch.err = list(ctx, batch.keys)
		}
		close(batch.done)
	}
	select {
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	case <-batch.done:
		return batch.results[key], batch.err
	}
}

type guestPolicySyncPVMatch struct {
	pv        *corev1.PersistentVolume
	duplicate bool
}

func (w *guestPolicySyncWatcher) listGuestPVs(ctx context.Context,
	handles sets.Set[string]) (map[string]guestPolicySyncPVMatch, error) {
	matches := make(map[string]guestPolicySyncPVMatch, handles.Len())
	opts := metav1.ListOptions{Limit: 500}
	for {
		page, err := w.guest.CoreV1().PersistentVolumes().List(ctx, opts)
		if err != nil {
			return nil, err
		}
		for i := range page.Items {
			pv := &page.Items[i]
			if !isGuestPolicySyncPV(pv) || !handles.Has(pv.Spec.CSI.VolumeHandle) {
				continue
			}
			handle := pv.Spec.CSI.VolumeHandle
			if match := matches[handle]; match.pv != nil {
				match.duplicate = true
				matches[handle] = match
			} else {
				matches[handle] = guestPolicySyncPVMatch{pv: pv.DeepCopy()}
			}
		}
		if page.Continue == "" {
			return matches, nil
		}
		opts.Continue = page.Continue
	}
}

func (w *guestPolicySyncWatcher) listGuestAttachments(ctx context.Context,
	pvNames sets.Set[string]) (map[string]bool, error) {
	attached := make(map[string]bool, pvNames.Len())
	opts := metav1.ListOptions{Limit: 500}
	for {
		page, err := w.guest.StorageV1().VolumeAttachments().List(ctx, opts)
		if err != nil {
			return nil, err
		}
		for i := range page.Items {
			name := ptr.Deref(page.Items[i].Spec.Source.PersistentVolumeName, "")
			if pvNames.Has(name) {
				// Pending and deleting attachments still count as in use.
				attached[name] = true
			}
		}
		if page.Continue == "" || len(attached) == pvNames.Len() {
			return attached, nil
		}
		opts.Continue = page.Continue
	}
}

type guestPolicySyncVACSelection struct {
	vac    *storagev1.VolumeAttributesClass
	reason string
}

func (w *guestPolicySyncWatcher) listGuestVACs(ctx context.Context,
	targets sets.Set[string]) (map[string]guestPolicySyncVACSelection, error) {
	classes, err := w.guest.StorageV1().VolumeAttributesClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	matches := make(map[string]guestPolicySyncVACSelection, targets.Len())
	for target := range targets {
		vac, reason := selectGuestPolicySyncVAC(classes.Items, target)
		matches[target] = guestPolicySyncVACSelection{vac: vac, reason: reason}
	}
	return matches, nil
}
