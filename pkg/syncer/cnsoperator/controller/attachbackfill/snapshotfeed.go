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
	"time"

	snapv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	snapclientset "github.com/kubernetes-csi/external-snapshotter/client/v8/clientset/versioned"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"
	watchtools "k8s.io/client-go/tools/watch"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const (
	// snapshotScanPageSize is the page size of the VolumeSnapshot scan. The scan does not keep the
	// pages, so the memory it uses does not grow with the number of VolumeSnapshots.
	snapshotScanPageSize = 500
	// feedMinRetryDelay and feedMaxRetryDelay bound the wait before the feed starts a failed scan or
	// watch again. The wait doubles on each consecutive failure.
	feedMinRetryDelay = time.Second
	feedMaxRetryDelay = 2 * time.Minute
)

// priorityAdder is the part of the backfill queue the feed needs.
type priorityAdder interface {
	AddPriority(key types.NamespacedName)
}

// snapshotFeed moves the PVC of every VolumeSnapshot that is not ready yet to the front of the
// backfill queue, so a snapshot of a PVC that the backfill has not reached is not kept waiting.
// It implements manager.Runnable.
//
// On each start the feed scans all VolumeSnapshots once, because a snapshot created before the
// feed started (for example during a leader change) would otherwise be missed. It then watches for
// new VolumeSnapshots from the resource version of the scan, so no create falls between the two.
// When the watch cannot continue, the feed scans again. The feed keeps no VolumeSnapshot cache.
//
// The feed stops when the finished channel is closed, which happens once the backfill has finished.
// It also stops when the context it was started with ends.
type snapshotFeed struct {
	client   snapclientset.Interface
	queue    priorityAdder
	finished <-chan struct{}
	pageSize int64
	// minRetryDelay and maxRetryDelay bound the wait after a failure. Zero values use the defaults.
	minRetryDelay time.Duration
	maxRetryDelay time.Duration
}

// newSnapshotFeed returns a feed that adds to the given queue and stops when finished is closed.
func newSnapshotFeed(client snapclientset.Interface, queue priorityAdder,
	finished <-chan struct{}) *snapshotFeed {
	return &snapshotFeed{client: client, queue: queue, finished: finished, pageSize: snapshotScanPageSize}
}

// Start runs the feed until the context is cancelled. It always returns nil on cancellation, and
// retries scan and watch errors with a bounded, growing delay. The delay starts over only after a
// watch has stayed up for at least the maximum delay.
func (f *snapshotFeed) Start(ctx context.Context) error {
	log := logger.GetLogger(ctx)
	log.Infof("Starting the backfill priority feed from VolumeSnapshots")
	defer log.Infof("Stopped the backfill priority feed from VolumeSnapshots")

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-f.finished:
			log.Infof("The attach-state backfill has finished, so the priority feed stops")
			cancel()
		case <-ctx.Done():
		}
	}()

	delay := f.minDelay()
	for ctx.Err() == nil {
		resourceVersion, err := f.scanPending(ctx)
		if err == nil {
			watchStart := time.Now()
			err = f.watchCreates(ctx, resourceVersion)
			// A watch that fails soon after it starts keeps the growing delay, so a watch that
			// always fails does not list every VolumeSnapshot again every second.
			if time.Since(watchStart) >= f.maxDelay() {
				delay = f.minDelay()
			}
		}
		if ctx.Err() != nil {
			return nil
		}
		log.Warnf("Backfill priority feed will scan and watch VolumeSnapshots again in %s. Reason: %v", delay, err)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
		delay = min(delay*2, f.maxDelay())
	}
	return nil
}

func (f *snapshotFeed) minDelay() time.Duration {
	if f.minRetryDelay > 0 {
		return f.minRetryDelay
	}
	return feedMinRetryDelay
}

func (f *snapshotFeed) maxDelay() time.Duration {
	if f.maxRetryDelay > 0 {
		return f.maxRetryDelay
	}
	return feedMaxRetryDelay
}

// scanPending lists every VolumeSnapshot in pages and queues the PVC of each one that is not ready.
// It returns the resource version of the list, which is where the watch continues. Any error, an
// expired continue token included, goes back to Start, which scans again after its retry delay.
func (f *snapshotFeed) scanPending(ctx context.Context) (string, error) {
	resourceVersion, pages, seen, queued, err := f.scanOnce(ctx)
	if err != nil {
		return "", fmt.Errorf("scanning VolumeSnapshots after %d pages: %w", pages, err)
	}
	logger.GetLogger(ctx).Infof("Backfill priority feed scan finished: %d pages, %d VolumeSnapshots seen, "+
		"%d PVCs queued", pages, seen, queued)
	return resourceVersion, nil
}

// scanOnce does one pass over the VolumeSnapshots and reports what it saw.
func (f *snapshotFeed) scanOnce(ctx context.Context) (resourceVersion string, pages, seen, queued int, err error) {
	log := logger.GetLogger(ctx)
	opts := metav1.ListOptions{Limit: f.pageSize}
	for {
		page, listErr := f.client.SnapshotV1().VolumeSnapshots(metav1.NamespaceAll).List(ctx, opts)
		if listErr != nil {
			return "", pages, seen, queued, listErr
		}
		pages++
		for i := range page.Items {
			seen++
			key, ok := pvcKeyForPendingSnapshot(&page.Items[i])
			if !ok {
				continue
			}
			f.queue.AddPriority(key)
			queued++
			log.Infof("Backfill priority feed queued PVC %s for existing VolumeSnapshot %s/%s",
				key, page.Items[i].Namespace, page.Items[i].Name)
		}
		if page.Continue == "" {
			return page.ResourceVersion, pages, seen, queued, nil
		}
		opts.Continue = page.Continue
	}
}

// watchCreates watches for new VolumeSnapshots from the given resource version and queues their
// PVCs. It returns when the context is cancelled or when the watch cannot continue, for example
// because the resource version is too old. The caller then scans again.
func (f *snapshotFeed) watchCreates(ctx context.Context, resourceVersion string) error {
	log := logger.GetLogger(ctx)
	lw := &cache.ListWatch{
		WatchFuncWithContext: func(ctx context.Context, options metav1.ListOptions) (watch.Interface, error) {
			return f.client.SnapshotV1().VolumeSnapshots(metav1.NamespaceAll).Watch(ctx, options)
		},
	}
	watcher, err := watchtools.NewRetryWatcherWithContext(ctx, resourceVersion, lw)
	if err != nil {
		return fmt.Errorf("starting the VolumeSnapshot watch: %w", err)
	}
	defer watcher.Stop()
	log.Infof("Backfill priority feed is watching VolumeSnapshots from resource version %s", resourceVersion)

	for {
		select {
		case <-ctx.Done():
			return nil
		case event, ok := <-watcher.ResultChan():
			if !ok {
				return errors.New("the VolumeSnapshot watch closed")
			}
			switch event.Type {
			case watch.Added:
				f.handleAdded(ctx, event.Object)
			case watch.Error:
				return fmt.Errorf("the VolumeSnapshot watch failed: %w", apierrors.FromObject(event.Object))
			}
		}
	}
}

// handleAdded queues the PVC of a VolumeSnapshot that was just created.
func (f *snapshotFeed) handleAdded(ctx context.Context, obj runtime.Object) {
	vs, ok := obj.(*snapv1.VolumeSnapshot)
	if !ok {
		return
	}
	log := logger.GetLogger(ctx)
	key, ok := pvcKeyForNewSnapshot(vs)
	if !ok {
		log.Infof("Backfill priority feed ignored new VolumeSnapshot %s/%s: it has no source PVC to queue",
			vs.Namespace, vs.Name)
		return
	}
	f.queue.AddPriority(key)
	log.Infof("Backfill priority feed queued PVC %s for new VolumeSnapshot %s/%s", key, vs.Namespace, vs.Name)
}

// pvcKeyForNewSnapshot returns the PVC that a new VolumeSnapshot is taken from. It reports false
// for a VolumeSnapshot with no source PVC (one that is pre-provisioned from a VolumeSnapshotContent)
// and for one that is being deleted.
func pvcKeyForNewSnapshot(vs *snapv1.VolumeSnapshot) (types.NamespacedName, bool) {
	if vs.DeletionTimestamp != nil || vs.Spec.Source.PersistentVolumeClaimName == nil ||
		*vs.Spec.Source.PersistentVolumeClaimName == "" {
		return types.NamespacedName{}, false
	}
	return types.NamespacedName{Namespace: vs.Namespace, Name: *vs.Spec.Source.PersistentVolumeClaimName}, true
}

// pvcKeyForPendingSnapshot is pvcKeyForNewSnapshot for the scan. It also reports false for a
// VolumeSnapshot that is ready to use, which no longer waits for the backfill.
func pvcKeyForPendingSnapshot(vs *snapv1.VolumeSnapshot) (types.NamespacedName, bool) {
	if vs.Status != nil && vs.Status.ReadyToUse != nil && *vs.Status.ReadyToUse {
		return types.NamespacedName{}, false
	}
	return pvcKeyForNewSnapshot(vs)
}
