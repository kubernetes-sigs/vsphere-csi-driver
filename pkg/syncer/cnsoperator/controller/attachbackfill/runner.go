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
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/types"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"

	legacyv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmattachment/v1alpha1"
	batchv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const (
	// backfillWorkers is the number of workers that resolve PVCs at the same time.
	backfillWorkers = 8
	// requeueMinDelay and requeueMaxDelay bound the wait before a PVC that could not be resolved is
	// tried again. The wait doubles on each consecutive failure of the same PVC. The same bounds
	// apply to the retries of the background fill and of the done marker write.
	requeueMinDelay = time.Second
	requeueMaxDelay = 5 * time.Minute
	// progressEvery is the number of settled PVCs between two progress log lines.
	progressEvery = 50
	// maxStuckLogged is the most stuck PVCs that a progress line names.
	maxStuckLogged = 20
)

// pvcResolver converts the attachments of one PVC. *Resolver implements it.
type pvcResolver interface {
	Resolve(ctx context.Context, key types.NamespacedName) (Result, error)
}

// progress counts what the workers have done. It is guarded by runner.mu.
type progress struct {
	synced        int
	alreadySynced int
	gone          int
	skipped       int
	requeues      int
	errors        int
}

// settled returns the number of PVCs that need no more work.
func (p progress) settled() int {
	return p.synced + p.alreadySynced + p.gone + p.skipped
}

// runner drains the backfill queue with a fixed number of workers. It implements manager.Runnable.
//
// The background tier is filled from the attachment CRs in the manager cache. The priority tier is
// filled by the VolumeSnapshot feed. Workers always serve the priority tier first.
//
// The backfill is finished when the background tier has been filled and the queue has no work left.
// The runner then records that in the done marker, closes the finished channel and returns, which
// also stops the workers and, through the channel, the VolumeSnapshot feed.
type runner struct {
	queue    *Queue
	resolver pvcResolver
	// cacheReader is backed by the manager cache that has the attachment field indexes. It is only
	// used to list the attachment CRs when the background tier is filled.
	cacheReader client.Reader
	pvcLister   corelisters.PersistentVolumeClaimLister
	// waitForCaches blocks until the caches that the runner reads have synced. It returns false if
	// the context ended first.
	waitForCaches func(ctx context.Context) bool
	// markDone records that the backfill has finished. It must be idempotent, because a new leader
	// can run it again after a restart.
	markDone func(ctx context.Context) error
	// finished is closed once, after the done marker has been written.
	finished chan struct{}
	// backoff holds the retry delay of each PVC that was requeued.
	backoff workqueue.TypedRateLimiter[types.NamespacedName]
	workers int
	// retryMin and retryMax bound the wait between retries of the background fill and of markDone.
	retryMin time.Duration
	retryMax time.Duration
	// stuckDelay is the retry delay at which a requeued PVC is reported as stuck.
	stuckDelay time.Duration

	// filled is set once the background tier has been filled.
	filled atomic.Bool
	// idle wakes Start when a worker finds the queue without work. It holds at most one signal.
	idle chan struct{}

	mu    sync.Mutex
	stats progress
	// stuck holds the PVCs that reached the longest retry delay, with the last reason each gave.
	stuck map[types.NamespacedName]string
}

// newRunner returns a runner that retries a requeued PVC with an exponential backoff. The finished
// channel is closed after markDone has succeeded.
func newRunner(queue *Queue, resolver pvcResolver, cacheReader client.Reader,
	pvcLister corelisters.PersistentVolumeClaimLister, waitForCaches func(ctx context.Context) bool,
	markDone func(ctx context.Context) error, finished chan struct{}) *runner {
	return &runner{
		queue:         queue,
		resolver:      resolver,
		cacheReader:   cacheReader,
		pvcLister:     pvcLister,
		waitForCaches: waitForCaches,
		markDone:      markDone,
		finished:      finished,
		backoff: workqueue.NewTypedItemExponentialFailureRateLimiter[types.NamespacedName](
			requeueMinDelay, requeueMaxDelay),
		workers:    backfillWorkers,
		retryMin:   requeueMinDelay,
		retryMax:   requeueMaxDelay,
		stuckDelay: requeueMaxDelay,
		idle:       make(chan struct{}, 1),
		stuck:      make(map[types.NamespacedName]string),
	}
}

// Start waits for the caches, starts the workers, fills the background tier and then runs until the
// backfill has finished or the context is cancelled. It always returns nil.
//
// The workers start before the background tier is filled, so a PVC that the priority feed has
// already queued is served without waiting for the fill.
func (r *runner) Start(ctx context.Context) error {
	log := logger.GetLogger(ctx)
	log.Infof("Starting the attach-state backfill workers")
	defer log.Infof("Stopped the attach-state backfill workers")

	if !r.waitForCaches(ctx) {
		log.Infof("The attach-state backfill stopped before the caches synced")
		return nil
	}
	var wg sync.WaitGroup
	for i := 0; i < r.workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			r.runWorker(ctx, id)
		}(i)
	}
	defer func() {
		r.queue.ShutDown()
		wg.Wait()
	}()

	if !r.fillBackground(ctx) {
		return nil
	}
	r.filled.Store(true)
	r.signalIdle()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-r.idle:
			if !r.filled.Load() || !r.queue.Idle() {
				continue
			}
			// finish only fails when the context ended, which is also a normal way to stop.
			r.finish(ctx)
			return nil
		}
	}
}

// signalIdle wakes Start so that it checks whether the queue has run out of work. It never blocks.
func (r *runner) signalIdle() {
	select {
	case r.idle <- struct{}{}:
	default:
	}
}

// finish records that the backfill has finished and tells the other components to stop. It retries
// the marker write until it succeeds or the context ends, and reports whether it succeeded. It is
// only called by Start, so a runner closes the finished channel at most once.
func (r *runner) finish(ctx context.Context) bool {
	log := logger.GetLogger(ctx)
	// The workers and the VolumeSnapshot feed keep running until the marker is written, and work that
	// arrives after the idle check can be cut short by the shutdown. That work is not needed: once the
	// backfill is done, snapshot admission no longer requires the synced marker.
	if !r.retry(ctx, "write the attach-state backfill done marker", r.markDone) {
		return false
	}
	r.mu.Lock()
	stats := r.stats
	r.mu.Unlock()
	log.Infof("The attach-state backfill has finished: %d PVC(s) settled (%d synced, %d already synced, "+
		"%d gone, %d skipped as synced), %d requeue(s), %d error(s)", stats.settled(), stats.synced,
		stats.alreadySynced, stats.gone, stats.skipped, stats.requeues, stats.errors)
	close(r.finished)
	return true
}

// retry runs fn until it succeeds, waiting between attempts with a delay that doubles from retryMin
// to retryMax. It reports false if the context ended first.
func (r *runner) retry(ctx context.Context, what string, fn func(ctx context.Context) error) bool {
	log := logger.GetLogger(ctx)
	delay := r.retryMin
	for {
		err := fn(ctx)
		if err == nil {
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		log.Errorf("Failed to %s. Retrying in %s. Err: %v", what, delay, err)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(delay):
		}
		delay = min(delay*2, r.retryMax)
	}
}

// fillBackground queues the PVCs of the attachment CRs until it has succeeded or the context ends,
// and reports whether it succeeded. The backfill cannot finish before it has.
func (r *runner) fillBackground(ctx context.Context) bool {
	return r.retry(ctx, "queue the PVCs of the attachment CRs for the attach-state backfill", r.seedBackground)
}

// seedBackground queues every PVC that an attachment CR names, in the background tier. A PVC that
// the informer already shows as synced is left out, which costs no API call.
//
// The lists come from the manager cache, so they make no API request. They do not copy the objects,
// because only the names are read.
func (r *runner) seedBackground(ctx context.Context) error {
	log := logger.GetLogger(ctx)
	keys, err := listAttachmentPVCKeys(ctx, r.cacheReader)
	if err != nil {
		return err
	}
	skipped, queued := 0, 0
	for key := range keys {
		if r.isSynced(ctx, key) {
			skipped++
			continue
		}
		r.queue.AddBackground(key)
		queued++
	}
	log.Infof("Queued the attach-state backfill background work: %d PVC(s) named by attachment CRs, "+
		"%d already synced, %d queued", len(keys), skipped, queued)
	return nil
}

// isSynced reports whether the informer copy of the PVC is already marked as synced. A PVC that the
// informer does not have is not reported as synced, so it is resolved by the worker.
func (r *runner) isSynced(ctx context.Context, key types.NamespacedName) bool {
	pvc, err := r.pvcLister.PersistentVolumeClaims(key.Namespace).Get(key.Name)
	if err != nil {
		return false
	}
	return pvc.Annotations[attachintent.AttachStateSyncedKey] == attachintent.AttachStateSyncedValue
}

// runWorker resolves PVCs from the queue until the queue is shut down or the context is cancelled.
func (r *runner) runWorker(ctx context.Context, id int) {
	log := logger.GetLogger(ctx)
	log.Infof("Attach-state backfill worker %d started", id)
	defer log.Infof("Attach-state backfill worker %d stopped", id)
	for {
		key, tier, shutdown := r.queue.Get()
		if shutdown {
			return
		}
		// ShutDown lets Get hand out the keys that are left. A cancelled context means the leader term
		// is over, so those keys are left for the next leader instead of failing one by one.
		if ctx.Err() != nil {
			r.queue.Done(key)
			return
		}
		r.process(ctx, key, tier)
		r.queue.Done(key)
		if r.filled.Load() && r.queue.Idle() {
			r.signalIdle()
		}
	}
}

// process resolves one PVC and queues it again, in the same tier and after a backoff, when it could
// not be resolved yet.
//
// A background key is skipped when the informer shows the PVC as synced. A priority key is always
// resolved, because Resolve reads the PVC from the API server: the informer can still hold a deleted
// PVC of the same name, and the snapshot feed is the only way a new PVC gets the synced marker.
func (r *runner) process(ctx context.Context, key types.NamespacedName, tier queueTier) {
	log := logger.GetLogger(ctx)
	if tier == tierBackground && r.isSynced(ctx, key) {
		log.Infof("Skipping PVC %s: it is already marked as synced", key)
		r.backoff.Forget(key)
		r.recordSettled(ctx, key, func(p *progress) { p.skipped++ })
		return
	}
	res, err := r.resolver.Resolve(ctx, key)
	if err == nil && res.Outcome != OutcomeRequeue {
		log.Infof("Attach-state backfill finished PVC %s with outcome %s", key, res.Outcome)
		r.backoff.Forget(key)
		r.recordSettled(ctx, key, func(p *progress) {
			if res.Outcome == OutcomePVCGone {
				p.gone++
			} else if res.Outcome == OutcomeAlreadySynced {
				p.alreadySynced++
			} else {
				p.synced++
			}
		})
		return
	}
	delay := r.backoff.When(key)
	if err != nil {
		log.Warnf("Attach-state backfill will retry PVC %s in %s after an error: %v", key, delay, err)
	} else {
		log.Infof("Attach-state backfill will retry PVC %s in %s: %s", key, delay, res.Reason)
	}
	r.recordRequeue(ctx, key, delay, res.Reason, err != nil)
	r.queue.AddAfter(key, tier, delay)
}

// recordSettled counts a PVC that needs no more work, reports it as no longer stuck, and writes a
// progress line after every progressEvery settled PVCs.
func (r *runner) recordSettled(ctx context.Context, key types.NamespacedName, count func(p *progress)) {
	log := logger.GetLogger(ctx)
	wasStuck, progressLine := r.settle(key, count)
	if wasStuck {
		log.Infof("PVC %s is no longer stuck in the attach-state backfill", key)
	}
	if progressLine != "" {
		log.Info(progressLine)
	}
}

// settle counts a settled PVC and removes it from the stuck set. It reports whether the PVC was stuck,
// and returns the progress line when this PVC completes a block of progressEvery settled PVCs, or an
// empty string otherwise. The stuck summary sorts every stuck PVC, so it is only built for that line.
func (r *runner) settle(key types.NamespacedName, count func(p *progress)) (bool, string) {
	r.mu.Lock()
	count(&r.stats)
	_, wasStuck := r.stuck[key]
	delete(r.stuck, key)
	stats := r.stats
	if stats.settled()%progressEvery != 0 {
		r.mu.Unlock()
		return wasStuck, ""
	}
	stuckNames := r.stuckSummaryLocked()
	stuckCount := len(r.stuck)
	r.mu.Unlock()

	priority, background := r.queue.Len()
	return wasStuck, fmt.Sprintf("Attach-state backfill progress: %d PVC(s) settled (%d synced, "+
		"%d already synced, %d gone, %d skipped as synced), %d requeue(s), %d error(s); waiting: "+
		"%d priority, %d background, %d retrying; stuck: %d%s", stats.settled(), stats.synced,
		stats.alreadySynced, stats.gone, stats.skipped, stats.requeues, stats.errors, priority, background,
		r.queue.Delayed(), stuckCount, stuckNames)
}

// recordRequeue counts a PVC that was not settled. A PVC whose retry delay has reached stuckDelay is
// reported once as stuck, with the reason it gave last.
func (r *runner) recordRequeue(ctx context.Context, key types.NamespacedName, delay time.Duration,
	reason string, failed bool) {
	log := logger.GetLogger(ctx)
	r.mu.Lock()
	if failed {
		r.stats.errors++
	} else {
		r.stats.requeues++
	}
	_, alreadyStuck := r.stuck[key]
	reportStuck := delay >= r.stuckDelay
	if reportStuck || alreadyStuck {
		r.stuck[key] = reason
	}
	r.mu.Unlock()

	if reportStuck && !alreadyStuck {
		log.Warnf("PVC %s is stuck in the attach-state backfill: it is retried every %s. Last reason: %s",
			key, delay, reason)
	}
}

// stuckSummaryLocked returns the text that names up to maxStuckLogged stuck PVCs with their last
// reason, or an empty string when none is stuck. The caller holds r.mu.
func (r *runner) stuckSummaryLocked() string {
	if len(r.stuck) == 0 {
		return ""
	}
	keys := make([]types.NamespacedName, 0, len(r.stuck))
	for key := range r.stuck {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
	if len(keys) > maxStuckLogged {
		keys = keys[:maxStuckLogged]
	}
	entries := make([]string, 0, len(keys))
	for _, key := range keys {
		entries = append(entries, fmt.Sprintf("%s (%s)", key, r.stuck[key]))
	}
	return " [" + strings.Join(entries, "; ") + "]"
}

// listAttachmentPVCKeys returns the distinct PVCs that the attachment CRs of both kinds name, taken
// from the cache that has the attachment indexes.
func listAttachmentPVCKeys(ctx context.Context, reader client.Reader) (map[types.NamespacedName]struct{}, error) {
	keys := make(map[types.NamespacedName]struct{})
	batchList := &batchv1alpha1.CnsNodeVMBatchAttachmentList{}
	if err := reader.List(ctx, batchList, client.UnsafeDisableDeepCopy); err != nil {
		return nil, fmt.Errorf("failed to list CnsNodeVMBatchAttachments: %w", err)
	}
	for i := range batchList.Items {
		cr := &batchList.Items[i]
		for _, name := range batchAttachmentClaimNames(cr) {
			keys[types.NamespacedName{Namespace: cr.Namespace, Name: name}] = struct{}{}
		}
	}
	legacyList := &legacyv1alpha1.CnsNodeVmAttachmentList{}
	if err := reader.List(ctx, legacyList, client.UnsafeDisableDeepCopy); err != nil {
		return nil, fmt.Errorf("failed to list CnsNodeVmAttachments: %w", err)
	}
	for i := range legacyList.Items {
		cr := &legacyList.Items[i]
		for _, name := range legacyAttachmentVolumeName(cr) {
			keys[types.NamespacedName{Namespace: cr.Namespace, Name: name}] = struct{}{}
		}
	}
	return keys, nil
}
