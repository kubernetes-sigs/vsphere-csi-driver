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
	"sync"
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
	// tried again. The wait doubles on each consecutive failure of the same PVC.
	requeueMinDelay = time.Second
	requeueMaxDelay = 5 * time.Minute
)

// pvcResolver converts the attachments of one PVC. *Resolver implements it.
type pvcResolver interface {
	Resolve(ctx context.Context, key types.NamespacedName) (Outcome, error)
}

// runner drains the backfill queue with a fixed number of workers. It implements manager.Runnable.
//
// The background tier is filled from the attachment CRs in the manager cache. The priority tier is
// filled by the VolumeSnapshot feed. Workers always serve the priority tier first.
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
	// backoff holds the retry delay of each PVC that was requeued.
	backoff workqueue.TypedRateLimiter[types.NamespacedName]
	workers int
}

// newRunner returns a runner that retries a requeued PVC with an exponential backoff.
func newRunner(queue *Queue, resolver pvcResolver, cacheReader client.Reader,
	pvcLister corelisters.PersistentVolumeClaimLister, waitForCaches func(ctx context.Context) bool) *runner {
	return &runner{
		queue:         queue,
		resolver:      resolver,
		cacheReader:   cacheReader,
		pvcLister:     pvcLister,
		waitForCaches: waitForCaches,
		backoff: workqueue.NewTypedItemExponentialFailureRateLimiter[types.NamespacedName](
			requeueMinDelay, requeueMaxDelay),
		workers: backfillWorkers,
	}
}

// Start waits for the caches, starts the workers, fills the background tier and then runs until
// the context is cancelled. It always returns nil on cancellation.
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
	if err := r.seedBackground(ctx); err != nil {
		// A failed list only delays the background work. The next leader term, or a restart, lists again.
		log.Errorf("Failed to queue the PVCs of the attachment CRs for the attach-state backfill. Err: %v", err)
	}
	<-ctx.Done()
	r.queue.ShutDown()
	wg.Wait()
	return nil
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
		return
	}
	outcome, err := r.resolver.Resolve(ctx, key)
	if err == nil && outcome != OutcomeRequeue {
		log.Infof("Attach-state backfill finished PVC %s with outcome %s", key, outcome)
		r.backoff.Forget(key)
		return
	}
	delay := r.backoff.When(key)
	if err != nil {
		log.Warnf("Attach-state backfill will retry PVC %s in %s after an error: %v", key, delay, err)
	} else {
		log.Infof("Attach-state backfill will retry PVC %s in %s: its attachments are not settled", key, delay)
	}
	r.queue.AddAfter(key, tier, delay)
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
