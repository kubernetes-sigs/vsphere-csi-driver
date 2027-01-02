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

package cnsnodevmbatchattachment

import (
	"context"
	"sort"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/conditions"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// Why this sweeper exists.
//
// The controller watches CnsNodeVMBatchAttachment with predicate.GenerationChangedPredicate, so only
// a change of the spec, and the initial listing after a restart, enqueue an instance. A status write
// does not, by design: the controller writes the status itself, and reacting to its own writes would
// make every instance reconcile itself in a loop.
//
// That leaves a failed reconcile with exactly one way back: the RequeueAfter it returns. That requeue
// lives in the controller's workqueue, which is in memory. If it is lost, because the process
// restarted, leadership moved or the entry was dropped, and the spec does not change again, nothing
// reconciles the instance any more. It keeps whatever status the failed reconcile left behind, for as
// long as the Supervisor runs. UBMCNS-2961 is that state: 108 instances kept a failed detach of a
// running VM's disks for about 20 hours, while the condition that caused it had cleared in minutes.
//
// The sweeper is the safety net for it. Every sweepInterval it walks the instances in the informer
// cache, which costs no API call, and enqueues those that are not Ready through a channel source.
// An instance that is healthy costs nothing beyond the walk, so in a healthy cluster the sweep
// enqueues nothing.

const (
	// sweepInterval is how often the sweeper looks for instances that are not Ready. It is of the
	// same order as MaxBackOffDurationForReconciler, the longest the normal retry path waits, so a
	// stuck instance is picked up soon after that path would have been expected to handle it.
	sweepInterval = 5 * time.Minute

	// sweepMaxPerPass caps how many instances one pass enqueues, so that a cluster-wide failure,
	// e.g. vCenter being unreachable, cannot turn the sweep into a reconcile storm. The instances
	// that are left over are picked up by a later pass: the ones stuck longest go first, see
	// instancesToRetry. The normal backoff path, not the sweep, is what retries at a steady rate.
	sweepMaxPerPass = 500
)

// retrySweeper enqueues CnsNodeVMBatchAttachment instances that are not Ready, so that a failed
// reconcile is retried even when its requeue was lost. See the comment above.
//
// It is a manager.Runnable and runs only on the leader, like the controller it feeds.
type retrySweeper struct {
	// cacheReader reads the instances from the informer cache, so a pass costs no API call.
	cacheReader client.Reader
	// events is the channel the controller watches through source.Channel.
	events chan event.TypedGenericEvent[client.Object]
	// interval between two passes.
	interval time.Duration
	// maxPerPass caps how many instances one pass enqueues.
	maxPerPass int
}

// newRetrySweeper returns a sweeper that feeds events, reading instances from cacheReader.
func newRetrySweeper(cacheReader client.Reader,
	events chan event.TypedGenericEvent[client.Object]) *retrySweeper {
	return &retrySweeper{
		cacheReader: cacheReader,
		events:      events,
		interval:    sweepInterval,
		maxPerPass:  sweepMaxPerPass,
	}
}

// NeedLeaderElection makes the manager run the sweeper only on the leader, which is also the only
// replica whose controller consumes the events.
func (s *retrySweeper) NeedLeaderElection() bool {
	return true
}

// Start runs a pass every interval until ctx is cancelled. It always returns nil: a failed pass is
// logged and the next one runs, as a sweep that cannot run must never stop the manager.
func (s *retrySweeper) Start(ctx context.Context) error {
	log := logger.GetLogger(ctx)
	log.Infof("Starting the CnsNodeVMBatchAttachment retry sweep every %s", s.interval)

	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			log.Info("Stopping the CnsNodeVMBatchAttachment retry sweep")
			return nil
		case <-ticker.C:
			s.sweep(ctx)
		}
	}
}

// sweep enqueues the instances that are not Ready, and returns how many it enqueued.
func (s *retrySweeper) sweep(ctx context.Context) int {
	log := logger.GetLogger(ctx)

	list := &v1alpha1.CnsNodeVMBatchAttachmentList{}
	if err := s.cacheReader.List(ctx, list); err != nil {
		log.Errorf("failed to list CnsNodeVMBatchAttachment instances for the retry sweep. Err: %s", err)
		return 0
	}

	retry := instancesToRetry(list.Items, s.maxPerPass)
	if len(retry) == 0 {
		log.Debugf("Retry sweep found no CnsNodeVMBatchAttachment instance to requeue, of %d", len(list.Items))
		return 0
	}

	sent := 0
	for i := range retry {
		instance := retry[i]
		select {
		case <-ctx.Done():
			return sent
		case s.events <- event.TypedGenericEvent[client.Object]{Object: instance}:
			sent++
		}
	}
	log.Infof("Retry sweep requeued %d CnsNodeVMBatchAttachment instances that are not Ready, of %d",
		sent, len(list.Items))
	return sent
}

// instancesToRetry returns the instances of items that are not Ready, the ones that have been in
// that state longest first, and at most maxPerPass of them.
//
// Not Ready covers both an instance whose last reconcile failed and one that has no Ready condition
// yet, which is an instance that was never reconciled. Enqueueing the latter costs nothing when it
// is already in the workqueue, as the workqueue holds one entry per instance.
//
// Ordering by the age of the Ready condition puts the instances that have been failing longest
// first. They are the ones whose requeue is most likely to have been lost, which is what the sweep
// is for. An instance without a Ready condition has no timestamp, and is treated as the oldest.
func instancesToRetry(items []v1alpha1.CnsNodeVMBatchAttachment, maxPerPass int) []*v1alpha1.CnsNodeVMBatchAttachment {
	var retry []*v1alpha1.CnsNodeVMBatchAttachment
	for i := range items {
		instance := &items[i]
		if conditions.IsTrue(instance, v1alpha1.ConditionReady) {
			continue
		}
		retry = append(retry, instance)
	}

	// Oldest Ready condition first. A missing condition sorts before any timestamp.
	sort.SliceStable(retry, func(i, j int) bool {
		return readyConditionTime(retry[i]).Before(readyConditionTime(retry[j]))
	})

	if maxPerPass > 0 && len(retry) > maxPerPass {
		retry = retry[:maxPerPass]
	}
	return retry
}

// readyConditionTime is when the Ready condition of the instance last changed, or the zero time
// when it has no Ready condition.
func readyConditionTime(instance *v1alpha1.CnsNodeVMBatchAttachment) time.Time {
	if t := conditions.GetLastTransitionTime(instance, v1alpha1.ConditionReady); t != nil {
		return t.Time
	}
	return metav1.Time{}.Time
}
