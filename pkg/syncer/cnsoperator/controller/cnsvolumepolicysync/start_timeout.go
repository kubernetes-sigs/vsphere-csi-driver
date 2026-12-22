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

package cnsvolumepolicysync

import (
	"context"
	"errors"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	policysyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// A Planned item has no modification deadline. Bound the wait for a writable
// reservation separately, starting with the first unconfirmed intent write.
const startRetryWindow = 5 * time.Minute

func startDeadline(sweep *policysyncv1alpha1.CnsVolumePolicySync) time.Time {
	blocked := meta.FindStatusCondition(sweep.Status.Conditions, policysyncv1alpha1.ConditionStartBlocked)
	if blocked == nil || blocked.Status != metav1.ConditionTrue {
		return time.Time{}
	}
	return blocked.LastTransitionTime.Add(startRetryWindow)
}

func startTimedOut(sweep *policysyncv1alpha1.CnsVolumePolicySync) bool {
	blocked := meta.FindStatusCondition(sweep.Status.Conditions, policysyncv1alpha1.ConditionStartBlocked)
	return blocked != nil && blocked.Status == metav1.ConditionTrue &&
		blocked.Reason == policysyncv1alpha1.ReasonStartTimedOut
}

func (r *Reconciler) handleIntentError(ctx context.Context, sweep *policysyncv1alpha1.CnsVolumePolicySync,
	item *policysyncv1alpha1.CnsVolumePolicySyncItem, err error,
) (time.Duration, error) {
	// Parent reservation failures have no confirmed slot. A failed intent
	// refresh on an InProgress item already has a modification deadline.
	if sweep.Status.StartingItem != item.Name || item.Status.State != policysyncv1alpha1.VolumeSyncStatePlanned {
		return 0, err
	}
	if deadline := startDeadline(sweep); !deadline.IsZero() {
		if apierrors.IsConflict(err) {
			return 0, err // Re-read the winner with the work queue's conflict backoff.
		}
		return min(patchRecoveryPeriod, max(time.Millisecond, deadline.Sub(r.now()))), nil
	}
	msg := fmt.Sprintf("cannot confirm patch intent for item %s/%s: %v", item.Namespace, item.Name, err)
	if statusErr := r.setStartBlocked(ctx, sweep, policysyncv1alpha1.ReasonIntentWriteFailed, msg); statusErr != nil {
		return 0, errors.Join(err, statusErr)
	}
	return 0, err
}

func (r *Reconciler) setStartBlocked(ctx context.Context, sweep *policysyncv1alpha1.CnsVolumePolicySync,
	reason, message string,
) error {
	updated := sweep.DeepCopy()
	meta.SetStatusCondition(&updated.Status.Conditions, metav1.Condition{
		Type:               policysyncv1alpha1.ConditionStartBlocked,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: updated.Generation,
		LastTransitionTime: metav1.NewTime(r.now()),
		Reason:             reason,
		Message:            policysyncv1alpha1.TruncateMessage(message),
	})
	if err := r.client.Status().Update(ctx, updated); err != nil {
		return err
	}
	*sweep = *updated
	return nil
}

// Only a successful write at the observed Planned version can release the
// reservation. If neither intent nor failure can be recorded, stop the sweep.
func (r *Reconciler) resolveStartTimeout(ctx context.Context, sweep *policysyncv1alpha1.CnsVolumePolicySync,
	items []policysyncv1alpha1.CnsVolumePolicySyncItem,
) error {
	for i := range items {
		item := &items[i]
		if item.Name != sweep.Status.StartingItem || item.Status.State != policysyncv1alpha1.VolumeSyncStatePlanned {
			continue
		}
		msg := fmt.Sprintf("could not confirm patch intent for item %s/%s within %s",
			item.Namespace, item.Name, startRetryWindow)
		err := r.transitionItem(ctx, sweep, item, nil, policysyncv1alpha1.VolumeSyncStateFailed,
			policysyncv1alpha1.ReasonPatchFailed, msg, nil)
		if err == nil {
			return nil
		}

		// A delayed intent or the failure itself may have committed despite
		// the error. Only a confirmed winner lets this sweep keep starting
		// items. The stop path takes another live inventory before draining.
		live := &policysyncv1alpha1.CnsVolumePolicySyncItem{}
		getErr := r.apiReader.Get(ctx, client.ObjectKeyFromObject(item), live)
		if getErr == nil && live.UID == item.UID && live.DeletionTimestamp.IsZero() &&
			itemBelongsToSweep(live, sweep) && live.Status.State != policysyncv1alpha1.VolumeSyncStatePlanned {
			*item = *live
			return nil
		}
		return r.setStartBlocked(ctx, sweep, policysyncv1alpha1.ReasonStartTimedOut, fmt.Sprintf("%s: %v", msg, err))
	}
	return nil
}

// The durable stop disallows native PATCHes, including replay by a replacement
// worker. Keep the singleton until requests already sent settle or reach their
// original deadlines. An unwritable native item cannot authorize further work.
func (r *Reconciler) finishTimedOutStart(ctx context.Context, sweep *policysyncv1alpha1.CnsVolumePolicySync,
) (reconcile.Result, error) {
	items, err := listItemsForSync(ctx, r.apiReader, sweep)
	if err != nil {
		return reconcile.Result{}, err
	}
	r.watchActivePVCs(sweep, items)
	wait, trackErr := r.trackInProgressItems(ctx, sweep, items)
	if ctx.Err() != nil {
		return reconcile.Result{}, ctx.Err()
	}
	if trackErr != nil {
		logger.GetLogger(ctx).Warnf("Failed to track outstanding requests for stopping sweep %q: %v", sweep.Name, trackErr)
		// A failed PVC read or item write must neither release a slot early
		// nor hold the queue past the original modification deadline.
		for i := range items {
			item := &items[i]
			if item.Status.State == policysyncv1alpha1.VolumeSyncStateInProgress {
				if left := nativeModifyDeadline(sweep, item).Sub(r.now()); left > 0 {
					wait = minPositiveDuration(wait, min(left, patchRecoveryPeriod))
				}
			}
		}
	}
	if wait > 0 {
		return reconcile.Result{RequeueAfter: wait}, nil
	}

	if err := r.retireItems(ctx, sweep, items, "sweep stopped after a native item start timed out"); err != nil {
		logger.GetLogger(ctx).Warnf("Could not retire all items for stopping sweep %q: %v", sweep.Name, err)
	}
	items, err = listItemsForSync(ctx, r.apiReader, sweep)
	if err != nil {
		return reconcile.Result{}, err
	}
	for i := range items {
		item := &items[i]
		// A guest can act without consulting the parent. Its authorization
		// must be withdrawn on the item itself before releasing the queue.
		if item.Status.State == policysyncv1alpha1.VolumeSyncStateAwaitingGuest ||
			(item.Status.State.HoldsSlot() && (item.Spec.GuestCluster != "" || item.Spec.GuestClusterID != "")) {
			return reconcile.Result{}, fmt.Errorf("guest authorization remains on item %s/%s", item.Namespace, item.Name)
		}
	}

	status := &sweep.Status
	status.Summary, status.GuestClusters, status.GuestClustersTruncated, _ =
		computeSummaryAndGuestClusters(status.Summary, items, false)
	status.Summary.Unresolved += int32(max(0, expectedItemCount(sweep)-len(items)))
	blocked := meta.FindStatusCondition(status.Conditions, policysyncv1alpha1.ConditionStartBlocked)
	return r.failSweep(ctx, sweep, policysyncv1alpha1.ReasonStartTimedOut, blocked.Message)
}
