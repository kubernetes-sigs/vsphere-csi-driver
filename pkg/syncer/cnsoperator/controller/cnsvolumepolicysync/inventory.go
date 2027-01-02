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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	policy "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

// Apply the original observation to a fresh parent after a conflict. Re-listing
// instead can lose the only evidence of excess items. Never carry
// that decision into a replacement sweep or overwrite a terminal decision.
func (r *Reconciler) persistInventoryAbort(ctx context.Context, sweep *policy.CnsVolumePolicySync,
	observation inventoryMismatch,
) error {
	first := true
	return retry.OnError(retry.DefaultRetry, func(err error) bool {
		if seconds, _ := apierrors.SuggestsClientDelay(err); ctx.Err() != nil || seconds > 0 {
			return false
		}
		return apierrors.IsConflict(err) || apierrors.IsInternalError(err) || apierrors.IsTimeout(err) ||
			apierrors.IsServerTimeout(err) || apierrors.IsServiceUnavailable(err) ||
			utilnet.IsTimeout(err) || utilnet.IsProbableEOF(err) || utilnet.IsConnectionReset(err)
	}, func() error {
		current := sweep
		if first {
			first = false
		} else {
			current = &policy.CnsVolumePolicySync{}
			if err := r.apiReader.Get(ctx, client.ObjectKeyFromObject(sweep), current); err != nil {
				return err
			}
			if current.UID != sweep.UID || current.Status.Phase != sweep.Status.Phase ||
				!current.DeletionTimestamp.IsZero() || current.Status.Phase.IsTerminal() ||
				!controllerutil.ContainsFinalizer(current, cnsoperatortypes.CNSVolumePolicySyncFinalizer) ||
				!meta.IsStatusConditionTrue(current.Status.Conditions, policy.ConditionScanComplete) ||
				(sweep.IsAborting() && !current.IsAborting()) {
				return errSweepStopped
			}
		}
		updated := current.DeepCopy()
		excessRecorded := r.markExcessItems(updated, observation.observed)
		if !updated.IsAborting() {
			meta.SetStatusCondition(&updated.Status.Conditions, metav1.Condition{
				Type: policy.ConditionReady, Status: metav1.ConditionFalse,
				ObservedGeneration: updated.Generation, LastTransitionTime: metav1.NewTime(r.now()),
				Reason: policy.ReasonItemsMissing, Message: observation.message,
			})
		} else if !excessRecorded {
			*sweep = *current
			return nil
		}
		if err := r.client.Status().Update(ctx, updated); err != nil {
			return err
		}
		*sweep = *updated
		return nil
	})
}
