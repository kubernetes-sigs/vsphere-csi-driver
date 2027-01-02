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
	"testing"

	"github.com/stretchr/testify/require"
	cnstypes "github.com/vmware/govmomi/cns/types"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	apis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	policy "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

// Change the live inventory just after the scan's recovery snapshot.
func afterFirstItemList(h *testHarness, change func()) {
	injected := false
	h.reconciler.apiReader = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := c.List(ctx, list, opts...); err != nil {
				return err
			}
			if _, ok := list.(*policy.CnsVolumePolicySyncItemList); ok && !injected {
				injected = true
				change()
			}
			return nil
		},
	})
}

func TestResumedScanMergesLateCreatesByPVCUID(t *testing.T) {
	sweep := &policy.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "resume", UID: "uid",
			Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer}},
		Spec:   policy.CnsVolumePolicySyncSpec{VolumeIDs: []string{"VOL", "other-vol", "gone"}, DryRun: true},
		Status: policy.CnsVolumePolicySyncStatus{Phase: policy.SyncPhaseScanning},
	}
	pvc, pv := makeBoundPair("ns-a", "current", "current", "pv", "vol", "")
	other, otherPV := makeBoundPair("ns-a", "other", "other", "other-pv", "other-vol", "")
	h := newTestHarness(t, []runtime.Object{pvc, pv, other, otherPV}, []client.Object{sweep},
		[]cnstypes.CnsVolume{makeBlockCNSVol("vol", "policy-a"), makeBlockCNSVol("other-vol", "policy-b")})
	// One PVC is now in sync, one disappeared and the third will hit AlreadyExists.
	afterFirstItemList(h, func() {
		for uid, volumeID := range map[string]string{"current": "vol", "deleted": "gone", "other": "other-vol"} {
			late := retirementItem(sweep, policy.ItemName(string(sweep.UID), uid), policy.VolumeSyncStatePlanned)
			late.Spec.PVCName, late.Spec.PVCUID, late.Spec.VolumeID = uid, uid, volumeID
			require.NoError(t, controllerutil.SetControllerReference(sweep, late, h.reconciler.scheme))
			require.NoError(t, h.ctrlClient.Create(t.Context(), late))
		}
	})
	_, err := h.reconcile(sweep.Name)
	require.NoError(t, err)
	got := h.getSync(sweep.Name)
	require.Equal(t, policy.SyncPhaseCompleted, got.Status.Phase)
	require.Equal(t, policy.SyncSummary{Scanned: 3, Planned: 3, Unmatched: 1}, got.Status.Summary)
}

func TestResumedScanKeepsLostItemInExpectedCount(t *testing.T) {
	sweep := inventoryTestSweep(0)
	sweep.Status = policy.CnsVolumePolicySyncStatus{Phase: policy.SyncPhaseScanning}
	lost := nativePlan(sweep)
	h := newTestHarness(t, nil, []client.Object{sweep, lost}, nil)
	afterFirstItemList(h, func() {
		require.NoError(t, h.ctrlClient.Delete(t.Context(), lost))
		late := retirementItem(sweep, policy.ItemName("uid", "claim-uid"), policy.VolumeSyncStateSkipped)
		require.NoError(t, controllerutil.SetControllerReference(sweep, late, h.reconciler.scheme))
		require.NoError(t, h.ctrlClient.Create(t.Context(), late))
	})
	_, err := h.reconcile(sweep.Name)
	require.NoError(t, err)
	got := h.getSync(sweep.Name).Status
	require.Equal(t, policy.SyncPhaseFailed, got.Phase)
	require.Equal(t, policy.SyncSummary{Scanned: 2, Skipped: 1, Unresolved: 1}, got.Summary)
}

func inventoryTestSweep(expected int32) *policy.CnsVolumePolicySync {
	return &policy.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "abort", UID: "uid",
			Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer}},
		Spec: policy.CnsVolumePolicySyncSpec{AllVolumes: true},
		Status: policy.CnsVolumePolicySyncStatus{
			Phase:      policy.SyncPhaseModifying,
			Summary:    policy.SyncSummary{Scanned: expected},
			Conditions: []metav1.Condition{{Type: policy.ConditionScanComplete, Status: metav1.ConditionTrue}},
		},
	}
}

func TestAbortRetryCannotCrossSweepUID(t *testing.T) {
	sweep := inventoryTestSweep(1)
	h := newTestHarness(t, nil, []client.Object{sweep}, nil)
	stale := h.getSync(sweep.Name)
	stale.UID = "previous"
	conflict := apierrors.NewConflict(apis.Resource("cnsvolumepolicysyncs"), sweep.Name, errors.New("recreated"))
	writes := 0
	h.reconciler.client = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
		SubResourceUpdate: func(context.Context, client.Client, string, client.Object,
			...client.SubResourceUpdateOption) error {
			writes++
			return conflict
		},
	})
	_, err := h.reconciler.beginInventoryAbort(t.Context(), stale, &inventoryMismatch{
		message: "excess items", observed: 2,
	})
	require.ErrorIs(t, err, errSweepStopped)
	require.Equal(t, 1, writes)
	require.False(t, h.getSync(sweep.Name).IsAborting())
}

func TestConflictingOwnerBlocksOnlyActiveRequests(t *testing.T) {
	sweep := inventoryTestSweep(2)
	active := retirementItem(sweep, policy.ItemName("uid", "claim-uid"), policy.VolumeSyncStateAwaitingGuest)
	other := sweep.DeepCopy()
	other.UID = "other"
	active.OwnerReferences = []metav1.OwnerReference{
		*metav1.NewControllerRef(other, apis.SchemeGroupVersion.WithKind("CnsVolumePolicySync")),
	}
	owned := retirementItem(sweep, "owned", policy.VolumeSyncStatePlanned)
	h := newTestHarness(t, nil, []client.Object{sweep, owned, active}, nil)
	result, err := h.reconcile(sweep.Name)
	require.NoError(t, err)
	// A fixed delay: the item's events do not reach this sweep once it has another owner.
	require.Equal(t, blockedRetirementRequeue, result.RequeueAfter)
	blocked := h.getSync(sweep.Name)
	require.True(t, blocked.IsAborting())
	ready := meta.FindStatusCondition(blocked.Status.Conditions, policy.ConditionReady)
	require.Contains(t, ready.Message, client.ObjectKeyFromObject(active).String())

	// Polling must not keep rewriting the parent.
	result, err = h.reconcile(sweep.Name)
	require.NoError(t, err)
	require.Equal(t, blockedRetirementRequeue, result.RequeueAfter)
	require.Equal(t, blocked.ResourceVersion, h.getSync(sweep.Name).ResourceVersion)
	require.NoError(t, h.ctrlClient.Get(t.Context(), client.ObjectKeyFromObject(owned), owned))
	require.Equal(t, policy.ReasonSweepAborted, owned.Status.Reason)
	require.NoError(t, h.ctrlClient.Get(t.Context(), client.ObjectKeyFromObject(active), active))
	require.Equal(t, policy.VolumeSyncStateAwaitingGuest, active.Status.State)

	// Once the other owner ends the request it cannot block the queue.
	active.Status.State = policy.VolumeSyncStateFailed
	require.NoError(t, h.ctrlClient.Update(t.Context(), active))
	_, err = h.reconcile(sweep.Name)
	require.NoError(t, err)
	failed := h.getSync(sweep.Name)
	require.Equal(t, policy.SyncPhaseFailed, failed.Status.Phase)
	ready = meta.FindStatusCondition(failed.Status.Conditions, policy.ConditionReady)
	require.NotContains(t, ready.Message, active.Name)
}

func TestBlockedDeletionNamesItemAndKeepsFinalizer(t *testing.T) {
	sweep := inventoryTestSweep(1)
	now := metav1.Now()
	sweep.DeletionTimestamp = &now
	sweep.Status.Conditions = append(sweep.Status.Conditions, metav1.Condition{
		Type: policy.ConditionReady, Status: metav1.ConditionFalse, Reason: policy.ReasonModifying,
		Message: "modifying", LastTransitionTime: now,
	})
	active := retirementItem(sweep, policy.ItemName("uid", "claim-uid"), policy.VolumeSyncStateInProgress)
	active.Spec.GuestCluster = "guest"
	other := sweep.DeepCopy()
	other.UID = "other"
	active.OwnerReferences = []metav1.OwnerReference{
		*metav1.NewControllerRef(other, apis.SchemeGroupVersion.WithKind("CnsVolumePolicySync")),
	}
	h := newTestHarness(t, nil, []client.Object{sweep, active}, nil)

	result, err := h.reconcile(sweep.Name)
	require.NoError(t, err)
	require.Equal(t, blockedRetirementRequeue, result.RequeueAfter)
	got := h.getSync(sweep.Name)
	require.Contains(t, got.Finalizers, cnsoperatortypes.CNSVolumePolicySyncFinalizer)
	ready := meta.FindStatusCondition(got.Status.Conditions, policy.ConditionReady)
	require.Equal(t, policy.ReasonModifying, ready.Reason)
	require.Contains(t, ready.Message, client.ObjectKeyFromObject(active).String())

	require.NoError(t, h.ctrlClient.Delete(t.Context(), active))
	_, err = h.reconcile(sweep.Name)
	require.NoError(t, err)
	require.True(t, apierrors.IsNotFound(h.ctrlClient.Get(t.Context(), client.ObjectKeyFromObject(sweep), sweep)))
}

func TestFinishedStrayCopyDoesNotFailLiveSweep(t *testing.T) {
	for _, dryRun := range []bool{false, true} {
		t.Run(fmt.Sprintf("dryRun=%t", dryRun), func(t *testing.T) {
			sweep := inventoryTestSweep(1)
			sweep.Spec.DryRun = dryRun
			state := policy.VolumeSyncStateSucceeded
			if dryRun {
				sweep.Status.Phase = policy.SyncPhaseScanning
				state = policy.VolumeSyncStatePlanned
			}
			original := retirementItem(sweep, policy.ItemName("uid", "claim-uid"), state)
			// Restored into another namespace without its owner reference.
			stray := original.DeepCopy()
			stray.Namespace = "ns-b"
			if !dryRun {
				stray.Status.State = policy.VolumeSyncStateUnresolved
				stray.Status.Reason = policy.ReasonSweepAborted
			}
			require.NoError(t, controllerutil.SetControllerReference(sweep, original, testScheme(t)))
			pvc, _ := makeBoundPair("ns-a", "pvc", "claim-uid", "pv", "vol", "")
			// The restored claim has the same name but its own UID.
			restored, _ := makeBoundPair("ns-b", "pvc", "restored-uid", "restored-pv", "restored-vol", "")
			h := newTestHarness(t, []runtime.Object{pvc, restored}, []client.Object{sweep, original}, nil)
			require.NoError(t, h.ctrlClient.Create(t.Context(), stray))

			_, err := h.reconcile(sweep.Name)
			require.NoError(t, err)
			require.Equal(t, policy.SyncPhaseCompleted, h.getSync(sweep.Name).Status.Phase)
		})
	}
}

func TestFinishedOrphanOfSweptPVCStillCounts(t *testing.T) {
	sweep := inventoryTestSweep(1)
	orphan := retirementItem(sweep, policy.ItemName("uid", "claim-uid"), policy.VolumeSyncStateSucceeded)
	pvc, _ := makeBoundPair("ns-a", "pvc", "claim-uid", "pv", "vol", "")
	h := newTestHarness(t, []runtime.Object{pvc}, []client.Object{sweep}, nil)
	require.NoError(t, h.ctrlClient.Create(t.Context(), orphan))

	_, err := h.reconcile(sweep.Name)
	require.NoError(t, err)
	status := h.getSync(sweep.Name).Status
	require.Equal(t, policy.SyncPhaseFailed, status.Phase)
	require.Equal(t, policy.SyncSummary{Scanned: 1, Succeeded: 1}, status.Summary)
}

func TestRetiredOrphanKeepsItsOutcomeWithoutPVC(t *testing.T) {
	sweep := inventoryTestSweep(1)
	orphan := retirementItem(sweep, policy.ItemName("uid", "claim-uid"), policy.VolumeSyncStatePlanned)
	h := newTestHarness(t, nil, []client.Object{sweep}, nil)
	require.NoError(t, h.ctrlClient.Create(t.Context(), orphan))

	_, err := h.reconcile(sweep.Name)
	require.NoError(t, err)
	status := h.getSync(sweep.Name).Status
	require.Equal(t, policy.SyncPhaseFailed, status.Phase)
	require.Equal(t, policy.SyncSummary{Scanned: 1, Skipped: 1}, status.Summary)
}

func TestConflictingNativeOwnerReleasesQueue(t *testing.T) {
	sweep := inventoryTestSweep(1)
	next := inventoryTestSweep(0)
	next.Name, next.UID = "next", "next-uid"
	next.Status = policy.CnsVolumePolicySyncStatus{Phase: policy.SyncPhasePending}
	next.Spec.DryRun = true
	foreign := retirementItem(sweep, policy.ItemName("uid", "claim-uid"), policy.VolumeSyncStateInProgress)
	foreign.OwnerReferences = []metav1.OwnerReference{
		*metav1.NewControllerRef(next, apis.SchemeGroupVersion.WithKind("CnsVolumePolicySync")),
	}
	h := newTestHarness(t, nil, []client.Object{sweep, foreign, next}, nil)
	_, err := h.reconcile(sweep.Name)
	require.NoError(t, err)
	got := h.getSync(sweep.Name)
	require.Equal(t, policy.SyncPhaseFailed, got.Status.Phase)
	require.Equal(t, policy.SyncSummary{Scanned: 1, Unresolved: 1}, got.Status.Summary)
	_, err = h.reconcile(next.Name)
	require.NoError(t, err)
	require.Equal(t, policy.SyncPhaseCompleted, h.getSync(next.Name).Status.Phase)

	require.NoError(t, h.ctrlClient.Delete(t.Context(), got))
	_, err = h.reconcile(sweep.Name)
	require.NoError(t, err)
	require.True(t, apierrors.IsNotFound(h.ctrlClient.Get(t.Context(), client.ObjectKeyFromObject(got), got)))
	require.NoError(t, h.ctrlClient.Get(t.Context(), client.ObjectKeyFromObject(foreign), foreign))
	require.Equal(t, policy.VolumeSyncStateInProgress, foreign.Status.State)
}

func nativePlan(sweep *policy.CnsVolumePolicySync) *policy.CnsVolumePolicySyncItem {
	item := retirementItem(sweep, policy.ItemName(string(sweep.UID), "other"), policy.VolumeSyncStatePlanned)
	item.Spec.PVCName, item.Spec.PVCUID, item.Spec.VolumeID = "other", "other", "vol-b"
	item.Spec.FromStoragePolicyID, item.Spec.ToStoragePolicyID, item.Spec.TargetVAC = "policy-a", "policy-b", "vac-b"
	return item
}

func TestScopedSweepRejectsUnrequestedPlan(t *testing.T) {
	for _, when := range []string{"initial list", "late create", "after scan"} {
		t.Run(when, func(t *testing.T) {
			sweep := inventoryTestSweep(1)
			sweep.Spec = policy.CnsVolumePolicySyncSpec{VolumeIDs: []string{"vol-a"}}
			if when != "after scan" {
				sweep.Status = policy.CnsVolumePolicySyncStatus{Phase: policy.SyncPhaseScanning}
			}
			pvc, pv := makeBoundPair("ns-a", "other", "other", "pv-b", "vol-b", "")
			h := newTestHarness(t, []runtime.Object{pvc, pv}, []client.Object{sweep},
				[]cnstypes.CnsVolume{makeBlockCNSVol("vol-b", "policy-b")})
			plan := nativePlan(sweep)
			require.NoError(t, controllerutil.SetControllerReference(sweep, plan, h.reconciler.scheme))
			if when == "late create" {
				afterFirstItemList(h, func() {
					require.NoError(t, h.ctrlClient.Create(t.Context(), plan))
				})
			} else {
				require.NoError(t, h.ctrlClient.Create(t.Context(), plan))
			}
			_, err := h.reconcile(sweep.Name)
			require.NoError(t, err)
			cur, err := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").Get(t.Context(), "other", metav1.GetOptions{})
			require.NoError(t, err)
			require.Nil(t, cur.Spec.VolumeAttributesClassName)
			status := h.getSync(sweep.Name).Status
			require.Equal(t, policy.SyncPhaseFailed, status.Phase)
			if when != "after scan" {
				require.Zero(t, status.Summary.Scanned)
			} else {
				require.Equal(t, policy.SyncSummary{Scanned: 1, Unresolved: 1}, status.Summary)
			}
		})
	}
}

func TestAbortRetryPreventsNativeStart(t *testing.T) {
	sweep := inventoryTestSweep(1)
	done := retirementItem(sweep, policy.ItemName("uid", "claim-uid"), policy.VolumeSyncStateSucceeded)
	late := nativePlan(sweep)
	pvc, pv := makeBoundPair("ns-a", "other", "other", "pv-b", "vol-b", "")
	h := newTestHarness(t, []runtime.Object{pvc, pv}, []client.Object{sweep, done, late},
		[]cnstypes.CnsVolume{makeBlockCNSVol("vol-b", "policy-b")})
	first := true
	h.reconciler.client = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, _ string, obj client.Object,
			opts ...client.SubResourceUpdateOption) error {
			if first {
				first = false
				require.True(t, obj.(*policy.CnsVolumePolicySync).IsAborting())
				require.NoError(t, c.Delete(ctx, done))
				return apierrors.NewTimeoutError("status update timed out", 0)
			}
			return c.Status().Update(ctx, obj, opts...)
		},
	})
	_, err := h.reconcile(sweep.Name)
	require.NoError(t, err)
	require.False(t, first)
	_, err = h.reconcile(sweep.Name)
	require.NoError(t, err)
	cur, err := h.k8sClient.CoreV1().PersistentVolumeClaims("ns-a").Get(t.Context(), "other", metav1.GetOptions{})
	require.NoError(t, err)
	require.Nil(t, cur.Spec.VolumeAttributesClassName)
	got := h.getSync(sweep.Name).Status
	require.Equal(t, policy.SyncPhaseFailed, got.Phase)
	require.Equal(t, policy.SyncSummary{Scanned: 1, Unresolved: 1}, got.Summary)
}
