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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	apis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	policysyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

func retirementItem(sweep *policysyncv1alpha1.CnsVolumePolicySync, name string,
	state policysyncv1alpha1.VolumeSyncState,
) *policysyncv1alpha1.CnsVolumePolicySyncItem {
	return &policysyncv1alpha1.CnsVolumePolicySyncItem{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "ns-a",
			Labels: map[string]string{
				policysyncv1alpha1.LabelSyncUID: string(sweep.UID),
				policysyncv1alpha1.LabelState:   string(state),
			},
		},
		Spec: policysyncv1alpha1.CnsVolumePolicySyncItemSpec{
			SyncName: sweep.Name, SyncUID: string(sweep.UID), PVCName: "pvc", PVCUID: "claim-uid",
		},
		Status: policysyncv1alpha1.CnsVolumePolicySyncItemStatus{State: state, LastTransitionTime: metav1.Now()},
	}
}

func TestListItemsForSyncPagesAndOrphans(t *testing.T) {
	sweep := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "sweep", UID: "sweep-uid"},
	}
	owned := retirementItem(sweep, "owned", policysyncv1alpha1.VolumeSyncStateInProgress)
	h := newTestHarness(t, nil, []client.Object{sweep, owned}, nil)
	orphan := retirementItem(sweep, "orphan", policysyncv1alpha1.VolumeSyncStatePlanned)
	orphan.Spec.PVCUID = "second-uid"
	orphan.Name = policysyncv1alpha1.ItemName(string(sweep.UID), orphan.Spec.PVCUID)
	unrelated := orphan.DeepCopy()
	unrelated.Name = "copied-label-and-spec"
	expired := apierrors.NewResourceExpired("snapshot expired")
	failLastPage := true
	reader := interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
		List: func(_ context.Context, _ client.WithWatch, obj client.ObjectList, opts ...client.ListOption) error {
			options := (&client.ListOptions{}).ApplyOptions(opts)
			require.EqualValues(t, itemListPageSize, options.Limit)
			require.Equal(t, policysyncv1alpha1.LabelSyncUID+"="+string(sweep.UID), options.LabelSelector.String())
			page := obj.(*policysyncv1alpha1.CnsVolumePolicySyncItemList)
			switch options.Continue {
			case "":
				page.Items = []policysyncv1alpha1.CnsVolumePolicySyncItem{*owned}
				page.Continue = "empty"
			case "empty":
				page.Continue = "last"
			case "last":
				if failLastPage {
					return expired
				}
				page.Items = []policysyncv1alpha1.CnsVolumePolicySyncItem{*orphan, *unrelated}
			default:
				t.Fatalf("unexpected continue token %q", options.Continue)
			}
			return nil
		},
	})
	items, err := listItemsForSync(t.Context(), reader, sweep, itemListPageSize)
	require.ErrorIs(t, err, expired)
	assert.Nil(t, items)

	failLastPage = false
	items, err = listItemsForSync(t.Context(), reader, sweep, itemListPageSize)
	require.NoError(t, err)
	require.Len(t, items, 1)
	assert.Equal(t, owned.Name, items[0].Name)
	now := metav1.Now()
	sweep.DeletionTimestamp = &now
	items, err = listItemsForSync(t.Context(), reader, sweep, itemListPageSize)
	require.NoError(t, err)
	require.Len(t, items, 2)
	assert.Equal(t, orphan.Name, items[1].Name)
	assert.False(t, itemBelongsToSweep(orphan, sweep))
}

func TestSweepDeletionRetiresOwnedItemsBeforeNextSweep(t *testing.T) {
	ctx := t.Context()
	now := metav1.Now()
	sweep := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sweep", UID: "sweep-uid", DeletionTimestamp: &now,
			Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
		},
		Spec:   policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true},
		Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{Phase: policysyncv1alpha1.SyncPhaseModifying},
	}
	next := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{
			Name: "next", UID: "next-uid",
			Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
		},
		Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true, DryRun: true},
	}
	planned := retirementItem(sweep, "a-planned", policysyncv1alpha1.VolumeSyncStatePlanned)
	awaiting := retirementItem(sweep, "b-awaiting", policysyncv1alpha1.VolumeSyncStateAwaitingGuest)
	awaiting.Status.Guest = &policysyncv1alpha1.GuestSyncStatus{
		Phase: policysyncv1alpha1.GuestSyncPhasePrepared, LastTransitionTime: now,
	}
	started := retirementItem(sweep, "c-started", policysyncv1alpha1.VolumeSyncStateInProgress)
	done := retirementItem(sweep, "d-done", policysyncv1alpha1.VolumeSyncStateSucceeded)

	// An item from a same-name predecessor must not be retired, even with a copied label.
	predecessor := sweep.DeepCopy()
	predecessor.UID = "old-uid"
	foreign := retirementItem(predecessor, "foreign", policysyncv1alpha1.VolumeSyncStateInProgress)
	foreign.Labels[policysyncv1alpha1.LabelSyncUID] = string(sweep.UID)
	foreign.OwnerReferences = []metav1.OwnerReference{
		*metav1.NewControllerRef(predecessor, apis.SchemeGroupVersion.WithKind("CnsVolumePolicySync")),
	}
	pvc, _ := makeBoundPair("ns-a", "pvc", "claim-uid", "pv", "vol", "vac-a")
	pvc.Annotations = map[string]string{"example.com/keep": "value"}
	objects := []client.Object{sweep, next, planned, awaiting, started, done, foreign}
	h := newTestHarness(t, []runtime.Object{pvc}, objects, nil)

	// Another item writer can win a race. Leave the sweep deleting until the
	// next reconcile can retire all outstanding items.
	conflict := apierrors.NewConflict(apis.SchemeGroupVersion.WithResource("cnsvolumepolicysyncitems").GroupResource(),
		awaiting.Name, errors.New("guest updated the item"))
	unavailable := apierrors.NewInternalError(errors.New("planned item update unavailable"))
	h.reconciler.client = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if obj.GetName() == planned.Name {
				return unavailable
			}
			if _, ok := obj.(*policysyncv1alpha1.CnsVolumePolicySyncItem); ok && obj.GetName() == awaiting.Name {
				return conflict
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	_, err := h.reconcile(sweep.Name)
	require.ErrorIs(t, err, unavailable)
	require.ErrorIs(t, err, conflict)
	var retired policysyncv1alpha1.CnsVolumePolicySyncItem
	require.NoError(t, h.ctrlClient.Get(ctx, client.ObjectKeyFromObject(started), &retired))
	require.Equal(t, policysyncv1alpha1.VolumeSyncStateUnresolved, retired.Status.State)
	require.Equal(t, policysyncv1alpha1.ReasonSweepAborted, retired.Status.Reason)
	require.Contains(t, h.getSync(sweep.Name).Finalizers, cnsoperatortypes.CNSVolumePolicySyncFinalizer)
	result, err := h.reconcile(next.Name)
	require.NoError(t, err)
	assert.Equal(t, pendingRequeuePeriod, result.RequeueAfter)
	assert.Equal(t, policysyncv1alpha1.SyncPhasePending, h.getSync(next.Name).Status.Phase)

	h.reconciler.client = h.ctrlClient
	_, err = h.reconcile(sweep.Name)
	require.NoError(t, err)
	assert.True(t, apierrors.IsNotFound(h.ctrlClient.Get(ctx, client.ObjectKeyFromObject(sweep), sweep)))
	for _, tc := range []struct {
		item   *policysyncv1alpha1.CnsVolumePolicySyncItem
		state  policysyncv1alpha1.VolumeSyncState
		reason string
	}{
		{planned, policysyncv1alpha1.VolumeSyncStateSkipped, policysyncv1alpha1.ReasonSweepAborted},
		{awaiting, policysyncv1alpha1.VolumeSyncStateUnresolved, policysyncv1alpha1.ReasonSweepAborted},
		{started, policysyncv1alpha1.VolumeSyncStateUnresolved, policysyncv1alpha1.ReasonSweepAborted},
		{done, policysyncv1alpha1.VolumeSyncStateSucceeded, ""},
		{foreign, policysyncv1alpha1.VolumeSyncStateInProgress, ""},
	} {
		var got policysyncv1alpha1.CnsVolumePolicySyncItem
		require.NoError(t, h.ctrlClient.Get(ctx, client.ObjectKeyFromObject(tc.item), &got))
		assert.Equal(t, tc.state, got.Status.State, got.Name)
		assert.Equal(t, string(tc.state), got.Labels[policysyncv1alpha1.LabelState], got.Name)
		assert.Equal(t, tc.reason, got.Status.Reason, got.Name)
		assert.Equal(t, tc.item.Status.Guest != nil, got.Status.Guest != nil)
	}
	for _, action := range h.k8sClient.Actions() {
		if action.GetResource().Resource == "persistentvolumeclaims" {
			assert.Contains(t, []string{"get", "list", "watch"}, action.GetVerb())
		}
	}
	gotPVC, err := h.k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(ctx, pvc.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, pvc.Spec, gotPVC.Spec)
	assert.Equal(t, pvc.Annotations, gotPVC.Annotations)
	require.Len(t, h.eventCh, 1)
	assert.Equal(t, next.Name, (<-h.eventCh).Object.GetName())
}

func TestSweepTTLRetainsDryRunPlans(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC))
	ttl := int32(0)
	sweep := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{
			Name: "preview", UID: "preview-uid", Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
		},
		Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{DryRun: true, TTLSecondsAfterFinished: &ttl},
		Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
			Phase: policysyncv1alpha1.SyncPhaseCompleted, CompletionTime: &now,
		},
	}
	plan := retirementItem(sweep, "plan", policysyncv1alpha1.VolumeSyncStatePlanned)
	h := newTestHarness(t, nil, []client.Object{sweep, plan}, nil)
	_, err := h.reconcile(sweep.Name)
	require.NoError(t, err)
	assert.False(t, h.getSync(sweep.Name).DeletionTimestamp.IsZero())
	_, err = h.reconcile(sweep.Name)
	require.NoError(t, err)
	assert.True(t, apierrors.IsNotFound(h.ctrlClient.Get(t.Context(), client.ObjectKeyFromObject(sweep), sweep)))
	items := h.listItems(string(sweep.UID))
	require.Len(t, items, 1)
	assert.Equal(t, policysyncv1alpha1.VolumeSyncStatePlanned, items[0].Status.State)
	assert.Empty(t, items[0].Status.Reason)
}

func TestPVCEventsRouteByActiveItemPVCUID(t *testing.T) {
	ch := make(chan event.GenericEvent, 8)
	r := &Reconciler{eventCh: ch}
	sweep := &policysyncv1alpha1.CnsVolumePolicySync{ObjectMeta: metav1.ObjectMeta{Name: "active", UID: "uid"}}
	active := retirementItem(sweep, "active", policysyncv1alpha1.VolumeSyncStateInProgress)
	planned := retirementItem(sweep, "planned", policysyncv1alpha1.VolumeSyncStatePlanned)
	planned.Spec.PVCUID = "planned-uid"
	r.watchActivePVCs(sweep, []policysyncv1alpha1.CnsVolumePolicySyncItem{*active, *planned})
	oldPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc", Namespace: "ns-a", UID: "claim-uid"},
	}
	replacement := oldPVC.DeepCopy()
	replacement.UID = "replacement-uid"
	unrelated := oldPVC.DeepCopy()
	unrelated.Namespace = "ns-b"
	queued := oldPVC.DeepCopy()
	queued.UID = "planned-uid"

	r.onPVCUpdate(oldPVC, oldPVC.DeepCopy())
	r.onPVCUpdate(oldPVC, replacement)
	r.onPVCDelete(cache.DeletedFinalStateUnknown{Obj: oldPVC})
	r.onPVCUpdate(nil, replacement)
	r.onPVCDelete(unrelated)
	r.onPVCUpdate(queued, queued.DeepCopy())
	r.cleanupSyncMemory(sweep.UID)
	r.onPVCDelete(oldPVC)
	require.Len(t, ch, 3)
	for range 3 {
		assert.Equal(t, sweep.Name, (<-ch).Object.GetName())
	}
}

func TestSweepWatchPredicate(t *testing.T) {
	filter := sweepWatchPredicate()
	old := &policysyncv1alpha1.CnsVolumePolicySync{ObjectMeta: metav1.ObjectMeta{Generation: 1}}
	statusOnly := old.DeepCopy()
	statusOnly.Status.Phase = policysyncv1alpha1.SyncPhaseModifying
	assert.False(t, filter.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: statusOnly}))
	updated := old.DeepCopy()
	updated.Generation++
	assert.True(t, filter.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: updated}))
	deleting := old.DeepCopy()
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	assert.True(t, filter.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: deleting}))
	assert.False(t, filter.Update(event.UpdateEvent{ObjectOld: deleting, ObjectNew: deleting.DeepCopy()}))
}
