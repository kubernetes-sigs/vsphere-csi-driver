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
	"k8s.io/apimachinery/pkg/api/meta"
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
		Spec:       policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true},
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
			if sweep.DeletionTimestamp.IsZero() {
				require.Equal(t, policysyncv1alpha1.LabelSyncUID+"="+string(sweep.UID), options.LabelSelector.String())
			} else {
				require.Nil(t, options.LabelSelector)
				require.Equal(t, "spec.syncUID="+string(sweep.UID), options.FieldSelector.String())
			}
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
	h.reconciler.apiReader = reader
	items, err = h.reconciler.listItemsBySyncUID(t.Context(), sweep)
	require.NoError(t, err)
	require.Len(t, items, 2)
	assert.Equal(t, orphan.Name, items[1].Name)
	assert.False(t, itemBelongsToSweep(orphan, sweep))
	orphan.OwnerReferences = []metav1.OwnerReference{{Kind: "ConfigMap", Name: "other", UID: "other"}}
	assert.True(t, orphanForRetirement(orphan, sweep))
	orphan.OwnerReferences[0].Controller = new(true)
	assert.False(t, orphanForRetirement(orphan, sweep))
	orphan.OwnerReferences[0].Controller = nil
	orphan.OwnerReferences[0].Kind = "CnsVolumePolicySync"
	assert.False(t, orphanForRetirement(orphan, sweep))
}

func TestMissingItemsRetiresUnlabeledRequests(t *testing.T) {
	ctx := t.Context()
	sweep := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "sweep", UID: "uid",
			Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer}},
		Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true},
		Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
			Phase:      policysyncv1alpha1.SyncPhaseModifying,
			Conditions: []metav1.Condition{{Type: policysyncv1alpha1.ConditionScanComplete, Status: metav1.ConditionTrue}},
			Summary:    policysyncv1alpha1.SyncSummary{Scanned: 5},
		},
	}
	// One item is gone, one appears late, two have damaged labels and one is already final.
	request := retirementItem(sweep, "request", policysyncv1alpha1.VolumeSyncStateAwaitingGuest)
	request.Spec.GuestCluster = "guest"
	request.Status.Guest = &policysyncv1alpha1.GuestSyncStatus{
		Phase:              policysyncv1alpha1.GuestSyncPhasePrepared,
		LastTransitionTime: metav1.NewTime(time.Now().Truncate(time.Second)),
	}
	delete(request.Labels, policysyncv1alpha1.LabelSyncUID)
	plan := retirementItem(sweep, "plan", policysyncv1alpha1.VolumeSyncStatePlanned)
	plan.Labels[policysyncv1alpha1.LabelSyncUID] = "old-uid"
	done := retirementItem(sweep, "done", policysyncv1alpha1.VolumeSyncStateSucceeded)
	old := sweep.DeepCopy()
	old.UID = "old-uid"
	foreign := retirementItem(old, "foreign", policysyncv1alpha1.VolumeSyncStateInProgress)
	foreign.Labels[policysyncv1alpha1.LabelSyncUID] = string(sweep.UID)
	foreign.OwnerReferences = []metav1.OwnerReference{
		*metav1.NewControllerRef(old, apis.SchemeGroupVersion.WithKind("CnsVolumePolicySync")),
	}
	h := newTestHarness(t, nil, []client.Object{sweep, request, plan, done, foreign}, nil)

	// A conflict must leave the parent active even if other items were retired.
	conflict := apierrors.NewConflict(apis.SchemeGroupVersion.WithResource("cnsvolumepolicysyncitems").GroupResource(),
		request.Name, errors.New("guest updated the request"))
	h.reconciler.client = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if obj.GetName() == request.Name {
				return conflict
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	_, err := h.reconcile(sweep.Name)
	require.ErrorIs(t, err, conflict)
	require.Equal(t, policysyncv1alpha1.SyncPhaseModifying, h.getSync(sweep.Name).Status.Phase)
	h.reconciler.client = h.ctrlClient

	// Fail verification once, then simulate an active item appearing between
	// the two lists. Neither case may allow the terminal status write.
	expired := apierrors.NewResourceExpired("verification snapshot expired")
	passes := 0
	h.reconciler.apiReader = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			options := (&client.ListOptions{}).ApplyOptions(opts)
			if options.FieldSelector != nil {
				require.Equal(t, "spec.syncUID=uid", options.FieldSelector.String())
				passes++
				switch passes {
				case 2:
					return expired
				case 4:
					late := retirementItem(sweep, "late", policysyncv1alpha1.VolumeSyncStateInProgress)
					late.OwnerReferences = request.OwnerReferences
					delete(late.Labels, policysyncv1alpha1.LabelSyncUID)
					require.NoError(t, c.Create(ctx, late))
				}
			}
			return c.List(ctx, list, opts...)
		},
	})
	_, err = h.reconcile(sweep.Name)
	require.ErrorIs(t, err, expired)
	require.Equal(t, policysyncv1alpha1.SyncPhaseModifying, h.getSync(sweep.Name).Status.Phase)
	_, err = h.reconcile(sweep.Name)
	require.ErrorContains(t, err, "nonfinal item ns-a/late")
	require.Equal(t, policysyncv1alpha1.SyncPhaseModifying, h.getSync(sweep.Name).Status.Phase)
	h.reconciler.apiReader = h.ctrlClient
	_, err = h.reconcile(sweep.Name)
	require.NoError(t, err)
	status := h.getSync(sweep.Name).Status
	require.Equal(t, policysyncv1alpha1.SyncPhaseFailed, status.Phase)
	ready := meta.FindStatusCondition(status.Conditions, policysyncv1alpha1.ConditionReady)
	require.NotNil(t, ready)
	assert.Equal(t, policysyncv1alpha1.ReasonItemsMissing, ready.Reason)
	assert.Contains(t, ready.Message, "found 1 by label and 4 by sweep UID")
	assert.Equal(t, policysyncv1alpha1.SyncSummary{Scanned: 5, Succeeded: 1, Skipped: 1, Unresolved: 3}, status.Summary)
	require.Len(t, status.GuestClusters, 1)
	assert.EqualValues(t, 1, status.GuestClusters[0].Unresolved)
	var got policysyncv1alpha1.CnsVolumePolicySyncItem
	require.NoError(t, h.ctrlClient.Get(ctx, client.ObjectKeyFromObject(request), &got))
	assert.Equal(t, policysyncv1alpha1.VolumeSyncStateUnresolved, got.Status.State)
	assert.Equal(t, policysyncv1alpha1.ReasonSweepAborted, got.Status.Reason)
	assert.Equal(t, request.Status.Guest, got.Status.Guest)
	require.NoError(t, h.ctrlClient.Get(ctx, client.ObjectKeyFromObject(foreign), &got))
	assert.Equal(t, policysyncv1alpha1.VolumeSyncStateInProgress, got.Status.State)
}

func TestMissingItemsPreservesDryRunPlans(t *testing.T) {
	sweep := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "preview", UID: "uid",
			Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer}},
		Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true, DryRun: true},
		Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
			Phase:      policysyncv1alpha1.SyncPhaseScanning,
			Conditions: []metav1.Condition{{Type: policysyncv1alpha1.ConditionScanComplete, Status: metav1.ConditionTrue}},
			Summary:    policysyncv1alpha1.SyncSummary{Scanned: 2},
		},
	}
	plan := retirementItem(sweep, "plan", policysyncv1alpha1.VolumeSyncStatePlanned)
	delete(plan.Labels, policysyncv1alpha1.LabelSyncUID)
	h := newTestHarness(t, nil, []client.Object{sweep, plan}, nil)
	_, err := h.reconcile(sweep.Name)
	require.NoError(t, err)
	status := h.getSync(sweep.Name).Status
	assert.Equal(t, policysyncv1alpha1.SyncPhaseFailed, status.Phase)
	assert.Equal(t, policysyncv1alpha1.SyncSummary{Scanned: 2, Planned: 1, Unresolved: 1}, status.Summary)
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
	// Simulate a damaged request that predates label validation.
	delete(awaiting.Labels, policysyncv1alpha1.LabelSyncUID)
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

func TestInterruptedScanCountsUnlabeledItemAfterPVCDeletion(t *testing.T) {
	sweep := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "resume", UID: "uid",
			Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer}},
		Spec:   policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true},
		Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{Phase: policysyncv1alpha1.SyncPhaseScanning},
	}
	item := retirementItem(sweep, policysyncv1alpha1.ItemName("uid", "claim-uid"),
		policysyncv1alpha1.VolumeSyncStatePlanned)
	delete(item.Labels, policysyncv1alpha1.LabelSyncUID)
	h := newTestHarness(t, nil, []client.Object{sweep, item}, nil)
	_, err := h.reconcile(sweep.Name)
	require.NoError(t, err)
	status := h.getSync(sweep.Name).Status
	require.Equal(t, policysyncv1alpha1.SyncPhaseFailed, status.Phase)
	assert.Equal(t, policysyncv1alpha1.SyncSummary{Scanned: 1, Skipped: 1}, status.Summary)
	require.NoError(t, h.ctrlClient.Get(t.Context(), client.ObjectKeyFromObject(item), item))
	assert.Equal(t, policysyncv1alpha1.ReasonSweepAborted, item.Status.Reason)
}

func TestExcessItemsFailSweepAndReleaseQueue(t *testing.T) {
	for _, tc := range []struct {
		name    string
		labeled int
		dryRun  bool
	}{
		{"tracking label missing from both items", 0, false},
		{"tracking count hides extra item", 1, false},
		{"extra labeled dry-run plan", 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sweep := &policysyncv1alpha1.CnsVolumePolicySync{
				ObjectMeta: metav1.ObjectMeta{Name: "sweep", UID: "uid",
					Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer}},
				Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true, DryRun: tc.dryRun},
				Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
					Phase:   policysyncv1alpha1.SyncPhaseModifying,
					Summary: policysyncv1alpha1.SyncSummary{Scanned: 2, InSync: 1},
					Conditions: []metav1.Condition{{
						Type: policysyncv1alpha1.ConditionScanComplete, Status: metav1.ConditionTrue,
					}},
				},
			}
			if tc.dryRun {
				sweep.Status.Phase = policysyncv1alpha1.SyncPhaseScanning
			}
			plan := retirementItem(sweep, "plan", policysyncv1alpha1.VolumeSyncStatePlanned)
			extra := retirementItem(sweep, "copy", policysyncv1alpha1.VolumeSyncStatePlanned)
			if tc.labeled < 2 {
				delete(extra.Labels, policysyncv1alpha1.LabelSyncUID)
			}
			if tc.labeled == 0 {
				delete(plan.Labels, policysyncv1alpha1.LabelSyncUID)
			}
			next := &policysyncv1alpha1.CnsVolumePolicySync{
				ObjectMeta: metav1.ObjectMeta{Name: "next", UID: "next-uid"},
			}
			h := newTestHarness(t, nil, []client.Object{sweep, plan, extra, next}, nil)
			_, err := h.reconcile(sweep.Name)
			require.NoError(t, err)
			status := h.getSync(sweep.Name).Status
			require.Equal(t, policysyncv1alpha1.SyncPhaseFailed, status.Phase)
			require.NotNil(t, status.CompletionTime)
			ready := meta.FindStatusCondition(status.Conditions, policysyncv1alpha1.ConditionReady)
			require.NotNil(t, ready)
			assert.Equal(t, policysyncv1alpha1.ReasonItemsMissing, ready.Reason)
			assert.Contains(t, ready.Message, "2 by sweep UID")
			assert.Equal(t, policysyncv1alpha1.SyncSummary{Scanned: 2, InSync: 1, Unresolved: 1}, status.Summary)
			for _, item := range []*policysyncv1alpha1.CnsVolumePolicySyncItem{plan, extra} {
				require.NoError(t, h.ctrlClient.Get(t.Context(), client.ObjectKeyFromObject(item), item))
				if tc.dryRun {
					assert.Equal(t, policysyncv1alpha1.VolumeSyncStatePlanned, item.Status.State)
				} else {
					assert.Equal(t, policysyncv1alpha1.ReasonSweepAborted, item.Status.Reason)
				}
			}
			blocker, err := h.reconciler.findBlockingSweep(t.Context(), next)
			require.NoError(t, err)
			assert.Empty(t, blocker)
			require.Len(t, h.eventCh, 1)
			assert.Equal(t, next.Name, (<-h.eventCh).Object.GetName())
		})
	}
}

func TestExcessItemsSurviveConcurrentDeletionAndRestart(t *testing.T) {
	for _, tc := range []struct {
		name string
		list int
	}{
		{"initial inventory", 1},
		{"before retirement", 2},
		{"verification", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sweep := &policysyncv1alpha1.CnsVolumePolicySync{
				ObjectMeta: metav1.ObjectMeta{Name: "sweep", UID: "uid",
					Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer}},
				Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true},
				Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
					Phase:   policysyncv1alpha1.SyncPhaseModifying,
					Summary: policysyncv1alpha1.SyncSummary{Scanned: 2, InSync: 1},
					Conditions: []metav1.Condition{{
						Type: policysyncv1alpha1.ConditionScanComplete, Status: metav1.ConditionTrue,
					}},
				},
			}
			original := retirementItem(sweep, "original", policysyncv1alpha1.VolumeSyncStateInProgress)
			delete(original.Labels, policysyncv1alpha1.LabelSyncUID)
			h := newTestHarness(t, nil, []client.Object{sweep, original}, nil)
			extra := retirementItem(sweep, "extra", policysyncv1alpha1.VolumeSyncStatePlanned)
			extra.OwnerReferences = original.OwnerReferences
			extra.Spec.PVCUID, extra.Spec.GuestCluster = "other-uid", "other-guest"

			// Only one live snapshot sees both items. The original disappears
			// before the controller can use that snapshot or retry retirement.
			lists := 0
			h.reconciler.apiReader = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					lists++
					if lists != tc.list {
						return c.List(ctx, list, opts...)
					}
					require.NoError(t, c.Create(ctx, extra))
					require.NoError(t, c.List(ctx, list, opts...))
					return c.Delete(ctx, original)
				},
			})
			h.reconciler.client = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
				Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if obj.GetName() == extra.Name {
						return errors.New("interrupted retirement")
					}
					return c.Update(ctx, obj, opts...)
				},
			})
			_, err := h.reconcile(sweep.Name)
			if tc.list == 3 {
				require.ErrorContains(t, err, "nonfinal item")
			} else {
				require.ErrorContains(t, err, "interrupted retirement")
			}
			aborting := h.getSync(sweep.Name)
			require.True(t, aborting.IsAborting())
			ambiguous := meta.FindStatusCondition(aborting.Status.Conditions, policysyncv1alpha1.ConditionInventoryAmbiguous)
			require.NotNil(t, ambiguous)
			assert.Equal(t, metav1.ConditionTrue, ambiguous.Status)
			assert.Equal(t, policysyncv1alpha1.ReasonExcessItems, ambiguous.Reason)
			assert.Contains(t, ambiguous.Message, "2 by sweep UID")

			h.reconciler = &Reconciler{client: h.ctrlClient, apiReader: h.ctrlClient}
			_, err = h.reconcile(sweep.Name)
			require.NoError(t, err)
			status := h.getSync(sweep.Name).Status
			require.Equal(t, policysyncv1alpha1.SyncPhaseFailed, status.Phase)
			assert.Equal(t, policysyncv1alpha1.SyncSummary{Scanned: 2, InSync: 1, Unresolved: 1}, status.Summary)
			assert.Empty(t, status.GuestClusters)
			require.NoError(t, h.ctrlClient.Get(t.Context(), client.ObjectKeyFromObject(extra), extra))
			assert.Equal(t, policysyncv1alpha1.ReasonSweepAborted, extra.Status.Reason)
		})
	}
}

func TestResumeRetirementFromOlderController(t *testing.T) {
	sweep := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "sweep", UID: "uid",
			Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer}},
		Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true},
		Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
			Phase:      policysyncv1alpha1.SyncPhaseModifying,
			Summary:    policysyncv1alpha1.SyncSummary{Scanned: 2},
			Conditions: []metav1.Condition{{Type: policysyncv1alpha1.ConditionScanComplete, Status: metav1.ConditionTrue}},
		},
	}
	retired := retirementItem(sweep, "retired", policysyncv1alpha1.VolumeSyncStateSkipped)
	retired.Status.Reason = policysyncv1alpha1.ReasonSweepAborted
	active := retirementItem(sweep, "active", policysyncv1alpha1.VolumeSyncStateInProgress)
	active.Spec.PVCUID = "other"
	h := newTestHarness(t, nil, []client.Object{sweep, retired, active}, nil)
	_, err := h.reconcile(sweep.Name)
	require.NoError(t, err)
	require.Equal(t, policysyncv1alpha1.SyncPhaseFailed, h.getSync(sweep.Name).Status.Phase)
	require.NoError(t, h.ctrlClient.Get(t.Context(), client.ObjectKeyFromObject(active), active))
	assert.Equal(t, policysyncv1alpha1.ReasonSweepAborted, active.Status.Reason)
	assert.Equal(t, policysyncv1alpha1.VolumeSyncStateUnresolved, active.Status.State)
}

func TestConcurrentItemDeletionDuringRetirement(t *testing.T) {
	now := metav1.Now()
	sweep := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "sweep", UID: "uid", DeletionTimestamp: &now,
			Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer}},
	}
	item := retirementItem(sweep, "gone", policysyncv1alpha1.VolumeSyncStateInProgress)
	h := newTestHarness(t, nil, []client.Object{sweep, item}, nil)
	h.reconciler.client = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if obj.GetName() == item.Name {
				require.NoError(t, c.Delete(ctx, obj))
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	_, err := h.reconcile(sweep.Name)
	require.NoError(t, err)
	assert.True(t, apierrors.IsNotFound(h.ctrlClient.Get(t.Context(), client.ObjectKeyFromObject(item), item)))
	assert.True(t, apierrors.IsNotFound(h.ctrlClient.Get(t.Context(), client.ObjectKeyFromObject(sweep), sweep)))
}

func TestCleanupFinalizerLossStopsModificationAndTriggersRepair(t *testing.T) {
	sweep := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "sweep", UID: "uid",
			Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer}},
		Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true},
		Status: policysyncv1alpha1.CnsVolumePolicySyncStatus{
			Phase:      policysyncv1alpha1.SyncPhaseModifying,
			Conditions: []metav1.Condition{{Type: policysyncv1alpha1.ConditionScanComplete, Status: metav1.ConditionTrue}},
		},
	}
	live := sweep.DeepCopy()
	live.Finalizers = []string{"example.com/other"}
	h := newTestHarness(t, nil, []client.Object{live}, nil)
	require.True(t, sweepWatchPredicate().Update(event.UpdateEvent{ObjectOld: sweep, ObjectNew: live}))
	require.ErrorIs(t, h.reconciler.checkSweepActive(t.Context(), sweep), errSweepStopped)
	result, err := h.reconcile(sweep.Name)
	require.NoError(t, err)
	require.Positive(t, result.RequeueAfter)
	require.NoError(t, h.reconciler.checkSweepActive(t.Context(), sweep))
	repaired := h.getSync(sweep.Name)
	assert.Contains(t, repaired.Finalizers, cnsoperatortypes.CNSVolumePolicySyncFinalizer)
	assert.Contains(t, repaired.Finalizers, "example.com/other")
	assert.False(t, sweepWatchPredicate().Update(event.UpdateEvent{ObjectOld: live, ObjectNew: repaired}))
}
