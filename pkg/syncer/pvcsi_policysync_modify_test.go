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
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	cnsoperator "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	policy "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

const (
	policySyncTestVolume   = "supervisor-pvc"
	policySyncTestGuestVAC = "guest-new"
	policySyncTestOldVAC   = "guest-old"
)

type guestPolicySyncFixture struct {
	w                 *guestPolicySyncWatcher
	guest, supervisor *kubefake.Clientset
	cns               client.WithWatch
	key               guestItemKey

	item    *policy.CnsVolumePolicySyncItem
	pvc     *corev1.PersistentVolumeClaim
	pv      *corev1.PersistentVolume
	backing *corev1.PersistentVolumeClaim
	ns      *corev1.Namespace
}

func newGuestPolicySyncFixture(t *testing.T) *guestPolicySyncFixture {
	t.Helper()
	now := metav1.Now()
	sweep := metav1.ObjectMeta{Name: "sweep", UID: "sweep-uid"}
	backing := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "supervisor-ns", Name: policySyncTestVolume, UID: "supervisor-uid", ResourceVersion: "42",
		},
		Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "supervisor-pv", VolumeAttributesClassName: ptr.To("old")},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase: corev1.ClaimBound, CurrentVolumeAttributesClassName: ptr.To("old"),
		},
	}
	item := &policy.CnsVolumePolicySyncItem{
		ObjectMeta: metav1.ObjectMeta{
			Name: policy.ItemName(string(sweep.UID), string(backing.UID)), Namespace: backing.Namespace, UID: "item",
			Labels: map[string]string{policy.LabelGuestCluster: "vks", policy.LabelSyncUID: string(sweep.UID)},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "cns.vmware.com/v1alpha1", Kind: "CnsVolumePolicySync", Name: sweep.Name, UID: sweep.UID,
				Controller: ptr.To(true),
			}},
		},
		Spec: policy.CnsVolumePolicySyncItemSpec{
			SyncName: sweep.Name, SyncUID: string(sweep.UID), PVCName: backing.Name, PVCUID: string(backing.UID),
			GuestCluster: "vks", GuestClusterID: "vks-uid", GuestPVCUID: "guest-uid",
			ToStoragePolicyID: "policy-b", TargetVAC: "new", PreviousVAC: "old",
		},
		Status: policy.CnsVolumePolicySyncItemStatus{
			State: policy.VolumeSyncStateAwaitingGuest, GuestRequestedTime: &now, LastTransitionTime: now,
			GuestPVCName: "guest-pvc", GuestPVCNamespace: "guest-ns",
		},
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: "guest-pvc", Namespace: "guest-ns", UID: "guest-uid", ResourceVersion: "12",
			Annotations: map[string]string{"keep": "yes"},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			VolumeName: "guest-pv", VolumeAttributesClassName: ptr.To(policySyncTestOldVAC),
		},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase: corev1.ClaimBound, CurrentVolumeAttributesClassName: ptr.To(policySyncTestOldVAC),
		},
	}
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "guest-pv", UID: "pv-uid", ResourceVersion: "10"},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{Namespace: pvc.Namespace, Name: pvc.Name, UID: pvc.UID},
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{
				Driver: common.VSphereCSIDriverName, VolumeHandle: backing.Name,
			}},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: pvc.Namespace}}
	guest := kubefake.NewClientset(pvc, pv, ns,
		testPolicySyncVAC(policySyncTestOldVAC, "old"), testPolicySyncVAC(policySyncTestGuestVAC, "new"))
	sv := kubefake.NewClientset(backing)
	scheme := runtime.NewScheme()
	require.NoError(t, cnsoperator.AddToScheme(scheme))
	cns := ctrlfake.NewClientBuilder().WithScheme(scheme).WithObjects(item).Build()
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{guestPolicySyncPVIndex: indexGuestPolicySyncPV})
	require.NoError(t, indexer.Add(pv.DeepCopy()))
	w := &guestPolicySyncWatcher{
		guest: guest, supervisor: sv, items: cns, namespace: backing.Namespace,
		patchPVC: func(ctx context.Context, pvc *corev1.PersistentVolumeClaim, data []byte) (
			*corev1.PersistentVolumeClaim, error) {
			return guest.CoreV1().PersistentVolumeClaims(pvc.Namespace).Patch(ctx, pvc.Name,
				k8stypes.MergePatchType, data, metav1.PatchOptions{})
		},
		clusterName: "vks", clusterUID: "vks-uid", pvIndexer: indexer,
	}
	return &guestPolicySyncFixture{
		w: w, guest: guest, supervisor: sv, cns: cns,
		key: guestItemKey{client.ObjectKeyFromObject(item), item.UID}, item: item, pv: pv, pvc: pvc,
		backing: backing, ns: ns,
	}
}

func testPolicySyncVAC(name, supervisorVAC string) *storagev1.VolumeAttributesClass {
	return &storagev1.VolumeAttributesClass{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: k8stypes.UID(name + "-uid")},
		DriverName: common.VSphereCSIDriverName,
		Parameters: map[string]string{"svVolumeAttributesClass": supervisorVAC},
	}
}

func (f *guestPolicySyncFixture) guestPVC(t *testing.T) *corev1.PersistentVolumeClaim {
	t.Helper()
	pvc, err := f.guest.CoreV1().PersistentVolumeClaims(f.pvc.Namespace).Get(t.Context(), f.pvc.Name, metav1.GetOptions{})
	require.NoError(t, err)
	return pvc
}

func countPolicySyncPVCPatches(actions []clienttesting.Action) int {
	count := 0
	for _, action := range actions {
		if action.Matches("patch", "persistentvolumeclaims") {
			count++
		}
	}
	return count
}

func TestGuestPolicySyncListsBatchConcurrentChecks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var lists guestPolicySyncLists[bool]
		calls := make(chan sets.Set[string], 2)
		finishFirst := make(chan struct{})
		list := func(_ context.Context, keys sets.Set[string]) (map[string]bool, error) {
			calls <- keys
			if keys.Has("first") {
				<-finishFirst
			}
			return map[string]bool{"first": true, "second": true, "late": true}, nil
		}
		check := func(key string) {
			ok, err := lists.read(t.Context(), key, list)
			assert.NoError(t, err)
			assert.True(t, ok)
		}
		go check("first")
		go check("second")
		require.Equal(t, sets.New("first", "second"), <-calls)
		// Arrive while the existing list is in flight. A new snapshot is required.
		go check("late")
		require.Equal(t, sets.New("late"), <-calls)
		close(finishFirst)
		synctest.Wait()
	})
}

func TestGuestPolicySyncLooksForAliasesAndAttachmentsOnLaterPages(t *testing.T) {
	for _, first := range []bool{true, false} {
		t.Run(fmt.Sprintf("alias first %t", first), func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			pages := 0
			f.guest.PrependReactor("list", "persistentvolumes", func(a clienttesting.Action) (bool, runtime.Object, error) {
				pages++
				pv := f.pv.DeepCopy()
				if (pages%2 == 1) == first {
					pv.Name = "alias"
				}
				page := &corev1.PersistentVolumeList{Items: []corev1.PersistentVolume{*pv}}
				if pages%2 == 1 {
					page.Continue = "next"
				}
				return true, page, nil
			})
			matches, err := f.w.listGuestPVs(t.Context(), sets.New(f.backing.Name))
			require.NoError(t, err)
			require.True(t, matches[f.backing.Name].duplicate)
			require.NoError(t, f.w.reconcile(t.Context(), f.key))
			require.Equal(t, 4, pages)
			require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
			require.Equal(t, policy.ReasonStaleRequest, string(f.live(t).Status.Guest.Reason))
		})
	}
	t.Run("VAC alias on second page", func(t *testing.T) {
		f := newGuestPolicySyncFixture(t)
		pages := 0
		f.guest.PrependReactor("list", "volumeattributesclasses", func(clienttesting.Action) (bool, runtime.Object, error) {
			pages++
			page := &storagev1.VolumeAttributesClassList{Items: []storagev1.VolumeAttributesClass{
				*testPolicySyncVAC(fmt.Sprintf("alias-%d", pages), "new"),
			}}
			if pages == 1 {
				page.Continue = "next"
			}
			return true, page, nil
		})
		require.NoError(t, f.w.reconcile(t.Context(), f.key))
		require.Equal(t, 2, pages)
		require.Equal(t, policy.ReasonAmbiguousVACInGuest, string(f.live(t).Status.Guest.Reason))
		require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
	})

	t.Run("pending attachment on second page", func(t *testing.T) {
		f := newGuestPolicySyncFixture(t)
		pages := 0
		f.guest.PrependReactor("list", "volumeattachments", func(clienttesting.Action) (bool, runtime.Object, error) {
			pages++
			if pages == 1 {
				return true, &storagev1.VolumeAttachmentList{ListMeta: metav1.ListMeta{Continue: "next"}}, nil
			}
			return true, &storagev1.VolumeAttachmentList{Items: []storagev1.VolumeAttachment{{
				Spec: storagev1.VolumeAttachmentSpec{
					Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: ptr.To(f.pv.Name)},
				},
			}}}, nil
		})
		require.NoError(t, f.w.reconcile(t.Context(), f.key))
		require.Equal(t, 2, pages)
		require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
		require.Equal(t, policy.ReasonAttached, string(f.live(t).Status.Guest.Reason))
	})
}

func TestGuestPolicySyncRecoversAfterLostPatchResponse(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	lostResponse := false
	f.guest.PrependReactor("patch", "persistentvolumeclaims",
		func(action clienttesting.Action) (bool, runtime.Object, error) {
			if lostResponse {
				return false, nil, nil
			}
			lostResponse = true
			patch := struct {
				Metadata metav1.ObjectMeta                `json:"metadata"`
				Spec     corev1.PersistentVolumeClaimSpec `json:"spec"`
			}{}
			require.NoError(t, json.Unmarshal(action.(clienttesting.PatchAction).GetPatch(), &patch))
			assert.Equal(t, f.pvc.ResourceVersion, patch.Metadata.ResourceVersion)
			assert.Equal(t, f.pvc.UID, patch.Metadata.UID)
			live := f.pvc.DeepCopy()
			live.ResourceVersion = "13"
			live.Spec.VolumeAttributesClassName = patch.Spec.VolumeAttributesClassName
			for key, value := range patch.Metadata.Annotations {
				live.Annotations[key] = value
			}
			require.NoError(t, f.guest.Tracker().Update(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"),
				live, live.Namespace))
			return true, nil, apierrors.NewTimeoutError("lost response to committed patch", 0)
		})
	require.True(t, apierrors.IsTimeout(f.w.reconcile(t.Context(), f.key)))
	require.Equal(t, policy.GuestSyncPhasePrepared, f.live(t).Status.Guest.Phase)
	require.NoError(t, f.w.reconcile(t.Context(), f.key))
	assert.Equal(t, policy.GuestSyncPhaseApplied, f.live(t).Status.Guest.Phase)
	assert.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
}

func (f *guestPolicySyncFixture) live(t *testing.T) *policy.CnsVolumePolicySyncItem {
	t.Helper()
	item := &policy.CnsVolumePolicySyncItem{}
	require.NoError(t, f.cns.Get(t.Context(), f.key.ObjectKey, item))
	return item
}

func (f *guestPolicySyncFixture) updatePVC(t *testing.T, pvc *corev1.PersistentVolumeClaim) {
	t.Helper()
	_, err := f.guest.CoreV1().PersistentVolumeClaims(pvc.Namespace).Update(t.Context(), pvc, metav1.UpdateOptions{})
	require.NoError(t, err)
}

type guestItemClient struct {
	client.WithWatch
	before func(*policy.CnsVolumePolicySyncItem, []byte) error
	after  func(*policy.CnsVolumePolicySyncItem) error
}

func (c guestItemClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object,
	opts ...client.GetOption) error {
	if _, ok := obj.(*policy.CnsVolumePolicySyncItem); !ok {
		return errors.New("guest cannot read parent or Supervisor VAC")
	}
	return c.WithWatch.Get(ctx, key, obj, opts...)
}

func (c guestItemClient) Patch(ctx context.Context, obj client.Object, p client.Patch,
	opts ...client.PatchOption) error {
	item := obj.(*policy.CnsVolumePolicySyncItem)
	if c.before != nil {
		data, err := p.Data(obj)
		if err != nil {
			return err
		}
		if err := c.before(item, data); err != nil {
			return err
		}
	}
	if err := c.WithWatch.Patch(ctx, obj, p, opts...); err != nil {
		return err
	}
	if c.after != nil {
		return c.after(item)
	}
	return nil
}

func TestGuestPolicySyncAppliesOnce(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	events := record.NewFakeRecorder(2)
	f.w.recorder = events
	var phases []policy.GuestSyncPhase
	f.w.items = guestItemClient{WithWatch: f.cns, before: func(item *policy.CnsVolumePolicySyncItem, data []byte) error {
		var got policy.CnsVolumePolicySyncItem
		require.NoError(t, json.Unmarshal(data, &got))
		g := got.Status.Guest
		require.NotNil(t, g)
		require.False(t, g.LastTransitionTime.IsZero())
		expected, err := json.Marshal(map[string]any{"metadata": map[string]any{
			"uid": f.item.UID, "resourceVersion": f.live(t).ResourceVersion}, "status": map[string]any{"guest": g}})
		require.NoError(t, err)
		assert.JSONEq(t, string(expected), string(data))
		assert.Equal(t, string(f.pv.UID), g.PVUID)
		assert.Equal(t, "12", g.PVCResourceVersion)
		assert.Equal(t, policySyncTestOldVAC, g.PreviousVAC)
		assert.Equal(t, policySyncTestGuestVAC, g.TargetVAC)
		assert.Equal(t, "guest-new-uid", g.TargetVACUID)
		phases = append(phases, g.Phase)
		return nil
	}}
	// Audit annotations must never authorize or suppress a request.
	f.pvc.Annotations[common.AnnVolumePolicySync] = f.item.Spec.SyncName
	f.updatePVC(t, f.pvc)
	for range 2 {
		require.NoError(t, f.w.reconcile(t.Context(), f.key))
	}
	require.Equal(t, []policy.GuestSyncPhase{policy.GuestSyncPhasePrepared, policy.GuestSyncPhaseApplied}, phases)
	for _, action := range f.supervisor.Actions() {
		assert.True(t, action.Matches("get", "persistentvolumeclaims"))
		assert.Equal(t, f.backing.Namespace, action.GetNamespace())
	}
	for _, action := range f.guest.Actions() {
		if action.GetVerb() == "patch" {
			require.True(t, action.Matches("patch", "persistentvolumeclaims"))
			assert.JSONEq(t, `{"metadata":{"uid":"guest-uid","resourceVersion":"12","annotations":{
    "cns.vmware.com/volume-policy-synced-by":"sweep","cns.vmware.com/volume-policy-sync-previous-vac":"guest-old"}},
    "spec":{"volumeAttributesClassName":"guest-new"}}`, string(action.(clienttesting.PatchAction).GetPatch()))
		}
	}
	assert.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
	assert.Equal(t, "yes", f.guestPVC(t).Annotations["keep"])
	require.Len(t, events.Events, 1)
	assert.Contains(t, <-events.Events, "PolicySyncApplied")
}

func TestGuestPolicySyncLostResultDoesNotReplay(t *testing.T) {
	for _, phase := range []policy.GuestSyncPhase{policy.GuestSyncPhasePrepared, policy.GuestSyncPhaseApplied} {
		t.Run(string(phase), func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			f.w.items = guestItemClient{WithWatch: f.cns, after: func(item *policy.CnsVolumePolicySyncItem) error {
				if item.Status.Guest.Phase == phase {
					return apierrors.NewTimeoutError("reply lost", 0)
				}
				return nil
			}}
			require.True(t, apierrors.IsTimeout(f.w.reconcile(t.Context(), f.key)))
			require.Equal(t, phase, f.live(t).Status.Guest.Phase)
			if phase == policy.GuestSyncPhaseApplied {
				f.pvc.ResourceVersion = "14"
				f.updatePVC(t, f.pvc)
			} else {
				require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
			}
			f.w.items = f.cns
			require.NoError(t, f.w.reconcile(t.Context(), f.key))
			assert.Equal(t, policy.GuestSyncPhaseApplied, f.live(t).Status.Guest.Phase)
			assert.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
		})
	}
}

func TestGuestPolicySyncLateFailure(t *testing.T) {
	const quota = `admission webhook "validate-quota-on-update.k8s.io" denied the request: Insufficient storage quota`
	for _, tc := range []struct {
		name, msg, want string
		age             time.Duration
	}{
		{"quota", quota, policy.ReasonQuotaExceeded, 0},
		{"terminating target", quota, policy.ReasonQuotaExceeded, 0},
		{"guest ahead", quota, policy.ReasonQuotaExceeded, time.Second},
		{"within skew", quota, policy.ReasonQuotaExceeded, -guestQuotaClockSkew},
		{"outside skew", quota, policy.ReasonInfeasible, -guestQuotaClockSkew - time.Second},
		{"old condition", quota, policy.ReasonInfeasible, -time.Hour},
		{"missing timestamp", quota, policy.ReasonInfeasible, 0},
		{"RBAC", "storage quota webhook denied VAC change for volume X: user cannot patch", policy.ReasonInfeasible, 0},
		{"unrelated", `admission webhook "other" denied the request: insufficient storage quota`, policy.ReasonInfeasible, 0},
		{"unassigned policy", strings.ReplaceAll(quota, "Insufficient storage quota", "absent"), policy.ReasonInfeasible, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			require.NoError(t, f.w.reconcile(t.Context(), f.key))
			item := f.live(t)
			item.Status.State = policy.VolumeSyncStateInProgress
			require.NoError(t, f.cns.Update(t.Context(), item))
			if tc.name == "terminating target" {
				vacs := f.guest.StorageV1().VolumeAttributesClasses()
				vac, err := vacs.Get(t.Context(), policySyncTestGuestVAC, metav1.GetOptions{})
				require.NoError(t, err)
				vac.Finalizers = []string{"kubernetes.io/vac-protection"}
				vac.DeletionTimestamp = ptr.To(metav1.Now())
				_, err = vacs.Update(t.Context(), vac, metav1.UpdateOptions{})
				require.NoError(t, err)
			}
			pvc := f.guestPVC(t)
			pvc.Status.ModifyVolumeStatus = &corev1.ModifyVolumeStatus{
				TargetVolumeAttributesClassName: "other", Status: corev1.PersistentVolumeClaimModifyVolumeInfeasible}
			pvc.Status.Conditions = []corev1.PersistentVolumeClaimCondition{{
				Type:   corev1.PersistentVolumeClaimVolumeModifyVolumeError,
				Status: corev1.ConditionTrue, Message: tc.msg,
				LastTransitionTime: metav1.NewTime(item.Status.GuestRequestedTime.Add(tc.age))}}
			if tc.name == "missing timestamp" {
				pvc.Status.Conditions[0].LastTransitionTime = metav1.Time{}
			}
			f.updatePVC(t, pvc)
			require.NoError(t, f.w.reconcile(t.Context(), f.key))
			require.Equal(t, policy.GuestSyncPhaseApplied, f.live(t).Status.Guest.Phase)
			pvc.Status.ModifyVolumeStatus.TargetVolumeAttributesClassName = policySyncTestGuestVAC
			f.updatePVC(t, pvc)
			require.NoError(t, f.w.reconcile(t.Context(), f.key))
			result := f.live(t).Status.Guest
			assert.Equal(t, policy.GuestSyncPhaseFailed, result.Phase)
			assert.Equal(t, tc.want, string(result.Reason))
			switch {
			case tc.name == "missing timestamp":
				assert.Contains(t, result.Message, "ModifyVolumeError has no timestamp")
				assert.NotContains(t, result.Message, tc.msg)
			case tc.age < -guestQuotaClockSkew:
				assert.Contains(t, result.Message, "ModifyVolumeError predates")
				assert.NotContains(t, result.Message, tc.msg)
			default:
				assert.Equal(t, tc.msg, result.Message)
			}
			assert.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
		})
	}
}

func TestGuestPolicySyncRequiresActiveRequest(t *testing.T) {
	type item = policy.CnsVolumePolicySyncItem
	for name, change := range map[string]func(*item){
		"deleting":                 func(i *item) { i.DeletionTimestamp = ptr.To(metav1.Now()) },
		"unexpected name":          func(i *item) { i.Name = "other" },
		"owner kind":               func(i *item) { i.OwnerReferences[0].Kind = "Other" },
		"owner version":            func(i *item) { i.OwnerReferences[0].APIVersion = "v1" },
		"owner name":               func(i *item) { i.OwnerReferences[0].Name = "other" },
		"native intent":            func(i *item) { i.Status.NativePatch = &policy.NativePatchStatus{} },
		"wrong guest":              func(i *item) { i.Spec.GuestCluster = "other" },
		"recreated cluster":        func(i *item) { i.Spec.GuestClusterID = "new-uid" },
		"missing scanned identity": func(i *item) { i.Spec.GuestPVCUID = "" },
		"missing request time":     func(i *item) { i.Status.GuestRequestedTime = nil },
		"wrong selector":           func(i *item) { i.Labels[policy.LabelGuestCluster] = "neighbor" },
		"lost owner":               func(i *item) { i.OwnerReferences = nil },
		"wrong owner":              func(i *item) { i.OwnerReferences[0].UID = "other" },
		"terminal":                 func(i *item) { i.Status.State = policy.VolumeSyncStateSucceeded },
		"unissued":                 func(i *item) { i.Status.State = policy.VolumeSyncStatePlanned },
		"observation only":         func(i *item) { i.Status.State = policy.VolumeSyncStateInProgress },
		"failed": func(i *policy.CnsVolumePolicySyncItem) {
			i.Status.Guest = &policy.GuestSyncStatus{Phase: policy.GuestSyncPhaseFailed}
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			item := f.live(t)
			change(item)
			require.False(t, f.w.active(item))
			if item.DeletionTimestamp != nil || item.Name != f.key.Name {
				return // Both fields are server managed on UPDATE.
			}
			require.NoError(t, f.cns.Update(t.Context(), item))
			require.NoError(t, f.w.reconcile(t.Context(), f.key))
			assert.Empty(t, f.guest.Actions())
			assert.Empty(t, f.supervisor.Actions())
			assert.Equal(t, item.ResourceVersion, f.live(t).ResourceVersion)
		})
	}
}

func TestGuestPolicySyncPreflight(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		change       func(*testing.T, *guestPolicySyncFixture)
	}{
		{"opted out PVC", policy.ReasonGuestOptedOut, func(t *testing.T, f *guestPolicySyncFixture) {
			f.pvc.Annotations[common.AnnPolicySyncOptOut] = "disabled"
			f.updatePVC(t, f.pvc)
		}},
		{"namespace", policy.ReasonGuestOptedOut, func(t *testing.T, f *guestPolicySyncFixture) {
			f.ns.Annotations = map[string]string{common.AnnPolicySyncOptOut: "disabled"}
			_, err := f.guest.CoreV1().Namespaces().Update(t.Context(), f.ns, metav1.UpdateOptions{})
			require.NoError(t, err)
		}},
		{"rebound Retain PV", policy.ReasonStaleRequest, func(t *testing.T, f *guestPolicySyncFixture) {
			f.pv.Spec.ClaimRef.UID = "new"
			f.pvc.UID = "new"
			f.updatePVC(t, f.pvc)
			_, err := f.guest.CoreV1().PersistentVolumes().Update(t.Context(), f.pv, metav1.UpdateOptions{})
			require.NoError(t, err)
		}},
		{"wrong guest name", policy.ReasonStaleRequest, func(t *testing.T, f *guestPolicySyncFixture) {
			i := f.live(t)
			i.Status.GuestPVCName = "other"
			require.NoError(t, f.cns.Update(t.Context(), i))
		}},
		{"NFS", policy.ReasonStaleRequest, func(t *testing.T, f *guestPolicySyncFixture) {
			f.pv.Spec.CSI.FSType = common.NfsV4FsType
			_, err := f.guest.CoreV1().PersistentVolumes().Update(t.Context(), f.pv, metav1.UpdateOptions{})
			require.NoError(t, err)
		}},
		{"file", policy.ReasonStaleRequest, func(t *testing.T, f *guestPolicySyncFixture) {
			f.pv.Spec.CSI.VolumeAttributes = map[string]string{common.AttributeDiskType: common.DiskTypeFileVolume}
			_, err := f.guest.CoreV1().PersistentVolumes().Update(t.Context(), f.pv, metav1.UpdateOptions{})
			require.NoError(t, err)
		}},
		{"missing current VAC", policy.ReasonStaleRequest, func(t *testing.T, f *guestPolicySyncFixture) {
			require.NoError(t, f.guest.StorageV1().VolumeAttributesClasses().Delete(t.Context(), policySyncTestOldVAC,
				metav1.DeleteOptions{}))
		}},
		{"remapped current VAC", policy.ReasonStaleRequest, func(t *testing.T, f *guestPolicySyncFixture) {
			_, err := f.guest.StorageV1().VolumeAttributesClasses().Update(t.Context(),
				testPolicySyncVAC(policySyncTestOldVAC, "third"), metav1.UpdateOptions{})
			require.NoError(t, err)
		}},
		{"no previous VAC", policy.ReasonStaleRequest, func(t *testing.T, f *guestPolicySyncFixture) {
			item := f.live(t)
			item.Spec.PreviousVAC = ""
			require.NoError(t, f.cns.Update(t.Context(), item))
			f.backing.Spec.VolumeAttributesClassName = nil
			f.backing.Status.CurrentVolumeAttributesClassName = nil
			f.updateBacking(t)
		}},
		{"wrong VAC driver", policy.ReasonNoVACInGuest, func(t *testing.T, f *guestPolicySyncFixture) {
			v := testPolicySyncVAC(policySyncTestGuestVAC, "new")
			v.DriverName = "other.csi.test"
			_, err := f.guest.StorageV1().VolumeAttributesClasses().Update(t.Context(), v, metav1.UpdateOptions{})
			require.NoError(t, err)
		}},
		{"missing VAC", policy.ReasonNoVACInGuest, func(t *testing.T, f *guestPolicySyncFixture) {
			require.NoError(t, f.guest.StorageV1().VolumeAttributesClasses().Delete(t.Context(), policySyncTestGuestVAC,
				metav1.DeleteOptions{}))
		}},
		{"ambiguous even with same name", policy.ReasonAmbiguousVACInGuest, func(t *testing.T, f *guestPolicySyncFixture) {
			_, err := f.guest.StorageV1().VolumeAttributesClasses().Create(t.Context(), testPolicySyncVAC("new", "new"),
				metav1.CreateOptions{})
			require.NoError(t, err)
		}},
		{"conflicting parameter case", policy.ReasonNoVACInGuest, func(t *testing.T, f *guestPolicySyncFixture) {
			v := testPolicySyncVAC(policySyncTestGuestVAC, "new")
			v.Parameters["SVVOLUMEATTRIBUTESCLASS"] = "NEW"
			v.Parameters["svVolumeAttributesClass"] = "other"
			require.Empty(t, guestSupervisorVAC(v))
			_, err := f.guest.StorageV1().VolumeAttributesClasses().Update(t.Context(), v, metav1.UpdateOptions{})
			require.NoError(t, err)
		}},
		{"pending guest", policy.ReasonModifyInProgress, func(t *testing.T, f *guestPolicySyncFixture) {
			f.pvc.Status.CurrentVolumeAttributesClassName = nil
			f.updatePVC(t, f.pvc)
		}},
		{"competing request", policy.ReasonStaleRequest, func(t *testing.T, f *guestPolicySyncFixture) {
			f.backing.Spec.VolumeAttributesClassName = ptr.To("third")
			f.updateBacking(t)
		}},
		{"migration", policy.ReasonModifyInProgress, func(t *testing.T, f *guestPolicySyncFixture) {
			f.backing.Annotations = map[string]string{common.AnnMigrationCRName: "active"}
			f.updateBacking(t)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			tc.change(t, f)
			require.NoError(t, f.w.reconcile(t.Context(), f.key))
			g := f.live(t).Status.Guest
			require.NotNil(t, g)
			assert.Equal(t, policy.GuestSyncPhaseFailed, g.Phase)
			assert.Equal(t, tc.reason, string(g.Reason))
			assert.Empty(t, g.PVCResourceVersion)
			assert.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
		})
	}
}

func (f *guestPolicySyncFixture) updateBacking(t *testing.T) {
	t.Helper()
	_, err := f.supervisor.CoreV1().PersistentVolumeClaims(f.backing.Namespace).Update(
		t.Context(), f.backing, metav1.UpdateOptions{})
	require.NoError(t, err)
}

func TestGuestPolicySyncPreparedDoesNotFollowChanges(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*testing.T, *guestPolicySyncFixture, *policy.CnsVolumePolicySyncItem)
		stale  bool
	}{
		{"retired", func(t *testing.T, f *guestPolicySyncFixture, i *policy.CnsVolumePolicySyncItem) {
			i.Status.State = policy.VolumeSyncStateUnresolved
			require.NoError(t, f.cns.Update(t.Context(), i))
		}, false},
		{"deleted", func(t *testing.T, f *guestPolicySyncFixture, i *policy.CnsVolumePolicySyncItem) {
			require.NoError(t, f.cns.Delete(t.Context(), i))
		}, false},
		{"same name replacement", func(t *testing.T, f *guestPolicySyncFixture, i *policy.CnsVolumePolicySyncItem) {
			require.NoError(t, f.cns.Delete(t.Context(), i))
			i.ResourceVersion = ""
			i.UID = "replacement"
			require.NoError(t, f.cns.Create(t.Context(), i))
		}, false},
		{"metadata edit", func(t *testing.T, f *guestPolicySyncFixture, _ *policy.CnsVolumePolicySyncItem) {
			f.pvc.ResourceVersion = "13"
			f.updatePVC(t, f.pvc)
		}, true},
		{"backing replacement", func(t *testing.T, f *guestPolicySyncFixture, _ *policy.CnsVolumePolicySyncItem) {
			f.backing.UID = "replacement"
			f.updateBacking(t)
		}, true},
		{"PV replacement", func(t *testing.T, f *guestPolicySyncFixture, _ *policy.CnsVolumePolicySyncItem) {
			f.pv.UID = "replacement"
			_, err := f.guest.CoreV1().PersistentVolumes().Update(t.Context(), f.pv, metav1.UpdateOptions{})
			require.NoError(t, err)
		}, true},
		{"VAC replacement", func(t *testing.T, f *guestPolicySyncFixture, _ *policy.CnsVolumePolicySyncItem) {
			v := testPolicySyncVAC(policySyncTestGuestVAC, "new")
			v.UID = "replacement"
			_, err := f.guest.StorageV1().VolumeAttributesClasses().Update(t.Context(), v, metav1.UpdateOptions{})
			require.NoError(t, err)
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			f.w.items = guestItemClient{WithWatch: f.cns, after: func(i *policy.CnsVolumePolicySyncItem) error {
				if i.Status.Guest.Phase == policy.GuestSyncPhasePrepared {
					tc.change(t, f, i)
				}
				return nil
			}}
			require.NoError(t, f.w.reconcile(t.Context(), f.key))
			assert.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
			if tc.stale {
				g := f.live(t).Status.Guest
				assert.Equal(t, policy.ReasonStaleRequest, string(g.Reason))
				assert.Equal(t, "12", g.PVCResourceVersion)
			}
		})
	}
}

func TestGuestPolicySyncNoOpAndEmptyVAC(t *testing.T) {
	for _, already := range []bool{true, false} {
		f := newGuestPolicySyncFixture(t)
		f.pvc.Spec.VolumeAttributesClassName = nil
		f.pvc.Status.CurrentVolumeAttributesClassName = nil
		f.pvc.Spec.StorageClassName = ptr.To("source")
		if already {
			f.pvc.Spec.VolumeAttributesClassName = ptr.To(policySyncTestGuestVAC)
		}
		f.updatePVC(t, f.pvc)
		require.NoError(t, f.w.reconcile(t.Context(), f.key))
		require.Equal(t, policy.GuestSyncPhaseApplied, f.live(t).Status.Guest.Phase)
		if already {
			assert.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
			assert.Equal(t, f.pvc.Annotations, f.guestPVC(t).Annotations)
		} else {
			assert.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
			assert.Contains(t, f.guestPVC(t).Annotations, common.AnnVolumePolicySyncPreviousVAC)
			assert.Empty(t, f.live(t).Status.Guest.PreviousVAC)
		}
	}
}

func TestGuestPolicySyncDeniedAndConflictingWrites(t *testing.T) {
	t.Run("preparation refused", func(t *testing.T) {
		f := newGuestPolicySyncFixture(t)
		f.w.items = guestItemClient{WithWatch: f.cns, before: func(*policy.CnsVolumePolicySyncItem, []byte) error {
			return apierrors.NewForbidden(cnsoperator.Resource(cnsoperator.CnsVolumePolicySyncItemPlural),
				"", errors.New("denied"))
		}}
		require.True(t, apierrors.IsForbidden(f.w.reconcile(t.Context(), f.key)))
		require.Nil(t, f.live(t).Status.Guest)
		require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
	})
	t.Run("PVC conflict", func(t *testing.T) {
		f := newGuestPolicySyncFixture(t)
		f.guest.PrependReactor("patch", "persistentvolumeclaims", func(a clienttesting.Action) (bool, runtime.Object, error) {
			f.pvc.ResourceVersion = "13"
			require.NoError(t, f.guest.Tracker().Update(a.GetResource(), f.pvc, f.pvc.Namespace))
			return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), f.pvc.Name, errors.New("changed"))
		})
		require.True(t, apierrors.IsConflict(f.w.reconcile(t.Context(), f.key)))
		require.NoError(t, f.w.reconcile(t.Context(), f.key))
		assert.Equal(t, policy.ReasonStaleRequest, string(f.live(t).Status.Guest.Reason))
		assert.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
	})
	t.Run("unconfirmed result then revert", func(t *testing.T) {
		f := newGuestPolicySyncFixture(t)
		f.w.items = guestItemClient{WithWatch: f.cns, before: func(i *policy.CnsVolumePolicySyncItem, _ []byte) error {
			if i.Status.Guest != nil {
				return apierrors.NewTimeoutError("result not stored", 0)
			}
			return nil
		}}
		require.True(t, apierrors.IsTimeout(f.w.reconcile(t.Context(), f.key)))
		require.Equal(t, policy.GuestSyncPhasePrepared, f.live(t).Status.Guest.Phase)
		f.pvc.ResourceVersion = "14"
		f.updatePVC(t, f.pvc)
		f.w.items = f.cns
		require.NoError(t, f.w.reconcile(t.Context(), f.key))
		assert.Equal(t, policy.ReasonStaleRequest, string(f.live(t).Status.Guest.Reason))
		assert.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
	})
	t.Run("guest admission", func(t *testing.T) {
		f := newGuestPolicySyncFixture(t)
		f.guest.PrependReactor("patch", "persistentvolumeclaims", func(a clienttesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewForbidden(a.GetResource().GroupResource(), f.pvc.Name,
				errors.New(`admission webhook "guest" denied the request: `+strings.Repeat("x", 1200)))
		})
		require.NoError(t, f.w.reconcile(t.Context(), f.key))
		g := f.live(t).Status.Guest
		assert.Equal(t, policy.ReasonGuestWebhookDenied, string(g.Reason))
		assert.Len(t, g.Message, policy.MaxMessageLength)
	})
}

// Retire the item during the last VAC lookup, after both rounds of binding checks.
// Losing access to the item at the same point must also stop the PVC write.
func TestGuestPolicySyncFinalAuthority(t *testing.T) {
	for _, revoked := range []bool{false, true} {
		f := newGuestPolicySyncFixture(t)
		f.guest.PrependReactor("get", "volumeattributesclasses", func(action clienttesting.Action) (
			bool, runtime.Object, error) {
			if action.(clienttesting.GetAction).GetName() == policySyncTestGuestVAC {
				item := f.live(t)
				require.Equal(t, policy.GuestSyncPhasePrepared, item.Status.Guest.Phase)
				if revoked {
					f.w.items = deniedGuestItemReader{f.cns}
				} else {
					item.Status.State = policy.VolumeSyncStateUnresolved
					require.NoError(t, f.cns.Update(t.Context(), item))
				}
			}
			return false, nil, nil
		})
		err := f.w.reconcile(t.Context(), f.key)
		if revoked {
			require.True(t, apierrors.IsForbidden(err))
			item := f.live(t)
			item.Status.State = policy.VolumeSyncStateUnresolved
			require.NoError(t, f.cns.Update(t.Context(), item))
			f.w.items = f.cns
			require.NoError(t, f.w.reconcile(t.Context(), f.key))
		} else {
			require.NoError(t, err)
		}
		require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
		require.Equal(t, policy.GuestSyncPhasePrepared, f.live(t).Status.Guest.Phase)
	}
}

type deniedGuestItemReader struct{ client.WithWatch }

func (deniedGuestItemReader) Get(_ context.Context, key client.ObjectKey, _ client.Object,
	_ ...client.GetOption) error {
	return apierrors.NewForbidden(cnsoperator.Resource(cnsoperator.CnsVolumePolicySyncItemPlural),
		key.Name, errors.New("revoked"))
}

func TestGuestPolicySyncTransientDenial(t *testing.T) {
	for _, msg := range []string{
		"cannot verify that the VolumeAttributesClass API is served: timeout",
		"VolumeAttributesClass modification is not allowed: " +
			"the host-local storage policy compatibility check could not be completed",
	} {
		err := apierrors.NewForbidden(corev1.Resource("persistentvolumeclaims"), "claim",
			errors.New(`admission webhook "guest" denied the request: `+msg))
		require.False(t, guestWebhookDenied(err), msg)
	}
}

func TestGuestPolicySyncBindingGuards(t *testing.T) {
	type pv = corev1.PersistentVolume
	type claim = corev1.PersistentVolumeClaim
	for name, change := range map[string]func(*pv, *claim){
		"PV deleting": func(p *pv, _ *claim) { p.DeletionTimestamp = ptr.To(metav1.Now()) },
		"PV released": func(p *pv, _ *claim) { p.Status.Phase = corev1.VolumeReleased },
		"PV driver":   func(p *pv, _ *claim) { p.Spec.CSI.Driver = "other.csi.test" },
		"PV file": func(p *pv, _ *claim) {
			p.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}
		},
		"PV FVS":       func(p *pv, _ *claim) { p.Spec.StorageClassName = common.StorageClassVsanFileServicePolicy },
		"PVC UID":      func(_ *pv, c *claim) { c.UID = "other" },
		"PVC deleting": func(_ *pv, c *claim) { c.DeletionTimestamp = ptr.To(metav1.Now()) },
		"PVC version":  func(_ *pv, c *claim) { c.ResourceVersion = "" },
		"PVC pending":  func(_ *pv, c *claim) { c.Status.Phase = corev1.ClaimPending },
		"PVC binding":  func(_ *pv, c *claim) { c.Spec.VolumeName = "other" },
		"PVC FVS":      func(_ *pv, c *claim) { c.Spec.StorageClassName = ptr.To(common.StorageClassVsanFileServicePolicy) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			change(f.pv, f.pvc)
			f.guest.PrependReactor("list", "persistentvolumes", func(clienttesting.Action) (bool, runtime.Object, error) {
				return true, &corev1.PersistentVolumeList{Items: []pv{*f.pv}}, nil
			})
			f.guest.PrependReactor("get", "persistentvolumeclaims", func(clienttesting.Action) (bool, runtime.Object, error) {
				return true, f.pvc, nil
			})
			require.NoError(t, f.w.reconcile(t.Context(), f.key))
			g := f.live(t).Status.Guest
			require.Equal(t, policy.ReasonStaleRequest, string(g.Reason))
			require.Empty(t, g.PVCResourceVersion)
			require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
		})
	}
}

func TestGuestPolicySyncTerminatingVAC(t *testing.T) {
	for _, tc := range []struct {
		name, vac, reason string
		finalRead         bool
	}{
		{"move off protected source", policySyncTestOldVAC, "", false},
		{"target terminating at selection", policySyncTestGuestVAC, policy.ReasonNoVACInGuest, false},
		{"target terminating at final read", policySyncTestGuestVAC, policy.ReasonStaleRequest, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			vacs := f.guest.StorageV1().VolumeAttributesClasses()
			vac, err := vacs.Get(t.Context(), tc.vac, metav1.GetOptions{})
			require.NoError(t, err)
			vac.Finalizers = []string{"kubernetes.io/vac-protection"}
			vac.DeletionTimestamp = ptr.To(metav1.Now())
			if tc.finalRead {
				f.guest.PrependReactor("get", "volumeattributesclasses", func(a clienttesting.Action) (
					bool, runtime.Object, error) {
					if a.(clienttesting.GetAction).GetName() == tc.vac {
						return true, vac, nil
					}
					return false, nil, nil
				})
			} else {
				_, err = vacs.Update(t.Context(), vac, metav1.UpdateOptions{})
				require.NoError(t, err)
			}
			require.NoError(t, f.w.reconcile(t.Context(), f.key))
			g := f.live(t).Status.Guest
			if tc.reason == "" {
				require.Equal(t, policy.GuestSyncPhaseApplied, g.Phase)
				require.Equal(t, policySyncTestGuestVAC, ptr.Deref(f.guestPVC(t).Spec.VolumeAttributesClassName, ""))
			} else {
				require.Equal(t, tc.reason, string(g.Reason))
				require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
			}
		})
	}
}

func TestGuestPolicySyncMissingSource(t *testing.T) {
	for _, sc := range []*string{nil, ptr.To("")} {
		f := newGuestPolicySyncFixture(t)
		f.pvc.Spec.StorageClassName = sc
		f.pvc.Spec.VolumeAttributesClassName = nil
		f.pvc.Status.CurrentVolumeAttributesClassName = nil
		f.updatePVC(t, f.pvc)
		require.NoError(t, f.w.reconcile(t.Context(), f.key))
		g := f.live(t).Status.Guest
		require.Equal(t, policy.ReasonStaleRequest, string(g.Reason))
		require.Contains(t, g.Message, "StorageClass")
		require.Empty(t, g.PVCResourceVersion)
		require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
	}
}

func TestGuestPolicySyncPreparedRecovery(t *testing.T) {
	for _, tc := range []struct {
		name                               string
		committed, alias, optOut, replaced bool
		reason                             string
	}{
		{"new alias", false, true, false, false, policy.ReasonAmbiguousVACInGuest},
		{"alias after commit", true, true, false, false, ""},
		{"opt out after commit", true, false, true, false, ""},
		{"opt out before patch", false, false, true, false, policy.ReasonGuestOptedOut},
		{"replacement after commit", true, false, false, true, policy.ReasonStaleRequest},
		{"alias with replacement", false, true, false, true, policy.ReasonStaleRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			ctx := t.Context()
			// Lose the reply to Prepared, or fail the Applied report before it persists.
			f.w.items = guestItemClient{WithWatch: f.cns,
				before: func(i *policy.CnsVolumePolicySyncItem, _ []byte) error {
					if tc.committed && i.Status.Guest != nil {
						return apierrors.NewTimeoutError("report", 0)
					}
					return nil
				},
				after: func(*policy.CnsVolumePolicySyncItem) error {
					if !tc.committed {
						return apierrors.NewTimeoutError("prepare", 0)
					}
					return nil
				}}
			require.True(t, apierrors.IsTimeout(f.w.reconcile(ctx, f.key)))
			f.w.items = f.cns
			prepared := f.live(t)
			require.Equal(t, policy.GuestSyncPhasePrepared, prepared.Status.Guest.Phase)
			prepared.Status.Guest.LastTransitionTime = metav1.Time{}
			require.False(t, f.w.active(prepared))
			vacs := f.guest.StorageV1().VolumeAttributesClasses()
			if tc.alias {
				_, err := vacs.Create(ctx, testPolicySyncVAC("alias", "new"), metav1.CreateOptions{})
				require.NoError(t, err)
			}
			if tc.replaced {
				target := testPolicySyncVAC(policySyncTestGuestVAC, "new")
				target.UID = "replacement"
				_, err := vacs.Update(ctx, target, metav1.UpdateOptions{})
				require.NoError(t, err)
			}
			if tc.optOut {
				f.ns.Annotations = map[string]string{common.AnnPolicySyncOptOut: "disabled"}
				_, err := f.guest.CoreV1().Namespaces().Update(ctx, f.ns, metav1.UpdateOptions{})
				require.NoError(t, err)
			}
			f.guest.ClearActions()
			require.NoError(t, f.w.reconcile(ctx, f.key))
			g := f.live(t).Status.Guest
			require.Equal(t, tc.reason, string(g.Reason))
			if tc.reason == "" {
				require.Equal(t, policy.GuestSyncPhaseApplied, g.Phase)
			}
			require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
			if tc.committed {
				for _, a := range f.guest.Actions() {
					require.False(t, a.Matches("list", "volumeattributesclasses"))
				}
			}
		})
	}
}

func TestGuestPolicySyncPostPatchChecks(t *testing.T) {
	for _, tc := range []struct{ name, reason string }{
		{"target remapped", policy.ReasonStaleRequest}, {"immediate failure", policy.ReasonInfeasible},
		{"wrong claim", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			patch := f.w.patchPVC
			f.w.patchPVC = func(ctx context.Context, pvc *corev1.PersistentVolumeClaim, data []byte) (
				*corev1.PersistentVolumeClaim, error) {
				updated, err := patch(ctx, pvc, data)
				require.NoError(t, err)
				switch tc.name {
				case "target remapped":
					_, err = f.guest.StorageV1().VolumeAttributesClasses().Update(ctx,
						testPolicySyncVAC(policySyncTestGuestVAC, "other"), metav1.UpdateOptions{})
					require.NoError(t, err)
				case "immediate failure":
					updated.Status.ModifyVolumeStatus = &corev1.ModifyVolumeStatus{
						Status:                          corev1.PersistentVolumeClaimModifyVolumeInfeasible,
						TargetVolumeAttributesClassName: policySyncTestGuestVAC}
				case "wrong claim":
					updated.UID = "replacement"
				}
				return updated, nil
			}
			err := f.w.reconcile(t.Context(), f.key)
			if tc.reason == "" {
				require.Error(t, err)
				require.Equal(t, policy.GuestSyncPhasePrepared, f.live(t).Status.Guest.Phase)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.reason, string(f.live(t).Status.Guest.Reason))
			}
			require.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
		})
	}
}

func TestGuestPolicySyncAppliedIdentity(t *testing.T) {
	for _, name := range []string{"binding", "PV alias", "target UID", "target mapping", "target deleted",
		"guest target"} {
		t.Run(name, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			ctx := t.Context()
			require.NoError(t, f.w.reconcile(ctx, f.key))
			pvc := f.guestPVC(t)
			pvc.Status.ModifyVolumeStatus = &corev1.ModifyVolumeStatus{
				Status:                          corev1.PersistentVolumeClaimModifyVolumeInfeasible,
				TargetVolumeAttributesClassName: policySyncTestGuestVAC}
			switch name {
			case "binding":
				pvc.Spec.VolumeName = "another"
			case "PV alias":
				alias := f.pv.DeepCopy()
				alias.Name = "late"
				alias.UID = "alias"
				_, err := f.guest.CoreV1().PersistentVolumes().Create(ctx, alias, metav1.CreateOptions{})
				require.NoError(t, err)
			case "target mapping":
				vac := testPolicySyncVAC(policySyncTestGuestVAC, "different")
				_, err := f.guest.StorageV1().VolumeAttributesClasses().Update(ctx, vac, metav1.UpdateOptions{})
				require.NoError(t, err)
			case "target UID":
				vac := testPolicySyncVAC(policySyncTestGuestVAC, "new")
				vac.UID = "different"
				_, err := f.guest.StorageV1().VolumeAttributesClasses().Update(ctx, vac, metav1.UpdateOptions{})
				require.NoError(t, err)
			case "target deleted":
				require.NoError(t, f.guest.StorageV1().VolumeAttributesClasses().Delete(ctx, policySyncTestGuestVAC,
					metav1.DeleteOptions{}))
			case "guest target":
				pvc.Spec.VolumeAttributesClassName = ptr.To("another")
			}
			f.updatePVC(t, pvc)
			require.NoError(t, f.w.reconcile(ctx, f.key))
			require.Equal(t, policy.GuestSyncPhaseApplied, f.live(t).Status.Guest.Phase)
			require.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
		})
	}
}

func TestGuestPolicySyncGuestQuota(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	events := record.NewFakeRecorder(3)
	f.w.recorder = events
	denial := "user cannot patch persistentvolumeclaims"
	f.guest.PrependReactor("patch", "persistentvolumeclaims", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if denial == "" {
			return false, nil, nil
		}
		return true, nil, apierrors.NewForbidden(a.GetResource().GroupResource(), f.pvc.Name, errors.New(denial))
	})
	require.True(t, apierrors.IsForbidden(f.w.reconcile(t.Context(), f.key)))
	require.Empty(t, events.Events)
	prepared := f.live(t).Status.Guest
	require.Equal(t, policy.GuestSyncPhasePrepared, prepared.Phase)

	denial = "exceeded quota: class-limit, requested: persistentvolumeclaims=1, used: 0, limited: 0"
	require.True(t, apierrors.IsForbidden(f.w.reconcile(t.Context(), f.key)))
	require.Equal(t, prepared, f.live(t).Status.Guest)
	require.Len(t, events.Events, 1)
	event := <-events.Events
	require.Contains(t, event, "Warning PolicySyncGuestQuotaExceeded")
	require.Contains(t, event, "class-limit")
	require.Contains(t, event, policySyncTestGuestVAC)

	denial = ""
	require.NoError(t, f.w.reconcile(t.Context(), f.key))
	require.Equal(t, policy.GuestSyncPhaseApplied, f.live(t).Status.Guest.Phase)
	require.Len(t, events.Events, 1)
	require.Contains(t, <-events.Events, "Normal PolicySyncApplied")
}

func TestGuestPolicySyncPolicyDenials(t *testing.T) {
	const prefix = "ValidatingAdmissionPolicy 'guard' with binding 'tenant' denied request: "
	for _, tc := range []struct {
		code   int32
		reason metav1.StatusReason
		cause  string
		denied bool
	}{
		{422, metav1.StatusReasonInvalid, prefix + "failed expression: oldObject.spec == object.spec", true},
		{403, metav1.StatusReasonForbidden, "ValidatingAdmissionPolicy 'guard' denied request: restricted", true},
		{413, metav1.StatusReasonRequestEntityTooLarge, prefix + "policy limit", true},
		{422, metav1.StatusReasonInvalid, prefix + "failed to configure binding: waiting for parameters", false},
		{422, metav1.StatusReasonInvalid, prefix + "expression 'x' resulted in error: unavailable", false},
		{422, metav1.StatusReasonInvalid, prefix + "expression 'a &&\nb' resulted in error: no such key", false},
		{422, metav1.StatusReasonInvalid, prefix + "failed expression: a &&\nb", true},
		{403, metav1.StatusReasonForbidden, "user cannot patch persistentvolumeclaims", false},
		{422, metav1.StatusReasonInvalid, "invalid patch", false},
		{500, metav1.StatusReasonInternalError, prefix + "error", false},
	} {
		status := metav1.Status{Code: tc.code, Reason: tc.reason, Message: "PVC update denied",
			Details: &metav1.StatusDetails{Causes: []metav1.StatusCause{{Message: tc.cause}}}}
		require.Equal(t, tc.denied, guestWebhookDenied(&apierrors.StatusError{ErrStatus: status}), tc.cause)
		status.Details = nil
		status.Message = "persistentvolumeclaims is forbidden: " + tc.cause
		require.Equal(t, tc.denied, guestWebhookDenied(&apierrors.StatusError{ErrStatus: status}), tc.cause)
	}
}

func TestGuestPolicySyncWebhookTooLarge(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	message := "request entity too large"
	f.guest.PrependReactor("patch", "persistentvolumeclaims", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewRequestEntityTooLargeError(message)
	})
	require.True(t, apierrors.IsRequestEntityTooLargeError(f.w.reconcile(t.Context(), f.key)))
	require.Equal(t, policy.GuestSyncPhasePrepared, f.live(t).Status.Guest.Phase)

	message = `admission webhook "guest" denied the request: policy limit`
	require.NoError(t, f.w.reconcile(t.Context(), f.key))
	g := f.live(t).Status.Guest
	require.Equal(t, policy.GuestSyncPhaseFailed, g.Phase)
	require.Equal(t, policy.ReasonGuestWebhookDenied, string(g.Reason))
}

func TestGuestPolicySyncAlreadyTargeted(t *testing.T) {
	for _, name := range []string{"settled", "opted out", "old failure"} {
		t.Run(name, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			pvc := f.pvc
			pvc.Spec.VolumeAttributesClassName = ptr.To(policySyncTestGuestVAC)
			pvc.Status.CurrentVolumeAttributesClassName = ptr.To(policySyncTestGuestVAC)
			switch name {
			case "opted out":
				pvc.Annotations[common.AnnPolicySyncOptOut] = "disabled"
			case "old failure":
				pvc.Status.CurrentVolumeAttributesClassName = ptr.To(policySyncTestOldVAC)
				pvc.Status.ModifyVolumeStatus = &corev1.ModifyVolumeStatus{
					Status:                          corev1.PersistentVolumeClaimModifyVolumeInfeasible,
					TargetVolumeAttributesClassName: policySyncTestGuestVAC}
				pvc.Status.Conditions = []corev1.PersistentVolumeClaimCondition{{
					Type: corev1.PersistentVolumeClaimVolumeModifyVolumeError, Status: corev1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(f.live(t).Status.GuestRequestedTime.Add(-time.Second)),
					Message: `admission webhook "validate-quota-on-update.k8s.io" ` +
						"denied the request: insufficient storage quota"}}
			}
			f.updatePVC(t, pvc)
			require.NoError(t, f.w.reconcile(t.Context(), f.key))
			g := f.live(t).Status.Guest
			switch name {
			case "settled":
				require.Equal(t, policy.GuestSyncPhaseApplied, g.Phase)
			case "opted out":
				require.Equal(t, policy.ReasonGuestOptedOut, string(g.Reason))
			case "old failure":
				require.Equal(t, policy.ReasonInfeasible, string(g.Reason))
				require.Contains(t, g.Message, "ModifyVolumeError predates")
				require.NotContains(t, g.Message, "insufficient storage quota")
			}
			require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
		})
	}
}

func TestGuestPolicySyncItemVersionChangesDuringPreflight(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	f.guest.PrependReactor("get", "volumeattributesclasses", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if a.(clienttesting.GetAction).GetName() == policySyncTestGuestVAC {
			item := f.live(t)
			item.Status.Message = "another update"
			require.NoError(t, f.cns.Update(t.Context(), item))
		}
		return false, nil, nil
	})
	require.ErrorContains(t, f.w.reconcile(t.Context(), f.key), "item changed during guest preflight")
	require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
	require.Equal(t, policy.GuestSyncPhasePrepared, f.live(t).Status.Guest.Phase)
}
