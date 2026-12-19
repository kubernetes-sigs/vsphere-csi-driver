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
	apivalidation "k8s.io/apimachinery/pkg/api/validation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/informers"
	clientset "k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	cnsoperator "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	policysync "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/runtimeconfig"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

const (
	policySyncTestVolume   = "supervisor-pvc"
	policySyncTestGuestVAC = "guest-new"
	policySyncTestOldVAC   = "guest-old"
)

type guestPolicySyncFixture struct {
	w                 *guestPolicySyncWatcher
	guest, supervisor *kubefake.Clientset
	cns               client.Client
	sweep             *policysync.CnsVolumePolicySync
	item              *policysync.CnsVolumePolicySyncItem
	pvc               *corev1.PersistentVolumeClaim
	pv                *corev1.PersistentVolume
	backing           *corev1.PersistentVolumeClaim
	ns                *corev1.Namespace
}

func newGuestPolicySyncFixture(t *testing.T) *guestPolicySyncFixture {
	t.Helper()
	now := metav1.Now()
	sweep := &policysync.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "sweep", UID: "sweep-uid"},
		Status: policysync.CnsVolumePolicySyncStatus{
			Phase:      policysync.SyncPhaseModifying,
			Conditions: []metav1.Condition{{Type: policysync.ConditionScanComplete, Status: metav1.ConditionTrue}},
		},
	}
	hint, err := policysync.MarshalPolicySyncHint(policysync.PolicySyncHint{
		Sweep: sweep.Name, SweepUID: string(sweep.UID), TargetVAC: "new", PreviousVAC: "old", Time: now,
	})
	require.NoError(t, err)
	backing := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "supervisor-ns", Name: policySyncTestVolume, UID: "supervisor-uid", ResourceVersion: "42",
			Labels:      map[string]string{"vks/TKGService": "vks-uid", common.LabelPolicySyncPending: "true"},
			Annotations: map[string]string{common.AnnPolicySyncTarget: hint, "keep": "yes"},
		},
		Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "supervisor-pv", VolumeAttributesClassName: ptr.To("old")},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase: corev1.ClaimBound, CurrentVolumeAttributesClassName: ptr.To("old"),
		},
	}
	item := &policysync.CnsVolumePolicySyncItem{
		ObjectMeta: metav1.ObjectMeta{
			Name: policysync.ItemName(string(sweep.UID), string(backing.UID)), Namespace: backing.Namespace, UID: "item",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "cns.vmware.com/v1alpha1", Kind: "CnsVolumePolicySync", Name: sweep.Name, UID: sweep.UID,
				Controller: ptr.To(true),
			}},
		},
		Spec: policysync.CnsVolumePolicySyncItemSpec{
			SyncName: sweep.Name, SyncUID: string(sweep.UID), PVCName: backing.Name, PVCUID: string(backing.UID),
			GuestCluster: "vks", GuestClusterID: "vks-uid", GuestPVCUID: "guest-uid",
			ToStoragePolicyID: "policy-b", TargetVAC: "new", PreviousVAC: "old",
		},
		Status: policysync.CnsVolumePolicySyncItemStatus{
			State: policysync.VolumeSyncStateAwaitingGuest, HintWrittenTime: &now,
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
	sv := kubefake.NewClientset(backing, testSupervisorPolicySyncVAC())
	scheme := runtime.NewScheme()
	require.NoError(t, cnsoperator.AddToScheme(scheme))
	cns := ctrlfake.NewClientBuilder().WithScheme(scheme).WithObjects(sweep, item).Build()
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{guestPolicySyncPVIndex: indexGuestPolicySyncPV})
	require.NoError(t, indexer.Add(pv.DeepCopy()))
	w := &guestPolicySyncWatcher{
		guest: guest, supervisor: sv, sweeps: cns, namespace: backing.Namespace,
		clusterName: "vks", clusterUID: "vks-uid", distribution: "TKGService", pvIndexer: indexer,
	}
	return &guestPolicySyncFixture{
		w: w, guest: guest, supervisor: sv, cns: cns, sweep: sweep, item: item, pv: pv, pvc: pvc,
		backing: backing, ns: ns,
	}
}

func testSupervisorPolicySyncVAC() *storagev1.VolumeAttributesClass {
	return &storagev1.VolumeAttributesClass{
		ObjectMeta: metav1.ObjectMeta{Name: "new", UID: "sv-original"},
		DriverName: common.VSphereCSIDriverName,
		Parameters: map[string]string{common.AttributeStoragePolicyID: "policy-b"},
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

func (f *guestPolicySyncFixture) result(t *testing.T) *policysync.PolicySyncResult {
	t.Helper()
	pvc := f.backingPVC(t)
	assert.Equal(t, "old", ptr.Deref(pvc.Spec.VolumeAttributesClassName, ""))
	assert.Equal(t, "yes", pvc.Annotations["keep"])
	raw := pvc.Annotations[common.AnnPolicySyncResult]
	if raw == "" {
		return nil
	}
	result, err := policysync.ParsePolicySyncResult(raw)
	require.NoError(t, err)
	return result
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

func TestGuestPolicySyncAppliesOnceAndReportsInfeasible(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	updated := f.guestPVC(t)
	assert.Equal(t, policySyncTestGuestVAC, ptr.Deref(updated.Spec.VolumeAttributesClassName, ""))
	assert.Equal(t, policySyncTestOldVAC, updated.Annotations[common.AnnVolumePolicySyncPreviousVAC])
	assert.Equal(t, "yes", updated.Annotations["keep"])
	result := f.result(t)
	require.NotNil(t, result)
	assert.Equal(t, policysync.PolicySyncResultApplied, result.State)
	assert.Equal(t, string(f.sweep.UID), result.SweepUID)
	assert.Equal(t, updated.Name, result.GuestPVCName)
	assert.Equal(t, updated.Namespace, result.GuestPVCNamespace)

	claims := f.guest.CoreV1().PersistentVolumeClaims(updated.Namespace)
	updated.Status.ModifyVolumeStatus = &corev1.ModifyVolumeStatus{
		TargetVolumeAttributesClassName: policySyncTestOldVAC, Status: corev1.PersistentVolumeClaimModifyVolumeInfeasible,
	}
	updated, err := claims.UpdateStatus(t.Context(), updated, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	assert.Equal(t, 2, countPolicySyncPVCPatches(f.supervisor.Actions()), "ignore Infeasible for a different VAC")

	f.item.Status.State = policysync.VolumeSyncStateInProgress
	require.NoError(t, f.cns.Update(t.Context(), f.item))
	updated.Status.ModifyVolumeStatus.TargetVolumeAttributesClassName = policySyncTestGuestVAC
	updated.Status.Conditions = []corev1.PersistentVolumeClaimCondition{{
		Type: corev1.PersistentVolumeClaimVolumeModifyVolumeError, Message: "storage quota webhook denied VAC change",
	}}
	updated, err = claims.UpdateStatus(t.Context(), updated, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	result = f.result(t)
	require.NotNil(t, result)
	assert.Equal(t, policysync.PolicySyncResultFailed, result.State)
	assert.Equal(t, policysync.ReasonInfeasible, result.Reason)
	assert.Contains(t, result.Message, "quota")
	updated.Status.ModifyVolumeStatus = nil
	_, err = claims.UpdateStatus(t.Context(), updated, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	assert.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
	assert.Equal(t, 3, countPolicySyncPVCPatches(f.supervisor.Actions()))
}

func TestGuestPolicySyncRequiresActiveRequest(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mutate    func(*testing.T, *guestPolicySyncFixture)
		wantError string
	}{
		{name: "stale hint without item", mutate: func(t *testing.T, f *guestPolicySyncFixture) {
			require.NoError(t, f.cns.Delete(t.Context(), f.item))
		}},
		{name: "sweep recreated", mutate: func(t *testing.T, f *guestPolicySyncFixture) {
			f.sweep.UID = "replacement-sweep"
			require.NoError(t, f.cns.Update(t.Context(), f.sweep))
		}},
		{name: "dry run", mutate: func(t *testing.T, f *guestPolicySyncFixture) {
			f.sweep.Spec.DryRun = true
			require.NoError(t, f.cns.Update(t.Context(), f.sweep))
		}},
		{name: "terminal sweep", mutate: func(t *testing.T, f *guestPolicySyncFixture) {
			f.sweep.Status.Phase = policysync.SyncPhaseCompleted
			require.NoError(t, f.cns.Update(t.Context(), f.sweep))
		}},
		{name: "wrong guest", mutate: func(t *testing.T, f *guestPolicySyncFixture) {
			f.w.clusterUID = "other-vks"
		}},
		{name: "wrong item owner", mutate: func(t *testing.T, f *guestPolicySyncFixture) {
			f.item.OwnerReferences[0].UID = "different-sweep"
			require.NoError(t, f.cns.Update(t.Context(), f.item))
		}},
		{name: "planned item", mutate: func(t *testing.T, f *guestPolicySyncFixture) {
			f.item.Status.State = policysync.VolumeSyncStatePlanned
			require.NoError(t, f.cns.Update(t.Context(), f.item))
		}},
		{name: "hint not yet confirmed", mutate: func(t *testing.T, f *guestPolicySyncFixture) {
			f.item.Status.HintWrittenTime = nil
			require.NoError(t, f.cns.Update(t.Context(), f.item))
		}, wantError: "publication has not been confirmed"},
		{name: "cannot read sweep item", mutate: func(t *testing.T, f *guestPolicySyncFixture) {
			f.w.sweeps = forbiddenPolicySyncReader{}
		}, wantError: "forbidden"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			tc.mutate(t, f)
			err := f.w.reconcile(t.Context(), f.backing.Name)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
			} else {
				require.NoError(t, err)
			}
			assert.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
			assert.Nil(t, f.result(t))
		})
	}
}

type forbiddenPolicySyncReader struct {
	client.Reader
}

func (forbiddenPolicySyncReader) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return apierrors.NewForbidden(corev1.Resource("cnsvolumepolicysyncitems"), "item", fmt.Errorf("denied by RBAC"))
}

func TestGuestPolicySyncRejectsUnsafeUpdates(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		mutate       func(*testing.T, *guestPolicySyncFixture)
	}{
		{name: "invalid correlated hint", reason: policysync.ReasonInvalidSupervisorHint,
			mutate: func(t *testing.T, f *guestPolicySyncFixture) {
				f.backing.Annotations[common.AnnPolicySyncTarget] =
					`{"version":1,"sweepUID":"sweep-uid","targetVAC":"new","time":"2026-12-17"}`
				_, err := f.supervisor.CoreV1().PersistentVolumeClaims(f.backing.Namespace).
					Update(t.Context(), f.backing, metav1.UpdateOptions{})
				require.NoError(t, err)
			}},
		{name: "multiple PVs with a stale index", reason: policysync.ReasonStaleSupervisorHint,
			mutate: func(t *testing.T, f *guestPolicySyncFixture) {
				alias := f.pv.DeepCopy()
				alias.Name, alias.UID = "alias", "alias-uid"
				_, err := f.guest.CoreV1().PersistentVolumes().Create(t.Context(), alias, metav1.CreateOptions{})
				require.NoError(t, err)
			}},
		{name: "recreated guest claim", reason: policysync.ReasonStaleSupervisorHint,
			mutate: func(t *testing.T, f *guestPolicySyncFixture) {
				f.pvc.UID = "replacement"
				_, err := f.guest.CoreV1().PersistentVolumeClaims(f.pvc.Namespace).
					Update(t.Context(), f.pvc, metav1.UpdateOptions{})
				require.NoError(t, err)
			}},
		{name: "namespace opt out", reason: policysync.ReasonGuestOptedOut,
			mutate: func(t *testing.T, f *guestPolicySyncFixture) {
				f.ns.Annotations = map[string]string{common.AnnPolicySyncOptOut: common.PolicySyncOptOutDisabled}
				_, err := f.guest.CoreV1().Namespaces().Update(t.Context(), f.ns, metav1.UpdateOptions{})
				require.NoError(t, err)
			}},
		{name: "claim opt out", reason: policysync.ReasonGuestOptedOut,
			mutate: func(t *testing.T, f *guestPolicySyncFixture) {
				f.pvc.Annotations[common.AnnPolicySyncOptOut] = common.PolicySyncOptOutDisabled
				_, err := f.guest.CoreV1().PersistentVolumeClaims(f.pvc.Namespace).
					Update(t.Context(), f.pvc, metav1.UpdateOptions{})
				require.NoError(t, err)
			}},
		{name: "pending attachment", reason: policysync.ReasonAttached,
			mutate: func(t *testing.T, f *guestPolicySyncFixture) {
				va := &storagev1.VolumeAttachment{
					ObjectMeta: metav1.ObjectMeta{Name: "attachment"},
					Spec: storagev1.VolumeAttachmentSpec{
						Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: &f.pv.Name},
					},
				}
				_, err := f.guest.StorageV1().VolumeAttachments().Create(t.Context(), va, metav1.CreateOptions{})
				require.NoError(t, err)
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			tc.mutate(t, f)
			require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
			assert.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
			result := f.result(t)
			require.NotNil(t, result)
			assert.Equal(t, policysync.PolicySyncResultFailed, result.State)
			assert.Equal(t, tc.reason, result.Reason)
		})
	}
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
	require.True(t, apierrors.IsTimeout(f.w.reconcile(t.Context(), f.backing.Name)))
	assert.Nil(t, f.result(t))
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	result := f.result(t)
	require.NotNil(t, result)
	assert.Equal(t, policysync.PolicySyncResultApplied, result.State)

	pvc := f.guestPVC(t)
	pvc.Spec.VolumeAttributesClassName = ptr.To(policySyncTestOldVAC)
	_, err := f.guest.CoreV1().PersistentVolumeClaims(pvc.Namespace).Update(t.Context(), pvc, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	assert.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
	assert.Equal(t, policySyncTestOldVAC, f.guestPVC(t).Annotations[common.AnnVolumePolicySyncPreviousVAC])
	result = f.result(t)
	require.NotNil(t, result)
	assert.Equal(t, policysync.ReasonStaleSupervisorHint, result.Reason)
}

func TestGuestPolicySyncSelectsVACByMapping(t *testing.T) {
	a, b, same, wrong := testPolicySyncVAC("a", "target"), testPolicySyncVAC("b", "target"),
		testPolicySyncVAC("target", "target"), testPolicySyncVAC("target", "other")
	for _, tc := range []struct {
		classes      []storagev1.VolumeAttributesClass
		name, reason string
	}{
		{classes: []storagev1.VolumeAttributesClass{*wrong}, reason: policysync.ReasonNoVACInGuest},
		{classes: []storagev1.VolumeAttributesClass{*wrong, *a}, name: "a"},
		{classes: []storagev1.VolumeAttributesClass{*wrong, *a, *b}, reason: policysync.ReasonAmbiguousVACInGuest},
		{classes: []storagev1.VolumeAttributesClass{*a, *same, *b}, name: "target"},
	} {
		got, reason := selectGuestPolicySyncVAC(tc.classes, "target")
		assert.Equal(t, tc.reason, reason)
		if tc.name != "" {
			require.NotNil(t, got)
			assert.Equal(t, tc.name, got.Name)
		}
	}
}

func TestGuestPolicySyncRechecksSweepBeforePatch(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	f.guest.PrependReactor("list", "volumeattachments", func(clienttesting.Action) (bool, runtime.Object, error) {
		f.sweep.Status.Phase = policysync.SyncPhaseCompleted
		require.NoError(t, f.cns.Update(t.Context(), f.sweep))
		return false, nil, nil
	})
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	assert.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
	assert.Nil(t, f.result(t))
}

func TestGuestPolicySyncReportsGuestAdmissionDenial(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	f.guest.PrependReactor("patch", "persistentvolumeclaims",
		func(clienttesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewForbidden(corev1.Resource("persistentvolumeclaims"),
				f.pvc.Name, fmt.Errorf(`admission webhook "guest-csi.example.test" denied the request: host-local policy`))
		})
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	assert.Equal(t, policySyncTestOldVAC, ptr.Deref(f.guestPVC(t).Spec.VolumeAttributesClassName, ""))
	result := f.result(t)
	require.NotNil(t, result)
	assert.Equal(t, policysync.ReasonGuestWebhookDenied, result.Reason)
}

func TestGuestPolicySyncResultDoesNotFollowReplacedHint(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	f.supervisor.PrependReactor("patch", "persistentvolumeclaims",
		func(action clienttesting.Action) (bool, runtime.Object, error) {
			patch := struct {
				Metadata metav1.ObjectMeta `json:"metadata"`
				Spec     json.RawMessage   `json:"spec"`
			}{}
			require.NoError(t, json.Unmarshal(action.(clienttesting.PatchAction).GetPatch(), &patch))
			assert.Equal(t, f.backing.ResourceVersion, patch.Metadata.ResourceVersion)
			assert.Equal(t, f.backing.UID, patch.Metadata.UID)
			assert.Empty(t, patch.Spec)
			if patch.Metadata.Annotations[common.AnnPolicySyncResult] == "" {
				return false, nil, nil
			}
			replacement := f.backing.DeepCopy()
			replacement.ResourceVersion = "43"
			replacement.Annotations[common.AnnPolicySyncTarget] = `{"version":1,"sweepUID":"replacement","targetVAC":"new"}`
			require.NoError(t, f.supervisor.Tracker().Update(
				corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), replacement, replacement.Namespace))
			return true, nil, apierrors.NewConflict(corev1.Resource("persistentvolumeclaims"), replacement.Name,
				fmt.Errorf("Supervisor PVC changed"))
		})
	require.True(t, apierrors.IsConflict(f.w.reconcile(t.Context(), f.backing.Name)))
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	assert.Nil(t, f.result(t))
	assert.Equal(t, 2, countPolicySyncPVCPatches(f.supervisor.Actions()))
	assert.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
}

func TestGuestPolicySyncInformerStartupAndRestart(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	factory := informers.NewSharedInformerFactory(f.guest, 0)
	shared := k8s.NewInformerFromFactory(t.Context(), f.guest, factory)
	shared.GetPVInformer()
	shared.GetPVCInformer()

	start := func(w *guestPolicySyncWatcher) func() {
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		done := make(chan error, 1)
		go func() { done <- w.run(ctx, shared) }()
		return func() {
			cancel()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("watcher did not stop on cancellation")
			}
		}
	}

	stop := start(f.w)
	// Check the filtered list happens, while guest caches hold the workers back.
	require.Eventually(t, func() bool {
		for _, action := range f.supervisor.Actions() {
			if action.Matches("list", "persistentvolumeclaims") {
				return action.GetNamespace() == f.backing.Namespace &&
					action.(clienttesting.ListAction).GetListRestrictions().Labels.String() ==
						common.LabelPolicySyncPending+"=true"
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond)
	assert.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
	factory.Start(t.Context().Done())
	require.Eventually(t, func() bool {
		return countPolicySyncPVCPatches(f.supervisor.Actions()) >= 2
	}, 5*time.Second, 10*time.Millisecond)
	stop()

	getsBeforeRestart := countPolicySyncSupervisorGets(f.supervisor.Actions())
	watcher := &guestPolicySyncWatcher{
		guest: f.guest, supervisor: f.supervisor, sweeps: f.cns, namespace: f.backing.Namespace,
		clusterName: "vks", clusterUID: "vks-uid", distribution: "TKGService",
	}
	stop = start(watcher)
	// Wait until the restart's initial list has led to a live reconciliation.
	require.Eventually(t, func() bool {
		return countPolicySyncPVCPatches(f.guest.Actions()) == 1 &&
			countPolicySyncSupervisorGets(f.supervisor.Actions()) > getsBeforeRestart
	}, 5*time.Second, 10*time.Millisecond)
	pvc := f.guestPVC(t)
	pvc.Status.ModifyVolumeStatus = &corev1.ModifyVolumeStatus{
		TargetVolumeAttributesClassName: policySyncTestGuestVAC, Status: corev1.PersistentVolumeClaimModifyVolumeInfeasible,
	}
	_, err := f.guest.CoreV1().PersistentVolumeClaims(pvc.Namespace).UpdateStatus(t.Context(), pvc, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return countPolicySyncPVCPatches(f.supervisor.Actions()) == 3
	}, 5*time.Second, 10*time.Millisecond)
	stop()
	assert.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
	assert.Equal(t, policysync.ReasonInfeasible, f.result(t).Reason)
}

func countPolicySyncSupervisorGets(actions []clienttesting.Action) int {
	count := 0
	for _, action := range actions {
		if action.Matches("get", "persistentvolumeclaims") {
			count++
		}
	}
	return count
}

func updatePolicySyncGuestClaim(t *testing.T, f *guestPolicySyncFixture, pvc *corev1.PersistentVolumeClaim) {
	_, err := f.guest.CoreV1().PersistentVolumeClaims(pvc.Namespace).Update(t.Context(), pvc, metav1.UpdateOptions{})
	require.NoError(t, err)
}
func updatePolicySyncBackingClaim(t *testing.T, f *guestPolicySyncFixture) {
	_, err := f.supervisor.CoreV1().PersistentVolumeClaims(f.backing.Namespace).
		Update(t.Context(), f.backing, metav1.UpdateOptions{})
	require.NoError(t, err)
}

func TestGuestPolicySyncClassReplacedDuringPVScan(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	vacs := f.guest.StorageV1().VolumeAttributesClasses()
	require.NoError(t, vacs.Delete(t.Context(), policySyncTestGuestVAC, metav1.DeleteOptions{}))
	target := testPolicySyncVAC(policySyncTestGuestVAC, "new")
	target.UID = "original-class"
	_, err := vacs.Create(t.Context(), target, metav1.CreateOptions{})
	require.NoError(t, err)
	f.guest.PrependReactor("list", "persistentvolumes", func(a clienttesting.Action) (bool, runtime.Object, error) {
		resource := storagev1.SchemeGroupVersion.WithResource("volumeattributesclasses")
		require.NoError(t, f.guest.Tracker().Delete(resource, "", target.Name))
		replacement := testPolicySyncVAC(target.Name, "unrelated")
		replacement.UID = "different-class"
		require.NoError(t, f.guest.Tracker().Create(resource, replacement, ""))
		return false, nil, nil
	})
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
	require.Equal(t, policysync.ReasonStaleSupervisorHint, f.result(t).Reason)
}

func TestGuestPolicySyncFastPathWithAlias(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	f.pvc.Spec.VolumeAttributesClassName = ptr.To(policySyncTestGuestVAC)
	updatePolicySyncGuestClaim(t, f, f.pvc)
	alias := f.pv.DeepCopy()
	alias.Name = "alias"
	alias.UID = "alias-uid"
	alias.Spec.ClaimRef = nil
	alias.Status.Phase = corev1.VolumeAvailable
	_, err := f.guest.CoreV1().PersistentVolumes().Create(t.Context(), alias, metav1.CreateOptions{})
	require.NoError(t, err)
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	require.Equal(t, policysync.ReasonStaleSupervisorHint, f.result(t).Reason)
}

func TestGuestPolicySyncAlreadyConvergedGuestWithDriftedSupervisor(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	f.pvc.Spec.VolumeAttributesClassName = ptr.To(policySyncTestGuestVAC)
	f.pvc.Status.CurrentVolumeAttributesClassName = ptr.To(policySyncTestGuestVAC)
	f.pv.Spec.VolumeAttributesClassName = ptr.To(policySyncTestGuestVAC)
	_, err := f.guest.CoreV1().PersistentVolumes().Update(t.Context(), f.pv, metav1.UpdateOptions{})
	require.NoError(t, err)
	updatePolicySyncGuestClaim(t, f, f.pvc)
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	require.Equal(t, policysync.ReasonStaleSupervisorHint, f.result(t).Reason)
}

func TestGuestPolicySyncMalformedExistingResult(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	f.backing.Annotations[common.AnnPolicySyncResult] =
		`{"version":1,"sweepUID":"sweep-uid","state":"Failed","reason":"unknown-reason"}`
	updatePolicySyncBackingClaim(t, f)
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
	require.Zero(t, countPolicySyncPVCPatches(f.supervisor.Actions()))
}

func TestGuestPolicySyncRBAC(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	f.guest.PrependReactor("patch", "persistentvolumeclaims", func(a clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(corev1.Resource("persistentvolumeclaims"), f.pvc.Name,
			errors.New("service account cannot patch resource persistentvolumeclaims"))
	})
	err := f.w.reconcile(t.Context(), f.backing.Name)
	require.True(t, apierrors.IsForbidden(err))
	require.Nil(t, f.result(t))
}

func TestGuestPolicySyncOptionalGuestIdentity(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	f.pvc.Spec.VolumeAttributesClassName = ptr.To(policySyncTestGuestVAC)
	updatePolicySyncGuestClaim(t, f, f.pvc)
	f.backing.Annotations[common.AnnPolicySyncResult] =
		`{"version":1,"sweepUID":"sweep-uid","state":"Applied","time":"2026-12-17T16:00:00Z"}`
	updatePolicySyncBackingClaim(t, f)
	require.Equal(t, "Applied", string(f.result(t).State))
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	require.Equal(t, "Applied", string(f.result(t).State))
}
func TestGuestPolicySyncLiveSupervisorOtherModification(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	f.backing.Status.ModifyVolumeStatus = &corev1.ModifyVolumeStatus{
		TargetVolumeAttributesClassName: "third", Status: corev1.PersistentVolumeClaimModifyVolumeInProgress,
	}
	updatePolicySyncBackingClaim(t, f)
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
}

func TestGuestPolicySyncStaleFailureAtReport(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	f.guest.PrependReactor("get", "namespaces", func(a clienttesting.Action) (bool, runtime.Object, error) {
		// The supervisor spec moved on while guest preflight was evaluating a denial.
		f.backing.Spec.VolumeAttributesClassName = ptr.To("third")
		updatePolicySyncBackingClaim(t, f)
		ns := f.ns.DeepCopy()
		ns.Annotations = map[string]string{common.AnnPolicySyncOptOut: common.PolicySyncOptOutDisabled}
		return true, ns, nil
	})
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	live, err := f.supervisor.CoreV1().PersistentVolumeClaims(f.backing.Namespace).
		Get(t.Context(), f.backing.Name, metav1.GetOptions{})
	require.NoError(t, err)
	result, err := policysync.ParsePolicySyncResult(live.Annotations[common.AnnPolicySyncResult])
	require.NoError(t, err)
	require.Equal(t, policysync.ReasonStaleSupervisorHint, result.Reason)
}

func TestGuestPolicySyncControls(t *testing.T) {
	t.Run("previous VAC absent", func(t *testing.T) {
		f := newGuestPolicySyncFixture(t)
		f.pvc.Spec.VolumeAttributesClassName = nil
		f.pvc.Status.CurrentVolumeAttributesClassName = nil
		f.pvc.Spec.StorageClassName = ptr.To("storage-old")
		updatePolicySyncGuestClaim(t, f, f.pvc)
		f.backing.Spec.VolumeAttributesClassName = nil
		f.backing.Status.CurrentVolumeAttributesClassName = nil
		f.item.Spec.PreviousVAC = ""
		require.NoError(t, f.cns.Update(t.Context(), f.item))
		hint, err := policysync.MarshalPolicySyncHint(policysync.PolicySyncHint{
			Sweep: f.sweep.Name, SweepUID: string(f.sweep.UID), TargetVAC: "new", Time: metav1.Now(),
		})
		require.NoError(t, err)
		f.backing.Annotations[common.AnnPolicySyncTarget] = hint
		updatePolicySyncBackingClaim(t, f)
		require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
		updated := f.guestPVC(t)
		require.Equal(t, policySyncTestGuestVAC, ptr.Deref(updated.Spec.VolumeAttributesClassName, ""))
		require.Contains(t, updated.Annotations, common.AnnVolumePolicySyncPreviousVAC)
		require.Empty(t, updated.Annotations[common.AnnVolumePolicySyncPreviousVAC])
	})
	t.Run("conflict followed by guest opt out", func(t *testing.T) {
		f := newGuestPolicySyncFixture(t)
		f.guest.PrependReactor("patch", "persistentvolumeclaims", func(a clienttesting.Action) (bool, runtime.Object, error) {
			live := f.pvc.DeepCopy()
			live.Annotations[common.AnnPolicySyncOptOut] = common.PolicySyncOptOutDisabled
			live.ResourceVersion = "51"
			require.NoError(t, f.guest.Tracker().Update(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"),
				live, live.Namespace))
			return true, nil, apierrors.NewConflict(corev1.Resource("persistentvolumeclaims"), live.Name, errors.New("conflict"))
		})
		require.True(t, apierrors.IsConflict(f.w.reconcile(t.Context(), f.backing.Name)))
		require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
		require.Equal(t, policysync.ReasonGuestOptedOut, f.result(t).Reason)
		require.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
	})
	t.Run("InProgress is observation only", func(t *testing.T) {
		f := newGuestPolicySyncFixture(t)
		f.item.Status.State = policysync.VolumeSyncStateInProgress
		require.NoError(t, f.cns.Update(t.Context(), f.item))
		require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
		require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
	})
	t.Run("avoid interfering with a different requested guest VAC", func(t *testing.T) {
		f := newGuestPolicySyncFixture(t)
		f.pvc.Spec.VolumeAttributesClassName = ptr.To("third")
		updatePolicySyncGuestClaim(t, f, f.pvc)
		require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
		require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
		require.Equal(t, policysync.ReasonModifyInProgress, f.result(t).Reason)
	})
	t.Run("unconfirmed becomes confirmed", func(t *testing.T) {
		f := newGuestPolicySyncFixture(t)
		now := f.item.Status.HintWrittenTime
		f.item.Status.HintWrittenTime = nil
		require.NoError(t, f.cns.Update(t.Context(), f.item))
		require.ErrorIs(t, f.w.reconcile(t.Context(), f.backing.Name), errGuestPolicySyncUnconfirmed)
		require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
		f.item.Status.HintWrittenTime = now
		require.NoError(t, f.cns.Update(t.Context(), f.item))
		require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
		require.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
	})
}

func TestGuestPolicySyncRequiresBothFeatureGates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, gates := range [][2]bool{{false, false}, {true, false}, {false, true}} {
			stop := startGuestPolicySync(t.Context(), nil, gates[0], gates[1], func(context.Context) {
				t.Error("watcher started with a required feature disabled")
			})
			synctest.Wait()
			stop()
		}
	})
}

func TestGuestPolicySyncStartupReloadAndSharedShutdown(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	sharedCtx, stopShared := context.WithCancel(t.Context())
	defer stopShared()
	factory := informers.NewSharedInformerFactory(f.guest, 0)
	shared := k8s.NewInformerFromFactory(sharedCtx, f.guest, factory)
	shared.GetPVInformer()
	shared.GetPVCInformer()
	factory.Start(sharedCtx.Done())
	defer func() {
		stopShared()
		factory.Shutdown()
	}()

	cfg := &cnsconfig.Config{}
	cfg.GC.TanzuKubernetesClusterName = f.w.clusterName
	cfg.GC.TanzuKubernetesClusterUID = f.w.clusterUID
	syncer := &metadataSyncInformer{
		guestClient: f.guest, supervisorClient: f.supervisor, cnsOperatorClient: f.cns,
		configInfo: cnsconfig.NewConfigurationInfo(cfg), k8sInformerManager: shared,
	}
	probes := 0
	discover := func(context.Context, clientset.Interface) (bool, error) {
		probes++
		switch probes {
		case 1:
			return false, errors.New("discovery is temporarily unavailable")
		case 2:
			return false, nil
		default:
			return true, nil
		}
	}
	done := make(chan struct{})
	stop := startGuestPolicySync(t.Context(), sharedCtx.Done(), true, true, func(ctx context.Context) {
		defer close(done)
		runGuestPolicySync(ctx, syncer, discover, func(context.Context) (string, error) {
			return f.backing.Namespace, nil
		}, time.Millisecond)
	})
	defer stop()
	require.Eventually(t, func() bool {
		return countPolicySyncPVCPatches(f.supervisor.Actions()) == 2
	}, 5*time.Second, 10*time.Millisecond)

	// A new client observes the existing intent. Simulate a missing result
	// and require the new watcher to acknowledge without repeating the edit.
	backing := f.backingPVC(t)
	delete(backing.Annotations, common.AnnPolicySyncResult)
	replacement := kubefake.NewClientset(backing, testSupervisorPolicySyncVAC())
	func() {
		defer runtimeconfig.LockReload()()
		syncer.replaceGuestSupervisorClients(cfg, replacement, f.cns)
	}()
	require.Eventually(t, func() bool {
		current, err := replacement.CoreV1().PersistentVolumeClaims(backing.Namespace).Get(
			t.Context(), backing.Name, metav1.GetOptions{})
		if err != nil {
			return false
		}
		result, err := policysync.ParsePolicySyncResult(current.Annotations[common.AnnPolicySyncResult])
		return err == nil && result.State == policysync.PolicySyncResultApplied
	}, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, 1, countPolicySyncPVCPatches(replacement.Actions()))
	require.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
	stopShared()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("watcher continued after shared informer shutdown")
	}
	require.GreaterOrEqual(t, probes, 4)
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

func TestGuestPolicySyncChecksVACAfterPatch(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	f.guest.PrependReactor("patch", "persistentvolumeclaims",
		func(clienttesting.Action) (bool, runtime.Object, error) {
			resource := storagev1.SchemeGroupVersion.WithResource("volumeattributesclasses")
			require.NoError(t, f.guest.Tracker().Delete(resource, "", policySyncTestGuestVAC))
			replacement := testPolicySyncVAC(policySyncTestGuestVAC, "unrelated")
			replacement.UID = "replacement"
			require.NoError(t, f.guest.Tracker().Create(resource, replacement, ""))
			return false, nil, nil
		})
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	require.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
	require.Equal(t, policysync.ReasonStaleSupervisorHint, f.result(t).Reason)
}

func TestGuestPolicySyncRechecksNewSupervisorMigration(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	f.guest.PrependReactor("list", "volumeattachments", func(clienttesting.Action) (bool, runtime.Object, error) {
		f.backing = f.backingPVC(t)
		f.backing.Annotations[common.AnnMigrationCRName] = "unrelated-migration"
		updatePolicySyncBackingClaim(t, f)
		return false, nil, nil
	})
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
	require.Equal(t, policysync.ReasonModifyInProgress, f.result(t).Reason)
}

func TestGuestPolicySyncRetriesTransientAdmissionDenial(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	denied := false
	f.guest.PrependReactor("patch", "persistentvolumeclaims", func(clienttesting.Action) (bool, runtime.Object, error) {
		if denied {
			return false, nil, nil
		}
		denied = true
		return true, nil, apierrors.NewBadRequest(`admission webhook "guest-csi.example.test" denied the request: ` +
			"failed to determine whether the VolumeAttributesClass API is served: timeout")
	})
	require.Error(t, f.w.reconcile(t.Context(), f.backing.Name))
	require.Nil(t, f.result(t))
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	require.Equal(t, policysync.PolicySyncResultApplied, f.result(t).State)
}
func TestGuestPolicySyncLooksForAliasesAndAttachmentsOnLaterPages(t *testing.T) {
	t.Run("PV alias on second page", func(t *testing.T) {
		f := newGuestPolicySyncFixture(t)
		pages := 0
		f.guest.PrependReactor("list", "persistentvolumes", func(clienttesting.Action) (bool, runtime.Object, error) {
			pages++
			if pages == 1 {
				return true, &corev1.PersistentVolumeList{
					ListMeta: metav1.ListMeta{Continue: "next"},
					Items:    []corev1.PersistentVolume{*f.pv},
				}, nil
			}
			alias := f.pv.DeepCopy()
			alias.Name = "late-alias"
			return true, &corev1.PersistentVolumeList{Items: []corev1.PersistentVolume{*alias}}, nil
		})
		require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
		require.Equal(t, 2, pages)
		require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
		require.Equal(t, policysync.ReasonStaleSupervisorHint, f.result(t).Reason)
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
		require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
		require.Equal(t, 2, pages)
		require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
		require.Equal(t, policysync.ReasonAttached, f.result(t).Reason)
	})
}

func TestGuestPolicySyncRejectsRebindBeforeIntent(t *testing.T) {
	for _, name := range []string{"guest-pvc", "other-workload"} {
		t.Run(name, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			f.item.Status.GuestPVCNamespace, f.item.Status.GuestPVCName = f.pvc.Namespace, f.pvc.Name
			require.NoError(t, f.cns.Update(t.Context(), f.item))
			claims := f.guest.CoreV1().PersistentVolumeClaims(f.pvc.Namespace)
			require.NoError(t, claims.Delete(t.Context(), f.pvc.Name, metav1.DeleteOptions{}))
			next := f.pvc.DeepCopy()
			next.Name, next.UID, next.ResourceVersion = name, "replacement", "21"
			_, err := claims.Create(t.Context(), next, metav1.CreateOptions{})
			require.NoError(t, err)
			f.pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
			f.pv.Spec.ClaimRef.Name, f.pv.Spec.ClaimRef.UID = name, next.UID
			_, err = f.guest.CoreV1().PersistentVolumes().Update(t.Context(), f.pv, metav1.UpdateOptions{})
			require.NoError(t, err)
			require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
			require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
			require.NotContains(t, f.backingPVC(t).Annotations, common.AnnPolicySyncGuestIntent)
			require.Equal(t, policysync.ReasonStaleSupervisorHint, f.result(t).Reason)
		})
	}
}

func TestGuestPolicySyncSupervisorVACReplacement(t *testing.T) {
	for _, atTarget := range []bool{false, true} {
		t.Run(fmt.Sprintf("atTarget=%t", atTarget), func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			if atTarget {
				f.pvc.Spec.VolumeAttributesClassName = ptr.To(policySyncTestGuestVAC)
				updatePolicySyncGuestClaim(t, f, f.pvc)
			}
			classes := f.supervisor.StorageV1().VolumeAttributesClasses()
			vac := testSupervisorPolicySyncVAC()
			require.NoError(t, classes.Delete(t.Context(), vac.Name, metav1.DeleteOptions{}))
			vac.UID = "sv-replacement"
			vac.Parameters[common.AttributeStoragePolicyID] = "policy-c"
			_, err := classes.Create(t.Context(), vac, metav1.CreateOptions{})
			require.NoError(t, err)
			require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
			require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
			require.Equal(t, policysync.ReasonStaleSupervisorHint, f.result(t).Reason)
		})
	}
}

func TestGuestPolicySyncNativeValidationFailure(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	f.pvc.Annotations["bulk"] = strings.Repeat("x", apivalidation.TotalAnnotationSizeLimitB-32)
	require.NoError(t, apivalidation.ValidateAnnotationsSize(f.pvc.Annotations))
	updatePolicySyncGuestClaim(t, f, f.pvc)
	f.guest.PrependReactor("patch", "persistentvolumeclaims", func(a clienttesting.Action) (bool, runtime.Object, error) {
		updated := f.pvc.DeepCopy()
		require.NoError(t, json.Unmarshal(a.(clienttesting.PatchAction).GetPatch(), updated))
		errs := apivalidation.ValidateAnnotations(updated.Annotations, field.NewPath("metadata", "annotations"))
		require.NotEmpty(t, errs)
		return true, nil, apierrors.NewInvalid(corev1.SchemeGroupVersion.WithKind("PersistentVolumeClaim").GroupKind(),
			updated.Name, errs)
	})
	for range 2 {
		require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	}
	require.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
	require.Equal(t, policysync.ReasonPatchFailed, f.result(t).Reason)
}

func TestGuestPolicySyncReloadPublishesIdentity(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	s := &metadataSyncInformer{configInfo: cnsconfig.NewConfigurationInfo(&cnsconfig.Config{})}
	before, reload := newGuestPolicySyncWatcher(s, f.backing.Namespace)
	require.Empty(t, before.clusterName)
	cfg := &cnsconfig.Config{}
	cfg.GC.TanzuKubernetesClusterName, cfg.GC.TanzuKubernetesClusterUID = f.w.clusterName, f.w.clusterUID
	func() {
		defer runtimeconfig.LockReload()()
		s.replaceGuestSupervisorClients(cfg, f.supervisor, f.cns)
	}()
	select {
	case <-reload:
	default:
		t.Fatal("existing watcher did not receive reload")
	}
	after, _ := newGuestPolicySyncWatcher(s, f.backing.Namespace)
	require.Equal(t, f.w.clusterName, after.clusterName)
	require.Equal(t, f.w.clusterUID, after.clusterUID)
	request, err := after.readRequest(t.Context(), f.backing.Name)
	require.NoError(t, err)
	require.NotNil(t, request)
}

func TestGuestPolicySyncSupervisorPolicyChangesAfterApplied(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	require.Equal(t, policysync.PolicySyncResultApplied, f.result(t).State)
	vacs := f.supervisor.StorageV1().VolumeAttributesClasses()
	vac := testSupervisorPolicySyncVAC()
	require.NoError(t, vacs.Delete(t.Context(), vac.Name, metav1.DeleteOptions{}))
	vac.UID = "replacement"
	vac.Parameters[common.AttributeStoragePolicyID] = "different"
	_, err := vacs.Create(t.Context(), vac, metav1.CreateOptions{})
	require.NoError(t, err)
	require.NoError(t, f.w.reconcile(t.Context(), f.backing.Name))
	require.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
	require.Equal(t, policysync.ReasonStaleSupervisorHint, f.result(t).Reason)
}
