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
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	cnstypes "github.com/vmware/govmomi/cns/types"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	policysyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

func testNativeReplay(t *testing.T, api client.WithWatch, k8sClient clientset.Interface) {
	t.Run("late failure cannot release a replayed item", func(t *testing.T) {
		ctx := t.Context()
		r, req, items := newNativeReplayFixture(t, api, k8sClient, "late-failure", 2)
		first, second := items[0], items[1]
		pvcs := k8sClient.CoreV1().PersistentVolumeClaims(first.Namespace)

		var delayed *policysyncv1alpha1.CnsVolumePolicySyncItem
		r.client = interceptor.NewClient(api, interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				item, ok := obj.(*policysyncv1alpha1.CnsVolumePolicySyncItem)
				if ok && item.Name == first.Name && item.Status.State == policysyncv1alpha1.VolumeSyncStateFailed {
					require.Nil(t, delayed)
					delayed = item.DeepCopy()
					return apierrors.NewTimeoutError("item failure update still in flight", 0)
				}
				return c.Update(ctx, obj, opts...)
			},
		})
		patch := r.patchPVC
		r.patchPVC = func(_ context.Context, pvc *corev1.PersistentVolumeClaim, _ []byte) error {
			return apierrors.NewForbidden(corev1.Resource("persistentvolumeclaims"), pvc.Name, fmt.Errorf("PVC patch denied"))
		}
		_, err := r.Reconcile(ctx, req)
		require.True(t, apierrors.IsTimeout(err), "expected ambiguous failure update, got %v", err)
		require.NotNil(t, delayed)

		r.patchPVC = patch
		_, err = r.Reconcile(ctx, req)
		require.NoError(t, err)
		require.True(t, apierrors.IsConflict(api.Update(ctx, delayed)), "the replay must invalidate the delayed failure")

		_, err = r.Reconcile(ctx, req)
		require.NoError(t, err)
		for i, want := range []string{"vac-b", "vac-a"} {
			pvc, err := pvcs.Get(ctx, items[i].Spec.PVCName, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, want, derefString(pvc.Spec.VolumeAttributesClassName))
			require.Equal(t, "vac-a", derefString(pvc.Status.CurrentVolumeAttributesClassName))
		}
		require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(first), first))
		require.Equal(t, policysyncv1alpha1.VolumeSyncStateInProgress, first.Status.State)
		require.Equal(t, delayed.Annotations[patchResourceVersionAnnotation],
			first.Annotations[patchResourceVersionAnnotation])
		require.Equal(t, delayed.Status.ModifyRequestedTime, first.Status.ModifyRequestedTime)
		require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(second), second))
		require.Equal(t, policysyncv1alpha1.VolumeSyncStatePlanned, second.Status.State)
	})

	t.Run("a fresh conflict cannot overwrite a revert after recovery", func(t *testing.T) {
		ctx := t.Context()
		r, req, items := newNativeReplayFixture(t, api, k8sClient, "worker-handoff", 1)
		item := items[0]
		pvcs := k8sClient.CoreV1().PersistentVolumeClaims(item.Namespace)

		// The successor has its own reconcile state and uses the same live API.
		successor := &Reconciler{
			client: api, apiReader: r.apiReader, volumeManager: r.volumeManager, k8sClient: k8sClient,
			vmOperatorClient: r.vmOperatorClient, spcTracker: r.spcTracker, patchPVC: r.patchPVC, nowFunc: r.nowFunc,
		}
		patch := r.patchPVC
		attempts := 0
		r.patchPVC = func(ctx context.Context, pvc *corev1.PersistentVolumeClaim, body []byte) error {
			attempts++
			if attempts == 1 {
				_, err := successor.Reconcile(ctx, req)
				require.NoError(t, err)
				changed, err := pvcs.Get(ctx, pvc.Name, metav1.GetOptions{})
				require.NoError(t, err)
				require.Equal(t, "vac-b", derefString(changed.Spec.VolumeAttributesClassName))
				changed.Spec.VolumeAttributesClassName = strPtr("vac-a")
				_, err = pvcs.Update(ctx, changed, metav1.UpdateOptions{})
				require.NoError(t, err)
			}
			err := patch(ctx, pvc, body)
			if attempts == 1 {
				require.True(t, apierrors.IsConflict(err), "expected a real PVC conflict, got %v", err)
			}
			return err
		}

		// Simulate the original worker continuing after the successor has recovered the
		// intent. The original worker must stop when its item update conflicts.
		_, err := r.Reconcile(ctx, req)
		require.True(t, apierrors.IsConflict(err), "expected a stale item version, got %v", err)
		live, err := pvcs.Get(ctx, item.Spec.PVCName, metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, "vac-a", derefString(live.Spec.VolumeAttributesClassName))
		require.Equal(t, 1, attempts)
		_, err = successor.Reconcile(ctx, req)
		require.NoError(t, err)
		require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(item), item))
		require.Equal(t, policysyncv1alpha1.VolumeSyncStateUnresolved, item.Status.State)
		require.Equal(t, policysyncv1alpha1.ReasonOvertaken, item.Status.Reason)
	})
}

func testNativeConflictRecovery(t *testing.T, api client.WithWatch, cs clientset.Interface) {
	for _, scenario := range []string{"resume", "conflict-limit", "lost-retry-reply", "target-already-requested"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			r, req, items := newNativeReplayFixture(t, api, cs, "conflict-"+scenario, 1)
			item := items[0]
			pvcs := cs.CoreV1().PersistentVolumeClaims(item.Namespace)
			manager := r.volumeManager.(*fakeCNSVolumeManager)
			patch := r.patchPVC
			attempts := 0
			r.patchPVC = func(ctx context.Context, pvc *corev1.PersistentVolumeClaim, body []byte) error {
				attempts++
				if scenario != "conflict-limit" && attempts > 1 {
					err := patch(ctx, pvc, body)
					if scenario == "lost-retry-reply" {
						require.NoError(t, err)
						return apierrors.NewTimeoutError("accepted retry lost its reply", 0)
					}
					return err
				}
				live, err := pvcs.Get(ctx, pvc.Name, metav1.GetOptions{})
				require.NoError(t, err)
				if scenario == "target-already-requested" {
					live.Spec.VolumeAttributesClassName = strPtr("vac-b")
				} else {
					live.Annotations = map[string]string{"example.com/other-writer": fmt.Sprint(attempts)}
				}
				_, err = pvcs.Update(ctx, live, metav1.UpdateOptions{})
				require.NoError(t, err)
				err = patch(ctx, pvc, body)
				require.True(t, apierrors.IsConflict(err), "expected a real PVC conflict, got %v", err)
				if attempts == 1 && scenario != "target-already-requested" {
					manager.queryAsyncErr = fmt.Errorf("CNS temporarily unavailable")
				}
				return err
			}

			_, err := r.Reconcile(ctx, req)
			if scenario == "target-already-requested" {
				require.NoError(t, err)
				require.Equal(t, 1, attempts)
				require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(item), item))
				require.Equal(t, policysyncv1alpha1.VolumeSyncStateInProgress, item.Status.State)
				return
			}
			require.ErrorContains(t, err, "CNS temporarily unavailable")
			require.Equal(t, 1, attempts)
			require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(item), item))
			firstRequest := item.Status.ModifyRequestedTime.DeepCopy()
			manager.queryAsyncErr = nil
			r = replacementReplayWorker(r, api)
			_, err = r.Reconcile(ctx, req)
			require.NoError(t, err)
			require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(item), item))
			require.Equal(t, firstRequest, item.Status.ModifyRequestedTime)
			live, err := pvcs.Get(ctx, item.Spec.PVCName, metav1.GetOptions{})
			require.NoError(t, err)

			if scenario == "conflict-limit" {
				require.Equal(t, 3, attempts)
				require.Equal(t, "vac-a", derefString(live.Spec.VolumeAttributesClassName))
				require.Equal(t, policysyncv1alpha1.VolumeSyncStateFailed, item.Status.State)
				require.Equal(t, policysyncv1alpha1.ReasonPatchFailed, item.Status.Reason)
				return
			}
			require.Equal(t, 2, attempts)
			require.Equal(t, "vac-b", derefString(live.Spec.VolumeAttributesClassName))
			require.Equal(t, policysyncv1alpha1.VolumeSyncStateInProgress, item.Status.State)
			if scenario == "lost-retry-reply" {
				live.Spec.VolumeAttributesClassName = strPtr("vac-a")
				_, err = pvcs.Update(ctx, live, metav1.UpdateOptions{})
				require.NoError(t, err)
				_, err = replacementReplayWorker(r, api).Reconcile(ctx, req)
				require.NoError(t, err)
				require.Equal(t, 2, attempts, "the retry's unknown outcome must protect the revert")
				require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(item), item))
				require.Equal(t, policysyncv1alpha1.ReasonOvertaken, item.Status.Reason)
			}
		})
	}
}

func replacementReplayWorker(r *Reconciler, api client.Client) *Reconciler {
	return &Reconciler{
		client: api, apiReader: r.apiReader, volumeManager: r.volumeManager, k8sClient: r.k8sClient,
		vmOperatorClient: r.vmOperatorClient, spcTracker: r.spcTracker, patchPVC: r.patchPVC, nowFunc: r.nowFunc,
	}
}

func testNativeStartTimeout(t *testing.T, api client.WithWatch, cs clientset.Interface) {
	t.Helper()
	for _, winner := range []string{"intent", "failure", "neither"} {
		t.Run(winner, func(t *testing.T) {
			ctx := t.Context()
			r, req, items := newNativeReplayFixture(t, api, cs, "start-"+winner, 2)
			first, second := items[0], items[1]
			var delayed *policysyncv1alpha1.CnsVolumePolicySyncItem
			r.client = interceptor.NewClient(api, interceptor.Funcs{
				Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					item, ok := obj.(*policysyncv1alpha1.CnsVolumePolicySyncItem)
					if !ok || item.Name != first.Name {
						return c.Update(ctx, obj, opts...)
					}
					if item.Status.State == policysyncv1alpha1.VolumeSyncStateInProgress {
						delayed = item.DeepCopy()
						return apierrors.NewTimeoutError("intent still in flight", 0)
					}
					switch winner {
					case "intent":
						require.NoError(t, c.Update(ctx, delayed))
					case "neither":
						return apierrors.NewInternalError(fmt.Errorf("item is unwritable"))
					}
					return c.Update(ctx, obj, opts...)
				},
			})
			_, err := r.Reconcile(ctx, req)
			require.ErrorIs(t, err, errPatchIntentUpdate)
			require.NotNil(t, delayed)
			stale := &policysyncv1alpha1.CnsVolumePolicySync{}
			require.NoError(t, api.Get(ctx, req.NamespacedName, stale))
			require.Equal(t, first.Name, stale.Status.StartingItem)
			require.True(t, meta.IsStatusConditionTrue(stale.Status.Conditions, policysyncv1alpha1.ConditionStartBlocked))

			r = replacementReplayWorker(r, r.client)
			now := r.now().Add(startRetryWindow)
			r.nowFunc = func() time.Time { return now }
			_, err = r.Reconcile(ctx, req)
			require.NoError(t, err)
			sweep := &policysyncv1alpha1.CnsVolumePolicySync{}
			require.NoError(t, api.Get(ctx, req.NamespacedName, sweep))
			require.Nil(t, meta.FindStatusCondition(sweep.Status.Conditions, policysyncv1alpha1.ConditionStartBlocked))
			require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(first), first))
			require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(second), second))
			switch winner {
			case "intent":
				require.Equal(t, policysyncv1alpha1.VolumeSyncStateInProgress, first.Status.State)
				require.Equal(t, policysyncv1alpha1.VolumeSyncStatePlanned, second.Status.State)
			case "failure":
				require.True(t, apierrors.IsConflict(api.Update(ctx, delayed)))
				require.Equal(t, policysyncv1alpha1.ReasonPatchFailed, first.Status.Reason)
				require.Equal(t, policysyncv1alpha1.VolumeSyncStateInProgress, second.Status.State)
			case "neither":
				require.Equal(t, policysyncv1alpha1.SyncPhaseFailed, sweep.Status.Phase)
				require.Equal(t, policysyncv1alpha1.VolumeSyncStateSkipped, second.Status.State)
				// Even if the old intent finally lands, a stale worker cannot use it.
				require.NoError(t, api.Update(ctx, delayed))
				require.ErrorIs(t, r.checkPatchAuthorized(ctx, stale, delayed,
					delayed.Annotations[patchResourceVersionAnnotation]), errSweepStopped)
			}
			for i, item := range items {
				pvc, err := cs.CoreV1().PersistentVolumeClaims(item.Namespace).Get(ctx, item.Spec.PVCName, metav1.GetOptions{})
				require.NoError(t, err)
				want := "vac-a"
				if (winner == "intent" && i == 0) || (winner == "failure" && i == 1) {
					want = "vac-b"
				}
				require.Equal(t, want, derefString(pvc.Spec.VolumeAttributesClassName))
			}
		})
	}

	t.Run("stop survives restart while an earlier PVC patch is unsettled", func(t *testing.T) {
		ctx := t.Context()
		r, req, items := newNativeSweepFixture(t, api, cs, "start-drain", 3, 2)
		active, blocked, untouched := items[0], items[1], items[2]
		r.client = interceptor.NewClient(api, interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if obj.GetName() == blocked.Name {
					return apierrors.NewInternalError(fmt.Errorf("item is unwritable"))
				}
				return c.Update(ctx, obj, opts...)
			},
		})
		var patches []string
		r.patchPVC = func(_ context.Context, pvc *corev1.PersistentVolumeClaim, _ []byte) error {
			patches = append(patches, pvc.Name)
			return apierrors.NewTimeoutError("unknown PVC patch outcome", 0)
		}
		_, err := r.Reconcile(ctx, req)
		require.ErrorIs(t, err, errPatchIntentUpdate)
		require.Equal(t, []string{active.Spec.PVCName}, patches)
		require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(active), active))
		stale := &policysyncv1alpha1.CnsVolumePolicySync{}
		require.NoError(t, api.Get(ctx, req.NamespacedName, stale))
		now := r.now().Add(startRetryWindow)
		r.nowFunc = func() time.Time { return now }
		deadline := nativeModifyDeadline(stale, active)
		result, err := r.Reconcile(ctx, req)
		require.NoError(t, err)
		require.Equal(t, deadline.Sub(now), result.RequeueAfter)
		sweep := &policysyncv1alpha1.CnsVolumePolicySync{}
		require.NoError(t, api.Get(ctx, req.NamespacedName, sweep))
		require.Equal(t, policysyncv1alpha1.SyncPhaseModifying, sweep.Status.Phase)
		require.ErrorIs(t, r.checkPatchAuthorized(ctx, stale, active,
			active.Annotations[patchResourceVersionAnnotation]), errSweepStopped)

		// Recover item writes and replace the worker. Neither change can
		// authorize a replay or a new start once the stop is durable.
		r = replacementReplayWorker(r, api)
		now = deadline.Add(-time.Second)
		result, err = r.Reconcile(ctx, req)
		require.NoError(t, err)
		require.Equal(t, time.Second, result.RequeueAfter)
		now = deadline
		_, err = r.Reconcile(ctx, req)
		require.NoError(t, err)
		require.Equal(t, []string{active.Spec.PVCName}, patches)
		require.NoError(t, api.Get(ctx, req.NamespacedName, sweep))
		require.Equal(t, policysyncv1alpha1.SyncPhaseFailed, sweep.Status.Phase)
		require.EqualValues(t, 1, sweep.Status.Summary.Unresolved)
		require.EqualValues(t, 2, sweep.Status.Summary.Skipped)
		require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(active), active))
		require.Equal(t, policysyncv1alpha1.ReasonStillWaiting, active.Status.Reason)
		require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(untouched), untouched))
		require.Equal(t, policysyncv1alpha1.ReasonSweepAborted, untouched.Status.Reason)
	})
}

func testForegroundItemDeletion(t *testing.T, api client.WithWatch, k8sClient clientset.Interface) {
	t.Helper()
	ctx := t.Context()
	r, req, items := newNativeReplayFixture(t, api, k8sClient, "deleting-item", 2)
	first, second := items[0], items[1]
	require.NoError(t, api.Delete(ctx, first, client.PropagationPolicy(metav1.DeletePropagationForeground)))
	require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(first), first))
	require.False(t, first.DeletionTimestamp.IsZero())

	for range 2 {
		result, err := r.Reconcile(ctx, req)
		require.NoError(t, err)
		require.Empty(t, result)
	}

	var sweep policysyncv1alpha1.CnsVolumePolicySync
	require.NoError(t, api.Get(ctx, req.NamespacedName, &sweep))
	require.Equal(t, policysyncv1alpha1.SyncPhaseFailed, sweep.Status.Phase)
	ready := meta.FindStatusCondition(sweep.Status.Conditions, policysyncv1alpha1.ConditionReady)
	require.NotNil(t, ready)
	require.Equal(t, policysyncv1alpha1.ReasonItemsMissing, ready.Reason)
	require.Empty(t, sweep.Status.StartingItem)
	require.EqualValues(t, 1, sweep.Status.Summary.Unresolved)
	require.EqualValues(t, 1, sweep.Status.Summary.Skipped)
	require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(first), first))
	require.Equal(t, policysyncv1alpha1.VolumeSyncStatePlanned, first.Status.State)
	require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(second), second))
	require.Equal(t, policysyncv1alpha1.VolumeSyncStateSkipped, second.Status.State)
	require.Equal(t, policysyncv1alpha1.ReasonSweepAborted, second.Status.Reason)
	for _, item := range items {
		pvcs := k8sClient.CoreV1().PersistentVolumeClaims(item.Namespace)
		pvc, err := pvcs.Get(ctx, item.Spec.PVCName, metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, "vac-a", derefString(pvc.Spec.VolumeAttributesClassName))
	}
}

// Use real PVCs, PVs and policy sync resources for version checks. The harness
// supplies the CNS inventory and the auxiliary API objects used by the recheck.
func newNativeReplayFixture(t *testing.T, api client.WithWatch, k8sClient clientset.Interface, name string,
	count int,
) (*Reconciler, reconcile.Request, []*policysyncv1alpha1.CnsVolumePolicySyncItem) {
	t.Helper()
	return newNativeSweepFixture(t, api, k8sClient, name, count, 1)
}

func newNativeSweepFixture(t *testing.T, api client.WithWatch, k8sClient clientset.Interface, name string,
	count int, slots int32,
) (*Reconciler, reconcile.Request, []*policysyncv1alpha1.CnsVolumePolicySyncItem) {
	t.Helper()
	ctx := t.Context()
	sweep := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: name, Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer}},
		Spec:       policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true, MaxConcurrentModifications: slots},
	}
	require.NoError(t, api.Create(ctx, sweep))
	sweep.Status.Phase = policysyncv1alpha1.SyncPhaseModifying
	sweep.Status.Summary.Scanned = int32(count)
	sweep.Status.Conditions = []metav1.Condition{{
		Type: policysyncv1alpha1.ConditionScanComplete, Status: metav1.ConditionTrue,
		Reason: policysyncv1alpha1.ReasonScanned, LastTransitionTime: metav1.Now(),
	}}
	require.NoError(t, api.Status().Update(ctx, sweep))

	scheme := testScheme(t)
	var volumes []cnstypes.CnsVolume
	var items []*policysyncv1alpha1.CnsVolumePolicySyncItem
	for i := range count {
		claimName := fmt.Sprintf("%s-%d", name, i)
		pvc, pv := makeBoundPair("ns-a", claimName, "", "pv-"+claimName, "vol-"+claimName, "vac-a")
		pvc.ResourceVersion = ""
		pvc.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
		pvc.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}
		pvcs := k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace)
		pvc, err := pvcs.Create(ctx, pvc, metav1.CreateOptions{})
		require.NoError(t, err)
		pvc.Status.Phase = corev1.ClaimBound
		pvc.Status.CurrentVolumeAttributesClassName = strPtr("vac-a")
		pvc, err = pvcs.UpdateStatus(ctx, pvc, metav1.UpdateOptions{})
		require.NoError(t, err)
		pvs := k8sClient.CoreV1().PersistentVolumes()
		pv.Spec.ClaimRef.UID = pvc.UID
		pv.Spec.Capacity, pv.Spec.AccessModes = pvc.Spec.Resources.Requests, pvc.Spec.AccessModes
		pv, err = pvs.Create(ctx, pv, metav1.CreateOptions{})
		require.NoError(t, err)
		pv.Status.Phase = corev1.VolumeBound
		_, err = pvs.UpdateStatus(ctx, pv, metav1.UpdateOptions{})
		require.NoError(t, err)

		itemName := policysyncv1alpha1.ItemName(string(sweep.UID), string(pvc.UID))
		item := retirementItem(sweep, itemName, policysyncv1alpha1.VolumeSyncStatePlanned)
		item.Spec.PVCName, item.Spec.PVCUID = pvc.Name, string(pvc.UID)
		item.Spec.VolumeID = pv.Spec.CSI.VolumeHandle
		item.Spec.PreviousVAC, item.Spec.TargetVAC = "vac-a", "vac-b"
		item.Spec.FromStoragePolicyID, item.Spec.ToStoragePolicyID = "policy-a", "policy-b"
		require.NoError(t, controllerutil.SetControllerReference(sweep, item, scheme))
		require.NoError(t, api.Create(ctx, item))
		items = append(items, item)
		volumes = append(volumes, makeBlockCNSVol(item.Spec.VolumeID, "policy-b"))
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Name < items[j].Name })

	h := newTestHarness(t, nil, nil, volumes)
	r := h.reconciler
	r.client, r.k8sClient = api, k8sClient
	r.patchPVC = func(ctx context.Context, pvc *corev1.PersistentVolumeClaim, body []byte) error {
		return patchPVCOnce(ctx, k8sClient.CoreV1().RESTClient(), pvc, body)
	}
	r.apiReader = interceptor.NewClient(h.ctrlClient, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
			opts ...client.GetOption,
		) error {
			switch obj.(type) {
			case *policysyncv1alpha1.CnsVolumePolicySync, *policysyncv1alpha1.CnsVolumePolicySyncItem:
				return api.Get(ctx, key, obj, opts...)
			}
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			switch list.(type) {
			case *policysyncv1alpha1.CnsVolumePolicySyncList, *policysyncv1alpha1.CnsVolumePolicySyncItemList:
				return api.List(ctx, list, opts...)
			}
			return c.List(ctx, list, opts...)
		},
	})
	return r, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(sweep)}, items
}

// Exercise client-go's real Retry-After handling on the PVC PATCH. Other calls
// use envtest, including the optimistic updates that persist and clear the retry.
type policySyncPatchTransport func(*http.Request) (*http.Response, error)

func (f policySyncPatchTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func testNativePatchThrottling(t *testing.T, api client.WithWatch, cs clientset.Interface, cfg *rest.Config) {
	for _, tc := range []struct {
		name         string
		timeoutFirst bool
		metadataEdit bool
		throttles    int
		retryAfter   string
		wantReason   string
	}{
		{name: "quota", throttles: 1, retryAfter: "7", wantReason: policysyncv1alpha1.ReasonQuotaExceeded},
		{name: "metadata-edit", metadataEdit: true, throttles: 1, retryAfter: "7"},
		{name: "recovers-after-three-throttles", throttles: 3, retryAfter: "1"},
		{name: "retry-after-exceeds-deadline", throttles: 1, retryAfter: "3600",
			wantReason: policysyncv1alpha1.ReasonPatchFailed},
		{name: "uncertain", timeoutFirst: true, throttles: 1, retryAfter: "7"},
		{name: "uncertain-with-metadata-edit", timeoutFirst: true, metadataEdit: true, throttles: 1, retryAfter: "7",
			wantReason: policysyncv1alpha1.ReasonOvertaken},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			r, req, items := newNativeReplayFixture(t, api, cs, "throttle-"+tc.name, 2)
			first, second := items[0], items[1]
			pvcs := cs.CoreV1().PersistentVolumeClaims(first.Namespace)
			attempts := 0
			var patchedVersion string
			config := rest.CopyConfig(cfg)
			config.Wrap(func(next http.RoundTripper) http.RoundTripper {
				return policySyncPatchTransport(func(req *http.Request) (*http.Response, error) {
					target := "/persistentvolumeclaims/" + first.Spec.PVCName
					if req.Method != http.MethodPatch || !strings.HasSuffix(req.URL.Path, target) {
						return next.RoundTrip(req)
					}
					attempts++
					if attempts <= tc.throttles {
						defer req.Body.Close()
						return &http.Response{
							Request: req, StatusCode: http.StatusTooManyRequests,
							Header: http.Header{"Retry-After": {tc.retryAfter}, "Content-Type": {"text/plain"}},
							Body:   io.NopCloser(strings.NewReader("Too many requests, please try again later.")),
						}, nil
					}
					if tc.name == "quota" || tc.timeoutFirst {
						defer req.Body.Close()
						body := `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403,` +
							`"message":"admission webhook validate-quota-on-update.k8s.io denied the request"}`
						return &http.Response{
							Request: req, StatusCode: http.StatusForbidden, Header: http.Header{"Content-Type": {"application/json"}},
							Body: io.NopCloser(strings.NewReader(body)),
						}, nil
					}
					return next.RoundTrip(req)
				})
			})
			stub, err := clientset.NewForConfig(config)
			require.NoError(t, err)
			start := r.now()
			run := func(offset time.Duration) time.Duration {
				t.Helper()
				r.nowFunc = func() time.Time { return start.Add(offset) }
				result, err := r.Reconcile(ctx, req)
				require.NoError(t, err)
				for _, item := range items {
					require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(item), item))
				}
				return result.RequeueAfter
			}
			if tc.timeoutFirst {
				r.patchPVC = func(context.Context, *corev1.PersistentVolumeClaim, []byte) error {
					return apierrors.NewTimeoutError("unknown outcome", 0)
				}
				run(0)
			}
			r.patchPVC = func(ctx context.Context, pvc *corev1.PersistentVolumeClaim, body []byte) error {
				if pvc.Name == first.Spec.PVCName {
					patchedVersion = pvc.ResourceVersion
				}
				return patchPVCOnce(ctx, stub.CoreV1().RESTClient(), pvc, body)
			}

			run(0)
			require.Equal(t, 1, attempts)
			require.Equal(t, policysyncv1alpha1.VolumeSyncStateInProgress, first.Status.State)
			firstRequestTime := first.Status.ModifyRequestedTime.DeepCopy()
			originalVersion := first.Annotations[patchResourceVersionAnnotation]
			r = replacementReplayWorker(r, api)
			var editedVersion string
			if tc.metadataEdit {
				pvc, err := pvcs.Get(ctx, first.Spec.PVCName, metav1.GetOptions{})
				require.NoError(t, err)
				pvc.Annotations = map[string]string{"example.com/other-writer": "changed"}
				pvc, err = pvcs.Update(ctx, pvc, metav1.UpdateOptions{})
				require.NoError(t, err)
				editedVersion = pvc.ResourceVersion
			}

			offset := time.Second
			delay := run(offset)
			require.Equal(t, 1, attempts, "an event before Retry-After must not send a PATCH")
			if tc.timeoutFirst && tc.metadataEdit {
				require.Equal(t, tc.wantReason, first.Status.Reason)
				require.Equal(t, originalVersion, first.Annotations[patchResourceVersionAnnotation])
				return
			}
			if tc.retryAfter == "7" {
				require.GreaterOrEqual(t, offset+delay, 7*time.Second)
			}
			var previousDelay time.Duration
			for i := 1; i <= tc.throttles; i++ {
				require.Equal(t, policysyncv1alpha1.VolumeSyncStateInProgress, first.Status.State)
				require.Equal(t, policysyncv1alpha1.VolumeSyncStatePlanned, second.Status.State)
				if tc.throttles > 1 {
					require.Greater(t, delay, previousDelay, "repeated throttles should increase backoff")
				}
				previousDelay = delay
				require.Positive(t, delay)
				offset += delay
				delay = run(offset)
				if tc.retryAfter == "3600" {
					require.Equal(t, 1, attempts)
					deadline := firstRequestTime.Add(time.Duration(defaultModifyWaitMinutes) * time.Minute)
					require.True(t, deadline.Equal(start.Add(offset)))
				} else {
					require.Equal(t, i+1, attempts)
				}
			}

			require.Equal(t, firstRequestTime, first.Status.ModifyRequestedTime)
			require.Equal(t, tc.wantReason, first.Status.Reason)
			switch {
			case tc.wantReason != "":
				require.Equal(t, policysyncv1alpha1.VolumeSyncStateFailed, first.Status.State)
				require.Equal(t, policysyncv1alpha1.VolumeSyncStateInProgress, second.Status.State)
			case tc.timeoutFirst:
				require.Equal(t, originalVersion, patchedVersion)
				require.Equal(t, policysyncv1alpha1.VolumeSyncStateInProgress, first.Status.State)
				require.Equal(t, policysyncv1alpha1.VolumeSyncStatePlanned, second.Status.State)
			default:
				pvc, err := pvcs.Get(ctx, first.Spec.PVCName, metav1.GetOptions{})
				require.NoError(t, err)
				require.Equal(t, "vac-b", derefString(pvc.Spec.VolumeAttributesClassName))
				if tc.metadataEdit {
					require.Equal(t, editedVersion, patchedVersion)
					require.Equal(t, "changed", pvc.Annotations["example.com/other-writer"])
				}
			}
		})
	}
}

func testItemLossAtCompletion(t *testing.T, api client.WithWatch, cs clientset.Interface) {
	ctx := t.Context()
	r, req, items := newNativeReplayFixture(t, api, cs, "loss-at-completion", 2)
	pvcs := cs.CoreV1().PersistentVolumeClaims(items[0].Namespace)
	for _, it := range items {
		_, err := r.Reconcile(ctx, req)
		require.NoError(t, err)
		p, err := pvcs.Get(ctx, it.Spec.PVCName, metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, "vac-b", derefString(p.Spec.VolumeAttributesClassName))
		p.Status.CurrentVolumeAttributesClassName = strPtr("vac-b")
		_, err = pvcs.UpdateStatus(ctx, p, metav1.UpdateOptions{})
		require.NoError(t, err)
	}
	require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(items[0]), items[0]))
	require.Equal(t, policysyncv1alpha1.VolumeSyncStateSucceeded, items[0].Status.State)
	// The first item disappears after the list and before the final success.
	r.client = interceptor.NewClient(api, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			item, ok := obj.(*policysyncv1alpha1.CnsVolumePolicySyncItem)
			if ok && item.Name == items[1].Name && item.Status.State == policysyncv1alpha1.VolumeSyncStateSucceeded {
				require.NoError(t, c.Delete(ctx, items[0]))
				require.True(t, apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(items[0]), items[0])))
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	for range 2 {
		_, err := r.Reconcile(ctx, req)
		require.NoError(t, err)
	}
	var sweep policysyncv1alpha1.CnsVolumePolicySync
	require.NoError(t, api.Get(ctx, req.NamespacedName, &sweep))
	require.Equal(t, policysyncv1alpha1.SyncPhaseFailed, sweep.Status.Phase)
	ready := meta.FindStatusCondition(sweep.Status.Conditions, policysyncv1alpha1.ConditionReady)
	require.NotNil(t, ready)
	require.Equal(t, policysyncv1alpha1.ReasonItemsMissing, ready.Reason)
	require.EqualValues(t, 1, sweep.Status.Summary.Succeeded)
	require.EqualValues(t, 1, sweep.Status.Summary.Unresolved)
}
