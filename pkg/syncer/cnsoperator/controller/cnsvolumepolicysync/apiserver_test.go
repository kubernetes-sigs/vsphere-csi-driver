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
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsclient "k8s.io/apiextensions-api/pkg/client/clientset/clientset"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	apis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	policysyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	crdconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/config"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/internal/policysynctest"
)

func TestPolicySyncAPIServer(t *testing.T) {
	bin := os.Getenv("KUBEBUILDER_ASSETS")
	if bin == "" {
		t.Skip("set KUBEBUILDER_ASSETS to run with a local kube-apiserver and etcd")
	}
	env := &envtest.Environment{BinaryAssetsDirectory: bin, UseExistingCluster: new(bool)}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, env.Stop()) })

	ctx := t.Context()
	// All writes must use envtest even if the process has an explicit --kubeconfig.
	crds, err := apiextensionsclient.NewForConfig(cfg)
	require.NoError(t, err)
	install := func(t *testing.T) {
		t.Helper()
		require.NoError(t, k8s.CreateOrUpdateCRDWithClient(ctx, crds, crdconfig.EmbedCnsVolumePolicySyncCRFile,
			crdconfig.EmbedCnsVolumePolicySyncCRFileName))
		require.NoError(t, k8s.CreateOrUpdateCRDWithClient(ctx, crds, crdconfig.EmbedCnsVolumePolicySyncItemCRFile,
			crdconfig.EmbedCnsVolumePolicySyncItemCRFileName))
	}
	install(t)
	scheme := testScheme(t)
	api, err := client.NewWithWatch(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)
	require.NoError(t, api.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-a"}}))

	t.Run("dry run completes with the manager cache", func(t *testing.T) {
		ctx := t.Context()
		dryRun := &policysyncv1alpha1.CnsVolumePolicySync{
			ObjectMeta: metav1.ObjectMeta{
				Name: "dry-run", Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
			},
			Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true, DryRun: true},
		}
		require.NoError(t, api.Create(ctx, dryRun))
		dryRun.Status.Phase = policysyncv1alpha1.SyncPhaseScanning
		dryRun.Status.Summary.Scanned = 1
		dryRun.Status.Conditions = []metav1.Condition{{
			Type: policysyncv1alpha1.ConditionScanComplete, Status: metav1.ConditionTrue,
			Reason: policysyncv1alpha1.ReasonScanned, LastTransitionTime: metav1.Now(),
		}}
		require.NoError(t, api.Status().Update(ctx, dryRun))
		plan := retirementItem(dryRun, "dry-run-plan", policysyncv1alpha1.VolumeSyncStatePlanned)
		require.NoError(t, controllerutil.SetControllerReference(dryRun, plan, scheme))
		require.NoError(t, api.Create(ctx, plan))

		mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: server.Options{BindAddress: "0"}})
		require.NoError(t, err)
		_, err = mgr.GetCache().GetInformer(ctx, plan)
		require.NoError(t, err)
		startPolicySyncTestManager(t, mgr)
		cacheCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		require.True(t, mgr.GetCache().WaitForCacheSync(cacheCtx))
		require.NoError(t, mgr.GetClient().Get(cacheCtx, client.ObjectKeyFromObject(plan), plan))

		r := &Reconciler{client: mgr.GetClient(), apiReader: mgr.GetAPIReader()}
		req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(dryRun)}
		_, err = r.Reconcile(ctx, req)
		require.NoError(t, err)
		require.NoError(t, api.Get(ctx, req.NamespacedName, dryRun))
		require.Equal(t, policysyncv1alpha1.SyncPhaseCompleted, dryRun.Status.Phase)
		require.EqualValues(t, 1, dryRun.Status.Summary.Planned)
		blocker, err := r.findBlockingSweep(ctx, &policysyncv1alpha1.CnsVolumePolicySync{})
		require.NoError(t, err)
		require.Empty(t, blocker)
	})

	sweep := &policysyncv1alpha1.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sweep", Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
		},
		Spec: policysyncv1alpha1.CnsVolumePolicySyncSpec{AllVolumes: true},
	}
	require.NoError(t, api.Create(ctx, sweep))
	sweep.Status.Phase = policysyncv1alpha1.SyncPhaseModifying
	sweep.Status.Summary.Scanned = 1
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	sweep.Status.Conditions = []metav1.Condition{{
		Type: policysyncv1alpha1.ConditionScanComplete, Status: metav1.ConditionTrue,
		Reason: policysyncv1alpha1.ReasonScanned, LastTransitionTime: now,
	}}
	require.NoError(t, api.Status().Update(ctx, sweep))

	t.Run("upgrade preserves stored items", func(t *testing.T) {
		extensions := crds.ApiextensionsV1().CustomResourceDefinitions()
		before, err := extensions.Get(ctx, apis.CnsVolumePolicySyncItemPlural+"."+apis.GroupName,
			metav1.GetOptions{})
		require.NoError(t, err)
		// Restore the changed spec and status fields to their previous schema while creating a stored item.
		root := before.Spec.Versions[0].Schema.OpenAPIV3Schema
		specFields, statusFields := root.Properties["spec"].Properties, root.Properties["status"].Properties
		delete(specFields, "guestPVCUID")
		delete(statusFields, "guest")
		delete(statusFields, "nativePatch")
		legacyTime := statusFields["guestRequestedTime"]
		legacyTime.Pattern = ""
		statusFields["hintWrittenTime"] = legacyTime
		delete(statusFields, "guestRequestedTime")
		status := root.Properties["status"]
		status.XValidations = nil
		root.Properties["status"] = status
		root.XValidations = nil
		before.Spec.Versions[0].SelectableFields = nil
		_, err = extensions.Update(ctx, before, metav1.UpdateOptions{})
		require.NoError(t, err)

		listByUID := func() ([]policysyncv1alpha1.CnsVolumePolicySyncItem, error) {
			var list policysyncv1alpha1.CnsVolumePolicySyncItemList
			err := api.List(ctx, &list, client.MatchingFields{"spec.syncUID": string(sweep.UID)})
			return list.Items, err
		}
		// Wait until the API server serves the old schema before storing the legacy item.
		require.Eventually(t, func() bool {
			_, err := listByUID()
			return apierrors.IsBadRequest(err)
		}, 5*time.Second, 50*time.Millisecond)
		legacy := retirementItem(sweep, "legacy", policysyncv1alpha1.VolumeSyncStateInProgress)
		legacy.Annotations = map[string]string{legacyPatchVersion: "123"}
		require.NoError(t, controllerutil.SetControllerReference(sweep, legacy, scheme))
		require.NoError(t, api.Create(ctx, legacy))
		probe := func() bool {
			test := legacy.DeepCopy()
			test.Status.NativePatch = &policysyncv1alpha1.NativePatchStatus{ResourceVersion: "123"}
			return api.Update(ctx, test, client.DryRunAll) == nil && test.Status.NativePatch != nil
		}
		require.Eventually(t, func() bool { return !probe() }, 5*time.Second, 50*time.Millisecond)
		install(t)
		require.Eventually(t, probe, 5*time.Second, 50*time.Millisecond)
		require.Eventually(t, func() bool {
			items, err := listByUID()
			return err == nil && len(items) == 1 && items[0].UID == legacy.UID
		}, 5*time.Second, 50*time.Millisecond)
		var got policysyncv1alpha1.CnsVolumePolicySyncItem
		require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(legacy), &got))
		assert.Equal(t, legacy.UID, got.UID)
		assert.Equal(t, legacy.Spec, got.Spec)
		assert.Equal(t, legacy.Status, got.Status)
		patch := nativePatchFor(&got)
		require.Equal(t, "123", patch.ResourceVersion)
		patch.Replayed = true
		r := &Reconciler{client: api}
		require.NoError(t, r.recordNativePatch(ctx, &got, patch, ""))
		require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(legacy), &got))
		require.Equal(t, &patch, got.Status.NativePatch)
		require.NotContains(t, got.Annotations, legacyPatchVersion)
		require.NoError(t, api.Delete(ctx, legacy))
	})

	awaiting := retirementItem(sweep, "awaiting", policysyncv1alpha1.VolumeSyncStateAwaitingGuest)
	awaiting.Name = policysyncv1alpha1.ItemName(awaiting.Spec.SyncUID, awaiting.Spec.PVCUID)
	awaiting.Labels[policysyncv1alpha1.LabelGuestCluster] = "guest"
	awaiting.Spec.GuestCluster, awaiting.Spec.GuestClusterID = "guest", "cluster-uid"
	awaiting.Spec.GuestPVCUID = "guest-pvc-uid"
	awaiting.Spec.TargetVAC = "supervisor-vac-b"
	awaiting.Spec.ToStoragePolicyID = "policy-b"
	awaiting.Status.GuestRequestedTime = &now
	prepared := policysyncv1alpha1.GuestSyncStatus{
		Phase: policysyncv1alpha1.GuestSyncPhasePrepared,
		PVUID: "pv-uid", PVCResourceVersion: "42", TargetVAC: "vac-b", TargetVACUID: "vac-uid",
		LastTransitionTime: now,
	}
	awaiting.Status.Guest = &prepared
	require.NoError(t, controllerutil.SetControllerReference(sweep, awaiting, scheme))

	// Established can predate the new schema. Probe an invalid request that the old schema accepted.
	require.Eventually(t, func() bool {
		probe := awaiting.DeepCopy()
		probe.Spec.GuestPVCUID = ""
		return apierrors.IsInvalid(api.Create(ctx, probe, client.DryRunAll))
	}, 5*time.Second, 50*time.Millisecond)

	t.Run("raw guest timestamps survive typed updates", func(t *testing.T) {
		// A typed request would serialize a zero time as null and normalize the other timestamps.
		for _, path := range [][]string{{"status", "guestRequestedTime"}, {"status", "guest", "lastTransitionTime"}} {
			for _, stamp := range []string{
				"0001-01-01T00:00:00Z", "2026-12-21t11:12:13z", "2026-12-21T11:12:13.777Z", "2026-12-21T11:12:13Z",
			} {
				raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(awaiting)
				require.NoError(t, err)
				probe := &unstructured.Unstructured{Object: raw}
				probe.SetGroupVersionKind(apis.SchemeGroupVersion.WithKind("CnsVolumePolicySyncItem"))
				require.NoError(t, unstructured.SetNestedField(raw, stamp, path...))
				err = api.Create(ctx, probe, client.DryRunAll)
				if stamp == "2026-12-21T11:12:13Z" {
					require.NoError(t, err)
				} else {
					assert.Truef(t, apierrors.IsInvalid(err), "expected rejection for %s at %v, got %v", stamp, path, err)
				}
			}
		}
	})

	stored := awaiting.DeepCopy()
	require.NoError(t, api.Create(ctx, stored))
	t.Run("guest schema and atomic state writes", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			change func(*policysyncv1alpha1.CnsVolumePolicySyncItem)
		}{
			{"missing-guest-pvc-uid", func(item *policysyncv1alpha1.CnsVolumePolicySyncItem) { item.Spec.GuestPVCUID = "" }},
			{"missing-target-vac", func(item *policysyncv1alpha1.CnsVolumePolicySyncItem) { item.Spec.TargetVAC = "" }},
			{"missing-target-policy", func(item *policysyncv1alpha1.CnsVolumePolicySyncItem) {
				item.Spec.ToStoragePolicyID = ""
			}},
			{"missing-guest-request-time", func(item *policysyncv1alpha1.CnsVolumePolicySyncItem) {
				item.Status.GuestRequestedTime = nil
			}},
			{"missing-phase-time", func(item *policysyncv1alpha1.CnsVolumePolicySyncItem) {
				item.Status.Guest.LastTransitionTime = metav1.Time{}
			}},
			{"missing-pv-uid", func(item *policysyncv1alpha1.CnsVolumePolicySyncItem) { item.Status.Guest.PVUID = "" }},
			{"long-pvc-version", func(item *policysyncv1alpha1.CnsVolumePolicySyncItem) {
				item.Status.Guest.PVCResourceVersion = strings.Repeat("x", 65)
			}},
			{"reason-on-prepared", func(item *policysyncv1alpha1.CnsVolumePolicySyncItem) {
				item.Status.Guest.Reason = policysyncv1alpha1.ReasonGuestWebhookDenied
			}},
			{"native-patch-failure", func(item *policysyncv1alpha1.CnsVolumePolicySyncItem) {
				item.Status.Guest.Phase = policysyncv1alpha1.GuestSyncPhaseFailed
				item.Status.Guest.Reason = policysyncv1alpha1.ReasonPatchFailed
			}},
			{"missing-failure-reason", func(item *policysyncv1alpha1.CnsVolumePolicySyncItem) {
				item.Status.Guest.Phase = policysyncv1alpha1.GuestSyncPhaseFailed
			}},
			{"supervisor-failure-reason", func(item *policysyncv1alpha1.CnsVolumePolicySyncItem) {
				item.Status.Guest.Phase = policysyncv1alpha1.GuestSyncPhaseFailed
				item.Status.Guest.Reason = policysyncv1alpha1.ReasonGuestNotResponding
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				item := awaiting.DeepCopy()
				item.Name = tc.name
				tc.change(item)
				err := api.Create(ctx, item)
				assert.Truef(t, apierrors.IsInvalid(err), "expected invalid item, got %v", err)
			})
		}

		require.NotNil(t, stored.Status.Guest, "guest fields were pruned")
		assert.True(t, equality.Semantic.DeepEqual(prepared, *stored.Status.Guest))
		replacement := stored.DeepCopy()
		replacement.Spec.GuestPVCUID = "replacement"
		assert.True(t, apierrors.IsInvalid(api.Update(ctx, replacement)))
		asUnstructured := &unstructured.Unstructured{}
		asUnstructured.SetGroupVersionKind(apis.SchemeGroupVersion.WithKind("CnsVolumePolicySyncItem"))
		asUnstructured.SetNamespace(awaiting.Namespace)
		asUnstructured.SetName(awaiting.Name)
		assert.True(t, apierrors.IsNotFound(api.SubResource("status").Get(ctx, awaiting, asUnstructured)))

		// An early failure can omit patch preconditions. Guest quota and webhook denials are valid reasons.
		for _, reason := range []string{policysyncv1alpha1.ReasonQuotaExceeded, policysyncv1alpha1.ReasonGuestWebhookDenied} {
			early := retirementItem(sweep, "early-"+strings.ToLower(reason), policysyncv1alpha1.VolumeSyncStateFailed)
			early.Status.Reason = reason
			early.Status.Guest = &policysyncv1alpha1.GuestSyncStatus{
				Phase: policysyncv1alpha1.GuestSyncPhaseFailed, Reason: policysyncv1alpha1.GuestFailureReason(reason),
				LastTransitionTime: now,
			}
			require.NoError(t, api.Create(ctx, early))
			require.NoError(t, api.Delete(ctx, early))
		}
	})

	t.Run("native merge patch rejects stale version or UID", func(t *testing.T) {
		clients, err := clientset.NewForConfig(cfg)
		require.NoError(t, err)
		pvcs := clients.CoreV1().PersistentVolumeClaims("ns-a")
		pvc, err := pvcs.Create(ctx, &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "claim", Annotations: map[string]string{"example.com/keep": "value"}},
			Spec: corev1.PersistentVolumeClaimSpec{
				VolumeName:  "bound-pv",
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				},
			},
		}, metav1.CreateOptions{})
		require.NoError(t, err)
		pvc.Status.Phase = corev1.ClaimBound
		pvc, err = pvcs.UpdateStatus(ctx, pvc, metav1.UpdateOptions{})
		require.NoError(t, err)
		r := &Reconciler{patchPVC: func(ctx context.Context, pvc *corev1.PersistentVolumeClaim, patch []byte) error {
			return patchPVCOnce(ctx, clients.CoreV1().RESTClient(), pvc, patch)
		}}
		wrongUID := pvc.DeepCopy()
		wrongUID.UID = "replacement"
		err = r.patchPVCVAC(ctx, wrongUID, "vac-b")
		assert.Truef(t, apierrors.IsInvalid(err) || apierrors.IsConflict(err), "expected UID rejection, got %v", err)
		require.NoError(t, r.patchPVCVAC(ctx, pvc, "vac-b"))
		err = r.patchPVCVAC(ctx, pvc, "vac-c")
		assert.Truef(t, apierrors.IsConflict(err), "expected resource version conflict, got %v", err)
		updated, err := pvcs.Get(ctx, pvc.Name, metav1.GetOptions{})
		require.NoError(t, err)
		assert.Equal(t, "vac-b", derefString(updated.Spec.VolumeAttributesClassName))
		assert.Equal(t, pvc.Annotations, updated.Annotations)
		assert.Equal(t, pvc.Labels, updated.Labels)
	})

	t.Run("native retry status validation", func(t *testing.T) {
		for _, patch := range []policysyncv1alpha1.NativePatchStatus{
			{}, {ResourceVersion: "1", Conflicts: 4}, {ResourceVersion: "1", Conflicts: 1, Replayed: true},
			{ResourceVersion: "1", ThrottleAttempts: 1}, {ResourceVersion: "1", NotBefore: &now},
			{ResourceVersion: "1", Conflicts: 1, ThrottleAttempts: 2, NotBefore: &now},
		} {
			it := retirementItem(sweep, "invalid-native", policysyncv1alpha1.VolumeSyncStateInProgress)
			it.Status.NativePatch = &patch
			err := api.Create(ctx, it, client.DryRunAll)
			require.Truef(t, apierrors.IsInvalid(err), "expected invalid patch %+v, got %v", patch, err)
		}
	})

	t.Run("native replay", func(t *testing.T) {
		clients, err := clientset.NewForConfig(cfg)
		require.NoError(t, err)
		testNativeReplay(t, api, clients)
		t.Run("conflict recovery", func(t *testing.T) { testNativeConflictRecovery(t, api, clients) })
		t.Run("throttle handling", func(t *testing.T) { testNativePatchThrottling(t, api, clients, cfg) })
		t.Run("item loss at completion", func(t *testing.T) { testItemLossAtCompletion(t, api, clients) })
	})

	t.Run("foreground item deletion stops the sweep", func(t *testing.T) {
		clients, err := clientset.NewForConfig(cfg)
		require.NoError(t, err)
		testForegroundItemDeletion(t, api, clients)
	})

	createUnlabeledRequest := func(t *testing.T, name string) (*policysyncv1alpha1.CnsVolumePolicySync,
		*policysyncv1alpha1.CnsVolumePolicySyncItem) {
		t.Helper()
		parent := &policysyncv1alpha1.CnsVolumePolicySync{
			ObjectMeta: metav1.ObjectMeta{Name: name, Finalizers: sweep.Finalizers},
			Spec:       sweep.Spec,
		}
		require.NoError(t, api.Create(ctx, parent))
		parent.Status = sweep.Status
		require.NoError(t, api.Status().Update(ctx, parent))
		item := awaiting.DeepCopy()
		item.Spec.SyncName, item.Spec.SyncUID = parent.Name, string(parent.UID)
		item.Name = policysyncv1alpha1.ItemName(item.Spec.SyncUID, item.Spec.PVCUID)
		item.Labels[policysyncv1alpha1.LabelSyncUID] = item.Spec.SyncUID
		item.OwnerReferences = nil
		require.NoError(t, controllerutil.SetControllerReference(parent, item, scheme))
		require.NoError(t, api.Create(ctx, item))
		// Previously stored requests may have lost their sweep index label.
		delete(item.Labels, policysyncv1alpha1.LabelSyncUID)
		require.NoError(t, api.Update(ctx, item))
		return parent, item
	}

	t.Run("retire prepared items with damaged ownership", func(t *testing.T) {
		for _, del := range []bool{false, true} {
			name := "orphan-abort"
			if del {
				name = "noncontroller-delete"
			}
			parent, item := createUnlabeledRequest(t, name)
			item.Labels[policysyncv1alpha1.LabelSyncUID] = item.Spec.SyncUID
			if del {
				item.OwnerReferences[0].Controller = new(false)
			} else {
				item.OwnerReferences = nil
			}
			require.NoError(t, api.Update(ctx, item))
			if del {
				require.NoError(t, api.Delete(ctx, parent, client.PropagationPolicy(metav1.DeletePropagationBackground)))
			}
			r := &Reconciler{client: api, apiReader: api}
			key := client.ObjectKeyFromObject(parent)
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			require.NoError(t, err)
			err = api.Get(ctx, key, parent)
			if del {
				require.True(t, apierrors.IsNotFound(err))
			} else {
				require.NoError(t, err)
				require.Equal(t, policysyncv1alpha1.SyncPhaseFailed, parent.Status.Phase)
			}
			require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(item), item))
			require.Equal(t, policysyncv1alpha1.VolumeSyncStateUnresolved, item.Status.State)
			require.Equal(t, policysyncv1alpha1.ReasonSweepAborted, item.Status.Reason)
			require.Equal(t, policysyncv1alpha1.GuestSyncPhasePrepared, item.Status.Guest.Phase)
		}
	})

	createExtraSuccess := func(t *testing.T, parent *policysyncv1alpha1.CnsVolumePolicySync) {
		t.Helper()
		const uid = "extra"
		it := retirementItem(parent, policysyncv1alpha1.ItemName(string(parent.UID), uid),
			policysyncv1alpha1.VolumeSyncStateSucceeded)
		it.Spec.PVCUID = uid
		it.Spec.PVCName = uid
		it.Spec.GuestCluster = "guest-" + uid
		require.NoError(t, controllerutil.SetControllerReference(parent, it, scheme))
		require.NoError(t, api.Create(ctx, it))
	}
	t.Run("retry the first conflicting ambiguity write", func(t *testing.T) {
		for index, name := range []string{"conflict-initial", "conflict-retirement", "conflict-verification"} {
			parent, original := createUnlabeledRequest(t, name)
			key := client.ObjectKeyFromObject(parent)
			// Make the excess visible for the first time on the selected live list.
			lists := 0
			reader := interceptor.NewClient(api, interceptor.Funcs{
				List: func(ctx context.Context, c client.WithWatch, obj client.ObjectList, opts ...client.ListOption) error {
					if _, ok := obj.(*policysyncv1alpha1.CnsVolumePolicySyncItemList); ok {
						lists++
						if lists == index+1 {
							createExtraSuccess(t, parent)
						}
					}
					return c.List(ctx, obj, opts...)
				},
			})
			conflicted := false
			r := &Reconciler{apiReader: reader}
			r.client = interceptor.NewClient(api, interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, c client.Client, _ string,
					obj client.Object, opts ...client.SubResourceUpdateOption) error {
					next := obj.(*policysyncv1alpha1.CnsVolumePolicySync)
					if conflicted || !meta.IsStatusConditionTrue(next.Status.Conditions,
						policysyncv1alpha1.ConditionInventoryAmbiguous) {
						return c.Status().Update(ctx, obj, opts...)
					}
					require.NoError(t, c.Get(ctx, key, parent))
					parent.Annotations = map[string]string{"example.com/another": "writer"}
					require.NoError(t, c.Update(ctx, parent))
					err := c.Status().Update(ctx, obj, opts...)
					require.Truef(t, apierrors.IsConflict(err), "expected real status conflict, got %v", err)
					conflicted = true
					require.NoError(t, api.Delete(ctx, original))
					return err
				},
			})
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			require.NoError(t, err)
			require.True(t, conflicted)
			require.NoError(t, api.Get(ctx, key, parent))
			require.Equal(t, "writer", parent.Annotations["example.com/another"])
			require.Equal(t, policysyncv1alpha1.SyncPhaseFailed, parent.Status.Phase)
			require.True(t, meta.IsStatusConditionTrue(parent.Status.Conditions,
				policysyncv1alpha1.ConditionInventoryAmbiguous))
			require.Equal(t, policysyncv1alpha1.SyncSummary{Scanned: 1, Unresolved: 1}, parent.Status.Summary)
			require.Empty(t, parent.Status.GuestClusters)
		}
	})

	t.Run("label loss alone triggers abort and retires the prepared request", func(t *testing.T) {
		parent, item := createUnlabeledRequest(t, "missing-label")
		key := client.ObjectKeyFromObject(parent)
		r := &Reconciler{client: api, apiReader: api}
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		require.NoError(t, err)
		require.NoError(t, api.Get(ctx, key, parent))
		require.Equal(t, policysyncv1alpha1.SyncPhaseFailed, parent.Status.Phase)
		assert.Equal(t, policysyncv1alpha1.SyncSummary{Scanned: 1, Unresolved: 1}, parent.Status.Summary)
		require.Len(t, parent.Status.GuestClusters, 1)
		assert.EqualValues(t, 1, parent.Status.GuestClusters[0].Unresolved)
		require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(item), item))
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStateUnresolved, item.Status.State)
		assert.Equal(t, policysyncv1alpha1.ReasonSweepAborted, item.Status.Reason)
		assert.True(t, equality.Semantic.DeepEqual(&prepared, item.Status.Guest))
	})

	t.Run("retire a deleting prepared request without counting it twice", func(t *testing.T) {
		parent, item := createUnlabeledRequest(t, "deleting-prepared")
		item.Labels[policysyncv1alpha1.LabelSyncUID] = item.Spec.SyncUID
		require.NoError(t, api.Update(ctx, item))
		require.NoError(t, api.Delete(ctx, item, client.PropagationPolicy(metav1.DeletePropagationForeground)))
		key := client.ObjectKeyFromObject(parent)
		r := &Reconciler{client: api, apiReader: api}
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		require.NoError(t, err)
		require.NoError(t, api.Get(ctx, key, parent))
		require.Equal(t, policysyncv1alpha1.SyncPhaseFailed, parent.Status.Phase)
		assert.Equal(t, policysyncv1alpha1.SyncSummary{Scanned: 1, Unresolved: 1}, parent.Status.Summary)
		assert.Empty(t, parent.Status.GuestClusters)
		require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(item), item))
		require.False(t, item.DeletionTimestamp.IsZero())
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStateUnresolved, item.Status.State)
		assert.Equal(t, policysyncv1alpha1.ReasonSweepAborted, item.Status.Reason)
		assert.True(t, equality.Semantic.DeepEqual(&prepared, item.Status.Guest))
	})

	t.Run("a deleting original and a surviving success remain ambiguous after restart", func(t *testing.T) {
		parent, original := createUnlabeledRequest(t, "excess-conflict")
		req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(parent)}
		require.NoError(t, api.Delete(ctx, original, client.PropagationPolicy(metav1.DeletePropagationForeground)))
		extra := retirementItem(parent, "extra", policysyncv1alpha1.VolumeSyncStateSucceeded)
		extra.Spec.PVCUID, extra.Spec.GuestCluster = "extra-uid", "other-guest"
		extra.Name = policysyncv1alpha1.ItemName(extra.Spec.SyncUID, extra.Spec.PVCUID)
		require.NoError(t, controllerutil.SetControllerReference(parent, extra, scheme))
		require.NoError(t, api.Create(ctx, extra))

		r := &Reconciler{apiReader: api}
		r.client = interceptor.NewClient(api, interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				require.Equal(t, original.Name, obj.GetName())
				require.NoError(t, c.Update(ctx, obj, opts...))
				// Finish the original's deletion and force a conflict on the final sweep status.
				require.True(t, controllerutil.RemoveFinalizer(obj, metav1.FinalizerDeleteDependents))
				require.NoError(t, c.Update(ctx, obj))
				require.NoError(t, c.Get(ctx, req.NamespacedName, parent))
				require.True(t, parent.IsAborting())
				require.True(t, meta.IsStatusConditionTrue(parent.Status.Conditions,
					policysyncv1alpha1.ConditionInventoryAmbiguous))
				parent.Annotations = map[string]string{"example.com/concurrent": "true"}
				return c.Update(ctx, parent)
			},
		})
		_, err := r.Reconcile(ctx, req)
		require.Truef(t, apierrors.IsConflict(err), "expected parent conflict, got %v", err)
		require.True(t, apierrors.IsNotFound(api.Get(ctx, client.ObjectKeyFromObject(original), original)))

		restarted := &Reconciler{client: api, apiReader: api}
		_, err = restarted.Reconcile(ctx, req)
		require.NoError(t, err)
		require.NoError(t, api.Get(ctx, req.NamespacedName, parent))
		require.Equal(t, policysyncv1alpha1.SyncPhaseFailed, parent.Status.Phase)
		assert.Equal(t, policysyncv1alpha1.SyncSummary{Scanned: 1, Unresolved: 1}, parent.Status.Summary)
		assert.Empty(t, parent.Status.GuestClusters)
	})

	t.Run("restoring a label after a status conflict cannot undo retirement", func(t *testing.T) {
		parent, item := createUnlabeledRequest(t, "abort-conflict")
		req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(parent)}
		r := &Reconciler{client: api, apiReader: api}
		// Force a real conflict on the final status update after retirement.
		r.client = interceptor.NewClient(api, interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				require.NoError(t, c.Update(ctx, obj, opts...))
				require.NoError(t, c.Get(ctx, req.NamespacedName, parent))
				require.True(t, parent.IsAborting())
				require.False(t, parent.AllowsModification())
				parent.Annotations = map[string]string{"example.com/concurrent": "true"}
				return c.Update(ctx, parent)
			},
		})
		_, err := r.Reconcile(ctx, req)
		require.Truef(t, apierrors.IsConflict(err), "expected parent conflict, got %v", err)
		require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(item), item))
		require.Equal(t, policysyncv1alpha1.ReasonSweepAborted, item.Status.Reason)
		item.Labels[policysyncv1alpha1.LabelSyncUID] = item.Spec.SyncUID
		require.NoError(t, api.Update(ctx, item))

		restarted := &Reconciler{client: api, apiReader: api}
		_, err = restarted.Reconcile(ctx, req)
		require.NoError(t, err)
		require.NoError(t, api.Get(ctx, req.NamespacedName, parent))
		require.Equal(t, policysyncv1alpha1.SyncPhaseFailed, parent.Status.Phase)
		assert.Equal(t, policysyncv1alpha1.SyncSummary{Scanned: 1, Unresolved: 1}, parent.Status.Summary)
	})

	t.Run("orphan propagation removes ownership before retirement", func(t *testing.T) {
		parent, item := createUnlabeledRequest(t, "orphan")
		require.NoError(t, api.Delete(ctx, parent, client.PropagationPolicy(metav1.DeletePropagationOrphan)))

		// envtest has no garbage collector. Simulate its two writes before the CSI worker runs.
		key := client.ObjectKeyFromObject(parent)
		require.NoError(t, api.Get(ctx, key, parent))
		require.Contains(t, parent.Finalizers, metav1.FinalizerOrphanDependents)
		item.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: "v1", Kind: "ConfigMap", Name: "other", UID: "other-uid",
		}}
		require.NoError(t, api.Update(ctx, item))
		controllerutil.RemoveFinalizer(parent, metav1.FinalizerOrphanDependents)
		require.NoError(t, api.Update(ctx, parent))

		r := &Reconciler{client: api, apiReader: api}
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		require.NoError(t, err)
		require.True(t, apierrors.IsNotFound(api.Get(ctx, key, parent)))
		require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(item), item))
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStateUnresolved, item.Status.State)
		assert.Equal(t, policysyncv1alpha1.ReasonSweepAborted, item.Status.Reason)
		assert.True(t, equality.Semantic.DeepEqual(&prepared, item.Status.Guest))
	})

	t.Run("deletion retires request and removes finalizer during webhook outage", func(t *testing.T) {
		// Use the actual controller binding and an unreachable admission endpoint.
		// Confirm a non-exempt write is blocked before triggering deletion.
		controllerCfg := installPolicySyncOutage(t, env)
		require.Eventually(t, func() bool {
			err := api.Update(ctx, stored.DeepCopy(), client.DryRunAll)
			return err != nil && strings.Contains(err.Error(), "failed calling webhook")
		}, 10*time.Second, 100*time.Millisecond)
		mgr, err := ctrl.NewManager(controllerCfg, ctrl.Options{Scheme: scheme, Metrics: server.Options{BindAddress: "0"}})
		require.NoError(t, err)
		r := &Reconciler{client: mgr.GetClient(), apiReader: mgr.GetAPIReader()}
		key := client.ObjectKeyFromObject(sweep)
		onlyThisSweep := predicate.NewPredicateFuncs(func(obj client.Object) bool {
			return client.ObjectKeyFromObject(obj) == key
		})
		reconciled := make(chan error, 1)
		// Watch only the parent so the test depends on the sweep deletion event.
		require.NoError(t, ctrl.NewControllerManagedBy(mgr).
			Named("policy-sync-deletion-"+string(sweep.UID)).
			For(sweep, builder.WithPredicates(sweepWatchPredicate(), onlyThisSweep)).
			Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
				result, err := r.Reconcile(ctx, req)
				select {
				case reconciled <- err:
				default:
				}
				return result, err
			})))
		startPolicySyncTestManager(t, mgr)
		select {
		case err := <-reconciled:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("manager did not reconcile the original sweep")
		}
		require.NoError(t, api.Delete(ctx, sweep, client.PropagationPolicy(metav1.DeletePropagationBackground)))
		require.Eventually(t, func() bool {
			var current policysyncv1alpha1.CnsVolumePolicySync
			return apierrors.IsNotFound(api.Get(ctx, client.ObjectKeyFromObject(sweep), &current))
		}, 10*time.Second, 50*time.Millisecond)
		// envtest has no garbage collector, so the retired item is still observable.
		var retired policysyncv1alpha1.CnsVolumePolicySyncItem
		require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(awaiting), &retired))
		assert.Equal(t, policysyncv1alpha1.VolumeSyncStateUnresolved, retired.Status.State)
		assert.Equal(t, string(retired.Status.State), retired.Labels[policysyncv1alpha1.LabelState])
		assert.Equal(t, policysyncv1alpha1.ReasonSweepAborted, retired.Status.Reason)
		require.NotNil(t, retired.Status.Guest)
		assert.True(t, equality.Semantic.DeepEqual(prepared, *retired.Status.Guest))
	})
}

func startPolicySyncTestManager(t *testing.T, mgr ctrl.Manager) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		assert.NoError(t, <-done)
	})
}

// installPolicySyncOutage installs the shipped validating rules without
// starting a server on envtest's loopback webhook port.
func installPolicySyncOutage(t *testing.T, env *envtest.Environment) *rest.Config {
	t.Helper()
	var config admissionv1.ValidatingWebhookConfiguration
	var role rbacv1.ClusterRole
	var binding rbacv1.ClusterRoleBinding
	path := policysynctest.ServerManifest(t, env.Config, "../../../../..")
	policysynctest.Read(t, path, map[string]any{
		"ValidatingWebhookConfiguration/vmware-system-csi-validating-webhook-configuration": &config,
		"ClusterRole/vsphere-csi-controller-role":                                           &role,
		"ClusterRoleBinding/vsphere-csi-controller-binding":                                 &binding,
	})
	admin, err := client.New(env.Config, client.Options{})
	require.NoError(t, err)
	require.NoError(t, admin.Create(t.Context(), &role))
	require.NoError(t, admin.Create(t.Context(), &binding))
	opts := &env.WebhookInstallOptions
	opts.ValidatingWebhooks = []*admissionv1.ValidatingWebhookConfiguration{&config}
	require.NoError(t, opts.ModifyWebhookDefinitions())
	require.NoError(t, opts.Install(env.Config))
	require.Len(t, binding.Subjects, 1)
	account := binding.Subjects[0]
	cfg := rest.CopyConfig(env.Config)
	cfg.Impersonate.UserName = "system:serviceaccount:" + account.Namespace + ":" + account.Name
	return cfg
}
