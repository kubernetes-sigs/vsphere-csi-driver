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
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsclient "k8s.io/apiextensions-api/pkg/client/clientset/clientset"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	apis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	policysyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	crdconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/config"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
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
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, clientcmd.WriteToFile(clientcmdapi.Config{
		Clusters: map[string]*clientcmdapi.Cluster{
			"test": {Server: cfg.Host, CertificateAuthorityData: cfg.CAData},
		},
		AuthInfos: map[string]*clientcmdapi.AuthInfo{
			"admin": {ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData},
		},
		Contexts: map[string]*clientcmdapi.Context{
			"test": {Cluster: "test", AuthInfo: "admin"},
		},
		CurrentContext: "test",
	}, kubeconfig))
	t.Setenv("KUBECONFIG", kubeconfig)
	install := func(t *testing.T) {
		t.Helper()
		require.NoError(t, k8s.CreateOrUpdateCustomResourceDefinitionFromManifest(ctx, crdconfig.EmbedCnsVolumePolicySyncCRFile,
			crdconfig.EmbedCnsVolumePolicySyncCRFileName))
		require.NoError(t, k8s.CreateOrUpdateCustomResourceDefinitionFromManifest(ctx, crdconfig.EmbedCnsVolumePolicySyncItemCRFile,
			crdconfig.EmbedCnsVolumePolicySyncItemCRFileName))
	}
	install(t)
	scheme := testScheme(t)
	api, err := client.New(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)
	require.NoError(t, api.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-a"}}))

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
		crds, err := apiextensionsclient.NewForConfig(cfg)
		require.NoError(t, err)
		extensions := crds.ApiextensionsV1().CustomResourceDefinitions()
		before, err := extensions.Get(ctx, apis.CnsVolumePolicySyncItemPlural+"."+apis.GroupName,
			metav1.GetOptions{})
		require.NoError(t, err)
		// Restore the changed spec and status fields to their previous schema while creating a stored item.
		root := before.Spec.Versions[0].Schema.OpenAPIV3Schema
		specFields, statusFields := root.Properties["spec"].Properties, root.Properties["status"].Properties
		delete(specFields, "guestPVCUID")
		delete(statusFields, "guest")
		statusFields["hintWrittenTime"] = statusFields["guestRequestedTime"]
		delete(statusFields, "guestRequestedTime")
		root.XValidations = nil
		_, err = extensions.Update(ctx, before, metav1.UpdateOptions{})
		require.NoError(t, err)

		legacy := retirementItem(sweep, "legacy", policysyncv1alpha1.VolumeSyncStateSkipped)
		legacy.Status.Reason = policysyncv1alpha1.ReasonGuestClusterUnavailable
		require.NoError(t, controllerutil.SetControllerReference(sweep, legacy, scheme))
		require.NoError(t, api.Create(ctx, legacy))
		install(t)
		var got policysyncv1alpha1.CnsVolumePolicySyncItem
		require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(legacy), &got))
		assert.Equal(t, legacy.UID, got.UID)
		assert.Equal(t, legacy.Spec, got.Spec)
		assert.Equal(t, legacy.Status, got.Status)
		require.NoError(t, api.Delete(ctx, legacy))
	})

	awaiting := retirementItem(sweep, "awaiting", policysyncv1alpha1.VolumeSyncStateAwaitingGuest)
	awaiting.Spec.GuestCluster, awaiting.Spec.GuestClusterID, awaiting.Spec.GuestPVCUID = "guest", "cluster-uid", "guest-pvc-uid"
	awaiting.Status.GuestRequestedTime = &now
	prepared := policysyncv1alpha1.GuestSyncStatus{
		Phase: policysyncv1alpha1.GuestSyncPhasePrepared,
		PVUID: "pv-uid", PVCResourceVersion: "42", TargetVAC: "vac-b", TargetVACUID: "vac-uid",
		LastTransitionTime: now,
	}
	awaiting.Status.Guest = &prepared
	require.NoError(t, controllerutil.SetControllerReference(sweep, awaiting, scheme))

	t.Run("guest schema and atomic state writes", func(t *testing.T) {
		// An existing CRD can report Established while the API server is still
		// switching validation to the new schema.
		require.Eventually(t, func() bool {
			probe := awaiting.DeepCopy()
			return api.Create(ctx, probe, client.DryRunAll) == nil && probe.Status.Guest != nil
		}, 5*time.Second, 50*time.Millisecond)
		for _, tc := range []struct {
			name   string
			change func(*policysyncv1alpha1.CnsVolumePolicySyncItem)
		}{
			{"missing-guest-pvc-uid", func(item *policysyncv1alpha1.CnsVolumePolicySyncItem) { item.Spec.GuestPVCUID = "" }},
			{"missing-guest-request-time", func(item *policysyncv1alpha1.CnsVolumePolicySyncItem) { item.Status.GuestRequestedTime = nil }},
			{"missing-phase-time", func(item *policysyncv1alpha1.CnsVolumePolicySyncItem) {
				item.Status.Guest.LastTransitionTime = metav1.Time{}
			}},
			{"missing-pv-uid", func(item *policysyncv1alpha1.CnsVolumePolicySyncItem) { item.Status.Guest.PVUID = "" }},
			{"long-pvc-version", func(item *policysyncv1alpha1.CnsVolumePolicySyncItem) {
				item.Status.Guest.PVCResourceVersion = strings.Repeat("x", 65)
			}},
			{"reason-on-prepared", func(item *policysyncv1alpha1.CnsVolumePolicySyncItem) {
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

		require.NoError(t, api.Create(ctx, awaiting))
		require.NotNil(t, awaiting.Status.Guest, "guest fields were pruned")
		assert.True(t, equality.Semantic.DeepEqual(prepared, *awaiting.Status.Guest))
		original := awaiting.DeepCopy()
		awaiting.Spec.GuestPVCUID = "replacement"
		assert.True(t, apierrors.IsInvalid(api.Update(ctx, awaiting)))
		*awaiting = *original
		asUnstructured := &unstructured.Unstructured{}
		asUnstructured.SetGroupVersionKind(apis.SchemeGroupVersion.WithKind("CnsVolumePolicySyncItem"))
		asUnstructured.SetNamespace(awaiting.Namespace)
		asUnstructured.SetName(awaiting.Name)
		assert.True(t, apierrors.IsNotFound(api.SubResource("status").Get(ctx, awaiting, asUnstructured)))

		// An early failure can omit patch preconditions. Guest quota and API failures are valid reasons.
		for _, reason := range []string{policysyncv1alpha1.ReasonQuotaExceeded, policysyncv1alpha1.ReasonPatchFailed} {
			early := retirementItem(sweep, "early-"+strings.ToLower(reason), policysyncv1alpha1.VolumeSyncStateFailed)
			early.Status.Reason = reason
			early.Status.Guest = &policysyncv1alpha1.GuestSyncStatus{
				Phase: policysyncv1alpha1.GuestSyncPhaseFailed, Reason: reason, LastTransitionTime: now,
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

	t.Run("deletion event retires request and removes finalizer", func(t *testing.T) {
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: server.Options{BindAddress: "0"}})
		require.NoError(t, err)
		r := &Reconciler{client: mgr.GetClient(), apiReader: mgr.GetAPIReader()}
		reconciled := make(chan error, 1)
		require.NoError(t, ctrl.NewControllerManagedBy(mgr).
			For(sweep, builder.WithPredicates(sweepWatchPredicate())).Owns(awaiting).
			Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
				result, err := r.Reconcile(ctx, req)
				select {
				case reconciled <- err:
				default:
				}
				return result, err
			})))
		mgrCtx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- mgr.Start(mgrCtx) }()
		t.Cleanup(func() {
			cancel()
			assert.NoError(t, <-done)
		})
		select {
		case err := <-reconciled:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("manager did not reconcile the original sweep")
		}
		require.NoError(t, api.Delete(ctx, sweep, client.PropagationPolicy(metav1.DeletePropagationBackground)))
		require.Eventually(t, func() bool {
			return apierrors.IsNotFound(api.Get(ctx, client.ObjectKeyFromObject(sweep), &policysyncv1alpha1.CnsVolumePolicySync{}))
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
