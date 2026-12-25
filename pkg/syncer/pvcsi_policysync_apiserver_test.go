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
	"encoding/pem"
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	registration "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientset "k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	apis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	policy "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	crdconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/config"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/runtimeconfig"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/admissionhandler"
	cns "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

// Use two namespaces on an isolated API server. The guest's Supervisor client
// only has the provider grants. The webhook has an independent live reader.
func TestGuestPolicySyncAPIServer(t *testing.T) {
	bin := os.Getenv("KUBEBUILDER_ASSETS")
	if bin == "" {
		t.Skip("set KUBEBUILDER_ASSETS to run a local API server")
	}
	const dir = "../apis/cnsoperator/config/"
	env := &envtest.Environment{BinaryAssetsDirectory: bin, UseExistingCluster: new(bool), ErrorIfCRDPathMissing: true,
		CRDDirectoryPaths: []string{dir + crdconfig.EmbedCnsVolumePolicySyncItemCRFileName,
			dir + crdconfig.EmbedCnsVolumePolicySyncCRFileName}}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, env.Stop()) })
	ctx := t.Context()
	f := newGuestPolicySyncFixture(t)
	core, err := clientset.NewForConfig(cfg)
	require.NoError(t, err)
	served, err := guestPolicySyncVACServed(ctx, core)
	require.NoError(t, err)
	require.True(t, served)
	for _, ns := range []string{f.backing.Namespace, f.pvc.Namespace} {
		_, err := core.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	api, err := k8s.NewClientForGroup(ctx, cfg, apis.GroupName)
	require.NoError(t, err)
	f.cns = api.(client.WithWatch)
	f.installGuestPolicyAccess(t, cfg, core)
	f.w.guest = core
	f.w.patchPVC = guestPVCPatchOnce(core.CoreV1().RESTClient())
	f.createGuestPolicyVolumes(t, core)
	testGuestPolicyAdmissionDenial(t, core, f.pvc)

	sweep := &policy.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "sweep", Finalizers: []string{cns.CNSVolumePolicySyncFinalizer}},
		Spec:       policy.CnsVolumePolicySyncSpec{AllVolumes: true},
	}
	require.NoError(t, api.Create(ctx, sweep))
	sweep.Status.Phase = policy.SyncPhaseModifying
	sweep.Status.Conditions = []metav1.Condition{{Type: policy.ConditionScanComplete, Status: metav1.ConditionTrue,
		Reason: policy.ReasonScanned, LastTransitionTime: metav1.Now()}}
	require.NoError(t, api.Status().Update(ctx, sweep))
	item := f.item.DeepCopy()
	item.UID = ""
	item.ResourceVersion = ""
	item.OwnerReferences[0].UID = sweep.UID
	item.Spec.SyncUID = string(sweep.UID)
	item.Labels[policy.LabelSyncUID] = item.Spec.SyncUID
	item.Spec.GuestPVCUID = string(f.pvc.UID)
	item.Spec.PVCUID = string(f.backing.UID)
	item.Name = policy.ItemName(item.Spec.SyncUID, item.Spec.PVCUID)
	// A neighboring cluster shares the namespace but its request must stay untouched.
	other := item.DeepCopy()
	other.Spec.GuestCluster = "neighbor"
	other.Spec.GuestClusterID = "neighbor-id"
	other.Spec.PVCUID = "other-uid"
	other.Name = policy.ItemName(other.Spec.SyncUID, other.Spec.PVCUID)
	other.Labels[policy.LabelGuestCluster] = other.Spec.GuestCluster
	require.NoError(t, api.Create(ctx, other))
	item.Status.State = policy.VolumeSyncStatePlanned
	require.NoError(t, api.Create(ctx, item))
	f.key = guestItemKey{client.ObjectKeyFromObject(item), item.UID}
	// Wait for both RBAC and webhook registration before issuing work.
	require.Eventually(t, func() bool {
		err := f.w.items.Patch(ctx, item.DeepCopy(), client.RawPatch(types.MergePatchType,
			[]byte(`{"metadata":{"labels":{"forbidden":"change"}}}`)), client.DryRunAll)
		return apierrors.IsForbidden(err) && strings.Contains(err.Error(), "only change status.guest")
	}, 10*time.Second, 100*time.Millisecond)
	require.True(t, apierrors.IsForbidden(f.w.items.Get(ctx, client.ObjectKeyFromObject(sweep),
		&policy.CnsVolumePolicySync{})))

	// Verify both preconditions independently with the real merge patch path.
	for _, stale := range []struct {
		uid     types.UID
		version string
	}{
		{f.pvc.UID, "1"}, {"replacement", f.pvc.ResourceVersion},
	} {
		patch := fmt.Sprintf(`{"metadata":{"uid":%q,"resourceVersion":%q,"annotations":{"unexpected":"yes"}}}`,
			stale.uid, stale.version)
		_, err := f.w.patchPVC(ctx, f.pvc, []byte(patch))
		require.True(t, apierrors.IsConflict(err) || apierrors.IsInvalid(err), "%v", err)
	}
	shared, start := f.sharedInformers(t)
	start()
	require.Eventually(t, shared.GetPVInformer().HasSynced, 5*time.Second, 10*time.Millisecond)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- f.w.run(runCtx, shared) }()
	stop := sync.OnceFunc(func() { cancel(); assert.NoError(t, <-done) })
	defer stop()
	item.Status.State = policy.VolumeSyncStateAwaitingGuest
	require.NoError(t, api.Update(ctx, item))
	f.waitPhase(t, policy.GuestSyncPhaseApplied)
	err = f.w.fail(ctx, item, policy.ReasonGuestOptedOut, "stale item version")
	require.True(t, apierrors.IsConflict(err), "%v", err)
	claims := core.CoreV1().PersistentVolumeClaims(f.pvc.Namespace)
	pvc, err := claims.Get(ctx, f.pvc.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, policySyncTestGuestVAC, ptr.Deref(pvc.Spec.VolumeAttributesClassName, ""))
	require.Equal(t, sweep.Name, pvc.Annotations[common.AnnVolumePolicySync])
	require.NotContains(t, pvc.Annotations, "unexpected")
	pvc.Status.ModifyVolumeStatus = &corev1.ModifyVolumeStatus{TargetVolumeAttributesClassName: policySyncTestGuestVAC,
		Status: corev1.PersistentVolumeClaimModifyVolumeInfeasible}
	_, err = claims.UpdateStatus(ctx, pvc, metav1.UpdateOptions{})
	require.NoError(t, err)
	f.waitPhase(t, policy.GuestSyncPhaseFailed)
	stop()
	require.Equal(t, policy.ReasonInfeasible, string(f.live(t).Status.Guest.Reason))
	require.NoError(t, api.Get(ctx, client.ObjectKeyFromObject(other), other))
	require.Nil(t, other.Status.Guest)
	_, indexed, err := f.w.itemIndexer.GetByKey(client.ObjectKeyFromObject(other).String())
	require.NoError(t, err)
	require.False(t, indexed)

	t.Run("guest ownership across reload", func(t *testing.T) {
		f.testGuestOwnershipReload(t, cfg, core)
	})
}

func (f *guestPolicySyncFixture) testGuestOwnershipReload(t *testing.T, cfg *rest.Config, core clientset.Interface) {
	ctx := t.Context()
	s := newGuestNFSTestSyncer(t, []*corev1.PersistentVolume{f.pv}, []*corev1.PersistentVolumeClaim{f.pvc}, nil)
	s.coCommonInterface = newTestCOInterface(t, nil)
	require.NoError(t, s.coCommonInterface.EnableFSS(ctx, common.ImprovedVolumeVisibility))
	require.NoError(t, s.coCommonInterface.EnableFSS(ctx, common.SVPVCSnapshotProtectionFinalizer))
	require.NoError(t, s.coCommonInterface.EnableFSS(ctx, common.SVPVCSnapshotFinalizerClusterDeletionCleanup))
	gc := cnsconfig.GCConfig{TanzuKubernetesClusterName: "vks", TanzuKubernetesClusterUID: "old-uid",
		ClusterDistribution: "TKGService"}
	oldCore := kubefake.NewClientset(f.backing)
	old := &guestSupervisor{core: oldCore, namespace: f.backing.Namespace, restConfig: cfg}
	s.replaceGuestSupervisorClients(&cnsconfig.Config{GC: gc}, old)
	next := &guestSupervisor{core: core, namespace: f.backing.Namespace, restConfig: cfg}
	gc.TanzuKubernetesClusterUID = "new-uid"
	// Change identity during the GET. Both generations can patch the same live PVC.
	oldCore.PrependReactor("get", "persistentvolumeclaims", func(k8stesting.Action) (bool, runtime.Object, error) {
		defer runtimeconfig.LockReload()()
		s.replaceGuestSupervisorClients(&cnsconfig.Config{GC: gc}, next)
		return false, nil, nil
	})
	claims := core.CoreV1().PersistentVolumeClaims(f.backing.Namespace)
	require.NoError(t, setGuestClusterDetailsOnSupervisorPVC(ctx, s, old))
	require.Same(t, next, s.guestSupervisor)
	pvc, err := claims.Get(ctx, f.backing.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.NotContains(t, pvc.Labels, "vks/TKGService")
	require.NotContains(t, pvc.Annotations, common.AnnKeyGuestClusterPvc)
	require.Contains(t, pvc.Finalizers, cns.CNSVolumeFinalizer)

	for range 2 {
		require.NoError(t, setGuestClusterDetailsOnSupervisorPVC(ctx, s, next))
		pvc, err = claims.Get(ctx, f.backing.Name, metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, "new-uid", pvc.Labels["vks/TKGService"])
		var annotation map[string]string
		require.NoError(t, json.Unmarshal([]byte(pvc.Annotations[common.AnnKeyGuestClusterPvc]), &annotation))
		require.Equal(t, "new-uid", annotation[common.GuestClusterAnnotKeyClusterID])
	}

	// A delayed read from the current client must not overwrite a newer PVC.
	stale := &guestSupervisor{core: kubefake.NewClientset(f.backing), namespace: f.backing.Namespace, restConfig: cfg}
	gc.TanzuKubernetesClusterUID = "stale-uid"
	s.replaceGuestSupervisorClients(&cnsconfig.Config{GC: gc}, stale)
	require.NoError(t, setGuestClusterDetailsOnSupervisorPVC(ctx, s, stale))
	after, err := claims.Get(ctx, f.backing.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, pvc.ResourceVersion, after.ResourceVersion)
}

// Check the error as serialized by the API server and decoded by client-go.
// A dry run keeps the live claim and its original resource version unchanged.
func testGuestPolicyAdmissionDenial(t *testing.T, core clientset.Interface, pvc *corev1.PersistentVolumeClaim) {
	t.Helper()
	api := core.AdmissionregistrationV1()
	ctx := t.Context()
	rule := registration.NamedRuleWithOperations{RuleWithOperations: registration.RuleWithOperations{
		Operations: []registration.OperationType{registration.Update},
		Rule: registration.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"},
			Resources: []string{"persistentvolumeclaims"}},
	}}
	vap, err := api.ValidatingAdmissionPolicies().Create(ctx, &registration.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "deny-test-vac"},
		Spec: registration.ValidatingAdmissionPolicySpec{
			MatchConstraints: &registration.MatchResources{ResourceRules: []registration.NamedRuleWithOperations{rule}},
			Validations: []registration.Validation{{
				Expression: `!has(object.spec.volumeAttributesClassName) || object.spec.volumeAttributesClassName != 'blocked'`,
				Message:    "VAC change prohibited",
			}},
		},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = api.ValidatingAdmissionPolicyBindings().Create(ctx, &registration.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: vap.Name},
		Spec: registration.ValidatingAdmissionPolicyBindingSpec{PolicyName: vap.Name,
			ValidationActions: []registration.ValidationAction{registration.Deny}},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, err := core.CoreV1().PersistentVolumeClaims(pvc.Namespace).Patch(ctx, pvc.Name, types.MergePatchType,
			[]byte(`{"spec":{"volumeAttributesClassName":"blocked"}}`), metav1.PatchOptions{DryRun: []string{metav1.DryRunAll}})
		return err != nil && strings.Contains(err.Error(), "VAC change prohibited") && guestWebhookDenied(err)
	}, 10*time.Second, 100*time.Millisecond)
}

func (f *guestPolicySyncFixture) installGuestPolicyAccess(t *testing.T, cfg *rest.Config, core clientset.Interface) {
	t.Helper()
	ctx := t.Context()
	ns := f.backing.Namespace
	role := &rbac.Role{ObjectMeta: metav1.ObjectMeta{Name: "provider", Namespace: ns}, Rules: []rbac.PolicyRule{
		{APIGroups: []string{apis.GroupName}, Resources: []string{apis.CnsVolumePolicySyncItemPlural},
			Verbs: []string{"get", "list", "watch", "patch"}},
		{APIGroups: []string{""}, Resources: []string{"persistentvolumeclaims"}, Verbs: []string{"get"}},
	}}
	_, err := core.RbacV1().Roles(ns).Create(ctx, role, metav1.CreateOptions{})
	require.NoError(t, err)
	name := f.w.clusterName + "-pvcsi"
	_, err = core.RbacV1().RoleBindings(ns).Create(ctx, &rbac.RoleBinding{
		ObjectMeta: role.ObjectMeta, RoleRef: rbac.RoleRef{APIGroup: rbac.GroupName, Kind: "Role", Name: role.Name},
		Subjects: []rbac.Subject{{Kind: "ServiceAccount", Name: name, Namespace: ns}},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	provider := rest.CopyConfig(cfg)
	provider.Impersonate.UserName = "system:serviceaccount:" + ns + ":" + name
	api, err := k8s.NewClientForGroup(ctx, provider, apis.GroupName)
	require.NoError(t, err)
	f.w.items = api.(client.WithWatch)
	f.w.supervisor, err = clientset.NewForConfig(provider)
	require.NoError(t, err)

	server := httptest.NewTLSServer(&admission.Webhook{Handler: admission.HandlerFunc(
		func(ctx context.Context, req admission.Request) admission.Response {
			return admissionhandler.ValidatePolicySyncItem(ctx, f.cns, req)
		})})
	t.Cleanup(server.Close)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	_, err = core.AdmissionregistrationV1().ValidatingWebhookConfigurations().Create(ctx,
		&registration.ValidatingWebhookConfiguration{ObjectMeta: metav1.ObjectMeta{Name: "policy.test"},
			Webhooks: []registration.ValidatingWebhook{{
				Name: "items.policy.test", SideEffects: ptr.To(registration.SideEffectClassNone),
				FailurePolicy: ptr.To(registration.Fail), AdmissionReviewVersions: []string{"v1"},
				ClientConfig: registration.WebhookClientConfig{URL: &server.URL, CABundle: ca},
				Rules: []registration.RuleWithOperations{{Operations: []registration.OperationType{registration.Update},
					Rule: registration.Rule{APIGroups: []string{apis.GroupName}, APIVersions: []string{apis.Version},
						Resources: []string{apis.CnsVolumePolicySyncItemPlural}}}},
			}}}, metav1.CreateOptions{})
	require.NoError(t, err)
}

func (f *guestPolicySyncFixture) createGuestPolicyVolumes(t *testing.T, core clientset.Interface) {
	t.Helper()
	ctx := t.Context()
	for name, sv := range map[string]string{policySyncTestOldVAC: "old", policySyncTestGuestVAC: "new"} {
		vac := testPolicySyncVAC(name, sv)
		vac.UID = ""
		_, err := core.StorageV1().VolumeAttributesClasses().Create(ctx, vac, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	modes := []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	size := corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}
	bound := func(pvc *corev1.PersistentVolumeClaim) *corev1.PersistentVolumeClaim {
		claims := core.CoreV1().PersistentVolumeClaims(pvc.Namespace)
		pvc.UID = ""
		pvc.ResourceVersion = ""
		pvc.Spec.AccessModes = modes
		pvc.Spec.Resources.Requests = size
		live, err := claims.Create(ctx, pvc, metav1.CreateOptions{})
		require.NoError(t, err)
		live.Status = pvc.Status
		live, err = claims.UpdateStatus(ctx, live, metav1.UpdateOptions{})
		require.NoError(t, err)
		return live
	}
	f.backing = bound(f.backing)
	f.pvc = bound(f.pvc)
	pv := f.pv.DeepCopy()
	pv.UID = ""
	pv.ResourceVersion = ""
	pv.Spec.ClaimRef.UID = f.pvc.UID
	pv.Spec.AccessModes = modes
	pv.Spec.Capacity = size
	live, err := core.CoreV1().PersistentVolumes().Create(ctx, pv, metav1.CreateOptions{})
	require.NoError(t, err)
	live.Status.Phase = corev1.VolumeBound
	_, err = core.CoreV1().PersistentVolumes().UpdateStatus(ctx, live, metav1.UpdateOptions{})
	require.NoError(t, err)
}
