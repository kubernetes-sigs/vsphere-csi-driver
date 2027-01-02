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

package admissionhandler

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	apis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	policy "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	crdconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/internal/policysynctest"
)

const policyWebhookUser = "system:serviceaccount:vmware-system-csi:vsphere-csi-webhook"

// Exercise the production routes and reader selection with the webhook's actual RBAC.
// The cached client cannot list or watch parent sweeps.
func startPolicyWebhooks(t *testing.T, env *envtest.Environment) func() {
	t.Helper()
	cfg := rest.CopyConfig(env.Config)
	cfg.Impersonate.UserName = policyWebhookUser
	scheme, err := supervisorWebhookScheme(true)
	require.NoError(t, err)
	opts := env.WebhookInstallOptions
	mgr, err := manager.New(cfg, manager.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		WebhookServer: webhook.NewServer(webhook.Options{
			Host: opts.LocalServingHost, Port: opts.LocalServingPort, CertDir: opts.LocalServingCertDir,
		}),
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	registerSupervisorWebhooks(ctx, mgr, nil, vsphereClusterCache{})
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	stop := sync.OnceFunc(func() {
		cancel()
		assert.NoError(t, <-done)
	})
	t.Cleanup(stop)
	return stop
}

func installPolicyTestRBAC(t *testing.T, admin client.Client, m *policyManifest) {
	t.Helper()
	ctx := t.Context()
	for _, obj := range []client.Object{&m.role, &m.controllerRole, &m.controllerBinding, &m.admin} {
		require.NoError(t, admin.Create(ctx, obj))
	}
	require.NoError(t, admin.Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "test-vi-admin"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: m.admin.Name},
		Subjects:   []rbacv1.Subject{{Kind: "User", APIGroup: rbacv1.GroupName, Name: "test-vi-admin"}},
	}))
	require.NoError(t, admin.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}}))

	// Grant even the out-of-namespace guest patch access in this fixture so only
	// admission can distinguish the three guests. No guest can read the parent.
	role := &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: "item-writer", Namespace: "team-a"},
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{apis.GroupName}, Resources: []string{apis.CnsVolumePolicySyncItemPlural},
			Verbs: []string{"get", "list", "watch", "patch"},
		}},
	}
	require.NoError(t, admin.Create(ctx, role))
	require.NoError(t, admin.Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: role.Name, Namespace: role.Namespace},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: role.Name},
		Subjects: []rbacv1.Subject{
			{Kind: "ServiceAccount", Name: "prod-pvcsi", Namespace: "team-a"},
			{Kind: "ServiceAccount", Name: "other-pvcsi", Namespace: "team-a"},
			{Kind: "ServiceAccount", Name: "prod-pvcsi", Namespace: "team-b"},
		},
	}))
}

func TestPolicySyncAPIServer(t *testing.T) {
	bin := os.Getenv("KUBEBUILDER_ASSETS")
	if bin == "" {
		t.Skip("set KUBEBUILDER_ASSETS to run with a local kube-apiserver and etcd")
	}
	setPolicyTestFeatureGates(t)
	const crdDir = "../../apis/cnsoperator/config/"
	env := &envtest.Environment{
		BinaryAssetsDirectory: bin, UseExistingCluster: new(bool), ErrorIfCRDPathMissing: true,
		WebhookInstallOptions: envtest.WebhookInstallOptions{
			LocalServingHost: "127.0.0.1",
		},
		CRDDirectoryPaths: []string{
			crdDir + crdconfig.EmbedCnsVolumePolicySyncCRFileName,
			crdDir + crdconfig.EmbedCnsVolumePolicySyncItemCRFileName,
		},
	}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, env.Stop()) })
	m := readPolicyManifest(t, policysynctest.ServerManifest(t, cfg, "../../.."))
	opts := &env.WebhookInstallOptions
	opts.ValidatingWebhooks = []*admissionregistrationv1.ValidatingWebhookConfiguration{&m.config}
	opts.MutatingWebhooks = []*admissionregistrationv1.MutatingWebhookConfiguration{&m.mutation}
	require.NoError(t, opts.ModifyWebhookDefinitions())
	require.NoError(t, opts.Install(cfg))
	ctx := t.Context()
	scheme, err := supervisorWebhookScheme(false)
	require.NoError(t, err)
	as := func(user string) client.Client {
		config := rest.CopyConfig(cfg)
		config.Impersonate.UserName = user
		c, err := client.New(config, client.Options{Scheme: scheme})
		require.NoError(t, err)
		return c
	}
	admin := as("")
	owner := as(policyOwner)
	other := as("system:serviceaccount:team-a:other-pvcsi")
	controller := as(policyController)
	crossNamespace := as("system:serviceaccount:team-b:prod-pvcsi")
	viAdmin := as("test-vi-admin")
	installPolicyTestRBAC(t, admin, &m)
	stopWebhooks := startPolicyWebhooks(t, env)

	createSweep := func() *policy.CnsVolumePolicySync {
		sweep := policySweep()
		sweep.UID = ""
		status := sweep.Status
		require.NoError(t, admin.Create(ctx, sweep))
		sweep.Status = status
		require.NoError(t, admin.Status().Update(ctx, sweep))
		return sweep
	}
	sweep := createSweep()
	item := policyItem(sweep)
	require.NoError(t, admin.Create(ctx, item))
	err = owner.Get(ctx, client.ObjectKeyFromObject(sweep), &policy.CnsVolumePolicySync{})
	require.True(t, apierrors.IsForbidden(err), "guest sweep read returned %v", err)

	patch := func(c client.Client, base, next *policy.CnsVolumePolicySyncItem, opts ...client.PatchOption) error {
		diff := client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})
		return c.Patch(ctx, next, diff, opts...)
	}
	// Wait for both the role binding and webhook configuration to propagate.
	prepared := item.DeepCopy()
	prepared.Status.Guest = policyGuest(policy.GuestSyncPhasePrepared)
	require.Eventually(t, func() bool {
		err := patch(other, item, prepared.DeepCopy(), client.DryRunAll)
		return err != nil && strings.Contains(err.Error(), "pvCSI does not own")
	}, 10*time.Second, 100*time.Millisecond)
	require.ErrorContains(t, patch(crossNamespace, item, prepared.DeepCopy()), "pvCSI does not own")
	require.Eventually(t, func() bool {
		return viAdmin.Get(ctx, client.ObjectKeyFromObject(item), &policy.CnsVolumePolicySyncItem{}) == nil
	}, 10*time.Second, 100*time.Millisecond)
	require.True(t, apierrors.IsForbidden(patch(viAdmin, item, prepared.DeepCopy())))
	require.True(t, apierrors.IsForbidden(owner.Update(ctx, prepared.DeepCopy())))
	mixed := prepared.DeepCopy()
	mixed.Labels["extra"] = "forbidden"
	require.ErrorContains(t, patch(owner, item, mixed), "only change status.guest")
	// Without the webhook's own cluster role binding, even the owner must fail closed.
	err = patch(owner, item, prepared.DeepCopy())
	require.ErrorContains(t, err, "unable to verify policy sync authorization")
	require.NotContains(t, err.Error(), policyWebhookUser)
	require.NotContains(t, err.Error(), "cannot get resource")

	claim := restorePolicyTestPVC(t, admin, item.Namespace)

	require.NoError(t, admin.Create(ctx, &m.binding))
	require.Eventually(t, func() bool {
		return patch(owner, item, prepared.DeepCopy(), client.DryRunAll) == nil
	}, 10*time.Second, 100*time.Millisecond)
	require.NoError(t, patch(owner, item, prepared, client.FieldOwner("prod-pvcsi")))
	require.Equal(t, item.Generation+1, prepared.Generation)
	require.NotEqual(t, item.ManagedFields, prepared.ManagedFields)
	checkPolicyPatchFormats(t, owner, prepared)

	// A request missing the Supervisor tracking label cannot authorize preparation.
	unindexed := policyItem(sweep)
	unindexed.Spec.PVCUID = "unindexed"
	unindexed.Name = policy.ItemName(unindexed.Spec.SyncUID, unindexed.Spec.PVCUID)
	delete(unindexed.Labels, policy.LabelSyncUID)
	require.NoError(t, admin.Create(ctx, unindexed))
	unindexedNext := unindexed.DeepCopy()
	unindexedNext.Status.Guest = policyGuest(policy.GuestSyncPhasePrepared)
	require.ErrorContains(t, patch(owner, unindexed, unindexedNext), "labels do not match")
	require.NoError(t, admin.Delete(ctx, unindexed))

	// InProgress is observation only, even if a malformed controller update
	// put the item in this state before Applied.
	inProgress := prepared.DeepCopy()
	inProgress.Status.State = policy.VolumeSyncStateInProgress
	inProgress.Labels[policy.LabelState] = string(policy.VolumeSyncStateInProgress)
	require.NoError(t, patch(controller, prepared, inProgress))
	earlyApplied := inProgress.DeepCopy()
	earlyApplied.Status.Guest.Phase = policy.GuestSyncPhaseApplied
	require.ErrorContains(t, patch(owner, inProgress, earlyApplied), "invalid status.guest transition")
	// Restore the fixture to the valid state for the remaining lifecycle.
	awaiting := inProgress.DeepCopy()
	awaiting.Status.State = policy.VolumeSyncStateAwaitingGuest
	awaiting.Labels[policy.LabelState] = string(policy.VolumeSyncStateAwaitingGuest)
	require.NoError(t, patch(controller, inProgress, awaiting))
	prepared = awaiting

	// A competing controller update must force a fresh read before Applied.
	updated := prepared.DeepCopy()
	updated.Status.GuestPVCName = "data"
	require.NoError(t, patch(controller, prepared, updated))
	stale := prepared.DeepCopy()
	stale.Status.Guest.Phase = policy.GuestSyncPhaseApplied
	err = patch(owner, prepared, stale)
	require.True(t, apierrors.IsConflict(err), "stale patch returned %v", err)
	applied := updated.DeepCopy()
	applied.Status.Guest.Phase = policy.GuestSyncPhaseApplied
	require.NoError(t, patch(owner, updated, applied))
	require.Equal(t, "data", applied.Status.GuestPVCName)

	// A late failure remains legal after the controller observes Applied.
	tracking := applied.DeepCopy()
	tracking.Status.State = policy.VolumeSyncStateInProgress
	tracking.Labels[policy.LabelState] = string(tracking.Status.State)
	require.NoError(t, controller.Update(ctx, tracking))
	failed := tracking.DeepCopy()
	failed.Status.Guest = policyGuest(policy.GuestSyncPhaseFailed)
	preflight := failed.DeepCopy()
	preflight.Status.Guest.Reason = policy.ReasonGuestOptedOut
	require.ErrorContains(t, patch(owner, tracking, preflight), "invalid status.guest transition")
	require.NoError(t, patch(owner, tracking, failed))
	require.Equal(t, policy.GuestSyncPhaseFailed, failed.Status.Guest.Phase)

	// Keep a second request active across deletion and same-name recreation.
	pending := policyItem(sweep)
	pending.Spec.PVCUID = "second-claim"
	pending.Name = policy.ItemName(pending.Spec.SyncUID, pending.Spec.PVCUID)
	require.NoError(t, admin.Create(ctx, pending))
	response := pending.DeepCopy()
	response.Status.Guest = policyGuest(policy.GuestSyncPhasePrepared)
	require.NoError(t, admin.Delete(ctx, sweep))
	require.ErrorContains(t, patch(owner, pending, response.DeepCopy()), "no longer authorizing")
	key := client.ObjectKeyFromObject(sweep)
	require.NoError(t, admin.Get(ctx, key, sweep))
	sweep.Finalizers = nil
	require.NoError(t, admin.Update(ctx, sweep))
	require.Eventually(t, func() bool {
		return apierrors.IsNotFound(admin.Get(ctx, key, &policy.CnsVolumePolicySync{}))
	}, 5*time.Second, 100*time.Millisecond)
	require.ErrorContains(t, patch(owner, pending, response.DeepCopy()), "no longer exists")
	replacement := createSweep()
	require.NotEqual(t, sweep.UID, replacement.UID)
	require.ErrorContains(t, patch(owner, pending, response), "no longer authorizing")

	// A deleting sweep must be able to withdraw even a persisted Prepared request
	// while guest writes fail closed. The exception must never extend to PVCs.
	active := policyItem(replacement)
	require.NoError(t, admin.Create(ctx, active))
	waiting := active.DeepCopy()
	waiting.Status.Guest = policyGuest(policy.GuestSyncPhasePrepared)
	require.NoError(t, patch(owner, active, waiting))
	require.NoError(t, admin.Delete(ctx, replacement))
	stopWebhooks()
	late := waiting.DeepCopy()
	late.Status.Guest.Phase = policy.GuestSyncPhaseApplied
	require.ErrorContains(t, patch(owner, waiting, late), "failed calling webhook")
	retired := waiting.DeepCopy()
	retired.Status.State = policy.VolumeSyncStateUnresolved
	retired.Labels[policy.LabelState] = string(retired.Status.State)
	retired.Status.Reason = policy.ReasonSweepAborted
	require.NoError(t, controller.Update(ctx, retired))
	live := &policy.CnsVolumePolicySyncItem{}
	require.NoError(t, owner.Get(ctx, client.ObjectKeyFromObject(waiting), live))
	require.Equal(t, policy.VolumeSyncStateUnresolved, live.Status.State)
	require.Equal(t, waiting.Status.Guest, live.Status.Guest)

	pvcUpdate := claim.DeepCopy()
	pvcUpdate.Labels["outage"] = "true"
	require.ErrorContains(t, admin.Update(ctx, pvcUpdate), "failed calling webhook")
	require.ErrorContains(t, controller.Update(ctx, pvcUpdate), "failed calling webhook")
	claim.Status.Phase = corev1.ClaimPending
	require.NoError(t, admin.Status().Update(ctx, claim))
}

// Exercise both PVC admission routes while the webhook cannot read the parent.
func restorePolicyTestPVC(t *testing.T, admin client.Client, namespace string) *corev1.PersistentVolumeClaim {
	t.Helper()
	ctx := t.Context()
	claim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: "restored", Namespace: namespace,
			Annotations: map[string]string{
				"cns.vmware.com/policy-sync-target":       "historical",
				"cns.vmware.com/policy-sync-guest-intent": "historical",
				"cns.vmware.com/policy-sync-result":       "historical",
				"cns.vmware.com/volume-policy-synced-by":  "old-sweep",
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			},
		},
	}
	// A linked clone without a snapshot proves the mutation route is active.
	probe := claim.DeepCopy()
	probe.Annotations[common.AnnKeyLinkedClone] = "true"
	require.Eventually(t, func() bool {
		err := admin.Create(ctx, probe.DeepCopy(), client.DryRunAll)
		return err != nil && strings.Contains(err.Error(), "does not have a volumesnapshot data source")
	}, 10*time.Second, 100*time.Millisecond)
	original := claim.DeepCopy()
	require.NoError(t, admin.Create(ctx, claim))
	require.Subset(t, claim.Annotations, original.Annotations)
	claim.Labels = map[string]string{"restored": "true"}
	require.NoError(t, admin.Update(ctx, claim))
	require.NoError(t, admin.Delete(ctx, claim, client.DryRunAll))
	return claim
}

func setPolicyTestFeatureGates(t *testing.T) {
	t.Helper()
	// Isolate this test from feature-gate changes in other admission tests.
	origLinkedClone := featureIsLinkedCloneSupportEnabled
	origByok, origTKGSHa := featureGateByokEnabled, featureGateTKGSHaEnabled
	origVsanFileService, origSnapshot := featureIsVsanFileVolumeServiceEnabled, featureGateBlockVolumeSnapshotEnabled
	t.Cleanup(func() {
		featureIsLinkedCloneSupportEnabled = origLinkedClone
		featureGateByokEnabled, featureGateTKGSHaEnabled = origByok, origTKGSHa
		featureIsVsanFileVolumeServiceEnabled, featureGateBlockVolumeSnapshotEnabled = origVsanFileService, origSnapshot
	})
	featureGateByokEnabled, featureGateTKGSHaEnabled = false, false
	featureIsVsanFileVolumeServiceEnabled, featureGateBlockVolumeSnapshotEnabled = false, false
	featureIsLinkedCloneSupportEnabled = true
}

func checkPolicyPatchFormats(t *testing.T, owner client.Client, prepared *policy.CnsVolumePolicySyncItem) {
	t.Helper()
	ctx := t.Context()
	// Server-side apply is also a PATCH. A valid phase cannot carry a protected change.
	apply := jsonOf(t, map[string]any{
		"apiVersion": apis.SchemeGroupVersion.String(), "kind": policySyncItemKind,
		"metadata": map[string]any{
			"name": prepared.Name, "namespace": prepared.Namespace, "labels": map[string]string{"extra": "forbidden"},
		},
		"status": map[string]any{"guest": policyGuest(policy.GuestSyncPhaseApplied)},
	})
	require.ErrorContains(t, owner.Patch(ctx, prepared.DeepCopy(), client.RawPatch(types.ApplyPatchType, apply),
		client.FieldOwner("prod-pvcsi"), client.ForceOwnership), "only change status.guest")
	remove := client.RawPatch(types.JSONPatchType, []byte(`[{"op":"remove","path":"/status/guest"}]`))
	require.ErrorContains(t, owner.Patch(ctx, prepared.DeepCopy(), remove), "invalid status.guest transition")

	// The API server permits explicit managedFields resets. A reset must never
	// let a guest change a protected field value along with a valid response.
	resetAndEdit := jsonOf(t, map[string]any{
		"metadata": map[string]any{
			"resourceVersion": prepared.ResourceVersion,
			"managedFields":   []any{map[string]any{}},
			"labels":          map[string]string{"extra": "forbidden"},
		},
		"status": map[string]any{"guest": map[string]any{"phase": "Applied"}},
	})
	require.ErrorContains(t, owner.Patch(ctx, prepared.DeepCopy(),
		client.RawPatch(types.MergePatchType, resetAndEdit)), "only change status.guest")
}
