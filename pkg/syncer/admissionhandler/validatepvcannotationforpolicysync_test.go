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
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	jsonpatch "github.com/evanphx/json-patch/v5"
	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admission/v1"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
	"sigs.k8s.io/yaml"

	cnsoperator "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	policysync "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

func TestSupervisorPVCPolicySyncRestore(t *testing.T) {
	vac := "target-vac"
	clean := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "tenant",
			Name:        "claim",
			Labels:      map[string]string{"app": "db"},
			Annotations: map[string]string{"example.com/keep": "value"},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:               []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			VolumeAttributesClassName: &vac,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			},
		},
	}
	swept := clean.DeepCopy()
	swept.Annotations[common.AnnVolumePolicySync] = "sweep"
	swept.Annotations[common.AnnVolumePolicySyncUID] = "sweep-uid"
	exported := swept.DeepCopy()
	exported.Annotations[common.AnnPolicySyncTarget] = "hint"
	exported.Annotations[common.AnnPolicySyncResult] = ""
	exported.Labels[common.LabelPolicySyncPending] = "true"
	withIntent := exported.DeepCopy()
	withIntent.Annotations[common.AnnPolicySyncGuestIntent] = "intent"
	emptyIntent := clean.DeepCopy()
	emptyIntent.Annotations[common.AnnPolicySyncGuestIntent] = ""
	pending := clean.DeepCopy()
	pending.Labels[common.LabelPolicySyncPending] = ""

	const restoreUser = "system:serviceaccount:backup:restore-controller"
	for _, tt := range []struct {
		name, username string
		input, want    *corev1.PersistentVolumeClaim
	}{
		{"restore swept PVC", restoreUser, swept, clean},
		{"restore all reserved keys", restoreUser, withIntent, clean},
		{"restore empty guest intent alone", restoreUser, emptyIntent, clean},
		{"restore empty pending label alone", restoreUser, pending, clean},
		{"preserve controller metadata", supervisorCSIControllerUsername, exported, exported},
		{"leave clean PVC alone", restoreUser, clean, clean},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
				Kind:      metav1.GroupVersionKind{Version: "v1", Kind: "PersistentVolumeClaim"},
				Operation: admissionv1.Create,
				Namespace: tt.input.Namespace,
				Name:      tt.input.Name,
				UserInfo:  authv1.UserInfo{Username: tt.username},
			}}
			raw, err := json.Marshal(tt.input)
			require.NoError(t, err)
			req.Object.Raw = raw

			// Apply the mutator's actual JSON patch before validating the final PVC.
			mutator := &CSISupervisorMutationWebhook{}
			resp := mutator.Handle(t.Context(), req)
			require.True(t, resp.Allowed, "%+v", resp.Result)
			require.NoError(t, resp.Complete(req))
			if len(resp.Patch) > 0 {
				patch, err := jsonpatch.DecodePatch(resp.Patch)
				require.NoError(t, err)
				req.Object.Raw, err = patch.Apply(raw)
				require.NoError(t, err)
			}
			validated := (&CSISupervisorWebhook{}).Handle(t.Context(), req)
			require.True(t, validated.Allowed, "%+v", validated.Result)
			want, err := json.Marshal(tt.want)
			require.NoError(t, err)
			require.JSONEq(t, string(want), string(req.Object.Raw))
			repeated := mutator.Handle(t.Context(), req)
			require.True(t, repeated.Allowed, "%+v", repeated.Result)
			require.Empty(t, repeated.Patches)
		})
	}
}

func TestCSISupervisorWebhookPolicySync(t *testing.T) {
	const (
		pvcNamespace = "tenant"
		tenantUser   = "tenant-user"
		restoreUser  = "system:serviceaccount:backup:restore-controller"
		pvcsiUser    = "system:serviceaccount:tenant:cluster-pvcsi"
		controller   = "system:serviceaccount:vmware-system-csi:vsphere-csi-controller"
		plainPVC     = `{"metadata":{"namespace":"tenant","name":"claim","labels":{"app":"db"}},` +
			`"spec":{"accessModes":["ReadWriteOnce"],"resources":{"requests":{"storage":"1Gi"}},` +
			`"volumeAttributesClassName":"old-vac"}}`
		syncMetadata = `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-target":` +
			`"{\"version\":1,\"sweep\":\"sweep\",\"sweepUID\":\"uid\",\"targetVAC\":\"other\"}",` +
			`"cns.vmware.com/policy-sync-result":"result","cns.vmware.com/volume-policy-synced-by":"sweep",` +
			`"cns.vmware.com/volume-policy-synced-by-uid":"sweep-uid"},` +
			`"labels":{"cns.vmware.com/policy-sync-pending":"true"}}}`
		hintPatch    = `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-target":"new-hint"}}}`
		resultPatch  = `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-result":"applied"}}}`
		cleanupPatch = `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-target":null,` +
			`"cns.vmware.com/policy-sync-result":null},"labels":{"cns.vmware.com/policy-sync-pending":null}}}`
	)

	// Exercise the Supervisor's normal PVC validators as well as the policy sync check.
	snapshot, ha := featureGateBlockVolumeSnapshotEnabled, featureGateTKGSHaEnabled
	mutability, discovery := featureIsVACPolicyMutabilityEnabled, isVolumeAttributesClassServed
	t.Cleanup(func() {
		featureGateBlockVolumeSnapshotEnabled, featureGateTKGSHaEnabled = snapshot, ha
		featureIsVACPolicyMutabilityEnabled, isVolumeAttributesClassServed = mutability, discovery
	})
	featureGateBlockVolumeSnapshotEnabled, featureGateTKGSHaEnabled = true, true
	featureIsVACPolicyMutabilityEnabled = true
	pvcWithSyncMetadata, err := jsonpatch.MergePatch([]byte(plainPVC), []byte(syncMetadata))
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name         string
		username     string
		operation    admissionv1.Operation
		subresource  string
		existing     []byte
		patch        string
		deniedKey    string
		checkVAC     bool
		vacNotServed bool
	}{
		{
			name: "allow plain create", username: tenantUser, operation: admissionv1.Create, patch: "{}",
		},
		{
			name: "deny sweep attribution left after mutation", username: restoreUser, operation: admissionv1.Create,
			patch: `{"metadata":{"annotations":{"cns.vmware.com/volume-policy-synced-by":"sweep",` +
				`"cns.vmware.com/volume-policy-synced-by-uid":"sweep-uid"}}}`,
			deniedKey: common.AnnVolumePolicySync,
		},
		{
			name: "deny create with reserved empty value", username: tenantUser, operation: admissionv1.Create,
			patch:     `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-target":""}}}`,
			deniedKey: common.AnnPolicySyncTarget,
		},
		{
			name: "deny adding hint", username: pvcsiUser, patch: hintPatch, deniedKey: common.AnnPolicySyncTarget,
		},
		{
			name: "deny removing hint", username: pvcsiUser, existing: pvcWithSyncMetadata,
			patch:     `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-target":null}}}`,
			deniedKey: common.AnnPolicySyncTarget,
		},
		{
			name: "deny changing sweep attribution", username: tenantUser, existing: pvcWithSyncMetadata,
			patch:     `{"metadata":{"annotations":{"cns.vmware.com/volume-policy-synced-by":"other"}}}`,
			deniedKey: common.AnnVolumePolicySync,
		},
		{
			name: "deny adding a sweep UID", username: tenantUser,
			patch:     `{"metadata":{"annotations":{"cns.vmware.com/volume-policy-synced-by-uid":"other"}}}`,
			deniedKey: common.AnnVolumePolicySyncUID,
		},
		{
			name: "deny removing the sweep UID", username: tenantUser, existing: pvcWithSyncMetadata,
			patch:     `{"metadata":{"annotations":{"cns.vmware.com/volume-policy-synced-by-uid":null}}}`,
			deniedKey: common.AnnVolumePolicySyncUID,
		},
		{
			name: "deny removing pending label", username: pvcsiUser, existing: pvcWithSyncMetadata,
			patch:     `{"metadata":{"labels":{"cns.vmware.com/policy-sync-pending":null}}}`,
			deniedKey: common.LabelPolicySyncPending,
		},
		{
			name:     "deny hint from a different CSI service account",
			username: "system:serviceaccount:vmware-system-csi:vsphere-csi-webhook",
			patch:    hintPatch, deniedKey: common.AnnPolicySyncTarget,
		},
		{
			name: "allow controller sweep patch", username: controller, checkVAC: true,
			patch: `{"metadata":{"annotations":{"cns.vmware.com/volume-policy-synced-by":"sweep",` +
				`"cns.vmware.com/volume-policy-synced-by-uid":"sweep-uid"}},` +
				`"spec":{"volumeAttributesClassName":"target-vac"}}`,
		},
		{
			name: "allow controller cleanup", username: controller, existing: pvcWithSyncMetadata, patch: cleanupPatch,
		},
		{
			name: "deny uncorrelated result from same namespace pvCSI", username: pvcsiUser,
			existing: pvcWithSyncMetadata, patch: resultPatch, deniedKey: common.AnnPolicySyncResult,
		},
		{
			name: "deny result from another namespace", username: "system:serviceaccount:other:cluster-pvcsi",
			existing: pvcWithSyncMetadata, patch: resultPatch, deniedKey: common.AnnPolicySyncResult,
		},
		{
			name: "deny result from a regular service account", username: "system:serviceaccount:tenant:other",
			patch: resultPatch, deniedKey: common.AnnPolicySyncResult,
		},
		{
			name: "deny result from malformed service account name", username: "system:serviceaccount:tenant:a:b-pvcsi",
			patch: resultPatch, deniedKey: common.AnnPolicySyncResult,
		},
		{
			name: "allow pvCSI VAC-only merge patch with sync metadata", username: pvcsiUser, checkVAC: true,
			existing: pvcWithSyncMetadata, patch: `{"spec":{"volumeAttributesClassName":"target-vac"}}`,
		},
		{
			name: "deny pvCSI VAC change when API is not served", username: pvcsiUser,
			existing: pvcWithSyncMetadata, patch: `{"spec":{"volumeAttributesClassName":"target-vac"}}`,
			checkVAC: true, vacNotServed: true,
		},
		{
			name: "allow delete with policy sync metadata", username: tenantUser, operation: admissionv1.Delete,
			existing: pvcWithSyncMetadata,
		},
		{
			name: "deny hint before policy sync is enabled", username: tenantUser, patch: hintPatch,
			deniedKey: common.AnnPolicySyncTarget,
		},
		{
			name: "deny adding hint on the status subresource", username: tenantUser, subresource: "status",
			patch: hintPatch, deniedKey: common.AnnPolicySyncTarget,
		},
		{
			name: "deny removing pending label on the status subresource", username: tenantUser, subresource: "status",
			existing: pvcWithSyncMetadata, patch: `{"metadata":{"labels":{"cns.vmware.com/policy-sync-pending":null}}}`,
			deniedKey: common.LabelPolicySyncPending,
		},
		{
			name: "allow status-only update with policy sync metadata", username: tenantUser, subresource: "status",
			existing: pvcWithSyncMetadata, patch: `{"status":{"currentVolumeAttributesClassName":"target-vac"}}`,
		},
		{
			name: "allow resizer status update", username: controller, subresource: "status",
			existing: pvcWithSyncMetadata, patch: `{"status":{"currentVolumeAttributesClassName":"old-vac"}}`,
		},
	}

	webhook := &CSISupervisorWebhook{}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			operation := tt.operation
			if operation == "" {
				operation = admissionv1.Update
			}
			existing := tt.existing
			if existing == nil {
				existing = []byte(plainPVC)
			}
			req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
				Kind:        metav1.GroupVersionKind{Version: "v1", Kind: "PersistentVolumeClaim"},
				SubResource: tt.subresource,
				Namespace:   pvcNamespace,
				Name:        "claim",
				Operation:   operation,
				UserInfo:    authv1.UserInfo{Username: tt.username},
			}}
			if operation != admissionv1.Delete {
				obj, err := jsonpatch.MergePatch(existing, []byte(tt.patch))
				if err != nil {
					t.Fatal(err)
				}
				req.Object.Raw = obj
			}
			if operation != admissionv1.Create {
				req.OldObject.Raw = existing
			}
			checkedVAC := false
			isVolumeAttributesClassServed = func(context.Context) (bool, error) {
				checkedVAC = true
				return !tt.vacNotServed, nil
			}
			resp := webhook.Handle(context.Background(), req)
			require.Equal(t, tt.checkVAC, checkedVAC, "unexpected VAC discovery behavior")
			if tt.vacNotServed {
				require.False(t, resp.Allowed)
				require.NotNil(t, resp.Result)
				require.Equal(t, metav1.StatusReason(VACChangeAPINotServedErrorMessage), resp.Result.Reason)
				return
			}
			if tt.deniedKey == "" {
				if !resp.Allowed {
					t.Fatalf("expected PVC request to be allowed, got %+v", resp.Result)
				}
			} else if resp.Allowed || resp.Result == nil || !strings.Contains(resp.Result.Message, tt.deniedKey) {
				t.Fatalf("expected denial for metadata key %q, got %+v", tt.deniedKey, resp.AdmissionResponse)
			}
		})
	}
}

func TestSupervisorPVCPolicySyncWebhookManifest(t *testing.T) {
	scope := admissionregistrationv1.NamespacedScope
	statusRule := admissionregistrationv1.RuleWithOperations{
		Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Update},
		Rule: admissionregistrationv1.Rule{
			APIGroups:   []string{""},
			APIVersions: []string{"v1"},
			Resources:   []string{"persistentvolumeclaims/status"},
			Scope:       &scope,
		},
	}
	for _, version := range []string{"1.34", "1.35", "1.36"} {
		t.Run(version, func(t *testing.T) {
			manifest := filepath.Join("../../../manifests/supervisorcluster", version, "cns-csi.yaml")
			raw, err := os.ReadFile(manifest)
			require.NoError(t, err)

			foundHook, foundRole := false, false
			for _, doc := range yamlDocumentSeparator.Split(string(raw), -1) {
				var meta metav1.TypeMeta
				require.NoError(t, yaml.Unmarshal([]byte(doc), &meta))
				if meta.Kind == "ClusterRole" {
					var role rbacv1.ClusterRole
					require.NoError(t, yaml.Unmarshal([]byte(doc), &role))
					if role.Name == "vsphere-csi-webhook-cluster-role" {
						require.Contains(t, role.Rules, rbacv1.PolicyRule{APIGroups: []string{"cns.vmware.com"},
							Resources: []string{"cnsvolumepolicysyncs", "cnsvolumepolicysyncitems"}, Verbs: []string{"get"}})
						foundRole = true
					}
				}
				if meta.Kind != "ValidatingWebhookConfiguration" {
					continue
				}
				var config admissionregistrationv1.ValidatingWebhookConfiguration
				require.NoError(t, yaml.Unmarshal([]byte(doc), &config))
				var statusHook *admissionregistrationv1.ValidatingWebhook
				for i := range config.Webhooks {
					hook := &config.Webhooks[i]
					if hook.Name != "pvc-status.validation.csi.vsphere.vmware.com" {
						for _, rule := range hook.Rules {
							require.NotContains(t, rule.Resources, "persistentvolumeclaims/status",
								"avoid an unfiltered second status call")
						}
						continue
					}
					statusHook = hook
				}
				require.NotNil(t, statusHook, "missing policy sync PVC status webhook")
				service := statusHook.ClientConfig.Service
				require.NotNil(t, service)
				require.Equal(t, "vmware-system-csi-webhook-service", service.Name)
				require.Equal(t, "vmware-system-csi", service.Namespace)
				require.NotNil(t, service.Path)
				require.Equal(t, ValidationWebhookPath, *service.Path)
				require.NotNil(t, statusHook.FailurePolicy)
				require.Equal(t, admissionregistrationv1.Fail, *statusHook.FailurePolicy)
				require.Equal(t, []admissionregistrationv1.RuleWithOperations{statusRule}, statusHook.Rules)
				require.Len(t, statusHook.MatchConditions, 1)
				condition := statusHook.MatchConditions[0]
				require.Equal(t, "policy-sync-metadata-changed", condition.Name)
				for _, key := range []string{common.AnnVolumePolicySync, common.AnnVolumePolicySyncUID,
					common.AnnPolicySyncTarget, common.AnnPolicySyncResult, common.AnnPolicySyncGuestIntent,
					common.LabelPolicySyncPending} {
					require.Contains(t, condition.Expression, "'"+key+"'")
				}
				foundHook = true
			}
			require.True(t, foundHook)
			require.True(t, foundRole)
		})
	}
}

func TestCSISupervisorWebhookPolicySyncIntent(t *testing.T) {
	// Isolate policy sync from unrelated snapshot and VAC discovery gates.
	snapshot, mutability := featureGateBlockVolumeSnapshotEnabled, featureIsVACPolicyMutabilityEnabled
	t.Cleanup(func() {
		featureGateBlockVolumeSnapshotEnabled, featureIsVACPolicyMutabilityEnabled = snapshot, mutability
	})
	featureGateBlockVolumeSnapshotEnabled, featureIsVACPolicyMutabilityEnabled = false, false
	const owner = "system:serviceaccount:tenant:cluster-pvcsi"
	const peer = "system:serviceaccount:tenant:peer-pvcsi"
	now := metav1.Now()
	scheme := runtime.NewScheme()
	require.NoError(t, cnsoperator.AddToScheme(scheme))
	require.NoError(t, storagev1.AddToScheme(scheme))
	sweep := &policysync.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{Name: "sweep", UID: "sweep-uid"},
		Status: policysync.CnsVolumePolicySyncStatus{Phase: policysync.SyncPhaseModifying,
			Conditions: []metav1.Condition{{Type: policysync.ConditionScanComplete, Status: metav1.ConditionTrue}}},
	}
	hint, err := policysync.MarshalPolicySyncHint(policysync.PolicySyncHint{Sweep: sweep.Name, SweepUID: string(sweep.UID),
		PreviousVAC: "old", TargetVAC: "new", Time: now})
	require.NoError(t, err)
	backing := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "claim", Namespace: "tenant", UID: "pvc",
		Labels:      map[string]string{common.LabelPolicySyncPending: "true"},
		Annotations: map[string]string{common.AnnPolicySyncTarget: hint}},
		Spec: corev1.PersistentVolumeClaimSpec{VolumeAttributesClassName: ptr.To("old")}}
	item := &policysync.CnsVolumePolicySyncItem{
		ObjectMeta: metav1.ObjectMeta{Namespace: backing.Namespace, UID: "item",
			Name: policysync.ItemName(string(sweep.UID), string(backing.UID)),
			OwnerReferences: []metav1.OwnerReference{{APIVersion: cnsoperator.SchemeGroupVersion.String(),
				Kind: "CnsVolumePolicySync", Name: sweep.Name, UID: sweep.UID, Controller: ptr.To(true)}}},
		Spec: policysync.CnsVolumePolicySyncItemSpec{SyncName: sweep.Name, SyncUID: string(sweep.UID),
			PVCName: backing.Name, PVCUID: string(backing.UID), GuestCluster: "cluster", GuestClusterID: "cluster-uid",
			GuestPVCUID: "guest-uid", ToStoragePolicyID: "policy-b", PreviousVAC: "old", TargetVAC: "new"},
		Status: policysync.CnsVolumePolicySyncItemStatus{
			State: policysync.VolumeSyncStateAwaitingGuest, HintWrittenTime: &now},
	}
	vac := &storagev1.VolumeAttributesClass{
		ObjectMeta: metav1.ObjectMeta{Name: "new"}, DriverName: common.VSphereCSIDriverName,
		Parameters: map[string]string{common.AttributeStoragePolicyID: "policy-b"}}
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sweep, item, vac).Build()
	webhook := &CSISupervisorWebhook{policySyncReader: reader}
	allowed := func(user, sub string, old, next *corev1.PersistentVolumeClaim) bool {
		t.Helper()
		req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Update, Namespace: backing.Namespace, Name: backing.Name, SubResource: sub,
			Kind:     metav1.GroupVersionKind{Version: "v1", Kind: "PersistentVolumeClaim"},
			UserInfo: authv1.UserInfo{Username: user}}}
		if old == nil {
			req.Operation = admissionv1.Create
		} else {
			raw, err := json.Marshal(old)
			require.NoError(t, err)
			req.OldObject.Raw = raw
		}
		raw, err := json.Marshal(next)
		require.NoError(t, err)
		req.Object.Raw = raw
		return webhook.Handle(t.Context(), req).Allowed
	}
	intent, err := policysync.MarshalPolicySyncGuestIntent(policysync.PolicySyncGuestIntent{
		SweepUID: string(sweep.UID), ItemUID: string(item.UID), GuestClusterID: item.Spec.GuestClusterID,
		GuestPVUID: "pv", GuestPVCName: "data", GuestPVCNamespace: "app", GuestPVCUID: item.Spec.GuestPVCUID,
		GuestPVCResourceVersion: "34", PreviousVAC: "guest-old", TargetVAC: "guest-new", TargetVACUID: "vac"})
	require.NoError(t, err)
	recorded := backing.DeepCopy()
	recorded.Annotations[common.AnnPolicySyncGuestIntent] = intent
	require.True(t, allowed(owner, "", backing, recorded))
	require.False(t, allowed(owner, "", nil, recorded))
	require.False(t, allowed(supervisorCSIControllerUsername, "", nil, recorded))
	require.False(t, allowed(owner, "status", backing, recorded))
	require.False(t, allowed(peer, "", backing, recorded))
	bad := recorded.DeepCopy()
	bad.Annotations[common.AnnPolicySyncGuestIntent] = strings.ReplaceAll(intent, "guest-uid", "replacement")
	require.False(t, allowed(owner, "", backing, bad))
	for _, user := range []string{"tenant-user", peer, owner, supervisorCSIControllerUsername} {
		for _, sub := range []string{"", "status"} {
			require.False(t, allowed(user, sub, recorded, backing), "%s removed intent on %q", user, sub)
			require.False(t, allowed(user, sub, recorded, bad), "%s rewrote intent on %q", user, sub)
			require.True(t, allowed(user, sub, recorded, recorded))
		}
	}
	clean := recorded.DeepCopy()
	clean.Annotations, clean.Labels = nil, nil
	require.True(t, allowed(supervisorCSIControllerUsername, "", recorded, clean))
	applied := recorded.DeepCopy()
	applied.Annotations[common.AnnPolicySyncResult], err = policysync.MarshalPolicySyncResult(
		policysync.PolicySyncResult{SweepUID: string(sweep.UID), State: policysync.PolicySyncResultApplied, Time: now})
	require.NoError(t, err)
	require.True(t, allowed(owner, "", recorded, applied))
	require.False(t, allowed(peer, "", recorded, applied))
	require.False(t, allowed(owner, "", applied, recorded))
	changed := recorded.DeepCopy()
	changed.Spec.VolumeAttributesClassName = ptr.To("new")
	require.True(t, allowed(owner, "", recorded, changed))
	require.False(t, allowed(peer, "", recorded, changed))
	vac.Parameters[common.AttributeStoragePolicyID] = "policy-c"
	webhook.policySyncReader = fake.NewClientBuilder().WithScheme(scheme).WithObjects(sweep, item, vac).Build()
	require.False(t, allowed(owner, "", recorded, changed))
	item.Status.HintWrittenTime = nil
	webhook.policySyncReader = fake.NewClientBuilder().WithScheme(scheme).WithObjects(sweep, item, vac).Build()
	require.False(t, allowed(owner, "", backing, recorded))
}
