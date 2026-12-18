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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/version"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
	"sigs.k8s.io/yaml"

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
	pending := clean.DeepCopy()
	pending.Labels[common.LabelPolicySyncPending] = ""

	const restoreUser = "system:serviceaccount:backup:restore-controller"
	for _, tt := range []struct {
		name, username string
		input, want    *corev1.PersistentVolumeClaim
	}{
		{"restore swept PVC", restoreUser, swept, clean},
		{"restore all reserved keys", restoreUser, exported, clean},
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
		syncMetadata = `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-target":"hint",` +
			`"cns.vmware.com/policy-sync-result":"result","cns.vmware.com/volume-policy-synced-by":"sweep",` +
			`"cns.vmware.com/volume-policy-synced-by-uid":"sweep-uid"},` +
			`"labels":{"cns.vmware.com/policy-sync-pending":"true"}}}`
		hintPatch     = `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-target":"new-hint"}}}`
		resultPatch   = `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-result":"applied"}}}`
		healthPatch   = `{"metadata":{"annotations":{"volumehealth.storage.kubernetes.io/health":"accessible"}}}`
		clonePatch    = `{"metadata":{"annotations":{"csi.vsphere.volume/fast-provisioning":"true"}}}`
		fallbackPatch = `{"metadata":{"annotations":{"csi.vsphere.volume/linked-clone-fallback":"true"}}}`
		cleanupPatch  = `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-target":null,` +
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
	require.NoError(t, err)
	pvcWithProtectedMetadata, err := jsonpatch.MergePatch(pvcWithSyncMetadata,
		[]byte(`{"metadata":{"annotations":{"volumehealth.storage.kubernetes.io/health":"accessible",`+
			`"csi.vsphere.volume/fast-provisioning":"true","csi.vsphere.volume/linked-clone-fallback":"true"}}}`))
	require.NoError(t, err)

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
			name: "deny result from same namespace pvCSI", username: pvcsiUser,
			existing: pvcWithSyncMetadata, patch: resultPatch, deniedKey: common.AnnPolicySyncResult,
		},
		{
			name: "deny result on create from same namespace pvCSI", username: pvcsiUser,
			operation: admissionv1.Create, patch: resultPatch, deniedKey: common.AnnPolicySyncResult,
		},
		{
			name: "deny result on status from same namespace pvCSI", username: pvcsiUser, subresource: "status",
			existing: pvcWithSyncMetadata, patch: resultPatch, deniedKey: common.AnnPolicySyncResult,
		},
		{
			name: "deny result removal on status from same namespace pvCSI", username: pvcsiUser, subresource: "status",
			existing: pvcWithSyncMetadata, deniedKey: common.AnnPolicySyncResult,
			patch: `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-result":null}}}`,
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
			name: "allow status-only update with protected metadata", username: tenantUser, subresource: "status",
			existing: pvcWithProtectedMetadata, patch: `{"status":{"currentVolumeAttributesClassName":"target-vac"}}`,
		},
		{
			name: "deny volume health on status from a tenant", username: tenantUser, subresource: "status",
			patch: healthPatch, deniedKey: common.AnnVolumeHealth,
		},
		{
			name: "allow volume health on status from CSI", username: controller, subresource: "status",
			patch: healthPatch,
		},
		{
			name: "deny linked clone annotation on status", username: tenantUser, subresource: "status",
			patch: clonePatch, deniedKey: common.AnnKeyLinkedClone,
		},
		{
			name: "deny removing linked clone annotation on status", username: tenantUser, subresource: "status",
			existing: pvcWithProtectedMetadata, deniedKey: common.AnnKeyLinkedClone,
			patch: `{"metadata":{"annotations":{"csi.vsphere.volume/fast-provisioning":null}}}`,
		},
		{
			name: "deny linked clone annotation on status from CSI", username: controller, subresource: "status",
			patch: clonePatch, deniedKey: common.AnnKeyLinkedClone,
		},
		{
			name: "deny linked clone fallback on status from a tenant", username: tenantUser, subresource: "status",
			patch: fallbackPatch, deniedKey: common.AnnKeyLinkedCloneFallback,
		},
		{
			name: "allow linked clone fallback on status from CSI", username: controller, subresource: "status",
			patch: fallbackPatch,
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
	// Policy sync requires the GA VolumeAttributesClass API in Supervisor 1.34 and later.
	minimumVersion := version.MustParseGeneric("1.34")
	checked := 0
	for _, manifest := range supervisorManifests(t) {
		supervisorVersion := filepath.Base(filepath.Dir(manifest))
		if version.MustParseGeneric(supervisorVersion).LessThan(minimumVersion) {
			continue
		}
		checked++
		t.Run(supervisorVersion, func(t *testing.T) {
			raw, err := os.ReadFile(manifest)
			require.NoError(t, err)

			for _, doc := range yamlDocumentSeparator.Split(string(raw), -1) {
				var meta metav1.TypeMeta
				require.NoError(t, yaml.Unmarshal([]byte(doc), &meta))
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
				require.Equal(t, "protected-pvc-metadata-changed", condition.Name)
				for _, key := range []string{common.AnnVolumePolicySync, common.AnnVolumePolicySyncUID,
					common.AnnPolicySyncTarget, common.AnnPolicySyncResult, common.LabelPolicySyncPending,
					common.AnnVolumeHealth, common.AnnKeyLinkedClone, common.AnnKeyLinkedCloneFallback} {
					require.Contains(t, condition.Expression, "'"+key+"'")
				}
				return
			}
			t.Fatal("missing validating webhook configuration")
		})
	}
	require.Positive(t, checked, "missing policy sync Supervisor manifests")
}
