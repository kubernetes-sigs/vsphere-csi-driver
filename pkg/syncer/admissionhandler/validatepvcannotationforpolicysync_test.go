package admissionhandler

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	jsonpatch "github.com/evanphx/json-patch/v5"
	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admission/v1"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
	"sigs.k8s.io/yaml"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

func TestCSISupervisorWebhookPolicySync(t *testing.T) {
	const (
		pvcNamespace = "tenant"
		tenantUser   = "tenant-user"
		pvcsiUser    = "system:serviceaccount:tenant:cluster-pvcsi"
		controller   = "system:serviceaccount:vmware-system-csi:vsphere-csi-controller"
		plainPVC     = `{"metadata":{"namespace":"tenant","name":"claim"},` +
			`"spec":{"volumeAttributesClassName":"old-vac"}}`
		syncMetadata = `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-target":"hint",` +
			`"cns.vmware.com/policy-sync-result":"result","cns.vmware.com/volume-policy-synced-by":"sweep",` +
			`"cns.vmware.com/volume-policy-synced-by-uid":"sweep-uid"},` +
			`"labels":{"cns.vmware.com/policy-sync-pending":"true"}}}`
		hintPatch    = `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-target":"new-hint"}}}`
		resultPatch  = `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-result":"applied"}}}`
		cleanupPatch = `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-target":null,` +
			`"cns.vmware.com/policy-sync-result":null},"labels":{"cns.vmware.com/policy-sync-pending":null}}}`
	)

	originalSnapshotGate := featureGateBlockVolumeSnapshotEnabled
	featureGateBlockVolumeSnapshotEnabled = false
	t.Cleanup(func() { featureGateBlockVolumeSnapshotEnabled = originalSnapshotGate })
	pvcWithSyncMetadata, err := jsonpatch.MergePatch([]byte(plainPVC), []byte(syncMetadata))
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name        string
		username    string
		operation   admissionv1.Operation
		subresource string
		existing    []byte
		patch       string
		deniedKey   string
	}{
		{
			name: "allow plain create", username: tenantUser, operation: admissionv1.Create, patch: "{}",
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
			name: "allow controller sweep patch", username: controller,
			patch: `{"metadata":{"annotations":{"cns.vmware.com/volume-policy-synced-by":"sweep",` +
				`"cns.vmware.com/volume-policy-synced-by-uid":"sweep-uid"}},` +
				`"spec":{"volumeAttributesClassName":"target-vac"}}`,
		},
		{
			name: "allow controller cleanup", username: controller, existing: pvcWithSyncMetadata, patch: cleanupPatch,
		},
		{
			name: "allow result from same namespace pvCSI", username: pvcsiUser,
			existing: pvcWithSyncMetadata, patch: resultPatch,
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
			name: "allow pvCSI VAC-only merge patch with sync metadata", username: pvcsiUser,
			existing: pvcWithSyncMetadata, patch: `{"spec":{"volumeAttributesClassName":"target-vac"}}`,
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
			resp := webhook.Handle(context.Background(), req)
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
	const validatingWebhookName = "validation.csi.vsphere.vmware.com"
	scope := admissionregistrationv1.NamespacedScope
	for _, version := range []string{"1.34", "1.35", "1.36"} {
		t.Run(version, func(t *testing.T) {
			manifest := filepath.Join("../../../manifests/supervisorcluster", version, "cns-csi.yaml")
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
				for _, hook := range config.Webhooks {
					if hook.Name != validatingWebhookName {
						continue
					}
					require.NotNil(t, hook.ClientConfig.Service)
					require.NotNil(t, hook.ClientConfig.Service.Path)
					require.Equal(t, ValidationWebhookPath, *hook.ClientConfig.Service.Path)
					require.NotNil(t, hook.FailurePolicy)
					require.Equal(t, admissionregistrationv1.Fail, *hook.FailurePolicy)
					require.Contains(t, hook.Rules, admissionregistrationv1.RuleWithOperations{
						Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Update},
						Rule: admissionregistrationv1.Rule{
							APIGroups:   []string{""},
							APIVersions: []string{"v1"},
							Resources:   []string{"persistentvolumeclaims/status"},
							Scope:       &scope,
						},
					}, "the webhook must receive PVC status updates that can change policy sync metadata")
					return
				}
			}
			t.Fatalf("missing validating webhook %q", validatingWebhookName)
		})
	}
}
