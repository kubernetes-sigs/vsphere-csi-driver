package admissionhandler

import (
	"context"
	"strings"
	"testing"

	jsonpatch "github.com/evanphx/json-patch/v5"
	admissionv1 "k8s.io/api/admission/v1"
	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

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
			`"cns.vmware.com/policy-sync-result":"result","cns.vmware.com/volume-policy-synced-by":"sweep"},` +
			`"labels":{"cns.vmware.com/policy-sync-pending":"true"}}}`
		hintPatch    = `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-target":"new-hint"}}}`
		resultPatch  = `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-result":"applied"}}}`
		cleanupPatch = `{"metadata":{"annotations":{"cns.vmware.com/policy-sync-target":null,` +
			`"cns.vmware.com/policy-sync-result":null},"labels":{"cns.vmware.com/policy-sync-pending":null}}}`
	)

	originalGate := featureIsCNSBatchRelocatePolicySyncEnabled
	originalSnapshotGate := featureGateBlockVolumeSnapshotEnabled
	featureGateBlockVolumeSnapshotEnabled = false
	t.Cleanup(func() {
		featureIsCNSBatchRelocatePolicySyncEnabled = originalGate
		featureGateBlockVolumeSnapshotEnabled = originalSnapshotGate
	})
	pvcWithSyncMetadata, err := jsonpatch.MergePatch([]byte(plainPVC), []byte(syncMetadata))
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name      string
		username  string
		operation admissionv1.Operation
		existing  []byte
		patch     string
		gateOff   bool
		deniedKey string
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
			patch: `{"metadata":{"annotations":{"cns.vmware.com/volume-policy-synced-by":"sweep"}},` +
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
			name: "allow hint when gate is off", username: tenantUser, patch: hintPatch, gateOff: true,
		},
	}

	webhook := &CSISupervisorWebhook{}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			featureIsCNSBatchRelocatePolicySyncEnabled = !tt.gateOff
			operation := tt.operation
			if operation == "" {
				operation = admissionv1.Update
			}
			existing := tt.existing
			if existing == nil {
				existing = []byte(plainPVC)
			}
			req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
				Kind:      metav1.GroupVersionKind{Version: "v1", Kind: "PersistentVolumeClaim"},
				Namespace: pvcNamespace,
				Name:      "claim",
				Operation: operation,
				UserInfo:  authv1.UserInfo{Username: tt.username},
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
