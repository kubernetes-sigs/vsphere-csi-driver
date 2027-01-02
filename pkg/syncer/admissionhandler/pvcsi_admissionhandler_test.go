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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admission/v1"
	v1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

// TestCSIGuestWebhookReservesLinkedCloneFallbackAnnotation verifies that the guest cluster webhook reserves the linked
// clone fallback annotation for CSI, whatever features are on: the guest checks trust it.
func TestCSIGuestWebhookReservesLinkedCloneFallbackAnnotation(t *testing.T) {
	origBlockVolumeSnapshot := featureGateBlockVolumeSnapshotEnabled
	origVACPolicyMutability := featureIsVACPolicyMutabilityEnabled
	origLinkedCloneSupport := featureIsLinkedCloneSupportEnabled
	t.Cleanup(func() {
		featureGateBlockVolumeSnapshotEnabled = origBlockVolumeSnapshot
		featureIsVACPolicyMutabilityEnabled = origVACPolicyMutability
		featureIsLinkedCloneSupportEnabled = origLinkedCloneSupport
	})
	featureGateBlockVolumeSnapshotEnabled = false
	featureIsVACPolicyMutabilityEnabled = false
	featureIsLinkedCloneSupportEnabled = false

	pvc := func(annotations map[string]string) []byte {
		raw, err := json.Marshal(corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc", Namespace: "ns", Annotations: annotations},
		})
		require.NoError(t, err)
		return raw
	}
	withMarker := map[string]string{common.AnnKeyLinkedCloneFallback: "true"}

	tests := []struct {
		name            string
		user            string
		operation       admissionv1.Operation
		oldRaw          []byte
		newRaw          []byte
		expectedAllowed bool
	}{
		{"user creates a PVC with the annotation", nonCSIServiceAccountExample, admissionv1.Create,
			nil, pvc(withMarker), false},
		{"user adds the annotation", nonCSIServiceAccountExample, admissionv1.Update,
			pvc(nil), pvc(withMarker), false},
		{"user removes the annotation", nonCSIServiceAccountExample, admissionv1.Update,
			pvc(withMarker), pvc(nil), false},
		{"pvCSI adds the annotation", csiServiceAccountExample, admissionv1.Update,
			pvc(nil), pvc(withMarker), true},
		{"user updates a PVC and leaves the annotation as it is", nonCSIServiceAccountExample, admissionv1.Update,
			pvc(withMarker), pvc(withMarker), true},
		{"user creates a PVC without the annotation", nonCSIServiceAccountExample, admissionv1.Create,
			nil, pvc(nil), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := (&CSIGuestWebhook{}).Handle(context.Background(), admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					UserInfo:  v1.UserInfo{Username: tt.user},
					Kind:      metav1.GroupVersionKind{Kind: "PersistentVolumeClaim"},
					Operation: tt.operation,
					OldObject: runtime.RawExtension{Raw: tt.oldRaw},
					Object:    runtime.RawExtension{Raw: tt.newRaw},
				}})
			assert.Equal(t, tt.expectedAllowed, resp.Allowed, "response: %+v", resp.AdmissionResponse)
		})
	}
}

func TestPolicySyncGuestRestorePreservesHistory(t *testing.T) {
	snapshots, linkedClone := featureGateBlockVolumeSnapshotEnabled, featureIsLinkedCloneSupportEnabled
	mutability := featureIsVACPolicyMutabilityEnabled
	t.Cleanup(func() {
		featureGateBlockVolumeSnapshotEnabled, featureIsLinkedCloneSupportEnabled = snapshots, linkedClone
		featureIsVACPolicyMutabilityEnabled = mutability
	})
	featureGateBlockVolumeSnapshotEnabled, featureIsLinkedCloneSupportEnabled = true, true
	featureIsVACPolicyMutabilityEnabled = true

	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: "restored", Namespace: "team-a",
		Annotations: map[string]string{
			"cns.vmware.com/volume-policy-synced-by":         "old-sweep",
			"cns.vmware.com/volume-policy-sync-previous-vac": "silver",
		},
	}}
	req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		UserInfo:  v1.UserInfo{Username: nonCSIServiceAccountExample},
		Kind:      metav1.GroupVersionKind{Kind: "PersistentVolumeClaim"},
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: jsonOf(t, claim)},
	}}
	mutation := (&CSIGuestMutationWebhook{}).Handle(t.Context(), req)
	require.True(t, mutation.Allowed, "%v", mutation.Result)
	require.Empty(t, mutation.Patches)
	validation := (&CSIGuestWebhook{}).Handle(t.Context(), req)
	require.True(t, validation.Allowed, "%v", validation.Result)
}
