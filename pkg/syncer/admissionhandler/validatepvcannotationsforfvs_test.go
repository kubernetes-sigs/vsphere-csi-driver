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
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admission/v1"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

const (
	fvsKeyA = "fvs.vcf.broadcom.com/a"
	fvsKeyB = "fvs.vcf.broadcom.com/b"
)

// fvsAnnotationsRequest returns a request to create, update or delete a PVC with the given annotations.
func fvsAnnotationsRequest(t *testing.T, user string, operation admissionv1.Operation,
	oldAnnotations, newAnnotations map[string]string) admission.Request {
	t.Helper()
	raw := func(annotations map[string]string) runtime.RawExtension {
		data, err := json.Marshal(corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc", Namespace: testVMNamespace, Annotations: annotations}})
		require.NoError(t, err)
		return runtime.RawExtension{Raw: data}
	}
	request := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		UserInfo:  authv1.UserInfo{Username: user},
		Kind:      metav1.GroupVersionKind{Kind: "PersistentVolumeClaim"},
		Operation: operation,
	}}
	if operation != admissionv1.Create {
		request.OldObject = raw(oldAnnotations)
	}
	if operation != admissionv1.Delete {
		request.Object = raw(newAnnotations)
	}
	return request
}

func TestValidatePVCAnnotationsForFVS(t *testing.T) {
	type m = map[string]string
	const (
		create = admissionv1.Create
		update = admissionv1.Update
	)
	lookupErr := errors.New("lookup failed")
	tests := []struct {
		name      string
		user      string
		operation admissionv1.Operation
		old, new  m
		lookupErr error
		// wantDenied is part of the denial message. The request must be allowed if it is empty.
		wantDenied string
	}{
		{name: "user creates with annotations", operation: create, new: m{fvsKeyB: "", fvsKeyA: "1"},
			wantDenied: fvsKeyA + ", " + fvsKeyB},
		{name: "user creates with created-by", operation: create, new: m{"fvs.vcf.broadcom.com/created-by": "csi"},
			wantDenied: "fvs.vcf.broadcom.com/created-by"},
		{name: "user creates with other annotations", operation: create,
			new: m{"other": "x", "fvs.vcf.broadcom.com.example.com/a": "x"}},
		{name: "user adds", operation: update, new: m{fvsKeyA: "1"}, wantDenied: fvsKeyA},
		{name: "user changes", operation: update, old: m{fvsKeyA: "1", fvsKeyB: "1"},
			new: m{fvsKeyA: "2", fvsKeyB: "1"}, wantDenied: "remove: " + fvsKeyA},
		{name: "user removes", operation: update, old: m{fvsKeyA: ""}, wantDenied: fvsKeyA},
		{name: "user changes something else", operation: update, old: m{fvsKeyA: "1", "other": "x"},
			new: m{fvsKeyA: "1", "other": "y"}, lookupErr: lookupErr},
		{name: "user deletes the PVC", operation: admissionv1.Delete, old: m{fvsKeyA: "1"}},
		{name: "Supervisor CSI changes", user: csiServiceAccountExample, operation: update, new: m{fvsKeyA: "1"},
			lookupErr: lookupErr},
		{name: "pvCSI creates", user: testPvCSIUsername, operation: create, new: m{fvsKeyA: "1"}},
		{name: "pvCSI changes", user: testPvCSIUsername, operation: update, old: m{fvsKeyA: "1"},
			new: m{fvsKeyB: "1"}},
		{name: "the VKS cluster lookup fails", user: testPvCSIUsername, operation: update, new: m{fvsKeyA: "1"},
			lookupErr: lookupErr, wantDenied: "lookup failed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.user == "" {
				tt.user = nonCSIServiceAccountExample
			}
			got := validatePVCAnnotationsForFVS(context.Background(),
				fvsAnnotationsRequest(t, tt.user, tt.operation, tt.old, tt.new),
				func(_ context.Context, username string) (bool, error) {
					return username == testPvCSIUsername, tt.lookupErr
				})
			require.Equal(t, tt.wantDenied == "", got.Allowed)
			if tt.wantDenied != "" {
				require.Contains(t, got.Result.Message, tt.wantDenied)
			}
		})
	}
}

// TestCSISupervisorWebhookFVSAnnotations verifies that the webhook runs the check only when the vSAN file service
// capability is enabled, and that it recognizes the CSI driver of an existing VKS cluster.
func TestCSISupervisorWebhookFVSAnnotations(t *testing.T) {
	origFVS, origSnapshot := featureIsVsanFileVolumeServiceEnabled, featureGateBlockVolumeSnapshotEnabled
	origTKGSHa, origByok := featureGateTKGSHaEnabled, featureGateByokEnabled
	t.Cleanup(func() {
		featureIsVsanFileVolumeServiceEnabled, featureGateBlockVolumeSnapshotEnabled = origFVS, origSnapshot
		featureGateTKGSHaEnabled, featureGateByokEnabled = origTKGSHa, origByok
	})
	featureGateBlockVolumeSnapshotEnabled, featureGateTKGSHaEnabled, featureGateByokEnabled = false, false, false

	clusters := cache.NewStore(cache.MetaNamespaceKeyFunc)
	require.NoError(t, clusters.Add(&metav1.PartialObjectMetadata{
		ObjectMeta: metav1.ObjectMeta{Namespace: testVMNamespace, Name: testClusterName}}))
	webhook := &CSISupervisorWebhook{
		vsphereClusterStore:     clusters,
		vsphereClusterHasSynced: func() bool { return true },
	}
	for _, tt := range []struct {
		name, user  string
		enabled     bool
		wantAllowed bool
	}{
		{"user", nonCSIServiceAccountExample, true, false},
		{"user, capability disabled", nonCSIServiceAccountExample, false, true},
		{"pvCSI", testPvCSIUsername, true, true},
		{"pvCSI account of a cluster that does not exist",
			"system:serviceaccount:" + testVMNamespace + ":other-cluster-pvcsi", true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			featureIsVsanFileVolumeServiceEnabled = tt.enabled
			got := webhook.Handle(context.Background(), fvsAnnotationsRequest(t, tt.user, admissionv1.Update,
				nil, map[string]string{fvsKeyA: "1"}))
			require.Equal(t, tt.wantAllowed, got.Allowed, "%v", got.Result)
		})
	}
}
