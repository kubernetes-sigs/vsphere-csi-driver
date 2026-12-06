package admissionhandler

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	v1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

func TestValidatePVCAnnotationForLinkedCloneFallback(t *testing.T) {
	// pvc returns the raw PVC with the given annotations. A nil value means that the annotation is absent.
	pvc := func(fallback *string, other string) []byte {
		annotations := map[string]string{"other": other}
		if fallback != nil {
			annotations[common.AnnKeyLinkedCloneFallback] = *fallback
		}
		raw, err := json.Marshal(corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc", Namespace: "ns", Annotations: annotations},
		})
		if err != nil {
			t.Fatalf("failed to marshal the PVC: %v", err)
		}
		return raw
	}
	str := func(s string) *string { return &s }

	denyCreate := admission.Denied(fmt.Sprintf(NonCreatablePVCAnnotation,
		common.AnnKeyLinkedCloneFallback, nonCSIServiceAccountExample))
	denyUpdate := admission.Denied(fmt.Sprintf(NonUpdatablePVCAnnotation,
		common.AnnKeyLinkedCloneFallback, nonCSIServiceAccountExample))

	tests := []struct {
		name      string
		user      string
		operation admissionv1.Operation
		oldRaw    []byte
		newRaw    []byte
		expected  admission.Response
	}{
		{"user creates a PVC with the annotation", nonCSIServiceAccountExample, admissionv1.Create,
			nil, pvc(str("true"), ""), denyCreate},
		{"user creates a PVC without the annotation", nonCSIServiceAccountExample, admissionv1.Create,
			nil, pvc(nil, ""), admission.Allowed("")},
		{"CSI service account creates a PVC with the annotation", csiServiceAccountExample, admissionv1.Create,
			nil, pvc(str("true"), ""), admission.Allowed("")},
		{"user adds the annotation", nonCSIServiceAccountExample, admissionv1.Update,
			pvc(nil, ""), pvc(str("true"), ""), denyUpdate},
		{"user removes the annotation", nonCSIServiceAccountExample, admissionv1.Update,
			pvc(str("true"), ""), pvc(nil, ""), denyUpdate},
		{"user changes the value of the annotation", nonCSIServiceAccountExample, admissionv1.Update,
			pvc(str("true"), ""), pvc(str("false"), ""), denyUpdate},
		{"user updates the PVC and leaves the annotation as it is", nonCSIServiceAccountExample, admissionv1.Update,
			pvc(str("true"), "a"), pvc(str("true"), "b"), admission.Allowed("")},
		{"user updates a PVC that has no annotation", nonCSIServiceAccountExample, admissionv1.Update,
			pvc(nil, "a"), pvc(nil, "b"), admission.Allowed("")},
		{"CSI service account adds the annotation", csiServiceAccountExample, admissionv1.Update,
			pvc(nil, ""), pvc(str("true"), ""), admission.Allowed("")},
		{"CSI service account removes the annotation", csiServiceAccountExample, admissionv1.Update,
			pvc(str("true"), ""), pvc(nil, ""), admission.Allowed("")},
		{"user deletes a PVC with the annotation", nonCSIServiceAccountExample, admissionv1.Delete,
			pvc(str("true"), ""), nil, admission.Allowed("")},
		{"user creates a PVC that cannot be deserialized", nonCSIServiceAccountExample, admissionv1.Create,
			nil, []byte("not json"), admission.Allowed("")},
		{"user updates a PVC whose old object cannot be deserialized", nonCSIServiceAccountExample,
			admissionv1.Update, []byte("not json"), pvc(str("true"), ""), admission.Allowed("")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
				UserInfo:  v1.UserInfo{Username: tt.user},
				Kind:      metav1.GroupVersionKind{Kind: "PersistentVolumeClaim"},
				Operation: tt.operation,
				OldObject: runtime.RawExtension{Raw: tt.oldRaw},
				Object:    runtime.RawExtension{Raw: tt.newRaw},
			}}
			got := validatePVCAnnotationForLinkedCloneFallback(context.Background(), request)
			if got.Allowed != tt.expected.Allowed ||
				(!tt.expected.Allowed && got.Result.Message != tt.expected.Result.Message) {
				t.Errorf("got %+v, want %+v", got.AdmissionResponse, tt.expected.AdmissionResponse)
			}
		})
	}
}
