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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
)

func newCryptoTestPVC(t *testing.T, encClassName string, labels map[string]string) []byte {
	storageClassName := "test-sc"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pvc",
			Namespace: "default",
			Labels:    labels,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &storageClassName,
		},
	}
	if encClassName != "" {
		crypto.SetEncryptionClassNameForPVC(pvc, encClassName)
	}
	raw, err := json.Marshal(pvc)
	assert.NoError(t, err)
	return raw
}

func TestValidatePVCRequestForCrypto(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name           string
		operation      admissionv1.Operation
		oldObject      []byte
		newObject      []byte
		encryptedSC    *bool // nil means IsEncryptedStorageClass must not be called
		expectedResult bool
	}{
		{
			name:           "Create with encryption class and encrypted storage class is allowed",
			operation:      admissionv1.Create,
			newObject:      newCryptoTestPVC(t, "enc-class", nil),
			encryptedSC:    ptr.To(true),
			expectedResult: true,
		},
		{
			name:           "Create with encryption class and non-encrypted storage class is denied",
			operation:      admissionv1.Create,
			newObject:      newCryptoTestPVC(t, "enc-class", nil),
			encryptedSC:    ptr.To(false),
			expectedResult: false,
		},
		{
			name:           "Create without encryption class is allowed without validation",
			operation:      admissionv1.Create,
			newObject:      newCryptoTestPVC(t, "", nil),
			expectedResult: true,
		},
		{
			name:           "Update adding encryption class is allowed without validation",
			operation:      admissionv1.Update,
			oldObject:      newCryptoTestPVC(t, "", nil),
			newObject:      newCryptoTestPVC(t, "enc-class", nil),
			expectedResult: true,
		},
		{
			name:           "Update changing encryption class is allowed without validation",
			operation:      admissionv1.Update,
			oldObject:      newCryptoTestPVC(t, "enc-class-1", nil),
			newObject:      newCryptoTestPVC(t, "enc-class-2", nil),
			expectedResult: true,
		},
		{
			name:           "Update not touching encryption class is allowed without validation",
			operation:      admissionv1.Update,
			oldObject:      newCryptoTestPVC(t, "enc-class", nil),
			newObject:      newCryptoTestPVC(t, "enc-class", map[string]string{"foo": "bar"}),
			expectedResult: true,
		},
		{
			name:           "Update removing encryption class is allowed without validation",
			operation:      admissionv1.Update,
			oldObject:      newCryptoTestPVC(t, "enc-class", nil),
			newObject:      newCryptoTestPVC(t, "", nil),
			expectedResult: true,
		},
		{
			name:           "Delete is allowed without validation",
			operation:      admissionv1.Delete,
			oldObject:      newCryptoTestPVC(t, "enc-class", nil),
			expectedResult: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockCryptoClient := &MockCryptoClient{}
			if tt.encryptedSC != nil {
				mockCryptoClient.On("IsEncryptedStorageClass", mock.Anything, "test-sc").
					Return(*tt.encryptedSC, "", nil)
			}

			req := admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					Kind:      metav1.GroupVersionKind{Kind: "PersistentVolumeClaim"},
					Operation: tt.operation,
					Object:    runtime.RawExtension{Raw: tt.newObject},
					OldObject: runtime.RawExtension{Raw: tt.oldObject},
				},
			}

			resp := validatePVCRequestForCrypto(ctx, mockCryptoClient, req)
			assert.Equal(t, tt.expectedResult, resp.Allowed)
			mockCryptoClient.AssertExpectations(t)
			if tt.encryptedSC == nil {
				mockCryptoClient.AssertNotCalled(t, "IsEncryptedStorageClass", mock.Anything, mock.Anything)
			}
		})
	}
}

// newCryptoTestPVCWithVAC returns a PVC with the given encryption class that references the
// named VolumeAttributesClass. If effective is true, the PVC status shows the VAC has taken
// effect; otherwise a ModifyVolume to the VAC is still in progress.
func newCryptoTestPVCWithVAC(t *testing.T, encClassName, vacName string, effective bool) []byte {
	pvc := &corev1.PersistentVolumeClaim{}
	assert.NoError(t, json.Unmarshal(newCryptoTestPVC(t, encClassName, nil), pvc))
	pvc.Spec.VolumeAttributesClassName = &vacName
	if effective {
		pvc.Status.CurrentVolumeAttributesClassName = &vacName
	} else {
		pvc.Status.ModifyVolumeStatus = &corev1.ModifyVolumeStatus{
			TargetVolumeAttributesClassName: vacName,
			Status:                          corev1.PersistentVolumeClaimModifyVolumeInProgress,
		}
	}
	raw, err := json.Marshal(pvc)
	assert.NoError(t, err)
	return raw
}

// newCryptoTestPVCWithRejectedVAC returns a PVC with the given encryption class whose change
// from currentVAC to rejectedVAC was rejected as Infeasible, so currentVAC still backs the volume.
// An empty currentVAC means no VolumeAttributesClass has ever taken effect.
func newCryptoTestPVCWithRejectedVAC(t *testing.T, encClassName, currentVAC, rejectedVAC string) []byte {
	pvc := &corev1.PersistentVolumeClaim{}
	assert.NoError(t, json.Unmarshal(newCryptoTestPVC(t, encClassName, nil), pvc))
	pvc.Spec.VolumeAttributesClassName = &rejectedVAC
	if currentVAC != "" {
		pvc.Status.CurrentVolumeAttributesClassName = &currentVAC
	}
	pvc.Status.ModifyVolumeStatus = &corev1.ModifyVolumeStatus{
		TargetVolumeAttributesClassName: rejectedVAC,
		Status:                          corev1.PersistentVolumeClaimModifyVolumeInfeasible,
	}
	raw, err := json.Marshal(pvc)
	assert.NoError(t, err)
	return raw
}

func newCryptoTestVAC(name, profileID string) *storagev1.VolumeAttributesClass {
	return &storagev1.VolumeAttributesClass{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		DriverName: "csi.vsphere.vmware.com",
		Parameters: map[string]string{"storagePolicyID": profileID},
	}
}

// newCryptoTestMockClient returns a MockCryptoClient backed by a fake client serving the given
// VolumeAttributesClasses. If vacAPINotServed is true, reading any VolumeAttributesClass fails
// with a NoKindMatch error, as on clusters that don't serve the VolumeAttributesClass v1 API.
func newCryptoTestMockClient(vacAPINotServed bool, vacs ...client.Object) *MockCryptoClient {
	builder := fake.NewClientBuilder().WithObjects(vacs...)
	if vacAPINotServed {
		builder = builder.WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey,
				obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*storagev1.VolumeAttributesClass); ok {
					return &meta.NoKindMatchError{
						GroupKind:        schema.GroupKind{Group: "storage.k8s.io", Kind: "VolumeAttributesClass"},
						SearchedVersions: []string{"v1"},
					}
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
	}
	return &MockCryptoClient{Client: builder.Build()}
}

// TestValidatePVCRequestForCryptoAnnotationUpdate verifies that adding or changing the
// EncryptionClass annotation on an existing PVC is allowed without consulting any storage
// policy, whatever VolumeAttributesClass state the PVC is in.
func TestValidatePVCRequestForCryptoAnnotationUpdate(t *testing.T) {
	ctx := context.Background()

	origVACPolicyMutabilityEnabled := featureIsVACPolicyMutabilityEnabled
	t.Cleanup(func() {
		featureIsVACPolicyMutabilityEnabled = origVACPolicyMutabilityEnabled
	})

	tests := []struct {
		name              string
		vacFeatureEnabled bool
		oldObject         []byte
		newObject         []byte
	}{
		{
			name:              "Adding annotation to a PVC without a VAC",
			vacFeatureEnabled: true,
			oldObject:         newCryptoTestPVC(t, "", nil),
			newObject:         newCryptoTestPVC(t, "enc-class", nil),
		},
		{
			name:              "Adding annotation to a PVC with an effective VAC",
			vacFeatureEnabled: true,
			oldObject:         newCryptoTestPVCWithVAC(t, "", "test-vac", true),
			newObject:         newCryptoTestPVCWithVAC(t, "enc-class", "test-vac", true),
		},
		{
			name:              "Changing annotation on a PVC with an effective VAC",
			vacFeatureEnabled: true,
			oldObject:         newCryptoTestPVCWithVAC(t, "enc-class-1", "test-vac", true),
			newObject:         newCryptoTestPVCWithVAC(t, "enc-class-2", "test-vac", true),
		},
		{
			name:              "Adding annotation while a VAC change is in progress",
			vacFeatureEnabled: true,
			oldObject:         newCryptoTestPVCWithVAC(t, "", "test-vac", false),
			newObject:         newCryptoTestPVCWithVAC(t, "enc-class", "test-vac", false),
		},
		{
			name:              "Adding annotation after a VAC change was rejected as Infeasible",
			vacFeatureEnabled: true,
			oldObject:         newCryptoTestPVCWithRejectedVAC(t, "", "test-vac", "target-vac"),
			newObject:         newCryptoTestPVCWithRejectedVAC(t, "enc-class", "test-vac", "target-vac"),
		},
		{
			name:              "Adding annotation when VAC policy mutability is disabled",
			vacFeatureEnabled: false,
			oldObject:         newCryptoTestPVCWithVAC(t, "", "test-vac", true),
			newObject:         newCryptoTestPVCWithVAC(t, "enc-class", "test-vac", true),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			featureIsVACPolicyMutabilityEnabled = tt.vacFeatureEnabled

			mockCryptoClient := newCryptoTestMockClient(false,
				newCryptoTestVAC("test-vac", "vac-profile-id"),
				newCryptoTestVAC("target-vac", "target-profile-id"))

			req := admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					Kind:      metav1.GroupVersionKind{Kind: "PersistentVolumeClaim"},
					Operation: admissionv1.Update,
					Object:    runtime.RawExtension{Raw: tt.newObject},
					OldObject: runtime.RawExtension{Raw: tt.oldObject},
				},
			}

			resp := validatePVCRequestForCrypto(ctx, mockCryptoClient, req)
			assert.True(t, resp.Allowed)
			mockCryptoClient.AssertNotCalled(t, "IsEncryptedStorageClass", mock.Anything, mock.Anything)
			mockCryptoClient.AssertNotCalled(t, "IsEncryptedStorageProfile", mock.Anything, mock.Anything)
		})
	}
}

// TestValidatePVCRequestForCryptoVACChange verifies that switching an annotated PVC to a VAC
// whose policy doesn't support encryption is denied only if the policy currently backing the
// volume does.
func TestValidatePVCRequestForCryptoVACChange(t *testing.T) {
	ctx := context.Background()

	origVACPolicyMutabilityEnabled := featureIsVACPolicyMutabilityEnabled
	t.Cleanup(func() {
		featureIsVACPolicyMutabilityEnabled = origVACPolicyMutabilityEnabled
	})

	const deniedReason = `spec.volumeAttributesClassName: Invalid value: "target-vac": ` +
		`must specify an encryption storage policy while annotation csi.vsphere.encryption-class is set to "enc-class"`

	tests := []struct {
		name                string
		vacFeatureEnabled   bool
		vacAPINotServed     bool
		oldObject           []byte
		newObject           []byte
		encryptedSC         *bool // nil means IsEncryptedStorageClass must not be called
		encryptedCurrentVAC *bool // policy of test-vac; nil means it must not be looked up
		encryptedTargetVAC  *bool // policy of target-vac; nil means it must not be looked up
		targetVACErr        error // returned when looking up the policy of target-vac
		currentPolicyErr    error // returned when looking up the policy currently backing the volume
		expectedResult      bool
		expectedReasonMatch string // substring of the denial reason
	}{
		{
			name:                "Annotated PVC on encrypted storage class switching to non-encrypted VAC is denied",
			vacFeatureEnabled:   true,
			oldObject:           newCryptoTestPVC(t, "enc-class", nil),
			newObject:           newCryptoTestPVCWithVAC(t, "enc-class", "target-vac", false),
			encryptedSC:         ptr.To(true),
			encryptedTargetVAC:  ptr.To(false),
			expectedResult:      false,
			expectedReasonMatch: deniedReason,
		},
		{
			name:               "Annotated PVC on non-encrypted storage class switching to non-encrypted VAC is allowed",
			vacFeatureEnabled:  true,
			oldObject:          newCryptoTestPVC(t, "enc-class", nil),
			newObject:          newCryptoTestPVCWithVAC(t, "enc-class", "target-vac", false),
			encryptedSC:        ptr.To(false),
			encryptedTargetVAC: ptr.To(false),
			expectedResult:     true,
		},
		{
			name:                "Annotated PVC on encrypted VAC switching to non-encrypted VAC is denied",
			vacFeatureEnabled:   true,
			oldObject:           newCryptoTestPVCWithVAC(t, "enc-class", "test-vac", true),
			newObject:           newCryptoTestPVCWithRejectedVAC(t, "enc-class", "test-vac", "target-vac"),
			encryptedCurrentVAC: ptr.To(true),
			encryptedTargetVAC:  ptr.To(false),
			expectedResult:      false,
			expectedReasonMatch: deniedReason,
		},
		{
			name:                "Annotated PVC on non-encrypted VAC switching to non-encrypted VAC is allowed",
			vacFeatureEnabled:   true,
			oldObject:           newCryptoTestPVCWithVAC(t, "enc-class", "test-vac", true),
			newObject:           newCryptoTestPVCWithRejectedVAC(t, "enc-class", "test-vac", "target-vac"),
			encryptedCurrentVAC: ptr.To(false),
			encryptedTargetVAC:  ptr.To(false),
			expectedResult:      true,
		},
		{
			name:                "Annotated PVC going back to its non-encrypted VAC after an Infeasible change is allowed",
			vacFeatureEnabled:   true,
			oldObject:           newCryptoTestPVCWithRejectedVAC(t, "enc-class", "test-vac", "target-vac"),
			newObject:           newCryptoTestPVCWithVAC(t, "enc-class", "test-vac", true),
			encryptedCurrentVAC: ptr.To(false),
			expectedResult:      true,
		},
		{
			name:               "Annotated PVC whose current VAC no longer exists switching to non-encrypted VAC is allowed",
			vacFeatureEnabled:  true,
			oldObject:          newCryptoTestPVCWithVAC(t, "enc-class", "deleted-vac", true),
			newObject:          newCryptoTestPVCWithRejectedVAC(t, "enc-class", "deleted-vac", "target-vac"),
			encryptedTargetVAC: ptr.To(false),
			expectedResult:     true,
		},
		{
			name:               "Annotated PVC switching to encrypted VAC is allowed without checking the current policy",
			vacFeatureEnabled:  true,
			oldObject:          newCryptoTestPVC(t, "enc-class", nil),
			newObject:          newCryptoTestPVCWithVAC(t, "enc-class", "target-vac", false),
			encryptedTargetVAC: ptr.To(true),
			expectedResult:     true,
		},
		{
			name:              "Annotated PVC switching to a VAC that doesn't exist yet is allowed",
			vacFeatureEnabled: true,
			oldObject:         newCryptoTestPVC(t, "enc-class", nil),
			newObject:         newCryptoTestPVCWithVAC(t, "enc-class", "missing-vac", false),
			expectedResult:    true,
		},
		{
			name:              "Annotated PVC switching VAC when VAC API not served is allowed",
			vacFeatureEnabled: true,
			vacAPINotServed:   true,
			oldObject:         newCryptoTestPVC(t, "enc-class", nil),
			newObject:         newCryptoTestPVCWithVAC(t, "enc-class", "target-vac", false),
			expectedResult:    true,
		},
		{
			name:                "Annotated PVC switching VAC is denied when the target policy lookup fails",
			vacFeatureEnabled:   true,
			oldObject:           newCryptoTestPVC(t, "enc-class", nil),
			newObject:           newCryptoTestPVCWithVAC(t, "enc-class", "target-vac", false),
			encryptedTargetVAC:  ptr.To(false),
			targetVACErr:        errors.New("pbm unavailable"),
			expectedResult:      false,
			expectedReasonMatch: "spec.volumeAttributesClassName: Internal error: pbm unavailable",
		},
		{
			name:                "Annotated PVC switching VAC is denied when the storage class policy lookup fails",
			vacFeatureEnabled:   true,
			oldObject:           newCryptoTestPVC(t, "enc-class", nil),
			newObject:           newCryptoTestPVCWithVAC(t, "enc-class", "target-vac", false),
			encryptedSC:         ptr.To(false),
			encryptedTargetVAC:  ptr.To(false),
			currentPolicyErr:    errors.New("apiserver unavailable"),
			expectedResult:      false,
			expectedReasonMatch: "spec.volumeAttributesClassName: Internal error: apiserver unavailable",
		},
		{
			name:                "Annotated PVC switching VAC is denied when the current VAC policy lookup fails",
			vacFeatureEnabled:   true,
			oldObject:           newCryptoTestPVCWithVAC(t, "enc-class", "test-vac", true),
			newObject:           newCryptoTestPVCWithRejectedVAC(t, "enc-class", "test-vac", "target-vac"),
			encryptedCurrentVAC: ptr.To(false),
			encryptedTargetVAC:  ptr.To(false),
			currentPolicyErr:    errors.New("apiserver unavailable"),
			expectedResult:      false,
			expectedReasonMatch: "spec.volumeAttributesClassName: Internal error: apiserver unavailable",
		},
		{
			name:              "Unannotated PVC switching to non-encrypted VAC is allowed",
			vacFeatureEnabled: true,
			oldObject:         newCryptoTestPVC(t, "", nil),
			newObject:         newCryptoTestPVCWithVAC(t, "", "target-vac", false),
			expectedResult:    true,
		},
		{
			name:              "VAC change is not validated when VAC policy mutability is disabled",
			vacFeatureEnabled: false,
			oldObject:         newCryptoTestPVC(t, "enc-class", nil),
			newObject:         newCryptoTestPVCWithVAC(t, "enc-class", "target-vac", false),
			expectedResult:    true,
		},
		{
			name:                "Adding annotation and switching from encrypted storage class to non-encrypted VAC is denied",
			vacFeatureEnabled:   true,
			oldObject:           newCryptoTestPVC(t, "", nil),
			newObject:           newCryptoTestPVCWithVAC(t, "enc-class", "target-vac", false),
			encryptedSC:         ptr.To(true),
			encryptedTargetVAC:  ptr.To(false),
			expectedResult:      false,
			expectedReasonMatch: deniedReason,
		},
		{
			name:               "Adding annotation and switching from non-encrypted storage class to encrypted VAC is allowed",
			vacFeatureEnabled:  true,
			oldObject:          newCryptoTestPVC(t, "", nil),
			newObject:          newCryptoTestPVCWithVAC(t, "enc-class", "target-vac", false),
			encryptedTargetVAC: ptr.To(true),
			expectedResult:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			featureIsVACPolicyMutabilityEnabled = tt.vacFeatureEnabled

			mockCryptoClient := newCryptoTestMockClient(tt.vacAPINotServed,
				newCryptoTestVAC("test-vac", "vac-profile-id"),
				newCryptoTestVAC("target-vac", "target-profile-id"))
			if tt.encryptedSC != nil {
				mockCryptoClient.On("IsEncryptedStorageClass", mock.Anything, "test-sc").
					Return(*tt.encryptedSC, "", tt.currentPolicyErr)
			}
			if tt.encryptedCurrentVAC != nil {
				mockCryptoClient.On("IsEncryptedStorageProfile", mock.Anything, "vac-profile-id").
					Return(*tt.encryptedCurrentVAC, tt.currentPolicyErr)
			}
			if tt.encryptedTargetVAC != nil {
				mockCryptoClient.On("IsEncryptedStorageProfile", mock.Anything, "target-profile-id").
					Return(*tt.encryptedTargetVAC, tt.targetVACErr)
			}

			req := admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					Kind:      metav1.GroupVersionKind{Kind: "PersistentVolumeClaim"},
					Operation: admissionv1.Update,
					Object:    runtime.RawExtension{Raw: tt.newObject},
					OldObject: runtime.RawExtension{Raw: tt.oldObject},
				},
			}

			resp := validatePVCRequestForCrypto(ctx, mockCryptoClient, req)
			assert.Equal(t, tt.expectedResult, resp.Allowed)
			if tt.expectedReasonMatch != "" {
				assert.Contains(t, string(resp.Result.Reason), tt.expectedReasonMatch)
			}
			mockCryptoClient.AssertExpectations(t)
			if tt.encryptedSC == nil {
				mockCryptoClient.AssertNotCalled(t, "IsEncryptedStorageClass", mock.Anything, mock.Anything)
			}
			if tt.encryptedCurrentVAC == nil {
				mockCryptoClient.AssertNotCalled(t, "IsEncryptedStorageProfile", mock.Anything, "vac-profile-id")
			}
			if tt.encryptedTargetVAC == nil {
				mockCryptoClient.AssertNotCalled(t, "IsEncryptedStorageProfile", mock.Anything, "target-profile-id")
			}
		})
	}
}

// TestValidatePVCRequestForCryptoCreateWithVAC verifies that on Create the EncryptionClass is
// validated against the policy of the requested VAC, which CreateVolume provisions the volume
// with in place of the StorageClass's.
func TestValidatePVCRequestForCryptoCreateWithVAC(t *testing.T) {
	origVACPolicyMutabilityEnabled := featureIsVACPolicyMutabilityEnabled
	t.Cleanup(func() {
		featureIsVACPolicyMutabilityEnabled = origVACPolicyMutabilityEnabled
	})

	const (
		scReason  = "requires spec.storageClassName specify an encryption storage class"
		vacReason = `spec.volumeAttributesClassName: Invalid value: "target-vac": ` +
			`must specify an encryption storage policy while annotation csi.vsphere.encryption-class is set to "enc-class"`
	)

	tests := []struct {
		name               string
		vacFeatureEnabled  bool
		vacAPINotServed    bool
		encClassName       string
		vacName            string
		encryptedSC        *bool // nil means IsEncryptedStorageClass must not be called
		encryptedTargetVAC *bool // nil means IsEncryptedStorageProfile must not be called
		targetVACErr       error // returned when looking up the policy of target-vac
		expectedResult     bool
		expectedReasons    []string // substrings of the denial reason
		unexpectedReason   string   // must not be part of the denial reason
	}{
		{
			name:               "Non-encrypted storage class with encrypted VAC is allowed",
			vacFeatureEnabled:  true,
			encClassName:       "enc-class",
			vacName:            "target-vac",
			encryptedTargetVAC: ptr.To(true),
			expectedResult:     true,
		},
		{
			name:               "Storage class with non-encrypted VAC is denied on the VAC only",
			vacFeatureEnabled:  true,
			encClassName:       "enc-class",
			vacName:            "target-vac",
			encryptedTargetVAC: ptr.To(false),
			expectedResult:     false,
			expectedReasons:    []string{vacReason},
			unexpectedReason:   scReason,
		},
		{
			// The storage class is not consulted: CreateVolume provisions with the VAC's policy
			// once the VAC exists, whatever the storage class's policy is.
			name:              "VAC that doesn't exist yet is denied without consulting the storage class",
			vacFeatureEnabled: true,
			encClassName:      "enc-class",
			vacName:           "missing-vac",
			expectedResult:    false,
			expectedReasons:   []string{`spec.volumeAttributesClassName: Not found: "missing-vac"`},
			unexpectedReason:  scReason,
		},
		{
			name:              "Non-encrypted storage class is denied when VAC API not served",
			vacFeatureEnabled: true,
			vacAPINotServed:   true,
			encClassName:      "enc-class",
			vacName:           "target-vac",
			encryptedSC:       ptr.To(false),
			expectedResult:    false,
			expectedReasons:   []string{scReason},
			unexpectedReason:  "spec.volumeAttributesClassName",
		},
		{
			name:              "Encrypted storage class is allowed when VAC API not served",
			vacFeatureEnabled: true,
			vacAPINotServed:   true,
			encClassName:      "enc-class",
			vacName:           "target-vac",
			encryptedSC:       ptr.To(true),
			expectedResult:    true,
		},
		{
			name:               "VAC policy lookup failure is denied as an internal error",
			vacFeatureEnabled:  true,
			encClassName:       "enc-class",
			vacName:            "target-vac",
			encryptedTargetVAC: ptr.To(false),
			targetVACErr:       errors.New("pbm unavailable"),
			expectedResult:     false,
			expectedReasons:    []string{"spec.volumeAttributesClassName: Internal error: pbm unavailable"},
		},
		{
			name:              "Encrypted VAC is not consulted when VAC policy mutability is disabled",
			vacFeatureEnabled: false,
			encClassName:      "enc-class",
			vacName:           "target-vac",
			encryptedSC:       ptr.To(false),
			expectedResult:    false,
			expectedReasons:   []string{scReason},
		},
		{
			name:              "Non-encrypted VAC is not consulted when VAC policy mutability is disabled",
			vacFeatureEnabled: false,
			encClassName:      "enc-class",
			vacName:           "target-vac",
			encryptedSC:       ptr.To(true),
			expectedResult:    true,
		},
		{
			name:              "Encrypted storage class with an empty VAC name is allowed",
			vacFeatureEnabled: true,
			encClassName:      "enc-class",
			vacName:           "",
			encryptedSC:       ptr.To(true),
			expectedResult:    true,
		},
		{
			name:              "Unannotated PVC with non-encrypted VAC is allowed without validation",
			vacFeatureEnabled: true,
			vacName:           "target-vac",
			expectedResult:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			featureIsVACPolicyMutabilityEnabled = tt.vacFeatureEnabled

			pvc := &corev1.PersistentVolumeClaim{}
			assert.NoError(t, json.Unmarshal(newCryptoTestPVC(t, tt.encClassName, nil), pvc))
			pvc.Spec.VolumeAttributesClassName = ptr.To(tt.vacName)
			raw, err := json.Marshal(pvc)
			assert.NoError(t, err)

			mockCryptoClient := newCryptoTestMockClient(tt.vacAPINotServed,
				newCryptoTestVAC("target-vac", "target-profile-id"))
			if tt.encryptedSC != nil {
				mockCryptoClient.On("IsEncryptedStorageClass", mock.Anything, "test-sc").
					Return(*tt.encryptedSC, "", nil)
			}
			if tt.encryptedTargetVAC != nil {
				mockCryptoClient.On("IsEncryptedStorageProfile", mock.Anything, "target-profile-id").
					Return(*tt.encryptedTargetVAC, tt.targetVACErr)
			}

			resp := validatePVCRequestForCrypto(context.Background(), mockCryptoClient, admission.Request{
				AdmissionRequest: admissionv1.AdmissionRequest{
					Kind:      metav1.GroupVersionKind{Kind: "PersistentVolumeClaim"},
					Operation: admissionv1.Create,
					Object:    runtime.RawExtension{Raw: raw},
				},
			})
			assert.Equal(t, tt.expectedResult, resp.Allowed)
			for _, reason := range tt.expectedReasons {
				assert.Contains(t, string(resp.Result.Reason), reason)
			}
			if tt.unexpectedReason != "" {
				assert.NotContains(t, string(resp.Result.Reason), tt.unexpectedReason)
			}
			mockCryptoClient.AssertExpectations(t)
			if tt.encryptedSC == nil {
				mockCryptoClient.AssertNotCalled(t, "IsEncryptedStorageClass", mock.Anything, mock.Anything)
			}
			if tt.encryptedTargetVAC == nil {
				mockCryptoClient.AssertNotCalled(t, "IsEncryptedStorageProfile", mock.Anything, mock.Anything)
			}
		})
	}
}
