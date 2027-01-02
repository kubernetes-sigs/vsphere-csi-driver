package admissionhandler

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"k8s.io/client-go/kubernetes/fake"

	snapshotv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	snapshotterClientSet "github.com/kubernetes-csi/external-snapshotter/client/v8/clientset/versioned"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientset "k8s.io/client-go/kubernetes"
	k8stesting "k8s.io/client-go/testing"
	snapshotclientfake "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fakesnapshot"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

var (
	testStorageClassName        = "test-sc"
	testNamespace               = "test"
	testFirstPVCName            = "test-vanilla-block-pvc-1"
	testSecondPVCName           = "test-vanilla-block-pvc-2"
	testVolumeSnapshotName      = "test-volume-snapshot"
	testVolumeSnapshotClassName = "test-volume-snapshot-class"
	testPVName                  = "test-pv"
	volumeMode                  = corev1.PersistentVolumeFilesystem
	testPV                      = &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: testPVName,
		},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimDelete,
		},
	}
	oldPVC = &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: testNamespace,
			Name:      testFirstPVCName,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &testStorageClassName,
			AccessModes: []corev1.PersistentVolumeAccessMode{
				corev1.ReadWriteOnce,
			},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("5Gi"),
				},
			},
			VolumeMode: &volumeMode,
			VolumeName: testPVName,
		},
	}
	newPVC = &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: testNamespace,
			Name:      testFirstPVCName,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &testStorageClassName,
			AccessModes: []corev1.PersistentVolumeAccessMode{
				corev1.ReadWriteOnce,
			},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("10Gi"),
				},
			},
			VolumeName: testPVName,
		},
	}
	pvcAdmissionTestInstance *pvcAdmissionTest
	onceForPVCAdmissionTest  sync.Once
)

type pvcAdmissionTest struct {
	oldPVCRaw []byte
	newPVCRaw []byte
}

func getPVCAdmissionTest(t *testing.T) *pvcAdmissionTest {
	onceForPVCAdmissionTest.Do(func() {
		oldPVCRaw, err := json.Marshal(oldPVC)
		if err != nil {
			t.Fatalf("Failed to marshall the old PVC, %v: %v", oldPVC, err)
		}

		newPVCRaw, err := json.Marshal(newPVC)
		if err != nil {
			t.Fatalf("Failed to marshall the new PVC, %v: %v", newPVC, err)
		}

		pvcAdmissionTestInstance = &pvcAdmissionTest{
			oldPVCRaw: oldPVCRaw,
			newPVCRaw: newPVCRaw,
		}
	})
	return pvcAdmissionTestInstance
}

func TestValidatePVC(t *testing.T) {
	testInstance := getPVCAdmissionTest(t)
	featureGateBlockVolumeSnapshotEnabled = true
	tests := []struct {
		name             string
		kubeObjs         []runtime.Object
		snapshotObjs     []runtime.Object
		admissionReview  *admissionv1.AdmissionReview
		expectedResponse *admissionv1.AdmissionResponse
	}{
		{
			name: "TestDeletePVCwithSnapshotShouldFail",
			kubeObjs: []runtime.Object{
				testPV,
				&corev1.Namespace{
					ObjectMeta: metav1.ObjectMeta{
						Name: testNamespace,
						// No DeletionTimestamp - normal namespace
					},
				},
			},
			snapshotObjs: []runtime.Object{
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: testNamespace,
						Name:      testVolumeSnapshotName,
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							PersistentVolumeClaimName: &testFirstPVCName,
						},
						VolumeSnapshotClassName: &testVolumeSnapshotClassName,
					},
				},
			},
			admissionReview: &admissionv1.AdmissionReview{
				Request: &admissionv1.AdmissionRequest{
					Kind: metav1.GroupVersionKind{
						Kind: "PersistentVolumeClaim",
					},
					Operation: admissionv1.Delete,
					OldObject: runtime.RawExtension{
						Raw: testInstance.oldPVCRaw,
					},
				},
			},
			expectedResponse: &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Reason: DeleteVolumeWithSnapshotErrorMessage,
				},
			},
		},
		{
			name: "TestDeletePVCwithoutSnapshotShouldPass",
			kubeObjs: []runtime.Object{
				testPV,
				&corev1.Namespace{
					ObjectMeta: metav1.ObjectMeta{
						Name: testNamespace,
						// No DeletionTimestamp - normal namespace
					},
				},
			},
			snapshotObjs: []runtime.Object{
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: testNamespace,
						Name:      testVolumeSnapshotName,
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							PersistentVolumeClaimName: &testSecondPVCName,
						},
						VolumeSnapshotClassName: &testVolumeSnapshotClassName,
					},
				},
			},
			admissionReview: &admissionv1.AdmissionReview{
				Request: &admissionv1.AdmissionRequest{
					Kind: metav1.GroupVersionKind{
						Kind: "PersistentVolumeClaim",
					},
					Operation: admissionv1.Delete,
					OldObject: runtime.RawExtension{
						Raw: testInstance.oldPVCRaw,
					},
				},
			},
			expectedResponse: &admissionv1.AdmissionResponse{
				Allowed: true,
			},
		},
		{
			name: "TestExpandPVCwithSnapshotShouldFail",
			snapshotObjs: []runtime.Object{
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: testNamespace,
						Name:      testVolumeSnapshotName,
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							PersistentVolumeClaimName: &testFirstPVCName,
						},
						VolumeSnapshotClassName: &testVolumeSnapshotClassName,
					},
				},
			},
			admissionReview: &admissionv1.AdmissionReview{
				Request: &admissionv1.AdmissionRequest{
					Kind: metav1.GroupVersionKind{
						Kind: "PersistentVolumeClaim",
					},
					Operation: admissionv1.Update,
					OldObject: runtime.RawExtension{
						Raw: testInstance.oldPVCRaw,
					},
					Object: runtime.RawExtension{
						Raw: testInstance.newPVCRaw,
					},
				},
			},
			expectedResponse: &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Reason: ExpandVolumeWithSnapshotErrorMessage,
				},
			},
		},
		{
			name: "TestExpandPVCwithoutSnapshotShouldPass",
			snapshotObjs: []runtime.Object{
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: testNamespace,
						Name:      testVolumeSnapshotName,
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							PersistentVolumeClaimName: &testSecondPVCName,
						},
						VolumeSnapshotClassName: &testVolumeSnapshotClassName,
					},
				},
			},
			admissionReview: &admissionv1.AdmissionReview{
				Request: &admissionv1.AdmissionRequest{
					Kind: metav1.GroupVersionKind{
						Kind: "PersistentVolumeClaim",
					},
					Operation: admissionv1.Update,
					OldObject: runtime.RawExtension{
						Raw: testInstance.oldPVCRaw,
					},
					Object: runtime.RawExtension{
						Raw: testInstance.newPVCRaw,
					},
				},
			},
			expectedResponse: &admissionv1.AdmissionResponse{
				Allowed: true,
			},
		},
		{
			name: "TestCreatePVCShouldPass",
			snapshotObjs: []runtime.Object{
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: testNamespace,
						Name:      testVolumeSnapshotName,
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							PersistentVolumeClaimName: &testSecondPVCName,
						},
						VolumeSnapshotClassName: &testVolumeSnapshotClassName,
					},
				},
			},
			admissionReview: &admissionv1.AdmissionReview{
				Request: &admissionv1.AdmissionRequest{
					Kind: metav1.GroupVersionKind{
						Kind: "PersistentVolumeClaim",
					},
					Operation: admissionv1.Create,
					Object: runtime.RawExtension{
						Raw: testInstance.newPVCRaw,
					},
				},
			},
			expectedResponse: &admissionv1.AdmissionResponse{
				Allowed: true,
			},
		},
		{
			name: "TestDeleteNonRwoPVCwithSnapshotShouldPass",
			kubeObjs: []runtime.Object{
				testPV,
			},
			snapshotObjs: []runtime.Object{
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: testNamespace,
						Name:      testVolumeSnapshotName,
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							PersistentVolumeClaimName: &testFirstPVCName,
						},
						VolumeSnapshotClassName: &testVolumeSnapshotClassName,
					},
				},
			},
			admissionReview: &admissionv1.AdmissionReview{
				Request: &admissionv1.AdmissionRequest{
					Kind: metav1.GroupVersionKind{
						Kind: "PersistentVolumeClaim",
					},
					Operation: admissionv1.Delete,
					OldObject: runtime.RawExtension{
						Raw: func() []byte {
							pvc := oldPVC.DeepCopy()
							pvc.Spec.AccessModes[0] = corev1.ReadWriteMany
							pvcRaw, _ := json.Marshal(pvc)
							return pvcRaw
						}(),
					},
				},
			},
			expectedResponse: &admissionv1.AdmissionResponse{
				Allowed: true,
			},
		},
		{
			name: "TestExpandNonRwoPVCwithSnapshotShouldPass",
			snapshotObjs: []runtime.Object{
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: testNamespace,
						Name:      testVolumeSnapshotName,
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							PersistentVolumeClaimName: &testFirstPVCName,
						},
						VolumeSnapshotClassName: &testVolumeSnapshotClassName,
					},
				},
			},
			admissionReview: &admissionv1.AdmissionReview{
				Request: &admissionv1.AdmissionRequest{
					Kind: metav1.GroupVersionKind{
						Kind: "PersistentVolumeClaim",
					},
					Operation: admissionv1.Update,
					OldObject: runtime.RawExtension{
						Raw: func() []byte {
							pvc := oldPVC.DeepCopy()
							pvc.Spec.AccessModes[0] = corev1.ReadWriteMany
							pvcRaw, _ := json.Marshal(pvc)
							return pvcRaw
						}(),
					},
					Object: runtime.RawExtension{
						Raw: func() []byte {
							pvc := newPVC.DeepCopy()
							pvc.Spec.AccessModes[0] = corev1.ReadWriteMany
							pvcRaw, _ := json.Marshal(pvc)
							return pvcRaw
						}(),
					},
				},
			},
			expectedResponse: &admissionv1.AdmissionResponse{
				Allowed: true,
			},
		},
		{
			name: "TestDeletePVCwithSnapshotwithRetainPolicyShouldPass",
			kubeObjs: []runtime.Object{
				func() *corev1.PersistentVolume {
					pv := testPV.DeepCopy()
					pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
					return pv
				}(),
			},
			snapshotObjs: []runtime.Object{
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: testNamespace,
						Name:      testVolumeSnapshotName,
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							PersistentVolumeClaimName: &testFirstPVCName,
						},
						VolumeSnapshotClassName: &testVolumeSnapshotClassName,
					},
				},
			},
			admissionReview: &admissionv1.AdmissionReview{
				Request: &admissionv1.AdmissionRequest{
					Kind: metav1.GroupVersionKind{
						Kind: "PersistentVolumeClaim",
					},
					Operation: admissionv1.Delete,
					OldObject: runtime.RawExtension{
						Raw: testInstance.oldPVCRaw,
					},
				},
			},
			expectedResponse: &admissionv1.AdmissionResponse{
				Allowed: true,
			},
		},
		{
			name: "TestDeletePVCwithSnapshotShouldPassWhenNamespaceIsBeingDeleted",
			kubeObjs: []runtime.Object{
				testPV,
				&corev1.Namespace{
					ObjectMeta: metav1.ObjectMeta{
						Name:              testNamespace,
						DeletionTimestamp: &metav1.Time{Time: metav1.Now().Time},
					},
				},
			},
			snapshotObjs: []runtime.Object{
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: testNamespace,
						Name:      testVolumeSnapshotName,
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							PersistentVolumeClaimName: &testFirstPVCName,
						},
						VolumeSnapshotClassName: &testVolumeSnapshotClassName,
					},
				},
			},
			admissionReview: &admissionv1.AdmissionReview{
				Request: &admissionv1.AdmissionRequest{
					Kind: metav1.GroupVersionKind{
						Kind: "PersistentVolumeClaim",
					},
					Operation: admissionv1.Delete,
					OldObject: runtime.RawExtension{
						Raw: testInstance.oldPVCRaw,
					},
				},
			},
			expectedResponse: &admissionv1.AdmissionResponse{
				Allowed: true,
				Result: &metav1.Status{
					Reason: "Namespace is being deleted",
				},
			},
		},
		{
			name: "TestDeletePVCwithSnapshotShouldPassWhenNamespaceIsAlreadyDeleted",
			kubeObjs: []runtime.Object{
				testPV,
				// No namespace object - simulating already deleted namespace
			},
			snapshotObjs: []runtime.Object{
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: testNamespace,
						Name:      testVolumeSnapshotName,
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							PersistentVolumeClaimName: &testFirstPVCName,
						},
						VolumeSnapshotClassName: &testVolumeSnapshotClassName,
					},
				},
			},
			admissionReview: &admissionv1.AdmissionReview{
				Request: &admissionv1.AdmissionRequest{
					Kind: metav1.GroupVersionKind{
						Kind: "PersistentVolumeClaim",
					},
					Operation: admissionv1.Delete,
					OldObject: runtime.RawExtension{
						Raw: testInstance.oldPVCRaw,
					},
				},
			},
			expectedResponse: &admissionv1.AdmissionResponse{
				Allowed: true,
				Result: &metav1.Status{
					Reason: "Namespace is being deleted",
				},
			},
		},
		{
			name: "TestDeletePVCwithVolumeSnapshotContentSourceShouldPassWhenNamespaceIsBeingDeleted",
			kubeObjs: []runtime.Object{
				testPV,
				&corev1.Namespace{
					ObjectMeta: metav1.ObjectMeta{
						Name:              testNamespace,
						DeletionTimestamp: &metav1.Time{Time: metav1.Now().Time},
					},
				},
			},
			snapshotObjs: []runtime.Object{
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: testNamespace,
						Name:      testVolumeSnapshotName,
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							// Using VolumeSnapshotContentName instead of PersistentVolumeClaimName
							// This represents the DSM use case
							VolumeSnapshotContentName: func() *string {
								name := "test-volume-snapshot-content"
								return &name
							}(),
						},
						VolumeSnapshotClassName: &testVolumeSnapshotClassName,
					},
				},
			},
			admissionReview: &admissionv1.AdmissionReview{
				Request: &admissionv1.AdmissionRequest{
					Kind: metav1.GroupVersionKind{
						Kind: "PersistentVolumeClaim",
					},
					Operation: admissionv1.Delete,
					OldObject: runtime.RawExtension{
						Raw: testInstance.oldPVCRaw,
					},
				},
			},
			expectedResponse: &admissionv1.AdmissionResponse{
				Allowed: true,
				Result: &metav1.Status{
					Reason: "Namespace is being deleted",
				},
			},
		},
		{
			name: "TestDeletePVCwithVolumeSnapshotContentSourceShouldPassWhenNamespaceIsNormal",
			kubeObjs: []runtime.Object{
				testPV,
				&corev1.Namespace{
					ObjectMeta: metav1.ObjectMeta{
						Name: testNamespace,
						// No DeletionTimestamp - normal namespace
					},
				},
			},
			snapshotObjs: []runtime.Object{
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: testNamespace,
						Name:      testVolumeSnapshotName,
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							// Using VolumeSnapshotContentName instead of PersistentVolumeClaimName
							// This represents the DSM use case
							VolumeSnapshotContentName: func() *string {
								name := "test-volume-snapshot-content"
								return &name
							}(),
						},
						VolumeSnapshotClassName: &testVolumeSnapshotClassName,
					},
				},
			},
			admissionReview: &admissionv1.AdmissionReview{
				Request: &admissionv1.AdmissionRequest{
					Kind: metav1.GroupVersionKind{
						Kind: "PersistentVolumeClaim",
					},
					Operation: admissionv1.Delete,
					OldObject: runtime.RawExtension{
						Raw: testInstance.oldPVCRaw,
					},
				},
			},
			expectedResponse: &admissionv1.AdmissionResponse{
				Allowed: true,
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			snapshotClient := snapshotclientfake.NewClientset(test.snapshotObjs...)
			kubeClient := fake.NewClientset(test.kubeObjs...)

			origK8sClient := newK8sClient
			origSnapshotterClient := newSnapshotterClient
			defer func() {
				newK8sClient = origK8sClient
				newSnapshotterClient = origSnapshotterClient
			}()
			newK8sClient = func(ctx context.Context) (clientset.Interface, error) {
				return kubeClient, nil
			}
			newSnapshotterClient = func(ctx context.Context) (snapshotterClientSet.Interface, error) {
				return snapshotClient, nil
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			actualResponse := validatePVC(ctx, test.admissionReview.Request)
			assert.Equal(t, test.expectedResponse, actualResponse)
		})
	}
}

func TestValidateGuestPVCOperation_LinkedClone_StorageClass(t *testing.T) {
	// Store the original feature gate value and restore it after the test
	originalFeatureGate := featureIsLinkedCloneSupportEnabled
	defer func() {
		featureIsLinkedCloneSupportEnabled = originalFeatureGate
	}()
	featureIsLinkedCloneSupportEnabled = true

	const (
		testLinkedCloneNamespace     = "test-ns"
		testLinkedClonePVCName       = "test-lc-pvc"
		testSourcePVCName            = "test-source-pvc"
		testSnapshotName             = "test-snapshot"
		testStorageClassA            = "storage-class-a"
		testStorageClassB            = "storage-class-b"
		testSvStorageClass1          = "wcpglobal-storage-profile"
		testSvStorageClass2          = "wcpglobal-storage-profile-2"
		testLinkedCloneSnapshotClass = "test-snapshot-class"
	)

	stringPtr := func(s string) *string {
		return &s
	}

	boolPtr := func(b bool) *bool {
		return &b
	}

	tests := []struct {
		name                   string
		kubeObjs               []runtime.Object
		snapshotObjs           []runtime.Object
		pvc                    *corev1.PersistentVolumeClaim
		expectedAllowed        bool
		expectedMessageContain string
		// expectNoClientActions asserts that no API calls were made, e.g. to verify a
		// request is rejected before any object in a foreign namespace is read.
		expectNoClientActions bool
	}{
		{
			name: "LinkedClone with matching svStorageClass should succeed",
			kubeObjs: []runtime.Object{
				// Source PVC StorageClass with svStorageClass1
				&storagev1.StorageClass{
					ObjectMeta: metav1.ObjectMeta{
						Name: testStorageClassA,
					},
					Provisioner: "csi.vsphere.vmware.com",
					Parameters: map[string]string{
						common.AttributeSupervisorStorageClass: testSvStorageClass1,
					},
				},
				// Source PVC
				&corev1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name:      testSourcePVCName,
						Namespace: testLinkedCloneNamespace,
					},
					Spec: corev1.PersistentVolumeClaimSpec{
						StorageClassName: stringPtr(testStorageClassA),
						AccessModes: []corev1.PersistentVolumeAccessMode{
							corev1.ReadWriteOnce,
						},
						Resources: corev1.VolumeResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceStorage: resource.MustParse("5Gi"),
							},
						},
					},
				},
			},
			snapshotObjs: []runtime.Object{
				// VolumeSnapshot
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Name:      testSnapshotName,
						Namespace: testLinkedCloneNamespace,
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							PersistentVolumeClaimName: stringPtr(testSourcePVCName),
						},
						VolumeSnapshotClassName: stringPtr(testLinkedCloneSnapshotClass),
					},
					Status: &snapshotv1.VolumeSnapshotStatus{
						ReadyToUse: boolPtr(true),
					},
				},
			},
			pvc: &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      testLinkedClonePVCName,
					Namespace: testLinkedCloneNamespace,
					Annotations: map[string]string{
						common.AnnKeyLinkedClone: "true",
					},
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: stringPtr(testStorageClassA), // Same storage class
					AccessModes: []corev1.PersistentVolumeAccessMode{
						corev1.ReadWriteOnce,
					},
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceStorage: resource.MustParse("5Gi"),
						},
					},
					DataSource: &corev1.TypedLocalObjectReference{
						APIGroup: stringPtr("snapshot.storage.k8s.io"),
						Kind:     "VolumeSnapshot",
						Name:     testSnapshotName,
					},
				},
			},
			expectedAllowed:        true,
			expectedMessageContain: "",
		},
		{
			name: "LinkedClone with different StorageClass but same svStorageClass should succeed",
			kubeObjs: []runtime.Object{
				// Source PVC StorageClass with svStorageClass1
				&storagev1.StorageClass{
					ObjectMeta: metav1.ObjectMeta{
						Name: testStorageClassA,
					},
					Provisioner: "csi.vsphere.vmware.com",
					Parameters: map[string]string{
						common.AttributeSupervisorStorageClass: testSvStorageClass1,
					},
				},
				// LinkedClone PVC StorageClass with same svStorageClass1 but different name
				&storagev1.StorageClass{
					ObjectMeta: metav1.ObjectMeta{
						Name: testStorageClassB,
					},
					Provisioner: "csi.vsphere.vmware.com",
					Parameters: map[string]string{
						common.AttributeSupervisorStorageClass: testSvStorageClass1, // Same supervisor storage class
					},
				},
				// Source PVC
				&corev1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name:      testSourcePVCName,
						Namespace: testLinkedCloneNamespace,
					},
					Spec: corev1.PersistentVolumeClaimSpec{
						StorageClassName: stringPtr(testStorageClassA),
						AccessModes: []corev1.PersistentVolumeAccessMode{
							corev1.ReadWriteOnce,
						},
						Resources: corev1.VolumeResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceStorage: resource.MustParse("5Gi"),
							},
						},
					},
				},
			},
			snapshotObjs: []runtime.Object{
				// VolumeSnapshot
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Name:      testSnapshotName,
						Namespace: testLinkedCloneNamespace,
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							PersistentVolumeClaimName: stringPtr(testSourcePVCName),
						},
						VolumeSnapshotClassName: stringPtr(testLinkedCloneSnapshotClass),
					},
					Status: &snapshotv1.VolumeSnapshotStatus{
						ReadyToUse: boolPtr(true),
					},
				},
			},
			pvc: &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      testLinkedClonePVCName,
					Namespace: testLinkedCloneNamespace,
					Annotations: map[string]string{
						common.AnnKeyLinkedClone: "true",
					},
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: stringPtr(testStorageClassB), // Different storage class
					AccessModes: []corev1.PersistentVolumeAccessMode{
						corev1.ReadWriteOnce,
					},
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceStorage: resource.MustParse("5Gi"),
						},
					},
					DataSource: &corev1.TypedLocalObjectReference{
						APIGroup: stringPtr("snapshot.storage.k8s.io"),
						Kind:     "VolumeSnapshot",
						Name:     testSnapshotName,
					},
				},
			},
			expectedAllowed:        true,
			expectedMessageContain: "",
		},
		{
			name: "LinkedClone with different svStorageClass should succeed",
			kubeObjs: []runtime.Object{
				// Source PVC StorageClass with svStorageClass1
				&storagev1.StorageClass{
					ObjectMeta: metav1.ObjectMeta{
						Name: testStorageClassA,
					},
					Provisioner: "csi.vsphere.vmware.com",
					Parameters: map[string]string{
						common.AttributeSupervisorStorageClass: testSvStorageClass1,
					},
				},
				// LinkedClone PVC StorageClass with different svStorageClass2
				&storagev1.StorageClass{
					ObjectMeta: metav1.ObjectMeta{
						Name: testStorageClassB,
					},
					Provisioner: "csi.vsphere.vmware.com",
					Parameters: map[string]string{
						common.AttributeSupervisorStorageClass: testSvStorageClass2, // Different supervisor storage class
					},
				},
				// Source PVC
				&corev1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name:      testSourcePVCName,
						Namespace: testLinkedCloneNamespace,
					},
					Spec: corev1.PersistentVolumeClaimSpec{
						StorageClassName: stringPtr(testStorageClassA),
						AccessModes: []corev1.PersistentVolumeAccessMode{
							corev1.ReadWriteOnce,
						},
						Resources: corev1.VolumeResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceStorage: resource.MustParse("5Gi"),
							},
						},
					},
				},
			},
			snapshotObjs: []runtime.Object{
				// VolumeSnapshot
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Name:      testSnapshotName,
						Namespace: testLinkedCloneNamespace,
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							PersistentVolumeClaimName: stringPtr(testSourcePVCName),
						},
						VolumeSnapshotClassName: stringPtr(testLinkedCloneSnapshotClass),
					},
					Status: &snapshotv1.VolumeSnapshotStatus{
						ReadyToUse: boolPtr(true),
					},
				},
			},
			pvc: &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      testLinkedClonePVCName,
					Namespace: testLinkedCloneNamespace,
					Annotations: map[string]string{
						common.AnnKeyLinkedClone: "true",
					},
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: stringPtr(testStorageClassB), // Different storage class with different policy
					AccessModes: []corev1.PersistentVolumeAccessMode{
						corev1.ReadWriteOnce,
					},
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceStorage: resource.MustParse("5Gi"),
						},
					},
					DataSource: &corev1.TypedLocalObjectReference{
						APIGroup: stringPtr("snapshot.storage.k8s.io"),
						Kind:     "VolumeSnapshot",
						Name:     testSnapshotName,
					},
				},
			},
			expectedAllowed:        true,
			expectedMessageContain: "",
		},
		{
			name: "LinkedClone with missing svStorageClass in source StorageClass should fail",
			kubeObjs: []runtime.Object{
				// Source PVC StorageClass without svStorageClass
				&storagev1.StorageClass{
					ObjectMeta: metav1.ObjectMeta{
						Name: testStorageClassA,
					},
					Provisioner: "csi.vsphere.vmware.com",
					Parameters:  map[string]string{
						// Missing common.AttributeSupervisorStorageClass
					},
				},
				// LinkedClone PVC StorageClass with svStorageClass
				&storagev1.StorageClass{
					ObjectMeta: metav1.ObjectMeta{
						Name: testStorageClassB,
					},
					Provisioner: "csi.vsphere.vmware.com",
					Parameters: map[string]string{
						common.AttributeSupervisorStorageClass: testSvStorageClass1,
					},
				},
				// Source PVC
				&corev1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name:      testSourcePVCName,
						Namespace: testLinkedCloneNamespace,
					},
					Spec: corev1.PersistentVolumeClaimSpec{
						StorageClassName: stringPtr(testStorageClassA),
						AccessModes: []corev1.PersistentVolumeAccessMode{
							corev1.ReadWriteOnce,
						},
						Resources: corev1.VolumeResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceStorage: resource.MustParse("5Gi"),
							},
						},
					},
				},
			},
			snapshotObjs: []runtime.Object{
				// VolumeSnapshot
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Name:      testSnapshotName,
						Namespace: testLinkedCloneNamespace,
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							PersistentVolumeClaimName: stringPtr(testSourcePVCName),
						},
						VolumeSnapshotClassName: stringPtr(testLinkedCloneSnapshotClass),
					},
					Status: &snapshotv1.VolumeSnapshotStatus{
						ReadyToUse: boolPtr(true),
					},
				},
			},
			pvc: &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      testLinkedClonePVCName,
					Namespace: testLinkedCloneNamespace,
					Annotations: map[string]string{
						common.AnnKeyLinkedClone: "true",
					},
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: stringPtr(testStorageClassB),
					AccessModes: []corev1.PersistentVolumeAccessMode{
						corev1.ReadWriteOnce,
					},
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceStorage: resource.MustParse("5Gi"),
						},
					},
					DataSource: &corev1.TypedLocalObjectReference{
						APIGroup: stringPtr("snapshot.storage.k8s.io"),
						Kind:     "VolumeSnapshot",
						Name:     testSnapshotName,
					},
				},
			},
			expectedAllowed:        false,
			expectedMessageContain: "does not have svstorageclass parameter",
		},
		{
			name: "LinkedClone with missing svStorageClass in LinkedClone StorageClass should fail",
			kubeObjs: []runtime.Object{
				// Source PVC StorageClass with svStorageClass
				&storagev1.StorageClass{
					ObjectMeta: metav1.ObjectMeta{
						Name: testStorageClassA,
					},
					Provisioner: "csi.vsphere.vmware.com",
					Parameters: map[string]string{
						common.AttributeSupervisorStorageClass: testSvStorageClass1,
					},
				},
				// LinkedClone PVC StorageClass without svStorageClass
				&storagev1.StorageClass{
					ObjectMeta: metav1.ObjectMeta{
						Name: testStorageClassB,
					},
					Provisioner: "csi.vsphere.vmware.com",
					Parameters:  map[string]string{
						// Missing common.AttributeSupervisorStorageClass
					},
				},
				// Source PVC
				&corev1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name:      testSourcePVCName,
						Namespace: testLinkedCloneNamespace,
					},
					Spec: corev1.PersistentVolumeClaimSpec{
						StorageClassName: stringPtr(testStorageClassA),
						AccessModes: []corev1.PersistentVolumeAccessMode{
							corev1.ReadWriteOnce,
						},
						Resources: corev1.VolumeResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceStorage: resource.MustParse("5Gi"),
							},
						},
					},
				},
			},
			snapshotObjs: []runtime.Object{
				// VolumeSnapshot
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Name:      testSnapshotName,
						Namespace: testLinkedCloneNamespace,
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							PersistentVolumeClaimName: stringPtr(testSourcePVCName),
						},
						VolumeSnapshotClassName: stringPtr(testLinkedCloneSnapshotClass),
					},
					Status: &snapshotv1.VolumeSnapshotStatus{
						ReadyToUse: boolPtr(true),
					},
				},
			},
			pvc: &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      testLinkedClonePVCName,
					Namespace: testLinkedCloneNamespace,
					Annotations: map[string]string{
						common.AnnKeyLinkedClone: "true",
					},
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: stringPtr(testStorageClassB),
					AccessModes: []corev1.PersistentVolumeAccessMode{
						corev1.ReadWriteOnce,
					},
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceStorage: resource.MustParse("5Gi"),
						},
					},
					DataSource: &corev1.TypedLocalObjectReference{
						APIGroup: stringPtr("snapshot.storage.k8s.io"),
						Kind:     "VolumeSnapshot",
						Name:     testSnapshotName,
					},
				},
			},
			expectedAllowed:        false,
			expectedMessageContain: "does not have svstorageclass parameter",
		},
		{
			name: "LinkedClone with cross-namespace dataSourceRef should be rejected",
			kubeObjs: []runtime.Object{
				&storagev1.StorageClass{
					ObjectMeta: metav1.ObjectMeta{
						Name: testStorageClassA,
					},
					Provisioner: "csi.vsphere.vmware.com",
					Parameters: map[string]string{
						common.AttributeSupervisorStorageClass: testSvStorageClass1,
					},
				},
				// Source PVC lives in a namespace the requester has no access to
				&corev1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name:      testSourcePVCName,
						Namespace: "other-ns",
					},
					Spec: corev1.PersistentVolumeClaimSpec{
						StorageClassName: stringPtr(testStorageClassA),
						AccessModes: []corev1.PersistentVolumeAccessMode{
							corev1.ReadWriteOnce,
						},
						Resources: corev1.VolumeResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceStorage: resource.MustParse("5Gi"),
							},
						},
					},
				},
			},
			snapshotObjs: []runtime.Object{
				&snapshotv1.VolumeSnapshot{
					ObjectMeta: metav1.ObjectMeta{
						Name:      testSnapshotName,
						Namespace: "other-ns",
					},
					Spec: snapshotv1.VolumeSnapshotSpec{
						Source: snapshotv1.VolumeSnapshotSource{
							PersistentVolumeClaimName: stringPtr(testSourcePVCName),
						},
						VolumeSnapshotClassName: stringPtr(testLinkedCloneSnapshotClass),
					},
					Status: &snapshotv1.VolumeSnapshotStatus{
						ReadyToUse: boolPtr(true),
					},
				},
			},
			pvc: &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      testLinkedClonePVCName,
					Namespace: testLinkedCloneNamespace,
					Annotations: map[string]string{
						common.AnnKeyLinkedClone: "true",
					},
				},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: stringPtr(testStorageClassA),
					AccessModes: []corev1.PersistentVolumeAccessMode{
						corev1.ReadWriteOnce,
					},
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceStorage: resource.MustParse("5Gi"),
						},
					},
					DataSourceRef: &corev1.TypedObjectReference{
						APIGroup:  stringPtr("snapshot.storage.k8s.io"),
						Kind:      "VolumeSnapshot",
						Name:      testSnapshotName,
						Namespace: stringPtr("other-ns"),
					},
				},
			},
			expectedAllowed:        false,
			expectedMessageContain: "must be in the same namespace as the PVC",
			expectNoClientActions:  true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// Create fake clients
			kubeClient := fake.NewClientset(test.kubeObjs...)
			snapshotClient := snapshotclientfake.NewClientset(test.snapshotObjs...)

			origK8sClient := newK8sClient
			origSnapshotterClient := newSnapshotterClient
			defer func() {
				newK8sClient = origK8sClient
				newSnapshotterClient = origSnapshotterClient
			}()
			newK8sClient = func(ctx context.Context) (clientset.Interface, error) {
				return kubeClient, nil
			}
			newSnapshotterClient = func(ctx context.Context) (snapshotterClientSet.Interface, error) {
				return snapshotClient, nil
			}

			// Marshal the PVC to raw JSON
			pvcBytes, err := json.Marshal(test.pvc)
			assert.NoError(t, err)

			// Create admission request
			admissionReq := &admissionv1.AdmissionRequest{
				Kind: metav1.GroupVersionKind{
					Kind: "PersistentVolumeClaim",
				},
				Operation: admissionv1.Create,
				Namespace: testLinkedCloneNamespace,
				Name:      testLinkedClonePVCName,
				Object: runtime.RawExtension{
					Raw: pvcBytes,
				},
			}

			// Call the validation function
			ctx := context.Background()
			response := validateGuestPVCOperation(ctx, admissionReq)

			// Verify the response
			assert.Equal(t, test.expectedAllowed, response.Allowed,
				"Expected allowed=%v but got allowed=%v. Message: %v",
				test.expectedAllowed, response.Allowed, response.Result)

			if !test.expectedAllowed && test.expectedMessageContain != "" {
				assert.Contains(t, response.Result.Message, test.expectedMessageContain,
					"Expected error message to contain '%s' but got: %s",
					test.expectedMessageContain, response.Result.Message)
			}

			if test.expectNoClientActions {
				assert.Empty(t, kubeClient.Actions(), "expected no k8s API calls")
				assert.Empty(t, snapshotClient.Actions(), "expected no snapshot API calls")
			}
		})
	}
}

func TestValidatePVC_VACChange(t *testing.T) {
	oldVACName := "old-vac"
	newVACName := "new-vac"

	makeVACUpdateReq := func(oldVAC, newVAC *string) *admissionv1.AdmissionRequest {
		oldPVC := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: testFirstPVCName},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName:          &testStorageClassName,
				VolumeAttributesClassName: oldVAC,
				AccessModes:               []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				VolumeMode:                &volumeMode,
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("5Gi")},
				},
			},
		}
		newPVC := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: testFirstPVCName},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName:          &testStorageClassName,
				VolumeAttributesClassName: newVAC,
				AccessModes:               []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				VolumeMode:                &volumeMode,
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("5Gi")},
				},
			},
		}
		oldRaw, err := json.Marshal(oldPVC)
		assert.NoError(t, err)
		newRaw, err := json.Marshal(newPVC)
		assert.NoError(t, err)
		return &admissionv1.AdmissionRequest{
			Kind:      metav1.GroupVersionKind{Kind: "PersistentVolumeClaim"},
			Operation: admissionv1.Update,
			OldObject: runtime.RawExtension{Raw: oldRaw},
			Object:    runtime.RawExtension{Raw: newRaw},
		}
	}

	tests := []struct {
		name string
		// blockVolumeSnapshotEnabled is set explicitly per case (rather than left to whatever
		// other tests in this package leave the global at) so validatePVC's top-level gate -
		// "featureGateBlockVolumeSnapshotEnabled || featureIsVACPolicyMutabilityEnabled" - is
		// satisfied deterministically even for cases where vacPolicyMutabilityEnabled is false.
		blockVolumeSnapshotEnabled    bool
		vacPolicyMutabilityEnabled    bool
		isVolumeAttributesClassServed func(ctx context.Context) (bool, error)
		req                           *admissionv1.AdmissionRequest
		expectedAllowed               bool
		expectedReason                metav1.StatusReason
	}{
		{
			name:                       "no VAC change is unaffected regardless of feature state",
			blockVolumeSnapshotEnabled: true,
			vacPolicyMutabilityEnabled: false,
			req:                        makeVACUpdateReq(&oldVACName, &oldVACName),
			expectedAllowed:            true,
		},
		{
			name:                       "VAC change denied when VACPolicyMutability feature is disabled",
			blockVolumeSnapshotEnabled: true,
			vacPolicyMutabilityEnabled: false,
			req:                        makeVACUpdateReq(&oldVACName, &newVACName),
			expectedAllowed:            false,
			expectedReason:             VACChangeFeatureDisabledErrorMessage,
		},
		{
			name:                       "VAC change denied when VolumeAttributesClass API is not served",
			vacPolicyMutabilityEnabled: true,
			isVolumeAttributesClassServed: func(ctx context.Context) (bool, error) {
				return false, nil
			},
			req:             makeVACUpdateReq(&oldVACName, &newVACName),
			expectedAllowed: false,
			expectedReason:  VACChangeAPINotServedErrorMessage,
		},
		{
			name:                       "VAC change denied when API availability check errors",
			vacPolicyMutabilityEnabled: true,
			isVolumeAttributesClassServed: func(ctx context.Context) (bool, error) {
				return false, errors.New("discovery unavailable")
			},
			req:             makeVACUpdateReq(&oldVACName, &newVACName),
			expectedAllowed: false,
		},
		{
			name:                       "VAC change allowed when feature enabled and API served",
			vacPolicyMutabilityEnabled: true,
			isVolumeAttributesClassServed: func(ctx context.Context) (bool, error) {
				return true, nil
			},
			req:             makeVACUpdateReq(&oldVACName, &newVACName),
			expectedAllowed: true,
		},
	}

	origBlockVolumeSnapshotEnabled := featureGateBlockVolumeSnapshotEnabled
	origVACPolicyMutabilityEnabled := featureIsVACPolicyMutabilityEnabled
	origIsVolumeAttributesClassServed := isVolumeAttributesClassServed
	defer func() {
		featureGateBlockVolumeSnapshotEnabled = origBlockVolumeSnapshotEnabled
		featureIsVACPolicyMutabilityEnabled = origVACPolicyMutabilityEnabled
		isVolumeAttributesClassServed = origIsVolumeAttributesClassServed
	}()

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			featureGateBlockVolumeSnapshotEnabled = test.blockVolumeSnapshotEnabled
			featureIsVACPolicyMutabilityEnabled = test.vacPolicyMutabilityEnabled
			if test.isVolumeAttributesClassServed != nil {
				isVolumeAttributesClassServed = test.isVolumeAttributesClassServed
			} else {
				isVolumeAttributesClassServed = origIsVolumeAttributesClassServed
			}

			resp := validatePVC(context.Background(), test.req)
			assert.Equal(t, test.expectedAllowed, resp.Allowed)
			if test.expectedReason != "" {
				assert.Equal(t, test.expectedReason, resp.Result.Reason)
			}
		})
	}
}

func TestValidateGuestPVCVACChange(t *testing.T) {
	oldVACName := "old-vac"
	newVACName := "new-vac"
	blockVolumeMode := corev1.PersistentVolumeBlock

	makeReq := func(operation admissionv1.Operation, oldVAC, newVAC *string,
		accessMode corev1.PersistentVolumeAccessMode,
		volMode *corev1.PersistentVolumeMode) *admissionv1.AdmissionRequest {
		makePVC := func(vac *string) *corev1.PersistentVolumeClaim {
			return &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: testFirstPVCName},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName:          &testStorageClassName,
					VolumeAttributesClassName: vac,
					AccessModes:               []corev1.PersistentVolumeAccessMode{accessMode},
					VolumeMode:                volMode,
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("5Gi")},
					},
				},
			}
		}
		oldRaw, err := json.Marshal(makePVC(oldVAC))
		assert.NoError(t, err)
		newRaw, err := json.Marshal(makePVC(newVAC))
		assert.NoError(t, err)
		return &admissionv1.AdmissionRequest{
			Kind:      metav1.GroupVersionKind{Kind: "PersistentVolumeClaim"},
			Operation: operation,
			OldObject: runtime.RawExtension{Raw: oldRaw},
			Object:    runtime.RawExtension{Raw: newRaw},
		}
	}

	tests := []struct {
		name                       string
		vacPolicyMutabilityEnabled bool
		req                        *admissionv1.AdmissionRequest
		expectedAllowed            bool
	}{
		{
			name:                       "VAC change denied on RWX file volume",
			vacPolicyMutabilityEnabled: true,
			req: makeReq(admissionv1.Update, &oldVACName, &newVACName,
				corev1.ReadWriteMany, &volumeMode),
			expectedAllowed: false,
		},
		{
			name:                       "VAC change denied on ROX file volume",
			vacPolicyMutabilityEnabled: true,
			req: makeReq(admissionv1.Update, &oldVACName, &newVACName,
				corev1.ReadOnlyMany, &volumeMode),
			expectedAllowed: false,
		},
		{
			name:                       "VAC change denied on file volume with VolumeMode unset",
			vacPolicyMutabilityEnabled: true,
			req:                        makeReq(admissionv1.Update, &oldVACName, &newVACName, corev1.ReadWriteMany, nil),
			expectedAllowed:            false,
		},
		{
			// A guest cluster has no RWX raw block volumes, so this is denied as a file volume
			// too. Kept to pin the behaviour, since the Supervisor quota webhook allows it.
			name:                       "VAC change denied on RWX Block volume in guest",
			vacPolicyMutabilityEnabled: true,
			req: makeReq(admissionv1.Update, &oldVACName, &newVACName,
				corev1.ReadWriteMany, &blockVolumeMode),
			expectedAllowed: false,
		},
		{
			name:                       "VAC change allowed on RWO block volume",
			vacPolicyMutabilityEnabled: true,
			req: makeReq(admissionv1.Update, &oldVACName, &newVACName,
				corev1.ReadWriteOnce, &volumeMode),
			expectedAllowed: true,
		},
		{
			name:                       "update without a VAC change allowed on RWX file volume",
			vacPolicyMutabilityEnabled: true,
			req: makeReq(admissionv1.Update, &oldVACName, &oldVACName,
				corev1.ReadWriteMany, &volumeMode),
			expectedAllowed: true,
		},
		{
			// Not an assertion that the VAC update takes effect: with the feature disabled a VAC
			// change is never honored, since ControllerModifyVolume returns Unimplemented. This
			// only pins that the file-volume check itself does not run.
			name:                       "file volume check not evaluated when feature is disabled",
			vacPolicyMutabilityEnabled: false,
			req: makeReq(admissionv1.Update, &oldVACName, &newVACName,
				corev1.ReadWriteMany, &volumeMode),
			expectedAllowed: true,
		},
		{
			name:                       "non-update operation on RWX file volume is skipped",
			vacPolicyMutabilityEnabled: true,
			req: makeReq(admissionv1.Delete, &oldVACName, &newVACName,
				corev1.ReadWriteMany, &volumeMode),
			expectedAllowed: true,
		},
	}

	origVACPolicyMutabilityEnabled := featureIsVACPolicyMutabilityEnabled
	origK8sClient := newK8sClient
	defer func() {
		featureIsVACPolicyMutabilityEnabled = origVACPolicyMutabilityEnabled
		newK8sClient = origK8sClient
	}()
	// Non file volume VAC changes also run the host local compatibility check, which reads
	// the live PVC and both VACs. Serve non host local ones.
	fakeClient := fake.NewClientset(
		&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: testFirstPVCName},
			Spec:       corev1.PersistentVolumeClaimSpec{VolumeAttributesClassName: &oldVACName},
		},
		&storagev1.VolumeAttributesClass{ObjectMeta: metav1.ObjectMeta{Name: oldVACName}},
		&storagev1.VolumeAttributesClass{ObjectMeta: metav1.ObjectMeta{Name: newVACName}},
	)
	newK8sClient = func(ctx context.Context) (clientset.Interface, error) { return fakeClient, nil }

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			featureIsVACPolicyMutabilityEnabled = test.vacPolicyMutabilityEnabled

			resp := validateGuestPVCVACChange(context.Background(), test.req)
			assert.Equal(t, test.expectedAllowed, resp.Allowed)
			if !test.expectedAllowed {
				assert.Equal(t, metav1.StatusReason(VACChangeFileVolumeErrorMessage), resp.Result.Reason)
			}
		})
	}
}

func TestDetectVACChange(t *testing.T) {
	vacA := "vac-a"
	vacB := "vac-b"

	tests := []struct {
		name            string
		oldVAC          *string
		newVAC          *string
		expectedChanged bool
		expectedOldVAC  string
		expectedNewVAC  string
	}{
		{name: "both nil", oldVAC: nil, newVAC: nil, expectedChanged: false},
		{name: "unset to set", oldVAC: nil, newVAC: &vacA, expectedChanged: true, expectedNewVAC: vacA},
		{name: "set to unset", oldVAC: &vacA, newVAC: nil, expectedChanged: true, expectedOldVAC: vacA},
		{name: "same value", oldVAC: &vacA, newVAC: &vacA, expectedChanged: false,
			expectedOldVAC: vacA, expectedNewVAC: vacA},
		{name: "different values", oldVAC: &vacA, newVAC: &vacB, expectedChanged: true,
			expectedOldVAC: vacA, expectedNewVAC: vacB},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			oldPVC := corev1.PersistentVolumeClaim{
				Spec: corev1.PersistentVolumeClaimSpec{VolumeAttributesClassName: test.oldVAC},
			}
			newPVC := corev1.PersistentVolumeClaim{
				Spec: corev1.PersistentVolumeClaimSpec{VolumeAttributesClassName: test.newVAC},
			}
			changed, oldVAC, newVAC := detectVACChange(oldPVC, newPVC)
			assert.Equal(t, test.expectedChanged, changed)
			assert.Equal(t, test.expectedOldVAC, oldVAC)
			assert.Equal(t, test.expectedNewVAC, newVAC)
		})
	}
}

func TestIsVolumeAttributesClassServed(t *testing.T) {
	tests := []struct {
		name           string
		resources      []*metav1.APIResourceList
		clientErr      error
		expectedServed bool
		expectErr      bool
	}{
		{
			name: "GA v1 serves VolumeAttributesClass",
			resources: []*metav1.APIResourceList{
				{GroupVersion: "storage.k8s.io/v1", APIResources: []metav1.APIResource{
					{Name: common.VolumeAttributesClassResourceName},
				}},
			},
			expectedServed: true,
		},
		{
			name: "beta v1beta1 only is not sufficient (GA required)",
			resources: []*metav1.APIResourceList{
				{GroupVersion: "storage.k8s.io/v1beta1", APIResources: []metav1.APIResource{
					{Name: common.VolumeAttributesClassResourceName},
				}},
			},
			expectedServed: false,
		},
		{
			name: "GA served without the volumeattributesclasses resource",
			resources: []*metav1.APIResourceList{
				{GroupVersion: "storage.k8s.io/v1", APIResources: []metav1.APIResource{{Name: "storageclasses"}}},
			},
			expectedServed: false,
		},
		{
			name:           "GA not served",
			resources:      []*metav1.APIResourceList{},
			expectedServed: false,
		},
		{
			name:      "client construction error propagates",
			clientErr: errors.New("failed to build client"),
			expectErr: true,
		},
	}

	origK8sClient := newK8sClient
	defer func() { newK8sClient = origK8sClient }()

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if test.clientErr != nil {
				newK8sClient = func(ctx context.Context) (clientset.Interface, error) {
					return nil, test.clientErr
				}
			} else {
				kubeClient := fake.NewClientset()
				kubeClient.Fake.Resources = test.resources
				newK8sClient = func(ctx context.Context) (clientset.Interface, error) {
					return kubeClient, nil
				}
			}

			served, err := isVolumeAttributesClassServed(context.Background())
			if test.expectErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, test.expectedServed, served)
		})
	}
}

// useFakeK8sClient makes the webhook use a fake clientset seeded with objects for the test.
func useFakeK8sClient(t *testing.T, objects ...runtime.Object) *fake.Clientset {
	client := fake.NewClientset(objects...)
	orig := newK8sClient
	newK8sClient = func(ctx context.Context) (clientset.Interface, error) { return client, nil }
	t.Cleanup(func() { newK8sClient = orig })
	return client
}

func testVAC(name string, hostLocal bool) *storagev1.VolumeAttributesClass {
	vac := &storagev1.VolumeAttributesClass{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if hostLocal {
		vac.Annotations = map[string]string{common.AnnHostLocalPolicy: "true"}
	}
	return vac
}

func testSC(name string, hostLocal bool) *storagev1.StorageClass {
	sc := &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if hostLocal {
		sc.Annotations = map[string]string{common.AnnHostLocalPolicy: "true"}
	}
	return sc
}

// testPVC returns a PVC as it exists in the API server. Pass nil to leave a field unset.
func testPVC(vacName, scName *string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: testFirstPVCName},
		Spec: corev1.PersistentVolumeClaimSpec{
			VolumeAttributesClassName: vacName,
			StorageClassName:          scName,
		},
	}
}

func TestValidateVACCompatibility(t *testing.T) {
	ctx := context.Background()
	oldVAC, oldSC, newVAC := "old-vac", "old-sc", "new-vac"
	modifiedPVC := *testPVC(&newVAC, nil)

	t.Run("WhenCreatingClientFails", func(t *testing.T) {
		// Setup
		orig := newK8sClient
		defer func() { newK8sClient = orig }()
		newK8sClient = func(ctx context.Context) (clientset.Interface, error) { return nil, errors.New("no client") }

		// Execute
		compatible, err := validateVACCompatibility(ctx, modifiedPVC)

		// Assert
		assert.False(t, compatible)
		assert.Error(t, err)
	})

	t.Run("WhenGettingPVCFails", func(t *testing.T) {
		// Setup
		client := useFakeK8sClient(t)
		client.PrependReactor("get", "persistentvolumeclaims",
			func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("API server error")
			})

		// Execute
		compatible, err := validateVACCompatibility(ctx, modifiedPVC)

		// Assert
		assert.False(t, compatible)
		assert.Error(t, err)
	})

	t.Run("WhenPVCDoesNotExist", func(t *testing.T) {
		// Setup
		useFakeK8sClient(t)

		// Execute
		compatible, err := validateVACCompatibility(ctx, modifiedPVC)

		// Assert
		assert.False(t, compatible)
		assert.NoError(t, err)
	})

	t.Run("WhenExistingVACDoesNotExist", func(t *testing.T) {
		// Setup - the PVC refers to a VAC that is missing
		useFakeK8sClient(t, testPVC(&oldVAC, nil), testVAC(newVAC, false))

		// Execute
		compatible, err := validateVACCompatibility(ctx, modifiedPVC)

		// Assert
		assert.False(t, compatible)
		assert.NoError(t, err)
	})

	t.Run("WhenExistingVACIsHostLocal", func(t *testing.T) {
		// Setup
		useFakeK8sClient(t, testPVC(&oldVAC, nil), testVAC(oldVAC, true), testVAC(newVAC, false))

		// Execute
		compatible, err := validateVACCompatibility(ctx, modifiedPVC)

		// Assert
		assert.False(t, compatible)
		assert.NoError(t, err)
	})

	t.Run("WhenExistingSCDoesNotExist", func(t *testing.T) {
		// Setup - the PVC has no VAC and refers to a StorageClass that is missing
		useFakeK8sClient(t, testPVC(nil, &oldSC), testVAC(newVAC, false))

		// Execute
		compatible, err := validateVACCompatibility(ctx, modifiedPVC)

		// Assert
		assert.False(t, compatible)
		assert.NoError(t, err)
	})

	t.Run("WhenExistingSCIsHostLocal", func(t *testing.T) {
		// Setup
		useFakeK8sClient(t, testPVC(nil, &oldSC), testSC(oldSC, true), testVAC(newVAC, false))

		// Execute
		compatible, err := validateVACCompatibility(ctx, modifiedPVC)

		// Assert
		assert.False(t, compatible)
		assert.NoError(t, err)
	})

	t.Run("empty VAC uses storage class", func(t *testing.T) {
		empty := ""
		useFakeK8sClient(t, testPVC(&empty, &oldSC), testSC(oldSC, false), testVAC(newVAC, false))
		compatible, err := validateVACCompatibility(ctx, modifiedPVC)
		require.NoError(t, err)
		require.True(t, compatible)
	})

	t.Run("empty storage class cannot supply a policy", func(t *testing.T) {
		empty := ""
		useFakeK8sClient(t, testPVC(nil, &empty), testVAC(newVAC, false))
		compatible, err := validateVACCompatibility(ctx, modifiedPVC)
		require.Error(t, err)
		require.False(t, compatible)
	})

	t.Run("WhenPVCHasNeitherVACNorSC", func(t *testing.T) {
		// Setup
		useFakeK8sClient(t, testPVC(nil, nil), testVAC(newVAC, false))

		// Execute
		compatible, err := validateVACCompatibility(ctx, modifiedPVC)

		// Assert
		assert.False(t, compatible)
		assert.Error(t, err)
	})

	t.Run("WhenNewVACDoesNotExist", func(t *testing.T) {
		// Setup
		useFakeK8sClient(t, testPVC(nil, &oldSC), testSC(oldSC, false))

		// Execute
		compatible, err := validateVACCompatibility(ctx, modifiedPVC)

		// Assert
		assert.False(t, compatible)
		assert.NoError(t, err)
	})

	t.Run("WhenNewVACIsHostLocal", func(t *testing.T) {
		// Setup
		useFakeK8sClient(t, testPVC(nil, &oldSC), testSC(oldSC, false), testVAC(newVAC, true))

		// Execute
		compatible, err := validateVACCompatibility(ctx, modifiedPVC)

		// Assert
		assert.False(t, compatible)
		assert.NoError(t, err)
	})

	t.Run("WhenCompatible", func(t *testing.T) {
		// Setup
		useFakeK8sClient(t, testPVC(&oldVAC, nil), testVAC(oldVAC, false), testVAC(newVAC, false))

		// Execute
		compatible, err := validateVACCompatibility(ctx, modifiedPVC)

		// Assert
		assert.True(t, compatible)
		assert.NoError(t, err)
	})
}

func TestValidateGuestPVCVACChangeHostLocal(t *testing.T) {
	oldVAC, newVAC := "old-vac", "new-vac"

	// An update request for a RWO PVC whose VAC changes from old-vac to new-vac.
	pvcRaw := func(vac *string) runtime.RawExtension {
		raw, err := json.Marshal(&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: testFirstPVCName},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes:               []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				VolumeAttributesClassName: vac,
			},
		})
		assert.NoError(t, err)
		return runtime.RawExtension{Raw: raw}
	}
	req := &admissionv1.AdmissionRequest{
		Operation: admissionv1.Update,
		OldObject: pvcRaw(&oldVAC),
		Object:    pvcRaw(&newVAC),
	}

	origFeature := featureIsVACPolicyMutabilityEnabled
	defer func() { featureIsVACPolicyMutabilityEnabled = origFeature }()
	featureIsVACPolicyMutabilityEnabled = true

	t.Run("WhenVACChangeIsCompatible", func(t *testing.T) {
		// Setup
		useFakeK8sClient(t, testPVC(&oldVAC, nil), testVAC(oldVAC, false), testVAC(newVAC, false))

		// Execute
		resp := validateGuestPVCVACChange(context.Background(), req)

		// Assert
		assert.True(t, resp.Allowed)
	})

	t.Run("WhenNewVACIsHostLocal", func(t *testing.T) {
		// Setup
		useFakeK8sClient(t, testPVC(&oldVAC, nil), testVAC(oldVAC, false), testVAC(newVAC, true))

		// Execute
		resp := validateGuestPVCVACChange(context.Background(), req)

		// Assert
		assert.False(t, resp.Allowed)
		assert.Equal(t, metav1.StatusReason(VACChangeHostLocalErrorMessage), resp.Result.Reason)
	})

	t.Run("WhenCompatibilityCheckFails", func(t *testing.T) {
		// Setup - the PVC has neither a VAC nor a StorageClass
		useFakeK8sClient(t, testPVC(nil, nil), testVAC(newVAC, false))

		// Execute
		resp := validateGuestPVCVACChange(context.Background(), req)

		// Assert
		assert.False(t, resp.Allowed)
		assert.Equal(t, metav1.StatusReason(VACChangeCompatibilityCheckFailedErrorMessage), resp.Result.Reason)
	})
}

// TestValidatePVCExpandLinkedClone verifies that a linked clone PVC cannot be expanded, and that a PVC that fell back
// to a full clone can, although it keeps its linked clone annotation.
func TestValidatePVCExpandLinkedClone(t *testing.T) {
	origLinkedCloneEnabled := featureIsLinkedCloneSupportEnabled
	origBlockVolumeSnapshotEnabled := featureGateBlockVolumeSnapshotEnabled
	origK8sClient := newK8sClient
	origSnapshotterClient := newSnapshotterClient
	defer func() {
		featureIsLinkedCloneSupportEnabled = origLinkedCloneEnabled
		featureGateBlockVolumeSnapshotEnabled = origBlockVolumeSnapshotEnabled
		newK8sClient = origK8sClient
		newSnapshotterClient = origSnapshotterClient
	}()
	featureIsLinkedCloneSupportEnabled = true
	featureGateBlockVolumeSnapshotEnabled = true
	// The PVC has no snapshots.
	newK8sClient = func(ctx context.Context) (clientset.Interface, error) {
		return fake.NewClientset(), nil
	}
	newSnapshotterClient = func(ctx context.Context) (snapshotterClientSet.Interface, error) {
		return snapshotclientfake.NewClientset(), nil
	}

	volumeMode := corev1.PersistentVolumeFilesystem
	storageClassName := "sc"
	expandRequest := func(t *testing.T, annotations map[string]string) *admissionv1.AdmissionRequest {
		pvc := func(size string) []byte {
			raw, err := json.Marshal(&corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "pvc", UID: "claim-uid", Annotations: annotations},
				Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: &storageClassName,
					VolumeName:       "pvc-claim-uid",
					AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					VolumeMode:       &volumeMode,
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(size)},
					},
				},
			})
			assert.NoError(t, err)
			return raw
		}
		return &admissionv1.AdmissionRequest{
			Kind:      metav1.GroupVersionKind{Kind: "PersistentVolumeClaim"},
			Operation: admissionv1.Update,
			OldObject: runtime.RawExtension{Raw: pvc("5Gi")},
			Object:    runtime.RawExtension{Raw: pvc("10Gi")},
		}
	}

	tests := []struct {
		name        string
		annotations map[string]string
		// linkedPV models an existing linked clone with a stale or manually set PVC record.
		linkedPV        bool
		verifiedPV      bool
		protectedPV     bool
		expectedAllowed bool
	}{
		{
			name:            "a PVC that is not a linked clone can be expanded",
			annotations:     map[string]string{},
			expectedAllowed: true,
		},
		{
			name:     "a linked clone without request metadata cannot be expanded",
			linkedPV: true,
		},
		{
			name:        "a historical fallback without request metadata can be expanded",
			annotations: map[string]string{common.AnnKeyLinkedCloneFallback: "true"},
			linkedPV:    true, verifiedPV: true, expectedAllowed: true,
		},
		{
			name:            "a linked clone PVC with fast-provisioning false cannot be expanded",
			annotations:     map[string]string{common.AnnKeyLinkedClone: "false"},
			linkedPV:        true,
			expectedAllowed: false,
		},
		{
			name:            "an ordinary PVC with stale fast provisioning metadata can be expanded",
			annotations:     map[string]string{common.AnnKeyLinkedClone: "false"},
			expectedAllowed: true,
		},
		{
			name: "a linked clone PVC that fell back to a full clone can be expanded",
			annotations: map[string]string{
				common.AnnKeyLinkedClone:         "true",
				common.AnnKeyLinkedCloneFallback: "true",
			},
			expectedAllowed: true,
		},
		{
			name: "a repaired historical full clone can be expanded",
			annotations: map[string]string{
				common.AnnKeyLinkedClone:         "false",
				common.AnnKeyLinkedCloneFallback: "true",
			},
			linkedPV:        true,
			verifiedPV:      true,
			expectedAllowed: true,
		},
		{
			name: "a genuine linked clone with a stale fallback record cannot be expanded",
			annotations: map[string]string{
				common.AnnKeyLinkedClone:         "true",
				common.AnnKeyLinkedCloneFallback: "true",
			},
			linkedPV:        true,
			expectedAllowed: false,
		},
		{
			name: "fallback markers cannot override an active dependency label",
			annotations: map[string]string{
				common.AnnKeyLinkedClone:         "true",
				common.AnnKeyLinkedCloneFallback: "true",
			},
			linkedPV:    true,
			verifiedPV:  true,
			protectedPV: true,
		},
		{
			name: "a linked clone PVC whose fallback annotation is not true cannot be expanded",
			annotations: map[string]string{
				common.AnnKeyLinkedClone:         "true",
				common.AnnKeyLinkedCloneFallback: "false",
			},
			linkedPV:        true,
			expectedAllowed: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pv := testGuestClonePV("pvc", test.linkedPV)
			if test.verifiedPV {
				pv.Annotations = map[string]string{common.AnnKeyLinkedCloneFallback: "true"}
			}
			if test.protectedPV {
				pv.Labels = map[string]string{common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID: "snapshot-uid"}
			}
			useFakeK8sClient(t, pv)
			resp := validatePVCForCluster(context.Background(), expandRequest(t, test.annotations), true)
			assert.Equal(t, test.expectedAllowed, resp.Allowed)
			if !test.expectedAllowed {
				assert.Equal(t, metav1.StatusReason(ExpandLinkedCloneVolumeErrorMessage), resp.Result.Reason)
			}
		})
	}

	t.Run("snapshot API unavailable", func(t *testing.T) {
		original := newSnapshotterClient
		t.Cleanup(func() { newSnapshotterClient = original })
		newSnapshotterClient = func(context.Context) (snapshotterClientSet.Interface, error) {
			return nil, errors.New("snapshot API unavailable")
		}
		req := expandRequest(t, map[string]string{common.AnnKeyLinkedClone: "true"})
		useFakeK8sClient(t, testGuestClonePV("pvc", true))
		for _, guest := range []bool{true, false} {
			resp := validatePVCForCluster(context.Background(), req, guest)
			require.False(t, resp.Allowed)
			assert.Equal(t, metav1.StatusReason(ExpandLinkedCloneVolumeErrorMessage), resp.Result.Reason)
		}
		useFakeK8sClient(t, testGuestClonePV("pvc", false))
		assert.True(t, validatePVCForCluster(context.Background(), expandRequest(t, nil), true).Allowed)
	})

	t.Run("supervisor expansion", func(t *testing.T) {
		for _, record := range []string{"", "false", "true"} {
			annotations := map[string]string{common.AnnKeyLinkedClone: "true"}
			if record != "" {
				annotations[common.AnnKeyLinkedCloneFallback] = record
			}
			resp := validatePVC(context.Background(), expandRequest(t, annotations))
			assert.Equal(t, record == "true", resp.Allowed, "fallback record %q", record)
		}
		assert.True(t, validatePVC(context.Background(), expandRequest(t, nil)).Allowed)
	})

	t.Run("guest metadata-only updates", func(t *testing.T) {
		annotated := expandRequest(t, map[string]string{common.AnnKeyLinkedClone: "false"}).OldObject
		ordinary := expandRequest(t, nil).OldObject
		req := expandRequest(t, nil)
		useFakeK8sClient(t, testGuestClonePV("pvc", false))
		req.OldObject, req.Object = ordinary, annotated
		assert.False(t, validatePVCForCluster(context.Background(), req, true).Allowed,
			"adding fast provisioning after PVC creation must be rejected")
		req.OldObject, req.Object = annotated, ordinary
		assert.True(t, validatePVCForCluster(context.Background(), req, true).Allowed,
			"an ordinary bound volume can have stale fast provisioning metadata removed")
		useFakeK8sClient(t, testGuestClonePV("pvc", true))
		assert.False(t, validatePVCForCluster(context.Background(), req, true).Allowed,
			"a genuine linked clone must keep its fast provisioning annotation")
	})
}

// TestValidateGuestPVCOperationSecondLevelLinkedClone verifies that a linked clone cannot be created from a snapshot of
// a linked clone, unless the source PVC fell back to a full clone: it keeps its linked clone annotation, but its volume
// is not a linked clone.
func TestValidateGuestPVCOperationSecondLevelLinkedClone(t *testing.T) {
	origLinkedCloneEnabled := featureIsLinkedCloneSupportEnabled
	origK8sClient := newK8sClient
	origSnapshotterClient := newSnapshotterClient
	t.Cleanup(func() {
		featureIsLinkedCloneSupportEnabled = origLinkedCloneEnabled
		newK8sClient = origK8sClient
		newSnapshotterClient = origSnapshotterClient
	})
	featureIsLinkedCloneSupportEnabled = true

	const (
		namespace         = "ns"
		storageClassName  = "sc"
		sourcePVCName     = "source-pvc"
		snapshotName      = "snapshot"
		linkedClonePVC    = "linked-clone-pvc"
		supervisorSCName  = "supervisor-sc"
		snapshotClassName = "snapshot-class"
	)
	str := func(s string) *string { return &s }
	ready := true
	size := corev1.VolumeResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("5Gi")},
	}

	tests := []struct {
		name              string
		sourceAnnotations map[string]string
		// linkedPV models an existing linked clone with a stale or manually set PVC record.
		linkedPV             bool
		expectedAllowed      bool
		expectedMessageMatch string
	}{
		{
			name:            "the source PVC is not a linked clone",
			expectedAllowed: true,
		},
		{
			name:                 "the source is a linked clone without request metadata",
			linkedPV:             true,
			expectedMessageMatch: "cannot create a LinkedClone",
		},
		{
			name:                 "the source PVC is a linked clone",
			sourceAnnotations:    map[string]string{common.AnnKeyLinkedClone: "true"},
			linkedPV:             true,
			expectedAllowed:      false,
			expectedMessageMatch: "cannot create a LinkedClone",
		},
		{
			name: "the source PVC is a linked clone that fell back to a full clone",
			sourceAnnotations: map[string]string{
				common.AnnKeyLinkedClone:         "true",
				common.AnnKeyLinkedCloneFallback: "true",
			},
			expectedAllowed: true,
		},
		{
			name: "the source PVC is a genuine linked clone with a stale fallback record",
			sourceAnnotations: map[string]string{
				common.AnnKeyLinkedClone:         "true",
				common.AnnKeyLinkedCloneFallback: "true",
			},
			linkedPV:             true,
			expectedAllowed:      false,
			expectedMessageMatch: "cannot create a LinkedClone",
		},
		{
			name: "the source PVC is a linked clone whose fallback annotation is not true",
			sourceAnnotations: map[string]string{
				common.AnnKeyLinkedClone:         "true",
				common.AnnKeyLinkedCloneFallback: "false",
			},
			linkedPV:             true,
			expectedAllowed:      false,
			expectedMessageMatch: "cannot create a LinkedClone",
		},
		{
			// pvCSI provisions a linked clone for a guest PVC that has the annotation, whatever its value.
			name:                 "the source PVC is a linked clone with the annotation set to false",
			sourceAnnotations:    map[string]string{common.AnnKeyLinkedClone: "false"},
			linkedPV:             true,
			expectedAllowed:      false,
			expectedMessageMatch: "cannot create a LinkedClone",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			kubeClient := fake.NewClientset(
				&storagev1.StorageClass{
					ObjectMeta: metav1.ObjectMeta{Name: storageClassName},
					Parameters: map[string]string{common.AttributeSupervisorStorageClass: supervisorSCName},
				},
				&corev1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{Name: sourcePVCName, Namespace: namespace, UID: "claim-uid",
						Annotations: tt.sourceAnnotations},
					Spec: corev1.PersistentVolumeClaimSpec{StorageClassName: str(storageClassName),
						Resources: size, VolumeName: "pvc-claim-uid"},
					Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
				}, testGuestClonePV(sourcePVCName, tt.linkedPV))
			snapshotClient := snapshotclientfake.NewClientset(&snapshotv1.VolumeSnapshot{
				ObjectMeta: metav1.ObjectMeta{Name: snapshotName, Namespace: namespace},
				Spec: snapshotv1.VolumeSnapshotSpec{
					Source:                  snapshotv1.VolumeSnapshotSource{PersistentVolumeClaimName: str(sourcePVCName)},
					VolumeSnapshotClassName: str(snapshotClassName),
				},
				Status: &snapshotv1.VolumeSnapshotStatus{ReadyToUse: &ready},
			})
			newK8sClient = func(ctx context.Context) (clientset.Interface, error) { return kubeClient, nil }
			newSnapshotterClient = func(ctx context.Context) (snapshotterClientSet.Interface, error) {
				return snapshotClient, nil
			}

			raw, err := json.Marshal(&corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: linkedClonePVC, Namespace: namespace,
					Annotations: map[string]string{common.AnnKeyLinkedClone: "false"}},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: str(storageClassName),
					AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Resources:        size,
					DataSource: &corev1.TypedLocalObjectReference{
						APIGroup: str("snapshot.storage.k8s.io"), Kind: "VolumeSnapshot", Name: snapshotName,
					},
				},
			})
			require.NoError(t, err)

			resp := validateGuestPVCOperation(context.Background(), &admissionv1.AdmissionRequest{
				Kind:      metav1.GroupVersionKind{Kind: "PersistentVolumeClaim"},
				Operation: admissionv1.Create,
				Namespace: namespace,
				Name:      linkedClonePVC,
				Object:    runtime.RawExtension{Raw: raw},
			})
			assert.Equal(t, tt.expectedAllowed, resp.Allowed, "response: %+v", resp.Result)
			if !tt.expectedAllowed {
				assert.Contains(t, resp.Result.Message, tt.expectedMessageMatch)
			}
		})
	}
}

func testGuestClonePV(pvcName string, linked bool) *corev1.PersistentVolume {
	attributes := map[string]string{common.AttributeDiskType: common.DiskTypeBlockVolume}
	if linked {
		attributes[common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID] = "snapshot-uid"
	}
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-claim-uid"},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{Namespace: "ns", Name: pvcName, UID: "claim-uid"},
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{
				Driver: "csi.vsphere.vmware.com", VolumeHandle: "guest-cluster-claim-uid", VolumeAttributes: attributes,
			}},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	}
}
