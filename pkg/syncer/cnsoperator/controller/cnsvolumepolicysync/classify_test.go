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

package cnsvolumepolicysync

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cnstypes "github.com/vmware/govmomi/cns/types"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	apitypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	cnsoperatorapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	clusterspiv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/clusterstoragepolicyinfo/v1alpha1"
	policysyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	storagepolicyv1alpha3 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagepolicy/v1alpha3"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

func strPtr(s string) *string { return &s }

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(s))
	require.NoError(t, storagev1.AddToScheme(s))
	require.NoError(t, cnsoperatorapis.AddToScheme(s))
	return s
}

func makeTestPolicySnapshot(t *testing.T, objs ...runtime.Object) *policySnapshot {
	t.Helper()
	cli := fake.NewClientBuilder().WithScheme(testScheme(t)).WithRuntimeObjects(objs...).Build()
	snap, err := loadPolicySnapshot(context.Background(), cli, "vmware-system-csi", []string{"ns-a", "ns-no-quota"})
	require.NoError(t, err)
	return snap
}

func TestDetectVKSBackedPVC(t *testing.T) {
	t.Run("supervisor PVC without VKS markers", func(t *testing.T) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-1", Namespace: "ns-a"},
		}
		info := detectVKSBackedPVC(pvc)
		assert.False(t, info.isVKS)
		assert.Empty(t, info.guestCluster)
	})

	t.Run("full guest-cluster-pvc annotation", func(t *testing.T) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sv-pvc",
				Namespace: "ns-a",
				Annotations: map[string]string{
					common.AnnKeyGuestClusterPvc: `{"clusterId":"gc-uid","clusterName":"vks-prod",` +
						`"namespace":"app-ns","name":"data-0"}`,
				},
			},
		}
		info := detectVKSBackedPVC(pvc)
		assert.True(t, info.isVKS)
		assert.Equal(t, "vks-prod", info.guestCluster)
		assert.Equal(t, "gc-uid", info.guestClusterID)
		assert.Equal(t, "app-ns", info.guestPVCNamespace)
		assert.Equal(t, "data-0", info.guestPVCName)
	})

	t.Run("malformed guest-cluster-pvc annotation still fails closed as VKS", func(t *testing.T) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sv-pvc",
				Namespace: "ns-a",
				Annotations: map[string]string{
					common.AnnKeyGuestClusterPvc: "{not-json",
				},
			},
		}
		info := detectVKSBackedPVC(pvc)
		assert.True(t, info.isVKS)
	})

	t.Run("TKGService label only", func(t *testing.T) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sv-pvc",
				Namespace: "ns-a",
				Labels: map[string]string{
					"vks-prod/TKGService": "cluster-uid-123",
				},
			},
		}
		info := detectVKSBackedPVC(pvc)
		assert.True(t, info.isVKS)
		assert.Equal(t, "vks-prod", info.guestCluster)
		assert.Equal(t, "cluster-uid-123", info.guestClusterID)
		assert.Empty(t, info.guestPVCNamespace)
		assert.Empty(t, info.guestPVCName)
	})

	t.Run("annotation lacking cluster name falls back to TKGService label", func(t *testing.T) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sv-pvc",
				Namespace: "ns-a",
				Annotations: map[string]string{
					common.AnnKeyGuestClusterPvc: `{"namespace":"app-ns","name":"data-0"}`,
				},
				Labels: map[string]string{
					"vks-fallback/TKGService": "uid-fb",
				},
			},
		}
		info := detectVKSBackedPVC(pvc)
		assert.True(t, info.isVKS)
		assert.Equal(t, "vks-fallback", info.guestCluster)
		assert.Equal(t, "uid-fb", info.guestClusterID)
		assert.Equal(t, "app-ns", info.guestPVCNamespace)
		assert.Equal(t, "data-0", info.guestPVCName)
	})
}

func TestClassifyPVCTable(t *testing.T) {
	scA := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "sc-a", UID: "sc-a-uid"},
		Provisioner: common.VSphereCSIDriverName,
		Parameters:  map[string]string{"storagePolicyID": "policy-a"},
	}
	scEnc := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "sc-enc", UID: "sc-enc-uid"},
		Provisioner: common.VSphereCSIDriverName,
		Parameters:  map[string]string{"storagePolicyID": "policy-enc"},
	}
	scNoPolicy := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "sc-nopolicy", UID: "sc-np-uid"},
		Provisioner: common.VSphereCSIDriverName,
	}
	vacA := &storagev1.VolumeAttributesClass{
		ObjectMeta: metav1.ObjectMeta{Name: "vac-a", UID: "vac-a-uid"},
		DriverName: common.VSphereCSIDriverName,
		Parameters: map[string]string{"storagePolicyID": "policy-a"},
	}
	vacB := &storagev1.VolumeAttributesClass{
		ObjectMeta: metav1.ObjectMeta{Name: "vac-b", UID: "vac-b-uid"},
		DriverName: common.VSphereCSIDriverName,
		Parameters: map[string]string{"storagePolicyID": "policy-b"},
	}
	vacEncB := &storagev1.VolumeAttributesClass{
		ObjectMeta: metav1.ObjectMeta{Name: "vac-enc-b", UID: "vac-enc-b-uid"},
		DriverName: common.VSphereCSIDriverName,
		Parameters: map[string]string{"storagePolicyID": "policy-enc-b"},
	}
	vacAmbig1 := &storagev1.VolumeAttributesClass{
		ObjectMeta: metav1.ObjectMeta{Name: "vac-ambig-1", UID: "vac-a1-uid"},
		DriverName: common.VSphereCSIDriverName,
		Parameters: map[string]string{"storagePolicyID": "policy-ambig"},
	}
	vacAmbig2 := &storagev1.VolumeAttributesClass{
		ObjectMeta: metav1.ObjectMeta{Name: "vac-ambig-2", UID: "vac-a2-uid"},
		DriverName: common.VSphereCSIDriverName,
		Parameters: map[string]string{"storagePolicyID": "policy-ambig"},
	}
	vacPref1 := &storagev1.VolumeAttributesClass{
		ObjectMeta: metav1.ObjectMeta{Name: "vac-pref-old", UID: "vac-p1-uid"},
		DriverName: common.VSphereCSIDriverName,
		Parameters: map[string]string{"storagePolicyID": "policy-pref"},
	}
	vacPref2 := &storagev1.VolumeAttributesClass{
		ObjectMeta: metav1.ObjectMeta{Name: "vac-pref-canonical", UID: "vac-p2-uid"},
		DriverName: common.VSphereCSIDriverName,
		Parameters: map[string]string{"storagePolicyID": "policy-pref"},
	}
	cspiPref := &clusterspiv1alpha1.ClusterStoragePolicyInfo{
		ObjectMeta: metav1.ObjectMeta{Name: "vac-pref-old"},
		Status:     clusterspiv1alpha1.ClusterStoragePolicyInfoStatus{VolumeClassName: "vac-pref-canonical"},
	}
	encCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      encryptedStorageClassNamesConfigMap,
			Namespace: "vmware-system-csi",
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: storagev1.SchemeGroupVersion.String(),
					Kind:       storageClassKind,
					Name:       scEnc.Name,
					UID:        scEnc.UID,
				},
				{
					APIVersion: storagev1.SchemeGroupVersion.String(),
					Kind:       volumeAttributesClassKind,
					Name:       vacEncB.Name,
					UID:        vacEncB.UID,
				},
			},
		},
	}
	spqB := &storagepolicyv1alpha3.StoragePolicyQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "spq-b", Namespace: "ns-a"},
		Spec:       storagepolicyv1alpha3.StoragePolicyQuotaSpec{StoragePolicyId: "policy-b"},
	}
	spqPref := &storagepolicyv1alpha3.StoragePolicyQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "spq-pref", Namespace: "ns-a"},
		Spec:       storagepolicyv1alpha3.StoragePolicyQuotaSpec{StoragePolicyId: "policy-pref"},
	}
	spqEncB := &storagepolicyv1alpha3.StoragePolicyQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "spq-enc-b", Namespace: "ns-a"},
		Spec:       storagepolicyv1alpha3.StoragePolicyQuotaSpec{StoragePolicyId: "policy-enc-b"},
	}

	policies := makeTestPolicySnapshot(t,
		scA, scEnc, scNoPolicy,
		vacA, vacB, vacEncB, vacAmbig1, vacAmbig2, vacPref1, vacPref2,
		cspiPref, encCM, spqB, spqPref, spqEncB,
	)

	basePVC := func() *corev1.PersistentVolumeClaim {
		return &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-1", Namespace: "ns-a", UID: apitypes.UID("pvc-uid-1")},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName: strPtr("sc-a"),
			},
		}
	}

	cnsB := &cnsVolumeTruth{
		volumeID:         "vol-1",
		policyID:         "policy-b",
		complianceStatus: "compliant",
		volumeType:       string(cnstypes.CnsVolumeTypeBlock),
	}

	tests := []struct {
		name             string
		buildInput       func() classifyInput
		wantInSync       bool
		wantState        policysyncv1alpha1.VolumeSyncState
		wantReason       string
		wantTargetVAC    string
		wantGuestCluster string
		wantGuestPVCName string
		wantCompliance   string
		wantMsgSubstr    string
	}{
		{
			name: "volume missing from CNS",
			buildInput: func() classifyInput {
				return classifyInput{pvc: basePVC(), volumeID: "vol-missing", cnsVol: nil, policies: policies}
			},
			wantState:  policysyncv1alpha1.VolumeSyncStateSkipped,
			wantReason: policysyncv1alpha1.ReasonVolumeNotFoundInCNS,
		},
		{
			name: "CNS file volume",
			buildInput: func() classifyInput {
				return classifyInput{
					pvc: basePVC(), volumeID: "vol-file",
					cnsVol: &cnsVolumeTruth{
						volumeID:   "vol-file",
						policyID:   "policy-b",
						volumeType: string(cnstypes.CnsVolumeTypeFile),
					},
					policies: policies,
				}
			},
			wantState:  policysyncv1alpha1.VolumeSyncStateSkipped,
			wantReason: policysyncv1alpha1.ReasonFileVolume,
		},
		{
			name: "unknown effective policy when SC missing",
			buildInput: func() classifyInput {
				p := basePVC()
				p.Spec.StorageClassName = strPtr("sc-deleted")
				return classifyInput{pvc: p, volumeID: "vol-1", cnsVol: cnsB, policies: policies}
			},
			wantState:  policysyncv1alpha1.VolumeSyncStateSkipped,
			wantReason: policysyncv1alpha1.ReasonUnknownEffectivePolicy,
		},
		{
			name: "unknown effective policy when SC has no storagePolicyID",
			buildInput: func() classifyInput {
				p := basePVC()
				p.Spec.StorageClassName = strPtr("sc-nopolicy")
				return classifyInput{pvc: p, volumeID: "vol-1", cnsVol: cnsB, policies: policies}
			},
			wantState:  policysyncv1alpha1.VolumeSyncStateSkipped,
			wantReason: policysyncv1alpha1.ReasonUnknownEffectivePolicy,
		},
		{
			name: "unknown effective policy when VAC missing",
			buildInput: func() classifyInput {
				p := basePVC()
				p.Spec.VolumeAttributesClassName = strPtr("vac-deleted")
				return classifyInput{pvc: p, volumeID: "vol-1", cnsVol: cnsB, policies: policies}
			},
			wantState:  policysyncv1alpha1.VolumeSyncStateSkipped,
			wantReason: policysyncv1alpha1.ReasonUnknownEffectivePolicy,
		},
		{
			name: "in sync via StorageClass (case-insensitive policy ID)",
			buildInput: func() classifyInput {
				return classifyInput{
					pvc: basePVC(), volumeID: "vol-1",
					cnsVol: &cnsVolumeTruth{
						volumeID:   "vol-1",
						policyID:   "POLICY-A",
						volumeType: string(cnstypes.CnsVolumeTypeBlock),
					},
					policies: policies,
				}
			},
			wantInSync: true,
		},
		{
			name: "in sync via VAC overriding StorageClass",
			buildInput: func() classifyInput {
				p := basePVC()
				p.Spec.VolumeAttributesClassName = strPtr("vac-b")
				return classifyInput{pvc: p, volumeID: "vol-1", cnsVol: cnsB, policies: policies}
			},
			wantInSync: true,
		},
		{
			name: "VKS node disk owned by VirtualMachine omits guestCluster",
			buildInput: func() classifyInput {
				p := basePVC()
				p.OwnerReferences = []metav1.OwnerReference{{Kind: common.OwnerKindVirtualMachine, Name: "node-vm"}}
				p.Labels = map[string]string{"vks-a/TKGService": "gc-uid"}
				return classifyInput{pvc: p, volumeID: "vol-1", cnsVol: cnsB, policies: policies}
			},
			wantState:        policysyncv1alpha1.VolumeSyncStateSkipped,
			wantReason:       policysyncv1alpha1.ReasonVKSNodeVolume,
			wantGuestCluster: "",
		},
		{
			name: "VKS node disk owned by VSphereMachine",
			buildInput: func() classifyInput {
				p := basePVC()
				p.OwnerReferences = []metav1.OwnerReference{{Kind: common.OwnerKindVSphereMachine, Name: "machine-1"}}
				return classifyInput{pvc: p, volumeID: "vol-1", cnsVol: cnsB, policies: policies}
			},
			wantState:  policysyncv1alpha1.VolumeSyncStateSkipped,
			wantReason: policysyncv1alpha1.ReasonVKSNodeVolume,
		},
		{
			name: "attached PVC (VKS-backed still records guest cluster)",
			buildInput: func() classifyInput {
				p := basePVC()
				p.Annotations = map[string]string{
					common.AnnKeyGuestClusterPvc: `{"clusterId":"gc-1","clusterName":"vks-1","namespace":"app","name":"db-0"}`,
				}
				return classifyInput{pvc: p, volumeID: "vol-1", cnsVol: cnsB, attached: true, policies: policies}
			},
			wantState:        policysyncv1alpha1.VolumeSyncStateSkipped,
			wantReason:       policysyncv1alpha1.ReasonAttached,
			wantGuestCluster: "vks-1",
			wantGuestPVCName: "db-0",
		},
		{
			name: "covered by StoragePolicyChange names the SPC",
			buildInput: func() classifyInput {
				return classifyInput{
					pvc: basePVC(), volumeID: "vol-1", cnsVol: cnsB,
					coveringSPC: "move-to-gold", hasMigrationPair: true, policies: policies,
				}
			},
			wantState:     policysyncv1alpha1.VolumeSyncStateSkipped,
			wantReason:    policysyncv1alpha1.ReasonManagedByStoragePolicyChange,
			wantMsgSubstr: "ns-a/move-to-gold",
		},
		{
			name: "ModifyVolumeStatus set",
			buildInput: func() classifyInput {
				p := basePVC()
				p.Status.ModifyVolumeStatus = &corev1.ModifyVolumeStatus{Status: corev1.PersistentVolumeClaimModifyVolumeInProgress}
				return classifyInput{pvc: p, volumeID: "vol-1", cnsVol: cnsB, policies: policies}
			},
			wantState:  policysyncv1alpha1.VolumeSyncStateSkipped,
			wantReason: policysyncv1alpha1.ReasonModifyInProgress,
		},
		{
			name: "unapplied user VAC before csi-resizer sets status",
			buildInput: func() classifyInput {
				p := basePVC()
				p.Spec.VolumeAttributesClassName = strPtr("vac-a")
				p.Status.CurrentVolumeAttributesClassName = strPtr("vac-b")
				return classifyInput{pvc: p, volumeID: "vol-1", cnsVol: cnsB, policies: policies}
			},
			wantState:  policysyncv1alpha1.VolumeSyncStateSkipped,
			wantReason: policysyncv1alpha1.ReasonModifyInProgress,
		},
		{
			name: "migration-cr pair present without SPC label",
			buildInput: func() classifyInput {
				return classifyInput{
					pvc: basePVC(), volumeID: "vol-1", cnsVol: cnsB,
					hasMigrationPair: true, policies: policies,
				}
			},
			wantState:  policysyncv1alpha1.VolumeSyncStateSkipped,
			wantReason: policysyncv1alpha1.ReasonModifyInProgress,
		},
		{
			name: "no VAC for CNS policy",
			buildInput: func() classifyInput {
				return classifyInput{
					pvc: basePVC(), volumeID: "vol-1",
					cnsVol: &cnsVolumeTruth{
						volumeID:   "vol-1",
						policyID:   "policy-no-vac",
						volumeType: string(cnstypes.CnsVolumeTypeBlock),
					},
					policies: policies,
				}
			},
			wantState:  policysyncv1alpha1.VolumeSyncStateSkipped,
			wantReason: policysyncv1alpha1.ReasonNoVACForPolicy,
		},
		{
			name: "ambiguous VACs with no canonical match",
			buildInput: func() classifyInput {
				return classifyInput{
					pvc: basePVC(), volumeID: "vol-1",
					cnsVol: &cnsVolumeTruth{
						volumeID:   "vol-1",
						policyID:   "policy-ambig",
						volumeType: string(cnstypes.CnsVolumeTypeBlock),
					},
					policies: policies,
				}
			},
			wantState:  policysyncv1alpha1.VolumeSyncStateSkipped,
			wantReason: policysyncv1alpha1.ReasonAmbiguousVAC,
		},
		{
			name: "canonical VAC from ClusterStoragePolicyInfo breaks tie",
			buildInput: func() classifyInput {
				return classifyInput{
					pvc: basePVC(), volumeID: "vol-1",
					cnsVol: &cnsVolumeTruth{
						volumeID:         "vol-1",
						policyID:         "policy-pref",
						complianceStatus: "outOfDate",
						volumeType:       string(cnstypes.CnsVolumeTypeBlock),
					},
					policies: policies,
				}
			},
			wantState:      policysyncv1alpha1.VolumeSyncStatePlanned,
			wantTargetVAC:  "vac-pref-canonical",
			wantCompliance: "outOfDate",
		},
		{
			name: "policy not assigned to namespace",
			buildInput: func() classifyInput {
				p := basePVC()
				p.Namespace = "ns-no-quota"
				return classifyInput{pvc: p, volumeID: "vol-1", cnsVol: cnsB, policies: policies}
			},
			wantState:     policysyncv1alpha1.VolumeSyncStateSkipped,
			wantReason:    policysyncv1alpha1.ReasonPolicyNotAssignedToNamespace,
			wantMsgSubstr: "StoragePolicyQuota in namespace ns-no-quota",
		},
		{
			name: "encrypted PVC moving to non-encryption VAC is skipped (A4)",
			buildInput: func() classifyInput {
				p := basePVC()
				p.Spec.StorageClassName = strPtr("sc-enc")
				p.Annotations = map[string]string{crypto.PVCEncryptionClassAnnotationName: "enc-class-1"}
				return classifyInput{pvc: p, volumeID: "vol-1", cnsVol: cnsB, policies: policies}
			},
			wantState:  policysyncv1alpha1.VolumeSyncStateSkipped,
			wantReason: policysyncv1alpha1.ReasonEncryptionPolicyMismatch,
		},
		{
			name: "encrypted PVC moving to encrypted target VAC is Planned",
			buildInput: func() classifyInput {
				p := basePVC()
				p.Spec.StorageClassName = strPtr("sc-enc")
				p.Annotations = map[string]string{crypto.PVCEncryptionClassAnnotationName: "enc-class-1"}
				return classifyInput{
					pvc: p, volumeID: "vol-1",
					cnsVol: &cnsVolumeTruth{
						volumeID:   "vol-1",
						policyID:   "policy-enc-b",
						volumeType: string(cnstypes.CnsVolumeTypeBlock),
					},
					policies: policies,
				}
			},
			wantState:     policysyncv1alpha1.VolumeSyncStatePlanned,
			wantTargetVAC: "vac-enc-b",
		},
		{
			name: "unencrypted PVC with EncryptionClass annotation moving to non-encryption VAC is Planned",
			buildInput: func() classifyInput {
				p := basePVC()
				p.Annotations = map[string]string{crypto.PVCEncryptionClassAnnotationName: "enc-class-1"}
				return classifyInput{pvc: p, volumeID: "vol-1", cnsVol: cnsB, policies: policies}
			},
			wantState:     policysyncv1alpha1.VolumeSyncStatePlanned,
			wantTargetVAC: "vac-b",
		},
		{
			name: "VKS-backed PVC skipped with GuestClusterUnavailable when allowVKSPath is false (PR 2)",
			buildInput: func() classifyInput {
				p := basePVC()
				p.Labels = map[string]string{"vks-prod/TKGService": "gc-uid"}
				return classifyInput{pvc: p, volumeID: "vol-1", cnsVol: cnsB, policies: policies, allowVKSPath: false}
			},
			wantState:        policysyncv1alpha1.VolumeSyncStateSkipped,
			wantReason:       policysyncv1alpha1.ReasonGuestClusterUnavailable,
			wantTargetVAC:    "vac-b",
			wantGuestCluster: "vks-prod",
		},
		{
			name: "VKS-backed PVC Planned when allowVKSPath is true",
			buildInput: func() classifyInput {
				p := basePVC()
				p.Labels = map[string]string{"vks-prod/TKGService": "gc-uid"}
				return classifyInput{pvc: p, volumeID: "vol-1", cnsVol: cnsB, policies: policies, allowVKSPath: true,
					guest: guestVolumeMetadata{clusterID: "gc-uid", namespace: "app-ns", name: "data-0", uid: "claim-uid"}}
			},
			wantState:        policysyncv1alpha1.VolumeSyncStatePlanned,
			wantTargetVAC:    "vac-b",
			wantGuestCluster: "vks-prod",
		},
		{
			name: "plain Supervisor PVC Planned with previousVAC",
			buildInput: func() classifyInput {
				p := basePVC()
				p.Spec.VolumeAttributesClassName = strPtr("vac-a")
				p.Status.CurrentVolumeAttributesClassName = strPtr("vac-a")
				return classifyInput{pvc: p, volumeID: "vol-1", cnsVol: cnsB, policies: policies}
			},
			wantState:      policysyncv1alpha1.VolumeSyncStatePlanned,
			wantTargetVAC:  "vac-b",
			wantCompliance: "compliant",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res := classifyPVC(tc.buildInput())
			assert.Equal(t, tc.wantInSync, res.inSync)
			if tc.wantInSync {
				return
			}
			assert.Equal(t, tc.wantState, res.state)
			assert.Equal(t, tc.wantReason, res.reason)
			assert.True(t, policysyncv1alpha1.IsAllowedReason(res.state, res.reason),
				"state=%s reason=%s must be allowed by API", res.state, res.reason)
			if tc.wantTargetVAC != "" {
				assert.Equal(t, tc.wantTargetVAC, res.targetVAC)
			}
			assert.Equal(t, tc.wantGuestCluster, res.guestCluster)
			if tc.wantGuestPVCName != "" {
				assert.Equal(t, tc.wantGuestPVCName, res.guestPVCName)
			}
			if tc.wantCompliance != "" {
				assert.Equal(t, tc.wantCompliance, res.complianceStatus)
			}
			if tc.wantMsgSubstr != "" {
				assert.Contains(t, res.message, tc.wantMsgSubstr)
			}
		})
	}
}
