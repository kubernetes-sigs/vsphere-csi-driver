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
	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/informers"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apigate"
	cnsoperatorapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	cnsnodevmattachmentv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmattachment/v1alpha1"
	cnsnodevmbatchattachmentv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

func TestLoadAttachmentSnapshotAllSources(t *testing.T) {
	ctx := context.Background()

	va := &storagev1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: "va-podvm"},
		Spec: storagev1.VolumeAttachmentSpec{
			Source: storagev1.VolumeAttachmentSource{
				PersistentVolumeName: strPtr("pv-podvm"),
			},
		},
	}

	vmScheme := runtime.NewScheme()
	require.NoError(t, vmoperatortypes.AddToScheme(vmScheme))
	vm := &vmoperatortypes.VirtualMachine{
		ObjectMeta: metav1.ObjectMeta{Name: "node-vm-1", Namespace: "ns-a"},
		Spec: vmoperatortypes.VirtualMachineSpec{
			Volumes: []vmoperatortypes.VirtualMachineVolume{
				{
					Name: "disk-spec",
					VirtualMachineVolumeSource: vmoperatortypes.VirtualMachineVolumeSource{
						PersistentVolumeClaim: &vmoperatortypes.PersistentVolumeClaimVolumeSource{
							PersistentVolumeClaimVolumeSource: corev1.PersistentVolumeClaimVolumeSource{
								ClaimName: "pvc-vm-spec",
							},
						},
					},
				},
			},
		},
		Status: vmoperatortypes.VirtualMachineStatus{
			Volumes: []vmoperatortypes.VirtualMachineVolumeStatus{
				{Name: "disk-spec", Attached: true},
				{Name: "data-disk:detaching", Attached: true},
				{Name: "legacy-disk:detaching", Attached: true},
			},
		},
	}
	vmClient := fake.NewClientBuilder().WithScheme(vmScheme).WithObjects(vm).Build()

	cnsScheme := runtime.NewScheme()
	require.NoError(t, cnsoperatorapis.AddToScheme(cnsScheme))
	batchAtt := &cnsnodevmbatchattachmentv1alpha1.CnsNodeVMBatchAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: "batch-1", Namespace: "ns-a"},
		Spec: cnsnodevmbatchattachmentv1alpha1.CnsNodeVMBatchAttachmentSpec{
			Volumes: []cnsnodevmbatchattachmentv1alpha1.VolumeSpec{
				{
					Name: "b-spec",
					PersistentVolumeClaim: cnsnodevmbatchattachmentv1alpha1.PersistentVolumeClaimSpec{
						ClaimName: "pvc-batch-spec",
					},
				},
			},
		},
		Status: cnsnodevmbatchattachmentv1alpha1.CnsNodeVMBatchAttachmentStatus{
			VolumeStatus: []cnsnodevmbatchattachmentv1alpha1.VolumeStatus{
				{
					Name: "data-disk:detaching",
					PersistentVolumeClaim: cnsnodevmbatchattachmentv1alpha1.PersistentVolumeClaimStatus{
						ClaimName: "pvc-batch-status",
					},
				},
			},
		},
	}
	now := metav1.Now()
	legacyAtt := &cnsnodevmattachmentv1alpha1.CnsNodeVmAttachment{
		ObjectMeta: metav1.ObjectMeta{
			Name: "legacy-1", Namespace: "ns-a",
			DeletionTimestamp: &now,
			Finalizers:        []string{cnsoperatortypes.CNSFinalizer},
		},
		Spec: cnsnodevmattachmentv1alpha1.CnsNodeVmAttachmentSpec{
			VolumeName: "pvc-legacy",
		},
	}
	cnsClient := fake.NewClientBuilder().WithScheme(cnsScheme).WithObjects(batchAtt, legacyAtt).Build()

	k8sClient := k8sfake.NewSimpleClientset(va)

	// Test both nil vaLister (direct API list fallback) and cached vaLister.
	factory := informers.NewSharedInformerFactory(k8sClient, 0)
	vaLister := factory.Storage().V1().VolumeAttachments().Lister()
	stopCh := make(chan struct{})
	defer close(stopCh)
	factory.Start(stopCh)
	factory.WaitForCacheSync(stopCh)

	for _, tc := range []struct {
		name     string
		vaLister interface{}
		useCache bool
	}{
		{name: "direct VolumeAttachment list fallback", useCache: false},
		{name: "cached VolumeAttachment lister", useCache: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var lister = vaLister
			if !tc.useCache {
				lister = nil
			}
			snap, err := loadAttachmentSnapshot(ctx, []string{"ns-a"}, k8sClient, lister, cnsClient, vmClient)
			require.NoError(t, err)

			assert.True(t, snap.isAttached(&corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "pvc-podvm", Namespace: "ns-a"},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-podvm"},
			}))
			// VM Service volume names can collide with unrelated PVCs. During detach
			// only the batch status or deleting legacy attachment still names the claim.
			for name, want := range map[string]bool{
				"pvc-vm-spec":      true,
				"pvc-batch-spec":   true,
				"pvc-batch-status": true,
				"pvc-legacy":       true,
				"disk-spec":        false,
				"data-disk":        false,
				"legacy-disk":      false,
			} {
				pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns-a"}}
				assert.Equal(t, want, snap.isAttached(pvc), "scan for %s", name)
				fresh, err := isPVCAttachedFresh(ctx, pvc, k8sClient, cnsClient, vmClient)
				require.NoError(t, err)
				assert.Equal(t, want, fresh, "pre-patch check for %s", name)
			}
			assert.False(t, snap.isAttached(&corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "pvc-detached", Namespace: "ns-a"},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-detached"},
			}))
		})
	}
}

func TestSPCTrackerReusesInformerAfterInterruptedSync(t *testing.T) {
	gvr := apigate.StoragePolicyChangesGVR
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{gvr: "StoragePolicyChangeList"})
	tracker := newSPCTracker(dyn, nil, t.Context().Done())

	// Interrupt the wait while the informer's initial list is still in flight.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	releaseList := make(chan struct{})
	dyn.PrependReactor("list", gvr.Resource, func(k8stesting.Action) (bool, runtime.Object, error) {
		cancel()
		<-releaseList
		return false, nil, nil
	})
	indexer, err := tracker.ensureStarted(ctx)
	close(releaseList)
	require.Error(t, err)
	require.Nil(t, indexer)

	indexer, err = tracker.ensureStarted(t.Context())
	require.NoError(t, err)
	require.NotNil(t, indexer)
	lists := 0
	for _, action := range dyn.Actions() {
		if action.Matches("list", gvr.Resource) {
			lists++
		}
	}
	assert.Equal(t, 1, lists)
}

func TestSPCTracker(t *testing.T) {
	ctx := context.Background()
	dynScheme := runtime.NewScheme()
	gvrToListKind := map[schema.GroupVersionResource]string{
		apigate.VolumeMigrationsGVR:              "VolumeMigrationList",
		apigate.VirtualMachineInfraMigrationsGVR: "VirtualMachineInfraMigrationList",
		apigate.StoragePolicyChangesGVR:          "StoragePolicyChangeList",
	}

	spcObj := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": apigate.StoragePolicyChangesGVR.GroupVersion().String(),
			"kind":       "StoragePolicyChange",
			"metadata": map[string]interface{}{
				"name":      "spc-direct",
				"namespace": "ns-a",
			},
			"spec": map[string]interface{}{
				"volumes": []interface{}{
					map[string]interface{}{"name": "pvc-listed", "volumeAttributesClassName": "vac-b"},
				},
				"virtualMachines": []interface{}{
					map[string]interface{}{"name": "vm-only"},
				},
			},
		},
	}

	vmigWithSPC := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": apigate.VolumeMigrationsGVR.GroupVersion().String(),
			"kind":       common.MigrationCRKindVolume,
			"metadata": map[string]interface{}{
				"name":      "mig-spc",
				"namespace": "ns-a",
				"labels": map[string]interface{}{
					common.LabelManagedBySPC: "spc-from-label",
				},
			},
			"status": map[string]interface{}{
				"conditions": []interface{}{
					map[string]interface{}{
						"type":    "Ready",
						"status":  "False",
						"reason":  "WaitingForQuota",
						"message": "quota held by mobility",
					},
				},
			},
		},
	}

	vmigDirect := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": apigate.VolumeMigrationsGVR.GroupVersion().String(),
			"kind":       common.MigrationCRKindVolume,
			"metadata": map[string]interface{}{
				"name":      "mig-direct",
				"namespace": "ns-a",
			},
		},
	}

	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		dynScheme, gvrToListKind, spcObj, vmigWithSPC, vmigDirect)

	stopCh := make(chan struct{})
	defer close(stopCh)

	tracker := newSPCTracker(dynClient, nil, stopCh)

	t.Run("migration pair with managed-by-spc label returns SPC name", func(t *testing.T) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pvc-pair-spc",
				Namespace: "ns-a",
				Annotations: map[string]string{
					common.AnnMigrationCRKind: common.MigrationCRKindVolume,
					common.AnnMigrationCRName: "mig-spc",
				},
			},
		}
		spc, hasPair, err := tracker.lookupSPC(ctx, pvc)
		require.NoError(t, err)
		assert.Equal(t, "spc-from-label", spc)
		assert.True(t, hasPair)
	})

	t.Run("migration pair without managed-by-spc label reports pair only", func(t *testing.T) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pvc-pair-direct",
				Namespace: "ns-a",
				Annotations: map[string]string{
					common.AnnMigrationCRKind: common.MigrationCRKindVolume,
					common.AnnMigrationCRName: "mig-direct",
				},
			},
		}
		spc, hasPair, err := tracker.lookupSPC(ctx, pvc)
		require.NoError(t, err)
		assert.Empty(t, spc)
		assert.True(t, hasPair)
	})

	t.Run("PVC listed in SPC spec.volumes without migration pair is detected", func(t *testing.T) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-listed", Namespace: "ns-a"},
		}
		spc, hasPair, err := tracker.lookupSPC(ctx, pvc)
		require.NoError(t, err)
		assert.Equal(t, "spc-direct", spc)
		assert.False(t, hasPair)
	})

	t.Run("unrelated PVC and virtualMachines-only entry are not matched", func(t *testing.T) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "vm-only", Namespace: "ns-a"},
		}
		spc, hasPair, err := tracker.lookupSPC(ctx, pvc)
		require.NoError(t, err)
		assert.Empty(t, spc)
		assert.False(t, hasPair)
	})

	t.Run("migration waiting detail extracts Ready condition", func(t *testing.T) {
		detail := tracker.getMigrationWaitingDetail(ctx, "ns-a", common.MigrationCRKindVolume, "mig-spc")
		assert.Contains(t, detail, "VolumeMigration ns-a/mig-spc Ready=False: WaitingForQuota: quota held by mobility")
	})

	t.Run("SPC CRD absent skips informer cleanly while preserving migration CR label check", func(t *testing.T) {
		// Use a fresh tracker whose discovery reports StoragePolicyChange is not served.
		noSPCTracker := newSPCTracker(dynClient, nil, stopCh)
		noSPCTracker.discoveryClient = k8sfake.NewSimpleClientset().Discovery()
		noSPCTracker.servedCheckFunc = func(
			_ context.Context, _ discovery.DiscoveryInterface, _ schema.GroupVersionResource,
		) (bool, error) {
			return false, nil
		}

		// Case 2 returns empty without error and without starting the informer.
		spc, hasPair, err := noSPCTracker.lookupSPC(ctx, &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-listed", Namespace: "ns-a"},
		})
		require.NoError(t, err)
		assert.Empty(t, spc)
		assert.False(t, hasPair)
		assert.Nil(t, noSPCTracker.informer)

		// Case 1 still works from the migration CR label.
		spc, hasPair, err = noSPCTracker.lookupSPC(ctx, &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pvc-pair-spc",
				Namespace: "ns-a",
				Annotations: map[string]string{
					common.AnnMigrationCRKind: common.MigrationCRKindVolume,
					common.AnnMigrationCRName: "mig-spc",
				},
			},
		})
		require.NoError(t, err)
		assert.Equal(t, "spc-from-label", spc)
		assert.True(t, hasPair)
	})
}
