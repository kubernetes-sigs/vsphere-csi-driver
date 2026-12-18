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

package syncer

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	fvsapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/filevolume"
	fvv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/filevolume/v1alpha1"
)

func orphanTestFV(name string, age time.Duration, pvcUID string) *fvv1alpha1.FileVolume {
	fv := &fvv1alpha1.FileVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "fvs-ns", UID: types.UID("fv-" + name),
			CreationTimestamp: metav1.NewTime(time.Now().Add(-age)),
		},
		Spec: fvv1alpha1.FileVolumeSpec{PvcUID: pvcUID},
	}
	fv.ManagedFields = orphanTestManagedFields("vsphere-csi")
	return fv
}

func orphanTestManagedFields(manager string) []metav1.ManagedFieldsEntry {
	return []metav1.ManagedFieldsEntry{{
		Manager: manager, Operation: metav1.ManagedFieldsOperationUpdate,
		APIVersion: "fvs.vcf.broadcom.com/v1alpha1", FieldsType: "FieldsV1",
		FieldsV1: metav1.NewFieldsV1("{}"),
	}}
}

func orphanTestPVC(uid string) *v1.PersistentVolumeClaim {
	return &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-" + uid, Namespace: "ns", UID: types.UID(uid)}}
}

func orphanTestPV(handle string) *v1.PersistentVolume {
	return &v1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-x"},
		Spec: v1.PersistentVolumeSpec{PersistentVolumeSource: v1.PersistentVolumeSource{
			CSI: &v1.CSIPersistentVolumeSource{VolumeHandle: handle}}},
	}
}

// runReclaim wires fakes, seeding the informer caches and the API server with the same PVCs/PVs, and
// returns the names of the FileVolumes that remain.
func runReclaim(t *testing.T, fvs []*fvv1alpha1.FileVolume, pvcs []*v1.PersistentVolumeClaim,
	pvs []*v1.PersistentVolume) map[string]bool {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, fvsapis.AddToScheme(scheme))
	var objs []ctrlclient.Object
	for _, fv := range fvs {
		objs = append(objs, fv)
	}
	fvClient := ctrlfake.NewClientBuilder().WithScheme(scheme).WithReturnManagedFields().WithObjects(objs...).Build()

	var kobjs []runtime.Object
	factory := informers.NewSharedInformerFactory(k8sfake.NewSimpleClientset(), 0)
	pvcInf := factory.Core().V1().PersistentVolumeClaims()
	pvInf := factory.Core().V1().PersistentVolumes()
	for _, pvc := range pvcs {
		kobjs = append(kobjs, pvc)
		require.NoError(t, pvcInf.Informer().GetIndexer().Add(pvc))
	}
	for _, pv := range pvs {
		kobjs = append(kobjs, pv)
		require.NoError(t, pvInf.Informer().GetIndexer().Add(pv))
	}

	ms := &metadataSyncInformer{
		fileVolumeClient: fvClient, pvcLister: pvcInf.Lister(), pvLister: pvInf.Lister()}
	reclaimOrphanedFileVolumes(context.Background(), k8sfake.NewSimpleClientset(kobjs...), ms)

	left := map[string]bool{}
	list := &fvv1alpha1.FileVolumeList{}
	require.NoError(t, fvClient.List(context.Background(), list))
	for _, fv := range list.Items {
		left[fv.Name] = true
	}
	return left
}

func TestReclaimOrphanedFileVolumes(t *testing.T) {
	old := fvsOrphanGracePeriod + time.Minute
	t.Run("deletes FileVolume whose PVC is gone", func(t *testing.T) {
		left := runReclaim(t, []*fvv1alpha1.FileVolume{orphanTestFV("gone", old, "gone")}, nil, nil)
		assert.Empty(t, left)
	})
	t.Run("keeps FileVolume whose PVC exists", func(t *testing.T) {
		left := runReclaim(t, []*fvv1alpha1.FileVolume{orphanTestFV("live", old, "live")},
			[]*v1.PersistentVolumeClaim{orphanTestPVC("live")}, nil)
		assert.True(t, left["live"])
	})
	t.Run("keeps FileVolume referenced by a Retain PV after PVC deletion", func(t *testing.T) {
		left := runReclaim(t, []*fvv1alpha1.FileVolume{orphanTestFV("kept", old, "kept")}, nil,
			[]*v1.PersistentVolume{orphanTestPV("fv:fvs-ns:kept")})
		assert.True(t, left["kept"])
	})
	t.Run("keeps FileVolume younger than the grace period", func(t *testing.T) {
		left := runReclaim(t, []*fvv1alpha1.FileVolume{orphanTestFV("young", time.Minute, "young")}, nil, nil)
		assert.True(t, left["young"])
	})
	t.Run("keeps FileVolume already being deleted", func(t *testing.T) {
		fv := orphanTestFV("deleting", old, "deleting")
		now := metav1.Now()
		fv.DeletionTimestamp = &now
		fv.Finalizers = []string{"filevolume.fvs.broadcom.com/finalizer"}
		left := runReclaim(t, []*fvv1alpha1.FileVolume{fv}, nil, nil)
		assert.True(t, left["deleting"])
	})
	t.Run("keeps FileVolume not created by CSI (e.g. kubectl-applied)", func(t *testing.T) {
		fv := orphanTestFV("pool", old, "made-up-uid")
		fv.ManagedFields = orphanTestManagedFields("kubectl-client-side-apply")
		left := runReclaim(t, []*fvv1alpha1.FileVolume{fv}, nil, nil)
		assert.True(t, left["pool"])
	})
	t.Run("keeps FileVolume with no pvcUID", func(t *testing.T) {
		left := runReclaim(t, []*fvv1alpha1.FileVolume{orphanTestFV("nouid", old, "")}, nil, nil)
		assert.True(t, left["nouid"])
	})
	t.Run("only the orphan among several is deleted", func(t *testing.T) {
		left := runReclaim(t, []*fvv1alpha1.FileVolume{
			orphanTestFV("a", old, "a"), orphanTestFV("b", old, "b")},
			[]*v1.PersistentVolumeClaim{orphanTestPVC("a")}, nil)
		assert.Equal(t, map[string]bool{"a": true}, left)
	})
}

// A stale informer cache (PVC missing) must not cause a delete when the API server still has the PVC.
func TestReclaimOrphanedFileVolumesStaleCache(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, fvsapis.AddToScheme(scheme))
	fv := orphanTestFV("stale", fvsOrphanGracePeriod+time.Minute, "stale")
	fvClient := ctrlfake.NewClientBuilder().WithScheme(scheme).WithObjects(fv).Build()
	factory := informers.NewSharedInformerFactory(k8sfake.NewSimpleClientset(), 0)
	ms := &metadataSyncInformer{fileVolumeClient: fvClient,
		pvcLister: factory.Core().V1().PersistentVolumeClaims().Lister(),
		pvLister:  factory.Core().V1().PersistentVolumes().Lister()}
	reclaimOrphanedFileVolumes(context.Background(), k8sfake.NewSimpleClientset(orphanTestPVC("stale")), ms)
	err := fvClient.Get(context.Background(), ctrlclient.ObjectKeyFromObject(fv), &fvv1alpha1.FileVolume{})
	assert.False(t, apierrors.IsNotFound(err), "FileVolume must survive a stale cache")
}
