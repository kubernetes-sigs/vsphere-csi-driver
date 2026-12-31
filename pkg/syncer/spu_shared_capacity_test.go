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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	storagepolicyv1alpha3 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagepolicy/v1alpha3"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	cnsvolumeinfov1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo/v1alpha1"
)

const testMi = int64(1024 * 1024)

func setLinkedCloneSharedQuota(t *testing.T, enabled bool) {
	t.Helper()
	old := isLinkedCloneSharedQuotaFSSEnabled
	isLinkedCloneSharedQuotaFSSEnabled = enabled
	t.Cleanup(func() { isLinkedCloneSharedQuotaFSSEnabled = old })
}

// withShared returns cvi with spec.sharedcapacity set to value.
func withShared(cvi *unstructured.Unstructured, value interface{}) *unstructured.Unstructured {
	cvi.Object["spec"].(map[string]interface{})["sharedcapacity"] = value
	return cvi
}

// linkedCloneCVI is a linked clone which never had a snapshot of its own.
func linkedCloneCVI(name, shared string) *unstructured.Unstructured {
	return withShared(testCVI(name, "gold", "", testPolicyID, "", false, ""), shared)
}

func reconciledUsed(t *testing.T, e *spuTestEnv) int64 {
	t.Helper()
	require.NoError(t, e.r.reconcile(context.Background(), testSPUKey))
	return e.spu(t).Status.ResourceTypeLevelQuotaUsage.Used.Value()
}

func TestSPUSharedCapacityCounted(t *testing.T) {
	tests := []struct {
		name    string
		enabled bool
		cvis    []*unstructured.Unstructured
		want    int64
	}{
		{
			name:    "linked clone without snapshots",
			enabled: true,
			cvis:    []*unstructured.Unstructured{linkedCloneCVI("clone", "6Mi")},
			want:    6 * testMi,
		},
		{
			name:    "added to snapshot usage of the same and of other volumes",
			enabled: true,
			cvis: []*unstructured.Unstructured{
				withShared(testCVI("a", "gold", "", testPolicyID, "100Mi", true, ""), "6Mi"),
				testCVI("b", "gold", "", testPolicyID, "50Mi", true, ""),
				linkedCloneCVI("clone", "4Mi"),
			},
			want: 160 * testMi,
		},
		{
			name:    "integer quantity",
			enabled: true,
			cvis: []*unstructured.Unstructured{
				withShared(testCVI("clone", "gold", "", testPolicyID, "", false, ""), 2*testMi),
			},
			want: 2 * testMi,
		},
		{
			name:    "zero",
			enabled: true,
			cvis:    []*unstructured.Unstructured{linkedCloneCVI("clone", "0")},
			want:    0,
		},
		{
			name:    "other policy and other storage class",
			enabled: true,
			cvis: []*unstructured.Unstructured{
				withShared(testCVI("a", "gold", "", "other-policy", "", false, ""), "1Gi"),
				withShared(testCVI("b", "silver", "", testPolicyID, "", false, ""), "1Gi"),
			},
			want: 0,
		},
		{
			name: "feature disabled counts snapshots only",
			cvis: []*unstructured.Unstructured{
				withShared(testCVI("a", "gold", "", testPolicyID, "100Mi", true, ""), "6Mi"),
				linkedCloneCVI("clone", "4Mi"),
			},
			want: 100 * testMi,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			setLinkedCloneSharedQuota(t, test.enabled)
			e := newSPUTestEnv(t, interceptor.Funcs{}, testSPU("1Ti"))
			e.put(t, test.cvis...)

			assert.Equal(t, test.want, reconciledUsed(t, e))
		})
	}
}

func TestSPUSharedCapacityDoesNotMarkSnapshotCapacityMissing(t *testing.T) {
	setLinkedCloneSharedQuota(t, true)
	e := newSPUTestEnv(t, interceptor.Funcs{}, testSPU("0"))
	// validaggregatedsnapshotsize=false is the default of a volume without snapshots.
	e.put(t, linkedCloneCVI("clone", "6Mi"))

	assert.Equal(t, 6*testMi, reconciledUsed(t, e))
	assert.NotContains(t, e.spu(t).Annotations, common.MissingSnapshotAggregatedCapacity)
}

func TestSPUSharedCapacityFollowsUpdatesAndDeletes(t *testing.T) {
	setLinkedCloneSharedQuota(t, true)
	e := newSPUTestEnv(t, interceptor.Funcs{}, testSPU("0"))
	first, second := linkedCloneCVI("first", "6Mi"), linkedCloneCVI("second", "6Mi")
	e.put(t, first, second)
	assert.Equal(t, 12*testMi, reconciledUsed(t, e))

	// A sibling was deleted, so the survivor's share grows and the deleted clone's goes away.
	require.NoError(t, e.informer.GetIndexer().Delete(second))
	require.NoError(t, e.informer.GetIndexer().Update(linkedCloneCVI("first", "12Mi")))
	assert.Equal(t, 12*testMi, reconciledUsed(t, e))

	// CNS stopped reporting the clone as sharing.
	require.NoError(t, e.informer.GetIndexer().Update(linkedCloneCVI("first", "0")))
	assert.Equal(t, int64(0), reconciledUsed(t, e))
}

func TestSPUSharedCapacityMalformedHoldsUsed(t *testing.T) {
	for name, value := range map[string]interface{}{
		"not a quantity": "lots",
		"negative":       "-1Mi",
		"wrong type":     true,
	} {
		t.Run(name, func(t *testing.T) {
			setLinkedCloneSharedQuota(t, true)
			e := newSPUTestEnv(t, interceptor.Funcs{}, testSPU("100Mi"))
			e.put(t, withShared(testCVI("clone", "gold", "", testPolicyID, "", false, ""), value))

			assert.Error(t, e.r.reconcile(context.Background(), testSPUKey))
			assert.Equal(t, 100*testMi, e.spu(t).Status.ResourceTypeLevelQuotaUsage.Used.Value())
		})
	}
}

func TestSPUSharedCapacityChangeIsReconciled(t *testing.T) {
	without := testCVI("a", "gold", "", testPolicyID, "", false, "")
	with := linkedCloneCVI("a", "6Mi")

	assert.False(t, contributesToSnapshotSPU(without))
	assert.True(t, contributesToSnapshotSPU(with))
	assert.True(t, snapshotFieldsChanged(without, with))
	assert.True(t, snapshotFieldsChanged(with, linkedCloneCVI("a", "7Mi")))
	assert.True(t, snapshotFieldsChanged(with, without))
	assert.False(t, snapshotFieldsChanged(with, with.DeepCopy()))
}

func TestSPUSharedCapacityWithDeletedVolumeInfo(t *testing.T) {
	setLinkedCloneSharedQuota(t, true)
	e := newDVITestEnv(t, testSPU("0"))
	e.put(t, linkedCloneCVI("clone", "6Mi"))
	require.NoError(t, e.r.dviInformer.GetIndexer().Add(testDVI("gone", "gold", "", testPolicyID, 10*testMi)))

	assert.Equal(t, 16*testMi, reconciledUsed(t, e))
}

// newSnapshotQueueForTest sets the snapshot quota feature and a fresh snapshot reconciler queue.
func newSnapshotQueueForTest(t *testing.T, m2 bool) workqueue.TypedRateLimitingInterface[string] {
	t.Helper()
	oldM2, oldQueue := isStorageQuotaM2FSSEnabled, spuSnapshotQueue
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	isStorageQuotaM2FSSEnabled, spuSnapshotQueue = m2, queue
	t.Cleanup(func() {
		isStorageQuotaM2FSSEnabled, spuSnapshotQueue = oldM2, oldQueue
		queue.ShutDown()
	})
	return queue
}

// The PVC recompute must neither count the shared capacity, which the snapshot usage already has, nor
// lose it.
func TestSyncStoragePolicyUsageUsedValuesSharedCapacity(t *testing.T) {
	for name, m2 := range map[string]bool{"snapshot quota enabled": true, "snapshot quota disabled": false} {
		t.Run(name, func(t *testing.T) {
			setLinkedCloneSharedQuota(t, true)
			queue := newSnapshotQueueForTest(t, m2)
			pvcSPU := testSPU("0")
			pvcSPU.Name = "gold-" + storagepolicyv1alpha3.NameSuffixForPVC
			pvcSPU.Spec.ResourceKind = ResourceKindPVC
			pvcSPU.Spec.ResourceExtensionName = PVCQuotaExtensionServiceName
			snapshotSPU := testSPU("6Mi")
			env := newSPUTestEnv(t, interceptor.Funcs{}, pvcSPU, snapshotSPU)
			pv := &v1.PersistentVolume{
				ObjectMeta: metav1.ObjectMeta{Name: "pv"},
				Spec: v1.PersistentVolumeSpec{PersistentVolumeSource: v1.PersistentVolumeSource{
					CSI: &v1.CSIPersistentVolumeSource{VolumeHandle: "clone"}}},
			}
			cvi := &cnsvolumeinfov1alpha1.CNSVolumeInfo{Spec: cnsvolumeinfov1alpha1.CNSVolumeInfoSpec{
				VolumeID: "clone", Namespace: testSPUNamespace, StoragePolicyID: testPolicyID,
				StorageClassName: "gold", IsLinkedClone: true,
				Capacity:       resource.NewQuantity(10*testMi, resource.BinarySI),
				SharedCapacity: resource.NewQuantity(6*testMi, resource.BinarySI),
			}}

			syncStoragePolicyUsageUsedValues(context.Background(), env.client,
				&storagepolicyv1alpha3.StoragePolicyUsageList{Items: []storagepolicyv1alpha3.StoragePolicyUsage{
					*pvcSPU, *snapshotSPU}},
				map[string][]*v1.PersistentVolume{testSPUNamespace: {pv}},
				map[string]*cnsvolumeinfov1alpha1.CNSVolumeInfo{"clone": cvi})

			got := &storagepolicyv1alpha3.StoragePolicyUsage{}
			require.NoError(t, env.client.Get(context.Background(), client.ObjectKeyFromObject(pvcSPU), got))
			assert.Equal(t, 10*testMi, got.Status.ResourceTypeLevelQuotaUsage.Used.Value())
			assert.Equal(t, 6*testMi, env.spu(t).Status.ResourceTypeLevelQuotaUsage.Used.Value())
			if m2 {
				assert.Equal(t, 1, queue.Len())
			} else {
				assert.Equal(t, 0, queue.Len())
			}
		})
	}
}
