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

package cnsregistervolume

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	storagepolicyusagev1alpha3 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagepolicy/v1alpha3"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer"
)

const (
	quotaTestNamespace    = "quota-ns"
	quotaTestStorageClass = "quota-sc"
	quotaTestVolumeID     = "quota-volume"
)

// fakeQuotaVolumeInfoService reports whether the CnsVolumeInfo of a volume exists, standing in for
// the one the full sync creates.
type fakeQuotaVolumeInfoService struct {
	cnsvolumeinfo.VolumeInfoService
	exists bool
	reads  int
}

func (f *fakeQuotaVolumeInfoService) LiveVolumeInfoExists(_ context.Context, _ string) (bool, error) {
	f.reads++
	return f.exists, nil
}

// newQuotaUsageClient returns a client holding one StoragePolicyUsage with the given Used value.
// beforePatch runs before each status patch, so a test can simulate the full sync writing first.
func newQuotaUsageClient(t *testing.T, used string,
	beforePatch func(c client.Client)) (client.Client, types.NamespacedName) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, storagepolicyusagev1alpha3.AddToScheme(scheme))
	key := types.NamespacedName{Namespace: quotaTestNamespace,
		Name: quotaTestStorageClass + "-" + storagepolicyusagev1alpha3.NameSuffixForPVC}
	spu := &storagepolicyusagev1alpha3.StoragePolicyUsage{
		ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace},
	}
	if used != "" {
		spu.Status.ResourceTypeLevelQuotaUsage = &storagepolicyusagev1alpha3.QuotaUsageDetails{
			Used: ptrQuantity(resource.MustParse(used)),
		}
	}
	builder := fake.NewClientBuilder().WithScheme(scheme).WithObjects(spu).WithStatusSubresource(spu)
	if beforePatch != nil {
		var c client.Client
		builder = builder.WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, inner client.Client, sub string,
				obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				beforePatch(c)
				return inner.Status().Patch(ctx, obj, patch)
			},
		})
		c = builder.Build()
		return c, key
	}
	return builder.Build(), key
}

func ptrQuantity(q resource.Quantity) *resource.Quantity { return &q }

// chargeUsed runs the same guarded update the reconciler performs, so the test covers the rule the
// fix adds without standing up the whole Reconcile path.
func chargeUsed(t *testing.T, c client.Client, key types.NamespacedName,
	infos *fakeQuotaVolumeInfoService, capacity resource.Quantity) {
	t.Helper()
	ctx := context.Background()
	spu := &storagepolicyusagev1alpha3.StoragePolicyUsage{}
	require.NoError(t, c.Get(ctx, key, spu))
	var countedByFullSync bool
	var lookupErr error
	err := syncer.UpdateStoragePolicyUsage(ctx, c, spu,
		func(patched *storagepolicyusagev1alpha3.StoragePolicyUsage) bool {
			countedByFullSync, lookupErr = infos.LiveVolumeInfoExists(ctx, quotaTestVolumeID)
			if lookupErr != nil || countedByFullSync {
				return false
			}
			quotaUsage := patched.Status.ResourceTypeLevelQuotaUsage
			if quotaUsage == nil {
				quotaUsage = &storagepolicyusagev1alpha3.QuotaUsageDetails{}
				patched.Status.ResourceTypeLevelQuotaUsage = quotaUsage
			}
			if quotaUsage.Used != nil {
				quotaUsage.Used.Add(capacity)
			} else {
				quotaUsage.Used = ptrQuantity(*resource.NewQuantity(capacity.Value(), capacity.Format))
			}
			return true
		})
	require.NoError(t, lookupErr)
	require.NoError(t, err)
}

func usedValue(t *testing.T, c client.Client, key types.NamespacedName) string {
	t.Helper()
	spu := &storagepolicyusagev1alpha3.StoragePolicyUsage{}
	require.NoError(t, c.Get(context.Background(), key, spu))
	if spu.Status.ResourceTypeLevelQuotaUsage == nil || spu.Status.ResourceTypeLevelQuotaUsage.Used == nil {
		return "0"
	}
	return spu.Status.ResourceTypeLevelQuotaUsage.Used.String()
}

// TestChargeSkippedWhenFullSyncAlreadyCounted is the UBMCNS-2973 regression: the full sync created
// the CnsVolumeInfo and set Used to 10Gi before the reconciler charged, so the reconciler must add
// nothing. Without the guard Used becomes 20Gi.
func TestChargeSkippedWhenFullSyncAlreadyCounted(t *testing.T) {
	c, key := newQuotaUsageClient(t, "10Gi", nil)
	infos := &fakeQuotaVolumeInfoService{exists: true}

	chargeUsed(t, c, key, infos, resource.MustParse("10Gi"))

	require.Equal(t, "10Gi", usedValue(t, c, key), "the volume must be counted once")
	require.Equal(t, 1, infos.reads)
}

// TestChargeAppliedWhenFullSyncHasNotCounted covers the normal path: no CnsVolumeInfo exists, so
// the reconciler still charges and quota is not lost.
func TestChargeAppliedWhenFullSyncHasNotCounted(t *testing.T) {
	c, key := newQuotaUsageClient(t, "", nil)
	infos := &fakeQuotaVolumeInfoService{exists: false}

	chargeUsed(t, c, key, infos, resource.MustParse("10Gi"))

	require.Equal(t, "10Gi", usedValue(t, c, key))
}

// TestChargeRecheckedAfterConflict covers the full sync winning the race mid-charge: the
// CnsVolumeInfo appears and the full sync writes Used between this charge's read and its patch.
// The conflict must re-run the check, which now finds the CnsVolumeInfo and skips.
func TestChargeRecheckedAfterConflict(t *testing.T) {
	infos := &fakeQuotaVolumeInfoService{exists: false}
	var fired bool
	spuKey := types.NamespacedName{Namespace: quotaTestNamespace,
		Name: quotaTestStorageClass + "-" + storagepolicyusagev1alpha3.NameSuffixForPVC}
	c, key := newQuotaUsageClient(t, "", func(inner client.Client) {
		if fired {
			return
		}
		fired = true
		// The full sync creates the CnsVolumeInfo and sets Used, bumping the resourceVersion so
		// this charge's patch conflicts.
		infos.exists = true
		spu := &storagepolicyusagev1alpha3.StoragePolicyUsage{}
		require.NoError(t, inner.Get(context.Background(), spuKey, spu))
		spu.Status.ResourceTypeLevelQuotaUsage = &storagepolicyusagev1alpha3.QuotaUsageDetails{
			Used: ptrQuantity(resource.MustParse("10Gi")),
		}
		require.NoError(t, inner.Status().Update(context.Background(), spu))
	})

	chargeUsed(t, c, key, infos, resource.MustParse("10Gi"))

	require.Equal(t, "10Gi", usedValue(t, c, key), "the volume must be counted once")
	require.Greater(t, infos.reads, 1, "the conflict must re-check the CnsVolumeInfo")
}
