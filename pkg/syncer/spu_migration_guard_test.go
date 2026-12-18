package syncer

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	cnsoperatorv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	storagepolicyv1alpha3 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagepolicy/v1alpha3"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo"
	cnsvolumeinfov1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo/v1alpha1"
)

func init() {
	// Existing migration tests use fake volume info services that never change; do not make them
	// wait for the informer cache. Tests of the wait set the timeout themselves.
	migrationCacheSettleTimeout = 0
}

// fakeVolumeInfoCache returns a CNSVolumeInfo whose VAC can be changed by the test.
type fakeVolumeInfoCache struct {
	cnsvolumeinfo.VolumeInfoService
	vac chan string
	cur string
}

func (f *fakeVolumeInfoCache) GetVolumeInfoForVolumeID(_ context.Context, _ string) (
	*cnsvolumeinfov1alpha1.CNSVolumeInfo, error) {
	select {
	case f.cur = <-f.vac:
	default:
	}
	cvi := &cnsvolumeinfov1alpha1.CNSVolumeInfo{}
	cvi.Spec.VolumeAttributeClassName = f.cur
	return cvi, nil
}

func TestMigrationQuotaGuard(t *testing.T) {
	epoch, idle := spuSyncSnapshotEpoch()
	assert.True(t, idle)
	assert.True(t, spuSyncStillValid(epoch))

	end := beginMigrationQuotaUpdate()
	_, idle = spuSyncSnapshotEpoch()
	assert.False(t, idle, "sync must not start while a migration is in flight")
	assert.False(t, spuSyncStillValid(epoch))
	end()

	// Idle again, but a migration ran since epoch was taken, so that sync's inputs are stale.
	assert.False(t, spuSyncStillValid(epoch))
	epoch, idle = spuSyncSnapshotEpoch()
	assert.True(t, idle)
	assert.True(t, spuSyncStillValid(epoch))
}

// TestSyncSkipsWhenMigrationRanDuringSync verifies the sync does not overwrite Used with a total
// computed from stale inputs once a migration ran after they were collected (UBMCNS-2938).
func TestSyncSkipsWhenMigrationRanDuringSync(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	assert.NoError(t, cnsoperatorv1alpha1.AddToScheme(scheme))
	used := resource.MustParse("10Gi")
	spu := &storagepolicyv1alpha3.StoragePolicyUsage{
		ObjectMeta: metav1.ObjectMeta{Name: testPVCSPUName, Namespace: testPVCSPUNamespace},
		Spec: storagepolicyv1alpha3.StoragePolicyUsageSpec{
			StoragePolicyId: "policy-uuid", StorageClassName: "sc", ResourceKind: ResourceKindPVC,
		},
		Status: storagepolicyv1alpha3.StoragePolicyUsageStatus{
			ResourceTypeLevelQuotaUsage: &storagepolicyv1alpha3.QuotaUsageDetails{Used: &used},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(spu).
		WithStatusSubresource(&storagepolicyv1alpha3.StoragePolicyUsage{}).Build()
	list := &storagepolicyv1alpha3.StoragePolicyUsageList{
		Items: []storagepolicyv1alpha3.StoragePolicyUsage{*getTestSPU(t, ctx, c)}}
	noPVs := map[string][]*v1.PersistentVolume{}
	noCVIs := map[string]*cnsvolumeinfov1alpha1.CNSVolumeInfo{}

	// Inputs no longer valid: with no Bound PVs a recompute would reset Used to 0.
	syncStoragePolicyUsageUsedValuesIfValid(ctx, c, list, noPVs, noCVIs, func() bool { return false })
	assert.Equal(t, int64(10*1024*1024*1024), getTestSPU(t, ctx, c).Status.ResourceTypeLevelQuotaUsage.Used.Value())

	// Inputs still valid: the recompute runs as before.
	syncStoragePolicyUsageUsedValuesIfValid(ctx, c, list, noPVs, noCVIs, func() bool { return true })
	assert.Equal(t, int64(0), getTestSPU(t, ctx, c).Status.ResourceTypeLevelQuotaUsage.Used.Value())
}

func TestWaitForVolumeInfoCache(t *testing.T) {
	ctx := context.Background()
	orig := migrationCacheSettleTimeout
	t.Cleanup(func() { migrationCacheSettleTimeout = orig })

	t.Run("returns once the cache shows the new VAC", func(t *testing.T) {
		migrationCacheSettleTimeout = 5 * time.Second
		f := &fakeVolumeInfoCache{vac: make(chan string, 1), cur: "old"}
		go func() {
			time.Sleep(200 * time.Millisecond)
			f.vac <- "new"
		}()
		start := time.Now()
		waitForVolumeInfoCache(ctx, f, "vol", "new")
		assert.Less(t, time.Since(start), 3*time.Second)
		assert.Equal(t, "new", f.cur)
	})

	t.Run("gives up after the timeout", func(t *testing.T) {
		migrationCacheSettleTimeout = 150 * time.Millisecond
		f := &fakeVolumeInfoCache{vac: make(chan string, 1), cur: "old"}
		start := time.Now()
		waitForVolumeInfoCache(ctx, f, "vol", "new")
		assert.GreaterOrEqual(t, time.Since(start), 150*time.Millisecond)
	})
}
