package syncer

import (
	"context"
	"sync/atomic"
	"time"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo"
)

// A storage-policy migration moves a PVC's capacity between StoragePolicyUsage (SPU) CRs in two
// steps: it patches the CNSVolumeInfo, then applies relative deltas to the old and new SPU.
// The periodic SPU sync (syncStoragePolicyUsageUsedValues) instead writes Used as an absolute
// total computed from the CNSVolumeInfo informer cache. If it runs while a migration is in flight,
// or while the cache still shows the pre-migration state, it can overwrite deltas that were
// already applied, and the remaining deltas then land on a wrong base (UBMCNS-2938).
//
// migrationQuotaInFlight counts migrations between the CNSVolumeInfo patch and the point where the
// informer cache reflects it. migrationQuotaEpoch changes whenever one starts or finishes, so the
// sync can tell that a migration ran at any time during its own cycle.
var (
	migrationQuotaInFlight atomic.Int64
	migrationQuotaEpoch    atomic.Uint64
)

// migrationCacheSettleTimeout bounds how long a finished migration waits for the CNSVolumeInfo
// informer cache to show its change before letting the SPU sync run again.
var migrationCacheSettleTimeout = 10 * time.Second

const migrationCacheSettleInterval = 50 * time.Millisecond

// beginMigrationQuotaUpdate marks a migration's quota update as in flight and returns the func
// that ends it.
func beginMigrationQuotaUpdate() func() {
	migrationQuotaInFlight.Add(1)
	migrationQuotaEpoch.Add(1)
	return func() {
		migrationQuotaEpoch.Add(1)
		migrationQuotaInFlight.Add(-1)
	}
}

// spuSyncSnapshotEpoch returns the epoch to pass to spuSyncStillValid, or false when a migration
// is in flight right now and the sync should not start.
func spuSyncSnapshotEpoch() (uint64, bool) {
	epoch := migrationQuotaEpoch.Load()
	return epoch, migrationQuotaInFlight.Load() == 0
}

// spuSyncStillValid reports whether no migration started or finished since epoch was taken, i.e.
// the inputs the sync collected are still consistent with the SPUs.
func spuSyncStillValid(epoch uint64) bool {
	return migrationQuotaInFlight.Load() == 0 && migrationQuotaEpoch.Load() == epoch
}

// waitForVolumeInfoCache waits, up to migrationCacheSettleTimeout, until the CNSVolumeInfo informer
// cache shows wantVAC for volumeID. It never fails the migration: on timeout it only logs.
func waitForVolumeInfoCache(ctx context.Context, svc cnsvolumeinfo.VolumeInfoService, volumeID,
	wantVAC string) {
	log := logger.GetLogger(ctx)
	deadline := time.Now().Add(migrationCacheSettleTimeout)
	for {
		if cvi, err := svc.GetVolumeInfoForVolumeID(ctx, volumeID); err == nil &&
			cvi.Spec.VolumeAttributeClassName == wantVAC {
			return
		}
		if !time.Now().Before(deadline) {
			log.Warnf("waitForVolumeInfoCache: CNSVolumeInfo cache for volume %s did not show VAC %q within %s",
				volumeID, wantVAC, migrationCacheSettleTimeout)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(migrationCacheSettleInterval):
		}
	}
}
