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
	"sort"
	"sync"
	"time"

	cnstypes "github.com/vmware/govmomi/cns/types"
	v1 "k8s.io/api/core/v1"

	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/prometheus"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const (
	// affinityBackfillMaxPerCycle bounds how many volumes one full sync updates with
	// affinity. UpdateVolumeMetadata takes one volume per call and full sync waits for
	// the pass to end, so the first cycle on a large Supervisor must not try them all.
	// The rest follow in later cycles.
	affinityBackfillMaxPerCycle = 500
	// affinityBackfillAttemptTTL is how long a volume is left alone after full sync sent
	// its affinity. CNS reports the zones from the next cycle on, so the entry matters
	// only when CNS accepts the update but does not return the zones, or when the update
	// fails. The volume is tried again after this time, which also repairs a CNS
	// database that was rebuilt.
	affinityBackfillAttemptTTL = 6 * time.Hour
	// affinityBackfillMaxConsecutiveFailures ends a backfill pass when CNS keeps
	// refusing the update, for example on a vCenter that does not take the field.
	affinityBackfillMaxConsecutiveFailures = 3
)

var (
	// affinityBackfillAttempted records, per VC, when full sync last sent affinity for a
	// volume. It is in memory only: a restart makes full sync look at every volume again.
	affinityBackfillAttempted = map[commontypes.FQDN]map[string]time.Time{}
	affinityBackfillMu        sync.Mutex
)

// cnsAffinityHasZones reports whether CNS already returns zones for the volume.
func cnsAffinityHasZones(vol cnstypes.CnsVolume) bool {
	return vol.Metadata.Affinity != nil && len(vol.Metadata.Affinity.Zones) > 0
}

// getAffinityBackfillSpecs returns the metadata updates that give volumes their zones
// when the PV names zones and CNS returns none. That is every volume registered before
// the capability was enabled, and any volume whose first update did not reach CNS.
//
// The spec carries only the container cluster and the affinity. It leaves out the entity
// metadata, so the other full sync updates are not repeated, and CNS keeps what it
// holds. The specs are cut at affinityBackfillMaxPerCycle, taking volumes not yet tried
// first, in volume ID order.
// pending is the number of volumes that need affinity, before the cut and before
// skipping volumes tried within affinityBackfillAttemptTTL.
func getAffinityBackfillSpecs(ctx context.Context, cnsVolumeList []cnstypes.CnsVolume,
	k8sPVs []*v1.PersistentVolume, containerCluster cnstypes.CnsContainerCluster,
	vc commontypes.FQDN, now time.Time) (specs []cnstypes.CnsVolumeMetadataUpdateSpec, pending int) {
	log := logger.GetLogger(ctx)
	flavor := cnstypes.CnsClusterFlavor(containerCluster.ClusterFlavor)

	zonesByVolume := make(map[string]*cnstypes.CnsVolumeAffinity, len(k8sPVs))
	for _, pv := range k8sPVs {
		if pv.Spec.CSI == nil || pv.Spec.CSI.VolumeHandle == "" || pv.DeletionTimestamp != nil ||
			shouldSkipFVSMetadataPushSupervisor(pv) {
			continue
		}
		if affinity := getCnsVolumeAffinity(pv, flavor); affinity != nil {
			zonesByVolume[pv.Spec.CSI.VolumeHandle] = affinity
		}
	}
	if len(zonesByVolume) == 0 {
		return nil, 0
	}

	var candidates []string
	for _, vol := range cnsVolumeList {
		if _, ok := zonesByVolume[vol.VolumeId.Id]; !ok || cnsAffinityHasZones(vol) {
			continue
		}
		candidates = append(candidates, vol.VolumeId.Id)
	}
	pending = len(candidates)

	affinityBackfillMu.Lock()
	defer affinityBackfillMu.Unlock()
	// Volumes never tried go first, in ID order, then the ones tried longest ago. A block of
	// volumes that CNS keeps refusing then cannot hold back the volumes behind it: once
	// their retry interval is over they queue after every volume not yet tried.
	sort.Slice(candidates, func(i, j int) bool {
		lastI, triedI := affinityBackfillAttempted[vc][candidates[i]]
		lastJ, triedJ := affinityBackfillAttempted[vc][candidates[j]]
		switch {
		case triedI != triedJ:
			return !triedI
		case triedI && !lastI.Equal(lastJ):
			return lastI.Before(lastJ)
		default:
			return candidates[i] < candidates[j]
		}
	})
	for _, volumeID := range candidates {
		if len(specs) >= affinityBackfillMaxPerCycle {
			log.Infof("FullSync for VC %s: affinity backfill is capped at %d volumes this cycle; "+
				"%d volume(s) need affinity", vc, affinityBackfillMaxPerCycle, pending)
			break
		}
		if last, tried := affinityBackfillAttempted[vc][volumeID]; tried &&
			now.Sub(last) < affinityBackfillAttemptTTL {
			continue
		}
		specs = append(specs, cnstypes.CnsVolumeMetadataUpdateSpec{
			VolumeId: cnstypes.CnsVolumeId{Id: volumeID},
			Metadata: cnstypes.CnsVolumeMetadata{
				ContainerCluster:      containerCluster,
				ContainerClusterArray: []cnstypes.CnsContainerCluster{containerCluster},
				Affinity:              zonesByVolume[volumeID],
			},
		})
	}
	return specs, pending
}

// markAffinityBackfillAttempted records that affinity was sent for the volume at now.
func markAffinityBackfillAttempted(vc commontypes.FQDN, volumeID string, now time.Time) {
	affinityBackfillMu.Lock()
	defer affinityBackfillMu.Unlock()
	if affinityBackfillAttempted[vc] == nil {
		affinityBackfillAttempted[vc] = map[string]time.Time{}
	}
	affinityBackfillAttempted[vc][volumeID] = now
}

// pruneAffinityBackfillAttempted forgets volumes that are no longer in CNS and entries
// older than the retry interval, so the record does not grow without bound.
func pruneAffinityBackfillAttempted(vc commontypes.FQDN, cnsVolumeList []cnstypes.CnsVolume, now time.Time) {
	inCns := make(map[string]struct{}, len(cnsVolumeList))
	for _, vol := range cnsVolumeList {
		inCns[vol.VolumeId.Id] = struct{}{}
	}
	affinityBackfillMu.Lock()
	defer affinityBackfillMu.Unlock()
	for volumeID, last := range affinityBackfillAttempted[vc] {
		if _, ok := inCns[volumeID]; !ok || now.Sub(last) >= affinityBackfillAttemptTTL {
			delete(affinityBackfillAttempted[vc], volumeID)
		}
	}
}

// fullSyncApplyAffinity sends the affinity updates one volume at a time. It stops
// early when CNS refuses several updates in a row, since the rest would fail the same
// way and each call costs a round trip. A NotFound fault on the call itself is skipped
// and does not count against that limit; a fault that CNS reports for the volume comes
// back from the volume manager as a plain error and counts as a failure.
func fullSyncApplyAffinity(ctx context.Context, specs []cnstypes.CnsVolumeMetadataUpdateSpec,
	volManager volumes.Manager, vc commontypes.FQDN, now time.Time) (updated, failed int) {
	log := logger.GetLogger(ctx)
	consecutiveFailures := 0
	for i := range specs {
		spec := &specs[i]
		markAffinityBackfillAttempted(vc, spec.VolumeId.Id, now)
		err := volManager.UpdateVolumeMetadata(ctx, spec)
		switch {
		case err == nil:
			updated++
			consecutiveFailures = 0
		case cnsvsphere.IsNotFoundError(err):
			log.Debugf("FullSync for VC %s: volume %q is gone, skipping its affinity", vc, spec.VolumeId.Id)
		default:
			failed++
			consecutiveFailures++
			log.Warnf("FullSync for VC %s: failed to set affinity of volume %q: %v", vc, spec.VolumeId.Id, err)
			if consecutiveFailures >= affinityBackfillMaxConsecutiveFailures {
				log.Warnf("FullSync for VC %s: stopping the affinity backfill after %d failures in a row; "+
					"%d volume(s) are left for a later cycle", vc, consecutiveFailures, len(specs)-i-1)
				return updated, failed
			}
		}
	}
	return updated, failed
}

// fullSyncBackfillAffinity gives volumes their zones from the PV node affinity when
// CNS returns none. It runs after the cycle's other updates, so a failure or a long pass
// never delays the label fixes.
func fullSyncBackfillAffinity(ctx context.Context, cnsVolumeList []cnstypes.CnsVolume,
	k8sPVs []*v1.PersistentVolume, containerCluster cnstypes.CnsContainerCluster,
	volManager volumes.Manager, vc commontypes.FQDN) {
	log := logger.GetLogger(ctx)
	now := time.Now()
	pruneAffinityBackfillAttempted(vc, cnsVolumeList, now)
	specs, pending := getAffinityBackfillSpecs(ctx, cnsVolumeList, k8sPVs, containerCluster, vc, now)
	prometheus.CnsVolumeAffinityPendingGaugeVec.WithLabelValues(vc.String()).Set(float64(pending))
	if len(specs) == 0 {
		return
	}
	updated, failed := fullSyncApplyAffinity(ctx, specs, volManager, vc, now)
	log.Infof("FullSync for VC %s: affinity backfill updated %d volume(s), %d failed, %d needed it",
		vc, updated, failed, pending)
}
