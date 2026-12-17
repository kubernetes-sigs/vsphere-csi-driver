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
	"sync"

	cnstypes "github.com/vmware/govmomi/cns/types"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/prometheus"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// affinityBackfillSpec is a metadata update that sends a volume its affinity, with the
// name and UID of the PV it was built from so the PV can be checked again right before the
// call. The UID tells apart a PV deleted and recreated under the same name, whose affinity
// may differ from the one in the spec.
type affinityBackfillSpec struct {
	cnstypes.CnsVolumeMetadataUpdateSpec
	pvName string
	pvUID  types.UID
}

// cnsAffinityHasZones reports whether CNS already returns zones for the volume.
func cnsAffinityHasZones(vol cnstypes.CnsVolume) bool {
	return vol.Metadata.Affinity != nil && len(vol.Metadata.Affinity.Zones) > 0
}

// cnsAffinityHasHost reports whether CNS already returns a host for the volume.
func cnsAffinityHasHost(vol cnstypes.CnsVolume) bool {
	return vol.Metadata.Affinity != nil && vol.Metadata.Affinity.Host != nil
}

// isAffinityBackfillPV reports whether pv is a live CSI PV for volumeID that the backfill
// may update. A PV being deleted, or a Released PV whose reclaim policy is Delete, is
// left alone: its volume is about to go away, as pvUpdated also assumes.
func isAffinityBackfillPV(pv *v1.PersistentVolume, volumeID string) bool {
	return pv != nil && pv.DeletionTimestamp == nil && pv.Spec.CSI != nil &&
		pv.Spec.CSI.VolumeHandle != "" && common.SameVolumeID(pv.Spec.CSI.VolumeHandle, volumeID) &&
		(pv.Status.Phase != v1.VolumeReleased ||
			pv.Spec.PersistentVolumeReclaimPolicy != v1.PersistentVolumeReclaimDelete)
}

// getAffinityBackfillSpecs returns the metadata updates that give volumes the affinity
// their PV names and CNS does not return. That is every volume registered before the
// capability was enabled, and any volume whose earlier update did not reach CNS.
//
// The comparison is against what CNS returns in this cycle, so no state is kept between
// cycles: a volume whose update succeeds drops out of the next cycle, and a volume whose
// update fails is sent again.
//
// Each spec carries only what CNS lacks: the zones when it returns none, and the host of
// a host-local volume when it returns none, so a value CNS already holds is never sent
// again. The host is sent only when hostMoIDs resolves the PV's node. A node that is not
// in the map yet is left for a later cycle and never guessed. The spec carries the
// container cluster and the affinity but no entity metadata, so the other full sync
// updates are not repeated.
func getAffinityBackfillSpecs(cnsVolumeList []cnstypes.CnsVolume, k8sPVs []*v1.PersistentVolume,
	containerCluster cnstypes.CnsContainerCluster, hostMoIDs map[string]string) []affinityBackfillSpec {
	flavor := cnstypes.CnsClusterFlavor(containerCluster.ClusterFlavor)

	type wantedAffinity struct {
		affinity *cnstypes.CnsVolumeAffinity
		pvName   string
		pvUID    types.UID
	}
	// Keyed by canonical volume ID: CNS returns IDs in lower case, while the handle of an
	// imported PV may be in any case.
	wanted := make(map[string]wantedAffinity, len(k8sPVs))
	for _, pv := range k8sPVs {
		if pv.Spec.CSI == nil || !isAffinityBackfillPV(pv, pv.Spec.CSI.VolumeHandle) ||
			shouldSkipFVSMetadataPushSupervisor(pv) {
			continue
		}
		if affinity := getCnsVolumeAffinity(pv, flavor, hostMoIDs); affinity != nil {
			wanted[common.CanonicalVolumeID(pv.Spec.CSI.VolumeHandle)] = wantedAffinity{
				affinity: affinity, pvName: pv.Name, pvUID: pv.UID,
			}
		}
	}
	if len(wanted) == 0 {
		return nil
	}

	var specs []affinityBackfillSpec
	for _, vol := range cnsVolumeList {
		want, ok := wanted[common.CanonicalVolumeID(vol.VolumeId.Id)]
		if !ok {
			continue
		}
		need := &cnstypes.CnsVolumeAffinity{}
		if !cnsAffinityHasZones(vol) {
			need.Zones = want.affinity.Zones
		}
		if want.affinity.Host != nil && !cnsAffinityHasHost(vol) {
			need.Host = want.affinity.Host
		}
		if len(need.Zones) == 0 && need.Host == nil {
			continue
		}
		specs = append(specs, affinityBackfillSpec{
			CnsVolumeMetadataUpdateSpec: cnstypes.CnsVolumeMetadataUpdateSpec{
				VolumeId: cnstypes.CnsVolumeId{Id: vol.VolumeId.Id},
				Metadata: cnstypes.CnsVolumeMetadata{
					ContainerCluster:      containerCluster,
					ContainerClusterArray: []cnstypes.CnsContainerCluster{containerCluster},
					Affinity:              need,
				},
			},
			pvName: want.pvName,
			pvUID:  want.pvUID,
		})
	}
	return specs
}

// fullSyncApplyAffinity sends the affinity updates one volume at a time, as
// fullSyncUpdateVolumes does for the other metadata. A failed update is logged and the
// pass goes on to the next volume; the next cycle sends it again. A NotFound fault on the
// call means the volume is gone and is not counted as a failure.
//
// The specs come from a snapshot taken at the start of the cycle, and in the Workload
// flavor UpdateVolumeMetadata re-registers a volume CNS reports as not registered. So
// each call holds volOpsLock and first checks through getPV that the volume's PV still
// exists and may be updated. Both paths that remove a volume from CNS hold the same
// lock: PV deletion, and the CnsUnregisterVolume controller through
// LockVolumeOperations. The controller deletes the PV before it unregisters, so either
// getPV sees the PV gone or being deleted and the volume is skipped, or the controller
// waits for the lock and unregisters after the update. getPV must read the API server,
// not the informer cache, which can still hold a PV the controller has deleted. The
// lock is taken per volume, so the pass never holds off an unregistration for long.
func fullSyncApplyAffinity(ctx context.Context, specs []affinityBackfillSpec, volManager volumes.Manager,
	vc commontypes.FQDN, volOpsLock *sync.Mutex,
	getPV func(name string) (*v1.PersistentVolume, error)) (updated, failed, skipped int) {
	log := logger.GetLogger(ctx)
	for i := range specs {
		spec := &specs[i]
		volumeID := spec.VolumeId.Id
		sent, err := applyAffinityBackfillSpec(ctx, spec, volManager, volOpsLock, getPV)
		switch {
		case !sent:
			skipped++
			if err != nil {
				log.Warnf("FullSync for VC %s: skipping affinity of volume %q, could not read PV %q: %v",
					vc, volumeID, spec.pvName, err)
			} else {
				log.Debugf("FullSync for VC %s: PV %q of volume %q is gone or being deleted, skipping its affinity",
					vc, spec.pvName, volumeID)
			}
		case err == nil:
			updated++
		case cnsvsphere.IsNotFoundError(err):
			log.Debugf("FullSync for VC %s: volume %q is gone, skipping its affinity", vc, volumeID)
		default:
			failed++
			log.Warnf("FullSync for VC %s: failed to set affinity of volume %q: %v", vc, volumeID, err)
		}
	}
	return updated, failed, skipped
}

// applyAffinityBackfillSpec sends one affinity update under volOpsLock if the volume's PV
// still allows it and is still the PV the spec was built from. A PV recreated under the
// same name has a new UID and may name a different affinity, so it is left for the next
// cycle to build a spec from. sent is false when the update was not sent; err is then set
// only when the PV could not be read.
func applyAffinityBackfillSpec(ctx context.Context, spec *affinityBackfillSpec, volManager volumes.Manager,
	volOpsLock *sync.Mutex, getPV func(name string) (*v1.PersistentVolume, error)) (sent bool, err error) {
	volOpsLock.Lock()
	defer volOpsLock.Unlock()
	pv, err := getPV(spec.pvName)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if pv == nil || pv.UID != spec.pvUID || !isAffinityBackfillPV(pv, spec.VolumeId.Id) {
		return false, nil
	}
	return true, volManager.UpdateVolumeMetadata(ctx, &spec.CnsVolumeMetadataUpdateSpec)
}

// fullSyncBackfillAffinity gives volumes the zones, and for host-local volumes the host,
// that their PV names when CNS returns none. It runs after the cycle's other updates, so
// a failure or a long pass never delays the label fixes.
func fullSyncBackfillAffinity(ctx context.Context, cnsVolumeList []cnstypes.CnsVolume,
	k8sPVs []*v1.PersistentVolume, containerCluster cnstypes.CnsContainerCluster,
	volManager volumes.Manager, vc commontypes.FQDN, hostMoIDs map[string]string,
	volOpsLock *sync.Mutex, getPV func(name string) (*v1.PersistentVolume, error)) {
	log := logger.GetLogger(ctx)
	specs := getAffinityBackfillSpecs(cnsVolumeList, k8sPVs, containerCluster, hostMoIDs)
	prometheus.CnsVolumeAffinityPendingGaugeVec.WithLabelValues(vc.String()).Set(float64(len(specs)))
	if len(specs) == 0 {
		return
	}
	updated, failed, skipped := fullSyncApplyAffinity(ctx, specs, volManager, vc, volOpsLock, getPV)
	log.Infof("FullSync for VC %s: affinity backfill updated %d volume(s), %d failed, %d skipped, %d needed it",
		vc, updated, failed, skipped, len(specs))
}
