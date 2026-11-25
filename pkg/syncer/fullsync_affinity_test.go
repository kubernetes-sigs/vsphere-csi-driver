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
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

var affinityBackfillVC = commontypes.NewFQDN("vc.affinity.test")

// resetAffinityBackfillState empties the record of attempts for the test and restores it after.
func resetAffinityBackfillState(t *testing.T) {
	t.Helper()
	affinityBackfillMu.Lock()
	prev := affinityBackfillAttempted
	affinityBackfillAttempted = map[commontypes.FQDN]map[string]affinityAttempt{}
	affinityBackfillMu.Unlock()
	t.Cleanup(func() {
		affinityBackfillMu.Lock()
		affinityBackfillAttempted = prev
		affinityBackfillMu.Unlock()
	})
}

func backfillContainerCluster() cnstypes.CnsContainerCluster {
	return cnstypes.CnsContainerCluster{
		ClusterId:     "supervisor-cluster",
		ClusterFlavor: string(cnstypes.CnsClusterFlavorWorkload),
	}
}

func zonalBackfillPV(volumeID string, zones ...string) *v1.PersistentVolume {
	var terms []v1.NodeSelectorTerm
	for _, zone := range zones {
		terms = append(terms, affinityTerm(v1.LabelTopologyZone, zone))
	}
	pv := affinityPV(terms...)
	pv.Name = "pv-" + volumeID
	pv.Spec.CSI.VolumeHandle = volumeID
	return pv
}

func cnsBackfillVolume(volumeID string, zones ...string) cnstypes.CnsVolume {
	vol := cnstypes.CnsVolume{VolumeId: cnstypes.CnsVolumeId{Id: volumeID}}
	if len(zones) > 0 {
		vol.Metadata.Affinity = &cnstypes.CnsVolumeAffinity{Zones: zones}
	}
	return vol
}

func TestGetAffinityBackfillSpecs(t *testing.T) {
	now := time.Now()
	cluster := backfillContainerCluster()

	t.Run("sends sorted zones when CNS has none", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		resetAffinityBackfillState(t)
		specs, pending := getAffinityBackfillSpecs(context.Background(),
			[]cnstypes.CnsVolume{cnsBackfillVolume("vol-1")},
			[]*v1.PersistentVolume{zonalBackfillPV("vol-1", "zone-b", "zone-a")}, cluster, affinityBackfillVC, now, nil)
		require.Len(t, specs, 1)
		assert.Equal(t, 1, pending)
		spec := specs[0]
		assert.Equal(t, "vol-1", spec.VolumeId.Id)
		assert.Equal(t, &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a", "zone-b"}}, spec.Metadata.Affinity)
		assert.Equal(t, cluster, spec.Metadata.ContainerCluster)
		assert.Equal(t, []cnstypes.CnsContainerCluster{cluster}, spec.Metadata.ContainerClusterArray)
		assert.Empty(t, spec.Metadata.EntityMetadata, "no entity metadata, so nothing else is rewritten")
	})

	t.Run("skips volumes CNS already returns zones for", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		resetAffinityBackfillState(t)
		specs, pending := getAffinityBackfillSpecs(context.Background(),
			[]cnstypes.CnsVolume{cnsBackfillVolume("vol-1", "zone-a")},
			[]*v1.PersistentVolume{zonalBackfillPV("vol-1", "zone-a")}, cluster, affinityBackfillVC, now, nil)
		assert.Empty(t, specs)
		assert.Zero(t, pending)
	})

	t.Run("sends nothing when the capability is off", func(t *testing.T) {
		withCnsVolumeAffinity(t, false)
		resetAffinityBackfillState(t)
		specs, pending := getAffinityBackfillSpecs(context.Background(),
			[]cnstypes.CnsVolume{cnsBackfillVolume("vol-1")},
			[]*v1.PersistentVolume{zonalBackfillPV("vol-1", "zone-a")}, cluster, affinityBackfillVC, now, nil)
		assert.Empty(t, specs)
		assert.Zero(t, pending)
	})

	t.Run("skips PVs that name no zone", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		resetAffinityBackfillState(t)
		noAffinity := affinityPV()
		noAffinity.Spec.CSI.VolumeHandle = "vol-1"
		hostOnly := affinityPV(affinityTerm(v1.LabelHostname, "esx-1"))
		hostOnly.Spec.CSI.VolumeHandle = "vol-2"
		specs, _ := getAffinityBackfillSpecs(context.Background(),
			[]cnstypes.CnsVolume{cnsBackfillVolume("vol-1"), cnsBackfillVolume("vol-2")},
			[]*v1.PersistentVolume{noAffinity, hostOnly}, cluster, affinityBackfillVC, now, nil)
		assert.Empty(t, specs)
	})

	t.Run("skips file volumes, non-CSI PVs and PVs being deleted", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		resetAffinityBackfillState(t)
		fileVolume := zonalBackfillPV("vol-1", "zone-a")
		fileVolume.Spec.AccessModes = []v1.PersistentVolumeAccessMode{v1.ReadWriteMany}
		nonCSI := zonalBackfillPV("vol-2", "zone-a")
		nonCSI.Spec.CSI = nil
		deleting := zonalBackfillPV("vol-3", "zone-a")
		deleting.DeletionTimestamp = &metav1.Time{Time: now}
		specs, _ := getAffinityBackfillSpecs(context.Background(),
			[]cnstypes.CnsVolume{cnsBackfillVolume("vol-1"), cnsBackfillVolume("vol-2"), cnsBackfillVolume("vol-3")},
			[]*v1.PersistentVolume{fileVolume, nonCSI, deleting}, cluster, affinityBackfillVC, now, nil)
		assert.Empty(t, specs)
	})

	t.Run("skips PVs whose volume is not in CNS", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		resetAffinityBackfillState(t)
		specs, _ := getAffinityBackfillSpecs(context.Background(),
			[]cnstypes.CnsVolume{cnsBackfillVolume("other")},
			[]*v1.PersistentVolume{zonalBackfillPV("vol-1", "zone-a")}, cluster, affinityBackfillVC, now, nil)
		assert.Empty(t, specs)
	})

	t.Run("skips FVS-backed PVs", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		resetAffinityBackfillState(t)
		withFVSEnabled(t, true)
		fvs := zonalBackfillPV("fvs-volume", "zone-a")
		fvs.Spec.CSI.VolumeHandle = common.FVSVolumeIDPrefix + "tenant:fv-1"
		specs, _ := getAffinityBackfillSpecs(context.Background(),
			[]cnstypes.CnsVolume{cnsBackfillVolume(fvs.Spec.CSI.VolumeHandle)},
			[]*v1.PersistentVolume{fvs}, cluster, affinityBackfillVC, now, nil)
		assert.Empty(t, specs)
	})

	t.Run("honours the per-cycle cap in volume ID order", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		resetAffinityBackfillState(t)
		total := affinityBackfillMaxPerCycle + 7
		var cnsVolumes []cnstypes.CnsVolume
		var pvs []*v1.PersistentVolume
		for i := total - 1; i >= 0; i-- { // deliberately not in ID order
			id := fmt.Sprintf("vol-%04d", i)
			cnsVolumes = append(cnsVolumes, cnsBackfillVolume(id))
			pvs = append(pvs, zonalBackfillPV(id, "zone-a"))
		}
		specs, pending := getAffinityBackfillSpecs(context.Background(), cnsVolumes, pvs, cluster,
			affinityBackfillVC, now, nil)
		require.Len(t, specs, affinityBackfillMaxPerCycle)
		assert.Equal(t, total, pending)
		assert.Equal(t, "vol-0000", specs[0].VolumeId.Id)
		assert.Equal(t, fmt.Sprintf("vol-%04d", affinityBackfillMaxPerCycle-1),
			specs[len(specs)-1].VolumeId.Id)
	})

	t.Run("volumes not yet tried go before volumes whose retry interval is over", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		resetAffinityBackfillState(t)
		// vol-1 and vol-2 sort first by ID but were tried earlier and are due again.
		markAffinityBackfillAttempted(affinityBackfillVC, "vol-2", now.Add(-affinityBackfillAttemptTTL-time.Hour), nil)
		markAffinityBackfillAttempted(affinityBackfillVC, "vol-1", now.Add(-affinityBackfillAttemptTTL-time.Minute), nil)
		var cnsVolumes []cnstypes.CnsVolume
		var pvs []*v1.PersistentVolume
		for _, id := range []string{"vol-1", "vol-2", "vol-3", "vol-4"} {
			cnsVolumes = append(cnsVolumes, cnsBackfillVolume(id))
			pvs = append(pvs, zonalBackfillPV(id, "zone-a"))
		}
		specs, _ := getAffinityBackfillSpecs(context.Background(), cnsVolumes, pvs, cluster, affinityBackfillVC, now, nil)
		var order []string
		for _, spec := range specs {
			order = append(order, spec.VolumeId.Id)
		}
		assert.Equal(t, []string{"vol-3", "vol-4", "vol-2", "vol-1"}, order)
	})

	t.Run("leaves a volume alone until the retry interval has passed", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		resetAffinityBackfillState(t)
		markAffinityBackfillAttempted(affinityBackfillVC, "vol-1", now,
			&cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a"}})
		cnsVolumes := []cnstypes.CnsVolume{cnsBackfillVolume("vol-1")}
		pvs := []*v1.PersistentVolume{zonalBackfillPV("vol-1", "zone-a")}

		specs, pending := getAffinityBackfillSpecs(context.Background(), cnsVolumes, pvs, cluster,
			affinityBackfillVC, now.Add(affinityBackfillAttemptTTL-time.Minute), nil)
		assert.Empty(t, specs)
		assert.Equal(t, 1, pending, "still counted as needing affinity")

		specs, _ = getAffinityBackfillSpecs(context.Background(), cnsVolumes, pvs, cluster,
			affinityBackfillVC, now.Add(affinityBackfillAttemptTTL), nil)
		assert.Len(t, specs, 1)
	})
}

func TestPruneAffinityBackfillAttempted(t *testing.T) {
	resetAffinityBackfillState(t)
	now := time.Now()
	markAffinityBackfillAttempted(affinityBackfillVC, "kept", now, nil)
	markAffinityBackfillAttempted(affinityBackfillVC, "gone-from-cns", now, nil)
	markAffinityBackfillAttempted(affinityBackfillVC, "expired", now.Add(-affinityBackfillAttemptTTL), nil)

	pruneAffinityBackfillAttempted(affinityBackfillVC,
		[]cnstypes.CnsVolume{cnsBackfillVolume("kept"), cnsBackfillVolume("expired")}, now)

	assert.Equal(t, map[string]affinityAttempt{"kept": {at: now}}, affinityBackfillAttempted[affinityBackfillVC])
}

// failingAffinityVolumeManager returns the configured error for each UpdateVolumeMetadata call.
type failingAffinityVolumeManager struct {
	*unittestcommon.MockVolumeManager

	mu     sync.Mutex
	errFor func(volumeID string) error
	calls  []string
}

func (m *failingAffinityVolumeManager) UpdateVolumeMetadata(_ context.Context,
	spec *cnstypes.CnsVolumeMetadataUpdateSpec) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, spec.VolumeId.Id)
	return m.errFor(spec.VolumeId.Id)
}

func backfillSpecs(ids ...string) []cnstypes.CnsVolumeMetadataUpdateSpec {
	var specs []cnstypes.CnsVolumeMetadataUpdateSpec
	for _, id := range ids {
		specs = append(specs, cnstypes.CnsVolumeMetadataUpdateSpec{VolumeId: cnstypes.CnsVolumeId{Id: id}})
	}
	return specs
}

func notFoundFault() error {
	return soap.WrapSoapFault(&soap.Fault{
		Code: "ServerFaultCode",
		Detail: struct {
			Fault types.AnyType "xml:\",any,typeattr\""
		}{Fault: types.NotFound{}},
	})
}

func TestFullSyncApplyAffinity(t *testing.T) {
	now := time.Now()
	apply := func(t *testing.T, errFor func(string) error, ids ...string) (*failingAffinityVolumeManager, int, int) {
		t.Helper()
		resetAffinityBackfillState(t)
		mgr := &failingAffinityVolumeManager{MockVolumeManager: &unittestcommon.MockVolumeManager{}, errFor: errFor}
		updated, failed := fullSyncApplyAffinity(context.Background(), backfillSpecs(ids...), mgr, affinityBackfillVC, now)
		return mgr, updated, failed
	}

	t.Run("updates every volume and records the attempt", func(t *testing.T) {
		mgr, updated, failed := apply(t, func(string) error { return nil }, "a", "b", "c")
		assert.Equal(t, []string{"a", "b", "c"}, mgr.calls)
		assert.Equal(t, 3, updated)
		assert.Zero(t, failed)
		assert.Len(t, affinityBackfillAttempted[affinityBackfillVC], 3)
	})

	t.Run("a failure does not stop the pass and is still recorded", func(t *testing.T) {
		mgr, updated, failed := apply(t, func(id string) error {
			if id == "b" {
				return errors.New("boom")
			}
			return nil
		}, "a", "b", "c")
		assert.Equal(t, []string{"a", "b", "c"}, mgr.calls)
		assert.Equal(t, 2, updated)
		assert.Equal(t, 1, failed)
		assert.Contains(t, affinityBackfillAttempted[affinityBackfillVC], "b")
	})

	t.Run("a NotFound fault on the call is skipped without counting as a failure", func(t *testing.T) {
		mgr, updated, failed := apply(t, func(string) error { return notFoundFault() }, "a", "b", "c", "d", "e")
		assert.Len(t, mgr.calls, 5, "NotFound never trips the breaker")
		assert.Zero(t, updated)
		assert.Zero(t, failed)
	})

	t.Run("stops after repeated failures in a row", func(t *testing.T) {
		mgr, updated, failed := apply(t, func(string) error { return errors.New("unsupported") },
			"a", "b", "c", "d", "e")
		assert.Equal(t, []string{"a", "b", "c"}, mgr.calls)
		assert.Zero(t, updated)
		assert.Equal(t, affinityBackfillMaxConsecutiveFailures, failed)
	})

	t.Run("a success resets the failure count", func(t *testing.T) {
		mgr, updated, failed := apply(t, func(id string) error {
			if id == "c" || id == "f" {
				return nil
			}
			return errors.New("flaky")
		}, "a", "b", "c", "d", "e", "f", "g")
		assert.Len(t, mgr.calls, 7)
		assert.Equal(t, 2, updated)
		assert.Equal(t, 5, failed)
	})
}
