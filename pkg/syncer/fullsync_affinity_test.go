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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

var affinityBackfillVC = commontypes.NewFQDN("vc.affinity.test")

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
	pv.UID = backfillPVUID(volumeID)
	pv.Spec.CSI.VolumeHandle = volumeID
	return pv
}

func backfillPVUID(volumeID string) k8stypes.UID {
	return k8stypes.UID("uid-" + volumeID)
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
		specs := getAffinityBackfillSpecs(
			[]cnstypes.CnsVolume{cnsBackfillVolume("vol-1")},
			[]*v1.PersistentVolume{zonalBackfillPV("vol-1", "zone-b", "zone-a")}, cluster, nil)
		require.Len(t, specs, 1)
		spec := specs[0]
		assert.Equal(t, "vol-1", spec.VolumeId.Id)
		assert.Equal(t, "pv-vol-1", spec.pvName)
		assert.Equal(t, backfillPVUID("vol-1"), spec.pvUID)
		assert.Equal(t, &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a", "zone-b"}}, spec.Metadata.Affinity)
		assert.Equal(t, cluster, spec.Metadata.ContainerCluster)
		assert.Equal(t, []cnstypes.CnsContainerCluster{cluster}, spec.Metadata.ContainerClusterArray)
		assert.Empty(t, spec.Metadata.EntityMetadata, "no entity metadata, so nothing else is rewritten")
	})

	t.Run("skips volumes CNS already returns zones for", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		specs := getAffinityBackfillSpecs(
			[]cnstypes.CnsVolume{cnsBackfillVolume("vol-1", "zone-a")},
			[]*v1.PersistentVolume{zonalBackfillPV("vol-1", "zone-a")}, cluster, nil)
		assert.Empty(t, specs)
	})

	t.Run("sends nothing when the capability is off", func(t *testing.T) {
		withCnsVolumeAffinity(t, false)
		specs := getAffinityBackfillSpecs(
			[]cnstypes.CnsVolume{cnsBackfillVolume("vol-1")},
			[]*v1.PersistentVolume{zonalBackfillPV("vol-1", "zone-a")}, cluster, nil)
		assert.Empty(t, specs)
	})

	t.Run("skips PVs that name no zone", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		noAffinity := affinityPV()
		noAffinity.Spec.CSI.VolumeHandle = "vol-1"
		hostOnly := affinityPV(affinityTerm(v1.LabelHostname, "esx-1"))
		hostOnly.Spec.CSI.VolumeHandle = "vol-2"
		specs := getAffinityBackfillSpecs(
			[]cnstypes.CnsVolume{cnsBackfillVolume("vol-1"), cnsBackfillVolume("vol-2")},
			[]*v1.PersistentVolume{noAffinity, hostOnly}, cluster, nil)
		assert.Empty(t, specs)
	})

	t.Run("skips file volumes, non-CSI PVs and PVs being deleted", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		fileVolume := zonalBackfillPV("vol-1", "zone-a")
		fileVolume.Spec.AccessModes = []v1.PersistentVolumeAccessMode{v1.ReadWriteMany}
		nonCSI := zonalBackfillPV("vol-2", "zone-a")
		nonCSI.Spec.CSI = nil
		deleting := zonalBackfillPV("vol-3", "zone-a")
		deleting.DeletionTimestamp = &metav1.Time{Time: now}
		specs := getAffinityBackfillSpecs(
			[]cnstypes.CnsVolume{cnsBackfillVolume("vol-1"), cnsBackfillVolume("vol-2"), cnsBackfillVolume("vol-3")},
			[]*v1.PersistentVolume{fileVolume, nonCSI, deleting}, cluster, nil)
		assert.Empty(t, specs)
	})

	t.Run("skips Released PVs whose reclaim policy is Delete", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		releasedDelete := zonalBackfillPV("vol-1", "zone-a")
		releasedDelete.Status.Phase = v1.VolumeReleased
		releasedDelete.Spec.PersistentVolumeReclaimPolicy = v1.PersistentVolumeReclaimDelete
		releasedRetain := zonalBackfillPV("vol-2", "zone-a")
		releasedRetain.Status.Phase = v1.VolumeReleased
		releasedRetain.Spec.PersistentVolumeReclaimPolicy = v1.PersistentVolumeReclaimRetain
		specs := getAffinityBackfillSpecs(
			[]cnstypes.CnsVolume{cnsBackfillVolume("vol-1"), cnsBackfillVolume("vol-2")},
			[]*v1.PersistentVolume{releasedDelete, releasedRetain}, cluster, nil)
		require.Len(t, specs, 1)
		assert.Equal(t, "vol-2", specs[0].VolumeId.Id, "a Released Retain PV keeps its volume")
	})

	t.Run("skips PVs whose volume is not in CNS", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		specs := getAffinityBackfillSpecs(
			[]cnstypes.CnsVolume{cnsBackfillVolume("other")},
			[]*v1.PersistentVolume{zonalBackfillPV("vol-1", "zone-a")}, cluster, nil)
		assert.Empty(t, specs)
	})

	t.Run("matches an imported PV whose volume handle is not in lower case", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		imported := zonalBackfillPV("VOL-Mixed-1", "zone-a")
		specs := getAffinityBackfillSpecs(
			[]cnstypes.CnsVolume{cnsBackfillVolume("vol-mixed-1")},
			[]*v1.PersistentVolume{imported}, cluster, nil)
		require.Len(t, specs, 1)
		assert.Equal(t, "vol-mixed-1", specs[0].VolumeId.Id, "the spec carries the ID CNS returns")
		assert.Equal(t, imported.Name, specs[0].pvName)
	})

	t.Run("skips FVS-backed PVs", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		withFVSEnabled(t, true)
		fvs := zonalBackfillPV("fvs-volume", "zone-a")
		fvs.Spec.CSI.VolumeHandle = common.FVSVolumeIDPrefix + "tenant:fv-1"
		specs := getAffinityBackfillSpecs(
			[]cnstypes.CnsVolume{cnsBackfillVolume(fvs.Spec.CSI.VolumeHandle)},
			[]*v1.PersistentVolume{fvs}, cluster, nil)
		assert.Empty(t, specs)
	})
}

// failingAffinityVolumeManager returns the configured error for each UpdateVolumeMetadata call.
type failingAffinityVolumeManager struct {
	*unittestcommon.MockVolumeManager

	mu     sync.Mutex
	errFor func(volumeID string) error
	calls  []string
	// volOpsLock, when set, must be held by the caller during every update.
	volOpsLock     *sync.Mutex
	calledUnlocked bool
}

func (m *failingAffinityVolumeManager) UpdateVolumeMetadata(_ context.Context,
	spec *cnstypes.CnsVolumeMetadataUpdateSpec) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, spec.VolumeId.Id)
	if m.volOpsLock != nil && m.volOpsLock.TryLock() {
		m.volOpsLock.Unlock()
		m.calledUnlocked = true
	}
	return m.errFor(spec.VolumeId.Id)
}

func backfillSpecs(ids ...string) []affinityBackfillSpec {
	var specs []affinityBackfillSpec
	for _, id := range ids {
		specs = append(specs, affinityBackfillSpec{
			CnsVolumeMetadataUpdateSpec: cnstypes.CnsVolumeMetadataUpdateSpec{VolumeId: cnstypes.CnsVolumeId{Id: id}},
			pvName:                      "pv-" + id,
			pvUID:                       backfillPVUID(id),
		})
	}
	return specs
}

// livePVs returns a PV getter that finds a live zonal PV named pv-<id> for each ID in ids
// and reports NotFound for any other name.
func livePVs(ids ...string) func(string) (*v1.PersistentVolume, error) {
	pvs := map[string]*v1.PersistentVolume{}
	for _, id := range ids {
		pv := zonalBackfillPV(id, "zone-a")
		pvs[pv.Name] = pv
	}
	return func(name string) (*v1.PersistentVolume, error) {
		if pv, ok := pvs[name]; ok {
			return pv, nil
		}
		return nil, apierrors.NewNotFound(v1.Resource("persistentvolume"), name)
	}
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
	type result struct {
		mgr                      *failingAffinityVolumeManager
		updated, failed, skipped int
	}
	applyWith := func(t *testing.T, errFor func(string) error, getPV func(string) (*v1.PersistentVolume, error),
		ids ...string) result {
		t.Helper()
		lock := &sync.Mutex{}
		mgr := &failingAffinityVolumeManager{
			MockVolumeManager: &unittestcommon.MockVolumeManager{}, errFor: errFor, volOpsLock: lock,
		}
		updated, failed, skipped := fullSyncApplyAffinity(context.Background(), backfillSpecs(ids...), mgr,
			affinityBackfillVC, lock, getPV)
		assert.False(t, mgr.calledUnlocked, "every update holds the volume operations lock")
		assert.True(t, lock.TryLock(), "the lock is released after the pass")
		return result{mgr, updated, failed, skipped}
	}
	apply := func(t *testing.T, errFor func(string) error, ids ...string) result {
		t.Helper()
		return applyWith(t, errFor, livePVs(ids...), ids...)
	}
	ok := func(string) error { return nil }

	t.Run("updates every volume", func(t *testing.T) {
		r := apply(t, ok, "a", "b", "c")
		assert.Equal(t, []string{"a", "b", "c"}, r.mgr.calls)
		assert.Equal(t, 3, r.updated)
		assert.Zero(t, r.failed)
		assert.Zero(t, r.skipped)
	})

	t.Run("a failure goes on to the next volume", func(t *testing.T) {
		r := apply(t, func(id string) error {
			if id == "b" {
				return errors.New("boom")
			}
			return nil
		}, "a", "b", "c")
		assert.Equal(t, []string{"a", "b", "c"}, r.mgr.calls)
		assert.Equal(t, 2, r.updated)
		assert.Equal(t, 1, r.failed)
	})

	t.Run("failures in a row never stop the pass", func(t *testing.T) {
		r := apply(t, func(string) error { return errors.New("boom") }, "a", "b", "c", "d", "e")
		assert.Equal(t, []string{"a", "b", "c", "d", "e"}, r.mgr.calls)
		assert.Zero(t, r.updated)
		assert.Equal(t, 5, r.failed)
	})

	t.Run("a NotFound fault on the call is skipped without counting as a failure", func(t *testing.T) {
		r := apply(t, func(string) error { return notFoundFault() }, "a", "b", "c")
		assert.Len(t, r.mgr.calls, 3)
		assert.Zero(t, r.updated)
		assert.Zero(t, r.failed)
	})

	t.Run("a volume whose PV is gone since the snapshot is never updated", func(t *testing.T) {
		// b was unregistered mid-pass: its PV is deleted, so updating it could re-register it.
		r := applyWith(t, ok, livePVs("a", "c"), "a", "b", "c")
		assert.Equal(t, []string{"a", "c"}, r.mgr.calls)
		assert.Equal(t, 2, r.updated)
		assert.Equal(t, 1, r.skipped)
	})

	t.Run("a PV that is being deleted, Released for deletion or now names another volume is skipped",
		func(t *testing.T) {
			deleting := zonalBackfillPV("a", "zone-a")
			deleting.DeletionTimestamp = &metav1.Time{}
			released := zonalBackfillPV("b", "zone-a")
			released.Status.Phase = v1.VolumeReleased
			released.Spec.PersistentVolumeReclaimPolicy = v1.PersistentVolumeReclaimDelete
			other := zonalBackfillPV("c", "zone-a")
			other.Spec.CSI.VolumeHandle = "someone-else"
			pvs := map[string]*v1.PersistentVolume{"pv-a": deleting, "pv-b": released, "pv-c": other}
			r := applyWith(t, ok, func(name string) (*v1.PersistentVolume, error) { return pvs[name], nil },
				"a", "b", "c")
			assert.Empty(t, r.mgr.calls)
			assert.Equal(t, 3, r.skipped)
		})

	t.Run("a PV recreated under the same name since the snapshot is skipped", func(t *testing.T) {
		// pv-a was deleted and recreated with the same volume handle: its UID changed, and
		// its affinity may differ from the one in the spec.
		recreated := zonalBackfillPV("a", "zone-b")
		recreated.UID = "uid-a-recreated"
		live := livePVs("b")
		r := applyWith(t, ok, func(name string) (*v1.PersistentVolume, error) {
			if name == "pv-a" {
				return recreated, nil
			}
			return live(name)
		}, "a", "b")
		assert.Equal(t, []string{"b"}, r.mgr.calls)
		assert.Equal(t, 1, r.updated)
		assert.Equal(t, 1, r.skipped)
	})

	t.Run("a PV whose volume handle differs from the CNS ID only in case is updated", func(t *testing.T) {
		mixedCase := zonalBackfillPV("a", "zone-a")
		mixedCase.Spec.CSI.VolumeHandle = "A"
		r := applyWith(t, ok, func(name string) (*v1.PersistentVolume, error) { return mixedCase, nil }, "a")
		assert.Equal(t, []string{"a"}, r.mgr.calls)
		assert.Equal(t, 1, r.updated)
	})

	t.Run("a PV that cannot be read is skipped and the pass goes on", func(t *testing.T) {
		live := livePVs("b")
		r := applyWith(t, ok, func(name string) (*v1.PersistentVolume, error) {
			if name == "pv-a" {
				return nil, errors.New("lister broken")
			}
			return live(name)
		}, "a", "b")
		assert.Equal(t, []string{"b"}, r.mgr.calls)
		assert.Equal(t, 1, r.updated)
		assert.Equal(t, 1, r.skipped)
	})
}

func TestFullSyncBackfillAffinityRetriesEveryCycle(t *testing.T) {
	withCnsVolumeAffinity(t, true)
	cluster := backfillContainerCluster()
	pvs := []*v1.PersistentVolume{zonalBackfillPV("vol-1", "zone-a"), zonalBackfillPV("vol-2", "zone-a")}
	cnsVolumes := []cnstypes.CnsVolume{cnsBackfillVolume("vol-1"), cnsBackfillVolume("vol-2")}
	mgr := &failingAffinityVolumeManager{
		MockVolumeManager: &unittestcommon.MockVolumeManager{},
		errFor:            func(string) error { return errors.New("boom") },
	}
	lock := &sync.Mutex{}
	getPV := livePVs("vol-1", "vol-2")
	backfill := func(cns []cnstypes.CnsVolume) {
		fullSyncBackfillAffinity(context.Background(), cns, pvs, cluster, mgr, affinityBackfillVC, nil, lock, getPV)
	}

	// CNS still returns no zones after a failed cycle, so the next cycle sends both again.
	backfill(cnsVolumes)
	backfill(cnsVolumes)
	assert.Equal(t, []string{"vol-1", "vol-2", "vol-1", "vol-2"}, mgr.calls)

	// Once CNS returns the zones, nothing is sent.
	mgr.calls = nil
	backfill([]cnstypes.CnsVolume{cnsBackfillVolume("vol-1", "zone-a"), cnsBackfillVolume("vol-2", "zone-a")})
	assert.Empty(t, mgr.calls)
}
