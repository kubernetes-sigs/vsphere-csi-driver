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
	cnstypes "github.com/vmware/govmomi/cns/types"
	vimtypes "github.com/vmware/govmomi/vim25/types"
	v1 "k8s.io/api/core/v1"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
)

// withHostLocalStorage latches IsHostLocalStorageEnabled for the duration of a test.
func withHostLocalStorage(t *testing.T, enabled bool) {
	t.Helper()
	prev := IsHostLocalStorageEnabled
	IsHostLocalStorageEnabled = enabled
	t.Cleanup(func() { IsHostLocalStorageEnabled = prev })
}

// hostLocalTerm is a node selector term that names a zone and a host, as the PV of a
// host-local volume does.
func hostLocalTerm(zone, hostname string) v1.NodeSelectorTerm {
	return v1.NodeSelectorTerm{MatchExpressions: []v1.NodeSelectorRequirement{
		{Key: v1.LabelTopologyZone, Operator: v1.NodeSelectorOpIn, Values: []string{zone}},
		{Key: v1.LabelHostname, Operator: v1.NodeSelectorOpIn, Values: []string{hostname}},
	}}
}

func hostLocalBackfillPV(volumeID, zone, hostname string) *v1.PersistentVolume {
	pv := affinityPV(hostLocalTerm(zone, hostname))
	pv.Name = "pv-" + volumeID
	pv.Spec.CSI.VolumeHandle = volumeID
	return pv
}

func hostRef(moID string) *vimtypes.ManagedObjectReference {
	return &vimtypes.ManagedObjectReference{Type: "HostSystem", Value: moID}
}

func TestGetHostnameFromNodeAffinityRules(t *testing.T) {
	tests := []struct {
		name string
		pv   *v1.PersistentVolume
		want string
	}{
		{name: "nil pv", pv: nil},
		{name: "no node affinity", pv: affinityPV()},
		{
			name: "zone and hostname in one term",
			pv:   affinityPV(hostLocalTerm("zone-a", "esx-1")),
			want: "esx-1",
		},
		{
			name: "the hostname is lower-cased",
			pv:   affinityPV(hostLocalTerm("zone-a", "ESX-1.Example.com")),
			want: "esx-1.example.com",
		},
		{
			name: "zone only",
			pv:   affinityPV(affinityTerm(v1.LabelTopologyZone, "zone-a")),
		},
		{
			name: "hostname without a zone predates host-local provisioning",
			pv:   affinityPV(affinityTerm(v1.LabelHostname, "esx-1")),
		},
		{
			name: "zone and hostname in different terms",
			pv: affinityPV(
				affinityTerm(v1.LabelTopologyZone, "zone-a"),
				affinityTerm(v1.LabelHostname, "esx-1")),
		},
		{
			name: "the same host in several terms",
			pv:   affinityPV(hostLocalTerm("zone-a", "esx-1"), hostLocalTerm("zone-a", "ESX-1")),
			want: "esx-1",
		},
		{
			name: "two hosts cannot be reduced to one",
			pv:   affinityPV(hostLocalTerm("zone-a", "esx-1"), hostLocalTerm("zone-a", "esx-2")),
		},
		{
			name: "two hostnames in one term",
			pv: affinityPV(v1.NodeSelectorTerm{MatchExpressions: []v1.NodeSelectorRequirement{
				{Key: v1.LabelTopologyZone, Operator: v1.NodeSelectorOpIn, Values: []string{"zone-a"}},
				{Key: v1.LabelHostname, Operator: v1.NodeSelectorOpIn, Values: []string{"esx-1", "esx-2"}},
			}}),
		},
		{
			name: "only the In operator names a host",
			pv: affinityPV(v1.NodeSelectorTerm{MatchExpressions: []v1.NodeSelectorRequirement{
				{Key: v1.LabelTopologyZone, Operator: v1.NodeSelectorOpIn, Values: []string{"zone-a"}},
				{Key: v1.LabelHostname, Operator: v1.NodeSelectorOpNotIn, Values: []string{"esx-1"}},
			}}),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, getHostnameFromNodeAffinityRules(tc.pv))
		})
	}
}

func TestGetHostMoIDsForAffinity(t *testing.T) {
	nodes := map[string]string{"esx-1": "host-10"}
	syncer := func(flavor cnstypes.CnsClusterFlavor) *metadataSyncInformer {
		return &metadataSyncInformer{
			clusterFlavor:     flavor,
			coCommonInterface: &unittestcommon.FakeK8SOrchestrator{NodeNameToHostMoID: nodes},
		}
	}
	tests := []struct {
		name           string
		affinity, host bool
		syncer         *metadataSyncInformer
		want           map[string]string
	}{
		{name: "both capabilities on", affinity: true, host: true,
			syncer: syncer(cnstypes.CnsClusterFlavorWorkload), want: nodes},
		{name: "affinity capability off", affinity: false, host: true,
			syncer: syncer(cnstypes.CnsClusterFlavorWorkload)},
		{name: "host-local capability off", affinity: true, host: false,
			syncer: syncer(cnstypes.CnsClusterFlavorWorkload)},
		{name: "not a supervisor", affinity: true, host: true,
			syncer: syncer(cnstypes.CnsClusterFlavorVanilla)},
		{name: "no orchestrator", affinity: true, host: true,
			syncer: &metadataSyncInformer{clusterFlavor: cnstypes.CnsClusterFlavorWorkload}},
		{name: "no syncer", affinity: true, host: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			withCnsVolumeAffinity(t, tc.affinity)
			withHostLocalStorage(t, tc.host)
			assert.Equal(t, tc.want, getHostMoIDsForAffinity(context.Background(), tc.syncer))
		})
	}
}

func TestGetCnsVolumeAffinityHost(t *testing.T) {
	withCnsVolumeAffinity(t, true)
	pv := hostLocalBackfillPV("vol-1", "zone-a", "ESX-1")
	flavor := cnstypes.CnsClusterFlavorWorkload

	assert.Equal(t, &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a"}, Host: hostRef("host-10")},
		getCnsVolumeAffinity(pv, flavor, map[string]string{"esx-1": "host-10"}),
		"the host is found by its lower-cased name")
	assert.Equal(t, &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a"}},
		getCnsVolumeAffinity(pv, flavor, map[string]string{"esx-2": "host-11"}),
		"a node missing from the map leaves the host out and is not guessed")
	assert.Equal(t, &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a"}},
		getCnsVolumeAffinity(pv, flavor, nil), "no map, no host")

	zonal := affinityPV(affinityTerm(v1.LabelTopologyZone, "zone-a"))
	assert.Equal(t, &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a"}},
		getCnsVolumeAffinity(zonal, flavor, map[string]string{"esx-1": "host-10"}),
		"a zonal PV never gets a host")
}

// TestCsiPVUpdatedSendsHost checks which host-local PVs name their host in their first
// metadata update. A dynamically provisioned PV sends only its zones, because CNS records
// its host from the placement result. A PV created by CnsRegisterVolume, which CNS
// already knows, sends its host too.
func TestCsiPVUpdatedSendsHost(t *testing.T) {
	nodes := map[string]string{"esx-1": "host-10"}
	zonesOnly := &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a"}}
	tests := []struct {
		name    string
		dynamic bool
		host    bool
		want    *cnstypes.CnsVolumeAffinity
	}{
		{name: "dynamic, host-local capability on", dynamic: true, host: true, want: zonesOnly},
		{name: "dynamic, host-local capability off", dynamic: true, host: false, want: zonesOnly},
		{name: "registered, host-local capability on", dynamic: false, host: true,
			want: &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a"}, Host: hostRef("host-10")}},
		{name: "registered, host-local capability off", dynamic: false, host: false, want: zonesOnly},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			withCnsVolumeAffinity(t, true)
			withHostLocalStorage(t, tc.host)
			metadataSyncer, recorder := affinityTestSyncer(t)
			metadataSyncer.coCommonInterface = &unittestcommon.FakeK8SOrchestrator{NodeNameToHostMoID: nodes}
			var oldPv, newPv *v1.PersistentVolume
			if tc.dynamic {
				oldPv = dynamicAffinityPV(v1.VolumePending, hostLocalTerm("zone-a", "esx-1"))
				newPv = dynamicAffinityPV(v1.VolumeBound, hostLocalTerm("zone-a", "esx-1"))
			} else {
				recorder.known = true
				oldPv = affinityPV(hostLocalTerm("zone-a", "esx-1"))
				oldPv.Status.Phase = v1.VolumePending
				newPv = affinityPV(hostLocalTerm("zone-a", "esx-1"))
				newPv.Status.Phase = v1.VolumeBound
			}

			csiPVUpdated(context.Background(), newPv, oldPv, metadataSyncer)

			require.Empty(t, recorder.creates)

			require.Len(t, recorder.updates, 1)
			assert.Equal(t, tc.want, recorder.updates[0].Metadata.Affinity)
		})
	}
}

func TestGetAffinityBackfillSpecsHost(t *testing.T) {
	now := time.Now()
	cluster := backfillContainerCluster()
	nodes := map[string]string{"esx-1": "host-10"}
	pvs := []*v1.PersistentVolume{hostLocalBackfillPV("vol-1", "zone-a", "esx-1")}
	run := func(t *testing.T, cns cnstypes.CnsVolume, hostMoIDs map[string]string,
		at time.Time) ([]cnstypes.CnsVolumeMetadataUpdateSpec, int) {
		t.Helper()
		return getAffinityBackfillSpecs(context.Background(), []cnstypes.CnsVolume{cns}, pvs, cluster,
			affinityBackfillVC, at, hostMoIDs)
	}
	withCnsHost := func(zones []string, host *vimtypes.ManagedObjectReference) cnstypes.CnsVolume {
		vol := cnsBackfillVolume("vol-1")
		vol.Metadata.Affinity = &cnstypes.CnsVolumeAffinity{Zones: zones, Host: host}
		return vol
	}

	t.Run("sends zones and host when CNS has neither", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		resetAffinityBackfillState(t)
		specs, pending := run(t, cnsBackfillVolume("vol-1"), nodes, now)
		require.Len(t, specs, 1)
		assert.Equal(t, 1, pending)
		assert.Equal(t, &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a"}, Host: hostRef("host-10")},
			specs[0].Metadata.Affinity)
	})

	t.Run("sends only the host when CNS has the zones", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		resetAffinityBackfillState(t)
		specs, _ := run(t, withCnsHost([]string{"zone-a"}, nil), nodes, now)
		require.Len(t, specs, 1)
		assert.Equal(t, &cnstypes.CnsVolumeAffinity{Host: hostRef("host-10")}, specs[0].Metadata.Affinity,
			"the zones CNS holds are not sent again")
	})

	t.Run("sends only the zones when CNS has the host", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		resetAffinityBackfillState(t)
		cns := cnsBackfillVolume("vol-1")
		cns.Metadata.Affinity = &cnstypes.CnsVolumeAffinity{Host: hostRef("host-10")}
		specs, _ := run(t, cns, nodes, now)
		require.Len(t, specs, 1)
		assert.Equal(t, &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a"}}, specs[0].Metadata.Affinity)
	})

	t.Run("sends nothing when CNS has both", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		resetAffinityBackfillState(t)
		specs, pending := run(t, withCnsHost([]string{"zone-a"}, hostRef("host-10")), nodes, now)
		assert.Empty(t, specs)
		assert.Zero(t, pending)
	})

	t.Run("does not replace a host CNS already holds", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		resetAffinityBackfillState(t)
		specs, _ := run(t, withCnsHost([]string{"zone-a"}, hostRef("host-99")), nodes, now)
		assert.Empty(t, specs)
	})

	t.Run("sends only the zones when the node is not in the map", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		resetAffinityBackfillState(t)
		specs, _ := run(t, cnsBackfillVolume("vol-1"), map[string]string{}, now)
		require.Len(t, specs, 1)
		assert.Equal(t, &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a"}}, specs[0].Metadata.Affinity)
	})

	t.Run("a host found later is sent although the zones were sent a moment ago", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		resetAffinityBackfillState(t)
		// First cycle: the node map is cold, so only the zones go out.
		specs, _ := run(t, cnsBackfillVolume("vol-1"), map[string]string{}, now)
		require.Len(t, specs, 1)
		markAffinityBackfillAttempted(affinityBackfillVC, "vol-1", now, specs[0].Metadata.Affinity)

		// Next cycle: CNS still returns nothing and the map is warm. The host goes out now,
		// without waiting for the retry interval of the zones.
		specs, _ = run(t, cnsBackfillVolume("vol-1"), nodes, now.Add(time.Minute))
		require.Len(t, specs, 1)
		assert.Equal(t, hostRef("host-10"), specs[0].Metadata.Affinity.Host)
		markAffinityBackfillAttempted(affinityBackfillVC, "vol-1", now.Add(time.Minute), specs[0].Metadata.Affinity)

		// Everything has now been sent, so the volume is left alone until the interval is over.
		specs, _ = run(t, cnsBackfillVolume("vol-1"), nodes, now.Add(2*time.Minute))
		assert.Empty(t, specs)
	})

	t.Run("sends no host without a node map", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		resetAffinityBackfillState(t)
		specs, _ := run(t, withCnsHost([]string{"zone-a"}, nil), nil, now)
		assert.Empty(t, specs, "the host-local capability is off, so there is nothing to send")
	})
}
