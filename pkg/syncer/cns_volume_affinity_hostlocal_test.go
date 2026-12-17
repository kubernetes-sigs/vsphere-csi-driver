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
	cnstypes "github.com/vmware/govmomi/cns/types"
	vimtypes "github.com/vmware/govmomi/vim25/types"
	v1 "k8s.io/api/core/v1"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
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
			name: "a term that allows any host in another zone",
			pv: affinityPV(hostLocalTerm("zone-a", "esx-1"),
				affinityTerm(v1.LabelTopologyZone, "zone-b")),
		},
		{
			name: "a term that names a host without a zone",
			pv: affinityPV(hostLocalTerm("zone-a", "esx-1"),
				affinityTerm(v1.LabelHostname, "esx-1")),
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

// podVMV2HostLocalPV is a host-local PV under the HostLocalStorage + PodVM v2 contract: its
// node affinity names only the zone, and its backing host is recorded on the PV.
func podVMV2HostLocalPV(volumeID, zone, attrHost, annHost string) *v1.PersistentVolume {
	pv := zonalBackfillPV(volumeID, zone)
	if attrHost != "" {
		pv.Spec.CSI.VolumeAttributes = map[string]string{common.AnnESXiHostMoID: attrHost}
	}
	if annHost != "" {
		pv.Annotations = map[string]string{common.AnnPodVMHostPinned: annHost}
	}
	return pv
}

func TestGetCnsVolumeAffinityPodVMV2Host(t *testing.T) {
	withCnsVolumeAffinity(t, true)
	flavor := cnstypes.CnsClusterFlavorWorkload
	withHost := &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a"}, Host: hostRef("host-20")}
	zonesOnly := &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a"}}

	assert.Equal(t, withHost,
		getCnsVolumeAffinity(podVMV2HostLocalPV("vol-1", "zone-a", "host-20", ""), flavor, map[string]string{}),
		"the host recorded in the volume attribute is used without the node map")
	assert.Equal(t, withHost,
		getCnsVolumeAffinity(podVMV2HostLocalPV("vol-1", "zone-a", "", "host-20"), flavor, map[string]string{}),
		"the host recorded in the pin annotation is used without the node map")
	assert.Equal(t, zonesOnly,
		getCnsVolumeAffinity(podVMV2HostLocalPV("vol-1", "zone-a", "host-20", "host-20"), flavor, nil),
		"no map means the host-local capability is off, so no host is sent")

	legacy := hostLocalBackfillPV("vol-1", "zone-a", "esx-1")
	assert.Equal(t, &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a"}, Host: hostRef("host-10")},
		getCnsVolumeAffinity(legacy, flavor, map[string]string{"esx-1": "host-10"}),
		"a legacy PV without a recorded host still resolves its hostname")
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
	cluster := backfillContainerCluster()
	nodes := map[string]string{"esx-1": "host-10"}
	pvs := []*v1.PersistentVolume{hostLocalBackfillPV("vol-1", "zone-a", "esx-1")}
	run := func(t *testing.T, cns cnstypes.CnsVolume,
		hostMoIDs map[string]string) []affinityBackfillSpec {
		t.Helper()
		return getAffinityBackfillSpecs([]cnstypes.CnsVolume{cns}, pvs, cluster, hostMoIDs)
	}
	withCnsHost := func(zones []string, host *vimtypes.ManagedObjectReference) cnstypes.CnsVolume {
		vol := cnsBackfillVolume("vol-1")
		vol.Metadata.Affinity = &cnstypes.CnsVolumeAffinity{Zones: zones, Host: host}
		return vol
	}

	t.Run("sends zones and host when CNS has neither", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		specs := run(t, cnsBackfillVolume("vol-1"), nodes)
		require.Len(t, specs, 1)
		assert.Equal(t, &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a"}, Host: hostRef("host-10")},
			specs[0].Metadata.Affinity)
	})

	t.Run("sends only the host when CNS has the zones", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		specs := run(t, withCnsHost([]string{"zone-a"}, nil), nodes)
		require.Len(t, specs, 1)
		assert.Equal(t, &cnstypes.CnsVolumeAffinity{Host: hostRef("host-10")}, specs[0].Metadata.Affinity,
			"the zones CNS holds are not sent again")
	})

	t.Run("sends only the zones when CNS has the host", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		cns := cnsBackfillVolume("vol-1")
		cns.Metadata.Affinity = &cnstypes.CnsVolumeAffinity{Host: hostRef("host-10")}
		specs := run(t, cns, nodes)
		require.Len(t, specs, 1)
		assert.Equal(t, &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a"}}, specs[0].Metadata.Affinity)
	})

	t.Run("sends nothing when CNS has both", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		specs := run(t, withCnsHost([]string{"zone-a"}, hostRef("host-10")), nodes)
		assert.Empty(t, specs)
	})

	t.Run("does not replace a host CNS already holds", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		specs := run(t, withCnsHost([]string{"zone-a"}, hostRef("host-99")), nodes)
		assert.Empty(t, specs)
	})

	t.Run("sends only the zones when the node is not in the map", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		specs := run(t, cnsBackfillVolume("vol-1"), map[string]string{})
		require.Len(t, specs, 1)
		assert.Equal(t, &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a"}}, specs[0].Metadata.Affinity)
	})

	t.Run("a host found later is sent in the next cycle", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		// First cycle: the node map is cold, so only the zones go out.
		specs := run(t, cnsBackfillVolume("vol-1"), map[string]string{})
		require.Len(t, specs, 1)
		assert.Nil(t, specs[0].Metadata.Affinity.Host)

		// Next cycle: CNS returns the zones and the map is warm, so the host goes out.
		specs = run(t, withCnsHost([]string{"zone-a"}, nil), nodes)
		require.Len(t, specs, 1)
		assert.Equal(t, &cnstypes.CnsVolumeAffinity{Host: hostRef("host-10")}, specs[0].Metadata.Affinity)
	})

	t.Run("restores the recorded host of a PodVM v2 host-local PV", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		podVMV2 := []*v1.PersistentVolume{podVMV2HostLocalPV("vol-1", "zone-a", "host-20", "host-20")}
		specs := getAffinityBackfillSpecs([]cnstypes.CnsVolume{withCnsHost([]string{"zone-a"}, nil)},
			podVMV2, cluster, map[string]string{})
		require.Len(t, specs, 1)
		assert.Equal(t, &cnstypes.CnsVolumeAffinity{Host: hostRef("host-20")}, specs[0].Metadata.Affinity)
	})

	t.Run("sends no host without a node map", func(t *testing.T) {
		withCnsVolumeAffinity(t, true)
		specs := run(t, withCnsHost([]string{"zone-a"}, nil), nil)
		assert.Empty(t, specs, "the host-local capability is off, so there is nothing to send")
	})
}
