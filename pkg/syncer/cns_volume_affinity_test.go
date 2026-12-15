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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cnstypes "github.com/vmware/govmomi/cns/types"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
)

const affinityTestVolumeHandle = "5a5b0b7c-0000-0000-0000-affinitytest"

// affinityTerm builds a node selector term with the given key and values.
func affinityTerm(key string, values ...string) v1.NodeSelectorTerm {
	return v1.NodeSelectorTerm{MatchExpressions: []v1.NodeSelectorRequirement{
		{Key: key, Operator: v1.NodeSelectorOpIn, Values: values},
	}}
}

func affinityPV(terms ...v1.NodeSelectorTerm) *v1.PersistentVolume {
	pv := &v1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-affinity"},
		Spec: v1.PersistentVolumeSpec{
			PersistentVolumeSource: v1.PersistentVolumeSource{
				CSI: &v1.CSIPersistentVolumeSource{
					Driver:       "csi.vsphere.vmware.com",
					VolumeHandle: affinityTestVolumeHandle,
				},
			},
			AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
		},
	}
	if len(terms) > 0 {
		pv.Spec.NodeAffinity = &v1.VolumeNodeAffinity{
			Required: &v1.NodeSelector{NodeSelectorTerms: terms},
		}
	}
	return pv
}

// withCnsVolumeAffinity latches IsCnsVolumeAffinityEnabled for the duration of a test.
func withCnsVolumeAffinity(t *testing.T, enabled bool) {
	t.Helper()
	prev := IsCnsVolumeAffinityEnabled
	IsCnsVolumeAffinityEnabled = enabled
	t.Cleanup(func() { IsCnsVolumeAffinityEnabled = prev })
}

func TestGetZonesFromNodeAffinityRules(t *testing.T) {
	tests := []struct {
		name string
		pv   *v1.PersistentVolume
		want []string
	}{
		{name: "nil pv", pv: nil, want: nil},
		{name: "no node affinity", pv: affinityPV(), want: nil},
		{
			name: "single zone",
			pv:   affinityPV(affinityTerm(v1.LabelTopologyZone, "zone-a")),
			want: []string{"zone-a"},
		},
		{
			name: "zones across terms are merged and sorted",
			pv: affinityPV(
				affinityTerm(v1.LabelTopologyZone, "zone-c"),
				affinityTerm(v1.LabelTopologyZone, "zone-a"),
				affinityTerm(v1.LabelTopologyZone, "zone-b")),
			want: []string{"zone-a", "zone-b", "zone-c"},
		},
		{
			name: "several values in one term are sorted",
			pv:   affinityPV(affinityTerm(v1.LabelTopologyZone, "zone-b", "zone-a")),
			want: []string{"zone-a", "zone-b"},
		},
		{
			name: "duplicate zones are removed",
			pv: affinityPV(
				affinityTerm(v1.LabelTopologyZone, "zone-a"),
				affinityTerm(v1.LabelTopologyZone, "zone-a", "zone-b")),
			want: []string{"zone-a", "zone-b"},
		},
		{
			name: "host-local term keeps the zone and ignores the hostname",
			pv: affinityPV(v1.NodeSelectorTerm{MatchExpressions: []v1.NodeSelectorRequirement{
				{Key: v1.LabelTopologyZone, Operator: v1.NodeSelectorOpIn, Values: []string{"zone-a"}},
				{Key: v1.LabelHostname, Operator: v1.NodeSelectorOpIn, Values: []string{"esx-1"}},
			}}),
			want: []string{"zone-a"},
		},
		{
			name: "hostname only has no zone",
			pv:   affinityPV(affinityTerm(v1.LabelHostname, "esx-1")),
			want: nil,
		},
		{
			name: "only the In operator names a zone",
			pv: affinityPV(v1.NodeSelectorTerm{MatchExpressions: []v1.NodeSelectorRequirement{
				{Key: v1.LabelTopologyZone, Operator: v1.NodeSelectorOpNotIn, Values: []string{"zone-a"}},
			}}),
			want: nil,
		},
		{
			name: "required without terms",
			pv: func() *v1.PersistentVolume {
				pv := affinityPV()
				pv.Spec.NodeAffinity = &v1.VolumeNodeAffinity{Required: &v1.NodeSelector{}}
				return pv
			}(),
			want: nil,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, getZonesFromNodeAffinityRules(tc.pv))
		})
	}
}

func TestGetCnsVolumeAffinity(t *testing.T) {
	zonalPV := func() *v1.PersistentVolume {
		return affinityPV(
			affinityTerm(v1.LabelTopologyZone, "zone-b"),
			affinityTerm(v1.LabelTopologyZone, "zone-a"))
	}
	fileSharePV := func() *v1.PersistentVolume {
		pv := zonalPV()
		pv.Spec.AccessModes = []v1.PersistentVolumeAccessMode{v1.ReadWriteMany}
		return pv
	}
	tests := []struct {
		name    string
		enabled bool
		flavor  cnstypes.CnsClusterFlavor
		pv      *v1.PersistentVolume
		want    *cnstypes.CnsVolumeAffinity
	}{
		{
			name: "enabled on a supervisor sends sorted zones", enabled: true,
			flavor: cnstypes.CnsClusterFlavorWorkload, pv: zonalPV(),
			want: &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a", "zone-b"}},
		},
		{
			name: "capability off", enabled: false,
			flavor: cnstypes.CnsClusterFlavorWorkload, pv: zonalPV(),
		},
		{
			name: "vanilla cluster", enabled: true,
			flavor: cnstypes.CnsClusterFlavorVanilla, pv: zonalPV(),
		},
		{
			name: "guest cluster", enabled: true,
			flavor: cnstypes.CnsClusterFlavorGuest, pv: zonalPV(),
		},
		{
			name: "pv without node affinity", enabled: true,
			flavor: cnstypes.CnsClusterFlavorWorkload, pv: affinityPV(),
		},
		{
			name: "pv with only a hostname", enabled: true,
			flavor: cnstypes.CnsClusterFlavorWorkload,
			pv:     affinityPV(affinityTerm(v1.LabelHostname, "esx-1")),
		},
		{
			name: "pv without a csi source", enabled: true,
			flavor: cnstypes.CnsClusterFlavorWorkload,
			pv: func() *v1.PersistentVolume {
				pv := zonalPV()
				pv.Spec.CSI = nil
				return pv
			}(),
		},
		{
			name: "file volume", enabled: true,
			flavor: cnstypes.CnsClusterFlavorWorkload, pv: fileSharePV(),
		},
		{
			name: "nil pv", enabled: true,
			flavor: cnstypes.CnsClusterFlavorWorkload, pv: nil,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			withCnsVolumeAffinity(t, tc.enabled)
			prevSharedDisk := isSharedDiskEnabled
			isSharedDiskEnabled = false
			t.Cleanup(func() { isSharedDiskEnabled = prevSharedDisk })
			assert.Equal(t, tc.want, getCnsVolumeAffinity(tc.pv, tc.flavor, nil))
		})
	}
}

// affinityRecordingVolumeManager records the specs that reach CNS.
type affinityRecordingVolumeManager struct {
	*unittestcommon.MockVolumeManager

	// known makes QueryAllVolume report the volume, as CNS does for a volume that
	// CnsRegisterVolume has already registered.
	known bool

	mu      sync.Mutex
	updates []*cnstypes.CnsVolumeMetadataUpdateSpec
	creates []*cnstypes.CnsVolumeCreateSpec
}

func (m *affinityRecordingVolumeManager) UpdateVolumeMetadata(_ context.Context,
	spec *cnstypes.CnsVolumeMetadataUpdateSpec) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.updates = append(m.updates, spec)
	return nil
}

func (m *affinityRecordingVolumeManager) CreateVolume(_ context.Context, spec *cnstypes.CnsVolumeCreateSpec,
	_ interface{}) (*volumes.CnsVolumeInfo, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.creates = append(m.creates, spec)
	return nil, "", nil
}

// QueryAllVolume reports that CNS does not know the volume yet, which sends the
// static provisioning path to CreateVolume, unless known is set, which sends it to
// UpdateVolumeMetadata.
func (m *affinityRecordingVolumeManager) QueryAllVolume(_ context.Context, filter cnstypes.CnsQueryFilter,
	_ cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error) {
	if !m.known || len(filter.VolumeIds) == 0 {
		return &cnstypes.CnsQueryResult{}, nil
	}
	return &cnstypes.CnsQueryResult{Volumes: []cnstypes.CnsVolume{{VolumeId: filter.VolumeIds[0]}}}, nil
}

// affinityTestSyncer returns a Supervisor syncer wired to a recording volume manager.
func affinityTestSyncer(t *testing.T) (*metadataSyncInformer, *affinityRecordingVolumeManager) {
	t.Helper()
	host := commontypes.NewFQDN("vc.affinity.test")
	recorder := &affinityRecordingVolumeManager{MockVolumeManager: &unittestcommon.MockVolumeManager{}}

	prevCluster := clusterIDforVolumeMetadata
	clusterIDforVolumeMetadata = "supervisor-cluster"
	prevLock := volumeOperationsLock
	volumeOperationsLock = map[commontypes.FQDN]*sync.Mutex{host: {}}
	t.Cleanup(func() {
		clusterIDforVolumeMetadata = prevCluster
		volumeOperationsLock = prevLock
	})

	return &metadataSyncInformer{
		clusterFlavor: cnstypes.CnsClusterFlavorWorkload,
		host:          host,
		volumeManager: recorder,
		configInfo: config.NewConfigurationInfo(&config.Config{
			VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
				host: {User: "administrator@vsphere.local"},
			},
		}),
	}, recorder
}

func dynamicAffinityPV(phase v1.PersistentVolumePhase, terms ...v1.NodeSelectorTerm) *v1.PersistentVolume {
	pv := affinityPV(terms...)
	pv.Spec.CSI.VolumeAttributes = map[string]string{attribCSIProvisionerID: "1700000000-csi.vsphere.vmware.com"}
	pv.Status.Phase = phase
	return pv
}

// TestCsiPVUpdatedSendsAffinity checks that the metadata update issued when a dynamically
// provisioned PV first appears carries the zones from the PV node affinity.
func TestCsiPVUpdatedSendsAffinity(t *testing.T) {
	zones := []v1.NodeSelectorTerm{
		affinityTerm(v1.LabelTopologyZone, "zone-b"),
		affinityTerm(v1.LabelTopologyZone, "zone-a"),
	}
	tests := []struct {
		name    string
		enabled bool
		terms   []v1.NodeSelectorTerm
		want    *cnstypes.CnsVolumeAffinity
	}{
		{
			name: "zonal pv", enabled: true, terms: zones,
			want: &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a", "zone-b"}},
		},
		{name: "capability off", enabled: false, terms: zones},
		{name: "pv without node affinity", enabled: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			withCnsVolumeAffinity(t, tc.enabled)
			metadataSyncer, recorder := affinityTestSyncer(t)
			oldPv := dynamicAffinityPV(v1.VolumePending, tc.terms...)
			newPv := dynamicAffinityPV(v1.VolumeBound, tc.terms...)

			csiPVUpdated(context.Background(), newPv, oldPv, metadataSyncer)

			require.Len(t, recorder.updates, 1)
			spec := recorder.updates[0]
			assert.Equal(t, affinityTestVolumeHandle, spec.VolumeId.Id)
			assert.Equal(t, tc.want, spec.Metadata.Affinity)
			assert.NotEmpty(t, spec.Metadata.EntityMetadata, "the PV entity metadata is still sent")
			assert.Equal(t, "supervisor-cluster", spec.Metadata.ContainerCluster.ClusterId)
		})
	}
}

// TestCsiPVUpdatedStaticVolumeCreateCarriesAffinity checks that an admin-created static PV,
// which CSI registers with CreateVolume, hands the zones to CNS in the create spec.
func TestCsiPVUpdatedStaticVolumeCreateCarriesAffinity(t *testing.T) {
	withCnsVolumeAffinity(t, true)
	metadataSyncer, recorder := affinityTestSyncer(t)
	terms := []v1.NodeSelectorTerm{
		affinityTerm(v1.LabelTopologyZone, "zone-b"),
		affinityTerm(v1.LabelTopologyZone, "zone-a"),
	}
	oldPv := affinityPV(terms...)
	oldPv.Status.Phase = v1.VolumePending
	newPv := affinityPV(terms...)
	newPv.Status.Phase = v1.VolumeAvailable

	csiPVUpdated(context.Background(), newPv, oldPv, metadataSyncer)

	require.Len(t, recorder.creates, 1)
	assert.Empty(t, recorder.updates, "the static path returns after CreateVolume")
	assert.Equal(t, &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a", "zone-b"}},
		recorder.creates[0].Metadata.Affinity)
}

// TestFullSyncCreateSpecCarriesAffinity checks that a volume full sync has to register
// again, because CNS lost it, gets its zones back in the create spec.
func TestFullSyncCreateSpecCarriesAffinity(t *testing.T) {
	withCnsVolumeAffinity(t, true)
	vc := commontypes.NewFQDN("vc.affinity.test")
	prevCreationMap := cnsCreationMap
	cnsCreationMap = map[commontypes.FQDN]map[string]bool{vc: {}}
	t.Cleanup(func() { cnsCreationMap = prevCreationMap })

	pv := affinityPV(
		affinityTerm(v1.LabelTopologyZone, "zone-b"),
		affinityTerm(v1.LabelTopologyZone, "zone-a"))
	k8sMetadata := map[string][]cnstypes.BaseCnsEntityMetadata{affinityTestVolumeHandle: nil}
	containerCluster := cnstypes.CnsContainerCluster{
		ClusterId:     "supervisor-cluster",
		ClusterFlavor: string(cnstypes.CnsClusterFlavorWorkload),
	}
	run := func() []cnstypes.CnsVolumeCreateSpec {
		creates, _ := fullSyncGetVolumeSpecs(context.Background(), "9.2.0", []*v1.PersistentVolume{pv},
			map[string][]cnstypes.BaseCnsEntityMetadata{}, k8sMetadata, map[string]bool{},
			containerCluster, false, vc)
		return creates
	}

	assert.Empty(t, run(), "a volume missing from CNS is only created once it stays missing for two cycles")
	creates := run()
	require.Len(t, creates, 1)
	assert.Equal(t, &cnstypes.CnsVolumeAffinity{Zones: []string{"zone-a", "zone-b"}},
		creates[0].Metadata.Affinity)
}
