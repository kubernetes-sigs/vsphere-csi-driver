/*
Copyright 2020 The Kubernetes Authors.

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

package k8sorchestrator

import (
	"context"
	"reflect"
	"strconv"
	"sync"
	"testing"

	cnstypes "github.com/vmware/govmomi/cns/types"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	wcpcapv1alph1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/wcpcapabilities/v1alpha1"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
)

var (
	ctx    context.Context
	cancel context.CancelFunc
)

const (
	feature_flag_1 = "feature_flag_1"
	feature_flag_2 = "feature_flag_2"
)

func init() {
	// Create context
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
}

// TestIsFSSEnabledInGcWithSync tests IsFSSEnabled in GC flavor with two FSS in sync scenarios:
// Scenario 1: FSS is enabled both in SV and GC
// Scenario 2: FSS is disabled both in SV and GC
func TestIsFSSEnabledInGcWithSync(t *testing.T) {
	svFSS := map[string]string{
		feature_flag_1: "true",
		feature_flag_2: "false",
	}
	svFSSConfigMapInfo := FSSConfigMapInfo{
		configMapName:      cnsconfig.DefaultSupervisorFSSConfigMapName,
		configMapNamespace: cnsconfig.DefaultCSINamespace,
		featureStates:      svFSS,
		featureStatesLock:  &sync.RWMutex{},
	}
	internalFSS := map[string]string{
		feature_flag_1: "true",
		feature_flag_2: "false",
	}
	internalFSSConfigMapInfo := FSSConfigMapInfo{
		configMapName:      cnsconfig.DefaultInternalFSSConfigMapName,
		configMapNamespace: cnsconfig.DefaultCSINamespace,
		featureStates:      internalFSS,
		featureStatesLock:  &sync.RWMutex{},
	}
	k8sOrchestrator := K8sOrchestrator{
		supervisorFSS: svFSSConfigMapInfo,
		clusterFlavor: cnstypes.CnsClusterFlavorGuest,
		internalFSS:   internalFSSConfigMapInfo,
	}
	isEnabled := k8sOrchestrator.IsFSSEnabled(ctx, feature_flag_1)
	if !isEnabled {
		t.Errorf("%s feature state is disabled!", feature_flag_1)
	}
	isEnabled = k8sOrchestrator.IsFSSEnabled(ctx, feature_flag_2)
	if isEnabled {
		t.Errorf("%s feature state is enabled!", feature_flag_2)
	}
}

// TestIsFSSEnabledInGcWithoutSync tests IsFSSEnabled in GC flavor with two FSS non-sync scenarios:
// Scenario 1: FSS is enabled in SV but disabled in GC
// Scenario 2: FSS is disabled in SV but enabled in GC
func TestIsFSSEnabledInGcWithoutSync(t *testing.T) {
	svFSS := map[string]string{
		feature_flag_1: "true",
		feature_flag_2: "false",
	}
	svFSSConfigMapInfo := FSSConfigMapInfo{
		configMapName:      cnsconfig.DefaultSupervisorFSSConfigMapName,
		configMapNamespace: cnsconfig.DefaultCSINamespace,
		featureStates:      svFSS,
		featureStatesLock:  &sync.RWMutex{},
	}
	internalFSS := map[string]string{
		feature_flag_1: "false",
		feature_flag_2: "true",
	}
	internalFSSConfigMapInfo := FSSConfigMapInfo{
		configMapName:      cnsconfig.DefaultInternalFSSConfigMapName,
		configMapNamespace: cnsconfig.DefaultCSINamespace,
		featureStates:      internalFSS,
		featureStatesLock:  &sync.RWMutex{},
	}
	k8sOrchestrator := K8sOrchestrator{
		supervisorFSS: svFSSConfigMapInfo,
		clusterFlavor: cnstypes.CnsClusterFlavorGuest,
		internalFSS:   internalFSSConfigMapInfo,
	}
	isEnabled := k8sOrchestrator.IsFSSEnabled(ctx, feature_flag_1)
	if isEnabled {
		t.Errorf("%s feature state is enabled!", feature_flag_1)
	}
	isEnabled = k8sOrchestrator.IsFSSEnabled(ctx, feature_flag_2)
	if isEnabled {
		t.Errorf("%s feature state is enabled!", feature_flag_2)
	}
}

// TestIsFSSEnabledInGcPVCSIOnlyFeatures verifies that every feature in pvcsiOnlyFeatures
// (Windows support, ListVolumes, guest-nfs-volume) is decided by the pvcsi FSS configmap alone:
// it must read true even when the Supervisor FSS has no entry for it, and false when the pvcsi
// FSS disables it.
func TestIsFSSEnabledInGcPVCSIOnlyFeatures(t *testing.T) {
	newOrchestrator := func(feature, internalValue string) K8sOrchestrator {
		return K8sOrchestrator{
			supervisorFSS: FSSConfigMapInfo{
				configMapName:      cnsconfig.DefaultSupervisorFSSConfigMapName,
				configMapNamespace: cnsconfig.DefaultCSINamespace,
				featureStates:      map[string]string{},
				featureStatesLock:  &sync.RWMutex{},
			},
			clusterFlavor: cnstypes.CnsClusterFlavorGuest,
			internalFSS: FSSConfigMapInfo{
				configMapName:      cnsconfig.DefaultInternalFSSConfigMapName,
				configMapNamespace: cnsconfig.DefaultCSINamespace,
				featureStates:      map[string]string{feature: internalValue},
				featureStatesLock:  &sync.RWMutex{},
			},
		}
	}

	for _, feature := range []string{common.CSIWindowsSupport, common.ListVolumes, common.GuestNFSVolume} {
		if _, ok := pvcsiOnlyFeatures[feature]; !ok {
			t.Errorf("%s must be listed in pvcsiOnlyFeatures", feature)
		}
	}
	for feature, reason := range pvcsiOnlyFeatures {
		if reason == "" {
			t.Errorf("%s must document why it has no supervisor dependency", feature)
		}
		enabled := newOrchestrator(feature, "true")
		if !enabled.IsFSSEnabled(ctx, feature) {
			t.Errorf("%s must be enabled by the pvcsi FSS alone", feature)
		}
		disabled := newOrchestrator(feature, "false")
		if disabled.IsFSSEnabled(ctx, feature) {
			t.Errorf("%s must be disabled when the pvcsi FSS is false", feature)
		}
	}
}

// TestIsFSSEnabledInGcWrongValues tests IsFSSEnabled in GC flavor in two scenarios:
// Scenario 1: Wrong value given to feature state
// Scenario 2: Missing feature state
func TestIsFSSEnabledInGcWrongValues(t *testing.T) {
	svFSS := map[string]string{
		feature_flag_1: "true",
		feature_flag_2: "true",
	}
	svFSSConfigMapInfo := FSSConfigMapInfo{
		configMapName:      cnsconfig.DefaultSupervisorFSSConfigMapName,
		configMapNamespace: cnsconfig.DefaultCSINamespace,
		featureStates:      svFSS,
		featureStatesLock:  &sync.RWMutex{},
	}
	internalFSS := map[string]string{
		feature_flag_1: "enabled",
	}
	internalFSSConfigMapInfo := FSSConfigMapInfo{
		configMapName:      cnsconfig.DefaultInternalFSSConfigMapName,
		configMapNamespace: cnsconfig.DefaultCSINamespace,
		featureStates:      internalFSS,
		featureStatesLock:  &sync.RWMutex{},
	}
	k8sOrchestrator := K8sOrchestrator{
		supervisorFSS: svFSSConfigMapInfo,
		clusterFlavor: cnstypes.CnsClusterFlavorGuest,
		internalFSS:   internalFSSConfigMapInfo,
	}
	// Wrong value given
	isEnabled := k8sOrchestrator.IsFSSEnabled(ctx, feature_flag_1)
	if isEnabled {
		t.Errorf("%s feature state is enabled even when it was assigned a wrong value!", feature_flag_1)
	}
	// Feature state missing
	isEnabled = k8sOrchestrator.IsFSSEnabled(ctx, feature_flag_2)
	if isEnabled {
		t.Errorf("Non existing feature state %s is enabled!", feature_flag_2)
	}
}

// TestIsFSSEnabledInSV tests IsFSSEnabled in Supervisor flavor - all scenarios
func TestIsFSSEnabledInSV(t *testing.T) {
	svFSS := map[string]string{
		feature_flag_1: "true",
		feature_flag_2: "false",
	}
	svFSSConfigMapInfo := FSSConfigMapInfo{
		configMapName:      cnsconfig.DefaultSupervisorFSSConfigMapName,
		configMapNamespace: cnsconfig.DefaultCSINamespace,
		featureStates:      svFSS,
		featureStatesLock:  &sync.RWMutex{},
	}
	k8sOrchestrator := K8sOrchestrator{
		supervisorFSS: svFSSConfigMapInfo,
		clusterFlavor: cnstypes.CnsClusterFlavorWorkload,
	}
	isEnabled := k8sOrchestrator.IsFSSEnabled(ctx, feature_flag_1)
	if !isEnabled {
		t.Errorf("%s feature state is disabled!", feature_flag_1)
	}
	isEnabled = k8sOrchestrator.IsFSSEnabled(ctx, feature_flag_2)
	if isEnabled {
		t.Errorf("%s feature state is enabled!", feature_flag_2)
	}
	// Feature state missing
	isEnabled = k8sOrchestrator.IsFSSEnabled(ctx, "online-volume-extend")
	if isEnabled {
		t.Errorf("Non existing feature state online-volume-extend is enabled!")
	}
}

// TestIsFSSEnabledInVanilla tests IsFSSEnabled in vanilla flavor - all scenarios
func TestIsFSSEnabledInVanilla(t *testing.T) {
	internalFSSConfigMapInfo := FSSConfigMapInfo{
		configMapName:      cnsconfig.DefaultInternalFSSConfigMapName,
		configMapNamespace: cnsconfig.DefaultCSINamespace,
		featureStatesLock:  &sync.RWMutex{},
	}
	k8sOrchestrator := K8sOrchestrator{
		clusterFlavor:      cnstypes.CnsClusterFlavorVanilla,
		internalFSS:        internalFSSConfigMapInfo,
		releasedVanillaFSS: getReleasedVanillaFSS(),
	}
	// Feature state missing
	isEnabled := k8sOrchestrator.IsFSSEnabled(ctx, "unknown-performance-feature")
	if isEnabled {
		t.Errorf("Non existing feature state unknown-performance-feature is enabled!")
	}
}

// TestIsFSSEnabledWithWrongClusterFlavor tests IsFSSEnabled when cluster flavor is not supported
func TestIsFSSEnabledWithWrongClusterFlavor(t *testing.T) {
	k8sOrchestrator := K8sOrchestrator{
		clusterFlavor: "Vanila",
	}
	isEnabled := k8sOrchestrator.IsFSSEnabled(ctx, feature_flag_1)
	if isEnabled {
		t.Errorf("%s feature state enabled even when cluster flavor is wrong", feature_flag_1)
	}
}

func TestGetNodesForVolumes(t *testing.T) {
	volumeNameToNodesMap := &volumeNameToNodesMap{
		RWMutex: &sync.RWMutex{},
		items:   make(map[string][]string),
	}
	volumeIDToNameMap := &volumeIDToNameMap{
		RWMutex: &sync.RWMutex{},
		items:   make(map[string]string),
	}
	volumeIDs := []string{"ec5c1a4f-0c54-4681-b350-cbb79b08b4d7", "1994e110-7f86-4d77-aaba-d615d8e182ae",
		"364908d2-82a1-4095-a8c9-0bcd9d62bddf", "ec5c1a4f-0c54-4681-b350-d615d8e182ae"}
	for i := 1; i <= 5; i += 1 {
		volumeNameToNodesMap.items["volume-"+strconv.Itoa(i)] = []string{"node" + strconv.Itoa(i), "node" + strconv.Itoa(i+5)}
	}
	for i := 1; i <= 3; i += 1 {
		volumeIDToNameMap.items[volumeIDs[i-1]] = "volume-" + strconv.Itoa(i)
	}
	volumeIDToNameMap.items["ec5c1a4f-0c54-4681-b350-d615d8e182ae"] = "volume-6"
	k8sOrchestrator := K8sOrchestrator{
		volumeIDToNameMap:    volumeIDToNameMap,
		volumeNameToNodesMap: volumeNameToNodesMap,
	}

	nodeNames := k8sOrchestrator.GetNodesForVolumes(ctx, volumeIDs)
	expectedNodeNames := make(map[string][]string)
	expectedNodeNames["ec5c1a4f-0c54-4681-b350-cbb79b08b4d7"] = []string{"node-1", "node-6"}
	expectedNodeNames["364908d2-82a1-4095-a8c9-0bcd9d62bddf"] = []string{"node-3", "node-8"}
	if reflect.DeepEqual(nodeNames, expectedNodeNames) {
		t.Errorf("Expected node names %v but got %v", expectedNodeNames, nodeNames)
	}
}

func TestIsFileVolume(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name string
		pv   *v1.PersistentVolume
		want bool
	}{
		{
			name: "No AccessModes",
			pv: &v1.PersistentVolume{
				Spec: v1.PersistentVolumeSpec{
					AccessModes: []v1.PersistentVolumeAccessMode{},
				},
			},
			want: false,
		},
		{
			name: "AccessMode ReadWriteMany",
			pv: &v1.PersistentVolume{
				Spec: v1.PersistentVolumeSpec{
					AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteMany},
				},
			},
			want: true,
		},
		{
			name: "AccessMode ReadOnlyMany",
			pv: &v1.PersistentVolume{
				Spec: v1.PersistentVolumeSpec{
					AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadOnlyMany},
				},
			},
			want: true,
		},
		{
			name: "RWO Block volume mode with FSS disabled",
			pv: &v1.PersistentVolume{
				Spec: v1.PersistentVolumeSpec{
					AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
					VolumeMode:  func() *v1.PersistentVolumeMode { m := v1.PersistentVolumeBlock; return &m }(),
				},
			},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			k8sOrchestratorInstance = &K8sOrchestrator{}
			got := isFileVolume(ctx, tt.pv)
			if got != tt.want {
				t.Errorf("isFileVolume() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestSetWcpCapabilitiesMap_Success(t *testing.T) {
	ctx := context.Background()
	WcpCapabilitiesMap = nil

	scheme := runtime.NewScheme()
	gvk := schema.GroupVersionKind{
		Group:   "wcp.vmware.com",
		Version: "v1alpha1",
		Kind:    "Capabilities",
	}

	scheme.AddKnownTypeWithName(
		gvk,
		&wcpcapv1alph1.Capabilities{},
	)
	cap := &wcpcapv1alph1.Capabilities{
		ObjectMeta: metav1.ObjectMeta{
			Name: common.WCPCapabilitiesCRName,
		},
		Status: wcpcapv1alph1.CapabilitiesStatus{
			Supervisor: map[wcpcapv1alph1.CapabilityName]wcpcapv1alph1.CapabilityStatus{
				"CapabilityA": {Activated: true},
				"CapabilityB": {Activated: false},
			},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(cap).
		Build()

	err := SetWcpCapabilitiesMap(ctx, cl)
	assert.NoError(t, err)

	val, _ := WcpCapabilitiesMap.Load("CapabilityA")
	assert.Equal(t, true, val)

	val, _ = WcpCapabilitiesMap.Load("CapabilityB")
	assert.Equal(t, false, val)
}

// TestNodeIDToNameMapBidirectional verifies the nodeIDToNameMap keeps the forward (host MoID ->
// node name) and reverse (node name -> host MoID) directions consistent across add/remove, and that
// getNameToIDCopy returns an independent snapshot.
func TestNodeIDToNameMapBidirectional(t *testing.T) {
	m := &nodeIDToNameMap{
		RWMutex:  &sync.RWMutex{},
		items:    make(map[string]string),
		nameToID: make(map[string]string),
	}

	m.add("host-1", "node-a")
	m.add("host-2", "node-b")

	assert.Equal(t, "node-a", m.items["host-1"])
	assert.Equal(t, "host-1", m.nameToID["node-a"])
	assert.Equal(t, "host-2", m.nameToID["node-b"])

	// Snapshot is a copy: mutating it must not affect the underlying map.
	snapshot := m.getNameToIDCopy()
	assert.Equal(t, map[string]string{"node-a": "host-1", "node-b": "host-2"}, snapshot)
	snapshot["node-a"] = "mutated"
	assert.Equal(t, "host-1", m.nameToID["node-a"])

	// Remove clears both directions.
	m.remove("host-1")
	_, forwardExists := m.items["host-1"]
	_, reverseExists := m.nameToID["node-a"]
	assert.False(t, forwardExists)
	assert.False(t, reverseExists)
	assert.Equal(t, "host-2", m.nameToID["node-b"])
}

// TestGetAllK8sVolumesConcurrentAccess verifies that GetAllK8sVolumes can be
// called while PV informer handlers concurrently add and remove entries from
// volumeIDToNameMap. Run with -race to detect unsynchronized map access.
func TestGetAllK8sVolumesConcurrentAccess(t *testing.T) {
	k8sOrchestrator := K8sOrchestrator{
		volumeIDToNameMap: &volumeIDToNameMap{
			RWMutex: &sync.RWMutex{},
			items:   make(map[string]string),
		},
	}

	const iterations = 1000
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			volumeID := "volume-id-" + strconv.Itoa(i)
			k8sOrchestrator.volumeIDToNameMap.add(volumeID, "pv-"+strconv.Itoa(i))
			if i%2 == 0 {
				k8sOrchestrator.volumeIDToNameMap.remove(volumeID)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			_ = k8sOrchestrator.GetAllK8sVolumes()
		}
	}()
	wg.Wait()

	volumeIDs := k8sOrchestrator.GetAllK8sVolumes()
	if len(volumeIDs) != iterations/2 {
		t.Errorf("Expected %d volume IDs but got %d", iterations/2, len(volumeIDs))
	}
}

// TestGetPVCNameFromCSIVolumeIDNilMap verifies that a lookup against an uninitialized
// volumeIDToPvcMap reports not found instead of panicking.
func TestGetPVCNameFromCSIVolumeIDNilMap(t *testing.T) {
	k8sOrchestrator := K8sOrchestrator{}
	pvcName, pvcNamespace, exists := k8sOrchestrator.GetPVCNameFromCSIVolumeID("test-volume-id")
	assert.False(t, exists)
	assert.Empty(t, pvcName)
	assert.Empty(t, pvcNamespace)
}

// TestPvDeletedKeepsReusedPVCMapping verifies that deleting an old PV whose
// claimRef names a PVC that has since been recreated (and bound to a new
// volume) does not remove the new PVC's pvcToVolumeIDMap entry.
func TestPvDeletedKeepsReusedPVCMapping(t *testing.T) {
	saved := k8sOrchestratorInstance
	defer func() { k8sOrchestratorInstance = saved }()

	k8sOrchestratorInstance = &K8sOrchestrator{
		volumeIDToPvcMap:  &volumeIDToPvcMap{RWMutex: &sync.RWMutex{}, items: map[string]string{}},
		pvcToVolumeIDMap:  &pvcToVolumeIDMap{RWMutex: &sync.RWMutex{}, items: map[string]string{}},
		volumeIDToNameMap: &volumeIDToNameMap{RWMutex: &sync.RWMutex{}, items: map[string]string{}},
	}
	const pvcKey = "ns1/pvc1"
	newPv := func(name, handle string) *v1.PersistentVolume {
		return &v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: v1.PersistentVolumeSpec{
				PersistentVolumeSource: v1.PersistentVolumeSource{
					CSI: &v1.CSIPersistentVolumeSource{Driver: csitypes.Name, VolumeHandle: handle},
				},
				ClaimRef: &v1.ObjectReference{Namespace: "ns1", Name: "pvc1"},
			},
		}
	}

	// The recreated PVC is now bound to vol-new.
	k8sOrchestratorInstance.pvcToVolumeIDMap.add(pvcKey, "vol-new")
	k8sOrchestratorInstance.volumeIDToPvcMap.add("vol-new", pvcKey)

	// Deleting the old PV must not erase the new mapping.
	pvDeleted(newPv("pv-old", "vol-old"))
	got, ok := k8sOrchestratorInstance.pvcToVolumeIDMap.get(pvcKey)
	assert.True(t, ok)
	assert.Equal(t, "vol-new", got)

	// Deleting the current PV removes it.
	pvDeleted(newPv("pv-new", "vol-new"))
	_, ok = k8sOrchestratorInstance.pvcToVolumeIDMap.get(pvcKey)
	assert.False(t, ok)

	// A PV without claimRef must not panic.
	pv := newPv("pv-unbound", "vol-x")
	pv.Spec.ClaimRef = nil
	assert.NotPanics(t, func() { pvDeleted(pv) })
}

// TestIsFSSEnabledInGcVKSRegisterVolume verifies that the guest vks-register-volume FSS is
// effective only when the pvcsi FSS is true and the paired Supervisor capability is activated.
func TestIsFSSEnabledInGcVKSRegisterVolume(t *testing.T) {
	ctx := context.Background()
	savedMap := WcpCapabilitiesMap
	defer func() { WcpCapabilitiesMap = savedMap }()

	if got := common.WCPFeatureStateAssociatedWithPVCSI[common.VKSRegisterVolume]; got !=
		common.SupportsSnapServiceLocalProtection {
		t.Fatalf("vks-register-volume must be paired with %s, got %q",
			common.SupportsSnapServiceLocalProtection, got)
	}

	newOrchestrator := func(internalValue string) K8sOrchestrator {
		return K8sOrchestrator{
			supervisorFSS: FSSConfigMapInfo{
				configMapName:      cnsconfig.DefaultSupervisorFSSConfigMapName,
				configMapNamespace: cnsconfig.DefaultCSINamespace,
				featureStates:      map[string]string{common.VKSRegisterVolume: "true"},
				featureStatesLock:  &sync.RWMutex{},
			},
			clusterFlavor: cnstypes.CnsClusterFlavorGuest,
			internalFSS: FSSConfigMapInfo{
				configMapName:      cnsconfig.DefaultInternalFSSConfigMapName,
				configMapNamespace: cnsconfig.DefaultCSINamespace,
				featureStates:      map[string]string{common.VKSRegisterVolume: internalValue},
				featureStatesLock:  &sync.RWMutex{},
			},
		}
	}

	tests := []struct {
		name       string
		internal   string
		capability bool
		want       bool
	}{
		{"pvcsi FSS and capability on", "true", true, true},
		{"pvcsi FSS on, capability off", "true", false, false},
		{"pvcsi FSS off, capability on", "false", true, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			WcpCapabilitiesMap = &sync.Map{}
			WcpCapabilitiesMap.Store(common.SupportsSnapServiceLocalProtection, tc.capability)
			orch := newOrchestrator(tc.internal)
			if got := orch.IsFSSEnabled(ctx, common.VKSRegisterVolume); got != tc.want {
				t.Errorf("IsFSSEnabled = %t, want %t", got, tc.want)
			}
		})
	}
}
