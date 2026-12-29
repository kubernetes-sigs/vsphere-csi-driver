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

	"github.com/stretchr/testify/require"
	vimtypes "github.com/vmware/govmomi/vim25/types"
	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
)

const testCSINamespace = "vmware-system-csi"

func testStorageClass(name, provisioner string, params map[string]string) storagev1.StorageClass {
	return storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: name}, Provisioner: provisioner,
		Parameters: params}
}

func testFSSConfigMap(name, flag string) *v1.ConfigMap {
	return &v1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testCSINamespace},
		Data: map[string]string{common.LegacyVsanFileShareExpansion: flag}}
}

func TestLegacyFileExpansionParamsClasses(t *testing.T) {
	scs := []storagev1.StorageClass{
		testStorageClass("gc-storage-profile", common.VSphereCSIDriverName,
			map[string]string{"svStorageClass": "gc-storage-profile"}),
		testStorageClass("a-synced-class", common.VSphereCSIDriverName, nil),
		testStorageClass("my-nfs", common.VSphereCSIDriverName, map[string]string{"Server": "10.0.0.1"}),
		testStorageClass("fvs-in-guest", common.VSphereCSIDriverName,
			map[string]string{"svstorageclass": common.StorageClassVsanFileServicePolicy}),
		testStorageClass(common.StorageClassVsanFileServicePolicyLateBinding, common.VSphereCSIDriverName, nil),
		testStorageClass("other-driver", "nfs.csi.k8s.io", nil),
	}
	got := legacyFileExpansionParams(true, true, scs)
	require.Equal(t, "a-synced-class,gc-storage-profile", got[legacyFileExpansionKeyClasses])
}

func TestLegacyFileExpansionParamsFlags(t *testing.T) {
	for _, tc := range []struct {
		guest, supervisor bool
		allowed           string
		reason            string
	}{
		{true, true, "true", ""},
		{false, true, "false", "the legacy-vsan-file-share-expansion feature is not enabled in this cluster"},
		{true, false, "false", "the legacy-vsan-file-share-expansion feature is not enabled on the Supervisor " +
			"(it requires vCenter 9.0 or later)"},
	} {
		got := legacyFileExpansionParams(tc.guest, tc.supervisor, nil)
		require.Equal(t, tc.allowed, got[legacyFileExpansionKeyAllowed])
		require.Equal(t, tc.reason, got[legacyFileExpansionKeyReason])
	}
}

func TestSyncLegacyFileExpansionParams(t *testing.T) {
	ctx := context.Background()
	internalFSS := cnsconfig.FeatureStatesConfigInfo{Name: "internal-fss", Namespace: testCSINamespace}
	supervisorFSS := cnsconfig.FeatureStatesConfigInfo{Name: "csi-feature-states", Namespace: testCSINamespace}
	sc := testStorageClass("gc-storage-profile", common.VSphereCSIDriverName, nil)
	client := fake.NewClientset(testFSSConfigMap(internalFSS.Name, "true"),
		testFSSConfigMap(supervisorFSS.Name, "false"), &sc)

	// Created on the first sync.
	require.NoError(t, syncLegacyFileExpansionParams(ctx, client, internalFSS, supervisorFSS))
	cm, err := client.CoreV1().ConfigMaps(testCSINamespace).Get(ctx, legacyFileExpansionConfigMapName,
		metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "false", cm.Data[legacyFileExpansionKeyAllowed])
	require.Equal(t, "gc-storage-profile", cm.Data[legacyFileExpansionKeyClasses])

	// Updated when the Supervisor flag turns on.
	_, err = client.CoreV1().ConfigMaps(testCSINamespace).Update(ctx,
		testFSSConfigMap(supervisorFSS.Name, "true"), metav1.UpdateOptions{})
	require.NoError(t, err)
	require.NoError(t, syncLegacyFileExpansionParams(ctx, client, internalFSS, supervisorFSS))
	cm, err = client.CoreV1().ConfigMaps(testCSINamespace).Get(ctx, legacyFileExpansionConfigMapName,
		metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "true", cm.Data[legacyFileExpansionKeyAllowed])
}

func TestLegacyFileExpansionGuard(t *testing.T) {
	ctx := context.Background()
	const fssName = "csi-feature-states"
	origCO := commonco.ContainerOrchestratorUtility
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = origCO })

	// vCenter 9.0 or later, or a version that can't be read: no handler, so the flag is left alone.
	for _, version := range []string{"9.0.0", "9.1.2", "unknown"} {
		require.Nil(t, legacyFileExpansionGuard(ctx, vimtypes.AboutInfo{Version: version}, fssName), version)
	}

	// vCenter older than 9.0.
	for _, tc := range []struct {
		name, cmName, flag string
		wantEnabled        bool
	}{
		{"flag on", fssName, "true", false},
		{"flag on, other spelling", fssName, "True", false},
		{"flag already off", fssName, "false", true},
		{"other configmap", "other", "true", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fakeCO, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
			require.NoError(t, err)
			// Start with the flag on, so a call to DisableFSS shows up as off.
			require.NoError(t, fakeCO.EnableFSS(ctx, common.LegacyVsanFileShareExpansion))
			commonco.ContainerOrchestratorUtility = fakeCO

			disable := legacyFileExpansionGuard(ctx, vimtypes.AboutInfo{Version: "8.0.3"}, fssName)
			require.NotNil(t, disable)
			disable(testFSSConfigMap(tc.cmName, tc.flag))
			require.Equal(t, tc.wantEnabled, fakeCO.IsFSSEnabled(ctx, common.LegacyVsanFileShareExpansion))
		})
	}
}

func TestSyncLegacyFileExpansionParamsMissingSupervisorFSS(t *testing.T) {
	ctx := context.Background()
	internalFSS := cnsconfig.FeatureStatesConfigInfo{Name: "internal-fss", Namespace: testCSINamespace}
	supervisorFSS := cnsconfig.FeatureStatesConfigInfo{Name: "csi-feature-states", Namespace: testCSINamespace}
	client := fake.NewClientset(testFSSConfigMap(internalFSS.Name, "true"))

	require.NoError(t, syncLegacyFileExpansionParams(ctx, client, internalFSS, supervisorFSS))
	cm, err := client.CoreV1().ConfigMaps(testCSINamespace).Get(ctx, legacyFileExpansionConfigMapName,
		metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "false", cm.Data[legacyFileExpansionKeyAllowed])
}
