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
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cnstypes "github.com/vmware/govmomi/cns/types"

	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// The switch is read inside InitMetadataSyncer, so it is tested through InitMetadataSyncer. An
// unreadable kubeconfig stops it right after, before it needs a cluster.
func TestInitMetadataSyncerReadsLinkedCloneSharedQuota(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	tests := []struct {
		name    string
		flavor  cnstypes.CnsClusterFlavor
		enabled bool
		want    bool
	}{
		{name: "supervisor, enabled", flavor: cnstypes.CnsClusterFlavorWorkload, enabled: true, want: true},
		{name: "supervisor, disabled", flavor: cnstypes.CnsClusterFlavorWorkload},
		{name: "guest", flavor: cnstypes.CnsClusterFlavorGuest, enabled: true},
		{name: "vanilla", flavor: cnstypes.CnsClusterFlavorVanilla, enabled: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			co, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
			require.NoError(t, err)
			if test.enabled {
				require.NoError(t, co.EnableFSS(ctx, common.LinkedCloneSharedQuota))
			}
			savedCO, savedSyncer, savedM2 := commonco.ContainerOrchestratorUtility, MetadataSyncer,
				isStorageQuotaM2FSSEnabled
			t.Cleanup(func() {
				commonco.ContainerOrchestratorUtility, MetadataSyncer, isStorageQuotaM2FSSEnabled = savedCO,
					savedSyncer, savedM2
			})
			commonco.ContainerOrchestratorUtility = co
			setLinkedCloneSharedQuota(t, false)
			t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "absent"))

			require.Error(t, InitMetadataSyncer(ctx, test.flavor, &cnsconfig.ConfigurationInfo{}))

			assert.Equal(t, test.want, isLinkedCloneSharedQuotaFSSEnabled)
		})
	}
}
