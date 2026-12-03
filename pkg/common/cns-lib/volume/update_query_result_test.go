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

package volume

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/cns"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/soap"

	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
)

func queryResultWithMetadata() *cnstypes.CnsQueryResult {
	return &cnstypes.CnsQueryResult{Volumes: []cnstypes.CnsVolume{{
		Metadata: cnstypes.CnsVolumeMetadata{
			ContainerCluster: cnstypes.CnsContainerCluster{ClusterId: "cluster-1"},
			EntityMetadata: []cnstypes.BaseCnsEntityMetadata{
				&cnstypes.CnsKubernetesEntityMetadata{},
			},
		},
	}}}
}

func managerWithVersion(version string) *defaultManager {
	return &defaultManager{virtualCenter: &cnsvsphere.VirtualCenter{ClientMutex: &sync.Mutex{},
		Client: &govmomi.Client{Client: &vim25.Client{Client: &soap.Client{Version: version}}}}}
}

func clusterIDOf(res *cnstypes.CnsQueryResult) string {
	return res.Volumes[0].Metadata.EntityMetadata[0].(*cnstypes.CnsKubernetesEntityMetadata).ClusterID
}

// UBMCNS-2877: the vCenter client can be gone by the time a long query returns (Disconnect on
// SIGTERM or a configuration reload). updateQueryResult used to read Client.Version and crash.
func TestUpdateQueryResultWithoutAClientDoesNotPanic(t *testing.T) {
	m := &defaultManager{virtualCenter: &cnsvsphere.VirtualCenter{ClientMutex: &sync.Mutex{}}}
	res := queryResultWithMetadata()

	var got *cnstypes.CnsQueryResult
	require.NotPanics(t, func() { got = updateQueryResult(context.Background(), m, res) })
	assert.Same(t, res, got)
	assert.Equal(t, "", clusterIDOf(got), "the result is returned unchanged")
}

// Unchanged behavior: on vSphere 6.7u3 the cluster ID is copied into each entity's metadata, and
// on any other version the result is left alone.
func TestUpdateQueryResultStillPopulatesClusterIDOn67u3(t *testing.T) {
	got := updateQueryResult(context.Background(), managerWithVersion(cns.ReleaseVSAN67u3),
		queryResultWithMetadata())
	assert.Equal(t, "cluster-1", clusterIDOf(got))

	got = updateQueryResult(context.Background(), managerWithVersion("9.0.0.0"), queryResultWithMetadata())
	assert.Equal(t, "", clusterIDOf(got))
}
