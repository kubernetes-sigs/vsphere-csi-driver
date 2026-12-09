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
	"crypto/tls"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/cns"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/soap"

	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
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

// connectedVC logs in to vcsim. Disconnect then logs out and sets Client to nil, which is the
// state the December 2 ListVolumes saw.
func connectedVC(t *testing.T, ctx context.Context) *cnsvsphere.VirtualCenter {
	t.Helper()
	confPath := filepath.Join(t.TempDir(), "csi-vsphere.conf")
	body := "[Global]\ncluster-id = \"update-query-result\"\n\n" +
		"[VirtualCenter \"127.0.0.1\"]\nuser = \"user@vsphere.local\"\npassword = \"pass\"\n" +
		"datacenters = \"DC0\"\ninsecure-flag = \"true\"\n"
	require.NoError(t, os.WriteFile(confPath, []byte(body), 0600))
	t.Setenv("VSPHERE_CSI_CONFIG", confPath)

	model := simulator.VPX()
	t.Cleanup(model.Remove)
	require.NoError(t, model.Create())
	model.Service.TLS = new(tls.Config)
	server := model.Service.NewServer()
	t.Cleanup(server.Close)

	port, err := strconv.Atoi(server.URL.Port())
	require.NoError(t, err)
	vc := &cnsvsphere.VirtualCenter{
		Config: &cnsvsphere.VirtualCenterConfig{
			Host: commontypes.NewFQDN(server.URL.Hostname()), Port: port, Insecure: true,
			Username: "user", Password: "pass",
		},
		ClientMutex: &sync.Mutex{},
	}
	require.NoError(t, vc.Connect(ctx))
	return vc
}

// TestPreFixVersionReadPanicsAfterDisconnect reproduces the scale crash and checks the fix.
// The query had already returned. Disconnect set Client to nil. The old first line of
// updateQueryResult was m.virtualCenter.Client.Version, and that panics (asserted below on a
// real vcsim login, so this fails if Disconnect ever stops clearing the client). The current
// function reads the version through ClientVersion, does not panic, and returns an error rather
// than a result whose cluster IDs it could not populate.
func TestPreFixVersionReadPanicsAfterDisconnect(t *testing.T) {
	ctx := context.Background()
	vc := connectedVC(t, ctx)
	require.NotNil(t, vc.Client)

	require.NoError(t, vc.Disconnect(ctx))
	require.Nil(t, vc.Client, "Disconnect clears the client the list was still holding")

	require.Panics(t, func() { _ = vc.Client.Version },
		"the pre-fix read in updateQueryResult panics on a nil client")

	res := queryResultWithMetadata()
	var got *cnstypes.CnsQueryResult
	var err error
	require.NotPanics(t, func() {
		got, err = updateQueryResult(ctx, &defaultManager{virtualCenter: vc}, res)
	})
	require.Error(t, err, "the version is unknown, so the result cannot be trusted")
	assert.Nil(t, got, "no result is returned that looks valid but has empty cluster IDs")
}

// UBMCNS-2877: the vCenter client can be gone by the time a long query returns (Disconnect on
// SIGTERM or a configuration reload). updateQueryResult used to read Client.Version and crash.
func TestUpdateQueryResultWithoutAClientReturnsAnError(t *testing.T) {
	m := &defaultManager{virtualCenter: &cnsvsphere.VirtualCenter{ClientMutex: &sync.Mutex{},
		Config: &cnsvsphere.VirtualCenterConfig{Host: commontypes.NewFQDN("vc-1")}}}

	var got *cnstypes.CnsQueryResult
	var err error
	require.NotPanics(t, func() { got, err = updateQueryResult(context.Background(), m, queryResultWithMetadata()) })
	assert.ErrorContains(t, err, "no active client")
	assert.Nil(t, got)
}

// Unchanged behavior: on vSphere 6.7u3 the cluster ID is copied into each entity's metadata, and
// on any other version the result is left alone.
func TestUpdateQueryResultStillPopulatesClusterIDOn67u3(t *testing.T) {
	got, err := updateQueryResult(context.Background(), managerWithVersion(cns.ReleaseVSAN67u3),
		queryResultWithMetadata())
	require.NoError(t, err)
	assert.Equal(t, "cluster-1", clusterIDOf(got))

	got, err = updateQueryResult(context.Background(), managerWithVersion("9.0.0.0"), queryResultWithMetadata())
	require.NoError(t, err)
	assert.Equal(t, "", clusterIDOf(got))
}
