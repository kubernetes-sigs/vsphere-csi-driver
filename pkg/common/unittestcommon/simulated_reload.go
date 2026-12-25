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

package unittestcommon

import (
	"context"
	"crypto/tls"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	pbmsim "github.com/vmware/govmomi/pbm/simulator"
	"github.com/vmware/govmomi/simulator"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
)

// SimulatedVCenterConfig starts a vCenter simulator and returns the ConfigurationInfo that names it. The
// registry of vCenter instances is empty when the test starts and is cleared, with the instances logged out,
// when it ends.
//
// The first vsphere.GetCurrentVirtualCenterInstance call on the result logs in and registers the instance, as
// a syncer does at start.
func SimulatedVCenterConfig(t testing.TB) *config.ConfigurationInfo {
	t.Helper()
	model := simulator.VPX()
	t.Cleanup(model.Remove)
	require.NoError(t, model.Create())
	model.Service.TLS = new(tls.Config)
	model.Service.RegisterSDK(pbmsim.New())
	server := model.Service.NewServer()
	// Close does not return while a WaitForUpdatesEx of a session that has been logged out is in flight: the
	// simulator ends such a request only on CancelWaitForUpdates, which the logged-out session can no longer
	// send. A test that reloads therefore leaves one, so close in the background.
	t.Cleanup(func() { go server.Close() })

	// Start from, and leave behind, an empty registry. The test runs with the registry of the process.
	require.NoError(t, vsphere.UnregisterAllVirtualCenters(context.Background()))
	t.Cleanup(func() { _ = vsphere.UnregisterAllVirtualCenters(context.Background()) })

	// Connect reads the config file, which the driver sets in VSPHERE_CSI_CONFIG, for the session's user agent.
	confPath := filepath.Join(t.TempDir(), "csi-vsphere.conf")
	require.NoError(t, os.WriteFile(confPath, []byte(
		"[Global]\ncluster-id = \"simulated-reload\"\n\n"+
			"[VirtualCenter \"127.0.0.1\"]\nuser = \"user@vsphere.local\"\npassword = \"pass\"\n"+
			"datacenters = \"DC0\"\ninsecure-flag = \"true\"\n"), 0600))
	t.Setenv("VSPHERE_CSI_CONFIG", confPath)

	host := commontypes.NewFQDN(server.URL.Hostname())
	cfg := &config.Config{}
	cfg.Global.ClusterID = "simulated-reload"
	cfg.VirtualCenter = map[commontypes.FQDN]*config.VirtualCenterConfig{
		host: {
			User:         "user", // simulator.DefaultLogin
			Password:     "pass",
			VCenterPort:  strconv.Itoa(mustPort(t, server.URL.Port())),
			InsecureFlag: true,
			Datacenters:  "DC0",
		},
	}
	return config.NewConfigurationInfo(cfg)
}

func mustPort(t testing.TB, port string) int {
	t.Helper()
	n, err := strconv.Atoi(port)
	require.NoError(t, err)
	return n
}

// ReloadSimulatedVirtualCenter does what a reconnecting configuration reload does on the Supervisor syncer: it
// logs in on a new VirtualCenter instance, registers that instance in place of the current one, and logs the
// current one out. It returns the previous and the new instance.
func ReloadSimulatedVirtualCenter(ctx context.Context, t testing.TB,
	configInfo *config.ConfigurationInfo) (previous, current *vsphere.VirtualCenter) {
	t.Helper()
	previous, err := vsphere.GetCurrentVirtualCenterInstance(ctx, configInfo)
	require.NoError(t, err)

	vcconfig, err := vsphere.GetVirtualCenterConfig(ctx, configInfo.GetCfg())
	require.NoError(t, err)
	current = &vsphere.VirtualCenter{Config: vcconfig, ClientMutex: &sync.Mutex{}}
	require.NoError(t, current.Connect(ctx))

	retire := vsphere.ReplaceVirtualCenterInstance(ctx, current, vcconfig.Host)
	retire(ctx)
	return previous, current
}
