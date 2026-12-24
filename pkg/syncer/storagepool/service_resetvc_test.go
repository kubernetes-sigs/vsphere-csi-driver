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

package storagepool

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

	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
)

// simulatedVC starts a vCenter simulator, with or without the SPBM endpoint, and returns a VirtualCenter for it.
func simulatedVC(t *testing.T, withPbm bool) *cnsvsphere.VirtualCenter {
	t.Helper()
	// Connect reads the config file, which the driver sets in VSPHERE_CSI_CONFIG, for the session's user agent.
	confPath := filepath.Join(t.TempDir(), "csi-vsphere.conf")
	require.NoError(t, os.WriteFile(confPath, []byte(
		"[Global]\ncluster-id = \"c\"\n\n"+
			"[VirtualCenter \"127.0.0.1\"]\nuser = \"user@vsphere.local\"\npassword = \"pass\"\n"+
			"datacenters = \"DC0\"\ninsecure-flag = \"true\"\n"), 0600))
	t.Setenv("VSPHERE_CSI_CONFIG", confPath)

	model := simulator.VPX()
	t.Cleanup(model.Remove)
	require.NoError(t, model.Create())
	model.Service.TLS = new(tls.Config)
	if withPbm {
		model.Service.RegisterSDK(pbmsim.New())
	}
	server := model.Service.NewServer()
	t.Cleanup(server.Close)

	port, err := strconv.Atoi(server.URL.Port())
	require.NoError(t, err)
	return &cnsvsphere.VirtualCenter{
		Config: &cnsvsphere.VirtualCenterConfig{
			Host: commontypes.NewFQDN(server.URL.Hostname()), Port: port, Insecure: true,
			Username: "user", Password: "pass",
		},
		ClientMutex: &sync.Mutex{},
	}
}

// withStoragePoolService runs the test with a service whose controllers use current.
func withStoragePoolService(t *testing.T, current *cnsvsphere.VirtualCenter) *Service {
	t.Helper()
	svc := &Service{
		spController:   &SpController{vc: current},
		scWatchCntlr:   &StorageClassWatch{vc: current},
		migrationCntlr: &migrationController{vc: current},
	}
	defaultStoragePoolServiceLock.Lock()
	saved := defaultStoragePoolService
	defaultStoragePoolService = svc
	defaultStoragePoolServiceLock.Unlock()
	t.Cleanup(func() {
		defaultStoragePoolServiceLock.Lock()
		defaultStoragePoolService = saved
		defaultStoragePoolServiceLock.Unlock()
	})
	return svc
}

// TestResetVCFailsAndKeepsTheCurrentInstanceWhenSPBMCannotConnect covers a reload whose new instance cannot reach
// SPBM. The reload logs the previous instance out, so a storage pool service that stayed on it would log in on it
// again, and nothing would log that session out. ResetVC must report the failure so the reload can stop before
// that, and must leave the controllers on the instance they use.
func TestResetVCFailsAndKeepsTheCurrentInstanceWhenSPBMCannotConnect(t *testing.T) {
	ctx := context.Background()
	current := &cnsvsphere.VirtualCenter{Config: &cnsvsphere.VirtualCenterConfig{}, ClientMutex: &sync.Mutex{}}
	svc := withStoragePoolService(t, current)

	next := simulatedVC(t, false) // no SPBM endpoint: ConnectPbm fails
	require.Error(t, ResetVC(ctx, next), "ResetVC must report that it could not connect to SPBM")

	require.Same(t, current, svc.spController.vc)
	require.Same(t, current, svc.scWatchCntlr.vc)
	require.Same(t, current, svc.migrationCntlr.vc)
}

// TestResetVCSwitchesTheControllersToTheNewInstance is the success path of the test above.
func TestResetVCSwitchesTheControllersToTheNewInstance(t *testing.T) {
	ctx := context.Background()
	current := &cnsvsphere.VirtualCenter{Config: &cnsvsphere.VirtualCenterConfig{}, ClientMutex: &sync.Mutex{}}
	svc := withStoragePoolService(t, current)

	next := simulatedVC(t, true)
	require.NoError(t, ResetVC(ctx, next))

	require.Same(t, next, svc.spController.vc)
	require.Same(t, next, svc.scWatchCntlr.vc)
	require.Same(t, next, svc.migrationCntlr.vc)
	require.NoError(t, next.Disconnect(ctx))
}

func TestResetVCRejectsNil(t *testing.T) {
	require.Error(t, ResetVC(context.Background(), nil))
}
