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
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pbmsim "github.com/vmware/govmomi/pbm/simulator"
	"github.com/vmware/govmomi/simulator"

	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
)

// simulatedVC starts a vCenter simulator, with or without the SPBM endpoint, and returns a VirtualCenter for it.
func simulatedVC(t *testing.T, withPbm bool) *cnsvsphere.VirtualCenter {
	t.Helper()
	return simulatedVCWithPbm(t, withPbm, false)
}

// simulatedVCWithPbm is simulatedVC that can also make the SPBM endpoint accept requests and never answer.
func simulatedVCWithPbm(t *testing.T, withPbm, hangPbm bool) *cnsvsphere.VirtualCenter {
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
	if hangPbm {
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		model.Service.ServeMux.HandleFunc("/pbm", func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-release:
			case <-r.Context().Done():
			}
		})
	}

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

// TestResetVCSwitchesTheControllersWhenSPBMCannotConnect covers a reload whose new instance cannot reach SPBM. The
// reload logs the previous instance out, so a storage pool service that stayed on it would log in on it again, and
// nothing would log that session out. The controllers must switch anyway: they connect SPBM when they need it.
func TestResetVCSwitchesTheControllersWhenSPBMCannotConnect(t *testing.T) {
	ctx := context.Background()
	current := &cnsvsphere.VirtualCenter{Config: &cnsvsphere.VirtualCenterConfig{}, ClientMutex: &sync.Mutex{}}
	svc := withStoragePoolService(t, current)

	next := simulatedVC(t, false) // no SPBM endpoint: ConnectPbm fails
	ResetVC(ctx, next)

	require.Same(t, next, svc.spController.vc)
	require.Same(t, next, svc.scWatchCntlr.vc)
	require.Same(t, next, svc.migrationCntlr.vc)
}

// TestResetVCSwitchesTheControllersToTheNewInstance is the same with SPBM reachable.
func TestResetVCSwitchesTheControllersToTheNewInstance(t *testing.T) {
	ctx := context.Background()
	current := &cnsvsphere.VirtualCenter{Config: &cnsvsphere.VirtualCenterConfig{}, ClientMutex: &sync.Mutex{}}
	svc := withStoragePoolService(t, current)

	next := simulatedVC(t, true)
	ResetVC(ctx, next)

	require.Same(t, next, svc.spController.vc)
	require.Same(t, next, svc.scWatchCntlr.vc)
	require.Same(t, next, svc.migrationCntlr.vc)
	require.NoError(t, next.Disconnect(ctx))
}

func TestResetVCIgnoresNil(t *testing.T) {
	current := &cnsvsphere.VirtualCenter{Config: &cnsvsphere.VirtualCenterConfig{}, ClientMutex: &sync.Mutex{}}
	svc := withStoragePoolService(t, current)
	ResetVC(context.Background(), nil)
	require.Same(t, current, svc.spController.vc)
}

// TestResetVCDoesNotHangOnAnSPBMThatNeverAnswers covers an SPBM endpoint that accepts the request and never answers.
// The reload holds the reload lock around ResetVC, so a ResetVC that waits for it blocks every later reload, and the
// reload never reaches retire. The controllers must already be on the new instance, and ResetVC must return once
// the bound passes.
func TestResetVCDoesNotHangOnAnSPBMThatNeverAnswers(t *testing.T) {
	ctx := context.Background()
	saved := pbmConnectTimeout
	pbmConnectTimeout = 500 * time.Millisecond
	t.Cleanup(func() { pbmConnectTimeout = saved })
	current := &cnsvsphere.VirtualCenter{Config: &cnsvsphere.VirtualCenterConfig{}, ClientMutex: &sync.Mutex{}}
	svc := withStoragePoolService(t, current)
	next := simulatedVCWithPbm(t, false, true)

	done := make(chan struct{})
	go func() {
		defer close(done)
		ResetVC(ctx, next)
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("ResetVC is still blocked on an SPBM endpoint that never answers")
	}

	require.Same(t, next, svc.spController.vc)
	require.Same(t, next, svc.scWatchCntlr.vc)
	require.Same(t, next, svc.migrationCntlr.vc)
	// The service lock is free: ResetVC does not hold it across the SPBM call.
	require.True(t, defaultStoragePoolServiceLock.TryLock(), "the service lock must be free")
	defaultStoragePoolServiceLock.Unlock()
	require.NoError(t, next.Disconnect(ctx))
}

// TestPublishSwitchesToTheInstanceAReloadStartedWhileStarting covers a reload that runs while InitStoragePoolService
// is between getting its instance and publishing the service. ResetVC then finds no controllers and skips them. The
// controllers must not stay on the replaced instance, which Connect refuses from then on.
func TestPublishSwitchesToTheInstanceAReloadStartedWhileStarting(t *testing.T) {
	ctx := context.Background()
	started := &cnsvsphere.VirtualCenter{Config: &cnsvsphere.VirtualCenterConfig{}, ClientMutex: &sync.Mutex{}}
	withStoragePoolService(t, &cnsvsphere.VirtualCenter{ClientMutex: &sync.Mutex{}}) // restores the default on cleanup
	defaultStoragePoolServiceLock.Lock()
	defaultStoragePoolService = new(Service) // not initialized yet
	savedLatest := latestResetVC
	latestResetVC = nil
	defaultStoragePoolServiceLock.Unlock()
	t.Cleanup(func() {
		defaultStoragePoolServiceLock.Lock()
		latestResetVC = savedLatest
		defaultStoragePoolServiceLock.Unlock()
	})

	reloaded := simulatedVC(t, true)
	ResetVC(ctx, reloaded) // the reload: no controllers yet, so it can only record the instance

	svc := &Service{
		spController:   &SpController{vc: started},
		scWatchCntlr:   &StorageClassWatch{vc: started},
		migrationCntlr: &migrationController{vc: started},
	}
	publishStoragePoolService(ctx, svc, started)

	require.Same(t, reloaded, svc.spController.vc)
	require.Same(t, reloaded, svc.scWatchCntlr.vc)
	require.Same(t, reloaded, svc.migrationCntlr.vc)
	require.Same(t, svc, defaultStoragePoolService)
	require.NoError(t, reloaded.Disconnect(ctx))
}

// TestPublishKeepsTheInstanceWhenNoReloadRan is the common case: nothing to switch.
func TestPublishKeepsTheInstanceWhenNoReloadRan(t *testing.T) {
	started := &cnsvsphere.VirtualCenter{Config: &cnsvsphere.VirtualCenterConfig{}, ClientMutex: &sync.Mutex{}}
	withStoragePoolService(t, started)
	defaultStoragePoolServiceLock.Lock()
	savedLatest := latestResetVC
	latestResetVC = nil
	defaultStoragePoolServiceLock.Unlock()
	t.Cleanup(func() {
		defaultStoragePoolServiceLock.Lock()
		latestResetVC = savedLatest
		defaultStoragePoolServiceLock.Unlock()
	})

	svc := &Service{
		spController:   &SpController{vc: started},
		scWatchCntlr:   &StorageClassWatch{vc: started},
		migrationCntlr: &migrationController{vc: started},
	}
	publishStoragePoolService(context.Background(), svc, started)

	require.Same(t, started, svc.spController.vc)
	require.Same(t, svc, defaultStoragePoolService)
}
