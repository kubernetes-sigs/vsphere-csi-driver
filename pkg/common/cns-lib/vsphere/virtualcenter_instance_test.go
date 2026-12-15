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

package vsphere

import (
	"context"
	"crypto/tls"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/simulator"

	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
)

// newInstanceTestVCConfig starts a vcsim instance and returns a VirtualCenterConfig that points to it. The
// instance cache and the virtual center manager registry are cleared before and after the test.
func newInstanceTestVCConfig(t *testing.T) *VirtualCenterConfig {
	t.Helper()
	confPath := filepath.Join(t.TempDir(), "csi-vsphere.conf")
	require.NoError(t, os.WriteFile(confPath, []byte(
		"[Global]\ncluster-id = \"instance-test\"\n\n"+
			"[VirtualCenter \"127.0.0.1\"]\nuser = \"user@vsphere.local\"\npassword = \"pass\"\n"+
			"datacenters = \"DC0\"\ninsecure-flag = \"true\"\n"), 0600))
	t.Setenv("VSPHERE_CSI_CONFIG", confPath)

	model := simulator.VPX()
	t.Cleanup(model.Remove)
	require.NoError(t, model.Create())
	model.Service.TLS = new(tls.Config)
	server := model.Service.NewServer()
	t.Cleanup(server.Close)

	port, err := strconv.Atoi(server.URL.Port())
	require.NoError(t, err)

	reset := func() {
		ctx := context.Background()
		require.NoError(t, UnregisterAllVirtualCenters(ctx))
		vCenterInstancesLock.Lock()
		vCenterInstances = make(map[commontypes.FQDN]*VirtualCenter)
		vCenterInstancesLock.Unlock()
	}
	reset()
	t.Cleanup(reset)

	return &VirtualCenterConfig{
		Host:     commontypes.NewFQDN(server.URL.Hostname()),
		Port:     port,
		Insecure: true,
		Username: "user", // simulator.DefaultLogin
		Password: "pass",
	}
}

func TestGetVirtualCenterInstanceForVCenterConfig_ReturnsCachedInstance(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)

	first, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)
	require.NotNil(t, first.Client)

	second, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)
	assert.Same(t, first, second, "a second call without reinitialize must return the cached instance")
}

func TestGetVirtualCenterInstanceForVCenterConfig_ReinitializeReplacesInstance(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)

	old, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)

	renewed, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, true)
	require.NoError(t, err)
	assert.NotSame(t, old, renewed, "reinitialize must create a new instance")
	assert.NotNil(t, renewed.Client)
	assert.Nil(t, old.Client, "the previous instance must be logged out")
}

// TestGetVirtualCenterInstanceForVCenterConfig_AdoptsDirectlyRegisteredVC covers a vCenter registered with the
// virtual center manager without going through the accessor (as the WCP CSI controller does at init). It must
// be adopted instead of failing with ErrVCAlreadyRegistered.
func TestGetVirtualCenterInstanceForVCenterConfig_AdoptsDirectlyRegisteredVC(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)

	registered, err := GetVirtualCenterManager(ctx).RegisterVirtualCenter(ctx, vcconfig)
	require.NoError(t, err)

	adopted, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)
	assert.Same(t, registered, adopted)
	assert.NotNil(t, adopted.Client, "the adopted instance must be connected")

	// Reinitialize replaces the adopted instance instead of failing with ErrVCAlreadyRegistered.
	renewed, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, true)
	require.NoError(t, err)
	assert.NotSame(t, registered, renewed)
}

// TestGetVirtualCenterInstanceForVCenterConfig_ConcurrentCallsShareSession guards the startup race where one
// caller logged out the session that another caller had just obtained.
func TestGetVirtualCenterInstanceForVCenterConfig_ConcurrentCallsShareSession(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)

	const callers = 8
	instances := make([]*VirtualCenter, callers)
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			instances[i], errs[i] = GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
		}(i)
	}
	wg.Wait()

	for i := 0; i < callers; i++ {
		require.NoError(t, errs[i])
		assert.Same(t, instances[0], instances[i])
	}
	instances[0].ClientMutex.Lock()
	defer instances[0].ClientMutex.Unlock()
	assert.NotNil(t, instances[0].Client, "the shared session must still be logged in")
}

func TestUnregisterVirtualCenterForHost(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)

	vc, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)

	require.NoError(t, UnregisterVirtualCenterForHost(ctx, vcconfig.Host))
	assert.Nil(t, vc.Client, "the vCenter must be logged out")
	_, err = GetVirtualCenterManager(ctx).GetVirtualCenter(ctx, vcconfig.Host)
	assert.ErrorIs(t, err, ErrVCNotFound)
	vCenterInstancesLock.RLock()
	_, cached := vCenterInstances[vcconfig.Host]
	vCenterInstancesLock.RUnlock()
	assert.False(t, cached, "the vCenter must be dropped from the instance cache")

	// Unregistering a host that is not registered is a no-op.
	assert.NoError(t, UnregisterVirtualCenterForHost(ctx, vcconfig.Host))
}

// TestGetVirtualCenterInstanceForVCenterConfig_ConnectFailureClearsCache guards against the cache keeping the
// logged out previous instance, and the registry an unconnected one, when reinitialize fails to connect.
func TestGetVirtualCenterInstanceForVCenterConfig_ConnectFailureClearsCache(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)

	_, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)

	unreachable := *vcconfig
	unreachable.Port = 1
	_, err = GetVirtualCenterInstanceForVCenterConfig(ctx, &unreachable, true)
	require.Error(t, err)

	vCenterInstancesLock.RLock()
	_, cached := vCenterInstances[vcconfig.Host]
	vCenterInstancesLock.RUnlock()
	assert.False(t, cached, "the logged out instance must not stay cached")
	assert.False(t, GetVirtualCenterManager(ctx).IsVirtualCenterRegistered(vcconfig.Host),
		"the unconnected instance must not stay registered")

	// The next call starts from scratch and succeeds.
	vc, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)
	assert.NotNil(t, vc.Client)
}

func TestUnregisterAllVirtualCentersClearsCache(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)

	vc, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)

	require.NoError(t, UnregisterAllVirtualCenters(ctx))

	assert.Nil(t, vc.Client)
	vCenterInstancesLock.RLock()
	assert.Empty(t, vCenterInstances, "logged out instances must not be handed out again")
	vCenterInstancesLock.RUnlock()
}

// connectedNewInstance returns a new, connected instance for vcconfig that is not registered anywhere, the way
// a config reload builds one.
func connectedNewInstance(t *testing.T, vcconfig *VirtualCenterConfig) *VirtualCenter {
	t.Helper()
	cfg := *vcconfig
	vc := &VirtualCenter{Config: &cfg, ClientMutex: &sync.Mutex{}}
	require.NoError(t, vc.Connect(context.Background()))
	return vc
}

func isConnected(vc *VirtualCenter) bool {
	_, ok := vc.ClientVersion()
	return ok
}

func TestReplaceVirtualCenterInstance_SameHostSwapsThenLogsOutPreviousOnRetire(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)
	old, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)
	vc := connectedNewInstance(t, vcconfig)

	retire := ReplaceVirtualCenterInstance(ctx, vc, vcconfig.Host)

	registered, err := GetVirtualCenterManager(ctx).GetVirtualCenter(ctx, vcconfig.Host)
	require.NoError(t, err)
	assert.Same(t, vc, registered, "the new instance must be registered before retire")
	cached, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)
	assert.Same(t, vc, cached, "the instance cache must return the new instance without reconnecting")
	assert.True(t, isConnected(old), "the previous instance must stay connected until retire")

	retire(ctx)

	assert.True(t, isConnected(vc), "the new instance must stay connected")
	assert.False(t, isConnected(old), "the previous instance must be logged out on retire")
}

// TestReplaceVirtualCenterInstance_LogsOutDirectlyRegisteredVC covers the WCP controller, which registers its
// vCenter with the manager directly at init, so the instance cache has no entry for it.
func TestReplaceVirtualCenterInstance_LogsOutDirectlyRegisteredVC(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)
	old, err := GetVirtualCenterManager(ctx).RegisterVirtualCenter(ctx, vcconfig)
	require.NoError(t, err)
	require.NoError(t, old.Connect(ctx))
	vc := connectedNewInstance(t, vcconfig)

	ReplaceVirtualCenterInstance(ctx, vc, vcconfig.Host)(ctx)

	assert.False(t, isConnected(old), "the directly registered previous instance must be logged out")
	registered, err := GetVirtualCenterManager(ctx).GetVirtualCenter(ctx, vcconfig.Host)
	require.NoError(t, err)
	assert.Same(t, vc, registered)
}

// TestReplaceVirtualCenterInstance_HostChangeKeepsPreviousHostUntilRetire checks that both hosts are registered
// while the caller switches over, and that retire then drops the previous host and logs it out.
func TestReplaceVirtualCenterInstance_HostChangeKeepsPreviousHostUntilRetire(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)
	oldConfig := *vcconfig
	oldConfig.Host = commontypes.NewFQDN("localhost") // the same vcsim, reached under another name
	old, err := GetVirtualCenterInstanceForVCenterConfig(ctx, &oldConfig, false)
	require.NoError(t, err)
	vc := connectedNewInstance(t, vcconfig)

	retire := ReplaceVirtualCenterInstance(ctx, vc, oldConfig.Host)

	mgr := GetVirtualCenterManager(ctx)
	assert.True(t, mgr.IsVirtualCenterRegistered(vcconfig.Host), "the new host must be registered before retire")
	assert.True(t, mgr.IsVirtualCenterRegistered(oldConfig.Host), "the previous host must stay registered until retire")
	assert.True(t, isConnected(old), "the previous host's instance must stay connected until retire")

	retire(ctx)

	assert.False(t, isConnected(old), "the previous host's instance must be logged out")
	assert.False(t, mgr.IsVirtualCenterRegistered(oldConfig.Host))
	vCenterInstancesLock.RLock()
	_, cached := vCenterInstances[oldConfig.Host]
	vCenterInstancesLock.RUnlock()
	assert.False(t, cached, "the previous host must be dropped from the instance cache")
	registered, err := mgr.GetVirtualCenter(ctx, vcconfig.Host)
	require.NoError(t, err)
	assert.Same(t, vc, registered)
	assert.True(t, isConnected(vc))
}

func TestReplaceVirtualCenterInstance_AlreadyRegisteredInstanceIsNotLoggedOut(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)
	vc, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)

	ReplaceVirtualCenterInstance(ctx, vc, vcconfig.Host)(ctx)

	assert.True(t, isConnected(vc), "replacing an instance with itself must not log it out")
}

// readBothRegistries returns what the instance cache and the virtual center manager hold for host, nil if not found.
func readBothRegistries(ctx context.Context, host commontypes.FQDN) []*VirtualCenter {
	cached, _ := GetVirtualCenterInstanceForVCenterHost(ctx, host, false)
	registered, _ := GetVirtualCenterManager(ctx).GetVirtualCenter(ctx, host)
	return []*VirtualCenter{cached, registered}
}

// TestReplaceVirtualCenterInstance_ConcurrentReadersNeverMissTheHost runs readers of both registries for the
// whole replace and retire (run with -race). The virtual center manager is the one WCP operations read
// (common.GetVCenter). Each read must find either the previous or the new instance, never nothing: replacing
// the entry with a delete followed by a store would fail here.
func TestReplaceVirtualCenterInstance_ConcurrentReadersNeverMissTheHost(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)
	old, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)
	_, err = GetVirtualCenterManager(ctx).GetVirtualCenter(ctx, vcconfig.Host)
	require.NoError(t, err)
	vc := connectedNewInstance(t, vcconfig)

	const readers = 8
	var started, finished sync.WaitGroup
	done := make(chan struct{})
	errs := make(chan string, readers)
	for i := 0; i < readers; i++ {
		started.Add(1)
		finished.Add(1)
		go func(i int) {
			defer finished.Done()
			started.Done()
			reads := 0
			for {
				select {
				case <-done:
					if reads == 0 {
						errs <- fmt.Sprintf("reader %d read nothing", i)
					}
					return
				default:
				}
				for _, got := range readBothRegistries(ctx, vcconfig.Host) {
					if got != old && got != vc {
						errs <- fmt.Sprintf("reader %d got %v", i, got)
						return
					}
				}
				reads++
			}
		}(i)
	}
	started.Wait()
	retire := ReplaceVirtualCenterInstance(ctx, vc, vcconfig.Host)
	retire(ctx)
	close(done)
	finished.Wait()
	close(errs)

	for e := range errs {
		t.Error(e)
	}
}
