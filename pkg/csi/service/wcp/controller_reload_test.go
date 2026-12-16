/*
Copyright 2019 The Kubernetes Authors.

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

package wcp

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/property"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25/mo"

	cnsvolume "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	cnsvolumeoperationrequest "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeoperationrequest"
)

// resetRecordingManager records the vCenter instances passed to ResetManager. onReset, if set, runs at the
// moment of the reset, so a test can check the state the rest of the process sees while the switch happens.
type resetRecordingManager struct {
	cnsvolume.Manager
	resetVCs []*cnsvsphere.VirtualCenter
	resetErr error
	onReset  func(vc *cnsvsphere.VirtualCenter)
}

func (m *resetRecordingManager) ResetManager(_ context.Context, vc *cnsvsphere.VirtualCenter) error {
	m.resetVCs = append(m.resetVCs, vc)
	if m.onReset != nil {
		m.onReset(vc)
	}
	return m.resetErr
}

// liveSessions returns how many sessions the vcsim server holds, not counting the one used to ask.
func liveSessions(t *testing.T, server *url.URL) int {
	t.Helper()
	u := *server
	u.User = simulator.DefaultLogin
	client, err := govmomi.NewClient(ctx, &u, true)
	require.NoError(t, err)
	defer func() { _ = client.Logout(ctx) }()
	var sm mo.SessionManager
	require.NoError(t, property.DefaultCollector(client.Client).RetrieveOne(ctx,
		*client.ServiceContent.SessionManager, []string{"sessionList"}, &sm))
	return len(sm.SessionList) - 1
}

// reloadTestEnv is a controller wired to a vcsim vCenter that is reachable as "localhost", with the config file
// that ReloadConfiguration reads written to a temp file.
type reloadTestEnv struct {
	c        *controller
	vcconfig *cnsvsphere.VirtualCenterConfig
	volMgr   *resetRecordingManager
	port     string
	confPath string
	server   *url.URL
}

func (e *reloadTestEnv) writeConfig(t *testing.T, host, password string) {
	t.Helper()
	require.NoError(t, os.WriteFile(e.confPath, []byte(fmt.Sprintf(
		"[Global]\ncluster-id = \"test-cluster\"\ninsecure-flag = \"true\"\n\n"+
			"[VirtualCenter %q]\nuser = \"user@vsphere.local\"\npassword = %q\nport = %q\ninsecure-flag = \"true\"\n",
		host, password, e.port)), 0600))
}

func newReloadTestEnv(t *testing.T) *reloadTestEnv {
	t.Helper()
	// Make sure the shared controller test fixture is initialized first, as it owns the process wide volume
	// manager instance that ReloadConfiguration retrieves.
	getControllerTest(t)

	model := simulator.VPX()
	t.Cleanup(model.Remove)
	require.NoError(t, model.Create())
	model.Service.TLS = new(tls.Config)
	server := model.Service.NewServer()
	t.Cleanup(server.Close)

	e := &reloadTestEnv{port: server.URL.Port(), confPath: filepath.Join(t.TempDir(), "csi-vsphere.conf"),
		server: server.URL}
	t.Setenv("VSPHERE_CSI_CONFIG", e.confPath)
	e.writeConfig(t, "localhost", "pass")

	// Disable the features that make ReloadConfiguration set up the volume operation request store.
	originalCO := commonco.ContainerOrchestratorUtility
	commonco.ContainerOrchestratorUtility = &fakeCOOverrides{
		COCommonInterface: originalCO,
		fssOverrides: map[string]bool{
			common.CSIVolumeManagerIdempotency: false,
			common.FCDTransactionSupport:       false,
		},
	}
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = originalCO })

	cfg, err := config.GetConfig(ctx)
	require.NoError(t, err)
	vcconfig, err := cnsvsphere.GetVirtualCenterConfig(ctx, cfg)
	require.NoError(t, err)
	e.vcconfig = vcconfig

	e.volMgr = &resetRecordingManager{}
	e.c = &controller{manager: &common.Manager{
		VcenterConfig: vcconfig,
		CnsConfig:     cfg,
		VolumeManager: e.volMgr,
	}}
	t.Cleanup(func() {
		for _, host := range []commontypes.FQDN{commontypes.NewFQDN("localhost"), commontypes.NewFQDN("old-vc.invalid")} {
			_ = cnsvsphere.UnregisterVirtualCenterForHost(ctx, host)
		}
	})
	return e
}

func TestReloadConfigurationUnchangedConfigReusesInstance(t *testing.T) {
	e := newReloadTestEnv(t)
	// Register the vCenter directly with the manager, the way Init does.
	registered, err := cnsvsphere.GetVirtualCenterManager(ctx).RegisterVirtualCenter(ctx, e.vcconfig)
	require.NoError(t, err)
	require.NoError(t, registered.Connect(ctx))
	client := registered.Client

	require.NoError(t, e.c.ReloadConfiguration(false))

	require.Len(t, e.volMgr.resetVCs, 1)
	assert.Same(t, registered, e.volMgr.resetVCs[0], "the registered vCenter must be adopted, not replaced")
	assert.Same(t, client, registered.Client, "the existing session must not be recreated")
	assert.NotSame(t, e.vcconfig, registered.Config, "the vCenter must carry the reloaded config")
}

func TestReloadConfigurationReconnectCreatesNewInstance(t *testing.T) {
	e := newReloadTestEnv(t)
	old, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, e.vcconfig, false)
	require.NoError(t, err)

	require.NoError(t, e.c.ReloadConfiguration(true))

	require.Len(t, e.volMgr.resetVCs, 1)
	assert.NotSame(t, old, e.volMgr.resetVCs[0], "a reconnect must create a new vCenter instance")
	assert.NotNil(t, e.volMgr.resetVCs[0].Client)
	assert.Nil(t, old.Client, "the previous session must be logged out")
}

// TestReloadConfigurationReconnectLeavesNoExtraSession guards against the reload opening a session only to check
// the new credentials and never closing it: after a reconnect, vCenter must hold exactly one session for the
// controller, the one the volume manager uses.
func TestReloadConfigurationReconnectLeavesNoExtraSession(t *testing.T) {
	e := newReloadTestEnv(t)
	_, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, e.vcconfig, false)
	require.NoError(t, err)
	before := liveSessions(t, e.server)

	for i := 0; i < 3; i++ {
		// A reload swaps in the process wide volume manager. Put the recording manager back first, so the
		// process wide one, which other tests in this package use, is never reset to this test's vCenter.
		e.c.manager.VolumeManager = e.volMgr
		require.NoError(t, e.c.ReloadConfiguration(true))
	}

	assert.Equal(t, before, liveSessions(t, e.server), "each reload must close every session it does not keep")
	require.Len(t, e.volMgr.resetVCs, 3)
	current := e.volMgr.resetVCs[2]
	_, connected := current.ClientVersion()
	assert.True(t, connected, "the instance the volume manager uses must stay connected")
	registered, err := cnsvsphere.GetVirtualCenterManager(ctx).GetVirtualCenter(ctx, e.vcconfig.Host)
	require.NoError(t, err)
	assert.Same(t, current, registered, "the registry must hold the instance the volume manager uses")
	cached, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, e.vcconfig, false)
	require.NoError(t, err)
	assert.Same(t, registered, cached, "the registry and the instance cache must hold the same instance")
}

// TestReloadConfigurationReconnectSwitchesBeforeDisconnecting guards against logging out the instance in use
// before its replacement is stored: operations that run during the switch must see a connected instance.
func TestReloadConfigurationReconnectSwitchesBeforeDisconnecting(t *testing.T) {
	e := newReloadTestEnv(t)
	old, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, e.vcconfig, false)
	require.NoError(t, err)
	oldConnectedAtReset := false
	e.volMgr.onReset = func(vc *cnsvsphere.VirtualCenter) {
		_, oldConnectedAtReset = old.ClientVersion()
	}

	require.NoError(t, e.c.ReloadConfiguration(true))

	assert.True(t, oldConnectedAtReset, "the previous instance must still be connected when the new one is stored")
	_, connected := old.ClientVersion()
	assert.False(t, connected, "the previous instance must be logged out once the new one is in use")
}

// TestReloadConfigurationReconnectFailedSwitchKeepsCurrentSession checks that when the switch fails after the new
// session is open, the instance the volume manager still uses is not logged out.
func TestReloadConfigurationReconnectFailedSwitchKeepsCurrentSession(t *testing.T) {
	e := newReloadTestEnv(t)
	old, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, e.vcconfig, false)
	require.NoError(t, err)
	e.volMgr.resetErr = fmt.Errorf("reset failed")
	before := liveSessions(t, e.server)

	require.Error(t, e.c.ReloadConfiguration(true))

	_, connected := old.ClientVersion()
	assert.True(t, connected, "the instance still in use must stay connected when the switch fails")
	assert.Equal(t, before, liveSessions(t, e.server), "the abandoned new session must be logged out")
	registered, err := cnsvsphere.GetVirtualCenterManager(ctx).GetVirtualCenter(ctx, e.vcconfig.Host)
	require.NoError(t, err)
	assert.Same(t, old, registered, "the registry must keep the instance still in use")
}

// vcsim accepts any password, so an invalid new config is simulated with an unreachable vCenter port.
func TestReloadConfigurationUnusableConfigKeepsCurrentInstance(t *testing.T) {
	e := newReloadTestEnv(t)
	old, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, e.vcconfig, false)
	require.NoError(t, err)
	e.port = "1"
	e.writeConfig(t, "localhost", "pass")

	require.Error(t, e.c.ReloadConfiguration(true))

	assert.Empty(t, e.volMgr.resetVCs, "the volume manager must not be reset on a failed reload")
	assert.NotNil(t, old.Client, "the current session must be kept when the new config cannot connect")
}

func TestReloadConfigurationHostChangeUnregistersPreviousHost(t *testing.T) {
	e := newReloadTestEnv(t)
	oldHost := commontypes.NewFQDN("old-vc.invalid")
	oldConfig := *e.vcconfig
	oldConfig.Host = oldHost
	_, err := cnsvsphere.GetVirtualCenterManager(ctx).RegisterVirtualCenter(ctx, &oldConfig)
	require.NoError(t, err)
	e.c.manager.VcenterConfig = &oldConfig

	require.NoError(t, e.c.ReloadConfiguration(false))

	_, err = cnsvsphere.GetVirtualCenterManager(ctx).GetVirtualCenter(ctx, oldHost)
	assert.ErrorIs(t, err, cnsvsphere.ErrVCNotFound, "the previous host must be unregistered")
	require.Len(t, e.volMgr.resetVCs, 1)
	assert.Equal(t, commontypes.NewFQDN("localhost"), e.volMgr.resetVCs[0].Config.Host)
	assert.Equal(t, commontypes.NewFQDN("localhost"), e.c.manager.VcenterConfig.Host)
}

// switchObservingAuthMgr runs onReset when the reload switches the auth manager, which happens after the
// controller's VcenterConfig names the new vCenter.
type switchObservingAuthMgr struct {
	common.AuthorizationService
	onReset func()
}

func (a *switchObservingAuthMgr) ResetvCenterInstance(context.Context, *cnsvsphere.VirtualCenter) {
	a.onReset()
}

// TestReloadConfigurationHostChangeRegistersNewHostBeforePublishingIt guards against VcenterConfig naming a host
// that is not registered yet: an operation that looks the vCenter up by VcenterConfig.Host during the switch
// (common.GetVCenter, for example) would get ErrVCNotFound. The previous host must also stay registered until the
// switch is complete.
func TestReloadConfigurationHostChangeRegistersNewHostBeforePublishingIt(t *testing.T) {
	e := newReloadTestEnv(t)
	oldHost := commontypes.NewFQDN("old-vc.invalid")
	oldConfig := *e.vcconfig
	oldConfig.Host = oldHost
	_, err := cnsvsphere.GetVirtualCenterManager(ctx).RegisterVirtualCenter(ctx, &oldConfig)
	require.NoError(t, err)
	e.c.manager.VcenterConfig = &oldConfig
	checked := false
	e.c.authMgr = &switchObservingAuthMgr{onReset: func() {
		checked = true
		mgr := cnsvsphere.GetVirtualCenterManager(ctx)
		assert.Equal(t, commontypes.NewFQDN("localhost"), e.c.manager.VcenterConfig.Host)
		assert.True(t, mgr.IsVirtualCenterRegistered(e.c.manager.VcenterConfig.Host),
			"the host VcenterConfig names must already be registered")
		assert.True(t, mgr.IsVirtualCenterRegistered(oldHost),
			"the previous host must stay registered until the switch is complete")
	}}

	require.NoError(t, e.c.ReloadConfiguration(false))

	require.True(t, checked, "the auth manager must be switched")
	assert.False(t, cnsvsphere.GetVirtualCenterManager(ctx).IsVirtualCenterRegistered(oldHost),
		"the previous host must be unregistered once the switch is complete")
}

// TestReloadConfigurationFailedSwitchOverKeepsPreviousHostRegistered guards against unregistering the previous
// host before the controller has switched over to the new one.
func TestReloadConfigurationFailedSwitchOverKeepsPreviousHostRegistered(t *testing.T) {
	e := newReloadTestEnv(t)
	oldHost := commontypes.NewFQDN("old-vc.invalid")
	oldConfig := *e.vcconfig
	oldConfig.Host = oldHost
	_, err := cnsvsphere.GetVirtualCenterManager(ctx).RegisterVirtualCenter(ctx, &oldConfig)
	require.NoError(t, err)
	e.c.manager.VcenterConfig = &oldConfig
	e.volMgr.resetErr = fmt.Errorf("reset failed")

	require.Error(t, e.c.ReloadConfiguration(false))

	assert.True(t, cnsvsphere.GetVirtualCenterManager(ctx).IsVirtualCenterRegistered(oldHost),
		"the previous host must stay registered while the controller still uses it")
	assert.Equal(t, oldHost, e.c.manager.VcenterConfig.Host)
}

// failVolumeManager makes getVolumeManager fail for the rest of the test.
func failVolumeManager(t *testing.T) {
	t.Helper()
	original := getVolumeManager
	t.Cleanup(func() { getVolumeManager = original })
	getVolumeManager = func(context.Context, *cnsvsphere.VirtualCenter,
		cnsvolumeoperationrequest.VolumeOperationRequest, bool, bool, bool, cnstypes.CnsClusterFlavor,
		string, string) (cnsvolume.Manager, error) {
		return nil, fmt.Errorf("get volume manager failed")
	}
}

// TestReloadConfigurationReconnectGetManagerFailureSwitchesNothing checks that when the volume manager cannot be
// obtained, nothing has been switched yet: the volume manager is not pointed at the new instance, the registry
// keeps the instance in use, and the new session is logged out.
func TestReloadConfigurationReconnectGetManagerFailureSwitchesNothing(t *testing.T) {
	e := newReloadTestEnv(t)
	old, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, e.vcconfig, false)
	require.NoError(t, err)
	failVolumeManager(t)
	before := liveSessions(t, e.server)

	require.Error(t, e.c.ReloadConfiguration(true))

	assert.Empty(t, e.volMgr.resetVCs, "the volume manager must not be pointed at the new instance")
	_, connected := old.ClientVersion()
	assert.True(t, connected, "the instance still in use must stay connected")
	assert.Equal(t, before, liveSessions(t, e.server), "the abandoned new session must be logged out")
	registered, err := cnsvsphere.GetVirtualCenterManager(ctx).GetVirtualCenter(ctx, e.vcconfig.Host)
	require.NoError(t, err)
	assert.Same(t, old, registered, "the registry must keep the instance still in use")
	assert.Same(t, e.vcconfig, e.c.manager.VcenterConfig, "the published configuration must not change")
}
