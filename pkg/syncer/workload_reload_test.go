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

package syncer

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi"
	cnstypes "github.com/vmware/govmomi/cns/types"
	pbmsim "github.com/vmware/govmomi/pbm/simulator"
	"github.com/vmware/govmomi/property"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25/mo"

	cnsvolumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	cnsvolumeoperationrequest "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeoperationrequest"
)

// ReloadConfiguration retrieves the process wide volume manager instance. If no test has created it yet, that
// call creates it against the test's own vcsim, and its ListView long poll then blocks that vcsim's Close
// forever, so the test hangs. ensureProcessVolumeManager creates it first, against a vcsim that is never stopped.
var processVolumeManagerOnce sync.Once

func ensureProcessVolumeManager(t *testing.T) {
	t.Helper()
	processVolumeManagerOnce.Do(func() {
		ctx := context.Background()
		model := simulator.VPX()
		require.NoError(t, model.Create())
		model.Service.TLS = new(tls.Config)
		// Never closed: the volume manager's ListView polls this vcsim for the rest of the package run.
		server := model.Service.NewServer()
		port, err := strconv.Atoi(server.URL.Port())
		require.NoError(t, err)
		vc := &cnsvsphere.VirtualCenter{Config: &cnsvsphere.VirtualCenterConfig{
			Host: commontypes.NewFQDN(server.URL.Hostname()), Port: port, Insecure: true,
			Username: "user", Password: "pass", // simulator.DefaultLogin
		}, ClientMutex: &sync.Mutex{}}
		require.NoError(t, vc.Connect(ctx))
		// Returns the existing instance if another test, such as TestSyncerWorkflows, already created it.
		_, err = cnsvolumes.GetManager(ctx, vc, nil, false, false, false, "", "", "")
		require.NoError(t, err)
	})
}

// resetRecordingManager records the vCenter instances passed to ResetManager. onReset, if set, runs at the
// moment of the reset, so a test can check the state the rest of the process sees while the switch happens.
type resetRecordingManager struct {
	cnsvolumes.Manager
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
	ctx := context.Background()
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

// workloadReloadTestEnv is a Supervisor metadata syncer wired to a vcsim vCenter that is reachable as
// "localhost", with the config file that ReloadConfiguration reads written to a temp file.
type workloadReloadTestEnv struct {
	syncer   *metadataSyncInformer
	vcconfig *cnsvsphere.VirtualCenterConfig
	volMgr   *resetRecordingManager
	port     string
	confPath string
	server   *url.URL
}

func (e *workloadReloadTestEnv) writeConfig(t *testing.T, host string) {
	t.Helper()
	require.NoError(t, os.WriteFile(e.confPath, []byte(fmt.Sprintf(
		"[Global]\ncluster-id = \"test-cluster\"\ninsecure-flag = \"true\"\n\n"+
			"[VirtualCenter %q]\nuser = \"user@vsphere.local\"\npassword = \"pass\"\nport = %q\n"+
			"insecure-flag = \"true\"\n", host, e.port)), 0600))
}

func newWorkloadReloadTestEnv(t *testing.T) *workloadReloadTestEnv {
	t.Helper()
	return newWorkloadReloadTestEnvWithPBM(t, true)
}

// newWorkloadReloadTestEnvWithPBM starts the simulator with or without the SPBM endpoint.
func newWorkloadReloadTestEnvWithPBM(t *testing.T, withPBM bool) *workloadReloadTestEnv {
	t.Helper()
	ctx := context.Background()

	model := simulator.VPX()
	t.Cleanup(model.Remove)
	require.NoError(t, model.Create())
	model.Service.TLS = new(tls.Config)
	// ReloadConfiguration connects SPBM on the new instance before it switches anything, as the storage pool
	// service needs it.
	if withPBM {
		model.Service.RegisterSDK(pbmsim.New())
	}
	server := model.Service.NewServer()
	t.Cleanup(server.Close)

	e := &workloadReloadTestEnv{port: server.URL.Port(), confPath: filepath.Join(t.TempDir(), "csi-vsphere.conf"),
		server: server.URL}
	t.Setenv("VSPHERE_CSI_CONFIG", e.confPath)
	e.writeConfig(t, "localhost")
	// After the config is in place: connecting reads the session user agent from it.
	ensureProcessVolumeManager(t)

	fakeCO, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	require.NoError(t, err)
	originalCO := commonco.ContainerOrchestratorUtility
	commonco.ContainerOrchestratorUtility = fakeCO
	originalQuotaM2 := isStorageQuotaM2FSSEnabled
	t.Cleanup(func() {
		commonco.ContainerOrchestratorUtility = originalCO
		isStorageQuotaM2FSSEnabled = originalQuotaM2
	})

	cfg, err := cnsconfig.GetConfig(ctx)
	require.NoError(t, err)
	e.vcconfig, err = cnsvsphere.GetVirtualCenterConfig(ctx, cfg)
	require.NoError(t, err)

	e.volMgr = &resetRecordingManager{}
	e.syncer = &metadataSyncInformer{
		clusterFlavor: cnstypes.CnsClusterFlavorWorkload,
		configInfo:    cnsconfig.NewConfigurationInfo(cfg),
		host:          e.vcconfig.Host,
		volumeManager: e.volMgr,
	}
	t.Cleanup(func() {
		for _, host := range []commontypes.FQDN{commontypes.NewFQDN("localhost"), commontypes.NewFQDN("old-vc.invalid")} {
			_ = cnsvsphere.UnregisterVirtualCenterForHost(ctx, host)
		}
	})
	return e
}

func TestWorkloadReloadConfigurationUnchangedConfigReusesInstance(t *testing.T) {
	ctx := context.Background()
	e := newWorkloadReloadTestEnv(t)
	old, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, e.vcconfig, false)
	require.NoError(t, err)
	client := old.Client

	configInfo := e.syncer.configInfo
	e.writeConfig(t, "localhost")
	require.NoError(t, ReloadConfiguration(e.syncer, false))

	assert.Same(t, configInfo, e.syncer.configInfo,
		"the ConfigurationInfo must be updated in place, as the controllers hold the same pointer")
	require.Len(t, e.volMgr.resetVCs, 1)
	assert.Same(t, old, e.volMgr.resetVCs[0], "the cached vCenter must be reused")
	assert.Same(t, client, old.Client, "the existing session must not be recreated")
	assert.NotSame(t, e.vcconfig, old.Config, "the vCenter must carry the reloaded config")
}

func TestWorkloadReloadConfigurationForcedReconnectCreatesNewInstance(t *testing.T) {
	ctx := context.Background()
	e := newWorkloadReloadTestEnv(t)
	old, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, e.vcconfig, false)
	require.NoError(t, err)

	require.NoError(t, ReloadConfiguration(e.syncer, true))

	require.Len(t, e.volMgr.resetVCs, 1)
	assert.NotSame(t, old, e.volMgr.resetVCs[0], "a forced reconnect must create a new vCenter instance")
	assert.NotNil(t, e.volMgr.resetVCs[0].Client)
	assert.Nil(t, old.Client, "the previous session must be logged out")
}

// TestWorkloadReloadConfigurationReconnectLeavesNoExtraSession guards against the reload opening a session only
// to check the new credentials and never closing it: after reconnects, vCenter must hold exactly one session for
// the syncer, the one it uses.
func TestWorkloadReloadConfigurationReconnectLeavesNoExtraSession(t *testing.T) {
	ctx := context.Background()
	e := newWorkloadReloadTestEnv(t)
	_, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, e.vcconfig, false)
	require.NoError(t, err)
	before := liveSessions(t, e.server)

	for i := 0; i < 3; i++ {
		// A reload swaps in the process wide volume manager. Put the recording manager back first, so the
		// process wide one, which other tests in this package use, is never reset to this test's vCenter.
		e.syncer.volumeManager = e.volMgr
		require.NoError(t, ReloadConfiguration(e.syncer, true))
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

// TestWorkloadReloadConfigurationReconnectSwitchesBeforeDisconnecting guards against logging out the instance in
// use before its replacement is stored: operations that run during the switch must see a connected instance.
func TestWorkloadReloadConfigurationReconnectSwitchesBeforeDisconnecting(t *testing.T) {
	ctx := context.Background()
	e := newWorkloadReloadTestEnv(t)
	old, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, e.vcconfig, false)
	require.NoError(t, err)
	oldConnectedAtReset := false
	e.volMgr.onReset = func(vc *cnsvsphere.VirtualCenter) {
		_, oldConnectedAtReset = old.ClientVersion()
	}

	require.NoError(t, ReloadConfiguration(e.syncer, true))

	assert.True(t, oldConnectedAtReset, "the previous instance must still be connected when the new one is stored")
	_, connected := old.ClientVersion()
	assert.False(t, connected, "the previous instance must be logged out once the new one is in use")
}

// TestWorkloadReloadConfigurationReconnectFailedSwitchKeepsCurrentSession checks that when the switch fails after
// the new session is open, the instance the syncer still uses is kept and the new session is logged out.
func TestWorkloadReloadConfigurationReconnectFailedSwitchKeepsCurrentSession(t *testing.T) {
	ctx := context.Background()
	e := newWorkloadReloadTestEnv(t)
	old, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, e.vcconfig, false)
	require.NoError(t, err)
	e.volMgr.resetErr = fmt.Errorf("reset failed")
	before := liveSessions(t, e.server)

	require.Error(t, ReloadConfiguration(e.syncer, true))

	_, connected := old.ClientVersion()
	assert.True(t, connected, "the instance still in use must stay connected when the switch fails")
	assert.Equal(t, before, liveSessions(t, e.server), "the abandoned new session must be logged out")
	registered, err := cnsvsphere.GetVirtualCenterManager(ctx).GetVirtualCenter(ctx, e.vcconfig.Host)
	require.NoError(t, err)
	assert.Same(t, old, registered, "the registry must keep the instance still in use")
}

// TestWorkloadReloadConfigurationReconnectWithoutSPBMKeepsCurrentInstance checks a reload whose new instance
// cannot connect to SPBM. The storage pool service needs SPBM on the instance it switches to, and the reload logs
// the previous instance out, so the reload must fail before it switches anything: the instance in use stays
// registered and connected, the new session is logged out, and nothing is reset.
func TestWorkloadReloadConfigurationReconnectWithoutSPBMKeepsCurrentInstance(t *testing.T) {
	ctx := context.Background()
	e := newWorkloadReloadTestEnvWithPBM(t, false)
	old, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, e.vcconfig, false)
	require.NoError(t, err)
	before := liveSessions(t, e.server)

	require.Error(t, ReloadConfiguration(e.syncer, true))

	assert.Empty(t, e.volMgr.resetVCs, "the volume manager must not be reset when SPBM cannot connect")
	_, connected := old.ClientVersion()
	assert.True(t, connected, "the instance still in use must stay connected")
	assert.Equal(t, before, liveSessions(t, e.server), "the abandoned new session must be logged out")
	registered, err := cnsvsphere.GetVirtualCenterManager(ctx).GetVirtualCenter(ctx, e.vcconfig.Host)
	require.NoError(t, err)
	assert.Same(t, old, registered, "the registry must keep the instance still in use")
}

// vcsim accepts any password, so an unusable new config is simulated with an unreachable vCenter port.
func TestWorkloadReloadConfigurationUnusableConfigKeepsCurrentInstance(t *testing.T) {
	ctx := context.Background()
	e := newWorkloadReloadTestEnv(t)
	old, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, e.vcconfig, false)
	require.NoError(t, err)
	e.port = "1"
	e.writeConfig(t, "localhost")

	require.Error(t, ReloadConfiguration(e.syncer, true))

	assert.Empty(t, e.volMgr.resetVCs, "the volume manager must not be reset on a failed reload")
	assert.NotNil(t, old.Client, "the current session must be kept when the new config cannot connect")
	assert.Equal(t, commontypes.NewFQDN("localhost"), e.syncer.host)
}

func TestWorkloadReloadConfigurationHostChangeUnregistersPreviousHost(t *testing.T) {
	ctx := context.Background()
	e := newWorkloadReloadTestEnv(t)
	oldHost := commontypes.NewFQDN("old-vc.invalid")
	oldConfig := *e.vcconfig
	oldConfig.Host = oldHost
	_, err := cnsvsphere.GetVirtualCenterManager(ctx).RegisterVirtualCenter(ctx, &oldConfig)
	require.NoError(t, err)
	e.syncer.host = oldHost

	require.NoError(t, ReloadConfiguration(e.syncer, false))

	_, err = cnsvsphere.GetVirtualCenterManager(ctx).GetVirtualCenter(ctx, oldHost)
	assert.ErrorIs(t, err, cnsvsphere.ErrVCNotFound, "the previous host must be unregistered")
	require.Len(t, e.volMgr.resetVCs, 1)
	assert.Equal(t, commontypes.NewFQDN("localhost"), e.volMgr.resetVCs[0].Config.Host)
	assert.Equal(t, commontypes.NewFQDN("localhost"), e.syncer.host)

	// Full sync indexes its per-vCenter state by host, so it must be seeded for the new host.
	newHost := commontypes.NewFQDN("localhost")
	assert.NotNil(t, cnsDeletionMap[newHost])
	assert.NotNil(t, pvMissingLabeledMap[newHost])
	assert.NotNil(t, cnsCreationMap[newHost])
	assert.NotNil(t, volumeInfoCrDeletionMap[newHost])
	assert.NotNil(t, volumeOperationsLock[newHost])
}

// TestWorkloadReloadConfigurationFailedSwitchOverKeepsPreviousHostRegistered guards against unregistering the
// previous host before the syncer has switched over to the new one.
func TestWorkloadReloadConfigurationFailedSwitchOverKeepsPreviousHostRegistered(t *testing.T) {
	ctx := context.Background()
	e := newWorkloadReloadTestEnv(t)
	oldHost := commontypes.NewFQDN("old-vc.invalid")
	oldConfig := *e.vcconfig
	oldConfig.Host = oldHost
	_, err := cnsvsphere.GetVirtualCenterManager(ctx).RegisterVirtualCenter(ctx, &oldConfig)
	require.NoError(t, err)
	e.syncer.host = oldHost
	e.volMgr.resetErr = fmt.Errorf("reset failed")

	require.Error(t, ReloadConfiguration(e.syncer, false))

	assert.True(t, cnsvsphere.GetVirtualCenterManager(ctx).IsVirtualCenterRegistered(oldHost),
		"the previous host must stay registered while the syncer still uses it")
	assert.Equal(t, oldHost, e.syncer.host)
}

// TestWorkloadReloadConfigurationReconnectGetManagerFailureSwitchesNothing checks that when the volume manager
// cannot be obtained, nothing has been switched yet: the volume manager is not pointed at the new instance, the
// registry keeps the instance in use, and the new session is logged out.
func TestWorkloadReloadConfigurationReconnectGetManagerFailureSwitchesNothing(t *testing.T) {
	ctx := context.Background()
	e := newWorkloadReloadTestEnv(t)
	old, err := cnsvsphere.GetVirtualCenterInstanceForVCenterConfig(ctx, e.vcconfig, false)
	require.NoError(t, err)
	original := getVolumeManager
	t.Cleanup(func() { getVolumeManager = original })
	getVolumeManager = func(context.Context, *cnsvsphere.VirtualCenter,
		cnsvolumeoperationrequest.VolumeOperationRequest, bool, bool, bool, cnstypes.CnsClusterFlavor,
		string, string) (cnsvolumes.Manager, error) {
		return nil, fmt.Errorf("get volume manager failed")
	}
	before := liveSessions(t, e.server)

	require.Error(t, ReloadConfiguration(e.syncer, true))

	assert.Empty(t, e.volMgr.resetVCs, "the volume manager must not be pointed at the new instance")
	_, connected := old.ClientVersion()
	assert.True(t, connected, "the instance still in use must stay connected")
	assert.Equal(t, before, liveSessions(t, e.server), "the abandoned new session must be logged out")
	registered, err := cnsvsphere.GetVirtualCenterManager(ctx).GetVirtualCenter(ctx, e.vcconfig.Host)
	require.NoError(t, err)
	assert.Same(t, old, registered, "the registry must keep the instance still in use")
}
