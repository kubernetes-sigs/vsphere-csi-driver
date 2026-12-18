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

package cnsunregistervolume

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	clientset "k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	commonconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fault"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
)

// lockCheckingManager records whether the volume operations lock was held while
// UnregisterVolume ran.
type lockCheckingManager struct {
	volume.Manager
	held           *bool
	heldDuringCall bool
	called         bool
	err            error
}

func (m *lockCheckingManager) UnregisterVolume(_ context.Context, _ string, _ bool) (string, error) {
	m.called = true
	m.heldDuringCall = *m.held
	if m.err != nil {
		return fault.VimFaultCNSFault, m.err
	}
	return "", nil
}

func TestUnregisterVolumeHoldsVolumeOperationsLock(t *testing.T) {
	origNewK8sClient, origLock := newK8sClient, lockVolumeOperations
	t.Cleanup(func() { newK8sClient, lockVolumeOperations = origNewK8sClient, origLock })
	newK8sClient = func(context.Context) (clientset.Interface, error) { return &clientset.Clientset{}, nil }

	vcHost := commontypes.NewFQDN("vc.example.com")
	request := reconcile.Request{}

	run := func(t *testing.T, unregErr error) (*lockCheckingManager, commontypes.FQDN, int, error) {
		t.Helper()
		held, releases := false, 0
		var lockedHost commontypes.FQDN
		lockVolumeOperations = func(host commontypes.FQDN) func() {
			lockedHost, held = host, true
			return func() { held = false; releases++ }
		}
		mgr := &lockCheckingManager{held: &held, err: unregErr}
		_, err := unregisterVolume(context.Background(), mgr, request,
			params{volumeID: "vol-1", retainFCD: true, vcHost: vcHost})
		assert.False(t, held, "the lock is released when unregisterVolume returns")
		return mgr, lockedHost, releases, err
	}

	t.Run("the lock of the vCenter is held during UnregisterVolume", func(t *testing.T) {
		mgr, lockedHost, releases, err := run(t, nil)
		assert.NoError(t, err)
		assert.True(t, mgr.called)
		assert.True(t, mgr.heldDuringCall)
		assert.Equal(t, vcHost, lockedHost)
		assert.Equal(t, 1, releases)
	})

	t.Run("the lock is released when UnregisterVolume fails", func(t *testing.T) {
		mgr, _, releases, err := run(t, errors.New("boom"))
		assert.Error(t, err)
		assert.True(t, mgr.heldDuringCall)
		assert.Equal(t, 1, releases)
	})
}

func TestGetVCHost(t *testing.T) {
	ctx := context.Background()

	t.Run("no config gives no host", func(t *testing.T) {
		assert.True(t, (&Reconciler{}).getVCHost(ctx).IsEmpty())
		assert.True(t, (&Reconciler{configInfo: commonconfig.NewConfigurationInfo(nil)}).getVCHost(ctx).IsEmpty())
	})

	t.Run("a config without a vCenter gives no host", func(t *testing.T) {
		r := &Reconciler{configInfo: commonconfig.NewConfigurationInfo(&commonconfig.Config{})}
		assert.True(t, r.getVCHost(ctx).IsEmpty())
	})

	t.Run("the host is the configured vCenter, as the metadata syncer keys it", func(t *testing.T) {
		host := commontypes.NewFQDN("VC.Example.com")
		cfg := &commonconfig.Config{VirtualCenter: map[commontypes.FQDN]*commonconfig.VirtualCenterConfig{
			host: {VCenterPort: "443"},
		}}
		r := &Reconciler{configInfo: commonconfig.NewConfigurationInfo(cfg)}
		assert.Equal(t, commontypes.NewFQDN("vc.example.com"), r.getVCHost(ctx))
	})
}
