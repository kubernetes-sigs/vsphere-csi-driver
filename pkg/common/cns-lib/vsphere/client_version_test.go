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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi"
	"github.com/vmware/govmomi/cns"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/soap"

	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
)

// UBMCNS-2877: a ListVolumes whose vCenter call finished after Disconnect (SIGTERM, a
// configuration reload) read vc.Client.Version with vc.Client already nil and crashed the
// controller. ClientVersion is the nil-safe way to read it.
func TestClientVersionAfterDisconnectDoesNotPanic(t *testing.T) {
	ctx := context.Background()
	vc := newConnectedVC(t, ctx)

	assert.NotEmpty(t, vc.ClientVersion(), "a connected vCenter reports its version")
	assert.Equal(t, vc.Client.Version, vc.ClientVersion())

	require.NoError(t, vc.Disconnect(ctx))
	require.Nil(t, vc.Client)
	assert.NotPanics(t, func() { assert.Equal(t, "", vc.ClientVersion()) })
}

func TestClientVersionWithoutAClient(t *testing.T) {
	assert.Equal(t, "", (&VirtualCenter{ClientMutex: &sync.Mutex{}}).ClientVersion(),
		"before the first Connect")
	assert.Equal(t, "", (&VirtualCenter{}).ClientVersion(), "without a ClientMutex")
	assert.Equal(t, "", (&VirtualCenter{ClientMutex: &sync.Mutex{}, Client: &govmomi.Client{}}).ClientVersion(),
		"a govmomi client with no vim25 client")
	assert.Equal(t, "", (&VirtualCenter{ClientMutex: &sync.Mutex{},
		Client: &govmomi.Client{Client: &vim25.Client{}}}).ClientVersion(), "a vim25 client with no soap client")
	assert.Equal(t, "7.0.3", (&VirtualCenter{ClientMutex: &sync.Mutex{},
		Client: &govmomi.Client{Client: &vim25.Client{Client: &soap.Client{Version: "7.0.3"}}}}).ClientVersion())
}

// ClientVersion must wait for ClientMutex, like Disconnect and Connect, so it cannot see vc.Client
// half way through an update. Holding the lock turns "does not synchronize" into a failure.
func TestClientVersionWaitsForClientMutex(t *testing.T) {
	vc := &VirtualCenter{ClientMutex: &sync.Mutex{},
		Client: &govmomi.Client{Client: &vim25.Client{Client: &soap.Client{Version: "7.0.3"}}}}

	vc.ClientMutex.Lock()
	done := make(chan string, 1)
	go func() { done <- vc.ClientVersion() }()

	select {
	case <-done:
		t.Fatal("ClientVersion returned while ClientMutex was held elsewhere")
	case <-time.After(200 * time.Millisecond):
	}
	vc.ClientMutex.Unlock()
	select {
	case v := <-done:
		assert.Equal(t, "7.0.3", v)
	case <-time.After(5 * time.Second):
		t.Fatal("ClientVersion did not return after ClientMutex was released")
	}
}

// With no client the vCenter version is unknown, so these report an error instead of guessing
// (and instead of panicking, as they did when they read vc.Client.Version).
func TestVersionChecksOnADisconnectedVCenterReturnAnError(t *testing.T) {
	ctx := context.Background()
	vc := newConnectedVC(t, ctx)
	host := commontypes.NewFQDN("vc-1")
	m := &defaultVirtualCenterManager{}
	m.virtualCenters.Store(host, vc)

	supported, err := m.IsOnlineExtendVolumeSupported(ctx, host)
	require.NoError(t, err)
	assert.True(t, supported, "vcsim reports a modern version")

	require.NoError(t, vc.Disconnect(ctx))

	assert.NotPanics(t, func() {
		supported, err = m.IsOnlineExtendVolumeSupported(ctx, host)
	})
	assert.Error(t, err)
	assert.False(t, supported)

	assert.NotPanics(t, func() {
		is67u3, err := isVsan67u3Release(ctx, m, host)
		assert.Error(t, err)
		assert.False(t, is67u3)
	})
}

func TestVersionChecksStillRecognise67u3(t *testing.T) {
	ctx := context.Background()
	host := commontypes.NewFQDN("vc-67")
	m := &defaultVirtualCenterManager{}
	m.virtualCenters.Store(host, &VirtualCenter{ClientMutex: &sync.Mutex{},
		Client: &govmomi.Client{Client: &vim25.Client{Client: &soap.Client{Version: cns.ReleaseVSAN67u3}}}})

	is67u3, err := isVsan67u3Release(ctx, m, host)
	require.NoError(t, err)
	assert.True(t, is67u3)

	supported, err := m.IsOnlineExtendVolumeSupported(ctx, host)
	require.NoError(t, err)
	assert.False(t, supported, "online extend is not supported on 6.7u3")
}
