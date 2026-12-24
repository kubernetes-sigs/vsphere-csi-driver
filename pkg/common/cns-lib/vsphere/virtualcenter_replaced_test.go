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

	"github.com/stretchr/testify/require"
)

// reloadInstance does what a reconnecting configuration reload does: it logs in on a new instance, registers it in
// place of the current one, and retires the current one. It returns the replaced and the new instance.
func reloadInstance(ctx context.Context, t *testing.T, vcconfig *VirtualCenterConfig) (replaced, current *VirtualCenter) {
	t.Helper()
	replaced, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)
	require.NotNil(t, replaced.Client)

	current = &VirtualCenter{Config: vcconfig, ClientMutex: &sync.Mutex{}}
	require.NoError(t, current.Connect(ctx))
	retire := ReplaceVirtualCenterInstance(ctx, current, vcconfig.Host)
	retire(ctx)
	return replaced, current
}

// TestConnectRefusesAReplacedInstance covers an operation that loaded the instance before a reload and connects
// after it. Connect must fail, not log in again: nothing holds the replaced instance, so nothing would log that
// session out.
func TestConnectRefusesAReplacedInstance(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)
	replaced, current := reloadInstance(ctx, t, vcconfig)

	require.ErrorIs(t, replaced.Connect(ctx), ErrVirtualCenterReplaced)
	require.ErrorIs(t, replaced.ConnectPbm(ctx), ErrVirtualCenterReplaced)
	_, err := replaced.ConnectVimClient(ctx)
	require.ErrorIs(t, err, ErrVirtualCenterReplaced)
	_, _, err = replaced.ConnectCnsClients(ctx)
	require.ErrorIs(t, err, ErrVirtualCenterReplaced)

	require.Nil(t, replaced.Client, "no session may be opened on the replaced instance")
	require.Nil(t, replaced.RestClient)

	// A copy taken before the reload shares the replaced state.
	snapshot := replaced.Snapshot()
	require.ErrorIs(t, snapshot.Connect(ctx), ErrVirtualCenterReplaced)
	require.Nil(t, snapshot.Client)

	// The registered instance is unaffected.
	require.NoError(t, current.Connect(ctx))
	got, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)
	require.Same(t, current, got)
}

// TestConnectStillReconnectsAnInstanceThatWasOnlyDisconnected keeps the guard narrow: Disconnect on its own, as
// credential-failure handling and tests do, must not stop a later Connect from logging in.
func TestConnectStillReconnectsAnInstanceThatWasOnlyDisconnected(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)
	vc, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)

	require.NoError(t, vc.Disconnect(ctx))
	require.Nil(t, vc.Client)
	require.NoError(t, vc.Connect(ctx))
	require.NotNil(t, vc.Client)
}

// TestReplacedInstanceRefusesConnectFromManyCallers checks the refusal under concurrency, as when several
// operations that hold the replaced instance retry at once.
func TestReplacedInstanceRefusesConnectFromManyCallers(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)
	replaced, _ := reloadInstance(ctx, t, vcconfig)

	var wg sync.WaitGroup
	errs := make([]error, 16)
	for i := range errs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = replaced.Connect(ctx)
		}(i)
	}
	wg.Wait()
	for _, err := range errs {
		require.ErrorIs(t, err, ErrVirtualCenterReplaced)
	}
	require.Nil(t, replaced.Client)
}
