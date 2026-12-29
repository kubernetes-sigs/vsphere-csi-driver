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
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi/find"

	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
)

// reloadInstance does what a reconnecting configuration reload does: it logs in on a new instance, registers it in
// place of the current one, and retires the current one. It returns the replaced and the new instance.
func reloadInstance(ctx context.Context, t *testing.T,
	vcconfig *VirtualCenterConfig) (replaced, current *VirtualCenter) {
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

// TestConnectRacingTheRetireNeverLeavesASession runs Connect on the instance while the reload retires it. Marking
// and logout share one ClientMutex hold, so every Connect either runs before the logout, and succeeds on the live
// session, or after it, and is refused. None may log in on the instance after the logout.
func TestConnectRacingTheRetireNeverLeavesASession(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)

	replaced, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)
	current := &VirtualCenter{Config: vcconfig, ClientMutex: &sync.Mutex{}}
	require.NoError(t, current.Connect(ctx))

	started := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	var unexpected []error
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-started
			for j := 0; j < 200; j++ {
				if err := replaced.Connect(ctx); err != nil {
					if !errors.Is(err, ErrVirtualCenterReplaced) {
						mu.Lock()
						unexpected = append(unexpected, err)
						mu.Unlock()
					}
					return
				}
			}
		}()
	}
	close(started)
	retire := ReplaceVirtualCenterInstance(ctx, current, vcconfig.Host)
	retire(ctx)
	wg.Wait()

	require.Empty(t, unexpected)
	require.ErrorIs(t, replaced.Connect(ctx), ErrVirtualCenterReplaced)
	require.Nil(t, replaced.Client, "a Connect must not log in after the instance was logged out")
}

// TestRetireMarksOnlyTheInstancesItReplaces checks that a host change marks the previous host's instance, and
// that the instance that is registered afterwards, and one that was never passed to retire, are not marked.
func TestRetireMarksOnlyTheInstancesItReplaces(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)

	previousHost := commontypes.NewFQDN("previous-host.example")
	previous := &VirtualCenter{Config: &VirtualCenterConfig{Host: previousHost}, ClientMutex: &sync.Mutex{}}
	vCenterInstancesLock.Lock()
	vCenterInstances[previousHost] = previous
	vCenterInstancesLock.Unlock()

	bystander, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)
	current := &VirtualCenter{Config: vcconfig, ClientMutex: &sync.Mutex{}}
	require.NoError(t, current.Connect(ctx))

	retire := ReplaceVirtualCenterInstance(ctx, current, previousHost)
	retire(ctx)

	for name, vc := range map[string]*VirtualCenter{
		"previous host's instance": previous,
		"same host's instance":     bystander,
	} {
		vc.ClientMutex.Lock()
		marked := vc.sessionTrustLocked().isReplaced()
		vc.ClientMutex.Unlock()
		require.True(t, marked, name+" must be marked replaced")
	}
	current.ClientMutex.Lock()
	require.False(t, current.sessionTrustLocked().isReplaced(), "the registered instance must not be marked")
	current.ClientMutex.Unlock()
	require.NoError(t, current.Connect(ctx))
}

// TestIsReplaced checks the flag callers use to tell a refusal caused by a reload from a real answer.
func TestIsReplaced(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)
	replaced, current := reloadInstance(ctx, t, vcconfig)

	require.True(t, replaced.IsReplaced())
	require.False(t, current.IsReplaced())
	require.False(t, (*VirtualCenter)(nil).IsReplaced())
	require.False(t, (&VirtualCenter{}).IsReplaced(), "an instance without a ClientMutex was never connected")
	snapshot := replaced.Snapshot()
	require.True(t, snapshot.IsReplaced(), "a copy shares the replaced state")
}

// TestGetCandidateDatastoresInClustersFailsOnAReplacedInstance covers a reload that lands in the middle of a
// storage pool reconcile. The snapshot shares the replaced state, so every cluster fails to connect. Leaving them
// out of the returned map, as for a cluster that cannot be read, would make the caller delete the StoragePools
// that are still valid.
func TestGetCandidateDatastoresInClustersFailsOnAReplacedInstance(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)
	replaced, _ := reloadInstance(ctx, t, vcconfig)
	snapshot := replaced.Snapshot()

	got, err := GetCandidateDatastoresInClusters(ctx, &snapshot, []string{"domain-c1", "domain-c2"}, true)

	require.ErrorIs(t, err, ErrVirtualCenterReplaced)
	require.Empty(t, got)
}

// TestGetCandidateDatastoresInClustersFailsWhenAClusterCannotBeRead covers every other failure to read a cluster,
// such as the session in use having been logged out (NotAuthenticated) or the cluster not being found. Returning
// the clusters that could be read would make the caller delete the StoragePools of the others.
func TestGetCandidateDatastoresInClustersFailsWhenAClusterCannotBeRead(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)
	vc, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)

	got, err := GetCandidateDatastoresInClusters(ctx, vc, []string{"domain-c-does-not-exist"}, true)

	require.Error(t, err)
	require.NotErrorIs(t, err, ErrNoCandidateDatastores)
	require.Empty(t, got)
}

// TestGetCandidateDatastoresInClustersKeepsTheClustersItCouldRead checks that one cluster that cannot be read does
// not hide the others: the readable clusters come back with the error, so the caller can keep updating them and
// only skip the deletion. A cluster the vCenter answered for but that has no shared datastore is not an error.
func TestGetCandidateDatastoresInClustersKeepsTheClustersItCouldRead(t *testing.T) {
	ctx := context.Background()
	vcconfig := newInstanceTestVCConfig(t)
	vc, err := GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
	require.NoError(t, err)
	require.NoError(t, vc.Connect(ctx))
	finder := find.NewFinder(vc.Client.Client, false)
	dc, err := finder.DefaultDatacenter(ctx)
	require.NoError(t, err)
	finder.SetDatacenter(dc)
	clusters, err := finder.ClusterComputeResourceList(ctx, "*")
	require.NoError(t, err)
	require.NotEmpty(t, clusters)
	real := clusters[0].Reference().Value

	got, err := GetCandidateDatastoresInClusters(ctx, vc, []string{"domain-c-does-not-exist", real}, true)

	require.Error(t, err, "the cluster that cannot be read must be reported")
	require.Contains(t, err.Error(), "domain-c-does-not-exist")
	require.NotNil(t, got, "the clusters that could be read are returned with the error")

	got, err = GetCandidateDatastoresInClusters(ctx, vc, []string{real}, true)
	require.NoError(t, err, "a cluster with no shared datastore is an answer, not a read failure")
	require.NotNil(t, got)
}
