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

package volume

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/soap"

	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// withVC sets m's VirtualCenter and returns m, for building a defaultManager in one expression.
func withVC(m *defaultManager, vc *cnsvsphere.VirtualCenter) *defaultManager {
	m.virtualCenter.Store(vc)
	return m
}

// connectedLookingVC returns a VirtualCenter whose client chain is fully populated, so reading its
// version never dereferences nil. The only thing left for a reload and an operation to conflict on
// is the defaultManager.virtualCenter pointer itself.
func connectedLookingVC() *cnsvsphere.VirtualCenter {
	return &cnsvsphere.VirtualCenter{
		ClientMutex: &sync.Mutex{},
		Client:      &govmomi.Client{Client: &vim25.Client{Client: &soap.Client{Version: "9.0.0.0"}}},
	}
}

// installManagerInstance points the package-level managerInstance at m for the test, as GetManager
// would, and restores it afterwards.
func installManagerInstance(t *testing.T, m *defaultManager) {
	t.Helper()
	managerInstanceLock.Lock()
	saved := managerInstance
	managerInstance = m
	managerInstanceLock.Unlock()
	t.Cleanup(func() {
		managerInstanceLock.Lock()
		managerInstance = saved
		managerInstanceLock.Unlock()
	})
}

// TestResetManagerDoesNotRaceWithRunningOperations covers #4508. A configuration reload replaces
// the manager's VirtualCenter while CNS operations are running. Operations used to read
// m.virtualCenter with no lock while ResetManager wrote it under managerInstanceLock, which -race
// reported as a data race. The reader here does what every operation does: load the VirtualCenter
// once, validate it and use it.
//
// The race detector is the oracle, so this test only proves anything under -race.
func TestResetManagerDoesNotRaceWithRunningOperations(t *testing.T) {
	// A context that already carries a logger, as every CSI request has. With a bare context each
	// goroutine would build the package logger lazily, and that first build races on its own.
	ctx := logger.NewContextWithLogger(context.Background())
	m := withVC(&defaultManager{listViewIf: &fakeListView{}}, connectedLookingVC())
	installManagerInstance(t, m)

	const iterations = 1000
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { // a configuration reload
		defer wg.Done()
		<-start
		for i := 0; i < iterations; i++ {
			assert.NoError(t, m.ResetManager(ctx, connectedLookingVC()))
		}
	}()
	go func() { // QueryVolume / QueryAllVolume finishing
		defer wg.Done()
		<-start
		for i := 0; i < iterations; i++ {
			vc := m.vc()
			if assert.NoError(t, validateManager(ctx, vc)) {
				_, _ = updateQueryResult(ctx, vc, &cnstypes.CnsQueryResult{})
			}
		}
	}()
	close(start)
	wg.Wait()
}

// TestResetManagerUpdatesOnlyItsOwnManager covers multi-vCenter reloads. GetManager leaves the
// package-level managerInstance pointing at whichever manager it returned last, and the vanilla
// controller and the syncer reset one vCenter with VolumeManagers[host].ResetManager. The reset must
// land on that host's manager, not on whichever manager managerInstance happens to point at.
func TestResetManagerUpdatesOnlyItsOwnManager(t *testing.T) {
	ctx := context.Background()
	vcA, vcB := connectedLookingVC(), connectedLookingVC()
	mA := withVC(&defaultManager{listViewIf: &fakeListView{}}, vcA)
	mB := withVC(&defaultManager{listViewIf: &fakeListView{}}, vcB)
	// The state GetManager leaves behind after creating the managers for A and then B.
	installManagerInstance(t, mB)

	reloadedA := connectedLookingVC()
	require.NoError(t, mA.ResetManager(ctx, reloadedA))

	assert.Same(t, reloadedA, mA.vc(), "A's manager must use A's reloaded VirtualCenter")
	assert.Same(t, vcB, mB.vc(), "B's manager must keep B's VirtualCenter")
}

// TestOperationHelpersUseTheCallersVirtualCenter covers a reload that lands after an operation has
// loaded its VirtualCenter but before the operation's helper runs. The public method validated and
// connected the VirtualCenter it loaded. The manager now points at a reloaded one that has no client
// yet. The helper must keep using the caller's VirtualCenter instead of loading the manager's again.
func TestOperationHelpersUseTheCallersVirtualCenter(t *testing.T) {
	const (
		volumeID     = "test-volume-id"
		instanceName = "delete-" + volumeID
	)
	ctx := logger.NewContextWithLogger(context.Background())
	store := newFakeOperationStore()
	// A pending delete makes the helper bind the task to its VirtualCenter's client.
	seedPendingDelete(store, instanceName, "task-1")
	waitErr := fmt.Errorf("%w: task failed", ErrTaskFailed)
	m := newDeleteVolumeTestManager(store, waitErr)
	loaded := m.vc()
	// The reload swapped in a VirtualCenter with no client.
	m.virtualCenter.Store(&cnsvsphere.VirtualCenter{Config: &cnsvsphere.VirtualCenterConfig{},
		ClientMutex: &sync.Mutex{}})

	require.NotPanics(t, func() {
		_, err := m.deleteVolumeWithImprovedIdempotency(ctx, loaded, loaded.CnsClient, volumeID, true, false)
		assert.ErrorIs(t, err, ErrTaskFailed, "the helper must reach the task on the caller's VirtualCenter")
	})
}

// BenchmarkManagerVCLoad measures what #4508's fix adds to each CNS operation: one load of the
// VirtualCenter pointer, from many goroutines at once. It takes no lock, so it must stay in the
// nanosecond range with no allocations and must not slow down as goroutines are added.
func BenchmarkManagerVCLoad(b *testing.B) {
	m := withVC(&defaultManager{}, connectedLookingVC())
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if m.vc() == nil {
				b.Fatal("no VirtualCenter")
			}
		}
	})
}
