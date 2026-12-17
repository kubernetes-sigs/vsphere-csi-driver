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

package syncer

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cnstypes "github.com/vmware/govmomi/cns/types"

	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
)

// saveFullSyncState restores the per-vCenter full sync maps and locks after the test.
func saveFullSyncState(t *testing.T) {
	t.Helper()
	deletion, missing, creation, infoDeletion := cnsDeletionMap, pvMissingLabeledMap, cnsCreationMap,
		volumeInfoCrDeletionMap
	volumeOperationsLockMapMu.Lock()
	locks := volumeOperationsLock
	volumeOperationsLockMapMu.Unlock()
	t.Cleanup(func() {
		cnsDeletionMap, pvMissingLabeledMap, cnsCreationMap, volumeInfoCrDeletionMap = deletion, missing,
			creation, infoDeletion
		volumeOperationsLockMapMu.Lock()
		volumeOperationsLock = locks
		volumeOperationsLockMapMu.Unlock()
	})
}

func TestLockVolumeOperations(t *testing.T) {
	host := commontypes.NewFQDN("vc-1.example.com")
	other := commontypes.NewFQDN("vc-2.example.com")

	t.Run("does nothing before full sync state exists", func(t *testing.T) {
		saveFullSyncState(t)
		volumeOperationsLock = nil
		unlock := LockVolumeOperations(host)
		unlock()
	})

	t.Run("takes the lock the syncer holds for the vCenter", func(t *testing.T) {
		saveFullSyncState(t)
		lock := &sync.Mutex{}
		volumeOperationsLock = map[commontypes.FQDN]*sync.Mutex{host: lock}

		unlock := LockVolumeOperations(host)
		assert.False(t, lock.TryLock(), "the vCenter's lock is held")
		otherUnlock := LockVolumeOperations(other)
		otherUnlock()
		unlock()
		assert.True(t, lock.TryLock(), "the lock is released")
		lock.Unlock()
	})

	t.Run("is safe while full sync state is being created", func(t *testing.T) {
		saveFullSyncState(t)
		volumeOperationsLock = nil
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 100; j++ {
					LockVolumeOperations(host)()
				}
			}()
		}
		initFullSyncStateForHost(host)
		initFullSyncStateForHost(other)
		wg.Wait()

		volumeOperationsLockMapMu.RLock()
		lock := volumeOperationsLock[host]
		volumeOperationsLockMapMu.RUnlock()
		require.NotNil(t, lock)
		unlock := LockVolumeOperations(host)
		assert.False(t, lock.TryLock(), "once created, the vCenter's lock is the one taken")
		unlock()
	})
}

// blockingAffinityVolumeManager holds UpdateVolumeMetadata until release is closed.
type blockingAffinityVolumeManager struct {
	*unittestcommon.MockVolumeManager
	entered chan struct{}
	release chan struct{}
	record  func(string)
}

func (m *blockingAffinityVolumeManager) UpdateVolumeMetadata(_ context.Context,
	_ *cnstypes.CnsVolumeMetadataUpdateSpec) error {
	close(m.entered)
	<-m.release
	m.record("update")
	return nil
}

// TestAffinityBackfillAndUnregisterShareLock checks that an unregistration through
// LockVolumeOperations waits for an affinity update in flight, so the update can never
// land after the unregistration.
func TestAffinityBackfillAndUnregisterShareLock(t *testing.T) {
	saveFullSyncState(t)
	vc := commontypes.NewFQDN("vc.example.com")
	volumeOperationsLock = map[commontypes.FQDN]*sync.Mutex{vc: {}}

	var mu sync.Mutex
	var events []string
	record := func(e string) { mu.Lock(); events = append(events, e); mu.Unlock() }
	mgr := &blockingAffinityVolumeManager{
		MockVolumeManager: &unittestcommon.MockVolumeManager{},
		entered:           make(chan struct{}), release: make(chan struct{}), record: record,
	}

	backfillDone := make(chan struct{})
	go func() {
		defer close(backfillDone)
		fullSyncApplyAffinity(context.Background(), backfillSpecs("vol-1"), mgr, vc,
			volumeOperationsLock[vc], livePVs("vol-1"))
	}()
	<-mgr.entered

	unregistered := make(chan struct{})
	go func() {
		defer close(unregistered)
		unlock := LockVolumeOperations(vc)
		record("unregister")
		unlock()
	}()

	select {
	case <-unregistered:
		t.Fatal("the unregistration did not wait for the update in flight")
	case <-time.After(100 * time.Millisecond):
	}
	close(mgr.release)
	<-backfillDone
	<-unregistered
	assert.Equal(t, []string{"update", "unregister"}, events)
}
