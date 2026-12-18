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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cnstypes "github.com/vmware/govmomi/cns/types"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeoperationrequest"
)

// recordingOperationStore returns one stored operation (or NotFound when it is nil) and records every
// StoreRequestDetails call.
type recordingOperationStore struct {
	cnsvolumeoperationrequest.VolumeOperationRequest
	details *cnsvolumeoperationrequest.VolumeOperationRequestDetails
	stored  []*cnsvolumeoperationrequest.VolumeOperationRequestDetails
}

func (s *recordingOperationStore) GetRequestDetails(_ context.Context,
	name string) (*cnsvolumeoperationrequest.VolumeOperationRequestDetails, error) {
	if s.details == nil {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "cnsvolumeoperationrequests"}, name)
	}
	return s.details, nil
}

func (s *recordingOperationStore) StoreRequestDetails(_ context.Context,
	details *cnsvolumeoperationrequest.VolumeOperationRequestDetails) error {
	s.stored = append(s.stored, details)
	return nil
}

func operationWithStatus(status, taskID string) *cnsvolumeoperationrequest.VolumeOperationRequestDetails {
	return &cnsvolumeoperationrequest.VolumeOperationRequestDetails{
		Name:     "expand-file-1234",
		Capacity: 1024,
		OperationDetails: &cnsvolumeoperationrequest.OperationDetails{
			TaskStatus: status,
			TaskID:     taskID,
		},
	}
}

// TestExpandAlreadyAtRequestedSize verifies the reconcile-only path of ExpandVolume for a volume that
// CNS already holds at the requested size. The manager has no vCenter here, so the test also shows that
// no CNS ExtendVolume is attempted.
func TestExpandAlreadyAtRequestedSize(t *testing.T) {
	const volumeID = "file:1234"
	params := &ExpandVolumeExtraParams{AlreadyAtRequestedSize: true}
	newManager := func(store *recordingOperationStore) *defaultManager {
		return &defaultManager{idempotencyHandlingEnabled: true, operationStore: store}
	}

	t.Run("no stored operation: nothing is created", func(t *testing.T) {
		ctx := logger.NewContextWithLogger(context.Background())
		store := &recordingOperationStore{}
		faultType, err := newManager(store).expandVolumeWithImprovedIdempotency(ctx, nil, nil, volumeID, 1024, params, false)
		require.NoError(t, err)
		assert.Empty(t, faultType)
		assert.Empty(t, store.stored)
	})

	t.Run("stale in-progress operation without a task is completed", func(t *testing.T) {
		ctx := logger.NewContextWithLogger(context.Background())
		store := &recordingOperationStore{details: operationWithStatus(taskInvocationStatusInProgress, "")}
		_, err := newManager(store).expandVolumeWithImprovedIdempotency(ctx, nil, nil, volumeID, 1024, params, false)
		require.NoError(t, err)
		require.Len(t, store.stored, 1)
		assert.Equal(t, taskInvocationStatusSuccess, store.stored[0].OperationDetails.TaskStatus)
	})

	t.Run("finished operations are left as they are", func(t *testing.T) {
		for _, status := range []string{taskInvocationStatusSuccess, taskInvocationStatusError} {
			ctx := logger.NewContextWithLogger(context.Background())
			// A smaller recorded capacity makes the Success record skip the "already expanded" shortcut.
			store := &recordingOperationStore{details: operationWithStatus(status, "")}
			_, err := newManager(store).expandVolumeWithImprovedIdempotency(ctx, nil, nil, volumeID, 2048, params, false)
			require.NoError(t, err, status)
			assert.Empty(t, store.stored, status)
		}
	})
}

// TestExpandAlreadyAtRequestedSizeReleasesReservation verifies that reconciling a stale in-progress
// ExpandVolume record releases the quota reservation the record holds. On a Supervisor with the
// stretched-supervisor FSS enabled the record carries QuotaDetails.Reserved, which the storage quota keeps
// counting until the operation reaches a final state. The manager has no vCenter or CNS client here, so
// the test also shows that no CNS ExtendVolume is attempted while the reservation is released.
func TestExpandAlreadyAtRequestedSizeReleasesReservation(t *testing.T) {
	const (
		volumeID = "file:1234"
		sizeMb   = int64(2048)
	)
	// The volume was 1024 Mb, so expanding to 2048 Mb reserved the 1024 Mb difference.
	reservedBytes := 1024 * MbInBytes
	newManager := func(store *recordingOperationStore) *defaultManager {
		return &defaultManager{
			idempotencyHandlingEnabled: true,
			operationStore:             store,
			clusterFlavor:              cnstypes.CnsClusterFlavorWorkload,
		}
	}
	newParams := func(stretchedSupervisorFSS bool) *ExpandVolumeExtraParams {
		return &ExpandVolumeExtraParams{
			AlreadyAtRequestedSize:               true,
			IsPodVMOnStretchSupervisorFSSEnabled: stretchedSupervisorFSS,
			Capacity:                             resource.NewQuantity(1024*MbInBytes, resource.BinarySI),
		}
	}
	newStore := func() *recordingOperationStore {
		record := operationWithStatus(taskInvocationStatusInProgress, "")
		record.QuotaDetails = &cnsvolumeoperationrequest.QuotaDetails{
			Reserved: resource.NewQuantity(reservedBytes, resource.BinarySI),
		}
		return &recordingOperationStore{details: record}
	}

	t.Run("stale in-progress record is completed and its reservation released", func(t *testing.T) {
		ctx := logger.NewContextWithLogger(context.Background())
		store := newStore()
		faultType, err := newManager(store).expandVolumeWithImprovedIdempotency(
			ctx, nil, nil, volumeID, sizeMb, newParams(true), false)
		require.NoError(t, err)
		assert.Empty(t, faultType)
		require.Len(t, store.stored, 1)
		stored := store.stored[0]
		assert.Equal(t, taskInvocationStatusSuccess, stored.OperationDetails.TaskStatus)
		require.NotNil(t, stored.QuotaDetails)
		require.NotNil(t, stored.QuotaDetails.Reserved)
		assert.True(t, stored.QuotaDetails.Reserved.IsZero(),
			"Reserved must be 0 once the operation is Success, got %s", stored.QuotaDetails.Reserved.String())
	})

	// Control: the reservation is only released when the stretched-supervisor FSS is on. This shows the case
	// above passes because of the release logic, and not because Reserved was never set.
	t.Run("reservation is left as it is when the stretched-supervisor FSS is off", func(t *testing.T) {
		ctx := logger.NewContextWithLogger(context.Background())
		store := newStore()
		_, err := newManager(store).expandVolumeWithImprovedIdempotency(
			ctx, nil, nil, volumeID, sizeMb, newParams(false), false)
		require.NoError(t, err)
		require.Len(t, store.stored, 1)
		stored := store.stored[0]
		assert.Equal(t, taskInvocationStatusSuccess, stored.OperationDetails.TaskStatus)
		require.NotNil(t, stored.QuotaDetails)
		require.NotNil(t, stored.QuotaDetails.Reserved)
		assert.Equal(t, reservedBytes, stored.QuotaDetails.Reserved.Value())
	})
}

func TestIsAlreadyAtRequestedSize(t *testing.T) {
	assert.False(t, isAlreadyAtRequestedSize(nil))
	assert.False(t, isAlreadyAtRequestedSize("not params"))
	assert.False(t, isAlreadyAtRequestedSize((*ExpandVolumeExtraParams)(nil)))
	assert.False(t, isAlreadyAtRequestedSize(&ExpandVolumeExtraParams{}))
	assert.True(t, isAlreadyAtRequestedSize(&ExpandVolumeExtraParams{AlreadyAtRequestedSize: true}))
}
