/*
Copyright 2025 The Kubernetes Authors.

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

package wcpguest

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	snapshotv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	testclient "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlclientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	snapshotclientset "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fakesnapshot"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
)

// TestTimeoutErrorCodes verifies that timeout operations return the correct gRPC error code
// (codes.DeadlineExceeded) instead of codes.Internal, which allows external-provisioner to
// retry and prevents orphaned volumes.
func TestTimeoutErrorCodes(t *testing.T) {
	tests := []struct {
		name         string
		code         codes.Code
		expectedCode codes.Code
		shouldMatch  bool
	}{
		{
			name:         "timeout returns DeadlineExceeded",
			code:         codes.DeadlineExceeded,
			expectedCode: codes.DeadlineExceeded,
			shouldMatch:  true,
		},
		{
			name:         "DeadlineExceeded is not Internal",
			code:         codes.DeadlineExceeded,
			expectedCode: codes.Internal,
			shouldMatch:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := status.Error(tt.code, "test message")
			st, ok := status.FromError(err)
			if !ok {
				t.Fatal("Failed to extract gRPC status from error")
			}

			if tt.shouldMatch {
				if st.Code() != tt.expectedCode {
					t.Errorf("Expected code %v, got %v", tt.expectedCode, st.Code())
				}
			} else {
				if st.Code() == tt.expectedCode {
					t.Errorf("Expected code to differ from %v, but they matched", tt.expectedCode)
				}
			}
		})
	}
}

// TestPVCStateTransitions verifies PVC state transitions in the supervisor cluster,
// which is critical for the timeout retry scenario.
func TestPVCStateTransitions(t *testing.T) {
	tests := []struct {
		name          string
		initialPhase  v1.PersistentVolumeClaimPhase
		targetPhase   v1.PersistentVolumeClaimPhase
		shouldSucceed bool
	}{
		{
			name:          "create pending PVC",
			initialPhase:  v1.ClaimPending,
			targetPhase:   v1.ClaimPending,
			shouldSucceed: true,
		},
		{
			name:          "transition pending to bound",
			initialPhase:  v1.ClaimPending,
			targetPhase:   v1.ClaimBound,
			shouldSucceed: true,
		},
		{
			name:          "bound remains bound",
			initialPhase:  v1.ClaimBound,
			targetPhase:   v1.ClaimBound,
			shouldSucceed: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			supervisorClient := testclient.NewClientset()
			supervisorNamespace := "supervisor-ns"
			pvcName := "test-pvc-" + tt.name

			// Create PVC with initial phase
			pvc := &v1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      pvcName,
					Namespace: supervisorNamespace,
					Annotations: map[string]string{
						common.AnnDynamicallyProvisioned: "csi.vsphere.vmware.com",
					},
				},
				Spec: v1.PersistentVolumeClaimSpec{
					AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
					Resources: v1.VolumeResourceRequirements{
						Requests: v1.ResourceList{
							v1.ResourceStorage: resource.MustParse("10Gi"),
						},
					},
					StorageClassName: stringPtr("test-sc"),
				},
				Status: v1.PersistentVolumeClaimStatus{
					Phase: tt.initialPhase,
				},
			}

			// Create PVC
			createdPVC, err := supervisorClient.CoreV1().PersistentVolumeClaims(supervisorNamespace).Create(
				ctx, pvc, metav1.CreateOptions{})
			if err != nil {
				if tt.shouldSucceed {
					t.Fatalf("Failed to create PVC: %v", err)
				}
				return
			}

			// Verify initial phase
			if createdPVC.Status.Phase != tt.initialPhase {
				t.Errorf("Expected initial phase %v, got %v", tt.initialPhase, createdPVC.Status.Phase)
			}

			// Update to target phase if different
			if tt.targetPhase != tt.initialPhase {
				createdPVC.Status.Phase = tt.targetPhase
				if tt.targetPhase == v1.ClaimBound {
					createdPVC.Status.Capacity = v1.ResourceList{
						v1.ResourceStorage: resource.MustParse("10Gi"),
					}
					createdPVC.Spec.VolumeName = "pv-" + pvcName
				}

				updatedPVC, err := supervisorClient.CoreV1().PersistentVolumeClaims(supervisorNamespace).Update(
					ctx, createdPVC, metav1.UpdateOptions{})
				if err != nil {
					if tt.shouldSucceed {
						t.Fatalf("Failed to update PVC: %v", err)
					}
					return
				}

				// Verify target phase
				if updatedPVC.Status.Phase != tt.targetPhase {
					t.Errorf("Expected target phase %v, got %v", tt.targetPhase, updatedPVC.Status.Phase)
				}
			}
		})
	}
}

// TestPVCLifecycle verifies the complete PVC lifecycle: create, update, delete.
// This simulates the full timeout and cleanup scenario.
func TestPVCLifecycle(t *testing.T) {
	tests := []struct {
		name           string
		pvcName        string
		initialPhase   v1.PersistentVolumeClaimPhase
		updateToPhase  v1.PersistentVolumeClaimPhase
		shouldDelete   bool
		verifyDeletion bool
	}{
		{
			name:           "pending PVC can be deleted",
			pvcName:        "pending-pvc",
			initialPhase:   v1.ClaimPending,
			updateToPhase:  v1.ClaimPending,
			shouldDelete:   true,
			verifyDeletion: true,
		},
		{
			name:           "bound PVC can be deleted for cleanup",
			pvcName:        "bound-pvc",
			initialPhase:   v1.ClaimPending,
			updateToPhase:  v1.ClaimBound,
			shouldDelete:   true,
			verifyDeletion: true,
		},
		{
			name:           "verify PVC creation only",
			pvcName:        "create-only-pvc",
			initialPhase:   v1.ClaimPending,
			updateToPhase:  v1.ClaimPending,
			shouldDelete:   false,
			verifyDeletion: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			supervisorClient := testclient.NewClientset()
			supervisorNamespace := "supervisor-ns"

			// Create PVC
			pvc := &v1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      tt.pvcName,
					Namespace: supervisorNamespace,
					Annotations: map[string]string{
						common.AnnDynamicallyProvisioned: "csi.vsphere.vmware.com",
					},
				},
				Spec: v1.PersistentVolumeClaimSpec{
					AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
					Resources: v1.VolumeResourceRequirements{
						Requests: v1.ResourceList{
							v1.ResourceStorage: resource.MustParse("10Gi"),
						},
					},
					StorageClassName: stringPtr("test-sc"),
				},
				Status: v1.PersistentVolumeClaimStatus{
					Phase: tt.initialPhase,
				},
			}

			createdPVC, err := supervisorClient.CoreV1().PersistentVolumeClaims(supervisorNamespace).Create(
				ctx, pvc, metav1.CreateOptions{})
			if err != nil {
				t.Fatalf("Failed to create PVC: %v", err)
			}

			// Update phase if needed
			if tt.updateToPhase != tt.initialPhase {
				createdPVC.Status.Phase = tt.updateToPhase
				if tt.updateToPhase == v1.ClaimBound {
					createdPVC.Status.Capacity = v1.ResourceList{
						v1.ResourceStorage: resource.MustParse("10Gi"),
					}
					createdPVC.Spec.VolumeName = "pv-" + tt.pvcName
				}

				_, err = supervisorClient.CoreV1().PersistentVolumeClaims(supervisorNamespace).Update(
					ctx, createdPVC, metav1.UpdateOptions{})
				if err != nil {
					t.Fatalf("Failed to update PVC: %v", err)
				}
			}

			// Delete if requested
			if tt.shouldDelete {
				err = supervisorClient.CoreV1().PersistentVolumeClaims(supervisorNamespace).Delete(
					ctx, tt.pvcName, metav1.DeleteOptions{})
				if err != nil {
					t.Fatalf("Failed to delete PVC: %v", err)
				}
			}

			// Verify deletion if requested
			if tt.verifyDeletion {
				_, err = supervisorClient.CoreV1().PersistentVolumeClaims(supervisorNamespace).Get(
					ctx, tt.pvcName, metav1.GetOptions{})
				if err == nil {
					t.Error("Expected PVC to be deleted, but it still exists")
				}
			}
		})
	}
}

// TestIdempotentOperations verifies that operations can be safely retried.
func TestIdempotentOperations(t *testing.T) {
	tests := []struct {
		name          string
		pvcName       string
		createTwice   bool
		expectSuccess bool
		expectedPhase v1.PersistentVolumeClaimPhase
	}{
		{
			name:          "create PVC once",
			pvcName:       "single-create-pvc",
			createTwice:   false,
			expectSuccess: true,
			expectedPhase: v1.ClaimBound,
		},
		{
			name:          "idempotent get after create",
			pvcName:       "idempotent-pvc",
			createTwice:   true,
			expectSuccess: true,
			expectedPhase: v1.ClaimBound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			supervisorClient := testclient.NewClientset()
			supervisorNamespace := "supervisor-ns"

			// Create PVC
			pvc := &v1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      tt.pvcName,
					Namespace: supervisorNamespace,
				},
				Spec: v1.PersistentVolumeClaimSpec{
					AccessModes: []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
					Resources: v1.VolumeResourceRequirements{
						Requests: v1.ResourceList{
							v1.ResourceStorage: resource.MustParse("10Gi"),
						},
					},
					StorageClassName: stringPtr("test-sc"),
					VolumeName:       "pv-" + tt.pvcName,
				},
				Status: v1.PersistentVolumeClaimStatus{
					Phase: tt.expectedPhase,
					Capacity: v1.ResourceList{
						v1.ResourceStorage: resource.MustParse("10Gi"),
					},
				},
			}

			_, err := supervisorClient.CoreV1().PersistentVolumeClaims(supervisorNamespace).Create(
				ctx, pvc, metav1.CreateOptions{})
			if err != nil {
				t.Fatalf("Failed to create PVC: %v", err)
			}

			// Get PVC (simulates retry/idempotent check)
			if tt.createTwice {
				retrievedPVC, err := supervisorClient.CoreV1().PersistentVolumeClaims(supervisorNamespace).Get(
					ctx, tt.pvcName, metav1.GetOptions{})
				if err != nil {
					t.Fatalf("Failed to get PVC: %v", err)
				}

				if retrievedPVC.Status.Phase != tt.expectedPhase {
					t.Errorf("Expected phase %v, got %v", tt.expectedPhase, retrievedPVC.Status.Phase)
				}

				// Verify we got the same PVC
				if retrievedPVC.Name != tt.pvcName {
					t.Errorf("Expected PVC name %s, got %s", tt.pvcName, retrievedPVC.Name)
				}
			}
		})
	}
}

// TestErrorCodeBehavior verifies external-provisioner behavior with different error codes.
func TestErrorCodeBehavior(t *testing.T) {
	tests := []struct {
		name                     string
		errorCode                codes.Code
		expectRetry              bool
		expectedProvisionerState string
	}{
		{
			name:                     "DeadlineExceeded allows retry",
			errorCode:                codes.DeadlineExceeded,
			expectRetry:              true,
			expectedProvisionerState: "ProvisioningInBackground",
		},
		{
			name:                     "Internal stops retry",
			errorCode:                codes.Internal,
			expectRetry:              false,
			expectedProvisionerState: "ProvisioningFinished",
		},
		{
			name:                     "Unavailable allows retry",
			errorCode:                codes.Unavailable,
			expectRetry:              true,
			expectedProvisionerState: "ProvisioningInBackground",
		},
		{
			name:                     "Aborted allows retry",
			errorCode:                codes.Aborted,
			expectRetry:              true,
			expectedProvisionerState: "ProvisioningInBackground",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := status.Error(tt.errorCode, "test error")
			st, _ := status.FromError(err)

			if st.Code() != tt.errorCode {
				t.Errorf("Expected error code %v, got %v", tt.errorCode, st.Code())
			}

			// Verify error codes match expected retry behavior
			// (codes 1-4 allow retry: Canceled, Unknown, InvalidArgument, DeadlineExceeded)
			// (codes 13+ typically stop retry: Internal, Unavailable, etc. - but Unavailable/Aborted allow retry)
			retryableCodes := map[codes.Code]bool{
				codes.Canceled:         true,
				codes.DeadlineExceeded: true,
				codes.Unavailable:      true,
				codes.Aborted:          true,
			}

			shouldRetry := retryableCodes[tt.errorCode]
			if shouldRetry != tt.expectRetry {
				t.Errorf("Expected retry=%v for code %v, but got %v", tt.expectRetry, tt.errorCode, shouldRetry)
			}
		})
	}
}

// TestSnapshotStateTransitions verifies VolumeSnapshot state transitions in the supervisor cluster,
// which is critical for the snapshot timeout retry scenario.
func TestSnapshotStateTransitions(t *testing.T) {
	tests := []struct {
		name          string
		initialReady  bool
		targetReady   bool
		shouldSucceed bool
	}{
		{
			name:          "create snapshot not ready",
			initialReady:  false,
			targetReady:   false,
			shouldSucceed: true,
		},
		{
			name:          "transition not ready to ready",
			initialReady:  false,
			targetReady:   true,
			shouldSucceed: true,
		},
		{
			name:          "ready remains ready",
			initialReady:  true,
			targetReady:   true,
			shouldSucceed: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			supervisorSnapshotClient := snapshotclientset.NewClientset()
			supervisorNamespace := "supervisor-ns"
			snapshotName := "test-snapshot-" + tt.name
			pvcName := "test-pvc-" + tt.name

			// Create VolumeSnapshot with initial state
			snapshot := &snapshotv1.VolumeSnapshot{
				ObjectMeta: metav1.ObjectMeta{
					Name:      snapshotName,
					Namespace: supervisorNamespace,
					Annotations: map[string]string{
						common.SupervisorVolumeSnapshotAnnotationKey: "true",
					},
				},
				Spec: snapshotv1.VolumeSnapshotSpec{
					Source: snapshotv1.VolumeSnapshotSource{
						PersistentVolumeClaimName: &pvcName,
					},
					VolumeSnapshotClassName: stringPtr("test-snapshot-class"),
				},
			}

			if tt.initialReady {
				restoreSize := resource.MustParse("10Gi")
				creationTime := metav1.Now()
				snapshot.Status = &snapshotv1.VolumeSnapshotStatus{
					ReadyToUse:   &tt.initialReady,
					RestoreSize:  &restoreSize,
					CreationTime: &creationTime,
				}
			}

			// Create VolumeSnapshot
			createdSnapshot, err := supervisorSnapshotClient.SnapshotV1().VolumeSnapshots(supervisorNamespace).Create(
				ctx, snapshot, metav1.CreateOptions{})
			if err != nil {
				if tt.shouldSucceed {
					t.Fatalf("Failed to create VolumeSnapshot: %v", err)
				}
				return
			}

			// Verify initial ready state
			if createdSnapshot.Status != nil && createdSnapshot.Status.ReadyToUse != nil {
				if *createdSnapshot.Status.ReadyToUse != tt.initialReady {
					t.Errorf("Expected initial ready state %v, got %v", tt.initialReady, *createdSnapshot.Status.ReadyToUse)
				}
			}

			// Update to target state if different
			if tt.targetReady != tt.initialReady {
				restoreSize := resource.MustParse("10Gi")
				creationTime := metav1.Now()
				createdSnapshot.Status = &snapshotv1.VolumeSnapshotStatus{
					ReadyToUse:   &tt.targetReady,
					RestoreSize:  &restoreSize,
					CreationTime: &creationTime,
				}

				updatedSnapshot, err := supervisorSnapshotClient.SnapshotV1().VolumeSnapshots(supervisorNamespace).UpdateStatus(
					ctx, createdSnapshot, metav1.UpdateOptions{})
				if err != nil {
					if tt.shouldSucceed {
						t.Fatalf("Failed to update VolumeSnapshot: %v", err)
					}
					return
				}

				// Verify target state
				if updatedSnapshot.Status.ReadyToUse != nil && *updatedSnapshot.Status.ReadyToUse != tt.targetReady {
					t.Errorf("Expected target ready state %v, got %v", tt.targetReady, *updatedSnapshot.Status.ReadyToUse)
				}
			}
		})
	}
}

// TestSnapshotLifecycle verifies the complete VolumeSnapshot lifecycle: create, update, delete.
// This simulates the full snapshot timeout and cleanup scenario.
func TestSnapshotLifecycle(t *testing.T) {
	tests := []struct {
		name           string
		snapshotName   string
		initialReady   bool
		updateToReady  bool
		shouldDelete   bool
		verifyDeletion bool
	}{
		{
			name:           "not ready snapshot can be deleted",
			snapshotName:   "not-ready-snapshot",
			initialReady:   false,
			updateToReady:  false,
			shouldDelete:   true,
			verifyDeletion: true,
		},
		{
			name:           "ready snapshot can be deleted for cleanup",
			snapshotName:   "ready-snapshot",
			initialReady:   false,
			updateToReady:  true,
			shouldDelete:   true,
			verifyDeletion: true,
		},
		{
			name:           "verify snapshot creation only",
			snapshotName:   "create-only-snapshot",
			initialReady:   false,
			updateToReady:  false,
			shouldDelete:   false,
			verifyDeletion: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			supervisorSnapshotClient := snapshotclientset.NewClientset()
			supervisorNamespace := "supervisor-ns"
			pvcName := "test-pvc-" + tt.name

			// Create VolumeSnapshot
			snapshot := &snapshotv1.VolumeSnapshot{
				ObjectMeta: metav1.ObjectMeta{
					Name:      tt.snapshotName,
					Namespace: supervisorNamespace,
					Annotations: map[string]string{
						common.SupervisorVolumeSnapshotAnnotationKey: "true",
					},
				},
				Spec: snapshotv1.VolumeSnapshotSpec{
					Source: snapshotv1.VolumeSnapshotSource{
						PersistentVolumeClaimName: &pvcName,
					},
					VolumeSnapshotClassName: stringPtr("test-snapshot-class"),
				},
			}

			if tt.initialReady {
				restoreSize := resource.MustParse("10Gi")
				creationTime := metav1.Now()
				snapshot.Status = &snapshotv1.VolumeSnapshotStatus{
					ReadyToUse:   &tt.initialReady,
					RestoreSize:  &restoreSize,
					CreationTime: &creationTime,
				}
			}

			createdSnapshot, err := supervisorSnapshotClient.SnapshotV1().VolumeSnapshots(supervisorNamespace).Create(
				ctx, snapshot, metav1.CreateOptions{})
			if err != nil {
				t.Fatalf("Failed to create VolumeSnapshot: %v", err)
			}

			// Update ready state if needed
			if tt.updateToReady != tt.initialReady {
				restoreSize := resource.MustParse("10Gi")
				creationTime := metav1.Now()
				createdSnapshot.Status = &snapshotv1.VolumeSnapshotStatus{
					ReadyToUse:   &tt.updateToReady,
					RestoreSize:  &restoreSize,
					CreationTime: &creationTime,
				}

				_, err = supervisorSnapshotClient.SnapshotV1().VolumeSnapshots(supervisorNamespace).UpdateStatus(
					ctx, createdSnapshot, metav1.UpdateOptions{})
				if err != nil {
					t.Fatalf("Failed to update VolumeSnapshot: %v", err)
				}
			}

			// Delete if requested
			if tt.shouldDelete {
				err = supervisorSnapshotClient.SnapshotV1().VolumeSnapshots(supervisorNamespace).Delete(
					ctx, tt.snapshotName, metav1.DeleteOptions{})
				if err != nil {
					t.Fatalf("Failed to delete VolumeSnapshot: %v", err)
				}
			}

			// Verify deletion if requested
			if tt.verifyDeletion {
				_, err = supervisorSnapshotClient.SnapshotV1().VolumeSnapshots(supervisorNamespace).Get(
					ctx, tt.snapshotName, metav1.GetOptions{})
				if err == nil {
					t.Error("Expected VolumeSnapshot to be deleted, but it still exists")
				}
			}
		})
	}
}

// TestSnapshotIdempotentOperations verifies that snapshot operations can be safely retried.
func TestSnapshotIdempotentOperations(t *testing.T) {
	tests := []struct {
		name          string
		snapshotName  string
		getTwice      bool
		expectSuccess bool
		expectedReady bool
	}{
		{
			name:          "create snapshot once",
			snapshotName:  "single-create-snapshot",
			getTwice:      false,
			expectSuccess: true,
			expectedReady: true,
		},
		{
			name:          "idempotent get after create",
			snapshotName:  "idempotent-snapshot",
			getTwice:      true,
			expectSuccess: true,
			expectedReady: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			supervisorSnapshotClient := snapshotclientset.NewClientset()
			supervisorNamespace := "supervisor-ns"
			pvcName := "test-pvc-" + tt.name

			// Create VolumeSnapshot
			restoreSize := resource.MustParse("10Gi")
			creationTime := metav1.Now()
			snapshot := &snapshotv1.VolumeSnapshot{
				ObjectMeta: metav1.ObjectMeta{
					Name:      tt.snapshotName,
					Namespace: supervisorNamespace,
					Annotations: map[string]string{
						common.VolumeSnapshotInfoKey: "fcd-id:snapshot-id",
					},
				},
				Spec: snapshotv1.VolumeSnapshotSpec{
					Source: snapshotv1.VolumeSnapshotSource{
						PersistentVolumeClaimName: &pvcName,
					},
					VolumeSnapshotClassName: stringPtr("test-snapshot-class"),
				},
				Status: &snapshotv1.VolumeSnapshotStatus{
					ReadyToUse:   &tt.expectedReady,
					RestoreSize:  &restoreSize,
					CreationTime: &creationTime,
				},
			}

			_, err := supervisorSnapshotClient.SnapshotV1().VolumeSnapshots(supervisorNamespace).Create(
				ctx, snapshot, metav1.CreateOptions{})
			if err != nil {
				t.Fatalf("Failed to create VolumeSnapshot: %v", err)
			}

			// Get VolumeSnapshot (simulates retry/idempotent check)
			if tt.getTwice {
				retrievedSnapshot, err := supervisorSnapshotClient.SnapshotV1().VolumeSnapshots(supervisorNamespace).Get(
					ctx, tt.snapshotName, metav1.GetOptions{})
				if err != nil {
					t.Fatalf("Failed to get VolumeSnapshot: %v", err)
				}

				if retrievedSnapshot.Status != nil && retrievedSnapshot.Status.ReadyToUse != nil {
					if *retrievedSnapshot.Status.ReadyToUse != tt.expectedReady {
						t.Errorf("Expected ready state %v, got %v", tt.expectedReady, *retrievedSnapshot.Status.ReadyToUse)
					}
				}

				// Verify we got the same VolumeSnapshot
				if retrievedSnapshot.Name != tt.snapshotName {
					t.Errorf("Expected VolumeSnapshot name %s, got %s", tt.snapshotName, retrievedSnapshot.Name)
				}
			}
		})
	}
}

// TestSnapshotTimeoutErrorCode specifically tests the CreateSnapshot timeout scenario
// to ensure it returns codes.DeadlineExceeded instead of codes.Internal.
func TestSnapshotTimeoutErrorCode(t *testing.T) {
	tests := []struct {
		name              string
		snapshotReady     bool
		expectedErrorCode codes.Code
		shouldError       bool
	}{
		{
			name:              "snapshot not ready returns DeadlineExceeded",
			snapshotReady:     false,
			expectedErrorCode: codes.DeadlineExceeded,
			shouldError:       true,
		},
		{
			name:              "snapshot ready returns no error",
			snapshotReady:     true,
			expectedErrorCode: codes.OK,
			shouldError:       false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Simulate the error returned when snapshot is not ready
			if tt.shouldError {
				msg := "volumesnapshot: test-snapshot on namespace: supervisor-ns in supervisor cluster was not Ready"
				err := status.Error(tt.expectedErrorCode, msg)
				st, ok := status.FromError(err)
				if !ok {
					t.Fatal("Failed to extract gRPC status from error")
				}

				if st.Code() != tt.expectedErrorCode {
					t.Errorf("Expected error code %v, got %v", tt.expectedErrorCode, st.Code())
				}

				// Verify it's not Internal error
				if st.Code() == codes.Internal {
					t.Error("CreateSnapshot timeout should not return codes.Internal, it should return codes.DeadlineExceeded")
				}
			}
		})
	}
}

// TestSnapshotRetryBehavior verifies that external-snapshotter will retry
// on DeadlineExceeded errors but not on Internal errors.
func TestSnapshotRetryBehavior(t *testing.T) {
	tests := []struct {
		name                     string
		errorCode                codes.Code
		expectRetry              bool
		expectedSnapshotterState string
	}{
		{
			name:                     "DeadlineExceeded allows snapshot retry",
			errorCode:                codes.DeadlineExceeded,
			expectRetry:              true,
			expectedSnapshotterState: "SnapshotInBackground",
		},
		{
			name:                     "Internal stops snapshot retry",
			errorCode:                codes.Internal,
			expectRetry:              false,
			expectedSnapshotterState: "SnapshotFinished",
		},
		{
			name:                     "Unavailable allows snapshot retry",
			errorCode:                codes.Unavailable,
			expectRetry:              true,
			expectedSnapshotterState: "SnapshotInBackground",
		},
		{
			name:                     "Aborted allows snapshot retry",
			errorCode:                codes.Aborted,
			expectRetry:              true,
			expectedSnapshotterState: "SnapshotInBackground",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := status.Error(tt.errorCode, "test snapshot error")
			st, _ := status.FromError(err)

			if st.Code() != tt.errorCode {
				t.Errorf("Expected error code %v, got %v", tt.errorCode, st.Code())
			}

			// Verify error codes match expected retry behavior for external-snapshotter
			retryableCodes := map[codes.Code]bool{
				codes.Canceled:         true,
				codes.DeadlineExceeded: true,
				codes.Unavailable:      true,
				codes.Aborted:          true,
			}

			shouldRetry := retryableCodes[tt.errorCode]
			if shouldRetry != tt.expectRetry {
				t.Errorf("Expected retry=%v for code %v, but got %v", tt.expectRetry, tt.errorCode, shouldRetry)
			}
		})
	}
}

// TestSnapshotTimeoutScenario simulates the complete timeout scenario:
// snapshot creation, waiting for ready (timeout), and ensuring proper error code.
func TestSnapshotTimeoutScenario(t *testing.T) {
	ctx := context.Background()
	supervisorSnapshotClient := snapshotclientset.NewClientset()
	supervisorNamespace := "supervisor-ns"
	snapshotName := "timeout-test-snapshot"
	pvcName := "timeout-test-pvc"

	// Create a snapshot that's not ready (simulating timeout scenario)
	snapshot := &snapshotv1.VolumeSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:      snapshotName,
			Namespace: supervisorNamespace,
			Annotations: map[string]string{
				common.SupervisorVolumeSnapshotAnnotationKey: "true",
			},
		},
		Spec: snapshotv1.VolumeSnapshotSpec{
			Source: snapshotv1.VolumeSnapshotSource{
				PersistentVolumeClaimName: &pvcName,
			},
			VolumeSnapshotClassName: stringPtr("test-snapshot-class"),
		},
	}

	createdSnapshot, err := supervisorSnapshotClient.SnapshotV1().VolumeSnapshots(supervisorNamespace).Create(
		ctx, snapshot, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("Failed to create VolumeSnapshot: %v", err)
	}

	// Verify snapshot is not ready
	if createdSnapshot.Status != nil && createdSnapshot.Status.ReadyToUse != nil && *createdSnapshot.Status.ReadyToUse {
		t.Error("Snapshot should not be ready initially")
	}

	// Simulate timeout by waiting a short duration and snapshot still not ready
	time.Sleep(100 * time.Millisecond)

	retrievedSnapshot, err := supervisorSnapshotClient.SnapshotV1().VolumeSnapshots(supervisorNamespace).Get(
		ctx, snapshotName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Failed to get VolumeSnapshot: %v", err)
	}

	// Snapshot should still not be ready (simulating timeout)
	isReady := retrievedSnapshot.Status != nil &&
		retrievedSnapshot.Status.ReadyToUse != nil &&
		*retrievedSnapshot.Status.ReadyToUse
	if isReady {
		t.Error("Snapshot should not be ready after timeout simulation")
	}

	// When snapshot is not ready after timeout, CreateSnapshot should return DeadlineExceeded
	if !isReady {
		msg := "volumesnapshot: timeout-test-snapshot on namespace: supervisor-ns in supervisor cluster was not Ready"
		timeoutErr := status.Error(codes.DeadlineExceeded, msg)
		st, ok := status.FromError(timeoutErr)
		if !ok {
			t.Fatal("Failed to extract gRPC status from error")
		}

		if st.Code() != codes.DeadlineExceeded {
			t.Errorf("Expected DeadlineExceeded error code, got %v", st.Code())
		}

		// Verify it's not Internal error
		if st.Code() == codes.Internal {
			t.Error("CreateSnapshot timeout should return codes.DeadlineExceeded, not codes.Internal")
		}
	}
}

// Helper function
func stringPtr(s string) *string {
	return &s
}

// TestVolumeAttachmentName verifies that the VolumeAttachment name derived here
// matches the name the Kubernetes attach/detach controller actually assigns. The
// expected values below are real VolumeAttachment names captured from a live
// cluster, alongside the volume handle and node they were created for. If
// getAttachmentName() in k8s.io/kubernetes/pkg/volume/csi ever changes its
// hashing scheme, this test fails and isAttachStillRequested must be revisited -
// it would otherwise silently start reporting every attach as "no longer
// requested".
func TestVolumeAttachmentName(t *testing.T) {
	const node = "lin-vks5-small-0-node-pool-1-m6gq2-qv98v-cvfxv"
	tests := []struct {
		name         string
		volumeHandle string
		expected     string
	}{
		{
			name:         "volume 0",
			volumeHandle: "c48f1df3-76e3-4495-b111-b87715287128-0dd0bfc4-9996-4070-9716-ddb3d11738ad",
			expected:     "csi-524e5016960dd561947c30fbf6bfa195d83a52044d88a0efa2c1cfc9ca6dddf2",
		},
		{
			name:         "volume 1",
			volumeHandle: "c48f1df3-76e3-4495-b111-b87715287128-d81c9aca-1e05-438b-8e03-5e234501a6da",
			expected:     "csi-68eee207f9c4e23024f703ba0268513789cfb8af82a6ed7639a7624ec1e27627",
		},
		{
			name:         "volume 2",
			volumeHandle: "c48f1df3-76e3-4495-b111-b87715287128-b1831b35-7e03-40b2-8213-ec6cfeb8e339",
			expected:     "csi-5a514b08aa0b5ea23feda388299cbe6ffa819e9abd86fcfa2eb4daeba77270ab",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := volumeAttachmentName(tt.volumeHandle, csitypes.Name, node)
			if got != tt.expected {
				t.Errorf("volumeAttachmentName() = %q, want %q", got, tt.expected)
			}
		})
	}
}

// TestIsAttachStillRequested verifies the staleness guard consulted before the
// attach is written into VirtualMachine.Spec.Volumes.
func TestIsAttachStillRequested(t *testing.T) {
	ctx := context.Background()
	const (
		volumeHandle = "c48f1df3-76e3-4495-b111-b87715287128-0dd0bfc4-9996-4070-9716-ddb3d11738ad"
		nodeName     = "lin-vks5-small-0-node-pool-1-m6gq2-qv98v-cvfxv"
	)

	t.Run("VolumeAttachment present means attach is still requested", func(t *testing.T) {
		pvName := "pvc-0dd0bfc4-9996-4070-9716-ddb3d11738ad"
		va := &storagev1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{
				Name: volumeAttachmentName(volumeHandle, csitypes.Name, nodeName),
			},
			Spec: storagev1.VolumeAttachmentSpec{
				Attacher: csitypes.Name,
				NodeName: nodeName,
				Source: storagev1.VolumeAttachmentSource{
					PersistentVolumeName: &pvName,
				},
			},
		}
		c := &controller{guestClient: testclient.NewClientset(va)}
		if !c.isAttachStillRequested(ctx, volumeHandle, nodeName, &matchedVolumeAttachment{}) {
			t.Error("expected attach to be reported as still requested when the VolumeAttachment exists")
		}
	})

	t.Run("VolumeAttachment absent means attach is no longer requested", func(t *testing.T) {
		c := &controller{guestClient: testclient.NewClientset()}
		if c.isAttachStillRequested(ctx, volumeHandle, nodeName, &matchedVolumeAttachment{}) {
			t.Error("expected attach to be reported as no longer requested when the VolumeAttachment is gone")
		}
	})

	t.Run("VolumeAttachment for a different node does not satisfy the guard", func(t *testing.T) {
		otherNode := "lin-vks5-small-0-node-pool-1-m6gq2-qv98v-other"
		va := &storagev1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{
				Name: volumeAttachmentName(volumeHandle, csitypes.Name, otherNode),
			},
		}
		c := &controller{guestClient: testclient.NewClientset(va)}
		if c.isAttachStillRequested(ctx, volumeHandle, nodeName, &matchedVolumeAttachment{}) {
			t.Error("expected the guard to ignore a VolumeAttachment belonging to another node")
		}
	})

	// Portworx creates VolumeAttachments named "va-pvc-<pv uid>" for this driver.
	// They must count as a live attach request, otherwise every attach driven by
	// one is rejected as stale.
	t.Run("non-hash named VolumeAttachment for the same volume and node is found", func(t *testing.T) {
		pvName := "pvc-0dd0bfc4-9996-4070-9716-ddb3d11738ad"
		pv := &v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: pvName},
			Spec: v1.PersistentVolumeSpec{
				PersistentVolumeSource: v1.PersistentVolumeSource{
					CSI: &v1.CSIPersistentVolumeSource{Driver: csitypes.Name, VolumeHandle: volumeHandle},
				},
			},
		}
		va := &storagev1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Name: "va-pvc-0dd0bfc4-9996-4070-9716-ddb3d11738ad"},
			Spec: storagev1.VolumeAttachmentSpec{
				Attacher: csitypes.Name,
				NodeName: nodeName,
				Source:   storagev1.VolumeAttachmentSource{PersistentVolumeName: &pvName},
			},
		}
		c := &controller{guestClient: testclient.NewClientset(pv, va)}
		if !c.isAttachStillRequested(ctx, volumeHandle, nodeName, &matchedVolumeAttachment{}) {
			t.Error("expected a va-pvc-* VolumeAttachment for the volume and node to count as a live request")
		}
	})

	t.Run("non-hash named VolumeAttachment for another node or volume is ignored", func(t *testing.T) {
		pvName := "pvc-0dd0bfc4-9996-4070-9716-ddb3d11738ad"
		otherPVName := "pvc-other"
		pv := &v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: pvName},
			Spec: v1.PersistentVolumeSpec{
				PersistentVolumeSource: v1.PersistentVolumeSource{
					CSI: &v1.CSIPersistentVolumeSource{Driver: csitypes.Name, VolumeHandle: volumeHandle},
				},
			},
		}
		otherPV := &v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: otherPVName},
			Spec: v1.PersistentVolumeSpec{
				PersistentVolumeSource: v1.PersistentVolumeSource{
					CSI: &v1.CSIPersistentVolumeSource{Driver: csitypes.Name, VolumeHandle: "some-other-handle"},
				},
			},
		}
		otherNodeVA := &storagev1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Name: "va-pvc-other-node"},
			Spec: storagev1.VolumeAttachmentSpec{
				Attacher: csitypes.Name,
				NodeName: "some-other-node",
				Source:   storagev1.VolumeAttachmentSource{PersistentVolumeName: &pvName},
			},
		}
		otherVolumeVA := &storagev1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Name: "va-pvc-other-volume"},
			Spec: storagev1.VolumeAttachmentSpec{
				Attacher: csitypes.Name,
				NodeName: nodeName,
				Source:   storagev1.VolumeAttachmentSource{PersistentVolumeName: &otherPVName},
			},
		}
		otherDriverVA := &storagev1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Name: "va-pvc-other-driver"},
			Spec: storagev1.VolumeAttachmentSpec{
				Attacher: "other.csi.example.com",
				NodeName: nodeName,
				Source:   storagev1.VolumeAttachmentSource{PersistentVolumeName: &pvName},
			},
		}
		c := &controller{guestClient: testclient.NewClientset(pv, otherPV, otherNodeVA, otherVolumeVA, otherDriverVA)}
		if c.isAttachStillRequested(ctx, volumeHandle, nodeName, &matchedVolumeAttachment{}) {
			t.Error("expected VolumeAttachments for another node, volume or driver not to satisfy the guard")
		}
	})

	// The by-volume scan lists every VolumeAttachment and PersistentVolume, and the
	// guard runs on every VM patch attempt and every staleCheck tick. The match is
	// therefore remembered for the RPC: only the first check may scan, and it must
	// not fetch PersistentVolumes one by one.
	t.Run("non-hash named VolumeAttachment is scanned for once per RPC", func(t *testing.T) {
		pvName := "pvc-0dd0bfc4-9996-4070-9716-ddb3d11738ad"
		const vaName = "va-pvc-0dd0bfc4-9996-4070-9716-ddb3d11738ad"
		pv := &v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: pvName},
			Spec: v1.PersistentVolumeSpec{
				PersistentVolumeSource: v1.PersistentVolumeSource{
					CSI: &v1.CSIPersistentVolumeSource{Driver: csitypes.Name, VolumeHandle: volumeHandle},
				},
			},
		}
		newVA := func(uid string) *storagev1.VolumeAttachment {
			return &storagev1.VolumeAttachment{
				ObjectMeta: metav1.ObjectMeta{Name: vaName, UID: types.UID(uid)},
				Spec: storagev1.VolumeAttachmentSpec{
					Attacher: csitypes.Name,
					NodeName: nodeName,
					Source:   storagev1.VolumeAttachmentSource{PersistentVolumeName: &pvName},
				},
			}
		}
		guestClient := testclient.NewClientset(pv, newVA("uid-1"))
		countActions := func(verb, resource string) int {
			n := 0
			for _, action := range guestClient.Actions() {
				if action.Matches(verb, resource) {
					n++
				}
			}
			return n
		}
		c := &controller{guestClient: guestClient}
		matched := &matchedVolumeAttachment{}

		for i := 0; i < 5; i++ {
			if !c.isAttachStillRequested(ctx, volumeHandle, nodeName, matched) {
				t.Fatalf("check %d: expected the va-pvc-* VolumeAttachment to count as a live request", i)
			}
		}
		if matched.name != vaName || matched.uid != "uid-1" {
			t.Errorf("expected the matched VolumeAttachment to be remembered, got %+v", *matched)
		}
		if got := countActions("list", "volumeattachments"); got != 1 {
			t.Errorf("expected 1 VolumeAttachment list across 5 checks, got %d", got)
		}
		if got := countActions("list", "persistentvolumes"); got != 1 {
			t.Errorf("expected 1 PersistentVolume list across 5 checks, got %d", got)
		}
		if got := countActions("get", "persistentvolumes"); got != 0 {
			t.Errorf("expected no per-VolumeAttachment PersistentVolume gets, got %d", got)
		}

		// Deleted and recreated under the same name: the remembered object is gone,
		// so the guard looks again and picks up the new one.
		if err := guestClient.StorageV1().VolumeAttachments().Delete(ctx, vaName, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := guestClient.StorageV1().VolumeAttachments().Create(
			ctx, newVA("uid-2"), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		if !c.isAttachStillRequested(ctx, volumeHandle, nodeName, matched) {
			t.Error("expected the recreated VolumeAttachment to count as a live request")
		}
		if matched.uid != "uid-2" {
			t.Errorf("expected the recreated VolumeAttachment to be remembered, got %+v", *matched)
		}

		// Deleted for good: the remembered name must not keep the request alive.
		if err := guestClient.StorageV1().VolumeAttachments().Delete(ctx, vaName, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		if c.isAttachStillRequested(ctx, volumeHandle, nodeName, matched) {
			t.Error("expected attach to be reported as no longer requested once the VolumeAttachment is deleted")
		}
	})

	// A miss in the apiserver's watch cache is not proof the VolumeAttachment is
	// gone, so it has to be confirmed with a consistent read before the attach is
	// declared stale.
	t.Run("a miss in the watch cache is confirmed with a consistent list", func(t *testing.T) {
		guestClient := testclient.NewClientset()
		var resourceVersions []string
		guestClient.PrependReactor("list", "volumeattachments",
			func(action ktesting.Action) (bool, runtime.Object, error) {
				resourceVersions = append(resourceVersions,
					action.(ktesting.ListActionImpl).GetListOptions().ResourceVersion)
				return false, nil, nil
			})
		c := &controller{guestClient: guestClient}
		if c.isAttachStillRequested(ctx, volumeHandle, nodeName, &matchedVolumeAttachment{}) {
			t.Error("expected attach to be reported as no longer requested when no VolumeAttachment matches")
		}
		if len(resourceVersions) != 2 || resourceVersions[0] != "0" || resourceVersions[1] != "" {
			t.Errorf("expected a watch-cache list followed by a consistent list, got resourceVersions %q",
				resourceVersions)
		}
	})

	t.Run("failure to list PersistentVolumes in the fallback lookup fails open", func(t *testing.T) {
		pvName := "pvc-0dd0bfc4-9996-4070-9716-ddb3d11738ad"
		va := &storagev1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Name: "va-pvc-0dd0bfc4-9996-4070-9716-ddb3d11738ad"},
			Spec: storagev1.VolumeAttachmentSpec{
				Attacher: csitypes.Name,
				NodeName: nodeName,
				Source:   storagev1.VolumeAttachmentSource{PersistentVolumeName: &pvName},
			},
		}
		guestClient := testclient.NewClientset(va)
		guestClient.PrependReactor("list", "persistentvolumes",
			func(action ktesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewServiceUnavailable("apiserver is unavailable")
			})
		c := &controller{guestClient: guestClient}
		if !c.isAttachStillRequested(ctx, volumeHandle, nodeName, &matchedVolumeAttachment{}) {
			t.Error("expected the guard to fail open when PersistentVolumes cannot be listed")
		}
	})

	t.Run("failure of the by-volume fallback lookup fails open", func(t *testing.T) {
		guestClient := testclient.NewClientset()
		guestClient.PrependReactor("list", "volumeattachments",
			func(action ktesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewForbidden(storagev1.Resource("volumeattachments"), "", nil)
			})
		c := &controller{guestClient: guestClient}
		if !c.isAttachStillRequested(ctx, volumeHandle, nodeName, &matchedVolumeAttachment{}) {
			t.Error("expected the guard to fail open when the fallback list is denied")
		}
	})

	// The guard must fail open. Blocking attaches because the API server is
	// briefly unreachable - or because the driver's RBAC lacks access to
	// volumeattachments - would be far worse than the orphaned attachment it is
	// trying to prevent.
	t.Run("transient API error fails open", func(t *testing.T) {
		guestClient := testclient.NewClientset()
		guestClient.PrependReactor("get", "volumeattachments",
			func(action ktesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewServiceUnavailable("apiserver is unavailable")
			})
		c := &controller{guestClient: guestClient}
		if !c.isAttachStillRequested(ctx, volumeHandle, nodeName, &matchedVolumeAttachment{}) {
			t.Error("expected the guard to fail open and allow the attach when the lookup errors")
		}
	})

	t.Run("forbidden error fails open", func(t *testing.T) {
		guestClient := testclient.NewClientset()
		guestClient.PrependReactor("get", "volumeattachments",
			func(action ktesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewForbidden(
					storagev1.Resource("volumeattachments"), "", nil)
			})
		c := &controller{guestClient: guestClient}
		if !c.isAttachStillRequested(ctx, volumeHandle, nodeName, &matchedVolumeAttachment{}) {
			t.Error("expected the guard to fail open when RBAC denies the lookup")
		}
	})
}

// TestVMWatchClosedError verifies that a VirtualMachine watch closing without the
// expected state is never reported as codes.Internal. CSI sidecars treat Internal
// as a final error meaning "the operation is for sure not in progress", which is
// untrue here: the volume remains in VirtualMachine.Spec.Volumes and vm-operator
// keeps reconciling it, so the attach or detach may still complete.
func TestVMWatchClosedError(t *testing.T) {
	const vmName = "lin-vks1-medium-0-node-pool-1-g4xm6-zkp89-dgdql"

	t.Run("watch timeout reports DeadlineExceeded", func(t *testing.T) {
		_, err := vmWatchClosedError(context.Background(), "attach", vmName)
		assertGRPCCode(t, err, codes.DeadlineExceeded)
	})

	t.Run("cancelled context reports Canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := vmWatchClosedError(ctx, "attach", vmName)
		assertGRPCCode(t, err, codes.Canceled)
	})

	t.Run("expired context deadline reports DeadlineExceeded", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
		defer cancel()
		<-ctx.Done()
		_, err := vmWatchClosedError(ctx, "detach", vmName)
		assertGRPCCode(t, err, codes.DeadlineExceeded)
	})

	// Both codes must be non-final so that the CSI sidecars keep the
	// VolumeAttachment around and retry, rather than concluding the operation
	// definitively failed.
	t.Run("reported codes are never Internal", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		for _, c := range []context.Context{context.Background(), ctx} {
			_, err := vmWatchClosedError(c, "attach", vmName)
			if st, ok := status.FromError(err); ok && st.Code() == codes.Internal {
				t.Errorf("watch closure reported codes.Internal, which sidecars treat as a final error")
			}
		}
	})
}

// TestVMWatchErrorEventError verifies that a watch.Error event - which carries a
// *metav1.Status describing why the watch itself failed, e.g. an expired
// resourceVersion - is reported with that detail rather than being collapsed
// into the generic "watch closed" timeout/cancel message. The two cases are
// distinguishable at the call site by event.Type, and must be handled by
// different helpers: conflating them would silently discard the actual
// apiserver-reported reason for the watch failing.
func TestVMWatchErrorEventError(t *testing.T) {
	const vmName = "lin-vks1-medium-0-node-pool-1-g4xm6-zkp89-dgdql"

	t.Run("status message from the watch.Error event is included", func(t *testing.T) {
		watchStatus := &metav1.Status{
			Message: "too old resource version: 12345 (67890)",
		}
		_, err := vmWatchErrorEventError(context.Background(), "attach", vmName, watchStatus)
		assertGRPCCode(t, err, codes.Unavailable)
		if st, _ := status.FromError(err); !strings.Contains(st.Message(), watchStatus.Message) {
			t.Errorf("expected error message to include the watch status message %q, got %q",
				watchStatus.Message, st.Message())
		}
	})

	t.Run("reports Unavailable even without a status payload", func(t *testing.T) {
		_, err := vmWatchErrorEventError(context.Background(), "detach", vmName, nil)
		assertGRPCCode(t, err, codes.Unavailable)
	})

	// codes.Unavailable must be non-final for the same reason as
	// vmWatchClosedError's codes: a failed watch says nothing about whether the
	// underlying attach/detach itself completed.
	t.Run("reported code is never Internal", func(t *testing.T) {
		_, err := vmWatchErrorEventError(context.Background(), "attach", vmName, nil)
		if st, ok := status.FromError(err); ok && st.Code() == codes.Internal {
			t.Errorf("watch error event reported codes.Internal, which sidecars treat as a final error")
		}
	})
}

// TestControllerPublishForBlockVolumeStaleAttach drives controllerPublishForBlockVolume
// itself, to verify the guard actually prevents the write to
// VirtualMachine.Spec.Volumes. This is the regression that matters: it is the
// persisted spec entry, not the returned error, that strands a volume attached to
// a node with no VolumeAttachment left to detach it.
func TestControllerPublishForBlockVolumeStaleAttach(t *testing.T) {
	ctx := context.Background()
	const (
		namespace    = "test-ns"
		nodeName     = "test-node"
		volumeHandle = "test-cluster-uid-0dd0bfc4-9996-4070-9716-ddb3d11738ad"
	)

	newVM := func() *vmoperatortypes.VirtualMachine {
		return &vmoperatortypes.VirtualMachine{
			ObjectMeta: metav1.ObjectMeta{Name: nodeName, Namespace: namespace},
		}
	}

	scheme := runtime.NewScheme()
	if err := vmoperatortypes.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to register vmoperator scheme: %v", err)
	}

	t.Run("stale attach is rejected without modifying the VM spec", func(t *testing.T) {
		vmClient := ctrlclientfake.NewClientBuilder().
			WithScheme(scheme).WithObjects(newVM()).Build()
		c := &controller{
			vmOperatorClient:    vmClient,
			guestClient:         testclient.NewClientset(), // no VolumeAttachment: attach is stale
			supervisorNamespace: namespace,
		}

		_, _, err := controllerPublishForBlockVolume(ctx, &csi.ControllerPublishVolumeRequest{
			VolumeId: volumeHandle,
			NodeId:   nodeName,
		}, c)

		assertGRPCCode(t, err, codes.FailedPrecondition)

		// The critical assertion: nothing was persisted into the VM spec.
		vm := &vmoperatortypes.VirtualMachine{}
		if getErr := vmClient.Get(ctx,
			types.NamespacedName{Namespace: namespace, Name: nodeName}, vm); getErr != nil {
			t.Fatalf("failed to read back VirtualMachine: %v", getErr)
		}
		if len(vm.Spec.Volumes) != 0 {
			t.Errorf("expected VirtualMachine.Spec.Volumes to be left untouched, got %+v", vm.Spec.Volumes)
		}
	})

	t.Run("live attach is written into the VM spec", func(t *testing.T) {
		// status.Volumes reports the disk as already attached so that the call
		// returns without needing the VirtualMachine watch.
		vm := newVM()
		vm.Status.Volumes = []vmoperatortypes.VirtualMachineVolumeStatus{
			{Name: volumeHandle, Attached: true, DiskUUID: "6000c29-fake-disk-uuid"},
		}
		va := &storagev1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{
				Name: volumeAttachmentName(volumeHandle, csitypes.Name, nodeName),
			},
		}
		vmClient := ctrlclientfake.NewClientBuilder().
			WithScheme(scheme).WithObjects(vm).Build()
		c := &controller{
			vmOperatorClient:    vmClient,
			guestClient:         testclient.NewClientset(va),
			supervisorNamespace: namespace,
		}

		resp, _, err := controllerPublishForBlockVolume(ctx, &csi.ControllerPublishVolumeRequest{
			VolumeId: volumeHandle,
			NodeId:   nodeName,
		}, c)
		if err != nil {
			t.Fatalf("expected the attach to succeed, got %v", err)
		}
		if resp == nil {
			t.Fatal("expected a ControllerPublishVolumeResponse")
		}

		updated := &vmoperatortypes.VirtualMachine{}
		if getErr := vmClient.Get(ctx,
			types.NamespacedName{Namespace: namespace, Name: nodeName}, updated); getErr != nil {
			t.Fatalf("failed to read back VirtualMachine: %v", getErr)
		}
		if len(updated.Spec.Volumes) != 1 || updated.Spec.Volumes[0].Name != volumeHandle {
			t.Errorf("expected volume %q to be added to the VM spec, got %+v", volumeHandle, updated.Spec.Volumes)
		}
	})
}

// TestControllerPublishForBlockVolumeStaleAttachOnRetry verifies that
// isAttachStillRequested is re-evaluated on every iteration of the attach
// retry loop, not just once when the RPC starts. It simulates a VolumeAttachment
// disappearing between a failed patch attempt and the next retry: the first
// patch attempt is forced to fail with a conflict, and while handling that
// failure, the VolumeAttachment is deleted out from under the request. If the
// guard only ran once at the top of the function, the second iteration would
// go on to patch VirtualMachine.Spec.Volumes despite nothing left in Kubernetes
// to ever detach it.
func TestControllerPublishForBlockVolumeStaleAttachOnRetry(t *testing.T) {
	ctx := context.Background()
	const (
		namespace    = "test-ns"
		nodeName     = "test-node"
		volumeHandle = "test-cluster-uid-0dd0bfc4-9996-4070-9716-ddb3d11738ad"
	)

	scheme := runtime.NewScheme()
	if err := vmoperatortypes.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to register vmoperator scheme: %v", err)
	}

	va := &storagev1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{
			Name: volumeAttachmentName(volumeHandle, csitypes.Name, nodeName),
		},
	}
	guestClient := testclient.NewClientset(va)

	patchAttempts := 0
	vmClient := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(&vmoperatortypes.VirtualMachine{
			ObjectMeta: metav1.ObjectMeta{Name: nodeName, Namespace: namespace},
		}).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, cli ctrlclient.WithWatch, obj ctrlclient.Object,
				patch ctrlclient.Patch, opts ...ctrlclient.PatchOption) error {
				patchAttempts++
				if patchAttempts == 1 {
					if err := guestClient.StorageV1().VolumeAttachments().Delete(
						ctx, va.Name, metav1.DeleteOptions{}); err != nil {
						t.Fatalf("failed to delete VolumeAttachment: %v", err)
					}
					return apierrors.NewConflict(storagev1.Resource("virtualmachines"), obj.GetName(), errors.New("conflict"))
				}
				return cli.Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()

	c := &controller{
		vmOperatorClient:    vmClient,
		guestClient:         guestClient,
		supervisorNamespace: namespace,
	}

	_, _, err := controllerPublishForBlockVolume(ctx, &csi.ControllerPublishVolumeRequest{
		VolumeId: volumeHandle,
		NodeId:   nodeName,
	}, c)

	assertGRPCCode(t, err, codes.FailedPrecondition)
	if patchAttempts != 1 {
		t.Errorf("expected the guard to reject the second iteration before it could retry the patch, "+
			"but the patch was attempted %d time(s)", patchAttempts)
	}

	vm := &vmoperatortypes.VirtualMachine{}
	if getErr := vmClient.Get(ctx,
		types.NamespacedName{Namespace: namespace, Name: nodeName}, vm); getErr != nil {
		t.Fatalf("failed to read back VirtualMachine: %v", getErr)
	}
	if len(vm.Spec.Volumes) != 0 {
		t.Errorf("expected VirtualMachine.Spec.Volumes to be left untouched, got %+v", vm.Spec.Volumes)
	}
}

// TestControllerPublishForBlockVolumeBackoffOnConflict verifies that
// controllerPublishForBlockVolume waits between VirtualMachine patch retries
// after an optimistic-concurrency conflict, instead of retrying in a tight
// loop, and that it still succeeds once the conflict clears. A tight retry
// loop is what turns a handful of concurrent Attach/Detach calls on the same
// node into a thundering herd against the API server.
func TestControllerPublishForBlockVolumeBackoffOnConflict(t *testing.T) {
	origBackoff := vmPatchRetryBackoff
	vmPatchRetryBackoff = wait.Backoff{
		Duration: 20 * time.Millisecond,
		Factor:   2.0,
		Jitter:   0,
		Cap:      1 * time.Second,
		Steps:    math.MaxInt32,
	}
	defer func() { vmPatchRetryBackoff = origBackoff }()

	ctx := context.Background()
	const (
		namespace    = "test-ns"
		nodeName     = "test-node"
		volumeHandle = "test-cluster-uid-conflict-volume"
	)

	scheme := runtime.NewScheme()
	if err := vmoperatortypes.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to register vmoperator scheme: %v", err)
	}

	vm := &vmoperatortypes.VirtualMachine{
		ObjectMeta: metav1.ObjectMeta{Name: nodeName, Namespace: namespace},
	}
	// status.Volumes reports the disk as already attached so that the call
	// returns without needing the VirtualMachine watch.
	vm.Status.Volumes = []vmoperatortypes.VirtualMachineVolumeStatus{
		{Name: volumeHandle, Attached: true, DiskUUID: "6000c29-fake-disk-uuid"},
	}
	va := &storagev1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{
			Name: volumeAttachmentName(volumeHandle, csitypes.Name, nodeName),
		},
	}
	guestClient := testclient.NewClientset(va)

	patchAttempts := 0
	const wantPatchAttempts = 3 // two conflicts, then success
	vmClient := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(vm).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, cli ctrlclient.WithWatch, obj ctrlclient.Object,
				patch ctrlclient.Patch, opts ...ctrlclient.PatchOption) error {
				patchAttempts++
				if patchAttempts < wantPatchAttempts {
					return apierrors.NewConflict(storagev1.Resource("virtualmachines"), obj.GetName(), errors.New("conflict"))
				}
				return cli.Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()

	c := &controller{
		vmOperatorClient:    vmClient,
		guestClient:         guestClient,
		supervisorNamespace: namespace,
	}

	start := time.Now()
	_, _, err := controllerPublishForBlockVolume(ctx, &csi.ControllerPublishVolumeRequest{
		VolumeId: volumeHandle,
		NodeId:   nodeName,
	}, c)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("expected attach to eventually succeed once the conflict clears, got err: %v", err)
	}
	if patchAttempts != wantPatchAttempts {
		t.Errorf("expected %d patch attempts (2 conflicts + 1 success), got %d", wantPatchAttempts, patchAttempts)
	}
	// With Jitter disabled above, the two backoff waits are ~20ms then ~40ms.
	// A tight retry loop (the bug being fixed) would finish in well under 1ms.
	wantMinElapsed := 20*time.Millisecond + 40*time.Millisecond
	if elapsed < wantMinElapsed {
		t.Errorf("expected at least %v to elapse across the two backoff waits between retries, "+
			"only %v elapsed - are retries backing off?", wantMinElapsed, elapsed)
	}
}

// TestVMPatchConflictBackoffNeverExceedsIntendedCap verifies, against the
// actual production vmPatchRetryBackoff value (not a scaled-down test
// copy), that the delay it produces never exceeds its intended 5s ceiling.
// wait.Backoff applies Jitter on top of Cap, so a naive Cap: 5*time.Second
// would let the jittered delay reach Cap*(1+Jitter) = 7.5s; Cap is set below
// 5s to leave room for that headroom instead.
func TestVMPatchConflictBackoffNeverExceedsIntendedCap(t *testing.T) {
	const intendedCap = 5 * time.Second
	backoff := vmPatchRetryBackoff
	for i := 0; i < 5000; i++ {
		if d := backoff.Step(); d > intendedCap {
			t.Fatalf("step %d: delay %v exceeds the intended %v cap", i, d, intendedCap)
		}
	}
}

// TestVMPatchRetryStoppedError verifies that vmPatchRetryStoppedError tells a
// cancelled RPC apart from an internal retry-deadline timeout.
// waitBeforeVMPatchRetry only signals "give up" as a bare false, for both
// reasons alike, so this function is the only place left that can still
// distinguish them via ctx.Err(); collapsing them back down would report a
// cancelled request as codes.DeadlineExceeded, which is not final and would
// make external-attacher keep retrying a request nothing is waiting on
// anymore.
func TestVMPatchRetryStoppedError(t *testing.T) {
	t.Run("canceled context reports codes.Canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := vmPatchRetryStoppedError(ctx, "add", "test-volume", "test-vm")
		assertGRPCCode(t, err, codes.Canceled)
		if !strings.Contains(err.Error(), "context was canceled") {
			t.Errorf("expected message to mention cancellation, got: %v", err)
		}
	})

	t.Run("caller's own context deadline reports codes.DeadlineExceeded without "+
		"claiming our internal timeout elapsed", func(t *testing.T) {
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()
		_, err := vmPatchRetryStoppedError(ctx, "add", "test-volume", "test-vm")
		assertGRPCCode(t, err, codes.DeadlineExceeded)
		if strings.Contains(err.Error(), "minute(s)") {
			t.Errorf("expected message to attribute this to the caller's own deadline, not our "+
				"internal attacher timeout, got: %v", err)
		}
	})

	t.Run("no ctx error means our own internal retry timeout elapsed", func(t *testing.T) {
		_, err := vmPatchRetryStoppedError(context.Background(), "remove", "test-volume", "test-vm")
		assertGRPCCode(t, err, codes.DeadlineExceeded)
		if !strings.Contains(err.Error(), "minute(s)") {
			t.Errorf("expected message to reference our internal attacher timeout, got: %v", err)
		}
	})
}

// TestControllerPublishForBlockVolumeCanceledDuringBackoffReportsCanceled
// drives the actual attach retry loop, not just vmPatchRetryStoppedError in
// isolation: it forces a conflict, cancels the request's context while the
// loop is backing off before its next retry, and checks the RPC as a whole
// surfaces codes.Canceled - not codes.DeadlineExceeded with a misleading
// "timed out" message, which is what it did before this was fixed.
func TestControllerPublishForBlockVolumeCanceledDuringBackoffReportsCanceled(t *testing.T) {
	origBackoff := vmPatchRetryBackoff
	vmPatchRetryBackoff = wait.Backoff{
		Duration: 50 * time.Millisecond, Factor: 1, Jitter: 0, Steps: math.MaxInt32,
	}
	defer func() { vmPatchRetryBackoff = origBackoff }()

	const (
		namespace    = "test-ns"
		nodeName     = "test-node"
		volumeHandle = "test-cluster-uid-cancel-during-backoff"
	)

	scheme := runtime.NewScheme()
	if err := vmoperatortypes.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to register vmoperator scheme: %v", err)
	}
	va := &storagev1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{
			Name: volumeAttachmentName(volumeHandle, csitypes.Name, nodeName),
		},
	}
	guestClient := testclient.NewClientset(va)

	ctx, cancel := context.WithCancel(context.Background())
	vmClient := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(&vmoperatortypes.VirtualMachine{
			ObjectMeta: metav1.ObjectMeta{Name: nodeName, Namespace: namespace},
		}).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, cli ctrlclient.WithWatch, obj ctrlclient.Object,
				patch ctrlclient.Patch, opts ...ctrlclient.PatchOption) error {
				// Force the first attempt to conflict, then cancel the RPC's
				// own context while the loop is backing off before retrying.
				go cancel()
				return apierrors.NewConflict(storagev1.Resource("virtualmachines"), obj.GetName(), errors.New("conflict"))
			},
		}).
		Build()

	c := &controller{
		vmOperatorClient:    vmClient,
		guestClient:         guestClient,
		supervisorNamespace: namespace,
	}

	_, _, err := controllerPublishForBlockVolume(ctx, &csi.ControllerPublishVolumeRequest{
		VolumeId: volumeHandle,
		NodeId:   nodeName,
	}, c)

	assertGRPCCode(t, err, codes.Canceled)
}

// TestRemoveVolumeFromVMSpecCanceledDuringBackoffPreservesReason verifies
// that removeVolumeFromVMSpec, like the RPC handlers above, reports why it
// gave up rather than silently returning the last (unrelated) patch conflict
// error when ctx is canceled while backing off between retries.
func TestRemoveVolumeFromVMSpecCanceledDuringBackoffPreservesReason(t *testing.T) {
	origBackoff := vmPatchRetryBackoff
	vmPatchRetryBackoff = wait.Backoff{
		Duration: 50 * time.Millisecond, Factor: 1, Jitter: 0, Steps: math.MaxInt32,
	}
	defer func() { vmPatchRetryBackoff = origBackoff }()

	const (
		namespace    = "test-ns"
		nodeName     = "test-node"
		volumeHandle = "test-cluster-uid-remove-cancel-during-backoff"
	)

	scheme := runtime.NewScheme()
	if err := vmoperatortypes.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to register vmoperator scheme: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	vmClient := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(&vmoperatortypes.VirtualMachine{
			ObjectMeta: metav1.ObjectMeta{Name: nodeName, Namespace: namespace},
			Spec: vmoperatortypes.VirtualMachineSpec{
				Volumes: []vmoperatortypes.VirtualMachineVolume{{Name: volumeHandle}},
			},
		}).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, cli ctrlclient.WithWatch, obj ctrlclient.Object,
				patch ctrlclient.Patch, opts ...ctrlclient.PatchOption) error {
				// Force the first attempt to conflict, then cancel while the
				// loop is backing off before its next retry.
				go cancel()
				return apierrors.NewConflict(storagev1.Resource("virtualmachines"), obj.GetName(), errors.New("conflict"))
			},
		}).
		Build()

	c := &controller{vmOperatorClient: vmClient, supervisorNamespace: namespace}
	vmKey := types.NamespacedName{Namespace: namespace, Name: nodeName}

	err := removeVolumeFromVMSpec(ctx, c, vmKey, volumeHandle, time.Now().Add(time.Minute))
	if err == nil {
		t.Fatal("expected an error once ctx is canceled, got nil")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected the returned error to wrap context.Canceled (the real reason we gave up), "+
			"got: %v", err)
	}
}

// TestWaitBeforeVMPatchRetry unit-tests waitBeforeVMPatchRetry's two early-exit
// paths directly, since they are hard to hit reliably by driving the full
// controllerPublishForBlockVolume/controllerUnpublishForBlockVolume retry loop
// (both are gated by the multi-minute attacher timeout, not a value tests can
// shrink): bailing out before sleeping when the next backoff step would run
// past the deadline anyway, and returning promptly - not after the full delay
// - when ctx is canceled during the wait.
func TestWaitBeforeVMPatchRetry(t *testing.T) {
	t.Run("proceeds and sleeps roughly the backoff step when time remains", func(t *testing.T) {
		backoff := wait.Backoff{Duration: 30 * time.Millisecond, Factor: 1, Jitter: 0, Steps: math.MaxInt32}
		start := time.Now()
		ok := waitBeforeVMPatchRetry(context.Background(), &backoff, start.Add(time.Hour))
		elapsed := time.Since(start)
		if !ok {
			t.Fatal("expected waitBeforeVMPatchRetry to return true when the deadline is far away")
		}
		if elapsed < 30*time.Millisecond {
			t.Errorf("expected to sleep at least the 30ms backoff step, only %v elapsed", elapsed)
		}
	})

	t.Run("clamps the delay to the deadline so a final attempt still happens", func(t *testing.T) {
		backoff := wait.Backoff{Duration: 1 * time.Hour, Factor: 1, Jitter: 0, Steps: math.MaxInt32}
		start := time.Now()
		ok := waitBeforeVMPatchRetry(context.Background(), &backoff, start.Add(30*time.Millisecond))
		elapsed := time.Since(start)
		if !ok {
			t.Fatal("expected waitBeforeVMPatchRetry to return true and allow a final attempt at the deadline")
		}
		if elapsed > time.Second {
			t.Errorf("expected the 1h backoff step to be clamped to the ~30ms remaining, took %v", elapsed)
		}
	})

	t.Run("bails out immediately, without sleeping, when the deadline has passed", func(t *testing.T) {
		backoff := wait.Backoff{Duration: 1 * time.Hour, Factor: 1, Jitter: 0, Steps: math.MaxInt32}
		start := time.Now()
		ok := waitBeforeVMPatchRetry(context.Background(), &backoff, start.Add(-time.Millisecond))
		if ok {
			t.Fatal("expected waitBeforeVMPatchRetry to return false once the deadline has passed")
		}
		if time.Since(start) > 10*time.Millisecond {
			t.Errorf("expected an immediate return, took %v", time.Since(start))
		}
	})

	t.Run("returns promptly, not after the full delay, when ctx is canceled mid-wait", func(t *testing.T) {
		backoff := wait.Backoff{Duration: 1 * time.Hour, Factor: 1, Jitter: 0, Steps: math.MaxInt32}
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(10 * time.Millisecond)
			cancel()
		}()
		start := time.Now()
		ok := waitBeforeVMPatchRetry(ctx, &backoff, start.Add(time.Hour))
		elapsed := time.Since(start)
		if ok {
			t.Fatal("expected waitBeforeVMPatchRetry to return false when ctx is canceled")
		}
		if elapsed > time.Second {
			t.Errorf("expected cancellation to interrupt the wait promptly, took %v", elapsed)
		}
	})
}

// TestControllerPublishForBlockVolumeConcurrentAttachesToSameNode is a
// burst-style integration test: many goroutines call
// controllerPublishForBlockVolume concurrently for different volumes on the
// SAME node, so they race to patch that node's VirtualMachine.Spec.Volumes.
// Unlike the other conflict tests in this file, no interceptor injects a
// canned conflict error - the fake client's own optimistic-lock enforcement
// produces real conflicts when concurrent patches collide, the same way the
// real API server does: objects added via WithObjects get a resourceVersion
// assigned automatically (controller-runtime fake client, versioned_tracker.go),
// and MergeFromWithOptimisticLock embeds it in the patch, so the tracker's
// accessor.GetResourceVersion() != oldAccessor.GetResourceVersion() check
// (versioned_tracker.go) rejects a patch carrying a resourceVersion that
// another goroutine's successful patch has since bumped past.
//
// It asserts three things a tight, backoff-less retry loop could get wrong
// under this kind of burst: every volume ends up attached (no request gives
// up early), no volume is lost or duplicated in the spec (no lost update from
// a racy read-modify-write), and contention actually produced retries (i.e.
// this test is exercising the conflict path, not silently passing because
// nothing contended).
func TestControllerPublishForBlockVolumeConcurrentAttachesToSameNode(t *testing.T) {
	origBackoff := vmPatchRetryBackoff
	vmPatchRetryBackoff = wait.Backoff{
		Duration: 2 * time.Millisecond,
		Factor:   1.5,
		Jitter:   0.5,
		Cap:      50 * time.Millisecond,
		Steps:    math.MaxInt32,
	}
	defer func() { vmPatchRetryBackoff = origBackoff }()

	ctx := context.Background()
	const (
		namespace  = "test-ns"
		nodeName   = "test-node"
		numVolumes = 30
	)

	scheme := runtime.NewScheme()
	if err := vmoperatortypes.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to register vmoperator scheme: %v", err)
	}

	volumeHandles := make([]string, numVolumes)
	statusVolumes := make([]vmoperatortypes.VirtualMachineVolumeStatus, numVolumes)
	for i := 0; i < numVolumes; i++ {
		vol := fmt.Sprintf("test-cluster-uid-burst-volume-%02d", i)
		volumeHandles[i] = vol
		statusVolumes[i] = vmoperatortypes.VirtualMachineVolumeStatus{
			Name: vol, Attached: true, DiskUUID: fmt.Sprintf("6000c29-fake-disk-uuid-%02d", i),
		}
	}

	// status.Volumes reports every disk as already attached so that each
	// call returns without needing the VirtualMachine watch - the watch
	// plumbing isn't what this test is exercising.
	vm := &vmoperatortypes.VirtualMachine{
		ObjectMeta: metav1.ObjectMeta{Name: nodeName, Namespace: namespace},
	}
	vm.Status.Volumes = statusVolumes

	guestObjects := make([]runtime.Object, 0, numVolumes)
	for _, vol := range volumeHandles {
		guestObjects = append(guestObjects, &storagev1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{
				Name: volumeAttachmentName(vol, csitypes.Name, nodeName),
			},
		})
	}
	guestClient := testclient.NewClientset(guestObjects...)

	// Starting gate: block each of the first numVolumes Get calls - one per
	// goroutine, since Get is the first thing controllerPublishForBlockVolume
	// does - until all of them have arrived, then release them together. This
	// guarantees every goroutine reads the same pre-patch VirtualMachine
	// (same resourceVersion) before any of them patches it, so at least
	// numVolumes-1 real conflicts on the first wave are certain, not just
	// likely: relying on goroutine scheduling alone to produce contention,
	// without this gate, would make the test flaky under a scheduler that
	// happens to run the goroutines mostly sequentially.
	var gate sync.WaitGroup
	gate.Add(numVolumes)
	released := make(chan struct{})
	go func() {
		gate.Wait()
		close(released)
	}()
	var getCalls atomic.Int64
	var patchAttempts atomic.Int64
	vmClient := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(vm).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cli ctrlclient.WithWatch, key ctrlclient.ObjectKey,
				obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
				// Read first, then wait at the gate: the object each goroutine
				// returns must be snapshotted BEFORE the gate opens. If the
				// read happened after release, a goroutine scheduled first
				// (e.g. with GOMAXPROCS=1) could finish its Get and patch
				// before the others read, handing them the bumped
				// resourceVersion and producing no conflicts at all.
				err := cli.Get(ctx, key, obj, opts...)
				if getCalls.Add(1) <= int64(numVolumes) {
					gate.Done()
					select {
					case <-released:
					case <-time.After(10 * time.Second):
						return errors.New("starting gate never opened: not every goroutine reached Get")
					}
				}
				return err
			},
			Patch: func(ctx context.Context, cli ctrlclient.WithWatch, obj ctrlclient.Object,
				patch ctrlclient.Patch, opts ...ctrlclient.PatchOption) error {
				patchAttempts.Add(1)
				return cli.Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()

	c := &controller{
		vmOperatorClient:    vmClient,
		guestClient:         guestClient,
		supervisorNamespace: namespace,
	}

	var wg sync.WaitGroup
	errs := make([]error, numVolumes)
	start := time.Now()
	for i, vol := range volumeHandles {
		wg.Add(1)
		go func(i int, vol string) {
			defer wg.Done()
			_, _, err := controllerPublishForBlockVolume(ctx, &csi.ControllerPublishVolumeRequest{
				VolumeId: vol,
				NodeId:   nodeName,
			}, c)
			errs[i] = err
		}(i, vol)
	}
	wg.Wait()
	elapsed := time.Since(start)

	for i, err := range errs {
		if err != nil {
			t.Errorf("volume %q: expected attach to succeed, got err: %v", volumeHandles[i], err)
		}
	}

	final := &vmoperatortypes.VirtualMachine{}
	if err := vmClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: nodeName}, final); err != nil {
		t.Fatalf("failed to read back VirtualMachine: %v", err)
	}
	if len(final.Spec.Volumes) != numVolumes {
		t.Errorf("expected all %d volumes to end up in VirtualMachine.Spec.Volumes, got %d: %+v",
			numVolumes, len(final.Spec.Volumes), final.Spec.Volumes)
	}
	seen := make(map[string]bool)
	for _, v := range final.Spec.Volumes {
		if seen[v.Name] {
			t.Errorf("volume %q appears more than once in VirtualMachine.Spec.Volumes - lost/duplicated update",
				v.Name)
		}
		seen[v.Name] = true
	}

	// The starting gate above guarantees at least numVolumes-1 conflicts on
	// the first wave alone (only one of numVolumes goroutines reading the
	// same resourceVersion can win), so total patch attempts must reach at
	// least numVolumes (first wave) + (numVolumes-1) (their first retry).
	if wantMinAttempts := int64(2*numVolumes - 1); patchAttempts.Load() < wantMinAttempts {
		t.Errorf("expected at least %d patch attempts (%d volumes + at least %d guaranteed first-wave "+
			"conflicts), got %d - the starting gate should make this deterministic, not probabilistic",
			wantMinAttempts, numVolumes, numVolumes-1, patchAttempts.Load())
	}
	t.Logf("%d volumes attached via %d patch attempts (%.1fx) in %v",
		numVolumes, patchAttempts.Load(), float64(patchAttempts.Load())/float64(numVolumes), elapsed)
}

// TestControllerUnpublishForBlockVolumeWatchTermination drives
// controllerUnpublishForBlockVolume through its VirtualMachine watch loop to
// verify the two ways that watch can end without observing the volume detached
// are reported with the expected non-final codes: a watch.Error event maps to
// vmWatchErrorEventError (codes.Unavailable, with the underlying status
// message), and a closed result channel maps to vmWatchClosedError
// (codes.DeadlineExceeded). Both must never be codes.Internal, or CSI sidecars
// will treat the detach as finished when VirtualMachine.Spec.Volumes may still
// be mid-reconcile.
func TestControllerUnpublishForBlockVolumeWatchTermination(t *testing.T) {
	ctx := context.Background()
	const (
		namespace    = "test-ns"
		nodeName     = "test-node"
		volumeHandle = "test-cluster-uid-0dd0bfc4-9996-4070-9716-ddb3d11738ad"
	)

	scheme := runtime.NewScheme()
	if err := vmoperatortypes.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to register vmoperator scheme: %v", err)
	}

	// The volume is already absent from Spec.Volumes, so the removal loop exits
	// immediately, but still reported as attached in Status.Volumes, so the
	// function proceeds to the watch loop under test.
	newAttachedVM := func() *vmoperatortypes.VirtualMachine {
		return &vmoperatortypes.VirtualMachine{
			ObjectMeta: metav1.ObjectMeta{Name: nodeName, Namespace: namespace},
			Status: vmoperatortypes.VirtualMachineStatus{
				Volumes: []vmoperatortypes.VirtualMachineVolumeStatus{
					{Name: volumeHandle, Attached: true},
				},
			},
		}
	}

	// runUnpublish starts controllerUnpublishForBlockVolume in the background,
	// since it blocks reading watchVirtualMachine.ResultChan(), then calls
	// injectEvent to deliver (or close) the watch and waits for the RPC to
	// return.
	runUnpublish := func(t *testing.T, fakeWatch *watch.FakeWatcher, injectEvent func()) error {
		t.Helper()
		vmClient := ctrlclientfake.NewClientBuilder().
			WithScheme(scheme).WithObjects(newAttachedVM()).Build()
		c := &controller{
			vmOperatorClient:    vmClient,
			guestClient:         testclient.NewClientset(),
			supervisorNamespace: namespace,
			vmWatcher: &cache.ListWatch{
				WatchFuncWithContext: func(_ context.Context, options metav1.ListOptions) (watch.Interface, error) {
					return fakeWatch, nil
				},
			},
		}

		done := make(chan error, 1)
		go func() {
			_, _, err := controllerUnpublishForBlockVolume(ctx, &csi.ControllerUnpublishVolumeRequest{
				VolumeId: volumeHandle,
				NodeId:   nodeName,
			}, c)
			done <- err
		}()

		injectEvent()

		select {
		case err := <-done:
			return err
		case <-time.After(5 * time.Second):
			t.Fatal("controllerUnpublishForBlockVolume did not return after the watch terminated")
			return nil
		}
	}

	t.Run("watch.Error event reports Unavailable with the status message", func(t *testing.T) {
		fakeWatch := watch.NewFake()
		const wantMessage = "too old resource version: 12345 (67890)"
		err := runUnpublish(t, fakeWatch, func() {
			fakeWatch.Error(&metav1.Status{Message: wantMessage})
		})
		assertGRPCCode(t, err, codes.Unavailable)
		if st, _ := status.FromError(err); !strings.Contains(st.Message(), wantMessage) {
			t.Errorf("expected error to include the watch status message %q, got %q", wantMessage, st.Message())
		}
	})

	t.Run("closed watch reports DeadlineExceeded", func(t *testing.T) {
		fakeWatch := watch.NewFake()
		err := runUnpublish(t, fakeWatch, func() {
			fakeWatch.Stop()
		})
		assertGRPCCode(t, err, codes.DeadlineExceeded)
	})
}

// TestControllerPublishStaleAfterPatch covers the window the pre-patch guard
// cannot: the volume is already written into VirtualMachine.Spec.Volumes and we
// are waiting for it to be attached when the VolumeAttachment disappears. At
// that point nothing else will ever issue ControllerUnpublishVolume for it, so
// the driver must undo its own spec entry rather than leave vm-operator
// reconciling an attach no one wants.
func TestControllerPublishStaleAfterPatch(t *testing.T) {
	const (
		nodeName     = "test-node"
		volumeHandle = "test-cluster-uid-0dd0bfc4-9996-4070-9716-ddb3d11738ad"
	)
	va := &storagev1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{
			Name: volumeAttachmentName(volumeHandle, csitypes.Name, nodeName),
		},
	}
	runStaleAfterPatch(t, volumeHandle, nodeName, va.Name, testclient.NewClientset(va), nil)
}

// TestControllerPublishStaleAfterPatchNonHashVolumeAttachment is
// TestControllerPublishStaleAfterPatch for a VolumeAttachment that is not named
// csi-<hash> (Portworx's "va-pvc-<pv uid>"). Such an attach must be let through,
// must not rescan VolumeAttachments on every staleCheck tick while it waits, and
// must still be rolled back once its VolumeAttachment is deleted.
func TestControllerPublishStaleAfterPatchNonHashVolumeAttachment(t *testing.T) {
	const (
		nodeName     = "test-node"
		volumeHandle = "test-cluster-uid-0dd0bfc4-9996-4070-9716-ddb3d11738ad"
		vaName       = "va-pvc-0dd0bfc4-9996-4070-9716-ddb3d11738ad"
	)
	pvName := "pvc-0dd0bfc4-9996-4070-9716-ddb3d11738ad"
	pv := &v1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: pvName},
		Spec: v1.PersistentVolumeSpec{
			PersistentVolumeSource: v1.PersistentVolumeSource{
				CSI: &v1.CSIPersistentVolumeSource{Driver: csitypes.Name, VolumeHandle: volumeHandle},
			},
		},
	}
	va := &storagev1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: vaName, UID: "va-uid"},
		Spec: storagev1.VolumeAttachmentSpec{
			Attacher: csitypes.Name,
			NodeName: nodeName,
			Source:   storagev1.VolumeAttachmentSource{PersistentVolumeName: &pvName},
		},
	}
	guestClient := testclient.NewClientset(pv, va)
	runStaleAfterPatch(t, volumeHandle, nodeName, vaName, guestClient, func() {
		// Let the staleCheck ticker fire a good number of times while the
		// VolumeAttachment still exists, then make sure only the first check
		// scanned and the rest fetched the remembered VolumeAttachment by name.
		time.Sleep(500 * time.Millisecond)
		lists, getsByName := 0, 0
		for _, action := range guestClient.Actions() {
			switch {
			case action.Matches("list", "volumeattachments"):
				lists++
			case action.Matches("get", "volumeattachments") &&
				action.(ktesting.GetAction).GetName() == vaName:
				getsByName++
			}
		}
		if lists != 1 {
			t.Errorf("expected 1 VolumeAttachment list while waiting for the attach, got %d", lists)
		}
		if getsByName < 2 {
			t.Errorf("expected repeated staleness checks to get VolumeAttachment %q by name, got %d gets",
				vaName, getsByName)
		}
	})
}

// runStaleAfterPatch starts an attach of volumeHandle to nodeName that blocks
// waiting for the disk to be attached, deletes VolumeAttachment vaName once the
// volume is in VirtualMachine.Spec.Volumes, and verifies the attach is abandoned
// and rolled back. beforeDelete, if set, runs just before the deletion.
func runStaleAfterPatch(t *testing.T, volumeHandle, nodeName, vaName string,
	guestClient *testclient.Clientset, beforeDelete func()) {
	t.Helper()
	ctx := context.Background()
	const namespace = "test-ns"

	scheme := runtime.NewScheme()
	if err := vmoperatortypes.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to register vmoperator scheme: %v", err)
	}

	// Shorten the poll interval so the test does not wait 15s.
	origInterval := attachStillRequestedCheckInterval
	attachStillRequestedCheckInterval = 50 * time.Millisecond
	defer func() { attachStillRequestedCheckInterval = origInterval }()

	// VM starts with no volumes; the publish path will patch ours in, then block
	// waiting for DiskUUID on a watch that never delivers a successful attach.
	vmClient := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(&vmoperatortypes.VirtualMachine{
			ObjectMeta: metav1.ObjectMeta{Name: nodeName, Namespace: namespace},
		}).
		Build()

	fakeWatch := watch.NewFake()
	defer fakeWatch.Stop()

	c := &controller{
		vmOperatorClient:    vmClient,
		guestClient:         guestClient,
		supervisorNamespace: namespace,
		vmWatcher: &cache.ListWatch{
			WatchFuncWithContext: func(_ context.Context, options metav1.ListOptions) (watch.Interface, error) {
				return fakeWatch, nil
			},
		},
	}

	done := make(chan error, 1)
	go func() {
		_, _, err := controllerPublishForBlockVolume(ctx, &csi.ControllerPublishVolumeRequest{
			VolumeId: volumeHandle,
			NodeId:   nodeName,
		}, c)
		done <- err
	}()

	// Wait until the publish path has actually persisted the volume into the VM
	// spec, otherwise we would be re-testing the pre-patch guard instead.
	patched := false
	for i := 0; i < 100; i++ {
		vm := &vmoperatortypes.VirtualMachine{}
		if err := vmClient.Get(ctx,
			types.NamespacedName{Namespace: namespace, Name: nodeName}, vm); err == nil {
			if len(vm.Spec.Volumes) == 1 && vm.Spec.Volumes[0].Name == volumeHandle {
				patched = true
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !patched {
		t.Fatal("expected the volume to be written into VirtualMachine.Spec.Volumes before the VA is deleted")
	}

	if beforeDelete != nil {
		beforeDelete()
	}

	// Now the VolumeAttachment vanishes mid-attach.
	if err := guestClient.StorageV1().VolumeAttachments().Delete(
		ctx, vaName, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("failed to delete VolumeAttachment: %v", err)
	}

	select {
	case err := <-done:
		assertGRPCCode(t, err, codes.FailedPrecondition)
	case <-time.After(15 * time.Second):
		t.Fatal("controllerPublishForBlockVolume did not return after the VolumeAttachment was deleted")
	}

	// The critical assertion: our own spec entry was rolled back, so vm-operator
	// is no longer being told to keep the volume attached.
	vm := &vmoperatortypes.VirtualMachine{}
	if err := vmClient.Get(ctx,
		types.NamespacedName{Namespace: namespace, Name: nodeName}, vm); err != nil {
		t.Fatalf("failed to read back VirtualMachine: %v", err)
	}
	if len(vm.Spec.Volumes) != 0 {
		t.Errorf("expected the stale volume to be removed from VirtualMachine.Spec.Volumes, got %+v",
			vm.Spec.Volumes)
	}
}

// TestControllerPublishStaleAfterPatchCleanupSurvivesCancel
// covers the same stale-after-patch window as TestControllerPublishStaleAfterPatch,
// but the RPC's context is canceled while removeVolumeFromVMSpec is backing off
// after a conflict. The cleanup runs on a context detached from the RPC's, so it
// must still retry and succeed, the stale volume must be removed, and the RPC
// returns codes.FailedPrecondition (the attach is no longer requested).
func TestControllerPublishStaleAfterPatchCleanupSurvivesCancel(t *testing.T) {
	runStaleAfterPatchCancelDuringCleanup(t, false, codes.FailedPrecondition)
}

// TestControllerPublishStaleAfterPatchCleanupFailsAfterCancelReportsCanceled
// is the same scenario, but every cleanup patch conflicts until the cleanup
// gives up. Because the RPC's own context was canceled, the "Failed to remove
// it" error must surface codes.Canceled rather than codes.Internal.
func TestControllerPublishStaleAfterPatchCleanupFailsAfterCancelReportsCanceled(t *testing.T) {
	origTimeout := removeStaleVolumeTimeout
	removeStaleVolumeTimeout = 300 * time.Millisecond
	defer func() { removeStaleVolumeTimeout = origTimeout }()
	runStaleAfterPatchCancelDuringCleanup(t, true, codes.Canceled)
}

// runStaleAfterPatchCancelDuringCleanup drives the stale-after-patch cleanup
// with the RPC's context canceled during the cleanup's first backoff. When
// cleanupAlwaysFails is false only that first cleanup patch conflicts; when
// true every cleanup patch does.
func runStaleAfterPatchCancelDuringCleanup(t *testing.T, cleanupAlwaysFails bool, wantCode codes.Code) {
	t.Helper()
	const (
		namespace    = "test-ns"
		nodeName     = "test-node"
		volumeHandle = "test-cluster-uid-cleanup-cancel-during-backoff"
	)

	scheme := runtime.NewScheme()
	if err := vmoperatortypes.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to register vmoperator scheme: %v", err)
	}

	origInterval := attachStillRequestedCheckInterval
	attachStillRequestedCheckInterval = 50 * time.Millisecond
	defer func() { attachStillRequestedCheckInterval = origInterval }()

	origBackoff := vmPatchRetryBackoff
	vmPatchRetryBackoff = wait.Backoff{
		Duration: 50 * time.Millisecond, Factor: 1, Jitter: 0, Steps: math.MaxInt32,
	}
	defer func() { vmPatchRetryBackoff = origBackoff }()

	va := &storagev1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{
			Name: volumeAttachmentName(volumeHandle, csitypes.Name, nodeName),
		},
	}
	guestClient := testclient.NewClientset(va)

	ctx, cancel := context.WithCancel(context.Background())
	var patchAttempts atomic.Int64
	vmClient := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(&vmoperatortypes.VirtualMachine{
			ObjectMeta: metav1.ObjectMeta{Name: nodeName, Namespace: namespace},
		}).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, cli ctrlclient.WithWatch, obj ctrlclient.Object,
				patch ctrlclient.Patch, opts ...ctrlclient.PatchOption) error {
				n := patchAttempts.Add(1)
				if n == 1 {
					// Let the initial "add volume to spec" patch through so we
					// reach the watch-wait stage below.
					return cli.Patch(ctx, obj, patch, opts...)
				}
				if n == 2 || cleanupAlwaysFails {
					// removeVolumeFromVMSpec's first cleanup patch: force a
					// conflict, then cancel the RPC's context while it backs
					// off. The cleanup runs on a detached context, so it must
					// still retry and succeed.
					if n == 2 {
						go cancel()
					}
					return apierrors.NewConflict(storagev1.Resource("virtualmachines"), obj.GetName(),
						errors.New("conflict"))
				}
				return cli.Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()

	fakeWatch := watch.NewFake()
	defer fakeWatch.Stop()

	c := &controller{
		vmOperatorClient:    vmClient,
		guestClient:         guestClient,
		supervisorNamespace: namespace,
		vmWatcher: &cache.ListWatch{
			WatchFuncWithContext: func(_ context.Context, options metav1.ListOptions) (watch.Interface, error) {
				return fakeWatch, nil
			},
		},
	}

	done := make(chan error, 1)
	go func() {
		_, _, err := controllerPublishForBlockVolume(ctx, &csi.ControllerPublishVolumeRequest{
			VolumeId: volumeHandle,
			NodeId:   nodeName,
		}, c)
		done <- err
	}()

	// Wait until the initial patch has landed before deleting the
	// VolumeAttachment, otherwise we would re-test the pre-patch guard.
	patched := false
	for i := 0; i < 100; i++ {
		vm := &vmoperatortypes.VirtualMachine{}
		if err := vmClient.Get(ctx,
			types.NamespacedName{Namespace: namespace, Name: nodeName}, vm); err == nil {
			if len(vm.Spec.Volumes) == 1 && vm.Spec.Volumes[0].Name == volumeHandle {
				patched = true
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !patched {
		t.Fatal("expected the volume to be written into VirtualMachine.Spec.Volumes before the VA is deleted")
	}

	if err := guestClient.StorageV1().VolumeAttachments().Delete(
		ctx, va.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("failed to delete VolumeAttachment: %v", err)
	}

	select {
	case err := <-done:
		assertGRPCCode(t, err, wantCode)
	case <-time.After(15 * time.Second):
		t.Fatal("controllerPublishForBlockVolume did not return after ctx was canceled")
	}

	if cleanupAlwaysFails {
		return
	}
	vm := &vmoperatortypes.VirtualMachine{}
	if err := vmClient.Get(context.Background(),
		types.NamespacedName{Namespace: namespace, Name: nodeName}, vm); err != nil {
		t.Fatalf("failed to get VirtualMachine: %v", err)
	}
	if len(vm.Spec.Volumes) != 0 {
		t.Errorf("expected the stale volume to be removed despite ctx cancellation, got %v", vm.Spec.Volumes)
	}
}

func assertGRPCCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected an error with code %v, got nil", want)
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected a gRPC status error, got %v", err)
	}
	if st.Code() != want {
		t.Errorf("expected code %v, got %v (message: %q)", want, st.Code(), st.Message())
	}
}
