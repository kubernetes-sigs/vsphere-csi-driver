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

package wcp

import (
	"context"
	"fmt"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	snapv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	cnsvolume "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/prometheus"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const (
	// defaultMaxResults defines the default maximum number of blocks to return in a single gRPC stream
	// if the CSI caller (e.g. external-snapshot-metadata) passes 0 (no limit).
	defaultMaxResults = 10000
)

// cbtQueryErrorToCSICode preserves known gRPC codes from CBT query errors.
// It returns codes.OK for nil and codes.Internal for unknown codes.
func cbtQueryErrorToCSICode(err error) codes.Code {
	if err == nil {
		return codes.OK
	}
	if c := status.Code(err); c != codes.Unknown {
		return c
	}
	return codes.Internal
}

// getSnapshotVolumeCapacityBytes reads the snapshot's restore size once per stream.
// For transaction-based dynamic snapshots the CNS snapshot ID is the VolumeSnapshot UID.
// Other naming schemes cannot be resolved by this direct lookup.
func (c *controller) getSnapshotVolumeCapacityBytes(ctx context.Context, volumeID, snapshotID string) (int64, error) {
	log := logger.GetLogger(ctx)
	if volumeID == "" || snapshotID == "" || common.GetCnsVolumeType(ctx, volumeID) == common.FileVolumeType {
		return 0, logger.LogNewErrorCodef(log, codes.InvalidArgument,
			"expected a block volume snapshot handle, got %s+%s", volumeID, snapshotID)
	}
	if c.cbtClient == nil {
		return 0, logger.LogNewErrorCode(log, codes.Unavailable, "CBT client is not initialized")
	}
	name := "snapcontent-" + snapshotID
	var content snapv1.VolumeSnapshotContent
	if err := c.cbtClient.Get(ctx, ctrlclient.ObjectKey{Name: name}, &content); err != nil {
		if apierrors.IsNotFound(err) {
			return 0, logger.LogNewErrorCodef(log, codes.NotFound, "VolumeSnapshotContent %s not found", name)
		}
		if ctx.Err() != nil {
			return 0, status.FromContextError(ctx.Err()).Err()
		}
		return 0, logger.LogNewErrorCodef(log, codes.Unavailable,
			"failed to get VolumeSnapshotContent %s: %v", name, err)
	}
	info := content.Status
	if info == nil || info.SnapshotHandle == nil || *info.SnapshotHandle == "" {
		return 0, logger.LogNewErrorCodef(log, codes.Unavailable, "VolumeSnapshotContent %s has no snapshot handle", name)
	}
	volID, snapID, err := common.ParseCSISnapshotID(*info.SnapshotHandle)
	if content.Spec.Driver != common.VSphereCSIDriverName || err != nil || volID != volumeID || snapID != snapshotID {
		return 0, logger.LogNewErrorCodef(log, codes.NotFound,
			"VolumeSnapshotContent %s does not match snapshot %s+%s", name, volumeID, snapshotID)
	}
	if info.ReadyToUse == nil || !*info.ReadyToUse || info.RestoreSize == nil || *info.RestoreSize <= 0 {
		return 0, logger.LogNewErrorCodef(log, codes.Unavailable,
			"VolumeSnapshotContent %s is not ready or has no valid restore size", name)
	}
	return *info.RestoreSize, nil
}

// GetMetadataAllocated returns the allocated blocks for a snapshot using CNS with a VSLM fallback.
func (c *controller) GetMetadataAllocated(req *csi.GetMetadataAllocatedRequest,
	server csi.SnapshotMetadata_GetMetadataAllocatedServer) error {

	ctx := server.Context()
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	log.Infof("GetMetadataAllocated: called with args %+v", logger.RedactCSIRequest(req))

	// Check if CBT feature is enabled.
	//
	// On Supervisor we gate on the CSI_Backup_API WCP capability. The guest
	// pvCSI gates on common.CSI_Backup_API_FSS, which is mapped via
	// common.WCPFeatureStateAssociatedWithPVCSI to this same Supervisor
	// capability, so both ends consult the same source of truth in VKS.
	isCSIBackupAPIEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.CSI_Backup_API)
	if !isCSIBackupAPIEnabled {
		return logger.LogNewErrorCode(log, codes.Unimplemented,
			"GetMetadataAllocated is not supported because the "+common.CSI_Backup_API+" capability is not enabled")
	}

	start := time.Now()
	volumeType := prometheus.PrometheusBlockVolumeType

	// getMetadataAllocatedInternal performs the full streaming loop: it queries
	// allocated blocks in batches (each bounded by maxResults) and sends each
	// batch to the client via server.Send.  The loop continues until
	// QueryFCDAllocatedBlocks signals completion by returning nextOffset == volumeCapacityBytes.
	getMetadataAllocatedInternal := func() error {
		// Validate request
		if err := validateGetMetadataAllocatedRequest(ctx, req); err != nil {
			return logger.LogNewErrorCodef(log, codes.InvalidArgument,
				"validation for GetMetadataAllocated Request: %+v has failed. Error: %v",
				logger.RedactCSIRequest(req), err)
		}

		snapshotID := req.GetSnapshotId()
		startingOffset := req.GetStartingOffset()
		maxResults := (uint32)(req.GetMaxResults())
		if maxResults == 0 || maxResults > defaultMaxResults {
			// CSI spec: If zero, the Plugin MUST choose a reasonable maximum number of results.
			maxResults = defaultMaxResults
		}

		// Parse snapshot ID to get volume ID and snapshot handle
		// CSI snapshot ID format: "volumeID+snapshotID"
		volumeID, cnsSnapshotID, err := common.ParseCSISnapshotID(snapshotID)
		if err != nil {
			return logger.LogNewErrorCodef(log, codes.InvalidArgument,
				"failed to parse snapshot ID %s: %v", snapshotID, err)
		}

		log.Infof("GetMetadataAllocated: querying allocated blocks for volume %s, snapshot %s, offset %d, max %d",
			volumeID, cnsSnapshotID, startingOffset, maxResults)

		volumeCapacityBytes, err := c.getSnapshotVolumeCapacityBytes(ctx, volumeID, cnsSnapshotID)
		if err != nil {
			return err
		}

		// GetMetadataAllocated is a server-streaming RPC. The CSI spec requires
		// the plugin to stream ALL allocated blocks from startingOffset until the
		// data is exhausted, sending each batch (bounded by maxResults) as a
		// separate server.Send() message.
		//
		// The disk-area query returns nextOffset < volumeCapacityBytes when more disk remains.
		// We loop and re-query from nextOffset until
		// nextOffset == volumeCapacityBytes (all blocks delivered).
		currentOffset := uint64(startingOffset)
		totalBlocks := 0
		useLegacyQuery := false
		volumeManager := c.manager.VolumeManager
		for firstPage := true; ; firstPage = false {
			var allocatedAreas []cnsvolume.DiskArea
			var nextOffset uint64
			var err error
			if !useLegacyQuery {
				allocatedAreas, nextOffset, err = volumeManager.QueryFCDAllocatedBlocks(
					ctx, volumeID, cnsSnapshotID, currentOffset)
				if status.Code(err) == codes.Unimplemented {
					// A later CNS failure is specific to this stream. Keep its extent source consistent.
					if !firstPage {
						return logger.LogNewErrorCodef(log, codes.Internal,
							"CNS allocated block query became unsupported at offset %d: %s",
							currentOffset, status.Convert(err).Message())
					}
					log.Debugf("GetMetadataAllocated: switching to QueryChangedDiskAreas for volume %s, snapshot %s, at offset %d",
						volumeID, cnsSnapshotID, currentOffset)
					useLegacyQuery = true
				}
			}
			if useLegacyQuery {
				allocatedAreas, nextOffset, err = volumeManager.QueryFCDChangedBlocks(
					ctx, volumeID, cnsSnapshotID, "*", currentOffset)
			}
			if err != nil {
				return logger.LogNewErrorCodef(log, cbtQueryErrorToCSICode(err),
					"failed to query allocated blocks: %v", err)
			}

			for i := 0; i < len(allocatedAreas); i += int(maxResults) {
				end := i + int(maxResults)
				if end > len(allocatedAreas) {
					end = len(allocatedAreas)
				}
				batch := allocatedAreas[i:end]

				// Convert to CSI response format
				blockMetadata := make([]*csi.BlockMetadata, 0, len(batch))
				for _, area := range batch {
					blockMetadata = append(blockMetadata, &csi.BlockMetadata{
						ByteOffset: int64(area.Offset),
						SizeBytes:  int64(area.Length),
					})
				}

				resp := &csi.GetMetadataAllocatedResponse{
					BlockMetadata:       blockMetadata,
					VolumeCapacityBytes: int64(volumeCapacityBytes),
					BlockMetadataType:   csi.BlockMetadataType_VARIABLE_LENGTH,
				}
				if err := server.Send(resp); err != nil {
					return logger.LogNewErrorCodef(log, codes.Internal,
						"failed to send allocated metadata to client: %v", err)
				}
			}

			totalBlocks += len(allocatedAreas)

			if nextOffset == uint64(volumeCapacityBytes) {
				// All blocks from startingOffset have been streamed.
				break
			}
			currentOffset = nextOffset
		}

		// If no blocks are found, send an empty response to indicate that the snapshot is empty.
		if totalBlocks == 0 {
			resp := &csi.GetMetadataAllocatedResponse{
				BlockMetadata:       nil,
				VolumeCapacityBytes: int64(volumeCapacityBytes),
				BlockMetadataType:   csi.BlockMetadataType_VARIABLE_LENGTH,
			}
			if err := server.Send(resp); err != nil {
				return logger.LogNewErrorCodef(log, codes.Internal,
					"failed to send allocated metadata to client: %v", err)
			}
		}

		log.Infof("GetMetadataAllocated succeeded for snapshot %s, streamed %d allocated blocks total",
			snapshotID, totalBlocks)
		return nil
	}

	err := getMetadataAllocatedInternal()
	if err != nil {
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, "GetMetadataAllocated",
			prometheus.PrometheusFailStatus, "NotComputed").Observe(time.Since(start).Seconds())
		return err
	}
	prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, "GetMetadataAllocated",
		prometheus.PrometheusPassStatus, "").Observe(time.Since(start).Seconds())
	return nil
}

// GetMetadataDelta returns the metadata for the changed blocks between two snapshots using
// FCD VSLM APIs. This implementation uses Go through govmomi's VSLM package.
//
// vSphere semantics for the request fields:
//   - base_snapshot_id is the vSphere CBT change-id of the base snapshot (the
//     `csi.vsphere.volume/change-id` annotation on the VolumeSnapshot in both guest and
//     supervisor clusters). Backup software is expected to persist that
//     change-id in its own catalog and pass it back here. We do not look it up from the base
//     VolumeSnapshot because the base snapshot may have been deleted (vSphere best practice).
//   - target_snapshot_id is the CSI snapshot handle of the target snapshot ("volID+snapID");
//     the target snapshot must still exist for VSLM to query its blocks.
//
// The volume ID is therefore taken from target_snapshot_id only.
func (c *controller) GetMetadataDelta(req *csi.GetMetadataDeltaRequest,
	server csi.SnapshotMetadata_GetMetadataDeltaServer) error {

	ctx := server.Context()
	ctx = logger.NewContextWithLogger(ctx)
	log := logger.GetLogger(ctx)
	log.Infof("GetMetadataDelta: called with args %+v", logger.RedactCSIRequest(req))

	// Check if CBT feature is enabled.
	//
	// See GetMetadataAllocated above for the wcp / wcpguest split: on
	// Supervisor we gate on the CSI_Backup_API WCP capability, while pvCSI
	// gates on common.CSI_Backup_API_FSS which maps to the same capability.
	isCSIBackupAPIEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.CSI_Backup_API)
	if !isCSIBackupAPIEnabled {
		return logger.LogNewErrorCode(log, codes.Unimplemented,
			"GetMetadataDelta is not supported because the "+common.CSI_Backup_API+" capability is not enabled")
	}

	start := time.Now()
	volumeType := prometheus.PrometheusBlockVolumeType

	// getMetadataDeltaInternal performs the full streaming loop: it queries
	// changed blocks in batches (each bounded by maxResults) and sends each
	// batch to the client via server.Send.  The loop continues until
	// QueryFCDChangedBlocks signals completion by returning nextOffset == volumeCapacityBytes.
	getMetadataDeltaInternal := func() error {
		// Validate request
		if err := validateGetMetadataDeltaRequest(ctx, req); err != nil {
			return logger.LogNewErrorCodef(log, codes.InvalidArgument,
				"validation for GetMetadataDelta Request: %+v has failed. Error: %v",
				logger.RedactCSIRequest(req), err)
		}

		// base_snapshot_id is the vSphere change-id, an opaque string. Pass it straight to
		// VSLM.QueryChangedDiskAreas without parsing.
		baseChangeID := req.GetBaseSnapshotId()
		targetSnapshotID := req.GetTargetSnapshotId()
		startingOffset := req.GetStartingOffset()
		maxResults := (uint32)(req.GetMaxResults())
		if maxResults == 0 || maxResults > defaultMaxResults {
			// CSI spec: If zero, the Plugin MUST choose a reasonable maximum number of results.
			maxResults = defaultMaxResults
		}

		// Only the target snapshot ID is parsed for volume ID lookup; the target snapshot
		// must exist on the Supervisor for VSLM to query its blocks.
		volumeID, targetCnsSnapshotID, err := common.ParseCSISnapshotID(targetSnapshotID)
		if err != nil {
			return logger.LogNewErrorCodef(log, codes.InvalidArgument,
				"failed to parse target snapshot ID %s: %v", targetSnapshotID, err)
		}

		log.Infof("GetMetadataDelta: querying changed blocks for volume %s, "+
			"target snapshot %s, base change-id %s, offset %d, max %d",
			volumeID, targetCnsSnapshotID, baseChangeID, startingOffset, maxResults)

		volumeCapacityBytes, err := c.getSnapshotVolumeCapacityBytes(ctx, volumeID, targetCnsSnapshotID)
		if err != nil {
			return err
		}

		// GetMetadataDelta is a server-streaming RPC. The CSI spec requires the
		// plugin to stream ALL changed blocks from startingOffset until the data
		// is exhausted, sending each batch (bounded by maxResults) as a separate
		// server.Send() message.
		//
		// QueryFCDChangedBlocks signals that a batch is not the last one by
		// returning nextOffset < volumeCapacityBytes. We loop and re-query from nextOffset until
		// nextOffset == volumeCapacityBytes (all blocks delivered).
		currentOffset := uint64(startingOffset)
		totalBlocks := 0
		for {
			changedAreas, nextOffset, err := c.manager.VolumeManager.QueryFCDChangedBlocks(
				ctx, volumeID, targetCnsSnapshotID, baseChangeID, currentOffset)
			if err != nil {
				return logger.LogNewErrorCodef(log, cbtQueryErrorToCSICode(err),
					"failed to query changed blocks: %v", err)
			}

			for i := 0; i < len(changedAreas); i += int(maxResults) {
				end := i + int(maxResults)
				if end > len(changedAreas) {
					end = len(changedAreas)
				}
				batch := changedAreas[i:end]

				// Convert to CSI response format
				blockMetadata := make([]*csi.BlockMetadata, 0, len(batch))
				for _, area := range batch {
					blockMetadata = append(blockMetadata, &csi.BlockMetadata{
						ByteOffset: int64(area.Offset),
						SizeBytes:  int64(area.Length),
					})
				}

				resp := &csi.GetMetadataDeltaResponse{
					BlockMetadata:       blockMetadata,
					VolumeCapacityBytes: int64(volumeCapacityBytes),
					BlockMetadataType:   csi.BlockMetadataType_VARIABLE_LENGTH,
				}
				if err := server.Send(resp); err != nil {
					return logger.LogNewErrorCodef(log, codes.Internal,
						"failed to send delta metadata to client: %v", err)
				}
			}

			totalBlocks += len(changedAreas)

			if nextOffset == uint64(volumeCapacityBytes) {
				// All blocks from startingOffset have been streamed.
				break
			}
			currentOffset = nextOffset
		}

		// If no blocks are found, send an empty response to indicate that the snapshot delta is empty.
		if totalBlocks == 0 {
			resp := &csi.GetMetadataDeltaResponse{
				BlockMetadata:       nil,
				VolumeCapacityBytes: int64(volumeCapacityBytes),
				BlockMetadataType:   csi.BlockMetadataType_VARIABLE_LENGTH,
			}
			if err := server.Send(resp); err != nil {
				return logger.LogNewErrorCodef(log, codes.Internal,
					"failed to send delta metadata to client: %v", err)
			}
		}

		log.Infof("GetMetadataDelta succeeded for target snapshot %s, streamed %d changed blocks total",
			targetSnapshotID, totalBlocks)
		return nil
	}

	err := getMetadataDeltaInternal()
	if err != nil {
		prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, "GetMetadataDelta",
			prometheus.PrometheusFailStatus, "NotComputed").Observe(time.Since(start).Seconds())
		return err
	}
	prometheus.CsiControlOpsHistVec.WithLabelValues(volumeType, "GetMetadataDelta",
		prometheus.PrometheusPassStatus, "").Observe(time.Since(start).Seconds())
	return nil
}

// validateGetMetadataAllocatedRequest validates the GetMetadataAllocated request
func validateGetMetadataAllocatedRequest(ctx context.Context, req *csi.GetMetadataAllocatedRequest) error {
	log := logger.GetLogger(ctx)

	if req == nil {
		return fmt.Errorf("GetMetadataAllocated request is nil")
	}

	if req.SnapshotId == "" {
		return fmt.Errorf("snapshot ID is required")
	}

	if req.StartingOffset < 0 {
		return fmt.Errorf("starting_offset must be a non-negative value, got %d", req.StartingOffset)
	}

	if req.MaxResults < 0 {
		return fmt.Errorf("max_results must be a non-negative value, got %d", req.MaxResults)
	}

	log.Debugf("GetMetadataAllocated request validation passed")
	return nil
}

// validateGetMetadataDeltaRequest validates the GetMetadataDelta request.
func validateGetMetadataDeltaRequest(ctx context.Context, req *csi.GetMetadataDeltaRequest) error {
	log := logger.GetLogger(ctx)

	if req == nil {
		return fmt.Errorf("GetMetadataDelta request is nil")
	}

	if req.BaseSnapshotId == "" {
		return fmt.Errorf("base snapshot ID (vSphere change-id) is required")
	}

	if !common.IsValidChangeId(req.BaseSnapshotId) {
		return fmt.Errorf("base_snapshot_id %q has invalid format; provide a valid vSphere changeID",
			req.BaseSnapshotId)
	}

	if req.TargetSnapshotId == "" {
		return fmt.Errorf("target snapshot ID is required")
	}

	if req.StartingOffset < 0 {
		return fmt.Errorf("starting_offset must be a non-negative value, got %d", req.StartingOffset)
	}

	if req.MaxResults < 0 {
		return fmt.Errorf("max_results must be a non-negative value, got %d", req.MaxResults)
	}

	log.Debugf("GetMetadataDelta request validation passed")
	return nil
}
