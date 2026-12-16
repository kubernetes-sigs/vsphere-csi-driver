/*
Copyright 2020 The Kubernetes Authors.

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

package nfsdriver

import (
	"context"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"k8s.io/klog/v2"
)

// ControllerServer controller server setting
type ControllerServer struct {
	Driver *Driver
	csi.UnimplementedControllerServer
}

// nfsVolume is an internal representation of a volume
// created by the provisioner.
type nfsVolume struct {
	// Volume id
	id string
	// Address of the NFS server.
	// Matches paramServer.
	server string
	// Base directory of the NFS server to create volumes under
	// Matches paramShare.
	baseDir string
	// Subdirectory of the NFS server to create volumes under
	subDir string
	// size of volume
	size int64
	// pv name when subDir is not empty
	uuid string
	// on delete action
	onDelete string
}

// nfsSnapshot is an internal representation of a volume snapshot
// created by the provisioner.
type nfsSnapshot struct {
	// Snapshot id.
	id string
	// Address of the NFS server.
	// Matches paramServer.
	server string
	// Base directory of the NFS server to create snapshots under
	// Matches paramShare.
	baseDir string
	// Snapshot name.
	uuid string
	// Source volume.
	src string
}

func (snap nfsSnapshot) archiveName(enableCompression bool) string {
	if enableCompression {
		return fmt.Sprintf("%v.tar.gz", snap.src)
	}
	return fmt.Sprintf("%v.tar", snap.src)
}

// sourceVolumeIDFileName is the name of the file, next to the archive, that holds the ID of the
// volume the snapshot was cut from. DEVIATION FROM VENDORED UPSTREAM: upstream records nothing,
// and the snapshot ID names only the source's directory, not its export or full ID.
func (snap nfsSnapshot) sourceVolumeIDFileName() string {
	return fmt.Sprintf("%v.source-volume-id", snap.src)
}

// Ordering of elements in the CSI volume id.
// ID is of the form {server}/{baseDir}/{subDir}.
// TODO: This volume id format limits baseDir and
// subDir to only be one directory deep.
// Adding a new element should always go at the end
// before totalIDElements
const (
	idServer = iota
	idBaseDir
	idSubDir
	idUUID
	idOnDelete
	totalIDElements // Always last
)

// Ordering of elements in the CSI snapshot id.
// ID is of the form {server}/{baseDir}/{snapName}/{srcVolumeName}.
// Adding a new element should always go at the end
// before totalSnapIDElements
const (
	idSnapServer = iota
	idSnapBaseDir
	idSnapUUID
	idSnapArchivePath
	idSnapArchiveName
	totalIDSnapElements // Always last
)

// CreateVolume create a volume
func (cs *ControllerServer) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (
	*csi.CreateVolumeResponse, error) {
	name := req.GetName()
	if len(name) == 0 {
		return nil, status.Error(codes.InvalidArgument, "CreateVolume name must be provided")
	}

	if err := isValidVolumeCapabilities(req.GetVolumeCapabilities()); err != nil {
		return nil, status.Errorf(codes.InvalidArgument,
			"invalid volume capabilities for CreateVolume of volume %q: %v", name, err)
	}

	mountPermissions := cs.Driver.mountPermissions
	reqCapacity := req.GetCapacityRange().GetRequiredBytes()
	parameters := req.GetParameters()
	if parameters == nil {
		parameters = make(map[string]string)
	}
	// validate parameters (case-insensitive)
	for k, v := range parameters {
		switch strings.ToLower(k) {
		case paramServer:
		case paramShare:
		case paramSubDir:
		case paramOnDelete:
		case pvcNamespaceKey:
		case pvcNameKey:
		case pvNameKey:
			// no op
		case mountPermissionsField:
			if v != "" {
				var err error
				if mountPermissions, err = strconv.ParseUint(v, 8, 32); err != nil {
					return nil, status.Errorf(codes.InvalidArgument,
						"invalid mountPermissions %q in StorageClass: must be an octal file mode such as 0777", v)
				}
			}
		default:
			return nil, status.Errorf(codes.InvalidArgument,
				"parameter %q is not supported in the StorageClass for NFS volumes; "+
					"supported parameters are: server, share, subDir, onDelete, mountPermissions", k)
		}
	}

	if acquired := cs.Driver.volumeLocks.TryAcquire(name); !acquired {
		return nil, status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, name)
	}
	defer cs.Driver.volumeLocks.Release(name)

	nfsVol, err := newNFSVolume(name, reqCapacity, parameters, cs.Driver.defaultOnDeletePolicy)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument,
			"invalid parameters for CreateVolume of volume %q: %v", name, err)
	}

	volCap := getVolumeCapabilityFromSecret(name, req.GetSecrets())
	if len(req.GetVolumeCapabilities()) > 0 {
		volCap = req.GetVolumeCapabilities()[0]
	}
	// Mount nfs base share so we can create a subdirectory
	if err = cs.internalMount(ctx, nfsVol, parameters, volCap); err != nil {
		return nil, status.Errorf(mountErrorCode(err), "failed to mount nfs server: %v", err)
	}
	defer func() {
		if err = cs.internalUnmount(ctx, nfsVol); err != nil {
			klog.Warningf("failed to unmount nfs server: %v", err)
		}
	}()

	// Create subdirectory under base-dir
	internalVolumePath := getInternalVolumePath(cs.Driver.workingMountDir, nfsVol)
	// Only a directory created by this call may be removed again if populating it fails. One
	// that was already there belongs to an earlier, possibly successful, attempt of the same
	// volume, whose data must not be deleted.
	_, statErr := os.Lstat(internalVolumePath)
	createdByThisCall := os.IsNotExist(statErr)
	if err = os.MkdirAll(internalVolumePath, 0777); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to make subdirectory: %v", err)
	}

	if mountPermissions > 0 {
		// Reset directory permissions because of umask problems
		if err := chmodIfPermissionMismatch(internalVolumePath, uint32(mountPermissions)); err != nil {
			klog.Warningf("failed to chmod subdirectory: %v", err)
		}
	}

	if req.GetVolumeContentSource() != nil {
		// A copy can outlast the provisioner's timeout. Its retries are refused with Aborted while
		// the copy holds the volume lock (TryAcquire above); one that comes after the copy finished
		// must not copy again, which would only time out again, so a volume this process has
		// finished populating is returned as it is. The volume ID does not name the content source,
		// so the cache records it: a request with another source is for a different volume, which
		// the CSI spec says to refuse with AlreadyExists.
		source := contentSourceKey(req.GetVolumeContentSource())
		populated, cacheErr := cs.Driver.volPopulatedCache.Get(nfsVol.id, CacheReadTypeDefault)
		if cacheErr != nil {
			return nil, status.Errorf(codes.Internal, "%v", cacheErr)
		}
		if populated != nil && !createdByThisCall {
			if populatedFrom, _ := populated.(string); populatedFrom != source {
				return nil, status.Errorf(codes.AlreadyExists,
					"volume %s already exists and was populated from %s, not from %s", nfsVol.id, populatedFrom, source)
			}
			klog.V(2).Infof("CreateVolume: volume %s is already populated from its content source", nfsVol.id)
		} else {
			if err := cs.copyVolume(ctx, req, nfsVol); err != nil {
				// Leaving the half-populated directory would make the provisioner's retry find the
				// directory, copy again over a partial result and report success.
				if createdByThisCall {
					cs.removeFailedVolumeDir(nfsVol, internalVolumePath)
				}
				return nil, err
			}
			cs.Driver.volPopulatedCache.Set(nfsVol.id, source)
		}
	}

	setKeyValueInMap(parameters, paramSubDir, nfsVol.subDir)
	return &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      nfsVol.id,
			CapacityBytes: 0, // by setting it to zero, Provisioner will use PVC requested size as PV size
			VolumeContext: parameters,
			ContentSource: req.GetVolumeContentSource(),
		},
	}, nil
}

// DeleteVolume delete a volume
func (cs *ControllerServer) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (
	*csi.DeleteVolumeResponse, error) {
	volumeID := req.GetVolumeId()
	if volumeID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume id is empty")
	}
	nfsVol, err := getNfsVolFromID(volumeID)
	if err != nil {
		// An invalid ID should be treated as doesn't exist
		klog.Warningf("failed to get nfs volume for volume id %v deletion: %v", volumeID, err)
		return &csi.DeleteVolumeResponse{}, nil
	}

	if nfsVol.onDelete == "" {
		nfsVol.onDelete = cs.Driver.defaultOnDeletePolicy
	}

	if acquired := cs.Driver.volumeLocks.TryAcquire(volumeID); !acquired {
		return nil, status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, volumeID)
	}
	defer cs.Driver.volumeLocks.Release(volumeID)

	if !strings.EqualFold(nfsVol.onDelete, retain) {
		// check whether volumeID is in the cache
		cache, err := cs.Driver.volDeletionCache.Get(volumeID, CacheReadTypeDefault)
		if err != nil {
			return nil, status.Errorf(codes.Internal,
				"failed to read volume deletion cache for volume %q: %v", volumeID, err)
		}
		if cache != nil {
			klog.V(2).Infof("DeleteVolume: volume %s is already deleted", volumeID)
			return &csi.DeleteVolumeResponse{}, nil
		}
		// mount nfs base share so we can delete the subdirectory
		volCap := getVolumeCapabilityFromSecret(volumeID, req.GetSecrets())
		if err = cs.internalMount(ctx, nfsVol, nil, volCap); err != nil {
			return nil, status.Errorf(mountErrorCode(err), "failed to mount nfs server: %v", err)
		}
		defer func() {
			if err = cs.internalUnmount(ctx, nfsVol); err != nil {
				klog.Warningf("failed to unmount nfs server: %v", err)
			}
		}()

		internalVolumePath := getInternalVolumePath(cs.Driver.workingMountDir, nfsVol)
		mountPath := getInternalMountPath(cs.Driver.workingMountDir, nfsVol)
		if !pathIsStrictlyInside(mountPath, internalVolumePath) {
			return nil, status.Errorf(codes.Internal,
				"refusing to delete %q, which is not inside mount %q", internalVolumePath, mountPath)
		}

		if strings.EqualFold(nfsVol.onDelete, archive) {
			if err = archiveVolumeDir(cs.Driver, nfsVol, internalVolumePath); err != nil {
				return nil, err
			}
			// A volume directory under a subDir (<subDir>/<pv name>) leaves its parent behind once
			// it is moved to the archived- tree. Remove the parents that are now empty, as the
			// delete branch does. The volume is already archived, so a failure here is only logged.
			if err := removeEmptyDirs(mountPath, filepath.Dir(internalVolumePath)); err != nil {
				klog.Warningf("DeleteVolume: failed to remove empty parents of %s: %v", internalVolumePath, err)
			}
		} else {
			klog.V(2).Infof("removing subdirectory at %v", internalVolumePath)
			if err = removeAllInside(mountPath, internalVolumePath); err != nil {
				return nil, status.Errorf(codes.Internal, "delete subdirectory(%s) failed with %v", internalVolumePath, err)
			}

			parentDir := filepath.Dir(internalVolumePath)
			klog.V(2).Infof("DeleteVolume: removing empty directories in %s", parentDir)
			if err = removeEmptyDirs(getInternalMountPath(cs.Driver.workingMountDir, nfsVol), parentDir); err != nil {
				return nil, status.Errorf(codes.Internal, "failed to remove empty directories: %v", err)
			}
		}
	} else {
		klog.V(2).Infof("DeleteVolume: volume(%s) is set to retain, not deleting/archiving subdirectory", volumeID)
	}

	cs.Driver.volDeletionCache.Set(volumeID, "")
	return &csi.DeleteVolumeResponse{}, nil
}

func (cs *ControllerServer) ControllerPublishVolume(_ context.Context, _ *csi.ControllerPublishVolumeRequest) (
	*csi.ControllerPublishVolumeResponse, error) {
	return nil, status.Error(codes.Unimplemented,
		"ControllerPublishVolume is not supported by the guest NFS driver")
}

func (cs *ControllerServer) ControllerUnpublishVolume(_ context.Context, _ *csi.ControllerUnpublishVolumeRequest) (
	*csi.ControllerUnpublishVolumeResponse, error) {
	return nil, status.Error(codes.Unimplemented,
		"ControllerUnpublishVolume is not supported by the guest NFS driver")
}

func (cs *ControllerServer) ControllerGetVolume(_ context.Context, _ *csi.ControllerGetVolumeRequest) (
	*csi.ControllerGetVolumeResponse, error) {
	return nil, status.Error(codes.Unimplemented,
		"ControllerGetVolume is not supported by the guest NFS driver")
}

func (cs *ControllerServer) ValidateVolumeCapabilities(_ context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (
	*csi.ValidateVolumeCapabilitiesResponse, error) {
	if len(req.GetVolumeId()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume ID missing in request")
	}
	if err := isValidVolumeCapabilities(req.GetVolumeCapabilities()); err != nil {
		return nil, status.Errorf(codes.InvalidArgument,
			"invalid volume capabilities for ValidateVolumeCapabilities of volume %q: %v", req.GetVolumeId(), err)
	}

	return &csi.ValidateVolumeCapabilitiesResponse{
		Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
			VolumeCapabilities: req.GetVolumeCapabilities(),
		},
		Message: "",
	}, nil
}

func (cs *ControllerServer) ListVolumes(_ context.Context, _ *csi.ListVolumesRequest) (
	*csi.ListVolumesResponse, error) {
	return nil, status.Error(codes.Unimplemented,
		"ListVolumes is not supported by the guest NFS driver")
}

func (cs *ControllerServer) GetCapacity(_ context.Context, _ *csi.GetCapacityRequest) (
	*csi.GetCapacityResponse, error) {
	return nil, status.Error(codes.Unimplemented,
		"GetCapacity is not supported by the guest NFS driver")
}

func (d *Driver) ControllerModifyVolume(_ context.Context, _ *csi.ControllerModifyVolumeRequest) (
	*csi.ControllerModifyVolumeResponse, error) {
	return nil, status.Error(codes.Unimplemented,
		"ControllerModifyVolume is not supported by the guest NFS driver")
}

// ControllerGetCapabilities implements the default GRPC callout.
// Default supports all capabilities
func (cs *ControllerServer) ControllerGetCapabilities(_ context.Context, _ *csi.ControllerGetCapabilitiesRequest) (
	*csi.ControllerGetCapabilitiesResponse, error) {
	return &csi.ControllerGetCapabilitiesResponse{
		Capabilities: cs.Driver.cscap,
	}, nil
}

func (cs *ControllerServer) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (
	*csi.CreateSnapshotResponse, error) {
	if len(req.GetName()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "CreateSnapshot name must be provided")
	}
	if len(req.GetSourceVolumeId()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "CreateSnapshot source volume ID must be provided")
	}

	srcVol, err := getNfsVolFromID(req.GetSourceVolumeId())
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "source volume ID %q is not a valid guest NFS volume ID: %v",
			req.GetSourceVolumeId(), err)
	}
	snapshot, err := newNFSSnapshot(req.GetName(), req.GetParameters(), srcVol)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "failed to build snapshot %q from source volume %q: %v",
			req.GetName(), req.GetSourceVolumeId(), err)
	}

	// A retry of a snapshot whose response was lost, typically because archiving outlasted the
	// snapshotter's timeout, must not write the archive while the first attempt still does.
	if acquired := cs.Driver.volumeLocks.TryAcquire(snapshot.id); !acquired {
		return nil, status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, snapshot.id)
	}
	defer cs.Driver.volumeLocks.Release(snapshot.id)

	snapVol := volumeFromSnapshot(snapshot)
	volCap := getVolumeCapabilityFromSecret(req.GetSourceVolumeId(), req.GetSecrets())
	if err = cs.internalMount(ctx, snapVol, req.GetParameters(), volCap); err != nil {
		return nil, status.Errorf(mountErrorCode(err), "failed to mount snapshot nfs server: %v", err)
	}
	defer func() {
		if err = cs.internalUnmount(ctx, snapVol); err != nil {
			klog.Warningf("failed to unmount snapshot nfs server: %v", err)
		}
	}()
	snapInternalVolPath := getInternalVolumePath(cs.Driver.workingMountDir, snapVol)
	if err = os.MkdirAll(snapInternalVolPath, 0777); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to make subdirectory: %v", err)
	}
	if err := validateSnapshot(snapInternalVolPath, snapshot, cs.Driver.enableSnapshotCompression); err != nil {
		return nil, err
	}

	dstPath := filepath.Join(snapInternalVolPath, snapshot.archiveName(cs.Driver.enableSnapshotCompression))
	// The archive gets its final name only once it is complete, so one that exists is this snapshot,
	// cut by an earlier attempt. Archiving again would replace it with a later copy of the volume.
	if fi, err := os.Stat(dstPath); err == nil {
		klog.V(2).Infof("CreateSnapshot: archive %s of snapshot %s already exists", dstPath, snapshot.id)
		return snapshotResponse(snapshot, srcVol, fi), nil
	}
	partialPath := dstPath + partialArchiveSuffix
	sourceIDPath := filepath.Join(snapInternalVolPath, snapshot.sourceVolumeIDFileName())
	archived := false
	defer func() {
		if !archived {
			removeFailedSnapshot(snapInternalVolPath, partialPath, sourceIDPath)
		}
	}()

	if err = cs.internalMount(ctx, srcVol, req.GetParameters(), volCap); err != nil {
		return nil, status.Errorf(mountErrorCode(err), "failed to mount src nfs server: %v", err)
	}
	defer func() {
		if err = cs.internalUnmount(ctx, srcVol); err != nil {
			klog.Warningf("failed to unmount src nfs server: %v", err)
		}
	}()

	srcPath := getInternalVolumePath(cs.Driver.workingMountDir, srcVol)

	klog.V(2).Infof("tar %v -> %v", srcPath, partialPath)
	if cs.Driver.useTarCommandInSnapshot {
		var tarArgs []string
		if cs.Driver.enableSnapshotCompression {
			tarArgs = []string{"-C", srcPath, "-czvf", partialPath, "."}
		} else {
			tarArgs = []string{"-C", srcPath, "-cvf", partialPath, "."}
		}
		if out, err := exec.Command("tar", tarArgs...).CombinedOutput(); err != nil {
			return nil, status.Errorf(codes.Internal, "failed to create archive for snapshot: %v: %v", err, string(out))
		}
	} else {
		if err := TarPack(srcPath, partialPath, cs.Driver.enableSnapshotCompression); err != nil {
			return nil, status.Errorf(codes.Internal, "failed to create archive for snapshot: %v", err)
		}
	}
	// Written before the archive gets its final name, which is what makes the snapshot exist: a
	// complete archive therefore always has a complete record, and the record is only ever
	// rewritten while there is no complete archive, by a retry under the snapshot's lock.
	if err := os.WriteFile(sourceIDPath, []byte(srcVol.id), 0644); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to record the source volume of snapshot: %v", err)
	}
	if err := os.Rename(partialPath, dstPath); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to complete archive for snapshot: %v", err)
	}
	archived = true
	klog.V(2).Infof("tar %s -> %s complete", srcPath, dstPath)

	fi, err := os.Stat(dstPath)
	if err != nil {
		klog.Warningf("failed to determine snapshot size: %v", err)
	}
	return snapshotResponse(snapshot, srcVol, fi), nil
}

// partialArchiveSuffix marks a snapshot archive that is still being written.
const partialArchiveSuffix = ".partial"

// snapshotResponse describes snap, whose archive is archive (nil if it could not be read). The
// archive's modification time is the creation time, so every call for the snapshot reports the same.
func snapshotResponse(snap *nfsSnapshot, srcVol *nfsVolume, archive os.FileInfo) *csi.CreateSnapshotResponse {
	resp := &csi.CreateSnapshotResponse{
		Snapshot: &csi.Snapshot{
			SnapshotId:     snap.id,
			SourceVolumeId: srcVol.id,
			CreationTime:   timestamppb.Now(),
			ReadyToUse:     true,
		},
	}
	if archive != nil {
		resp.Snapshot.SizeBytes = archive.Size()
		resp.Snapshot.CreationTime = timestamppb.New(archive.ModTime())
	}
	return resp
}

// removeFailedSnapshot removes what a failed CreateSnapshot left on the NFS server. The snapshot
// was never reported, so the snapshotter has no ID to call DeleteSnapshot with, and nothing else
// would remove it. The directory is removed only if that leaves it empty.
func removeFailedSnapshot(snapDir, partialPath, sourceIDPath string) {
	if err := os.Remove(partialPath); err != nil && !os.IsNotExist(err) {
		klog.Warningf("failed to remove partial snapshot archive %s: %v", partialPath, err)
	}
	if err := os.Remove(sourceIDPath); err != nil && !os.IsNotExist(err) {
		klog.Warningf("failed to remove the source volume record %s of a failed snapshot: %v", sourceIDPath, err)
	}
	if err := os.Remove(snapDir); err != nil && !os.IsNotExist(err) {
		klog.V(4).Infof("not removing snapshot directory %s: %v", snapDir, err)
	}
}

func (cs *ControllerServer) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (
	*csi.DeleteSnapshotResponse, error) {
	if len(req.GetSnapshotId()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Snapshot ID is required for deletion")
	}
	snap, err := getNfsSnapFromID(req.GetSnapshotId())
	if err != nil {
		// An invalid ID should be treated as doesn't exist
		klog.Warningf("failed to get nfs snapshot for id %v deletion: %v", req.GetSnapshotId(), err)
		return &csi.DeleteSnapshotResponse{}, nil
	}

	volCap := getVolumeCapabilityFromSecret(req.SnapshotId, req.GetSecrets())
	vol := volumeFromSnapshot(snap)
	if err = cs.internalMount(ctx, vol, nil, volCap); err != nil {
		return nil, status.Errorf(mountErrorCode(err), "failed to mount nfs server for snapshot deletion: %v", err)
	}
	defer func() {
		if err = cs.internalUnmount(ctx, vol); err != nil {
			klog.Warningf("failed to unmount nfs server after snapshot deletion: %v", err)
		}
	}()

	// delete snapshot archive
	internalVolumePath := getInternalVolumePath(cs.Driver.workingMountDir, vol)
	mountPath := getInternalMountPath(cs.Driver.workingMountDir, vol)
	if !pathIsStrictlyInside(mountPath, internalVolumePath) {
		return nil, status.Errorf(codes.Internal,
			"refusing to delete %q, which is not inside mount %q", internalVolumePath, mountPath)
	}
	klog.V(2).Infof("Removing snapshot archive at %v", internalVolumePath)
	if err = removeAllInside(mountPath, internalVolumePath); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to delete subdirectory: %v", err)
	}

	return &csi.DeleteSnapshotResponse{}, nil
}

func (cs *ControllerServer) ListSnapshots(_ context.Context, _ *csi.ListSnapshotsRequest) (
	*csi.ListSnapshotsResponse, error) {
	return nil, status.Error(codes.Unimplemented,
		"ListSnapshots is not supported by the guest NFS driver")
}

func (cs *ControllerServer) ControllerExpandVolume(_ context.Context, req *csi.ControllerExpandVolumeRequest) (
	*csi.ControllerExpandVolumeResponse, error) {
	if len(req.GetVolumeId()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume ID missing in request")
	}

	if req.GetCapacityRange() == nil {
		return nil, status.Error(codes.InvalidArgument, "Capacity Range missing in request")
	}

	volSizeBytes := int64(req.GetCapacityRange().GetRequiredBytes())
	klog.V(2).Infof("ControllerExpandVolume(%s) successfully, currentQuota: %d bytes", req.VolumeId, volSizeBytes)

	return &csi.ControllerExpandVolumeResponse{CapacityBytes: req.GetCapacityRange().GetRequiredBytes()}, nil
}

// Mount nfs server at base-dir
func (cs *ControllerServer) internalMount(ctx context.Context, vol *nfsVolume, volumeContext map[string]string,
	volCap *csi.VolumeCapability) error {
	if volCap == nil {
		volCap = &csi.VolumeCapability{
			AccessType: &csi.VolumeCapability_Mount{
				Mount: &csi.VolumeCapability_MountVolume{},
			},
		}
	}

	sharePath := filepath.Join(string(filepath.Separator) + vol.baseDir)
	targetPath := getInternalMountPath(cs.Driver.workingMountDir, vol)

	volContext := map[string]string{
		paramServer: vol.server,
		paramShare:  sharePath,
		// DEVIATION FROM VENDORED UPSTREAM: force mountPermissions off for internal mounts.
		// This target path is a short-lived scratch mount of the *root export*, used only so
		// the controller can mkdir/rmdir a per-volume subdirectory under it. Without this,
		// NodePublishVolume would fall back to the driver-level mountPermissions default (see
		// glue.go defaultMountPermissions) and, whenever that is non-zero, chmod the export
		// root itself — which the NFS server rejects under root_squash, failing the whole
		// mount with EACCES. The permissions we actually care about are applied to the
		// per-volume subdirectory by CreateVolume, and to the pod's target path by the real
		// (non-internal) NodePublish.
		mountPermissionsField: "0",
	}
	for k, v := range volumeContext {
		// don't set subDir, server, or share fields: only nfs-server:/share
		// should be mounted via the volume's own values across all internal
		// mount callers (CreateVolume, DeleteVolume, CreateSnapshot, etc.)
		// mountPermissions is likewise pinned to 0 above, for the reason given there.
		switch strings.ToLower(k) {
		case paramSubDir, paramServer, paramShare, mountPermissionsField:
			continue
		default:
			volContext[k] = v
		}
	}

	m := cs.Driver.scratchMounts.lock(targetPath)
	defer cs.Driver.scratchMounts.unlock(targetPath, m)
	if m.users > 0 {
		// The path names only the volume or snapshot, so volumes on two exports can want the same
		// one; sharing the mount would hand this caller the other export's directory.
		if !strings.EqualFold(m.server, vol.server) || m.share != sharePath {
			return status.Errorf(codes.Aborted, "scratch path %s is in use by another operation for %s:%s, not %s:%s",
				targetPath, m.server, m.share, vol.server, sharePath)
		}
		m.users++
		klog.V(4).Infof("internalMount: %s is already mounted for %d other operation(s)", targetPath, m.users-1)
		return nil
	}

	// volContext is deliberately not logged: it can carry user-supplied mount options.
	klog.V(2).Infof("internalMount: mounting %s:%s at scratch path %s", vol.server, sharePath, targetPath)
	_, err := cs.Driver.ns.NodePublishVolume(ctx, &csi.NodePublishVolumeRequest{
		TargetPath:       targetPath,
		VolumeContext:    volContext,
		VolumeCapability: volCap,
		VolumeId:         vol.id,
	})
	if err == nil {
		m.users = 1
		m.server, m.share = vol.server, sharePath
		return nil
	}
	return withMountHint(err)
}

// mountDeniedMessage is what mount.nfs prints when mount(2) fails with EACCES.
const mountDeniedMessage = "access denied by server"

// withMountHint adds to an "access denied by server" mount failure that it can also come from this
// container rather than the server. The controller mounts the export from inside its own container,
// where the runtime's default AppArmor profile denies mount and mount.nfs reports the same message, so
// an administrator who sees only the message looks at the export rules, which are not the problem. The
// status code is kept, since callers retry on Aborted.
func withMountHint(err error) error {
	if err == nil || !strings.Contains(err.Error(), mountDeniedMessage) {
		return err
	}
	return status.Errorf(status.Code(err), "%s. If the export allows this client, the controller container "+
		"may be unable to mount: the vsphere-csi-controller container needs root, SYS_ADMIN and an unconfined "+
		"AppArmor profile (see the guest NFS note in docs/book/troubleshooting.md)", status.Convert(err).Message())
}

// mountErrorCode is the code to fail an operation with when internalMount returned err: Aborted, which
// the caller retries, when another operation holds the scratch path, and Internal otherwise.
func mountErrorCode(err error) codes.Code {
	if status.Code(err) == codes.Aborted {
		return codes.Aborted
	}
	return codes.Internal
}

// Unmount nfs server at base-dir
func (cs *ControllerServer) internalUnmount(ctx context.Context, vol *nfsVolume) error {
	targetPath := getInternalMountPath(cs.Driver.workingMountDir, vol)

	m := cs.Driver.scratchMounts.lock(targetPath)
	defer cs.Driver.scratchMounts.unlock(targetPath, m)
	if m.users > 1 {
		m.users--
		klog.V(4).Infof("internalUnmount: leaving %s mounted for %d other operation(s)", targetPath, m.users)
		return nil
	}
	m.users = 0

	// Unmount nfs server at base-dir
	klog.V(4).Infof("internally unmounting %v", targetPath)
	_, err := cs.Driver.ns.NodeUnpublishVolume(ctx, &csi.NodeUnpublishVolumeRequest{
		VolumeId:   vol.id,
		TargetPath: targetPath,
	})
	return err
}

// scratchMounts counts the operations using each internal mount, by target path.
//
// DEVIATION FROM VENDORED UPSTREAM: upstream mounts and unmounts the target path in every
// operation. The path is named after the volume or snapshot, so operations on the same one that
// overlap (a snapshot lookup and CreateSnapshot, two restores of one snapshot, a clone and a
// snapshot of one volume, CreateVolume and the copy into it) share a mount, and the first to
// finish unmounts it, and removes the mount point, under the others. They then find no archive,
// fail to copy, or write into a directory they create again on the controller's own disk. Here
// internalMount mounts a path only if no operation has it mounted, and internalUnmount unmounts it
// only for the last one. The path does not name the export: a statically provisioned volume whose
// handle leaves the name empty gets the path of its directory, which a volume on another export can
// share. internalMount therefore shares a mount only with operations on the same export, and refuses
// the path to an operation on another one, with Aborted, until it is unmounted.
type scratchMounts struct {
	mu      sync.Mutex
	entries map[string]*scratchMount
}

// scratchMount is the state of the internal mount at one target path.
type scratchMount struct {
	// lock is held while the path is being mounted or unmounted, and guards users, server and share.
	lock sync.Mutex
	// refs is the number of callers holding or waiting for lock. Guarded by scratchMounts.mu.
	refs int
	// users is the number of internalMount calls of the path that succeeded and that no
	// internalUnmount has matched yet.
	users int
	// server and share are the export mounted at the path while users > 0.
	server, share string
}

// lock returns the state of the mount at path, locked.
func (s *scratchMounts) lock(path string) *scratchMount {
	s.mu.Lock()
	if s.entries == nil {
		s.entries = make(map[string]*scratchMount)
	}
	m := s.entries[path]
	if m == nil {
		m = &scratchMount{}
		s.entries[path] = m
	}
	m.refs++
	s.mu.Unlock()
	m.lock.Lock()
	return m
}

// unlock unlocks m, the state of the mount at path, and forgets it once the path is neither
// mounted nor waited for.
func (s *scratchMounts) unlock(path string, m *scratchMount) {
	s.mu.Lock()
	m.refs--
	if m.refs == 0 && m.users == 0 {
		// The package's "delete" constant (utils.go) shadows the builtin. The map holds only the
		// paths in use right now, so it is small.
		maps.DeleteFunc(s.entries, func(p string, _ *scratchMount) bool { return p == path })
	}
	s.mu.Unlock()
	m.lock.Unlock()
}

func (cs *ControllerServer) copyFromSnapshot(ctx context.Context, req *csi.CreateVolumeRequest,
	dstVol *nfsVolume) error {
	snap, err := getNfsSnapFromID(req.VolumeContentSource.GetSnapshot().GetSnapshotId())
	if err != nil {
		return status.Errorf(codes.NotFound, "cannot create volume %q from snapshot %q: %v",
			dstVol.id, req.VolumeContentSource.GetSnapshot().GetSnapshotId(), err)
	}
	snapVol := volumeFromSnapshot(snap)

	var volCap *csi.VolumeCapability
	if len(req.GetVolumeCapabilities()) > 0 {
		volCap = req.GetVolumeCapabilities()[0]
	}

	if err = cs.internalMount(ctx, snapVol, nil, volCap); err != nil {
		return status.Errorf(mountErrorCode(err), "failed to mount src nfs server for snapshot volume copy: %v", err)
	}
	defer func() {
		if err = cs.internalUnmount(ctx, snapVol); err != nil {
			klog.Warningf("failed to unmount src nfs server after snapshot volume copy: %v", err)
		}
	}()
	if err = cs.internalMount(ctx, dstVol, nil, volCap); err != nil {
		return status.Errorf(mountErrorCode(err), "failed to mount dst nfs server for snapshot volume copy: %v", err)
	}
	defer func() {
		if err = cs.internalUnmount(ctx, dstVol); err != nil {
			klog.Warningf("failed to unmount dst nfs server after snapshot volume copy: %v", err)
		}
	}()

	// untar snapshot archive to dst path
	snapInternalVolPath := getInternalVolumePath(cs.Driver.workingMountDir, snapVol)
	// Try compressed archive first for backward compatibility, then uncompressed
	enableCompression := true
	snapPath := filepath.Join(snapInternalVolPath, snap.archiveName(true))
	if _, err := os.Stat(snapPath); os.IsNotExist(err) {
		// Try uncompressed archive
		snapPath = filepath.Join(snapInternalVolPath, snap.archiveName(false))
		enableCompression = false
	}
	dstPath := getInternalVolumePath(cs.Driver.workingMountDir, dstVol)
	klog.V(2).Infof("copy volume from snapshot %v -> %v", snapPath, dstPath)

	if cs.Driver.useTarCommandInSnapshot {
		var tarArgs []string
		if enableCompression {
			tarArgs = []string{"-xzvf", snapPath, "-C", dstPath}
		} else {
			tarArgs = []string{"-xvf", snapPath, "-C", dstPath}
		}
		if out, err := exec.Command("tar", tarArgs...).CombinedOutput(); err != nil {
			return status.Errorf(codes.Internal, "failed to copy volume for snapshot: %v: %v", err, string(out))
		}
	} else {
		if err := TarUnpack(snapPath, dstPath, enableCompression); err != nil {
			return status.Errorf(codes.Internal, "failed to copy volume for snapshot: %v", err)
		}
	}
	klog.V(2).Infof("volume copied from snapshot %v -> %v", snapPath, dstPath)
	return nil
}

func (cs *ControllerServer) copyFromVolume(ctx context.Context, req *csi.CreateVolumeRequest, dstVol *nfsVolume) error {
	srcVol, err := getNfsVolFromID(req.GetVolumeContentSource().GetVolume().GetVolumeId())
	if err != nil {
		return status.Errorf(codes.NotFound, "cannot create volume %q from source volume %q: %v",
			dstVol.id, req.GetVolumeContentSource().GetVolume().GetVolumeId(), err)
	}
	// Note that the source path must include trailing '/.', can't use 'filepath.Join()' as it performs path cleaning
	srcPath := fmt.Sprintf("%v/.", getInternalVolumePath(cs.Driver.workingMountDir, srcVol))
	dstPath := getInternalVolumePath(cs.Driver.workingMountDir, dstVol)
	klog.V(2).Infof("copy volume from volume %v -> %v", srcPath, dstPath)

	var volCap *csi.VolumeCapability
	if len(req.GetVolumeCapabilities()) > 0 {
		volCap = req.GetVolumeCapabilities()[0]
	}
	if err = cs.internalMount(ctx, srcVol, nil, volCap); err != nil {
		return status.Errorf(mountErrorCode(err), "failed to mount src nfs server: %v", err)
	}
	defer func() {
		if err = cs.internalUnmount(ctx, srcVol); err != nil {
			klog.Warningf("failed to unmount nfs server: %v", err)
		}
	}()
	if err = cs.internalMount(ctx, dstVol, nil, volCap); err != nil {
		return status.Errorf(mountErrorCode(err), "failed to mount dst nfs server: %v", err)
	}
	defer func() {
		if err = cs.internalUnmount(ctx, dstVol); err != nil {
			klog.Warningf("failed to unmount dst nfs server: %v", err)
		}
	}()

	// recursive 'cp' with '-a' to handle symlinks
	out, err := exec.Command("cp", "-a", srcPath, dstPath).CombinedOutput()
	if err != nil {
		return status.Errorf(codes.Internal, "failed to copy volume %v: %v", err, string(out))
	}
	klog.V(2).Infof("copied %s -> %s", srcPath, dstPath)
	return nil
}

// contentSourceKey identifies a CreateVolume content source in volPopulatedCache.
func contentSourceKey(src *csi.VolumeContentSource) string {
	switch s := src.GetType().(type) {
	case *csi.VolumeContentSource_Snapshot:
		return fmt.Sprintf("snapshot %q", s.Snapshot.GetSnapshotId())
	case *csi.VolumeContentSource_Volume:
		return fmt.Sprintf("volume %q", s.Volume.GetVolumeId())
	default:
		return fmt.Sprintf("%T", s)
	}
}

func (cs *ControllerServer) copyVolume(ctx context.Context, req *csi.CreateVolumeRequest, vol *nfsVolume) error {
	vs := req.VolumeContentSource
	switch vs.Type.(type) {
	case *csi.VolumeContentSource_Snapshot:
		return cs.copyFromSnapshot(ctx, req, vol)
	case *csi.VolumeContentSource_Volume:
		return cs.copyFromVolume(ctx, req, vol)
	default:
		return status.Errorf(codes.InvalidArgument, "%v not a proper volume source", vs)
	}
}

// removeFailedVolumeDir removes the directory of a volume whose creation failed part-way, so a
// retry starts from an empty directory. CreateVolume still has the volume mounted: the copy's own
// mount of it only added a user (see scratchMounts). Failures here are only logged because the
// original error is what the caller must see.
func (cs *ControllerServer) removeFailedVolumeDir(vol *nfsVolume, internalVolumePath string) {
	mountPath := getInternalMountPath(cs.Driver.workingMountDir, vol)
	if err := removeAllInside(mountPath, internalVolumePath); err != nil {
		klog.Warningf("failed to remove partially created volume directory %s: %v", internalVolumePath, err)
		return
	}
	if err := removeEmptyDirs(mountPath, filepath.Dir(internalVolumePath)); err != nil {
		klog.Warningf("failed to remove empty parents of %s: %v", internalVolumePath, err)
	}
}

// archiveVolumeDir moves internalVolumePath to its "archived-" sibling. It is idempotent: if
// the source is already gone (a previous attempt renamed it but the response was lost, or the
// deletion cache expired / the controller restarted in between) there is nothing left to
// archive, and the stale archived copy must not be touched either.
func archiveVolumeDir(d *Driver, nfsVol *nfsVolume, internalVolumePath string) error {
	if _, err := os.Lstat(internalVolumePath); err != nil {
		if os.IsNotExist(err) {
			klog.V(2).Infof("DeleteVolume: %s does not exist, treating it as already archived", internalVolumePath)
			return nil
		}
		return status.Errorf(codes.Internal, "failed to stat %s: %v", internalVolumePath, err)
	}

	mountPath := getInternalMountPath(d.workingMountDir, nfsVol)
	archivedInternalVolumePath := filepath.Join(mountPath, "archived-"+nfsVol.subDir)
	if strings.Contains(nfsVol.subDir, "/") {
		parentDir := filepath.Dir(archivedInternalVolumePath)
		klog.V(2).Infof("DeleteVolume: subdirectory(%s) contains '/', make sure the parent directory(%s) exists",
			nfsVol.subDir, parentDir)
		if err := mkdirAllInside(mountPath, parentDir, 0777); err != nil {
			return status.Errorf(codes.Internal, "create parent directory(%s) of %s failed with %v",
				parentDir, archivedInternalVolumePath, err)
		}
	}

	// archive subdirectory under base-dir, remove stale archived copy if exists.
	klog.V(2).Infof("archiving subdirectory %s --> %s", internalVolumePath, archivedInternalVolumePath)
	if d.removeArchivedVolumePath {
		klog.V(2).Infof("removing archived subdirectory at %v", archivedInternalVolumePath)
		if !pathIsStrictlyInside(mountPath, archivedInternalVolumePath) {
			return status.Errorf(codes.Internal,
				"refusing to delete %q, which is not inside mount %q", archivedInternalVolumePath, mountPath)
		}
		if err := removeAllInside(mountPath, archivedInternalVolumePath); err != nil {
			return status.Errorf(codes.Internal, "failed to delete archived subdirectory %s: %v",
				archivedInternalVolumePath, err)
		}
		klog.V(2).Infof("removed archived subdirectory at %v", archivedInternalVolumePath)
	}
	if err := renameInside(mountPath, internalVolumePath, archivedInternalVolumePath); err != nil {
		return status.Errorf(codes.Internal, "archive subdirectory(%s, %s) failed with %v",
			internalVolumePath, archivedInternalVolumePath, err)
	}
	// make sure internalVolumePath does not exist with 1 minute timeout
	if err := waitForPathNotExistWithTimeout(internalVolumePath, time.Minute); err != nil {
		return status.Errorf(codes.Internal, "DeleteVolume: internalVolumePath(%s) still exists after 1 minute",
			internalVolumePath)
	}
	klog.V(2).Infof("archived subdirectory %s --> %s", internalVolumePath, archivedInternalVolumePath)
	return nil
}

// newNFSSnapshot Convert VolumeSnapshot parameters to a nfsSnapshot
func newNFSSnapshot(name string, params map[string]string, vol *nfsVolume) (*nfsSnapshot, error) {
	server := vol.server
	baseDir := vol.baseDir
	for k, v := range params {
		switch strings.ToLower(k) {
		case paramServer:
			server = v
		case paramShare:
			baseDir = v
		case mountOptionsField:
			// no op
		default:
			return nil, status.Errorf(codes.InvalidArgument, "invalid parameter %q in snapshot storage class", k)
		}
	}

	if err := validateServer(server); err != nil {
		return nil, err
	}
	if err := validatePath(baseDir); err != nil {
		return nil, fmt.Errorf("invalid share %q: %v", baseDir, err)
	}
	snapshot := &nfsSnapshot{
		server:  server,
		baseDir: baseDir,
		uuid:    name,
	}
	if vol.subDir != "" {
		snapshot.src = vol.subDir
	}
	if vol.uuid != "" {
		snapshot.src = vol.uuid
	}
	if snapshot.src == "" {
		return nil, fmt.Errorf("missing required source volume name")
	}
	if err := validateSnapComponent("snapshot name", snapshot.uuid); err != nil {
		return nil, err
	}
	if err := validateSnapComponent("source volume name", snapshot.src); err != nil {
		return nil, err
	}
	for name, value := range map[string]string{
		paramServer: snapshot.server, paramShare: snapshot.baseDir,
		"snapshot name": snapshot.uuid, "source volume name": snapshot.src,
	} {
		if err := validateIDComponent(name, value); err != nil {
			return nil, err
		}
	}
	// Mint only IDs that getNfsSnapFromID accepts again, or the snapshot could not be deleted.
	if err := validateSnapshotDirs(snapshot); err != nil {
		return nil, err
	}
	snapshot.id = getSnapshotIDFromNfsSnapshot(snapshot)
	return snapshot, nil
}

// newNFSVolume Convert VolumeCreate parameters to an nfsVolume
func newNFSVolume(name string, size int64, params map[string]string, defaultOnDeletePolicy string) (*nfsVolume, error) {
	var server, baseDir, subDir, onDelete string
	subDirReplaceMap := map[string]string{}

	// validate parameters (case-insensitive)
	for k, v := range params {
		switch strings.ToLower(k) {
		case paramServer:
			server = v
		case paramShare:
			baseDir = v
		case paramSubDir:
			subDir = v
		case paramOnDelete:
			onDelete = v
		case pvcNamespaceKey:
			subDirReplaceMap[pvcNamespaceMetadata] = v
		case pvcNameKey:
			subDirReplaceMap[pvcNameMetadata] = v
		case pvNameKey:
			subDirReplaceMap[pvNameMetadata] = v
		}
	}

	if server == "" {
		return nil, fmt.Errorf("%v is a required parameter", paramServer)
	}
	// An empty share validates as a path and then mounts "<server>:/". Reject it here, before
	// that mount, with the same message NodePublishVolume uses.
	if baseDir == "" {
		return nil, fmt.Errorf("%v is a required parameter", paramShare)
	}

	if err := validatePath(baseDir); err != nil {
		return nil, fmt.Errorf("invalid share %q: %v", baseDir, err)
	}
	if err := validatePath(subDir); err != nil {
		return nil, fmt.Errorf("invalid subDir %q: %v", subDir, err)
	}
	if err := validateIDComponent(paramServer, server); err != nil {
		return nil, err
	}
	if err := validateIDComponent(paramShare, baseDir); err != nil {
		return nil, err
	}

	vol := &nfsVolume{
		server:  server,
		baseDir: baseDir,
		size:    size,
	}
	if subDir == "" {
		// use pv name by default if not specified
		vol.subDir = name
	} else {
		// replace pv/pvc name namespace metadata in subDir
		vol.subDir = replaceWithMap(subDir, subDirReplaceMap)
		// make volume id unique if subDir is provided
		vol.uuid = name
	}

	// Validate the directory actually used, i.e. after defaulting to the volume name and after
	// ${pvc.metadata.*}/${pv.metadata.name} expansion, not just the raw parameter: a subDir of
	// "." or "/", or a template that expands to nothing, would root the volume at the share.
	if err := validateSubDir(vol.subDir); err != nil {
		return nil, fmt.Errorf("invalid subDir %q: %v", vol.subDir, err)
	}
	if vol.uuid != "" {
		if err := validateSubDir(vol.uuid); err != nil {
			return nil, fmt.Errorf("invalid volume name %q: %v", vol.uuid, err)
		}
	}
	if subDir != "" {
		// An absolute subDir would otherwise bind and silently lose its leading "/" in the volume
		// ID and the mount source.
		if strings.HasPrefix(vol.subDir, "/") {
			return nil, fmt.Errorf("invalid subDir %q: must be a relative path below the share", vol.subDir)
		}
		// subDir is a parent directory and each volume gets its own directory under it, named after
		// the PV. Without that, PVCs whose subDir is the same path would share one directory, and
		// DeleteVolume of any one of them would remove the others' data. That holds for a literal
		// subDir and also for templates: ${pvc.metadata.namespace} alone is shared by a namespace,
		// ${pvc.metadata.name} alone by same-named PVCs in different namespaces, and both together
		// by two guest clusters on one export. Only the PV name is unique, so the directory already
		// is per volume only when the template expanded ${pv.metadata.name}.
		if !strings.Contains(subDir, pvNameMetadata) || subDirReplaceMap[pvNameMetadata] == "" {
			vol.subDir = path.Join(vol.subDir, name)
		}
	}
	if err := validateIDComponent(paramSubDir, vol.subDir); err != nil {
		return nil, err
	}
	if err := validateIDComponent("volume name", vol.uuid); err != nil {
		return nil, err
	}

	if err := validateOnDeleteValue(onDelete); err != nil {
		return nil, err
	}

	vol.onDelete = defaultOnDeletePolicy
	if onDelete != "" {
		vol.onDelete = onDelete
	}

	vol.id = getVolumeIDFromNfsVol(vol)
	return vol, nil
}

// getInternalMountPath: get working directory for CreateVolume and DeleteVolume
func getInternalMountPath(workingMountDir string, vol *nfsVolume) string {
	if vol == nil {
		return ""
	}
	mountDir := vol.uuid
	if vol.uuid == "" {
		mountDir = vol.subDir
	}
	return filepath.Join(workingMountDir, mountDir)
}

// Get internal path where the volume is created
// The reason why the internal path is "workingDir/subDir/subDir" is because:
//   - the semantic is actually "workingDir/volId/subDir" and volId == subDir.
//   - we need a mount directory per volId because you can have multiple
//     CreateVolume calls in parallel and they may use the same underlying share.
//     Instead of refcounting how many CreateVolume calls are using the same
//     share, it's simpler to just do a mount per request.
func getInternalVolumePath(workingMountDir string, vol *nfsVolume) string {
	return filepath.Join(getInternalMountPath(workingMountDir, vol), vol.subDir)
}

// Given a nfsVolume, return a CSI volume id
func getVolumeIDFromNfsVol(vol *nfsVolume) string {
	idElements := make([]string, totalIDElements)
	idElements[idServer] = strings.Trim(vol.server, "/")
	idElements[idBaseDir] = strings.Trim(vol.baseDir, "/")
	idElements[idSubDir] = strings.Trim(vol.subDir, "/")
	idElements[idUUID] = vol.uuid
	if strings.EqualFold(vol.onDelete, retain) || strings.EqualFold(vol.onDelete, archive) {
		idElements[idOnDelete] = vol.onDelete
	}

	return VolumeIDPrefix + strings.Join(idElements, separator)
}

// Given a nfsSnapshot, return a CSI snapshot id.
func getSnapshotIDFromNfsSnapshot(snap *nfsSnapshot) string {
	idElements := make([]string, totalIDSnapElements)
	idElements[idSnapServer] = strings.Trim(snap.server, "/")
	idElements[idSnapBaseDir] = strings.Trim(snap.baseDir, "/")
	idElements[idSnapUUID] = snap.uuid
	idElements[idSnapArchivePath] = snap.uuid
	idElements[idSnapArchiveName] = snap.src
	return VolumeIDPrefix + strings.Join(idElements, separator)
}

// Given a CSI volume id, return a nfsVolume
// sample volume Id:
//
//	  new volumeID:
//		    nfs-server.default.svc.cluster.local#share#pvc-4bcbf944-b6f7-4bd0-b50f-3c3dd00efc64
//		    nfs-server.default.svc.cluster.local#share#subdir#pvc-4bcbf944-b6f7-4bd0-b50f-3c3dd00efc64#retain
//	  old volumeID: nfs-server.default.svc.cluster.local/share/pvc-4bcbf944-b6f7-4bd0-b50f-3c3dd00efc64
func getNfsVolFromID(id string) (*nfsVolume, error) {
	var server, baseDir, subDir, uuid, onDelete string
	// IDs minted by this package carry VolumeIDPrefix (see getVolumeIDFromNfsVol). Remember the
	// ID as given, which is what the volume must be reported back as, and parse the rest.
	rawID := id
	prefixed := IsGuestVolumeID(id)
	id = strings.TrimPrefix(id, VolumeIDPrefix)
	segments := strings.Split(id, separator)
	// DEVIATION FROM VENDORED UPSTREAM: a prefixed ID is only accepted in the one shape
	// getVolumeIDFromNfsVol mints. Anything else carrying the prefix was written by hand, for a
	// statically provisioned volume, and the older shapes accepted below must not let it name a
	// directory for DeleteVolume to remove.
	if prefixed && len(segments) != totalIDElements {
		return nil, fmt.Errorf("volume ID %q is not of the form %s<server>#<share>#<subDir>#<name>#<onDelete> "+
			"that this driver creates", rawID, VolumeIDPrefix)
	}
	if len(segments) < 3 {
		klog.V(2).Infof("could not split %s into server, baseDir and subDir with separator(%s)", id, separator)
		// try with separator "/"
		volRegex := regexp.MustCompile("^([^/]+)/(.*)/([^/]+)$")
		tokens := volRegex.FindStringSubmatch(id)
		if len(tokens) < 4 {
			return nil, fmt.Errorf("could not split %s into server, baseDir and subDir with separator(%s)", id, "/")
		}
		server = tokens[1]
		baseDir = tokens[2]
		subDir = tokens[3]
	} else {
		server = segments[0]
		baseDir = segments[1]
		subDir = segments[2]
		if len(segments) >= 4 {
			uuid = segments[3]
		}
		if len(segments) >= 5 {
			onDelete = segments[4]
		}
	}

	// An ID that decodes to the share root (empty or "." subDir/uuid) must never be accepted:
	// DeleteVolume would remove the whole export's contents.
	if err := validateSubDir(subDir); err != nil {
		return nil, fmt.Errorf("invalid subDir %q: %v", subDir, err)
	}
	if err := validatePath(baseDir); err != nil {
		return nil, fmt.Errorf("invalid baseDir %q: %v", baseDir, err)
	}
	if uuid != "" {
		if err := validateSubDir(uuid); err != nil {
			return nil, fmt.Errorf("invalid uuid %q: %v", uuid, err)
		}
	}
	// DeleteVolume deletes the directory for any onDelete other than retain or archive, so a
	// misspelt one must not decode as "delete".
	if err := validateOnDeleteValue(onDelete); err != nil {
		return nil, err
	}

	return &nfsVolume{
		id:       rawID,
		server:   server,
		baseDir:  baseDir,
		subDir:   subDir,
		uuid:     uuid,
		onDelete: onDelete,
	}, nil
}

// Given a CSI snapshot ID, return a nfsSnapshot
// sample snapshot ID:
//
//	nfs-server.default.svc.cluster.local#share#snapshot-016f784f-...#
//	snapshot-016f784f-...#pvc-4bcbf944-b6f7-4bd0-b50f-3c3dd00efc64
func getNfsSnapFromID(id string) (*nfsSnapshot, error) {
	segments := strings.Split(strings.TrimPrefix(id, VolumeIDPrefix), separator)
	if len(segments) != totalIDSnapElements {
		return nil, fmt.Errorf("failed to create nfsSnapshot from snapshot ID")
	}
	snap := &nfsSnapshot{
		id:      id,
		server:  segments[idSnapServer],
		baseDir: segments[idSnapBaseDir],
		src:     segments[idSnapArchiveName],
		uuid:    segments[idSnapUUID],
	}
	if err := validateServer(snap.server); err != nil {
		return nil, err
	}
	if err := validatePath(snap.baseDir); err != nil {
		return nil, fmt.Errorf("invalid baseDir %q: %v", snap.baseDir, err)
	}
	if err := validateSnapComponent("snapshot uuid", snap.uuid); err != nil {
		return nil, err
	}
	if err := validateSnapComponent("source volume", snap.src); err != nil {
		return nil, err
	}
	return snap, nil
}

// validateSnapshotDirs rejects a snapshot whose directory would resolve to the share root or
// outside it. The snapshot name is the directory DeleteSnapshot removes, so an ID with an empty or
// "." name would make it remove the whole export's contents, and ".." a directory above it.
func validateSnapshotDirs(snap *nfsSnapshot) error {
	if err := validatePath(snap.baseDir); err != nil {
		return fmt.Errorf("invalid share %q: %v", snap.baseDir, err)
	}
	if err := validateSubDir(snap.uuid); err != nil {
		return fmt.Errorf("invalid snapshot name %q: %v", snap.uuid, err)
	}
	if err := validateSubDir(snap.src); err != nil {
		return fmt.Errorf("invalid source volume name %q: %v", snap.src, err)
	}
	return nil
}

// isValidVolumeCapabilities validates the given VolumeCapability array is valid
func isValidVolumeCapabilities(volCaps []*csi.VolumeCapability) error {
	if len(volCaps) == 0 {
		return fmt.Errorf("volume capabilities missing in request")
	}
	for _, c := range volCaps {
		if c == nil {
			return fmt.Errorf("volume capability must not be nil")
		}
		if c.GetBlock() != nil {
			return fmt.Errorf("block volume capability not supported")
		}
		if c.GetMount() == nil {
			return fmt.Errorf("volume capability must specify a mount access type")
		}
		if c.GetAccessMode() == nil ||
			c.GetAccessMode().GetMode() == csi.VolumeCapability_AccessMode_UNKNOWN {
			return fmt.Errorf("volume capability must specify an access mode")
		}
	}
	return nil
}

// Validate snapshot after internal mount
func validateSnapshot(snapInternalVolPath string, snap *nfsSnapshot, enableCompression bool) error {
	expectedArchiveName := snap.archiveName(enableCompression)
	return filepath.WalkDir(snapInternalVolPath, func(path string, d fs.DirEntry, err error) error {
		if path == snapInternalVolPath {
			// skip root
			return nil
		}
		if err != nil {
			return err
		}
		// Check if it's either compressed or uncompressed archive, complete or still being written,
		// or the record of its source volume
		switch d.Name() {
		case snap.archiveName(true), snap.archiveName(false),
			snap.archiveName(true) + partialArchiveSuffix, snap.archiveName(false) + partialArchiveSuffix,
			snap.sourceVolumeIDFileName():
			// If archive already exists (either compressed or uncompressed), snapshot was already created
			return nil
		}
		// there should be just one archive in the snapshot path and archive name should match
		return status.Errorf(codes.AlreadyExists,
			"snapshot with the same name but different source volume ID already exists: found %q, desired %q",
			d.Name(), expectedArchiveName)
	})
}

// Volume for snapshot internal mount/unmount
func volumeFromSnapshot(snap *nfsSnapshot) *nfsVolume {
	return &nfsVolume{
		id:      snap.id,
		server:  snap.server,
		baseDir: snap.baseDir,
		subDir:  snap.uuid,
		uuid:    snap.uuid,
	}
}
