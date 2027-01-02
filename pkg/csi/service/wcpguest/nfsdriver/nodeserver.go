/*
Copyright 2017 The Kubernetes Authors.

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
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/volume"
	mount "k8s.io/mount-utils"
)

const mountTimeoutInSec = 110

// mountTimeout is how long NodePublishVolume waits for the mount; a variable so tests can
// shorten it.
var mountTimeout = mountTimeoutInSec * time.Second

// lstatFunc is used for testing to inject stale file handle errors
var lstatFunc = os.Lstat

// NodeServer driver
type NodeServer struct {
	Driver  *Driver
	mounter mount.Interface
	csi.UnimplementedNodeServer
}

// NodePublishVolume mount the volume
func (ns *NodeServer) NodePublishVolume(_ context.Context, req *csi.NodePublishVolumeRequest) (
	*csi.NodePublishVolumeResponse, error) {
	volCap := req.GetVolumeCapability()
	if volCap == nil {
		return nil, status.Error(codes.InvalidArgument, "Volume capability missing in request")
	}
	volumeID := req.GetVolumeId()
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume ID missing in request")
	}
	targetPath := req.GetTargetPath()
	if len(targetPath) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Target path not provided")
	}

	lockKey := fmt.Sprintf("%s-%s", volumeID, targetPath)
	if acquired := ns.Driver.volumeLocks.TryAcquire(lockKey); !acquired {
		return nil, status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, volumeID)
	}
	// If the mount times out it is still running; the lock is then handed to
	// onLateMountCompletion below, which releases it only once the mount has really finished.
	releaseLock := true
	defer func() {
		if releaseLock {
			ns.Driver.volumeLocks.Release(lockKey)
		}
	}()

	mountOptions := volCap.GetMount().GetMountFlags()
	if req.GetReadonly() {
		mountOptions = append(mountOptions, "ro")
	}

	var server, baseDir, subDir string
	subDirReplaceMap := map[string]string{}

	mountPermissions := ns.Driver.mountPermissions
	for k, v := range req.GetVolumeContext() {
		switch strings.ToLower(k) {
		case paramServer:
			server = v
		case paramShare:
			baseDir = v
		case paramSubDir:
			subDir = v
		case pvcNamespaceKey:
			subDirReplaceMap[pvcNamespaceMetadata] = v
		case pvcNameKey:
			subDirReplaceMap[pvcNameMetadata] = v
		case pvNameKey:
			subDirReplaceMap[pvNameMetadata] = v
		case mountOptionsField:
			if v != "" {
				mountOptions = append(mountOptions, v)
			}
		case mountPermissionsField:
			if v != "" {
				var err error
				if mountPermissions, err = strconv.ParseUint(v, 8, 32); err != nil {
					return nil, status.Errorf(codes.InvalidArgument,
						"invalid mountPermissions %q: must be an octal file mode such as 0777", v)
				}
			}
		}
	}

	if server == "" {
		return nil, status.Error(codes.InvalidArgument, fmt.Sprintf("%v is a required parameter", paramServer))
	}
	if baseDir == "" {
		return nil, status.Error(codes.InvalidArgument, fmt.Sprintf("%v is a required parameter", paramShare))
	}
	server = getServerFromSource(server)
	source := fmt.Sprintf("%s:%s", server, baseDir)
	if subDir != "" {
		// replace pv/pvc name namespace metadata in subDir
		subDir = replaceWithMap(subDir, subDirReplaceMap)

		source = strings.TrimRight(source, "/")
		source = fmt.Sprintf("%s/%s", source, subDir)
	}

	if err := validatePath(source); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid volume source %q: %v", source, err)
	}

	// createdTarget records that this call created the target directory, so that it, and only it,
	// removes the directory again if the mount fails. A target that already existed, such as the
	// one of a stale mount being remounted, is not this call's to remove.
	createdTarget := false
	notMnt, err := ns.mounter.IsLikelyNotMountPoint(targetPath)
	if err != nil {
		if os.IsNotExist(err) {
			if err := os.MkdirAll(targetPath, os.FileMode(mountPermissions)); err != nil {
				return nil, status.Errorf(codes.Internal,
					"failed to create mount target directory %q: %v", targetPath, err)
			}
			createdTarget = true
			notMnt = true
		} else {
			return nil, status.Errorf(codes.Internal,
				"failed to check whether %q is already a mount point: %v", targetPath, err)
		}
	}
	if !notMnt {
		// check if the existing mount is stale (e.g. after NFS server restart)
		if _, err := lstatFunc(targetPath); err != nil && os.IsPermission(err) {
			return &csi.NodePublishVolumeResponse{}, nil
		} else if err != nil && isStaleFileHandle(err) {
			klog.Warningf("NodePublishVolume: detected stale mount at %s, attempting remount", targetPath)
			if unmountErr := ns.mounter.Unmount(targetPath); unmountErr != nil {
				return nil, status.Errorf(codes.Internal, "failed to unmount stale mount %s: %v", targetPath, unmountErr)
			}
			// fall through to remount
		} else {
			return &csi.NodePublishVolumeResponse{}, nil
		}
	}

	klog.V(2).Infof("NodePublishVolume: volumeID(%v) source(%s) targetPath(%s) mountflags(%v)",
		volumeID, source, targetPath, mountOptions)
	execFunc := func() error {
		return ns.mounter.Mount(source, targetPath, "nfs", mountOptions)
	}
	timeoutFunc := func() error {
		return fmt.Errorf("mount volume %s to %s timed out after %ds", source, targetPath, mountTimeoutInSec)
	}
	// A mount that outlives the timeout cannot be cancelled. Keep holding the volume lock until
	// it finishes so a retry cannot race it on the same path, and undo it if it succeeds late:
	// the caller was told the mount failed, and for CreateVolume's scratch mount nothing else
	// would ever unmount it.
	onLateMountCompletion := func(mountErr error) {
		defer ns.Driver.volumeLocks.Release(lockKey)
		if mountErr != nil {
			klog.Warningf("NodePublishVolume: mount of %s on %s failed after timing out: %v",
				source, targetPath, mountErr)
		} else {
			klog.Warningf("NodePublishVolume: mount of %s on %s completed after timing out, unmounting it",
				source, targetPath)
			if err := ns.mounter.Unmount(targetPath); err != nil {
				klog.Warningf("NodePublishVolume: failed to unmount %s after late mount: %v", targetPath, err)
				// Still mounted: removing the directory would fail, and must not be tried.
				return
			}
		}
		// The mount ran past the timeout, so the directory could not be removed while it was in flight.
		if createdTarget {
			removeCreatedTarget(targetPath)
		}
	}
	timedOut, err := waitUntilTimeoutWithCleanup(mountTimeout, execFunc, timeoutFunc,
		onLateMountCompletion)
	if timedOut {
		releaseLock = false
	}
	if err != nil {
		// Nothing is mounted and nothing else uses the directory, so it would stay behind for good: the
		// caller's retry or cleanup only unmounts what is mounted. For the controller's scratch mount
		// every failed CreateVolume would otherwise leave one directory. A mount that timed out is
		// still running, so onLateMountCompletion removes the directory once it has finished.
		if createdTarget && !timedOut {
			removeCreatedTarget(targetPath)
		}
		const mountFailedFmt = "failed to mount NFS source %q at %q: %v"
		if os.IsPermission(err) {
			return nil, status.Errorf(codes.PermissionDenied, mountFailedFmt, source, targetPath, err)
		}
		if strings.Contains(err.Error(), "invalid argument") {
			return nil, status.Errorf(codes.InvalidArgument, mountFailedFmt, source, targetPath, err)
		}
		if timedOut {
			return nil, status.Errorf(codes.Internal, "%v", err)
		}
		return nil, status.Errorf(codes.Internal, mountFailedFmt, source, targetPath, err)
	}

	// A read-only mount rejects chmod with EROFS. An existing volume whose context omits
	// mountPermissions falls back to the driver default, so a directory left at 0755 by an older
	// driver would be chmod'd to 0777 here and the first read-only publish would fail after the
	// mount had already succeeded. Skip that chmod; a later read-write publish still applies it.
	if mountPermissions > 0 && !hasReadOnlyMountOption(mountOptions) {
		if err := chmodIfPermissionMismatch(targetPath, uint32(mountPermissions)); err != nil {
			return nil, status.Errorf(codes.Internal,
				"failed to set permissions %o on %q after mount: %v",
				mountPermissions, targetPath, err)
		}
	} else if mountPermissions == 0 {
		klog.V(2).Infof("skip chmod on targetPath(%s) since mountPermissions is set as 0", targetPath)
	} else {
		klog.V(2).Infof("skip chmod on targetPath(%s) since the volume is mounted read-only", targetPath)
	}
	klog.V(2).Infof("volume(%s) mount %s on %s succeeded", volumeID, source, targetPath)
	return &csi.NodePublishVolumeResponse{}, nil
}

// removeCreatedTarget removes the empty mount point directory that NodePublishVolume created and
// then failed to mount on. It uses os.Remove, never RemoveAll: it only removes an empty directory
// (or a symlink itself, never what it points to), and refuses one that has become a mount point
// or gained content, so it cannot delete data on the export or anything else.
func removeCreatedTarget(targetPath string) {
	if err := os.Remove(targetPath); err != nil && !os.IsNotExist(err) {
		klog.Warningf("NodePublishVolume: failed to remove mount target directory %s after a failed mount: %v",
			targetPath, err)
	}
}

// hasReadOnlyMountOption reports whether options mount the volume read-only.
// An option may be a single flag ("ro") or a comma-separated list.
func hasReadOnlyMountOption(options []string) bool {
	for _, opt := range options {
		for _, part := range strings.Split(opt, ",") {
			if strings.TrimSpace(part) == "ro" {
				return true
			}
		}
	}
	return false
}

// NodeUnpublishVolume unmount the volume
func (ns *NodeServer) NodeUnpublishVolume(_ context.Context, req *csi.NodeUnpublishVolumeRequest) (
	*csi.NodeUnpublishVolumeResponse, error) {
	volumeID := req.GetVolumeId()
	if len(volumeID) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Volume ID missing in request")
	}
	targetPath := req.GetTargetPath()
	if len(targetPath) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Target path missing in request")
	}

	lockKey := fmt.Sprintf("%s-%s", volumeID, targetPath)
	if acquired := ns.Driver.volumeLocks.TryAcquire(lockKey); !acquired {
		return nil, status.Errorf(codes.Aborted, volumeOperationAlreadyExistsFmt, volumeID)
	}
	defer ns.Driver.volumeLocks.Release(lockKey)

	klog.V(2).Infof("NodeUnpublishVolume: unmounting volume %s on %s", volumeID, targetPath)
	var err error
	extensiveMountPointCheck := true
	forceUnmounter, ok := ns.mounter.(mount.MounterForceUnmounter)
	if ok {
		klog.V(2).Infof("force unmount %s on %s", volumeID, targetPath)
		err = mount.CleanupMountWithForce(targetPath, forceUnmounter, extensiveMountPointCheck, 30*time.Second)
	} else {
		err = mount.CleanupMountPoint(targetPath, ns.mounter, extensiveMountPointCheck)
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to unmount target %q: %v", targetPath, err)
	}
	klog.V(2).Infof("NodeUnpublishVolume: unmount volume %s on %s successfully", volumeID, targetPath)

	return &csi.NodeUnpublishVolumeResponse{}, nil
}

// NodeGetInfo return info of the node on which this plugin is running
func (ns *NodeServer) NodeGetInfo(_ context.Context, _ *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	return &csi.NodeGetInfoResponse{
		NodeId: ns.Driver.nodeID,
	}, nil
}

// NodeGetCapabilities return the capabilities of the Node plugin
func (ns *NodeServer) NodeGetCapabilities(_ context.Context, _ *csi.NodeGetCapabilitiesRequest) (
	*csi.NodeGetCapabilitiesResponse, error) {
	return &csi.NodeGetCapabilitiesResponse{
		Capabilities: ns.Driver.nscap,
	}, nil
}

// NodeGetVolumeStats get volume stats
func (ns *NodeServer) NodeGetVolumeStats(_ context.Context, req *csi.NodeGetVolumeStatsRequest) (
	*csi.NodeGetVolumeStatsResponse, error) {
	if len(req.VolumeId) == 0 {
		return nil, status.Error(codes.InvalidArgument, "NodeGetVolumeStats volume ID was empty")
	}
	if len(req.VolumePath) == 0 {
		return nil, status.Error(codes.InvalidArgument, "NodeGetVolumeStats volume path was empty")
	}

	// check if the volume stats is cached
	cache, err := ns.Driver.volStatsCache.Get(req.VolumeId, CacheReadTypeDefault)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to read cached volume stats for volume %q: %v",
			req.VolumeId, err)
	}
	if cache != nil {
		resp := cache.(*csi.NodeGetVolumeStatsResponse)
		klog.V(6).Infof("NodeGetVolumeStats: volume stats for volume %s path %s is cached", req.VolumeId, req.VolumePath)
		return resp, nil
	}

	if _, err := os.Lstat(req.VolumePath); err != nil {
		if os.IsNotExist(err) {
			return nil, status.Errorf(codes.NotFound, "path %s does not exist", req.VolumePath)
		}
		return nil, status.Errorf(codes.Internal, "failed to stat file %s: %v", req.VolumePath, err)
	}

	volumeMetrics, err := volume.NewMetricsStatFS(req.VolumePath).GetMetrics()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to get metrics: %v", err)
	}

	available, ok := volumeMetrics.Available.AsInt64()
	if !ok {
		return nil, status.Errorf(codes.Internal,
			"failed to convert volume available size (%v) to int64", volumeMetrics.Available)
	}
	capacity, ok := volumeMetrics.Capacity.AsInt64()
	if !ok {
		return nil, status.Errorf(codes.Internal,
			"failed to convert volume capacity size (%v) to int64", volumeMetrics.Capacity)
	}
	used, ok := volumeMetrics.Used.AsInt64()
	if !ok {
		return nil, status.Errorf(codes.Internal,
			"failed to convert volume used size (%v) to int64", volumeMetrics.Used)
	}

	inodesFree, ok := volumeMetrics.InodesFree.AsInt64()
	if !ok {
		return nil, status.Errorf(codes.Internal,
			"failed to convert disk inodes free (%v) to int64", volumeMetrics.InodesFree)
	}
	inodes, ok := volumeMetrics.Inodes.AsInt64()
	if !ok {
		return nil, status.Errorf(codes.Internal,
			"failed to convert disk inodes (%v) to int64", volumeMetrics.Inodes)
	}
	inodesUsed, ok := volumeMetrics.InodesUsed.AsInt64()
	if !ok {
		return nil, status.Errorf(codes.Internal,
			"failed to convert disk inodes used (%v) to int64", volumeMetrics.InodesUsed)
	}

	resp := csi.NodeGetVolumeStatsResponse{
		Usage: []*csi.VolumeUsage{
			{
				Unit:      csi.VolumeUsage_BYTES,
				Available: available,
				Total:     capacity,
				Used:      used,
			},
			{
				Unit:      csi.VolumeUsage_INODES,
				Available: inodesFree,
				Total:     inodes,
				Used:      inodesUsed,
			},
		},
	}

	// cache the volume stats per volume
	ns.Driver.volStatsCache.Set(req.VolumeId, &resp)
	return &resp, err
}

// NodeUnstageVolume unstage volume
func (ns *NodeServer) NodeUnstageVolume(_ context.Context, _ *csi.NodeUnstageVolumeRequest) (
	*csi.NodeUnstageVolumeResponse, error) {
	return nil, status.Error(codes.Unimplemented,
		"NodeUnstageVolume is not supported by the guest NFS driver")
}

// NodeStageVolume stage volume
func (ns *NodeServer) NodeStageVolume(_ context.Context, _ *csi.NodeStageVolumeRequest) (
	*csi.NodeStageVolumeResponse, error) {
	return nil, status.Error(codes.Unimplemented,
		"NodeStageVolume is not supported by the guest NFS driver")
}

// NodeExpandVolume node expand volume
func (ns *NodeServer) NodeExpandVolume(_ context.Context, _ *csi.NodeExpandVolumeRequest) (
	*csi.NodeExpandVolumeResponse, error) {
	return nil, status.Error(codes.Unimplemented,
		"NodeExpandVolume is not supported by the guest NFS driver")
}

// isStaleFileHandle checks if an error is caused by a stale NFS file handle (ESTALE)
func isStaleFileHandle(err error) bool {
	if err == nil {
		return false
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return errno == syscall.ESTALE
	}
	return strings.Contains(err.Error(), "stale NFS file handle") || strings.Contains(err.Error(), "stale file handle")
}
