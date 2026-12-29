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

// Package nfsdriver vendors the ControllerServer/NodeServer implementation from the
// upstream kubernetes-csi/csi-driver-nfs project (https://github.com/kubernetes-csi/csi-driver-nfs,
// package pkg/nfs, Apache License 2.0), largely unmodified, for in-process reuse by the
// guest-cluster (pvCSI) flavor of this driver (pkg/csi/service/wcpguest).
//
// Unlike upstream, this package is never run as its own gRPC server: pkg/csi/service/wcpguest
// and pkg/csi/service/node.go instantiate a Driver directly and call its ControllerServer /
// NodeServer methods as plain Go function calls when a StorageClass's "server" parameter
// selects this backend, entirely bypassing the Supervisor cluster. Accordingly, the upstream
// gRPC bootstrap (server.go), the identity server (identityserver.go — this driver already has
// its own, in pkg/csi/service/identity.go), and the fake mounter test helper were dropped;
// everything else (controllerserver.go, nodeserver.go, utils.go, cache.go, tar.go, nfs.go,
// chmod_unix.go, chmod_windows.go, version.go) is copied over intact, aside from renaming the
// package and DefaultDriverName (to "nfs.csi.vsphere.vmware.com"). chmod_windows.go is kept
// (not dropped, despite an earlier draft of this comment saying otherwise) because this driver
// ships a Windows node binary — without it, the package fails to compile for GOOS=windows since
// chmod() would be undefined there.
//
// Deviations from vendored upstream, each marked inline with a "DEVIATION FROM VENDORED
// UPSTREAM" comment:
//   - controllerserver.go internalMount pins mountPermissions to 0 for the controller's
//     internal scratch mount of the root export, so it is never chmod'd. Required because
//     glue.go sets a non-zero driver-level mountPermissions default, which upstream leaves at
//     0; without this, the export root gets chmod'd and the mount fails under root_squash.
//   - TarUnpack (snapshot restore) restores the archived owner of every entry. Under an export with root_squash
//     the controller's root cannot chown: that is logged and the entry keeps the squashed owner, as restores did
//     before ownership was restored, so only an export with no_root_squash gets the original owners back.
//   - Hardening against deleting or mis-decoding the wrong data (utils.go validateSubDir /
//     validateIDComponent, controllerserver.go newNFSVolume / getNfsVolFromID): a subDir,
//     volume name or decoded ID that resolves to the share root is rejected, as is a '#' in any
//     ID component, and getNfsVolFromID tolerates the pvCSI VolumeIDPrefix. Snapshot IDs get the
//     same treatment (controllerserver.go validateSnapshotDirs for the IDs newNFSSnapshot mints,
//     validateSnapComponent for the IDs getNfsSnapFromID decodes), so DeleteSnapshot cannot remove
//     the share root or a directory above it.
//   - getNfsVolFromID accepts an ID carrying VolumeIDPrefix only in the exact shape
//     getVolumeIDFromNfsVol mints, and rejects an unknown onDelete value, so the handle of a
//     statically provisioned volume cannot be decoded as a directory to delete.
//   - DeleteVolume is idempotent after a lost response or a restart: archiveVolumeDir and
//     removeEmptyDirs treat an already-removed path as done.
//   - CreateSnapshot is idempotent and leaves nothing behind when it fails: it holds a lock per
//     snapshot, writes the archive under a ".partial" name that is renamed once complete, returns
//     an existing archive instead of archiving the volume again, and removes the partial archive
//     and the then-empty snapshot directory on failure. It also records the source volume ID
//     next to the archive (nfsSnapshot.sourceVolumeIDFileName), for glue.go GetSnapshot.
//   - CreateVolume does not copy a content source again into a volume this process has already
//     populated (nfs.go volPopulatedCache), and tar.go TarUnpack replaces a file or symlink in
//     the way of a symlink, so a retry after a lost CreateVolume response succeeds. Retries that
//     come while a copy that outlasted the provisioner's timeout still runs are refused with
//     Aborted by the volume lock; the first one after it finished returns the volume. The cache
//     records the content source, and a request with another one is refused with AlreadyExists.
//   - controllerserver.go internalMount/internalUnmount count the operations using each scratch
//     mount (scratchMounts), so overlapping operations on one volume or snapshot share the mount
//     and only the last one unmounts it. A mount is shared only by operations on the same export:
//     one on another export that wants the same path is refused with Aborted.
//   - isValidVolumeCapabilities also requires a mount access type and an access mode.
//   - cache.go TimedCache evicts expired entries instead of only refreshing them on read.
//   - nodeserver.go NodePublishVolume keeps its volume lock until a timed-out mount actually
//     finishes, and unmounts it if it succeeds late.
//   - tar.go TarUnpack restores each file, directory, and symlink's archived mode and owner.
//     The controller unpacks as root, so a 0600 file left owned by root is unreadable to the
//     pod user that created it. Directory mode and owner are applied after the tree is written.
package nfsdriver
