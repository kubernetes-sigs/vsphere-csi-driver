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

package nfsdriver

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func mountCap(mode csi.VolumeCapability_AccessMode_Mode) *csi.VolumeCapability {
	return &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: mode},
	}
}

// newTestControllerServer returns a ControllerServer whose internal mounts go to a fake
// mounter, with scratch space under a per-test temp dir. Nothing is really mounted, so tests
// pre-create the directories that a mount would have exposed.
func newTestControllerServer(t *testing.T) (*ControllerServer, string) {
	t.Helper()
	workDir := t.TempDir()
	d := NewDriver(&DriverOptions{
		DriverName:       DefaultDriverName,
		WorkingMountDir:  workDir,
		MountPermissions: 0755,
	})
	d.ns = NewNodeServer(d, newFakeNFSMounter())
	return d.ControllerServer(), workDir
}

func TestNewNFSVolumeValidation(t *testing.T) {
	base := func(extra map[string]string) map[string]string {
		p := map[string]string{paramServer: "10.0.0.1", paramShare: "/export"}
		for k, v := range extra {
			p[k] = v
		}
		return p
	}

	// withSubDir builds parameters with the given subDir and, optionally, one more key/value.
	withSubDir := func(subDir string, more ...string) map[string]string {
		extra := map[string]string{paramSubDir: subDir}
		for i := 0; i+1 < len(more); i += 2 {
			extra[more[i]] = more[i+1]
		}
		return base(extra)
	}

	tests := []struct {
		name    string
		volName string
		params  map[string]string
		errPart string // empty means success
	}{
		{name: "defaults subDir to the volume name", volName: "pvc-1", params: base(nil)},
		{name: "explicit subDir", volName: "pvc-1", params: withSubDir("tenant")},
		{name: "nested subDir", volName: "pvc-1", params: withSubDir("tenant/data")},
		{
			name: "template expands to a real directory", volName: "pvc-1",
			params: base(map[string]string{
				paramSubDir:     "${pvc.metadata.namespace}/${pvc.metadata.name}",
				pvcNamespaceKey: "ns", pvcNameKey: "claim",
			}),
		},
		{name: "subDir dot is the share root", volName: "pvc-1", params: withSubDir("."), errPart: "share root"},
		{name: "subDir slash is the share root", volName: "pvc-1", params: withSubDir("/"), errPart: "share root"},
		{name: "subDir dot-slash is the share root", volName: "pvc-1", params: withSubDir("./"), errPart: "share root"},
		{name: "subDir of repeated slashes is the share root", volName: "pvc-1", params: withSubDir("//"),
			errPart: "share root"},
		{name: "subDir traversal", volName: "pvc-1", params: withSubDir("../x"), errPart: "traversal"},
		{
			name: "template that expands to nothing", volName: "pvc-1",
			params:  withSubDir("${pvc.metadata.name}", pvcNameKey, ""),
			errPart: "share root",
		},
		{
			name: "template whose value is a root alias", volName: "pvc-1",
			params:  withSubDir("${pvc.metadata.name}", pvcNameKey, "."),
			errPart: "share root",
		},
		{name: "hash in subDir", volName: "pvc-1", params: withSubDir("tenant#data"), errPart: "must not contain"},
		{
			name: "hash in subDir via template", volName: "pvc-1",
			params:  withSubDir("${pvc.metadata.name}", pvcNameKey, "a#b"),
			errPart: "must not contain",
		},
		{name: "hash in share", volName: "pvc-1", params: base(map[string]string{paramShare: "/ex#port"}),
			errPart: "must not contain"},
		{name: "hash in server", volName: "pvc-1", params: base(map[string]string{paramServer: "10.0.0.1#x"}),
			errPart: "must not contain"},
		{name: "hash in the volume name", volName: "pvc#1", params: base(nil), errPart: "must not contain"},
		{name: "volume name that is a root alias", volName: ".", params: base(nil), errPart: "share root"},
		{name: "missing server", volName: "pvc-1", params: map[string]string{paramShare: "/export"},
			errPart: "server is a required parameter"},
		{name: "missing share", volName: "pvc-1", params: map[string]string{paramServer: "10.0.0.1"},
			errPart: "share is a required parameter"},
		{name: "empty share", volName: "pvc-1", params: map[string]string{paramServer: "10.0.0.1", paramShare: ""},
			errPart: "share is a required parameter"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			vol, err := newNFSVolume(tc.volName, 0, tc.params, "")
			if tc.errPart != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errPart)
				require.Nil(t, vol)
				return
			}
			require.NoError(t, err)

			// Whatever was accepted must decode back to the same directories on delete.
			decoded, err := getNfsVolFromID(vol.id)
			require.NoError(t, err)
			// IDs carry the slash-trimmed form of each component.
			require.Equal(t, strings.Trim(vol.server, "/"), decoded.server)
			require.Equal(t, strings.Trim(vol.baseDir, "/"), decoded.baseDir)
			require.Equal(t, strings.Trim(vol.subDir, "/"), decoded.subDir)
			require.Equal(t, vol.uuid, decoded.uuid)
		})
	}
}

func TestGetNfsVolFromID(t *testing.T) {
	tests := []struct {
		name    string
		id      string
		want    nfsVolume
		errPart string
	}{
		{name: "subDir defaulted to the volume name", id: "10.0.0.1#export#pvc-1##",
			want: nfsVolume{server: "10.0.0.1", baseDir: "export", subDir: "pvc-1"}},
		{name: "explicit subDir with uuid and onDelete", id: "10.0.0.1#export#tenant#pvc-1#archive",
			want: nfsVolume{server: "10.0.0.1", baseDir: "export", subDir: "tenant", uuid: "pvc-1", onDelete: "archive"}},
		{name: "legacy slash separated id", id: "10.0.0.1/export/pvc-1",
			want: nfsVolume{server: "10.0.0.1", baseDir: "export", subDir: "pvc-1"}},
		{name: "pvCSI prefix is not part of the server", id: VolumeIDPrefix + "10.0.0.1#export#pvc-1##",
			want: nfsVolume{server: "10.0.0.1", baseDir: "export", subDir: "pvc-1"}},
		{name: "subDir dot", id: "10.0.0.1#export#.#pvc-1", errPart: "share root"},
		{name: "empty subDir", id: "10.0.0.1#export##pvc-1#", errPart: "share root"},
		{name: "subDir slash", id: "10.0.0.1#export#/#pvc-1", errPart: "share root"},
		{name: "uuid dot", id: "10.0.0.1#export#tenant#.#", errPart: "invalid uuid"},
		{name: "subDir traversal", id: "10.0.0.1#export#../x#pvc-1", errPart: "traversal"},
		{name: "baseDir traversal", id: "10.0.0.1#../export#pvc-1##", errPart: "traversal"},
		{name: "too short", id: "pvc-1", errPart: "could not split"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := getNfsVolFromID(tc.id)
			if tc.errPart != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errPart)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want.server, got.server)
			require.Equal(t, tc.want.baseDir, got.baseDir)
			require.Equal(t, tc.want.subDir, got.subDir)
			require.Equal(t, tc.want.uuid, got.uuid)
			require.Equal(t, tc.want.onDelete, got.onDelete)
		})
	}
}

func TestNewNFSSnapshotRejectsHash(t *testing.T) {
	vol := &nfsVolume{server: "10.0.0.1", baseDir: "export", subDir: "pvc-1"}

	snap, err := newNFSSnapshot("snap-1", nil, vol)
	require.NoError(t, err)
	require.NotEmpty(t, snap.id)

	_, err = newNFSSnapshot("snap#1", nil, vol)
	require.Error(t, err)
	require.Contains(t, err.Error(), "must not contain")

	_, err = newNFSSnapshot("snap-1", map[string]string{paramShare: "ex#port"}, vol)
	require.Error(t, err)
}

func TestNewNFSSnapshotRejectsUnsafeOverrides(t *testing.T) {
	vol := &nfsVolume{server: "10.0.0.1", baseDir: "export", subDir: "pvc-1", uuid: "pvc-1"}
	tests := []struct {
		name   string
		snap   string
		params map[string]string
	}{
		{name: "snapshot name is dot", snap: "."},
		{name: "snapshot name is parent", snap: ".."},
		{name: "snapshot name contains a slash", snap: "a/b"},
		{name: "share escapes the export", snap: "snap-1", params: map[string]string{paramShare: "../export"}},
		{name: "server is not a host", snap: "snap-1", params: map[string]string{paramServer: "../nfs"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := newNFSSnapshot(tc.snap, tc.params, vol)
			require.Error(t, err)
		})
	}
}

func TestGetNfsSnapFromID(t *testing.T) {
	good := VolumeIDPrefix + "10.0.0.1#export#snap-1#snap-1#pvc-1"
	tests := []struct {
		name    string
		id      string
		errPart string
	}{
		{name: "valid snapshot", id: good},
		{name: "valid snapshot without prefix", id: "10.0.0.1#export#snap-1#snap-1#pvc-1"},
		{name: "empty uuid", id: VolumeIDPrefix + "10.0.0.1#export###pvc-1", errPart: "snapshot uuid"},
		{name: "uuid is dot", id: VolumeIDPrefix + "10.0.0.1#export#.#.#pvc-1", errPart: "snapshot uuid"},
		{name: "uuid is parent", id: VolumeIDPrefix + "10.0.0.1#export#..#..#pvc-1", errPart: "snapshot uuid"},
		{name: "uuid contains a slash", id: VolumeIDPrefix + "10.0.0.1#export#a/b#a/b#pvc-1", errPart: "must not contain"},
		{name: "source contains a slash", id: VolumeIDPrefix + "10.0.0.1#export#snap-1#snap-1#a/b", errPart: "source volume"},
		{name: "share escapes", id: VolumeIDPrefix + "10.0.0.1#../export#snap-1#snap-1#pvc-1", errPart: "baseDir"},
		{name: "server is not a host", id: VolumeIDPrefix + "not a server#export#snap-1#snap-1#pvc-1", errPart: "server"},
		{name: "too short", id: "snap-1", errPart: "failed to create"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := getNfsSnapFromID(tc.id)
			if tc.errPart != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.errPart)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "10.0.0.1", got.server)
			require.Equal(t, "export", got.baseDir)
			require.Equal(t, "snap-1", got.uuid)
			require.Equal(t, "pvc-1", got.src)
		})
	}
}

func TestDeleteSnapshotRejectsUnsafeIDs(t *testing.T) {
	ids := []string{
		VolumeIDPrefix + "10.0.0.1#export###pvc-1",
		VolumeIDPrefix + "10.0.0.1#export#.#.#pvc-1",
		VolumeIDPrefix + "10.0.0.1#export#..#..#pvc-1",
		VolumeIDPrefix + "10.0.0.1#export#a/b#a/b#pvc-1",
		VolumeIDPrefix + "10.0.0.1#../export#snap-1#snap-1#pvc-1",
	}
	for _, id := range ids {
		t.Run(id, func(t *testing.T) {
			cs, workDir := newTestControllerServer(t)
			other := seedVolume(t, workDir, "pvc-1", "pvc-1")

			resp, err := cs.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{SnapshotId: id})
			require.NoError(t, err)
			require.NotNil(t, resp)
			require.FileExists(t, filepath.Join(other, "data.txt"))
			require.DirExists(t, workDir)
		})
	}
}

func TestDeleteSnapshotRemovesOnlyTheSnapshot(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	params := map[string]string{"server": "10.0.0.1", "share": "/export"}
	src, err := newNFSVolume("pvc-src", 0, params, "")
	require.NoError(t, err)
	sourceDir := seedVolume(t, workDir, "pvc-src", "pvc-src")

	created, err := cs.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		Name: "snap-1", SourceVolumeId: src.id,
	})
	require.NoError(t, err)

	_, err = cs.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{
		SnapshotId: created.Snapshot.SnapshotId,
	})
	require.NoError(t, err)
	require.NoDirExists(t, filepath.Join(workDir, "snap-1", "snap-1"))
	require.FileExists(t, filepath.Join(sourceDir, "data.txt"))
}

func TestPathIsStrictlyInside(t *testing.T) {
	require.True(t, pathIsStrictlyInside("/tmp/nfsdriver/snap-1", "/tmp/nfsdriver/snap-1/snap-1"))
	require.False(t, pathIsStrictlyInside("/tmp/nfsdriver", "/tmp/nfsdriver"))
	require.False(t, pathIsStrictlyInside("/tmp/nfsdriver/snap-1", "/tmp/nfsdriver"))
	require.False(t, pathIsStrictlyInside("/tmp", "/"))
}

func TestIsValidVolumeCapabilities(t *testing.T) {
	rwx := csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER

	tests := []struct {
		name string
		caps []*csi.VolumeCapability
		ok   bool
	}{
		{name: "valid mount capability", caps: []*csi.VolumeCapability{mountCap(rwx)}, ok: true},
		{name: "several valid capabilities", ok: true, caps: []*csi.VolumeCapability{
			mountCap(rwx), mountCap(csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER)}},
		{name: "empty list", caps: nil},
		{name: "nil entry", caps: []*csi.VolumeCapability{nil}},
		{name: "empty entry", caps: []*csi.VolumeCapability{{}}},
		{name: "block access type", caps: []*csi.VolumeCapability{{
			AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
			AccessMode: &csi.VolumeCapability_AccessMode{Mode: rwx},
		}}},
		{name: "no access type", caps: []*csi.VolumeCapability{{
			AccessMode: &csi.VolumeCapability_AccessMode{Mode: rwx},
		}}},
		{name: "no access mode", caps: []*csi.VolumeCapability{{
			AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
		}}},
		{name: "unknown access mode", caps: []*csi.VolumeCapability{
			mountCap(csi.VolumeCapability_AccessMode_UNKNOWN)}},
		{name: "one bad entry among good ones", caps: []*csi.VolumeCapability{mountCap(rwx), nil}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := isValidVolumeCapabilities(tc.caps)
			if tc.ok {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

// Requests that must be refused before anything is mounted or created on the NFS server.
func TestCreateVolumeRejectsUnsafeRequests(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	rwx := csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER
	params := func(subDir string) map[string]string {
		return map[string]string{paramServer: "10.0.0.1", paramShare: "/export", paramSubDir: subDir}
	}

	tests := []struct {
		name string
		req  *csi.CreateVolumeRequest
	}{
		{"subDir is the share root", &csi.CreateVolumeRequest{
			Name: "pvc-1", Parameters: params("."), VolumeCapabilities: []*csi.VolumeCapability{mountCap(rwx)}}},
		{"hash in subDir", &csi.CreateVolumeRequest{
			Name: "pvc-1", Parameters: params("tenant#data"), VolumeCapabilities: []*csi.VolumeCapability{mountCap(rwx)}}},
		{"nil capability", &csi.CreateVolumeRequest{
			Name: "pvc-1", Parameters: params("tenant"), VolumeCapabilities: []*csi.VolumeCapability{nil}}},
		{"no access mode", &csi.CreateVolumeRequest{
			Name: "pvc-1", Parameters: params("tenant"), VolumeCapabilities: []*csi.VolumeCapability{{
				AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}}}}}},
		{"unknown access mode", &csi.CreateVolumeRequest{
			Name: "pvc-1", Parameters: params("tenant"),
			VolumeCapabilities: []*csi.VolumeCapability{mountCap(csi.VolumeCapability_AccessMode_UNKNOWN)}}},
		{"missing share", &csi.CreateVolumeRequest{
			Name: "pvc-1", Parameters: map[string]string{paramServer: "10.0.0.1"},
			VolumeCapabilities: []*csi.VolumeCapability{mountCap(rwx)}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := cs.CreateVolume(context.Background(), tc.req)
			require.Nil(t, resp)
			require.Equal(t, codes.InvalidArgument, status.Code(err), "got: %v", err)
			if tc.name == "missing share" {
				require.ErrorContains(t, err, "share is a required parameter")
			}
		})
	}

	entries, err := os.ReadDir(workDir)
	require.NoError(t, err)
	require.Empty(t, entries, "a rejected request must not touch the working directory")
}

func TestValidateVolumeCapabilitiesRejectsMalformedCaps(t *testing.T) {
	cs, _ := newTestControllerServer(t)

	_, err := cs.ValidateVolumeCapabilities(context.Background(), &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId:           "10.0.0.1#export#pvc-1##",
		VolumeCapabilities: []*csi.VolumeCapability{nil},
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	resp, err := cs.ValidateVolumeCapabilities(context.Background(), &csi.ValidateVolumeCapabilitiesRequest{
		VolumeId: "10.0.0.1#export#pvc-1##",
		VolumeCapabilities: []*csi.VolumeCapability{
			mountCap(csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER)},
	})
	require.NoError(t, err)
	require.NotNil(t, resp.Confirmed)
}

// seedVolume creates the directory a mounted export would expose for the volume at the path
// DeleteVolume works on (workingDir/<mountDir>/<subDir>) and puts a file in it.
func seedVolume(t *testing.T, workDir, mountDir, subDir string) string {
	t.Helper()
	dir := filepath.Join(workDir, mountDir, subDir)
	require.NoError(t, os.MkdirAll(dir, 0755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "data.txt"), []byte("x"), 0644))
	return dir
}

func resetDeletionCache(t *testing.T, cs *ControllerServer) {
	t.Helper()
	c, err := NewTimedCache(time.Minute, func(string) (interface{}, error) { return nil, nil }, false)
	require.NoError(t, err)
	cs.Driver.volDeletionCache = c
}

func TestDeleteVolumeRemovesDirectoryAndIsRepeatable(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	volDir := seedVolume(t, workDir, "pvc-1", "pvc-1")
	id := "10.0.0.1#export#pvc-1##"

	_, err := cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: id})
	require.NoError(t, err)
	require.NoDirExists(t, volDir)

	// Retry served from the deletion cache.
	_, err = cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: id})
	require.NoError(t, err)

	// Retry after the cache expired or the controller restarted: the directory is already gone.
	resetDeletionCache(t, cs)
	_, err = cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: id})
	require.NoError(t, err)
}

func TestDeleteVolumeNestedSubDirIsRepeatable(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	// Volume ID for subDir "ns/claim": the scratch mount dir is named after the uuid.
	volDir := seedVolume(t, workDir, "pvc-1", "ns/claim")
	id := "10.0.0.1#export#ns/claim#pvc-1#"

	_, err := cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: id})
	require.NoError(t, err)
	require.NoDirExists(t, volDir)
	// The now-empty parent "ns" is cleaned up too.
	require.NoDirExists(t, filepath.Join(workDir, "pvc-1", "ns"))

	// With the parent already removed, a repeated delete must still succeed.
	resetDeletionCache(t, cs)
	_, err = cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: id})
	require.NoError(t, err)
}

func TestDeleteVolumeArchiveIsIdempotent(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	volDir := seedVolume(t, workDir, "pvc-1", "pvc-1")
	archived := filepath.Join(workDir, "pvc-1", "archived-pvc-1")
	id := "10.0.0.1#export#pvc-1##archive"

	_, err := cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: id})
	require.NoError(t, err)
	require.NoDirExists(t, volDir)
	require.FileExists(t, filepath.Join(archived, "data.txt"))

	// First attempt succeeded but its response was lost; the retry arrives with an empty
	// cache. It must succeed and leave the archive alone, even with removeArchivedVolumePath
	// set, which would otherwise delete the archive and then fail renaming a missing source.
	resetDeletionCache(t, cs)
	cs.Driver.removeArchivedVolumePath = true
	_, err = cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: id})
	require.NoError(t, err)
	require.FileExists(t, filepath.Join(archived, "data.txt"))
}

func TestDeleteVolumeRetainLeavesData(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	volDir := seedVolume(t, workDir, "pvc-1", "pvc-1")

	_, err := cs.DeleteVolume(context.Background(),
		&csi.DeleteVolumeRequest{VolumeId: "10.0.0.1#export#pvc-1##retain"})
	require.NoError(t, err)
	require.FileExists(t, filepath.Join(volDir, "data.txt"))
}

// An ID that decodes to the share root must be treated as "does not exist" without deleting
// anything: with subDir "." the volume path equals the whole mounted export.
func TestDeleteVolumeIgnoresShareRootIDs(t *testing.T) {
	for _, id := range []string{
		"10.0.0.1#export#.#pvc-1",
		"10.0.0.1#export##pvc-1#",
		"10.0.0.1#export#/#pvc-1",
		VolumeIDPrefix + "10.0.0.1#export#.#pvc-1",
	} {
		t.Run(id, func(t *testing.T) {
			cs, workDir := newTestControllerServer(t)
			// Another volume's data, on the same export.
			other := seedVolume(t, workDir, "pvc-1", "other-volume")

			resp, err := cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: id})
			require.NoError(t, err)
			require.NotNil(t, resp)
			require.FileExists(t, filepath.Join(other, "data.txt"))
		})
	}
}

func TestArchiveVolumeDirMissingSourceKeepsArchive(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	cs.Driver.removeArchivedVolumePath = true
	archived := seedVolume(t, workDir, "pvc-1", "archived-pvc-1")
	vol := &nfsVolume{server: "10.0.0.1", baseDir: "export", subDir: "pvc-1", uuid: "pvc-1"}

	require.NoError(t, archiveVolumeDir(cs.Driver, vol, getInternalVolumePath(workDir, vol)))
	require.FileExists(t, filepath.Join(archived, "data.txt"))
}

func TestArchiveVolumeDirMovesSource(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	cs.Driver.removeArchivedVolumePath = true
	src := seedVolume(t, workDir, "pvc-1", "pvc-1")
	// A stale archive from an earlier volume of the same name is replaced.
	stale := seedVolume(t, workDir, "pvc-1", "archived-pvc-1")
	require.NoError(t, os.WriteFile(filepath.Join(stale, "stale.txt"), []byte("old"), 0644))
	vol := &nfsVolume{server: "10.0.0.1", baseDir: "export", subDir: "pvc-1", uuid: "pvc-1"}

	require.NoError(t, archiveVolumeDir(cs.Driver, vol, src))
	require.NoDirExists(t, src)
	require.FileExists(t, filepath.Join(workDir, "pvc-1", "archived-pvc-1", "data.txt"))
	require.NoFileExists(t, filepath.Join(workDir, "pvc-1", "archived-pvc-1", "stale.txt"))
}

// plantSymlink makes "link" under the mounted export point at a directory outside it, which holds
// "data/precious", the way a client with write access to the export could.
func plantSymlink(t *testing.T, link string) (outside string) {
	t.Helper()
	outside = t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(outside, "data"), 0755))
	require.NoError(t, os.WriteFile(filepath.Join(outside, "data", "precious"), []byte("x"), 0644))
	require.NoError(t, os.MkdirAll(filepath.Dir(link), 0755))
	require.NoError(t, os.Symlink(outside, link))
	return outside
}

// A subDir with a directory level, one of whose levels is a symlink on the export, passes the
// textual "inside the mount" check. DeleteVolume must not delete what the link points at.
func TestDeleteVolumeDoesNotFollowSymlinkOutOfMount(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	outside := plantSymlink(t, filepath.Join(workDir, "pvc-1", "tenant"))

	_, err := cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{
		VolumeId: "10.0.0.1#export#tenant/data#pvc-1#"})
	require.Error(t, err)
	require.Equal(t, codes.Internal, status.Code(err), "got: %v", err)
	require.FileExists(t, filepath.Join(outside, "data", "precious"))
}

// Archiving renames the volume to an "archived-" sibling. A symlink at that sibling's parent
// must not let the rename carry the volume out of the export.
func TestDeleteVolumeArchiveDoesNotFollowSymlinkOutOfMount(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	seedVolume(t, workDir, "pvc-1", "tenant/data")
	outside := plantSymlink(t, filepath.Join(workDir, "pvc-1", "archived-tenant"))
	// No "data" directory outside, so an unconfined rename would succeed and move the volume there.
	require.NoError(t, os.RemoveAll(filepath.Join(outside, "data")))

	_, err := cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{
		VolumeId: "10.0.0.1#export#tenant/data#pvc-1#archive"})
	require.Error(t, err)
	require.Equal(t, codes.Internal, status.Code(err), "got: %v", err)
	require.FileExists(t, filepath.Join(workDir, "pvc-1", "tenant", "data", "data.txt"))
	require.NoDirExists(t, filepath.Join(outside, "data"))
}

// The same nested subDir without a symlink still deletes, and archives, normally.
func TestDeleteVolumeNestedSubDirStillWorks(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	vol := seedVolume(t, workDir, "pvc-1", "tenant/data")
	_, err := cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{
		VolumeId: "10.0.0.1#export#tenant/data#pvc-1#"})
	require.NoError(t, err)
	require.NoDirExists(t, vol)

	cs, workDir = newTestControllerServer(t)
	vol = seedVolume(t, workDir, "pvc-2", "tenant/data")
	_, err = cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{
		VolumeId: "10.0.0.1#export#tenant/data#pvc-2#archive"})
	require.NoError(t, err)
	require.NoDirExists(t, vol)
	require.FileExists(t, filepath.Join(workDir, "pvc-2", "archived-tenant", "data", "data.txt"))
}
