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
	"archive/tar"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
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
		{name: "absolute subDir", volName: "pvc-1", params: withSubDir("/a14-absolute/path"),
			errPart: "relative path"},
		{name: "absolute subDir from a template", volName: "pvc-1",
			params:  withSubDir("${pvc.metadata.name}", pvcNameKey, "/x"),
			errPart: "relative path"},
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
		{name: "onDelete is kept as written", id: VolumeIDPrefix + "10.0.0.1#export#tenant#pvc-1#Retain",
			want: nfsVolume{server: "10.0.0.1", baseDir: "export", subDir: "tenant", uuid: "pvc-1", onDelete: "Retain"}},
		// A prefixed ID can only have been minted by getVolumeIDFromNfsVol, which always writes
		// five fields; any other shape was written by hand for a statically provisioned volume.
		{name: "prefixed id with three fields", id: VolumeIDPrefix + "10.0.0.1#export#data", errPart: "is not of the form"},
		{name: "prefixed id with four fields", id: VolumeIDPrefix + "10.0.0.1#export#data#", errPart: "is not of the form"},
		{name: "prefixed id with six fields", id: VolumeIDPrefix + "10.0.0.1#export#data###x",
			errPart: "is not of the form"},
		{name: "prefixed legacy slash separated id", id: VolumeIDPrefix + "10.0.0.1/export/data",
			errPart: "is not of the form"},
		{name: "prefixed free-form id", id: VolumeIDPrefix + "pv-nfs-static", errPart: "is not of the form"},
		{name: "unknown onDelete", id: VolumeIDPrefix + "10.0.0.1#export#data##keep", errPart: "OnDelete"},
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

// Archiving a volume under a subDir moves <subDir>/<pv name> to the archived- tree. The subDir
// is removed once it is empty, and kept while another volume still uses it.
func TestDeleteVolumeArchiveUnderSubDirRemovesEmptyParent(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	a := seedVolume(t, workDir, "pvc-a", "tenant/pvc-a")
	b := filepath.Join(workDir, "pvc-a", "tenant", "pvc-b")
	require.NoError(t, os.MkdirAll(b, 0755))

	_, err := cs.DeleteVolume(context.Background(),
		&csi.DeleteVolumeRequest{VolumeId: "10.0.0.1#export#tenant/pvc-a#pvc-a#archive"})
	require.NoError(t, err)
	require.NoDirExists(t, a)
	require.FileExists(t, filepath.Join(workDir, "pvc-a", "archived-tenant", "pvc-a", "data.txt"))
	require.DirExists(t, b, "a subDir still used by another volume must stay")

	require.NoError(t, os.Remove(b))
	c := seedVolume(t, workDir, "pvc-c", "tenant/pvc-c")
	_, err = cs.DeleteVolume(context.Background(),
		&csi.DeleteVolumeRequest{VolumeId: "10.0.0.1#export#tenant/pvc-c#pvc-c#archive"})
	require.NoError(t, err)
	require.NoDirExists(t, c)
	require.FileExists(t, filepath.Join(workDir, "pvc-c", "archived-tenant", "pvc-c", "data.txt"))
	require.NoDirExists(t, filepath.Join(workDir, "pvc-c", "tenant"), "the empty subDir must be removed")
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
		VolumeIDPrefix + "10.0.0.1#export#.#pvc-1#",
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

// The handle of a statically provisioned PersistentVolume is whatever its author wrote. Unless it
// is exactly in the shape CreateVolume mints, DeleteVolume must treat it as a volume that does not
// exist and leave the directory it seems to name alone, even though the older ID shapes that
// getNfsVolFromID still decodes for unprefixed IDs would name one.
func TestDeleteVolumeLeavesDataOfHandlesItDidNotMint(t *testing.T) {
	for _, id := range []string{
		VolumeIDPrefix + "10.0.0.1#export#data",
		VolumeIDPrefix + "10.0.0.1#export#data#",
		VolumeIDPrefix + "10.0.0.1#export#data###x",
		VolumeIDPrefix + "10.0.0.1/export/data",
		VolumeIDPrefix + "10.0.0.1#export#data##keep",
		VolumeIDPrefix + "10.0.0.1#export#data##retained",
	} {
		t.Run(id, func(t *testing.T) {
			cs, workDir := newTestControllerServer(t)
			// Where DeleteVolume would look for subDir "data" if it decoded the handle.
			data := seedVolume(t, workDir, "data", "data")

			resp, err := cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: id})
			require.NoError(t, err)
			require.NotNil(t, resp)
			require.FileExists(t, filepath.Join(data, "data.txt"))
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

// A snapshot ID is decoded by DeleteSnapshot, which removes the snapshot's directory, and by a
// restore, which reads the archive in it. An ID whose directory resolves to the share root or
// above it, or whose archive lies outside it, must be refused.
func TestGetNfsSnapFromIDRejectsUnsafeIDs(t *testing.T) {
	for _, id := range []string{
		"10.0.0.1#export####",
		"10.0.0.1#export#.#.#pvc-1",
		"10.0.0.1#export#/#/#pvc-1",
		"10.0.0.1#export#..#..#pvc-1",
		"10.0.0.1#export#snap-1#snap-1#",
		"10.0.0.1#export#snap-1#snap-1#../pvc-1",
		"10.0.0.1#../export#snap-1#snap-1#pvc-1",
		VolumeIDPrefix + "10.0.0.1#export#.#.#pvc-1",
	} {
		_, err := getNfsSnapFromID(id)
		require.Error(t, err, id)
	}

	snap, err := getNfsSnapFromID(VolumeIDPrefix + "10.0.0.1#export#snap-1#snap-1#pvc-1")
	require.NoError(t, err)
	require.Equal(t, "snap-1", snap.uuid)
	require.Equal(t, "pvc-1", snap.src)
}

// DeleteSnapshot of an ID that decodes to the share root must succeed without removing anything:
// the snapshot directory would be the whole mounted export.
func TestDeleteSnapshotIgnoresShareRootIDs(t *testing.T) {
	for _, id := range []string{
		"10.0.0.1#export####",
		VolumeIDPrefix + "10.0.0.1#export#.#.#pvc-1",
	} {
		t.Run(id, func(t *testing.T) {
			cs, workDir := newTestControllerServer(t)
			other := seedVolume(t, workDir, "pvc-1", "pvc-1")

			_, err := cs.DeleteSnapshot(context.Background(), &csi.DeleteSnapshotRequest{SnapshotId: id})
			require.NoError(t, err)
			require.FileExists(t, filepath.Join(other, "data.txt"))
		})
	}
}

const testSourceVolumeID = VolumeIDPrefix + "10.0.0.1#export#pvc-src##"

func tarEntries(t *testing.T, archive string) []string {
	t.Helper()
	f, err := os.Open(archive)
	require.NoError(t, err)
	defer f.Close()
	var names []string
	r := tar.NewReader(f)
	for {
		hdr, err := r.Next()
		if err == io.EOF {
			return names
		}
		require.NoError(t, err)
		names = append(names, hdr.Name)
	}
}

// A retry of CreateSnapshot, for example after its response was lost, must return the snapshot
// that was cut rather than archive the volume again: content, size and creation time stay those
// of the first call.
func TestCreateSnapshotIsIdempotent(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	srcDir := seedVolume(t, workDir, "pvc-src", "pvc-src")
	req := &csi.CreateSnapshotRequest{Name: "snap-1", SourceVolumeId: testSourceVolumeID}

	first, err := cs.CreateSnapshot(context.Background(), req)
	require.NoError(t, err)
	archive := filepath.Join(workDir, "snap-1", "snap-1", "pvc-src.tar")
	fi, err := os.Stat(archive)
	require.NoError(t, err)
	require.Equal(t, fi.Size(), first.Snapshot.SizeBytes)
	require.NoFileExists(t, archive+partialArchiveSuffix)

	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "later.txt"), []byte("after the snapshot"), 0644))
	second, err := cs.CreateSnapshot(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, first.Snapshot.SnapshotId, second.Snapshot.SnapshotId)
	require.Equal(t, first.Snapshot.SizeBytes, second.Snapshot.SizeBytes)
	require.True(t, first.Snapshot.CreationTime.AsTime().Equal(second.Snapshot.CreationTime.AsTime()))
	require.NotContains(t, tarEntries(t, archive), "later.txt")
}

// While an attempt for a snapshot is still running, typically one whose caller already gave up
// waiting, another attempt must not write the same archive: it is told to come back later.
func TestCreateSnapshotRefusedWhileInProgress(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	seedVolume(t, workDir, "pvc-src", "pvc-src")
	srcVol, err := getNfsVolFromID(testSourceVolumeID)
	require.NoError(t, err)
	snap, err := newNFSSnapshot("snap-1", nil, srcVol)
	require.NoError(t, err)
	req := &csi.CreateSnapshotRequest{Name: "snap-1", SourceVolumeId: testSourceVolumeID}

	require.True(t, cs.Driver.volumeLocks.TryAcquire(snap.id))
	_, err = cs.CreateSnapshot(context.Background(), req)
	require.Equal(t, codes.Aborted, status.Code(err), "got: %v", err)
	require.NoDirExists(t, filepath.Join(workDir, "snap-1"))

	cs.Driver.volumeLocks.Release(snap.id)
	_, err = cs.CreateSnapshot(context.Background(), req)
	require.NoError(t, err)
}

// A snapshot that fails part-way is never reported, so the snapshotter has no ID to delete: the
// partial archive and the snapshot's directory must not be left on the export.
func TestCreateSnapshotRemovesPartialArchiveOnFailure(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	// The source volume has no directory on the export, so archiving fails after the archive file
	// was created.
	_, err := cs.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		Name: "snap-1", SourceVolumeId: VolumeIDPrefix + "10.0.0.1#export#pvc-missing##",
	})
	require.Equal(t, codes.Internal, status.Code(err), "got: %v", err)
	require.NoDirExists(t, filepath.Join(workDir, "snap-1", "snap-1"))
}

// A restore can outlast the provisioner's timeout, so the provisioner asks again once the copy
// has finished. That retry must return the volume instead of copying again; after a restart,
// which forgets the first copy, copying again over it, symlinks included, must still succeed.
func TestCreateVolumeFromSnapshotRetry(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	srcDir := seedVolume(t, workDir, "pvc-src", "pvc-src")
	require.NoError(t, os.Symlink("data.txt", filepath.Join(srcDir, "link")))
	snap, err := cs.CreateSnapshot(context.Background(),
		&csi.CreateSnapshotRequest{Name: "snap-1", SourceVolumeId: testSourceVolumeID})
	require.NoError(t, err)

	// CreateVolume adds the resolved subDir to the parameters it is given, so every call gets a
	// request of its own, as each one arriving over gRPC does.
	restore := func() error {
		_, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
			Name:               "pvc-restored",
			Parameters:         map[string]string{paramServer: "10.0.0.1", paramShare: "/export"},
			VolumeCapabilities: []*csi.VolumeCapability{mountCap(csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER)},
			VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{
				Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: snap.Snapshot.SnapshotId}}},
		})
		return err
	}
	require.NoError(t, restore())
	restored := filepath.Join(workDir, "pvc-restored", "pvc-restored")
	require.FileExists(t, filepath.Join(restored, "data.txt"))

	// Not copied again: the file removed here stays removed.
	require.NoError(t, os.Remove(filepath.Join(restored, "data.txt")))
	require.NoError(t, restore())
	require.NoFileExists(t, filepath.Join(restored, "data.txt"))

	c, err := NewTimedCache(time.Hour, func(string) (interface{}, error) { return nil, nil }, false)
	require.NoError(t, err)
	cs.Driver.volPopulatedCache = c
	require.NoError(t, restore())
	require.FileExists(t, filepath.Join(restored, "data.txt"))
	target, err := os.Readlink(filepath.Join(restored, "link"))
	require.NoError(t, err)
	require.Equal(t, "data.txt", target)
}

// A retry that comes while the copy still runs does not wait for it: the copy holds the volume lock,
// so the retry is refused with Aborted at once, and only one that comes after it is answered.
func TestCreateVolumeRetryRefusedWhileCopyRuns(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	seedVolume(t, workDir, "pvc-src", "pvc-src")
	req := func() *csi.CreateVolumeRequest {
		return &csi.CreateVolumeRequest{
			Name:       "pvc-clone",
			Parameters: map[string]string{paramServer: "10.0.0.1", paramShare: "/export"},
			VolumeCapabilities: []*csi.VolumeCapability{
				mountCap(csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER)},
			VolumeContentSource: &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Volume{
				Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: testSourceVolumeID}}},
		}
	}

	// The first attempt, still copying, holds the lock.
	require.True(t, cs.Driver.volumeLocks.TryAcquire("pvc-clone"))
	start := time.Now()
	_, err := cs.CreateVolume(context.Background(), req())
	require.Equal(t, codes.Aborted, status.Code(err), "got: %v", err)
	require.Less(t, time.Since(start), 5*time.Second)
	require.NoDirExists(t, filepath.Join(workDir, "pvc-clone"))

	cs.Driver.volumeLocks.Release("pvc-clone")
	_, err = cs.CreateVolume(context.Background(), req())
	require.NoError(t, err)
}

// The volume ID does not name the content source, so a request for a volume of the same name and
// parameters but another source is for a different volume. It must be refused with AlreadyExists
// instead of returning the volume populated from the first source as if it held the second.
func TestCreateVolumeWithAnotherContentSourceAlreadyExists(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	seedVolume(t, workDir, "pvc-src", "pvc-src")
	snapA, err := cs.CreateSnapshot(context.Background(),
		&csi.CreateSnapshotRequest{Name: "snap-a", SourceVolumeId: testSourceVolumeID})
	require.NoError(t, err)
	snapB, err := cs.CreateSnapshot(context.Background(),
		&csi.CreateSnapshotRequest{Name: "snap-b", SourceVolumeId: testSourceVolumeID})
	require.NoError(t, err)
	fromSnapshot := func(id string) *csi.VolumeContentSource {
		return &csi.VolumeContentSource{Type: &csi.VolumeContentSource_Snapshot{
			Snapshot: &csi.VolumeContentSource_SnapshotSource{SnapshotId: id}}}
	}
	create := func(src *csi.VolumeContentSource) error {
		_, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
			Name:       "pvc-restored",
			Parameters: map[string]string{paramServer: "10.0.0.1", paramShare: "/export"},
			VolumeCapabilities: []*csi.VolumeCapability{
				mountCap(csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER)},
			VolumeContentSource: src,
		})
		return err
	}
	require.NoError(t, create(fromSnapshot(snapA.Snapshot.SnapshotId)))

	for name, src := range map[string]*csi.VolumeContentSource{
		"another snapshot": fromSnapshot(snapB.Snapshot.SnapshotId),
		"a volume": {Type: &csi.VolumeContentSource_Volume{
			Volume: &csi.VolumeContentSource_VolumeSource{VolumeId: testSourceVolumeID}}},
	} {
		err := create(src)
		require.Equal(t, codes.AlreadyExists, status.Code(err), "%s: got %v", name, err)
	}
	// A retry with the volume's own source is still answered from the cache.
	require.NoError(t, create(fromSnapshot(snapA.Snapshot.SnapshotId)))
}

// isMounted reports whether the fake mounter of cs has something mounted at path.
func isMounted(t *testing.T, cs *ControllerServer, path string) bool {
	t.Helper()
	notMnt, err := cs.Driver.ns.mounter.IsLikelyNotMountPoint(path)
	if os.IsNotExist(err) {
		return false
	}
	require.NoError(t, err)
	return !notMnt
}

// Operations on the same snapshot or volume share its scratch mount. One that finishes, such as a
// lookup of the snapshot, must leave it mounted for one still using it, such as a restore reading
// the archive or CreateSnapshot writing it: unmounting it under them loses the export, and the
// mount point, from under their feet.
func TestScratchMountOutlivesOverlappingSnapshotLookup(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	seedVolume(t, workDir, "pvc-src", "pvc-src")
	created, err := cs.CreateSnapshot(context.Background(),
		&csi.CreateSnapshotRequest{Name: "snap-1", SourceVolumeId: testSourceVolumeID})
	require.NoError(t, err)
	snap, err := getNfsSnapFromID(created.Snapshot.SnapshotId)
	require.NoError(t, err)
	vol := volumeFromSnapshot(snap)
	scratch := getInternalMountPath(workDir, vol)

	// Another operation on the snapshot has its export mounted.
	require.NoError(t, cs.internalMount(context.Background(), vol, nil, nil))
	require.True(t, isMounted(t, cs, scratch))

	got, err := cs.GetSnapshot(context.Background(), created.Snapshot.SnapshotId, nil)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.True(t, isMounted(t, cs, scratch), "the lookup unmounted the export from under the other operation")

	// The fake mounter covers nothing, so the archive is still in the mount point once it is
	// unmounted, and removing the mount point fails; the unmount itself is what matters here.
	_ = cs.internalUnmount(context.Background(), vol)
	require.False(t, isMounted(t, cs, scratch), "the last operation to finish unmounts the export")
	require.Empty(t, cs.Driver.scratchMounts.entries)
}

// Concurrent operations on one scratch mount each find it mounted for as long as they use it, and
// it is unmounted once they are all done.
func TestScratchMountConcurrentOperations(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	vol, err := getNfsVolFromID(testSourceVolumeID)
	require.NoError(t, err)
	scratch := getInternalMountPath(workDir, vol)

	const workers, rounds = 8, 25
	errs := make(chan error, workers*rounds)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range rounds {
				if err := cs.internalMount(context.Background(), vol, nil, nil); err != nil {
					errs <- err
					return
				}
				if notMnt, err := cs.Driver.ns.mounter.IsLikelyNotMountPoint(scratch); err != nil || notMnt {
					errs <- fmt.Errorf("%s is not mounted while in use (err: %v)", scratch, err)
				}
				if err := cs.internalUnmount(context.Background(), vol); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	require.False(t, isMounted(t, cs, scratch))
	require.Empty(t, cs.Driver.scratchMounts.entries)
}

// A statically provisioned volume whose handle leaves the name empty gets the scratch path of its
// directory, so volumes with the same directory on two exports want the same path. An operation on
// one must not share the other's mount, where it would read or write the other export's data: it
// is refused with Aborted, which the caller retries, until the path is free. Operations on the
// same export still share the mount, however the export is written.
func TestScratchMountIsNotSharedAcrossExports(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	ctx := context.Background()
	volA, err := getNfsVolFromID(VolumeIDPrefix + "10.0.0.1#export-a#data##")
	require.NoError(t, err)
	scratch := getInternalMountPath(workDir, volA)
	mountedFrom := func() []string {
		t.Helper()
		mountPoints, err := cs.Driver.ns.mounter.List()
		require.NoError(t, err)
		var devices []string
		for _, mp := range mountPoints {
			devices = append(devices, mp.Device)
		}
		return devices
	}

	// An operation on volume A, such as a snapshot of it, has its export mounted.
	require.NoError(t, cs.internalMount(ctx, volA, nil, nil))
	require.Equal(t, []string{"10.0.0.1:/export-a"}, mountedFrom())

	for name, id := range map[string]string{
		"another server": VolumeIDPrefix + "10.0.0.2#export-a#data##",
		"another share":  VolumeIDPrefix + "10.0.0.1#export-b#data##",
	} {
		vol, err := getNfsVolFromID(id)
		require.NoError(t, err)
		require.Equal(t, scratch, getInternalMountPath(workDir, vol), name)
		err = cs.internalMount(ctx, vol, nil, nil)
		require.Equal(t, codes.Aborted, status.Code(err), "%s: got %v", name, err)
		// The RPCs keep the code, so that the snapshotter or provisioner retries.
		_, err = cs.CreateSnapshot(ctx, &csi.CreateSnapshotRequest{Name: "snap-1", SourceVolumeId: id})
		require.Equal(t, codes.Aborted, status.Code(err), "%s: got %v", name, err)
		require.Equal(t, []string{"10.0.0.1:/export-a"}, mountedFrom(), name)
	}

	// Another handle of the same export and directory, and the share written with the leading "/"
	// a VolumeSnapshotClass parameter has, share the mount.
	sameHandle, err := getNfsVolFromID(VolumeIDPrefix + "10.0.0.1#export-a#data##retain")
	require.NoError(t, err)
	sameShare := &nfsVolume{id: volA.id, server: "10.0.0.1", baseDir: "/export-a/", subDir: "data"}
	for _, vol := range []*nfsVolume{sameHandle, sameShare} {
		require.NoError(t, cs.internalMount(ctx, vol, nil, nil))
	}
	for range 3 {
		require.NoError(t, cs.internalUnmount(ctx, volA))
	}
	require.Empty(t, mountedFrom())
	require.Empty(t, cs.Driver.scratchMounts.entries)

	// Once the path is free, an operation on the other export mounts its own.
	volB, err := getNfsVolFromID(VolumeIDPrefix + "10.0.0.1#export-b#data##")
	require.NoError(t, err)
	require.NoError(t, cs.internalMount(ctx, volB, nil, nil))
	require.Equal(t, []string{"10.0.0.1:/export-b"}, mountedFrom())
	require.NoError(t, cs.internalUnmount(ctx, volB))
	require.Empty(t, cs.Driver.scratchMounts.entries)
}

// GetSnapshot reports the source volume CreateSnapshot recorded, which the snapshot ID cannot
// name when the source has a subdirectory of its own or the snapshot is on another export. An
// archive cut before the source was recorded is still found, without a source.
func TestGetSnapshotReportsSourceVolume(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	sourceID := VolumeIDPrefix + "10.0.0.1#export#team/data#pvc-src#retain"
	seedVolume(t, workDir, "pvc-src", "team/data")
	created, err := cs.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		Name: "snap-1", SourceVolumeId: sourceID,
		Parameters: map[string]string{paramServer: "10.0.0.2", paramShare: "/snapshots"},
	})
	require.NoError(t, err)
	require.Equal(t, sourceID, created.Snapshot.SourceVolumeId)

	got, err := cs.GetSnapshot(context.Background(), created.Snapshot.SnapshotId, nil)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, sourceID, got.SourceVolumeId)

	// A retry finds the record next to the archive and returns the snapshot as it is.
	again, err := cs.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
		Name: "snap-1", SourceVolumeId: sourceID,
		Parameters: map[string]string{paramServer: "10.0.0.2", paramShare: "/snapshots"},
	})
	require.NoError(t, err)
	require.Equal(t, created.Snapshot.SizeBytes, again.Snapshot.SizeBytes)

	require.NoError(t, os.Remove(filepath.Join(workDir, "snap-1", "snap-1", "pvc-src.source-volume-id")))
	got, err = cs.GetSnapshot(context.Background(), created.Snapshot.SnapshotId, nil)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Empty(t, got.SourceVolumeId)
	require.True(t, got.ReadyToUse)
}

// A snapshot that failed after its source was recorded leaves nothing behind either.
func TestRemoveFailedSnapshotRemovesSourceRecord(t *testing.T) {
	snapDir := filepath.Join(t.TempDir(), "snap-1")
	require.NoError(t, os.Mkdir(snapDir, 0755))
	partial := filepath.Join(snapDir, "pvc-src.tar"+partialArchiveSuffix)
	record := filepath.Join(snapDir, "pvc-src.source-volume-id")
	require.NoError(t, os.WriteFile(partial, []byte("x"), 0644))
	require.NoError(t, os.WriteFile(record, []byte(testSourceVolumeID), 0644))

	removeFailedSnapshot(snapDir, partial, record)
	require.NoDirExists(t, snapDir)
}

func TestWithMountHintExplainsAccessDeniedAndKeepsTheCode(t *testing.T) {
	denied := status.Error(codes.Internal,
		"mount failed: exit status 32\nmount.nfs: access denied by server while mounting 10.0.0.1:/export")
	got := withMountHint(denied)
	require.Equal(t, codes.Internal, status.Code(got))
	require.Contains(t, got.Error(), "access denied by server")
	require.Contains(t, got.Error(), "unconfined AppArmor profile")

	// A retryable code stays retryable.
	require.Equal(t, codes.Aborted, status.Code(withMountHint(status.Error(codes.Aborted, mountDeniedMessage))))

	// Other failures, and no failure, are untouched.
	other := status.Error(codes.Internal, "mount failed: connection timed out")
	require.Equal(t, other, withMountHint(other))
	require.NoError(t, withMountHint(nil))
}

// UBMCNS-2869: PVCs of one StorageClass with a literal subDir used to share one directory, so
// deleting one PVC removed the data of the others.
func TestNewNFSVolumeGivesEachPVCItsOwnDirectoryUnderSubDir(t *testing.T) {
	params := map[string]string{paramServer: "10.0.0.1", paramShare: "/export", paramSubDir: "a14-shared-dir"}

	a, err := newNFSVolume("pvc-a", 0, params, "")
	require.NoError(t, err)
	b, err := newNFSVolume("pvc-b", 0, params, "")
	require.NoError(t, err)

	require.Equal(t, "a14-shared-dir/pvc-a", a.subDir)
	require.Equal(t, "a14-shared-dir/pvc-b", b.subDir)
	require.NotEqual(t, getInternalVolumePath("/work", a)[len("/work/pvc-a/"):],
		getInternalVolumePath("/work", b)[len("/work/pvc-b/"):], "the two volumes must not share a directory")
	require.NotEqual(t, a.id, b.id)

	// The ID still decodes to the same directory, so DeleteVolume removes only that PVC's directory.
	decoded, err := getNfsVolFromID(a.id)
	require.NoError(t, err)
	require.Equal(t, "a14-shared-dir/pvc-a", decoded.subDir)
	require.Equal(t, "pvc-a", decoded.uuid)
}

// The PV name is the last path component of every volume directory unless the subDir template
// already expands ${pv.metadata.name}. A template that expands to the same path for several PVCs
// would otherwise share one directory, with the same data loss as a literal subDir.
func TestNewNFSVolumeAppendsPVNameUnlessTemplateHasIt(t *testing.T) {
	tests := []struct {
		name, subDir string
		meta         map[string]string
		want         string
	}{
		{name: "not set", want: "pvc-1"},
		{name: "literal", subDir: "a14-shared-dir", want: "a14-shared-dir/pvc-1"},
		{name: "namespace and pvc name", subDir: "${pvc.metadata.namespace}/${pvc.metadata.name}",
			meta: map[string]string{pvcNamespaceKey: "ns", pvcNameKey: "claim", pvNameKey: "pvc-1"},
			want: "ns/claim/pvc-1"},
		{name: "namespace alone", subDir: "${pvc.metadata.namespace}",
			meta: map[string]string{pvcNamespaceKey: "ns", pvcNameKey: "claim", pvNameKey: "pvc-1"},
			want: "ns/pvc-1"},
		{name: "pvc name alone", subDir: "${pvc.metadata.name}",
			meta: map[string]string{pvcNamespaceKey: "ns", pvcNameKey: "claim", pvNameKey: "pvc-1"},
			want: "claim/pvc-1"},
		{name: "pv name in the template", subDir: "tenant/${pv.metadata.name}",
			meta: map[string]string{pvNameKey: "pvc-1"}, want: "tenant/pvc-1"},
		{name: "pv name in the middle of the template", subDir: "${pv.metadata.name}/data",
			meta: map[string]string{pvNameKey: "pvc-1"}, want: "pvc-1/data"},
		// Without the provisioner's metadata the placeholder is not expanded and would name one
		// literal directory for every PVC, so the PV name is still appended.
		{name: "pv name placeholder not expanded", subDir: "tenant/${pv.metadata.name}",
			want: "tenant/${pv.metadata.name}/pvc-1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			params := map[string]string{paramServer: "10.0.0.1", paramShare: "/export"}
			if tt.subDir != "" {
				params[paramSubDir] = tt.subDir
			}
			for k, v := range tt.meta {
				params[k] = v
			}
			vol, err := newNFSVolume("pvc-1", 0, params, "")
			require.NoError(t, err)
			require.Equal(t, tt.want, vol.subDir)

			decoded, err := getNfsVolFromID(vol.id)
			require.NoError(t, err)
			require.Equal(t, tt.want, decoded.subDir, "the ID must decode to the directory that was created")
		})
	}
}

// Xing's three collision cases: two PVCs that expand a template to the same path still get
// different directories.
func TestNewNFSVolumeTemplatesThatCollideGetSeparateDirectories(t *testing.T) {
	tests := []struct {
		name, subDir string
		a, b         map[string]string
	}{
		{name: "same namespace", subDir: "${pvc.metadata.namespace}",
			a: map[string]string{pvcNamespaceKey: "ns", pvcNameKey: "one", pvNameKey: "pvc-a"},
			b: map[string]string{pvcNamespaceKey: "ns", pvcNameKey: "two", pvNameKey: "pvc-b"}},
		{name: "same pvc name in two namespaces", subDir: "${pvc.metadata.name}",
			a: map[string]string{pvcNamespaceKey: "ns1", pvcNameKey: "data", pvNameKey: "pvc-a"},
			b: map[string]string{pvcNamespaceKey: "ns2", pvcNameKey: "data", pvNameKey: "pvc-b"}},
		{name: "same namespace and name in two clusters", subDir: "${pvc.metadata.namespace}/${pvc.metadata.name}",
			a: map[string]string{pvcNamespaceKey: "ns", pvcNameKey: "data", pvNameKey: "pvc-a"},
			b: map[string]string{pvcNamespaceKey: "ns", pvcNameKey: "data", pvNameKey: "pvc-b"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mk := func(name string, meta map[string]string) *nfsVolume {
				params := map[string]string{paramServer: "10.0.0.1", paramShare: "/export", paramSubDir: tt.subDir}
				for k, v := range meta {
					params[k] = v
				}
				vol, err := newNFSVolume(name, 0, params, "")
				require.NoError(t, err)
				return vol
			}
			a, b := mk("pvc-a", tt.a), mk("pvc-b", tt.b)
			require.NotEqual(t, a.subDir, b.subDir)
			require.Equal(t, "pvc-a", filepath.Base(a.subDir))
			require.Equal(t, "pvc-b", filepath.Base(b.subDir))
		})
	}
}

func TestDeleteVolumeOfOnePVCUnderSubDirKeepsTheOthers(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	// Two PVCs on subDir "shared", on one export: the second mount sees the first PVC's data.
	a := seedVolume(t, workDir, "pvc-a", "shared/pvc-a")
	b := filepath.Join(workDir, "pvc-a", "shared", "pvc-b")
	require.NoError(t, os.MkdirAll(b, 0755))
	require.NoError(t, os.WriteFile(filepath.Join(b, "data.txt"), []byte("x"), 0644))

	_, err := cs.DeleteVolume(context.Background(),
		&csi.DeleteVolumeRequest{VolumeId: "10.0.0.1#export#shared/pvc-a#pvc-a#"})
	require.NoError(t, err)
	require.NoDirExists(t, a)
	require.FileExists(t, filepath.Join(b, "data.txt"), "the other PVC's data must survive")
}

// newSharedExportControllerServer returns a controller server whose internal mounts all land on one
// directory, the export, as they do against a real NFS server. The fake mounter otherwise gives
// every volume a private scratch directory, so two volumes could never share a path on it.
func newSharedExportControllerServer(t *testing.T) (*ControllerServer, string) {
	t.Helper()
	cs, _ := newTestControllerServer(t)
	export := t.TempDir()
	cs.Driver.ns.mounter.(*fakeNFSMounter).mountHook = func(_, target string) error {
		if err := os.Remove(target); err != nil {
			return err
		}
		return os.Symlink(export, target)
	}
	return cs, export
}

// createOnSharedExport runs CreateVolume as the external-provisioner sends it, with the PVC and PV
// metadata, writes one file into the volume and returns the volume ID and its directory on export.
func createOnSharedExport(t *testing.T, cs *ControllerServer, export string,
	params map[string]string, pvcNamespace, pvcName, pvName string) (string, string) {
	t.Helper()
	p := map[string]string{paramServer: "10.0.0.1", paramShare: "/export",
		pvcNamespaceKey: pvcNamespace, pvcNameKey: pvcName, pvNameKey: pvName}
	for k, v := range params {
		p[k] = v
	}
	resp, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
		Name:       pvName,
		Parameters: p,
		VolumeCapabilities: []*csi.VolumeCapability{
			mountCap(csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER)},
	})
	require.NoError(t, err)
	dir := filepath.Join(export, resp.Volume.VolumeContext[paramSubDir])
	require.DirExists(t, dir)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "data.txt"), []byte(pvName), 0644))
	return resp.Volume.VolumeId, dir
}

// Two PVCs whose subDir template expands to the same path each get their own directory, so
// deleting one leaves the other's data. This drives CreateVolume and DeleteVolume end to end on
// one export, for a literal subDir and for the templates that are not unique per volume.
func TestDeleteOneOfTwoPVCsWithTheSameExpandedSubDirKeepsTheOther(t *testing.T) {
	tests := []struct {
		name, subDir           string
		nsA, nameA, nsB, nameB string
	}{
		{name: "literal subDir", subDir: "shared",
			nsA: "ns1", nameA: "one", nsB: "ns1", nameB: "two"},
		{name: "two PVCs in one namespace", subDir: "${pvc.metadata.namespace}",
			nsA: "ns1", nameA: "one", nsB: "ns1", nameB: "two"},
		{name: "PVC of the same name in two namespaces", subDir: "${pvc.metadata.name}",
			nsA: "ns1", nameA: "data", nsB: "ns2", nameB: "data"},
		{name: "same namespace and name from two guest clusters on one export",
			subDir: "${pvc.metadata.namespace}/${pvc.metadata.name}",
			nsA:    "ns1", nameA: "data", nsB: "ns1", nameB: "data"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cs, export := newSharedExportControllerServer(t)
			params := map[string]string{paramSubDir: tt.subDir}
			idA, dirA := createOnSharedExport(t, cs, export, params, tt.nsA, tt.nameA, "pvc-a")
			_, dirB := createOnSharedExport(t, cs, export, params, tt.nsB, tt.nameB, "pvc-b")
			require.NotEqual(t, dirA, dirB)

			_, err := cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: idA})
			require.NoError(t, err)
			require.NoDirExists(t, dirA)
			got, err := os.ReadFile(filepath.Join(dirB, "data.txt"))
			require.NoError(t, err, "the other PVC's data must survive")
			require.Equal(t, "pvc-b", string(got))
		})
	}
}

// A PVC deleted and created again under the same namespace and name gets a new PV. The old PV is
// deleted after the PVC, so its DeleteVolume can run once the new volume is in use. With a
// ${pvc.metadata.namespace}/${pvc.metadata.name} subDir both PVs expand to the same path, which is
// why the PV name is appended to it too: otherwise deleting the old PV removes the new PVC's data,
// and with onDelete: retain the new PVC mounts the old PVC's data.
func TestRecreatedPVCOfTheSameNameGetsANewDirectory(t *testing.T) {
	subDir := map[string]string{paramSubDir: "${pvc.metadata.namespace}/${pvc.metadata.name}"}

	t.Run("deleting the old PV leaves the new PVC's data", func(t *testing.T) {
		cs, export := newSharedExportControllerServer(t)
		oldID, oldDir := createOnSharedExport(t, cs, export, subDir, "ns1", "data", "pvc-old")
		_, newDir := createOnSharedExport(t, cs, export, subDir, "ns1", "data", "pvc-new")
		require.NotEqual(t, oldDir, newDir)

		_, err := cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: oldID})
		require.NoError(t, err)
		require.NoDirExists(t, oldDir)
		require.FileExists(t, filepath.Join(newDir, "data.txt"))
	})

	t.Run("onDelete retain: the new PVC does not see the old PVC's data", func(t *testing.T) {
		cs, export := newSharedExportControllerServer(t)
		params := map[string]string{paramSubDir: subDir[paramSubDir], paramOnDelete: "retain"}
		oldID, oldDir := createOnSharedExport(t, cs, export, params, "ns1", "data", "pvc-old")
		_, err := cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{VolumeId: oldID})
		require.NoError(t, err)
		require.FileExists(t, filepath.Join(oldDir, "data.txt"), "retain keeps the old data")

		p := map[string]string{paramServer: "10.0.0.1", paramShare: "/export",
			pvcNamespaceKey: "ns1", pvcNameKey: "data", pvNameKey: "pvc-new"}
		for k, v := range params {
			p[k] = v
		}
		resp, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
			Name: "pvc-new", Parameters: p,
			VolumeCapabilities: []*csi.VolumeCapability{
				mountCap(csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER)},
		})
		require.NoError(t, err)
		newDir := filepath.Join(export, resp.Volume.VolumeContext[paramSubDir])
		require.NotEqual(t, oldDir, newDir)
		require.NoFileExists(t, filepath.Join(newDir, "data.txt"))
	})
}

// UBMCNS-2976: a CreateVolume whose mount of the export fails, such as an unreachable server or a
// rejected mount option, must not leave a scratch directory in the controller's working directory.
func TestCreateVolumeMountFailureLeavesNoScratchDirectory(t *testing.T) {
	cs, workDir := newTestControllerServer(t)
	cs.Driver.ns.mounter.(*fakeNFSMounter).mountHook = func(_, _ string) error {
		return fmt.Errorf("mount.nfs: Connection timed out")
	}

	for i := 0; i < 3; i++ {
		_, err := cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
			Name:               fmt.Sprintf("pvc-%d", i),
			VolumeCapabilities: []*csi.VolumeCapability{mountCap(csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER)},
			Parameters:         map[string]string{paramServer: "10.0.0.1", paramShare: "/export"},
		})
		require.Equal(t, codes.Internal, status.Code(err), "got: %v", err)
	}

	entries, err := os.ReadDir(workDir)
	require.NoError(t, err)
	require.Empty(t, entries, "failed creates leaked scratch directories")
	require.Empty(t, cs.Driver.scratchMounts.entries, "scratch mount bookkeeping must be released")
}
