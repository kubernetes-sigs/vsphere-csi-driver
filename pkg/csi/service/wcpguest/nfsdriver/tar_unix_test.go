//go:build !windows
// +build !windows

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
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTarUnpackRestoresModeDespiteUmask(t *testing.T) {
	old := syscall.Umask(0077)
	t.Cleanup(func() { syscall.Umask(old) })

	src := t.TempDir()
	path := filepath.Join(src, "world.txt")
	require.NoError(t, os.WriteFile(path, []byte("world"), 0644))
	require.NoError(t, os.Chmod(path, 0644))

	archive := filepath.Join(t.TempDir(), "snap.tar")
	require.NoError(t, TarPack(src, archive, false))

	dst := filepath.Join(t.TempDir(), "restored")
	require.NoError(t, TarUnpack(archive, dst, false))

	info, err := os.Stat(filepath.Join(dst, "world.txt"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0644), info.Mode().Perm())
}

func TestTarUnpackRestoresArchivedOwner(t *testing.T) {
	src := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(src, "empty"), 0755))
	require.NoError(t, os.WriteFile(filepath.Join(src, "mode600"), []byte("owner-only"), 0600))
	require.NoError(t, os.Symlink("mode600", filepath.Join(src, "link")))

	archive := filepath.Join(t.TempDir(), "snap.tar")
	require.NoError(t, TarPack(src, archive, false))

	want := archivedOwners(t, archive)
	require.Contains(t, want, "mode600")
	require.Contains(t, want, "empty")
	require.Contains(t, want, "link")

	got := map[string]struct{ uid, gid int }{}
	orig := lchown
	lchown = func(path string, uid, gid int) error {
		got[filepath.Base(path)] = struct{ uid, gid int }{uid: uid, gid: gid}
		return orig(path, uid, gid)
	}
	t.Cleanup(func() { lchown = orig })

	dst := filepath.Join(t.TempDir(), "restored")
	require.NoError(t, TarUnpack(archive, dst, false))

	for _, name := range []string{"mode600", "empty", "link"} {
		require.Equal(t, want[name], got[name], name)
	}
}

func TestTarUnpackRestoresForeignOwnerWhenRoot(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("changing a file to another owner requires root")
	}

	src := t.TempDir()
	path := filepath.Join(src, "mode600")
	require.NoError(t, os.WriteFile(path, []byte("owner-only"), 0600))
	require.NoError(t, os.Chmod(path, 0600))
	require.NoError(t, os.Chown(path, 1000, 1000))

	archive := filepath.Join(t.TempDir(), "snap.tar")
	require.NoError(t, TarPack(src, archive, false))

	dst := filepath.Join(t.TempDir(), "restored")
	require.NoError(t, TarUnpack(archive, dst, false))

	info, err := os.Stat(filepath.Join(dst, "mode600"))
	require.NoError(t, err)
	st, ok := info.Sys().(*syscall.Stat_t)
	require.True(t, ok)
	require.Equal(t, uint32(1000), st.Uid)
	require.Equal(t, uint32(1000), st.Gid)
	require.Equal(t, os.FileMode(0600), info.Mode().Perm())
}

func archivedOwners(t *testing.T, archive string) map[string]struct{ uid, gid int } {
	t.Helper()
	f, err := os.Open(archive)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, f.Close()) })

	owners := map[string]struct{ uid, gid int }{}
	r := tar.NewReader(f)
	for {
		hdr, err := r.Next()
		if err != nil {
			break
		}
		owners[filepath.Base(hdr.Name)] = struct{ uid, gid int }{uid: hdr.Uid, gid: hdr.Gid}
	}
	return owners
}
