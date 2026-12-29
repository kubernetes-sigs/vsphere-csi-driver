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

// A restore on an export with root_squash cannot chown. It must keep working, as it did before ownership was
// restored, instead of failing the whole unpack. The archive names owner 0, which an unprivileged process cannot give.
func TestTarUnpackToleratesOwnerItCannotRestore(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can restore any owner")
	}
	archive := filepath.Join(t.TempDir(), "snap.tar")
	f, err := os.Create(archive)
	require.NoError(t, err)
	tw := tar.NewWriter(f)
	body := []byte("data")
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "dir/", Typeflag: tar.TypeDir, Mode: 0755, Uid: 0, Gid: 0}))
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "dir/file", Typeflag: tar.TypeReg, Mode: 0600,
		Size: int64(len(body)), Uid: 0, Gid: 0}))
	_, err = tw.Write(body)
	require.NoError(t, err)
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "dir/link", Typeflag: tar.TypeSymlink, Linkname: "file",
		Uid: 0, Gid: 0}))
	require.NoError(t, tw.Close())
	require.NoError(t, f.Close())

	dst := filepath.Join(t.TempDir(), "restored")
	require.NoError(t, TarUnpack(archive, dst, false))

	info, err := os.Stat(filepath.Join(dst, "dir", "file"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), info.Mode().Perm(), "the mode is still restored")
}

// chown clears the setuid and setgid bits of a regular file, so the owner has to be restored before the mode.
func TestTarUnpackKeepsSetuidAndSetgidBits(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("setuid and setgid survive only when the file is chowned by root to another owner")
	}
	src := t.TempDir()
	path := filepath.Join(src, "suid")
	require.NoError(t, os.WriteFile(path, []byte("x"), 0755))
	require.NoError(t, os.Chown(path, 1000, 2000))
	require.NoError(t, os.Chmod(path, 0755|os.ModeSetuid|os.ModeSetgid))

	archive := filepath.Join(t.TempDir(), "snap.tar")
	require.NoError(t, TarPack(src, archive, false))
	dst := filepath.Join(t.TempDir(), "restored")
	require.NoError(t, TarUnpack(archive, dst, false))

	info, err := os.Stat(filepath.Join(dst, "suid"))
	require.NoError(t, err)
	require.Equal(t, os.ModeSetuid|os.ModeSetgid, info.Mode()&(os.ModeSetuid|os.ModeSetgid),
		"the setuid and setgid bits must survive the restore")
	st, ok := info.Sys().(*syscall.Stat_t)
	require.True(t, ok)
	require.Equal(t, uint32(1000), st.Uid)
	require.Equal(t, uint32(2000), st.Gid)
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
