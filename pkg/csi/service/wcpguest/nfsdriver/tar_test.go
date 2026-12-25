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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTarPackUnpackRoundTrip(t *testing.T) {
	src := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(src, "tree"), 0755))
	require.NoError(t, os.Mkdir(filepath.Join(src, "empty"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(src, "tree", "f0.txt"), []byte("hello"), 0644))
	require.NoError(t, os.WriteFile(filepath.Join(src, "mode600"), []byte("owner-only"), 0600))
	require.NoError(t, os.Chmod(filepath.Join(src, "mode600"), 0600))
	require.NoError(t, os.Symlink("tree/f0.txt", filepath.Join(src, "link")))

	archive := filepath.Join(t.TempDir(), "snap.tar")
	require.NoError(t, TarPack(src, archive, false))

	dst := filepath.Join(t.TempDir(), "restored")
	require.NoError(t, TarUnpack(archive, dst, false))

	got, err := os.ReadFile(filepath.Join(dst, "tree", "f0.txt"))
	require.NoError(t, err)
	require.Equal(t, []byte("hello"), got)

	secret, err := os.ReadFile(filepath.Join(dst, "mode600"))
	require.NoError(t, err)
	require.Equal(t, []byte("owner-only"), secret)

	info, err := os.Stat(filepath.Join(dst, "mode600"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), info.Mode().Perm())

	dirInfo, err := os.Stat(filepath.Join(dst, "empty"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0700), dirInfo.Mode().Perm())

	target, err := os.Readlink(filepath.Join(dst, "link"))
	require.NoError(t, err)
	require.Equal(t, "tree/f0.txt", target)
}
