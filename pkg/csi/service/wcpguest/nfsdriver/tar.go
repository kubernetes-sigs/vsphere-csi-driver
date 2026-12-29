/*
Copyright 2024 The Kubernetes Authors.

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
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"k8s.io/klog/v2"
)

// lchown restores the archived owner of a file, directory, or symlink. Tests replace it
// to record the uid and gid without requiring root. Windows has no numeric ownership.
var lchown = os.Lchown

func TarPack(srcDirPath string, dstPath string, enableCompression bool) error {
	// normalize all paths to be absolute and clean
	dstPath, err := filepath.Abs(dstPath)
	if err != nil {
		return fmt.Errorf("normalizing destination path: %w", err)
	}

	srcDirPath, err = filepath.Abs(srcDirPath)
	if err != nil {
		return fmt.Errorf("normalizing source path: %w", err)
	}

	if strings.HasPrefix(filepath.Dir(dstPath), srcDirPath) {
		return fmt.Errorf("destination file %s cannot be under source directory %s", dstPath, srcDirPath)
	}

	tarFile, err := os.Create(dstPath)
	if err != nil {
		return fmt.Errorf("creating destination file: %w", err)
	}
	defer func() {
		err = errors.Join(err, closeAndWrapErr(tarFile, "closing destination file %s: %w", dstPath))
	}()

	var tarDst io.Writer = tarFile
	if enableCompression {
		gzipWriter := gzip.NewWriter(tarFile)
		defer func() {
			err = errors.Join(err, closeAndWrapErr(gzipWriter, "closing gzip writer"))
		}()
		tarDst = gzipWriter
	}

	tarWriter := tar.NewWriter(tarDst)
	defer func() {
		err = errors.Join(err, closeAndWrapErr(tarWriter, "closing tar writer"))
	}()

	// recursively visit every file and write it
	if err = filepath.Walk(
		srcDirPath,
		func(srcSubPath string, fileInfo fs.FileInfo, walkErr error) error {
			return tarVisitFileToPack(tarWriter, srcDirPath, srcSubPath, fileInfo, walkErr)
		},
	); err != nil {
		return fmt.Errorf("walking source directory: %w", err)
	}

	return nil
}

func tarVisitFileToPack(
	tarWriter *tar.Writer,
	srcPath string,
	srcSubPath string,
	fileInfo os.FileInfo,
	walkErr error,
) (err error) {
	if walkErr != nil {
		return walkErr
	}

	linkTarget := ""
	if fileInfo.Mode()&fs.ModeSymlink != 0 {
		linkTarget, err = os.Readlink(srcSubPath)
		if err != nil {
			return fmt.Errorf("reading link %s: %w", srcSubPath, err)
		}
	}

	tarHeader, err := tar.FileInfoHeader(fileInfo, linkTarget)
	if err != nil {
		return fmt.Errorf("creating tar header for %s: %w", srcSubPath, err)
	}

	// srcSubPath always starts with srcPath and both are absolute
	tarHeader.Name, err = filepath.Rel(srcPath, srcSubPath)
	if err != nil {
		return fmt.Errorf("making tar header name for file %s: %w", srcSubPath, err)
	}

	if err = tarWriter.WriteHeader(tarHeader); err != nil {
		return fmt.Errorf("writing tar header for file %s: %w", srcSubPath, err)
	}

	if !fileInfo.Mode().IsRegular() {
		return nil
	}

	srcFile, err := os.Open(srcSubPath)
	if err != nil {
		return fmt.Errorf("opening file being packed %s: %w", srcSubPath, err)
	}
	defer func() {
		err = errors.Join(err, closeAndWrapErr(srcFile, "closing file being packed %s: %w", srcSubPath))
	}()
	_, err = io.Copy(tarWriter, srcFile)
	if err != nil {
		return fmt.Errorf("packing file %s: %w", srcSubPath, err)
	}
	return nil
}

func TarUnpack(srcPath, dstDirPath string, enableCompression bool) (err error) {
	// normalize all paths to be absolute and clean
	srcPath, err = filepath.Abs(srcPath)
	if err != nil {
		return fmt.Errorf("normalizing archive path: %w", err)
	}

	dstDirPath, err = filepath.Abs(dstDirPath)
	if err != nil {
		return fmt.Errorf("normalizing archive destination path: %w", err)
	}
	// Ensure destination exists before resolving, so EvalSymlinks works on all platforms.
	if mkErr := os.MkdirAll(dstDirPath, 0755); mkErr != nil {
		return fmt.Errorf("creating destination directory: %w", mkErr)
	}
	// Resolve symlinks in dstDirPath itself so containment checks work correctly
	// on platforms where temp paths are symlinks (e.g., macOS /tmp -> /private/tmp)
	// or short path names (e.g., Windows RUNNER~1 -> runneradmin).
	dstDirPath, err = filepath.EvalSymlinks(dstDirPath)
	if err != nil {
		return fmt.Errorf("resolving destination path: %w", err)
	}

	tarFile, err := os.Open(srcPath)
	if err != nil {
		return fmt.Errorf("opening archive %s: %w", srcPath, err)
	}
	defer func() {
		err = errors.Join(err, closeAndWrapErr(tarFile, "closing archive %s: %w", srcPath))
	}()

	var tarDst io.Reader = tarFile
	if enableCompression {
		var gzipReader *gzip.Reader
		gzipReader, err = gzip.NewReader(tarFile)
		if err != nil {
			return fmt.Errorf("creating gzip reader: %w", err)
		}
		defer func() {
			err = errors.Join(err, closeAndWrapErr(gzipReader, "closing gzip reader: %w"))
		}()

		tarDst = gzipReader
	}

	tarReader := tar.NewReader(tarDst)

	// Collect directory metadata to restore after all files are written.
	// Creating files inside a directory updates its mtime, and a directory
	// restored to its archived mode too early can refuse those writes.
	type dirRestore struct {
		path    string
		mode    fs.FileMode
		uid     int
		gid     int
		modTime time.Time
		accTime time.Time
	}
	var dirRestores []dirRestore

	for {
		var tarHeader *tar.Header
		tarHeader, err = tarReader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("reading tar header of %s: %w", srcPath, err)
		}

		fileInfo := tarHeader.FileInfo()

		filePath := filepath.Join(dstDirPath, tarHeader.Name)

		// Robust containment check: use filepath.Rel to prevent prefix collisions
		// (e.g., dstDirPath="/tmp/out" vs filePath="/tmp/out2/...")
		var rel string
		rel, err = filepath.Rel(dstDirPath, filePath)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) || filepath.IsAbs(rel) {
			return tar.ErrInsecurePath
		}

		// Symlink-traversal guard: verify that the real (resolved) parent directory
		// of filePath is still within dstDirPath. This catches cases where a prior
		// symlink entry created a link inside dstDirPath that points outside, and a
		// subsequent entry tries to write through that symlink (e.g., symlink "a" -> /etc
		// followed by entry "a/passwd").
		// For directories, check filepath.Dir(filePath) — the existing parent — so that
		// a symlink "a" followed by "a/b" is caught before MkdirAll creates "b" outside.
		parentDir := filepath.Dir(filePath)
		if parentDir != dstDirPath && filePath != dstDirPath {
			// Walk up to the nearest existing ancestor to handle cases where
			// parentDir doesn't exist yet but an ancestor symlink escapes.
			checkDir := parentDir
			for checkDir != dstDirPath {
				if realDir, evalErr := filepath.EvalSymlinks(checkDir); evalErr == nil {
					realDirRel, relErr := filepath.Rel(dstDirPath, realDir)
					if relErr != nil || realDirRel == ".." ||
						strings.HasPrefix(realDirRel, ".."+string(os.PathSeparator)) || filepath.IsAbs(realDirRel) {
						return tar.ErrInsecurePath
					}
					break
				}
				checkDir = filepath.Dir(checkDir)
			}
		}

		fileDirPath := filePath
		if !fileInfo.Mode().IsDir() {
			fileDirPath = filepath.Dir(fileDirPath)
		}

		if err = os.MkdirAll(fileDirPath, 0755); err != nil {
			return fmt.Errorf("making dirs for path %s: %w", fileDirPath, err)
		}

		if fileInfo.Mode().IsDir() {
			// Remove any existing symlink at filePath to prevent MkdirAll
			// and later Chtimes from following it outside dstDirPath.
			if existing, lErr := os.Lstat(filePath); lErr == nil && existing.Mode()&fs.ModeSymlink != 0 {
				if err = os.Remove(filePath); err != nil {
					return fmt.Errorf("removing symlink before mkdir %s: %w", filePath, err)
				}
				if err = os.MkdirAll(filePath, 0755); err != nil {
					return fmt.Errorf("making directory %s: %w", filePath, err)
				}
			}
			dirRestores = append(dirRestores, dirRestore{
				path:    filePath,
				mode:    fileInfo.Mode(),
				uid:     tarHeader.Uid,
				gid:     tarHeader.Gid,
				modTime: tarHeader.ModTime,
				accTime: tarHeader.AccessTime,
			})
			continue
		}

		if fileInfo.Mode()&fs.ModeSymlink != 0 {
			// Replace what an earlier restore into the same directory left here, as for a regular
			// file below, so that restoring again after a lost CreateVolume response succeeds.
			if existing, lErr := os.Lstat(filePath); lErr == nil && !existing.IsDir() {
				if err = os.Remove(filePath); err != nil {
					return fmt.Errorf("removing %s before creating a symlink: %w", filePath, err)
				}
			}
			if err := os.Symlink(tarHeader.Linkname, filePath); err != nil {
				return fmt.Errorf("creating symlink %s: %w", filePath, err)
			}
			if err = restoreTarOwnership(filePath, tarHeader); err != nil {
				return err
			}
			continue
		}

		// Remove any existing symlink at filePath to prevent following it
		// when writing a regular file (a malicious tar could plant a symlink
		// then overwrite it with a regular file entry targeting outside dst).
		if existing, lErr := os.Lstat(filePath); lErr == nil && existing.Mode()&fs.ModeSymlink != 0 {
			if err = os.Remove(filePath); err != nil {
				return fmt.Errorf("removing symlink before file write %s: %w", filePath, err)
			}
		}

		if err = tarUnpackFile(filePath, tarReader, tarHeader); err != nil {
			return fmt.Errorf("unpacking file %s: %w", filePath, err)
		}
	}

	// Restore directory mode, ownership, and timestamps deepest-first so that
	// restoring a parent's mtime is not undone by a later Chtimes on a child.
	sort.Slice(dirRestores, func(i, j int) bool {
		return strings.Count(dirRestores[i].path, string(os.PathSeparator)) >
			strings.Count(dirRestores[j].path, string(os.PathSeparator))
	})
	for _, dir := range dirRestores {
		if err := os.Chmod(dir.path, dir.mode); err != nil {
			return fmt.Errorf("restoring mode for directory %s: %w", dir.path, err)
		}
		if err := restoreTarOwner(dir.path, dir.uid, dir.gid); err != nil {
			return err
		}
		if dir.modTime.IsZero() {
			continue
		}
		accTime := dir.accTime
		if accTime.IsZero() {
			accTime = dir.modTime
		}
		if err := os.Chtimes(dir.path, accTime, dir.modTime); err != nil {
			return fmt.Errorf("restoring timestamps for directory %s: %w", dir.path, err)
		}
	}

	return nil
}

func tarUnpackFile(dstFileName string, src io.Reader, header *tar.Header) (err error) {
	srcFileInfo := header.FileInfo()

	if err = tarWriteFile(dstFileName, src, srcFileInfo); err != nil {
		return err
	}

	// Restore ownership before the mode. chown clears the setuid and setgid bits (and file capabilities) of a regular
	// file, even for root, so a mode restored first would lose them. The controller unpacks as root, and a 0600 file
	// left owned by root is unreadable to the pod user that wrote it. OpenFile applies the process umask, so the
	// archived mode is set explicitly.
	if err = restoreTarOwnership(dstFileName, header); err != nil {
		return err
	}
	if err = restoreTarMode(dstFileName, header); err != nil {
		return err
	}

	// Restore original timestamps from tar header after the file is closed,
	// since some platforms (e.g. Windows) cannot change timestamps on open files.
	if header.ModTime.IsZero() {
		return nil
	}
	accTime := header.AccessTime
	if accTime.IsZero() {
		accTime = header.ModTime
	}
	if err = os.Chtimes(dstFileName, accTime, header.ModTime); err != nil {
		return fmt.Errorf("restoring timestamps for %s: %w", dstFileName, err)
	}

	return nil
}

func tarWriteFile(dstFileName string, src io.Reader, srcFileInfo fs.FileInfo) (err error) {
	var dstFile *os.File
	dstFile, err = os.OpenFile(dstFileName, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, srcFileInfo.Mode().Perm())
	if err != nil {
		return fmt.Errorf("opening destination file %s: %w", dstFileName, err)
	}
	defer func() {
		err = errors.Join(err, closeAndWrapErr(dstFile, "closing destination file %s: %w", dstFileName))
	}()

	n, err := io.Copy(dstFile, src)
	if err != nil {
		return fmt.Errorf("copying to destination file %s: %w", dstFileName, err)
	}

	if srcFileInfo.Mode().IsRegular() && n != srcFileInfo.Size() {
		return fmt.Errorf("written size check failed for %s: wrote %d, want %d", dstFileName, n, srcFileInfo.Size())
	}

	return nil
}

func restoreTarMode(path string, header *tar.Header) error {
	if err := os.Chmod(path, header.FileInfo().Mode()); err != nil {
		return fmt.Errorf("restoring mode for %s: %w", path, err)
	}
	return nil
}

func restoreTarOwnership(path string, header *tar.Header) error {
	return restoreTarOwner(path, header.Uid, header.Gid)
}

func restoreTarOwner(path string, uid, gid int) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	if err := lchown(path, uid, gid); err != nil {
		// An NFS export with root_squash maps the controller's root to an unprivileged user, which may not chown.
		// A restore that worked before ownership was restored must not start failing there: keep the files as the
		// squashed user owns them, and say so.
		if errors.Is(err, fs.ErrPermission) {
			klog.Warningf("cannot restore owner %d:%d on %s, leaving it as is: %v", uid, gid, path, err)
			return nil
		}
		return fmt.Errorf("restoring ownership for %s: %w", path, err)
	}
	return nil
}

func closeAndWrapErr(closer io.Closer, errFormat string, a ...any) error {
	if err := closer.Close(); err != nil {
		a = append(a, err)
		return fmt.Errorf(errFormat, a...)
	}
	return nil
}
