//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd

package manifest

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strings"
)

// openRegularReadOnly verifies every component of relPath inside root via
// Lstat (rejecting symlinks and non-directory intermediate components), opens
// the leaf inside root, and re-verifies file identity with os.SameFile.
func openRegularReadOnly(root *os.Root, _ *os.File, relPath string) (*os.File, os.FileInfo, error) {
	if root == nil {
		return nil, nil, ErrClosed
	}
	if err := verifyNoSymlinkParentsOther(root, relPath); err != nil {
		return nil, nil, err
	}

	before, err := root.Lstat(relPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, fmt.Errorf("%w: %q", ErrMissingArtifact, relPath)
		}
		return nil, nil, fmt.Errorf("manifest: lstat %q: %w", relPath, err)
	}
	if before.Mode()&os.ModeSymlink != 0 || !before.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("%w: %q is not a regular file", ErrUnsafePath, relPath)
	}

	f, err := root.OpenFile(relPath, os.O_RDONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, fmt.Errorf("%w: %q", ErrMissingArtifact, relPath)
		}
		return nil, nil, fmt.Errorf("manifest: open %q: %w", relPath, err)
	}

	after, afterErr := root.Lstat(relPath)
	opened, statErr := f.Stat()
	if afterErr != nil || statErr != nil ||
		after.Mode()&os.ModeSymlink != 0 ||
		!after.Mode().IsRegular() ||
		!opened.Mode().IsRegular() ||
		!os.SameFile(before, after) ||
		!os.SameFile(after, opened) {
		_ = f.Close()
		return nil, nil, fmt.Errorf("%w: %q changed or is not a regular file", ErrUnsafePath, relPath)
	}
	return f, opened, nil
}

func openRegularLockFile(root *os.Root, _ *os.File, name string) (*os.File, error) {
	if root == nil {
		return nil, ErrClosed
	}
	before, beforeErr := root.Lstat(name)
	if beforeErr != nil && !errors.Is(beforeErr, os.ErrNotExist) {
		return nil, fmt.Errorf("manifest: lstat lock file %q: %w", name, beforeErr)
	}
	if beforeErr == nil {
		if before.Mode()&os.ModeSymlink != 0 || !before.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: lock file %q is not a regular file", ErrUnsafePath, name)
		}
	}

	f, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("manifest: open lock file %q: %w", name, err)
	}
	after, afterErr := root.Lstat(name)
	opened, statErr := f.Stat()
	if afterErr != nil || statErr != nil ||
		after.Mode()&os.ModeSymlink != 0 ||
		!after.Mode().IsRegular() ||
		!opened.Mode().IsRegular() ||
		!os.SameFile(after, opened) ||
		(beforeErr == nil && !os.SameFile(before, after)) {
		_ = f.Close()
		return nil, fmt.Errorf("%w: lock file %q identity check failed", ErrUnsafePath, name)
	}
	return f, nil
}

// syncRegularArtifact flushes an artifact to durable storage. On Windows,
// FlushFileBuffers requires a write handle, so relPath is reopened O_RDWR and
// identity-verified with os.SameFile before Sync.
func syncRegularArtifact(root *os.Root, _ *os.File, f *os.File, relPath string, expectedInfo os.FileInfo) error {
	if runtime.GOOS != "windows" {
		if err := f.Sync(); err != nil {
			return fmt.Errorf("manifest: fsync artifact %q: %w", relPath, err)
		}
		return nil
	}
	wf, err := root.OpenFile(relPath, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("manifest: open %q for FlushFileBuffers: %w", relPath, err)
	}
	defer func() { _ = wf.Close() }()
	info, statErr := wf.Stat()
	if statErr != nil || !info.Mode().IsRegular() || !os.SameFile(info, expectedInfo) {
		return fmt.Errorf("%w: %q changed before sync", ErrUnsafePath, relPath)
	}
	if err := wf.Sync(); err != nil {
		return fmt.Errorf("manifest: sync artifact %q: %w", relPath, err)
	}
	return nil
}

func syncSubdirChain(root *os.Root, dirFile *os.File, relPaths []string, syncHook func(label string) error) error {
	if runtime.GOOS == "windows" {
		if syncHook != nil {
			return syncHook("artifacts-root")
		}
		return nil
	}
	subdirSet := make(map[string]struct{})
	for _, p := range relPaths {
		dir := p
		for {
			idx := strings.LastIndexByte(dir, '/')
			if idx <= 0 {
				break
			}
			dir = dir[:idx]
			subdirSet[dir] = struct{}{}
		}
	}
	subdirs := make([]string, 0, len(subdirSet))
	for d := range subdirSet {
		subdirs = append(subdirs, d)
	}
	slices.SortFunc(subdirs, func(a, b string) int {
		da := strings.Count(a, "/")
		db := strings.Count(b, "/")
		if da != db {
			return db - da
		}
		return strings.Compare(a, b)
	})
	for _, sub := range subdirs {
		if syncHook != nil {
			if err := syncHook("subdir:" + sub); err != nil {
				return err
			}
		}
		d, err := root.Open(sub)
		if err != nil {
			return fmt.Errorf("manifest: open subdir %q for sync: %w", sub, err)
		}
		syncErr := d.Sync()
		closeErr := d.Close()
		if syncErr != nil {
			return fmt.Errorf("manifest: sync subdir %q: %w", sub, syncErr)
		}
		if closeErr != nil {
			return fmt.Errorf("manifest: close subdir %q: %w", sub, closeErr)
		}
	}
	return syncDirFile(dirFile, "artifacts-root", syncHook)
}

func removeRegularArtifactAt(
	root *os.Root,
	_ *os.File,
	relPath string,
	liveInfos []os.FileInfo,
	syncHook func(label string) error,
) (size int64, removed bool, err error) {
	if root == nil {
		return 0, false, ErrClosed
	}
	if err := verifyNoSymlinkParentsOther(root, relPath); err != nil {
		if errors.Is(err, ErrMissingArtifact) {
			return 0, false, nil
		}
		return 0, false, err
	}
	info, lerr := root.Lstat(relPath)
	if lerr != nil {
		if errors.Is(lerr, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("manifest: lstat artifact %q for gc: %w", relPath, lerr)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return 0, false, fmt.Errorf("%w: refusing to gc non-regular path %q", ErrUnsafePath, relPath)
	}
	if matchesAnySameFile(info, liveInfos) {
		return 0, false, nil
	}
	if err := root.Remove(relPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("manifest: remove artifact %q: %w", relPath, err)
	}
	if runtime.GOOS != "windows" {
		if idx := strings.LastIndexByte(relPath, '/'); idx > 0 {
			parent := relPath[:idx]
			if syncHook != nil {
				if herr := syncHook("gc-subdir:" + relPath); herr != nil {
					return info.Size(), true, herr
				}
			}
			if d, derr := root.Open(parent); derr == nil {
				syncErr := d.Sync()
				closeErr := d.Close()
				if syncErr != nil {
					return info.Size(), true, fmt.Errorf("manifest: sync subdir %q: %w", parent, syncErr)
				}
				if closeErr != nil {
					return info.Size(), true, fmt.Errorf("manifest: close subdir %q: %w", parent, closeErr)
				}
			}
		}
	}
	return info.Size(), true, nil
}

func verifyNoSymlinkParentsOther(root *os.Root, relPath string) error {
	parts, err := splitSafeSegments(relPath)
	if err != nil {
		return err
	}
	for i := range len(parts) - 1 {
		prefix := strings.Join(parts[:i+1], "/")
		info, lerr := root.Lstat(prefix)
		if lerr != nil {
			if errors.Is(lerr, os.ErrNotExist) {
				return fmt.Errorf("%w: %q", ErrMissingArtifact, relPath)
			}
			return fmt.Errorf("manifest: lstat %q: %w", prefix, lerr)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return fmt.Errorf("%w: %q traverses symlink or non-directory component %q", ErrUnsafePath, relPath, prefix)
		}
	}
	return nil
}

// fullSyncFile flushes f to durable storage.
func fullSyncFile(f *os.File) error {
	return f.Sync()
}

func syncDirFile(dirFile *os.File, label string, syncHook func(label string) error) error {
	if syncHook != nil {
		if err := syncHook(label); err != nil {
			return err
		}
	}
	if runtime.GOOS == "windows" || dirFile == nil {
		return nil
	}
	return dirFile.Sync()
}

func syncPathDir(dirPath string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dirPath)
	if err != nil {
		return fmt.Errorf("manifest: open parent dir %q for sync: %w", dirPath, err)
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return fmt.Errorf("manifest: sync parent dir %q: %w", dirPath, syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("manifest: close parent dir %q: %w", dirPath, closeErr)
	}
	return nil
}
