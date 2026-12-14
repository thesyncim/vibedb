//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd

package manifest

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
)

// openRegularReadOnly verifies every component of relPath inside root via
// Lstat (rejecting symlinks and non-directory intermediate components), opens
// the leaf inside root, and re-verifies file identity with os.SameFile.
func openRegularReadOnly(root *os.Root, _ *os.File, relPath string) (*os.File, os.FileInfo, error) {
	if root == nil {
		return nil, nil, ErrClosed
	}
	parts, err := splitSafeSegments(relPath)
	if err != nil {
		return nil, nil, err
	}

	for i := range len(parts) - 1 {
		prefix := strings.Join(parts[:i+1], "/")
		info, lerr := root.Lstat(prefix)
		if lerr != nil {
			if errors.Is(lerr, os.ErrNotExist) {
				return nil, nil, fmt.Errorf("%w: %q", ErrMissingArtifact, relPath)
			}
			return nil, nil, fmt.Errorf("manifest: lstat %q: %w", prefix, lerr)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return nil, nil, fmt.Errorf("%w: %q traverses symlink or non-directory component %q", ErrUnsafePath, relPath, prefix)
		}
	}

	before, err := root.Lstat(relPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, fmt.Errorf("%w: %q", ErrMissingArtifact, relPath)
		}
		return nil, nil, fmt.Errorf("manifest: lstat %q: %w", relPath, err)
	}
	if before.Mode()&os.ModeSymlink != 0 {
		return nil, nil, fmt.Errorf("%w: %q is a symbolic link", ErrUnsafePath, relPath)
	}
	if !before.Mode().IsRegular() {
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

func syncDirFile(dirFile *os.File) error {
	if runtime.GOOS == "windows" || dirFile == nil {
		return nil
	}
	return dirFile.Sync()
}
