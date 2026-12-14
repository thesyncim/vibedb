//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package manifest

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"golang.org/x/sys/unix"
)

// openRegularReadOnly opens relPath strictly beneath dirFile using kernel-level
// O_NOFOLLOW on every path component so neither intermediate directories nor
// the leaf file can traverse a symbolic link (even an intra-directory link).
// The opened descriptor is verified to be a regular file before returning.
func openRegularReadOnly(root *os.Root, dirFile *os.File, relPath string) (*os.File, os.FileInfo, error) {
	if root == nil || dirFile == nil {
		return nil, nil, ErrClosed
	}
	parts, err := splitSafeSegments(relPath)
	if err != nil {
		return nil, nil, err
	}

	rawConn, err := dirFile.SyscallConn()
	if err != nil {
		return nil, nil, fmt.Errorf("manifest: dir syscall conn: %w", err)
	}

	var (
		leafFD  int = -1
		openErr error
	)
	ctrlErr := rawConn.Control(func(rootFD uintptr) {
		curFD := int(rootFD)
		owned := false
		defer func() {
			if owned && curFD >= 0 {
				_ = unix.Close(curFD)
			}
		}()

		for i := range len(parts) - 1 {
			nextFD, err := openatRetry(
				curFD,
				parts[i],
				unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC,
				0,
			)
			if err != nil {
				openErr = classifyUnixOpenErr(root, strings.Join(parts[:i+1], "/"), relPath, err, true)
				return
			}
			if owned {
				_ = unix.Close(curFD)
			}
			curFD = nextFD
			owned = true
		}

		leaf := parts[len(parts)-1]
		fd, err := openatRetry(
			curFD,
			leaf,
			unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK,
			0,
		)
		if err != nil {
			openErr = classifyUnixOpenErr(root, relPath, relPath, err, false)
			return
		}
		leafFD = fd
	})
	if ctrlErr != nil {
		if leafFD >= 0 {
			_ = unix.Close(leafFD)
		}
		return nil, nil, fmt.Errorf("manifest: control dir fd: %w", ctrlErr)
	}
	if openErr != nil {
		return nil, nil, openErr
	}

	f := os.NewFile(uintptr(leafFD), relPath)
	if f == nil {
		_ = unix.Close(leafFD)
		return nil, nil, fmt.Errorf("manifest: wrap file descriptor for %q", relPath)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("manifest: stat %q: %w", relPath, err)
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, nil, fmt.Errorf("%w: %q is not a regular file (mode %s)", ErrUnsafePath, relPath, info.Mode())
	}
	// Clear O_NONBLOCK now that the descriptor is verified to be a regular file.
	if _, err := unix.FcntlInt(uintptr(leafFD), unix.F_SETFL, 0); err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("manifest: clear O_NONBLOCK on %q: %w", relPath, err)
	}
	return f, info, nil
}

func openatRetry(dirfd int, name string, flags int, mode uint32) (int, error) {
	for {
		fd, err := unix.Openat(dirfd, name, flags, mode)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return fd, err
	}
}

func classifyUnixOpenErr(root *os.Root, checkPath, fullPath string, err error, expectDir bool) error {
	if errors.Is(err, unix.ENOENT) {
		return fmt.Errorf("%w: %q", ErrMissingArtifact, fullPath)
	}
	if isUnixNoFollowErr(err) {
		return fmt.Errorf("%w: %q traverses a symbolic link", ErrUnsafePath, fullPath)
	}
	if errors.Is(err, unix.ENOTDIR) {
		if info, lerr := root.Lstat(checkPath); lerr == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("%w: %q traverses a symbolic link", ErrUnsafePath, fullPath)
			}
			if expectDir && !info.IsDir() {
				return fmt.Errorf("%w: %q has non-directory component %q", ErrUnsafePath, fullPath, checkPath)
			}
		}
		return fmt.Errorf("%w: %q: %w", ErrUnsafePath, fullPath, err)
	}
	if info, lerr := root.Lstat(checkPath); lerr == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: %q traverses a symbolic link", ErrUnsafePath, fullPath)
		}
		if !expectDir && !info.Mode().IsRegular() {
			return fmt.Errorf("%w: %q is not a regular file", ErrUnsafePath, fullPath)
		}
	}
	return fmt.Errorf("manifest: open %q: %w", fullPath, err)
}

func isUnixNoFollowErr(err error) bool {
	return errors.Is(err, unix.ELOOP) || errors.Is(err, unix.EMLINK)
}

func syncDirFile(dirFile *os.File) error {
	if dirFile == nil {
		return nil
	}
	return dirFile.Sync()
}
