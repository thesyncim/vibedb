//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package manifest

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"golang.org/x/sys/unix"
)

// openRegularReadOnly opens relPath strictly beneath dirFile using kernel-level
// O_NOFOLLOW|O_NOCTTY on every path component so neither intermediate
// directories nor the leaf file can traverse a symbolic link (even an
// intra-directory link). The raw descriptor is fstat-verified as a regular file
// and cleared of O_NONBLOCK before wrapping in *os.File.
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
		leafFD  = -1
		openErr error
	)
	ctrlErr := rawConn.Control(func(rootFD uintptr) {
		parentFD, owned, err := walkParentDirFD(int(rootFD), parts, root, relPath)
		if err != nil {
			openErr = err
			return
		}
		defer func() {
			if owned && parentFD >= 0 {
				_ = unix.Close(parentFD)
			}
		}()

		leaf := parts[len(parts)-1]
		fd, err := openatRetry(
			parentFD,
			leaf,
			unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK|unix.O_NOCTTY,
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

	f, info, _, err := wrapRegularFD(leafFD, relPath)
	if err != nil {
		return nil, nil, err
	}
	return f, info, nil
}

// openRegularLockFile opens or creates the exclusive directory lock file using
// O_NOFOLLOW|O_NOCTTY so a planted symlink (live or dangling) can never be
// traversed or materialized through O_CREAT.
func openRegularLockFile(root *os.Root, dirFile *os.File, name string) (*os.File, error) {
	if root == nil || dirFile == nil {
		return nil, ErrClosed
	}
	rawConn, err := dirFile.SyscallConn()
	if err != nil {
		return nil, fmt.Errorf("manifest: lock dir syscall conn: %w", err)
	}
	var (
		fd      = -1
		openErr error
	)
	ctrlErr := rawConn.Control(func(rootFD uintptr) {
		opened, err := openatRetry(
			int(rootFD),
			name,
			unix.O_RDWR|unix.O_CREAT|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK|unix.O_NOCTTY,
			0o600,
		)
		if err != nil {
			openErr = classifyUnixOpenErr(root, name, name, err, false)
			return
		}
		fd = opened
	})
	if ctrlErr != nil {
		if fd >= 0 {
			_ = unix.Close(fd)
		}
		return nil, fmt.Errorf("manifest: control lock dir fd: %w", ctrlErr)
	}
	if openErr != nil {
		return nil, openErr
	}
	f, _, _, err := wrapRegularFD(fd, name)
	if err != nil {
		return nil, err
	}
	return f, nil
}

func wrapRegularFD(fd int, label string) (*os.File, os.FileInfo, unix.Stat_t, error) {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return nil, nil, st, fmt.Errorf("manifest: fstat %q: %w", label, err)
	}
	if (st.Mode & unix.S_IFMT) != unix.S_IFREG {
		_ = unix.Close(fd)
		return nil, nil, st, fmt.Errorf("%w: %q is not a regular file", ErrUnsafePath, label)
	}
	fl, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	if err != nil {
		_ = unix.Close(fd)
		return nil, nil, st, fmt.Errorf("manifest: fcntl F_GETFL %q: %w", label, err)
	}
	if (fl & unix.O_NONBLOCK) != 0 {
		if _, err := unix.FcntlInt(uintptr(fd), unix.F_SETFL, fl&^unix.O_NONBLOCK); err != nil {
			_ = unix.Close(fd)
			return nil, nil, st, fmt.Errorf("manifest: clear O_NONBLOCK on %q: %w", label, err)
		}
	}
	f := os.NewFile(uintptr(fd), label)
	if f == nil {
		_ = unix.Close(fd)
		return nil, nil, st, fmt.Errorf("manifest: wrap file descriptor for %q", label)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, st, fmt.Errorf("manifest: stat %q: %w", label, err)
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, nil, st, fmt.Errorf("%w: %q is not a regular file (mode %s)", ErrUnsafePath, label, info.Mode())
	}
	return f, info, st, nil
}

func walkParentDirFD(rootFD int, parts []string, root *os.Root, fullPath string) (parentFD int, owned bool, err error) {
	curFD := rootFD
	for i := range len(parts) - 1 {
		nextFD, err := openatRetry(
			curFD,
			parts[i],
			unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NOCTTY,
			0,
		)
		if err != nil {
			if owned {
				_ = unix.Close(curFD)
			}
			return -1, false, classifyUnixOpenErr(root, strings.Join(parts[:i+1], "/"), fullPath, err, true)
		}
		if owned {
			_ = unix.Close(curFD)
		}
		curFD = nextFD
		owned = true
	}
	return curFD, owned, nil
}

// syncRegularArtifact fsyncs an already-opened regular file descriptor on Unix.
func syncRegularArtifact(_ *os.Root, _ *os.File, f *os.File, relPath string, _ os.FileInfo) error {
	if err := fullSyncFile(f); err != nil {
		return fmt.Errorf("manifest: fsync artifact %q: %w", relPath, err)
	}
	return nil
}

// syncSubdirChain fsyncs every distinct parent directory along relPaths (from
// deepest subdirectory up to the corpus root directory) via O_NOFOLLOW walks.
func syncSubdirChain(root *os.Root, dirFile *os.File, relPaths []string, syncHook func(label string) error) error {
	if root == nil || dirFile == nil {
		return ErrClosed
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
	if len(subdirSet) > 0 {
		subdirs := make([]string, 0, len(subdirSet))
		for d := range subdirSet {
			subdirs = append(subdirs, d)
		}
		// Deepest directories first, then lexicographic for determinism.
		slices.SortFunc(subdirs, func(a, b string) int {
			da := strings.Count(a, "/")
			db := strings.Count(b, "/")
			if da != db {
				return db - da
			}
			return strings.Compare(a, b)
		})
		rawConn, err := dirFile.SyscallConn()
		if err != nil {
			return fmt.Errorf("manifest: dir syscall conn: %w", err)
		}
		for _, sub := range subdirs {
			if syncHook != nil {
				if err := syncHook("subdir:" + sub); err != nil {
					return err
				}
			}
			parts := append(strings.Split(sub, "/"), "")
			var syncErr error
			ctrlErr := rawConn.Control(func(rootFD uintptr) {
				fd, owned, err := walkParentDirFD(int(rootFD), parts, root, sub)
				if err != nil {
					syncErr = err
					return
				}
				defer func() {
					if owned && fd >= 0 {
						_ = unix.Close(fd)
					}
				}()
				if err := fsyncRetry(fd); err != nil {
					syncErr = fmt.Errorf("manifest: fsync subdir %q: %w", sub, err)
				}
			})
			if ctrlErr != nil {
				return fmt.Errorf("manifest: control dir fd for subdir %q: %w", sub, ctrlErr)
			}
			if syncErr != nil {
				return syncErr
			}
		}
	}
	return syncDirFile(dirFile, "artifacts-root", syncHook)
}

// removeRegularArtifactAt walks parent directories with O_DIRECTORY|O_NOFOLLOW,
// verifies leaf identity via fstatat(AT_SYMLINK_NOFOLLOW) and os.SameFile
// against all live artifact infos (protecting case-insensitive and NFC/NFD
// aliases), unlinks via unlinkat on the pinned parent descriptor, and fsyncs
// the parent subdirectory if nested.
func removeRegularArtifactAt(
	root *os.Root,
	dirFile *os.File,
	relPath string,
	liveInfos []os.FileInfo,
	syncHook func(label string) error,
) (size int64, removed bool, err error) {
	if root == nil || dirFile == nil {
		return 0, false, ErrClosed
	}
	parts, err := splitSafeSegments(relPath)
	if err != nil {
		return 0, false, err
	}
	rawConn, err := dirFile.SyscallConn()
	if err != nil {
		return 0, false, fmt.Errorf("manifest: dir syscall conn: %w", err)
	}

	var opErr error
	ctrlErr := rawConn.Control(func(rootFD uintptr) {
		parentFD, owned, err := walkParentDirFD(int(rootFD), parts, root, relPath)
		if err != nil {
			if errors.Is(err, ErrMissingArtifact) {
				return
			}
			opErr = err
			return
		}
		defer func() {
			if owned && parentFD >= 0 {
				_ = unix.Close(parentFD)
			}
		}()

		leaf := parts[len(parts)-1]
		var stPre unix.Stat_t
		if err := unix.Fstatat(parentFD, leaf, &stPre, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			if errors.Is(err, unix.ENOENT) {
				return
			}
			opErr = fmt.Errorf("manifest: fstatat %q for gc: %w", relPath, err)
			return
		}
		if (stPre.Mode & unix.S_IFMT) != unix.S_IFREG {
			opErr = fmt.Errorf("%w: refusing to gc non-regular path %q", ErrUnsafePath, relPath)
			return
		}

		// Open leaf with O_NOFOLLOW to obtain a standard os.FileInfo for
		// portable os.SameFile comparison against live artifacts.
		leafFD, err := openatRetry(
			parentFD,
			leaf,
			unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK|unix.O_NOCTTY,
			0,
		)
		if err != nil {
			if errors.Is(err, unix.ENOENT) {
				return
			}
			opErr = classifyUnixOpenErr(root, relPath, relPath, err, false)
			return
		}
		f, candInfo, stOpen, werr := wrapRegularFD(leafFD, relPath)
		if werr != nil {
			opErr = werr
			return
		}
		_ = f.Close()

		if matchesAnySameFile(candInfo, liveInfos) {
			return // Same underlying file as a live artifact (case/NFC/hardlink alias).
		}

		var stNow unix.Stat_t
		if err := unix.Fstatat(parentFD, leaf, &stNow, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			if errors.Is(err, unix.ENOENT) {
				return
			}
			opErr = fmt.Errorf("manifest: re-fstatat %q for gc: %w", relPath, err)
			return
		}
		if (stNow.Mode&unix.S_IFMT) != unix.S_IFREG || stNow.Dev != stOpen.Dev || stNow.Ino != stOpen.Ino {
			opErr = fmt.Errorf("%w: %q changed before unlink", ErrUnsafePath, relPath)
			return
		}

		if err := unix.Unlinkat(parentFD, leaf, 0); err != nil {
			if errors.Is(err, unix.ENOENT) {
				return
			}
			opErr = fmt.Errorf("manifest: unlinkat %q: %w", relPath, err)
			return
		}
		size = candInfo.Size()
		removed = true

		if owned {
			if syncHook != nil {
				if herr := syncHook("gc-subdir:" + relPath); herr != nil {
					opErr = herr
					return
				}
			}
			if err := fsyncRetry(parentFD); err != nil {
				opErr = fmt.Errorf("manifest: fsync parent subdir of %q: %w", relPath, err)
			}
		}
	})
	if ctrlErr != nil {
		return size, removed, fmt.Errorf("manifest: control dir fd for gc %q: %w", relPath, ctrlErr)
	}
	return size, removed, opErr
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

// fsyncRetry durably flushes a raw descriptor (a directory or artifact) using
// the platform's strongest flush primitive.
func fsyncRetry(fd int) error {
	return fullSyncFD(fd)
}

func plainFsyncRetry(fd int) error {
	for {
		err := unix.Fsync(fd)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err
	}
}

// fullSyncFile durably flushes f using the platform's strongest flush
// primitive (fcntl(F_FULLFSYNC) on darwin, fsync(2) elsewhere).
func fullSyncFile(f *os.File) error {
	rawConn, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var syncErr error
	if ctrlErr := rawConn.Control(func(fd uintptr) {
		syncErr = fullSyncFD(int(fd))
	}); ctrlErr != nil {
		return ctrlErr
	}
	return syncErr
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

func syncDirFile(dirFile *os.File, label string, syncHook func(label string) error) error {
	if syncHook != nil {
		if err := syncHook(label); err != nil {
			return err
		}
	}
	if dirFile == nil {
		return nil
	}
	return fullSyncFile(dirFile)
}

func syncPathDir(dirPath string) error {
	fd, err := openatRetry(unix.AT_FDCWD, dirPath, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOCTTY, 0)
	if err != nil {
		return fmt.Errorf("manifest: open parent dir %q for fsync: %w", dirPath, err)
	}
	syncErr := fsyncRetry(fd)
	closeErr := unix.Close(fd)
	if syncErr != nil {
		return fmt.Errorf("manifest: fsync parent dir %q: %w", dirPath, syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("manifest: close parent dir %q: %w", dirPath, closeErr)
	}
	return nil
}
