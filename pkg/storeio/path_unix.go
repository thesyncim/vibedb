//go:build (linux || darwin) && (amd64 || arm64)

package storeio

import (
	"runtime"
	"strings"
	"unsafe"

	"golang.org/x/sys/unix"
)

// pathName keeps the terminating NUL in caller storage for one synchronous
// syscall. Reject embedded NULs before copying either part of the name.
type pathName [4096]byte

func (n *pathName) set(path, suffix string) error {
	if strings.IndexByte(path, 0) >= 0 || strings.IndexByte(suffix, 0) >= 0 {
		return unix.EINVAL
	}
	if len(path) >= len(n) || len(suffix) >= len(n)-len(path) {
		return unix.ENAMETOOLONG
	}
	copy(n[:], path)
	copy(n[len(path):], suffix)
	n[len(path)+len(suffix)] = 0
	return nil
}

// OpenAt opens path+suffix relative to dir. The caller owns the descriptor.
// Directories and final symlinks are governed by the caller's flags.
func OpenAt(dir int, path, suffix string, flags int, mode uint32) (int, error) {
	var name pathName
	if err := name.set(path, suffix); err != nil {
		return -1, err
	}
	var (
		fd    uintptr
		errno unix.Errno
	)
	for {
		fd, _, errno = unix.Syscall6(unix.SYS_OPENAT, uintptr(dir), uintptr(unsafe.Pointer(&name[0])), uintptr(flags|unix.O_CLOEXEC), uintptr(mode), 0, 0)
		if errno != unix.EINTR {
			break
		}
	}
	runtime.KeepAlive(&name)
	if errno != 0 {
		return -1, errno
	}
	return int(fd), nil
}

// StatAt reads a live directory entry with the caller's symlink policy.
func StatAt(dir int, path string, st *unix.Stat_t, flags int) error {
	var name pathName
	if err := name.set(path, ""); err != nil {
		return err
	}
	var errno unix.Errno
	for {
		_, _, errno = unix.Syscall6(markerFstatat, uintptr(dir), uintptr(unsafe.Pointer(&name[0])), uintptr(unsafe.Pointer(st)), uintptr(flags), 0, 0)
		if errno != unix.EINTR {
			break
		}
	}
	runtime.KeepAlive(&name)
	runtime.KeepAlive(st)
	if errno != 0 {
		return errno
	}
	return nil
}
