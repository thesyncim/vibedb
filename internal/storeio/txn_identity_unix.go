//go:build (linux || darwin) && (amd64 || arm64)

package storeio

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Keep a descriptor relative to the marker's pinned root. All checks
// still inspect live entries, including the path to each table directory.
func markerDirectory(root *os.Root) *os.File {
	dir, _ := root.Open(".")
	return dir
}

// Use caller-owned storage for both the NUL-terminated name and stat.
// Unsupported paths and syscall errors take the portable path so callers
// still receive the original os.PathError and closed-handle diagnostics.
func markerStatAt(fd uintptr, path string, flags int, st *unix.Stat_t) bool {
	var name [1024]byte
	if len(path) == 0 || len(path) >= len(name) || strings.IndexByte(path, 0) >= 0 {
		return false
	}
	copy(name[:], path)
	_, _, errno := syscall.Syscall6(markerFstatat, fd, uintptr(unsafe.Pointer(&name[0])), uintptr(unsafe.Pointer(st)), uintptr(flags), 0, 0)
	return errno == 0
}

func (m *TxnMarker) matchesEntry(file *os.File, name string) bool {
	if m.directory == nil || name == "." || name == ".." || name == "/" {
		return false
	}
	var entry unix.Stat_t
	ok := markerStatAt(m.directory.Fd(), name, unix.AT_SYMLINK_NOFOLLOW, &entry)
	runtime.KeepAlive(m.directory)
	if !ok || entry.Mode&unix.S_IFMT != unix.S_IFREG {
		return false
	}
	if file == nil {
		id, ok := m.fileIdentity.Sys().(*syscall.Stat_t)
		return ok && id.Dev == entry.Dev && id.Ino == entry.Ino
	}
	var live unix.Stat_t
	err := unix.Fstat(int(file.Fd()), &live)
	runtime.KeepAlive(file)
	return err == nil && live.Dev == entry.Dev && live.Ino == entry.Ino
}

func (m *TxnMarker) matchesTable(file *os.File) bool {
	id, ok := m.sourceDirInfo.Sys().(*syscall.Stat_t)
	if !ok || m.directory == nil {
		return false
	}
	var dir unix.Stat_t
	cwd := int(unix.AT_FDCWD)
	return markerStatAt(uintptr(cwd), filepath.Dir(file.Name()), 0, &dir) && dir.Dev == id.Dev && dir.Ino == id.Ino && m.matchesEntry(file, filepath.Base(file.Name()))
}

// RegularEntryIdentity inspects a live path without following its final
// symlink. False asks the caller to use the portable check and diagnostics.
func RegularEntryIdentity(path string) (dev, ino uint64, ok bool) {
	var entry unix.Stat_t
	cwd := int(unix.AT_FDCWD)
	if !markerStatAt(uintptr(cwd), path, unix.AT_SYMLINK_NOFOLLOW, &entry) || entry.Mode&unix.S_IFMT != unix.S_IFREG {
		return 0, 0, false
	}
	return uint64(entry.Dev), uint64(entry.Ino), true
}
