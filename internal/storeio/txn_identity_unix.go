//go:build (linux || darwin) && (amd64 || arm64)

package storeio

import (
	"os"
	"path/filepath"
	"runtime"
	"syscall"

	"golang.org/x/sys/unix"
)

// Keep a descriptor relative to the marker's pinned root. All checks
// still inspect live entries, including the path to each table directory.
func markerDirectory(root *os.Root) *os.File {
	dir, _ := root.Open(".")
	return dir
}

func (m *TxnMarker) matchesEntry(file *os.File, name string) bool {
	if m.directory == nil || name == "." || name == ".." || name == "/" {
		return false
	}
	var entry unix.Stat_t
	ok := StatAt(int(m.directory.Fd()), name, &entry, unix.AT_SYMLINK_NOFOLLOW) == nil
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
	return StatAt(unix.AT_FDCWD, filepath.Dir(file.Name()), &dir, 0) == nil && dir.Dev == id.Dev && dir.Ino == id.Ino && m.matchesEntry(file, filepath.Base(file.Name()))
}

// RegularEntryIdentity inspects a live path without following its final
// symlink. False asks the caller to use the portable check and diagnostics.
func RegularEntryIdentity(path string) (dev, ino uint64, ok bool) {
	var entry unix.Stat_t
	if StatAt(unix.AT_FDCWD, path, &entry, unix.AT_SYMLINK_NOFOLLOW) != nil || entry.Mode&unix.S_IFMT != unix.S_IFREG {
		return 0, 0, false
	}
	return uint64(entry.Dev), uint64(entry.Ino), true
}
