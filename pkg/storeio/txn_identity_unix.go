//go:build (linux || darwin) && (amd64 || arm64)

package storeio

import "golang.org/x/sys/unix"

// RegularEntryIdentity inspects a live path without following its final
// symlink. False asks the caller to use the portable check and diagnostics.
func RegularEntryIdentity(path string) (dev, ino uint64, ok bool) {
	var entry unix.Stat_t
	if StatAt(unix.AT_FDCWD, path, &entry, unix.AT_SYMLINK_NOFOLLOW) != nil || entry.Mode&unix.S_IFMT != unix.S_IFREG {
		return 0, 0, false
	}
	return uint64(entry.Dev), uint64(entry.Ino), true
}
