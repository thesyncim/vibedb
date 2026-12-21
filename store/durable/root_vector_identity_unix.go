//go:build linux || darwin

package durable

import (
	"fmt"
	"os"
	"syscall"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// Keep the same three-way identity check as os.SameFile without constructing
// two FileInfo objects for every bank proof. The checkpoint mutex pins the FD.
func verifyRootVectorEntry(file *os.File, path string, opened os.FileInfo) (int64, error) {
	var fd syscall.Stat_t
	if err := syscall.Fstat(int(file.Fd()), &fd); err != nil {
		return 0, &os.PathError{Op: "fstat", Path: path, Err: err}
	}
	dev, ino, fast := storeio.RegularEntryIdentity(path)
	if !fast {
		var entry syscall.Stat_t
		if err := syscall.Lstat(path, &entry); err != nil {
			return 0, &os.PathError{Op: "lstat", Path: path, Err: err}
		}
		if entry.Mode&syscall.S_IFMT != syscall.S_IFREG {
			return 0, fmt.Errorf("%w: sidecar entry changed", storeio.ErrRootVectorCorrupt)
		}
		dev, ino = uint64(entry.Dev), uint64(entry.Ino)
	}
	if opened != nil {
		original, ok := opened.Sys().(*syscall.Stat_t)
		if !ok || fd.Dev != original.Dev || fd.Ino != original.Ino {
			return 0, fmt.Errorf("%w: sidecar entry changed", storeio.ErrRootVectorCorrupt)
		}
	}
	if fd.Mode&syscall.S_IFMT != syscall.S_IFREG ||
		uint64(fd.Dev) != dev || uint64(fd.Ino) != ino {
		return 0, fmt.Errorf("%w: sidecar entry changed", storeio.ErrRootVectorCorrupt)
	}
	return fd.Size, nil
}
