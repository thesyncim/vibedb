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
func (c *ExactRootVectorCheckpoint) verifySidecar() (int64, error) {
	var fd, entry syscall.Stat_t
	if err := syscall.Fstat(int(c.file.Fd()), &fd); err != nil {
		return 0, &os.PathError{Op: "fstat", Path: c.path, Err: err}
	}
	if err := syscall.Lstat(c.path, &entry); err != nil {
		return 0, &os.PathError{Op: "lstat", Path: c.path, Err: err}
	}
	original, ok := c.fileInfo.Sys().(*syscall.Stat_t)
	if !ok || fd.Mode&syscall.S_IFMT != syscall.S_IFREG || entry.Mode&syscall.S_IFMT != syscall.S_IFREG ||
		fd.Dev != entry.Dev || fd.Ino != entry.Ino || fd.Dev != original.Dev || fd.Ino != original.Ino {
		return 0, fmt.Errorf("%w: sidecar entry changed", storeio.ErrRootVectorCorrupt)
	}
	return fd.Size, nil
}
