//go:build linux

package driver

import (
	"os"

	"golang.org/x/sys/unix"
)

// allocateSpill allocates blocks for [off, off+length) of file, which read as
// zeros, without writing them.
func allocateSpill(file *os.File, off, length uint64) error {
	return unix.Fallocate(int(file.Fd()), unix.FALLOC_FL_KEEP_SIZE, int64(off), int64(length))
}
