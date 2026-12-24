//go:build linux

package pageio

import (
	"errors"
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

// DataSync is the power-safe checkpoint boundary on Linux using fsync so inode
// metadata is included.
func DataSync(file *os.File) error { return file.Sync() }

// FilesystemSync implements the ordinary filesystem-strength checkpoint
// boundary using fdatasync, retrying only EINTR.
func FilesystemSync(file *os.File) error {
	defer runtime.KeepAlive(file)
	fd := int(file.Fd())
	const maxEINTRRetries = 8
	for retries := 0; ; retries++ {
		err := unix.Fdatasync(fd)
		if !errors.Is(err, unix.EINTR) || retries == maxEINTRRetries {
			return err
		}
	}
}

// DataBarrier delegates to DataSync on Linux.
func DataBarrier(file *os.File) error { return DataSync(file) }

// SyncDataFD flushes descriptor with fsync, retrying EINTR.
func SyncDataFD(fd int) error {
	for {
		err := unix.Fsync(fd)
		if err != unix.EINTR {
			return err
		}
	}
}
