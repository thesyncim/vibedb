//go:build linux

package pageio

import (
	"errors"
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

const linuxSyncMaxEINTRRetries = 8

// DataSync flushes file according to EffectiveWALSyncMethod(). On Linux the
// PostgreSQL-aligned default is fdatasync(2); selecting fsync or
// fsync_writethrough calls fsync(2) to include inode metadata.
func DataSync(file *os.File) error {
	defer runtime.KeepAlive(file)
	return SyncDataFD(int(file.Fd()))
}

// SyncDataFD flushes descriptor according to EffectiveWALSyncMethod(), retrying
// EINTR up to 8 times.
func SyncDataFD(fd int) error {
	if EffectiveWALSyncMethod() == WALSyncFdatasync {
		return fdatasyncFD(fd)
	}
	return FullSyncFD(fd)
}

// FullSync executes fsync(2) on file regardless of EffectiveWALSyncMethod().
func FullSync(file *os.File) error {
	defer runtime.KeepAlive(file)
	return FullSyncFD(int(file.Fd()))
}

// FullSyncFD executes fsync(2) on descriptor, retrying EINTR up to 8 times.
func FullSyncFD(fd int) error {
	for retries := 0; ; retries++ {
		err := unix.Fsync(fd)
		if !errors.Is(err, unix.EINTR) || retries == linuxSyncMaxEINTRRetries {
			return err
		}
	}
}

func fdatasyncFD(fd int) error {
	for retries := 0; ; retries++ {
		err := unix.Fdatasync(fd)
		if !errors.Is(err, unix.EINTR) || retries == linuxSyncMaxEINTRRetries {
			return err
		}
	}
}

// FilesystemSync implements the ordinary filesystem-strength checkpoint
// boundary using fdatasync, retrying only EINTR.
func FilesystemSync(file *os.File) error {
	defer runtime.KeepAlive(file)
	return fdatasyncFD(int(file.Fd()))
}

// DataBarrier delegates to DataSync on Linux.
func DataBarrier(file *os.File) error { return DataSync(file) }
