//go:build darwin

package pageio

import (
	"errors"
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

const darwinSyncMaxEINTRRetries = 8

// DataSync is the power-safe acknowledgement boundary on Darwin. fsync only
// transfers bytes from the host to the drive cache; F_FULLFSYNC additionally
// drains that volatile cache.
func DataSync(file *os.File) error {
	defer runtime.KeepAlive(file)
	return SyncDataFD(int(file.Fd()))
}

// SyncDataFD executes F_FULLFSYNC on descriptor, retrying EINTR up to 8 times.
func SyncDataFD(descriptor int) error {
	fd := uintptr(descriptor)
	for retries := 0; ; retries++ {
		_, err := unix.FcntlInt(fd, unix.F_FULLFSYNC, 0)
		if !errors.Is(err, unix.EINTR) || retries == darwinSyncMaxEINTRRetries {
			return err
		}
	}
}

// FilesystemSync implements the ordinary filesystem-strength checkpoint
// boundary using plain fsync instead of os.File.Sync's F_FULLFSYNC on Darwin.
func FilesystemSync(file *os.File) error {
	defer runtime.KeepAlive(file)
	fd := int(file.Fd())
	for retries := 0; ; retries++ {
		err := unix.Fsync(fd)
		if !errors.Is(err, unix.EINTR) || retries == darwinSyncMaxEINTRRetries {
			return err
		}
	}
}

// DataBarrier orders a completed phase before a subsequent write via
// F_BARRIERFSYNC on APFS/HFS, falling back to DataSync on filesystems that
// reject F_BARRIERFSYNC.
func DataBarrier(file *os.File) error {
	defer runtime.KeepAlive(file)
	fd := file.Fd()
	var err error
	for retries := 0; ; retries++ {
		_, err = unix.FcntlInt(fd, unix.F_BARRIERFSYNC, 0)
		if !errors.Is(err, unix.EINTR) || retries == darwinSyncMaxEINTRRetries {
			break
		}
	}
	if err == nil {
		return nil
	}
	if errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOTSUP) ||
		errors.Is(err, unix.ENOTTY) {
		return DataSync(file)
	}
	return err
}
