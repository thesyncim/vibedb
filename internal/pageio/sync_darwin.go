//go:build darwin

package pageio

import (
	"errors"
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

const darwinSyncMaxEINTRRetries = 8

// DataSync flushes file according to EffectiveWALSyncMethod(). On Darwin the
// PostgreSQL-aligned default is fsync(2); opting into fsync_writethrough
// upgrades every call to fcntl(F_FULLFSYNC) to drain volatile drive caches.
func DataSync(file *os.File) error {
	err := SyncDataFD(int(file.Fd()))
	runtime.KeepAlive(file)
	return err
}

// SyncDataFD flushes descriptor according to EffectiveWALSyncMethod(), retrying
// EINTR up to 8 times.
func SyncDataFD(descriptor int) error {
	if EffectiveWALSyncMethod() == WALSyncFsyncWritethrough {
		return FullSyncFD(descriptor)
	}
	return fsyncFD(descriptor)
}

// FullSync executes F_FULLFSYNC on file regardless of EffectiveWALSyncMethod(),
// draining volatile drive write caches.
func FullSync(file *os.File) error {
	err := FullSyncFD(int(file.Fd()))
	runtime.KeepAlive(file)
	return err
}

// FullSyncFD executes F_FULLFSYNC on descriptor, retrying EINTR up to 8 times.
func FullSyncFD(descriptor int) error {
	fd := uintptr(descriptor)
	for retries := 0; ; retries++ {
		_, err := unix.FcntlInt(fd, unix.F_FULLFSYNC, 0)
		if err == nil {
			return nil
		}
		if !errors.Is(err, unix.EINTR) || retries == darwinSyncMaxEINTRRetries {
			return err
		}
	}
}

func fsyncFD(fd int) error {
	for retries := 0; ; retries++ {
		err := unix.Fsync(fd)
		if err == nil {
			return nil
		}
		if !errors.Is(err, unix.EINTR) || retries == darwinSyncMaxEINTRRetries {
			return err
		}
	}
}

// FilesystemSync implements the ordinary filesystem-strength checkpoint
// boundary using plain fsync instead of os.File.Sync's F_FULLFSYNC on Darwin.
func FilesystemSync(file *os.File) error {
	err := fsyncFD(int(file.Fd()))
	runtime.KeepAlive(file)
	return err
}

// DataBarrier orders a completed phase before a subsequent write. Under
// fsync_writethrough it issues F_BARRIERFSYNC on APFS/HFS (falling back to
// FullSyncFD on filesystems that reject it). Under PostgreSQL-aligned fsync /
// fdatasync modes it delegates directly to DataSync so writes do not trigger
// slower APFS barrier stalls.
func DataBarrier(file *os.File) error {
	if EffectiveWALSyncMethod() != WALSyncFsyncWritethrough {
		return DataSync(file)
	}
	fd := file.Fd()
	var err error
	for retries := 0; ; retries++ {
		_, err = unix.FcntlInt(fd, unix.F_BARRIERFSYNC, 0)
		if err == nil {
			break
		}
		if !errors.Is(err, unix.EINTR) || retries == darwinSyncMaxEINTRRetries {
			break
		}
	}
	runtime.KeepAlive(file)
	if err == nil {
		return nil
	}
	if errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOTSUP) ||
		errors.Is(err, unix.ENOTTY) {
		return DataSync(file)
	}
	return err
}
