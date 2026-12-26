//go:build linux

// Package pageio provides OS-level file preallocation and durability sync
// primitives with zero internal repository dependencies.
package pageio

import (
	"errors"
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

// PreallocateFile reserves physical storage for at least minBytes on f using
// fallocate(FALLOC_FL_KEEP_SIZE) so the file's logical size reported by fstat
// is unchanged. Unsupported filesystems return nil.
func PreallocateFile(f *os.File, minBytes int64) error {
	if f == nil || minBytes <= 0 {
		return nil
	}
	err := fallocateRetryEINTR(int(f.Fd()), unix.FALLOC_FL_KEEP_SIZE, 0, minBytes)
	runtime.KeepAlive(f)
	if err == nil {
		return nil
	}
	if errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EINVAL) {
		return nil
	}
	return err
}

func fallocateRetryEINTR(fd int, mode uint32, off, length int64) error {
	for retries := 0; ; retries++ {
		err := unix.Fallocate(fd, mode, off, length)
		if err == nil {
			return nil
		}
		if !errors.Is(err, unix.EINTR) || retries == linuxSyncMaxEINTRRetries {
			return err
		}
	}
}

// PreallocateFileFromSize skips fallocate when currentSize already meets
// minBytes, avoiding unnecessary kernel calls when the caller tracks size.
func PreallocateFileFromSize(f *os.File, currentSize, minBytes int64) error {
	if f == nil || minBytes <= 0 || currentSize >= minBytes {
		return nil
	}
	return PreallocateFile(f, minBytes)
}
