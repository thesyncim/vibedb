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
	defer runtime.KeepAlive(f)
	err := unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_KEEP_SIZE, 0, minBytes)
	if errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EINVAL) {
		return nil
	}
	return err
}
