//go:build linux

package pageio

import (
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

// PreallocateExact reserves size bytes and sets the file's logical size using
// fallocate(0, 0, size), falling back to Truncate on filesystems without
// fallocate support (such as older tmpfs kernels).
func PreallocateExact(file *os.File, size int64) error {
	err := fallocateRetryEINTR(int(file.Fd()), 0, 0, size)
	runtime.KeepAlive(file)
	if err != nil {
		if err == unix.EOPNOTSUPP || err == unix.ENOSYS {
			return file.Truncate(size)
		}
		return err
	}
	return nil
}
