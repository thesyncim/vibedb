//go:build linux

package pageio

import (
	"os"

	"golang.org/x/sys/unix"
)

// PreallocateExact reserves size bytes and sets the file's logical size using
// fallocate(0, 0, size), falling back to Truncate on filesystems without
// fallocate support (such as older tmpfs kernels).
func PreallocateExact(file *os.File, size int64) error {
	if err := unix.Fallocate(int(file.Fd()), 0, 0, size); err != nil {
		if err == unix.EOPNOTSUPP || err == unix.ENOSYS {
			return file.Truncate(size)
		}
		return err
	}
	return nil
}
