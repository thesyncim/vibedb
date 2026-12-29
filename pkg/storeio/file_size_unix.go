//go:build unix

package storeio

import (
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

// FileSize reads the live length without constructing os.FileInfo. The
// caller must keep the file open until the descriptor operation returns.
func FileSize(file *os.File) (int64, error) {
	var stat unix.Stat_t
	fd := int(file.Fd())
	err := unix.Fstat(fd, &stat)
	for err == unix.EINTR {
		err = unix.Fstat(fd, &stat)
	}
	runtime.KeepAlive(file)
	if err != nil {
		return 0, &os.PathError{Op: "stat", Path: file.Name(), Err: err}
	}
	return stat.Size, nil
}
