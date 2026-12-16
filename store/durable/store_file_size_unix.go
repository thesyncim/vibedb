//go:build unix

package durable

import (
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

// The writer owns the descriptor through the reclaim pass. Only the length
// is needed, so avoid materializing an os.FileInfo for each tail trim.
func reclaimFileSize(file *os.File) (int64, error) {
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
