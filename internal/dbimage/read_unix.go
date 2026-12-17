//go:build linux || darwin

package dbimage

import (
	"errors"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

// ReadFile reads bounded bootstrap metadata. These short-lived regular files
// need neither an os.File finalizer nor a poll descriptor. Open nonblocking
// so a FIFO in place of the expected manifest cannot stall recovery.
func ReadFile(path string, max int) ([]byte, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	for err == unix.EINTR {
		fd, err = unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	}
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil {
		return nil, errors.Join(ErrInvalidFile, &os.PathError{Op: "stat", Path: path, Err: err})
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Size <= 0 || st.Size > int64(max) {
		return nil, ErrInvalidFile
	}
	raw := make([]byte, st.Size)
	for off := 0; off < len(raw); {
		n, e := unix.Read(fd, raw[off:])
		if e == unix.EINTR {
			continue
		}
		if e != nil {
			return nil, &os.PathError{Op: "read", Path: path, Err: e}
		}
		if n == 0 {
			return nil, io.ErrUnexpectedEOF
		}
		off += n
	}
	return raw, nil
}
