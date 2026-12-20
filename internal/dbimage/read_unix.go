//go:build linux || darwin

package dbimage

import (
	"bytes"
	"errors"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

// ReadFile reads bounded bootstrap metadata. These short-lived regular files
// need neither an os.File finalizer nor a poll descriptor. Open nonblocking
// so a FIFO in place of the expected manifest cannot stall recovery.
func ReadFile(path string, max int) ([]byte, error) {
	fd, size, err := openMetadata(path, max)
	if err != nil {
		return nil, err
	}
	defer unix.Close(fd)
	raw := make([]byte, size)
	if err := readMetadata(fd, path, raw); err != nil {
		return nil, err
	}
	return raw, nil
}

// Compare from the same descriptor used to check the length. Replacing
// bootstrap metadata never needs two full copies of the manifest in RAM.
func sameFileBytes(path string, raw []byte) bool {
	fd, size, err := openMetadata(path, len(raw))
	if err != nil {
		return false
	}
	defer unix.Close(fd)
	if size != len(raw) {
		return false
	}
	var buf [8192]byte
	for len(raw) > 0 {
		n := min(len(raw), len(buf))
		if readMetadata(fd, path, buf[:n]) != nil || !bytes.Equal(buf[:n], raw[:n]) {
			return false
		}
		raw = raw[n:]
	}
	return true
}

func openMetadata(path string, max int) (int, int, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	for err == unix.EINTR {
		fd, err = unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	}
	if err != nil {
		return -1, 0, &os.PathError{Op: "open", Path: path, Err: err}
	}

	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil {
		unix.Close(fd)
		return -1, 0, errors.Join(ErrInvalidFile, &os.PathError{Op: "stat", Path: path, Err: err})
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Size <= 0 || st.Size > int64(max) {
		unix.Close(fd)
		return -1, 0, ErrInvalidFile
	}
	return fd, int(st.Size), nil
}

func readMetadata(fd int, path string, raw []byte) error {
	for off := 0; off < len(raw); {
		n, e := unix.Read(fd, raw[off:])
		if e == unix.EINTR {
			continue
		}
		if e != nil {
			return &os.PathError{Op: "read", Path: path, Err: e}
		}
		if n == 0 {
			return io.ErrUnexpectedEOF
		}
		off += n
	}
	return nil
}
