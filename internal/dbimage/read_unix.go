//go:build linux || darwin

package dbimage

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

// ReadInto reuses dst for bounded metadata when it fits. The result
// aliases dst until the caller finishes decoding it.
func ReadInto(path string, max int, dst []byte) ([]byte, error) {
	fd, size, err := openMetadata(path, max)
	if err != nil {
		return nil, err
	}
	defer unix.Close(fd)
	raw := metadataBuffer(dst, size)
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
	fd, size, err := openRegular(path, 0)
	if err != nil {
		return -1, 0, err
	}
	if size <= 0 || size > int64(max) {
		unix.Close(fd)
		return -1, 0, ErrInvalidFile
	}
	return fd, int(size), nil
}

// Check the opened descriptor. O_NONBLOCK prevents a FIFO substituted
// for a regular file from stalling recovery.
func openRegular(path string, extra int) (int, int64, error) {
	flags := unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NONBLOCK | extra
	fd, err := unix.Open(path, flags, 0)
	for err == unix.EINTR {
		fd, err = unix.Open(path, flags, 0)
	}
	if err != nil {
		return -1, 0, &os.PathError{Op: "open", Path: path, Err: err}
	}

	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil {
		unix.Close(fd)
		return -1, 0, errors.Join(ErrInvalidFile, &os.PathError{Op: "stat", Path: path, Err: err})
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		unix.Close(fd)
		return -1, 0, ErrInvalidFile
	}
	return fd, st.Size, nil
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

// IsRegular rejects missing files, special files and symlinks.
func IsRegular(path string) bool {
	var st unix.Stat_t
	err := unix.Lstat(path, &st)
	for err == unix.EINTR {
		err = unix.Lstat(path, &st)
	}
	return err == nil && st.Mode&unix.S_IFMT == unix.S_IFREG
}

// Digest hashes a regular file through one descriptor. The caller owns
// the source lock. Empty files are valid here, unlike bootstrap metadata.
func Digest(path string, buf []byte) ([32]byte, error) {
	fd, _, err := openRegular(path, unix.O_NOFOLLOW)
	if err != nil {
		return [32]byte{}, err
	}
	if len(buf) == 0 {
		buf = make([]byte, 32<<10)
	}
	h := sha256.New()
	for {
		n, e := unix.Read(fd, buf)
		if e == unix.EINTR {
			continue
		}
		if e != nil {
			return [32]byte{}, errors.Join(&os.PathError{Op: "read", Path: path, Err: e}, unix.Close(fd))
		}
		if n == 0 {
			break
		}
		h.Write(buf[:n])
	}
	var sum [32]byte
	h.Sum(sum[:0])
	return sum, unix.Close(fd)
}

// OpenRegular opens a bounded, seekable file for streaming recovery.
func OpenRegular(path string, max int) (*os.File, int, error) {
	fd, size, err := openRegular(path, unix.O_NOFOLLOW)
	if err != nil {
		return nil, 0, err
	}
	if size <= 0 || size > int64(max) {
		unix.Close(fd)
		return nil, 0, ErrInvalidFile
	}
	return os.NewFile(uintptr(fd), path), int(size), nil
}

// OpenAppend opens only an existing, singly linked regular file. Never
// append through a symlink or a hard link to another database file.
func OpenAppend(path string, size int) (*os.File, error) {
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_APPEND|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 || st.Size != int64(size) {
		unix.Close(fd)
		return nil, ErrInvalidFile
	}
	return os.NewFile(uintptr(fd), path), nil
}
