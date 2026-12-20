//go:build linux || darwin

package main

import (
	"archive/tar"
	"io"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// Stat the descriptor we actually stream. Never follow a substituted credential
// symlink or block on a FIFO. Avoid poll descriptors and finalizers per member.
func writeVoterMember(t *voterSeedWriter, path, name string, buf []byte) error {
	const flags = unix.O_RDONLY | unix.O_NONBLOCK | unix.O_NOFOLLOW | unix.O_CLOEXEC
	fd, err := unix.Open(path, flags, 0)
	for err == unix.EINTR {
		fd, err = unix.Open(path, flags, 0)
	}
	if err != nil {
		return &os.PathError{Op: "open", Path: path, Err: err}
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil {
		return &os.PathError{Op: "stat", Path: path, Err: err}
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return &os.PathError{Op: "seed", Path: path, Err: os.ErrInvalid}
	}
	if err = t.WriteHeader(&tar.Header{Name: name, Mode: 0600, Size: st.Size}); err != nil {
		return err
	}
	remaining := st.Size
	for {
		n, e := unix.Read(fd, buf)
		if e == unix.EINTR {
			continue
		}
		if e != nil {
			return &os.PathError{Op: "read", Path: path, Err: e}
		}
		if n == 0 {
			if remaining != 0 {
				return io.ErrUnexpectedEOF
			}
			return nil
		}
		if _, e = t.Write(buf[:n]); e != nil {
			return e
		}
		remaining -= int64(n)
	}
}

func privateVoterFile(info os.FileInfo) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return ok && st.Nlink == 1 && info.Mode() == 0600 && st.Uid == uint32(os.Geteuid())
}

// Use the transfer block directly. As with the sender, these regular
// files need no poll descriptor or finalizer.
func extractVoterFile(path string, tr *tar.Reader, buf []byte) (err error) {
	const flags = unix.O_CREAT | unix.O_EXCL | unix.O_WRONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW
	fd, e := unix.Open(path, flags, 0600)
	for e == unix.EINTR {
		fd, e = unix.Open(path, flags, 0600)
	}
	if e != nil {
		return &os.PathError{Op: "create", Path: path, Err: e}
	}
	defer func() {
		if e := unix.Close(fd); err == nil && e != nil {
			err = &os.PathError{Op: "close", Path: path, Err: e}
		}
	}()
	for {
		n, readErr := tr.Read(buf)
		for off := 0; off < n; {
			written, e := unix.Write(fd, buf[off:n])
			if e == unix.EINTR {
				continue
			}
			if e != nil {
				return &os.PathError{Op: "write", Path: path, Err: e}
			}
			if written == 0 {
				return io.ErrShortWrite
			}
			off += written
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return readErr
		}
	}
	for {
		e = syncVoterMember(fd)
		if e != unix.EINTR {
			break
		}
	}
	if e != nil {
		return &os.PathError{Op: "sync", Path: path, Err: e}
	}
	return nil
}
