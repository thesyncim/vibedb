//go:build linux || darwin

package main

import (
	"archive/tar"
	"errors"
	"io"
	"os"
	"syscall"

	"github.com/thesyncim/vibedb/internal/storeio"
	"golang.org/x/sys/unix"
)

// Stat the descriptor we actually stream. Never follow a substituted credential
// symlink or block on a FIFO. Avoid poll descriptors and finalizers per member.
func writeVoterMember(t *voterSeedWriter, path, name string, buf []byte) error {
	const flags = unix.O_RDONLY | unix.O_NONBLOCK | unix.O_NOFOLLOW | unix.O_CLOEXEC
	fd, err := storeio.OpenAt(unix.AT_FDCWD, path, "", flags, 0)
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

// Credentials and extracted seed members use one exclusive file creation
// and durability path. The caller publishes the parent directory separately.
func writePrivateFile(path string, write func(storeio.FDWriter) error) (err error) {
	const flags = unix.O_CREAT | unix.O_EXCL | unix.O_WRONLY | unix.O_NOFOLLOW
	fd, e := storeio.OpenAt(unix.AT_FDCWD, path, "", flags, 0600)
	if e != nil {
		return &os.PathError{Op: "create", Path: path, Err: e}
	}
	defer func() {
		if e := unix.Close(fd); e != nil {
			err = errors.Join(err, &os.PathError{Op: "close", Path: path, Err: e})
		}
	}()
	if err := write(storeio.FDWriter(fd)); err != nil {
		return &os.PathError{Op: "write", Path: path, Err: err}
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

func writeDevExclusive(path string, data []byte) error {
	return writePrivateFile(path, func(out storeio.FDWriter) error {
		_, err := out.Write(data)
		return err
	})
}

func extractVoterFile(path string, tr *tar.Reader, buf []byte) error {
	return writePrivateFile(path, func(out storeio.FDWriter) error {
		for {
			n, err := tr.Read(buf)
			if _, e := out.Write(buf[:n]); e != nil {
				return e
			}
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
		}
	})
}
