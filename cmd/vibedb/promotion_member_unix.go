//go:build linux || darwin

package main

import (
	"archive/tar"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/thesyncim/vibedb/internal/storeio"
	"golang.org/x/sys/unix"
)

// Stat the descriptor we actually stream. Never follow a substituted credential
// symlink or block on a FIFO. Avoid poll descriptors and finalizers per member.
func writeVoterMember(t *voterSeedWriter, path, name string, buf []byte) error {
	return writeVoterEntry(t, unix.AT_FDCWD, path, name, buf, false)
}

func writeVoterTree(t *voterSeedWriter, root, dir string, number int, buf []byte) error {
	name, err := filepath.Rel(root, dir)
	if err != nil || number < 2 || number > 3 || name != "node-"+strconv.Itoa(number) {
		return &os.PathError{Op: "seed", Path: dir, Err: os.ErrInvalid}
	}
	return writeVoterEntry(t, unix.AT_FDCWD, dir, name, buf, true)
}

// Pin each directory while consuming its sorted, single-component names.
// Opening children relative to that descriptor prevents a renamed parent
// from redirecting the rest of the seed into another tree.
func writeVoterEntry(t *voterSeedWriter, parent int, path, name string, buf []byte, tree bool) error {
	flags := unix.O_RDONLY | unix.O_NONBLOCK | unix.O_NOFOLLOW
	root := tree && parent == unix.AT_FDCWD
	if root {
		flags |= unix.O_DIRECTORY
	}
	fd, err := storeio.OpenAt(parent, path, "", flags, 0)
	if err != nil {
		return &os.PathError{Op: "open", Path: name, Err: err}
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil {
		return &os.PathError{Op: "stat", Path: name, Err: err}
	}
	if tree && st.Mode&unix.S_IFMT == unix.S_IFDIR {
		if !root {
			if err := t.member(name, 0, true); err != nil {
				return err
			}
		}
		var local [32]string
		names := local[:0]
		if runtime.GOOS == "darwin" {
			// Darwin emulates ReadDirent by reopening and rescanning the
			// prefix on every call. Use a single directory stream instead.
			d, e := storeio.OpenAt(fd, ".", "", unix.O_RDONLY|unix.O_DIRECTORY, 0)
			if e != nil {
				return &os.PathError{Op: "open", Path: name, Err: e}
			}
			f := os.NewFile(uintptr(d), name)
			names, err = f.Readdirnames(-1)
			f.Close()
			if err != nil {
				return err
			}
		} else {
			for {
				n, err := unix.ReadDirent(fd, buf)
				if err == unix.EINTR {
					continue
				}
				if err != nil {
					return &os.PathError{Op: "readdir", Path: name, Err: err}
				}
				if n == 0 {
					break
				}
				_, _, names = unix.ParseDirent(buf[:n], -1, names)
			}
		}
		slices.Sort(names)
		for _, child := range names {
			if child == "" || child == "." || child == ".." || strings.IndexByte(child, '/') >= 0 {
				return os.ErrInvalid
			}
			if err := writeVoterEntry(t, fd, child, name+"/"+child, buf, true); err != nil {
				return err
			}
		}
		return nil
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return &os.PathError{Op: "seed", Path: path, Err: os.ErrInvalid}
	}
	if err = t.member(name, st.Size, false); err != nil {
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
