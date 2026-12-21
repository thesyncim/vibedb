//go:build linux || darwin

package dbimage

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"

	"github.com/thesyncim/vibedb/internal/storeio"
	"golang.org/x/sys/unix"
)

// Pin the directory for the fixed, single-component lock name. Never
// follow a substituted link or register a nonregular file as a writer.
func openSupervisor(path string) (*os.File, error) {
	const flags = unix.O_DIRECTORY | unix.O_RDONLY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	dir, err := storeio.OpenAt(unix.AT_FDCWD, path, "", flags, 0)
	if err == unix.ENOENT {
		if err = os.MkdirAll(path, 0700); err != nil {
			return nil, err
		}
		dir, err = storeio.OpenAt(unix.AT_FDCWD, path, "", flags, 0)
	}
	if err != nil {
		return nil, errors.Join(ErrInvalidFile, &os.PathError{Op: "open", Path: path, Err: err})
	}
	defer unix.Close(dir)
	var st unix.Stat_t
	err = storeio.StatAt(dir, LockName, &st, unix.AT_SYMLINK_NOFOLLOW)
	if err == nil && st.Mode&unix.S_IFMT != unix.S_IFREG || err != nil && err != unix.ENOENT {
		return nil, errors.Join(ErrInvalidFile, err)
	}
	fd, err := storeio.OpenAt(dir, LockName, "", unix.O_CREAT|unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0600)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: filepath.Join(path, LockName), Err: err}
	}
	if err = unix.Fstat(fd, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, errors.Join(ErrInvalidFile, err, unix.Close(fd))
	}
	// The descriptor is now known to be regular. Keep it out of the
	// runtime network poller for the duration of the lease.
	if err = unix.SetNonblock(fd, false); err != nil {
		return nil, errors.Join(err, unix.Close(fd))
	}
	return os.NewFile(uintptr(fd), LockName), nil
}

func verifySupervisor(path string, file *os.File) error {
	var held, named unix.Stat_t
	err := unix.Fstat(int(file.Fd()), &held)
	runtime.KeepAlive(file)
	if err == nil {
		err = storeio.StatAt(unix.AT_FDCWD, filepath.Join(path, LockName), &named, unix.AT_SYMLINK_NOFOLLOW)
	}
	if err != nil || held.Dev != named.Dev || held.Ino != named.Ino {
		return errors.Join(ErrInvalidFile, err)
	}
	return nil
}
