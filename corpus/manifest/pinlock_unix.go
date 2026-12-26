//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package manifest

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// crossProcessPinsSupported reports whether this platform provides the
// advisory whole-file locks that cross-process reader pins are built on.
const crossProcessPinsSupported = true

func flockFile(f *os.File, how int) error {
	rawConn, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var lockErr error
	if ctrlErr := rawConn.Control(func(fd uintptr) {
		for {
			lockErr = unix.Flock(int(fd), how)
			if !errors.Is(lockErr, unix.EINTR) {
				return
			}
		}
	}); ctrlErr != nil {
		return ctrlErr
	}
	return lockErr
}

// lockFileShared blocks until f is locked in shared mode.
func lockFileShared(f *os.File) error { return flockFile(f, unix.LOCK_SH) }

// lockFileExclusive blocks until f is locked in exclusive mode.
func lockFileExclusive(f *os.File) error { return flockFile(f, unix.LOCK_EX) }

// tryLockFileExclusive attempts an exclusive lock without blocking and reports
// false when another open file description still locks f.
func tryLockFileExclusive(f *os.File) (bool, error) {
	err := flockFile(f, unix.LOCK_EX|unix.LOCK_NB)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
		return false, nil
	}
	return false, err
}

func unlockFile(f *os.File) error { return flockFile(f, unix.LOCK_UN) }

// openPinsFile opens rel (a file directly inside pins/) without following a
// symbolic link at the leaf and verifies it is a regular file.
func openPinsFile(root *os.Root, rel string, flags int) (*os.File, error) {
	if info, lerr := root.Lstat(rel); lerr == nil && !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: %q is not a regular file", ErrUnsafePath, rel)
	}
	f, err := root.OpenFile(rel, flags|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK|unix.O_NOCTTY, 0o600)
	if err != nil {
		if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.EMLINK) {
			return nil, fmt.Errorf("%w: %q traverses a symbolic link", ErrUnsafePath, rel)
		}
		return nil, err
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("%w: %q is not a regular file", ErrUnsafePath, rel)
	}
	_ = unix.SetNonblock(int(f.Fd()), false)
	return f, nil
}
