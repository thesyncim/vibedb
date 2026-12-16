//go:build darwin

package manifest

import (
	"errors"

	"golang.org/x/sys/unix"
)

// fullFsyncFcntl issues fcntl(F_FULLFSYNC). It is a variable only so white-box
// tests can exercise the retry and fallback paths deterministically.
var fullFsyncFcntl = func(fd int) error {
	_, err := unix.FcntlInt(uintptr(fd), unix.F_FULLFSYNC, 0)
	return err
}

// fullSyncFD flushes fd through the drive write cache. On darwin plain
// fsync(2) only hands data to the drive, so a power loss can still drop a
// "durable" commit; fcntl(F_FULLFSYNC) asks the drive to flush. EINTR is
// retried. Only a filesystem that does not implement F_FULLFSYNC (ENOTSUP or
// EINVAL) falls back to fsync(2); every other error is returned.
func fullSyncFD(fd int) error {
	for {
		err := fullFsyncFcntl(fd)
		if err == nil {
			return nil
		}
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EINVAL) {
			return plainFsyncRetry(fd)
		}
		return err
	}
}
