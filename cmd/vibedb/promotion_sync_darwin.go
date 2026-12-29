//go:build !norepl

package main

import "golang.org/x/sys/unix"

// Match os.File.Sync, including its fallback on unsupported volumes.
func syncVoterMember(fd int) error {
	_, err := unix.FcntlInt(uintptr(fd), unix.F_FULLFSYNC, 0)
	if err == unix.ENOTSUP {
		return unix.Fsync(fd)
	}
	return err
}
