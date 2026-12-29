//go:build linux && !amd64 && !arm64

package storeio

import "golang.org/x/sys/unix"

func OpenAt(dir int, path, suffix string, flags int, mode uint32) (int, error) {
	for {
		fd, err := unix.Openat(dir, path+suffix, flags|unix.O_CLOEXEC, mode)
		if err != unix.EINTR {
			return fd, err
		}
	}
}

func StatAt(dir int, path string, st *unix.Stat_t, flags int) error {
	for {
		err := unix.Fstatat(dir, path, st, flags)
		if err != unix.EINTR {
			return err
		}
	}
}
