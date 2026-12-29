//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package storeio

import (
	"os"
	"syscall"
)

func mmapReadOnlyFile(f *os.File, size int) ([]byte, bool, error) {
	data, err := syscall.Mmap(int(f.Fd()), 0, size, syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		return nil, false, err
	}
	return data, true, nil
}

func munmapReadOnly(data []byte) error {
	return syscall.Munmap(data)
}
