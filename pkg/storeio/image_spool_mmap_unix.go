//go:build unix

package storeio

import (
	"os"

	"golang.org/x/sys/unix"
)

type mmapPlatformHandle struct {
	mapped bool
}

func (h mmapPlatformHandle) isOSMapped() bool { return h.mapped }

func mmapFileReadOnly(f *os.File, size int) ([]byte, mmapPlatformHandle, error) {
	data, err := unix.Mmap(int(f.Fd()), 0, size, unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, mmapPlatformHandle{}, err
	}
	return data[:size:size], mmapPlatformHandle{mapped: true}, nil
}

func munmapRegion(data []byte, h mmapPlatformHandle) error {
	if !h.mapped || len(data) == 0 {
		return nil
	}
	return unix.Munmap(data)
}
