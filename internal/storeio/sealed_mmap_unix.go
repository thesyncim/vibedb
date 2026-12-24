//go:build unix

package storeio

import (
	"os"

	"github.com/thesyncim/vibedb/internal/pageio"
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

func madviseRandomRegion(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	return unix.Madvise(b, unix.MADV_RANDOM)
}

func madviseSequentialRegion(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	return unix.Madvise(b, unix.MADV_SEQUENTIAL)
}

func prewarmRegion(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	return unix.Madvise(b, unix.MADV_WILLNEED)
}

func mlockRegion(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	return unix.Mlock(b)
}

func syncDirPlatform(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := pageio.DataSync(d)
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
