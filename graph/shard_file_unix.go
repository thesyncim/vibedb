//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package graph

import (
	"os"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/memlife"
	"golang.org/x/sys/unix"
)

func newShardFile(dir string) (*os.File, error) {
	f, err := os.CreateTemp(dir, "vibedb-shard-*")
	if err != nil {
		return nil, err
	}
	if err := os.Remove(f.Name()); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func mapShardFile(f *os.File, size int) ([]byte, func() error, error) {
	b, err := unix.Mmap(int(f.Fd()), 0, size, unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, nil, err
	}
	trackID := memlife.RecordAlloc(memlife.TagVGraph, uint64(cap(b)))
	var unmapped atomic.Bool
	return b, func() error {
		if !unmapped.CompareAndSwap(false, true) {
			return nil
		}
		if err := unix.Munmap(b); err != nil {
			unmapped.Store(false)
			return err
		}
		memlife.RecordFree(memlife.TagVGraph, trackID, uint64(cap(b)))
		return nil
	}, nil
}
