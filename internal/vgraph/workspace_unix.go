//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package vgraph

import (
	"io"
	"os"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/memlife"
	"golang.org/x/sys/unix"
)

// MapGraphWork provisions a temporary, unlinked workspace for graph arrays.
func MapGraphWork(dir string, size int) ([]byte, func() error, error) {
	if size <= 0 {
		return nil, nil, unix.EINVAL
	}
	f, err := os.CreateTemp(dir, "vibedb-analysis-*")
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	if err := os.Remove(f.Name()); err != nil {
		return nil, nil, err
	}
	// Touch all file blocks through write(2) before mapping. Truncate alone
	// can leave sparse holes and turn an out-of-space error into SIGBUS.
	zeros := make([]byte, min(size, 1<<20))
	for left := size; left > 0; {
		n, err := f.Write(zeros[:min(left, len(zeros))])
		if err != nil {
			return nil, nil, err
		}
		if n == 0 {
			return nil, nil, io.ErrShortWrite
		}
		left -= n
	}
	if err := f.Sync(); err != nil {
		return nil, nil, err
	}
	b, err := unix.Mmap(int(f.Fd()), 0, size, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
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
