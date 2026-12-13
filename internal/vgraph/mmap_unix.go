//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package vgraph

import (
	"math"
	"os"

	"golang.org/x/sys/unix"
)

const maxMmapBytes = uint64(math.MaxInt)

func checkMmapSizeLimit(size int64, maxBytes uint64) (int, error) {
	if size < 0 {
		return 0, ErrCorrupt
	}
	if uint64(size) > maxBytes {
		return 0, ErrTooLarge
	}
	return int(size), nil
}

func mmapFileReadOnly(f *os.File, size int64) ([]byte, func() error, error) {
	n, err := checkMmapSizeLimit(size, maxMmapBytes)
	if err != nil {
		return nil, nil, err
	}
	if n == 0 {
		return nil, nil, ErrCorrupt
	}
	data, err := unix.Mmap(int(f.Fd()), 0, n, unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, nil, err
	}
	// Enforce 3-index cap == len so appending can never write to PROT_READ memory.
	ro := data[:n:n]
	unmap := func() error {
		return unix.Munmap(data)
	}
	return ro, unmap, nil
}

// adviseRegion applies MADV_RANDOM or MADV_SEQUENTIAL to a 64 KB-aligned
// sub-region of a mapped graph file. Errors are best-effort hints.
func adviseRegion(data []byte, off, length uint64, random bool) {
	if length == 0 || off >= uint64(len(data)) || length > uint64(len(data))-off {
		return
	}
	advice := unix.MADV_SEQUENTIAL
	if random {
		advice = unix.MADV_RANDOM
	}
	_ = unix.Madvise(data[off:off+length], advice)
}
