//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd && !windows

package vgraph

import (
	"io"
	"math"
	"os"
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
	buf := make([]byte, n)
	if _, err := io.ReadFull(io.NewSectionReader(f, 0, size), buf); err != nil {
		return nil, nil, err
	}
	return buf[:n:n], nil, nil
}

func adviseRegion(_ []byte, _, _ uint64, _ bool) {}
