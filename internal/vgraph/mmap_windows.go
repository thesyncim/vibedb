//go:build windows

package vgraph

import (
	"math"
	"os"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/windows"

	"github.com/thesyncim/vibedb/internal/memlife"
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
	hMap, err := windows.CreateFileMapping(windows.Handle(f.Fd()), nil, windows.PAGE_READONLY, 0, 0, nil)
	if err != nil {
		return nil, nil, err
	}
	addr, err := windows.MapViewOfFile(hMap, windows.FILE_MAP_READ, 0, 0, uintptr(n))
	// The file mapping handle can be closed immediately while the view stays valid.
	_ = windows.CloseHandle(hMap)
	if err != nil {
		return nil, nil, err
	}
	trackID := memlife.RecordAlloc(memlife.TagVGraph, uint64(n))
	// addr is a read-only OS virtual memory mapping outside the Go heap.
	ptr := *(*unsafe.Pointer)(unsafe.Pointer(&addr))
	ro := unsafe.Slice((*byte)(ptr), n)[:n:n]
	var unmapped atomic.Bool
	unmap := func() error {
		if !unmapped.CompareAndSwap(false, true) {
			return nil
		}
		if err := windows.UnmapViewOfFile(addr); err != nil {
			unmapped.Store(false)
			return err
		}
		memlife.RecordFree(memlife.TagVGraph, trackID, uint64(n))
		return nil
	}
	return ro, unmap, nil
}

func adviseRegion(_ []byte, _, _ uint64, _ bool) {}
