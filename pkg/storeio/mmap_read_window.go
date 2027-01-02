package storeio

import (
	"math"
	"os"
	"runtime"
	"strconv"
	"sync/atomic"
)

// MmapReadWindow is a ref-counted, immutable, read-only OS mapping over a
// durable prefix [0, fileEnd) of a Store file. It lets concurrent scans read
// committed pages directly without pread syscalls or PageCache thrashing.
//
// Callers must only read pages proven immutable and durable within FileEnd().
// The mapping stays valid until the final Release unmaps it.
type MmapReadWindow struct {
	data    []byte
	handle  mmapPlatformHandle
	fileEnd uint64
	ref     atomic.Int64
}

func supportsReadOnlyMmap() bool {
	switch runtime.GOOS {
	case "darwin", "linux", "freebsd", "openbsd", "netbsd", "dragonfly",
		"solaris", "illumos", "android", "aix", "zos", "windows":
		return true
	default:
		return false
	}
}

func maxMmapReadWindowSize() uint64 {
	if strconv.IntSize >= 64 {
		return uint64(math.MaxInt)
	}
	// Avoid exhausting 32-bit virtual address space on large tables; callers
	// fall back transparently to PageCache.
	return 256 << 20
}

// OpenMmapReadWindow maps [0, fileEnd) of regular file f read-only with a
// reference count of 1. It returns (nil, nil) without allocating heap storage
// when OS mmap is unsupported on this platform, when fileEnd exceeds the
// addressable window, or when the backing file is shorter than fileEnd.
func OpenMmapReadWindow(f *os.File, fileEnd uint64) (*MmapReadWindow, error) {
	if f == nil || fileEnd == 0 || !supportsReadOnlyMmap() || fileEnd > maxMmapReadWindowSize() {
		return nil, nil
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() < 0 || uint64(info.Size()) < fileEnd {
		return nil, nil
	}
	data, handle, err := mmapFileReadOnly(f, int(fileEnd))
	if err != nil {
		return nil, err
	}
	if !handle.isOSMapped() {
		return nil, nil
	}
	w := &MmapReadWindow{
		data:    data,
		handle:  handle,
		fileEnd: fileEnd,
	}
	w.ref.Store(1)
	return w, nil
}

// FileEnd returns the mapped durable byte length, or 0 for a nil window.
func (w *MmapReadWindow) FileEnd() uint64 {
	if w == nil {
		return 0
	}
	return w.fileEnd
}

// Retain increments the reference count and returns w, or nil if w is nil or
// already released.
func (w *MmapReadWindow) Retain() *MmapReadWindow {
	if w == nil {
		return nil
	}
	for {
		cur := w.ref.Load()
		if cur <= 0 {
			return nil
		}
		if w.ref.CompareAndSwap(cur, cur+1) {
			return w
		}
	}
}

// Release drops one reference and unmaps the OS region when the count hits 0.
func (w *MmapReadWindow) Release() {
	if w == nil {
		return
	}
	if w.ref.Add(-1) == 0 {
		_ = munmapRegion(w.data, w.handle)
		w.data = nil
		w.handle = mmapPlatformHandle{}
		w.fileEnd = 0
	}
}

// Slice returns a capacity-clipped zero-copy view of [offset, offset+length),
// or (nil, false) if w is nil, length is 0, or the range exceeds FileEnd().
func (w *MmapReadWindow) Slice(offset uint64, length uint32) ([]byte, bool) {
	if w == nil || length == 0 {
		return nil, false
	}
	l := uint64(length)
	if offset > w.fileEnd || l > w.fileEnd-offset {
		return nil, false
	}
	end := offset + l
	return w.data[offset:end:end], true
}
