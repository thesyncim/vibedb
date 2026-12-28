//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd)

package memlife

const mmapOutsideHeap = false

// MmapBackend falls back to Go heap allocations on platforms without Unix mmap.
type MmapBackend struct {
	HeapBackend
}

// NewMmapBackend returns a heap-backed fallback Backend on non-Unix platforms.
func NewMmapBackend() Backend { return &MmapBackend{} }

// Name returns "mmap-fallback".
func (*MmapBackend) Name() string { return "mmap-fallback" }

func mmapAlloc(tag Tag, size int) ([]byte, error) {
	if size < 0 {
		return nil, ErrInvalidSize
	}
	if size == 0 {
		return nil, nil
	}
	data := make([]byte, size)
	AddLive(tag, uint64(cap(data)))
	return data, nil
}

func mmapRelease(tag Tag, data []byte) error {
	if cap(data) == 0 {
		return nil
	}
	SubLive(tag, uint64(cap(data)))
	return nil
}
