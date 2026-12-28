//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package memlife

import (
	"math"
	"os"
	"sync/atomic"
	"syscall"
)

const mmapOutsideHeap = true

// MmapBackend is a zero-CGO, zero-unsafe Backend backed by anonymous
// page-aligned OS mappings outside the Go heap.
type MmapBackend struct {
	closed atomic.Bool
}

// NewMmapBackend returns a Backend backed by anonymous mmap allocations.
func NewMmapBackend() Backend { return &MmapBackend{} }

// Name returns "mmap".
func (*MmapBackend) Name() string { return "mmap" }

// Alloc allocates a page-rounded anonymous mmap Region charged to tag.
func (b *MmapBackend) Alloc(size int, tag Tag) (*Region, error) {
	if b == nil || b.closed.Load() {
		return nil, ErrBackendClosed
	}
	if size < 0 || !validTag(tag) {
		return nil, ErrInvalidSize
	}
	if size == 0 {
		return NewRegion(tag, nil, nil), nil
	}
	raw, err := mmapAllocRaw(size)
	if err != nil {
		return nil, err
	}
	return NewRegion(tag, raw[:size], munmapRegion), nil
}

// NewArena allocates a fixed-capacity bump Arena backed by a single anonymous
// mmap block charged to tag.
func (b *MmapBackend) NewArena(tag Tag, capBytes int) (Arena, error) {
	if b == nil || b.closed.Load() {
		return nil, ErrBackendClosed
	}
	if capBytes < 0 || !validTag(tag) {
		return nil, ErrInvalidSize
	}
	if capBytes == 0 {
		return &heapArena{tag: tag}, nil
	}
	raw, err := mmapAllocRaw(capBytes)
	if err != nil {
		return nil, err
	}
	buf := raw[:capBytes]
	trackID := RecordAlloc(tag, uint64(cap(buf)))
	return &heapArena{
		tag:     tag,
		buf:     buf,
		trackID: trackID,
		release: munmapRegion,
	}, nil
}

// Close marks the backend closed. Existing Arenas and Regions remain valid
// until individually closed.
func (b *MmapBackend) Close() error {
	if b == nil {
		return nil
	}
	b.closed.Store(true)
	return nil
}

func roundUpPageSize(size int) (int, error) {
	if size < 0 {
		return 0, ErrInvalidSize
	}
	if size == 0 {
		return 0, nil
	}
	page := os.Getpagesize()
	if page <= 0 {
		page = 4096
	}
	rem := page - 1
	if size > math.MaxInt-rem {
		return 0, ErrInvalidSize
	}
	return (size + rem) &^ rem, nil
}

func mmapAllocRaw(size int) ([]byte, error) {
	rounded, err := roundUpPageSize(size)
	if err != nil || rounded == 0 {
		return nil, err
	}
	return syscall.Mmap(-1, 0, rounded, syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_PRIVATE|syscall.MAP_ANON)
}

func munmapRegion(data []byte) error {
	if cap(data) == 0 {
		return nil
	}
	return syscall.Munmap(data[:cap(data)])
}

// mmapAlloc charges LiveBytes only after Mmap succeeds, and mmapRelease
// uncharges only after Munmap succeeds, keeping LiveBytes exact on errors.
func mmapAlloc(tag Tag, size int) ([]byte, error) {
	data, err := mmapAllocRaw(size)
	if err != nil || cap(data) == 0 {
		return data, err
	}
	AddLive(tag, uint64(cap(data)))
	return data, nil
}

func mmapRelease(tag Tag, data []byte) error {
	if cap(data) == 0 {
		return nil
	}
	if err := syscall.Munmap(data[:cap(data)]); err != nil {
		return err
	}
	SubLive(tag, uint64(cap(data)))
	return nil
}
