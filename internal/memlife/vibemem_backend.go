package memlife

import (
	"sync/atomic"

	"github.com/thesyncim/vibemem"
)

// VibeMemBackend implements Backend using a sharded off-heap vibemem.Allocator
// (segregated size classes, MADV_FREE/MADV_DONTNEED reclamation, and optional
// -tags memguard hardware guard pages). Zero CGO, zero unsafe.
type VibeMemBackend struct {
	alloc  *vibemem.Allocator
	closed atomic.Bool
}

// NewVibeMemBackend returns a Backend backed by a new vibemem.Allocator.
func NewVibeMemBackend(opts ...vibemem.Option) Backend {
	return &VibeMemBackend{alloc: vibemem.New(opts...)}
}

// Name returns "vibemem".
func (*VibeMemBackend) Name() string { return "vibemem" }

// Alloc allocates a zeroed Region of size bytes charged to tag via vibemem.
func (b *VibeMemBackend) Alloc(size int, tag Tag) (*Region, error) {
	if b == nil || b.closed.Load() {
		return nil, ErrBackendClosed
	}
	if size < 0 || !validTag(tag) {
		return nil, ErrInvalidSize
	}
	if size == 0 {
		return NewRegion(tag, nil, nil), nil
	}
	h, buf, err := b.alloc.Alloc(size)
	if err != nil {
		return nil, err
	}
	clear(buf)
	alloc := b.alloc
	return NewRegion(tag, buf, func([]byte) error {
		return alloc.Free(h)
	}), nil
}

// NewArena allocates a fixed-capacity bump Arena backed by a vibemem block
// charged to tag.
func (b *VibeMemBackend) NewArena(tag Tag, capBytes int) (Arena, error) {
	if b == nil || b.closed.Load() {
		return nil, ErrBackendClosed
	}
	if capBytes < 0 || !validTag(tag) {
		return nil, ErrInvalidSize
	}
	if capBytes == 0 {
		return &heapArena{tag: tag}, nil
	}
	h, buf, err := b.alloc.Alloc(capBytes)
	if err != nil {
		return nil, err
	}
	clear(buf)
	trackID := RecordAlloc(tag, uint64(cap(buf)))
	alloc := b.alloc
	return &heapArena{
		tag:     tag,
		buf:     buf,
		trackID: trackID,
		release: func([]byte) error {
			return alloc.Free(h)
		},
	}, nil
}

// Purge releases empty cached extents back to the OS via vibemem.
func (b *VibeMemBackend) Purge() int {
	if b == nil {
		return 0
	}
	return b.alloc.Purge()
}

// Stats returns the underlying vibemem allocator statistics.
func (b *VibeMemBackend) Stats() vibemem.Stats {
	if b == nil {
		return vibemem.Stats{}
	}
	return b.alloc.Stats()
}

// Close marks the backend closed and releases empty cached extents.
// Existing Regions and Arenas remain valid until individually closed.
func (b *VibeMemBackend) Close() error {
	if b == nil {
		return nil
	}
	b.closed.Store(true)
	b.alloc.Purge()
	return nil
}
