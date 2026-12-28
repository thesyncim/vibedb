package memlife

import (
	"cmp"
	"slices"
	"sync/atomic"
)

// SlabTier configures a fixed-size OffHeapSlab tier inside a TieredSlab.
type SlabTier struct {
	Size     int
	Capacity int
}

type slabTierEntry struct {
	slotSize int
	slab     *OffHeapSlab
}

const (
	leaseKindNone uint8 = iota
	leaseKindSlab
	leaseKindSpill
	leaseKindHeap
)

// SlabLease owns a single borrowed buffer from a TieredSlab.
// It is a value type so steady-state slab acquire/release performs zero heap
// allocations. Release is idempotent.
type SlabLease struct {
	parent  *TieredSlab
	region  *Region
	buf     []byte
	handle  SlabHandle
	trackID uint64
	tier    int
	kind    uint8
}

// Bytes returns the clipped buffer view for this lease, or nil after Release.
func (l SlabLease) Bytes() []byte {
	return l.buf
}

// IsOffHeap reports whether this lease is backed by an OffHeapSlab slot or an
// MmapBackend spill region rather than a Go-heap fallback or empty lease.
func (l SlabLease) IsOffHeap() bool {
	return l.kind == leaseKindSlab || l.kind == leaseKindSpill
}

// IsSpill reports whether this lease is backed by an MmapBackend spill region.
func (l SlabLease) IsSpill() bool {
	return l.kind == leaseKindSpill
}

// Release returns the underlying buffer to its owning tier, unmaps an
// oversized spill region, or uncharges a Go-heap fallback. Calling Release
// more than once on the same SlabLease is a safe no-op.
func (l *SlabLease) Release() {
	switch l.kind {
	case leaseKindNone:
		return
	case leaseKindSlab:
		if l.parent != nil && l.tier >= 0 && l.tier < len(l.parent.tiers) {
			_ = l.parent.tiers[l.tier].slab.Free(l.handle)
		}
	case leaseKindSpill:
		if l.region != nil {
			_ = l.region.Close()
		}
	case leaseKindHeap:
		if l.parent != nil && cap(l.buf) > 0 {
			RecordFree(l.parent.tag, l.trackID, uint64(cap(l.buf)))
		}
	}
	*l = SlabLease{}
}

// TieredSlab manages sorted size-classed OffHeapSlab tiers with automatic
// MmapBackend spill for oversized requests and a safe Go-heap fallback when
// slabs or mmap are exhausted or unavailable.
//
// All active slabs, spills, and heap fallbacks are charged to tag via memlife
// counters.
type TieredSlab struct {
	tag    Tag
	tiers  []slabTierEntry
	spill  Backend
	closed atomic.Bool
}

// NewTieredSlab allocates the configured size-classed off-heap slabs charged
// to tag. Tiers may be passed in any order and are sorted by Size ascending.
// When threadSafe is true, slab operations are safe for concurrent use.
func NewTieredSlab(tag Tag, tiers []SlabTier, threadSafe bool) (*TieredSlab, error) {
	if !validTag(tag) {
		return nil, ErrInvalidSize
	}
	sorted := make([]SlabTier, len(tiers))
	copy(sorted, tiers)
	slices.SortFunc(sorted, func(a, b SlabTier) int {
		return cmp.Compare(a.Size, b.Size)
	})

	entries := make([]slabTierEntry, 0, len(sorted))
	closeCreated := func() {
		for _, e := range entries {
			_ = e.slab.Close()
		}
	}
	for _, cfg := range sorted {
		if cfg.Size <= 0 || cfg.Capacity <= 0 {
			closeCreated()
			return nil, ErrInvalidSize
		}
		slab, err := NewOffHeapSlab(tag, cfg.Size, cfg.Capacity, threadSafe)
		if err != nil {
			closeCreated()
			return nil, err
		}
		entries = append(entries, slabTierEntry{
			slotSize: slab.SlotSize(),
			slab:     slab,
		})
	}
	return &TieredSlab{
		tag:   tag,
		tiers: entries,
		spill: NewMmapBackend(),
	}, nil
}

// Tag returns the memlife Tag charged for all allocations made by s.
func (s *TieredSlab) Tag() Tag {
	if s == nil {
		return NumTags
	}
	return s.tag
}

// TierCount returns the number of configured OffHeapSlab tiers.
func (s *TieredSlab) TierCount() int {
	if s == nil {
		return 0
	}
	return len(s.tiers)
}

// TierStats returns the aligned slot size, total slot capacity, and currently
// leased slot count for tier index i.
func (s *TieredSlab) TierStats(i int) (slotSize, capacity, live int, ok bool) {
	if s == nil || i < 0 || i >= len(s.tiers) {
		return 0, 0, 0, false
	}
	slab := s.tiers[i].slab
	return slab.SlotSize(), slab.Capacity(), slab.LiveSlots(), true
}

// Acquire returns a SlabLease whose clipped slice has length size.
//
// Allocation order:
//  1. Smallest configured OffHeapSlab tier with slotSize >= size (0 allocs).
//  2. Larger OffHeapSlab tier if the exact-fit tier is exhausted (0 allocs).
//  3. Anonymous MmapBackend spill for oversized requests.
//  4. Tracked Go-heap fallback if slabs or mmap are exhausted or unavailable.
//
// Requests with size <= 0 return an empty zero-allocation SlabLease.
func (s *TieredSlab) Acquire(size int) SlabLease {
	if s == nil || size <= 0 {
		return SlabLease{}
	}
	if !s.closed.Load() {
		matched := false
		for i := range s.tiers {
			if size <= s.tiers[i].slotSize {
				matched = true
				if h, slot, ok := s.tiers[i].slab.Alloc(); ok {
					return SlabLease{
						parent: s,
						buf:    slot[:size:size],
						handle: h,
						tier:   i,
						kind:   leaseKindSlab,
					}
				}
			}
		}
		if !matched && s.spill != nil {
			if reg, err := s.spill.Alloc(size, s.tag); err == nil {
				if b, berr := reg.Bytes(); berr == nil {
					return SlabLease{
						parent: s,
						region: reg,
						buf:    b[:size:size],
						kind:   leaseKindSpill,
					}
				}
				_ = reg.Close()
			}
		}
	}
	buf := make([]byte, size)
	trackID := RecordAlloc(s.tag, uint64(cap(buf)))
	return SlabLease{
		parent:  s,
		buf:     buf[:size:size],
		trackID: trackID,
		kind:    leaseKindHeap,
	}
}

// AcquireTier attempts to reserve a slot strictly from tier index tier without
// overflowing to larger tiers, spilling to mmap, or allocating on the Go heap.
// Returns a zero SlabLease and false if the slab is closed, tier is out of
// range, size <= 0 or exceeds the tier's slot size, or the tier is exhausted.
// Warm calls perform zero heap allocations.
func (s *TieredSlab) AcquireTier(tier, size int) (SlabLease, bool) {
	if s == nil || size <= 0 || tier < 0 || tier >= len(s.tiers) || s.closed.Load() {
		return SlabLease{}, false
	}
	entry := s.tiers[tier]
	if size > entry.slotSize {
		return SlabLease{}, false
	}
	h, slot, ok := entry.slab.Alloc()
	if !ok {
		return SlabLease{}, false
	}
	return SlabLease{
		parent: s,
		buf:    slot[:size:size],
		handle: h,
		tier:   tier,
		kind:   leaseKindSlab,
	}, true
}

// Close closes the spill backend and all underlying OffHeapSlab tiers.
// Idempotent; returns the first error encountered.
func (s *TieredSlab) Close() error {
	if s == nil {
		return nil
	}
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	var firstErr error
	if s.spill != nil {
		if err := s.spill.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for i := range s.tiers {
		if err := s.tiers[i].slab.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
