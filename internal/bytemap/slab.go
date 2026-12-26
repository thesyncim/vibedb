package bytemap

import (
	"math"

	"github.com/thesyncim/vibedb/internal/memlife"
)

// OrderedSlab stores an ordered sequence of byte slices in a single contiguous
// arena indexed by parallel uint32 offset and length arrays, eliminating []string
// headers and GC pointer scanning. Not safe for concurrent use.
type OrderedSlab struct {
	arena    []byte
	arenaReg *memlife.Region
	backend  memlife.Backend
	offs     []uint32
	lens     []uint32
}

// NewOrderedSlab returns an OrderedSlab pre-allocated for countHint items and
// byteHint total bytes.
func NewOrderedSlab(countHint, byteHint int) *OrderedSlab {
	s := &OrderedSlab{}
	if countHint > 0 {
		s.offs = make([]uint32, 0, countHint)
		s.lens = make([]uint32, 0, countHint)
	}
	if byteHint > 0 {
		s.arena = make([]byte, 0, byteHint)
	}
	return s
}

// NewOrderedSlabWithBackend returns an OrderedSlab whose byte arena is allocated
// through backend (charged to memlife.TagByteMap) and released by Close.
func NewOrderedSlabWithBackend(countHint, byteHint int, b memlife.Backend) *OrderedSlab {
	s := &OrderedSlab{backend: b}
	if countHint > 0 {
		s.offs = make([]uint32, 0, countHint)
		s.lens = make([]uint32, 0, countHint)
	}
	if byteHint > 0 {
		s.arena, s.arenaReg = allocArenaSlice(b, byteHint)
	}
	return s
}

// Append copies b into the slab and records its offset and length.
// Panics with ErrArenaOverflow if total bytes would exceed uint32 range.
func (s *OrderedSlab) Append(b []byte) {
	if uint64(len(s.arena))+uint64(len(b)) > math.MaxUint32 {
		panic(ErrArenaOverflow)
	}
	if s.backend != nil && len(s.arena)+len(b) > cap(s.arena) {
		s.arena, s.arenaReg = growArenaSlice(s.backend, s.arena, s.arenaReg, len(b))
	}
	off := uint32(len(s.arena))
	s.arena = append(s.arena, b...)
	s.offs = append(s.offs, off)
	s.lens = append(s.lens, uint32(len(b)))
}

// Get returns a read-only, capacity-capped view of element i.
// Slices remain valid until a subsequent Truncate, Reset, or reallocating Append.
func (s *OrderedSlab) Get(i int) []byte {
	off := s.offs[i]
	end := off + s.lens[i]
	return s.arena[off:end:end]
}

// Len returns the number of elements stored in the slab.
func (s *OrderedSlab) Len() int { return len(s.offs) }

// Bytes returns the total number of payload bytes currently stored.
func (s *OrderedSlab) Bytes() int { return len(s.arena) }

// Truncate rolls the slab back to its first n elements (for savepoint rollback)
// while retaining backing capacity for zero-alloc reuse.
func (s *OrderedSlab) Truncate(n int) {
	if n < 0 || n > len(s.offs) {
		panic("bytemap: OrderedSlab.Truncate index out of range")
	}
	if n == len(s.offs) {
		return
	}
	if n == 0 {
		s.Reset()
		return
	}
	s.arena = s.arena[:s.offs[n]]
	s.offs = s.offs[:n]
	s.lens = s.lens[:n]
}

// Reset clears all elements in O(1) while retaining backing arrays for reuse.
func (s *OrderedSlab) Reset() {
	s.arena = s.arena[:0]
	s.offs = s.offs[:0]
	s.lens = s.lens[:0]
}

// Close releases any backend-managed arena region and detaches all backing
// arrays immediately. Safe to call multiple times.
func (s *OrderedSlab) Close() error {
	var err error
	if s.arenaReg != nil {
		err = s.arenaReg.Close()
		s.arenaReg = nil
	}
	s.arena = nil
	s.offs = nil
	s.lens = nil
	return err
}
