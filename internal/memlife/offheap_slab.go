package memlife

import (
	"math"
	"sync"

	"github.com/thesyncim/vibedb/internal/bufpoison"
)

// SlabHandle identifies a live slot within an OffHeapSlab.
// The lower 32 bits store the slot index and the upper 32 bits store a
// monotonic non-zero generation counter. Zero is always invalid.
type SlabHandle uint64

func makeSlabHandle(idx, gen uint32) SlabHandle {
	return SlabHandle(gen)<<32 | SlabHandle(idx)
}

func splitSlabHandle(h SlabHandle) (idx, gen uint32) {
	return uint32(h), uint32(h >> 32)
}

// OffHeapSlab is a fixed-slot allocator backed by a single anonymous mmap
// byte block (with Go heap fallback on non-Unix platforms).
//
// When threadSafe is false, the slab operates without mutex overhead for
// single-owner per-core reactor loops. When threadSafe is true, all slot
// operations and Close are serialized by an internal mutex.
type OffHeapSlab struct {
	mu         sync.Mutex
	tag        Tag
	slotSize   int
	capacity   int
	threadSafe bool
	closed     bool
	data       []byte
	trackID    uint64
	free       []uint32
	gens       []uint32
	live       int
}

// NewOffHeapSlab allocates a fixed-slot slab charged to tag. slotSize is
// rounded up to 8-byte alignment.
func NewOffHeapSlab(tag Tag, slotSize, capacity int, threadSafe bool) (*OffHeapSlab, error) {
	if !validTag(tag) || slotSize <= 0 || capacity <= 0 || uint64(capacity) > math.MaxUint32 {
		return nil, ErrInvalidSize
	}
	if slotSize > math.MaxInt-7 {
		return nil, ErrInvalidSize
	}
	aligned := (slotSize + 7) &^ 7
	if aligned > math.MaxInt/capacity {
		return nil, ErrInvalidSize
	}
	total := aligned * capacity
	data, err := mmapAlloc(tag, total)
	if err != nil {
		return nil, err
	}
	var trackID uint64
	if cap(data) > 0 && DebugTrackingEnabled() {
		trackID = TrackDebugAlloc(tag, uint64(cap(data)))
	}
	free := make([]uint32, capacity)
	gens := make([]uint32, capacity)
	for i := range capacity {
		free[i] = uint32(capacity - 1 - i)
		gens[i] = 1
	}
	return &OffHeapSlab{
		tag:        tag,
		slotSize:   aligned,
		capacity:   capacity,
		threadSafe: threadSafe,
		data:       data,
		trackID:    trackID,
		free:       free,
		gens:       gens,
	}, nil
}

// Alloc reserves a free slot and returns its handle and bounded mutable view.
// Warm calls perform zero heap allocations.
func (s *OffHeapSlab) Alloc() (SlabHandle, []byte, bool) {
	if s == nil {
		return 0, nil, false
	}
	if s.threadSafe {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	n := len(s.free)
	if s.closed || n == 0 {
		return 0, nil, false
	}
	idx := s.free[n-1]
	s.free = s.free[:n-1]
	gen := s.gens[idx]
	start := int(idx) * s.slotSize
	end := start + s.slotSize
	s.live++
	return makeSlabHandle(idx, gen), s.data[start:end:end], true
}

// Bytes returns the slot slice for h if the slab is open and h matches the
// slot's current generation.
func (s *OffHeapSlab) Bytes(h SlabHandle) ([]byte, bool) {
	if s == nil {
		return nil, false
	}
	if s.threadSafe {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	idx, gen := splitSlabHandle(h)
	if s.closed || gen == 0 || uint64(idx) >= uint64(s.capacity) || s.gens[idx] != gen {
		return nil, false
	}
	start := int(idx) * s.slotSize
	end := start + s.slotSize
	return s.data[start:end:end], true
}

// Free returns the slot identified by h to the slab, poisoning its bytes in
// race/bufpoison builds and advancing its generation (skipping 0 on wrap).
func (s *OffHeapSlab) Free(h SlabHandle) error {
	if s == nil {
		return ErrClosed
	}
	if s.threadSafe {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	if s.closed {
		return ErrClosed
	}
	idx, gen := splitSlabHandle(h)
	if gen == 0 || uint64(idx) >= uint64(s.capacity) || s.gens[idx] != gen {
		RecordDoubleFree(s.tag)
		return ErrDoubleFree
	}
	start := int(idx) * s.slotSize
	end := start + s.slotSize
	bufpoison.Fill(s.data[start:end:end])
	nextGen := gen + 1
	if nextGen == 0 {
		nextGen = 1
	}
	s.gens[idx] = nextGen
	s.free = append(s.free, idx)
	s.live--
	return nil
}

// LiveSlots returns the number of currently allocated slots.
func (s *OffHeapSlab) LiveSlots() int {
	if s == nil {
		return 0
	}
	if s.threadSafe {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	if s.closed {
		return 0
	}
	return s.live
}

// CapBytes returns the backing mapping capacity in bytes, or 0 if closed.
func (s *OffHeapSlab) CapBytes() int {
	if s == nil {
		return 0
	}
	if s.threadSafe {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	if s.closed {
		return 0
	}
	return cap(s.data)
}

// SlotSize returns the aligned byte size of each slot.
func (s *OffHeapSlab) SlotSize() int {
	if s == nil {
		return 0
	}
	return s.slotSize
}

// Capacity returns the total slot count configured for the slab.
func (s *OffHeapSlab) Capacity() int {
	if s == nil {
		return 0
	}
	return s.capacity
}

// Close releases the backing block and uncharges LiveBytes. It is idempotent.
func (s *OffHeapSlab) Close() error {
	if s == nil {
		return nil
	}
	if s.threadSafe {
		s.mu.Lock()
	}
	if s.closed {
		if s.threadSafe {
			s.mu.Unlock()
		}
		return nil
	}
	if err := mmapRelease(s.tag, s.data); err != nil {
		if s.threadSafe {
			s.mu.Unlock()
		}
		return err
	}
	id := s.trackID
	tag := s.tag
	s.closed = true
	s.data = nil
	s.trackID = 0
	s.free = nil
	s.gens = nil
	s.live = 0
	if s.threadSafe {
		s.mu.Unlock()
	}
	if id != 0 {
		TrackDebugFree(tag, id)
	}
	return nil
}
