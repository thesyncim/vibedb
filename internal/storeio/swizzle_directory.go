package storeio

import (
	"errors"
	"sync"
	"sync/atomic"
)

const (
	swizzleFree uint32 = iota
	swizzleHot
	swizzleCooling
)

var (
	// ErrSwizzleBudgetPinned indicates every resident slot is pinned and
	// synchronous clock cooling cannot reclaim enough bytes to admit the entry.
	ErrSwizzleBudgetPinned = errors.New("storeio: swizzle directory full of pinned entries")
	// ErrSwizzleInvalidHandle indicates an out-of-bounds, empty, or stale handle.
	ErrSwizzleInvalidHandle = errors.New("storeio: invalid or stale swizzle handle")
)

// SwizzleHandle is a compact 8-byte value handle addressing one slot in a
// SwizzleDir without hash lookups on the hot path. The generation counter
// catches stale handles safely after eviction and slot reuse.
type SwizzleHandle struct {
	Slot uint32
	Gen  uint32
}

// IsZero reports whether h is the uninitialized zero handle.
func (h SwizzleHandle) IsZero() bool { return h.Gen == 0 }

type swizzleSlot[T any] struct {
	ptr    atomic.Pointer[T]
	gen    atomic.Uint32
	state  atomic.Uint32
	pins   atomic.Int32
	bytes  uint64
	pageID uint64
}

// SwizzleDirStats reports point-in-time residency and clock-cooling metrics.
type SwizzleDirStats struct {
	Capacity      int
	Resident      int
	Hot           int
	Cooling       int
	ResidentBytes uint64
	MaxBytes      uint64
	Evictions     uint64
	Coolings      uint64
}

// SwizzleDir is a LeanStore-style direct typed node pointer directory indexed by
// compact (slot, generation) handles with deterministic synchronous 2-state
// Hot -> Cooling -> Evicted clock-hand eviction.
//
// Invariants:
//   - Zero hash lookup on hot hit (direct slice index + generation check).
//   - Zero background goroutines: cooling and eviction run synchronously on
//     Install when resident bytes exceed maxBytes.
//   - Zero unsafe: Go's GC keeps any concurrently read *T valid while Lookup
//     double-checks the generation counter to reject stale handles.
//   - Lookup is wait-free and 0 B/op, 0 allocs/op warm.
type SwizzleDir[T any] struct {
	slots         []swizzleSlot[T]
	mu            sync.Mutex
	freeList      []uint32
	clockHand     int
	resident      int
	residentBytes uint64
	maxBytes      uint64
	evictions     uint64
	coolings      uint64
	onEvict       func(pageID uint64, node *T)
}

// NewSwizzleDir creates a SwizzleDir with a fixed slot table of size capacity
// and a soft resident byte ceiling maxBytes. onEvict (optional) is invoked
// synchronously whenever a cooled entry is evicted.
func NewSwizzleDir[T any](capacity int, maxBytes uint64, onEvict func(pageID uint64, node *T)) *SwizzleDir[T] {
	if capacity <= 0 {
		capacity = 1
	}
	free := make([]uint32, capacity)
	for i := range capacity {
		// Pop from tail so slot 0 is allocated first.
		free[i] = uint32(capacity - 1 - i)
	}
	return &SwizzleDir[T]{
		slots:    make([]swizzleSlot[T], capacity),
		freeList: free,
		maxBytes: maxBytes,
		onEvict:  onEvict,
	}
}

// Lookup resolves h directly to its swizzled node pointer without hashing or
// locking. Promotes Cooling entries back to Hot on access (second-chance clock).
// Returns (nil, false) for zero, out-of-range, evicted, or stale handles.
// Allocates 0 B/op, 0 allocs/op warm.
func (d *SwizzleDir[T]) Lookup(h SwizzleHandle) (*T, bool) {
	if h.Gen == 0 || int(h.Slot) >= len(d.slots) {
		return nil, false
	}
	s := &d.slots[h.Slot]
	if s.gen.Load() != h.Gen {
		return nil, false
	}
	p := s.ptr.Load()
	if p == nil || s.gen.Load() != h.Gen {
		return nil, false
	}
	if s.state.Load() == swizzleCooling {
		s.state.Store(swizzleHot)
	}
	return p, true
}

// Pin increments the pin count for h and returns its node pointer, preventing
// the clock hand from evicting it until a matching Unpin.
func (d *SwizzleDir[T]) Pin(h SwizzleHandle) (*T, bool) {
	if h.Gen == 0 || int(h.Slot) >= len(d.slots) {
		return nil, false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	s := &d.slots[h.Slot]
	if s.gen.Load() != h.Gen || s.state.Load() == swizzleFree {
		return nil, false
	}
	p := s.ptr.Load()
	if p == nil {
		return nil, false
	}
	s.pins.Add(1)
	s.state.Store(swizzleHot)
	return p, true
}

// Unpin decrements the pin count for h. Safe to call with stale handles (no-op).
func (d *SwizzleDir[T]) Unpin(h SwizzleHandle) {
	if h.Gen == 0 || int(h.Slot) >= len(d.slots) {
		return
	}
	d.mu.Lock()
	s := &d.slots[h.Slot]
	if s.gen.Load() == h.Gen && s.pins.Load() > 0 {
		s.pins.Add(-1)
	}
	d.mu.Unlock()
}

// Install inserts node with accounting size nodeBytes into the directory,
// synchronously advancing the Hot -> Cooling -> Evicted clock hand as needed
// to satisfy maxBytes and acquire a free slot. Returns ErrSwizzleBudgetPinned
// if insufficient unpinned bytes/slots can be reclaimed.
func (d *SwizzleDir[T]) Install(pageID uint64, node *T, nodeBytes uint64) (SwizzleHandle, error) {
	if node == nil {
		return SwizzleHandle{}, ErrSwizzleInvalidHandle
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.maxBytes > 0 && d.residentBytes+nodeBytes > d.maxBytes {
		if !d.evictClockLocked(nodeBytes, false) {
			return SwizzleHandle{}, ErrSwizzleBudgetPinned
		}
	}
	if len(d.freeList) == 0 {
		if !d.evictClockLocked(0, true) {
			return SwizzleHandle{}, ErrSwizzleBudgetPinned
		}
	}

	idx := d.freeList[len(d.freeList)-1]
	d.freeList = d.freeList[:len(d.freeList)-1]
	s := &d.slots[idx]

	nextGen := s.gen.Load() + 1
	if nextGen == 0 {
		nextGen = 1
	}
	s.ptr.Store(nil)
	s.gen.Store(nextGen)
	s.bytes = nodeBytes
	s.pageID = pageID
	s.pins.Store(0)
	s.state.Store(swizzleHot)
	s.ptr.Store(node)
	d.resident++
	d.residentBytes += nodeBytes
	return SwizzleHandle{Slot: idx, Gen: nextGen}, nil
}

// Evict explicitly removes h if it is currently valid and unpinned.
// Returns (node, true) if evicted, or (nil, false) if stale or pinned.
func (d *SwizzleDir[T]) Evict(h SwizzleHandle) (*T, bool) {
	if h.Gen == 0 || int(h.Slot) >= len(d.slots) {
		return nil, false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	s := &d.slots[h.Slot]
	if s.gen.Load() != h.Gen || s.state.Load() == swizzleFree || s.pins.Load() > 0 {
		return nil, false
	}
	return d.evictSlotLocked(h.Slot, true), true
}

func (d *SwizzleDir[T]) evictSlotLocked(idx uint32, notify bool) *T {
	s := &d.slots[idx]
	p := s.ptr.Load()
	pageID := s.pageID
	nextGen := s.gen.Load() + 1
	if nextGen == 0 {
		nextGen = 1
	}
	// Bump generation before clearing pointer so concurrent lookups fail closed.
	s.gen.Store(nextGen)
	s.ptr.Store(nil)
	s.state.Store(swizzleFree)
	s.pins.Store(0)
	d.residentBytes -= s.bytes
	s.bytes = 0
	s.pageID = 0
	d.resident--
	d.evictions++
	d.freeList = append(d.freeList, idx)
	if notify && d.onEvict != nil && p != nil {
		d.onEvict(pageID, p)
	}
	return p
}

// evictClockLocked sweeps up to 2 full passes (Hot -> Cooling -> Evicted) until
// either needSlot is satisfied (at least 1 free slot) or residentBytes + addBytes <= maxBytes.
func (d *SwizzleDir[T]) evictClockLocked(addBytes uint64, needSlot bool) bool {
	n := len(d.slots)
	maxSteps := n * 2
	for range maxSteps {
		if needSlot && len(d.freeList) > 0 {
			return true
		}
		if !needSlot && (d.maxBytes == 0 || d.residentBytes+addBytes <= d.maxBytes) {
			return true
		}
		idx := d.clockHand
		d.clockHand++
		if d.clockHand >= n {
			d.clockHand = 0
		}
		s := &d.slots[idx]
		st := s.state.Load()
		if st == swizzleFree || s.pins.Load() > 0 {
			continue
		}
		if st == swizzleHot {
			s.state.Store(swizzleCooling)
			d.coolings++
			continue
		}
		d.evictSlotLocked(uint32(idx), true)
	}
	if needSlot {
		return len(d.freeList) > 0
	}
	return d.maxBytes == 0 || d.residentBytes+addBytes <= d.maxBytes
}

// Stats returns a consistent snapshot of residency and cooling counters.
func (d *SwizzleDir[T]) Stats() SwizzleDirStats {
	d.mu.Lock()
	defer d.mu.Unlock()
	var st SwizzleDirStats
	st.Capacity = len(d.slots)
	st.Resident = d.resident
	st.ResidentBytes = d.residentBytes
	st.MaxBytes = d.maxBytes
	st.Evictions = d.evictions
	st.Coolings = d.coolings
	for i := range d.slots {
		switch d.slots[i].state.Load() {
		case swizzleHot:
			st.Hot++
		case swizzleCooling:
			st.Cooling++
		}
	}
	return st
}
