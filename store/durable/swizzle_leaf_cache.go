package durable

import (
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// swizzlePageTombstone marks a deleted slot in swizzlePageTable. Live
// SwizzleHandles always have Gen != 0, so Slot=1, Gen=0 can never collide with
// any live handle while preserving the full uint64 pageID domain (including 0
// and math.MaxUint64).
const swizzlePageTombstone = uint64(1) << 32

func packSwizzleHandle(h storeio.SwizzleHandle) uint64 {
	return (uint64(h.Slot) << 32) | uint64(h.Gen)
}

func unpackSwizzleHandle(v uint64) storeio.SwizzleHandle {
	return storeio.SwizzleHandle{
		Slot: uint32(v >> 32),
		Gen:  uint32(v),
	}
}

func swizzleHashPageID(k uint64) uint64 {
	k ^= k >> 30
	k *= 0xbf58476d1ce4e5b9
	k ^= k >> 27
	k *= 0x94d049bb133111eb
	k ^= k >> 31
	return k
}

type swizzlePageSlot struct {
	key    atomic.Uint64
	handle atomic.Uint64 // 0=empty, swizzlePageTombstone=deleted, low32!=0=live
}

// swizzlePageTable is an open-addressed, pointer-free (noscan) uint64 ->
// SwizzleHandle directory. Writers hold SwizzleLeafCache.mu and bracket
// mutations with seq odd/even transitions; readers issue pure atomic loads with
// zero locks, zero atomic RMWs, and zero allocations.
type swizzlePageTable struct {
	slots []swizzlePageSlot
	mask  uint64
	live  int
	used  int
}

func newSwizzlePageTable(capHint int) *swizzlePageTable {
	sz := 16
	need := capHint * 2
	for sz < need {
		sz <<= 1
	}
	return &swizzlePageTable{
		slots: make([]swizzlePageSlot, sz),
		mask:  uint64(sz - 1),
	}
}

func (t *swizzlePageTable) get(pageID uint64) (storeio.SwizzleHandle, bool) {
	if t == nil || len(t.slots) == 0 {
		return storeio.SwizzleHandle{}, false
	}
	slots := t.slots
	mask := t.mask
	idx := swizzleHashPageID(pageID) & mask
	for range len(slots) {
		s := &slots[idx]
		h := s.handle.Load()
		if h == 0 {
			return storeio.SwizzleHandle{}, false
		}
		if uint32(h) != 0 && s.key.Load() == pageID {
			return unpackSwizzleHandle(h), true
		}
		idx = (idx + 1) & mask
	}
	return storeio.SwizzleHandle{}, false
}

func (t *swizzlePageTable) rehash(newCap int, pageID, packed uint64) *swizzlePageTable {
	nt := &swizzlePageTable{
		slots: make([]swizzlePageSlot, newCap),
		mask:  uint64(newCap - 1),
	}
	for i := range t.slots {
		hv := t.slots[i].handle.Load()
		if uint32(hv) == 0 {
			continue
		}
		nt.insertFresh(t.slots[i].key.Load(), hv)
	}
	nt.insertFresh(pageID, packed)
	return nt
}

func (t *swizzlePageTable) put(pageID uint64, h storeio.SwizzleHandle) *swizzlePageTable {
	packed := packSwizzleHandle(h)
	if (t.used+1)*10 >= len(t.slots)*7 {
		newCap := len(t.slots) * 2
		if t.live*4 < len(t.slots) {
			newCap = len(t.slots)
		}
		return t.rehash(newCap, pageID, packed)
	}
	idx := swizzleHashPageID(pageID) & t.mask
	firstTomb := -1
	for range len(t.slots) {
		s := &t.slots[idx]
		hv := s.handle.Load()
		if hv == 0 {
			target := int(idx)
			if firstTomb >= 0 {
				target = firstTomb
			} else {
				t.used++
			}
			t.slots[target].key.Store(pageID)
			t.slots[target].handle.Store(packed)
			t.live++
			return t
		}
		if hv == swizzlePageTombstone {
			if firstTomb < 0 {
				firstTomb = int(idx)
			}
		} else if s.key.Load() == pageID {
			s.handle.Store(packed)
			return t
		}
		idx = (idx + 1) & t.mask
	}
	return t.rehash(len(t.slots)*2, pageID, packed)
}

func (t *swizzlePageTable) insertFresh(pageID, packed uint64) {
	idx := swizzleHashPageID(pageID) & t.mask
	for {
		s := &t.slots[idx]
		if s.handle.Load() == 0 {
			s.key.Store(pageID)
			s.handle.Store(packed)
			t.live++
			t.used++
			return
		}
		idx = (idx + 1) & t.mask
	}
}

func (t *swizzlePageTable) delete(pageID uint64) bool {
	if t == nil || t.live == 0 {
		return false
	}
	idx := swizzleHashPageID(pageID) & t.mask
	for range len(t.slots) {
		s := &t.slots[idx]
		hv := s.handle.Load()
		if hv == 0 {
			return false
		}
		if uint32(hv) != 0 && s.key.Load() == pageID {
			s.handle.Store(swizzlePageTombstone)
			t.live--
			return true
		}
		idx = (idx + 1) & t.mask
	}
	return false
}

// SwizzleLeafCache wraps storeio.SwizzleDir[T] to cache hot decoded VRS1 or
// primary-leaf blocks behind compact 8-byte (slot, generation) handles with
// deterministic synchronous clock-cooling eviction and a hard byte budget.
//
// Hot-path lookups (LookupHandle, PinHandle, UnpinHandle) bypass Go maps and
// locks entirely via direct slice indexing + atomic generation validation at
// 0 B/op, 0 allocs/op warm. LookupByPageID uses a lock-free, cache-line-padded
// atomic open-addressed table so 16+ concurrent readers perform zero atomic
// RMWs and zero cache-line bouncing.
//
// Zero background goroutines, zero unsafe, zero mutable string keys.
type SwizzleLeafCache[T any] struct {
	dir *storeio.SwizzleDir[T]

	_         [128]byte
	seq       atomic.Uint64
	pageIndex atomic.Pointer[swizzlePageTable]
	_         [112]byte

	mu      sync.Mutex // serializes Install / EvictHandle writers only
	onEvict func(pageID uint64, val *T)
}

// NewSwizzleLeafCache constructs a typed swizzle cache holding up to capacity
// slots and maxBytes resident bytes. onEvict (optional) runs synchronously
// whenever clock cooling evicts an unpinned entry.
func NewSwizzleLeafCache[T any](capacity int, maxBytes uint64, onEvict func(pageID uint64, val *T)) *SwizzleLeafCache[T] {
	if capacity <= 0 {
		capacity = 1
	}
	c := &SwizzleLeafCache[T]{
		onEvict: onEvict,
	}
	c.pageIndex.Store(newSwizzlePageTable(capacity))
	// Note: dir.Install/dir.Evict are called while c.mu is held, so mutating
	// pageIndex here never acquires c.mu recursively or inverts lock ordering.
	c.dir = storeio.NewSwizzleDir[T](capacity, maxBytes, func(pageID uint64, node *T) {
		tbl := c.pageIndex.Load()
		if cur, ok := tbl.get(pageID); ok {
			// A pinned entry replaced by a newer Install may be evicted later by
			// clock cooling. Skip deleting pageIndex if it now points to a
			// different live node so the replacement stays discoverable.
			if p, live := c.dir.Lookup(cur); !live || p == node {
				c.seq.Add(1)
				tbl.delete(pageID)
				c.seq.Add(1)
			}
		}
		if c.onEvict != nil {
			c.onEvict(pageID, node)
		}
	})
	return c
}

// LookupHandle resolves a swizzled handle directly to *T with zero hashing,
// zero locking, and 0 B/op, 0 allocs/op warm. Returns (nil, false) for zero,
// out-of-range, evicted, or stale generation handles.
func (c *SwizzleLeafCache[T]) LookupHandle(h storeio.SwizzleHandle) (*T, bool) {
	if c == nil {
		return nil, false
	}
	return c.dir.Lookup(h)
}

// PinHandle resolves h and increments its pin count so synchronous clock
// cooling cannot evict it until UnpinHandle is called.
func (c *SwizzleLeafCache[T]) PinHandle(h storeio.SwizzleHandle) (*T, bool) {
	if c == nil {
		return nil, false
	}
	return c.dir.Pin(h)
}

// UnpinHandle decrements h's pin count (no-op for stale/zero handles).
func (c *SwizzleLeafCache[T]) UnpinHandle(h storeio.SwizzleHandle) {
	if c == nil {
		return
	}
	c.dir.Unpin(h)
}

// LookupByPageID performs a cold-path lookup by pageID and returns the swizzled
// handle so callers can cache it for future lock-free LookupHandle hits.
// Readers issue pure atomic loads with zero RMWs and 0 B/op, 0 allocs/op warm.
func (c *SwizzleLeafCache[T]) LookupByPageID(pageID uint64) (*T, storeio.SwizzleHandle, bool) {
	if c == nil {
		return nil, storeio.SwizzleHandle{}, false
	}
	var h storeio.SwizzleHandle
	var ok bool
	for {
		s1 := c.seq.Load()
		if s1&1 != 0 {
			runtime.Gosched()
			continue
		}
		tbl := c.pageIndex.Load()
		h, ok = tbl.get(pageID)
		if c.seq.Load() == s1 {
			break
		}
	}
	if !ok {
		return nil, storeio.SwizzleHandle{}, false
	}
	p, live := c.dir.Lookup(h)
	if !live {
		return nil, storeio.SwizzleHandle{}, false
	}
	return p, h, true
}

// Install admits node for pageID under byte budget accounting, replacing any
// existing entry for pageID and running synchronous clock-cooling eviction when
// capacity or maxBytes would be exceeded.
func (c *SwizzleLeafCache[T]) Install(pageID uint64, node *T, nodeBytes uint64) (storeio.SwizzleHandle, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if prev, exists := c.pageIndex.Load().get(pageID); exists {
		// dir.Evict removes pageID via onEvict when prev is unpinned; only
		// delete manually when prev was pinned and stayed resident.
		if _, evicted := c.dir.Evict(prev); !evicted {
			c.seq.Add(1)
			c.pageIndex.Load().delete(pageID)
			c.seq.Add(1)
		}
	}
	h, err := c.dir.Install(pageID, node, nodeBytes)
	if err != nil {
		return storeio.SwizzleHandle{}, err
	}
	c.seq.Add(1)
	tbl := c.pageIndex.Load()
	if next := tbl.put(pageID, h); next != tbl {
		c.pageIndex.Store(next)
	}
	c.seq.Add(1)
	return h, nil
}

// EvictHandle explicitly evicts h and clears its pageID mapping in O(1) via
// the directory's synchronous onEvict callback.
func (c *SwizzleLeafCache[T]) EvictHandle(h storeio.SwizzleHandle) (*T, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dir.Evict(h)
}

// Stats returns point-in-time residency, cooling, and eviction telemetry.
func (c *SwizzleLeafCache[T]) Stats() storeio.SwizzleDirStats {
	if c == nil {
		return storeio.SwizzleDirStats{}
	}
	return c.dir.Stats()
}
