package durable

import (
	"sync"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// SwizzleLeafCache wraps storeio.SwizzleDir[T] to cache hot decoded VRS1 or
// primary-leaf blocks behind compact 8-byte (slot, generation) handles with
// deterministic synchronous clock-cooling eviction and a hard byte budget.
//
// Hot-path lookups (LookupHandle, PinHandle, UnpinHandle) bypass Go maps and
// locks entirely via direct slice indexing + atomic generation validation at
// 0 B/op, 0 allocs/op warm. pageToHandle is touched only on cold miss, Install,
// or explicit EvictHandle.
//
// Zero background goroutines, zero unsafe, zero mutable string keys.
type SwizzleLeafCache[T any] struct {
	dir          *storeio.SwizzleDir[T]
	mu           sync.RWMutex
	pageToHandle map[uint64]storeio.SwizzleHandle
	onEvict      func(pageID uint64, val *T)
}

// NewSwizzleLeafCache constructs a typed swizzle cache holding up to capacity
// slots and maxBytes resident bytes. onEvict (optional) runs synchronously
// whenever clock cooling evicts an unpinned entry.
func NewSwizzleLeafCache[T any](capacity int, maxBytes uint64, onEvict func(pageID uint64, val *T)) *SwizzleLeafCache[T] {
	if capacity <= 0 {
		capacity = 1
	}
	c := &SwizzleLeafCache[T]{
		pageToHandle: make(map[uint64]storeio.SwizzleHandle, capacity),
		onEvict:      onEvict,
	}
	// Note: dir.Install is called while c.mu is held, so removing pageID here
	// never acquires c.mu recursively or inverts lock ordering.
	c.dir = storeio.NewSwizzleDir[T](capacity, maxBytes, func(pageID uint64, node *T) {
		delete(c.pageToHandle, pageID)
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
func (c *SwizzleLeafCache[T]) LookupByPageID(pageID uint64) (*T, storeio.SwizzleHandle, bool) {
	if c == nil {
		return nil, storeio.SwizzleHandle{}, false
	}
	c.mu.RLock()
	h, ok := c.pageToHandle[pageID]
	c.mu.RUnlock()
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

	if prev, exists := c.pageToHandle[pageID]; exists {
		c.dir.Evict(prev)
		delete(c.pageToHandle, pageID)
	}
	h, err := c.dir.Install(pageID, node, nodeBytes)
	if err != nil {
		return storeio.SwizzleHandle{}, err
	}
	c.pageToHandle[pageID] = h
	return h, nil
}

// EvictHandle explicitly evicts h and clears its pageID mapping if still current.
func (c *SwizzleLeafCache[T]) EvictHandle(h storeio.SwizzleHandle) (*T, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	node, ok := c.dir.Evict(h)
	if !ok {
		return nil, false
	}
	for pid, cur := range c.pageToHandle {
		if cur == h {
			delete(c.pageToHandle, pid)
			break
		}
	}
	return node, true
}

// Stats returns point-in-time residency, cooling, and eviction telemetry.
func (c *SwizzleLeafCache[T]) Stats() storeio.SwizzleDirStats {
	if c == nil {
		return storeio.SwizzleDirStats{}
	}
	return c.dir.Stats()
}
