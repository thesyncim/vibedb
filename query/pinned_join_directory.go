package query

import (
	"sync"
	"sync/atomic"
)

// pinnedDimSlot is one entry inside the immutable open-addressed directory.
type pinnedDimSlot struct {
	key   PinnedDimCacheKey
	table *PinnedDimTable
	seq   uint64
}

// pinnedDimDir is an immutable copy-on-write snapshot of the cache directory.
type pinnedDimDir struct {
	slots []pinnedDimSlot
	mask  uint64
	count int
}

func hashPinnedDimKey(k PinnedDimCacheKey) uint64 {
	x := k.TableID*0x9e3779b97f4a7c15 ^ k.VisibleGen*0xbf58476d1ce4e5b9 ^ k.KeyColMask*0x94d049bb133111eb
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func newPinnedDimDir(capacity int) *pinnedDimDir {
	size := 8
	for size < capacity*2 {
		size <<= 1
	}
	return &pinnedDimDir{
		slots: make([]pinnedDimSlot, size),
		mask:  uint64(size - 1),
	}
}

func (d *pinnedDimDir) get(key PinnedDimCacheKey) *PinnedDimTable {
	if d == nil || d.count == 0 {
		return nil
	}
	idx := hashPinnedDimKey(key) & d.mask
	for {
		s := &d.slots[idx]
		if s.table == nil {
			return nil
		}
		if s.key == key {
			return s.table
		}
		idx = (idx + 1) & d.mask
	}
}

func (d *pinnedDimDir) put(slot pinnedDimSlot) {
	idx := hashPinnedDimKey(slot.key) & d.mask
	for {
		cur := &d.slots[idx]
		if cur.table == nil {
			*cur = slot
			d.count++
			return
		}
		if cur.key == slot.key {
			*cur = slot
			return
		}
		idx = (idx + 1) & d.mask
	}
}

// PinnedDimJoinCache is a lock-free atomic.Pointer generation-stamped cache
// mapping (tableID, visibleGen, keyColMask) -> immutable noscan *PinnedDimTable.
//
// Readers NEVER acquire a mutex and NEVER write to shared cache lines (0 B/0
// allocs, linear multi-core scaling). Writers serialize through mu, publish a
// copy-on-write immutable directory via atomic.Pointer.Store, and invalidate
// mutated tables atomically without blocking in-flight readers.
type PinnedDimJoinCache struct {
	// L0 fast pointer for the dominant single-dimension star-schema hot path.
	hot atomic.Pointer[PinnedDimTable]
	// Immutable O(1) open-addressed directory swapped atomically on mutation.
	dir atomic.Pointer[pinnedDimDir]

	maxEntries int
	mu         sync.Mutex
	seq        uint64
	builds     atomic.Uint64
	evictions  atomic.Uint64
	invals     atomic.Uint64
}

// NewPinnedDimJoinCache creates a PinnedDimJoinCache retaining up to maxEntries
// immutable snapshot-pinned dimension hash tables.
func NewPinnedDimJoinCache(maxEntries int) *PinnedDimJoinCache {
	if maxEntries <= 0 {
		maxEntries = DefaultPinnedDimCacheMaxEntries
	}
	return &PinnedDimJoinCache{
		maxEntries: maxEntries,
	}
}

// Lookup returns the cached immutable *PinnedDimTable for key, or nil on miss.
// Strictly wait-free, zero locks, zero shared writes, 0 B/0 allocs.
func (c *PinnedDimJoinCache) Lookup(key PinnedDimCacheKey) *PinnedDimTable {
	if c == nil {
		return nil
	}
	if hot := c.hot.Load(); hot != nil && hot.key == key {
		return hot
	}
	return c.dir.Load().get(key)
}

// Len returns the current number of cached dimension tables.
func (c *PinnedDimJoinCache) Len() int {
	if c == nil {
		return 0
	}
	d := c.dir.Load()
	if d == nil {
		return 0
	}
	return d.count
}

// BuildCount returns the total number of cold table builds executed through GetOrBuild*.
func (c *PinnedDimJoinCache) BuildCount() uint64 { return c.builds.Load() }

// EvictionCount returns the total number of entries evicted due to maxEntries.
func (c *PinnedDimJoinCache) EvictionCount() uint64 { return c.evictions.Load() }

// InvalidationCount returns the total number of entries removed by Invalidate*.
func (c *PinnedDimJoinCache) InvalidationCount() uint64 { return c.invals.Load() }

// Publish atomically inserts or replaces t in the cache.
func (c *PinnedDimJoinCache) Publish(t *PinnedDimTable) {
	if c == nil || t == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.publishLocked(t)
}

func (c *PinnedDimJoinCache) publishLocked(t *PinnedDimTable) {
	c.seq++
	cur := c.dir.Load()
	replacing := cur != nil && cur.get(t.key) != nil

	targetCount := 1
	if cur != nil {
		targetCount = cur.count
		if !replacing {
			targetCount++
		}
	}
	evictOldest := !replacing && targetCount > c.maxEntries
	if evictOldest {
		targetCount = c.maxEntries
	}

	var oldestIdx = -1
	if evictOldest && cur != nil {
		var minSeq uint64 = ^uint64(0)
		for i := range cur.slots {
			if cur.slots[i].table != nil && cur.slots[i].seq < minSeq {
				minSeq = cur.slots[i].seq
				oldestIdx = i
			}
		}
	}

	next := newPinnedDimDir(targetCount)
	if cur != nil {
		for i := range cur.slots {
			s := cur.slots[i]
			if s.table == nil || i == oldestIdx || s.key == t.key {
				continue
			}
			next.put(s)
		}
	}
	next.put(pinnedDimSlot{key: t.key, table: t, seq: c.seq})
	if oldestIdx >= 0 {
		c.evictions.Add(1)
	}
	// Store dir first, then hot: once Publish returns, both agree and readers
	// hitting hot get the 1-load fast path while directory readers never miss.
	c.dir.Store(next)
	c.hot.Store(t)
}

// GetOrBuildInt64 returns the cached table for key in 0 ns build / 0 B/0 allocs
// on hit. On miss, it builds and publishes a new immutable noscan table with a
// blocked SIMD Bloom filter and returns hit=false.
func (c *PinnedDimJoinCache) GetOrBuildInt64(
	key PinnedDimCacheKey,
	keys []int64,
	rows []uint64,
) (*PinnedDimTable, bool, error) {
	if t := c.Lookup(key); t != nil {
		return t, true, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if t := c.dir.Load().get(key); t != nil {
		return t, true, nil
	}
	t, err := BuildPinnedDimTableFromInt64(key, keys, rows, true)
	if err != nil {
		return nil, false, err
	}
	c.builds.Add(1)
	c.publishLocked(t)
	return t, false, nil
}

// GetOrBuildScalars returns the cached table for key on hit, or builds and
// publishes a new immutable noscan table for general typed scalars on miss.
func (c *PinnedDimJoinCache) GetOrBuildScalars(
	key PinnedDimCacheKey,
	cells []scalar,
	rows []uint64,
) (*PinnedDimTable, bool, error) {
	if t := c.Lookup(key); t != nil {
		return t, true, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if t := c.dir.Load().get(key); t != nil {
		return t, true, nil
	}
	t, err := BuildPinnedDimTableFromScalars(key, cells, rows, true)
	if err != nil {
		return nil, false, err
	}
	c.builds.Add(1)
	c.publishLocked(t)
	return t, false, nil
}

// InvalidateTable atomically removes every cached entry belonging to tableID.
// Clears hot before swapping dir so once InvalidateTable returns no subsequent
// Lookup can observe any stale generation for tableID.
func (c *PinnedDimJoinCache) InvalidateTable(tableID uint64) int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if h := c.hot.Load(); h != nil && h.key.TableID == tableID {
		c.hot.Store(nil)
	}
	cur := c.dir.Load()
	if cur == nil || cur.count == 0 {
		return 0
	}
	keep := 0
	for i := range cur.slots {
		if cur.slots[i].table != nil && cur.slots[i].key.TableID != tableID {
			keep++
		}
	}
	removed := cur.count - keep
	if removed == 0 {
		return 0
	}
	if keep == 0 {
		c.dir.Store(nil)
	} else {
		next := newPinnedDimDir(keep)
		for i := range cur.slots {
			s := cur.slots[i]
			if s.table != nil && s.key.TableID != tableID {
				next.put(s)
			}
		}
		c.dir.Store(next)
	}
	c.invals.Add(uint64(removed))
	return removed
}

// InvalidateTableBefore atomically removes cached entries for tableID with
// VisibleGen strictly less than minValidGen, preserving newer pinned snapshots.
func (c *PinnedDimJoinCache) InvalidateTableBefore(tableID, minValidGen uint64) int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if h := c.hot.Load(); h != nil && h.key.TableID == tableID && h.key.VisibleGen < minValidGen {
		c.hot.Store(nil)
	}
	cur := c.dir.Load()
	if cur == nil || cur.count == 0 {
		return 0
	}
	keep := 0
	for i := range cur.slots {
		s := cur.slots[i]
		if s.table != nil && !(s.key.TableID == tableID && s.key.VisibleGen < minValidGen) {
			keep++
		}
	}
	removed := cur.count - keep
	if removed == 0 {
		return 0
	}
	if keep == 0 {
		c.dir.Store(nil)
	} else {
		next := newPinnedDimDir(keep)
		for i := range cur.slots {
			s := cur.slots[i]
			if s.table != nil && !(s.key.TableID == tableID && s.key.VisibleGen < minValidGen) {
				next.put(s)
			}
		}
		c.dir.Store(next)
	}
	c.invals.Add(uint64(removed))
	return removed
}

// InvalidateKey atomically removes a single (tableID, visibleGen, keyColMask) entry.
func (c *PinnedDimJoinCache) InvalidateKey(key PinnedDimCacheKey) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if h := c.hot.Load(); h != nil && h.key == key {
		c.hot.Store(nil)
	}
	cur := c.dir.Load()
	if cur == nil || cur.get(key) == nil {
		return false
	}
	if cur.count == 1 {
		c.dir.Store(nil)
	} else {
		next := newPinnedDimDir(cur.count - 1)
		for i := range cur.slots {
			s := cur.slots[i]
			if s.table != nil && s.key != key {
				next.put(s)
			}
		}
		c.dir.Store(next)
	}
	c.invals.Add(1)
	return true
}

// InvalidateAll atomically drops every cached dimension table.
func (c *PinnedDimJoinCache) InvalidateAll() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	c.hot.Store(nil)
	cur := c.dir.Load()
	if cur == nil || cur.count == 0 {
		return 0
	}
	removed := cur.count
	c.dir.Store(nil)
	c.invals.Add(uint64(removed))
	return removed
}
