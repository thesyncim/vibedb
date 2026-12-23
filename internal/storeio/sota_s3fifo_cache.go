package storeio

import (
	"math/bits"
	"sync"
	"sync/atomic"
)

const (
	s3QueueNone  uint8 = 0
	s3QueueSmall uint8 = 1
	s3QueueMain  uint8 = 2

	s3SlotFree uint8 = 0
	s3SlotLive uint8 = 1

	s3MaxFreq uint32 = 3

	s3TableEmpty uint32 = 0
	s3TableTomb  uint32 = ^uint32(0)

	s3DefaultShards = 64
	s3CacheLinePad  = 64
)

// S3FIFOStats captures cumulative cache statistics across all shards.
type S3FIFOStats struct {
	Hits        uint64
	Misses      uint64
	Evictions   uint64
	Promotions  uint64
	GhostHits   uint64
	SmallEvicts uint64
	MainEvicts  uint64
	Len         int
	Cap         int
	SmallLen    int
	MainLen     int
	GhostLen    int
}

// HitRatio returns hits / (hits + misses), or 0 if no lookups have occurred.
func (s S3FIFOStats) HitRatio() float64 {
	total := s.Hits + s.Misses
	if total == 0 {
		return 0
	}
	return float64(s.Hits) / float64(total)
}

// MissRatio returns misses / (hits + misses), or 0 if no lookups have occurred.
func (s S3FIFOStats) MissRatio() float64 {
	total := s.Hits + s.Misses
	if total == 0 {
		return 0
	}
	return float64(s.Misses) / float64(total)
}

// S3FIFOCache is a sharded, scan-resistant page/frame cache implementing
// S3-FIFO (three flat ring queues: Small 10%, Main 90%, Ghost 90% metadata-only).
// All backing structures are flat pointer-free slices with zero unsafe usage,
// keeping the cache invisible to the Go GC while serving warm Get/Insert/Remove
// calls with 0 B/op, 0 allocs/op.
type S3FIFOCache struct {
	shards    []s3fifoShard
	shardMask uint64
}

type s3fifoSlot struct {
	key   uint64
	val   uint32
	gen   uint32
	freq  atomic.Uint32
	queue uint8
	state uint8
}

// s3fifoRing stores packed (gen<<32 | slotIdx) entries in a flat circular slice.
type s3fifoRing struct {
	buf    []uint64
	head   uint32
	tail   uint32
	count  uint32
	maxLen uint32
}

func newS3FIFORing(capSlots int) s3fifoRing {
	return s3fifoRing{
		buf:    make([]uint64, capSlots),
		maxLen: uint32(capSlots),
	}
}

func (r *s3fifoRing) push(gen, idx uint32) {
	if int(r.count) == len(r.buf) {
		return
	}
	r.buf[r.tail] = (uint64(gen) << 32) | uint64(idx)
	r.tail++
	if int(r.tail) == len(r.buf) {
		r.tail = 0
	}
	r.count++
}

func (sh *s3fifoShard) pushRingLocked(r *s3fifoRing, queue uint8, gen, idx uint32) {
	if int(r.count) == len(r.buf) {
		sh.compactRingLocked(r, queue)
	}
	r.push(gen, idx)
}

func (sh *s3fifoShard) compactRingLocked(r *s3fifoRing, queue uint8) {
	n := int(r.count)
	write := 0
	for range n {
		gen, idx, ok := r.pop()
		if !ok {
			break
		}
		sl := &sh.slots[idx]
		if sl.state == s3SlotLive && sl.gen == gen && sl.queue == queue {
			r.buf[write] = (uint64(gen) << 32) | uint64(idx)
			write++
		}
	}
	r.head = 0
	r.tail = uint32(write)
	if write == len(r.buf) {
		r.tail = 0
	}
	r.count = uint32(write)
}

func (r *s3fifoRing) pop() (gen, idx uint32, ok bool) {
	if r.count == 0 {
		return 0, 0, false
	}
	v := r.buf[r.head]
	r.head++
	if int(r.head) == len(r.buf) {
		r.head = 0
	}
	r.count--
	return uint32(v >> 32), uint32(v), true
}

type s3fifoShard struct {
	mu sync.RWMutex

	capacity int
	live     int

	slots    []s3fifoSlot
	freeList []uint32

	// Open-addressed table mapping key -> 1-based slot index (0=empty, ^0=tomb).
	table     []uint32
	tableMask uint64
	tombCount int

	small s3fifoRing
	main  s3fifoRing

	// Metadata-only FIFO ghost ring + open-addressed lookup table.
	ghostKeys  []uint64
	ghostLive  []uint8
	ghostTable []uint32
	ghostMask  uint64
	ghostHead  int
	ghostCount int
	ghostTombs int

	_ [s3CacheLinePad]byte

	hits        atomic.Uint64
	misses      atomic.Uint64
	evictions   atomic.Uint64
	promotions  atomic.Uint64
	ghostHits   atomic.Uint64
	smallEvicts atomic.Uint64
	mainEvicts  atomic.Uint64

	_ [s3CacheLinePad]byte
}

func s3MixHash(k uint64) uint64 {
	// SplitMix64 finalizer spreads sequential page IDs evenly across shards & buckets.
	k ^= k >> 30
	k *= 0xbf58476d1ce4e5b9
	k ^= k >> 27
	k *= 0x94d049bb133111eb
	k ^= k >> 31
	return k
}

func s3TableSize(n int) int {
	need := max(8, n*2)
	return 1 << bits.Len(uint(need-1))
}

// NewS3FIFOCache constructs a sharded S3-FIFO cache holding at least capacity
// entries across shards (clamped to a power-of-two shard count).
// If shards <= 0, a low-contention default (up to 64) is selected.
func NewS3FIFOCache(capacity, shards int) *S3FIFOCache {
	if capacity < 2 {
		capacity = 2
	}
	if shards <= 0 {
		shards = s3DefaultShards
	}
	if shards > capacity/2 {
		shards = max(1, capacity/2)
	}
	// Round shard count down to power of two.
	p := 1 << (bits.Len(uint(shards)) - 1)
	if p < 1 {
		p = 1
	}
	perShard := max(2, (capacity+p-1)/p)
	c := &S3FIFOCache{
		shards:    make([]s3fifoShard, p),
		shardMask: uint64(p - 1),
	}
	for i := range c.shards {
		initS3FIFOShard(&c.shards[i], perShard)
	}
	return c
}

func initS3FIFOShard(sh *s3fifoShard, capSlots int) {
	smallCap := max(1, capSlots/10)
	mainCap := max(1, capSlots-smallCap)
	totalCap := smallCap + mainCap
	ghostCap := max(1, mainCap)

	sh.capacity = totalCap
	sh.slots = make([]s3fifoSlot, totalCap)
	sh.freeList = make([]uint32, totalCap)
	for i := range totalCap {
		sh.freeList[i] = uint32(totalCap - 1 - i)
	}

	tSize := s3TableSize(totalCap)
	sh.table = make([]uint32, tSize)
	sh.tableMask = uint64(tSize - 1)

	// Allow extra ring capacity for lazy-skipped removed entries (up to 2x).
	sh.small = newS3FIFORing(totalCap)
	sh.small.maxLen = uint32(smallCap)
	sh.main = newS3FIFORing(totalCap)
	sh.main.maxLen = uint32(mainCap)

	gSize := s3TableSize(ghostCap)
	sh.ghostKeys = make([]uint64, ghostCap)
	sh.ghostLive = make([]uint8, ghostCap)
	sh.ghostTable = make([]uint32, gSize)
	sh.ghostMask = uint64(gSize - 1)
}

func (c *S3FIFOCache) shardFor(key uint64) (*s3fifoShard, uint64) {
	h := s3MixHash(key)
	return &c.shards[h&c.shardMask], h
}

// Get looks up key under a shared read lock. Once a hot entry reaches max freq
// (3), repeated hits perform zero atomic RMWs and zero cache-line writes on the
// slot. Returns (val, true) on hit or (0, false) on miss.
func (c *S3FIFOCache) Get(key uint64) (uint32, bool) {
	sh, h := c.shardFor(key)
	sh.mu.RLock()
	idx, ok := sh.lookupLocked(key, h)
	if !ok {
		sh.mu.RUnlock()
		sh.misses.Add(1)
		return 0, false
	}
	sl := &sh.slots[idx]
	val := sl.val
	if f := sl.freq.Load(); f < s3MaxFreq {
		sl.freq.CompareAndSwap(f, f+1)
	}
	sh.mu.RUnlock()
	sh.hits.Add(1)
	return val, true
}

// GetNoStats looks up key without updating global hit/miss counters, giving
// zero shared cache-line writes on saturated hot entries across many cores.
func (c *S3FIFOCache) GetNoStats(key uint64) (uint32, bool) {
	sh, h := c.shardFor(key)
	sh.mu.RLock()
	idx, ok := sh.lookupLocked(key, h)
	if !ok {
		sh.mu.RUnlock()
		return 0, false
	}
	sl := &sh.slots[idx]
	val := sl.val
	if f := sl.freq.Load(); f < s3MaxFreq {
		sl.freq.CompareAndSwap(f, f+1)
	}
	sh.mu.RUnlock()
	return val, true
}

// Insert inserts or updates (key, val). If an existing entry had to be evicted
// to make room, returns (evictedKey, evictedVal, true).
func (c *S3FIFOCache) Insert(key uint64, val uint32) (evictedKey uint64, evictedVal uint32, evicted bool) {
	sh, h := c.shardFor(key)
	sh.mu.Lock()
	if idx, ok := sh.lookupLocked(key, h); ok {
		sl := &sh.slots[idx]
		sl.val = val
		if f := sl.freq.Load(); f < s3MaxFreq {
			sl.freq.Store(f + 1)
		}
		sh.mu.Unlock()
		return 0, 0, false
	}

	if len(sh.freeList) == 0 {
		evictedKey, evictedVal, evicted = sh.evictLocked()
	}

	idx := sh.freeList[len(sh.freeList)-1]
	sh.freeList = sh.freeList[:len(sh.freeList)-1]

	sl := &sh.slots[idx]
	sl.gen++
	sl.key = key
	sl.val = val
	sl.freq.Store(0)
	sl.state = s3SlotLive

	sh.tableInsertLocked(key, h, idx)
	sh.live++

	// S3-FIFO admission: ghost hit enters Main directly; new pages enter Small.
	if sh.ghostPopLocked(key, h) {
		sl.queue = s3QueueMain
		sh.pushRingLocked(&sh.main, s3QueueMain, sl.gen, idx)
		sh.ghostHits.Add(1)
	} else {
		sl.queue = s3QueueSmall
		sh.pushRingLocked(&sh.small, s3QueueSmall, sl.gen, idx)
	}
	sh.mu.Unlock()
	return evictedKey, evictedVal, evicted
}

// Remove deletes key if present and returns (val, true). Freed slots are
// reclaimed immediately; stale ring entries are skipped lazily via generation.
func (c *S3FIFOCache) Remove(key uint64) (uint32, bool) {
	sh, h := c.shardFor(key)
	sh.mu.Lock()
	idx, ok := sh.lookupLocked(key, h)
	if !ok {
		sh.mu.Unlock()
		return 0, false
	}
	sl := &sh.slots[idx]
	val := sl.val
	sl.state = s3SlotFree
	sl.queue = s3QueueNone
	sl.gen++
	sh.tableRemoveLocked(key, h)
	sh.freeList = append(sh.freeList, idx)
	sh.live--
	sh.mu.Unlock()
	return val, true
}

// Stats returns a snapshot of cache counters and residency across all shards.
func (c *S3FIFOCache) Stats() S3FIFOStats {
	var st S3FIFOStats
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.RLock()
		st.Len += sh.live
		st.Cap += sh.capacity
		st.SmallLen += int(sh.small.count)
		st.MainLen += int(sh.main.count)
		st.GhostLen += sh.ghostCount
		sh.mu.RUnlock()
		st.Hits += sh.hits.Load()
		st.Misses += sh.misses.Load()
		st.Evictions += sh.evictions.Load()
		st.Promotions += sh.promotions.Load()
		st.GhostHits += sh.ghostHits.Load()
		st.SmallEvicts += sh.smallEvicts.Load()
		st.MainEvicts += sh.mainEvicts.Load()
	}
	return st
}

// ResetStats zeroes cumulative event counters without modifying residency.
func (c *S3FIFOCache) ResetStats() {
	for i := range c.shards {
		sh := &c.shards[i]
		sh.hits.Store(0)
		sh.misses.Store(0)
		sh.evictions.Store(0)
		sh.promotions.Store(0)
		sh.ghostHits.Store(0)
		sh.smallEvicts.Store(0)
		sh.mainEvicts.Store(0)
	}
}

func (sh *s3fifoShard) lookupLocked(key, h uint64) (uint32, bool) {
	pos := h & sh.tableMask
	for range len(sh.table) {
		e := sh.table[pos]
		if e == s3TableEmpty {
			return 0, false
		}
		if e != s3TableTomb {
			idx := e - 1
			if sh.slots[idx].state == s3SlotLive && sh.slots[idx].key == key {
				return idx, true
			}
		}
		pos = (pos + 1) & sh.tableMask
	}
	return 0, false
}

func (sh *s3fifoShard) tableInsertLocked(key, h uint64, idx uint32) {
	if sh.tombCount > len(sh.table)/4 {
		sh.tableRehashLocked()
	}
	pos := h & sh.tableMask
	firstTomb := -1
	for range len(sh.table) {
		e := sh.table[pos]
		if e == s3TableEmpty {
			if firstTomb >= 0 {
				sh.table[firstTomb] = idx + 1
				sh.tombCount--
			} else {
				sh.table[pos] = idx + 1
			}
			return
		}
		if e == s3TableTomb && firstTomb < 0 {
			firstTomb = int(pos)
		}
		pos = (pos + 1) & sh.tableMask
	}
	if firstTomb >= 0 {
		sh.table[firstTomb] = idx + 1
		sh.tombCount--
	}
}

func (sh *s3fifoShard) tableRemoveLocked(key, h uint64) {
	pos := h & sh.tableMask
	for range len(sh.table) {
		e := sh.table[pos]
		if e == s3TableEmpty {
			return
		}
		if e != s3TableTomb && sh.slots[e-1].key == key {
			sh.table[pos] = s3TableTomb
			sh.tombCount++
			return
		}
		pos = (pos + 1) & sh.tableMask
	}
}

func (sh *s3fifoShard) tableRehashLocked() {
	clear(sh.table)
	sh.tombCount = 0
	for i := range sh.slots {
		if sh.slots[i].state != s3SlotLive {
			continue
		}
		pos := s3MixHash(sh.slots[i].key) & sh.tableMask
		for sh.table[pos] != s3TableEmpty {
			pos = (pos + 1) & sh.tableMask
		}
		sh.table[pos] = uint32(i + 1)
	}
}

func (sh *s3fifoShard) evictLocked() (uint64, uint32, bool) {
	for {
		if sh.small.count > sh.small.maxLen || (sh.small.count > 0 && sh.main.count == 0) {
			if k, v, ok := sh.evictSmallStepLocked(); ok {
				return k, v, true
			}
			continue
		}
		if sh.main.count > 0 {
			if k, v, ok := sh.evictMainStepLocked(); ok {
				return k, v, true
			}
			continue
		}
		if sh.small.count > 0 {
			if k, v, ok := sh.evictSmallStepLocked(); ok {
				return k, v, true
			}
			continue
		}
		return 0, 0, false
	}
}

func (sh *s3fifoShard) evictSmallStepLocked() (uint64, uint32, bool) {
	gen, idx, ok := sh.small.pop()
	if !ok {
		return 0, 0, false
	}
	sl := &sh.slots[idx]
	if sl.state != s3SlotLive || sl.gen != gen || sl.queue != s3QueueSmall {
		return 0, 0, false
	}
	if sl.freq.Load() > 1 {
		sl.freq.Store(0)
		sl.queue = s3QueueMain
		sh.pushRingLocked(&sh.main, s3QueueMain, sl.gen, idx)
		sh.promotions.Add(1)
		// If Main exceeded its quota, evict from Main right away.
		if sh.main.count > sh.main.maxLen {
			return sh.evictMainStepLocked()
		}
		return 0, 0, false
	}
	// Evict one-hit wonder from Small into metadata-only Ghost FIFO.
	evKey, evVal := sl.key, sl.val
	h := s3MixHash(evKey)
	sh.tableRemoveLocked(evKey, h)
	sh.ghostPushLocked(evKey, h)
	sl.state = s3SlotFree
	sl.queue = s3QueueNone
	sl.gen++
	sh.freeList = append(sh.freeList, idx)
	sh.live--
	sh.evictions.Add(1)
	sh.smallEvicts.Add(1)
	return evKey, evVal, true
}

func (sh *s3fifoShard) evictMainStepLocked() (uint64, uint32, bool) {
	for sh.main.count > 0 {
		gen, idx, ok := sh.main.pop()
		if !ok {
			return 0, 0, false
		}
		sl := &sh.slots[idx]
		if sl.state != s3SlotLive || sl.gen != gen || sl.queue != s3QueueMain {
			continue
		}
		if f := sl.freq.Load(); f > 0 {
			sl.freq.Store(f - 1)
			sh.main.push(sl.gen, idx)
			continue
		}
		evKey, evVal := sl.key, sl.val
		h := s3MixHash(evKey)
		sh.tableRemoveLocked(evKey, h)
		sl.state = s3SlotFree
		sl.queue = s3QueueNone
		sl.gen++
		sh.freeList = append(sh.freeList, idx)
		sh.live--
		sh.evictions.Add(1)
		sh.mainEvicts.Add(1)
		return evKey, evVal, true
	}
	return 0, 0, false
}

func (sh *s3fifoShard) ghostPushLocked(key, h uint64) {
	if len(sh.ghostKeys) == 0 {
		return
	}
	if sh.ghostContainsLocked(key, h) {
		return
	}
	if sh.ghostTombs > len(sh.ghostTable)/4 {
		sh.ghostRehashLocked()
	}
	slot := sh.ghostHead
	if sh.ghostLive[slot] != 0 {
		oldKey := sh.ghostKeys[slot]
		sh.ghostTableRemoveLocked(oldKey, s3MixHash(oldKey), uint32(slot))
		sh.ghostLive[slot] = 0
		sh.ghostCount--
	}
	sh.ghostKeys[slot] = key
	sh.ghostLive[slot] = 1
	sh.ghostCount++
	sh.ghostTableInsertLocked(key, h, uint32(slot))
	sh.ghostHead++
	if sh.ghostHead == len(sh.ghostKeys) {
		sh.ghostHead = 0
	}
}

func (sh *s3fifoShard) ghostContainsLocked(key, h uint64) bool {
	pos := h & sh.ghostMask
	for range len(sh.ghostTable) {
		e := sh.ghostTable[pos]
		if e == s3TableEmpty {
			return false
		}
		if e != s3TableTomb {
			slot := e - 1
			if sh.ghostLive[slot] != 0 && sh.ghostKeys[slot] == key {
				return true
			}
		}
		pos = (pos + 1) & sh.ghostMask
	}
	return false
}

func (sh *s3fifoShard) ghostPopLocked(key, h uint64) bool {
	pos := h & sh.ghostMask
	for range len(sh.ghostTable) {
		e := sh.ghostTable[pos]
		if e == s3TableEmpty {
			return false
		}
		if e != s3TableTomb {
			slot := e - 1
			if sh.ghostLive[slot] != 0 && sh.ghostKeys[slot] == key {
				sh.ghostTable[pos] = s3TableTomb
				sh.ghostTombs++
				sh.ghostLive[slot] = 0
				sh.ghostCount--
				return true
			}
		}
		pos = (pos + 1) & sh.ghostMask
	}
	return false
}

func (sh *s3fifoShard) ghostTableInsertLocked(key, h uint64, slot uint32) {
	pos := h & sh.ghostMask
	firstTomb := -1
	for range len(sh.ghostTable) {
		e := sh.ghostTable[pos]
		if e == s3TableEmpty {
			if firstTomb >= 0 {
				sh.ghostTable[firstTomb] = slot + 1
				sh.ghostTombs--
			} else {
				sh.ghostTable[pos] = slot + 1
			}
			return
		}
		if e == s3TableTomb && firstTomb < 0 {
			firstTomb = int(pos)
		}
		pos = (pos + 1) & sh.ghostMask
	}
	if firstTomb >= 0 {
		sh.ghostTable[firstTomb] = slot + 1
		sh.ghostTombs--
	}
}

func (sh *s3fifoShard) ghostTableRemoveLocked(key, h uint64, slot uint32) {
	pos := h & sh.ghostMask
	for range len(sh.ghostTable) {
		e := sh.ghostTable[pos]
		if e == s3TableEmpty {
			return
		}
		if e != s3TableTomb && e-1 == slot {
			sh.ghostTable[pos] = s3TableTomb
			sh.ghostTombs++
			return
		}
		pos = (pos + 1) & sh.ghostMask
	}
}

func (sh *s3fifoShard) ghostRehashLocked() {
	clear(sh.ghostTable)
	sh.ghostTombs = 0
	for i := range sh.ghostKeys {
		if sh.ghostLive[i] == 0 {
			continue
		}
		pos := s3MixHash(sh.ghostKeys[i]) & sh.ghostMask
		for sh.ghostTable[pos] != s3TableEmpty {
			pos = (pos + 1) & sh.ghostMask
		}
		sh.ghostTable[pos] = uint32(i + 1)
	}
}
