// Package s3fifo provides a sharded, byte-budgeted, scan-resistant S3-FIFO
// cache (SOSP '23).
//
// Reads take a per-shard read lock and update entry frequency atomically,
// capped at 3 to avoid cache-line bouncing on hot keys. Eviction callbacks run
// outside shard locks so callers can safely release resources or re-enter.
package s3fifo

import (
	"sync"
	"sync/atomic"
)

const (
	numShards   = 64
	shardMask   = numShards - 1
	maxFreq     = 3
	minShardMax = 4096
	minGhostCap = 64
	maxGhostCap = 4096
)

type entry[K any, V any] struct {
	key      K
	val      V
	hash     uint64
	size     int64
	freq     atomic.Uint32
	inMain   bool
	prev     *entry[K, V]
	next     *entry[K, V]
	hashNext *entry[K, V]
}

type queue[K any, V any] struct {
	head  *entry[K, V]
	tail  *entry[K, V]
	len   int
	bytes int64
}

func (q *queue[K, V]) pushHead(e *entry[K, V]) {
	e.prev = nil
	e.next = q.head
	if q.head != nil {
		q.head.prev = e
	} else {
		q.tail = e
	}
	q.head = e
	q.len++
	q.bytes += e.size
}

func (q *queue[K, V]) remove(e *entry[K, V]) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		q.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		q.tail = e.prev
	}
	e.prev = nil
	e.next = nil
	q.len--
	q.bytes -= e.size
}

func (q *queue[K, V]) popTail() *entry[K, V] {
	e := q.tail
	if e == nil {
		return nil
	}
	q.remove(e)
	return e
}

type evictedItem[K any, V any] struct {
	key K
	val V
}

type shard[K any, V any] struct {
	mu            sync.RWMutex
	buckets       map[uint64]*entry[K, V]
	small         queue[K, V]
	main          queue[K, V]
	maxBytes      int64
	smallMaxBytes int64
	ghostSet      map[uint64]struct{}
	ghostRing     []uint64
	ghostHead     int
	ghostCap      int
	// Padding avoids false sharing across adjacent shards under parallel load.
	_ [64]byte
}

func (s *shard[K, V]) init(maxBytes int64) {
	s.maxBytes = maxBytes
	s.smallMaxBytes = max(1, maxBytes/10)
	s.ghostCap = min(maxGhostCap, max(minGhostCap, int(maxBytes/256)))
}

func (s *shard[K, V]) lookupLocked(hash uint64, eq func(K) bool) *entry[K, V] {
	for e := s.buckets[hash]; e != nil; e = e.hashNext {
		if eq(e.key) {
			return e
		}
	}
	return nil
}

func (s *shard[K, V]) insertBucketLocked(e *entry[K, V]) {
	if s.buckets == nil {
		s.buckets = make(map[uint64]*entry[K, V], 16)
	}
	e.hashNext = s.buckets[e.hash]
	s.buckets[e.hash] = e
}

func (s *shard[K, V]) removeBucketLocked(target *entry[K, V]) {
	head := s.buckets[target.hash]
	if head == target {
		if target.hashNext == nil {
			delete(s.buckets, target.hash)
		} else {
			s.buckets[target.hash] = target.hashNext
		}
		target.hashNext = nil
		return
	}
	prev := head
	for prev != nil && prev.hashNext != target {
		prev = prev.hashNext
	}
	if prev != nil {
		prev.hashNext = target.hashNext
	}
	target.hashNext = nil
}

func (s *shard[K, V]) ghostHasLocked(hash uint64) bool {
	if len(s.ghostSet) == 0 {
		return false
	}
	_, ok := s.ghostSet[hash]
	return ok
}

func (s *shard[K, V]) ghostDeleteLocked(hash uint64) {
	if len(s.ghostSet) != 0 {
		delete(s.ghostSet, hash)
	}
}

func (s *shard[K, V]) ghostAddLocked(hash uint64) {
	if s.ghostCap <= 0 {
		return
	}
	if s.ghostSet == nil {
		s.ghostSet = make(map[uint64]struct{}, min(s.ghostCap, 64))
	}
	if _, exists := s.ghostSet[hash]; exists {
		return
	}
	if len(s.ghostRing) < s.ghostCap {
		s.ghostRing = append(s.ghostRing, hash)
		s.ghostSet[hash] = struct{}{}
		return
	}
	old := s.ghostRing[s.ghostHead]
	delete(s.ghostSet, old)
	s.ghostRing[s.ghostHead] = hash
	s.ghostSet[hash] = struct{}{}
	s.ghostHead++
	if s.ghostHead == s.ghostCap {
		s.ghostHead = 0
	}
}

func (s *shard[K, V]) evictLocked(evicted []evictedItem[K, V]) []evictedItem[K, V] {
	for s.small.bytes+s.main.bytes > s.maxBytes {
		if s.small.bytes > s.smallMaxBytes && s.small.len > 0 {
			e := s.small.popTail()
			if e.freq.Swap(0) > 0 {
				e.inMain = true
				s.main.pushHead(e)
			} else {
				s.removeBucketLocked(e)
				s.ghostAddLocked(e.hash)
				evicted = append(evicted, evictedItem[K, V]{key: e.key, val: e.val})
			}
			continue
		}
		if s.main.len > 0 {
			e := s.main.popTail()
			if f := e.freq.Load(); f > 0 {
				e.freq.Store(f - 1)
				s.main.pushHead(e)
			} else {
				s.removeBucketLocked(e)
				evicted = append(evicted, evictedItem[K, V]{key: e.key, val: e.val})
			}
			continue
		}
		if s.small.len > 0 {
			e := s.small.popTail()
			s.removeBucketLocked(e)
			s.ghostAddLocked(e.hash)
			evicted = append(evicted, evictedItem[K, V]{key: e.key, val: e.val})
			continue
		}
		break
	}
	return evicted
}

// Cache is a concurrent, byte-budgeted S3-FIFO cache partitioned across 64
// shards. Callers supply a 64-bit hash and a zero-alloc key equality closure.
type Cache[K any, V any] struct {
	shards        [numShards]shard[K, V]
	maxBytes      int64
	shardMaxBytes int64
	onEvict       func(K, V)
}

// New creates a Cache bounded to approximately maxBytes across 64 shards.
// onEvict, when non-nil, is invoked outside shard locks whenever an entry is
// evicted, replaced, deleted, purged, or cleared.
func New[K any, V any](maxBytes int64, onEvict func(K, V)) *Cache[K, V] {
	perShard := max(int64(minShardMax), maxBytes/numShards)
	c := &Cache[K, V]{
		maxBytes:      perShard * numShards,
		shardMaxBytes: perShard,
		onEvict:       onEvict,
	}
	for i := range c.shards {
		c.shards[i].init(perShard)
	}
	return c
}

func (c *Cache[K, V]) shardFor(hash uint64) *shard[K, V] {
	return &c.shards[mixHash(hash)&shardMask]
}

// mixHash finalizes a hash with splitmix64 so low bits spread evenly across
// shards even when callers pass structured or sequential hashes.
func mixHash(h uint64) uint64 {
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	return h ^ (h >> 31)
}

func (c *Cache[K, V]) notifyEvicted(evicted []evictedItem[K, V]) {
	if c.onEvict == nil {
		return
	}
	for i := range evicted {
		c.onEvict(evicted[i].key, evicted[i].val)
	}
}

// MaxBytes returns the total byte budget across all shards.
func (c *Cache[K, V]) MaxBytes() int64 { return c.maxBytes }

// MaxEntryBytes returns the largest single entry size admitted by a shard.
func (c *Cache[K, V]) MaxEntryBytes() int64 { return c.shardMaxBytes }

// Get looks up an entry under a shard read lock and increments its frequency
// atomically up to 3. It performs 0 heap allocations.
func (c *Cache[K, V]) Get(hash uint64, eq func(K) bool) (V, bool) {
	sh := c.shardFor(hash)
	sh.mu.RLock()
	e := sh.lookupLocked(hash, eq)
	if e == nil {
		sh.mu.RUnlock()
		var zero V
		return zero, false
	}
	if e.freq.Load() < maxFreq {
		e.freq.Add(1)
	}
	val := e.val
	sh.mu.RUnlock()
	return val, true
}

// GetMatch looks up an entry using an explicit query value and non-capturing
// matcher so callers avoid closure allocation even when not inlined.
func GetMatch[K any, V any, Q any](c *Cache[K, V], hash uint64, q Q, match func(K, Q) bool) (V, bool) {
	sh := c.shardFor(hash)
	sh.mu.RLock()
	for e := sh.buckets[hash]; e != nil; e = e.hashNext {
		if match(e.key, q) {
			if e.freq.Load() < maxFreq {
				e.freq.Add(1)
			}
			val := e.val
			sh.mu.RUnlock()
			return val, true
		}
	}
	sh.mu.RUnlock()
	var zero V
	return zero, false
}

// Put inserts or replaces an entry. Entries with size <= 0 or larger than a
// shard's budget are rejected without disturbing existing entries.
func (c *Cache[K, V]) Put(hash uint64, key K, val V, size int64, eq func(K) bool) bool {
	if size <= 0 || size > c.shardMaxBytes {
		return false
	}
	var stack [4]evictedItem[K, V]
	evicted := stack[:0]

	sh := c.shardFor(hash)
	sh.mu.Lock()
	if e := sh.lookupLocked(hash, eq); e != nil {
		oldKey, oldVal := e.key, e.val
		delta := size - e.size
		e.key = key
		e.val = val
		e.size = size
		if e.inMain {
			sh.main.bytes += delta
		} else {
			sh.small.bytes += delta
		}
		if e.freq.Load() < maxFreq {
			e.freq.Add(1)
		}
		evicted = append(evicted, evictedItem[K, V]{key: oldKey, val: oldVal})
		evicted = sh.evictLocked(evicted)
		sh.mu.Unlock()
		c.notifyEvicted(evicted)
		return true
	}

	e := &entry[K, V]{
		key:  key,
		val:  val,
		hash: hash,
		size: size,
	}
	sh.insertBucketLocked(e)
	if sh.ghostHasLocked(hash) {
		sh.ghostDeleteLocked(hash)
		e.inMain = true
		sh.main.pushHead(e)
	} else {
		sh.small.pushHead(e)
	}
	evicted = sh.evictLocked(evicted)
	sh.mu.Unlock()
	c.notifyEvicted(evicted)
	return true
}

// GetOrInsert returns an existing entry matching (hash, eq), or constructs and
// inserts one via makeFn while holding the shard write lock so concurrent
// misses publish a single canonical value. The bool reports whether an existing
// entry was returned.
func (c *Cache[K, V]) GetOrInsert(
	hash uint64,
	eq func(K) bool,
	makeFn func() (K, V, int64),
) (val V, existed bool, stored bool) {
	sh := c.shardFor(hash)
	sh.mu.RLock()
	if e := sh.lookupLocked(hash, eq); e != nil {
		if e.freq.Load() < maxFreq {
			e.freq.Add(1)
		}
		v := e.val
		sh.mu.RUnlock()
		return v, true, true
	}
	sh.mu.RUnlock()

	var stack [4]evictedItem[K, V]
	evicted := stack[:0]

	sh.mu.Lock()
	if e := sh.lookupLocked(hash, eq); e != nil {
		if e.freq.Load() < maxFreq {
			e.freq.Add(1)
		}
		v := e.val
		sh.mu.Unlock()
		return v, true, true
	}
	key, created, size := makeFn()
	if size <= 0 || size > c.shardMaxBytes {
		sh.mu.Unlock()
		return created, false, false
	}
	e := &entry[K, V]{
		key:  key,
		val:  created,
		hash: hash,
		size: size,
	}
	sh.insertBucketLocked(e)
	if sh.ghostHasLocked(hash) {
		sh.ghostDeleteLocked(hash)
		e.inMain = true
		sh.main.pushHead(e)
	} else {
		sh.small.pushHead(e)
	}
	evicted = sh.evictLocked(evicted)
	sh.mu.Unlock()
	c.notifyEvicted(evicted)
	return created, false, true
}

// UpdateSize adjusts the accounted byte size of an existing entry and evicts
// if the shard now exceeds its budget.
func (c *Cache[K, V]) UpdateSize(hash uint64, eq func(K) bool, newSize int64) bool {
	if newSize <= 0 {
		return c.Delete(hash, eq)
	}
	var stack [4]evictedItem[K, V]
	evicted := stack[:0]

	sh := c.shardFor(hash)
	sh.mu.Lock()
	e := sh.lookupLocked(hash, eq)
	if e == nil {
		sh.mu.Unlock()
		return false
	}
	if newSize > sh.maxBytes {
		if e.inMain {
			sh.main.remove(e)
		} else {
			sh.small.remove(e)
		}
		sh.removeBucketLocked(e)
		evicted = append(evicted, evictedItem[K, V]{key: e.key, val: e.val})
		sh.mu.Unlock()
		c.notifyEvicted(evicted)
		return false
	}
	delta := newSize - e.size
	e.size = newSize
	if e.inMain {
		sh.main.bytes += delta
	} else {
		sh.small.bytes += delta
	}
	evicted = sh.evictLocked(evicted)
	sh.mu.Unlock()
	c.notifyEvicted(evicted)
	return true
}

// Delete removes the entry matching (hash, eq) if present and invokes onEvict
// outside the shard lock.
func (c *Cache[K, V]) Delete(hash uint64, eq func(K) bool) bool {
	sh := c.shardFor(hash)
	sh.mu.Lock()
	e := sh.lookupLocked(hash, eq)
	if e == nil {
		sh.mu.Unlock()
		return false
	}
	if e.inMain {
		sh.main.remove(e)
	} else {
		sh.small.remove(e)
	}
	sh.removeBucketLocked(e)
	k, v := e.key, e.val
	sh.mu.Unlock()
	if c.onEvict != nil {
		c.onEvict(k, v)
	}
	return true
}

// Purge removes every entry for which pred returns true, invoking onEvict
// outside shard locks.
func (c *Cache[K, V]) Purge(pred func(K, V) bool) {
	var evicted []evictedItem[K, V]
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		for _, head := range sh.buckets {
			for e := head; e != nil; {
				next := e.hashNext
				if pred(e.key, e.val) {
					if e.inMain {
						sh.main.remove(e)
					} else {
						sh.small.remove(e)
					}
					sh.removeBucketLocked(e)
					evicted = append(evicted, evictedItem[K, V]{key: e.key, val: e.val})
				}
				e = next
			}
		}
		sh.mu.Unlock()
	}
	c.notifyEvicted(evicted)
}

// Clear removes all entries and ghost metadata across all shards, invoking
// onEvict outside shard locks.
func (c *Cache[K, V]) Clear() {
	var evicted []evictedItem[K, V]
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		if len(sh.buckets) > 0 {
			for _, head := range sh.buckets {
				for e := head; e != nil; e = e.hashNext {
					evicted = append(evicted, evictedItem[K, V]{key: e.key, val: e.val})
				}
			}
		}
		sh.buckets = nil
		sh.small = queue[K, V]{}
		sh.main = queue[K, V]{}
		sh.ghostSet = nil
		sh.ghostRing = nil
		sh.ghostHead = 0
		sh.mu.Unlock()
	}
	c.notifyEvicted(evicted)
}

// Bytes returns the approximate sum of resident entry sizes across all shards.
func (c *Cache[K, V]) Bytes() int64 {
	var total int64
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.RLock()
		total += sh.small.bytes + sh.main.bytes
		sh.mu.RUnlock()
	}
	return total
}

// Len returns the approximate number of resident entries across all shards.
func (c *Cache[K, V]) Len() int {
	total := 0
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.RLock()
		total += sh.small.len + sh.main.len
		sh.mu.RUnlock()
	}
	return total
}
