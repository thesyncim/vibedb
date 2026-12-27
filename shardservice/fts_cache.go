package shardservice

import (
	"bytes"
	"context"
	"encoding/binary"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/tin"
	"golang.org/x/sys/cpu"
)

const (
	// ftsMaxCachedTextBytes caps the retained text->DocID lookup map per cached
	// (table, path) entry so huge corpora still cache the compressed tin.Index
	// for O(terms) Phase-1 stats without unbounded heap retention.
	ftsMaxCachedTextBytes = 64 << 20

	// ftsDefaultMaxCacheEntries and ftsDefaultMaxCacheBytes bound the shard
	// FTS index cache by entry count and approximate retained memory under LRU
	// eviction so distinct (table, path) queries cannot grow RAM unboundedly.
	ftsDefaultMaxCacheEntries = 64
	ftsDefaultMaxCacheBytes   = 256 << 20
	ftsEntryBaseApproxBytes   = 4 << 10
)

// ftsCacheKey identifies one cached per-shard tin.Index.
type ftsCacheKey struct {
	table string
	path  string
}

type ftsFlightCall struct {
	done           chan struct{}
	entry          *ftsCacheEntry
	errResp        *ShardResponse
	leaderCanceled bool
}

// ftsCacheEntry holds a compiled, sealed tin.Index for (table, path) at a
// specific shard mutation generation, plus an optional text->DocID lookup table
// mapping each distinct document text to its smallest DocID in ix.
type ftsCacheEntry struct {
	ix          *tin.Index
	bp128       *pgfts.BP128Index
	textToDoc   *bytemap.Table[tin.DocID]
	approxBytes int64
	lastAccess  atomic.Uint64
	ref         atomic.Bool
}

// touch records a warm hit using a wait-free second-chance bit. Steady-state
// hot hits execute a single read-only atomic load with zero shared cache-line
// writes across cores.
func (e *ftsCacheEntry) touch() {
	if e != nil && !e.ref.Load() {
		e.ref.Store(true)
	}
}

func estimateFTSEntryBytes(entry *ftsCacheEntry) int64 {
	if entry == nil {
		return 0
	}
	if entry.approxBytes > 0 {
		return entry.approxBytes
	}
	bytes := int64(ftsEntryBaseApproxBytes)
	if entry.ix != nil {
		bytes += int64(entry.ix.Docs()) * 32
	}
	if entry.bp128 != nil {
		bytes += int64(entry.bp128.MarshalSize())
	}
	if entry.textToDoc != nil {
		bytes += int64(entry.textToDoc.ArenaBytes()) + int64(entry.textToDoc.SlotCount())*25
	}
	return bytes
}

const ftsCacheInlineLimit = 8

type ftsCacheSlot struct {
	tableOff uint32
	tableLen uint32
	pathOff  uint32
	pathLen  uint32
	entry    *ftsCacheEntry
}

func appendFTSCacheKey(dst []byte, table, path string) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(table)))
	dst = append(dst, table...)
	return append(dst, path...)
}

func compareFTSSlotKeys(arena []byte, a, b ftsCacheSlot) int {
	if c := bytes.Compare(arena[a.tableOff:a.tableOff+a.tableLen], arena[b.tableOff:b.tableOff+b.tableLen]); c != 0 {
		return c
	}
	return bytes.Compare(arena[a.pathOff:a.pathOff+a.pathLen], arena[b.pathOff:b.pathOff+b.pathLen])
}

func buildFTSCacheSnapshot(
	gen, allGen uint64,
	tableGen bytemap.Table[uint64],
	src []ftsCacheSlot,
	srcArena []byte,
) *ftsCacheSnapshot {
	if len(src) == 0 {
		return &ftsCacheSnapshot{gen: gen, allGen: allGen, tableGen: tableGen}
	}
	var arenaBytes int
	var totalBytes int64
	for i := range src {
		arenaBytes += int(src[i].tableLen) + int(src[i].pathLen)
		totalBytes += src[i].entry.approxBytes
	}
	arena := make([]byte, 0, arenaBytes)
	slots := make([]ftsCacheSlot, len(src))
	var entryIdx bytemap.Table[uint32]
	useIdx := len(src) > ftsCacheInlineLimit
	var keyBuf [128]byte
	if useIdx {
		entryIdx.Reserve(len(src))
	}
	for i, sl := range src {
		tOff := uint32(len(arena))
		tBytes := srcArena[sl.tableOff : sl.tableOff+sl.tableLen]
		arena = append(arena, tBytes...)
		pOff := uint32(len(arena))
		pBytes := srcArena[sl.pathOff : sl.pathOff+sl.pathLen]
		arena = append(arena, pBytes...)
		slots[i] = ftsCacheSlot{
			tableOff: tOff,
			tableLen: sl.tableLen,
			pathOff:  pOff,
			pathLen:  sl.pathLen,
			entry:    sl.entry,
		}
		if useIdx {
			k := binary.LittleEndian.AppendUint32(keyBuf[:0], sl.tableLen)
			k = append(k, tBytes...)
			k = append(k, pBytes...)
			entryIdx.Put(k, uint32(i))
		}
	}
	return &ftsCacheSnapshot{
		gen:        gen,
		allGen:     allGen,
		tableGen:   tableGen,
		entryIdx:   entryIdx,
		entries:    slots,
		keyArena:   arena,
		totalBytes: totalBytes,
	}
}

// ftsCacheSnapshot is an immutable copy-on-write snapshot of cached FTS indexes
// plus global and per-table mutation generations.
type ftsCacheSnapshot struct {
	gen        uint64
	allGen     uint64
	tableGen   bytemap.Table[uint64]
	entryIdx   bytemap.Table[uint32] // lazy: populated when len(entries) > ftsCacheInlineLimit
	entries    []ftsCacheSlot
	keyArena   []byte
	totalBytes int64
}

func (s *ftsCacheSnapshot) lookup(key ftsCacheKey) *ftsCacheEntry {
	if s == nil || len(s.entries) == 0 {
		return nil
	}
	if len(s.entries) <= ftsCacheInlineLimit {
		for i := range s.entries {
			sl := s.entries[i]
			if int(sl.tableLen) == len(key.table) &&
				int(sl.pathLen) == len(key.path) &&
				string(s.keyArena[sl.tableOff:sl.tableOff+sl.tableLen]) == key.table &&
				string(s.keyArena[sl.pathOff:sl.pathOff+sl.pathLen]) == key.path {
				return sl.entry
			}
		}
		return nil
	}
	var stackBuf [128]byte
	k := appendFTSCacheKey(stackBuf[:0], key.table, key.path)
	if idx, ok := s.entryIdx.Get(k); ok {
		return s.entries[idx].entry
	}
	return nil
}

func (s *ftsCacheSnapshot) effectiveGen(table string) uint64 {
	if s == nil {
		return 0
	}
	if s.tableGen.Len() != 0 {
		if g, ok := s.tableGen.GetString(table); ok && g > s.allGen {
			return g
		}
	}
	return s.allGen
}

// ftsIndexCache is a bounded, generation-invalidated, lock-free-read atomic COW
// cache of compiled tin.Index instances per (table, path) with LRU eviction,
// per-table invalidation, and per-(table, path, generation) singleflight build
// deduplication.
//
// Warm reads perform a single atomic pointer load and slice/bytemap lookup with
// zero locks and zero allocations. Mutations call invalidate() or
// invalidateTable() after committing to the shard database and before replying
// to the client so stale reads are impossible.
type ftsIndexCache struct {
	// builds and clock are first to guarantee 8-byte alignment on 32-bit targets.
	builds     atomic.Uint64
	clock      atomic.Uint64
	mu         sync.Mutex
	maxEntries int
	maxBytes   int64
	inflight   bytemap.Table[*ftsFlightCall] // keyed by generation, table and path
	_          cpu.CacheLinePad
	snap       atomic.Pointer[ftsCacheSnapshot]
	_          cpu.CacheLinePad
}

func newFTSIndexCache() *ftsIndexCache {
	return newFTSIndexCacheWithLimits(ftsDefaultMaxCacheEntries, ftsDefaultMaxCacheBytes)
}

func newFTSIndexCacheWithLimits(maxEntries int, maxBytes int64) *ftsIndexCache {
	c := &ftsIndexCache{
		maxEntries: maxEntries,
		maxBytes:   maxBytes,
	}
	c.snap.Store(&ftsCacheSnapshot{gen: 1, allGen: 1})
	return c
}

// get returns the cached entry for key (or nil on miss) together with the
// effective mutation generation for key.table observed by this lookup.
func (c *ftsIndexCache) get(key ftsCacheKey) (*ftsCacheEntry, uint64) {
	if c == nil {
		return nil, 0
	}
	snap := c.snap.Load()
	if snap == nil {
		return nil, 0
	}
	entry := snap.lookup(key)
	if entry != nil {
		entry.touch()
	}
	return entry, snap.effectiveGen(key.table)
}

// putIfGenLocked publishes only if the table has not changed during the build.
// The caller holds c.mu. The builder can still use an uncached result.
func (c *ftsIndexCache) putIfGenLocked(key ftsCacheKey, gen uint64, entry *ftsCacheEntry) *ftsCacheEntry {
	cur := c.snap.Load()
	if cur == nil || cur.effectiveGen(key.table) != gen {
		return entry
	}
	if existing := cur.lookup(key); existing != nil {
		existing.touch()
		return existing
	}
	if entry == nil {
		return nil
	}
	entryBytes := estimateFTSEntryBytes(entry)
	entry.approxBytes = entryBytes
	maxEntries := c.maxEntries
	if maxEntries <= 0 {
		maxEntries = ftsDefaultMaxCacheEntries
	}
	maxBytes := c.maxBytes
	if maxBytes <= 0 {
		maxBytes = ftsDefaultMaxCacheBytes
	}
	if entryBytes > maxBytes {
		return entry
	}
	entry.lastAccess.Store(c.clock.Add(1))

	tmpArena := make([]byte, len(cur.keyArena)+len(key.table)+len(key.path))
	copy(tmpArena, cur.keyArena)
	newTOff := uint32(len(cur.keyArena))
	copy(tmpArena[newTOff:], key.table)
	newPOff := newTOff + uint32(len(key.table))
	copy(tmpArena[newPOff:], key.path)

	next := make([]ftsCacheSlot, len(cur.entries)+1)
	copy(next, cur.entries)
	next[len(cur.entries)] = ftsCacheSlot{
		tableOff: newTOff,
		tableLen: uint32(len(key.table)),
		pathOff:  newPOff,
		pathLen:  uint32(len(key.path)),
		entry:    entry,
	}
	totalBytes := cur.totalBytes + entryBytes

	for len(next) > maxEntries || totalBytes > maxBytes {
		for i := range next {
			if next[i].entry != entry && next[i].entry.ref.Swap(false) {
				next[i].entry.lastAccess.Store(c.clock.Add(1))
			}
		}
		var (
			victimIdx int
			victimTS  uint64
			found     bool
		)
		for i := range next {
			if next[i].entry == entry {
				continue
			}
			ts := next[i].entry.lastAccess.Load()
			if !found || ts < victimTS ||
				(ts == victimTS && compareFTSSlotKeys(tmpArena, next[i], next[victimIdx]) < 0) {
				victimIdx = i
				victimTS = ts
				found = true
			}
		}
		if !found {
			break
		}
		totalBytes -= next[victimIdx].entry.approxBytes
		last := len(next) - 1
		next[victimIdx] = next[last]
		next = next[:last]
	}

	c.snap.Store(buildFTSCacheSnapshot(cur.gen, cur.allGen, cur.tableGen, next, tmpArena))
	return entry
}

// getOrBuild returns the cached entry for key or deduplicates concurrent cold
// builds for the same (table, path, table-generation) so N simultaneous cold
// queries execute a single document scan and tin.Index build.
func (c *ftsIndexCache) getOrBuild(
	ctx context.Context,
	key ftsCacheKey,
	build func(context.Context) (*ftsCacheEntry, *ShardResponse),
) (*ftsCacheEntry, *ShardResponse) {
	if c == nil {
		return build(ctx)
	}
	for {
		if entry, _ := c.get(key); entry != nil {
			return entry, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, classifyError(err)
		}

		c.mu.Lock()
		cur := c.snap.Load()
		if existing := cur.lookup(key); existing != nil {
			c.mu.Unlock()
			existing.touch()
			return existing, nil
		}
		gen := cur.effectiveGen(key.table)
		var buf [128]byte
		flightKey := binary.LittleEndian.AppendUint64(buf[:0], gen)
		flightKey = appendFTSCacheKey(flightKey, key.table, key.path)
		if call, exists := c.inflight.Get(flightKey); exists {
			c.mu.Unlock()
			select {
			case <-call.done:
				if call.entry != nil {
					return call.entry, nil
				}
				if err := ctx.Err(); err != nil {
					return nil, classifyError(err)
				}
				if call.leaderCanceled {
					continue
				}
				return nil, call.errResp
			case <-ctx.Done():
				return nil, classifyError(ctx.Err())
			}
		}
		call := &ftsFlightCall{done: make(chan struct{})}
		c.inflight.Put(flightKey, call)
		c.mu.Unlock()
		return c.buildIndex(ctx, key, gen, flightKey, call, build)
	}
}

// A canceled or panicking builder wakes its waiters to elect a new leader.
// Publish before closing done so all waiters observe the same result.
func (c *ftsIndexCache) buildIndex(
	ctx context.Context,
	key ftsCacheKey,
	gen uint64,
	flightKey []byte,
	call *ftsFlightCall,
	build func(context.Context) (*ftsCacheEntry, *ShardResponse),
) (entry *ftsCacheEntry, errResp *ShardResponse) {
	completed := false
	defer func() {
		c.mu.Lock()
		switch {
		case !completed:
			call.leaderCanceled = true
		case errResp != nil:
			call.errResp = errResp
			call.leaderCanceled = ctx.Err() != nil
			entry = nil
		default:
			entry = c.putIfGenLocked(key, gen, entry)
			call.entry = entry
		}
		c.inflight.Delete(flightKey)
		close(call.done)
		c.mu.Unlock()
	}()
	entry, errResp = build(ctx)
	completed = true
	return entry, errResp
}

// invalidate advances the global mutation generation and drops all cached entries.
func (c *ftsIndexCache) invalidate() {
	if c == nil {
		return
	}
	c.mu.Lock()
	cur := c.snap.Load()
	var nextGen uint64 = 1
	if cur != nil {
		nextGen = cur.gen + 1
	}
	c.snap.Store(&ftsCacheSnapshot{gen: nextGen, allGen: nextGen})
	c.mu.Unlock()
}

// invalidateTable advances the mutation generation for table and drops only
// cached entries belonging to table, keeping entries for all other tables warm.
// An empty table name falls back to full invalidation.
func (c *ftsIndexCache) invalidateTable(table string) {
	if c == nil {
		return
	}
	if table == "" {
		c.invalidate()
		return
	}
	c.mu.Lock()
	cur := c.snap.Load()
	if cur == nil {
		cur = &ftsCacheSnapshot{allGen: 1}
	}
	nextGen := cur.gen + 1
	var nextEntries []ftsCacheSlot
	for _, sl := range cur.entries {
		if string(cur.keyArena[sl.tableOff:sl.tableOff+sl.tableLen]) == table {
			continue
		}
		if nextEntries == nil {
			nextEntries = make([]ftsCacheSlot, 0, len(cur.entries))
		}
		nextEntries = append(nextEntries, sl)
	}
	var nextTableGen bytemap.Table[uint64]
	nextTableGen.Reserve(cur.tableGen.Len() + 1)
	cur.tableGen.Iterate(func(k []byte, g uint64) bool {
		if g > cur.allGen {
			nextTableGen.Put(k, g)
		}
		return true
	})
	nextTableGen.PutString(table, nextGen)
	c.snap.Store(buildFTSCacheSnapshot(nextGen, cur.allGen, nextTableGen, nextEntries, cur.keyArena))
	c.mu.Unlock()
}

// invalidateFTSCache invalidates all of the server's cached FTS indexes after a
// committed mutation or server shutdown. Safe on nil server or cache.
func (s *Server) invalidateFTSCache() {
	if s != nil && s.ftsCache != nil {
		s.ftsCache.invalidate()
	}
}

// invalidateFTSCacheTable invalidates only the server's cached FTS indexes for
// table, leaving indexes for unrelated tables warm. Safe on nil server or cache.
func (s *Server) invalidateFTSCacheTable(table string) {
	if s != nil && s.ftsCache != nil {
		s.ftsCache.invalidateTable(table)
	}
}
