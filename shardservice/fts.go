package shardservice

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"golang.org/x/sys/cpu"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	ftsBM25K1 = 1.2
	ftsBM25B  = 0.75
	// idf(1, 1) = ln(1 + (1 - 1 + 0.5) / (1 + 0.5)) = ln(4/3).
	ftsOneDocIDF = 0.2876820724517809 // math.Log(4.0 / 3.0)

	ftsNoDocID = tin.DocID(math.MaxUint64)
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

// ftsFlightKey deduplicates concurrent cold builds for one (table, path) at a
// specific table mutation generation.
type ftsFlightKey struct {
	table string
	path  string
	gen   uint64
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

const (
	ftsCacheInlineLimit = 8
)

type ftsCacheSlot struct {
	tableOff uint32
	tableLen uint32
	pathOff  uint32
	pathLen  uint32
	entry    *ftsCacheEntry
}

func appendFTSCacheKey(dst []byte, table, path string) []byte {
	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(table)))
	dst = append(dst, lenBuf[:]...)
	dst = append(dst, table...)
	dst = append(dst, path...)
	return dst
}

func appendFTSFlightKey(dst []byte, gen uint64, table, path string) []byte {
	var hdr [12]byte
	binary.LittleEndian.PutUint64(hdr[:8], gen)
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(len(table)))
	dst = append(dst, hdr[:]...)
	dst = append(dst, table...)
	dst = append(dst, path...)
	return dst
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
			k := keyBuf[:0]
			var lenBuf [4]byte
			binary.LittleEndian.PutUint32(lenBuf[:], sl.tableLen)
			k = append(k, lenBuf[:]...)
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

type ftsFlightSlot struct {
	key  ftsFlightKey
	call *ftsFlightCall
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
	builds      atomic.Uint64
	clock       atomic.Uint64
	mu          sync.Mutex
	maxEntries  int
	maxBytes    int64
	inflightIdx bytemap.Table[uint32]
	inflight    []ftsFlightSlot
	_           cpu.CacheLinePad
	snap        atomic.Pointer[ftsCacheSnapshot]
	_           cpu.CacheLinePad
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

// putIfGen publishes entry under key only if key.table is still at gen.
// If a concurrent write advanced the table or global generation while entry was
// being built, entry is returned uncached so a stale snapshot can never poison
// the cache. When publishing exceeds maxEntries or maxBytes, least-recently-used
// entries are evicted.
func (c *ftsIndexCache) putIfGen(key ftsCacheKey, gen uint64, entry *ftsCacheEntry) *ftsCacheEntry {
	if c == nil {
		return entry
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.putIfGenLocked(key, gen, entry)
}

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
	var totalBytes int64
	for i := range cur.entries {
		totalBytes += cur.entries[i].entry.approxBytes
	}
	next[len(cur.entries)] = ftsCacheSlot{
		tableOff: newTOff,
		tableLen: uint32(len(key.table)),
		pathOff:  newPOff,
		pathLen:  uint32(len(key.path)),
		entry:    entry,
	}
	totalBytes += entryBytes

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
		if cur != nil {
			if existing := cur.lookup(key); existing != nil {
				c.mu.Unlock()
				existing.touch()
				return existing, nil
			}
		}
		gen := cur.effectiveGen(key.table)
		fk := ftsFlightKey{table: key.table, path: key.path, gen: gen}
		var fkBuf [128]byte
		fkBytes := appendFTSFlightKey(fkBuf[:0], gen, key.table, key.path)
		if idx, exists := c.inflightIdx.Get(fkBytes); exists {
			call := c.inflight[idx].call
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
		c.inflightIdx.Put(fkBytes, uint32(len(c.inflight)))
		c.inflight = append(c.inflight, ftsFlightSlot{key: fk, call: call})
		c.mu.Unlock()

		var (
			built   *ftsCacheEntry
			errResp *ShardResponse
		)
		completed := false
		func() {
			defer func() {
				c.mu.Lock()
				if !completed {
					call.leaderCanceled = true
				} else if errResp == nil {
					call.entry = c.putIfGenLocked(key, gen, built)
				} else {
					call.errResp = errResp
					call.leaderCanceled = ctx.Err() != nil
				}
				var delBuf [128]byte
				delBytes := appendFTSFlightKey(delBuf[:0], fk.gen, fk.table, fk.path)
				if idx, ok := c.inflightIdx.Delete(delBytes); ok {
					lastIdx := len(c.inflight) - 1
					if int(idx) != lastIdx {
						last := c.inflight[lastIdx]
						c.inflight[idx] = last
						lastBytes := appendFTSFlightKey(delBuf[:0], last.key.gen, last.key.table, last.key.path)
						c.inflightIdx.Put(lastBytes, idx)
					}
					c.inflight[lastIdx] = ftsFlightSlot{}
					c.inflight = c.inflight[:lastIdx]
					if len(c.inflight) == 0 {
						c.inflightIdx.Reset()
					}
				}
				close(call.done)
				c.mu.Unlock()
			}()
			built, errResp = build(ctx)
			completed = true
		}()
		if errResp != nil {
			return nil, errResp
		}
		return call.entry, nil
	}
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
	var nextGen uint64 = 1
	var allGen uint64 = 1
	prevTableGenLen := 0
	if cur != nil {
		nextGen = cur.gen + 1
		allGen = cur.allGen
		prevTableGenLen = cur.tableGen.Len()
	}
	var nextEntries []ftsCacheSlot
	if cur != nil && len(cur.entries) != 0 {
		for _, sl := range cur.entries {
			if int(sl.tableLen) == len(table) &&
				string(cur.keyArena[sl.tableOff:sl.tableOff+sl.tableLen]) == table {
				continue
			}
			if nextEntries == nil {
				nextEntries = make([]ftsCacheSlot, 0, len(cur.entries))
			}
			nextEntries = append(nextEntries, sl)
		}
	}
	var nextTableGen bytemap.Table[uint64]
	nextTableGen.Reserve(prevTableGenLen + 1)
	if cur != nil && cur.tableGen.Len() != 0 {
		cur.tableGen.Iterate(func(k []byte, g uint64) bool {
			if g > allGen {
				nextTableGen.Put(k, g)
			}
			return true
		})
	}
	nextTableGen.PutString(table, nextGen)
	var srcArena []byte
	if cur != nil {
		srcArena = cur.keyArena
	}
	c.snap.Store(buildFTSCacheSnapshot(nextGen, allGen, nextTableGen, nextEntries, srcArena))
	c.mu.Unlock()
}

// generation returns the current shard FTS cache mutation generation.
func (c *ftsIndexCache) generation() uint64 {
	if c == nil {
		return 0
	}
	if snap := c.snap.Load(); snap != nil {
		return snap.gen
	}
	return 0
}

// tableGeneration returns the effective mutation generation for table.
func (c *ftsIndexCache) tableGeneration(table string) uint64 {
	if c == nil {
		return 0
	}
	return c.snap.Load().effectiveGen(table)
}

// entryCount returns the number of currently cached FTS entries.
func (c *ftsIndexCache) entryCount() int {
	if c == nil {
		return 0
	}
	if snap := c.snap.Load(); snap != nil {
		return len(snap.entries)
	}
	return 0
}

// approxBytes returns the approximate retained byte footprint of cached entries.
func (c *ftsIndexCache) approxBytes() int64 {
	if c == nil {
		return 0
	}
	if snap := c.snap.Load(); snap != nil {
		return snap.totalBytes
	}
	return 0
}

// buildCount returns the cumulative number of full table scans performed to
// populate the cache.
func (c *ftsIndexCache) buildCount() uint64 {
	if c == nil {
		return 0
	}
	return c.builds.Load()
}

// matchSQL resolves the cached entry matching req.SQL's FROM table and FTS
// match path (or projected text column when no `==>` operator is present).
// Returns nil if no matching cached entry exists.
func (c *ftsIndexCache) matchSQL(sqlText, textColName string) *ftsCacheEntry {
	if c == nil {
		return nil
	}
	snap := c.snap.Load()
	if snap == nil || len(snap.entries) == 0 {
		return nil
	}
	table, alias := ftsExtractFromTableAndAlias(sqlText)
	if table == "" {
		return nil
	}
	// Match against the exact `<path> ==>` operand when present so we never
	// bind to a different cached column on the same table.
	if matchPath := ftsExtractMatchPath(sqlText); matchPath != "" {
		for _, sl := range snap.entries {
			t := string(snap.keyArena[sl.tableOff : sl.tableOff+sl.tableLen])
			p := string(snap.keyArena[sl.pathOff : sl.pathOff+sl.pathLen])
			if t == table && ftsPathMatchesJSONPointer(matchPath, table, alias, p) {
				sl.entry.touch()
				return sl.entry
			}
		}
		return nil
	}
	// Fallback when SQL has no `==>` operator: match by projected text column.
	if textColName != "" && textColName != "__fts_text" {
		for _, sl := range snap.entries {
			t := string(snap.keyArena[sl.tableOff : sl.tableOff+sl.tableLen])
			p := string(snap.keyArena[sl.pathOff : sl.pathOff+sl.pathLen])
			if t == table && ftsPathMatchesJSONPointer(textColName, table, alias, p) {
				sl.entry.touch()
				return sl.entry
			}
		}
		return nil
	}
	var (
		matched *ftsCacheEntry
		count   int
	)
	for _, sl := range snap.entries {
		if int(sl.tableLen) == len(table) &&
			string(snap.keyArena[sl.tableOff:sl.tableOff+sl.tableLen]) == table {
			matched = sl.entry
			count++
		}
	}
	if count == 1 {
		matched.touch()
		return matched
	}
	return nil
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

// ftsDocScoreEntry is a pointer-free open-addressed hash slot mapping tin.DocID
// to its BM25 score with a generation stamp for O(1) reset between queries.
type ftsDocScoreEntry struct {
	doc   tin.DocID
	score float64
	gen   uint32
}

type ftsBP128TermInfo struct {
	hash uint64
	idf  float64
	tf   uint32
}

// ftsConnScratch holds per-connection reusable buffers for FTS Phase-1 stats
// and Phase-2 global scoring. Each shardConn is single-goroutine, so no locks
// are needed.
type ftsConnScratch struct {
	ss           tin.ShardStats
	gs           tin.GlobalStats
	encBuf       []byte
	scoredBuf    []tin.Scored
	rowDocIDs    []tin.DocID
	scores       []float64
	order        []int
	keptBuf      []float64
	spelledBuf   []byte
	cellsBuf     []query.Cell
	colsBuf      []Column
	docScores    []ftsDocScoreEntry
	docScoreGen  uint32
	bp128Query   pgfts.TSQuery
	bp128Scratch pgfts.BP128Scratch
	bp128Stats   pgfts.BP128ShardStats
	bp128Hits    []pgfts.BM25Hit
	bp128DFs     []uint64
	bp128Terms   []ftsBP128TermInfo
	bp128TokBuf  []int32
	statsCols    [1]Column
	statsCell    [1]Cell
	statsRow     [1][]Cell
	statsResp    ShardResponse
}

// buildFTSCacheEntry performs one paginated document scan over table, indexes
// all non-null text values at ptr into a sealed tin.Index, and builds a bounded
// text->DocID map for Phase-2 global scoring.
func (c *shardConn) buildFTSCacheEntry(
	ctx context.Context,
	table string,
	ptr vibejson.CompiledPointer,
) (*ftsCacheEntry, *ShardResponse) {
	ix := tin.NewIndex()
	bp128Builder := pgfts.NewBP128Builder(pgfts.ConfigSimple)
	bp128Compat := true
	textToDoc := bytemap.NewTable[tin.DocID](0)
	textBytes := 0
	var indexedBytes int64
	trackText := true

	var (
		after []byte
		docID tin.DocID
	)
	const (
		scanPageRows  = 4096
		scanPageBytes = 64 << 20
	)
	for {
		if err := ctx.Err(); err != nil {
			return nil, classifyError(err)
		}
		next, complete, scanErr := c.sess.ScanDocumentsAfter(
			ctx, table, after, scanPageRows, scanPageBytes,
			func(_, document []byte) error {
				val, parseErr := vibejson.Parse(document)
				if parseErr != nil {
					return parseErr
				}
				cell, found, ptrErr := val.PointerCompiled(ptr)
				if ptrErr != nil {
					return ptrErr
				}
				if !found {
					return nil
				}
				text, ok := cell.Text()
				if !ok {
					return nil
				}
				ix.AddBytes(docID, byteview.Bytes(text))
				if bp128Compat {
					if isBP128SimpleASCII(text) {
						bp128Builder.AddDocBytes(byteview.Bytes(text))
					} else {
						bp128Compat = false
						bp128Builder = nil
					}
				}
				indexedBytes += int64(len(text))
				if trackText {
					tb := byteview.Bytes(text)
					if !textToDoc.Has(tb) {
						if textBytes+len(tb) > ftsMaxCachedTextBytes {
							trackText = false
							textToDoc = nil
						} else {
							textToDoc.Put(tb, docID)
							textBytes += len(tb)
						}
					}
				}
				docID++
				return nil
			},
		)
		if scanErr != nil {
			if errors.Is(scanErr, sqldriver.ErrDocumentScanPageTooSmall) {
				return nil, NewErrorResponse(ErrorResourceLimit, scanErr.Error())
			}
			return nil, classifyError(scanErr)
		}
		if complete {
			break
		}
		after = next
	}

	ix.Seal()
	var bp128 *pgfts.BP128Index
	if bp128Compat && bp128Builder != nil && docID > 0 {
		bp128 = bp128Builder.Build()
	}
	if c.server != nil && c.server.ftsCache != nil {
		c.server.ftsCache.builds.Add(1)
	}
	approxBytes := int64(ftsEntryBaseApproxBytes) + indexedBytes + int64(docID)*24
	if bp128 != nil {
		approxBytes += int64(bp128.MarshalSize())
	}
	if textToDoc != nil {
		approxBytes += int64(textToDoc.ArenaBytes()) + int64(textToDoc.SlotCount())*25
	}
	return &ftsCacheEntry{
		ix:          ix,
		bp128:       bp128,
		textToDoc:   textToDoc,
		approxBytes: approxBytes,
	}, nil
}

// executeFTSStats collects exact shard-local BM25 corpus statistics
// (tin.ShardStats) for (Table, Path, Query) over the shard's snapshot and
// returns the compact binary wire encoding in resp.Records[0][0].Bytes.
//
// On warm reads, stats are served directly from the generation-invalidated
// cached tin.Index in O(query terms) with zero document scans. Concurrent cold
// queries for the same (table, path, generation) share a single index build.
func (c *shardConn) executeFTSStats(req *ShardRequest) *ShardResponse {
	if req.ExecutionMode != ExecutionReadOnly || req.SQL != "" || len(req.Params) != 0 ||
		!req.FTSStats.present() || !req.FTSStats.canonical() {
		return NewErrorResponse(ErrorMalformedRequest, "shardservice: invalid FTS stats request")
	}
	if err := c.server.baseCtx.Err(); err != nil {
		return classifyError(err)
	}

	key := ftsCacheKey{table: req.FTSStats.Table, path: req.FTSStats.Path}
	entry, _ := c.server.ftsCache.get(key)
	if entry == nil {
		ptr, err := vibejson.CompilePointer(req.FTSStats.Path)
		if err != nil {
			return NewErrorResponse(ErrorMalformedRequest, "shardservice: invalid FTS JSON pointer: "+err.Error())
		}
		ctx, cancel := c.server.requestContext(req)
		var errResp *ShardResponse
		entry, errResp = c.server.ftsCache.getOrBuild(
			ctx, key,
			func(buildCtx context.Context) (*ftsCacheEntry, *ShardResponse) {
				return c.buildFTSCacheEntry(buildCtx, req.FTSStats.Table, ptr)
			},
		)
		cancel()
		if errResp != nil {
			return errResp
		}
	}

	q, err := entry.ix.ParseTINQL(req.FTSStats.Query)
	if err != nil {
		return classifyError(err)
	}

	if ftsIsPureTermQuery(q) {
		var termBuf [16]uint64
		terms := ftsExtractSortedUniqueTerms(q, termBuf[:0])
		tin.CollectShardStats(req.FTSStats.ShardID, entry.ix, terms, &c.fts.ss)
	} else {
		ftsCollectPreorderShardStats(req.FTSStats.ShardID, entry.ix, q, &c.fts.ss)
	}

	c.fts.encBuf = c.fts.ss.AppendEncode(c.fts.encBuf[:0])
	c.fts.statsCols[0] = Column{Name: "__fts_stats", TypeOID: pgOIDJSON}
	c.fts.statsCell[0] = Cell{Bytes: c.fts.encBuf}
	c.fts.statsRow[0] = c.fts.statsCell[:]
	c.fts.statsResp = ShardResponse{
		Kind:    ResponseRecords,
		Columns: c.fts.statsCols[:],
		Records: c.fts.statsRow[:],
	}
	return &c.fts.statsResp
}

// applyFTSGlobalScore scores resp.Rows under the exact cluster-wide
// tin.GlobalStats carried by req.FTSGlobalScore, populates ScoreCols,
// optionally sorts and prunes to TopK, and optionally strips the hidden TextCol.
//
// On warm reads, pure-term queries execute Block-Max WAND directly against the
// shard's cached sealed tin.Index without rebuilding an index over resp.Rows.
func (c *shardConn) applyFTSGlobalScore(req *ShardRequest, resp *ShardResponse) *ShardResponse {
	cfg := &req.FTSGlobalScore
	numCols := len(resp.Columns)
	if int(cfg.TextCol) >= numCols {
		return NewErrorResponse(ErrorMalformedRequest, "shardservice: FTS text column out of range")
	}
	for _, sc := range cfg.ScoreCols {
		if int(sc) >= numCols {
			return NewErrorResponse(ErrorMalformedRequest, "shardservice: FTS score column out of range")
		}
	}

	if err := c.fts.gs.Decode(cfg.GlobalStats); err != nil {
		return NewErrorResponse(ErrorMalformedRequest, "shardservice: invalid FTS GlobalStats: "+err.Error())
	}

	n := resp.Rows.Len()
	textCol := int(cfg.TextCol)
	if n == 0 {
		if cfg.StripTextCol {
			c.fts.colsBuf = removeColumnAtInto(c.fts.colsBuf, resp.Columns, textCol)
			resp.Columns = c.fts.colsBuf
		}
		return resp
	}

	if cap(c.fts.scores) < n {
		c.fts.scores = make([]float64, n)
	} else {
		c.fts.scores = c.fts.scores[:n]
		clear(c.fts.scores)
	}
	scores := c.fts.scores
	gs := &c.fts.gs

	if gs.DocCount > 0 {
		scoredFast := false

		// Fast path: reuse the shard's cached sealed tin.Index with Block-Max WAND.
		var textColName string
		if textCol < len(resp.Columns) {
			textColName = resp.Columns[textCol].Name
		}
		if entry := c.server.ftsCache.matchSQL(req.SQL, textColName); entry != nil && entry.textToDoc != nil {
			q, err := entry.ix.ParseTINQL(cfg.Query)
			if err != nil {
				return classifyError(err)
			}
			if ftsIsPureTermQuery(q) {
				if cap(c.fts.rowDocIDs) < n {
					c.fts.rowDocIDs = make([]tin.DocID, n)
				} else {
					c.fts.rowDocIDs = c.fts.rowDocIDs[:n]
				}
				rowDocIDs := c.fts.rowDocIDs
				allFound := true
				for i, cell := range resp.Rows.Column(textCol) {
					s, ok := cell.Text()
					if !ok {
						rowDocIDs[i] = ftsNoDocID
						continue
					}
					if id, found := entry.textToDoc.Get(byteview.Bytes(s)); found {
						rowDocIDs[i] = id
					} else {
						allFound = false
						break
					}
				}
				if allFound {
					// When pruning to TopK descending, probe Block-Max WAND with K+1
					// hits so we skip the bulk of the posting lists while proving no
					// unvisited doc can tie or beat the K-th result.
					if cfg.OrderByScore && !cfg.ScoreAsc && cfg.TopK > 0 && uint64(n) > uint64(cfg.TopK) {
						wantK := int(cfg.TopK)
						searchK := wantK + 1
						if wantK == math.MaxInt {
							searchK = wantK
						}
						if order, allMatched, handled := c.tryScoreTopKWithBP128(
							entry, cfg.Query, searchK, wantK, rowDocIDs, resp.Rows.Column(textCol), gs, scores,
						); handled {
							if allMatched {
								scoredFast = true
							} else {
								return c.finishFTSOrdered(resp, cfg, scores, order)
							}
						}
						if !scoredFast {
							if scored, ok := tin.SearchShardWithGlobalStats(entry.ix, q, searchK, gs, c.fts.scoredBuf[:0]); ok {
								c.fts.scoredBuf = scored
								c.fts.populateScoresFromHits(scored, rowDocIDs, scores)
								if len(scored) < searchK {
									// All matching docs in the shard were returned.
									scoredFast = true
								} else {
									cutoff := scored[searchK-1].Score
									order := c.fts.order[:0]
									for i := range n {
										if scores[i] > cutoff {
											order = append(order, i)
										}
									}
									c.fts.order = order
									if len(order) >= wantK {
										slices.SortStableFunc(order, func(a, b int) int {
											if scores[a] > scores[b] {
												return -1
											}
											if scores[a] < scores[b] {
												return 1
											}
											return 0
										})
										return c.finishFTSOrdered(resp, cfg, scores, order[:wantK])
									}
									clear(scores)
								}
							}
						}
					}
					if !scoredFast {
						if scored, ok := tin.SearchShardWithGlobalStats(entry.ix, q, entry.ix.Docs(), gs, c.fts.scoredBuf[:0]); ok {
							c.fts.scoredBuf = scored
							c.fts.populateScoresFromHits(scored, rowDocIDs, scores)
							scoredFast = true
						}
					}
				}
			}
		}

		// Fallback path: build a local tin.Index over matching rows only
		// (cache miss, newly written text, or non-pure-term TINQL query).
		if !scoredFast {
			ix := tin.NewIndex()
			for i, cell := range resp.Rows.Column(textCol) {
				if s, ok := cell.Text(); ok {
					ix.AddBytes(tin.DocID(i), byteview.Bytes(s))
				}
			}

			q, err := ix.ParseTINQL(cfg.Query)
			if err != nil {
				return classifyError(err)
			}

			if ftsIsPureTermQuery(q) {
				searchK := n
				topKPrune := cfg.OrderByScore && !cfg.ScoreAsc && cfg.TopK > 0 && uint64(n) > uint64(cfg.TopK)
				if topKPrune {
					searchK = int(cfg.TopK)
				}
				if scored, ok := tin.SearchShardWithGlobalStats(ix, q, searchK, gs, c.fts.scoredBuf[:0]); ok {
					c.fts.scoredBuf = scored
					if topKPrune && len(scored) == searchK {
						order := c.fts.order[:0]
						for _, hit := range scored {
							idx := int(hit.Doc)
							scores[idx] = hit.Score
							order = append(order, idx)
						}
						c.fts.order = order
						return c.finishFTSOrdered(resp, cfg, scores, order)
					}
					for _, hit := range scored {
						if int(hit.Doc) < len(scores) {
							scores[hit.Doc] = hit.Score
						}
					}
					scoredFast = true
				}
			}
			if !scoredFast {
				for i, cell := range resp.Rows.Column(textCol) {
					if s, ok := cell.Text(); ok {
						scores[i] = ftsScoreDocWithGlobalStats(byteview.Bytes(s), q, gs)
					}
				}
			}
		}
	}

	if cfg.OrderByScore {
		if cap(c.fts.order) < n {
			c.fts.order = make([]int, n)
		} else {
			c.fts.order = c.fts.order[:n]
		}
		order := c.fts.order
		for i := range order {
			order[i] = i
		}
		if cfg.ScoreAsc {
			slices.SortStableFunc(order, func(a, b int) int {
				if scores[a] < scores[b] {
					return -1
				}
				if scores[a] > scores[b] {
					return 1
				}
				return 0
			})
		} else {
			slices.SortStableFunc(order, func(a, b int) int {
				if scores[a] > scores[b] {
					return -1
				}
				if scores[a] < scores[b] {
					return 1
				}
				return 0
			})
		}
		keep := n
		if cfg.TopK > 0 && uint64(keep) > uint64(cfg.TopK) {
			keep = int(cfg.TopK)
		}
		return c.finishFTSOrdered(resp, cfg, scores, order[:keep])
	}

	return c.finishFTSRows(resp, cfg, scores)
}

// finishFTSOrdered keeps the rows of order, in that order.
func (c *shardConn) finishFTSOrdered(
	resp *ShardResponse,
	cfg *FTSGlobalScoreRequest,
	scores []float64,
	order []int,
) *ShardResponse {
	resp.Rows = resp.Rows.Select(order)
	if cap(c.fts.keptBuf) < len(order) {
		c.fts.keptBuf = make([]float64, len(order))
	} else {
		c.fts.keptBuf = c.fts.keptBuf[:len(order)]
	}
	kept := c.fts.keptBuf
	for i, row := range order {
		kept[i] = scores[row]
	}
	return c.finishFTSRows(resp, cfg, kept)
}

// finishFTSRows fills the score columns, one score per row, and drops the text
// column when the caller does not want it.
func (c *shardConn) finishFTSRows(resp *ShardResponse, cfg *FTSGlobalScoreRequest, scores []float64) *ShardResponse {
	if len(cfg.ScoreCols) != 0 && len(scores) != 0 {
		needBytes := len(scores) * 24
		if cap(c.fts.spelledBuf) < needBytes {
			c.fts.spelledBuf = make([]byte, 0, needBytes)
		} else {
			c.fts.spelledBuf = c.fts.spelledBuf[:0]
		}
		spelled := c.fts.spelledBuf
		if cap(c.fts.cellsBuf) < len(scores) {
			c.fts.cellsBuf = make([]query.Cell, len(scores))
		} else {
			c.fts.cellsBuf = c.fts.cellsBuf[:len(scores)]
		}
		cells := c.fts.cellsBuf
		for i, score := range scores {
			if math.IsNaN(score) || math.IsInf(score, 0) {
				score = 0
			}
			if n := int64(score); math.Abs(score) < 1<<53 && float64(n) == score {
				cells[i] = query.Int64Cell(n)
				continue
			}
			start := len(spelled)
			spelled = strconv.AppendFloat(spelled, score, 'f', -1, 64)
			cells[i] = query.FloatSpellingCell(score, spelled[start:len(spelled):len(spelled)])
		}
		c.fts.spelledBuf = spelled
		for _, col := range cfg.ScoreCols {
			resp.Rows.SetColumn(int(col), cells)
		}
	}
	if cfg.StripTextCol {
		textCol := int(cfg.TextCol)
		c.fts.colsBuf = removeColumnAtInto(c.fts.colsBuf, resp.Columns, textCol)
		resp.Columns = c.fts.colsBuf
		resp.Rows = resp.Rows.DropColumn(textCol)
	}
	return resp
}

// populateScoresFromHits maps tin.Scored hits from a cached index onto
// resp.Rows via rowDocIDs. Uses zero-alloc linear scan for small hit sets
// (typical Top-K) and a reusable pointer-free generation-stamped open-addressed
// hash table for larger sets.
func (s *ftsConnScratch) populateScoresFromHits(scored []tin.Scored, rowDocIDs []tin.DocID, scores []float64) {
	if len(scored) == 0 {
		return
	}
	if len(scored) <= 16 {
		for i, docID := range rowDocIDs {
			if docID == ftsNoDocID {
				continue
			}
			for _, hit := range scored {
				if hit.Doc == docID {
					scores[i] = hit.Score
					break
				}
			}
		}
		return
	}
	// Size power-of-2 table at <= 50% load factor for fast linear probing.
	need := len(scored) * 2
	tableLen := len(s.docScores)
	if tableLen < need {
		tableLen = 64
		for tableLen < need {
			tableLen <<= 1
		}
		s.docScores = make([]ftsDocScoreEntry, tableLen)
		s.docScoreGen = 0
	}
	s.docScoreGen++
	if s.docScoreGen == 0 {
		clear(s.docScores)
		s.docScoreGen = 1
	}
	gen := s.docScoreGen
	mask := uint64(tableLen - 1)
	table := s.docScores
	for _, hit := range scored {
		slot := int(ftsHashDocID(hit.Doc) & mask)
		for table[slot].gen == gen && table[slot].doc != hit.Doc {
			slot = (slot + 1) & int(mask)
		}
		table[slot] = ftsDocScoreEntry{doc: hit.Doc, score: hit.Score, gen: gen}
	}
	for i, docID := range rowDocIDs {
		if docID == ftsNoDocID {
			continue
		}
		slot := int(ftsHashDocID(docID) & mask)
		for table[slot].gen == gen {
			if table[slot].doc == docID {
				scores[i] = table[slot].score
				break
			}
			slot = (slot + 1) & int(mask)
		}
	}
}

func ftsHashDocID(doc tin.DocID) uint64 {
	return uint64(doc) * 0x9e3779b97f4a7c15
}

// ftsSkipSQLIgnored advances past a single-quoted string literal, double-quoted
// identifier, line comment (`-- ...`), or block comment (`/* ... */`) starting
// at sqlText[i]. Returns (newIndex, true) if something was skipped.
func ftsSkipSQLIgnored(sqlText string, i int) (int, bool) {
	n := len(sqlText)
	switch sqlText[i] {
	case '\'':
		i++
		for i < n {
			if sqlText[i] == '\'' {
				i++
				if i < n && sqlText[i] == '\'' {
					i++
					continue
				}
				break
			}
			i++
		}
		return i, true
	case '"':
		i++
		for i < n {
			if sqlText[i] == '"' {
				i++
				if i < n && sqlText[i] == '"' {
					i++
					continue
				}
				break
			}
			i++
		}
		return i, true
	case '-':
		if i+1 < n && sqlText[i+1] == '-' {
			i += 2
			for i < n && sqlText[i] != '\n' {
				i++
			}
			return i, true
		}
	case '/':
		if i+1 < n && sqlText[i+1] == '*' {
			i += 2
			for i+1 < n && !(sqlText[i] == '*' && sqlText[i+1] == '/') {
				i++
			}
			if i+1 < n {
				i += 2
			} else {
				i = n
			}
			return i, true
		}
	}
	return i, false
}

// ftsReadSQLIdent reads one SQL identifier (unquoted or double-quoted without
// escaped inner quotes) starting at sqlText[j] after skipping leading spaces.
// Returns (ident, nextIndex, ok).
func ftsReadSQLIdent(sqlText string, j int) (string, int, bool) {
	n := len(sqlText)
	for j < n && ftsIsSpace(sqlText[j]) {
		j++
	}
	if j >= n {
		return "", j, false
	}
	if sqlText[j] == '"' {
		j++
		start := j
		for j < n {
			if sqlText[j] == '"' {
				if j+1 < n && sqlText[j+1] == '"' {
					return "", j, false
				}
				return sqlText[start:j], j + 1, j > start
			}
			j++
		}
		return "", j, false
	}
	start := j
	for j < n && ftsIsIdentChar(sqlText[j]) {
		j++
	}
	return sqlText[start:j], j, j > start
}

func ftsIsClauseKeyword(tok string) bool {
	return strings.EqualFold(tok, "WHERE") ||
		strings.EqualFold(tok, "ORDER") ||
		strings.EqualFold(tok, "GROUP") ||
		strings.EqualFold(tok, "HAVING") ||
		strings.EqualFold(tok, "LIMIT") ||
		strings.EqualFold(tok, "OFFSET") ||
		strings.EqualFold(tok, "FETCH") ||
		strings.EqualFold(tok, "JOIN") ||
		strings.EqualFold(tok, "INNER") ||
		strings.EqualFold(tok, "LEFT") ||
		strings.EqualFold(tok, "RIGHT") ||
		strings.EqualFold(tok, "FULL") ||
		strings.EqualFold(tok, "CROSS") ||
		strings.EqualFold(tok, "ON") ||
		strings.EqualFold(tok, "USING") ||
		strings.EqualFold(tok, "UNION") ||
		strings.EqualFold(tok, "INTERSECT") ||
		strings.EqualFold(tok, "EXCEPT") ||
		strings.EqualFold(tok, "SET") ||
		strings.EqualFold(tok, "VALUES") ||
		strings.EqualFold(tok, "RETURNING")
}

// ftsExtractFromTableAndAlias extracts the first top-level FROM table
// identifier and optional table alias from sqlText without allocating.
func ftsExtractFromTableAndAlias(sqlText string) (table, alias string) {
	n := len(sqlText)
	depth := 0
	var prevNonSpace byte
	for i := 0; i < n; {
		if next, skipped := ftsSkipSQLIgnored(sqlText, i); skipped {
			prevNonSpace = sqlText[i]
			i = next
			continue
		}
		c := sqlText[i]
		switch c {
		case '(':
			depth++
			prevNonSpace = c
			i++
			continue
		case ')':
			if depth > 0 {
				depth--
			}
			prevNonSpace = c
			i++
			continue
		}
		if depth == 0 && prevNonSpace != '.' && (c == 'F' || c == 'f') && i+4 <= n &&
			(i == 0 || !ftsIsIdentChar(sqlText[i-1])) &&
			strings.EqualFold(sqlText[i:i+4], "FROM") &&
			(i+4 == n || !ftsIsIdentChar(sqlText[i+4])) {
			tbl, next, ok := ftsReadSQLIdent(sqlText, i+4)
			if !ok {
				return "", ""
			}
			tok, afterTok, hasTok := ftsReadSQLIdent(sqlText, next)
			if !hasTok {
				return tbl, ""
			}
			if strings.EqualFold(tok, "AS") {
				al, _, okAl := ftsReadSQLIdent(sqlText, afterTok)
				if okAl {
					return tbl, al
				}
				return tbl, ""
			}
			if !ftsIsClauseKeyword(tok) {
				return tbl, tok
			}
			return tbl, ""
		}
		if !ftsIsSpace(c) {
			prevNonSpace = c
		}
		i++
	}
	return "", ""
}

// ftsExtractMatchPath extracts the full dotted SQL path immediately preceding
// the first unquoted `==>` operator in sqlText without allocating.
func ftsExtractMatchPath(sqlText string) string {
	n := len(sqlText)
	idx := -1
	for i := 0; i < n; {
		if next, skipped := ftsSkipSQLIgnored(sqlText, i); skipped {
			i = next
			continue
		}
		if sqlText[i] == '=' && i+2 < n && sqlText[i+1] == '=' && sqlText[i+2] == '>' {
			idx = i
			break
		}
		i++
	}
	if idx <= 0 {
		return ""
	}
	end := idx
	for end > 0 && ftsIsSpace(sqlText[end-1]) {
		end--
	}
	if end == 0 {
		return ""
	}
	pos := end
	for {
		if pos == 0 {
			return ""
		}
		if sqlText[pos-1] == '"' {
			pos--
			segEnd := pos
			for pos > 0 && sqlText[pos-1] != '"' {
				pos--
			}
			if pos == 0 || pos == segEnd {
				return ""
			}
			pos-- // include opening '"'
		} else {
			segEnd := pos
			for pos > 0 && ftsIsIdentChar(sqlText[pos-1]) {
				pos--
			}
			if pos == segEnd {
				return ""
			}
		}
		// Check for a preceding `.` separating dotted path segments.
		j := pos
		for j > 0 && ftsIsSpace(sqlText[j-1]) {
			j--
		}
		if j > 0 && sqlText[j-1] == '.' {
			j--
			for j > 0 && ftsIsSpace(sqlText[j-1]) {
				j--
			}
			pos = j
			continue
		}
		break
	}
	return sqlText[pos:end]
}

// ftsPathMatchesJSONPointer reports whether sqlPath (e.g. `body`, `d.body`,
// `meta.body`, `d.meta.body`, `"meta"."body"`) refers to jsonPtr (e.g. `/body`,
// `/meta/body`) on table/alias, with zero allocations.
func ftsPathMatchesJSONPointer(sqlPath, table, alias, jsonPtr string) bool {
	if len(jsonPtr) < 2 || jsonPtr[0] != '/' {
		return false
	}
	if ftsDottedEqualsPointer(sqlPath, jsonPtr[1:]) {
		return true
	}
	first, rest, hasMore := ftsSplitFirstSQLPathSeg(sqlPath)
	if !hasMore {
		return false
	}
	if (alias != "" && first == alias) || (table != "" && first == table) {
		return ftsDottedEqualsPointer(rest, jsonPtr[1:])
	}
	return false
}

func ftsSplitFirstSQLPathSeg(sqlPath string) (seg, rest string, hasMore bool) {
	seg, next, ok := ftsReadSQLIdent(sqlPath, 0)
	if !ok {
		return "", "", false
	}
	for next < len(sqlPath) && ftsIsSpace(sqlPath[next]) {
		next++
	}
	if next < len(sqlPath) && sqlPath[next] == '.' {
		return seg, sqlPath[next+1:], true
	}
	return seg, "", false
}

func ftsDottedEqualsPointer(sqlPath, ptrNoLeadingSlash string) bool {
	pos := 0
	ptr := ptrNoLeadingSlash
	for {
		seg, next, ok := ftsReadSQLIdent(sqlPath, pos)
		if !ok {
			return false
		}
		slash := strings.IndexByte(ptr, '/')
		var want string
		if slash < 0 {
			want = ptr
		} else {
			want = ptr[:slash]
		}
		if seg != want {
			return false
		}
		for next < len(sqlPath) && ftsIsSpace(sqlPath[next]) {
			next++
		}
		if slash < 0 {
			return next == len(sqlPath)
		}
		if next >= len(sqlPath) || sqlPath[next] != '.' {
			return false
		}
		pos = next + 1
		ptr = ptr[slash+1:]
	}
}

func ftsIsIdentChar(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
}

func ftsIsSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r'
}

func removeColumnAtInto(dst, cols []Column, idx int) []Column {
	need := len(cols) - 1
	if cap(dst) < need {
		dst = make([]Column, 0, need)
	} else {
		dst = dst[:0]
	}
	dst = append(dst, cols[:idx]...)
	dst = append(dst, cols[idx+1:]...)
	return dst
}

// ftsIsPureTermQuery reports whether q is directly supported by
// tin.SearchShardWithGlobalStats (OpTerm, all-term OpAnd, or all-term OpOr).
func ftsIsPureTermQuery(q tin.Query) bool {
	switch q.Op {
	case tin.OpTerm:
		return true
	case tin.OpAnd, tin.OpOr:
		if len(q.Kids) == 0 {
			return false
		}
		for _, k := range q.Kids {
			if k.Op != tin.OpTerm {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func ftsExtractSortedUniqueTerms(q tin.Query, dst []uint64) []uint64 {
	dst = dst[:0]
	switch q.Op {
	case tin.OpTerm:
		return append(dst, q.Term)
	case tin.OpAnd, tin.OpOr:
		for _, k := range q.Kids {
			dst = append(dst, k.Term)
		}
		for i := 1; i < len(dst); i++ {
			v := dst[i]
			j := i - 1
			for j >= 0 && dst[j] > v {
				dst[j+1] = dst[j]
				j--
			}
			dst[j+1] = v
		}
		w := 0
		for i := range dst {
			if w == 0 || dst[i] != dst[w-1] {
				dst[w] = dst[i]
				w++
			}
		}
		return dst[:w]
	default:
		return dst
	}
}

// ftsCollectPreorderShardStats collects shard-local DocCount, TotalDocLen, and
// per-IDF-bearing-node DF in preorder (mirroring tin.RefreshScoreStats /
// tin.ScoreSingleBytes) keyed by strictly increasing preorder ordinal 0, 1, ...
func ftsCollectPreorderShardStats(shardID uint32, ix *tin.Index, q tin.Query, dst *tin.ShardStats) {
	tin.CollectShardStats(shardID, ix, nil, dst)
	var (
		matchBuf []tin.DocID
		termSS   tin.ShardStats
		termOne  [1]uint64
		ordinal  uint64
		walk     func(node tin.Query)
	)
	walk = func(node tin.Query) {
		switch node.Op {
		case tin.OpTerm:
			termOne[0] = node.Term
			tin.CollectShardStats(shardID, ix, termOne[:], &termSS)
			var df uint64
			if len(termSS.TermDFs) > 0 {
				df = termSS.TermDFs[0].DF
			}
			dst.TermDFs = append(dst.TermDFs, tin.TermDF{Term: ordinal, DF: df})
			ordinal++
		case tin.OpPhrase,
			tin.OpThen, tin.OpNear, tin.OpWithin,
			tin.OpEncloses, tin.OpEnclosedBy, tin.OpOverlapping, tin.OpBefore, tin.OpAfter,
			tin.OpFilter:
			matchBuf = ix.Match(node, matchBuf[:0])
			dst.TermDFs = append(dst.TermDFs, tin.TermDF{Term: ordinal, DF: uint64(len(matchBuf))})
			ordinal++
		case tin.OpAnd, tin.OpOr, tin.OpAndNot, tin.OpAtLeast:
			for _, k := range node.Kids {
				walk(k)
			}
		}
	}
	walk(q)
}

func ftsBoostOf(q tin.Query) float64 {
	if q.Boost == 0 {
		return 1
	}
	return float64(q.Boost)
}

func ftsBM25One(idf, avg, boost, tf, dl float64) float64 {
	if avg == 0 {
		return 0
	}
	norm := (1 - ftsBM25B) + float64(ftsBM25B*(dl/avg))
	den := tf + float64(ftsBM25K1*norm)
	return boost * idf * tf * (ftsBM25K1 + 1) / den
}

// ftsRecoverOneDocTF recovers the exact integer term/span frequency tf from a
// 1-document tin.Index score where N=1, df=1, avg=dl (so norm=1 and
// idf=ln(4/3)).
func ftsRecoverOneDocTF(oneDocScore, boost float64) float64 {
	denom := boost * ftsOneDocIDF * (ftsBM25K1 + 1)
	if denom == 0 {
		return 0
	}
	r := oneDocScore / denom
	if r <= 0 || r >= 1 {
		return 0
	}
	return math.Round((r * ftsBM25K1) / (1 - r))
}

// ftsScoreDocWithGlobalStats computes exact global BM25 for arbitrary TINQL
// queries (including OpPhrase, OpNear, OpThen, OpAndNot, OpAtLeast, nested
// boolean combinations) by evaluating each IDF-bearing node on a 1-doc
// tin.Index to obtain exact span frequency tf and document length dl, then
// applying exact cluster-wide GlobalStats IDF & AvgDocLen.
func ftsScoreDocWithGlobalStats(text []byte, q tin.Query, gs *tin.GlobalStats) float64 {
	if gs == nil || gs.DocCount == 0 || gs.AvgDocLen == 0 {
		return 0
	}
	ix1 := tin.NewIndex()
	ix1.AddBytes(1, text)
	var ss tin.ShardStats
	tin.CollectShardStats(0, ix1, nil, &ss)
	dl := float64(ss.TotalDocLen)

	var (
		scoreBuf []tin.Scored
		ordinal  uint64
		eval     func(node tin.Query) (float64, bool)
	)
	eval = func(node tin.Query) (float64, bool) {
		switch node.Op {
		case tin.OpTerm, tin.OpPhrase,
			tin.OpThen, tin.OpNear, tin.OpWithin,
			tin.OpEncloses, tin.OpEnclosedBy, tin.OpOverlapping, tin.OpBefore, tin.OpAfter,
			tin.OpFilter:
			nodeIDF := gs.IDF(ordinal)
			ordinal++
			scoreBuf = ix1.Score(node, 1, scoreBuf[:0])
			if len(scoreBuf) == 0 {
				return 0, false
			}
			boost := ftsBoostOf(node)
			tf := ftsRecoverOneDocTF(scoreBuf[0].Score, boost)
			if tf <= 0 {
				return 0, false
			}
			return ftsBM25One(nodeIDF, gs.AvgDocLen, boost, tf, dl), true
		case tin.OpAnd:
			if len(node.Kids) == 0 {
				return 0, false
			}
			var sum float64
			matched := true
			for _, k := range node.Kids {
				s, ok := eval(k)
				if !ok {
					matched = false
					continue
				}
				sum += s
			}
			if !matched {
				return 0, false
			}
			return sum * ftsBoostOf(node), true
		case tin.OpOr:
			var sum float64
			matched := false
			for _, k := range node.Kids {
				s, ok := eval(k)
				if ok {
					matched = true
					sum += s
				}
			}
			if !matched {
				return 0, false
			}
			return sum * ftsBoostOf(node), true
		case tin.OpAndNot:
			if len(node.Kids) == 0 {
				return 0, false
			}
			s, ok := eval(node.Kids[0])
			for _, k := range node.Kids[1:] {
				_, banned := eval(k)
				if banned {
					ok = false
				}
			}
			if !ok {
				return 0, false
			}
			return s * ftsBoostOf(node), true
		case tin.OpAll:
			return ftsBoostOf(node), true
		case tin.OpAtLeast:
			var sum float64
			matched := 0
			for _, k := range node.Kids {
				s, ok := eval(k)
				if ok {
					matched++
					sum += s
				}
			}
			if matched < node.Threshold {
				return 0, false
			}
			return sum * ftsBoostOf(node), true
		default:
			for _, k := range node.Kids {
				eval(k)
			}
			return 0, false
		}
	}
	sc, _ := eval(q)
	return sc
}

const (
	ftsBP128FNVOffset uint64 = 14695981039346656037
	ftsBP128FNVPrime  uint64 = 1099511628211
)

// isBP128SimpleASCII reports whether s contains only ASCII bytes so
// pgfts.ConfigSimple and tin.AnalyzerDefault produce identical tokens,
// document lengths, and term frequencies.
func isBP128SimpleASCII(s string) bool {
	for i := range len(s) {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

func ftsIsASCIIWordByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
}

func ftsFoldASCII(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func ftsIsTINQLWS(b byte) bool {
	switch b {
	case ' ', '\t', '\n', '\r', '\v', '\f':
		return true
	}
	return false
}

func ftsIsReservedTINQLKeyword(w string) bool {
	switch w {
	case "OR", "AND", "NOT", "THEN", "NEAR", "WITHIN",
		"IN", "TO", "ENCLOSES", "ENCLOSED", "OVERLAPPING",
		"BEFORE", "AFTER", "OF", "LEAST", "FIRST", "LAST",
		"MIDDLE", "WORDS", "BY", "AT", "MATCHES":
		return true
	}
	return false
}

// ftsTranslateTINQLToPGFTS converts a pure ASCII alphanumeric boolean TINQL
// query (single term, explicit/implicit AND, or OR, with AND binding tighter
// than OR) into dst with zero warm allocations. Returns ok=false for phrases,
// negation, wildcards, boosts, parens, duplicate terms, or non-ASCII queries.
func ftsTranslateTINQLToPGFTS(
	dst *pgfts.TSQuery,
	raw string,
	termBuf *[]ftsBP128TermInfo,
	andBuf *[]int32,
	gs *tin.GlobalStats,
) bool {
	dst.Reset()
	dst.Config = pgfts.ConfigSimple
	terms := (*termBuf)[:0]
	orNodes := (*andBuf)[:0]

	n := len(raw)
	i := 0
	skipWS := func() {
		for i < n && ftsIsTINQLWS(raw[i]) {
			i++
		}
	}
	nextWord := func() (string, bool) {
		skipWS()
		if i >= n {
			return "", false
		}
		start := i
		for i < n && !ftsIsTINQLWS(raw[i]) {
			if !ftsIsASCIIWordByte(raw[i]) {
				return "", false
			}
			i++
		}
		return raw[start:i], true
	}

	var curRoot int32 = pgfts.NoNode
	hasAny := false
	for {
		// Parse one AND-conjunction (explicit AND or whitespace juxtaposition).
		var andRoot int32 = pgfts.NoNode
		expectTerm := true
		for {
			save := i
			w, ok := nextWord()
			if !ok {
				if i < n {
					// Non-word character encountered.
					dst.Reset()
					*termBuf = terms[:0]
					*andBuf = orNodes[:0]
					return false
				}
				if expectTerm {
					// Trailing OR or empty input.
					dst.Reset()
					*termBuf = terms[:0]
					*andBuf = orNodes[:0]
					return false
				}
				break
			}
			if w == "OR" {
				if expectTerm {
					dst.Reset()
					*termBuf = terms[:0]
					*andBuf = orNodes[:0]
					return false
				}
				i = save
				break
			}
			if w == "AND" {
				if expectTerm {
					dst.Reset()
					*termBuf = terms[:0]
					*andBuf = orNodes[:0]
					return false
				}
				expectTerm = true
				continue
			}
			if ftsIsReservedTINQLKeyword(w) {
				dst.Reset()
				*termBuf = terms[:0]
				*andBuf = orNodes[:0]
				return false
			}
			lexOff := uint32(len(dst.Arena))
			h := ftsBP128FNVOffset
			for k := range len(w) {
				lb := ftsFoldASCII(w[k])
				dst.Arena = append(dst.Arena, lb)
				h = (h ^ uint64(lb)) * ftsBP128FNVPrime
			}
			// Reject duplicate query terms so scoring matches tin's exact
			// multi-term semantics without divergence.
			for k := range terms {
				if terms[k].hash == h {
					dst.Reset()
					*termBuf = terms[:0]
					*andBuf = orNodes[:0]
					return false
				}
			}
			idf := 0.0
			if gs != nil && gs.DocCount > 0 {
				idf = gs.IDF(h)
			}
			terms = append(terms, ftsBP128TermInfo{hash: h, idf: idf})
			nodeIdx := int32(len(dst.Nodes))
			dst.Nodes = append(dst.Nodes, pgfts.QueryNode{
				Op:     pgfts.OpLexeme,
				Left:   pgfts.NoNode,
				Right:  pgfts.NoNode,
				LexOff: lexOff,
				LexLen: uint32(len(w)),
				RawOff: lexOff,
				RawLen: uint32(len(w)),
			})
			if andRoot == pgfts.NoNode {
				andRoot = nodeIdx
			} else {
				parent := int32(len(dst.Nodes))
				dst.Nodes = append(dst.Nodes, pgfts.QueryNode{
					Op:    pgfts.OpAnd,
					Left:  andRoot,
					Right: nodeIdx,
				})
				andRoot = parent
			}
			expectTerm = false
			hasAny = true
		}

		if curRoot == pgfts.NoNode {
			curRoot = andRoot
		} else {
			parent := int32(len(dst.Nodes))
			dst.Nodes = append(dst.Nodes, pgfts.QueryNode{
				Op:    pgfts.OpOr,
				Left:  curRoot,
				Right: andRoot,
			})
			curRoot = parent
		}

		w, ok := nextWord()
		if !ok {
			if i < n {
				dst.Reset()
				*termBuf = terms[:0]
				*andBuf = orNodes[:0]
				return false
			}
			break
		}
		if w != "OR" {
			dst.Reset()
			*termBuf = terms[:0]
			*andBuf = orNodes[:0]
			return false
		}
	}
	if !hasAny || curRoot == pgfts.NoNode {
		dst.Reset()
		*termBuf = terms[:0]
		*andBuf = orNodes[:0]
		return false
	}
	// Reject mixed AND/OR trees since tin.SearchShardWithGlobalStats handles
	// pure term, pure AND, and pure OR directly.
	if len(dst.Nodes) > 1 {
		rootOp := dst.Nodes[curRoot].Op
		for k := range dst.Nodes {
			op := dst.Nodes[k].Op
			if op != pgfts.OpLexeme && op != rootOp {
				dst.Reset()
				*termBuf = terms[:0]
				*andBuf = orNodes[:0]
				return false
			}
		}
	}
	// Sort terms by hash ascending so exact float64 summation order matches tin.
	for a := 1; a < len(terms); a++ {
		v := terms[a]
		b := a - 1
		for b >= 0 && terms[b].hash > v.hash {
			terms[b+1] = terms[b]
			b--
		}
		terms[b+1] = v
	}
	dst.Root = curRoot
	*termBuf = terms
	*andBuf = orNodes[:0]
	return true
}

// ftsScoreASCIIExactFloat64 computes exact float64 Okapi BM25 for an ASCII doc
// against a sorted slice of pure query terms with zero allocations.
func ftsScoreASCIIExactFloat64(text string, terms []ftsBP128TermInfo, avgDocLen float64) float64 {
	if avgDocLen <= 0 || len(terms) == 0 {
		return 0
	}
	for k := range terms {
		terms[k].tf = 0
	}
	var dl uint32
	n := len(text)
	for i := 0; i < n; {
		for i < n && !ftsIsASCIIWordByte(text[i]) {
			i++
		}
		if i >= n {
			break
		}
		h := ftsBP128FNVOffset
		for i < n && ftsIsASCIIWordByte(text[i]) {
			h = (h ^ uint64(ftsFoldASCII(text[i]))) * ftsBP128FNVPrime
			i++
		}
		dl++
		lo, hi := 0, len(terms)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if terms[mid].hash < h {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < len(terms) && terms[lo].hash == h {
			terms[lo].tf++
		}
	}
	if dl == 0 {
		return 0
	}
	dlf := float64(dl)
	var sum float64
	for k := range terms {
		if terms[k].tf > 0 {
			sum += ftsBM25One(terms[k].idf, avgDocLen, 1.0, float64(terms[k].tf), dlf)
		}
	}
	return sum
}

// tryScoreTopKWithBP128 uses entry.bp128's Block-Max WAND index to prune
// candidate documents to the top searchK hits and computes bit-exact float64
// BM25 scores only for the winning rows. Returns handled=false on any
// ineligible query, non-ASCII corpus, or tie/filter uncertainty so the caller
// falls back cleanly to tin.SearchShardWithGlobalStats.
func (c *shardConn) tryScoreTopKWithBP128(
	entry *ftsCacheEntry,
	rawQuery string,
	searchK int,
	wantK int,
	rowDocIDs []tin.DocID,
	textCells []query.Cell,
	gs *tin.GlobalStats,
	scores []float64,
) (order []int, allMatched bool, handled bool) {
	if entry == nil || entry.bp128 == nil || entry.ix == nil || entry.ix.Analyzer() != tin.AnalyzerDefault {
		return nil, false, false
	}
	if gs == nil || gs.DocCount == 0 || gs.AvgDocLen <= 0 {
		return nil, false, false
	}
	if !ftsTranslateTINQLToPGFTS(&c.fts.bp128Query, rawQuery, &c.fts.bp128Terms, &c.fts.bp128TokBuf, gs) {
		return nil, false, false
	}
	if !entry.bp128.ShardStatsInto(&c.fts.bp128Query, &c.fts.bp128Stats) {
		return nil, false, false
	}
	nTerms := len(c.fts.bp128Stats.Terms)
	if cap(c.fts.bp128DFs) < nTerms {
		c.fts.bp128DFs = make([]uint64, nTerms)
	} else {
		c.fts.bp128DFs = c.fts.bp128DFs[:nTerms]
	}
	for i, term := range c.fts.bp128Stats.Terms {
		h := ftsBP128FNVOffset
		for _, b := range term {
			h = (h ^ uint64(b)) * ftsBP128FNVPrime
		}
		if df := gs.DF(h); df > 0 {
			c.fts.bp128DFs[i] = uint64(df)
		} else {
			c.fts.bp128DFs[i] = 0
		}
	}
	gp := pgfts.BP128GlobalParams{
		TotalDocs: gs.DocCount,
		AvgDocLen: gs.AvgDocLen,
		Terms:     c.fts.bp128Stats.Terms,
		TermDFs:   c.fts.bp128DFs,
	}
	hits, ok, err := entry.bp128.SearchBM25GlobalInto(&c.fts.bp128Query, searchK, &gp, c.fts.bp128Hits[:0], &c.fts.bp128Scratch)
	c.fts.bp128Hits = hits
	if err != nil || !ok {
		return nil, false, false
	}
	if len(hits) == 0 {
		return nil, true, true
	}

	// Score only the winning candidate rows present in resp.Rows with exact float64 BM25.
	order = c.fts.order[:0]
	if len(hits) <= 16 {
		for i, docID := range rowDocIDs {
			if docID == ftsNoDocID {
				continue
			}
			for _, hit := range hits {
				if tin.DocID(hit.DocID) == docID {
					if s, okText := textCells[i].Text(); okText {
						scores[i] = ftsScoreASCIIExactFloat64(s, c.fts.bp128Terms, gs.AvgDocLen)
						order = append(order, i)
					}
					break
				}
			}
		}
	} else {
		need := len(hits) * 2
		size := 16
		for size < need {
			size <<= 1
		}
		if cap(c.fts.docScores) < size {
			c.fts.docScores = make([]ftsDocScoreEntry, size)
			c.fts.docScoreGen = 1
		} else {
			c.fts.docScores = c.fts.docScores[:size]
			c.fts.docScoreGen++
			if c.fts.docScoreGen == 0 {
				clear(c.fts.docScores)
				c.fts.docScoreGen = 1
			}
		}
		table := c.fts.docScores
		gen := c.fts.docScoreGen
		mask := uint64(size - 1)
		for _, hit := range hits {
			idx := (uint64(hit.DocID) * 0x9e3779b97f4a7c15) & mask
			for {
				e := &table[idx]
				if e.gen != gen || e.doc == tin.DocID(hit.DocID) {
					e.doc = tin.DocID(hit.DocID)
					e.score = float64(hit.Score)
					e.gen = gen
					break
				}
				idx = (idx + 1) & mask
			}
		}
		for i, docID := range rowDocIDs {
			if docID == ftsNoDocID {
				continue
			}
			idx := (uint64(docID) * 0x9e3779b97f4a7c15) & mask
			for {
				e := &table[idx]
				if e.gen != gen {
					break
				}
				if e.doc == docID {
					if s, okText := textCells[i].Text(); okText {
						scores[i] = ftsScoreASCIIExactFloat64(s, c.fts.bp128Terms, gs.AvgDocLen)
						order = append(order, i)
					}
					break
				}
				idx = (idx + 1) & mask
			}
		}
	}

	if len(hits) < searchK {
		// Every matching document in the shard was visited and scored exactly.
		c.fts.order = order
		return nil, true, true
	}

	// Guard against float32 rounding around the searchK-th cutoff so no unvisited
	// document could tie or beat the exact float64 wantK-th result.
	cutoffGuard := float64(hits[searchK-1].Score)*(1.0+1e-5) + 1e-6
	strict := 0
	for _, rowIdx := range order {
		if scores[rowIdx] > cutoffGuard {
			order[strict] = rowIdx
			strict++
		}
	}
	order = order[:strict]
	c.fts.order = order
	if len(order) < wantK {
		clear(scores)
		return nil, false, false
	}
	slices.SortStableFunc(order, func(a, b int) int {
		if scores[a] > scores[b] {
			return -1
		}
		if scores[a] < scores[b] {
			return 1
		}
		return 0
	})
	return order[:wantK], false, true
}
