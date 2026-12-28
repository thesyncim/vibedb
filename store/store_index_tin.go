package store

import (
	"fmt"
	"math/bits"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Full-text (tin) indexes on in-memory tables.
//
// A tin index is a text search structure over one JSON path, maintained as
// a state-pinned sidecar rather than inside the exact posting machinery:
// each snapshot State gets its tin indexes built once, on first use, by
// scanning that State's own chunks. Pinning the build to the State makes
// reads unconditionally sound — the index and the documents it describes
// can never skew — at the price of a rebuild scan when the table
// changes between queries. Writes need no hooks at all: a write publishes a
// new State, and the next query builds for it.
//
// DocIDs pack the stable slot address the engine already guarantees:
// chunk in the high 32 bits, slot below. Slots stay stable within a State,
// so a build for State S answers queries over S exactly.

// TinDocID maps a stable (chunk, slot) address to a tin document identity.
func TinDocID(chunk uint32, slot int) tin.DocID {
	return tin.DocID(uint64(chunk)<<32 | uint64(slot))
}

// tinDefinition is one declared tin index: its catalog name, path spelling,
// and compiled pointer.
type tinDefinition struct {
	name    string
	path    string
	pointer vibejson.CompiledPointer
}

// CompileTinDefinition validates a tin index definition: exactly one path,
// no uniqueness, and a compilable RFC 6901 pointer.
func CompileTinDefinition(def IndexDefinition) (tinDefinition, error) {
	if def.Name == "" {
		return tinDefinition{}, fmt.Errorf("%w: name is empty", ErrIndexDefinition)
	}
	if len(def.Paths) != 1 {
		return tinDefinition{}, fmt.Errorf(
			"%w: tin indexes exactly one path, got %d",
			ErrIndexDefinition, len(def.Paths),
		)
	}
	if def.Unique {
		return tinDefinition{}, fmt.Errorf("%w: tin indexes do not support UNIQUE", ErrIndexDefinition)
	}
	owned := strings.Clone(def.Paths[0])
	pointer, err := vibejson.CompilePointer(owned)
	if err != nil {
		return tinDefinition{}, fmt.Errorf("%w: path: %v", ErrIndexDefinition, err)
	}
	return tinDefinition{name: strings.Clone(def.Name), path: owned, pointer: pointer}, nil
}

// createTinIndexLocked records a tin definition and publishes it in the next
// snapshot. Content builds lazily on first query use (or eagerly via
// BackfillIndex), so creation never scans.
func (c *Table) tinDefLookupLocked(name string) (tinDefinition, bool) {
	idx, ok := c.tinDefByName.GetString(name)
	if !ok {
		return tinDefinition{}, false
	}
	return c.tinDefs[idx], true
}

func (c *Table) putTinDefLocked(tdef tinDefinition) {
	if idx, ok := c.tinDefByName.GetString(tdef.name); ok {
		c.tinDefs[idx] = tdef
		return
	}
	c.tinDefByName.PutString(tdef.name, uint32(len(c.tinDefs)))
	c.tinDefs = append(c.tinDefs, tdef)
}

func (c *Table) createTinIndexLocked(def IndexDefinition) (IndexInfo, error) {
	tdef, err := CompileTinDefinition(def)
	if err != nil {
		return IndexInfo{}, err
	}
	state, err := c.initLocked()
	if err != nil {
		return IndexInfo{}, err
	}
	if c.indexByName.HasString(def.Name) {
		return IndexInfo{}, ErrIndexExists
	}
	if c.tinDefByName.HasString(tdef.name) {
		return IndexInfo{}, ErrIndexExists
	}
	c.putTinDefLocked(tdef)
	c.publishIndexStateLocked(state)
	return tdef.indexInfo(), nil
}

// indexInfo reports a tin definition in catalog form.
func (tdef tinDefinition) indexInfo() IndexInfo {
	info := IndexInfo{Name: tdef.name, Kind: IndexTin, State: IndexReady, ColumnCount: 1}
	info.Columns[0] = tdef.path
	return info
}

// dropTinIndexLocked removes a tin definition. Cached builds for live
// snapshots stay valid through their own references; the garbage collector
// reclaims them with their states.
func (c *Table) dropTinIndexLocked(name string) bool {
	idx, ok := c.tinDefByName.DeleteString(name)
	if !ok {
		return false
	}
	last := len(c.tinDefs) - 1
	if int(idx) != last {
		moved := c.tinDefs[last]
		c.tinDefs[idx] = moved
		c.tinDefByName.PutString(moved.name, idx)
	}
	c.tinDefs[last] = tinDefinition{}
	c.tinDefs = c.tinDefs[:last]
	return true
}

// tinCacheEntry pairs one cached tin index with the path it was built over so
// incremental maintenance never reuses a dropped-and-recreated index name that
// now targets a different JSON path.
type tinCacheEntry struct {
	path  string
	index *tin.Index
}

// tinStateCache stores cached tin indexes for one snapshot State using a
// pointer-free bytemap index over a contiguous entry slice.
type tinStateCache struct {
	idx     bytemap.Table[uint32]
	entries []tinCacheEntry
}

type tinCacheState struct {
	state *State
	cache tinStateCache
}

type tinSegEntry struct {
	key  tinSegKey
	segs []*tin.Index
}

type tinSegCacheState struct {
	state   *State
	entries []tinSegEntry
}

func (sc *tinStateCache) get(name string) (tinCacheEntry, bool) {
	if sc == nil {
		return tinCacheEntry{}, false
	}
	i, ok := sc.idx.GetString(name)
	if !ok {
		return tinCacheEntry{}, false
	}
	return sc.entries[i], true
}

func (sc *tinStateCache) put(name string, entry tinCacheEntry) {
	if i, ok := sc.idx.GetString(name); ok {
		sc.entries[i] = entry
		return
	}
	sc.idx.PutString(name, uint32(len(sc.entries)))
	sc.entries = append(sc.entries, entry)
}

func (c *Table) findTinCacheLocked(state *State) int {
	for i := range c.tinCache {
		if c.tinCache[i].state == state {
			return i
		}
	}
	return -1
}

func (c *Table) findTinSegCacheLocked(state *State) int {
	for i := range c.tinSegCache {
		if c.tinSegCache[i].state == state {
			return i
		}
	}
	return -1
}

// TinIndex returns the tin index built over snapshot s for the named index,
// building it on first use (incrementally from the closest cached State's
// chunk diff when available, or by scanning s's chunks). The returned index
// must not be mutated: it is shared by every concurrent reader of s.
func (c *Table) TinIndex(s Snapshot, name string) (*tin.Index, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tinIndexLocked(s, name)
}

func (c *Table) tinIndexLocked(s Snapshot, name string) (*tin.Index, error) {
	tdef, ok := c.tinDefLookupLocked(name)
	if !ok {
		return nil, ErrIndexNotFound
	}
	state := s.state
	if state == nil {
		return nil, fmt.Errorf("%w: snapshot has no state", ErrIndexNotFound)
	}
	if i := c.findTinCacheLocked(state); i >= 0 {
		if cached, ok := c.tinCache[i].cache.get(name); ok && cached.path == tdef.path {
			return cached.index, nil
		}
	}
	var (
		baseState *State
		baseIx    *tin.Index
		baseDist  uint64
	)
	for i := range c.tinCache {
		st := c.tinCache[i].state
		if st == nil || st == state {
			continue
		}
		cached, ok := c.tinCache[i].cache.get(name)
		if !ok || cached.index == nil || cached.path != tdef.path {
			continue
		}
		var dist uint64
		if state.Generation >= st.Generation {
			dist = state.Generation - st.Generation
		} else {
			dist = st.Generation - state.Generation
		}
		if baseState == nil || dist < baseDist {
			baseState = st
			baseIx = cached.index
			baseDist = dist
		}
	}
	var (
		ix          *tin.Index
		incremental bool
		err         error
	)
	if baseState != nil {
		ix, incremental, err = baseState.buildTinIndexIncremental(baseIx, state, tdef)
		if err != nil {
			return nil, err
		}
	}
	if !incremental {
		ix, err = state.buildTinIndex(tdef)
		if err != nil {
			return nil, err
		}
		c.tinFullBuilds++
	} else {
		c.tinIncrementalBuilds++
	}
	c.cacheTinIndexLocked(state, name, tdef.path, ix)
	return ix, nil
}

// evictTinCacheLocked keeps retained tin builds bounded to maxTinCacheStates.
// If keep is already cached, inserting another index for it does not increase
// the cache size and must not evict an unrelated cached state.
func (c *Table) evictTinCacheLocked(keep *State) {
	if len(c.tinCache) < maxTinCacheStates {
		return
	}
	if c.findTinCacheLocked(keep) >= 0 {
		return
	}
	cur := c.state.Load()
	for i := range c.tinCache {
		if c.tinCache[i].state != cur {
			last := len(c.tinCache) - 1
			c.tinCache[i] = c.tinCache[last]
			c.tinCache[last] = tinCacheState{}
			c.tinCache = c.tinCache[:last]
			break
		}
	}
	if len(c.tinCache) >= maxTinCacheStates {
		clear(c.tinCache)
		c.tinCache = c.tinCache[:0]
	}
}

func (c *Table) cacheTinIndexLocked(state *State, name, path string, ix *tin.Index) {
	c.evictTinCacheLocked(state)
	i := c.findTinCacheLocked(state)
	if i < 0 {
		i = len(c.tinCache)
		c.tinCache = append(c.tinCache, tinCacheState{state: state})
	}
	c.tinCache[i].cache.put(name, tinCacheEntry{path: path, index: ix})
}

// maxTinCacheStates bounds state-pinned tin builds retained by a table.
const maxTinCacheStates = 4

// tinSegKey names one cached segmented build: the index name plus the
// segment count it was partitioned into.
type tinSegKey struct {
	name string
	n    int
}

// TinSegments returns n segment indexes partitioning snapshot s's rows
// for the named tin index, building them in parallel on first use and
// caching per State like TinIndex. Segments share the global (chunk,
// slot) document identities over disjoint contiguous chunk sets, so
// gathered search unions exactly and per-segment top-K merges under one
// shared statistics view. n clamps into [1, chunk count]; the builds are
// never mutated, matching the single index's sharing contract.
func (c *Table) TinSegments(s Snapshot, name string, n int) ([]*tin.Index, error) {
	if n <= 0 {
		return nil, fmt.Errorf("%w: segment count %d", ErrIndexDefinition, n)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tinSegmentsLocked(s, name, n)
}

func (c *Table) tinSegmentsLocked(s Snapshot, name string, n int) ([]*tin.Index, error) {
	tdef, ok := c.tinDefLookupLocked(name)
	if !ok {
		return nil, ErrIndexNotFound
	}
	state := s.state
	if state == nil {
		return nil, fmt.Errorf("%w: snapshot has no state", ErrIndexNotFound)
	}
	if state.ChunkCount == 0 {
		return nil, nil
	}
	if uint64(n) > uint64(state.ChunkCount) {
		n = int(state.ChunkCount)
	}
	key := tinSegKey{name, n}
	if si := c.findTinSegCacheLocked(state); si >= 0 {
		for _, entry := range c.tinSegCache[si].entries {
			if entry.key == key {
				return entry.segs, nil
			}
		}
	}
	var segs []*tin.Index
	if n == 1 {
		ix := tin.NewIndex()
		var buildErr error
		state.Chunks.Each(func(id uint32, chunk *Chunk) bool {
			if err := addChunkToIndex(ix, id, chunk, tdef.pointer); err != nil {
				buildErr = err
				return false
			}
			return true
		})
		if buildErr != nil {
			return nil, buildErr
		}
		segs = []*tin.Index{ix}
	} else {
		ids := make([]uint32, 0, state.ChunkCount)
		state.Chunks.Each(func(id uint32, _ *Chunk) bool {
			ids = append(ids, id)
			return true
		})
		if n > len(ids) {
			n = len(ids)
		}
		if n == 0 {
			return nil, nil
		}
		segs = make([]*tin.Index, n)
		errs := make([]error, n)
		var wg sync.WaitGroup
		buildSeg := func(i int, chunkIDs []uint32) {
			ix := tin.NewIndex()
			for _, id := range chunkIDs {
				if err := addChunkToIndex(ix, id, state.Chunks.Get(id), tdef.pointer); err != nil {
					errs[i] = err
					return
				}
			}
			segs[i] = ix
		}
		for i := range n - 1 {
			lo := len(ids) * i / n
			hi := len(ids) * (i + 1) / n
			wg.Add(1)
			go func(i int, chunkIDs []uint32) {
				defer wg.Done()
				buildSeg(i, chunkIDs)
			}(i, ids[lo:hi])
		}
		buildSeg(n-1, ids[len(ids)*(n-1)/n:])
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				return nil, err
			}
		}
	}
	si := c.findTinSegCacheLocked(state)
	if si < 0 {
		c.evictTinSegCacheLocked()
		si = len(c.tinSegCache)
		c.tinSegCache = append(c.tinSegCache, tinSegCacheState{state: state})
	}
	c.tinSegCache[si].entries = append(c.tinSegCache[si].entries, tinSegEntry{key: key, segs: segs})
	return segs, nil
}

// evictTinSegCacheLocked bounds retained segmented builds like the single
// builds: executing snapshots hold their own references, so eviction never
// invalidates a live reader.
func (c *Table) evictTinSegCacheLocked() {
	if len(c.tinSegCache) < maxTinCacheStates {
		return
	}
	cur := c.state.Load()
	for i := range c.tinSegCache {
		if c.tinSegCache[i].state != cur {
			last := len(c.tinSegCache) - 1
			c.tinSegCache[i] = c.tinSegCache[last]
			c.tinSegCache[last] = tinSegCacheState{}
			c.tinSegCache = c.tinSegCache[:last]
			break
		}
	}
	if len(c.tinSegCache) >= maxTinCacheStates {
		clear(c.tinSegCache)
		c.tinSegCache = c.tinSegCache[:0]
	}
}

func (c *Table) tinIndexNameForPathLocked(path string) (string, bool) {
	name := ""
	for _, tdef := range c.tinDefs {
		// Definitions over one path hold identical content, but the
		// winner must still be deterministic: resolve to the smallest
		// catalog name, matching the name-sorted catalog
		// indexInfosLocked publishes.
		if tdef.path == path && (name == "" || tdef.name < name) {
			name = tdef.name
		}
	}
	return name, name != ""
}

// TinSegmentsForPath resolves the definition covering path and returns the
// n-way segmented build TinSegments makes for s.
func (c *Table) TinSegmentsForPath(s Snapshot, path string, n int) ([]*tin.Index, error) {
	if n <= 0 {
		return nil, fmt.Errorf("%w: segment count %d", ErrIndexDefinition, n)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	name, ok := c.tinIndexNameForPathLocked(path)
	if !ok {
		return nil, ErrIndexNotFound
	}
	return c.tinSegmentsLocked(s, name, n)
}

// TinSegmentsForPath returns the segmented build over snapshot s for the
// first definition covering path. A snapshot without a table, or a
// table with no tin index over path, reports ErrIndexNotFound.
func (s Snapshot) TinSegmentsForPath(path string, n int) ([]*tin.Index, error) {
	if s.coll == nil {
		return nil, ErrIndexNotFound
	}
	return s.coll.TinSegmentsForPath(s, path, n)
}

// buildTinIndex scans every live slot of state, indexing string values found
// at the definition's path. Non-string values are skipped: tin indexes text.
func (state *State) buildTinIndex(tdef tinDefinition) (*tin.Index, error) {
	ix := tin.NewIndex()
	var err error
	state.Chunks.Each(func(id uint32, chunk *Chunk) bool {
		if err != nil {
			return false
		}
		if e := addChunkToIndex(ix, id, chunk, tdef.pointer); e != nil {
			err = e
			return false
		}
		return true
	})
	return ix, err
}

func sameRawSlice(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	return len(a) == 0 || &a[0] == &b[0]
}

// buildTinIndexIncremental derives state's tin index from prevIx by diffing
// persistent chunk pointers between prevState and state. Unchanged chunks
// share identical *Chunk pointers and are skipped without decoding or
// tokenizing; within a changed chunk, surviving rows that share the exact same
// immutable source slice are skipped as well. When more than half of the
// chunks changed, it declines so the caller performs a fresh full scan.
func (prevState *State) buildTinIndexIncremental(
	prevIx *tin.Index,
	state *State,
	tdef tinDefinition,
) (*tin.Index, bool, error) {
	if prevState == nil || prevIx == nil || state == nil {
		return nil, false, nil
	}
	var (
		changedBuf  [16]uint32
		removedBuf  [16]uint32
		changed     = changedBuf[:0]
		removed     = removedBuf[:0]
		totalChunks int
		prevChunks  int
	)
	state.Chunks.Each(func(id uint32, chunk *Chunk) bool {
		totalChunks++
		if prevState.Chunks.Get(id) != chunk {
			changed = append(changed, id)
		}
		return true
	})
	prevState.Chunks.Each(func(id uint32, _ *Chunk) bool {
		prevChunks++
		if state.Chunks.Get(id) == nil {
			removed = append(removed, id)
		}
		return true
	})
	if len(changed) == 0 && len(removed) == 0 {
		return prevIx, true, nil
	}
	if prevChunks == 0 || (totalChunks > 2 && len(changed)+len(removed) > totalChunks/2) {
		return nil, false, nil
	}
	ix := prevIx.Clone()
	for _, id := range removed {
		prevChunk := prevState.Chunks.Get(id)
		if prevChunk == nil {
			continue
		}
		for live := prevChunk.Live; live != 0; live &= live - 1 {
			slot := bits.TrailingZeros64(live)
			ix.Remove(TinDocID(id, slot))
		}
	}
	var scratch []byte
	for _, id := range changed {
		prevChunk := prevState.Chunks.Get(id)
		nextChunk := state.Chunks.Get(id)
		if prevChunk != nil {
			for gone := prevChunk.Live &^ nextChunk.Live; gone != 0; gone &= gone - 1 {
				slot := bits.TrailingZeros64(gone)
				ix.Remove(TinDocID(id, slot))
			}
		}
		for live := nextChunk.Live; live != 0; live &= live - 1 {
			slot := bits.TrailingZeros64(live)
			if prevChunk != nil && prevChunk.Live&(uint64(1)<<uint(slot)) != 0 &&
				sameRawSlice(prevChunk.Docs.RawAt(int(prevChunk.Ord[slot])), nextChunk.Docs.RawAt(int(nextChunk.Ord[slot]))) {
				continue
			}
			text, nextScratch, ok := nextChunk.tinSlotBytes(slot, tdef.pointer, scratch)
			if ok {
				scratch = nextScratch
				ix.AddBytes(TinDocID(id, slot), text)
			} else if prevChunk != nil && prevChunk.Live&(uint64(1)<<uint(slot)) != 0 {
				ix.Remove(TinDocID(id, slot))
			}
		}
	}
	return ix, true, nil
}

// addChunkToIndex indexes one chunk's live text slots into ix with global
// (chunk, slot) document identities, so segment builds over disjoint
// chunk sets stay mutually disjoint and union exactly.
func addChunkToIndex(ix *tin.Index, id uint32, chunk *Chunk, pointer vibejson.CompiledPointer) error {
	if chunk == nil || chunk.Live == 0 {
		return nil
	}
	// One decode buffer serves the chunk's escaped strings; unescaped
	// strings alias the source and never touch it.
	var (
		scratch []byte
		slots   [MaxChunkDocuments]uint8
		ords    [MaxChunkDocuments]int
		vals    [MaxChunkDocuments]vibejson.RawValue
		n       int
	)
	for live := chunk.Live; live != 0; live &= live - 1 {
		slot := bits.TrailingZeros64(live)
		slots[n] = uint8(slot)
		ords[n] = int(chunk.Ord[slot])
		n++
	}
	extracted, err := chunk.Docs.AppendPointerRows(vals[:0], ords[:n], pointer)
	if err == nil && len(extracted) == n {
		for i := range n {
			v := extracted[i]
			if len(v.Bytes()) == 0 {
				continue
			}
			if b, ok := v.StringBytes(); ok {
				ix.AddBytes(TinDocID(id, int(slots[i])), b)
				continue
			}
			dec, ok, decErr := v.AppendText(scratch[:0])
			if decErr != nil || !ok {
				continue
			}
			scratch = dec
			ix.AddBytes(TinDocID(id, int(slots[i])), dec)
		}
		return nil
	}
	for i := range n {
		slot := int(slots[i])
		text, next, ok := chunk.tinSlotBytes(slot, pointer, scratch)
		if !ok {
			continue
		}
		scratch = next
		ix.AddBytes(TinDocID(id, slot), text)
	}
	return nil
}

// tinSlotBytes extracts the decoded string bytes at pointer for one live
// slot: a source alias when the JSON string is unescaped (zero-copy),
// otherwise decoded into scratch, which the caller reuses across slots.
// The returned text is valid only until the next tinSlotBytes call reuses
// the same scratch; AddBytes consumes it synchronously. Malformed content
// and non-strings report ok == false, exactly like the string lane did.
func (c *Chunk) tinSlotBytes(slot int, pointer vibejson.CompiledPointer, scratch []byte) (text, next []byte, ok bool) {
	if c == nil || c.Live&(uint64(1)<<uint(slot)) == 0 {
		return nil, scratch, false
	}
	row := [1]int{int(c.Ord[slot])}
	var one [1]vibejson.RawValue
	values, err := c.Docs.AppendPointerRows(one[:0], row[:], pointer)
	if err != nil || len(values) != 1 {
		return nil, scratch, false
	}
	if b, ok := values[0].StringBytes(); ok {
		return b, scratch, true
	}
	dec, ok, err := values[0].AppendText(scratch[:0])
	if err != nil || !ok {
		return nil, scratch, false
	}
	return dec, dec, true
}

// TinIndexForPath returns the tin index built over snapshot s for the first
// definition covering path, building it on first use by scanning s's own
// chunks. Definitions over one path hold identical content, so the first
// catalog hit answers for every name over that path. A snapshot taken from a
// table (or database) carries its table; a zero Snapshot or one
// whose table defines no tin index over path reports ErrIndexNotFound.
func (s Snapshot) TinIndexForPath(path string) (*tin.Index, error) {
	if s.coll == nil {
		return nil, ErrIndexNotFound
	}
	return s.coll.TinIndexForPath(s, path)
}

// TinIndexForPath resolves the definition covering path to its catalog name
// and returns the index TinIndex builds for s. The definition scan holds the
// table lock only for the map lookup; the build itself locks inside
// TinIndex.
func (c *Table) TinIndexForPath(s Snapshot, path string) (*tin.Index, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	name, ok := c.tinIndexNameForPathLocked(path)
	if !ok {
		return nil, ErrIndexNotFound
	}
	return c.tinIndexLocked(s, name)
}

// TinHit is one ranked full-text hit: the document key and its BM25 score.
// Hits arrive in index order: descending score, ties by document identity.
type TinHit struct {
	Key   string
	Score float64
}

// TinSearch is the Go API for full-text search over one path: it resolves
// the tin index covering path in s, parses tinql against that snapshot's
// index, and returns up to topK hits by BM25 score. DocIDs pack the stable
// slot addresses TinDocID documents, so keys resolve through the same state
// the index was built from and a hit can never name a document another
// snapshot's write moved. A missing index reports ErrIndexNotFound and an
// invalid query reports its TINQL parse error; topK <= 0 returns no hits.
func (c *Table) TinSearch(s Snapshot, path, tinql string, topK int) ([]TinHit, error) {
	if topK <= 0 {
		return nil, nil
	}
	ix, err := s.TinIndexForPath(path)
	if err != nil {
		return nil, err
	}
	q, err := ix.ParseTINQL(tinql)
	if err != nil {
		return nil, err
	}
	state := s.state
	if state == nil {
		return nil, ErrIndexNotFound
	}
	scored := ix.Score(q, topK, nil)
	hits := make([]TinHit, 0, len(scored))
	var (
		cachedID uint32
		chunk    *Chunk
	)
	for _, hit := range scored {
		chunkID := uint32(hit.Doc >> 32)
		if chunk == nil || chunkID != cachedID {
			chunk = state.Chunks.Get(chunkID)
			cachedID = chunkID
		}
		slot := int(hit.Doc & 0xffffffff)
		if chunk == nil || slot < 0 || slot >= MaxChunkDocuments ||
			chunk.Live&(uint64(1)<<uint(slot)) == 0 {
			continue
		}
		hits = append(hits, TinHit{Key: byteview.String(chunk.KeyBytes(slot)), Score: hit.Score})
	}
	return hits, nil
}
