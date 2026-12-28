// Package tin owns VibeDB's full-text search core: a zero-allocation
// tokenizer with PlanetScale-TIN-compatible normalization (case and accent
// folding, 0-based token positions), a positional inverted index, a TINQL
// query evaluator, and BM25 top-K scoring.
//
// The hot paths are allocation-free in steady state: the tokenizer streams
// token hashes to a callback, Match and Score reuse index-owned scratch, and
// the bulk ASCII fold has a GOEXPERIMENT=simd vector kernel with a scalar
// fallback (see fold_wide.go, selected per arch by fold_enable_amd64.go and
// fold_enable_arm64.go). The package depends only on the standard library.
//
// Landed surface: terms, phrases with slop, AND/OR/AND NOT, match-all,
// BM25, fuzzy, wildcard, ranges, MATCHES, proximity, span relations,
// positional filters, SQL DDL (CREATE INDEX ... USING tin) with the ==>
// operator, heap and durable store persistence, the Go Table API, and
// pgwire exposure.
package tin

import (
	"cmp"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/memlife"
)

// DocID identifies an indexed document. It is opaque to the index: callers
// map it to their row identity.
type DocID uint64

// Scored is one scored hit, sorted by descending Score (ties by DocID).
type Scored struct {
	Doc   DocID
	Score float64
}

// BM25。小: standard Okapi parameters.
const (
	bm25K1 = 1.2
	bm25B  = 0.75
)

// Index is an in-memory positional inverted index over folded term hashes.
//
// The zero value is not usable; build with NewIndex. An Index is safe for
// concurrent use: Add, Remove, and Seal take the exclusive write lock, while
// Match, Score, ParseTINQL, and other readers take the shared read lock with
// pooled per-query scratch so concurrent queries scale linearly across cores.
type Index struct {
	mu sync.RWMutex

	docs         u64Map[docMeta]
	docTerms     []uint64
	deadDocTerms uint64
	postIdx      u64Map[uint32]
	postHdrs     []postings
	postFree     []uint32
	idSlab       []DocID
	offSlab      []uint32
	posSlab      []uint32
	openSlabLen  int
	nDocs        int
	tokens       uint64
	sorted       bool
	foldBuf      []byte
	spellBuf     []byte

	// dict maps term hashes to their first-seen folded spelling span inside
	// spellArena. spellIdx orders the same vocabulary by spelling for wildcard,
	// fuzzy, range, and regex expansion. Both maps/slices and spellArena are
	// pointer-free so the Go GC does not scan the vocabulary. Spellings are
	// never pruned on Remove: a removed term keeps its spelling but its posting
	// list is gone, so expansions over it simply match nothing.
	//
	// A new term is appended to spellIdx; its last spellTail entries are the
	// terms learned since the table was last ordered, in arrival order.
	// orderVocabulary merges them in under the write lock, and every reader
	// of spellIdx takes its lock through rlockVocab or rlockSorted, so
	// readers only ever see the table fully ordered.
	dict       u64Map[spellSpan]
	spellIdx   []spellEntry
	spellTail  int
	spellArena []byte
	// maxSpell bounds fuzzy DP scratch; it only grows with the vocabulary.
	maxSpell int

	// docLens indexes document lengths by DocID high bits (the store's
	// chunk address, or zero for raw sequential ids), each with its own
	// base-anchored dense array. Packed (chunk, slot) ids land in tiny
	// per-chunk arrays instead of killing one flat array at the first
	// chunk boundary; sequential ids share a single growing array exactly
	// like before. Sparse jumps stay map-served without poisoning later
	// contiguous runs. Lengths are only read for live posting-derived
	// documents, so a zeroed removal slot is never observed. The docs
	// map stays the source of truth for everything the arrays do not
	// cover.
	docLens      u64Map[uint32]
	docLenChunks []docLenChunk
	// minDocLen is the shortest length ever noted. Removals can only
	// leave it stale-low, which keeps block score upper bounds valid
	// (conservative); clearing every document re-establishes it.
	minDocLen uint32

	// analyzer selects optional language-specific normalization/stemming.
	// Zero value is AnalyzerDefault (exact existing PlanetScale TIN behavior).
	analyzer Analyzer

	// hotScratch caches one warm queryScratch per Index for deterministic
	// zero-allocation steady-state queries (including across GC cycles and
	// under -race where sync.Pool drops puts); concurrent readers beyond 1
	// use the per-P queryScratchPool with zero lock contention.
	hotScratch atomic.Pointer[queryScratch]
}

// queryScratch holds per-query mutable staging buffers pooled via
// queryScratchPool so concurrent readers under Index.mu.RLock execute with
// zero lock contention and zero steady-state heap allocations.
type queryScratch struct {
	scratchS       []Scored
	scoreTF        []float64
	scoreDL        []float64
	scoreOut       []float64
	topHeap        []Scored
	andKeep        []DocID
	andSums        []float64
	andDL          []float64
	andPTF         []float64
	andPDL         []float64
	andOther       []DocID
	andPos         []int
	andPoss        [][]int
	decIDs         []DocID
	blk            [sealedBlkCacheEntries]sealedBlkCache
	blkVictim      uint64
	termLists      []*postings
	wandCurs       []wandCursor
	matchCands     []DocID
	matchSlotLists [][]uint32
	matchPosStage  []uint32
	matchOther     []DocID
	missSrc        *sealedPostings
	missBlk        int
	// Canonical-fold staging for scoreKids: run boundaries (a stack,
	// nested booleans push above their parent), merge cursors, and the
	// merged run before it copies back.
	runEnds  []int
	runHeads []runHead
	mergeOut []Scored
	// docStack stages boolean match levels (see pushMatch): each level's
	// kids land in consecutive runs above its mark and combine in place.
	docStack []DocID
	// Per-query memoized length chunk cache (race-free under RLock).
	lenCacheOK   bool
	lenCacheKey  uint32
	lenCacheArr  []uint32
	lenCacheBase uint64
}

const (
	maxPooledQueryScratchDocs  = 1 << 16
	maxPooledQueryScratchTerms = 256
)

var queryScratchPool = memlife.NewPool(nil, func(sc *queryScratch) bool {
	return cap(sc.decIDs) <= maxPooledQueryScratchDocs &&
		cap(sc.matchCands) <= maxPooledQueryScratchDocs &&
		cap(sc.termLists) <= maxPooledQueryScratchTerms
})

func (ix *Index) getQueryScratch() *queryScratch {
	if ix.hotScratch.Load() != nil {
		if sc := ix.hotScratch.Swap(nil); sc != nil {
			return sc
		}
	}
	return queryScratchPool.Get()
}

func (ix *Index) putQueryScratch(sc *queryScratch) {
	sc.dropRefs()
	if ix.hotScratch.Load() == nil && ix.hotScratch.CompareAndSwap(nil, sc) {
		return
	}
	queryScratchPool.Put(sc)
}

// dropRefs clears sc's pointer-bearing fields so pooled scratch never pins
// old Indexes or posting lists across GC cycles. It also invalidates the
// length cache, whose key names a chunk but not the index it came from: a
// scratch moving to another index must drop it first.
func (sc *queryScratch) dropRefs() {
	sc.lenCacheOK = false
	sc.lenCacheArr = nil
	sc.missSrc = nil
	for i := range sc.blk {
		sc.blk[i].src = nil
	}
	if len(sc.termLists) > 0 {
		clear(sc.termLists)
		sc.termLists = sc.termLists[:0]
	}
	if len(sc.andPoss) > 0 {
		clear(sc.andPoss)
		sc.andPoss = sc.andPoss[:0]
	}
	if cap(sc.wandCurs) > 0 {
		clear(sc.wandCurs[:cap(sc.wandCurs)])
		sc.wandCurs = sc.wandCurs[:0]
	}
}

// rlockSorted acquires a shared read lock on ix, ensuring all posting lists
// are sorted and the vocabulary is ordered. In steady state (ix.sorted ==
// true and no newly learned terms, including all sealed indexes) this takes
// only RLock with zero exclusive-lock contention.
func (ix *Index) rlockSorted() {
	ix.mu.RLock()
	for !ix.sorted || ix.spellTail != 0 {
		ix.mu.RUnlock()
		ix.mu.Lock()
		ix.ensureSorted()
		ix.mu.Unlock()
		ix.mu.RLock()
	}
}

// rlockVocab acquires a shared read lock on ix, ensuring the vocabulary is
// ordered. Query parsing expands patterns over the vocabulary without
// reading a posting list's order, so it does not pay for the posting sort.
func (ix *Index) rlockVocab() {
	ix.mu.RLock()
	for ix.spellTail != 0 {
		ix.mu.RUnlock()
		ix.mu.Lock()
		ix.orderVocabulary()
		ix.mu.Unlock()
		ix.mu.RLock()
	}
}

// docLenChunk is one dense length run: slots base..base+len(arr)-1.
type docLenChunk struct {
	base uint64
	arr  []uint32
}

func (ix *Index) docLenChunkOf(key uint32) *docLenChunk {
	if idx, ok := ix.docLens.Get(uint64(key)); ok {
		return &ix.docLenChunks[idx]
	}
	return nil
}

// noteDocLength tracks id's length in its chunk's dense array. Call with
// the document not yet inserted so an empty docs table still establishes
// the global minimum. A slot extending its chunk's run appends; a slot
// landing inside overwrites (replace); anything else stays table-served,
// so one sparse id never poisons its chunk's later contiguous runs.
func (ix *Index) noteDocLength(id DocID, length uint32) {
	if ix.docs.Len() == 0 || length < ix.minDocLen {
		ix.minDocLen = length
	}
	key := uint32(uint64(id) >> 32)
	slot := uint64(id) & 0xffffffff
	idx, ok := ix.docLens.Get(uint64(key))
	if !ok {
		idx = uint32(len(ix.docLenChunks))
		ix.docLenChunks = append(ix.docLenChunks, docLenChunk{base: slot})
		ix.docLens.Set(uint64(key), idx)
	}
	c := &ix.docLenChunks[idx]
	if d := slot - c.base; d < uint64(len(c.arr)) {
		c.arr[d] = length
	} else if d == uint64(len(c.arr)) {
		c.arr = append(c.arr, length)
	}
}

// docLength returns id's length without mutating Index (safe under RLock).
func (ix *Index) docLength(id DocID) uint32 {
	key := uint32(uint64(id) >> 32)
	slot := uint64(id) & 0xffffffff
	if c := ix.docLenChunkOf(key); c != nil {
		if d := slot - c.base; d < uint64(len(c.arr)) {
			return c.arr[d]
		}
	}
	meta, _ := ix.docs.Get(uint64(id))
	return meta.length
}

// docLength returns id's length using per-query chunk memoization: one cached
// array probe while scoring walks a chunk run, one table probe at each chunk
// crossing, and the docs table for ids no dense run covers.
func (sc *queryScratch) docLength(ix *Index, id DocID) uint32 {
	key := uint32(uint64(id) >> 32)
	slot := uint64(id) & 0xffffffff
	if sc.lenCacheOK && sc.lenCacheKey == key {
		if d := slot - sc.lenCacheBase; d < uint64(len(sc.lenCacheArr)) {
			return sc.lenCacheArr[d]
		}
	}
	if c := ix.docLenChunkOf(key); c != nil {
		sc.lenCacheOK = true
		sc.lenCacheKey = key
		sc.lenCacheArr = c.arr
		sc.lenCacheBase = c.base
		if d := slot - c.base; d < uint64(len(c.arr)) {
			return c.arr[d]
		}
	}
	meta, _ := ix.docs.Get(uint64(id))
	return meta.length
}

// spellSpan locates one folded spelling inside Index.spellArena without a Go
// string pointer, keeping Index.dict GC-invisible (noscan).
type spellSpan struct {
	off    uint32
	length uint32
}

// spellEntry is one vocabulary row ordered by spelling, referencing bytes in
// Index.spellArena without pointers.
type spellEntry struct {
	off    uint32
	length uint32
	hash   uint64
}

// docMeta tracks per-document statistics for BM25 and the term slice span in
// Index.docTerms needed for exact Remove, with zero pointers.
type docMeta struct {
	length  uint32
	termOff uint32
	termLen uint32
}

const (
	openIDInitCap   = 1
	openOffInitCap  = 2
	openPosInitCap  = 1
	openMinSlabRows = 32
	openMaxSlabRows = 256
)

// postings is one term's posting list. ids is sorted exactly when the
// index's sorted flag holds; pos holds per-document positions with offsets
// in off (off has len(ids)+1), so the term frequency of entry i is always
// off[i+1]-off[i] with no separate frequency array. A sealed list packs the
// same rows bit-packed and delta-coded (see postings_sealed.go) with the
// open arrays released; readers branch on sealed, mutators unseal first.
type postings struct {
	ids    []DocID
	off    []uint32
	pos    []uint32
	sealed *sealedPostings
}

func (ix *Index) postingsOf(hash uint64) *postings {
	if idx, ok := ix.postIdx.Get(hash); ok {
		return &ix.postHdrs[idx]
	}
	return nil
}

func (ix *Index) putPostingsLocked(hash uint64, p postings) *postings {
	if idx, ok := ix.postIdx.Get(hash); ok {
		ix.postHdrs[idx] = p
		return &ix.postHdrs[idx]
	}
	var idx uint32
	if n := len(ix.postFree); n > 0 {
		idx = ix.postFree[n-1]
		ix.postFree = ix.postFree[:n-1]
		ix.postHdrs[idx] = p
	} else {
		idx = uint32(len(ix.postHdrs))
		ix.postHdrs = append(ix.postHdrs, p)
	}
	ix.postIdx.Set(hash, idx)
	return &ix.postHdrs[idx]
}

func (ix *Index) allocOpenPostingsLocked(hash uint64) *postings {
	if len(ix.idSlab) < openIDInitCap || len(ix.offSlab) < openOffInitCap || len(ix.posSlab) < openPosInitCap {
		n := ix.openSlabLen * 2
		if n < openMinSlabRows {
			n = openMinSlabRows
		} else if n > openMaxSlabRows {
			n = openMaxSlabRows
		}
		ix.openSlabLen = n
		ix.idSlab = make([]DocID, n)
		ix.offSlab = make([]uint32, n*openOffInitCap)
		ix.posSlab = make([]uint32, n)
	}
	ids := ix.idSlab[:0:openIDInitCap]
	ix.idSlab = ix.idSlab[openIDInitCap:]

	off := ix.offSlab[:1:openOffInitCap]
	off[0] = 0
	ix.offSlab = ix.offSlab[openOffInitCap:]

	pos := ix.posSlab[:0:openPosInitCap]
	ix.posSlab = ix.posSlab[openPosInitCap:]

	return ix.putPostingsLocked(hash, postings{ids: ids, off: off, pos: pos})
}

// NewIndex returns an empty Index.
func NewIndex() *Index {
	return &Index{}
}

// Docs returns the number of indexed documents.
func (ix *Index) Docs() int {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return ix.nDocs
}

// Clone returns an independent copy of ix whose sealed posting lists share
// their immutable packed payloads with ix. Mutating the clone (via Add,
// AddBytes, or Remove) transparently unseals only the posting lists for
// terms touched by the mutation, leaving ix and all untouched sealed lists
// unmodified and safe for concurrent readers.
func (ix *Index) Clone() *Index {
	ix.rlockSorted()
	defer ix.mu.RUnlock()
	cp := &Index{
		docs:         ix.docs.Clone(),
		docTerms:     append([]uint64(nil), ix.docTerms...),
		deadDocTerms: ix.deadDocTerms,
		postIdx:      ix.postIdx.Clone(),
		postHdrs:     make([]postings, len(ix.postHdrs)),
		postFree:     slices.Clone(ix.postFree),
		nDocs:        ix.nDocs,
		tokens:       ix.tokens,
		sorted:       ix.sorted,
		dict:         ix.dict.Clone(),
		spellIdx:     append([]spellEntry(nil), ix.spellIdx...),
		spellArena:   append([]byte(nil), ix.spellArena...),
		maxSpell:     ix.maxSpell,
		minDocLen:    ix.minDocLen,
		analyzer:     ix.analyzer,
	}
	for gi := range ix.postIdx.groups {
		gr := &ix.postIdx.groups[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			idx := gr.vals[slot]
			p := &ix.postHdrs[idx]
			if p.sealed != nil {
				cp.postHdrs[idx] = postings{sealed: p.sealed}
				continue
			}
			ids := make([]DocID, len(p.ids))
			copy(ids, p.ids)
			off := make([]uint32, len(p.off))
			copy(off, p.off)
			pos := make([]uint32, len(p.pos))
			copy(pos, p.pos)
			cp.postHdrs[idx] = postings{ids: ids, off: off, pos: pos}
		}
	}
	if len(ix.docLenChunks) > 0 {
		cp.docLens = ix.docLens.Clone()
		cp.docLenChunks = make([]docLenChunk, len(ix.docLenChunks))
		for i := range ix.docLenChunks {
			c := &ix.docLenChunks[i]
			arr := make([]uint32, len(c.arr))
			copy(arr, c.arr)
			cp.docLenChunks[i] = docLenChunk{base: c.base, arr: arr}
		}
	}
	return cp
}

// Add indexes text under id, replacing any previous document with the same
// id. Text is normalized exactly like query terms (case and accent folding),
// so index and query sides agree by construction.
//
// Documents of 256 bytes or more fold through the vector kernel into a reused
// scratch buffer; shorter documents scan directly. Either way the steady
// state allocates only for genuinely new terms, documents, and posting
// growth — never per byte or per token.
func (ix *Index) Add(id DocID, text string) {
	ix.mu.Lock()
	defer ix.mu.Unlock()

	if old, ok := ix.docs.Get(uint64(id)); ok {
		ix.removeLocked(id, old)
	}

	var length uint32
	termOff := uint32(len(ix.docTerms))
	ix.spellBuf = ix.spellBuf[:0]
	spell := &ix.spellBuf
	emit := func(hash uint64, pos uint32, spelling []byte) {
		length++
		ix.appendLocked(id, hash, pos)
		ix.learnLocked(hash, spelling)
	}
	if ix.analyzer != AnalyzerDefault {
		scanPortugueseString(text, ix.analyzer == AnalyzerPortugueseStop, spell, emit)
	} else if len(text) >= simdFoldThreshold && len(text) <= maxFoldDoc {
		if cap(ix.foldBuf) < len(text) {
			ix.foldBuf = make([]byte, len(text))
		}
		buf := ix.foldBuf[:len(text)]
		foldASCII(buf, text)
		scanFoldedRec(buf, spell, emit)
	} else {
		scanStringRec(text, spell, emit)
	}
	ix.noteDocLength(id, length)
	ix.docs.Set(uint64(id), docMeta{length: length, termOff: termOff, termLen: uint32(len(ix.docTerms)) - termOff})
	ix.nDocs++
	ix.tokens += uint64(length)
	ix.sorted = false
}

// AddBytes indexes a caller-owned buffer under id, replacing any previous
// document with the same id: the byte-first ingest lane. Analysis is
// identical to Add (same fold threshold, same normalization, same emit),
// so mixed Add/AddBytes indexes are indistinguishable.
//
// The buffer is used only for the call's duration and never retained:
// postings keep hashes and positions, the vocabulary copies new spellings
// into Index.spellArena. Callers reuse one buffer across documents with no
// per-call conversion; Add stays for string owners.
func (ix *Index) AddBytes(id DocID, text []byte) {
	ix.mu.Lock()
	defer ix.mu.Unlock()

	if old, ok := ix.docs.Get(uint64(id)); ok {
		ix.removeLocked(id, old)
	}

	var length uint32
	termOff := uint32(len(ix.docTerms))
	ix.spellBuf = ix.spellBuf[:0]
	spell := &ix.spellBuf
	emit := func(hash uint64, pos uint32, spelling []byte) {
		length++
		ix.appendLocked(id, hash, pos)
		ix.learnLocked(hash, spelling)
	}
	if ix.analyzer != AnalyzerDefault {
		scanPortugueseBytes(text, ix.analyzer == AnalyzerPortugueseStop, spell, emit)
	} else if len(text) >= simdFoldThreshold && len(text) <= maxFoldDoc {
		if cap(ix.foldBuf) < len(text) {
			ix.foldBuf = make([]byte, len(text))
		}
		buf := ix.foldBuf[:len(text)]
		foldASCIIBytes(buf, text)
		scanFoldedRec(buf, spell, emit)
	} else {
		scanBytesRec(text, spell, emit)
	}
	ix.noteDocLength(id, length)
	ix.docs.Set(uint64(id), docMeta{length: length, termOff: termOff, termLen: uint32(len(ix.docTerms)) - termOff})
	ix.nDocs++
	ix.tokens += uint64(length)
	ix.sorted = false
}

// appendLocked appends one token occurrence and records hash into ix.docTerms
// when hash is new to the document, for exact Remove.
func (ix *Index) appendLocked(id DocID, hash uint64, pos uint32) {
	p := ix.postingsOf(hash)
	if p == nil {
		// off holds one boundary per entry plus the initial zero, so
		// positions(row) is always pos[off[row]:off[row+1]].
		p = ix.allocOpenPostingsLocked(hash)
	}
	// Mutating a sealed list decodes it in place first; Seal is a
	// build-final optimization, not a lock.
	p.openSealed()
	if n := len(p.ids); n > 0 && p.ids[n-1] == id {
		p.pos = append(p.pos, pos)
		p.off[n] = uint32(len(p.pos))
		return
	}
	p.ids = append(p.ids, id)
	p.pos = append(p.pos, pos)
	p.off = append(p.off, uint32(len(p.pos)))
	ix.docTerms = append(ix.docTerms, hash)
}

// Remove drops id from the index, reporting whether it was present.
func (ix *Index) Remove(id DocID) bool {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	old, ok := ix.docs.Get(uint64(id))
	if !ok {
		return false
	}
	ix.removeLocked(id, old)
	return true
}

func (ix *Index) removeLocked(id DocID, old docMeta) {
	// Removal binary-searches posting lists, so an index that never
	// matched (never sorted) must sort first: out-of-order Adds leave
	// lists unsorted, and searching those misses live rows, ghosting
	// replaced documents. The sort is amortized — the next Match would
	// pay it anyway.
	ix.ensureSorted()
	for _, hash := range ix.docTerms[old.termOff : old.termOff+old.termLen] {
		idx, ok := ix.postIdx.Get(hash)
		if !ok {
			continue
		}
		p := &ix.postHdrs[idx]
		p.openSealed()
		n := len(p.ids)
		lo, hi := 0, n
		for lo < hi {
			m := lo + (hi-lo)/2
			if p.ids[m] < id {
				lo = m + 1
			} else {
				hi = m
			}
		}
		if lo >= n || p.ids[lo] != id {
			continue
		}
		start, end := p.off[lo], p.off[lo+1]
		p.pos = append(p.pos[:start], p.pos[end:]...)
		width := end - start
		for i := lo + 1; i <= n; i++ {
			p.off[i] -= width
		}
		p.ids = append(p.ids[:lo], p.ids[lo+1:]...)
		p.off = append(p.off[:lo], p.off[lo+1:]...)
		if len(p.ids) == 0 {
			ix.postHdrs[idx] = postings{}
			ix.postIdx.Delete(hash)
			ix.postFree = append(ix.postFree, idx)
		}
	}
	ix.docs.Delete(uint64(id))
	if c := ix.docLenChunkOf(uint32(uint64(id) >> 32)); c != nil {
		if d := uint64(id)&0xffffffff - c.base; d < uint64(len(c.arr)) {
			c.arr[d] = 0
		}
	}
	ix.nDocs--
	ix.tokens -= uint64(old.length)
	ix.deadDocTerms += uint64(old.termLen)
	if ix.docs.Len() == 0 {
		ix.docTerms = ix.docTerms[:0]
		ix.deadDocTerms = 0
	} else if len(ix.docTerms) > 4096 && ix.deadDocTerms > uint64(len(ix.docTerms))/2 {
		ix.compactDocTermsLocked()
	}
}

func (ix *Index) compactDocTermsLocked() {
	live := len(ix.docTerms) - int(ix.deadDocTerms)
	if live < 0 {
		live = 0
	}
	next := make([]uint64, 0, live)
	for gi := range ix.docs.groups {
		gr := &ix.docs.groups[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			meta := gr.vals[slot]
			if meta.termLen == 0 {
				meta.termOff = 0
				gr.vals[slot] = meta
				continue
			}
			off := uint32(len(next))
			next = append(next, ix.docTerms[meta.termOff:meta.termOff+meta.termLen]...)
			meta.termOff = off
			gr.vals[slot] = meta
		}
	}
	ix.docTerms = next
	ix.deadDocTerms = 0
}

type postingSortScratch struct {
	ord []int
	ids []DocID
	pos []uint32
	off []uint32
}

var (
	postingSortScratchHot  atomic.Pointer[postingSortScratch]
	postingSortScratchPool sync.Pool
)

const postingSortScratchMaxCap = 65536

func getPostingSortScratch() *postingSortScratch {
	if p := postingSortScratchHot.Swap(nil); p != nil {
		return p
	}
	if p, ok := postingSortScratchPool.Get().(*postingSortScratch); ok {
		return p
	}
	return &postingSortScratch{}
}

func resetSortBuffer[T any](buf []T) []T {
	if cap(buf) > postingSortScratchMaxCap {
		return nil
	}
	return buf[:0]
}

func (s *postingSortScratch) release() {
	s.ord = resetSortBuffer(s.ord)
	s.ids = resetSortBuffer(s.ids)
	s.pos = resetSortBuffer(s.pos)
	s.off = resetSortBuffer(s.off)
	if postingSortScratchHot.CompareAndSwap(nil, s) {
		return
	}
	postingSortScratchPool.Put(s)
}

// ensureSorted orders every posting list by document and the vocabulary by
// spelling. Adds append in document-id order only by luck, so the first
// Match or Score after a batch of Adds pays one amortized sort.
func (ix *Index) ensureSorted() {
	ix.orderVocabulary()
	if ix.sorted {
		return
	}
	scratch := getPostingSortScratch()
	defer scratch.release()
	for gi := range ix.postIdx.groups {
		gr := &ix.postIdx.groups[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			p := &ix.postHdrs[gr.vals[slot]]
			// Sealed lists are sorted by construction; mutators unseal.
			if p.sealed != nil || len(p.ids) < 2 {
				continue
			}
			p.sort(scratch)
		}
	}
	ix.sorted = true
}

// Seal compresses every posting list bit-packed and delta-coded (see
// postings_sealed.go) and releases the open arrays. Seal is terminal for a
// build-final index: later Adds transparently unseal the lists they touch.
// A list whose id gap escapes 32 bits stays open. Durable generation builds
// seal after their single scan; heap callers seal explicitly.
func (ix *Index) Seal() {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	ix.ensureSorted()
	for gi := range ix.postIdx.groups {
		gr := &ix.postIdx.groups[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			p := &ix.postHdrs[gr.vals[slot]]
			if p.sealed != nil {
				continue
			}
			// Adopt the packed form only when it shrinks: the block
			// directory costs ~52 bytes, so rare-term lists stay open.
			// Compression never regresses space, by construction.
			if s := p.seal(ix); s != nil && s.sealedBytes() < p.openBytes() {
				p.sealed = s
				p.ids, p.off, p.pos = nil, nil, nil
			}
		}
	}
	// Release unused open-posting slab tails and oversized build scratch.
	ix.idSlab, ix.offSlab, ix.posSlab = nil, nil, nil
	ix.openSlabLen = 0
	if cap(ix.foldBuf) > 4096 {
		ix.foldBuf = nil
	}
	if cap(ix.spellBuf) > 4096 {
		ix.spellBuf = nil
	}
	if cap(ix.docTerms) > 4096 && cap(ix.docTerms)-len(ix.docTerms) > len(ix.docTerms)/4 {
		compacted := make([]uint64, len(ix.docTerms))
		copy(compacted, ix.docTerms)
		ix.docTerms = compacted
	}
	if cap(ix.postHdrs) > 1024 && cap(ix.postHdrs)-len(ix.postHdrs) > len(ix.postHdrs)/4 {
		compacted := make([]postings, len(ix.postHdrs))
		copy(compacted, ix.postHdrs)
		ix.postHdrs = compacted
	}
	if cap(ix.spellIdx) > 1024 && cap(ix.spellIdx)-len(ix.spellIdx) > len(ix.spellIdx)/4 {
		compacted := make([]spellEntry, len(ix.spellIdx))
		copy(compacted, ix.spellIdx)
		ix.spellIdx = compacted
	}
	if cap(ix.spellArena) > 4096 && cap(ix.spellArena)-len(ix.spellArena) > len(ix.spellArena)/4 {
		compacted := make([]byte, len(ix.spellArena))
		copy(compacted, ix.spellArena)
		ix.spellArena = compacted
	}
	ix.sorted = true
}

// openBytes tallies one open list: 8 bytes per id, 4 per offset
// boundary, 4 per position.
func (p *postings) openBytes() uint64 {
	return 8*uint64(len(p.ids)) + 4*uint64(len(p.off)) + 4*uint64(len(p.pos))
}

// sort orders one posting list by ascending DocID. Already-sorted lists
// return in O(n) with zero allocations; unsorted lists use O(n log n) sorting
// with a caller-owned scratch buffer to avoid quadratic worst-case stalls on
// multi-tier or out-of-order bulk ingestion.
func (p *postings) sort(s *postingSortScratch) {
	n := len(p.ids)
	if n <= 1 {
		return
	}
	sorted := true
	for i := 1; i < n; i++ {
		if p.ids[i-1] > p.ids[i] {
			sorted = false
			break
		}
	}
	if sorted {
		return
	}
	if cap(s.ord) < n {
		s.ord = make([]int, n)
	} else {
		s.ord = s.ord[:n]
	}
	for i := range s.ord {
		s.ord[i] = i
	}
	slices.SortFunc(s.ord, func(a, b int) int {
		if c := cmp.Compare(p.ids[a], p.ids[b]); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
	if cap(s.ids) < n {
		s.ids = make([]DocID, n)
	} else {
		s.ids = s.ids[:n]
	}
	total := uint64(0)
	for i, o := range s.ord {
		s.ids[i] = p.ids[o]
		total += uint64(p.off[o+1] - p.off[o])
	}
	if uint64(cap(s.pos)) < total {
		s.pos = make([]uint32, 0, total)
	} else {
		s.pos = s.pos[:0]
	}
	if cap(s.off) < n+1 {
		s.off = make([]uint32, n+1)
	} else {
		s.off = s.off[:n+1]
	}
	for i, o := range s.ord {
		s.off[i] = uint32(len(s.pos))
		s.pos = append(s.pos, p.pos[p.off[o]:p.off[o+1]]...)
	}
	s.off[n] = uint32(len(s.pos))
	// Copy sorted arrays back into p's existing backing slices so repeated
	// sorts during incremental ingestion allocate zero bytes.
	copy(p.ids[:n], s.ids)
	copy(p.pos[:len(s.pos)], s.pos)
	copy(p.off[:n+1], s.off)
}

// AppendLiveDocIDs appends all live document IDs in ix in ascending order to dst.
func (ix *Index) AppendLiveDocIDs(dst []DocID) []DocID {
	if ix == nil {
		return dst
	}
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return ix.appendAllDocs(dst)
}

// ForEachLiveDocID streams every live document ID in ix to fn without
// allocating an intermediate slice, stopping early if fn returns false.
func (ix *Index) ForEachLiveDocID(fn func(DocID) bool) {
	if ix == nil || fn == nil {
		return
	}
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	for gi := range ix.docs.groups {
		gr := &ix.docs.groups[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			if !fn(DocID(gr.keys[slot])) {
				return
			}
		}
	}
}
