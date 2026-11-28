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
// operator, heap and durable store persistence, the Go Collection API, and
// pgwire exposure.
package tin

import (
	"sync"
	"sync/atomic"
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

	docs     map[DocID]docMeta
	post     map[uint64]*postings
	nDocs    int
	tokens   uint64
	sorted   bool
	foldBuf  []byte
	spellBuf []byte

	// dict maps term hashes to their first-seen folded spelling. spellIdx
	// orders the same vocabulary by spelling for wildcard, fuzzy, range,
	// and regex expansion. Spellings are never pruned on Remove: a removed
	// term keeps its spelling but its posting list is gone, so expansions
	// over it simply match nothing.
	dict     map[uint64]string
	spellIdx []spellEntry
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
	docLens map[uint32]*docLenChunk
	// minDocLen is the shortest length ever noted. Removals can only
	// leave it stale-low, which keeps block score upper bounds valid
	// (conservative); clearing every document re-establishes it.
	minDocLen uint32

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
	scratchS        []Scored
	scoreTF         []float64
	scoreDL         []float64
	scoreOut        []float64
	topHeap         []Scored
	andKeep         []DocID
	andSums         []float64
	andDL           []float64
	andPTF          []float64
	andPDL          []float64
	andKids         []Query
	andOther        []DocID
	andPos          []int
	andPoss         [][]int
	decIDs          []DocID
	decPos          []uint32
	blk             [sealedBlkCacheEntries]sealedBlkCache
	blkVictim       uint64
	termLists       []*postings
	wandCurs        []wandCursor
	matchKeep       []DocID
	matchCands      []DocID
	matchSlotLists  [][]uint32
	matchChainSlots []uint32
	matchPosStage   []uint32
	matchOther      []DocID
	missSrc         *sealedPostings
	missBlk         int
	// Per-query memoized length chunk cache (race-free under RLock).
	lenCacheOK   bool
	lenCacheKey  uint32
	lenCacheArr  []uint32
	lenCacheBase uint64
}

var queryScratchPool = sync.Pool{
	New: func() any { return new(queryScratch) },
}

func (ix *Index) getQueryScratch() *queryScratch {
	if ix.hotScratch.Load() != nil {
		if sc := ix.hotScratch.Swap(nil); sc != nil {
			return sc
		}
	}
	return queryScratchPool.Get().(*queryScratch)
}

func (ix *Index) putQueryScratch(sc *queryScratch) {
	// Clear pointer-bearing fields so pooled scratch never pins old Indexes
	// or posting lists across GC cycles.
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
	if len(sc.andKids) > 0 {
		clear(sc.andKids)
		sc.andKids = sc.andKids[:0]
	}
	if len(sc.andPoss) > 0 {
		clear(sc.andPoss)
		sc.andPoss = sc.andPoss[:0]
	}
	if len(sc.matchSlotLists) > 0 {
		clear(sc.matchSlotLists)
		sc.matchSlotLists = sc.matchSlotLists[:0]
	}
	if cap(sc.wandCurs) > 0 {
		clear(sc.wandCurs[:cap(sc.wandCurs)])
		sc.wandCurs = sc.wandCurs[:0]
	}
	if ix.hotScratch.Load() == nil && ix.hotScratch.CompareAndSwap(nil, sc) {
		return
	}
	queryScratchPool.Put(sc)
}

// rlockSorted acquires a shared read lock on ix, ensuring all posting lists
// are sorted. In steady state (ix.sorted == true, including all sealed
// indexes) this takes only RLock with zero exclusive-lock contention.
func (ix *Index) rlockSorted() {
	ix.mu.RLock()
	if ix.sorted {
		return
	}
	for !ix.sorted {
		ix.mu.RUnlock()
		ix.mu.Lock()
		ix.ensureSorted()
		ix.mu.Unlock()
		ix.mu.RLock()
	}
}

// docLenChunk is one dense length run: slots base..base+len(arr)-1.
type docLenChunk struct {
	base uint64
	arr  []uint32
}

// noteDocLength tracks id's length in its chunk's dense array. Call with
// the document not yet inserted so an empty docs map still establishes
// the global minimum. A slot extending its chunk's run appends; a slot
// landing inside overwrites (replace); anything else stays map-served,
// so one sparse id never poisons its chunk's later contiguous runs.
func (ix *Index) noteDocLength(id DocID, length uint32) {
	if len(ix.docs) == 0 || length < ix.minDocLen {
		ix.minDocLen = length
	}
	key := uint32(uint64(id) >> 32)
	slot := uint64(id) & 0xffffffff
	c := ix.docLens[key]
	if c == nil {
		if ix.docLens == nil {
			ix.docLens = make(map[uint32]*docLenChunk)
		}
		c = &docLenChunk{base: slot}
		ix.docLens[key] = c
	}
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
	if c := ix.docLens[key]; c != nil {
		if d := slot - c.base; d < uint64(len(c.arr)) {
			return c.arr[d]
		}
	}
	return ix.docs[id].length
}

// docLength returns id's length using per-query chunk memoization: one cached
// array probe while scoring walks a chunk run, one map probe at each chunk
// crossing, and the docs map for ids no dense run covers.
func (sc *queryScratch) docLength(ix *Index, id DocID) uint32 {
	key := uint32(uint64(id) >> 32)
	slot := uint64(id) & 0xffffffff
	if sc.lenCacheOK && sc.lenCacheKey == key {
		if d := slot - sc.lenCacheBase; d < uint64(len(sc.lenCacheArr)) {
			return sc.lenCacheArr[d]
		}
	}
	if c := ix.docLens[key]; c != nil {
		sc.lenCacheOK = true
		sc.lenCacheKey = key
		sc.lenCacheArr = c.arr
		sc.lenCacheBase = c.base
		if d := slot - c.base; d < uint64(len(c.arr)) {
			return c.arr[d]
		}
	}
	return ix.docs[id].length
}

// spellEntry is one vocabulary row ordered by spelling.
type spellEntry struct {
	spell string
	hash  uint64
}

// docMeta tracks per-document statistics for BM25 and the term list needed
// for exact Remove.
type docMeta struct {
	length uint32
	terms  []uint64
}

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

// NewIndex returns an empty Index.
func NewIndex() *Index {
	return &Index{
		docs: make(map[DocID]docMeta),
		post: make(map[uint64]*postings),
		dict: make(map[uint64]string),
	}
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
		docs:      make(map[DocID]docMeta, len(ix.docs)),
		post:      make(map[uint64]*postings, len(ix.post)),
		nDocs:     ix.nDocs,
		tokens:    ix.tokens,
		sorted:    ix.sorted,
		dict:      make(map[uint64]string, len(ix.dict)),
		spellIdx:  append([]spellEntry(nil), ix.spellIdx...),
		maxSpell:  ix.maxSpell,
		minDocLen: ix.minDocLen,
	}
	for id, meta := range ix.docs {
		cp.docs[id] = meta
	}
	for h, p := range ix.post {
		if p.sealed != nil {
			cp.post[h] = &postings{sealed: p.sealed}
			continue
		}
		ids := make([]DocID, len(p.ids))
		copy(ids, p.ids)
		off := make([]uint32, len(p.off))
		copy(off, p.off)
		pos := make([]uint32, len(p.pos))
		copy(pos, p.pos)
		cp.post[h] = &postings{ids: ids, off: off, pos: pos}
	}
	for h, sp := range ix.dict {
		cp.dict[h] = sp
	}
	if len(ix.docLens) > 0 {
		cp.docLens = make(map[uint32]*docLenChunk, len(ix.docLens))
		for k, c := range ix.docLens {
			arr := make([]uint32, len(c.arr))
			copy(arr, c.arr)
			cp.docLens[k] = &docLenChunk{base: c.base, arr: arr}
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

	if old, ok := ix.docs[id]; ok {
		ix.removeLocked(id, old)
	}

	var length uint32
	var terms []uint64
	ix.spellBuf = ix.spellBuf[:0]
	spell := &ix.spellBuf
	emit := func(hash uint64, pos uint32, spelling []byte) {
		length++
		terms = ix.appendLocked(id, hash, pos, terms)
		ix.learnLocked(hash, spelling)
	}
	if len(text) >= simdFoldThreshold && len(text) <= maxFoldDoc {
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
	ix.docs[id] = docMeta{length: length, terms: terms}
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
// into owned strings. Callers reuse one buffer across documents with no
// per-call conversion; Add stays for string owners.
func (ix *Index) AddBytes(id DocID, text []byte) {
	ix.mu.Lock()
	defer ix.mu.Unlock()

	if old, ok := ix.docs[id]; ok {
		ix.removeLocked(id, old)
	}

	var length uint32
	var terms []uint64
	ix.spellBuf = ix.spellBuf[:0]
	spell := &ix.spellBuf
	emit := func(hash uint64, pos uint32, spelling []byte) {
		length++
		terms = ix.appendLocked(id, hash, pos, terms)
		ix.learnLocked(hash, spelling)
	}
	if len(text) >= simdFoldThreshold && len(text) <= maxFoldDoc {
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
	ix.docs[id] = docMeta{length: length, terms: terms}
	ix.nDocs++
	ix.tokens += uint64(length)
	ix.sorted = false
}

// appendLocked appends one token occurrence and returns the document's term
// list (extended when hash is new to the document, for exact Remove).
func (ix *Index) appendLocked(id DocID, hash uint64, pos uint32, terms []uint64) []uint64 {
	p := ix.post[hash]
	if p == nil {
		// off holds one boundary per entry plus the initial zero, so
		// positionsOf(row) is always pos[off[row]:off[row+1]].
		p = &postings{off: []uint32{0}}
		ix.post[hash] = p
	}
	// Mutating a sealed list decodes it in place first; Seal is a
	// build-final optimization, not a lock.
	p.openSealed()
	if n := len(p.ids); n > 0 && p.ids[n-1] == id {
		p.pos = append(p.pos, pos)
		p.off[n] = uint32(len(p.pos))
		return terms
	}
	p.ids = append(p.ids, id)
	p.pos = append(p.pos, pos)
	p.off = append(p.off, uint32(len(p.pos)))
	return append(terms, hash)
}

// Remove drops id from the index, reporting whether it was present.
func (ix *Index) Remove(id DocID) bool {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	old, ok := ix.docs[id]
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
	for _, hash := range old.terms {
		p := ix.post[hash]
		if p == nil {
			continue
		}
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
			delete(ix.post, hash)
		}
	}
	delete(ix.docs, id)
	if c := ix.docLens[uint32(uint64(id)>>32)]; c != nil {
		if d := uint64(id)&0xffffffff - c.base; d < uint64(len(c.arr)) {
			c.arr[d] = 0
		}
	}
	ix.nDocs--
	ix.tokens -= uint64(old.length)
}

// ensureSorted orders every posting list by document. Adds append in
// document-id order only by luck, so the first Match or Score after a batch
// of Adds pays one amortized sort.
func (ix *Index) ensureSorted() {
	if ix.sorted {
		return
	}
	for _, p := range ix.post {
		// Sealed lists are sorted by construction; mutators unseal.
		if p.sealed != nil || len(p.ids) < 2 {
			continue
		}
		sortPostings(p)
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
	for _, p := range ix.post {
		if p.sealed != nil {
			continue
		}
		// Adopt the packed form only when it shrinks: the block
		// directory costs ~52 bytes, so rare-term lists stay open.
		// Compression never regresses space, by construction.
		if s := sealPostingsWithLens(p, ix); s != nil && s.sealedBytes() < openBytesOf(p) {
			p.sealed = s
			p.ids, p.off, p.pos = nil, nil, nil
		}
	}
	ix.sorted = true
}

// openBytesOf tallies one open list: 8 bytes per id, 4 per offset
// boundary, 4 per position.
func openBytesOf(p *postings) uint64 {
	return 8*uint64(len(p.ids)) + 4*uint64(len(p.off)) + 4*uint64(len(p.pos))
}

// sortPostings orders one posting list by document. Adds usually arrive in
// document order already, so insertion sort is effectively linear; the
// general case stays quadratic but runs only on the amortized sort path,
// never per query.
func sortPostings(p *postings) {
	n := len(p.ids)
	ord := make([]int, n)
	for i := range ord {
		ord[i] = i
	}
	for i := 1; i < n; i++ {
		j := i
		for j > 0 && p.ids[ord[j-1]] > p.ids[ord[j]] {
			ord[j-1], ord[j] = ord[j], ord[j-1]
			j--
		}
	}
	if isIdentity(ord) {
		return
	}
	ids := make([]DocID, n)
	widths := make([]uint32, n)
	total := uint32(0)
	for i, o := range ord {
		ids[i] = p.ids[o]
		widths[i] = p.off[o+1] - p.off[o]
		total += widths[i]
	}
	pos := make([]uint32, 0, total)
	off := make([]uint32, n+1)
	for i, o := range ord {
		off[i] = uint32(len(pos))
		pos = append(pos, p.pos[p.off[o]:p.off[o+1]]...)
	}
	off[n] = uint32(len(pos))
	p.ids, p.pos, p.off = ids, pos, off
}

// isIdentity reports whether ord is the identity permutation.
func isIdentity(ord []int) bool {
	for i, o := range ord {
		if o != i {
			return false
		}
	}
	return true
}
