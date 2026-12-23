package tin

import (
	"bytes"
	"regexp"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/filterset"
)

// Layered full-text view: an immutable on-disk base, a tombstone set over
// its ordinals, and a small in-memory delta.
//
// A mutated durable table keeps its postings on disk. Each generation's
// view is the shared sealed base (*SealedReader) minus the base documents
// its tombstones kill, plus a delta *Index holding only the documents added
// or rewritten since that base. An update tombstones the base ordinal and
// re-adds the document to the delta under the SAME ordinal, so every live
// document lives in exactly one layer and ordinals stay unique across the
// live view: the layers merge by DocID with no remap. Memory is the delta,
// the tombstones, and the base's resident directory, never the base's
// postings.
//
// Bit-exactness against a fresh build over the same documents (the parity
// gate) rests on four facts:
//   - a live document lives in exactly one layer and holds there exactly
//     the tokens a fresh build gives it, so its tf and length are equal;
//   - N, total tokens, and every df are integer identities —
//     N = base.N − deadDocs + delta.N, tokens likewise, and
//     df(t) = base.df(t) − |dead ∩ base.postings(t)| + delta.df(t) — so
//     idf and the length average are the same float inputs bit for bit;
//   - every (term, document) contribution is a pure element-wise function
//     of (idf, avg, boost, tf, dl) with the same operation order in the
//     scalar and SIMD lanes (bm25Scores is batching independent);
//   - kid order is canonical: the layered view is one more postingSource,
//     so the generic evaluator folds kid contributions in query-kid order
//     whichever layer a posting came from (see scoreIntoWithScratch), and
//     span statistics count the merged, i.e. combined, matches.
//
// The dedicated top-K paths score each layer under the pinned combined
// statistics and merge the per-layer top-Ks: a document the global top-K
// keeps has fewer than topK better-or-equal documents globally, hence in
// its own layer, so its layer's top-K holds it (gather.go's argument). The
// pruned base kernels drop dead documents before any heap push, so a dead
// document can never raise the threshold that skips live blocks; block
// bounds are computed from the caller's statistics and the header's
// (maxTF, minDocLen), which tombstoning can only loosen, so they stay
// upper bounds.
//
// A Layered is mutated only while its build is derived (Add, Remove,
// TombstoneLayers, then Freeze) and is immutable once published: readers
// need no lock. The delta is sealed at Freeze and never mutated again, so
// its Index methods run without its lock.
type Layered struct {
	base  *SealedReader
	delta *Index
	dead  *Tombstones
	// deadDocs and deadTokens count the tombstoned ordinals present in
	// this index's base length table and their lengths: one ordinal space
	// serves several indexes, so a tombstone counts only where the base
	// holds the document.
	deadDocs   int
	deadTokens uint64
	// newDead lists the base documents this derivation tombstoned,
	// ascending after Freeze: inherited memo entries advance by probing
	// exactly these.
	newDead []DocID
	memo    dfMemo
}

// dfMemo caches |dead ∩ base.postings(t)| per term for one build. Readers take
// the wait-free atomic snapshot (pointer-free noscan open-addressed table) with
// zero RWMutex contention; writers update under mu and publish a new snapshot.
type dfMemo struct {
	snap atomic.Pointer[dfMemoSnap]
	mu   sync.RWMutex
	m    map[uint64]dfEntry
}

// dfMemoSnap is an immutable pointer-free open-addressed hash table over cached
// exact df entries. Only non-stale entries are stored in the snapshot so a
// lookup hit returns immediately without touching mu.
type dfMemoSnap struct {
	slots []dfMemoSlot
	mask  uint64
}

type dfMemoSlot struct {
	key  uint64
	dead uint32
	used uint32
}

func (s *dfMemoSnap) lookup(term uint64) (uint32, bool) {
	if s == nil || len(s.slots) == 0 {
		return 0, false
	}
	idx := (term * 0x9e3779b97f4a7c15) >> 32
	for {
		sl := s.slots[idx&s.mask]
		if sl.used == 0 {
			return 0, false
		}
		if sl.key == term {
			return sl.dead, true
		}
		idx++
	}
}

func buildDFMemoSnap(m map[uint64]dfEntry) *dfMemoSnap {
	exact := 0
	for _, e := range m {
		if !e.stale {
			exact++
		}
	}
	if exact == 0 {
		return nil
	}
	size := 16
	for size < exact*2 {
		size *= 2
	}
	slots := make([]dfMemoSlot, size)
	mask := uint64(size - 1)
	for term, e := range m {
		if e.stale {
			continue
		}
		idx := (term * 0x9e3779b97f4a7c15) >> 32
		for slots[idx&mask].used != 0 {
			idx++
		}
		slots[idx&mask] = dfMemoSlot{key: term, dead: e.dead, used: 1}
	}
	return &dfMemoSnap{slots: slots, mask: mask}
}

type dfEntry struct {
	dead  uint32
	stale bool
}

// NewLayered returns the plain view of base: no tombstone, empty delta.
func NewLayered(base *SealedReader) *Layered {
	return &Layered{base: base}
}

// Derive returns a mutable child view over the same base: dead must be a
// Derive of l's tombstone set (shared by every index of the child build),
// the delta is a copy-on-write clone of l's, and the df memo is inherited.
func (l *Layered) Derive(dead *Tombstones) *Layered {
	c := &Layered{base: l.base, dead: dead, deadDocs: l.deadDocs, deadTokens: l.deadTokens}
	if l.delta != nil {
		c.delta = l.delta.Clone()
	}
	l.memo.mu.RLock()
	if len(l.memo.m) > 0 {
		c.memo.m = make(map[uint64]dfEntry, len(l.memo.m))
		for t, e := range l.memo.m {
			if !e.stale {
				c.memo.m[t] = dfEntry{dead: e.dead, stale: true}
			}
		}
	}
	l.memo.mu.RUnlock()
	return c
}

// Base returns the sealed base layer.
func (l *Layered) Base() *SealedReader { return l.base }

// DeltaDocs returns the number of documents the delta holds.
func (l *Layered) DeltaDocs() int {
	if l.delta == nil {
		return 0
	}
	return l.delta.nDocs
}

// DeadDocs returns the number of tombstoned base documents.
func (l *Layered) DeadDocs() int { return l.deadDocs }

// Docs returns the live document count.
func (l *Layered) Docs() int {
	n, _ := l.corpus()
	return n
}

// AppendLiveDocIDs appends all live document IDs in l (live base + delta) in
// ascending order to dst.
func (l *Layered) AppendLiveDocIDs(dst []DocID) []DocID {
	if l == nil {
		return dst
	}
	mark := len(dst)
	if l.base != nil {
		dead := l.liveDead()
		for i := range l.base.lenVals {
			id := l.base.docAt(i)
			if !dead.Has(id) {
				dst = append(dst, id)
			}
		}
	}
	if l.delta != nil && l.delta.nDocs > 0 {
		var deltaIDs []DocID
		deltaIDs = l.delta.AppendLiveDocIDs(deltaIDs)
		dst = mergeDocsTail(dst, mark, deltaIDs)
	}
	return dst
}

// ForEachLiveDocID streams every live document ID in l (live base + delta) to
// fn without allocating an intermediate slice, stopping early if fn returns false.
func (l *Layered) ForEachLiveDocID(fn func(DocID) bool) {
	if l == nil || fn == nil {
		return
	}
	if l.base != nil {
		dead := l.liveDead()
		for i := range l.base.lenVals {
			id := l.base.docAt(i)
			if !dead.Has(id) {
				if !fn(id) {
					return
				}
			}
		}
	}
	if l.delta != nil && l.delta.nDocs > 0 {
		for id := range l.delta.docs {
			if !fn(id) {
				return
			}
		}
	}
}

// HasBaseDoc reports whether the base layer holds a document under ord.
func (l *Layered) HasBaseDoc(ord DocID) bool {
	_, ok := l.base.docLen(ord)
	return ok
}

// Add indexes text under ord in the delta, replacing a delta document
// with the same ordinal. A base document under ord must already be
// tombstoned (TombstoneLayers).
func (l *Layered) Add(ord DocID, text string) {
	if l.delta == nil {
		l.delta = NewIndex()
	}
	l.delta.Add(ord, text)
}

// Remove drops ord from the delta; the base side is TombstoneLayers'.
func (l *Layered) Remove(ord DocID) {
	if l.delta != nil {
		l.delta.Remove(ord)
	}
}

// Freeze ends the derivation: the delta seals and the newly dead list
// sorts. The view is immutable afterwards.
func (l *Layered) Freeze() {
	if l.delta != nil {
		l.delta.Seal()
	}
	slices.Sort(l.newDead)
}

// TombstoneLayers kills ord's base document in every layer sharing dead
// (one build's indexes). Only a newly set ordinal adjusts the layers'
// dead counts, each by its own base's presence-aware length, so the
// statistics stay the integer identities fresh builds compute. An ordinal
// no base holds is never set: nothing could observe it.
func TombstoneLayers(dead *Tombstones, layers []*Layered, ord DocID) {
	present := false
	for _, l := range layers {
		if l.HasBaseDoc(ord) {
			present = true
			break
		}
	}
	if !present || !dead.Set(ord) {
		return
	}
	for _, l := range layers {
		if length, ok := l.base.docLen(ord); ok {
			l.deadDocs++
			l.deadTokens += uint64(length)
			l.newDead = append(l.newDead, ord)
		}
	}
}

// plain reports a view equal to its base: no base document of this index
// is dead and the delta holds nothing, so every call delegates to the
// reader unchanged.
func (l *Layered) plain() bool {
	return l.deadDocs == 0 && (l.delta == nil || l.delta.nDocs == 0)
}

// liveDead returns the tombstone set the base layer filters by, nil when
// no base document of this index is dead (the shared set may still hold
// other indexes' ordinals, which this base's postings never contain).
func (l *Layered) liveDead() *Tombstones {
	if l.deadDocs == 0 {
		return nil
	}
	return l.dead
}

// corpus returns the live view's document and token totals.
func (l *Layered) corpus() (int, uint64) {
	n := int(l.base.nDocs) - l.deadDocs
	t := l.base.tokens - l.deadTokens
	if l.delta != nil {
		n += l.delta.nDocs
		t += l.delta.tokens
	}
	return n, t
}

// liveDF returns term's live document frequency: base postings minus the
// dead ones, plus the delta's.
func (l *Layered) liveDF(term uint64, rs *SealedReadScratch) (int, error) {
	ddf := 0
	if l.delta != nil {
		ddf = l.delta.termDocCount(term)
	}
	entry, ok := l.base.findTerm(term)
	if !ok || entry.docFreq == 0 {
		return ddf, nil
	}
	bdf := int(entry.docFreq)
	if l.deadDocs == 0 {
		return bdf + ddf, nil
	}
	hits, err := l.deadHits(term, entry, rs)
	if err != nil {
		return 0, err
	}
	return bdf - hits + ddf, nil
}

// livePosted reports df_live(term) > 0. A base frequency above the dead
// count proves a live posting without any probe.
func (l *Layered) livePosted(term uint64, rs *SealedReadScratch) (bool, error) {
	if l.delta != nil && l.delta.posted(term) {
		return true, nil
	}
	if bdf := int(l.base.DocFreq(term)); bdf == 0 {
		return false, nil
	} else if bdf > l.deadDocs {
		return true, nil
	}
	n, err := l.liveDF(term, rs)
	return n > 0, err
}

// deadHits returns |dead ∩ base.postings(term)| through the wait-free memo
// snapshot, falling back to mu only on a cold/stale miss.
func (l *Layered) deadHits(term uint64, entry streamTermEntry, rs *SealedReadScratch) (int, error) {
	if dead, ok := l.memo.snap.Load().lookup(term); ok {
		return int(dead), nil
	}
	l.memo.mu.RLock()
	e, ok := l.memo.m[term]
	l.memo.mu.RUnlock()
	if ok && !e.stale {
		return int(e.dead), nil
	}
	var hits int
	var err error
	if ok {
		var more int
		more, err = l.countDeadIn(entry, l.newDead, rs)
		hits = int(e.dead) + more
	} else {
		hits, err = l.countDead(entry, rs)
	}
	if err != nil {
		return 0, err
	}
	l.memo.mu.Lock()
	if l.memo.m == nil {
		l.memo.m = make(map[uint64]dfEntry)
	}
	l.memo.m[term] = dfEntry{dead: uint32(hits)}
	l.memo.snap.Store(buildDFMemoSnap(l.memo.m))
	l.memo.mu.Unlock()
	return hits, nil
}

// countDead counts term's dead base postings the cheaper exact way: when
// fewer dead ordinals exist than term has blocks, each dead ordinal finds
// its block by binary search over the resident-on-read headers and only
// hit blocks decode; otherwise every block decodes once and its ids probe
// the bitset.
func (l *Layered) countDead(entry streamTermEntry, rs *SealedReadScratch) (int, error) {
	if entry.isInlineHapax() {
		if l.dead.Has(entry.inlineDocID()) {
			return 1, nil
		}
		return 0, nil
	}
	if l.dead.Count() < int(entry.nBlocks) {
		rs.lay.ords = l.dead.appendRange(0, ^DocID(0), rs.lay.ords[:0])
		return l.countDeadIn(entry, rs.lay.ords, rs)
	}
	var err error
	rs.hdrBytes, rs.blkHdrs, _, err = l.base.readBlockHeaders(entry, rs.hdrBytes, rs.blkHdrs)
	if err != nil {
		return 0, err
	}
	payBase := entry.termMetaOff + uint64(entry.nBlocks)*streamBlkHdrSize
	hits := 0
	for b := range rs.blkHdrs {
		bl := &rs.blkHdrs[b]
		if _, err := l.base.readAndUnpackBlock(payBase, bl, rs, rs.ids[:], rs.cnts[:]); err != nil {
			return 0, err
		}
		for _, id := range rs.ids[:bl.rows] {
			if l.dead.Has(id) {
				hits++
			}
		}
	}
	return hits, nil
}

// countDeadIn counts how many of the ascending ordinals ords term's base
// postings hold, decoding only the blocks an ordinal falls in.
func (l *Layered) countDeadIn(entry streamTermEntry, ords []DocID, rs *SealedReadScratch) (int, error) {
	if len(ords) == 0 {
		return 0, nil
	}
	if entry.isInlineHapax() {
		if _, ok := slices.BinarySearch(ords, entry.inlineDocID()); ok {
			return 1, nil
		}
		return 0, nil
	}
	var err error
	rs.hdrBytes, rs.blkHdrs, _, err = l.base.readBlockHeaders(entry, rs.hdrBytes, rs.blkHdrs)
	if err != nil {
		return 0, err
	}
	payBase := entry.termMetaOff + uint64(entry.nBlocks)*streamBlkHdrSize
	hdrs := rs.blkHdrs
	hits, b, loaded, rows := 0, 0, -1, 0
	for _, ord := range ords {
		for b+1 < len(hdrs) && DocID(hdrs[b+1].firstDocID) <= ord {
			b++
		}
		if DocID(hdrs[b].firstDocID) > ord {
			continue
		}
		if loaded != b {
			if _, err := l.base.readAndUnpackBlock(payBase, &hdrs[b], rs, rs.ids[:], rs.cnts[:]); err != nil {
				return 0, err
			}
			loaded, rows = b, int(hdrs[b].rows)
		}
		if _, ok := slices.BinarySearch(rs.ids[:rows], ord); ok {
			hits++
		}
	}
	return hits, nil
}

// docLen returns id's live length and presence: the delta first (an
// updated document lives there under its base ordinal), then a live base
// document.
func (l *Layered) docLen(id DocID) (uint32, bool) {
	if l.delta != nil {
		if m, ok := l.delta.docs[id]; ok {
			return m.length, true
		}
	}
	if l.dead.Has(id) {
		return 0, false
	}
	return l.base.docLen(id)
}

// layeredScratch is one layered query's staging inside SealedReadScratch:
// the two source views and the delta layer's runs before they merge.
type layeredScratch struct {
	src    layeredSource
	delta  deltaSource
	docs   []DocID
	spans  []spanHit
	scored []Scored
	merge  []Scored
	tf     []float64
	dl     []float64
	sc     []float64
	ords   []DocID
}

// bindLayered points rs at l for one query. The base source filters by
// l's tombstones; the shared queryScratch drops any length cache another
// index left behind.
func (rs *SealedReadScratch) bindLayered(l *Layered) *layeredSource {
	rs.src = sealedSource{sr: l.base, rs: rs, dead: l.liveDead()}
	rs.qs.dropRefs()
	lay := &rs.lay
	lay.src = layeredSource{l: l, base: &rs.src, rs: rs}
	lay.delta = deltaSource{Index: l.delta, ls: &lay.src}
	return &lay.src
}

// unbindLayered drops every reference the query took, returning its
// latched error and block statistics.
func (rs *SealedReadScratch) unbindLayered() (StreamStats, error) {
	st, err := rs.unbind()
	rs.lay.src = layeredSource{}
	rs.lay.delta = deltaSource{}
	rs.qs.dropRefs()
	return st, err
}

// layeredSource is the live view as one postingSource: every leaf runs on
// the base layer (dead filtered) and the delta, and merges the two
// ascending runs by DocID. Documents are disjoint across layers, so the
// merge never sees a tie.
type layeredSource struct {
	l    *Layered
	base *sealedSource
	rs   *SealedReadScratch
}

var _ postingSource = (*layeredSource)(nil)

func (s *layeredSource) corpus() (int, uint64) { return s.l.corpus() }

func (s *layeredSource) termDocCount(term uint64) int { return s.df(term) }

// df resolves term's live frequency, latching an I/O error into the base
// source like any leaf.
func (s *layeredSource) df(term uint64) int {
	if s.base.err != nil {
		return 0
	}
	n, err := s.l.liveDF(term, s.rs)
	if err != nil {
		s.base.fail(err)
		return 0
	}
	return n
}

func (s *layeredSource) appendTermDocs(sc *queryScratch, term uint64, out []DocID) []DocID {
	mark := len(out)
	out = s.base.appendTermDocs(sc, term, out)
	if d := s.l.delta; d != nil {
		lay := &s.rs.lay
		lay.docs = d.appendTermDocs(sc, term, lay.docs[:0])
		out = mergeDocsTail(out, mark, lay.docs)
	}
	return out
}

func (s *layeredSource) appendTermSpans(sc *queryScratch, term uint64, out []spanHit) []spanHit {
	mark := len(out)
	out = s.base.appendTermSpans(sc, term, out)
	if d := s.l.delta; d != nil {
		lay := &s.rs.lay
		lay.spans = d.appendTermSpans(sc, term, lay.spans[:0])
		out = mergeSpansTail(out, mark, lay.spans)
	}
	return out
}

// scoreTerm scores both layers under the combined statistics: the base
// run dead-filtered, the delta run through the pinned kernel (never the
// delta's own N, avg, or df).
func (s *layeredSource) scoreTerm(sc *queryScratch, term uint64, boost float64, acc *[]Scored) {
	nDocs, tokens := s.l.corpus()
	if nDocs == 0 {
		return
	}
	df := s.df(term)
	if df == 0 {
		return
	}
	idfV, avg := idf(nDocs, df), float64(tokens)/float64(nDocs)
	mark := len(*acc)
	s.base.scoreTermWith(sc, term, boost, idfV, avg, acc)
	if d := s.l.delta; d != nil {
		if p := d.postingsOf(term); p != nil {
			lay := &s.rs.lay
			lay.scored = lay.scored[:0]
			d.scoreTermPinned(sc, p, boost, idfV, avg, &lay.scored)
			*acc = mergeScoredTail(*acc, mark, lay.scored)
		}
	}
}

func (s *layeredSource) matchTermsIntoWithScratch(sc *queryScratch, kids []Query, out []DocID) []DocID {
	mark := len(out)
	out = s.base.matchTermsIntoWithScratch(sc, kids, out)
	if d := s.l.delta; d != nil {
		lay := &s.rs.lay
		lay.docs = d.matchTermsIntoWithScratch(sc, kids, lay.docs[:0])
		out = mergeDocsTail(out, mark, lay.docs)
	}
	return out
}

func (s *layeredSource) matchPhraseDocsWithScratch(sc *queryScratch, ph []PhrasePos, slop int, out []DocID) []DocID {
	mark := len(out)
	out = s.base.matchPhraseDocsWithScratch(sc, ph, slop, out)
	if d := s.l.delta; d != nil {
		lay := &s.rs.lay
		lay.docs = d.matchPhraseDocsWithScratch(sc, ph, slop, lay.docs[:0])
		out = mergeDocsTail(out, mark, lay.docs)
	}
	return out
}

func (s *layeredSource) phraseSpans(sc *queryScratch, ph []PhrasePos, slop int, out []spanHit) []spanHit {
	mark := len(out)
	out = s.base.phraseSpans(sc, ph, slop, out)
	if d := s.l.delta; d != nil {
		lay := &s.rs.lay
		lay.spans = d.phraseSpans(sc, ph, slop, lay.spans[:0])
		out = mergeSpansTail(out, mark, lay.spans)
	}
	return out
}

func (s *layeredSource) appendAllDocs(out []DocID) []DocID {
	mark := len(out)
	out = s.base.appendAllDocs(out)
	if d := s.l.delta; d != nil {
		lay := &s.rs.lay
		lay.docs = d.appendAllDocs(lay.docs[:0])
		out = mergeDocsTail(out, mark, lay.docs)
	}
	return out
}

// appendAllSpans keeps the leaf's contract that all of out ends sorted
// (earlier contents included), as both underlying leaves do.
func (s *layeredSource) appendAllSpans(out []spanHit) []spanHit {
	out = s.base.appendAllSpans(out)
	if d := s.l.delta; d != nil {
		for id, meta := range d.docs {
			out = append(out, spanHit{doc: id, start: 0, end: meta.length})
		}
		sortSpanHits(out)
	}
	return out
}

func (s *layeredSource) filterSpans(f FilterSpec, in, out []spanHit) []spanHit {
	for _, sp := range in {
		if length, ok := s.l.docLen(sp.doc); ok {
			if window := filterWindowLen(f, length); sp.start >= window[0] && sp.end <= window[1] {
				out = append(out, sp)
			}
		}
	}
	return out
}

func (s *layeredSource) appendDocLens(_ *queryScratch, docs []DocID, dl []float64) []float64 {
	for _, d := range docs {
		length, _ := s.l.docLen(d)
		dl = append(dl, float64(length))
	}
	return dl
}

// deltaSource is the delta layer alone under the layered view's pinned
// statistics: the per-layer top-K paths run the generic evaluator over it.
// Every leaf but the statistics and term scoring is the Index's own.
type deltaSource struct {
	*Index
	ls *layeredSource
}

var _ postingSource = (*deltaSource)(nil)

func (d *deltaSource) corpus() (int, uint64) { return d.ls.l.corpus() }

func (d *deltaSource) termDocCount(term uint64) int { return d.ls.df(term) }

func (d *deltaSource) scoreTerm(sc *queryScratch, term uint64, boost float64, acc *[]Scored) {
	p := d.postingsOf(term)
	if p == nil {
		return
	}
	nDocs, tokens := d.ls.l.corpus()
	if nDocs == 0 {
		return
	}
	d.scoreTermPinned(sc, p, boost, idf(nDocs, d.ls.df(term)), float64(tokens)/float64(nDocs), acc)
}

// phraseCounts appends, for every document of ix a phrase matches
// (ascending), the occurrence count phraseSpans yields there — one per
// anchor occurrence whose chain completes — and the document's length:
// the delta layer's phrase top-K input, staged in reused lanes without
// materializing spans.
func (ix *Index) phraseCounts(sc *queryScratch, ph []PhrasePos, slop int, docs []DocID, tf, dl []float64) ([]DocID, []float64, []float64) {
	if len(ph) == 0 {
		return docs, tf, dl
	}
	// The base layer's rule (phraseCollect, TopKPhrase): a constrained
	// slot without alternatives matches nothing. ParseTINQL never emits
	// one; a hand-built query gets one answer from both layers.
	anchor := -1
	for i, slot := range ph {
		if slot.Any {
			continue
		}
		if len(slot.Alts) == 0 {
			return docs, tf, dl
		}
		if anchor == -1 {
			anchor = i
		}
	}
	if anchor == -1 {
		// All-Any: every window of len(ph) words in every document.
		base := len(docs)
		n := uint32(len(ph))
		for id, meta := range ix.docs {
			if meta.length > 0 && n <= meta.length {
				docs = append(docs, id)
			}
		}
		sortDocIDs(docs[base:])
		for _, id := range docs[base:] {
			length := ix.docs[id].length
			tf = append(tf, float64(length-n+1))
			dl = append(dl, float64(length))
		}
		return docs, tf, dl
	}
	cands := extendN(sc.matchCands[:0], 0)
	for _, h := range ph[anchor].Alts {
		if p := ix.postingsOf(h); p != nil {
			cands = ix.appendList(cands, p)
		}
	}
	sortDocIDs(cands)
	cands = dedupeInto(cands)
	lists := extendN(sc.matchSlotLists[:0], len(ph))
	slots := extendN(sc.matchChainSlots[:0], len(ph))
	stage := extendN(sc.matchPosStage[:0], 0)
	for _, doc := range cands {
		meta, ok := ix.docs[doc]
		if !ok {
			continue
		}
		stage = stage[:0]
		complete := true
		for t, slot := range ph {
			if slot.Any {
				lists[t] = nil
				continue
			}
			var tail []uint32
			tail, stage = ix.slotPositions(sc, slot.Alts, doc, stage)
			lists[t] = tail
			if len(tail) == 0 {
				complete = false
				break
			}
		}
		if !complete {
			continue
		}
		hits := 0
		for _, a := range lists[anchor] {
			if _, _, ok := chainFrom(ph, lists, meta.length, anchor, a, slop, slots); ok {
				hits++
			}
		}
		if hits > 0 {
			docs = append(docs, doc)
			tf = append(tf, float64(hits))
			dl = append(dl, float64(meta.length))
		}
	}
	clear(lists)
	sc.matchCands, sc.matchSlotLists, sc.matchChainSlots, sc.matchPosStage = cands[:0], lists[:0], slots, stage
	return docs, tf, dl
}

// mergeDocsTail merges the ascending run b into the ascending run
// out[mark:] in place, back to front: out grows by len(b) and every write
// lands at or above the next unread element. b must not alias out.
func mergeDocsTail(out []DocID, mark int, b []DocID) []DocID {
	if len(b) == 0 {
		return out
	}
	n := len(out)
	if n == mark || out[n-1] < b[0] {
		return append(out, b...)
	}
	out = append(out, b...)
	i, j := n-1, len(b)-1
	for k := len(out) - 1; j >= 0; k-- {
		if i >= mark && out[i] > b[j] {
			out[k] = out[i]
			i--
		} else {
			out[k] = b[j]
			j--
		}
	}
	return out
}

// mergeSpansTail is mergeDocsTail over (doc, start) ordered spans whose
// documents are disjoint between the runs, so the document decides.
func mergeSpansTail(out []spanHit, mark int, b []spanHit) []spanHit {
	if len(b) == 0 {
		return out
	}
	n := len(out)
	if n == mark || out[n-1].doc < b[0].doc {
		return append(out, b...)
	}
	out = append(out, b...)
	i, j := n-1, len(b)-1
	for k := len(out) - 1; j >= 0; k-- {
		if i >= mark && out[i].doc > b[j].doc {
			out[k] = out[i]
			i--
		} else {
			out[k] = b[j]
			j--
		}
	}
	return out
}

// mergeScoredTail is mergeDocsTail over document-ascending scored runs.
func mergeScoredTail(out []Scored, mark int, b []Scored) []Scored {
	if len(b) == 0 {
		return out
	}
	n := len(out)
	if n == mark || out[n-1].Doc < b[0].Doc {
		return append(out, b...)
	}
	out = append(out, b...)
	i, j := n-1, len(b)-1
	for k := len(out) - 1; j >= 0; k-- {
		if i >= mark && out[i].Doc > b[j].Doc {
			out[k] = out[i]
			i--
		} else {
			out[k] = b[j]
			j--
		}
	}
	return out
}

// mergeTopK merges the rank-ordered run b into the rank-ordered run
// out[mark:] and keeps the best topK (all when topK <= 0) under the
// single-index order (score desc, DocID asc), through merge staging.
func (lay *layeredScratch) mergeTopK(out []Scored, mark int, b []Scored, topK int) []Scored {
	if len(b) == 0 {
		return out
	}
	a := append(lay.merge[:0], out[mark:]...)
	out = out[:mark]
	i, j := 0, 0
	for (i < len(a) || j < len(b)) && (topK <= 0 || len(out)-mark < topK) {
		if j == len(b) || (i < len(a) && cmpScoredDesc(a[i], b[j]) < 0) {
			out = append(out, a[i])
			i++
		} else {
			out = append(out, b[j])
			j++
		}
	}
	lay.merge = a[:0]
	return out
}

// Match appends every live document matching q, ascending: the base
// layer's live matches and the delta's, merged. Warm calls with a reused
// scratch allocate nothing for term, boolean, and phrase trees.
func (l *Layered) Match(q Query, scratch *SealedReadScratch, out []DocID) ([]DocID, error) {
	if l.plain() {
		return l.base.Match(q, scratch, out)
	}
	rs, pooled := borrowScratch(scratch)
	defer releaseScratch(rs, pooled)
	base := len(out)
	out = matchInto(rs.bindLayered(l), &rs.qs, q, out)
	if _, err := rs.unbindLayered(); err != nil {
		return out[:base], err
	}
	return out, nil
}

// RefreshScoreStats pins q's SCORE() statistics over the live view, as a
// fresh index over the same documents would.
func (l *Layered) RefreshScoreStats(q Query, st *ScoreStats, scratch *SealedReadScratch) (*ScoreStats, error) {
	if l.plain() {
		return l.base.RefreshScoreStats(q, st, scratch)
	}
	if st == nil {
		st = &ScoreStats{}
	}
	rs, pooled := borrowScratch(scratch)
	defer releaseScratch(rs, pooled)
	refreshScoreStats(rs.bindLayered(l), &rs.qs, q, st)
	if _, err := rs.unbindLayered(); err != nil {
		return st, err
	}
	return st, nil
}

// Score appends q's BM25 ranking over the live view, truncated to topK
// when topK > 0, with the bits and order a fresh build returns. Terms,
// all-term ORs and ANDs, and phrases run per-layer top-K (pruned,
// dead-skipping base kernels; the generic evaluator over the delta) under
// the combined statistics and merge exactly; every other shape runs the
// generic evaluator over the layered source.
func (l *Layered) Score(q Query, topK int, scratch *SealedReadScratch, out []Scored) ([]Scored, StreamStats, error) {
	return l.ScoreFilteredWithResolver(q, topK, nil, nil, scratch, out)
}

// ScoreFiltered appends q's BM25 ranking over the live view restricted to
// ordinals set in fs (nil means unfiltered), pruning dead and filtered-out
// ordinals before BM25 scoring and heap insertion with 0 allocs/op warm.
func (l *Layered) ScoreFiltered(q Query, topK int, fs *filterset.FilterSet, scratch *SealedReadScratch, out []Scored) ([]Scored, StreamStats, error) {
	return l.ScoreFilteredWithResolver(q, topK, fs, nil, scratch, out)
}

// ScoreFilteredWithResolver appends q's BM25 ranking over the live view
// restricted to documents permitted by (fs, res). When res == nil, uint64(DocID)
// is tested directly as the FilterSet ordinal (identity mode).
func (l *Layered) ScoreFilteredWithResolver(q Query, topK int, fs *filterset.FilterSet, res OrdinalResolver, scratch *SealedReadScratch, out []Scored) ([]Scored, StreamStats, error) {
	if fs != nil && fs.Popcount() == 0 {
		return out, StreamStats{}, nil
	}
	if l.plain() {
		return l.base.ScoreFilteredWithResolver(q, topK, fs, res, scratch, out)
	}
	rs, pooled := borrowScratch(scratch)
	defer releaseScratch(rs, pooled)
	ls := rs.bindLayered(l)
	base := len(out)
	var kst StreamStats
	var kerr error
	handled := false
	if topK > 0 {
		switch q.Op {
		case OpTerm:
			out, kst, kerr = ls.topKTerm(q, topK, fs, res, out)
			handled = true
		case OpOr, OpAnd:
			if len(q.Kids) > 0 && allTerms(q.Kids) {
				out, kst, kerr = ls.topKTerms(q, topK, fs, res, out)
				handled = true
			}
		case OpPhrase:
			out, kst, kerr = ls.topKPhrase(q, topK, fs, res, out)
			handled = true
		}
	}
	if !handled {
		qs := &rs.qs
		qs.scratchS = qs.scratchS[:0]
		scoreIntoWithScratch(ls, qs, q, &qs.scratchS)
		filtered := filterScoredByFilterSet(qs.scratchS, fs, res)
		out = append(out, topKScored(filtered, topK)...)
		qs.scratchS = qs.scratchS[:0]
	}
	stats, err := rs.unbindLayered()
	stats.BlocksTotal += kst.BlocksTotal
	stats.BlocksRead += kst.BlocksRead
	stats.BlocksSkipped += kst.BlocksSkipped
	stats.BytesRead += kst.BytesRead
	if err == nil {
		err = kerr
	}
	if err != nil {
		return out[:base], stats, err
	}
	return out, stats, nil
}

// ScoreFilteredInto implements hybrid.TextSearcher directly on *Layered with
// zero wrapper allocations.
func (l *Layered) ScoreFilteredInto(q Query, topK int, fs *filterset.FilterSet, res OrdinalResolver, scratch *SealedReadScratch, out []Scored) ([]Scored, error) {
	scored, _, err := l.ScoreFilteredWithResolver(q, topK, fs, res, scratch, out)
	return scored, err
}

// ParseNaturalQuery builds a BM25 OR query from free-text input using the
// default analyzer (matching SealedReader, which always uses AnalyzerDefault).
func (l *Layered) ParseNaturalQuery(text string) Query {
	return parseNaturalDefault(text)
}

// deltaTopK appends the delta layer's top-K for q under the pinned
// statistics, rank ordered, into the layered scratch.
func (s *layeredSource) deltaTopK(q Query, topK int, fs *filterset.FilterSet, res OrdinalResolver) []Scored {
	lay := &s.rs.lay
	lay.scored = lay.scored[:0]
	if s.l.delta == nil || s.l.delta.nDocs == 0 || (fs != nil && fs.Popcount() == 0) {
		return lay.scored
	}
	scoreIntoWithScratch(&lay.delta, &s.rs.qs, q, &lay.scored)
	filtered := filterScoredByFilterSet(lay.scored, fs, res)
	return topKScored(filtered, topK)
}

func (s *layeredSource) topKTerm(q Query, topK int, fs *filterset.FilterSet, res OrdinalResolver, out []Scored) ([]Scored, StreamStats, error) {
	var st StreamStats
	nDocs, tokens := s.l.corpus()
	if nDocs == 0 {
		return out, st, nil
	}
	df := s.df(q.Term)
	if df == 0 || s.base.err != nil {
		return out, st, nil
	}
	mark := len(out)
	out, st, err := s.l.base.topKTermStats(q.Term, idf(nDocs, df), float64(tokens)/float64(nDocs),
		q.boostOf(), topK, s.base.dead, fs, res, s.rs, out)
	if err != nil {
		return out[:mark], st, err
	}
	return s.rs.lay.mergeTopK(out, mark, s.deltaTopK(q, topK, fs, res), topK), st, nil
}

// topKTerms serves all-term ORs (Block-Max WAND) and ANDs: one live
// frequency per kid, staged before the base kernel runs.
func (s *layeredSource) topKTerms(q Query, topK int, fs *filterset.FilterSet, res OrdinalResolver, out []Scored) ([]Scored, StreamStats, error) {
	var st StreamStats
	nDocs, tokens := s.l.corpus()
	if nDocs == 0 {
		return out, st, nil
	}
	rs := s.rs
	dfs := rs.kidDF[:0]
	for _, k := range q.Kids {
		dfs = append(dfs, s.df(k.Term))
	}
	rs.kidDF = dfs
	if s.base.err != nil {
		return out, st, nil
	}
	avg := float64(tokens) / float64(nDocs)
	mark := len(out)
	var err error
	if q.Op == OpOr {
		out, st, err = s.l.base.topKOrWAND(q.Kids, q.boostOf(), topK, nDocs, avg, dfs, s.base.dead, fs, res, rs, out)
	} else {
		out, st, err = s.l.base.topKAnd(q.Kids, q.boostOf(), topK, nDocs, avg, dfs, s.base.dead, fs, res, rs, out)
	}
	if err != nil {
		return out[:mark], st, err
	}
	return rs.lay.mergeTopK(out, mark, s.deltaTopK(q, topK, fs, res), topK), st, nil
}

// topKPhrase counts both layers' live matches before scoring either: the
// phrase idf is over the combined match count.
func (s *layeredSource) topKPhrase(q Query, topK int, fs *filterset.FilterSet, res OrdinalResolver, out []Scored) ([]Scored, StreamStats, error) {
	var st StreamStats
	nDocs, tokens := s.l.corpus()
	if len(q.Phrase) == 0 || nDocs == 0 {
		return out, st, nil
	}
	base := s.l.base
	rs := s.rs
	var mb []DocID
	var tfb, dlb []float64
	if base.nDocs > 0 {
		if !base.hasPositions {
			return out, st, errNoPositions
		}
		var err error
		mb, tfb, dlb, err = base.phraseCollect(q.Phrase, q.Slop, s.base.dead, rs, &st)
		if err != nil {
			return out, st, err
		}
	}
	lay := &rs.lay
	md, tfd, dld := lay.docs[:0], lay.tf[:0], lay.dl[:0]
	if d := s.l.delta; d != nil {
		md, tfd, dld = d.phraseCounts(&rs.qs, q.Phrase, q.Slop, md, tfd, dld)
	}
	lay.docs, lay.tf, lay.dl = md[:0], tfd[:0], dld[:0]
	totalMatched := len(mb) + len(md)
	if totalMatched == 0 {
		return out, st, nil
	}
	idfV, avg, boost := idf(nDocs, totalMatched), float64(tokens)/float64(nDocs), q.boostOf()
	h := rs.heap[:0]
	if fs != nil {
		w := 0
		for i, doc := range mb {
			if filterAllowsDoc(fs, res, doc) {
				mb[w], tfb[w], dlb[w] = doc, tfb[i], dlb[i]
				w++
			}
		}
		mb, tfb, dlb = mb[:w], tfb[:w], dlb[:w]
		w = 0
		for i, doc := range md {
			if filterAllowsDoc(fs, res, doc) {
				md[w], tfd[w], dld[w] = doc, tfd[i], dld[i]
				w++
			}
		}
		md, tfd, dld = md[:w], tfd[:w], dld[:w]
	}
	if len(mb) > 0 {
		scores := bm25Scores(idfV, avg, boost, tfb, dlb, rs.sc[:0])
		for i, doc := range mb {
			h = append(h, Scored{Doc: doc, Score: scores[i]})
		}
		rs.sc = scores[:0]
	}
	if len(md) > 0 {
		scores := bm25Scores(idfV, avg, boost, tfd, dld, lay.sc[:0])
		for i, doc := range md {
			h = append(h, Scored{Doc: doc, Score: scores[i]})
		}
		lay.sc = scores[:0]
	}
	h = topKScored(h, topK)
	rs.heap = h[:0]
	return append(out, h...), st, nil
}

// ParseTINQL compiles input against the live view's dictionary: the union
// of the base and delta vocabularies, deduplicated by hash, keeping only
// terms some live document holds — exactly the vocabulary a fresh build
// over the live documents knows, in the same spelling order.
func (l *Layered) ParseTINQL(input string) (Query, error) {
	if l.plain() {
		return l.base.ParseTINQL(input)
	}
	rs, pooled := borrowScratch(nil)
	defer releaseScratch(rs, pooled)
	d := layeredDict{l: l, rs: rs}
	q, err := parseTINQLWithDict(&d, input)
	if err == nil {
		err = d.err
	}
	return q, err
}

// layeredDict is the parse-time dictionary of one live view; it latches the
// first I/O error a live-frequency probe hits.
type layeredDict struct {
	l   *Layered
	rs  *SealedReadScratch
	err error
}

var _ dictExpander = (*layeredDict)(nil)

func (d *layeredDict) posted(term uint64) bool {
	if d.err != nil {
		return false
	}
	ok, err := d.l.livePosted(term, d.rs)
	if err != nil {
		d.err = err
		return false
	}
	return ok
}

func (d *layeredDict) dictLookup(term uint64) (string, bool) {
	if !d.posted(term) {
		return "", false
	}
	if dx := d.l.delta; dx != nil {
		if sp, ok := dx.dict[term]; ok {
			return string(dx.spellArena[sp.off : sp.off+sp.length]), true
		}
	}
	if b := d.l.base.dict.Lookup(term); b != nil {
		return string(b), true
	}
	return "", false
}

// layeredSpelling is one expansion candidate: a spelling and its hash.
type layeredSpelling struct {
	sp   []byte
	hash uint64
}

// expand returns the live terms whose spelling satisfies keep, in spelling
// order with duplicates (the same term in both vocabularies) collapsed.
func (d *layeredDict) expand(keep func(sp []byte) bool) []uint64 {
	var cands []layeredSpelling
	bd := &d.l.base.dict
	for i, h := range bd.Hashes {
		if sp := bd.Arena[bd.Offsets[i]:bd.Offsets[i+1]]; keep(sp) {
			cands = append(cands, layeredSpelling{sp: sp, hash: h})
		}
	}
	if dx := d.l.delta; dx != nil {
		for _, e := range dx.spellIdx {
			if sp := dx.spellArena[e.off : e.off+e.length]; keep(sp) {
				cands = append(cands, layeredSpelling{sp: sp, hash: e.hash})
			}
		}
	}
	slices.SortFunc(cands, func(a, b layeredSpelling) int {
		if c := bytes.Compare(a.sp, b.sp); c != 0 {
			return c
		}
		if a.hash < b.hash {
			return -1
		}
		if a.hash > b.hash {
			return 1
		}
		return 0
	})
	var out []uint64
	for i, c := range cands {
		if i > 0 && cands[i-1].hash == c.hash && bytes.Equal(cands[i-1].sp, c.sp) {
			continue
		}
		if d.posted(c.hash) {
			out = append(out, c.hash)
		}
	}
	return out
}

func (d *layeredDict) expandRegexp(re *regexp.Regexp) ([]uint64, error) {
	out := d.expand(re.Match)
	if len(out) > MaxPatternExpansionTerms {
		return nil, ErrPatternExpansionLimit
	}
	return out, nil
}

func (d *layeredDict) expandWildcard(folded string) ([]uint64, error) {
	re, err := globToRegexp(folded)
	if err != nil {
		return nil, err
	}
	return d.expandRegexp(re)
}

func (d *layeredDict) expandFuzzy(spell string, prefix, dist int) []uint64 {
	if prefix > len(spell) {
		prefix = len(spell)
	}
	var dpBuf [128]int
	var prev, cur []int
	need := len(spell) + 1
	if need*2 <= len(dpBuf) {
		prev = dpBuf[:need]
		cur = dpBuf[need : need*2]
	} else {
		prev = make([]int, need)
		cur = make([]int, need)
	}
	spellPrefix := spell[:prefix]
	return d.expand(func(sp []byte) bool {
		if len(sp) < prefix || !equalBytesString(sp[:prefix], spellPrefix) {
			return false
		}
		if n := len(sp) - len(spell); n < -dist || n > dist {
			return false
		}
		return levenshteinBoundedBytes(spell, sp, dist, prev, cur) <= dist
	})
}

func (d *layeredDict) expandRange(lo, hi *string) []uint64 {
	return d.expand(func(sp []byte) bool {
		return (lo == nil || compareBytesString(sp, *lo) >= 0) && (hi == nil || compareBytesString(sp, *hi) <= 0)
	})
}
