package tin

import (
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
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
	m    u64Map[dfEntry]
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

func buildDFMemoSnap(m *u64Map[dfEntry]) *dfMemoSnap {
	exact := 0
	for gi := range m.groups {
		gr := &m.groups[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			if !gr.vals[slot].stale {
				exact++
			}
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
	for gi := range m.groups {
		gr := &m.groups[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			e := gr.vals[slot]
			if e.stale {
				continue
			}
			term := gr.keys[slot]
			idx := (term * 0x9e3779b97f4a7c15) >> 32
			for slots[idx&mask].used != 0 {
				idx++
			}
			slots[idx&mask] = dfMemoSlot{key: term, dead: e.dead, used: 1}
		}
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
	if l.memo.m.Len() > 0 {
		c.memo.m.Reserve(l.memo.m.Len())
		for gi := range l.memo.m.groups {
			gr := &l.memo.m.groups[gi]
			occ := u64MatchOccupied(gr.ctrl)
			for occ != 0 {
				slot := bits.TrailingZeros64(occ) >> 3
				occ &= occ - 1
				e := gr.vals[slot]
				if !e.stale {
					c.memo.m.Set(gr.keys[slot], dfEntry{dead: e.dead, stale: true})
				}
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
		for gi := range l.delta.docs.groups {
			gr := &l.delta.docs.groups[gi]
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
	e, ok := l.memo.m.Get(term)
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
	l.memo.m.Set(term, dfEntry{dead: uint32(hits)})
	l.memo.snap.Store(buildDFMemoSnap(&l.memo.m))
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
	rs.blkHdrs, _, err = l.base.readBlockHeadersScratch(entry, rs)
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
	rs.blkHdrs, _, err = l.base.readBlockHeadersScratch(entry, rs)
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
		if m, ok := l.delta.docs.Get(uint64(id)); ok {
			return m.length, true
		}
	}
	if l.dead.Has(id) {
		return 0, false
	}
	return l.base.docLen(id)
}
