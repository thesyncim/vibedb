package pgfts

import (
	"bytes"
	"math/bits"
)

// BP128MergeScratch holds reusable backing buffers across incremental delta
// merges so repeated merges avoid allocator churn and OS madvise spikes.
type BP128MergeScratch struct {
	deltaOrder      []int
	merged          []bp128Posting
	termOffs        []uint32
	termData        []byte
	termBlockOffs   []uint32
	termDF          []uint32
	blockMeta       []bp128Block
	postings        []byte
	blockMaxQ       []uint8
	termMaxSc       []float64
	touchedBlockMax []float64
}

// CompactPostings reclaims any orphaned bytes inside idx.postings while reusing
// s.postings as scratch capacity.
func (s *BP128MergeScratch) CompactPostings(idx *BP128Index) {
	if s == nil || idx == nil || !idx.HasDeadPostingBytes() {
		return
	}
	s.postings = idx.CompactPostings(s.postings)
}

// MergeBP128Delta folds delta into base and returns a fresh, immutable, 100%
// pointer-free BP128Index preserving stable docIDs across [0, base+delta) so
// callers never need to revive tin.Index or rescan the table. Dead docs have
// zero postings emitted and docLen set to 0. Untouched terms and full base
// blocks are raw-copied without unpacking or repacking.
func MergeBP128Delta(base *BP128Index, delta *BP128DeltaOverlay) *BP128Index {
	merged, _ := mergeBP128Delta(base, delta, nil, nil, false)
	return merged
}

// MergeBP128DeltaReuse folds delta into base while reusing base's append-only
// docLens/postings arenas and sc's double-buffered slice storage, and updates
// prevBMW incrementally without unpacking untouched posting blocks.
//
// Caller MUST hold exclusive ownership of base and prevBMW (no concurrent
// readers may retain references to their internal slices).
func MergeBP128DeltaReuse(base *BP128Index, delta *BP128DeltaOverlay, prevBMW *BP128BMWIndex, sc *BP128MergeScratch) (*BP128Index, *BP128BMWIndex) {
	return mergeBP128Delta(base, delta, prevBMW, sc, true)
}

func mergeBP128Delta(base *BP128Index, delta *BP128DeltaOverlay, prevBMW *BP128BMWIndex, sc *BP128MergeScratch, reuseBase bool) (*BP128Index, *BP128BMWIndex) {
	if delta == nil || delta.IsEmpty() {
		return base, prevBMW
	}
	if sc == nil {
		var local BP128MergeScratch
		sc = &local
	}
	// Snapshot slice headers before handing the old metadata back to sc.
	// Only the reuse path may extend base.postings or change base.docLens.
	m := bp128Merge{delta: delta, reuse: reuseBase, merged: sc.merged[:0]}
	if base != nil {
		m.base = *base
	} else {
		m.base.cfg = ConfigSimple
	}
	liveDocs := m.prepareIndex(sc, base != nil)
	sc.deltaOrder = delta.termDict.sortedIDs(sc.deltaOrder)
	if delta.deadBaseCount > 0 {
		m.deadMin, m.deadMax, m.hasDead = bp128DeadBitRange(delta.deadBase)
	}
	wantBMW := reuseBase && liveDocs > 0
	if wantBMW && prevBMW != nil && prevBMW.idx == base {
		m.prepareBounds(prevBMW, sc)
	}

	m.mergeTerms(sc.deltaOrder)
	out := m.out
	sc.merged = m.merged[:0]
	if reuseBase {
		// Metadata is double buffered. The returned index owns all the
		// slices taken from scratch, even when starting without a base.
		sc.termOffs = m.base.termOffs[:0]
		sc.termData = m.base.termData[:0]
		sc.termBlockOffs = m.base.termBlockOffs[:0]
		sc.termDF = m.base.termDF[:0]
		sc.blockMeta = m.base.blockMeta[:0]
		if out.deadPostingBytes > 64*1024 && out.deadPostingBytes*2 > len(out.postings) {
			sc.postings = out.CompactPostings(sc.postings)
		}
	}
	if !wantBMW || len(out.termDF) == 0 || len(out.blockMeta) == 0 {
		return out, nil
	}
	if m.prev == nil {
		return out, BuildBP128BMW(out)
	}
	sc.touchedBlockMax = m.maxima[:0]
	sc.blockMaxQ = prevBMW.blockMaxQ[:0]
	sc.termMaxSc = prevBMW.termMaxSc[:0]
	return out, &BP128BMWIndex{
		idx:       out,
		blockMaxQ: m.blockMaxQ,
		termMaxSc: m.termMaxSc,
		avgDrift:  m.avgDrift,
	}
}

// A merge owns its cursor and encoder for the duration of a single call.
// merged holds only the current term's tail after the raw prefix.
type bp128Merge struct {
	base             BP128Index
	delta            *BP128DeltaOverlay
	out              *BP128Index
	reuse, hasDead   bool
	deadMin, deadMax uint32
	merged           []bp128Posting
	cur              bp128Cursor
	enc              bp128Encoder
	bp128MergeBounds
}

// prepareIndex sizes metadata and preserves the stable document ID space.
// The live count, unlike the stored length table, excludes tombstones.
func (m *bp128Merge) prepareIndex(sc *BP128MergeScratch, hasBase bool) int {
	base, delta := &m.base, m.delta
	out := &BP128Index{cfg: base.cfg, numDocs: int(delta.nextDocID)}
	m.out = out
	n := delta.termDict.Len()
	terms, blocks := len(base.termDF)+n, len(base.blockMeta)+n
	if m.reuse {
		out.termOffs = reserveOffsets(sc.termOffs, terms+1)
		out.termBlockOffs = reserveOffsets(sc.termBlockOffs, terms+1)
		out.termDF = reserveOffsets(sc.termDF, terms)
		out.termData = sc.termData[:0]
		if need := len(base.termData) + n*8; cap(out.termData) < need {
			out.termData = make([]byte, 0, max(need, 2*cap(out.termData)))
		}
		out.blockMeta = sc.blockMeta[:0]
		if cap(out.blockMeta) < blocks {
			out.blockMeta = make([]bp128Block, 0, max(blocks, 2*cap(out.blockMeta)))
		}
		out.postings = base.postings
		out.deadPostingBytes = base.deadPostingBytes
		if !hasBase {
			out.postings, sc.postings = sc.postings[:0], nil
		}
	} else {
		out.termOffs = make([]uint32, 0, terms+1)
		out.termBlockOffs = make([]uint32, 0, terms+1)
		out.termDF = make([]uint32, 0, terms)
		out.termData = make([]byte, 0, len(base.termData))
		out.blockMeta = make([]bp128Block, 0, blocks)
	}
	if m.reuse && hasBase {
		out.docLens = append(base.docLens, delta.deltaDocLens...)
	} else {
		out.docLens = make([]uint32, out.numDocs)
		copy(out.docLens, base.docLens)
		copy(out.docLens[base.numDocs:], delta.deltaDocLens)
	}
	if delta.deadBaseCount > 0 {
		clearDeadLengths(out.docLens[:base.numDocs], delta.deadBase)
	}
	if delta.deadDeltaCount > 0 {
		clearDeadLengths(out.docLens[base.numDocs:], delta.deadDelta)
	}
	live := base.numDocs - delta.deadBaseCount + delta.LiveDeltaDocs()
	out.totalDocLen = delta.liveLength(base.totalDocLen)
	if live > 0 {
		out.avgDocLen = float64(out.totalDocLen) / float64(live)
	}
	return live
}

func reserveOffsets(buf []uint32, need int) []uint32 {
	if cap(buf) < need {
		return make([]uint32, 0, max(need, 2*cap(buf)))
	}
	return buf[:0]
}

func clearDeadLengths(lengths []uint32, dead []uint64) {
	for i, word := range dead {
		for ; word != 0; word &= word - 1 {
			if doc := i*64 + bits.TrailingZeros64(word); doc < len(lengths) {
				lengths[doc] = 0
			}
		}
	}
}

func (m *bp128Merge) mergeTerms(order []int) {
	base, delta := &m.base, m.delta
	bi := 0
	for _, tid := range order {
		if delta.termLiveDF[tid] == 0 {
			continue
		}
		term := delta.termDict.Get(tid)
		if bi < len(base.termDF) && bytes.Compare(base.termBytes(bi), term) < 0 {
			end := base.nextTerm(bi, term)
			m.copyBaseRun(bi, end)
			bi = end
		}
		if bi < len(base.termDF) && bytes.Equal(base.termBytes(bi), term) {
			m.mergeTerm(bi, tid)
			bi++
		} else {
			m.mergeTerm(-1, tid)
		}
	}
	if bi < len(base.termDF) {
		m.copyBaseRun(bi, len(base.termDF))
	}
	m.out.endTerms()
}

// nextTerm skips a run of base terms below term. Gallop from the last
// known smaller term, then binary search only the remaining interval.
func (idx *BP128Index) nextTerm(lo int, term []byte) int {
	end := len(idx.termDF)
	step := 1
	hi := lo + step
	for hi < end && bytes.Compare(idx.termBytes(hi), term) < 0 {
		lo = hi
		step *= 2
		hi = lo + step
	}
	lo++
	hi = min(hi, end)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(idx.termBytes(mid), term) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func (m *bp128Merge) copyBaseRun(start, end int) {
	if m.hasDead {
		// A term in this range may have lost its last live posting.
		for ti := start; ti < end; ti++ {
			m.mergeTerm(ti, -1)
		}
		return
	}
	// The whole range is untouched. Rebase both offset tables and
	// transfer the dictionary and block metadata in contiguous runs.
	base, out := &m.base, m.out
	lo, hi := base.termOffs[start], base.termOffs[end]
	bs, be := base.termBlockOffs[start], base.termBlockOffs[end]
	out.termOffs = appendOffsets(out.termOffs, base.termOffs[start:end], uint32(len(out.termData))-lo)
	out.termBlockOffs = appendOffsets(out.termBlockOffs, base.termBlockOffs[start:end], uint32(len(out.blockMeta))-bs)
	out.termData = append(out.termData, base.termData[lo:hi]...)
	out.termDF = append(out.termDF, base.termDF[start:end]...)
	m.copyBlocks(int(bs), int(be))
	if m.prev != nil {
		m.copyRunBounds(start, end, bs, be)
	}
}

func appendOffsets(dst, src []uint32, delta uint32) []uint32 {
	// prepareIndex reserves an upper bound of base terms + delta terms.
	n := len(dst)
	dst = dst[:n+len(src)]
	for i, off := range src {
		dst[n+i] = off + delta
	}
	return dst
}

func (m *bp128Merge) copyBlocks(start, end int) {
	base, out := &m.base, m.out
	if m.reuse {
		out.blockMeta = append(out.blockMeta, base.blockMeta[start:end]...)
		return
	}
	for _, blk := range base.blockMeta[start:end] {
		off := int(blk.dataOff)
		blk.dataOff = uint32(len(out.postings))
		out.postings = append(out.postings, base.postings[off:off+bp128BlockByteSize(blk)]...)
		out.blockMeta = append(out.blockMeta, blk)
	}
}

// mergeTerm handles an insertion, a deletion, or both. A negative index
// denotes a term absent from that side. Once a block changes, every later
// block must be repacked because its first gap depends on the preceding ID.
func (m *bp128Merge) mergeTerm(ti, tid int) {
	base, delta, out := &m.base, m.delta, m.out
	var term []byte
	var start, split, end int
	var df, next uint32
	if ti >= 0 {
		term = base.termBytes(ti)
		start, end = int(base.termBlockOffs[ti]), int(base.termBlockOffs[ti+1])
		split = start
		for split < end {
			blk := base.blockMeta[split]
			if tid >= 0 && blk.count != bp128BlockDocs {
				break
			}
			if m.hasDead && bp128BlockHasAnyDead(delta.deadBase, m.deadMin, m.deadMax, next, blk.lastDocID) {
				break
			}
			df += uint32(blk.count)
			next = blk.lastDocID + 1
			split++
		}
		if split == end && tid < 0 {
			if start < end {
				out.startTerm(term, base.termDF[ti])
				m.copyBlocks(start, end)
				if m.prev != nil {
					m.copyTermBounds(ti, start, end)
				}
			}
			return
		}
	} else {
		term = delta.termDict.Get(tid)
	}

	// Only stream a delta chain directly when no tail needs filtering.
	// A full base prefix alone says nothing about deleted delta rows.
	direct := tid >= 0 && split == end && delta.deadDeltaCount == 0
	if direct {
		df += delta.termLiveDF[tid]
	} else {
		m.merged = m.merged[:0]
		if split < end {
			m.appendLiveBase(start, split, end)
		}
		if tid >= 0 {
			m.merged = delta.appendLivePostings(m.merged, tid)
		}
		df += uint32(len(m.merged))
	}
	if df == 0 {
		return
	}
	out.startTerm(term, df)
	if start < split {
		m.copyBlocks(start, split)
	}
	var idf float64
	if m.prev != nil {
		idf = bm25IDF(out.numDocs, int(df))
		m.maxima = m.maxima[:0]
		if start < split {
			m.prefixBounds(ti, start, split, idf)
		}
	}
	if direct {
		m.maxima = m.enc.packNodes(out, delta.postPool, delta.postOverflow, delta.termPostHead[tid], delta.baseDocs, next, idf, m.maxima)
	} else {
		m.maxima = m.enc.packPostings(out, m.merged, next, idf, m.maxima)
	}
	if m.prev != nil {
		m.quantizeTerm()
	}
}

func (m *bp128Merge) appendLiveBase(start, split, end int) {
	m.cur.blockStart = start
	for bi := split; bi < end; bi++ {
		if m.reuse {
			m.out.deadPostingBytes += bp128BlockByteSize(m.base.blockMeta[bi])
		}
		m.base.loadBlock(&m.cur, bi, m.base.avgDocLen)
		for i, id := range m.cur.docs[:m.cur.docCount] {
			if !m.hasDead || !m.delta.IsBaseDead(id) {
				m.merged = append(m.merged, bp128Posting{docID: id, tf: m.cur.tfs[i]})
			}
		}
	}
}

func (d *BP128DeltaOverlay) appendLivePostings(dst []bp128Posting, tid int) []bp128Posting {
	for i := d.termPostHead[tid]; i >= 0; i = d.postPool[i].next {
		doc, tf := decodeBP128PostingNode(d.postPool[i], d.baseDocs, d.postOverflow)
		if d.deadDeltaCount == 0 || !d.IsDeltaDead(doc) {
			dst = append(dst, bp128Posting{docID: doc, tf: tf})
		}
	}
	return dst
}
