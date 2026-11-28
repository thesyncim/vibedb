package tin

import "math/bits"

// Sealed postings: bit-packed, delta-coded posting lists for immutable
// indexes.
//
// An open posting list costs 8 bytes per id (DocID), 4 per offset boundary,
// and 4 per position. Sealed lists pack each 128-row block with its own bit
// widths: sorted ids become small deltas, frequencies (derived from the
// offsets, so no frequency array exists in either layout) pack beside them,
// and positions become one raw base per document plus narrow deltas. Dense
// durable builds seal after their single scan, so every generation-pinned
// query reads packed lists; heap indexes stay open (mutable) until Seal.
//
// Decode is streaming: a bitReader pulls one value at a time with scalar
// locals, so boolean matching, scoring gathers, and span expansion decode
// straight into the caller's output with no temporary buffers. Random access
// (phrase lookups) binary-searches the per-block first-id index, then seeks
// through per-16-row checkpoints and scans at most 15 documents. All sealed
// readers run under the index lock and stage in index-owned scratch, so warm
// queries allocate nothing beyond output growth — the same contract the open
// readers keep.

// sealedBlockRows is the packing quantum: 128 rows per block, the SIMD-BP128
// convention, so directory entries amortize to fractions of a byte per
// document while one block still fits L1.
const sealedBlockRows = 128

// sealedCkptEvery checkpoints stream bit offsets every 16 rows: 8
// checkpoints per block, each a u16 (0.125 bytes per document), bound
// every random seek to a walk of at most 15 codes. A block holding more
// than 64K gap bits saturates a checkpoint at 0xFFFF; the reader then
// rewalks the counts from the block start, which stays exact (see
// sealedRowAt). Only colossal single-block position runs land there.
const sealedCkptEvery = 16

const sealedCkptPerBlock = sealedBlockRows / sealedCkptEvery

// sealedPostings is one term's compressed posting list. first holds each
// block's first document id raw (the block index); blk directories address
// the packed streams. bases holds the per-document position bases packed
// at each block's own width (first positions run small: document lengths,
// not corpus ids), concatenated block after block.
type sealedPostings struct {
	n     uint32
	occ   uint64
	first []uint64
	blk   []sealedBlock
	ids   []uint32
	cnts  []uint32
	bases []uint32
	pos   []uint32
}

// sealedBlock directories one 128-row block. idW, cntW, posW, baseW are the
// packed bit widths (1..32); idOff, cntOff, posOff, baseOff are word offsets
// into the streams; posCkpt holds the delta-stream bit offsets (relative to
// posOff) of rows 0, 16, ..., 112 as u16, saturating at 0xFFFF (see
// sealedCkptEvery). Counts and bases need no checkpoints: fixed-width
// codes seek arithmetically.
type sealedBlock struct {
	rows            uint32
	idW, cntW, posW uint8
	baseW           uint8
	idOff, cntOff   uint32
	posOff, baseOff uint32
	posCkpt         [sealedCkptPerBlock]uint16
}

// bitReader streams fixed-width codes LSB-first out of packed words. The
// zero value is unusable; build with packReaderAt/packReaderSeek.
type bitReader struct {
	w    []uint32
	i    int
	acc  uint64
	fill uint
}

// packReaderAt positions a reader at word offset off.
func packReaderAt(words []uint32, off uint32) bitReader {
	return bitReader{w: words, i: int(off)}
}

// packReaderSeek positions a reader at a bit offset relative to word offset
// off. Random seeks use this; sequential scans never do.
func packReaderSeek(words []uint32, off, bit uint32) bitReader {
	i := int(off) + int(bit>>5)
	shift := bit & 31
	return bitReader{w: words, i: i + 1, acc: uint64(words[i]) >> shift, fill: 32 - uint(shift)}
}

// next pulls one w-bit code (1 <= w <= 32). Callers must pull exactly the
// packed count: the stream carries no terminator.
func (r *bitReader) next(w uint8) uint32 {
	for r.fill < uint(w) {
		r.acc |= uint64(r.w[r.i]) << r.fill
		r.i++
		r.fill += 32
	}
	v := uint32(r.acc & (uint64(1)<<w - 1))
	r.acc >>= w
	r.fill -= uint(w)
	return v
}

// packWidth returns the bits needed to store x (minimum 1: a zero-width
// stream cannot advance a reader).
func packWidth(x uint32) uint8 {
	if w := packWidthOf(x); w > 1 {
		return w
	}
	return 1
}

// packWidthOf returns the exact bits needed to store x (0 for x == 0).
func packWidthOf(x uint32) uint8 {
	return uint8(bits.Len32(x))
}

// packAppend appends vals at width w to out.
func packAppend(vals []uint32, w uint8, out []uint32) []uint32 {
	acc := uint64(0)
	fill := uint(0)
	for _, v := range vals {
		acc |= uint64(v) << fill
		fill += uint(w)
		for fill >= 32 {
			out = append(out, uint32(acc))
			acc >>= 32
			fill -= 32
		}
	}
	if fill > 0 {
		out = append(out, uint32(acc))
	}
	return out
}

// sealPostings compresses p, which must be sorted. It returns nil — leaving
// the list open — when an id gap escapes 32 bits (heap DocIDs are arbitrary
// uint64; dense build ordinals never do).
func sealPostings(p *postings) *sealedPostings {
	n := len(p.ids)
	if n == 0 || p.sealed != nil {
		return nil
	}
	nb := (n + sealedBlockRows - 1) / sealedBlockRows
	s := &sealedPostings{
		n:     uint32(n),
		occ:   uint64(len(p.pos)),
		first: make([]uint64, nb),
		blk:   make([]sealedBlock, nb),
	}
	var deltas [sealedBlockRows]uint32
	var freqs [sealedBlockRows]uint32
	var baseVals [sealedBlockRows]uint32
	gapsBuf := make([]uint32, 0, 1024)
	for b := range nb {
		start := b * sealedBlockRows
		end := start + sealedBlockRows
		if end > n {
			end = n
		}
		rows := end - start
		bl := &s.blk[b]
		bl.rows = uint32(rows)
		s.first[b] = uint64(p.ids[start])
		// Widths pass over id deltas (block-first ids stay raw in first),
		// frequencies, position gaps, and per-document bases: a base is
		// one document length, so the block width stays narrow while
		// long-document corpora still encode exactly.
		idW, cntW, posW, baseW := uint8(1), uint8(1), uint8(1), uint8(1)
		for i := range rows {
			g := i + start
			c := p.off[g+1] - p.off[g]
			freqs[i] = c
			if w := packWidth(c); w > cntW {
				cntW = w
			}
			baseVals[i] = p.pos[p.off[g]]
			if w := packWidth(baseVals[i]); w > baseW {
				baseW = w
			}
			if i > 0 {
				d := uint64(p.ids[g]) - uint64(p.ids[g-1])
				if d >= 1<<32 {
					return nil
				}
				deltas[i-1] = uint32(d)
				if w := packWidth(uint32(d)); w > idW {
					idW = w
				}
			}
			base := p.off[g]
			for k := base + 1; k < base+c; k++ {
				if w := packWidth(p.pos[k] - p.pos[k-1]); w > posW {
					posW = w
				}
			}
		}
		bl.idW, bl.cntW, bl.posW, bl.baseW = idW, cntW, posW, baseW
		// Pack pass: id deltas skip the block-first raw id; counts and
		// bases stream whole at their widths; gaps pack at posW with
		// checkpoints.
		bl.idOff = uint32(len(s.ids))
		s.ids = packAppend(deltas[:rows-1], idW, s.ids)
		bl.cntOff = uint32(len(s.cnts))
		s.cnts = packAppend(freqs[:rows], cntW, s.cnts)
		bl.baseOff = uint32(len(s.bases))
		s.bases = packAppend(baseVals[:rows], baseW, s.bases)
		bl.posOff = uint32(len(s.pos))
		// Gaps pack continuously at posW, so gap j sits at bit j*posW;
		// checkpoints record the running bit total every 16 rows.
		gapsBuf = gapsBuf[:0]
		posBits := uint32(0)
		for i := range rows {
			g := i + start
			c := freqs[i]
			if i%sealedCkptEvery == 0 {
				bl.posCkpt[i/sealedCkptEvery] = uint16(min(posBits, 0xFFFF))
			}
			base := p.off[g]
			for k := base + 1; k < base+c; k++ {
				gapsBuf = append(gapsBuf, p.pos[k]-p.pos[k-1])
			}
			posBits += (c - 1) * uint32(posW)
		}
		s.pos = packAppend(gapsBuf, posW, s.pos)
	}
	return s
}

// sealedBytes reports the sealed footprint in bytes: blocks index, packed
// streams (bases included), and directories. Tests pin space savings
// against it.
func (s *sealedPostings) sealedBytes() uint64 {
	if s == nil {
		return 0
	}
	// rows(4) + widths(4) + offsets(16) + checkpoints(8x2).
	const blockDir = 4 + 4 + 16 + sealedCkptPerBlock*2
	return uint64(8*len(s.first) +
		4*(len(s.ids)+len(s.cnts)+len(s.bases)+len(s.pos)) +
		blockDir*len(s.blk))
}

// sealedBase reads one packed position base: fixed-width codes seek
// arithmetically, so a random row costs one seek plus one pull, with
// stack-only reader state.
func (s *sealedPostings) sealedBase(bl *sealedBlock, wrow uint32) uint32 {
	r := packReaderSeek(s.bases, bl.baseOff, wrow*uint32(bl.baseW))
	return r.next(bl.baseW)
}

// docCount reports the posting list's document count in either layout.
func (p *postings) docCount() int {
	if p.sealed != nil {
		return int(p.sealed.n)
	}
	return len(p.ids)
}

// openSealed decodes a sealed list back to the open layout exactly, so Add
// and Remove can mutate a sealed list transparently.
func (p *postings) openSealed() {
	s := p.sealed
	if s == nil {
		return
	}
	n := int(s.n)
	ids := make([]DocID, 0, n)
	off := make([]uint32, 0, n+1)
	pos := make([]uint32, 0, s.occ)
	off = append(off, 0)
	for b := range s.blk {
		bl := &s.blk[b]
		idR := packReaderAt(s.ids, bl.idOff)
		cntR := packReaderAt(s.cnts, bl.cntOff)
		baseR := packReaderAt(s.bases, bl.baseOff)
		id := DocID(s.first[b])
		posBit := uint32(0)
		for k := uint32(0); k < bl.rows; k++ {
			if k > 0 {
				id += DocID(idR.next(bl.idW))
			}
			c := cntR.next(bl.cntW)
			ids = append(ids, id)
			cur := baseR.next(bl.baseW)
			pos = append(pos, cur)
			// A block of single-occurrence documents packs no gaps at
			// all; seeking an empty stream would read out of bounds.
			if c > 1 {
				posR := packReaderSeek(s.pos, bl.posOff, posBit)
				for t := uint32(1); t < c; t++ {
					cur += posR.next(bl.posW)
					pos = append(pos, cur)
				}
			}
			posBit += (c - 1) * uint32(bl.posW)
			off = append(off, uint32(len(pos)))
		}
	}
	p.ids, p.off, p.pos, p.sealed = ids, off, pos, nil
}

// sealedAppendIDs streams every document id into out using width-specialized
// block bit-unpacking and SIMD prefix-sum (zero heap allocations when out has
// capacity).
func (s *sealedPostings) sealedAppendIDs(out []DocID) []DocID {
	base := len(out)
	out = extendN(out, int(s.n))
	var deltas [sealedBlockRows]uint32
	pos := base
	for b := range s.blk {
		bl := &s.blk[b]
		rows := int(bl.rows)
		if rows > 1 {
			unpackBlock(s.ids, bl.idOff, bl.idW, rows-1, deltas[:rows-1])
		}
		prefixSumDocIDs(DocID(s.first[b]), deltas[:rows-1], out[pos:pos+rows])
		pos += rows
	}
	return out
}

// sealedBlkCacheEntries bounds the decoded-block cache: phrase lookups
// alternate terms per document (one entry thrashes), while consecutive
// documents usually share the block. Four entries cover typical phrases;
// longer ones still bound every miss to one block decode.
const sealedBlkCacheEntries = 4

// sealedBlkCache is one cached block decode: the sealed object plus block
// number tag decoded ids, frequencies, and position bases. Tags hold the
// sealed object pointer: sealed objects are immutable and unsealing swaps
// in a new one, so a tag hit can never read stale rows. Bases ride along
// because row fetches follow finds into the same block; the 512-byte
// transient per entry is scratch, never stored footprint.
type sealedBlkCache struct {
	src  *sealedPostings
	num  int
	ids  []DocID
	cnt  []uint32
	base []uint32
}

// sealedBlock decodes one block's ids, frequencies, and position bases
// into index-owned staging, returning them. Phrase lookups visit candidate
// documents in ascending order, so same-term consecutive lookups usually
// hit the cached block and pay a binary search instead of a fresh prefix
// decode, and the row fetch behind them finds its base already decoded.
func (ix *Index) sealedBlock(s *sealedPostings, b int) ([]DocID, []uint32, []uint32) {
	for i := range ix.blk {
		if ix.blk[i].src == s && ix.blk[i].num == b {
			return ix.blk[i].ids, ix.blk[i].cnt, ix.blk[i].base
		}
	}
	v := ix.blkVictim % sealedBlkCacheEntries
	ix.blkVictim++
	e := &ix.blk[v]
	bl := &s.blk[b]
	rows := int(bl.rows)
	ids := extendN(e.ids[:0], rows)
	cnts := extendN(e.cnt[:0], rows)
	bases := extendN(e.base[:0], rows)
	var deltas [sealedBlockRows]uint32
	if rows > 1 {
		unpackBlock(s.ids, bl.idOff, bl.idW, rows-1, deltas[:rows-1])
	}
	prefixSumDocIDs(DocID(s.first[b]), deltas[:rows-1], ids)
	unpackBlock(s.cnts, bl.cntOff, bl.cntW, rows, cnts)
	unpackBlock(s.bases, bl.baseOff, bl.baseW, rows, bases)
	e.ids, e.cnt, e.base = ids, cnts, bases
	e.src, e.num = s, b
	return ids, cnts, bases
}

// sealedFindRow locates doc's global row: binary search over the block
// index, then binary search over the cached block's ids. The cache fills
// on the second same-block miss: single probes (skewed conjunctions
// stepping through distinct blocks) scan linearly with early exit instead
// of paying a full block decode nobody reuses, while repeated lookups
// (phrase slots, gallop runs) decode once and search from then on.
func (ix *Index) sealedFindRow(s *sealedPostings, doc DocID) (int, bool) {
	lo, hi := 0, len(s.first)
	for lo < hi {
		m := lo + (hi-lo)/2
		if s.first[m] <= uint64(doc) {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo == 0 {
		return 0, false
	}
	b := lo - 1
	for i := range ix.blk {
		if ix.blk[i].src == s && ix.blk[i].num == b {
			return binaryBlockRow(b, ix.blk[i].ids, doc)
		}
	}
	if ix.missSrc == s && ix.missBlk == b {
		ix.missSrc = nil
		ids, _, _ := ix.sealedBlock(s, b)
		return binaryBlockRow(b, ids, doc)
	}
	ix.missSrc, ix.missBlk = s, b
	return linearBlockRow(s, b, doc)
}

// binaryBlockRow searches decoded block ids for doc.
func binaryBlockRow(b int, ids []DocID, doc DocID) (int, bool) {
	lo, hi := 0, len(ids)
	for lo < hi {
		m := lo + (hi-lo)/2
		if ids[m] < doc {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo < len(ids) && ids[lo] == doc {
		return b*sealedBlockRows + lo, true
	}
	return 0, false
}

// linearBlockRow scans one block's id deltas with early exit: prefix
// decoding forces a scan from the block start, but absence past doc stops
// it — usually well before the 128th row.
func linearBlockRow(s *sealedPostings, b int, doc DocID) (int, bool) {
	bl := &s.blk[b]
	idR := packReaderAt(s.ids, bl.idOff)
	id := DocID(s.first[b])
	for k := uint32(0); k < bl.rows; k++ {
		if k > 0 {
			id += DocID(idR.next(bl.idW))
		}
		if id == doc {
			return b*sealedBlockRows + int(k), true
		}
		if id > doc {
			return 0, false
		}
	}
	return 0, false
}

// sealedRowAt appends cached block (b, wrow)'s positions to out: the
// frequency comes from cached counts and the delta bit offset accumulates
// from the checkpoint over cached prefix counts, so only the row's own
// gaps decode.
func (ix *Index) sealedRowAt(s *sealedPostings, b, wrow int, out []uint32) []uint32 {
	bl := &s.blk[b]
	_, cnts, bases := ix.sealedBlock(s, b)
	c := cnts[wrow]
	base := bases[wrow]
	anchor := wrow / sealedCkptEvery * sealedCkptEvery
	posBit := uint32(bl.posCkpt[anchor/sealedCkptEvery])
	if posBit == 0xFFFF {
		// Saturated checkpoint: a block holding more than 64K gap
		// bits. Rewalk the counts from the block start; the sum is
		// the exact bit offset, only slower. A genuine 0xFFFF takes
		// the same path and stays exact too.
		posBit = 0
		for i := 0; i < anchor; i++ {
			posBit += (cnts[i] - 1) * uint32(bl.posW)
		}
	}
	for i := anchor; i < wrow; i++ {
		posBit += (cnts[i] - 1) * uint32(bl.posW)
	}
	out = append(out, base)
	return s.decodeGaps(bl, posBit, base, c, out)
}

// decodeGaps appends (c-1) delta-decoded positions after base. A block of
// single-occurrence documents packs no gaps at all; seeking an empty
// stream would read out of bounds, hence the guard.
func (s *sealedPostings) decodeGaps(bl *sealedBlock, posBit, base, c uint32, out []uint32) []uint32 {
	if c > 1 {
		posR := packReaderSeek(s.pos, bl.posOff, posBit)
		cur := base
		for t := uint32(1); t < c; t++ {
			cur += posR.next(bl.posW)
			out = append(out, cur)
		}
	}
	return out
}

// sealedRowPositions appends doc's positions to stage and returns the new
// tail plus the extended stage, or false when doc is absent: one
// block-index search, one cache probe, one binary search, one checkpointed
// delta decode. It fuses sealedFindRow plus sealedRowAt so phrase lookups
// pay the index and cache exactly once. Callers must use the extended
// stage from here on: the tail aliases it.
func (ix *Index) sealedRowPositions(s *sealedPostings, doc DocID, stage []uint32) ([]uint32, []uint32, bool) {
	lo, hi := 0, len(s.first)
	for lo < hi {
		m := lo + (hi-lo)/2
		if s.first[m] <= uint64(doc) {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo == 0 {
		return nil, stage, false
	}
	b := lo - 1
	for i := range ix.blk {
		if ix.blk[i].src == s && ix.blk[i].num == b {
			row, ok := binaryBlockRow(b, ix.blk[i].ids, doc)
			if !ok {
				return nil, stage, false
			}
			base := len(stage)
			out := ix.sealedRowAt(s, b, row%sealedBlockRows, stage)
			return out[base:], out, true
		}
	}
	// Miss: decode the block unconditionally. Unlike bare membership
	// probes, a positions lookup always wants the block's counts next,
	// so the fill always pays; alternating terms would defeat a
	// miss-twice heuristic here.
	ids, _, _ := ix.sealedBlock(s, b)
	row, ok := binaryBlockRow(b, ids, doc)
	if !ok {
		return nil, stage, false
	}
	base := len(stage)
	out := ix.sealedRowAt(s, b, row%sealedBlockRows, stage)
	return out[base:], out, true
}

// sealedTermSpans expands a sealed term posting list to span hits, one
// block at a time: id and count streams decode in lockstep while the delta
// bit offset accumulates sequentially, so no checkpoint seeks fire. posBuf
// is index-owned staging reused per row.
func (ix *Index) sealedTermSpans(s *sealedPostings, out []spanHit, posBuf []uint32) []spanHit {
	for b := range s.blk {
		bl := &s.blk[b]
		idR := packReaderAt(s.ids, bl.idOff)
		cntR := packReaderAt(s.cnts, bl.cntOff)
		baseR := packReaderAt(s.bases, bl.baseOff)
		id := DocID(s.first[b])
		posBit := uint32(0)
		for k := uint32(0); k < bl.rows; k++ {
			if k > 0 {
				id += DocID(idR.next(bl.idW))
			}
			c := cntR.next(bl.cntW)
			pos := posBuf[:0]
			cur := baseR.next(bl.baseW)
			pos = append(pos, cur)
			if c > 1 {
				posR := packReaderSeek(s.pos, bl.posOff, posBit)
				for t := uint32(1); t < c; t++ {
					cur += posR.next(bl.posW)
					pos = append(pos, cur)
				}
			}
			for _, pp := range pos {
				out = append(out, spanHit{doc: id, start: pp, end: pp + 1})
			}
			posBit += (c - 1) * uint32(bl.posW)
		}
	}
	return out
}

// sealedScoreGather stages a sealed term's document ids into the index-owned
// decIDs buffer while gathering frequencies and lengths into tf/dl, so the
// shared BM25 tail runs unchanged. Callers must not retain decIDs past the
// drain: later sealed calls reuse it.
func (ix *Index) sealedScoreGather(
	s *sealedPostings,
	tf, dl []float64,
) ([]DocID, []float64, []float64) {
	n := int(s.n)
	ids := extendN(ix.decIDs[:0], n)
	tfBase := len(tf)
	dlBase := len(dl)
	tf = extendN(tf, n)
	dl = extendN(dl, n)
	var deltas [sealedBlockRows]uint32
	var cnts [sealedBlockRows]uint32
	var larr []uint32
	var lbase uint64
	var lkey uint32
	lok := false
	pos := 0
	for b := range s.blk {
		bl := &s.blk[b]
		rows := int(bl.rows)
		if rows > 1 {
			unpackBlock(s.ids, bl.idOff, bl.idW, rows-1, deltas[:rows-1])
		}
		prefixSumDocIDs(DocID(s.first[b]), deltas[:rows-1], ids[pos:pos+rows])
		unpackBlock(s.cnts, bl.cntOff, bl.cntW, rows, cnts[:rows])
		u32ToF64(cnts[:rows], tf[tfBase+pos:tfBase+pos+rows])
		dlDst := dl[dlBase+pos : dlBase+pos+rows]
		for k, id := range ids[pos : pos+rows] {
			key := uint32(uint64(id) >> 32)
			slot := uint64(id) & 0xffffffff
			if lok && key == lkey {
				if d := slot - lbase; d < uint64(len(larr)) {
					dlDst[k] = float64(larr[d])
					continue
				}
			}
			dlDst[k] = float64(ix.docLength(id))
			lok = ix.lenCacheOK
			lkey = ix.lenCacheKey
			larr = ix.lenCacheArr
			lbase = ix.lenCacheBase
		}
		pos += rows
	}
	ix.decIDs = ids
	return ids, tf, dl
}
