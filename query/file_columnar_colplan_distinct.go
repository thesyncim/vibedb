package query

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	colPlanDistinctInlineMaxLen = 16
	colPlanDistinctInlineInit   = 256
	colPlanDistinctInlineMax    = 16384
	colPlanDistinctInlineGenMax = (1 << 55) - 1
	colPlanDistinctSeqMergeMax  = 65536

	distinctHashNone  uint8 = 0
	distinctHashFast  uint8 = 1
	distinctHashCanon uint8 = 2
)

type colPlanDistinctInlineEntry struct {
	lo   uint64
	hi   uint64
	meta uint64 // (gen << 8) | uint64(len)
}

func packInlineBytes16(v []byte) (lo, hi uint64) {
	n := len(v)
	if n >= 8 {
		return binary.LittleEndian.Uint64(v[0:8]), binary.LittleEndian.Uint64(v[n-8 : n])
	}
	return packInlineBytesShort(v)
}

func packInlineBytesShort(v []byte) (lo, hi uint64) {
	n := len(v)
	if n >= 4 {
		return uint64(binary.LittleEndian.Uint32(v[0:4])), uint64(binary.LittleEndian.Uint32(v[n-4 : n]))
	}
	if n > 0 {
		return (uint64(v[0]) << 16) | (uint64(v[n>>1]) << 8) | uint64(v[n-1]), 0
	}
	return 0, 0
}

func inlineHash16(lo, hi uint64, n int) uint64 {
	const (
		s0 = 0xa0761d6478bd642f
		s1 = 0xe7037ed1a0b428db
	)
	mHi, mLo := bits.Mul64(lo^s0^uint64(n), hi^s1)
	return mHi ^ mLo
}

type colPlanDistinctShard struct {
	buckets []uint64 // (idx<<40) | (tag<<32) | gen
	gen     uint64
	hashes  []uint64
	offs    []uint32
	lens    []uint32
}

func (s *colPlanDistinctShard) reset() {
	s.gen++
	if s.gen == 0 || s.gen > colPlanDistinctGenMsk {
		clear(s.buckets)
		s.gen = 1
	}
	s.hashes = s.hashes[:0]
	s.offs = s.offs[:0]
	s.lens = s.lens[:0]
}

func (s *colPlanDistinctShard) release() {
	*s = colPlanDistinctShard{}
}

func (s *colPlanDistinctShard) grow(newBuckets int) {
	if cap(s.buckets) < newBuckets {
		s.buckets = make([]uint64, newBuckets)
	} else {
		s.buckets = s.buckets[:newBuckets]
		clear(s.buckets)
	}
	s.gen = 1
	mask := uint64(newBuckets - 1)
	for i, h := range s.hashes {
		slot := h & mask
		for (s.buckets[slot] & colPlanDistinctGenMsk) == s.gen {
			slot = (slot + 1) & mask
		}
		tag := (h >> 56) << colPlanDistinctTagSft
		s.buckets[slot] = s.gen | tag | (uint64(i) << colPlanDistinctIdxSft)
	}
}

func (s *colPlanDistinctShard) add(h uint64, v []byte, arena *[]byte) bool {
	if len(s.buckets) == 0 {
		s.grow(64)
	} else if (len(s.hashes)+1)*4 > len(s.buckets)*3 {
		s.grow(len(s.buckets) * 2)
	}
	mask := uint64(len(s.buckets) - 1)
	tag := (h >> 56) << colPlanDistinctTagSft
	slot := h & mask
	gen := s.gen
	ar := *arena
	for {
		b := s.buckets[slot]
		if (b & colPlanDistinctGenMsk) != gen {
			break
		}
		if (b & (uint64(0xff) << colPlanDistinctTagSft)) == tag {
			ei := b >> colPlanDistinctIdxSft
			if s.hashes[ei] == h && int(s.lens[ei]) == len(v) {
				off := uint64(s.offs[ei])
				if bytes.Equal(ar[off:off+uint64(len(v))], v) {
					return true
				}
			}
		}
		slot = (slot + 1) & mask
	}
	if len(s.hashes) >= colPlanDistinctMaxIdx {
		return false
	}
	off := len(ar)
	if uint64(off)+uint64(len(v)) > math.MaxUint32 {
		return false
	}
	ar = append(ar, v...)
	*arena = ar
	ei := uint64(len(s.hashes))
	s.hashes = append(s.hashes, h)
	s.offs = append(s.offs, uint32(off))
	s.lens = append(s.lens, uint32(len(v)))
	s.buckets[slot] = gen | tag | (ei << colPlanDistinctIdxSft)
	return true
}

type colPlanDistinctMergeSet struct {
	buckets []uint64 // (idx<<40) | (tag<<32) | gen
	gen     uint64
	hashes  []uint64
	owners  []uint16
	offs    []uint32
	lens    []uint32
}

func (m *colPlanDistinctMergeSet) reset() {
	m.gen++
	if m.gen == 0 || m.gen > colPlanDistinctGenMsk {
		clear(m.buckets)
		m.gen = 1
	}
	m.hashes = m.hashes[:0]
	m.owners = m.owners[:0]
	m.offs = m.offs[:0]
	m.lens = m.lens[:0]
}

func (m *colPlanDistinctMergeSet) release() {
	*m = colPlanDistinctMergeSet{}
}

// reserve pre-sizes buckets and parallel entry slices from summed first-pass
// shard counts so merge performs zero mid-query rehashes or slice copies.
func (m *colPlanDistinctMergeSet) reserve(total int) {
	if total <= 0 {
		return
	}
	capN := min(total, colPlanDistinctMaxIdx)
	need := colPlanHashBucketsFor(capN)
	if cap(m.buckets) < need {
		m.buckets = make([]uint64, need)
		m.gen = 1
	} else if len(m.buckets) < need {
		m.buckets = m.buckets[:need]
		clear(m.buckets)
		m.gen = 1
	}
	if cap(m.hashes) < capN {
		m.hashes = make([]uint64, 0, capN)
	}
	if cap(m.owners) < capN {
		m.owners = make([]uint16, 0, capN)
	}
	if cap(m.offs) < capN {
		m.offs = make([]uint32, 0, capN)
	}
	if cap(m.lens) < capN {
		m.lens = make([]uint32, 0, capN)
	}
}

func (m *colPlanDistinctMergeSet) grow(newBuckets int) {
	if cap(m.buckets) < newBuckets {
		m.buckets = make([]uint64, newBuckets)
	} else {
		m.buckets = m.buckets[:newBuckets]
		clear(m.buckets)
	}
	m.gen = 1
	mask := uint64(newBuckets - 1)
	for i, h := range m.hashes {
		slot := h & mask
		for (m.buckets[slot] & colPlanDistinctGenMsk) == m.gen {
			slot = (slot + 1) & mask
		}
		tag := (h >> 56) << colPlanDistinctTagSft
		m.buckets[slot] = m.gen | tag | (uint64(i) << colPlanDistinctIdxSft)
	}
}

func (m *colPlanDistinctMergeSet) seedFrom(src *colPlanDistinctShard, owner uint16) bool {
	n := len(src.hashes)
	if n == 0 {
		return true
	}
	if n > colPlanDistinctMaxIdx {
		return false
	}
	need := colPlanHashBucketsFor(n)
	if len(m.buckets) < need {
		m.grow(need)
	}
	mask := uint64(len(m.buckets) - 1)
	gen := m.gen
	for i, h := range src.hashes {
		slot := h & mask
		for (m.buckets[slot] & colPlanDistinctGenMsk) == gen {
			slot = (slot + 1) & mask
		}
		tag := (h >> 56) << colPlanDistinctTagSft
		m.buckets[slot] = gen | tag | (uint64(i) << colPlanDistinctIdxSft)
		m.hashes = append(m.hashes, h)
		m.owners = append(m.owners, owner)
		m.offs = append(m.offs, src.offs[i])
		m.lens = append(m.lens, src.lens[i])
	}
	return true
}

func (m *colPlanDistinctMergeSet) addBorrowedAt(
	h, slot, tag, pref uint64,
	hasPref bool,
	owner uint16,
	off, ln uint32,
	workers []colPlanDistinctWorker,
) (inserted bool, ok bool) {
	mask := uint64(len(m.buckets) - 1)
	gen := m.gen
	v := workers[owner].arena[uint64(off) : uint64(off)+uint64(ln)]
	first := true
	for {
		var b uint64
		if first && hasPref {
			b = pref
			first = false
		} else {
			b = m.buckets[slot]
		}
		if (b & colPlanDistinctGenMsk) != gen {
			break
		}
		if (b & (uint64(0xff) << colPlanDistinctTagSft)) == tag {
			ei := b >> colPlanDistinctIdxSft
			if m.hashes[ei] == h && m.lens[ei] == ln {
				ew := m.owners[ei]
				eOff := uint64(m.offs[ei])
				if bytes.Equal(workers[ew].arena[eOff:eOff+uint64(ln)], v) {
					return false, true
				}
			}
		}
		slot = (slot + 1) & mask
	}
	if len(m.hashes) >= colPlanDistinctMaxIdx {
		return false, false
	}
	ei := uint64(len(m.hashes))
	m.hashes = append(m.hashes, h)
	m.owners = append(m.owners, owner)
	m.offs = append(m.offs, off)
	m.lens = append(m.lens, ln)
	m.buckets[slot] = gen | tag | (ei << colPlanDistinctIdxSft)
	return true, true
}

type colPlanDistinctWorker struct {
	shards      [colPlanMaxParts]colPlanDistinctShard
	arena       []byte
	inline      []colPlanDistinctInlineEntry
	inlineGen   uint64
	inlineCount int
	hashKind    uint8
	dictView    columnbatch.DictLikeView
	freqView    columnbatch.DictFreqView
	sel16Buf    []uint16
	ok          bool
}

func (dw *colPlanDistinctWorker) reset(numParts int) {
	for p := range numParts {
		dw.shards[p].reset()
	}
	dw.arena = dw.arena[:0]
	dw.inlineCount = 0
	dw.inlineGen++
	if dw.inlineGen == 0 || dw.inlineGen > colPlanDistinctInlineGenMax {
		clear(dw.inline)
		dw.inlineGen = 1
	}
	dw.hashKind = distinctHashNone
	dw.ok = true
}

func (dw *colPlanDistinctWorker) release() {
	for p := range dw.shards {
		dw.shards[p].release()
	}
	*dw = colPlanDistinctWorker{}
}

func (dw *colPlanDistinctWorker) inlineFindFrom(lo, hi, meta, slot uint64) bool {
	inline := dw.inline
	mask := uint64(len(inline) - 1)
	gen := meta &^ 0xff
	for {
		sl := inline[slot]
		if (sl.meta &^ 0xff) != gen {
			return false
		}
		if sl.meta == meta && sl.lo == lo && sl.hi == hi {
			return true
		}
		slot = (slot + 1) & mask
	}
}

func (dw *colPlanDistinctWorker) inlineLookup(lo, hi, meta uint64) (uint64, bool) {
	inline := dw.inline
	if len(inline) == 0 {
		return 0, false
	}
	mask := uint64(len(inline) - 1)
	slot := inlineHash16(lo, hi, int(meta&0xff)) & mask
	gen := meta &^ 0xff
	for {
		sl := inline[slot]
		if (sl.meta &^ 0xff) != gen {
			return slot, false
		}
		if sl.meta == meta && sl.lo == lo && sl.hi == hi {
			return slot, true
		}
		slot = (slot + 1) & mask
	}
}

func (dw *colPlanDistinctWorker) growInline(newCap int) {
	if cap(dw.inline) < newCap {
		dw.inline = make([]colPlanDistinctInlineEntry, newCap)
	} else {
		dw.inline = dw.inline[:newCap]
		clear(dw.inline)
	}
	dw.inlineGen = 1
	dw.inlineCount = 0
}

func (dw *colPlanDistinctWorker) inlineInsert(lo, hi, meta, slot uint64) {
	if len(dw.inline) == 0 {
		dw.growInline(colPlanDistinctInlineInit)
		meta = (dw.inlineGen << 8) | (meta & 0xff)
		slot, _ = dw.inlineLookup(lo, hi, meta)
	} else if (dw.inlineCount+1)*4 > len(dw.inline)*3 {
		if len(dw.inline) >= colPlanDistinctInlineMax {
			return
		}
		dw.growInline(len(dw.inline) * 2)
		meta = (dw.inlineGen << 8) | (meta & 0xff)
		slot, _ = dw.inlineLookup(lo, hi, meta)
	}
	dw.inline[slot] = colPlanDistinctInlineEntry{lo: lo, hi: hi, meta: meta}
	dw.inlineCount++
}

func (dw *colPlanDistinctWorker) hashBytes(v []byte) uint64 {
	if dw.hashKind == distinctHashCanon {
		return columnbatch.CanonicalHash64(v)
	}
	dw.hashKind = distinctHashFast
	return colFastBytesHash64(v)
}

func (dw *colPlanDistinctWorker) addBytes(v []byte, partMask uint64) bool {
	if len(v) <= colPlanDistinctInlineMaxLen {
		lo, hi := packInlineBytes16(v)
		meta := (dw.inlineGen << 8) | uint64(len(v))
		slot, hit := dw.inlineLookup(lo, hi, meta)
		if hit {
			return true
		}
		h := dw.hashBytes(v)
		p := int((h >> 48) & partMask)
		if !dw.shards[p].add(h, v, &dw.arena) {
			return false
		}
		dw.inlineInsert(lo, hi, meta, slot)
		return true
	}
	h := dw.hashBytes(v)
	p := int((h >> 48) & partMask)
	return dw.shards[p].add(h, v, &dw.arena)
}

func (dw *colPlanDistinctWorker) addDictEntry(dv *columnbatch.DictLikeView, d uint32, isDict bool, partMask uint64) bool {
	v := dv.BytesAt(d)
	if len(v) <= colPlanDistinctInlineMaxLen {
		lo, hi := packInlineBytes16(v)
		meta := (dw.inlineGen << 8) | uint64(len(v))
		slot, hit := dw.inlineLookup(lo, hi, meta)
		if hit {
			return true
		}
		var h uint64
		if isDict && dw.hashKind != distinctHashFast {
			dw.hashKind = distinctHashCanon
			h = dv.HashAt(d)
		} else {
			h = dw.hashBytes(v)
		}
		p := int((h >> 48) & partMask)
		if !dw.shards[p].add(h, v, &dw.arena) {
			return false
		}
		dw.inlineInsert(lo, hi, meta, slot)
		return true
	}
	var h uint64
	if isDict && dw.hashKind != distinctHashFast {
		dw.hashKind = distinctHashCanon
		h = dv.HashAt(d)
	} else {
		h = dw.hashBytes(v)
	}
	p := int((h >> 48) & partMask)
	return dw.shards[p].add(h, v, &dw.arena)
}

type columnarCountDistinctCtx struct {
	e        *Exec
	cScs     []*CompressedExecScratch
	workers  []colPlanDistinctWorker
	nWorkers int
	numParts int
	partMask uint64
	col      int
	cols     [1]int
}

func evalColumnarCountDistinctBlock(rawCtx any, wIdx int, blockRows int, vs *columnbatch.VerifiedStripe, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	ctx := rawCtx.(*columnarCountDistinctCtx)
	if err := ctx.e.Workspace.cancel.err(); err != nil {
		return err
	}
	dw := &ctx.workers[wIdx]
	if len(residual) != 0 {
		dw.ok = false
		return errColumnarNeedFallback
	}
	enc, colType, hasNulls, allNull, _, okLayout := vs.ColLayout(ctx.col)
	if !okLayout || colType != columnbatch.TypeBytes {
		dw.ok = false
		return errColumnarNeedFallback
	}
	if allNull {
		return nil
	}
	cSc := ctx.cScs[wIdx]
	isDict := enc == columnbatch.EncDict
	if !hasSel && (isDict || enc == columnbatch.EncConst || (enc == columnbatch.EncRLE && !hasNulls)) {
		okDict, derr := vs.OpenDictLikeView(ctx.col, &dw.dictView, &cSc.opScratch)
		if derr == nil && okDict {
			for d := range dw.dictView.DictCount() {
				if !dw.addDictEntry(&dw.dictView, uint32(d), isDict, ctx.partMask) {
					dw.dictView = columnbatch.DictLikeView{}
					dw.ok = false
					return errColumnarNeedFallback
				}
			}
			dw.dictView = columnbatch.DictLikeView{}
			return nil
		}
		dw.dictView = columnbatch.DictLikeView{}
	}
	if enc == columnbatch.EncConst || isDict || enc == columnbatch.EncRLE {
		var selSlice []uint32
		if hasSel {
			selSlice = sel
		}
		okFreq, ferr := vs.AccumulateDictCodeFreq(ctx.col, selSlice, hasSel, &dw.freqView, &cSc.opScratch)
		if ferr == nil && okFreq {
			for _, code := range dw.freqView.Touched {
				if !dw.addDictEntry(&dw.freqView.DictLikeView, code, isDict, ctx.partMask) {
					dw.freqView.DictLikeView = columnbatch.DictLikeView{}
					dw.ok = false
					return errColumnarNeedFallback
				}
			}
			dw.freqView.DictLikeView = columnbatch.DictLikeView{}
			return nil
		}
		dw.freqView.DictLikeView = columnbatch.DictLikeView{}
	}
	dst := cSc.ensureDecodeBatch()
	var err error
	dw.sel16Buf, err = decodeWideOrSparse(ctx.e, dst, vs, blockRows, ctx.cols[:], sel, hasSel, nil, dw.sel16Buf, &cSc.opScratch, nil, nil, nil, nil,
		func(b *columnbatch.Batch, sel16 []uint16) error {
			return addDistinctBytesBatch(dw, &b.Cols[0], sel16, ctx.partMask)
		})
	return err
}

func addDistinctBytesBatch(dw *colPlanDistinctWorker, c *columnbatch.Column, sel16 []uint16, partMask uint64) error {
	if c.Type != columnbatch.TypeBytes {
		dw.ok = false
		return errColumnarNeedFallback
	}
	inline := dw.inline
	gen := dw.inlineGen << 8
	var mask uint64
	if len(inline) != 0 {
		mask = uint64(len(inline) - 1)
	}
	if sel16 == nil {
		for row := range c.Rows {
			if c.IsNull(row) {
				continue
			}
			v := c.Bytes(row)
			if len(v) >= 8 && len(v) <= colPlanDistinctInlineMaxLen && len(inline) != 0 {
				lo := binary.LittleEndian.Uint64(v[0:8])
				hi := binary.LittleEndian.Uint64(v[len(v)-8:])
				meta := gen | uint64(len(v))
				slot := inlineHash16(lo, hi, len(v)) & mask
				sl := inline[slot]
				if sl.meta == meta && sl.lo == lo && sl.hi == hi {
					continue
				}
				if (sl.meta&^0xff) == gen && dw.inlineFindFrom(lo, hi, meta, (slot+1)&mask) {
					continue
				}
			}
			if !dw.addBytes(v, partMask) {
				dw.ok = false
				return errColumnarNeedFallback
			}
			if len(dw.inline) != len(inline) {
				inline = dw.inline
				gen = dw.inlineGen << 8
				mask = uint64(len(inline) - 1)
			}
		}
		return nil
	}
	for _, rIdx := range sel16 {
		row := int(rIdx)
		if c.IsNull(row) {
			continue
		}
		v := c.Bytes(row)
		if len(v) >= 8 && len(v) <= colPlanDistinctInlineMaxLen && len(inline) != 0 {
			lo := binary.LittleEndian.Uint64(v[0:8])
			hi := binary.LittleEndian.Uint64(v[len(v)-8:])
			meta := gen | uint64(len(v))
			slot := inlineHash16(lo, hi, len(v)) & mask
			sl := inline[slot]
			if sl.meta == meta && sl.lo == lo && sl.hi == hi {
				continue
			}
			if (sl.meta&^0xff) == gen && dw.inlineFindFrom(lo, hi, meta, (slot+1)&mask) {
				continue
			}
		}
		if !dw.addBytes(v, partMask) {
			dw.ok = false
			return errColumnarNeedFallback
		}
		if len(dw.inline) != len(inline) {
			inline = dw.inline
			gen = dw.inlineGen << 8
			mask = uint64(len(inline) - 1)
		}
	}
	return nil
}

func colPlanDistinctMergeFn(cp *colPlanScratch, part int) {
	m := &cp.distinctMerge[part]
	m.reset()
	ws := cp.distinctWk[:cp.distinctN]
	total := 0
	for w := range cp.distinctN {
		total += len(ws[w].shards[part].hashes)
	}
	if total == 0 {
		cp.distinctCnt[part] = 0
		cp.distinctOK[part] = true
		return
	}
	m.reserve(total)
	if !m.seedFrom(&ws[0].shards[part], 0) {
		cp.distinctOK[part] = false
		return
	}
	mask := uint64(len(m.buckets) - 1)
	var slots [colPlanProbeBatch]uint64
	var tags [colPlanProbeBatch]uint64
	var pref [colPlanProbeBatch]uint64
	for w := 1; w < cp.distinctN; w++ {
		sh := &ws[w].shards[part]
		owner := uint16(w)
		n := len(sh.hashes)
		for base := 0; base < n; base += colPlanProbeBatch {
			end := min(base+colPlanProbeBatch, n)
			cntBatch := end - base
			for k := range cntBatch {
				h := sh.hashes[base+k]
				slot := h & mask
				slots[k] = slot
				tags[k] = (h >> 56) << colPlanDistinctTagSft
				pref[k] = m.buckets[slot]
			}
			dirty := false
			for k := range cntBatch {
				i := base + k
				ins, ok := m.addBorrowedAt(sh.hashes[i], slots[k], tags[k], pref[k], !dirty, owner, sh.offs[i], sh.lens[i], ws)
				if !ok {
					cp.distinctOK[part] = false
					return
				}
				if ins {
					dirty = true
				}
			}
		}
	}
	cp.distinctCnt[part] = int64(len(m.hashes))
	cp.distinctOK[part] = true
}

func colPlanDistinctMergeMixed(cp *colPlanScratch, total int) (int64, bool) {
	m := &cp.distinctMerge[0]
	m.reset()
	if total == 0 {
		return 0, true
	}
	m.reserve(total)
	ws := cp.distinctWk[:cp.distinctN]
	mask := uint64(len(m.buckets) - 1)
	for w := range cp.distinctN {
		owner := uint16(w)
		ar := ws[w].arena
		for p := range cp.distinctP {
			sh := &ws[w].shards[p]
			for i := range sh.offs {
				off := sh.offs[i]
				ln := sh.lens[i]
				v := ar[uint64(off) : uint64(off)+uint64(ln)]
				h := columnbatch.CanonicalHash64(v)
				slot := h & mask
				tag := (h >> 56) << colPlanDistinctTagSft
				if _, ok := m.addBorrowedAt(h, slot, tag, 0, false, owner, off, ln, ws); !ok {
					return 0, false
				}
			}
		}
	}
	return int64(len(m.hashes)), true
}

func columnarCountDistinctBytesDirect(
	e *Exec,
	snaps []*durable.Snapshot,
	col int,
	preds []CompressedPredicate,
	wantWorkers int,
) (int64, bool, error) {
	totalRows, nonEmpty := countNonEmptySnaps(snaps)
	if nonEmpty == 0 || totalRows == 0 {
		return 0, true, nil
	}
	workers := columnarBlockWorkerCount(wantWorkers, len(snaps), totalRows)
	if workers > colPlanMaxParts {
		workers = colPlanMaxParts
	}
	numParts := 1
	if workers > 1 {
		numParts = nextPow2AtMost(workers, colPlanMaxParts)
	}
	sc := e.file.ensureColumnar()
	cp := &sc.colPlan
	dws := cp.ensureDistinctWorkers(workers)
	for w := range workers {
		dws[w].reset(numParts)
	}
	cScs := sc.ensureCompressedWorkers(workers)
	colArr := [1]int{col}
	for w := range workers {
		cScs[w].setVerifyCols(preds, colArr[:])
	}
	defer sc.clearAllVerifyCols()
	ctx := &cp.distinctCtx
	*ctx = columnarCountDistinctCtx{
		e:        e,
		cScs:     cScs,
		workers:  dws,
		nWorkers: workers,
		numParts: numParts,
		partMask: uint64(numParts - 1),
		col:      col,
		cols:     colArr,
	}
	_, scanErr := scanWideBlocksParallelCtx(snaps, workers, preds, cScs, ctx, evalColumnarCountDistinctBlock)
	*ctx = columnarCountDistinctCtx{}
	for w := range workers {
		if !dws[w].ok {
			return 0, false, nil
		}
	}
	if errors.Is(scanErr, errColumnarNeedFallback) {
		return 0, false, nil
	}
	if scanErr != nil {
		return 0, true, scanErr
	}
	if workers == 1 {
		return int64(len(dws[0].shards[0].hashes)), true, nil
	}
	cp.distinctN = workers
	cp.distinctP = numParts
	var hashKind uint8
	mixedHash := false
	totalEntries := 0
	for w := range workers {
		hk := dws[w].hashKind
		if hk != distinctHashNone {
			if hashKind == distinctHashNone {
				hashKind = hk
			} else if hashKind != hk {
				mixedHash = true
			}
		}
		for p := range numParts {
			totalEntries += len(dws[w].shards[p].hashes)
		}
	}
	if totalEntries == 0 {
		return 0, true, nil
	}
	if mixedHash {
		cnt, ok := colPlanDistinctMergeMixed(cp, totalEntries)
		return cnt, ok, nil
	}
	if totalEntries <= colPlanDistinctSeqMergeMax {
		for p := range numParts {
			colPlanDistinctMergeFn(cp, p)
		}
	} else {
		cp.runParallel(numParts, colPlanDistinctMergeFn)
	}
	var total int64
	for p := range numParts {
		if !cp.distinctOK[p] {
			return 0, false, nil
		}
		total += cp.distinctCnt[p]
	}
	return total, true, nil
}

// ColumnarCountDistinctBytes counts distinct non-NULL byte/text values in col
// across snaps directly over columnbatch.Batch / VerifiedStripe with zero JSON.
// Returns (count, true, nil) on success, or (0, false, nil) if col is not
// TypeBytes or overflows the 32-bit arena.
func ColumnarCountDistinctBytes(
	e *Exec,
	snaps []*durable.Snapshot,
	col int,
	preds []CompressedPredicate,
) (int64, bool, error) {
	if len(snaps) == 0 {
		return 0, true, nil
	}
	totalRows, nonEmpty := countNonEmptySnaps(snaps)
	if nonEmpty == 0 || totalRows == 0 {
		return 0, true, nil
	}
	opts, oerr := normalizeFileOptions(e.Options)
	if oerr != nil {
		return 0, true, oerr
	}
	if cnt, ok, err := tryColumnarCountDistinctBytesVCSD(e, snaps, col, preds, opts.workers); ok || err != nil {
		return cnt, ok, err
	}
	return columnarCountDistinctBytesDirect(e, snaps, col, preds, opts.workers)
}

// ColumnarCountDistinctBytesCursor executes SELECT COUNT(DISTINCT col) over
// snaps and populates e.Result with a single-row, single-column integer result
// named header, reusing sc.colPlan.distinct with zero warm allocations.
// The returned Cursor borrows e.Result until closed or overwritten by the next
// query on e.
func ColumnarCountDistinctBytesCursor(
	e *Exec,
	snaps []*durable.Snapshot,
	col int,
	preds []CompressedPredicate,
	header string,
) (Cursor, bool, error) {
	cnt, ok, err := ColumnarCountDistinctBytes(e, snaps, col, preds)
	if err != nil || !ok {
		return Cursor{}, ok, err
	}
	r := &e.Result
	var hdr [1]string
	hdr[0] = header
	r.prepareNamedColumns(hdr[:], 1)
	r.Columns[0].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(cnt)}
	r.RowCount = 1
	cur, cerr := NewResultCursor(r)
	if cerr != nil {
		return Cursor{}, true, cerr
	}
	return cur, true, nil
}
