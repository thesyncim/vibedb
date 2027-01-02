package query

import (
	"bytes"
	"errors"
	"math"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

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
	shards   [colPlanMaxParts]colPlanDistinctShard
	arena    []byte
	dictView columnbatch.DictLikeView
	freqView columnbatch.DictFreqView
	sel16Buf []uint16
	ok       bool
}

func (dw *colPlanDistinctWorker) reset(numParts int) {
	for p := range numParts {
		dw.shards[p].reset()
	}
	dw.arena = dw.arena[:0]
	dw.ok = true
}

func (dw *colPlanDistinctWorker) release() {
	for p := range dw.shards {
		dw.shards[p].release()
	}
	*dw = colPlanDistinctWorker{}
}

func (dw *colPlanDistinctWorker) addBytes(v []byte, partMask uint64) bool {
	h := colFastBytesHash64(v)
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
	enc, colType, _, allNull, _, okLayout := vs.ColLayout(ctx.col)
	if !okLayout || colType != columnbatch.TypeBytes {
		dw.ok = false
		return errColumnarNeedFallback
	}
	if allNull {
		return nil
	}
	cSc := ctx.cScs[wIdx]
	if !hasSel && (enc == columnbatch.EncDict || enc == columnbatch.EncConst) {
		okDict, derr := vs.OpenDictLikeView(ctx.col, &dw.dictView, &cSc.opScratch)
		if derr == nil && okDict {
			for d := range dw.dictView.DictCount() {
				if !dw.addBytes(dw.dictView.BytesAt(uint32(d)), ctx.partMask) {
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
	if enc == columnbatch.EncConst || enc == columnbatch.EncDict || enc == columnbatch.EncRLE {
		var selSlice []uint32
		if hasSel {
			selSlice = sel
		}
		okFreq, ferr := vs.AccumulateDictCodeFreq(ctx.col, selSlice, hasSel, &dw.freqView, &cSc.opScratch)
		if ferr == nil && okFreq {
			for _, code := range dw.freqView.Touched {
				if !dw.addBytes(dw.freqView.BytesAt(code), ctx.partMask) {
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
	if sel16 == nil {
		for row := range c.Rows {
			if c.IsNull(row) {
				continue
			}
			if !dw.addBytes(c.Bytes(row), partMask) {
				dw.ok = false
				return errColumnarNeedFallback
			}
		}
		return nil
	}
	for _, rIdx := range sel16 {
		row := int(rIdx)
		if c.IsNull(row) {
			continue
		}
		if !dw.addBytes(c.Bytes(row), partMask) {
			dw.ok = false
			return errColumnarNeedFallback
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
	workers := columnarBlockWorkerCount(opts.workers, len(snaps), totalRows)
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
	cp.runParallel(numParts, colPlanDistinctMergeFn)
	var total int64
	for p := range numParts {
		if !cp.distinctOK[p] {
			return 0, false, nil
		}
		total += cp.distinctCnt[p]
	}
	return total, true, nil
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
