package query

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"math/bits"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

// 16-core MIN/MAX(bytes) (+ optional COUNT).

const vcsdTextAggChunkRows = 16384

type vcsdTextAggColSpec struct {
	isMin   bool
	isMax   bool
	isCount bool
}

type vcsdTextAggOutSpec struct {
	colIdx   int
	kind     aggKind
	countAll bool
}

type vcsdTextAggLocal struct {
	minIdx  int32
	maxIdx  int32
	nonNull int64
}

type colPlanVCSDTextAggState struct {
	colsBuf   [vcsdMaxGroupAggs]*vcsdCachedCol
	specsBuf  [vcsdMaxGroupAggs]vcsdTextAggColSpec
	outsBuf   [vcsdMaxGroupAggs]vcsdTextAggOutSpec
	physBuf   [vcsdMaxGroupAggs]int
	cols      []*vcsdCachedCol
	specs     []vcsdTextAggColSpec
	workers   int
	nRows     int
	nextChunk atomic.Int32
	locals    [colPlanMaxParts][vcsdMaxGroupAggs]vcsdTextAggLocal
	minBuf    [colPlanMaxParts][exprjit.StringView16MaxInline]byte
	maxBuf    [colPlanMaxParts][exprjit.StringView16MaxInline]byte
	rowBuf    [colPlanMaxParts][exprjit.StringView16MaxInline]byte
}

type vcsdTextAggCursor struct {
	minIdx  int32
	maxIdx  int32
	minPfx  uint32
	maxPfx  uint32
	minW0   uint64
	maxW0   uint64
	minW    uint64
	maxW    uint64
	minB    []byte
	maxB    []byte
	diffOff int
	nn      int64
	minBuf  *[exprjit.StringView16MaxInline]byte
	maxBuf  *[exprjit.StringView16MaxInline]byte
	rowBuf  *[exprjit.StringView16MaxInline]byte
}

func (cur *vcsdTextAggCursor) init(minBuf, maxBuf, rowBuf *[exprjit.StringView16MaxInline]byte) {
	cur.minIdx = -1
	cur.maxIdx = -1
	cur.diffOff = -1
	cur.minBuf = minBuf
	cur.maxBuf = maxBuf
	cur.rowBuf = rowBuf
}

func (cur *vcsdTextAggCursor) setMin(r int, sv exprjit.StringView16, pfx uint32, w0 uint64, b []byte) {
	cur.minIdx, cur.minPfx, cur.minW0 = int32(r), pfx, w0
	cur.minB = vcsdCopyMinMax(cur.minBuf, sv, b)
}

func (cur *vcsdTextAggCursor) setMax(r int, sv exprjit.StringView16, pfx uint32, w0 uint64, b []byte) {
	cur.maxIdx, cur.maxPfx, cur.maxW0 = int32(r), pfx, w0
	cur.maxB = vcsdCopyMinMax(cur.maxBuf, sv, b)
}

func (cur *vcsdTextAggCursor) refreshDiff() {
	if cur.minW0 == cur.maxW0 {
		cur.diffOff, cur.minW, cur.maxW = vcsdTextDiffWord(cur.minB, cur.maxB)
	} else {
		cur.diffOff = -1
	}
}

func vcsdTextDiffWord(minB, maxB []byte) (diffOff int, minW, maxW uint64) {
	n := max(len(minB), len(maxB))
	for off := 8; off < n; off += 8 {
		wm := colLoadBE64(minB, off)
		wx := colLoadBE64(maxB, off)
		if wm != wx {
			return off, wm, wx
		}
	}
	return -1, 0, 0
}

func vcsdCopyMinMax(dst *[exprjit.StringView16MaxInline]byte, sv exprjit.StringView16, b []byte) []byte {
	if sv.Len <= exprjit.StringView16MaxInline {
		n := copy(dst[:], b)
		return dst[:n]
	}
	return b
}

func vcsdTextAggLoadViewW0(sv exprjit.StringView16, arena []byte, rowBuf *[exprjit.StringView16MaxInline]byte) ([]byte, uint64) {
	if sv.Len > exprjit.StringView16MaxInline {
		off := int(sv.Tail)
		b := arena[off : off+int(sv.Len)]
		return b, binary.BigEndian.Uint64(b)
	}
	b := vcsdViewBytes(sv, arena, rowBuf)
	return b, colLoadBE64(b, 0)
}

func vcsdTextAggCmpLE(b, ref []byte, from int) int {
	lb, lr := len(b), len(ref)
	if from > lb || from > lr {
		return cmp.Compare(lb, lr)
	}
	lim := min(lb, lr)
	i := from
	for i+8 <= lim {
		wb := binary.LittleEndian.Uint64(b[i:])
		wr := binary.LittleEndian.Uint64(ref[i:])
		if wb != wr {
			bb := bits.ReverseBytes64(wb)
			br := bits.ReverseBytes64(wr)
			if bb < br {
				return -1
			}
			return 1
		}
		i += 8
	}
	return bytes.Compare(b[i:], ref[i:])
}

func vcsdTextAggCmpAtDiff(b, ref []byte, diffOff int) int {
	if diffOff+8 <= len(b) && diffOff+8 <= len(ref) {
		return vcsdTextAggCmpLE(b, ref, diffOff+8)
	}
	return colCmpBytesAtWord(b, ref, diffOff)
}

func (cur *vcsdTextAggCursor) updateDiffWord(r int, sv exprjit.StringView16, pfx uint32, w0 uint64, b []byte) bool {
	if cur.diffOff > 8 {
		for off := 8; off < cur.diffOff; off += 8 {
			wb := colLoadBE64(b, off)
			wm := colLoadBE64(cur.minB, off)
			if wb < wm {
				cur.setMin(r, sv, pfx, w0, b)
				cur.diffOff, cur.minW, cur.maxW = vcsdTextDiffWord(cur.minB, cur.maxB)
				return true
			}
			if wb > wm {
				cur.setMax(r, sv, pfx, w0, b)
				cur.diffOff, cur.minW, cur.maxW = vcsdTextDiffWord(cur.minB, cur.maxB)
				return true
			}
		}
	}
	wd := colLoadBE64(b, cur.diffOff)
	if wd > cur.minW && wd < cur.maxW {
		return true
	}
	if wd < cur.minW {
		cur.setMin(r, sv, pfx, w0, b)
		cur.diffOff, cur.minW, cur.maxW = vcsdTextDiffWord(cur.minB, cur.maxB)
		return true
	}
	if wd > cur.maxW {
		cur.setMax(r, sv, pfx, w0, b)
		cur.diffOff, cur.minW, cur.maxW = vcsdTextDiffWord(cur.minB, cur.maxB)
		return true
	}
	if wd == cur.minW && cur.minW < cur.maxW {
		if vcsdTextAggCmpAtDiff(b, cur.minB, cur.diffOff) < 0 {
			cur.setMin(r, sv, pfx, w0, b)
			cur.diffOff, cur.minW, cur.maxW = vcsdTextDiffWord(cur.minB, cur.maxB)
		}
		return true
	}
	if wd == cur.maxW && cur.minW < cur.maxW {
		if vcsdTextAggCmpAtDiff(b, cur.maxB, cur.diffOff) > 0 {
			cur.setMax(r, sv, pfx, w0, b)
			cur.diffOff, cur.minW, cur.maxW = vcsdTextDiffWord(cur.minB, cur.maxB)
		}
		return true
	}
	return false
}

func (cur *vcsdTextAggCursor) updateBoth(r int, sv exprjit.StringView16, arena []byte) {
	pfx := sv.Prefix
	if pfx > cur.minPfx && pfx < cur.maxPfx {
		return
	}
	b, w0 := vcsdTextAggLoadViewW0(sv, arena, cur.rowBuf)
	if pfx < cur.minPfx {
		cur.setMin(r, sv, pfx, w0, b)
		cur.refreshDiff()
		return
	}
	if pfx > cur.maxPfx {
		cur.setMax(r, sv, pfx, w0, b)
		cur.refreshDiff()
		return
	}
	if cur.minW0 != cur.maxW0 {
		if w0 > cur.minW0 && w0 < cur.maxW0 {
			return
		}
		if w0 < cur.minW0 {
			cur.setMin(r, sv, pfx, w0, b)
			cur.diffOff = -1
		} else if w0 > cur.maxW0 {
			cur.setMax(r, sv, pfx, w0, b)
			cur.diffOff = -1
		} else if w0 == cur.minW0 {
			if colCmpBytesAtWord(b, cur.minB, 0) < 0 {
				cur.setMin(r, sv, pfx, w0, b)
				cur.diffOff = -1
			}
		} else if colCmpBytesAtWord(b, cur.maxB, 0) > 0 {
			cur.setMax(r, sv, pfx, w0, b)
			cur.diffOff = -1
		}
		return
	}
	if w0 < cur.minW0 {
		cur.setMin(r, sv, pfx, w0, b)
		cur.diffOff = -1
		return
	}
	if w0 > cur.maxW0 {
		cur.setMax(r, sv, pfx, w0, b)
		cur.diffOff = -1
		return
	}
	if cur.diffOff >= 0 && cur.updateDiffWord(r, sv, pfx, w0, b) {
		return
	}
	if colCmpBytesAtWord(b, cur.minB, 0) < 0 {
		cur.setMin(r, sv, pfx, w0, b)
		cur.refreshDiff()
	} else if colCmpBytesAtWord(b, cur.maxB, 0) > 0 {
		cur.setMax(r, sv, pfx, w0, b)
		cur.refreshDiff()
	}
}

func vcsdTextAggScanMinMax(
	views []exprjit.StringView16,
	arena []byte,
	hasNulls bool,
	nulls []uint64,
	start, end int,
	wantMin, wantMax bool,
	cur *vcsdTextAggCursor,
) {
	r := start
	if cur.minIdx < 0 {
		for ; r < end; r++ {
			if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
				continue
			}
			cur.nn++
			sv := views[r]
			b, w0 := vcsdTextAggLoadViewW0(sv, arena, cur.rowBuf)
			cur.minIdx, cur.maxIdx = int32(r), int32(r)
			cur.minPfx, cur.maxPfx = sv.Prefix, sv.Prefix
			cur.minW0, cur.maxW0 = w0, w0
			cur.minB = vcsdCopyMinMax(cur.minBuf, sv, b)
			cur.maxB = vcsdCopyMinMax(cur.maxBuf, sv, b)
			cur.diffOff = -1
			r++
			break
		}
	}
	for ; r < end; r++ {
		if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
			continue
		}
		cur.nn++
		sv := views[r]
		if wantMin && wantMax {
			cur.updateBoth(r, sv, arena)
			continue
		}
		pfx := sv.Prefix
		if wantMin {
			if pfx > cur.minPfx {
				continue
			}
			b := vcsdViewBytes(sv, arena, cur.rowBuf)
			if pfx < cur.minPfx || vcsdTextAggCmpLE(b, cur.minB, 0) < 0 {
				cur.setMin(r, sv, pfx, colLoadBE64(b, 0), b)
			}
			continue
		}
		if pfx < cur.maxPfx {
			continue
		}
		b := vcsdViewBytes(sv, arena, cur.rowBuf)
		if pfx > cur.maxPfx || vcsdTextAggCmpLE(b, cur.maxB, 0) > 0 {
			cur.setMax(r, sv, pfx, colLoadBE64(b, 0), b)
		}
	}
}

func vcsdTextAggScanFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdTextAgg
	locs := &st.locals[wIdx]
	nRows := st.nRows
	minBuf, maxBuf, rowBuf := &st.minBuf[wIdx], &st.maxBuf[wIdx], &st.rowBuf[wIdx]
	if len(st.specs) == 1 && (st.specs[0].isMin || st.specs[0].isMax) && st.workers > 1 {
		sp := st.specs[0]
		c := st.cols[0]
		var cur vcsdTextAggCursor
		cur.init(minBuf, maxBuf, rowBuf)
		for {
			start := int(st.nextChunk.Add(vcsdTextAggChunkRows) - vcsdTextAggChunkRows)
			if start >= nRows {
				break
			}
			end := min(start+vcsdTextAggChunkRows, nRows)
			vcsdTextAggScanMinMax(c.strViews, c.strArena, c.hasNulls, c.nulls, start, end, sp.isMin, sp.isMax, &cur)
		}
		locs[0] = vcsdTextAggLocal{minIdx: cur.minIdx, maxIdx: cur.maxIdx, nonNull: cur.nn}
		return
	}
	start, end := vcsdChunkBounds(nRows, st.workers, wIdx)
	for si, sp := range st.specs {
		locs[si] = vcsdTextAggLocal{minIdx: -1, maxIdx: -1}
		if start >= end {
			continue
		}
		c := st.cols[si]
		if sp.isCount && !sp.isMin && !sp.isMax {
			if !c.hasNulls {
				locs[si].nonNull = int64(end - start)
			} else {
				var cnt int64
				nulls := c.nulls
				for r := start; r < end; r++ {
					if (nulls[r>>6] & (uint64(1) << uint(r&63))) == 0 {
						cnt++
					}
				}
				locs[si].nonNull = cnt
			}
			continue
		}
		var cur vcsdTextAggCursor
		cur.init(minBuf, maxBuf, rowBuf)
		vcsdTextAggScanMinMax(c.strViews, c.strArena, c.hasNulls, c.nulls, start, end, sp.isMin, sp.isMax, &cur)
		locs[si] = vcsdTextAggLocal{minIdx: cur.minIdx, maxIdx: cur.maxIdx, nonNull: cur.nn}
	}
}

func vcsdTextAggBuildSpecs(p *plan, projCols []int, sc *fileColumnarScratch, st *colPlanVCSDTextAggState) (int, bool) {
	nPhys := 0
	for ci, pc := range p.columns {
		switch pc.agg {
		case aggMin, aggMax:
			if pc.num >= 0 || pc.value < 0 || pc.value >= len(sc.valToBatch) {
				return 0, false
			}
			slot := sc.valToBatch[pc.value]
			if slot < 0 || slot >= len(projCols) {
				return 0, false
			}
			idx, newN, ok := vcsdInternPhys(st.physBuf[:], nPhys, projCols[slot])
			if !ok {
				return 0, false
			}
			if newN > nPhys {
				st.specsBuf[idx] = vcsdTextAggColSpec{}
				nPhys = newN
			}
			if pc.agg == aggMin {
				st.specsBuf[idx].isMin = true
			} else {
				st.specsBuf[idx].isMax = true
			}
			st.outsBuf[ci] = vcsdTextAggOutSpec{colIdx: idx, kind: pc.agg}
		case aggCount:
			if pc.value < 0 {
				st.outsBuf[ci] = vcsdTextAggOutSpec{kind: aggCount, countAll: true}
				continue
			}
			if pc.value >= len(sc.valToBatch) {
				return 0, false
			}
			slot := sc.valToBatch[pc.value]
			if slot < 0 || slot >= len(projCols) {
				return 0, false
			}
			idx, newN, ok := vcsdInternPhys(st.physBuf[:], nPhys, projCols[slot])
			if !ok {
				return 0, false
			}
			if newN > nPhys {
				st.specsBuf[idx] = vcsdTextAggColSpec{}
				nPhys = newN
			}
			st.specsBuf[idx].isCount = true
			st.outsBuf[ci] = vcsdTextAggOutSpec{colIdx: idx, kind: aggCount}
		default:
			return 0, false
		}
	}
	return nPhys, nPhys > 0
}

func vcsdTextAggEmitRow(r *Result, p *plan, st *colPlanVCSDTextAggState, cached []*vcsdCachedCol, workers, n int) {
	var inlineBuf [exprjit.StringView16MaxInline]byte
	for ci := range p.columns {
		out := st.outsBuf[ci]
		if out.kind == aggCount {
			var total int64
			if out.countAll {
				total = int64(n)
			} else {
				for w := range workers {
					total += st.locals[w][out.colIdx].nonNull
				}
			}
			r.Columns[ci].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(total)}
			continue
		}
		c := cached[out.colIdx]
		isMax := out.kind == aggMax
		best := int32(-1)
		for w := range workers {
			cand := st.locals[w][out.colIdx].minIdx
			if isMax {
				cand = st.locals[w][out.colIdx].maxIdx
			}
			if cand < 0 {
				continue
			}
			if best < 0 {
				best = cand
				continue
			}
			cmpRes := vcsdStrViewCompare(c.strViews[cand], c.strViews[best], c.strArena)
			if (!isMax && cmpRes < 0) || (isMax && cmpRes > 0) {
				best = cand
			}
		}
		if best < 0 {
			r.Columns[ci].Cells[0] = nullCell()
			continue
		}
		sv := c.strViews[best]
		if sv.Len > exprjit.StringView16MaxInline {
			r.pinVCSDCol(c)
		}
		r.Columns[ci].Cells[0] = vcsdMaterializeBytesCell(r, sv, c.strArena, &inlineBuf)
	}
	r.RowCount = 1
}

func (p *plan) tryRunColumnarSingleRowTextAggVCSD(
	e *Exec,
	snaps []*durable.Snapshot,
	projCols []int,
	preds []CompressedPredicate,
	hasUnhandled bool,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if len(snaps) != 1 || len(preds) != 0 || hasUnhandled || p.where != nil || len(p.columns) == 0 || len(p.columns) > vcsdMaxGroupAggs {
		return false, nil
	}
	snap := snaps[0]
	if snap == nil {
		return false, nil
	}
	rows := snap.Len()
	if rows < vcsdColPlanMinRow || rows > vcsdStrViewCacheMaxRows {
		return false, nil
	}
	if p.hasLimit && p.limit == 0 {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
		e.finishFileColumnarStats(stats, 1, len(projCols), 0, 0, 0)
		return true, nil
	}

	cp := &sc.colPlan
	st := &cp.vcsdTextAgg
	nPhys, ok := vcsdTextAggBuildSpecs(p, projCols, sc, st)
	if !ok {
		return false, nil
	}
	cached := st.colsBuf[:nPhys]
	batches, peakRows, hit := lookupVCSDStrColsN(snap, st.physBuf[:nPhys], cached)
	if !hit {
		clear(cached)
		return false, nil
	}
	defer func() {
		releaseVCSDCols(cached)
		clear(cached)
	}()

	n := int(rows)
	for si, sp := range st.specsBuf[:nPhys] {
		if (sp.isMin || sp.isMax) && (cached[si].colType != columnbatch.TypeBytes || len(cached[si].strViews) != n) {
			return false, nil
		}
	}

	workers := vcsdParWorkerCount(n, stats.Workers)
	st.cols = cached
	st.specs = st.specsBuf[:nPhys]
	st.workers = workers
	st.nRows = n
	st.nextChunk.Store(0)
	cp.runParallel(workers, vcsdTextAggScanFn)
	st.cols = nil
	st.specs = nil

	r := &e.Result
	if err := r.prepare(p, 1); err != nil {
		return true, err
	}
	vcsdTextAggEmitRow(r, p, st, cached, workers, n)
	e.finishFileColumnarStats(stats, workers, len(projCols), uint64(n), batches, peakRows)
	return true, nil
}
