package query

import (
	"cmp"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

// 16-core GROUP BY bytes (dense nullable low-card + 2-pass high-card).

type vcsdGroupAggSpec struct {
	kind   aggKind
	colIdx int // index in cached slice; -1 for COUNT(*)
	typ    columnbatch.ColType
	scale  int8
}

type vcsdGroupSlot struct {
	print    uint32
	rowPlus1 uint32
	count    uint64
}

type vcsdDenseGroupWorker struct {
	counts  [vcsdMaxGroupAggs][]uint64
	i64Vals [vcsdMaxGroupAggs][]int64
	f64Vals [vcsdMaxGroupAggs][]float64
	pres    []uint64
}

func (w *vcsdDenseGroupWorker) ensure(buckets, nAggs int, needPres bool) {
	for ai := range nAggs {
		w.counts[ai] = vcsdEnsureSlice(w.counts[ai], buckets, true)
		w.i64Vals[ai] = vcsdEnsureSlice(w.i64Vals[ai], buckets, true)
		w.f64Vals[ai] = vcsdEnsureSlice(w.f64Vals[ai], buckets, true)
	}
	if needPres {
		w.pres = vcsdEnsureSlice(w.pres, buckets, true)
	}
}

type colPlanVCSDGroupState struct {
	physBuf       [vcsdMaxGroupAggs]int
	colsBuf       [vcsdMaxGroupAggs]*vcsdCachedCol
	aggsBuf       [vcsdMaxGroupAggs]vcsdGroupAggSpec
	colAggSlotBuf [vcsdMaxGroupAggs]int
	gCol          *vcsdCachedCol
	cols          []*vcsdCachedCol
	aggs          []vcsdGroupAggSpec
	workers       int
	nRows         int
	hasNulls      bool

	codes    []int32
	views    []exprjit.StringView16
	buckets  int
	codeOff  int
	needPres bool
	fastCS   bool // specialized COUNT(*) + non-null SUM(int64/decimal)
	fastCA   int
	fastSA   int
	denseWk  [colPlanMaxParts]vcsdDenseGroupWorker
	orderBuf []int32

	numParts     int
	partShift    uint
	partMask     uint32
	partRows     []uint32
	partPrints   []uint32
	hist         [colPlanMaxParts][vcsdMaxParts]uint32
	nullCnt      [colPlanMaxParts]uint64
	partStart    [vcsdMaxParts + 1]uint32
	partOff      [colPlanMaxParts][vcsdMaxParts]uint32
	slots        [vcsdMaxParts][]vcsdGroupSlot
	slotAgg      [vcsdMaxParts][vcsdMaxGroupAggs][]int64
	slotAggCnt   [vcsdMaxParts][vcsdMaxGroupAggs][]uint64
	outRows      [vcsdMaxParts][]uint32
	outCnts      [vcsdMaxParts][]uint64
	outAggVals   [vcsdMaxParts][vcsdMaxGroupAggs][]int64
	outAggCnts   [vcsdMaxParts][vcsdMaxGroupAggs][]uint64
	partRowOff   [vcsdMaxParts]int
	partInlOff   [vcsdMaxParts]int
	partInlBytes [vcsdMaxParts]int
	nullAggVal   [vcsdMaxGroupAggs]int64
	nullAggCnt   [vcsdMaxGroupAggs]uint64
	hasAgg       bool
	emitRes      *Result
	emitCols     []planColumn
	emitAggSlot  [vcsdMaxGroupAggs]int
	emitDstInl   []byte
}

func (st *colPlanVCSDGroupState) clearRefs() {
	st.gCol = nil
	st.cols = nil
	st.aggs = nil
	st.codes = nil
	st.views = nil
	st.emitRes = nil
	st.emitCols = nil
	st.emitDstInl = nil
}

func vcsdDenseAccumSlice[T int64 | float64](
	kind aggKind, codes []int32, codeOff, start, end int,
	hasNulls bool, nulls []uint64, src, dst []T, cnt []uint64,
) {
	switch kind {
	case aggSum:
		for r := start; r < end; r++ {
			if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
				continue
			}
			b := int(codes[r]) + codeOff
			cnt[b]++
			dst[b] += src[r]
		}
	case aggMin:
		for r := start; r < end; r++ {
			if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
				continue
			}
			b := int(codes[r]) + codeOff
			v := src[r]
			if cnt[b] == 0 || v < dst[b] {
				dst[b] = v
			}
			cnt[b]++
		}
	case aggMax:
		for r := start; r < end; r++ {
			if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
				continue
			}
			b := int(codes[r]) + codeOff
			v := src[r]
			if cnt[b] == 0 || v > dst[b] {
				dst[b] = v
			}
			cnt[b]++
		}
	}
}

func vcsdDenseMergeSlice[T int64 | float64](kind aggKind, buckets int, mc, scnt []uint64, mv, sv []T) {
	switch kind {
	case aggSum:
		for b := range buckets {
			mc[b] += scnt[b]
			mv[b] += sv[b]
		}
	case aggMin:
		for b := range buckets {
			if scnt[b] > 0 && (mc[b] == 0 || sv[b] < mv[b]) {
				mv[b] = sv[b]
			}
			mc[b] += scnt[b]
		}
	case aggMax:
		for b := range buckets {
			if scnt[b] > 0 && (mc[b] == 0 || sv[b] > mv[b]) {
				mv[b] = sv[b]
			}
			mc[b] += scnt[b]
		}
	}
}

func vcsdDenseGroupFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdGroup
	start, end := vcsdChunkBounds(st.nRows, st.workers, wIdx)
	if start >= end {
		return
	}
	wk := &st.denseWk[wIdx]
	codes, codeOff := st.codes, st.codeOff
	if st.fastCS {
		cnt := wk.counts[st.fastCA]
		sum := wk.i64Vals[st.fastSA]
		vals := st.cols[st.aggs[st.fastSA].colIdx].vals
		for r := start; r < end; r++ {
			b := int(codes[r]) + codeOff
			cnt[b]++
			sum[b] += vals[r]
		}
		copy(wk.counts[st.fastSA], cnt)
		return
	}
	if st.needPres {
		pres := wk.pres
		for r := start; r < end; r++ {
			pres[int(codes[r])+codeOff]++
		}
	}
	for ai, sp := range st.aggs {
		cnt := wk.counts[ai]
		if sp.kind == aggCount && sp.colIdx < 0 {
			for r := start; r < end; r++ {
				cnt[int(codes[r])+codeOff]++
			}
			continue
		}
		c := st.cols[sp.colIdx]
		if sp.kind == aggCount {
			for r := start; r < end; r++ {
				if c.hasNulls && (c.nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
					continue
				}
				cnt[int(codes[r])+codeOff]++
			}
			continue
		}
		if sp.typ == columnbatch.TypeFloat64 {
			vcsdDenseAccumSlice(sp.kind, codes, codeOff, start, end, c.hasNulls, c.nulls, c.f64, wk.f64Vals[ai], cnt)
		} else {
			vcsdDenseAccumSlice(sp.kind, codes, codeOff, start, end, c.hasNulls, c.nulls, c.vals, wk.i64Vals[ai], cnt)
		}
	}
}

func (p *plan) runVCSDDenseNullableGroup(
	e *Exec, sc *fileColumnarScratch, gCol *vcsdCachedCol,
	codes []int32, views []exprjit.StringView16, hasNulls bool,
	cached []*vcsdCachedCol, aggs []vcsdGroupAggSpec, colAggSlot []int,
	presenceSlot int, anyAggNulls bool,
	stats ExecStats, batches uint64, peakRows, projLen int,
) (bool, error) {
	n, nAggs := len(codes), len(aggs)
	codeOff, buckets := 0, len(views)
	if hasNulls {
		codeOff, buckets = 1, buckets+1
	}
	if buckets == 0 {
		return false, nil
	}
	workers := vcsdParWorkerCount(n, stats.Workers)
	cp := &sc.colPlan
	st := &cp.vcsdGroup
	st.gCol, st.cols, st.aggs = gCol, cached, aggs
	st.codes, st.views, st.hasNulls = codes, views, hasNulls
	st.codeOff, st.buckets, st.workers, st.nRows = codeOff, buckets, workers, n
	st.needPres = presenceSlot < 0 && anyAggNulls
	st.fastCS = false
	if !st.needPres && nAggs == 2 {
		ca, sa := -1, -1
		for ai, sp := range aggs {
			if sp.kind == aggCount && sp.colIdx < 0 {
				ca = ai
			} else if sp.kind == aggSum && (sp.typ == columnbatch.TypeInt64 || sp.typ == columnbatch.TypeDecimal) && !cached[sp.colIdx].hasNulls {
				sa = ai
			}
		}
		if ca >= 0 && sa >= 0 {
			st.fastCS, st.fastCA, st.fastSA = true, ca, sa
		}
	}
	for w := range workers {
		st.denseWk[w].ensure(buckets, nAggs, st.needPres)
	}
	cp.runParallel(workers, vcsdDenseGroupFn)
	st.clearRefs()

	m := mergeVCSDDenseGroupWorkers(st, workers, buckets, aggs)
	order := collectVCSDDenseBuckets(st, m, buckets, presenceSlot, nAggs)
	return p.emitVCSDDenseNullableGroup(e, m, gCol, views, hasNulls, codeOff, aggs, colAggSlot, order, workers, n, stats, batches, peakRows, projLen)
}

func mergeVCSDDenseGroupWorkers(st *colPlanVCSDGroupState, workers, buckets int, aggs []vcsdGroupAggSpec) *vcsdDenseGroupWorker {
	m := &st.denseWk[0]
	for w := 1; w < workers; w++ {
		src := &st.denseWk[w]
		if st.needPres {
			for b := range buckets {
				m.pres[b] += src.pres[b]
			}
		}
		for ai, sp := range aggs {
			mc, scnt := m.counts[ai], src.counts[ai]
			if sp.kind == aggCount {
				for b := range buckets {
					mc[b] += scnt[b]
				}
			} else if sp.typ == columnbatch.TypeFloat64 {
				vcsdDenseMergeSlice(sp.kind, buckets, mc, scnt, m.f64Vals[ai], src.f64Vals[ai])
			} else {
				vcsdDenseMergeSlice(sp.kind, buckets, mc, scnt, m.i64Vals[ai], src.i64Vals[ai])
			}
		}
	}
	return m
}

func collectVCSDDenseBuckets(st *colPlanVCSDGroupState, m *vcsdDenseGroupWorker, buckets, presenceSlot, nAggs int) []int32 {
	order := st.orderBuf[:0]
	for b := range buckets {
		var present bool
		if presenceSlot >= 0 {
			present = m.counts[presenceSlot][b] > 0
		} else if st.needPres {
			present = m.pres[b] > 0
		} else {
			for ai := range nAggs {
				if m.counts[ai][b] > 0 {
					present = true
					break
				}
			}
		}
		if present {
			order = append(order, int32(b))
		}
	}
	st.orderBuf = order
	return order
}

func vcsdDenseFloatOverflow(m *vcsdDenseGroupWorker, aggs []vcsdGroupAggSpec, order []int32, cnt int) bool {
	for ai, sp := range aggs {
		if sp.kind != aggSum || sp.typ != columnbatch.TypeFloat64 {
			continue
		}
		for i := range cnt {
			b := order[i]
			if m.counts[ai][b] > 0 && math.IsInf(m.f64Vals[ai][b], 0) {
				return true
			}
		}
	}
	return false
}

func vcsdDenseSortOrder(
	p *plan, m *vcsdDenseGroupWorker, gCol *vcsdCachedCol,
	views []exprjit.StringView16, hasNulls bool, codeOff int,
	aggs []vcsdGroupAggSpec, colAggSlot []int, order []int32,
) (start, outRows int, ok bool) {
	cmpKey := func(a, b int32, dir Direction) int {
		aNull, bNull := hasNulls && a == 0, hasNulls && b == 0
		if aNull || bNull {
			return compareOrderedNulls(aNull, bNull, dir)
		}
		return applyOrderDir(vcsdStrViewCompare(views[int(a)-codeOff], views[int(b)-codeOff], gCol.strArena), dir)
	}
	if len(p.groupPostOrder) > 0 {
		if vcsdDenseFloatOverflow(m, aggs, order, len(order)) {
			return 0, 0, false
		}
		cmpPost := func(a, b int32) int {
			for _, ord := range p.groupPostOrder {
				pc := p.columns[ord.colIdx]
				var c int
				if pc.agg == aggNone {
					c = cmpKey(a, b, ord.dir)
				} else {
					ai := colAggSlot[ord.colIdx]
					sp := aggs[ai]
					var va, vb int64
					if sp.kind != aggCount {
						if sp.typ == columnbatch.TypeFloat64 {
							va = int64(math.Float64bits(m.f64Vals[ai][a]))
							vb = int64(math.Float64bits(m.f64Vals[ai][b]))
						} else {
							va, vb = m.i64Vals[ai][a], m.i64Vals[ai][b]
						}
					}
					c = compareVCSDGroupPostAgg(sp.kind, sp.typ, m.counts[ai][a], m.counts[ai][b], va, vb, ord.dir)
				}
				if c != 0 {
					return c
				}
			}
			return cmp.Compare(a, b)
		}
		if p.groupPostHasLimit && p.groupPostOffset <= columnarMaxTopNLimit && p.groupPostLimit <= columnarMaxTopNLimit-p.groupPostOffset {
			if k := p.groupPostOffset + p.groupPostLimit; k > 0 && k < len(order) {
				order = topNFunc(order, k, cmpPost)
			}
		}
		if len(order) > 1 {
			slices.SortFunc(order, cmpPost)
		}
		start = min(p.groupPostOffset, len(order))
		end := len(order)
		if p.groupPostHasLimit && p.groupPostLimit < end-start {
			end = start + p.groupPostLimit
		}
		return start, end - start, true
	}
	if len(p.order) > 0 && len(order) > 1 {
		slices.SortFunc(order, func(a, b int32) int {
			for _, o := range p.order {
				if c := cmpKey(a, b, o.dir); c != 0 {
					return c
				}
			}
			return cmp.Compare(a, b)
		})
	}
	outRows = len(order)
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	if vcsdDenseFloatOverflow(m, aggs, order, outRows) {
		return 0, 0, false
	}
	return 0, outRows, true
}

func (p *plan) emitVCSDDenseNullableGroup(
	e *Exec, m *vcsdDenseGroupWorker, gCol *vcsdCachedCol,
	views []exprjit.StringView16, hasNulls bool, codeOff int,
	aggs []vcsdGroupAggSpec, colAggSlot []int, order []int32,
	workers, n int, stats ExecStats, batches uint64, peakRows, projLen int,
) (bool, error) {
	postOrdered := len(p.groupPostOrder) > 0
	start, outRows, ok := vcsdDenseSortOrder(p, m, gCol, views, hasNulls, codeOff, aggs, colAggSlot, order)
	if !ok {
		return false, nil
	}
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return true, err
	}
	if postOrdered {
		r.applyGroupPostHeaders(p.groupPostHeaders)
	}
	pinned := false
	var inlineBuf [exprjit.StringView16MaxInline]byte
	for ci, pc := range p.columns {
		cells := r.Columns[ci].Cells
		if pc.agg == aggNone {
			for row := range outRows {
				b := order[start+row]
				if hasNulls && b == 0 {
					cells[row] = nullCell()
					continue
				}
				sv := views[int(b)-codeOff]
				if sv.Len > exprjit.StringView16MaxInline && !pinned {
					r.pinVCSDCol(gCol)
					pinned = true
				}
				cells[row] = vcsdMaterializeBytesCell(r, sv, gCol.strArena, &inlineBuf)
			}
			continue
		}
		ai := colAggSlot[ci]
		sp := aggs[ai]
		counts := m.counts[ai]
		switch {
		case sp.kind == aggCount:
			for row := range outRows {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: counts[order[start+row]]}
			}
		case sp.typ == columnbatch.TypeFloat64:
			fv := m.f64Vals[ai]
			for row := range outRows {
				b := order[start+row]
				if counts[b] == 0 {
					cells[row] = nullCell()
				} else {
					cells[row] = Cell{kind: TypeNumber, word: math.Float64bits(fv[b])}
				}
			}
		case sp.typ == columnbatch.TypeDecimal:
			iv := m.i64Vals[ai]
			for row := range outRows {
				b := order[start+row]
				if counts[b] == 0 {
					cells[row] = nullCell()
				} else {
					cells[row] = columnarDecimalCell(iv[b], sp.scale, r)
				}
			}
		default:
			iv := m.i64Vals[ai]
			for row := range outRows {
				b := order[start+row]
				if counts[b] == 0 {
					cells[row] = nullCell()
				} else {
					cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(iv[b])}
				}
			}
		}
	}
	r.RowCount = outRows
	if postOrdered {
		e.Workspace.setColumnarGroupOrdered(p)
	}
	e.finishFileColumnarStats(stats, workers, projLen, uint64(n), batches, peakRows)
	return true, nil
}

func vcsdGroupHistFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdGroup
	c := st.gCol
	start, end := vcsdChunkBounds(st.nRows, st.workers, wIdx)
	st.nullCnt[wIdx] = vcsdHashHist(c.strPrints, c.hasNulls, c.nulls, start, end, st.numParts, st.partShift, st.partMask, &st.hist[wIdx])
}

func vcsdGroupScatterFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdGroup
	c := st.gCol
	start, end := vcsdChunkBounds(st.nRows, st.workers, wIdx)
	localOff := st.partOff[wIdx]
	vcsdHashScatter(c.strPrints, c.hasNulls, c.nulls, start, end, st.partShift, st.partMask, &localOff, st.partRows, st.partPrints)
}

func vcsdGroupInsertSlot(
	slots []vcsdGroupSlot, views []exprjit.StringView16, arena []byte,
	mask, h, r uint32, outRows []uint32, inlBytes int,
) (uint32, []uint32, int) {
	idx := h & mask
	for {
		sl := &slots[idx]
		if sl.rowPlus1 == 0 {
			sl.print = h
			sl.rowPlus1 = r + 1
			sl.count = 1
			outRows = append(outRows, idx)
			if l := views[r].Len; l <= exprjit.StringView16MaxInline {
				inlBytes += int(l)
			}
			return idx, outRows, inlBytes
		}
		if sl.print == h && vcsdStrViewEqualViews(views[r], views[sl.rowPlus1-1], arena) {
			sl.count++
			return idx, outRows, inlBytes
		}
		idx = (idx + 1) & mask
	}
}

func vcsdUpdateIntAgg(kind aggKind, val *int64, cnt *uint64, v int64) {
	cPrev := *cnt
	switch kind {
	case aggSum:
		*val += v
	case aggMin:
		if cPrev == 0 || v < *val {
			*val = v
		}
	case aggMax:
		if cPrev == 0 || v > *val {
			*val = v
		}
	}
	*cnt = cPrev + 1
}

func vcsdGroupBuildPartFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdGroup
	views, arena := st.gCol.strViews, st.gCol.strArena
	partRows, partPrints := st.partRows, st.partPrints
	nAggs, hasAgg := len(st.aggs), st.hasAgg
	for p := wIdx; p < st.numParts; p += st.workers {
		lo, hi := st.partStart[p], st.partStart[p+1]
		cnt := int(hi - lo)
		if cnt == 0 {
			st.outRows[p], st.outCnts[p], st.partInlBytes[p] = st.outRows[p][:0], st.outCnts[p][:0], 0
			continue
		}
		tblCap := colNextPow2(max(cnt*2, 64))
		slots := vcsdEnsureSlice(st.slots[p], tblCap, true)
		st.slots[p] = slots
		if hasAgg {
			for ai, sp := range st.aggs {
				if sp.kind != aggCount {
					st.slotAgg[p][ai] = vcsdEnsureSlice(st.slotAgg[p][ai], tblCap, true)
					st.slotAggCnt[p][ai] = vcsdEnsureSlice(st.slotAggCnt[p][ai], tblCap, true)
				}
			}
		}
		mask := uint32(tblCap - 1)
		rows, prints := partRows[lo:hi], partPrints[lo:hi]
		outRows := st.outRows[p][:0]
		inlBytes := 0
		for i, h := range prints {
			r := rows[i]
			var idx uint32
			idx, outRows, inlBytes = vcsdGroupInsertSlot(slots, views, arena, mask, h, r, outRows, inlBytes)
			if !hasAgg {
				continue
			}
			ri := int(r)
			for ai, sp := range st.aggs {
				if sp.kind == aggCount {
					continue
				}
				ac := st.cols[sp.colIdx]
				if !vcsdIsNullAt(ac, ri) {
					vcsdUpdateIntAgg(sp.kind, &st.slotAgg[p][ai][idx], &st.slotAggCnt[p][ai][idx], ac.vals[ri])
				}
			}
		}
		nGroups := len(outRows)
		outCnts := vcsdEnsureSlice(st.outCnts[p], nGroups, false)
		if hasAgg {
			for ai := range nAggs {
				if st.aggs[ai].kind != aggCount {
					st.outAggVals[p][ai] = vcsdEnsureSlice(st.outAggVals[p][ai], nGroups, false)
					st.outAggCnts[p][ai] = vcsdEnsureSlice(st.outAggCnts[p][ai], nGroups, false)
				}
			}
		}
		for j, sIdx := range outRows {
			sl := slots[sIdx]
			outRows[j], outCnts[j] = sl.rowPlus1-1, sl.count
			if !hasAgg {
				continue
			}
			for ai, sp := range st.aggs {
				if sp.kind != aggCount {
					st.outAggVals[p][ai][j] = st.slotAgg[p][ai][sIdx]
					st.outAggCnts[p][ai][j] = st.slotAggCnt[p][ai][sIdx]
				}
			}
		}
		st.outRows[p], st.outCnts[p], st.partInlBytes[p] = outRows, outCnts, inlBytes
	}
}

func vcsdGroupEmitFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdGroup
	r := st.emitRes
	views, arena, dstInl := st.gCol.strViews, st.gCol.strArena, st.emitDstInl
	var inlineBuf [exprjit.StringView16MaxInline]byte
	for p := wIdx; p < st.numParts; p += st.workers {
		outRows := st.outRows[p]
		n := len(outRows)
		if n == 0 {
			continue
		}
		rowBase := st.partRowOff[p]
		outCnts := st.outCnts[p]
		for ci, pc := range st.emitCols {
			cells := r.Columns[ci].Cells[rowBase : rowBase+n]
			if pc.agg == aggNone {
				inlAt := st.partInlOff[p]
				for j, row := range outRows {
					cells[j], inlAt = vcsdCopyEmitBytesCell(views[row], arena, dstInl, inlAt, &inlineBuf)
				}
				continue
			}
			ai := st.emitAggSlot[ci]
			sp := st.aggs[ai]
			if sp.kind == aggCount {
				for j, cnt := range outCnts {
					cells[j] = Cell{kind: TypeNumber, flag: cellInteger, word: cnt}
				}
				continue
			}
			av, ac := st.outAggVals[p][ai], st.outAggCnts[p][ai]
			for j := range n {
				if ac[j] == 0 {
					cells[j] = nullCell()
				} else {
					cells[j] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(av[j])}
				}
			}
		}
	}
}

func vcsdGroupComputeNullAggs(st *colPlanVCSDGroupState, gCol *vcsdCachedCol, cached []*vcsdCachedCol, aggs []vcsdGroupAggSpec, n int) {
	for ai := range len(aggs) {
		st.nullAggVal[ai], st.nullAggCnt[ai] = 0, 0
	}
	nulls := gCol.nulls
	for ri := range n {
		if (nulls[ri>>6] & (uint64(1) << uint(ri&63))) == 0 {
			continue
		}
		for ai, sp := range aggs {
			if sp.kind == aggCount {
				continue
			}
			ac := cached[sp.colIdx]
			if !vcsdIsNullAt(ac, ri) {
				vcsdUpdateIntAgg(sp.kind, &st.nullAggVal[ai], &st.nullAggCnt[ai], ac.vals[ri])
			}
		}
	}
}

func (p *plan) runVCSDHighCardGroup(
	e *Exec, sc *fileColumnarScratch, gCol *vcsdCachedCol,
	cached []*vcsdCachedCol, aggs []vcsdGroupAggSpec, colAggSlot []int,
	stats ExecStats, batches uint64, peakRows, projLen int,
) (bool, error) {
	if len(p.groupPostOrder) != 0 || len(p.order) != 0 || p.hasLimit {
		return false, nil
	}
	n := len(gCol.strViews)
	if len(gCol.strPrints) != n {
		return false, nil
	}
	hasAgg := false
	for _, sp := range aggs {
		switch sp.kind {
		case aggCount:
			if sp.colIdx >= 0 {
				return false, nil
			}
		case aggSum, aggMin, aggMax:
			if sp.typ != columnbatch.TypeInt64 {
				return false, nil
			}
			hasAgg = true
		default:
			return false, nil
		}
	}

	workers := vcsdParWorkerCount(n, stats.Workers)
	numParts := vcsdPartCount(n, workers)
	cp := &sc.colPlan
	st := &cp.vcsdGroup
	st.gCol, st.cols, st.aggs = gCol, cached, aggs
	st.workers, st.nRows, st.numParts = workers, n, numParts
	st.partShift = uint(32 - bits.TrailingZeros(uint(numParts)))
	st.partMask = uint32(numParts - 1)
	st.hasAgg = hasAgg
	defer st.clearRefs()

	cp.runParallel(workers, vcsdGroupHistFn)
	var totalNulls uint64
	for w := range workers {
		totalNulls += st.nullCnt[w]
	}
	totalNonNull := vcsdPrefixPartitions(&st.hist, &st.partStart, &st.partOff, numParts, workers)
	if totalNonNull > 0 {
		need := int(totalNonNull)
		st.partRows = vcsdEnsureSlice(st.partRows, need, false)
		st.partPrints = vcsdEnsureSlice(st.partPrints, need, false)
		cp.runParallel(workers, vcsdGroupScatterFn)
		cp.runParallel(workers, vcsdGroupBuildPartFn)
	} else {
		for pt := range numParts {
			st.outRows[pt], st.outCnts[pt], st.partInlBytes[pt] = st.outRows[pt][:0], st.outCnts[pt][:0], 0
		}
	}
	if totalNulls > 0 && hasAgg {
		vcsdGroupComputeNullAggs(st, gCol, cached, aggs, n)
	}

	totalGroups, totalInline := 0, 0
	if totalNulls > 0 {
		totalGroups = 1
	}
	for pt := range numParts {
		st.partRowOff[pt], st.partInlOff[pt] = totalGroups, totalInline
		totalGroups += len(st.outRows[pt])
		totalInline += st.partInlBytes[pt]
	}
	r := &e.Result
	if err := r.prepare(p, totalGroups); err != nil {
		return true, err
	}
	if totalGroups > 0 {
		r.pinVCSDCol(gCol)
		if totalInline > 0 {
			r.fileData.resetExact(totalInline)
			st.emitDstInl = r.fileData.alloc(totalInline)
		} else {
			st.emitDstInl = nil
		}
		if totalNulls > 0 {
			for ci, pc := range p.columns {
				if pc.agg == aggNone {
					r.Columns[ci].Cells[0] = nullCell()
					continue
				}
				ai := colAggSlot[ci]
				if aggs[ai].kind == aggCount {
					r.Columns[ci].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: totalNulls}
				} else if st.nullAggCnt[ai] == 0 {
					r.Columns[ci].Cells[0] = nullCell()
				} else {
					r.Columns[ci].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(st.nullAggVal[ai])}
				}
			}
		}
		st.emitRes, st.emitCols = r, p.columns
		copy(st.emitAggSlot[:len(p.columns)], colAggSlot)
		cp.runParallel(workers, vcsdGroupEmitFn)
	}
	r.RowCount = totalGroups
	e.finishFileColumnarStats(stats, workers, projLen, uint64(n), batches, peakRows)
	return true, nil
}

func vcsdGroupBuildSpecs(p *plan, projCols []int, sc *fileColumnarScratch, st *colPlanVCSDGroupState) (nPhys, nAggs, presenceSlot int, ok bool) {
	nPhys, nAggs, presenceSlot = 1, 0, -1
	for ci, pc := range p.columns {
		st.colAggSlotBuf[ci] = -1
		switch pc.agg {
		case aggNone:
			if pc.slot != 0 {
				return 0, 0, -1, false
			}
		case aggCount:
			if pc.value < 0 {
				if presenceSlot < 0 {
					presenceSlot = nAggs
				}
				st.aggsBuf[nAggs] = vcsdGroupAggSpec{kind: aggCount, colIdx: -1}
				st.colAggSlotBuf[ci] = nAggs
				nAggs++
				continue
			}
			if pc.value >= len(sc.valToBatch) {
				return 0, 0, -1, false
			}
			vSlot := sc.valToBatch[pc.value]
			if vSlot < 0 || vSlot >= len(projCols) {
				return 0, 0, -1, false
			}
			idx, newN, okI := vcsdInternPhys(st.physBuf[:], nPhys, projCols[vSlot])
			if !okI {
				return 0, 0, -1, false
			}
			nPhys = newN
			st.aggsBuf[nAggs] = vcsdGroupAggSpec{kind: aggCount, colIdx: idx}
			st.colAggSlotBuf[ci] = nAggs
			nAggs++
		case aggSum, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(sc.numToBatch) {
				return 0, 0, -1, false
			}
			vSlot := sc.numToBatch[pc.num]
			if vSlot < 0 || vSlot >= len(projCols) {
				return 0, 0, -1, false
			}
			idx, newN, okI := vcsdInternPhys(st.physBuf[:], nPhys, projCols[vSlot])
			if !okI {
				return 0, 0, -1, false
			}
			nPhys = newN
			st.aggsBuf[nAggs] = vcsdGroupAggSpec{kind: pc.agg, colIdx: idx}
			st.colAggSlotBuf[ci] = nAggs
			nAggs++
		default:
			return 0, 0, -1, false
		}
	}
	return nPhys, nAggs, presenceSlot, nAggs > 0
}

func vcsdGroupIsBytesCol(snapshot *durable.Snapshot, phys int, sc *fileColumnarScratch) bool {
	typ, known, bad := vcsdPeekCachedColType(snapshot, phys, vcsdStrViewCacheMaxRows)
	if bad {
		return false
	}
	if known {
		return typ == columnbatch.TypeBytes
	}
	isBytes := false
	physOne := [1]int{phys}
	_ = snapshot.ScanColumnarInto(physOne[:], &sc.batch, func(b *columnbatch.Batch) error {
		if b.Rows == 0 {
			return nil
		}
		isBytes = len(b.Cols) > 0 && b.Cols[0].Type == columnbatch.TypeBytes
		return errStopColumnarScan
	})
	return isBytes
}

func vcsdGroupValidateAggs(cached []*vcsdCachedCol, aggs []vcsdGroupAggSpec) (anyNulls, ok bool) {
	for ai := range aggs {
		idx := aggs[ai].colIdx
		if idx < 0 {
			continue
		}
		c := cached[idx]
		aggs[ai].typ, aggs[ai].scale = c.colType, c.scale
		if c.hasNulls {
			anyNulls = true
		}
		switch aggs[ai].kind {
		case aggSum:
			switch c.colType {
			case columnbatch.TypeInt64, columnbatch.TypeDecimal:
				if !c.safeSum {
					return false, false
				}
			case columnbatch.TypeFloat64:
				if c.hasNaN || c.hasInf {
					return false, false
				}
			default:
				return false, false
			}
		case aggMin, aggMax:
			switch c.colType {
			case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			case columnbatch.TypeFloat64:
				if c.hasNaN || c.hasInf {
					return false, false
				}
			default:
				return false, false
			}
		}
	}
	return anyNulls, true
}

func (p *plan) tryRunColumnarGroupByBytesVCSD(
	e *Exec, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, stats ExecStats,
) (bool, error) {
	if len(p.groupCols) != 1 || p.where != nil || len(p.groupOrders) != 0 || len(p.columns) == 0 || len(p.columns) > vcsdMaxGroupAggs {
		return false, nil
	}
	rows := snapshot.Len()
	if rows < vcsdColPlanMinRow || rows > vcsdStrViewCacheMaxRows {
		return false, nil
	}
	gVP := p.groupCols[0]
	if gVP < 0 || gVP >= len(sc.valToBatch) {
		return false, nil
	}
	gSlot := sc.valToBatch[gVP]
	if gSlot < 0 || gSlot >= len(projCols) {
		return false, nil
	}
	st := &sc.colPlan.vcsdGroup
	st.physBuf[0] = projCols[gSlot]
	nPhys, nAggs, presenceSlot, ok := vcsdGroupBuildSpecs(p, projCols, sc, st)
	if !ok {
		return false, nil
	}
	// Never shadow numeric-only GROUP BY > vcsdCacheMaxRows (e.g., compressed-JIT FOR/ALP).
	if rows > vcsdCacheMaxRows && !vcsdGroupIsBytesCol(snapshot, st.physBuf[0], sc) {
		return false, nil
	}
	cached := st.colsBuf[:nPhys]
	batches, peakRows, hit := lookupVCSDStrColsN(snapshot, st.physBuf[:nPhys], cached)
	if !hit {
		clear(cached)
		return false, nil
	}
	defer func() {
		releaseVCSDCols(cached)
		clear(cached)
	}()
	gCol := cached[0]
	if gCol.colType != columnbatch.TypeBytes || len(gCol.strViews) != int(rows) {
		return false, nil
	}
	if sc.sidecarAt(st.physBuf[0]) == ColumnarSidecarUUID && !gCol.hasNulls && len(p.groupPostOrder) == 0 {
		return false, nil
	}
	aggs := st.aggsBuf[:nAggs]
	anyAggNulls, valid := vcsdGroupValidateAggs(cached, aggs)
	if !valid {
		return false, nil
	}
	if codes, views, hasNulls, okDict := gCol.ensureNullableGroupDict(); okDict && len(views) <= vcsdDenseGroupCap {
		return p.runVCSDDenseNullableGroup(e, sc, gCol, codes, views, hasNulls, cached, aggs, st.colAggSlotBuf[:len(p.columns)], presenceSlot, anyAggNulls, stats, batches, peakRows, len(projCols))
	}
	return p.runVCSDHighCardGroup(e, sc, gCol, cached, aggs, st.colAggSlotBuf[:len(p.columns)], stats, batches, peakRows, len(projCols))
}
