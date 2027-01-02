package driver

import (
	"context"
	"math"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibekit/pgv3enc"
)

func (gp *durableGroupByPlan) fillTruncKey(g int, cc *directColumnarCache, in *exprjit.EvalInput) bool {
	unit := gp.grpTruncUnit[g]
	if unit <= 0 {
		return true
	}
	col := cc.cols[gp.grpCols[g]]
	if !col.ensureTemporal(cc.colKind(gp.grpCols[g]), cc.rows) || col.tsKind == typedDate {
		return false
	}
	if gp.grpTruncGen[g] != cc.gen || gp.grpTruncRows[g] != cc.rows {
		if cap(gp.grpTruncBuf[g]) < cc.rows {
			gp.grpTruncBuf[g] = make([]int64, cc.rows)
		}
		dst := gp.grpTruncBuf[g][:cc.rows]
		src := col.tsMicros[:cc.rows]
		isWeek := gp.grpTruncWeek[g]
		for i, ts := range src {
			v, ok := floorTruncMicros(ts, unit, isWeek)
			if !ok {
				return false
			}
			dst[i] = v
		}
		gp.grpTruncBuf[g] = dst
		gp.grpTruncGen[g] = cc.gen
		gp.grpTruncRows[g] = cc.rows
	}
	exprCol := gp.grpExprCol0
	if g == 1 {
		exprCol = gp.grpExprCol1
	}
	in.Cols[exprCol] = gp.grpTruncBuf[g][:cc.rows]
	return true
}

func (gp *durableGroupByPlan) ensureDenseProg(hi int64) bool {
	need := 64
	for need <= int(hi) && need < durableDenseMaxGroups {
		need <<= 1
	}
	if int(hi) >= need || need > durableDenseMaxGroups {
		return false
	}
	if gp.denseProg.active() && gp.denseMaxGrp >= need {
		return true
	}
	var dp durableExprProg
	if !dp.init(exprjit.Program{
		Nodes: gp.nodes, NumCols: gp.numExprCols,
		FilterNode: gp.filtNode, ValueNode: -1,
		GroupCol: gp.grpExprCol0, GroupCol2: -1, MaxGroups: need,
		Sink: exprjit.SinkGroupMultiAgg, FloatMode: exprjit.FloatStrict,
		Aggs: gp.jitAggs,
	}) {
		return false
	}
	gp.denseProg, gp.denseMaxGrp = dp, need
	return true
}

func (gp *durableGroupByPlan) runDense(cc *directColumnarCache, in *exprjit.EvalInput, gs *durableGroupScratch) (capN int, res exprjit.EvalResult, ok bool) {
	capN = gp.denseMaxGrp
	gs.ensureDense(capN, gp.jitAggs)
	gs.dirtyCap, gs.dirtyAggs = capN, len(gp.jitAggs)
	for ai, a := range gp.jitAggs {
		in.HashAggCounts[ai] = gs.aggCounts[ai][:capN]
		if a.Op != exprjit.AggCount {
			in.HashAggVals[ai] = gs.aggVals[ai][:capN]
		}
	}
	gp.denseProg.applyColRanges(cc, gp.cols)
	if err := gp.denseProg.eval(in, &res); err != nil {
		gs.clearFull(capN, len(gp.jitAggs), false, false)
		return 0, res, false
	}
	gs.order = gs.order[:0]
	pCnt := gs.aggCounts[gp.presenceAgg][:capN]
	for g := range capN {
		if pCnt[g] > 0 {
			gs.order = append(gs.order, uint32(g))
		}
	}
	return capN, res, true
}

func (gp *durableGroupByPlan) runHash(cc *directColumnarCache, in *exprjit.EvalInput, gs *durableGroupScratch) (capN int, res exprjit.EvalResult, ok bool) {
	for capN = durableHashInitCap; capN <= durableHashMaxCap; capN <<= 1 {
		gs.ensureHash(capN, gp.jitAggs, gp.is2Col)
		gs.dirtyCap, gs.dirtyAggs = capN, len(gp.jitAggs)
		in.HashKeys = gs.keys[:capN]
		if gp.is2Col {
			in.HashKeys2 = gs.keys2[:capN]
		}
		in.HashCounts = gs.counts[:capN]
		in.HashTouched = gs.touched[:capN]
		for ai, a := range gp.jitAggs {
			in.HashAggCounts[ai] = gs.aggCounts[ai][:capN]
			if a.Op != exprjit.AggCount {
				in.HashAggVals[ai] = gs.aggVals[ai][:capN]
			}
		}
		res = exprjit.EvalResult{}
		gp.hashProg.applyColRanges(cc, gp.cols)
		if err := gp.hashProg.eval(in, &res); err != nil {
			gs.clearFull(capN, len(gp.jitAggs), true, gp.is2Col)
			return 0, res, false
		}
		if !res.HashOverflow {
			gs.order = gs.order[:0]
			if res.HashTouchedLen <= uint64(len(gs.touched)) {
				gs.order = append(gs.order, gs.touched[:res.HashTouchedLen]...)
			} else {
				for slot := range capN {
					if gs.counts[slot] > 0 {
						gs.order = append(gs.order, uint32(slot))
					}
				}
			}
			return capN, res, true
		}
		gs.clearFull(capN, len(gp.jitAggs), true, gp.is2Col)
	}
	return 0, res, false
}

func (sc *directColumnarScan) execGroupBy(
	ctx context.Context, dst []byte, colOIDs []int32, formats []int16, args []any,
	anyFallible bool, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	gp := sc.groupBy
	if len(colOIDs) != len(gp.outCols) {
		return dst, 0, false, nil
	}
	lim := int64(-1)
	if sc.limit != nil {
		var ok bool
		if lim, ok = resolveDurableIntArg(gp.s, sc.limit, args); !ok || lim < 0 {
			return dst, 0, false, nil
		}
	}
	off := int64(0)
	if sc.offset != nil {
		var ok bool
		if off, ok = resolveDurableIntArg(gp.s, sc.offset, args); !ok || off < 0 {
			return dst, 0, false, nil
		}
	}
	if lim == 0 {
		return dst, 0, true, nil
	}
	cc := &sc.cache
	if sc.table != nil {
		if !cc.ensureCols(sc.table, false) {
			return dst, 0, false, nil
		}
	} else {
		cc.rows = 0
	}
	if cc.rows == 0 {
		return dst, 0, true, nil
	}
	g0 := cc.cols[gp.grpCols[0]]
	if g0.hasNulls || (gp.is2Col && cc.cols[gp.grpCols[1]].hasNulls) {
		return dst, 0, false, nil
	}
	in := durableWhereInputPool.Get()
	defer durableWhereInputPool.Put(in)
	if !prepareDurableEvalInputTyped(
		cc, gp.cols, gp.colKinds, gp.floatCols, gp.usesFloat, gp.maxPrec,
		gp.params, gp.decs, gp.temporalBinds, gp.uuidBinds, gp.nowBinds, gp.maxTruncUnit, sc.curNowMicros,
		gp.strCols, gp.strTgts, gp.bounds,
		&sc.boundBuf, &sc.strTargetBuf, args, in,
	) || !bindDurableInSets(gp.probeSets, gp.bitsets, cc, args, in) ||
		!bindDurableArrayWhere(sc.table, gp.arrays, cc, args, in, &sc.arrayNeedsReplan) ||
		!bindDurableStrProbes(gp.strProbes, args, in) {
		return dst, 0, false, nil
	}
	if !gp.fillTruncKey(0, cc, in) || (gp.is2Col && !gp.fillTruncKey(1, cc, in)) {
		return dst, 0, false, nil
	}
	for ai, sp := range gp.aggSpecs {
		if (sp.agg == sqlast.AggSum || sp.agg == sqlast.AggAvg) && !sp.isFloat {
			iv := &sc.boundBuf[gp.aggBounds[ai]]
			if !iv.isNull && !sumFitsInt64(iv.loI, iv.hiI, cc.rows) {
				return dst, 0, false, nil
			}
		}
	}

	gs := durableGroupScratchPool.Get()
	defer durableGroupScratchPool.Put(gs)

	useDense := false
	if !gp.is2Col && gp.presenceAgg >= 0 && gp.grpTruncUnit[0] == 0 {
		switch gp.grpTyps[0] {
		case columnbatch.TypeBool:
			useDense = gp.ensureDenseProg(1)
		case columnbatch.TypeBytes:
			nDict := len(g0.dictViews)
			useDense = nDict > 0 && nDict <= durableDenseMaxGroups && gp.ensureDenseProg(int64(nDict-1))
		default:
			useDense = g0.hasMinMax && g0.loI64 >= 0 && g0.hiI64 < durableDenseMaxGroups && gp.ensureDenseProg(g0.hiI64)
		}
	}
	var capN int
	var res exprjit.EvalResult
	var okRun bool
	if useDense {
		capN, res, okRun = gp.runDense(cc, in, gs)
	} else {
		capN, res, okRun = gp.runHash(cc, in, gs)
	}
	if !okRun {
		return dst, 0, false, nil
	}
	defer func() {
		if !useDense && res.HashTouchedLen <= uint64(len(gs.touched)) {
			gs.clearTouched(gs.touched[:res.HashTouchedLen], capN, len(gp.jitAggs), gp.is2Col)
		} else {
			gs.clearFull(capN, len(gp.jitAggs), !useDense, gp.is2Col)
		}
	}()

	if !validateGroupFloatResults(gp.aggSpecs, gs, gs.order) {
		return dst, 0, false, nil
	}
	if len(gp.orderBy) > 0 && len(gs.order) > 1 {
		sortGroupOrder(gs.order, cc, gp, gs, useDense)
	}
	if off >= int64(len(gs.order)) {
		return dst, 0, true, nil
	}
	order := gs.order[int(off):]
	if lim >= 0 && int64(len(order)) > lim {
		order = order[:int(lim)]
	}
	return emitGroupRowsPGv3(ctx, dst, cc, gp, order, gs, useDense, colOIDs, formats, anyFallible, flush)
}

func validateGroupFloatResults(specs []durableMultiAggCol, gs *durableGroupScratch, slots []uint32) bool {
	for ai, sp := range specs {
		if !sp.isFloat || (sp.agg != sqlast.AggSum && sp.agg != sqlast.AggAvg) {
			continue
		}
		cnts := gs.aggCounts[ai]
		vals := gs.aggVals[ai]
		for _, slot := range slots {
			c := cnts[slot]
			if c == 0 {
				continue
			}
			sum := math.Float64frombits(uint64(vals[slot]))
			if math.IsInf(sum, 0) || math.IsNaN(sum) {
				return false
			}
			if sp.agg == sqlast.AggAvg {
				avg := sum / float64(c)
				if math.IsInf(avg, 0) || math.IsNaN(avg) {
					return false
				}
			}
		}
	}
	return true
}

func cmpGroupSlot(a, b uint32, cc *directColumnarCache, gp *durableGroupByPlan, gs *durableGroupScratch, useDense bool) int {
	outCols, terms := gp.outCols, gp.orderBy
	for _, t := range terms {
		oc := outCols[t.outCol]
		var cmp int
		if oc.isKey {
			var va, vb int64
			if useDense {
				va, vb = int64(a), int64(b)
			} else if oc.keyIdx == 0 {
				va, vb = gs.keys[a], gs.keys[b]
			} else {
				va, vb = gs.keys2[a], gs.keys2[b]
			}
			if gp.grpTyps[oc.keyIdx] == columnbatch.TypeBytes && gp.grpTruncUnit[oc.keyIdx] == 0 {
				gc := cc.cols[gp.grpCols[oc.keyIdx]]
				cmp = compareStrView16(gc.dictViews[va], gc.dictViews[vb], gc.strArena.Bytes())
			} else if va < vb {
				cmp = -1
			} else if va > vb {
				cmp = 1
			}
		} else {
			ca, cb := gs.aggCounts[oc.aggIdx][a], gs.aggCounts[oc.aggIdx][b]
			aNull := oc.agg != sqlast.AggCount && ca == 0
			bNull := oc.agg != sqlast.AggCount && cb == 0
			if aNull && bNull {
				cmp = 0
			} else if aNull {
				// PostgreSQL default: NULLS LAST for ASC, NULLS FIRST for DESC.
				if t.desc {
					return -1
				}
				return 1
			} else if bNull {
				if t.desc {
					return 1
				}
				return -1
			} else if oc.agg == sqlast.AggCount {
				if ca < cb {
					cmp = -1
				} else if ca > cb {
					cmp = 1
				}
			} else if oc.agg == sqlast.AggAvg {
				var fa, fb float64
				if oc.isFloat {
					fa = math.Float64frombits(uint64(gs.aggVals[oc.aggIdx][a])) / float64(ca)
					fb = math.Float64frombits(uint64(gs.aggVals[oc.aggIdx][b])) / float64(cb)
				} else {
					fa = float64(gs.aggVals[oc.aggIdx][a]) / float64(ca)
					fb = float64(gs.aggVals[oc.aggIdx][b]) / float64(cb)
				}
				if fa < fb {
					cmp = -1
				} else if fa > fb {
					cmp = 1
				}
			} else if oc.isFloat {
				fa := math.Float64frombits(uint64(gs.aggVals[oc.aggIdx][a]))
				fb := math.Float64frombits(uint64(gs.aggVals[oc.aggIdx][b]))
				if fa < fb {
					cmp = -1
				} else if fa > fb {
					cmp = 1
				}
			} else {
				va, vb := gs.aggVals[oc.aggIdx][a], gs.aggVals[oc.aggIdx][b]
				if va < vb {
					cmp = -1
				} else if va > vb {
					cmp = 1
				}
			}
		}
		if cmp != 0 {
			if t.desc {
				return -cmp
			}
			return cmp
		}
	}
	return 0
}

func sortGroupOrder(order []uint32, cc *directColumnarCache, gp *durableGroupByPlan, gs *durableGroupScratch, useDense bool) {
	// In-place iterative heapsort: guaranteed O(n log n) worst case and 0 allocs/op.
	n := len(order)
	siftDown := func(lo, hi int) {
		root := lo
		for {
			child := root*2 + 1
			if child >= hi {
				return
			}
			if child+1 < hi && cmpGroupSlot(order[child], order[child+1], cc, gp, gs, useDense) < 0 {
				child++
			}
			if cmpGroupSlot(order[root], order[child], cc, gp, gs, useDense) >= 0 {
				return
			}
			order[root], order[child] = order[child], order[root]
			root = child
		}
	}
	for i := (n - 2) / 2; i >= 0; i-- {
		siftDown(i, n)
	}
	for end := n - 1; end > 0; end-- {
		order[0], order[end] = order[end], order[0]
		siftDown(0, end)
	}
}

func emitGroupRowsPGv3(
	ctx context.Context, dst []byte, cc *directColumnarCache, gp *durableGroupByPlan, order []uint32,
	gs *durableGroupScratch, useDense bool, colOIDs []int32, formats []int16,
	anyFallible bool, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	outCols := gp.outCols
	baseLen := len(dst)
	out := dst[:baseLen]
	width := len(outCols)
	flushedAny := false
	var inlineBuf [exprjit.StringView16MaxInline]byte
	for k, slot := range order {
		if k&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return out[:0], int64(k), true, err
			}
		}
		var rowStart int
		out, rowStart = pgv3enc.BeginDataRow(out, uint16(width))
		for i, oc := range outCols {
			oid, fmtCode := colOIDs[i], pgDirectFormatFor(formats, i)
			var ok bool
			if oc.isKey {
				var key int64
				if useDense {
					key = int64(slot)
				} else if oc.keyIdx == 0 {
					key = gs.keys[slot]
				} else {
					key = gs.keys2[slot]
				}
				if gp.grpTruncUnit[oc.keyIdx] > 0 {
					out, ok = appendPGDirectTemporalMicros(out, key, oid, fmtCode)
				} else {
					switch gp.grpTyps[oc.keyIdx] {
					case columnbatch.TypeBytes:
						gc := cc.cols[gp.grpCols[oc.keyIdx]]
						raw := strView16Bytes(gc.dictViews[key], gc.strArena.Bytes(), &inlineBuf)
						out, ok = appendPGDirectText(out, raw, oid, fmtCode)
					case columnbatch.TypeBool:
						out, ok = appendPGDirectBool(out, key != 0, oid, fmtCode)
					case columnbatch.TypeDecimal:
						out, ok = appendPGDirectDecimal(out, key, cc.cols[gp.grpCols[oc.keyIdx]].scale, oid, fmtCode)
					default:
						out, ok = appendPGDirectInt64(out, key, oid, fmtCode)
					}
				}
			} else {
				cnt := gs.aggCounts[oc.aggIdx][slot]
				var raw int64
				if oc.agg != sqlast.AggCount {
					raw = gs.aggVals[oc.aggIdx][slot]
				}
				if oc.isDecimal && oc.agg != sqlast.AggCount {
					if cnt == 0 {
						out, ok = pgv3enc.AppendNull(out), true
					} else {
						out, ok = appendPGDirectDecimal(out, raw, cc.cols[oc.colPos].scale, oid, fmtCode)
					}
				} else {
					out, ok = appendDurableGroupAggCell(out, oc.agg, oc.isFloat, cnt, raw, oid, fmtCode)
				}
			}
			if !ok {
				return rollbackPGDirect(out, baseLen, rowStart, k, flushedAny)
			}
		}
		out = pgv3enc.FinishDataRow(out, rowStart)
		var stop bool
		var fErr error
		if out, _, _, stop, fErr = maybeFlushPGDirect(out, baseLen, k+1, anyFallible, &flushedAny, flush); stop {
			if fErr != nil {
				return out[:0], int64(k + 1), true, fErr
			}
			return out, 0, false, nil
		}
	}
	return out, int64(len(order)), true, nil
}

func appendDurableGroupAggCell(dst []byte, agg sqlast.AggKind, isFloat bool, cnt uint64, raw int64, oid int32, fmtCode int16) ([]byte, bool) {
	if agg == sqlast.AggCount {
		return appendPGDirectInt64(dst, int64(cnt), oid, fmtCode)
	}
	if cnt == 0 {
		return pgv3enc.AppendNull(dst), true
	}
	if agg == sqlast.AggAvg {
		if isFloat {
			return appendPGDirectFloat64(dst, math.Float64frombits(uint64(raw))/float64(cnt), oid, fmtCode)
		}
		return appendPGDirectFloat64(dst, float64(raw)/float64(cnt), oid, fmtCode)
	}
	if isFloat {
		return appendPGDirectFloat64(dst, math.Float64frombits(uint64(raw)), oid, fmtCode)
	}
	return appendPGDirectInt64(dst, raw, oid, fmtCode)
}
