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

func (gp *durableGroupByPlan) runDense(cc *directColumnarCache, in *exprjit.EvalInput, gs *durableGroupScratch) (capN int, order []uint32, res exprjit.EvalResult, ok bool) {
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
		return 0, nil, res, false
	}
	if cap(gs.order) < capN {
		gs.order = make([]uint32, capN)
	}
	order = gs.order[:capN]
	pCnt := gs.aggCounts[gp.presenceAgg][:capN]
	n := 0
	for g, c := range pCnt {
		if c > 0 {
			order[n] = uint32(g)
			n++
		}
	}
	order = order[:n]
	gs.order = order
	return capN, order, res, true
}

func (gp *durableGroupByPlan) runHash(cc *directColumnarCache, in *exprjit.EvalInput, gs *durableGroupScratch) (capN int, order []uint32, res exprjit.EvalResult, ok bool) {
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
			return 0, nil, res, false
		}
		if !res.HashOverflow {
			if res.HashTouchedLen <= uint64(len(gs.touched)) {
				// Use gs.touched directly without copying; sorting permutes the
				// same slot set that clearTouched zeroes on defer.
				order = gs.touched[:res.HashTouchedLen]
			} else {
				if cap(gs.order) < capN {
					gs.order = make([]uint32, capN)
				}
				order = gs.order[:capN]
				counts := gs.counts[:capN]
				n := 0
				for slot, c := range counts {
					if c > 0 {
						order[n] = uint32(slot)
						n++
					}
				}
				order = order[:n]
				gs.order = order
			}
			return capN, order, res, true
		}
		gs.clearFull(capN, len(gp.jitAggs), true, gp.is2Col)
	}
	return 0, nil, res, false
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
	var fullOrder []uint32
	var res exprjit.EvalResult
	var okRun bool
	if useDense {
		capN, fullOrder, res, okRun = gp.runDense(cc, in, gs)
	} else {
		capN, fullOrder, res, okRun = gp.runHash(cc, in, gs)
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

	if !validateGroupFloatResults(gp.aggSpecs, gs, fullOrder) {
		return dst, 0, false, nil
	}
	if len(gp.orderBy) > 0 && len(fullOrder) > 1 {
		sortGroupOrder(fullOrder, cc, gp, gs, useDense)
	}
	if off >= int64(len(fullOrder)) {
		return dst, 0, true, nil
	}
	order := fullOrder[int(off):]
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
	if len(gp.orderBy) == 1 {
		t := gp.orderBy[0]
		oc := gp.outCols[t.outCol]
		if oc.isKey {
			if gp.grpTyps[oc.keyIdx] == columnbatch.TypeBytes && gp.grpTruncUnit[oc.keyIdx] == 0 {
				gc := cc.cols[gp.grpCols[oc.keyIdx]]
				var keys []int64
				if !useDense {
					if oc.keyIdx == 0 {
						keys = gs.keys
					} else {
						keys = gs.keys2
					}
				}
				sortGroupOrderDict(order, keys, gc.dictViews, gc.strArena.Bytes(), useDense, t.desc)
				return
			}
			if useDense {
				sortGroupOrderU32(order, t.desc)
				return
			}
			keys := gs.keys
			if oc.keyIdx != 0 {
				keys = gs.keys2
			}
			sortGroupOrderI64(order, keys, t.desc)
			return
		}
		cnts := gs.aggCounts[oc.aggIdx]
		if oc.agg == sqlast.AggCount {
			sortGroupOrderU64(order, cnts, t.desc)
			return
		}
		if oc.agg != sqlast.AggAvg {
			vals := gs.aggVals[oc.aggIdx]
			if oc.isFloat {
				sortGroupOrderAggF64(order, cnts, vals, t.desc)
			} else {
				sortGroupOrderAggI64(order, cnts, vals, t.desc)
			}
			return
		}
	}
	// In-place iterative heapsort: guaranteed O(n log n) worst case and 0 allocs/op.
	n := len(order)
	siftDown := func(lo, hi int) {
		v := order[lo]
		root := lo
		for {
			child := root*2 + 1
			if child >= hi {
				break
			}
			cv := order[child]
			if child+1 < hi {
				rv := order[child+1]
				if cmpGroupSlot(cv, rv, cc, gp, gs, useDense) < 0 {
					child++
					cv = rv
				}
			}
			if cmpGroupSlot(v, cv, cc, gp, gs, useDense) >= 0 {
				break
			}
			order[root] = cv
			root = child
		}
		order[root] = v
	}
	for i := (n - 2) / 2; i >= 0; i-- {
		siftDown(i, n)
	}
	for end := n - 1; end > 0; end-- {
		order[0], order[end] = order[end], order[0]
		siftDown(0, end)
	}
}

func sortGroupOrderI64(order []uint32, keys []int64, desc bool) {
	n := len(order)
	if desc {
		for i := (n - 2) / 2; i >= 0; i-- {
			v := order[i]
			kv := keys[v]
			root := i
			for {
				child := root*2 + 1
				if child >= n {
					break
				}
				cv := order[child]
				ck := keys[cv]
				if child+1 < n {
					rv := order[child+1]
					if rk := keys[rv]; rk < ck {
						child, cv, ck = child+1, rv, rk
					}
				}
				if kv <= ck {
					break
				}
				order[root] = cv
				root = child
			}
			order[root] = v
		}
		for end := n - 1; end > 0; end-- {
			v := order[end]
			order[end] = order[0]
			kv := keys[v]
			root := 0
			for {
				child := root*2 + 1
				if child >= end {
					break
				}
				cv := order[child]
				ck := keys[cv]
				if child+1 < end {
					rv := order[child+1]
					if rk := keys[rv]; rk < ck {
						child, cv, ck = child+1, rv, rk
					}
				}
				if kv <= ck {
					break
				}
				order[root] = cv
				root = child
			}
			order[root] = v
		}
		return
	}
	for i := (n - 2) / 2; i >= 0; i-- {
		v := order[i]
		kv := keys[v]
		root := i
		for {
			child := root*2 + 1
			if child >= n {
				break
			}
			cv := order[child]
			ck := keys[cv]
			if child+1 < n {
				rv := order[child+1]
				if rk := keys[rv]; rk > ck {
					child, cv, ck = child+1, rv, rk
				}
			}
			if kv >= ck {
				break
			}
			order[root] = cv
			root = child
		}
		order[root] = v
	}
	for end := n - 1; end > 0; end-- {
		v := order[end]
		order[end] = order[0]
		kv := keys[v]
		root := 0
		for {
			child := root*2 + 1
			if child >= end {
				break
			}
			cv := order[child]
			ck := keys[cv]
			if child+1 < end {
				rv := order[child+1]
				if rk := keys[rv]; rk > ck {
					child, cv, ck = child+1, rv, rk
				}
			}
			if kv >= ck {
				break
			}
			order[root] = cv
			root = child
		}
		order[root] = v
	}
}

func sortGroupOrderU32(order []uint32, desc bool) {
	n := len(order)
	for i := (n - 2) / 2; i >= 0; i-- {
		v := order[i]
		root := i
		for {
			child := root*2 + 1
			if child >= n {
				break
			}
			cv := order[child]
			if child+1 < n {
				rv := order[child+1]
				if (desc && rv < cv) || (!desc && rv > cv) {
					child, cv = child+1, rv
				}
			}
			if (desc && v <= cv) || (!desc && v >= cv) {
				break
			}
			order[root] = cv
			root = child
		}
		order[root] = v
	}
	for end := n - 1; end > 0; end-- {
		v := order[end]
		order[end] = order[0]
		root := 0
		for {
			child := root*2 + 1
			if child >= end {
				break
			}
			cv := order[child]
			if child+1 < end {
				rv := order[child+1]
				if (desc && rv < cv) || (!desc && rv > cv) {
					child, cv = child+1, rv
				}
			}
			if (desc && v <= cv) || (!desc && v >= cv) {
				break
			}
			order[root] = cv
			root = child
		}
		order[root] = v
	}
}

func sortGroupOrderU64(order []uint32, vals []uint64, desc bool) {
	n := len(order)
	for i := (n - 2) / 2; i >= 0; i-- {
		v := order[i]
		kv := vals[v]
		root := i
		for {
			child := root*2 + 1
			if child >= n {
				break
			}
			cv := order[child]
			ck := vals[cv]
			if child+1 < n {
				rv := order[child+1]
				rk := vals[rv]
				if (desc && rk < ck) || (!desc && rk > ck) {
					child, cv, ck = child+1, rv, rk
				}
			}
			if (desc && kv <= ck) || (!desc && kv >= ck) {
				break
			}
			order[root] = cv
			root = child
		}
		order[root] = v
	}
	for end := n - 1; end > 0; end-- {
		v := order[end]
		order[end] = order[0]
		kv := vals[v]
		root := 0
		for {
			child := root*2 + 1
			if child >= end {
				break
			}
			cv := order[child]
			ck := vals[cv]
			if child+1 < end {
				rv := order[child+1]
				rk := vals[rv]
				if (desc && rk < ck) || (!desc && rk > ck) {
					child, cv, ck = child+1, rv, rk
				}
			}
			if (desc && kv <= ck) || (!desc && kv >= ck) {
				break
			}
			order[root] = cv
			root = child
		}
		order[root] = v
	}
}

func sortGroupOrderDict(order []uint32, keys []int64, views []exprjit.StringView16, arena []byte, useDense, desc bool) {
	n := len(order)
	cmp := func(a, b uint32) int {
		var va, vb int64
		if useDense {
			va, vb = int64(a), int64(b)
		} else {
			va, vb = keys[a], keys[b]
		}
		c := compareStrView16(views[va], views[vb], arena)
		if desc {
			return -c
		}
		return c
	}
	for i := (n - 2) / 2; i >= 0; i-- {
		v := order[i]
		root := i
		for {
			child := root*2 + 1
			if child >= n {
				break
			}
			cv := order[child]
			if child+1 < n {
				if rv := order[child+1]; cmp(cv, rv) < 0 {
					child, cv = child+1, rv
				}
			}
			if cmp(v, cv) >= 0 {
				break
			}
			order[root] = cv
			root = child
		}
		order[root] = v
	}
	for end := n - 1; end > 0; end-- {
		v := order[end]
		order[end] = order[0]
		root := 0
		for {
			child := root*2 + 1
			if child >= end {
				break
			}
			cv := order[child]
			if child+1 < end {
				if rv := order[child+1]; cmp(cv, rv) < 0 {
					child, cv = child+1, rv
				}
			}
			if cmp(v, cv) >= 0 {
				break
			}
			order[root] = cv
			root = child
		}
		order[root] = v
	}
}

func cmpGroupAggI64(a, b uint32, cnts []uint64, vals []int64, desc bool) int {
	ca, cb := cnts[a], cnts[b]
	if ca == 0 || cb == 0 {
		if ca == cb {
			return 0
		}
		if ca == 0 {
			if desc {
				return -1
			}
			return 1
		}
		if desc {
			return 1
		}
		return -1
	}
	va, vb := vals[a], vals[b]
	var c int
	if va < vb {
		c = -1
	} else if va > vb {
		c = 1
	}
	if desc {
		return -c
	}
	return c
}

func sortGroupOrderAggI64(order []uint32, cnts []uint64, vals []int64, desc bool) {
	n := len(order)
	for i := (n - 2) / 2; i >= 0; i-- {
		v := order[i]
		root := i
		for {
			child := root*2 + 1
			if child >= n {
				break
			}
			cv := order[child]
			if child+1 < n {
				if rv := order[child+1]; cmpGroupAggI64(cv, rv, cnts, vals, desc) < 0 {
					child, cv = child+1, rv
				}
			}
			if cmpGroupAggI64(v, cv, cnts, vals, desc) >= 0 {
				break
			}
			order[root] = cv
			root = child
		}
		order[root] = v
	}
	for end := n - 1; end > 0; end-- {
		v := order[end]
		order[end] = order[0]
		root := 0
		for {
			child := root*2 + 1
			if child >= end {
				break
			}
			cv := order[child]
			if child+1 < end {
				if rv := order[child+1]; cmpGroupAggI64(cv, rv, cnts, vals, desc) < 0 {
					child, cv = child+1, rv
				}
			}
			if cmpGroupAggI64(v, cv, cnts, vals, desc) >= 0 {
				break
			}
			order[root] = cv
			root = child
		}
		order[root] = v
	}
}

func cmpGroupAggF64(a, b uint32, cnts []uint64, vals []int64, desc bool) int {
	ca, cb := cnts[a], cnts[b]
	if ca == 0 || cb == 0 {
		if ca == cb {
			return 0
		}
		if ca == 0 {
			if desc {
				return -1
			}
			return 1
		}
		if desc {
			return 1
		}
		return -1
	}
	fa := math.Float64frombits(uint64(vals[a]))
	fb := math.Float64frombits(uint64(vals[b]))
	var c int
	if fa < fb {
		c = -1
	} else if fa > fb {
		c = 1
	}
	if desc {
		return -c
	}
	return c
}

func sortGroupOrderAggF64(order []uint32, cnts []uint64, vals []int64, desc bool) {
	n := len(order)
	for i := (n - 2) / 2; i >= 0; i-- {
		v := order[i]
		root := i
		for {
			child := root*2 + 1
			if child >= n {
				break
			}
			cv := order[child]
			if child+1 < n {
				if rv := order[child+1]; cmpGroupAggF64(cv, rv, cnts, vals, desc) < 0 {
					child, cv = child+1, rv
				}
			}
			if cmpGroupAggF64(v, cv, cnts, vals, desc) >= 0 {
				break
			}
			order[root] = cv
			root = child
		}
		order[root] = v
	}
	for end := n - 1; end > 0; end-- {
		v := order[end]
		order[end] = order[0]
		root := 0
		for {
			child := root*2 + 1
			if child >= end {
				break
			}
			cv := order[child]
			if child+1 < end {
				if rv := order[child+1]; cmpGroupAggF64(cv, rv, cnts, vals, desc) < 0 {
					child, cv = child+1, rv
				}
			}
			if cmpGroupAggF64(v, cv, cnts, vals, desc) >= 0 {
				break
			}
			order[root] = cv
			root = child
		}
		order[root] = v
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
	uniformFmt := len(formats) <= 1
	fmt0 := pgDirectFormatFor(formats, 0)
	var keyCols [2]*directColumnarCol
	var keyArenas [2][]byte
	for g := range 2 {
		if g == 1 && !gp.is2Col {
			break
		}
		gc := cc.cols[gp.grpCols[g]]
		keyCols[g] = gc
		if gp.grpTyps[g] == columnbatch.TypeBytes && gp.grpTruncUnit[g] == 0 {
			keyArenas[g] = gc.strArena.Bytes()
		}
	}
	for k, slot := range order {
		if k&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return out[:0], int64(k), true, err
			}
		}
		var rowStart int
		out, rowStart = pgv3enc.BeginDataRow(out, uint16(width))
		for i, oc := range outCols {
			oid := colOIDs[i]
			fmtCode := fmt0
			if !uniformFmt {
				fmtCode = formats[i]
			}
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
						raw := strView16Bytes(keyCols[oc.keyIdx].dictViews[key], keyArenas[oc.keyIdx], &inlineBuf)
						out, ok = appendPGDirectText(out, raw, oid, fmtCode)
					case columnbatch.TypeBool:
						out, ok = appendPGDirectBool(out, key != 0, oid, fmtCode)
					case columnbatch.TypeDecimal:
						out, ok = appendPGDirectDecimal(out, key, keyCols[oc.keyIdx].scale, oid, fmtCode)
					default:
						out, ok = appendPGDirectInt64(out, key, oid, fmtCode)
					}
				}
			} else {
				cnt := gs.aggCounts[oc.aggIdx][slot]
				if oc.agg == sqlast.AggCount {
					out, ok = appendPGDirectInt64(out, int64(cnt), oid, fmtCode)
				} else if cnt == 0 {
					out, ok = pgv3enc.AppendNull(out), true
				} else {
					raw := gs.aggVals[oc.aggIdx][slot]
					if oc.isDecimal {
						out, ok = appendPGDirectDecimal(out, raw, cc.cols[oc.colPos].scale, oid, fmtCode)
					} else {
						out, ok = appendDurableGroupAggCell(out, oc.agg, oc.isFloat, cnt, raw, oid, fmtCode)
					}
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
