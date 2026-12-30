package query

import (
	"slices"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

var (
	vcsbInstantOnce sync.Once
	vcsbInstantJIT  *TieredExprExecutor
)

func getVCSBInstantJIT() *TieredExprExecutor {
	vcsbInstantOnce.Do(func() {
		vcsbInstantJIT = NewTieredExprExecutor(exprjit.DefaultCodeCacheBytes)
	})
	return vcsbInstantJIT
}

func exprjitCmpOp(op Op) (exprjit.Op, bool) {
	switch op {
	case Eq:
		return exprjit.OpEq, true
	case Ne:
		return exprjit.OpNe, true
	case Lt:
		return exprjit.OpLt, true
	case Le:
		return exprjit.OpLe, true
	case Gt:
		return exprjit.OpGt, true
	case Ge:
		return exprjit.OpGe, true
	default:
		return exprjit.OpInvalid, false
	}
}

func internVCSBPhysCol(physCols []int, nCols *int, phys int) (int, bool) {
	if idx := slices.Index(physCols[:*nCols], phys); idx >= 0 {
		return idx, true
	}
	if *nCols >= len(physCols) {
		return -1, false
	}
	idx := *nCols
	physCols[idx] = phys
	*nCols++
	return idx, true
}

type vcsbSimpleFilterAgg struct {
	filterValPath int
	op            Op
	lit           int64
	hasVal        bool
	hasMinMax     bool
	hasCountStar  bool
	valNumPath    int
}

func (p *plan) matchVCSBAggSinks() (hasVal, hasMinMax, hasCountStar bool, valNumPath int, ok bool) {
	valNumPath = -1
	if p == nil || p.where == nil || len(p.columns) == 0 {
		return false, false, false, -1, false
	}
	for _, pc := range p.columns {
		switch pc.agg {
		case aggCount:
			if pc.value >= 0 {
				return false, false, false, -1, false
			}
			hasCountStar = true
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(p.numPaths) {
				return false, false, false, -1, false
			}
			if !hasVal {
				hasVal = true
				valNumPath = pc.num
			} else if valNumPath != pc.num {
				return false, false, false, -1, false
			}
			if pc.agg == aggMin || pc.agg == aggMax {
				hasMinMax = true
			}
		default:
			return false, false, false, -1, false
		}
	}
	return hasVal, hasMinMax, hasCountStar, valNumPath, true
}

func (p *plan) matchVCSBSimpleFilterAgg() (vcsbSimpleFilterAgg, bool) {
	hasVal, hasMinMax, hasCountStar, valNumPath, ok := p.matchVCSBAggSinks()
	if !ok {
		return vcsbSimpleFilterAgg{}, false
	}
	w := p.where
	if w.sem != semanticDefault || w.kind != predCmp || len(w.kids) != 0 ||
		w.lit.kind != kindNumber || !w.lit.isInt || w.col < 0 || w.col >= len(p.valuePaths) {
		return vcsbSimpleFilterAgg{}, false
	}
	if _, ok := exprjitCmpOp(w.op); !ok {
		return vcsbSimpleFilterAgg{}, false
	}
	return vcsbSimpleFilterAgg{
		filterValPath: w.col,
		op:            w.op,
		lit:           w.lit.ival,
		hasVal:        hasVal,
		hasMinMax:     hasMinMax,
		hasCountStar:  hasCountStar,
		valNumPath:    valNumPath,
	}, true
}

func lowerVCSBWhereExpr(
	w *compiledPredicate,
	valToBatch []int,
	projCols []int,
	nodes []exprjit.Node,
	physCols []int,
	params *[exprjit.MaxParams]int64,
	nCols, nParams *int,
) (int32, []exprjit.Node, bool) {
	if w == nil || w.sem != semanticDefault {
		return -1, nodes, false
	}
	push := func(n exprjit.Node) (int32, bool) {
		if len(nodes) >= exprjit.MaxOps {
			return -1, false
		}
		nodes = append(nodes, n)
		return int32(len(nodes) - 1), true
	}
	switch w.kind {
	case predCmp:
		jOp, ok := exprjitCmpOp(w.op)
		if !ok || len(w.kids) != 0 || w.lit.kind != kindNumber || !w.lit.isInt || w.col < 0 || w.col >= len(valToBatch) {
			return -1, nodes, false
		}
		slot := valToBatch[w.col]
		if slot < 0 || slot >= len(projCols) || *nParams >= exprjit.MaxParams {
			return -1, nodes, false
		}
		colIdx, ok := internVCSBPhysCol(physCols, nCols, projCols[slot])
		if !ok {
			return -1, nodes, false
		}
		pSlot := *nParams
		params[pSlot] = w.lit.ival
		*nParams++
		cNode, ok1 := push(exprjit.ColRef(uint8(colIdx)))
		pNode, ok2 := push(exprjit.ParamI64(pSlot))
		if !ok1 || !ok2 {
			return -1, nodes, false
		}
		idx, ok := push(exprjit.Binary(jOp, cNode, pNode))
		return idx, nodes, ok
	case predNot:
		if len(w.kids) != 1 {
			return -1, nodes, false
		}
		sub, next, ok := lowerVCSBWhereExpr(w.kids[0], valToBatch, projCols, nodes, physCols, params, nCols, nParams)
		if !ok {
			return -1, next, false
		}
		nodes = next
		idx, ok := push(exprjit.Unary(exprjit.OpNot, sub))
		return idx, nodes, ok
	case predAnd, predOr:
		if len(w.kids) == 0 {
			return -1, nodes, false
		}
		comb := exprjit.OpAnd
		if w.kind == predOr {
			comb = exprjit.OpOr
		}
		var acc int32 = -1
		for _, kid := range w.kids {
			sub, next, ok := lowerVCSBWhereExpr(kid, valToBatch, projCols, nodes, physCols, params, nCols, nParams)
			if !ok {
				return -1, next, false
			}
			nodes = next
			if acc < 0 {
				acc = sub
			} else if acc, ok = push(exprjit.Binary(comb, acc, sub)); !ok {
				return -1, nodes, false
			}
		}
		return acc, nodes, true
	default:
		return -1, nodes, false
	}
}

func (p *plan) tryRunFileColumnarFilterAggJIT(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	hasVal, hasMinMax, hasCountStar, valNumPath, ok := p.matchVCSBAggSinks()
	if !ok {
		return false, nil
	}
	var nodesBuf [exprjit.MaxOps]exprjit.Node
	var physBuf [4]int
	var in exprjit.EvalInput
	nCols, nParams := 0, 0
	filtNode, nodes, ok := lowerVCSBWhereExpr(p.where, sc.valToBatch, projCols, nodesBuf[:0], physBuf[:], &in.ParamsI64, &nCols, &nParams)
	if !ok || nCols == 0 {
		return false, nil
	}
	valIdx, valueNode, sink := -1, -1, exprjit.SinkCount
	if hasVal {
		vSlot := sc.numToBatch[valNumPath]
		if vSlot < 0 || vSlot >= len(projCols) {
			return false, nil
		}
		valIdx, ok = internVCSBPhysCol(physBuf[:], &nCols, projCols[vSlot])
		if !ok || len(nodes) >= exprjit.MaxOps {
			return false, nil
		}
		if hasMinMax {
			sink = exprjit.SinkMinMaxSumCount
		} else {
			sink = exprjit.SinkSumI64
		}
		valueNode = len(nodes)
		nodes = append(nodes, exprjit.ColRef(uint8(valIdx)))
	}
	var cols [4]*vcsbCachedCol
	batches, peakRows, hit := lookupVCSBCachedColsN(snapshot, physBuf[:nCols], cols[:nCols])
	if !hit {
		return false, nil
	}
	defer releaseVCSBCols(cols[:nCols])
	if hasVal && (!cols[valIdx].safeSum || (hasCountStar && cols[valIdx].hasNulls)) {
		return false, nil
	}
	in.RowCount = len(cols[0].vals)
	for i := range nCols {
		in.Cols[i] = cols[i].vals
		if cols[i].hasNulls {
			in.ColNulls[i] = cols[i].nulls
		}
	}
	prog := exprjit.Program{Nodes: nodes, NumCols: nCols, FilterNode: int(filtNode), ValueNode: valueNode, Sink: sink}
	var res exprjit.EvalResult
	if err := getVCSBInstantJIT().Eval(&prog, &in, &res); err != nil {
		return false, nil
	}
	sc.aggs = p.resetColumnarAggs(sc.aggs)
	cnt := int64(res.Count)
	for ci, pc := range p.columns {
		st := &sc.aggs[ci]
		st.count = cnt
		if hasVal && pc.agg != aggCount {
			st.colType = columnbatch.TypeInt64
			st.sumI64 = res.Sum
			if res.HasMin {
				st.hasExtreme, st.minI64, st.maxI64 = true, res.Min, res.Max
			}
		}
	}
	if err := p.emitColumnarAggs(e, sc.aggs); err != nil {
		return true, err
	}
	e.finishFileColumnarStats(stats, 1, len(projCols), uint64(in.RowCount), batches, peakRows)
	return true, nil
}

func tryAccumulateColumnarFilterAggI64(
	p *plan, sc *fileColumnarScratch, b *columnbatch.Batch, aggs []columnarAggState,
) bool {
	spec, ok := p.matchVCSBSimpleFilterAgg()
	if !ok || b.Rows == 0 {
		return false
	}
	fSlot := sc.valToBatch[spec.filterValPath]
	if fSlot < 0 || fSlot >= len(b.Cols) {
		return false
	}
	fCol := &b.Cols[fSlot]
	if fCol.Type != columnbatch.TypeInt64 || fCol.HasNulls() {
		return false
	}
	fvals := fCol.I64[:b.Rows]
	target := spec.lit
	op := spec.op

	var count, sum int64
	if !spec.hasVal {
		for _, fv := range fvals {
			if fastColumnSumMatches(op, fv, target) {
				count++
			}
		}
		for ci, pc := range p.columns {
			if pc.agg == aggCount {
				aggs[ci].count += count
			}
		}
		return true
	}

	vSlot := sc.numToBatch[spec.valNumPath]
	if vSlot < 0 || vSlot >= len(b.Cols) {
		return false
	}
	vCol := &b.Cols[vSlot]
	if vCol.Type != columnbatch.TypeInt64 || vCol.HasNulls() {
		return false
	}
	vvals := vCol.I64[:b.Rows]
	_ = vvals[b.Rows-1]
	for r, fv := range fvals {
		if !fastColumnSumMatches(op, fv, target) {
			continue
		}
		v := vvals[r]
		s := sum + v
		if ((sum ^ s) & (v ^ s)) < 0 {
			return false
		}
		sum = s
		count++
	}
	if count > 0 {
		// Verify accumulated totals won't overflow existing agg state before mutating.
		for ci, pc := range p.columns {
			if pc.agg == aggSum || pc.agg == aggAvg {
				if _, ok := checkedAddInt64(aggs[ci].sumI64, sum); !ok {
					return false
				}
			}
		}
		for ci, pc := range p.columns {
			st := &aggs[ci]
			st.count += count
			if pc.agg == aggSum || pc.agg == aggAvg {
				st.colType = columnbatch.TypeInt64
				st.sumI64 += sum
			}
		}
	}
	return true
}
