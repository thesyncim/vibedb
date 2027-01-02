package driver

import (
	"math"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibekit/pgv3enc"
)

func aggOpForKind(agg sqlast.AggKind, isFloat bool) (exprjit.AggOp, bool) {
	switch agg {
	case sqlast.AggCount:
		return exprjit.AggCount, true
	case sqlast.AggSum, sqlast.AggAvg:
		if isFloat {
			return exprjit.AggSumF64, true
		}
		return exprjit.AggSumI64, true
	case sqlast.AggMin:
		if isFloat {
			return exprjit.AggMinF64, true
		}
		return exprjit.AggMinI64, true
	case sqlast.AggMax:
		if isFloat {
			return exprjit.AggMaxF64, true
		}
		return exprjit.AggMaxI64, true
	default:
		return 0, false
	}
}

func validateMultiAggFloatResults(aggs []sqlast.AggKind, isFloat []bool, res *exprjit.EvalResult) bool {
	for ai, agg := range aggs {
		if !isFloat[ai] {
			continue
		}
		ar := &res.AggResults[ai]
		if ar.Count == 0 {
			continue
		}
		if agg == sqlast.AggSum || agg == sqlast.AggAvg {
			if math.IsInf(ar.SumF64, 0) || math.IsNaN(ar.SumF64) {
				return false
			}
			if agg == sqlast.AggAvg {
				avg := ar.SumF64 / float64(ar.Count)
				if math.IsInf(avg, 0) || math.IsNaN(avg) {
					return false
				}
			}
		}
	}
	return true
}

func appendPGDirectMultiAggCell(
	dst []byte, agg sqlast.AggKind, isFloat, isDecimal bool, scale int8,
	ar *exprjit.AggResult, oid int32, fmtCode int16,
) ([]byte, bool) {
	if agg == sqlast.AggCount {
		return appendPGDirectInt64(dst, int64(ar.Count), oid, fmtCode)
	}
	if ar.Count == 0 {
		return pgv3enc.AppendNull(dst), true
	}
	switch agg {
	case sqlast.AggSum:
		if isFloat {
			return appendPGDirectFloat64(dst, ar.SumF64, oid, fmtCode)
		}
		if isDecimal {
			return appendPGDirectDecimal(dst, ar.SumI64, scale, oid, fmtCode)
		}
		return appendPGDirectInt64(dst, ar.SumI64, oid, fmtCode)
	case sqlast.AggAvg:
		if isFloat {
			return appendPGDirectFloat64(dst, ar.SumF64/float64(ar.Count), oid, fmtCode)
		}
		return appendPGDirectFloat64(dst, float64(ar.SumI64)/float64(ar.Count), oid, fmtCode)
	case sqlast.AggMin:
		if isFloat {
			return appendPGDirectFloat64(dst, ar.MinF64, oid, fmtCode)
		}
		if isDecimal {
			return appendPGDirectDecimal(dst, ar.MinI64, scale, oid, fmtCode)
		}
		return appendPGDirectInt64(dst, ar.MinI64, oid, fmtCode)
	case sqlast.AggMax:
		if isFloat {
			return appendPGDirectFloat64(dst, ar.MaxF64, oid, fmtCode)
		}
		if isDecimal {
			return appendPGDirectDecimal(dst, ar.MaxI64, scale, oid, fmtCode)
		}
		return appendPGDirectInt64(dst, ar.MaxI64, oid, fmtCode)
	default:
		return dst, false
	}
}

func (sc *directColumnarScan) planProjections(s *stmt, cSchema *query.ColumnarSchema, sel *sqlast.SelectStmt, scanCols []int) ([]int, bool) {
	var projs []durableProjPlan
	for colIdx, c := range sel.Columns {
		if c.Scalar == nil {
			continue
		}
		if c.Agg != sqlast.AggNone || c.Window != nil || c.Scalar.Kind == sqlast.ScalarAggregate {
			return nil, false
		}
		wb := durableWhereBuilder{s: s, cSchema: cSchema, scanCols: scanCols}
		ev, ok := wb.lowerScalar(c.Scalar, false)
		if !ok || len(wb.strPhys) > 0 || len(wb.decs) > 0 || len(wb.probeSets) > 0 || len(wb.bitsets) > 0 ||
			len(wb.exprKinds) > 0 || len(wb.temporalBinds) > 0 || len(wb.uuidBinds) > 0 || len(wb.nowBinds) > 0 ||
			len(wb.extStrProbes()) > 0 {
			return nil, false
		}
		sink := exprjit.SinkProjectI64
		if ev.isFloat {
			sink = exprjit.SinkProjectF64
		}
		var prog durableExprProg
		if !prog.init(exprjit.Program{
			Nodes: wb.nodes, NumCols: len(wb.exprPhys),
			FilterNode: -1, ValueNode: int(ev.node), GroupCol: -1,
			Sink: sink, FloatMode: exprjit.FloatStrict,
		}) {
			return nil, false
		}
		scanCols = wb.scanCols
		outTyp := columnbatch.TypeInt64
		if ev.isFloat {
			outTyp = columnbatch.TypeFloat64
		}
		projs = append(projs, durableProjPlan{
			outColIdx:    colIdx,
			isFloat:      ev.isFloat,
			hasNullSynth: wb.hasNullSynth,
			maxPrec:      wb.maxI64Prec,
			prog:         prog,
			cols:         wb.exprPhys,  // remapped after final sort
			floatCols:    wb.floatPhys, // remapped after final sort
			params:       wb.params,
			bounds:       wb.bounds, // remapped after final sort
			checkRoot:    ev.bound,
			out:          directColumnarCol{typ: outTyp},
		})
	}
	sc.projs = projs
	return scanCols, true
}

func multiAggColSpec(c *sqlast.ResultColumn) (agg sqlast.AggKind, path *sqlast.PathExpr, scalar *sqlast.ScalarExpr, filter *sqlast.Expr, ok bool) {
	if c.Scalar != nil {
		if c.Scalar.Kind != sqlast.ScalarAggregate || c.Scalar.TypedConstant || len(c.Scalar.Whens) != 0 {
			return sqlast.AggNone, nil, nil, nil, false
		}
		if c.Scalar.Right != nil {
			if c.Scalar.Right.Kind != sqlast.ScalarPredicate {
				return sqlast.AggNone, nil, nil, nil, false
			}
			filter = c.Scalar.Right.Predicate()
			if filter == nil {
				return sqlast.AggNone, nil, nil, nil, false
			}
		}
		return c.Scalar.Agg, c.Scalar.Path, c.Scalar.Left, filter, true
	}
	return c.Agg, c.Path, nil, c.AggFilter, c.Agg != sqlast.AggNone
}

func isDirectAggSelect(sel *sqlast.SelectStmt) bool {
	for i := range sel.Columns {
		if _, _, _, _, ok := multiAggColSpec(&sel.Columns[i]); ok {
			return true
		}
	}
	return false
}

func lowerMultiAggItem(wb *durableWhereBuilder, c *sqlast.ResultColumn) (exprjit.AggSpec, durableMultiAggCol, int, bool) {
	if c.AggDistinct || c.Window != nil {
		return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
	}
	agg, path, scalar, filter, isAgg := multiAggColSpec(c)
	if !isAgg {
		return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
	}
	var filtCond int32 = -1
	if filter != nil {
		var okF bool
		filtCond, okF = wb.lowerWithJSONB(filter)
		if !okF {
			return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
		}
	}
	if agg == sqlast.AggCount && path == nil && scalar == nil {
		if filter == nil {
			return exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1}, durableMultiAggCol{agg: agg, isStar: true}, -1, true
		}
		one, ok1 := wb.push(exprjit.ConstI64(1))
		zero, ok2 := wb.push(exprjit.ConstI64(0))
		if !ok1 || !ok2 {
			return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
		}
		b1, okB1 := wb.pushBound(durableBoundNode{kind: dBoundConstI64, constI: 1})
		b0, okB0 := wb.pushBound(durableBoundNode{kind: dBoundConstI64, constI: 0})
		selNode, okS := wb.push(exprjit.Ternary(exprjit.OpSelect, filtCond, one, zero))
		selBound, okSB := wb.pushBound(durableBoundNode{kind: dBoundSelectI64, a: b1, b: b0})
		if !okB1 || !okB0 || !okS || !okSB {
			return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
		}
		return exprjit.AggSpec{Op: exprjit.AggSumI64, ValueNode: selNode},
			durableMultiAggCol{agg: agg, isStar: true, isFilteredCount: true}, selBound, true
	}
	var ev durableExprVal
	var ok bool
	var isDecimal bool
	var colPhys int
	if scalar != nil {
		ev, ok = wb.lowerScalar(scalar, false)
	} else {
		var typ columnbatch.ColType
		ev.node, ev.bound, colPhys, typ, ok = wb.colNodeWithPhys(path)
		if ok {
			switch typ {
			case columnbatch.TypeFloat64:
				ev.isFloat = true
			case columnbatch.TypeDecimal:
				if agg == sqlast.AggAvg {
					return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
				}
				isDecimal = true
			case columnbatch.TypeInt64:
			case columnbatch.TypeBool:
				if agg != sqlast.AggCount {
					return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
				}
			default:
				return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
			}
		}
	}
	if !ok {
		return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
	}
	if filter != nil {
		nv, okN := wb.nullVal(ev.isFloat)
		if !okN {
			return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
		}
		op, bk := exprjit.OpSelect, dBoundSelectI64
		if ev.isFloat {
			op, bk = exprjit.OpF64Select, dBoundSelectF64
		}
		sn, okS := wb.push(exprjit.Ternary(op, filtCond, ev.node, nv.node))
		sb, okSB := wb.pushBound(durableBoundNode{kind: bk, a: ev.bound, b: nv.bound})
		if !okS || !okSB {
			return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
		}
		ev.node, ev.bound = sn, sb
	}
	op, okOp := aggOpForKind(agg, ev.isFloat)
	if !okOp {
		return exprjit.AggSpec{}, durableMultiAggCol{}, -1, false
	}
	return exprjit.AggSpec{Op: op, ValueNode: ev.node},
		durableMultiAggCol{agg: agg, isFloat: ev.isFloat, isDecimal: isDecimal, colPos: colPhys}, ev.bound, true
}

func (sc *directColumnarScan) planMultiAgg(s *stmt, cSchema *query.ColumnarSchema, colKinds []typedColumnKind, sel *sqlast.SelectStmt, headers []string) ([]int, bool) {
	width := len(sel.Columns)
	if width == 0 || width > exprjit.MaxAggs || width != len(headers) {
		return nil, false
	}
	wb := durableWhereBuilder{s: s, cSchema: cSchema, colKinds: colKinds, allowInSets: true, ext: durableWhereExtForSelect(s, cSchema, sel)}
	filtNode := -1
	if sel.Where != nil {
		fn, ok := wb.lowerWithJSONB(sel.Where)
		if !ok {
			return nil, false
		}
		filtNode = int(fn)
	}
	jitAggs := make([]exprjit.AggSpec, width)
	aggSpecs := make([]durableMultiAggCol, width)
	aggBounds := make([]int, width)
	for i := range width {
		var ok bool
		jitAggs[i], aggSpecs[i], aggBounds[i], ok = lowerMultiAggItem(&wb, &sel.Columns[i])
		if !ok {
			return nil, false
		}
	}
	if !wb.extValid() {
		return nil, false
	}
	// SinkMultiAgg requires at least one column in NumCols and at least one
	// physical column in scanCols so ensureCols loads cc.rows.
	if len(wb.exprPhys) == 0 || len(wb.scanCols) == 0 {
		dummy := -1
		for i, typ := range cSchema.Types {
			if typ == columnbatch.TypeInt64 || typ == columnbatch.TypeFloat64 {
				dummy = i
				break
			}
		}
		if dummy < 0 {
			return nil, false
		}
		if len(wb.exprPhys) == 0 {
			wb.exprPhys = append(wb.exprPhys, dummy)
		}
		if len(wb.scanCols) == 0 {
			wb.scanCols = append(wb.scanCols, dummy)
		}
	}
	var prog durableExprProg
	if !prog.init(exprjit.Program{
		Nodes: wb.nodes, NumCols: len(wb.exprPhys),
		FilterNode: filtNode, ValueNode: -1, GroupCol: -1,
		Sink: exprjit.SinkMultiAgg, FloatMode: exprjit.FloatStrict,
		Aggs: jitAggs,
	}) {
		return nil, false
	}
	scanCols := wb.scanCols
	slices.Sort(scanCols)
	for i := range aggSpecs {
		if aggSpecs[i].isDecimal {
			aggSpecs[i].colPos = slices.Index(scanCols, aggSpecs[i].colPos)
		}
	}
	aggCols := remapIndices(wb.exprPhys, scanCols)
	if len(wb.extArrays()) > 0 {
		aggCols = remapWhereArrayCols(wb.exprPhys, scanCols)
	}
	sc.multiAgg = &durableMultiAggPlan{
		prog:          prog,
		cols:          aggCols,
		colKinds:      wb.exprKinds,
		floatCols:     remapIndices(wb.floatPhys, scanCols),
		maxPrec:       wb.maxI64Prec,
		params:        wb.params,
		decs:          remapDecBinds(wb.decs, scanCols),
		temporalBinds: wb.temporalBinds,
		uuidBinds:     wb.uuidBinds,
		nowBinds:      wb.nowBinds,
		maxTruncUnit:  wb.maxTruncUnit,
		strCols:       remapIndices(wb.strPhys, scanCols),
		strTgts:       wb.strTgts,
		probeSets:     remapProbeSets(wb.probeSets, scanCols),
		bitsets:       remapBitsets(wb.bitsets, scanCols),
		arrays:        wb.extArrays(),
		strProbes:     wb.extStrProbes(),
		bounds:        remapBounds(wb.bounds, scanCols),
		aggBounds:     aggBounds,
		aggSpecs:      aggSpecs,
		usesFilter:    sel.Where != nil,
	}
	return scanCols, true
}

func (sc *directColumnarScan) evalProjections(args []any, colOIDs []int32, nRows int) bool {
	cc := &sc.cache
	nWords := columnbatch.NullWords(nRows)
	for j := range sc.projs {
		pp := &sc.projs[j]
		oid := colOIDs[pp.outColIdx]
		if pp.isFloat {
			if oid != pgDirectOIDFloat8 {
				return false
			}
		} else if oid != pgDirectOIDInt8 && oid != pgDirectOIDInt4 && oid != pgDirectOIDInt2 && oid != pgDirectOIDFloat8 {
			return false
		}
		if !floatColsClean(cc, pp.floatCols) || (pp.maxPrec && !intColsWithinF64Prec(cc, pp.cols)) {
			return false
		}
		in := durableWhereInputPool.Get()
		ok := bindDurableParams(pp.params, args, in)
		if ok && len(pp.bounds) > 0 {
			if cap(sc.boundBuf) < len(pp.bounds) {
				sc.boundBuf = make([]durableBoundInterval, len(pp.bounds))
			}
			sc.boundBuf = sc.boundBuf[:len(pp.bounds)]
			ok = evalBoundNodes(pp.bounds, cc, in, sc.boundBuf)
		}
		if !ok {
			durableWhereInputPool.Put(in)
			return false
		}
		in.RowCount = nRows
		anyNulls, okCols := bindDurableInputCols(cc, pp.cols, in)
		if !okCols {
			durableWhereInputPool.Put(in)
			return false
		}
		out := &pp.out
		if pp.isFloat {
			if cap(out.floats) < nRows {
				out.floats = make([]float64, nRows)
			}
			out.floats = out.floats[:nRows]
			in.OutF64 = out.floats
		} else {
			if cap(out.ints) < nRows {
				out.ints = make([]int64, nRows)
			}
			out.ints = out.ints[:nRows]
			in.OutI64 = out.ints
		}
		needNulls := anyNulls || pp.hasNullSynth
		if needNulls {
			if cap(out.nulls) < nWords {
				out.nulls = make([]uint64, nWords)
			}
			out.nulls = out.nulls[:nWords]
			in.OutNulls = out.nulls
		}
		var res exprjit.EvalResult
		pp.prog.applyColRanges(cc, pp.cols)
		err := pp.prog.eval(in, &res)
		durableWhereInputPool.Put(in)
		if err != nil {
			return false
		}
		out.hasNulls = needNulls && res.Count < uint64(nRows)
		if !pp.isFloat && pp.checkRoot >= 0 && pp.checkRoot < len(pp.bounds) && pp.checkRoot < len(sc.boundBuf) {
			iv := sc.boundBuf[pp.checkRoot]
			if !iv.isNull {
				out.loI64, out.hiI64, out.hasMinMax = iv.loI, iv.hiI, true
			} else {
				out.loI64, out.hiI64, out.hasMinMax = 0, 0, false
			}
		} else {
			out.hasMinMax = false
		}
	}
	return true
}

func (sc *directColumnarScan) execMultiAgg(dst []byte, colOIDs []int32, formats []int16, args []any) ([]byte, int64, bool) {
	mp := sc.multiAgg
	cc := &sc.cache
	var res exprjit.EvalResult
	if sc.table != nil {
		if !cc.ensureCols(sc.table, false) {
			return dst, 0, false
		}
	} else {
		cc.rows = 0
	}
	if cc.rows > 0 {
		in := durableWhereInputPool.Get()
		ok := prepareDurableEvalInputTyped(
			cc, mp.cols, mp.colKinds, mp.floatCols, true, mp.maxPrec,
			mp.params, mp.decs, mp.temporalBinds, mp.uuidBinds, mp.nowBinds, mp.maxTruncUnit, sc.curNowMicros,
			mp.strCols, mp.strTgts, mp.bounds,
			&sc.boundBuf, &sc.strTargetBuf, args, in,
		) && bindDurableInSets(mp.probeSets, mp.bitsets, cc, args, in) &&
			bindDurableArrayWhere(sc.table, mp.arrays, cc, args, in, &sc.arrayNeedsReplan) &&
			bindDurableStrProbes(mp.strProbes, args, in)
		if ok {
			for ai, sp := range mp.aggSpecs {
				if ((sp.agg == sqlast.AggSum || sp.agg == sqlast.AggAvg) && !sp.isFloat) || sp.isFilteredCount {
					iv := &sc.boundBuf[mp.aggBounds[ai]]
					if !iv.isNull && !sumFitsInt64(iv.loI, iv.hiI, cc.rows) {
						ok = false
						break
					}
				}
			}
		}
		if !ok {
			durableWhereInputPool.Put(in)
			return dst, 0, false
		}
		mp.prog.applyColRanges(cc, mp.cols)
		err := mp.prog.eval(in, &res)
		durableWhereInputPool.Put(in)
		if err != nil {
			return dst, 0, false
		}
	}
	var aggKinds [exprjit.MaxAggs]sqlast.AggKind
	var aggFloats [exprjit.MaxAggs]bool
	for ai, sp := range mp.aggSpecs {
		aggKinds[ai], aggFloats[ai] = sp.agg, sp.isFloat
	}
	if !validateMultiAggFloatResults(aggKinds[:len(mp.aggSpecs)], aggFloats[:len(mp.aggSpecs)], &res) {
		return dst, 0, false
	}
	baseLen := len(dst)
	out, rowStart := pgv3enc.BeginDataRow(dst, uint16(len(colOIDs)))
	for i, sp := range mp.aggSpecs {
		var scale int8
		if sp.isDecimal {
			scale = cc.cols[sp.colPos].scale
		}
		var ok bool
		if sp.isFilteredCount {
			out, ok = appendPGDirectInt64(out, res.AggResults[i].SumI64, colOIDs[i], pgDirectFormatFor(formats, i))
		} else {
			out, ok = appendPGDirectMultiAggCell(out, sp.agg, sp.isFloat, sp.isDecimal, scale, &res.AggResults[i], colOIDs[i], pgDirectFormatFor(formats, i))
		}
		if !ok {
			return dst[:baseLen], 0, false
		}
	}
	return pgv3enc.FinishDataRow(out, rowStart), 1, true
}
