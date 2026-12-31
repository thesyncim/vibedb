package driver

import (
	"context"
	"math"
	"math/bits"

	"github.com/thesyncim/vibecodec/pipe"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/pgv3enc"
)

func addI64Exact(a, b int64) (int64, bool) { r := a + b; return r, ((r ^ a) & (r ^ b)) >= 0 }
func subI64Exact(a, b int64) (int64, bool) { r := a - b; return r, ((a ^ b) & (a ^ r)) >= 0 }
func absU64(v int64) uint64 {
	if v < 0 {
		return 0 - uint64(v)
	}
	return uint64(v)
}

func mulI64Exact(a, b int64) (int64, bool) {
	hi, lo := bits.Mul64(absU64(a), absU64(b))
	if hi != 0 {
		return 0, false
	}
	if (a < 0) != (b < 0) {
		return -int64(lo), lo <= 1<<63
	}
	return int64(lo), lo <= math.MaxInt64
}

func mulIntervalExact(aLo, aHi, bLo, bHi int64) (int64, int64, bool) {
	c0, ok0 := mulI64Exact(aLo, bLo)
	c1, ok1 := mulI64Exact(aLo, bHi)
	c2, ok2 := mulI64Exact(aHi, bLo)
	c3, ok3 := mulI64Exact(aHi, bHi)
	return min(c0, c1, c2, c3), max(c0, c1, c2, c3), ok0 && ok1 && ok2 && ok3
}

func sumFitsInt64(lo, hi int64, rows int) bool {
	if rows <= 0 {
		return true
	}
	h, l := bits.Mul64(max(absU64(lo), absU64(hi)), uint64(rows))
	return h == 0 && l <= math.MaxInt64
}

func (d *memoryColumns) resolveDirectColSlots(cols []sqlast.ResultColumn, buf []int) ([]int, bool) {
	slots := buf[:0]
	if len(cols) > len(buf) {
		slots = make([]int, 0, len(cols))
	}
	for i := range cols {
		s := d.colSlot(cols[i].Path)
		if s < 0 {
			return nil, false
		}
		slots = append(slots, s)
	}
	return slots, true
}

func (d *memoryColumns) singleIntAggSlot(cols []sqlast.ResultColumn, keySlot int) (int, bool) {
	valSlot := -1
	for i := range cols {
		col := &cols[i]
		switch col.Agg {
		case sqlast.AggNone:
			if keySlot < 0 || d.colSlot(col.Path) != keySlot {
				return -1, false
			}
		case sqlast.AggCount:
			if col.Path != nil && !d.isIntCol(d.colSlot(col.Path)) {
				return -1, false
			}
		case sqlast.AggSum, sqlast.AggMin, sqlast.AggMax, sqlast.AggAvg:
			s := d.colSlot(col.Path)
			if !d.isIntCol(s) {
				return -1, false
			}
			if valSlot < 0 {
				valSlot = s
			} else if valSlot != s {
				return -1, false
			}
		default:
			return -1, false
		}
	}
	return valSlot, true
}

func appendPGDirectAgg(dst []byte, agg sqlast.AggKind, cnt uint64, sum, minV, maxV int64, oid int32, fmtCode int16) ([]byte, bool) {
	switch agg {
	case sqlast.AggCount:
		return appendPGDirectInt64(dst, int64(cnt), oid, fmtCode)
	case sqlast.AggSum:
		return appendPGDirectInt64(dst, sum, oid, fmtCode)
	case sqlast.AggMin:
		return appendPGDirectInt64(dst, minV, oid, fmtCode)
	case sqlast.AggMax:
		return appendPGDirectInt64(dst, maxV, oid, fmtCode)
	case sqlast.AggAvg:
		return appendPGDirectFloat64(dst, float64(sum)/float64(cnt), oid, fmtCode)
	default:
		return dst, false
	}
}

func (d *memoryColumns) ensureAggDummyCol(exec *MemoryFastExecutor, numCols int) (int, bool) {
	if numCols != 0 {
		return numCols, true
	}
	col := d.primary
	if !d.isIntCol(col) {
		col = d.firstCodeCol()
	}
	if col < 0 {
		return 0, false
	}
	exec.wireCols[0] = col
	return 1, true
}

func (p *Prepared) writeMemoryDirectAgg(ctx context.Context, dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, sel *sqlast.SelectStmt, colOIDs []int32, formats []int16, args []any, exec *MemoryFastExecutor) ([]byte, int64, bool, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return dst[:baseLen], 0, true, p.fail(err)
	}
	width := len(sel.Columns)

	// Unfiltered SELECT COUNT(*) is O(1).
	if width == 1 && sel.Where == nil && sel.Columns[0].Agg == sqlast.AggCount && sel.Columns[0].Path == nil && sel.Columns[0].AggFilter == nil {
		dst, start := pgv3enc.BeginDataRow(dst, 1)
		var ok bool
		dst, ok = appendPGDirectInt64(dst, int64(tbl.rows.count), colOIDs[0], pgDirectFormatFor(formats, 0))
		if !ok {
			return dst[:baseLen], 0, false, nil
		}
		return pgv3enc.FinishDataRow(dst, start), 1, true, nil
	}

	if exec == nil {
		return dst[:baseLen], 0, false, nil
	}
	// Support single integer aggregate column (plus any number of COUNT(*)/COUNT(intCol)).
	hasScalarOrFilter := false
	for i := range width {
		if sel.Columns[i].Scalar != nil || sel.Columns[i].AggFilter != nil {
			hasScalarOrFilter = true
			break
		}
	}
	if !hasScalarOrFilter {
		if valSlot, ok := d.singleIntAggSlot(sel.Columns, -1); ok {
			if out, n, handled, err := writeMemoryDirectSingleIntAgg(dst, baseLen, tbl, d, sel, colOIDs, formats, args, exec, valSlot); handled || err != nil {
				return out, n, handled, err
			}
		}
	}

	// Fused multi-column / computed-expression SinkMultiAgg path.
	return writeMemoryDirectMultiAgg(dst, baseLen, tbl, d, sel, colOIDs, formats, args, exec)
}

func appendPGDirectAggOrNull(dst []byte, agg sqlast.AggKind, cnt uint64, sum, minV, maxV int64, oid int32, fmtCode int16) ([]byte, bool) {
	if agg != sqlast.AggCount && cnt == 0 {
		return pgv3enc.AppendNull(dst), true
	}
	return appendPGDirectAgg(dst, agg, cnt, sum, minV, maxV, oid, fmtCode)
}

func evalAndWriteDirectAggRow(dst []byte, baseLen int, tbl *tempTable, sel *sqlast.SelectStmt, colOIDs []int32, formats []int16, exec *MemoryFastExecutor, numCols, nBitsets int, multi bool) ([]byte, int64, bool, error) {
	var nulls [exprjit.MaxCols][]uint64
	var res exprjit.EvalResult
	if err := exec.evalExprWithArgs(tbl, exec.wireCols[:numCols], nulls, &exec.wireProg, &exec.wireParams, &exec.wireBitsets, &exec.wireBitsetBits, nBitsets, &res); err != nil {
		return dst[:baseLen], 0, false, nil
	}
	width := len(sel.Columns)
	dst, start := pgv3enc.BeginDataRow(dst, uint16(width))
	for i := range width {
		var ok bool
		if multi {
			agg, _, _, _ := colAggSpec(&sel.Columns[i])
			ar := &res.AggResults[i]
			dst, ok = appendPGDirectAggOrNull(dst, agg, ar.Count, ar.SumI64, ar.MinI64, ar.MaxI64, colOIDs[i], pgDirectFormatFor(formats, i))
		} else {
			dst, ok = appendPGDirectAggOrNull(dst, sel.Columns[i].Agg, res.Count, res.Sum, res.Min, res.Max, colOIDs[i], pgDirectFormatFor(formats, i))
		}
		if !ok {
			return dst[:baseLen], 0, false, nil
		}
	}
	return pgv3enc.FinishDataRow(dst, start), 1, true, nil
}

func writeMemoryDirectSingleIntAgg(dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, sel *sqlast.SelectStmt, colOIDs []int32, formats []int16, args []any, exec *MemoryFastExecutor, valSlot int) ([]byte, int64, bool, error) {
	width := len(sel.Columns)
	filtNode, numCols, nBitsets, ok := d.compileFilterExpr(sel.Where, args, tbl.rows.first, tbl.rows.count, exec)
	if !ok {
		return dst[:baseLen], 0, false, nil
	}
	var sink exprjit.SinkKind
	valNode := -1
	if valSlot < 0 {
		if matchAll, isConst := constBoolFilterResult(exec, numCols, filtNode); isConst {
			cnt := uint64(0)
			if matchAll {
				cnt = uint64(tbl.rows.count)
			}
			dst, start := pgv3enc.BeginDataRow(dst, uint16(width))
			for i := range width {
				if dst, ok = appendPGDirectAgg(dst, sel.Columns[i].Agg, cnt, 0, 0, 0, colOIDs[i], pgDirectFormatFor(formats, i)); !ok {
					return dst[:baseLen], 0, false, nil
				}
			}
			return pgv3enc.FinishDataRow(dst, start), 1, true, nil
		}
		sink = exprjit.SinkCount
		if numCols, ok = d.ensureAggDummyCol(exec, numCols); !ok {
			return dst[:baseLen], 0, false, nil
		}
	} else {
		hasSumOrAvg := false
		for i := range width {
			if sel.Columns[i].Agg == sqlast.AggSum || sel.Columns[i].Agg == sqlast.AggAvg {
				hasSumOrAvg = true
				break
			}
		}
		if hasSumOrAvg {
			lo, hi, okB := d.intColBounds(valSlot, tbl.rows.first, tbl.rows.count)
			if !okB || !sumFitsInt64(lo, hi, tbl.rows.count) {
				return dst[:baseLen], 0, false, nil
			}
		}
		sink = exprjit.SinkSumI64
		for i := range width {
			if sel.Columns[i].Agg == sqlast.AggMin || sel.Columns[i].Agg == sqlast.AggMax {
				sink = exprjit.SinkMinMaxSumCount
				break
			}
		}
		found := -1
		for i := range numCols {
			if exec.wireCols[i] == valSlot {
				found = i
				break
			}
		}
		if found < 0 {
			if numCols >= exprjit.MaxCols {
				return dst[:baseLen], 0, false, nil
			}
			found = numCols
			exec.wireCols[numCols] = valSlot
			numCols++
		}
		valNode = len(exec.optNodes)
		if valNode >= exprjit.MaxOps {
			return dst[:baseLen], 0, false, nil
		}
		exec.optNodes = append(exec.optNodes, exprjit.ColRef(uint8(found)))
	}
	exec.wireProg = exprjit.Program{Nodes: exec.optNodes, NumCols: numCols, FilterNode: filtNode, ValueNode: valNode, Sink: sink}
	return evalAndWriteDirectAggRow(dst, baseLen, tbl, sel, colOIDs, formats, exec, numCols, nBitsets, false)
}

func memoryColAggSpec(c *sqlast.ResultColumn) (agg sqlast.AggKind, path *sqlast.PathExpr, scalar *sqlast.ScalarExpr, filter *sqlast.Expr, ok bool) {
	if c.Scalar != nil {
		if c.Scalar.Kind != sqlast.ScalarAggregate || c.Scalar.TypedConstant || len(c.Scalar.Whens) != 0 {
			return sqlast.AggNone, nil, nil, nil, false
		}
		filter = c.AggFilter
		if c.Scalar.Right != nil {
			if filter != nil {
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

func (b *memoryExprBuilder) lowerAggSpec(col *sqlast.ResultColumn, tbl *tempTable, allowFloat bool) (spec exprjit.AggSpec, agg sqlast.AggKind, isFloat, isCountFilter, ok bool) {
	var path *sqlast.PathExpr
	var scalar *sqlast.ScalarExpr
	var filter *sqlast.Expr
	agg, path, scalar, filter, ok = memoryColAggSpec(col)
	if !ok {
		return exprjit.AggSpec{}, sqlast.AggNone, false, false, false
	}
	if agg == sqlast.AggCount && path == nil && scalar == nil {
		if filter == nil {
			return exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1}, agg, false, false, true
		}
		condNode, okC := b.lowerPred(filter)
		one, ok1 := b.push(exprjit.ConstI64(1))
		zero, ok2 := b.push(exprjit.ConstI64(0))
		if !okC || !ok1 || !ok2 {
			return exprjit.AggSpec{}, sqlast.AggNone, false, false, false
		}
		selNode, okS := b.push(exprjit.Ternary(exprjit.OpSelect, condNode, one, zero))
		return exprjit.AggSpec{Op: exprjit.AggSumI64, ValueNode: selNode}, agg, false, true, okS
	}
	var ev memoryExprVal
	if scalar != nil {
		ev, ok = b.lowerScalarVal(scalar, false)
	} else if slot := b.d.colSlot(path); agg == sqlast.AggCount {
		ev.node, ok = b.colNode(slot, true)
	} else if ev.loI, ev.hiI, ok = b.d.intColBounds(slot, tbl.rows.first, tbl.rows.count); ok {
		ev.node, ok = b.colNode(slot, false)
	}
	if !ok || (!allowFloat && ev.isFloat) {
		return exprjit.AggSpec{}, sqlast.AggNone, false, false, false
	}
	if (agg == sqlast.AggSum || agg == sqlast.AggAvg) && !ev.isFloat && !sumFitsInt64(ev.loI, ev.hiI, tbl.rows.count) {
		return exprjit.AggSpec{}, sqlast.AggNone, false, false, false
	}
	valNode := ev.node
	if filter != nil {
		condNode, okC := b.lowerPred(filter)
		nl, okL := b.nullNode(ev.isFloat)
		if !okC || !okL {
			return exprjit.AggSpec{}, sqlast.AggNone, false, false, false
		}
		selOp := exprjit.OpSelect
		if ev.isFloat {
			selOp = exprjit.OpF64Select
		}
		valNode, ok = b.push(exprjit.Ternary(selOp, condNode, ev.node, nl))
		if !ok {
			return exprjit.AggSpec{}, sqlast.AggNone, false, false, false
		}
	}
	op, okOp := aggOpForKind(agg, ev.isFloat)
	if !okOp {
		return exprjit.AggSpec{}, sqlast.AggNone, false, false, false
	}
	return exprjit.AggSpec{Op: op, ValueNode: valNode}, agg, ev.isFloat, false, true
}

func writeMemoryDirectMultiAgg(dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, sel *sqlast.SelectStmt, colOIDs []int32, formats []int16, args []any, exec *MemoryFastExecutor) ([]byte, int64, bool, error) {
	width := len(sel.Columns)
	if width > exprjit.MaxAggs {
		return dst[:baseLen], 0, false, nil
	}
	b := d.newExprBuilder(args, tbl.rows.first, tbl.rows.count, exec)
	filtNode := -1
	if sel.Where != nil {
		fn, ok := b.lowerPred(sel.Where)
		if !ok {
			return dst[:baseLen], 0, false, nil
		}
		filtNode = int(fn)
	}
	var aggKinds [exprjit.MaxAggs]sqlast.AggKind
	var aggFloats [exprjit.MaxAggs]bool
	var countFilterMask uint16
	for i := range width {
		spec, agg, isF, isCF, ok := b.lowerAggSpec(&sel.Columns[i], tbl, true)
		if !ok {
			return dst[:baseLen], 0, false, nil
		}
		aggKinds[i] = agg
		aggFloats[i] = isF
		if isCF {
			countFilterMask |= uint16(1) << uint(i)
		}
		exec.wireAggs[i] = spec
	}
	var ok bool
	origNumCols := b.numCols
	if b.numCols, ok = d.ensureAggDummyCol(exec, b.numCols); !ok {
		return dst[:baseLen], 0, false, nil
	}
	if origNumCols == 0 {
		b.colMap[0] = exec.wireCols[0]
	}
	exec.optNodes = b.nodes
	exec.wireProg = exprjit.Program{Nodes: exec.optNodes, NumCols: b.numCols, FilterNode: filtNode, ValueNode: -1, Sink: exprjit.SinkMultiAgg, FloatMode: exprjit.FloatStrict, Aggs: exec.wireAggs[:width]}
	if !b.usesFloat && !b.usesStrKeys && countFilterMask == 0 {
		return evalAndWriteDirectAggRow(dst, baseLen, tbl, sel, colOIDs, formats, exec, b.numCols, b.nBitsets, true)
	}
	in := durableWhereInputPool.Get()
	defer durableWhereInputPool.Put(in)
	in.RowCount = tbl.rows.count
	in.ParamsI64 = exec.wireParams
	in.ParamsF64 = b.f64Params
	for s := range b.nBitsets {
		in.Bitsets[s], in.BitsetSlotsBits[s] = exec.wireBitsets[s][:], exec.wireBitsetBits[s]
	}
	for c := range b.numCols {
		buf, okD := tbl.rows.decodeInt64ColumnInto(b.colMap[c], exec.cols[c])
		if !okD {
			return dst[:baseLen], 0, false, nil
		}
		exec.cols[c], in.Cols[c] = buf, buf
	}
	if b.usesStrKeys {
		ms := memoryF64ScratchPool.Get()
		defer memoryF64ScratchPool.Put(ms)
		if !b.populateStrKeys(ms, in) {
			return dst[:baseLen], 0, false, nil
		}
	}
	var res exprjit.EvalResult
	applyMemoryColRanges(&exec.wireProg, d, tbl.rows.first, tbl.rows.count, b.colMap[:b.numCols], &exec.wireColRanges)
	if err := exec.ensureJIT().Eval(&exec.wireProg, in, &res); err != nil {
		return dst[:baseLen], 0, false, nil
	}
	if !validateMultiAggFloatResults(aggKinds[:width], aggFloats[:width], &res) {
		return dst[:baseLen], 0, false, nil
	}
	dst, start := pgv3enc.BeginDataRow(dst, uint16(width))
	for i := range width {
		var okC bool
		if countFilterMask&(uint16(1)<<uint(i)) != 0 {
			dst, okC = appendPGDirectInt64(dst, res.AggResults[i].SumI64, colOIDs[i], pgDirectFormatFor(formats, i))
		} else {
			dst, okC = appendPGDirectMultiAggCell(dst, aggKinds[i], aggFloats[i], false, 0, &res.AggResults[i], colOIDs[i], pgDirectFormatFor(formats, i))
		}
		if !okC {
			return dst[:baseLen], 0, false, nil
		}
	}
	return pgv3enc.FinishDataRow(dst, start), 1, true, nil
}

func (p *Prepared) writeMemoryDirectGroupBy(ctx context.Context, dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, sel *sqlast.SelectStmt, colOIDs []int32, formats []int16, args []any, anyFallible bool, exec *MemoryFastExecutor, flush func([]byte) error) ([]byte, int64, bool, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return dst[:baseLen], 0, true, p.fail(err)
	}
	if len(sel.GroupBy) == 1 {
		keySlot := d.colSlot(sel.GroupBy[0])
		if keySlot < 0 || (keySlot == d.primary && d.keys != nil) {
			return dst[:baseLen], 0, false, nil
		}
		hasFilter := false
		for i := range sel.Columns {
			if sel.Columns[i].AggFilter != nil {
				hasFilter = true
				break
			}
		}
		if !hasFilter {
			if valSlot, ok := d.singleIntAggSlot(sel.Columns, keySlot); ok {
				return writeMemoryDirectRadixGroupBy(dst, baseLen, tbl, d, sel, colOIDs, formats, args, anyFallible, exec, flush, keySlot, valSlot)
			}
		}
	}
	return writeMemoryDirectHashGroupMultiAgg(dst, baseLen, tbl, d, sel, colOIDs, formats, args, anyFallible, exec, flush)
}

func writeMemoryDirectRadixGroupBy(dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, sel *sqlast.SelectStmt, colOIDs []int32, formats []int16, args []any, anyFallible bool, exec *MemoryFastExecutor, flush func([]byte) error, keySlot, valSlot int) ([]byte, int64, bool, error) {
	if valSlot >= 0 {
		hasSumOrAvg := false
		for i := range sel.Columns {
			if sel.Columns[i].Agg == sqlast.AggSum || sel.Columns[i].Agg == sqlast.AggAvg {
				hasSumOrAvg = true
				break
			}
		}
		if hasSumOrAvg {
			lo, hi, okB := d.intColBounds(valSlot, tbl.rows.first, tbl.rows.count)
			if !okB || !sumFitsInt64(lo, hi, tbl.rows.count) {
				return dst[:baseLen], 0, false, nil
			}
		}
	} else {
		valSlot = keySlot
	}
	var groups []pipe.GroupAgg
	var err error
	if sel.Where != nil {
		filterIdxs, fok := d.evalDirectFilterIndices(sel.Where, args, tbl, exec)
		if !fok {
			return dst[:baseLen], 0, false, nil
		}
		groups, err = exec.GroupByRadixFilteredInto(tbl, keySlot, valSlot, filterIdxs)
	} else {
		groups, err = exec.GroupByRadixInto(tbl, keySlot, valSlot, nil, nil)
	}
	if err != nil {
		return dst[:baseLen], 0, false, nil
	}
	width := len(sel.Columns)
	keyDict := d.fields[keySlot].text
	flushedAny := false
	for outRow := range len(groups) {
		var rows int64
		var handled, stop bool
		if dst, rows, handled, stop, err = maybeFlushPGDirect(dst, baseLen, outRow, anyFallible, &flushedAny, flush); stop {
			return dst, rows, handled, err
		}
		g := &groups[outRow]
		var start int
		dst, start = pgv3enc.BeginDataRow(dst, uint16(width))
		for i := range width {
			oid, fmtCode, col := colOIDs[i], pgDirectFormatFor(formats, i), &sel.Columns[i]
			var ok bool
			if col.Agg == sqlast.AggNone {
				if keyDict != nil {
					if int(uint64(g.Key)) >= len(keyDict.values) {
						return dst[:baseLen], 0, false, nil
					}
					s, _ := keyDict.values[uint64(g.Key)].Text()
					dst, ok = appendPGDirectText(dst, byteview.Bytes(s), oid, fmtCode)
				} else {
					dst, ok = appendPGDirectInt64(dst, g.Key, oid, fmtCode)
				}
			} else {
				dst, ok = appendPGDirectAgg(dst, col.Agg, uint64(g.Count), g.Sum, g.Min, g.Max, oid, fmtCode)
			}
			if !ok {
				return rollbackPGDirect(dst, baseLen, start, outRow, flushedAny)
			}
		}
		if len(dst)-start-1 > pgDirectMaxDataRowBytes {
			return dst[:baseLen], 0, false, nil
		}
		dst = pgv3enc.FinishDataRow(dst, start)
	}
	return dst, int64(len(groups)), true, nil
}

type memoryGroupOutCol struct {
	isKey         bool
	isCountFilter bool
	keyIdx        int
	keySlot       int
	aggIdx        int
	agg           sqlast.AggKind
}

func buildMemoryGroupMultiAggProg(
	b *memoryExprBuilder, d *memoryColumns, tbl *tempTable, sel *sqlast.SelectStmt,
	grpSlots [2]int, is2Col bool, outCols []memoryGroupOutCol, aggBuf []exprjit.AggSpec,
) (grpExpr0, grpExpr1, filtNode, nAggs int, ok bool) {
	n0, ok0 := b.colNode(grpSlots[0], true)
	if !ok0 {
		return 0, -1, -1, 0, false
	}
	grpExpr0, grpExpr1 = int(b.nodes[n0].Col), -1
	if is2Col {
		n1, ok1 := b.colNode(grpSlots[1], true)
		if !ok1 {
			return 0, -1, -1, 0, false
		}
		grpExpr1 = int(b.nodes[n1].Col)
	}
	filtNode = -1
	if sel.Where != nil {
		fn, okW := b.lowerPred(sel.Where)
		if !okW {
			return 0, -1, -1, 0, false
		}
		filtNode = int(fn)
	}
	for i := range sel.Columns {
		c := &sel.Columns[i]
		_, _, _, _, isAgg := memoryColAggSpec(c)
		if !isAgg {
			slot := d.colSlot(c.Path)
			if slot == grpSlots[0] {
				outCols[i] = memoryGroupOutCol{isKey: true, keyIdx: 0, keySlot: slot}
			} else if is2Col && slot == grpSlots[1] {
				outCols[i] = memoryGroupOutCol{isKey: true, keyIdx: 1, keySlot: slot}
			} else {
				return 0, -1, -1, 0, false
			}
			continue
		}
		if nAggs >= exprjit.MaxAggs {
			return 0, -1, -1, 0, false
		}
		spec, agg, _, isCF, okA := b.lowerAggSpec(c, tbl, false)
		if !okA {
			return 0, -1, -1, 0, false
		}
		aggBuf[nAggs] = spec
		outCols[i] = memoryGroupOutCol{aggIdx: nAggs, agg: agg, isCountFilter: isCF}
		nAggs++
	}
	if nAggs == 0 {
		aggBuf[0] = exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1}
		nAggs = 1
	}
	return grpExpr0, grpExpr1, filtNode, nAggs, true
}

func writeMemoryDirectHashGroupMultiAgg(
	dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, sel *sqlast.SelectStmt,
	colOIDs []int32, formats []int16, args []any, anyFallible bool, exec *MemoryFastExecutor, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	is2Col := len(sel.GroupBy) == 2
	var grpSlots [2]int
	grpSlots[0] = d.colSlot(sel.GroupBy[0])
	if !d.isCodeCol(grpSlots[0]) {
		return dst[:baseLen], 0, false, nil
	}
	grpSlots[1] = -1
	if is2Col {
		grpSlots[1] = d.colSlot(sel.GroupBy[1])
		if !d.isCodeCol(grpSlots[1]) {
			return dst[:baseLen], 0, false, nil
		}
	}
	if tbl.rows.count == 0 {
		return dst, 0, true, nil
	}
	width := len(sel.Columns)
	var outColsBuf [16]memoryGroupOutCol
	outCols := outColsBuf[:0]
	if width <= len(outColsBuf) {
		outCols = outColsBuf[:width]
	} else {
		outCols = make([]memoryGroupOutCol, width)
	}
	b := d.newExprBuilder(args, tbl.rows.first, tbl.rows.count, exec)
	grpExpr0, grpExpr1, filtNode, nAggs, ok := buildMemoryGroupMultiAggProg(&b, d, tbl, sel, grpSlots, is2Col, outCols, exec.wireAggs[:])
	if !ok {
		return dst[:baseLen], 0, false, nil
	}
	exec.optNodes = b.nodes
	exec.wireProg = exprjit.Program{
		Nodes: exec.optNodes, NumCols: b.numCols,
		FilterNode: filtNode, ValueNode: -1,
		GroupCol: grpExpr0, GroupCol2: grpExpr1, HasGroupCol2: is2Col,
		Sink: exprjit.SinkHashGroupMultiAgg, FloatMode: exprjit.FloatStrict, Aggs: exec.wireAggs[:nAggs],
	}
	in := durableWhereInputPool.Get()
	defer durableWhereInputPool.Put(in)
	in.RowCount = tbl.rows.count
	in.ParamsI64 = exec.wireParams
	in.ParamsF64 = b.f64Params
	for s := range b.nBitsets {
		in.Bitsets[s], in.BitsetSlotsBits[s] = exec.wireBitsets[s][:], exec.wireBitsetBits[s]
	}
	for c := range b.numCols {
		buf, okD := tbl.rows.decodeInt64ColumnInto(b.colMap[c], exec.cols[c])
		if !okD {
			return dst[:baseLen], 0, false, nil
		}
		exec.cols[c], in.Cols[c] = buf, buf
	}
	if b.usesStrKeys {
		ms := memoryF64ScratchPool.Get()
		defer memoryF64ScratchPool.Put(ms)
		if !b.populateStrKeys(ms, in) {
			return dst[:baseLen], 0, false, nil
		}
	}
	gs := durableGroupScratchPool.Get()
	defer durableGroupScratchPool.Put(gs)
	var capN int
	var res exprjit.EvalResult
	okH := false
	for capN = durableHashInitCap; capN <= durableHashMaxCap; capN <<= 1 {
		gs.ensureHash(capN, exec.wireAggs[:nAggs], is2Col)
		gs.dirtyCap, gs.dirtyAggs = capN, nAggs
		in.HashKeys = gs.keys[:capN]
		if is2Col {
			in.HashKeys2 = gs.keys2[:capN]
		}
		in.HashCounts = gs.counts[:capN]
		in.HashTouched = gs.touched[:capN]
		for ai := range nAggs {
			in.HashAggCounts[ai] = gs.aggCounts[ai][:capN]
			if exec.wireAggs[ai].Op != exprjit.AggCount {
				in.HashAggVals[ai] = gs.aggVals[ai][:capN]
			}
		}
		res = exprjit.EvalResult{}
		applyMemoryColRanges(&exec.wireProg, d, tbl.rows.first, tbl.rows.count, b.colMap[:b.numCols], &exec.wireColRanges)
		if err := exec.ensureJIT().Eval(&exec.wireProg, in, &res); err != nil {
			gs.clearFull(capN, nAggs, true, is2Col)
			return dst[:baseLen], 0, false, nil
		}
		if !res.HashOverflow {
			okH = true
			break
		}
		gs.clearFull(capN, nAggs, true, is2Col)
	}
	if !okH {
		return dst[:baseLen], 0, false, nil
	}
	defer func() {
		if res.HashTouchedLen <= uint64(len(gs.touched)) {
			gs.clearTouched(gs.touched[:res.HashTouchedLen], capN, nAggs, is2Col)
		} else {
			gs.clearFull(capN, nAggs, true, is2Col)
		}
	}()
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
	return emitMemoryGroupRowsPGv3(dst, baseLen, d, outCols, gs, colOIDs, formats, anyFallible, flush)
}

func emitMemoryGroupRowsPGv3(
	dst []byte, baseLen int, d *memoryColumns, outCols []memoryGroupOutCol,
	gs *durableGroupScratch, colOIDs []int32, formats []int16,
	anyFallible bool, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	width := len(outCols)
	flushedAny := false
	for outRow, slot := range gs.order {
		var rows int64
		var handled, stop bool
		var err error
		if dst, rows, handled, stop, err = maybeFlushPGDirect(dst, baseLen, outRow, anyFallible, &flushedAny, flush); stop {
			return dst, rows, handled, err
		}
		var start int
		dst, start = pgv3enc.BeginDataRow(dst, uint16(width))
		for i, oc := range outCols {
			oid, fmtCode := colOIDs[i], pgDirectFormatFor(formats, i)
			var ok bool
			if oc.isKey {
				key := gs.keys[slot]
				if oc.keyIdx == 1 {
					key = gs.keys2[slot]
				}
				if keyDict := d.fields[oc.keySlot].text; keyDict != nil {
					if int(uint64(key)) >= len(keyDict.values) {
						return rollbackPGDirect(dst, baseLen, start, outRow, flushedAny)
					}
					s, _ := keyDict.values[uint64(key)].Text()
					dst, ok = appendPGDirectText(dst, byteview.Bytes(s), oid, fmtCode)
				} else {
					dst, ok = appendPGDirectInt64(dst, key, oid, fmtCode)
				}
			} else {
				cnt := gs.aggCounts[oc.aggIdx][slot]
				var raw int64
				if oc.agg != sqlast.AggCount || oc.isCountFilter {
					raw = gs.aggVals[oc.aggIdx][slot]
				}
				if oc.isCountFilter {
					dst, ok = appendPGDirectInt64(dst, raw, oid, fmtCode)
				} else {
					dst, ok = appendDurableGroupAggCell(dst, oc.agg, false, cnt, raw, oid, fmtCode)
				}
			}
			if !ok {
				return rollbackPGDirect(dst, baseLen, start, outRow, flushedAny)
			}
		}
		if len(dst)-start-1 > pgDirectMaxDataRowBytes {
			return dst[:baseLen], 0, false, nil
		}
		dst = pgv3enc.FinishDataRow(dst, start)
	}
	return dst, int64(len(gs.order)), true, nil
}
