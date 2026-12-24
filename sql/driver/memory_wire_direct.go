package driver

import (
	"context"
	"encoding/binary"
	"math"

	"github.com/thesyncim/vibedb/internal/exprjit"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// WriteMemoryDirectPGv3 executes an eligible idle in-memory or temp-table
// columnar SELECT and appends standard PostgreSQL v3 DataRow ('D') frames
// directly into dst, bypassing query.Cell materialization and cursor iteration.
//
// Aggregates and filtered scans reuse MemoryFastExecutor (exprjit +
// pipe.FastRadixGroupSumInto) for 0 B/op, 0 allocs/op warm execution.
// Returns handled=false (restoring dst to its original length with nothing
// flushed) for any unsupported statement shape, non-columnar table, OID,
// format code, or narrowing overflow.
//
// This matches Prepared.WriteDirectPGv3's signature so vrs1_wire_direct.go can
// delegate in-memory/temp preparations with a minimal hook without altering
// its contract.
func (p *Prepared) WriteMemoryDirectPGv3(
	ctx context.Context,
	dst []byte,
	colOIDs []int32,
	formats []int16,
	args []any,
	flush func([]byte) error,
) (written []byte, rows int64, handled bool, err error) {
	if p == nil || p.backend != nil || p.session == nil || p.session.conn == nil ||
		p.closed || p.statement == nil || p.statement.tree == nil || p.statement.tree.Select == nil {
		return dst, 0, false, nil
	}
	if p.session.state != SessionIdle || p.session.current != nil {
		return dst, 0, false, nil
	}
	c := p.session.conn
	if c.temps == nil {
		return dst, 0, false, nil
	}
	sel := p.statement.tree.Select
	if !isMemoryDirectEligibleSelect(sel) {
		return dst, 0, false, nil
	}
	width := len(colOIDs)
	if width == 0 || width > 1664 || width != len(sel.Columns) {
		return dst, 0, false, nil
	}
	if len(formats) != 0 && len(formats) != 1 && len(formats) != width {
		return dst, 0, false, nil
	}
	if 2+4*width > pgDirectMaxDataRowBytes {
		return dst, 0, false, nil
	}
	var anyFallible bool
	for i := range width {
		switch colOIDs[i] {
		case pgDirectOIDBool, pgDirectOIDInt8, pgDirectOIDFloat8,
			pgDirectOIDText, pgDirectOIDVarchar, pgDirectOIDName, pgDirectOIDBPChar:
		case pgDirectOIDInt2, pgDirectOIDInt4, pgDirectOIDJSON:
			anyFallible = true
		default:
			return dst, 0, false, nil
		}
		f := pgDirectFormatFor(formats, i)
		if f != 0 && f != 1 {
			return dst, 0, false, nil
		}
	}

	tbl, _, _ := c.temps.lookup(sel.From[0].Name)
	if tbl == nil || tbl.materialization != nil || tbl.rows.columns == nil {
		return dst, 0, false, nil
	}
	d := tbl.rows.columns
	if d.schema != tbl.meta.Schema {
		return dst, 0, false, nil
	}

	if err := p.usable(); err != nil {
		return dst, 0, true, p.fail(err)
	}
	if !p.ReturnsRows() {
		return dst, 0, false, nil
	}

	baseLen := len(dst)
	var exec *MemoryFastExecutor
	if c.memory != nil {
		exec = c.memory.fastExec()
	}

	if sel.Limit != nil {
		lim, ok := columnInt(sel.Limit, args)
		if !ok || lim < 0 {
			return dst[:baseLen], 0, false, nil
		}
		if sel.Where == nil && len(sel.GroupBy) == 0 && !isAggSelect(sel) {
			return p.writeMemoryDirectScan(ctx, dst, baseLen, tbl, d, sel, colOIDs, formats, args, anyFallible, int(lim), true, exec, flush)
		}
		return dst[:baseLen], 0, false, nil
	}

	// Fast path 1: GROUP BY k with COUNT/SUM/MIN/MAX via pipe.FastRadixGroupSumInto.
	if len(sel.GroupBy) == 1 {
		if exec == nil {
			return dst[:baseLen], 0, false, nil
		}
		return p.writeMemoryDirectGroupBy(ctx, dst, baseLen, tbl, d, sel, colOIDs, formats, anyFallible, exec, flush)
	}

	// Fast path 2: scalar aggregate (COUNT(*), SUM, MIN, MAX, AVG).
	if isAggSelect(sel) {
		return p.writeMemoryDirectAgg(ctx, dst, baseLen, tbl, d, sel, colOIDs, formats, args, exec)
	}

	// Fast path 3: exact PK point lookup.
	if sel.Where != nil && isMemoryPrimaryEq(d, sel.Where) {
		return p.writeMemoryDirectPoint(ctx, dst, baseLen, tbl, d, sel, colOIDs, formats, args)
	}

	// Fast path 4: direct columnar scan (optional exprjit filter).
	return p.writeMemoryDirectScan(ctx, dst, baseLen, tbl, d, sel, colOIDs, formats, args, anyFallible, 0, false, exec, flush)
}

func isMemoryDirectEligibleSelect(sel *sqlast.SelectStmt) bool {
	if sel == nil || sel.With != nil || sel.Distinct || sel.LockMode != 0 ||
		len(sel.From) != 1 || sel.Having != nil || len(sel.Windows) != 0 ||
		len(sel.OrderBy) != 0 || sel.Offset != nil || sel.Correlation != nil ||
		len(sel.GroupBy) > 1 {
		return false
	}
	if sel.From[0].Kind != sqlast.RelationTable || sel.From[0].Name == "" || sel.From[0].Query != nil || sel.From[0].Lateral != nil {
		return false
	}
	for i := range sel.Columns {
		c := &sel.Columns[i]
		if c.AggDistinct || c.AggFilter != nil || c.Window != nil || c.Scalar != nil {
			return false
		}
		if c.Path != nil && (len(c.Path.Segments) != 1 || c.Path.Segments[0].IsIndex) {
			return false
		}
	}
	return true
}

func isAggSelect(sel *sqlast.SelectStmt) bool {
	for i := range sel.Columns {
		if sel.Columns[i].Agg != sqlast.AggNone {
			return true
		}
	}
	return false
}

func isMemoryPrimaryEq(d *memoryColumns, where *sqlast.Expr) bool {
	if where == nil || where.Kind != sqlast.ExprCompare || where.Op != sqlast.OpEq ||
		where.Negated || where.Subquery != nil || where.RightPath != nil ||
		where.Path == nil || len(where.Path.Segments) != 1 || where.Path.Segments[0].IsIndex {
		return false
	}
	return d.index(where.Path.Segments[0].Key) == d.primary
}

func memoryColSlot(d *memoryColumns, p *sqlast.PathExpr) int {
	if p == nil || len(p.Segments) != 1 || p.Segments[0].IsIndex {
		return -1
	}
	return d.index(p.Segments[0].Key)
}

func isMemoryIntCol(d *memoryColumns, slot int) bool {
	if slot < 0 || slot >= len(d.fields) {
		return false
	}
	if slot == d.primary && d.keys != nil {
		return false
	}
	return d.fields[slot].text == nil
}

// compileMemoryFilterExpr lowers a simple WHERE predicate over integer columns
// of d into an exprjit DAG reusing e.wireProg / e.optNodes.
func compileMemoryFilterExpr(d *memoryColumns, where *sqlast.Expr, args []any, e *MemoryFastExecutor) (int, int, bool) {
	if where == nil {
		return -1, 0, true
	}
	nodes := e.optNodes[:0]
	var colMap [exprjit.MaxCols]int
	numCols := 0
	colNode := func(slot int) (int32, bool) {
		if !isMemoryIntCol(d, slot) {
			return -1, false
		}
		for i := range numCols {
			if colMap[i] == slot {
				return int32(i), true
			}
		}
		if numCols >= exprjit.MaxCols || len(nodes) >= exprjit.MaxOps {
			return -1, false
		}
		colMap[numCols] = slot
		e.wireCols[numCols] = slot
		idx := int32(len(nodes))
		nodes = append(nodes, exprjit.ColRef(uint8(numCols)))
		numCols++
		return idx, true
	}
	// Reserve column refs in a deterministic pass, then build expressions.
	var lower func(ex *sqlast.Expr) (int32, bool)
	lower = func(ex *sqlast.Expr) (int32, bool) {
		if ex == nil || ex.Subquery != nil || ex.RightPath != nil {
			return -1, false
		}
		switch ex.Kind {
		case sqlast.ExprCompare:
			slot := memoryColSlot(d, ex.Path)
			lhs, ok := colNode(slot)
			if !ok {
				return -1, false
			}
			rhsVal, ok := columnInt(&ex.Value, args)
			if !ok || len(nodes)+2 > exprjit.MaxOps {
				return -1, false
			}
			rhs := int32(len(nodes))
			nodes = append(nodes, exprjit.ConstI64(rhsVal))
			var op exprjit.Op
			switch ex.Op {
			case sqlast.OpEq:
				op = exprjit.OpEq
			case sqlast.OpNe:
				op = exprjit.OpNe
			case sqlast.OpLt:
				op = exprjit.OpLt
			case sqlast.OpLe:
				op = exprjit.OpLe
			case sqlast.OpGt:
				op = exprjit.OpGt
			case sqlast.OpGe:
				op = exprjit.OpGe
			default:
				return -1, false
			}
			idx := int32(len(nodes))
			nodes = append(nodes, exprjit.Binary(op, lhs, rhs))
			if ex.Negated {
				if len(nodes)+1 > exprjit.MaxOps {
					return -1, false
				}
				nIdx := int32(len(nodes))
				nodes = append(nodes, exprjit.Unary(exprjit.OpNot, idx))
				return nIdx, true
			}
			return idx, true
		case sqlast.ExprBetween:
			if len(ex.List) != 2 {
				return -1, false
			}
			slot := memoryColSlot(d, ex.Path)
			lhs, ok := colNode(slot)
			if !ok {
				return -1, false
			}
			loVal, ok1 := columnInt(&ex.List[0], args)
			hiVal, ok2 := columnInt(&ex.List[1], args)
			if !ok1 || !ok2 || len(nodes)+3 > exprjit.MaxOps {
				return -1, false
			}
			lo := int32(len(nodes))
			nodes = append(nodes, exprjit.ConstI64(loVal))
			hi := int32(len(nodes))
			nodes = append(nodes, exprjit.ConstI64(hiVal))
			idx := int32(len(nodes))
			nodes = append(nodes, exprjit.Ternary(exprjit.OpBetween, lhs, lo, hi))
			if ex.Negated {
				if len(nodes)+1 > exprjit.MaxOps {
					return -1, false
				}
				nIdx := int32(len(nodes))
				nodes = append(nodes, exprjit.Unary(exprjit.OpNot, idx))
				return nIdx, true
			}
			return idx, true
		case sqlast.ExprAnd, sqlast.ExprOr:
			if len(ex.Kids) == 0 {
				return -1, false
			}
			comb := exprjit.OpAnd
			if ex.Kind == sqlast.ExprOr {
				comb = exprjit.OpOr
			}
			var acc int32 = -1
			for i := range ex.Kids {
				sub, ok := lower(ex.Kids[i])
				if !ok {
					return -1, false
				}
				if acc < 0 {
					acc = sub
				} else {
					if len(nodes)+1 > exprjit.MaxOps {
						return -1, false
					}
					nxt := int32(len(nodes))
					nodes = append(nodes, exprjit.Binary(comb, acc, sub))
					acc = nxt
				}
			}
			return acc, true
		case sqlast.ExprNot:
			if len(ex.Kids) != 1 {
				return -1, false
			}
			sub, ok := lower(ex.Kids[0])
			if !ok || len(nodes)+1 > exprjit.MaxOps {
				return -1, false
			}
			nxt := int32(len(nodes))
			nodes = append(nodes, exprjit.Unary(exprjit.OpNot, sub))
			return nxt, true
		default:
			return -1, false
		}
	}
	root, ok := lower(where)
	if !ok {
		e.optNodes = nodes[:0]
		return -1, 0, false
	}
	e.optNodes = nodes
	return int(root), numCols, true
}

func (p *Prepared) writeMemoryDirectAgg(
	ctx context.Context,
	dst []byte,
	baseLen int,
	tbl *tempTable,
	d *memoryColumns,
	sel *sqlast.SelectStmt,
	colOIDs []int32,
	formats []int16,
	args []any,
	exec *MemoryFastExecutor,
) ([]byte, int64, bool, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return dst[:baseLen], 0, true, p.fail(err)
	}
	width := len(sel.Columns)

	// Unfiltered SELECT COUNT(*) is O(1).
	if width == 1 && sel.Where == nil && sel.Columns[0].Agg == sqlast.AggCount && sel.Columns[0].Path == nil {
		start := len(dst)
		dst = append(dst, 'D', 0, 0, 0, 0, 0, 1)
		var ok bool
		dst, ok = appendPGDirectInt64(dst, int64(tbl.rows.count), colOIDs[0], pgDirectFormatFor(formats, 0))
		if !ok {
			return dst[:baseLen], 0, false, nil
		}
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
		return dst, 1, true, nil
	}

	if exec == nil {
		return dst[:baseLen], 0, false, nil
	}
	// Support single integer aggregate column (plus any number of COUNT(*)/COUNT(intCol)).
	valSlot := -1
	for i := range width {
		col := &sel.Columns[i]
		switch col.Agg {
		case sqlast.AggCount:
			if col.Path != nil && !isMemoryIntCol(d, memoryColSlot(d, col.Path)) {
				return dst[:baseLen], 0, false, nil
			}
		case sqlast.AggSum, sqlast.AggMin, sqlast.AggMax, sqlast.AggAvg:
			s := memoryColSlot(d, col.Path)
			if !isMemoryIntCol(d, s) {
				return dst[:baseLen], 0, false, nil
			}
			if valSlot < 0 {
				valSlot = s
			} else if valSlot != s {
				return dst[:baseLen], 0, false, nil
			}
		default:
			return dst[:baseLen], 0, false, nil
		}
	}

	filtNode, numCols, ok := compileMemoryFilterExpr(d, sel.Where, args, exec)
	if !ok {
		return dst[:baseLen], 0, false, nil
	}
	var sink exprjit.SinkKind
	valNode := -1
	if valSlot < 0 {
		sink = exprjit.SinkCount
		if numCols == 0 {
			exec.wireCols[0] = d.primary
			if !isMemoryIntCol(d, d.primary) {
				return dst[:baseLen], 0, false, nil
			}
			numCols = 1
		}
	} else {
		needMinMax := false
		for i := range width {
			if sel.Columns[i].Agg == sqlast.AggMin || sel.Columns[i].Agg == sqlast.AggMax {
				needMinMax = true
				break
			}
		}
		if needMinMax {
			sink = exprjit.SinkMinMaxSumCount
		} else {
			sink = exprjit.SinkSumI64
		}
		found := -1
		for i := range numCols {
			if exec.wireCols[i] == valSlot {
				found = i
				break
			}
		}
		if found < 0 {
			if numCols >= exprjit.MaxCols || len(exec.optNodes) >= exprjit.MaxOps {
				return dst[:baseLen], 0, false, nil
			}
			found = numCols
			exec.wireCols[numCols] = valSlot
			numCols++
			valNode = len(exec.optNodes)
			exec.optNodes = append(exec.optNodes, exprjit.ColRef(uint8(found)))
		} else {
			valNode = len(exec.optNodes)
			if valNode >= exprjit.MaxOps {
				return dst[:baseLen], 0, false, nil
			}
			exec.optNodes = append(exec.optNodes, exprjit.ColRef(uint8(found)))
		}
	}

	exec.wireProg = exprjit.Program{
		Nodes:      exec.optNodes,
		NumCols:    numCols,
		FilterNode: filtNode,
		ValueNode:  valNode,
		Sink:       sink,
	}
	var nulls [exprjit.MaxCols][]uint64
	var res exprjit.EvalResult
	if err := exec.EvalExpr(tbl, exec.wireCols[:numCols], nulls, &exec.wireProg, &res); err != nil {
		return dst[:baseLen], 0, false, nil
	}

	start := len(dst)
	dst = append(dst, 'D', 0, 0, 0, 0, byte(width>>8), byte(width))
	for i := range width {
		oid := colOIDs[i]
		fmtCode := pgDirectFormatFor(formats, i)
		col := &sel.Columns[i]
		if col.Agg == sqlast.AggCount {
			dst, ok = appendPGDirectInt64(dst, int64(res.Count), oid, fmtCode)
		} else if res.Count == 0 {
			dst = append(dst, 0xff, 0xff, 0xff, 0xff)
			ok = true
		} else {
			switch col.Agg {
			case sqlast.AggSum:
				dst, ok = appendPGDirectInt64(dst, res.Sum, oid, fmtCode)
			case sqlast.AggMin:
				dst, ok = appendPGDirectInt64(dst, res.Min, oid, fmtCode)
			case sqlast.AggMax:
				dst, ok = appendPGDirectInt64(dst, res.Max, oid, fmtCode)
			case sqlast.AggAvg:
				dst, ok = appendPGDirectFloat64(dst, float64(res.Sum)/float64(res.Count), oid, fmtCode)
			}
		}
		if !ok {
			return dst[:baseLen], 0, false, nil
		}
	}
	binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
	return dst, 1, true, nil
}

func (p *Prepared) writeMemoryDirectGroupBy(
	ctx context.Context,
	dst []byte,
	baseLen int,
	tbl *tempTable,
	d *memoryColumns,
	sel *sqlast.SelectStmt,
	colOIDs []int32,
	formats []int16,
	anyFallible bool,
	exec *MemoryFastExecutor,
	flush func([]byte) error,
) ([]byte, int64, bool, error) {
	if sel.Where != nil {
		return dst[:baseLen], 0, false, nil
	}
	if err := contextCheckpoint(ctx); err != nil {
		return dst[:baseLen], 0, true, p.fail(err)
	}
	keySlot := memoryColSlot(d, sel.GroupBy[0])
	if keySlot < 0 || (keySlot == d.primary && d.keys != nil) {
		return dst[:baseLen], 0, false, nil
	}
	valSlot := -1
	for i := range sel.Columns {
		col := &sel.Columns[i]
		switch col.Agg {
		case sqlast.AggNone:
			if memoryColSlot(d, col.Path) != keySlot {
				return dst[:baseLen], 0, false, nil
			}
		case sqlast.AggCount:
			if col.Path != nil && !isMemoryIntCol(d, memoryColSlot(d, col.Path)) {
				return dst[:baseLen], 0, false, nil
			}
		case sqlast.AggSum, sqlast.AggMin, sqlast.AggMax, sqlast.AggAvg:
			s := memoryColSlot(d, col.Path)
			if !isMemoryIntCol(d, s) {
				return dst[:baseLen], 0, false, nil
			}
			if valSlot < 0 {
				valSlot = s
			} else if valSlot != s {
				return dst[:baseLen], 0, false, nil
			}
		default:
			return dst[:baseLen], 0, false, nil
		}
	}
	if valSlot < 0 {
		valSlot = keySlot
	}
	groups, err := exec.GroupByRadixInto(tbl, keySlot, valSlot, nil, nil)
	if err != nil {
		return dst[:baseLen], 0, false, nil
	}
	width := len(sel.Columns)
	keyDict := d.fields[keySlot].text
	flushedAny := false
	for outRow := range len(groups) {
		if flush != nil && outRow > 0 && len(dst) >= pgDirectFlushThreshold {
			if anyFallible {
				return dst[:baseLen], 0, false, nil
			}
			if err := flush(dst); err != nil {
				return dst[:0], int64(outRow), true, err
			}
			dst = dst[:0]
			flushedAny = true
		}
		g := &groups[outRow]
		start := len(dst)
		dst = append(dst, 'D', 0, 0, 0, 0, byte(width>>8), byte(width))
		for i := range width {
			oid := colOIDs[i]
			fmtCode := pgDirectFormatFor(formats, i)
			col := &sel.Columns[i]
			var ok bool
			switch col.Agg {
			case sqlast.AggNone:
				if keyDict != nil {
					code := uint64(g.Key)
					if int(code) >= len(keyDict.values) {
						return dst[:baseLen], 0, false, nil
					}
					s, _ := keyDict.values[code].Text()
					dst, ok = appendPGDirectText(dst, byteview.Bytes(s), oid, fmtCode)
				} else {
					dst, ok = appendPGDirectInt64(dst, g.Key, oid, fmtCode)
				}
			case sqlast.AggCount:
				dst, ok = appendPGDirectInt64(dst, int64(g.Count), oid, fmtCode)
			case sqlast.AggSum:
				dst, ok = appendPGDirectInt64(dst, g.Sum, oid, fmtCode)
			case sqlast.AggMin:
				dst, ok = appendPGDirectInt64(dst, g.Min, oid, fmtCode)
			case sqlast.AggMax:
				dst, ok = appendPGDirectInt64(dst, g.Max, oid, fmtCode)
			case sqlast.AggAvg:
				dst, ok = appendPGDirectFloat64(dst, float64(g.Sum)/float64(g.Count), oid, fmtCode)
			}
			if !ok {
				if !flushedAny {
					return dst[:baseLen], 0, false, nil
				}
				return dst[:start], int64(outRow), false, nil
			}
		}
		rowLen := len(dst) - start - 1
		if rowLen > pgDirectMaxDataRowBytes {
			return dst[:baseLen], 0, false, nil
		}
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(rowLen))
	}
	return dst, int64(len(groups)), true, nil
}

func (p *Prepared) writeMemoryDirectPoint(
	ctx context.Context,
	dst []byte,
	baseLen int,
	tbl *tempTable,
	d *memoryColumns,
	sel *sqlast.SelectStmt,
	colOIDs []int32,
	formats []int16,
	args []any,
) ([]byte, int64, bool, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return dst[:baseLen], 0, true, p.fail(err)
	}
	row, ok := tbl.rows.columnPoint(sel.Where, args)
	if !ok {
		return dst[:baseLen], 0, false, nil
	}
	if row < 0 {
		return dst, 0, true, nil
	}
	width := len(sel.Columns)
	var slotsBuf [16]int
	slots := slotsBuf[:0]
	if width > len(slotsBuf) {
		slots = make([]int, 0, width)
	}
	for i := range width {
		s := memoryColSlot(d, sel.Columns[i].Path)
		if s < 0 {
			return dst[:baseLen], 0, false, nil
		}
		slots = append(slots, s)
	}
	var keyBuf [maxPageKeyBytes]byte
	start := len(dst)
	dst = append(dst, 'D', 0, 0, 0, 0, byte(width>>8), byte(width))
	for i, s := range slots {
		dst, ok = appendMemoryColumnPGv3(dst, d, tbl.rows.first, s, row, colOIDs[i], pgDirectFormatFor(formats, i), keyBuf[:0])
		if !ok {
			return dst[:baseLen], 0, false, nil
		}
	}
	rowLen := len(dst) - start - 1
	if rowLen > pgDirectMaxDataRowBytes {
		return dst[:baseLen], 0, false, nil
	}
	binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(rowLen))
	return dst, 1, true, nil
}

func (p *Prepared) writeMemoryDirectScan(
	ctx context.Context,
	dst []byte,
	baseLen int,
	tbl *tempTable,
	d *memoryColumns,
	sel *sqlast.SelectStmt,
	colOIDs []int32,
	formats []int16,
	args []any,
	anyFallible bool,
	limit int,
	hasLimit bool,
	exec *MemoryFastExecutor,
	flush func([]byte) error,
) ([]byte, int64, bool, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return dst[:baseLen], 0, true, p.fail(err)
	}
	width := len(sel.Columns)
	var slotsBuf [16]int
	slots := slotsBuf[:0]
	if width > len(slotsBuf) {
		slots = make([]int, 0, width)
	}
	for i := range width {
		s := memoryColSlot(d, sel.Columns[i].Path)
		if s < 0 {
			return dst[:baseLen], 0, false, nil
		}
		slots = append(slots, s)
	}

	var matched []uint32
	total := tbl.rows.count
	if sel.Where != nil {
		if exec == nil {
			return dst[:baseLen], 0, false, nil
		}
		filtNode, numCols, ok := compileMemoryFilterExpr(d, sel.Where, args, exec)
		if !ok {
			return dst[:baseLen], 0, false, nil
		}
		exec.wireProg = exprjit.Program{
			Nodes:      exec.optNodes,
			NumCols:    numCols,
			FilterNode: filtNode,
			ValueNode:  -1,
			Sink:       exprjit.SinkFilterIndices,
		}
		var nulls [exprjit.MaxCols][]uint64
		idxs, cnt, err := exec.EvalFilterIndicesInto(tbl, exec.wireCols[:numCols], nulls, &exec.wireProg)
		if err != nil {
			return dst[:baseLen], 0, false, nil
		}
		matched = idxs
		total = int(cnt)
	}
	if hasLimit && limit < total {
		total = limit
	}
	if anyFallible && flush != nil {
		infallible := true
		for i, s := range slots {
			switch colOIDs[i] {
			case pgDirectOIDInt2:
				f := &d.fields[s]
				if (s == d.primary && d.keys != nil) || f.text != nil || f.lo < math.MinInt16 || f.hi > math.MaxInt16 {
					infallible = false
				}
			case pgDirectOIDInt4:
				f := &d.fields[s]
				if (s == d.primary && d.keys != nil) || f.text != nil || f.lo < math.MinInt32 || f.hi > math.MaxInt32 {
					infallible = false
				}
			case pgDirectOIDJSON:
				infallible = false
			}
			if !infallible {
				break
			}
		}
		if infallible {
			anyFallible = false
		} else if total > 0 && total*width*12 >= pgDirectFlushThreshold {
			return dst[:baseLen], 0, false, nil
		}
	}

	var keyBuf [maxPageKeyBytes]byte
	first := tbl.rows.first
	flushedAny := false
	const memDirectFlushAt = pgDirectFlushThreshold >> 1
	for outRow := range total {
		if flush != nil && outRow > 0 && len(dst) >= memDirectFlushAt {
			if anyFallible {
				return dst[:baseLen], 0, false, nil
			}
			if err := flush(dst); err != nil {
				return dst[:0], int64(outRow), true, err
			}
			dst = dst[:0]
			flushedAny = true
		}
		row := outRow
		if matched != nil {
			row = int(matched[outRow])
		}
		start := len(dst)
		dst = append(dst, 'D', 0, 0, 0, 0, byte(width>>8), byte(width))
		for i, s := range slots {
			var ok bool
			dst, ok = appendMemoryColumnPGv3(dst, d, first, s, row, colOIDs[i], pgDirectFormatFor(formats, i), keyBuf[:0])
			if !ok {
				if !flushedAny {
					return dst[:baseLen], 0, false, nil
				}
				return dst[:start], int64(outRow), false, nil
			}
		}
		rowLen := len(dst) - start - 1
		if rowLen > pgDirectMaxDataRowBytes {
			return dst[:baseLen], 0, false, nil
		}
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(rowLen))
	}
	return dst, int64(total), true, nil
}

func appendMemoryColumnPGv3(
	dst []byte,
	d *memoryColumns,
	first int64,
	slot, row int,
	oid int32,
	fmtCode int16,
	keyBuf []byte,
) ([]byte, bool) {
	if slot == d.primary && d.keys != nil {
		raw := d.keys.appendKey(keyBuf[:0], row)
		return appendPGDirectText(dst, raw, oid, fmtCode)
	}
	f := &d.fields[slot]
	if f.text != nil {
		code := int(f.code(row))
		if code >= len(f.text.values) {
			return dst, false
		}
		s, _ := f.text.values[code].Text()
		return appendPGDirectText(dst, byteview.Bytes(s), oid, fmtCode)
	}
	v := d.integer(slot, row, first)
	return appendPGDirectInt64(dst, v, oid, fmtCode)
}
