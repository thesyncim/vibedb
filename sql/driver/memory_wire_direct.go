package driver

import (
	"context"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/pipe"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/pgv3enc"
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
// This matches Prepared.WriteDirectPGv3's signature so direct_wire.go can
// delegate in-memory/temp preparations with a minimal hook without altering
// its contract.
func (p *Prepared) WriteMemoryDirectPGv3(ctx context.Context, dst []byte, colOIDs []int32, formats []int16, args []any, flush func([]byte) error) (written []byte, rows int64, handled bool, err error) {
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
	anyFallible, ok := validatePGDirectWireShape(colOIDs, formats)
	if !ok || len(colOIDs) != len(sel.Columns) {
		return dst, 0, false, nil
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
		if sel.FetchWithTies() {
			return dst[:baseLen], 0, false, nil
		}
		lim, ok := columnInt(sel.Limit, args)
		if !ok || lim < 0 {
			return dst[:baseLen], 0, false, nil
		}
		if len(sel.OrderBy) == 1 {
			if len(sel.GroupBy) != 0 || isAggSelect(sel) || exec == nil || lim > memoryTopKMaxK {
				return dst[:baseLen], 0, false, nil
			}
			if lim == 0 {
				return dst, 0, true, nil
			}
			ord := &sel.OrderBy[0]
			orderSlot := d.colSlot(ord.Path)
			if ord.Output != 0 || ord.Scalar != nil || !d.isIntCol(orderSlot) {
				return dst[:baseLen], 0, false, nil
			}
			return p.writeMemoryDirectTopK(ctx, dst, baseLen, tbl, d, sel, colOIDs, formats, args, anyFallible, orderSlot, ord.Desc, int(lim), exec, flush)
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
		return p.writeMemoryDirectGroupBy(ctx, dst, baseLen, tbl, d, sel, colOIDs, formats, args, anyFallible, exec, flush)
	}

	// Fast path 2: scalar aggregate (COUNT(*), SUM, MIN, MAX, AVG).
	if isAggSelect(sel) {
		return p.writeMemoryDirectAgg(ctx, dst, baseLen, tbl, d, sel, colOIDs, formats, args, exec)
	}

	// Fast path 3: exact PK point lookup.
	if sel.Where != nil && d.isPrimaryEq(sel.Where) {
		return p.writeMemoryDirectPoint(ctx, dst, baseLen, tbl, d, sel, colOIDs, formats, args)
	}

	// Fast path 4: direct columnar scan (optional exprjit filter).
	return p.writeMemoryDirectScan(ctx, dst, baseLen, tbl, d, sel, colOIDs, formats, args, anyFallible, 0, false, exec, flush)
}

func isMemoryDirectEligibleSelect(sel *sqlast.SelectStmt) bool {
	if sel == nil || sel.With != nil || sel.Distinct || sel.LockMode != 0 ||
		len(sel.From) != 1 || sel.Having != nil || len(sel.Windows) != 0 ||
		sel.Offset != nil || sel.Correlation != nil ||
		len(sel.GroupBy) > 1 {
		return false
	}
	if len(sel.OrderBy) > 1 || (len(sel.OrderBy) == 1 && (sel.Limit == nil || len(sel.GroupBy) != 0 || isAggSelect(sel))) {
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

func (d *memoryColumns) isPrimaryEq(where *sqlast.Expr) bool {
	if where == nil || where.Kind != sqlast.ExprCompare || where.Op != sqlast.OpEq ||
		where.Negated || where.Subquery != nil || where.RightPath != nil ||
		where.Path == nil || len(where.Path.Segments) != 1 || where.Path.Segments[0].IsIndex {
		return false
	}
	return d.index(where.Path.Segments[0].Key) == d.primary
}

func (d *memoryColumns) colSlot(p *sqlast.PathExpr) int {
	if p == nil || len(p.Segments) != 1 || p.Segments[0].IsIndex {
		return -1
	}
	return d.index(p.Segments[0].Key)
}

func (d *memoryColumns) isIntCol(slot int) bool {
	if slot < 0 || slot >= len(d.fields) {
		return false
	}
	if slot == d.primary && d.keys != nil {
		return false
	}
	return d.fields[slot].text == nil
}

func exprCompareOp(op sqlast.CmpOp) (exprjit.Op, bool) {
	switch op {
	case sqlast.OpEq:
		return exprjit.OpEq, true
	case sqlast.OpNe:
		return exprjit.OpNe, true
	case sqlast.OpLt:
		return exprjit.OpLt, true
	case sqlast.OpLe:
		return exprjit.OpLe, true
	case sqlast.OpGt:
		return exprjit.OpGt, true
	case sqlast.OpGe:
		return exprjit.OpGe, true
	default:
		return 0, false
	}
}

// compileFilterExpr lowers a simple WHERE predicate over integer columns
// of d into an exprjit DAG reusing e.wireProg / e.optNodes.
func (d *memoryColumns) compileFilterExpr(where *sqlast.Expr, args []any, e *MemoryFastExecutor) (int, int, bool) {
	if where == nil {
		return -1, 0, true
	}
	nodes := e.optNodes[:0]
	var colMap [exprjit.MaxCols]int
	numCols := 0
	push := func(n exprjit.Node) (int32, bool) {
		if len(nodes) >= exprjit.MaxOps {
			return -1, false
		}
		nodes = append(nodes, n)
		return int32(len(nodes) - 1), true
	}
	negateIf := func(idx int32, ok, negated bool) (int32, bool) {
		if !ok || !negated {
			return idx, ok
		}
		return push(exprjit.Unary(exprjit.OpNot, idx))
	}
	colNode := func(slot int) (int32, bool) {
		if !d.isIntCol(slot) {
			return -1, false
		}
		for i := range numCols {
			if colMap[i] == slot {
				return int32(i), true
			}
		}
		if numCols >= exprjit.MaxCols {
			return -1, false
		}
		colMap[numCols], e.wireCols[numCols] = slot, slot
		idx, ok := push(exprjit.ColRef(uint8(numCols)))
		if !ok {
			return -1, false
		}
		numCols++
		return idx, true
	}
	var lower func(ex *sqlast.Expr) (int32, bool)
	lower = func(ex *sqlast.Expr) (int32, bool) {
		if ex == nil || ex.Subquery != nil || ex.RightPath != nil {
			return -1, false
		}
		switch ex.Kind {
		case sqlast.ExprCompare:
			lhs, ok := colNode(d.colSlot(ex.Path))
			rhsVal, okV := columnInt(&ex.Value, args)
			op, opOK := exprCompareOp(ex.Op)
			if !ok || !okV || !opOK {
				return -1, false
			}
			rhs, ok := push(exprjit.ConstI64(rhsVal))
			if !ok {
				return -1, false
			}
			idx, ok := push(exprjit.Binary(op, lhs, rhs))
			return negateIf(idx, ok, ex.Negated)
		case sqlast.ExprBetween:
			if len(ex.List) != 2 {
				return -1, false
			}
			lhs, ok := colNode(d.colSlot(ex.Path))
			loVal, ok1 := columnInt(&ex.List[0], args)
			hiVal, ok2 := columnInt(&ex.List[1], args)
			if !ok || !ok1 || !ok2 {
				return -1, false
			}
			lo, ok1 := push(exprjit.ConstI64(loVal))
			hi, ok2 := push(exprjit.ConstI64(hiVal))
			if !ok1 || !ok2 {
				return -1, false
			}
			idx, ok := push(exprjit.Ternary(exprjit.OpBetween, lhs, lo, hi))
			return negateIf(idx, ok, ex.Negated)
		case sqlast.ExprAnd, sqlast.ExprOr:
			if len(ex.Kids) == 0 {
				return -1, false
			}
			comb := exprjit.OpAnd
			if ex.Kind == sqlast.ExprOr {
				comb = exprjit.OpOr
			}
			acc := int32(-1)
			for i := range ex.Kids {
				sub, ok := lower(ex.Kids[i])
				if !ok {
					return -1, false
				}
				if acc < 0 {
					acc = sub
				} else if acc, ok = push(exprjit.Binary(comb, acc, sub)); !ok {
					return -1, false
				}
			}
			return acc, true
		case sqlast.ExprNot:
			if len(ex.Kids) != 1 {
				return -1, false
			}
			sub, ok := lower(ex.Kids[0])
			return negateIf(sub, ok, true)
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

func maybeFlushPGDirect(dst []byte, baseLen, outRow int, anyFallible bool, flushedAny *bool, flush func([]byte) error) ([]byte, int64, bool, bool, error) {
	if flush == nil || outRow == 0 || len(dst) < pgDirectFlushAt {
		return dst, 0, false, false, nil
	}
	if anyFallible {
		return dst[:baseLen], 0, false, true, nil
	}
	if err := flush(dst); err != nil {
		return dst[:0], int64(outRow), true, true, err
	}
	*flushedAny = true
	return dst[:0], 0, false, false, nil
}

func rollbackPGDirect(dst []byte, baseLen, start, outRow int, flushedAny bool) ([]byte, int64, bool, error) {
	if !flushedAny {
		return dst[:baseLen], 0, false, nil
	}
	return dst[:start], int64(outRow), false, nil
}

func (p *Prepared) writeMemoryDirectAgg(ctx context.Context, dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, sel *sqlast.SelectStmt, colOIDs []int32, formats []int16, args []any, exec *MemoryFastExecutor) ([]byte, int64, bool, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return dst[:baseLen], 0, true, p.fail(err)
	}
	width := len(sel.Columns)

	// Unfiltered SELECT COUNT(*) is O(1).
	if width == 1 && sel.Where == nil && sel.Columns[0].Agg == sqlast.AggCount && sel.Columns[0].Path == nil {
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
	valSlot, ok := d.singleIntAggSlot(sel.Columns, -1)
	if !ok {
		return dst[:baseLen], 0, false, nil
	}

	filtNode, numCols, ok := d.compileFilterExpr(sel.Where, args, exec)
	if !ok {
		return dst[:baseLen], 0, false, nil
	}
	var sink exprjit.SinkKind
	valNode := -1
	if valSlot < 0 {
		sink = exprjit.SinkCount
		if numCols == 0 {
			exec.wireCols[0] = d.primary
			if !d.isIntCol(d.primary) {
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

	dst, start := pgv3enc.BeginDataRow(dst, uint16(width))
	for i := range width {
		oid := colOIDs[i]
		fmtCode := pgDirectFormatFor(formats, i)
		col := &sel.Columns[i]
		if col.Agg != sqlast.AggCount && res.Count == 0 {
			dst = pgv3enc.AppendNull(dst)
			ok = true
		} else {
			dst, ok = appendPGDirectAgg(dst, col.Agg, res.Count, res.Sum, res.Min, res.Max, oid, fmtCode)
		}
		if !ok {
			return dst[:baseLen], 0, false, nil
		}
	}
	return pgv3enc.FinishDataRow(dst, start), 1, true, nil
}

func (d *memoryColumns) evalDirectFilterIndices(where *sqlast.Expr, args []any, tbl *tempTable, exec *MemoryFastExecutor) ([]uint32, bool) {
	if exec == nil {
		return nil, false
	}
	filtNode, numCols, ok := d.compileFilterExpr(where, args, exec)
	if !ok {
		return nil, false
	}
	exec.wireProg = exprjit.Program{Nodes: exec.optNodes, NumCols: numCols, FilterNode: filtNode, ValueNode: -1, Sink: exprjit.SinkFilterIndices}
	var nulls [exprjit.MaxCols][]uint64
	idxs, cnt, err := exec.EvalFilterIndicesInto(tbl, exec.wireCols[:numCols], nulls, &exec.wireProg)
	if err != nil {
		return nil, false
	}
	return idxs[:cnt], true
}

func (p *Prepared) writeMemoryDirectGroupBy(ctx context.Context, dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, sel *sqlast.SelectStmt, colOIDs []int32, formats []int16, args []any, anyFallible bool, exec *MemoryFastExecutor, flush func([]byte) error) ([]byte, int64, bool, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return dst[:baseLen], 0, true, p.fail(err)
	}
	keySlot := d.colSlot(sel.GroupBy[0])
	if keySlot < 0 || (keySlot == d.primary && d.keys != nil) {
		return dst[:baseLen], 0, false, nil
	}
	valSlot, ok := d.singleIntAggSlot(sel.Columns, keySlot)
	if !ok {
		return dst[:baseLen], 0, false, nil
	}
	if valSlot < 0 {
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

func (p *Prepared) writeMemoryDirectPoint(ctx context.Context, dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, sel *sqlast.SelectStmt, colOIDs []int32, formats []int16, args []any) ([]byte, int64, bool, error) {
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
	var slotsBuf [16]int
	slots, ok := d.resolveDirectColSlots(sel.Columns, slotsBuf[:])
	if !ok {
		return dst[:baseLen], 0, false, nil
	}
	var keyBuf [maxPageKeyBytes]byte
	dst, start := pgv3enc.BeginDataRow(dst, uint16(len(sel.Columns)))
	for i, s := range slots {
		if dst, ok = appendMemoryColumnPGv3(dst, d, tbl.rows.first, s, row, colOIDs[i], pgDirectFormatFor(formats, i), keyBuf[:0]); !ok {
			return dst[:baseLen], 0, false, nil
		}
	}
	if len(dst)-start-1 > pgDirectMaxDataRowBytes {
		return dst[:baseLen], 0, false, nil
	}
	return pgv3enc.FinishDataRow(dst, start), 1, true, nil
}

func (p *Prepared) writeMemoryDirectTopK(ctx context.Context, dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, sel *sqlast.SelectStmt, colOIDs []int32, formats []int16, args []any, anyFallible bool, orderSlot int, desc bool, limit int, exec *MemoryFastExecutor, flush func([]byte) error) ([]byte, int64, bool, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return dst[:baseLen], 0, true, p.fail(err)
	}
	var slotsBuf [16]int
	slots, ok := d.resolveDirectColSlots(sel.Columns, slotsBuf[:])
	if !ok {
		return dst[:baseLen], 0, false, nil
	}
	var filterIdxs []uint32
	hasFilter := sel.Where != nil
	if hasFilter {
		if filterIdxs, ok = d.evalDirectFilterIndices(sel.Where, args, tbl, exec); !ok {
			return dst[:baseLen], 0, false, nil
		}
	}
	matched, ok, err := exec.EvalTopKIndicesInto(tbl, orderSlot, desc, limit, filterIdxs, hasFilter)
	if err != nil || !ok {
		return dst[:baseLen], 0, false, nil
	}
	return p.writeMemoryDirectRows(dst, baseLen, tbl, d, slots, colOIDs, formats, anyFallible, matched, len(matched), exec, flush)
}

func (p *Prepared) writeMemoryDirectScan(ctx context.Context, dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, sel *sqlast.SelectStmt, colOIDs []int32, formats []int16, args []any, anyFallible bool, limit int, hasLimit bool, exec *MemoryFastExecutor, flush func([]byte) error) ([]byte, int64, bool, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return dst[:baseLen], 0, true, p.fail(err)
	}
	var slotsBuf [16]int
	slots, ok := d.resolveDirectColSlots(sel.Columns, slotsBuf[:])
	if !ok {
		return dst[:baseLen], 0, false, nil
	}
	var matched []uint32
	total := tbl.rows.count
	if sel.Where != nil {
		if matched, ok = d.evalDirectFilterIndices(sel.Where, args, tbl, exec); !ok {
			return dst[:baseLen], 0, false, nil
		}
		total = len(matched)
	}
	if hasLimit && limit < total {
		total = limit
	}
	return p.writeMemoryDirectRows(dst, baseLen, tbl, d, slots, colOIDs, formats, anyFallible, matched, total, exec, flush)
}

func (p *Prepared) writeMemoryDirectRows(dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, slots []int, colOIDs []int32, formats []int16, anyFallible bool, matched []uint32, total int, exec *MemoryFastExecutor, flush func([]byte) error) ([]byte, int64, bool, error) {
	width := len(slots)
	var ok bool
	if out, n, ok := tryWriteMemoryDirectScanBinaryWire(dst, baseLen, tbl, d, slots, colOIDs, formats, matched, total, exec, flush); ok {
		return out, n, true, nil
	}
	if anyFallible && flush != nil {
		infallible := true
		for i, s := range slots {
			f := &d.fields[s]
			switch colOIDs[i] {
			case pgDirectOIDInt2:
				infallible = (s != d.primary || d.keys == nil) && f.text == nil && f.lo >= math.MinInt16 && f.hi <= math.MaxInt16
			case pgDirectOIDInt4:
				infallible = (s != d.primary || d.keys == nil) && f.text == nil && f.lo >= math.MinInt32 && f.hi <= math.MaxInt32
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
	for outRow := range total {
		var rows int64
		var handled, stop bool
		var err error
		if dst, rows, handled, stop, err = maybeFlushPGDirect(dst, baseLen, outRow, anyFallible, &flushedAny, flush); stop {
			return dst, rows, handled, err
		}
		row := outRow
		if matched != nil {
			row = int(matched[outRow])
		}
		var start int
		dst, start = pgv3enc.BeginDataRow(dst, uint16(width))
		for i, s := range slots {
			if dst, ok = appendMemoryColumnPGv3(dst, d, first, s, row, colOIDs[i], pgDirectFormatFor(formats, i), keyBuf[:0]); !ok {
				return rollbackPGDirect(dst, baseLen, start, outRow, flushedAny)
			}
		}
		if len(dst)-start-1 > pgDirectMaxDataRowBytes {
			return dst[:baseLen], 0, false, nil
		}
		dst = pgv3enc.FinishDataRow(dst, start)
	}
	return dst, int64(total), true, nil
}

func appendMemoryColumnPGv3(dst []byte, d *memoryColumns, first int64, slot, row int, oid int32, fmtCode int16, keyBuf []byte) ([]byte, bool) {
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

const memoryWireBinaryMaxCols = 16

var (
	memoryWireBinaryMu    sync.Mutex
	memoryWireBinaryPlans [memoryWireBinaryMaxCols + 1]atomic.Pointer[exprjit.CompiledWireBinary]
)

func getMemoryWireBinaryInt64(width int) *exprjit.CompiledWireBinary {
	if width < 1 || width > memoryWireBinaryMaxCols {
		return nil
	}
	if cw := memoryWireBinaryPlans[width].Load(); cw != nil {
		return cw
	}
	memoryWireBinaryMu.Lock()
	defer memoryWireBinaryMu.Unlock()
	if cw := memoryWireBinaryPlans[width].Load(); cw != nil {
		return cw
	}
	specs := make([]exprjit.WireColSpec, width)
	for i := range width {
		specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt64, ColIdx: i}
	}
	cw, err := exprjit.CompileWireBinary(specs)
	if err != nil {
		return nil
	}
	memoryWireBinaryPlans[width].Store(cw)
	return cw
}

func tryWriteMemoryDirectScanBinaryWire(
	dst []byte, baseLen int, tbl *tempTable, d *memoryColumns,
	slots []int, colOIDs []int32, formats []int16,
	matched []uint32, total int, exec *MemoryFastExecutor, flush func([]byte) error,
) ([]byte, int64, bool) {
	if exec == nil || total < 64 || len(slots) < 1 || len(slots) > memoryWireBinaryMaxCols {
		return dst[:baseLen], 0, false
	}
	for i, s := range slots {
		if pgDirectFormatFor(formats, i) != 1 || colOIDs[i] != pgDirectOIDInt8 || !d.isIntCol(s) || d.fields[s].text != nil {
			return dst[:baseLen], 0, false
		}
	}
	cw := getMemoryWireBinaryInt64(len(slots))
	if cw == nil {
		return dst[:baseLen], 0, false
	}
	maxBytes := total * int(cw.Plan().MaxRowBytes())
	if flush != nil && maxBytes >= pgDirectFlushThreshold {
		return dst[:baseLen], 0, false
	}
	in := &exec.wireIn
	in.RowCount = tbl.rows.count
	for i, s := range slots {
		buf, ok := tbl.rows.decodeInt64ColumnInto(s, exec.cols[i])
		if !ok {
			*in = exprjit.WireBinaryInput{}
			return dst[:baseLen], 0, false
		}
		exec.cols[i], in.Cols[i] = buf, buf
	}
	if matched != nil {
		in.SelIndices = matched[:total]
	} else {
		in.RowCount = total
	}
	dst = slices.Grow(dst[:baseLen], maxBytes)
	in.Out = dst[baseLen : baseLen+maxBytes]
	n, err := cw.Emit(in)
	*in = exprjit.WireBinaryInput{}
	if err != nil {
		return dst[:baseLen], 0, false
	}
	return dst[:baseLen+n], int64(total), true
}
