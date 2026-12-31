package driver

import (
	"context"
	"math"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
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

	// Fast path 1: GROUP BY k1[, k2] with radix (1-col single-val) or SinkHashGroupMultiAgg.
	if len(sel.GroupBy) == 1 || len(sel.GroupBy) == 2 {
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

func colAggSpec(c *sqlast.ResultColumn) (agg sqlast.AggKind, path *sqlast.PathExpr, scalar *sqlast.ScalarExpr, ok bool) {
	if c.Scalar != nil {
		if c.Scalar.Kind != sqlast.ScalarAggregate || c.Scalar.TypedConstant || c.Scalar.Right != nil || len(c.Scalar.Whens) != 0 {
			return sqlast.AggNone, nil, nil, false
		}
		return c.Scalar.Agg, c.Scalar.Path, c.Scalar.Left, true
	}
	return c.Agg, c.Path, nil, c.Agg != sqlast.AggNone
}

func isPureMemoryScalarProj(se *sqlast.ScalarExpr) bool {
	if se == nil || se.TypedConstant || se.Kind == sqlast.ScalarAggregate {
		return false
	}
	switch se.Kind {
	case sqlast.ScalarPath, sqlast.ScalarLiteral:
		return true
	case sqlast.ScalarUnary:
		return isPureMemoryScalarProj(se.Left)
	case sqlast.ScalarBinary:
		return isPureMemoryScalarProj(se.Left) && isPureMemoryScalarProj(se.Right)
	case sqlast.ScalarFunc:
		if se.Value.Kind != sqlast.OperandString {
			return false
		}
		if strings.EqualFold(se.Value.Text, "abs") || strings.EqualFold(se.Value.Text, "sqrt") {
			return len(se.Whens) == 1 && isPureMemoryScalarProj(se.Whens[0].Result)
		}
		if strings.EqualFold(se.Value.Text, "mod") {
			return len(se.Whens) == 2 && isPureMemoryScalarProj(se.Whens[0].Result) && isPureMemoryScalarProj(se.Whens[1].Result)
		}
		return false
	default:
		return false
	}
}

func isMemoryDirectEligibleSelect(sel *sqlast.SelectStmt) bool {
	if sel == nil || sel.With != nil || sel.Distinct || sel.LockMode != 0 ||
		len(sel.From) != 1 || sel.Having != nil || len(sel.Windows) != 0 ||
		sel.Offset != nil || sel.Correlation != nil ||
		len(sel.GroupBy) > 2 {
		return false
	}
	if len(sel.OrderBy) > 1 || (len(sel.OrderBy) == 1 && (sel.Limit == nil || len(sel.GroupBy) != 0 || isAggSelect(sel))) {
		return false
	}
	if sel.From[0].Kind != sqlast.RelationTable || sel.From[0].Name == "" || sel.From[0].Query != nil || sel.From[0].Lateral != nil {
		return false
	}
	hasAgg, hasScalarProj := false, false
	for i := range sel.Columns {
		c := &sel.Columns[i]
		if c.AggDistinct || c.AggFilter != nil || c.Window != nil {
			return false
		}
		if c.Scalar != nil {
			if _, _, _, ok := colAggSpec(c); ok {
				hasAgg = true
			} else if isPureMemoryScalarProj(c.Scalar) {
				hasScalarProj = true
			} else {
				return false
			}
		} else if c.Agg != sqlast.AggNone {
			hasAgg = true
		}
		if c.Path != nil && (len(c.Path.Segments) != 1 || c.Path.Segments[0].IsIndex) {
			return false
		}
	}
	if hasScalarProj && (hasAgg || len(sel.GroupBy) != 0) {
		return false
	}
	return true
}

func isAggSelect(sel *sqlast.SelectStmt) bool {
	for i := range sel.Columns {
		if _, _, _, ok := colAggSpec(&sel.Columns[i]); ok {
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

func (d *memoryColumns) isCodeCol(slot int) bool {
	return slot >= 0 && slot < len(d.fields) && !(slot == d.primary && d.keys != nil)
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

func evalMemoryTopKFiltered(
	tbl *tempTable, d *memoryColumns, where *sqlast.Expr, args []any,
	orderSlot int, desc bool, nKeep int, exec *MemoryFastExecutor,
) (matched []uint32, empty, ok bool) {
	b := d.newExprBuilder(args, tbl.rows.first, tbl.rows.count, exec)
	filtRoot, okW := b.lowerPred(where)
	if !okW {
		exec.optNodes = b.nodes[:0]
		return nil, false, false
	}
	exec.optNodes = b.nodes
	if matchAll, isConst := constBoolFilterResult(exec, b.numCols, int(filtRoot)); isConst {
		if !matchAll {
			return nil, true, true
		}
		var err error
		matched, ok, err = exec.EvalTopKIndicesInto(tbl, orderSlot, desc, nKeep, nil, false)
		return matched, len(matched) == 0, ok && err == nil
	}
	// Route to 1-pass DynamicTopKExecutor when orderSlot is already decoded for
	// WHERE (DictWhere: 1.42x faster) or when StrView16 keys are used (StrPK:
	// parity). Otherwise keep compressed zero-decomp SinkFilterIndices +
	// topKSelectI64Sel (1.44x faster on 100k compressed non-order filters).
	orderInWhere := false
	for i := range b.numCols {
		if b.colMap[i] == orderSlot {
			orderInWhere = true
			break
		}
	}
	if !b.usesStrKeys && !orderInWhere && !b.usesFloat {
		numCols := b.numCols
		if numCols == 0 {
			if numCols, ok = d.ensureAggDummyCol(exec, 0); !ok {
				return nil, false, false
			}
		}
		exec.wireProg = exprjit.Program{Nodes: exec.optNodes, NumCols: numCols, FilterNode: int(filtRoot), ValueNode: -1, Sink: exprjit.SinkFilterIndices, FloatMode: exprjit.FloatStrict}
		var nulls [exprjit.MaxCols][]uint64
		filterIdxs, cnt, err := exec.evalFilterIndicesWithArgs(tbl, exec.wireCols[:numCols], nulls, &exec.wireProg, &exec.wireParams, &exec.wireBitsets, &exec.wireBitsetBits, b.nBitsets)
		if err != nil {
			return nil, false, false
		}
		if cnt == 0 {
			return nil, true, true
		}
		k := min(nKeep, int(cnt))
		exec.topKIdx = growSlice(exec.topKIdx, k)
		exec.topKScores = growSlice(exec.topKScores, k)
		exec.topKOut = growSlice(exec.topKOut, k)
		scores, okD := tbl.rows.decodeInt64ColumnInto(orderSlot, exec.topKKeys)
		if !okD {
			return nil, false, false
		}
		exec.topKKeys = scores
		matched = topKSelectI64Sel(filterIdxs[:cnt], scores[:tbl.rows.count], k, desc, exec.topKIdx[:k], exec.topKScores[:k], exec.topKOut[:k])
		return matched, len(matched) == 0, true
	}
	ordNode, okO := b.colNode(orderSlot, false)
	if !okO || b.nParams >= exprjit.MaxParams || len(b.nodes) > exprjit.MaxOps-3 {
		exec.optNodes = b.nodes[:0]
		return nil, false, false
	}
	exec.optNodes = b.nodes
	prog := exprjit.Program{
		Nodes: exec.optNodes, NumCols: b.numCols,
		FilterNode: int(filtRoot), ValueNode: int(ordNode), GroupCol: -1,
		Sink: exprjit.SinkTopKI64, FloatMode: exprjit.FloatStrict,
	}
	tk, err := exec.ensureTopK(nKeep, desc)
	if err != nil {
		return nil, false, false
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
			return nil, false, false
		}
		exec.cols[c], in.Cols[c] = buf, buf
	}
	if b.usesStrKeys {
		ms := memoryF64ScratchPool.Get()
		defer memoryF64ScratchPool.Put(ms)
		if !b.populateStrKeys(ms, in) {
			return nil, false, false
		}
	}
	exec.topKIdx = growSlice(exec.topKIdx, nKeep)
	exec.topKScores = growSlice(exec.topKScores, nKeep)
	cnt, _, err := tk.EvalTopKI64(&prog, in, exec.topKIdx[:nKeep], exec.topKScores[:nKeep])
	if err != nil {
		return nil, false, false
	}
	if cnt == 0 {
		return nil, true, true
	}
	exec.topKOut = finishTopKI64(exec.topKIdx[:cnt], exec.topKScores[:cnt], 0, desc, exec.topKOut)
	return exec.topKOut, false, true
}

func (p *Prepared) writeMemoryDirectTopK(ctx context.Context, dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, sel *sqlast.SelectStmt, colOIDs []int32, formats []int16, args []any, anyFallible bool, orderSlot int, desc bool, limit int, exec *MemoryFastExecutor, flush func([]byte) error) ([]byte, int64, bool, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return dst[:baseLen], 0, true, p.fail(err)
	}
	var slotsBuf [16]int
	slots, hasComputed, ok := d.resolveDirectProjSlots(sel.Columns, slotsBuf[:])
	if !ok {
		return dst[:baseLen], 0, false, nil
	}
	if tbl.rows.count == 0 {
		return dst, 0, true, nil
	}
	var matched []uint32
	if sel.Where != nil {
		var empty bool
		matched, empty, ok = evalMemoryTopKFiltered(tbl, d, sel.Where, args, orderSlot, desc, min(limit, tbl.rows.count), exec)
		if !ok {
			return dst[:baseLen], 0, false, nil
		}
		if empty {
			return dst, 0, true, nil
		}
	} else {
		var err error
		matched, ok, err = exec.EvalTopKIndicesInto(tbl, orderSlot, desc, limit, nil, false)
		if err != nil || !ok {
			return dst[:baseLen], 0, false, nil
		}
	}
	var ms *memoryF64Scratch
	if hasComputed && len(matched) > 0 {
		var okP bool
		if ms, okP = d.evalMemoryDirectProjections(tbl, sel.Columns, slots, colOIDs, args, exec); !okP {
			return dst[:baseLen], 0, false, nil
		}
		if ms != nil {
			defer memoryF64ScratchPool.Put(ms)
		}
	}
	return p.writeMemoryDirectRows(dst, baseLen, tbl, d, slots, colOIDs, formats, anyFallible, matched, len(matched), exec, ms, flush)
}

func (p *Prepared) writeMemoryDirectScan(ctx context.Context, dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, sel *sqlast.SelectStmt, colOIDs []int32, formats []int16, args []any, anyFallible bool, limit int, hasLimit bool, exec *MemoryFastExecutor, flush func([]byte) error) ([]byte, int64, bool, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return dst[:baseLen], 0, true, p.fail(err)
	}
	var slotsBuf [16]int
	slots, hasComputed, ok := d.resolveDirectProjSlots(sel.Columns, slotsBuf[:])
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
	var ms *memoryF64Scratch
	if hasComputed && total > 0 {
		var okP bool
		if ms, okP = d.evalMemoryDirectProjections(tbl, sel.Columns, slots, colOIDs, args, exec); !okP {
			return dst[:baseLen], 0, false, nil
		}
		if ms != nil {
			defer memoryF64ScratchPool.Put(ms)
		}
	}
	return p.writeMemoryDirectRows(dst, baseLen, tbl, d, slots, colOIDs, formats, anyFallible, matched, total, exec, ms, flush)
}

func (p *Prepared) writeMemoryDirectRows(dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, slots []int, colOIDs []int32, formats []int16, anyFallible bool, matched []uint32, total int, exec *MemoryFastExecutor, ms *memoryF64Scratch, flush func([]byte) error) ([]byte, int64, bool, error) {
	width := len(slots)
	var ok bool
	if out, n, ok := tryWriteMemoryDirectScanBinaryWire(dst, baseLen, tbl, d, slots, colOIDs, formats, matched, total, exec, ms, flush); ok {
		return out, n, true, nil
	}
	var f64Mask uint32
	if ms != nil {
		f64Mask = ms.colF64Mask
	}
	if anyFallible && flush != nil {
		infallible := true
		for i, s := range slots {
			if s < 0 {
				switch colOIDs[i] {
				case pgDirectOIDInt2, pgDirectOIDInt4, pgDirectOIDJSON:
					infallible = false
				}
				if !infallible {
					break
				}
				continue
			}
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
			if s < 0 {
				if f64Mask&(uint32(1)<<uint(i)) != 0 {
					dst, ok = appendPGDirectFloat64(dst, ms.outF64[i][row], colOIDs[i], pgDirectFormatFor(formats, i))
				} else {
					dst, ok = appendPGDirectInt64(dst, exec.cols[i][row], colOIDs[i], pgDirectFormatFor(formats, i))
				}
			} else {
				dst, ok = appendMemoryColumnPGv3(dst, d, first, s, row, colOIDs[i], pgDirectFormatFor(formats, i), keyBuf[:0])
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

func getMemoryWireBinaryInt64(width int) *exprjit.CompiledWireBinary {
	if width < 1 || width > memoryWireBinaryMaxCols {
		return nil
	}
	return getCompiledWireBinary(width, 0)
}

func tryWriteMemoryDirectScanBinaryWire(
	dst []byte, baseLen int, tbl *tempTable, d *memoryColumns,
	slots []int, colOIDs []int32, formats []int16,
	matched []uint32, total int, exec *MemoryFastExecutor, ms *memoryF64Scratch, flush func([]byte) error,
) ([]byte, int64, bool) {
	if exec == nil || total < 64 || len(slots) < 1 || len(slots) > memoryWireBinaryMaxCols {
		return dst[:baseLen], 0, false
	}
	var f64Mask uint32
	if ms != nil {
		f64Mask = ms.colF64Mask
	}
	var specs [memoryWireBinaryMaxCols]exprjit.WireColSpec
	hasNarrow := false
	for i, s := range slots {
		if pgDirectFormatFor(formats, i) != 1 {
			return dst[:baseLen], 0, false
		}
		isF64 := f64Mask&(uint32(1)<<uint(i)) != 0
		if isF64 {
			if colOIDs[i] != pgDirectOIDFloat8 {
				return dst[:baseLen], 0, false
			}
			specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColFloat64, ColIdx: i}
			continue
		}
		if colOIDs[i] == pgDirectOIDInt8 {
			if s >= 0 && (!d.isIntCol(s) || d.fields[s].text != nil) {
				return dst[:baseLen], 0, false
			}
			specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt64, ColIdx: i}
			continue
		}
		if s < 0 || !d.isIntCol(s) || d.fields[s].text != nil {
			return dst[:baseLen], 0, false
		}
		lo, hi, okB := d.intColBounds(s, tbl.rows.first, tbl.rows.count)
		if !okB {
			return dst[:baseLen], 0, false
		}
		switch colOIDs[i] {
		case pgDirectOIDInt4:
			if lo < math.MinInt32 || hi > math.MaxInt32 {
				return dst[:baseLen], 0, false
			}
			specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt4, ColIdx: i}
			hasNarrow = true
		case pgDirectOIDInt2:
			if lo < math.MinInt16 || hi > math.MaxInt16 {
				return dst[:baseLen], 0, false
			}
			specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt2, ColIdx: i}
			hasNarrow = true
		default:
			return dst[:baseLen], 0, false
		}
	}
	var cw *exprjit.CompiledWireBinary
	if f64Mask == 0 && !hasNarrow {
		cw = getMemoryWireBinaryInt64(len(slots))
	} else {
		var err error
		cw, err = query.SharedExprJIT().CompileWire(specs[:len(slots)])
		if err != nil {
			return dst[:baseLen], 0, false
		}
	}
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
		if s < 0 {
			if f64Mask&(uint32(1)<<uint(i)) != 0 {
				in.F64Cols[i] = ms.outF64[i][:tbl.rows.count]
			} else {
				in.Cols[i] = exec.cols[i][:tbl.rows.count]
			}
			continue
		}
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
