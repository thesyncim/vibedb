package driver

import (
	"bytes"
	"context"
	"math"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/pgv3enc"
	"github.com/thesyncim/vibemem/memlife"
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
	if p.statement.explain || p.statement.computed != nil || p.statement.views != nil ||
		p.statement.portal != nil || p.statement.outputProcedure() != nil ||
		len(args) != p.statement.NumInput() {
		return dst, 0, false, nil
	}
	if po := p.statement.paramOrder; len(po) > 0 {
		identity := len(po) == len(args)
		if identity {
			for i, num := range po {
				if num != i+1 {
					identity = false
					break
				}
			}
		}
		if !identity {
			var reorderedBuf [8]any
			var reordered []any
			if len(po) <= len(reorderedBuf) {
				reordered = reorderedBuf[:len(po)]
			} else {
				reordered = make([]any, len(po))
			}
			for i, num := range po {
				if num < 1 || num > len(args) {
					return dst, 0, false, nil
				}
				reordered[i] = args[num-1]
			}
			args = reordered
		}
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
		if len(sel.OrderBy) >= 1 {
			if len(sel.GroupBy) != 0 || isAggSelect(sel) || exec == nil || len(sel.OrderBy) > 1+memoryTopKMaxTieKeys {
				return dst[:baseLen], 0, false, nil
			}
			off := int64(0)
			if sel.Offset != nil {
				if off, ok = columnInt(sel.Offset, args); !ok || off < 0 {
					return dst[:baseLen], 0, false, nil
				}
			}
			if lim > memoryTopKMaxK || off > memoryTopKMaxK || lim+off > memoryTopKMaxK {
				return dst[:baseLen], 0, false, nil
			}
			if lim == 0 {
				return dst, 0, true, nil
			}
			return p.writeMemoryDirectTopK(ctx, dst, baseLen, tbl, d, sel, colOIDs, formats, args, anyFallible, int(lim), int(off), exec, flush)
		}
		if sel.Offset == nil && sel.Where == nil && len(sel.GroupBy) == 0 && !isAggSelect(sel) {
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
	agg, path, scalar, _, ok = memoryColAggSpec(c)
	return agg, path, scalar, ok
}

func isPureMemoryScalarPred(ex *sqlast.Expr) bool {
	if ex == nil || ex.Subquery != nil {
		return false
	}
	switch ex.Kind {
	case sqlast.ExprCompare, sqlast.ExprIsNull, sqlast.ExprIn, sqlast.ExprLike, sqlast.ExprBetween, sqlast.ExprConstant,
		sqlast.ExprScalarCompare, sqlast.ExprScalarIsNull, sqlast.ExprScalarTruth:
		return true
	case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
		for i := range ex.Kids {
			if !isPureMemoryScalarPred(ex.Kids[i]) {
				return false
			}
		}
		return len(ex.Kids) > 0
	default:
		return false
	}
}

func memoryScalarGuaranteedNonNull(se *sqlast.ScalarExpr) bool {
	if se == nil || se.TypedConstant {
		return false
	}
	switch se.Kind {
	case sqlast.ScalarPath:
		return true
	case sqlast.ScalarLiteral:
		return se.Value.Kind != sqlast.OperandNull
	case sqlast.ScalarNull:
		return false
	case sqlast.ScalarUnary:
		return memoryScalarGuaranteedNonNull(se.Left)
	case sqlast.ScalarBinary:
		switch se.Op {
		case sqlast.ScalarCoalesce, sqlast.ScalarLeast, sqlast.ScalarGreatest:
			return memoryScalarGuaranteedNonNull(se.Left) || memoryScalarGuaranteedNonNull(se.Right)
		case sqlast.ScalarNullIf:
			return false
		case sqlast.ScalarDistinct, sqlast.ScalarNotDistinct:
			return false // memory_wire_direct_expr emits int64 0/1; PG bool OID is rejected
		default:
			return memoryScalarGuaranteedNonNull(se.Left) && memoryScalarGuaranteedNonNull(se.Right)
		}
	case sqlast.ScalarCase:
		if se.Else == nil || !memoryScalarGuaranteedNonNull(se.Else) {
			return false
		}
		for i := range se.Whens {
			if !memoryScalarGuaranteedNonNull(se.Whens[i].Result) {
				return false
			}
		}
		return len(se.Whens) > 0
	case sqlast.ScalarFunc:
		if se.Value.Kind != sqlast.OperandString {
			return false
		}
		if strings.EqualFold(se.Value.Text, "abs") || strings.EqualFold(se.Value.Text, "sqrt") {
			return len(se.Whens) == 1 && memoryScalarGuaranteedNonNull(se.Whens[0].Result)
		}
		if strings.EqualFold(se.Value.Text, "mod") {
			return len(se.Whens) == 2 && memoryScalarGuaranteedNonNull(se.Whens[0].Result) && memoryScalarGuaranteedNonNull(se.Whens[1].Result)
		}
		return false
	default:
		return false
	}
}

func isPureMemoryScalarProjInner(se *sqlast.ScalarExpr) bool {
	if se == nil || se.TypedConstant || se.Kind == sqlast.ScalarAggregate {
		return false
	}
	switch se.Kind {
	case sqlast.ScalarPath, sqlast.ScalarLiteral, sqlast.ScalarNull:
		return true
	case sqlast.ScalarUnary:
		return isPureMemoryScalarProjInner(se.Left)
	case sqlast.ScalarBinary:
		switch se.Op {
		case sqlast.ScalarDistinct, sqlast.ScalarNotDistinct:
			return false
		default:
			return isPureMemoryScalarProjInner(se.Left) && isPureMemoryScalarProjInner(se.Right)
		}
	case sqlast.ScalarCase:
		if len(se.Whens) == 0 {
			return false
		}
		if se.Else != nil && !isPureMemoryScalarProjInner(se.Else) {
			return false
		}
		if se.Left != nil && !isPureMemoryScalarProjInner(se.Left) {
			return false
		}
		for i := range se.Whens {
			arm := &se.Whens[i]
			if se.Left == nil {
				if !isPureMemoryScalarPred(arm.Predicate) {
					return false
				}
			} else if !isPureMemoryScalarProjInner(arm.Match) {
				return false
			}
			if !isPureMemoryScalarProjInner(arm.Result) {
				return false
			}
		}
		return true
	case sqlast.ScalarFunc:
		if se.Value.Kind != sqlast.OperandString {
			return false
		}
		if strings.EqualFold(se.Value.Text, "abs") || strings.EqualFold(se.Value.Text, "sqrt") {
			return len(se.Whens) == 1 && isPureMemoryScalarProjInner(se.Whens[0].Result)
		}
		if strings.EqualFold(se.Value.Text, "mod") {
			return len(se.Whens) == 2 && isPureMemoryScalarProjInner(se.Whens[0].Result) && isPureMemoryScalarProjInner(se.Whens[1].Result)
		}
		return false
	default:
		return false
	}
}

func isPureMemoryScalarProj(se *sqlast.ScalarExpr) bool {
	if !isPureMemoryScalarProjInner(se) {
		return false
	}
	// Top-level ScalarNull is emitted directly via nullMask. Any other top-level
	// scalar runs through evalMemoryDirectProjections (OutNulls == nil), so
	// require guaranteed non-null output to avoid silently writing 0 for NULL.
	if se.Kind == sqlast.ScalarNull {
		return true
	}
	return memoryScalarGuaranteedNonNull(se)
}

func isMemoryDirectEligibleSelect(sel *sqlast.SelectStmt) bool {
	if sel == nil || sel.With != nil || sel.Set != nil || sel.Distinct || sel.DistinctGrouped ||
		len(sel.DistinctOnExprs()) != 0 || len(sel.GroupByScalarExprs()) != 0 ||
		sel.LockMode != 0 ||
		len(sel.From) != 1 || sel.Having != nil || len(sel.Windows) != 0 ||
		sel.Correlation != nil ||
		len(sel.GroupBy) > 2 {
		return false
	}
	hasOrder := len(sel.OrderBy) > 0
	if sel.Offset != nil && (!hasOrder || sel.Limit == nil || len(sel.GroupBy) != 0 || isAggSelect(sel)) {
		return false
	}
	if hasOrder && (sel.Limit == nil || len(sel.GroupBy) != 0 || isAggSelect(sel) || len(sel.OrderBy) > 1+memoryTopKMaxTieKeys) {
		return false
	}
	if sel.From[0].Kind != sqlast.RelationTable || sel.From[0].Name == "" || sel.From[0].Query != nil || sel.From[0].Lateral != nil {
		return false
	}
	hasAgg, hasScalarProj := false, false
	for i := range sel.Columns {
		c := &sel.Columns[i]
		if c.AggDistinct || c.Window != nil {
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
		} else if c.AggFilter != nil {
			return false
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
	return dst[:0], int64(outRow), true, errColumnarWireFailed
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

const memoryTopKMaxTieKeys = 15

type memoryTopKKeySpec struct {
	slot       int
	isTextPK   bool
	isDict     bool
	desc       bool
	nullsFirst bool
}

type memoryTopKExecKey struct {
	k          int
	minMode    bool
	nullsFirst bool
	hasTie     bool
}

type memoryTopKScratch struct {
	d          *memoryColumns
	first      int64
	keys       [memoryTopKMaxTieKeys]memoryTopKKeySpec
	nKeys      int
	tieBreakFn func(int32, int32) int
	execs      map[memoryTopKExecKey]*exprjit.DynamicTopKExecutor
	f64Buf     []float64
	nullBuf    []bool
}

func (ks *memoryTopKScratch) compareTie(rowA, rowB int32) int {
	d, first := ks.d, ks.first
	ra, rb := int(rowA), int(rowB)
	var bufA, bufB [maxPageKeyBytes]byte
	for i := range ks.nKeys {
		tk := &ks.keys[i]
		var c int
		if tk.isTextPK {
			ka := d.keys.appendKey(bufA[:0], ra)
			kb := d.keys.appendKey(bufB[:0], rb)
			c = bytes.Compare(ka, kb)
		} else if tk.isDict {
			f := &d.fields[tk.slot]
			ca, cb := f.code(ra), f.code(rb)
			if ca != cb {
				sa, _ := f.text.values[ca].Text()
				sb, _ := f.text.values[cb].Text()
				if sa < sb {
					c = -1
				} else if sa > sb {
					c = 1
				}
			}
		} else {
			va := d.integer(tk.slot, ra, first)
			vb := d.integer(tk.slot, rb, first)
			if va < vb {
				c = -1
			} else if va > vb {
				c = 1
			}
		}
		if c != 0 {
			if tk.desc {
				return -c
			}
			return c
		}
	}
	return 0
}

func (ks *memoryTopKScratch) ensureExec(k int, desc, nullsFirst, hasTie bool, cache *exprjit.CodeCache) (*exprjit.DynamicTopKExecutor, error) {
	key := memoryTopKExecKey{k: k, minMode: !desc, nullsFirst: nullsFirst, hasTie: hasTie}
	if ex := ks.execs[key]; ex != nil {
		return ex, nil
	}
	var tb func(int32, int32) int
	if hasTie {
		tb = ks.tieBreakFn
	}
	ex, err := exprjit.NewDynamicTopKExecutor(exprjit.DynamicTopKConfig{
		K:          k,
		MinMode:    !desc,
		NullsFirst: nullsFirst,
		TieBreak:   tb,
		Cache:      cache,
	})
	if err != nil {
		return nil, err
	}
	if ks.execs == nil {
		ks.execs = make(map[memoryTopKExecKey]*exprjit.DynamicTopKExecutor, 4)
	}
	if len(ks.execs) >= 16 {
		for old := range ks.execs {
			delete(ks.execs, old)
			break
		}
	}
	ks.execs[key] = ex
	return ex, nil
}

var memoryTopKScratchPool = memlife.NewPool(
	func() *memoryTopKScratch {
		ks := &memoryTopKScratch{}
		ks.tieBreakFn = ks.compareTie
		return ks
	},
	func(ks *memoryTopKScratch) bool {
		ks.d = nil
		ks.nKeys = 0
		return true
	},
)

func resolveMemoryTopKTerm(sel *sqlast.SelectStmt, ord *sqlast.OrderTerm) (path *sqlast.PathExpr, scalar *sqlast.ScalarExpr, ok bool) {
	if ord.Output > 0 {
		if ord.Output > len(sel.Columns) {
			return nil, nil, false
		}
		rc := &sel.Columns[ord.Output-1]
		if rc.Agg != sqlast.AggNone || rc.Window != nil {
			return nil, nil, false
		}
		return rc.Path, rc.Scalar, rc.Path != nil || rc.Scalar != nil
	}
	return ord.Path, ord.Scalar, ord.Path != nil || ord.Scalar != nil
}

func resolveMemoryNullProjMask(cols []sqlast.ResultColumn, slots, evalBuf []int) (nullMask uint32, evalSlots []int, hasEvalComputed bool, ok bool) {
	if len(slots) > 32 {
		return 0, slots, false, false
	}
	for i, s := range slots {
		if s >= 0 {
			continue
		}
		if cols[i].Scalar != nil && cols[i].Scalar.Kind == sqlast.ScalarNull {
			nullMask |= uint32(1) << uint(i)
		} else {
			hasEvalComputed = true
		}
	}
	if nullMask == 0 {
		return 0, slots, hasEvalComputed, true
	}
	if len(slots) <= len(evalBuf) {
		evalSlots = evalBuf[:len(slots)]
		copy(evalSlots, slots)
	} else {
		evalSlots = slices.Clone(slots)
	}
	for i := range evalSlots {
		if nullMask&(uint32(1)<<uint(i)) != 0 {
			evalSlots[i] = 0
		}
	}
	return nullMask, evalSlots, hasEvalComputed, true
}

func evalMemoryTopK(
	tbl *tempTable, d *memoryColumns, where *sqlast.Expr, args []any,
	orderSlot int, ordScalar *sqlast.ScalarExpr, desc, nullsFirst bool,
	nKeep int, exec *MemoryFastExecutor, ks *memoryTopKScratch,
) (matched []uint32, empty, ok bool) {
	hasTie := ks != nil && ks.nKeys > 0
	isScalarOrder := ordScalar != nil
	b := d.newExprBuilder(args, tbl.rows.first, tbl.rows.count, exec)
	filtNode := int32(-1)
	if where != nil {
		var okW bool
		filtNode, okW = b.lowerPred(where)
		if !okW {
			exec.optNodes = b.nodes[:0]
			return nil, false, false
		}
		exec.optNodes = b.nodes
		if matchAll, isConst := constBoolFilterResult(exec, b.numCols, int(filtNode)); isConst {
			if !matchAll {
				return nil, true, true
			}
			filtNode = -1
			if !hasTie && !isScalarOrder && !nullsFirst {
				var err error
				matched, ok, err = exec.EvalTopKIndicesInto(tbl, orderSlot, desc, nKeep, nil, false)
				return matched, len(matched) == 0, ok && err == nil
			}
		}
	}
	// Fast path for single-key unfiltered non-null bare integer column.
	if filtNode < 0 && !hasTie && !isScalarOrder {
		var err error
		matched, ok, err = exec.EvalTopKIndicesInto(tbl, orderSlot, desc, nKeep, nil, false)
		return matched, len(matched) == 0, ok && err == nil
	}
	// Route to 1-pass DynamicTopKExecutor when multi-key, scalar order,
	// orderSlot is already decoded for WHERE, or StrView16 keys are used.
	// Otherwise keep compressed zero-decomp SinkFilterIndices + topKSelectI64Sel.
	orderInWhere := false
	for i := range b.numCols {
		if b.colMap[i] == orderSlot {
			orderInWhere = true
			break
		}
	}
	if filtNode >= 0 && !hasTie && !isScalarOrder && !b.usesStrKeys && !orderInWhere && !b.usesFloat {
		numCols := b.numCols
		if numCols == 0 {
			if numCols, ok = d.ensureAggDummyCol(exec, 0); !ok {
				return nil, false, false
			}
		}
		exec.wireProg = exprjit.Program{Nodes: exec.optNodes, NumCols: numCols, FilterNode: int(filtNode), ValueNode: -1, Sink: exprjit.SinkFilterIndices, FloatMode: exprjit.FloatStrict}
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
	var ordNode int32
	isFloat := false
	if isScalarOrder {
		if !memoryScalarGuaranteedNonNull(ordScalar) {
			exec.optNodes = b.nodes[:0]
			return nil, false, false
		}
		ev, okO := b.lowerScalarVal(ordScalar, false)
		if !okO || b.nParams >= exprjit.MaxParams || len(b.nodes) > exprjit.MaxOps-3 {
			exec.optNodes = b.nodes[:0]
			return nil, false, false
		}
		ordNode, isFloat = ev.node, ev.isFloat
	} else {
		var okO bool
		ordNode, okO = b.colNode(orderSlot, false)
		if !okO || b.nParams >= exprjit.MaxParams || len(b.nodes) > exprjit.MaxOps-3 {
			exec.optNodes = b.nodes[:0]
			return nil, false, false
		}
	}
	exec.optNodes = b.nodes
	sink := exprjit.SinkTopKI64
	if isFloat {
		sink = exprjit.SinkTopKF64
	}
	prog := exprjit.Program{
		Nodes: exec.optNodes, NumCols: b.numCols,
		FilterNode: int(filtNode), ValueNode: int(ordNode), GroupCol: -1,
		Sink: sink, FloatMode: exprjit.FloatStrict,
	}
	var tk *exprjit.DynamicTopKExecutor
	var err error
	if hasTie || nullsFirst {
		tk, err = ks.ensureExec(nKeep, desc, nullsFirst, hasTie, exec.ensureJIT().Cache())
	} else {
		tk, err = exec.ensureTopK(nKeep, desc)
	}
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
	var tb func(int32, int32) int
	if hasTie {
		tb = ks.tieBreakFn
	}
	exec.topKIdx = growSlice(exec.topKIdx, nKeep)
	var cnt int
	if isFloat {
		ks.f64Buf = growSlice(ks.f64Buf, nKeep)
		cnt, _, err = tk.EvalTopKF64(&prog, in, exec.topKIdx[:nKeep], ks.f64Buf[:nKeep])
		if err != nil {
			return nil, false, false
		}
		if cnt == 0 {
			return nil, true, true
		}
		if hasTie {
			ks.nullBuf = growSlice(ks.nullBuf, cnt)
			clear(ks.nullBuf[:cnt])
			sortTopKF64Full(exec.topKIdx[:cnt], ks.f64Buf[:cnt], ks.nullBuf[:cnt], desc, nullsFirst, tb)
			exec.topKOut = copyTopKIndices(exec.topKIdx[:cnt], 0, exec.topKOut)
		} else {
			exec.topKOut = finishTopKF64(exec.topKIdx[:cnt], ks.f64Buf[:cnt], 0, desc, exec.topKOut)
		}
		return exec.topKOut, false, true
	}
	exec.topKScores = growSlice(exec.topKScores, nKeep)
	cnt, _, err = tk.EvalTopKI64(&prog, in, exec.topKIdx[:nKeep], exec.topKScores[:nKeep])
	if err != nil {
		return nil, false, false
	}
	if cnt == 0 {
		return nil, true, true
	}
	if hasTie {
		ks.nullBuf = growSlice(ks.nullBuf, cnt)
		clear(ks.nullBuf[:cnt])
		sortTopKI64Full(exec.topKIdx[:cnt], exec.topKScores[:cnt], ks.nullBuf[:cnt], desc, nullsFirst, tb)
		exec.topKOut = copyTopKIndices(exec.topKIdx[:cnt], 0, exec.topKOut)
	} else {
		exec.topKOut = finishTopKI64(exec.topKIdx[:cnt], exec.topKScores[:cnt], 0, desc, exec.topKOut)
	}
	return exec.topKOut, false, true
}

func (p *Prepared) writeMemoryDirectTopK(ctx context.Context, dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, sel *sqlast.SelectStmt, colOIDs []int32, formats []int16, args []any, anyFallible bool, limit, offset int, exec *MemoryFastExecutor, flush func([]byte) error) ([]byte, int64, bool, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return dst[:baseLen], 0, true, p.fail(err)
	}
	ord0 := &sel.OrderBy[0]
	ordPath, ordScalar, okTerm := resolveMemoryTopKTerm(sel, ord0)
	if !okTerm {
		return dst[:baseLen], 0, false, nil
	}
	orderSlot := -1
	if ordScalar == nil {
		orderSlot = d.colSlot(ordPath)
		if !d.isIntCol(orderSlot) {
			return dst[:baseLen], 0, false, nil
		}
	}
	var slotsBuf, evalBuf [16]int
	slots, hasComputed, ok := d.resolveDirectProjSlots(sel.Columns, slotsBuf[:])
	if !ok {
		return dst[:baseLen], 0, false, nil
	}
	nullMask, evalSlots, hasEvalComputed, okM := resolveMemoryNullProjMask(sel.Columns, slots, evalBuf[:])
	if !okM {
		return dst[:baseLen], 0, false, nil
	}
	_ = hasComputed
	if tbl.rows.count == 0 || offset >= tbl.rows.count {
		return dst, 0, true, nil
	}
	var ks *memoryTopKScratch
	needKS := len(sel.OrderBy) > 1 || ordScalar != nil || ord0.Nulls != 0 || ord0.Desc
	if needKS {
		ks = memoryTopKScratchPool.Get()
		defer memoryTopKScratchPool.Put(ks)
		ks.d, ks.first = d, tbl.rows.first
		ks.nKeys = 0
		for i := 1; i < len(sel.OrderBy); i++ {
			ti := &sel.OrderBy[i]
			tPath, tScalar, okT := resolveMemoryTopKTerm(sel, ti)
			if !okT || tScalar != nil || tPath == nil {
				return dst[:baseLen], 0, false, nil
			}
			ts := d.colSlot(tPath)
			if ts < 0 || ts >= len(d.fields) {
				return dst[:baseLen], 0, false, nil
			}
			isTextPK := ts == d.primary && d.keys != nil
			isDict := !isTextPK && d.fields[ts].text != nil
			ks.keys[ks.nKeys] = memoryTopKKeySpec{
				slot:       ts,
				isTextPK:   isTextPK,
				isDict:     isDict,
				desc:       ti.Desc,
				nullsFirst: durableNullsFirst(ti.Desc, ti.Nulls),
			}
			ks.nKeys++
		}
	}
	nKeep := min(limit+offset, tbl.rows.count)
	// memoryColumns is strictly non-null and ordScalar is checked non-null, so
	// passing nullsFirst=false keeps DynamicTopKExecutor's native cutoff filter active.
	matched, empty, okE := evalMemoryTopK(tbl, d, sel.Where, args, orderSlot, ordScalar, ord0.Desc, false, nKeep, exec, ks)
	if !okE {
		return dst[:baseLen], 0, false, nil
	}
	if empty || offset >= len(matched) {
		return dst, 0, true, nil
	}
	matched = matched[offset:]
	var ms *memoryF64Scratch
	if hasEvalComputed && len(matched) > 0 {
		var okP bool
		if ms, okP = d.evalMemoryDirectProjections(tbl, sel.Columns, evalSlots, colOIDs, args, exec); !okP {
			return dst[:baseLen], 0, false, nil
		}
		if ms != nil {
			defer memoryF64ScratchPool.Put(ms)
		}
	}
	return p.writeMemoryDirectRows(dst, baseLen, tbl, d, slots, nullMask, colOIDs, formats, anyFallible, matched, len(matched), exec, ms, flush)
}

func (p *Prepared) writeMemoryDirectScan(ctx context.Context, dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, sel *sqlast.SelectStmt, colOIDs []int32, formats []int16, args []any, anyFallible bool, limit int, hasLimit bool, exec *MemoryFastExecutor, flush func([]byte) error) ([]byte, int64, bool, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return dst[:baseLen], 0, true, p.fail(err)
	}
	var slotsBuf, evalBuf [16]int
	slots, _, ok := d.resolveDirectProjSlots(sel.Columns, slotsBuf[:])
	if !ok {
		return dst[:baseLen], 0, false, nil
	}
	nullMask, evalSlots, hasEvalComputed, okM := resolveMemoryNullProjMask(sel.Columns, slots, evalBuf[:])
	if !okM {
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
	if hasEvalComputed && total > 0 {
		var okP bool
		if ms, okP = d.evalMemoryDirectProjections(tbl, sel.Columns, evalSlots, colOIDs, args, exec); !okP {
			return dst[:baseLen], 0, false, nil
		}
		if ms != nil {
			defer memoryF64ScratchPool.Put(ms)
		}
	}
	return p.writeMemoryDirectRows(dst, baseLen, tbl, d, slots, nullMask, colOIDs, formats, anyFallible, matched, total, exec, ms, flush)
}

func (p *Prepared) writeMemoryDirectRows(dst []byte, baseLen int, tbl *tempTable, d *memoryColumns, slots []int, nullMask uint32, colOIDs []int32, formats []int16, anyFallible bool, matched []uint32, total int, exec *MemoryFastExecutor, ms *memoryF64Scratch, flush func([]byte) error) ([]byte, int64, bool, error) {
	width := len(slots)
	var ok bool
	if nullMask == 0 {
		if out, n, ok := tryWriteMemoryDirectScanBinaryWire(dst, baseLen, tbl, d, slots, colOIDs, formats, matched, total, exec, ms, flush); ok {
			return out, n, true, nil
		}
	}
	var f64Mask uint32
	if ms != nil {
		f64Mask = ms.colF64Mask
	}
	if anyFallible && flush != nil {
		infallible := true
		for i, s := range slots {
			if nullMask&(uint32(1)<<uint(i)) != 0 {
				continue
			}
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
			if nullMask&(uint32(1)<<uint(i)) != 0 {
				dst, ok = pgv3enc.AppendNull(dst), true
			} else if s < 0 {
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
	hasText := false
	maxRow := 7
	for i, s := range slots {
		fmtCode := pgDirectFormatFor(formats, i)
		if fmtCode != 0 && fmtCode != 1 {
			return dst[:baseLen], 0, false
		}
		isF64 := f64Mask&(uint32(1)<<uint(i)) != 0
		if isF64 {
			if fmtCode != 1 || colOIDs[i] != pgDirectOIDFloat8 {
				return dst[:baseLen], 0, false
			}
			specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColFloat64, ColIdx: i}
			maxRow += 12
			continue
		}
		if colOIDs[i] == pgDirectOIDInt8 {
			if s >= 0 && (!d.isIntCol(s) || d.fields[s].text != nil) {
				return dst[:baseLen], 0, false
			}
			if fmtCode == 1 {
				specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt64, ColIdx: i}
				maxRow += 12
			} else {
				specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt64Text, ColIdx: i}
				hasText = true
				maxRow += 24
			}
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
			if fmtCode == 1 {
				specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt4, ColIdx: i}
				hasNarrow = true
				maxRow += 8
			} else {
				specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt64Text, ColIdx: i}
				hasText = true
				maxRow += 24
			}
		case pgDirectOIDInt2:
			if lo < math.MinInt16 || hi > math.MaxInt16 {
				return dst[:baseLen], 0, false
			}
			if fmtCode == 1 {
				specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt2, ColIdx: i}
				hasNarrow = true
				maxRow += 6
			} else {
				specs[i] = exprjit.WireColSpec{Kind: exprjit.WireColInt64Text, ColIdx: i}
				hasText = true
				maxRow += 24
			}
		default:
			return dst[:baseLen], 0, false
		}
	}
	var cw *exprjit.CompiledWireBinary
	if f64Mask == 0 && !hasNarrow && !hasText {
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
	maxBytes := total * maxRow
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
