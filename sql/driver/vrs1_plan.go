package driver

import (
	"cmp"
	"math"
	"slices"
	"strconv"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

type vrs1QueryShape uint8

const (
	vrs1ShapeNone vrs1QueryShape = iota
	vrs1ShapeCountAll
	vrs1ShapeScan
	vrs1ShapePointPK
	vrs1ShapeRangePK
	vrs1ShapeFilterScan
	vrs1ShapeOrderLimit
	vrs1ShapeAgg
)

type vrs1Pred struct {
	col        int
	kind       durable.TypedColumnKind
	exprKind   sqlast.ExprKind
	op         sqlast.CmpOp
	negated    bool
	isTemporal bool
	val1       sqlast.Operand
	val2       sqlast.Operand
	list       []sqlast.Operand
}

type vrs1AggOutput struct {
	agg     sqlast.AggKind // AggNone means this output is the GROUP BY key
	col     int            // -1 for COUNT(*)
	colKind durable.TypedColumnKind
	isTime  bool
}

type vrs1QueryPlan struct {
	shape      vrs1QueryShape
	tableName  string
	projCols   []int // VRS1 schema column ordinals in SELECT output order
	colKinds   []durable.TypedColumnKind
	outHeaders []string
	pkOp1      sqlast.Operand
	pkOp2      sqlast.Operand
	isStar     bool

	preds []vrs1Pred

	hasOrder        bool
	orderCol        int // VRS1 col ordinal (row queries) or output ordinal (grouped queries)
	orderKind       durable.TypedColumnKind
	orderDesc       bool
	orderNullsFirst bool
	orderOutputOrd  int // 0-based output ordinal for GROUP BY ORDER BY, else -1
	hasLimit        bool
	limitOp         sqlast.Operand

	hasGroupBy  bool
	groupCol    int
	groupKind   durable.TypedColumnKind
	groupIsTime bool
	aggOutputs  []vrs1AggOutput
}

func vrs1FindColumn(colNames []string, path *sqlast.PathExpr) (int, bool) {
	if path == nil || len(path.Segments) != 1 || path.Segments[0].IsIndex {
		return -1, false
	}
	name := path.Segments[0].Key
	for i, n := range colNames {
		if n == name {
			return i, true
		}
	}
	return -1, false
}

func vrs1CompileOnePred(e *sqlast.Expr, meta *tableMeta, schema *durable.TypedTupleSchema, colNames []string) (vrs1Pred, bool) {
	if e == nil || e.RightPath != nil || e.Subquery != nil || e.ScalarLeft != nil || e.ScalarRight != nil || e.Agg != sqlast.AggNone {
		return vrs1Pred{}, false
	}
	col, ok := vrs1FindColumn(colNames, e.Path)
	if !ok {
		return vrs1Pred{}, false
	}
	kind, err := schema.ColumnKind(col)
	if err != nil {
		return vrs1Pred{}, false
	}
	isTemp := meta.vrs1ColumnIsTemporal(col)
	switch e.Kind {
	case sqlast.ExprIsNull:
		return vrs1Pred{
			col: col, kind: kind, exprKind: sqlast.ExprIsNull, negated: e.Negated, isTemporal: isTemp,
		}, true
	case sqlast.ExprCompare:
		if e.Negated {
			return vrs1Pred{}, false
		}
		if isTemp && e.Op != sqlast.OpEq && e.Op != sqlast.OpNe {
			return vrs1Pred{}, false
		}
		if kind == durable.TypedColBool && e.Op != sqlast.OpEq && e.Op != sqlast.OpNe {
			return vrs1Pred{}, false
		}
		return vrs1Pred{
			col: col, kind: kind, exprKind: sqlast.ExprCompare, op: e.Op, val1: e.Value, isTemporal: isTemp,
		}, true
	case sqlast.ExprBetween:
		if len(e.List) != 2 || isTemp || kind == durable.TypedColBool {
			return vrs1Pred{}, false
		}
		return vrs1Pred{
			col: col, kind: kind, exprKind: sqlast.ExprBetween, negated: e.Negated,
			val1: e.List[0], val2: e.List[1], isTemporal: isTemp,
		}, true
	case sqlast.ExprIn:
		if len(e.List) == 0 || len(e.List) > vrs1MaxInList {
			return vrs1Pred{}, false
		}
		return vrs1Pred{
			col: col, kind: kind, exprKind: sqlast.ExprIn, negated: e.Negated,
			list: e.List, isTemporal: isTemp,
		}, true
	default:
		return vrs1Pred{}, false
	}
}

func vrs1CompilePredicates(where *sqlast.Expr, meta *tableMeta, schema *durable.TypedTupleSchema, colNames []string) ([]vrs1Pred, bool) {
	if where == nil {
		return nil, true
	}
	if where.Kind == sqlast.ExprAnd {
		if len(where.Kids) == 0 || len(where.Kids) > 32 {
			return nil, false
		}
		preds := make([]vrs1Pred, 0, len(where.Kids))
		for _, e := range where.Kids {
			p, ok := vrs1CompileOnePred(e, meta, schema, colNames)
			if !ok {
				return nil, false
			}
			preds = append(preds, p)
		}
		return preds, true
	}
	p, ok := vrs1CompileOnePred(where, meta, schema, colNames)
	if !ok {
		return nil, false
	}
	return []vrs1Pred{p}, true
}

func (s *stmt) matchVRS1Query(t *table, schema *durable.TypedTupleSchema, pkCol int, colNames []string) (vrs1QueryPlan, bool) {
	if s.tree == nil || s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil {
		return vrs1QueryPlan{}, false
	}
	sel := s.tree.Select
	if sel.With != nil || sel.Distinct || sel.DistinctGrouped ||
		len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable || sel.From[0].Query != nil ||
		sel.Having != nil || len(sel.Windows) != 0 ||
		len(sel.OrderBy) > 1 || sel.Offset != nil || sel.FetchWithTies() ||
		sel.Set != nil || sel.LockMode != 0 || sel.Correlation != nil {
		return vrs1QueryPlan{}, false
	}
	if len(sel.Columns) == 0 || len(sel.GroupBy) > 1 {
		return vrs1QueryPlan{}, false
	}

	plan := vrs1QueryPlan{
		tableName:      sel.From[0].Name,
		orderCol:       -1,
		orderOutputOrd: -1,
		groupCol:       -1,
	}

	// Fast COUNT(*) shape (no WHERE, no GROUP BY, no ORDER BY, no LIMIT).
	if len(sel.Columns) == 1 && sel.Where == nil && len(sel.GroupBy) == 0 && len(sel.OrderBy) == 0 && sel.Limit == nil &&
		sel.Columns[0].Agg == sqlast.AggCount && !sel.Columns[0].AggDistinct &&
		sel.Columns[0].AggFilter == nil && sel.Columns[0].Path == nil &&
		sel.Columns[0].Window == nil && sel.Columns[0].Scalar == nil {
		plan.shape = vrs1ShapeCountAll
		plan.outHeaders = s.query.Columns()
		if len(plan.outHeaders) != 1 {
			plan.outHeaders = []string{"count"}
		}
		return plan, true
	}

	preds, ok := vrs1CompilePredicates(sel.Where, t.meta, schema, colNames)
	if !ok {
		return vrs1QueryPlan{}, false
	}
	plan.preds = preds

	if sel.Limit != nil {
		plan.hasLimit = true
		plan.limitOp = *sel.Limit
	}

	hasAgg := len(sel.GroupBy) > 0
	for _, rc := range sel.Columns {
		if rc.Window != nil || rc.Scalar != nil {
			return vrs1QueryPlan{}, false
		}
		if rc.Agg != sqlast.AggNone {
			hasAgg = true
		}
	}

	if hasAgg {
		return s.matchVRS1AggPlan(t, schema, colNames, sel, plan)
	}

	// Row projection columns.
	if len(sel.Columns) == 1 && sel.Columns[0].Path != nil && len(sel.Columns[0].Path.Segments) == 0 &&
		sel.Columns[0].Agg == sqlast.AggNone {
		plan.isStar = true
		plan.projCols = make([]int, len(colNames))
		plan.colKinds = make([]durable.TypedColumnKind, len(colNames))
		for i := range colNames {
			plan.projCols[i] = i
		}
	} else {
		plan.projCols = make([]int, len(sel.Columns))
		plan.colKinds = make([]durable.TypedColumnKind, len(sel.Columns))
		for i, rc := range sel.Columns {
			col, found := vrs1FindColumn(colNames, rc.Path)
			if !found {
				return vrs1QueryPlan{}, false
			}
			plan.projCols[i] = col
		}
	}
	for i, col := range plan.projCols {
		kind, err := schema.ColumnKind(col)
		if err != nil {
			return vrs1QueryPlan{}, false
		}
		plan.colKinds[i] = kind
	}
	plan.outHeaders = s.query.Columns()
	if len(plan.outHeaders) != len(plan.projCols) {
		return vrs1QueryPlan{}, false
	}

	if len(sel.OrderBy) == 1 {
		term := sel.OrderBy[0]
		if term.Scalar != nil || term.Output != 0 {
			return vrs1QueryPlan{}, false
		}
		orderCol, found := vrs1FindColumn(colNames, term.Path)
		if !found || t.meta.vrs1ColumnIsTemporal(orderCol) {
			return vrs1QueryPlan{}, false
		}
		orderKind, err := schema.ColumnKind(orderCol)
		if err != nil {
			return vrs1QueryPlan{}, false
		}
		plan.hasOrder = true
		plan.orderCol = orderCol
		plan.orderKind = orderKind
		plan.orderDesc = term.Desc
		plan.orderNullsFirst = (term.Desc && term.Nulls != sqlast.WindowNullsLast) || (!term.Desc && term.Nulls == sqlast.WindowNullsFirst)
		if len(preds) == 1 && !plan.hasLimit && pkCol >= 0 && orderCol == pkCol &&
			preds[0].col == pkCol && !preds[0].negated && preds[0].exprKind == sqlast.ExprBetween {
			plan.shape = vrs1ShapeRangePK
			plan.pkOp1 = preds[0].val1
			plan.pkOp2 = preds[0].val2
			return plan, true
		}
		plan.shape = vrs1ShapeOrderLimit
		return plan, true
	}

	if len(preds) == 0 {
		plan.shape = vrs1ShapeScan
		return plan, true
	}

	// Fast single PK point / range shapes matching existing zero-overhead path.
	if len(preds) == 1 && !plan.hasLimit && pkCol >= 0 && preds[0].col == pkCol && !preds[0].negated {
		p0 := preds[0]
		if p0.exprKind == sqlast.ExprCompare && p0.op == sqlast.OpEq {
			plan.shape = vrs1ShapePointPK
			plan.pkOp1 = p0.val1
			return plan, true
		}
		if p0.exprKind == sqlast.ExprBetween {
			plan.shape = vrs1ShapeRangePK
			plan.pkOp1 = p0.val1
			plan.pkOp2 = p0.val2
			return plan, true
		}
	}

	plan.shape = vrs1ShapeFilterScan
	return plan, true
}

func vrs1CompileAggSelectItem(
	rc sqlast.ResultColumn,
	metas [vrs1JoinMaxTables]*tableMeta,
	schemas [vrs1JoinMaxTables]*durable.TypedTupleSchema,
	colNames [vrs1JoinMaxTables][]string,
	numTables int,
	hasGroupBy bool,
	groupTbl, groupCol int,
	groupKind durable.TypedColumnKind,
	groupIsTime bool,
) (out vrs1JoinAggOutput, ok bool) {
	if rc.AggDistinct || rc.AggFilter != nil || rc.Window != nil || rc.Scalar != nil {
		return out, false
	}
	if rc.Agg == sqlast.AggNone {
		if !hasGroupBy || rc.Path == nil {
			return out, false
		}
		if numTables > 1 && rc.Path.Source != groupTbl {
			return out, false
		}
		col, found := vrs1FindColumn(colNames[groupTbl], rc.Path)
		if !found || col != groupCol {
			return out, false
		}
		return vrs1JoinAggOutput{agg: sqlast.AggNone, tbl: groupTbl, col: col, colKind: groupKind}, true
	}
	if rc.Agg == sqlast.AggCount && rc.Path == nil {
		return vrs1JoinAggOutput{agg: sqlast.AggCount, tbl: -1, col: -1}, true
	}
	if rc.Path == nil {
		return out, false
	}
	tbl := 0
	if numTables > 1 {
		if rc.Path.Source < 0 || rc.Path.Source >= numTables {
			return out, false
		}
		tbl = rc.Path.Source
	}
	col, found := vrs1FindColumn(colNames[tbl], rc.Path)
	if !found {
		return out, false
	}
	kind, err := schemas[tbl].ColumnKind(col)
	if err != nil {
		return out, false
	}
	switch rc.Agg {
	case sqlast.AggCount:
	case sqlast.AggSum, sqlast.AggAvg:
		if kind != durable.TypedColInt64 && kind != durable.TypedColFloat64 {
			return out, false
		}
	case sqlast.AggMin, sqlast.AggMax:
		if metas[tbl].vrs1ColumnIsTemporal(col) {
			return out, false
		}
	default:
		return out, false
	}
	_ = groupIsTime
	return vrs1JoinAggOutput{agg: rc.Agg, tbl: tbl, col: col, colKind: kind}, true
}

func vrs1ResolveAggOrder(
	term sqlast.OrderTerm,
	hasGroupBy bool,
	groupTbl, groupCol int,
	groupIsTime bool,
	colNames []string,
	nOutputs int,
	aggAt func(int) sqlast.AggKind,
) (ord int, desc, nullsFirst, ok bool) {
	if !hasGroupBy || term.Scalar != nil {
		return -1, false, false, false
	}
	ord = -1
	if term.Output > 0 {
		if term.Output > nOutputs {
			return -1, false, false, false
		}
		ord = term.Output - 1
	} else {
		if term.Path == nil || (groupTbl > 0 && term.Path.Source != groupTbl) {
			return -1, false, false, false
		}
		col, found := vrs1FindColumn(colNames, term.Path)
		if !found || col != groupCol {
			return -1, false, false, false
		}
		for i := range nOutputs {
			if aggAt(i) == sqlast.AggNone {
				ord = i
				break
			}
		}
		if ord < 0 {
			return -1, false, false, false
		}
	}
	if aggAt(ord) == sqlast.AggNone && groupIsTime {
		return -1, false, false, false
	}
	nullsFirst = (term.Desc && term.Nulls != sqlast.WindowNullsLast) || (!term.Desc && term.Nulls == sqlast.WindowNullsFirst)
	return ord, term.Desc, nullsFirst, true
}

func (s *stmt) matchVRS1AggPlan(
	t *table,
	schema *durable.TypedTupleSchema,
	colNames []string,
	sel *sqlast.SelectStmt,
	plan vrs1QueryPlan,
) (vrs1QueryPlan, bool) {
	if len(sel.GroupBy) == 1 {
		gc, found := vrs1FindColumn(colNames, sel.GroupBy[0])
		if !found {
			return vrs1QueryPlan{}, false
		}
		gk, err := schema.ColumnKind(gc)
		if err != nil {
			return vrs1QueryPlan{}, false
		}
		plan.hasGroupBy = true
		plan.groupCol = gc
		plan.groupKind = gk
		plan.groupIsTime = t.meta.vrs1ColumnIsTemporal(gc)
	}

	var metas [vrs1JoinMaxTables]*tableMeta
	var schemas [vrs1JoinMaxTables]*durable.TypedTupleSchema
	var names [vrs1JoinMaxTables][]string
	metas[0], schemas[0], names[0] = t.meta, schema, colNames

	plan.aggOutputs = make([]vrs1AggOutput, len(sel.Columns))
	for i, rc := range sel.Columns {
		ao, ok := vrs1CompileAggSelectItem(rc, metas, schemas, names, 1, plan.hasGroupBy, 0, plan.groupCol, plan.groupKind, plan.groupIsTime)
		if !ok {
			return vrs1QueryPlan{}, false
		}
		isTime := ao.agg == sqlast.AggNone && plan.groupIsTime
		plan.aggOutputs[i] = vrs1AggOutput{agg: ao.agg, col: ao.col, colKind: ao.colKind, isTime: isTime}
	}

	plan.outHeaders = s.query.Columns()
	if len(plan.outHeaders) != len(plan.aggOutputs) {
		return vrs1QueryPlan{}, false
	}

	if len(sel.OrderBy) == 1 {
		ord, desc, nullsFirst, ok := vrs1ResolveAggOrder(
			sel.OrderBy[0], plan.hasGroupBy, 0, plan.groupCol, plan.groupIsTime,
			colNames, len(plan.aggOutputs), func(i int) sqlast.AggKind { return plan.aggOutputs[i].agg },
		)
		if !ok {
			return vrs1QueryPlan{}, false
		}
		plan.hasOrder = true
		plan.orderOutputOrd = ord
		plan.orderDesc = desc
		plan.orderNullsFirst = nullsFirst
	}

	plan.shape = vrs1ShapeAgg
	return plan, true
}

func extractVRS1Int64Operand(op sqlast.Operand, args []any) (int64, bool) {
	switch op.Kind {
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return 0, false
		}
		switch v := args[op.Ordinal].(type) {
		case int64:
			return v, true
		case int32:
			return int64(v), true
		case int:
			return int64(v), true
		case uint32:
			return int64(v), true
		default:
			return 0, false
		}
	case sqlast.OperandNumber:
		v, err := strconv.ParseInt(op.Text, 10, 64)
		return v, err == nil
	default:
		return 0, false
	}
}

func extractVRS1Float64Operand(op sqlast.Operand, args []any) (float64, bool) {
	switch op.Kind {
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return 0, false
		}
		switch v := args[op.Ordinal].(type) {
		case float64:
			return v, !math.IsNaN(v)
		case float32:
			f := float64(v)
			return f, !math.IsNaN(f)
		case int64:
			if v > vrs1MaxExactFloatInt || v < -vrs1MaxExactFloatInt {
				return 0, false
			}
			return float64(v), true
		case int32:
			return float64(v), true
		case int:
			iv := int64(v)
			if iv > vrs1MaxExactFloatInt || iv < -vrs1MaxExactFloatInt {
				return 0, false
			}
			return float64(iv), true
		default:
			return 0, false
		}
	case sqlast.OperandNumber:
		f, err := strconv.ParseFloat(op.Text, 64)
		if err != nil || math.IsNaN(f) {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

func extractVRS1BoolOperand(op sqlast.Operand, args []any) (bool, bool) {
	switch op.Kind {
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return false, false
		}
		b, ok := args[op.Ordinal].(bool)
		return b, ok
	case sqlast.OperandBool:
		return op.Bool, true
	default:
		return false, false
	}
}

func extractVRS1TextOperand(op sqlast.Operand, args []any) (string, bool) {
	switch op.Kind {
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) {
			return "", false
		}
		switch v := args[op.Ordinal].(type) {
		case string:
			return v, true
		case []byte:
			return string(v), true
		default:
			return "", false
		}
	case sqlast.OperandString:
		return op.Text, true
	default:
		return "", false
	}
}

func vrs1OperandIsNull(op sqlast.Operand, args []any) bool {
	if op.Kind == sqlast.OperandNull {
		return true
	}
	if op.Kind == sqlast.OperandParam && op.Ordinal >= 0 && op.Ordinal < len(args) && args[op.Ordinal] == nil {
		return true
	}
	return false
}

type vrs1BoundPred struct {
	col        int
	bufIdx     int // index into r.predCols
	kind       durable.TypedColumnKind
	exprKind   sqlast.ExprKind
	op         sqlast.CmpOp
	negated    bool
	alwaysNone bool // e.g. = NULL or NOT IN (..., NULL)
	skip       bool // consumed by O(log N) PK range narrowing

	i1, i2 int64
	f1, f2 float64
	b1     bool
	s1, s2 string

	iList []int64
	fList []float64
	bList []bool
	sList []string
}

func vrs1BindPredicates(preds []vrs1Pred, args []any, dst []vrs1BoundPred, scratch *vrs1Rows) ([]vrs1BoundPred, bool, bool) {
	dst = dst[:0]
	alwaysNone := false
	for _, p := range preds {
		bp, ok, none := bindVRS1Pred(p, args, &scratch.inI64, &scratch.inF64, &scratch.inBol, &scratch.inStr, true)
		if !ok {
			return nil, false, false
		}
		if none {
			alwaysNone = true
		}
		dst = append(dst, bp)
	}
	return dst, alwaysNone, true
}

func evalVRS1OrderedPred[T cmp.Ordered](bp *vrs1BoundPred, v, v1, v2 T, list []T) bool {
	switch bp.exprKind {
	case sqlast.ExprCompare:
		switch bp.op {
		case sqlast.OpEq:
			return v == v1
		case sqlast.OpNe:
			return v != v1
		case sqlast.OpLt:
			return v < v1
		case sqlast.OpLe:
			return v <= v1
		case sqlast.OpGt:
			return v > v1
		case sqlast.OpGe:
			return v >= v1
		}
	case sqlast.ExprBetween:
		in := v >= v1 && v <= v2
		if bp.negated {
			return !in
		}
		return in
	case sqlast.ExprIn:
		found := slices.Contains(list, v)
		if bp.negated {
			return !found
		}
		return found
	}
	return false
}

func evalVRS1BoolPred(bp *vrs1BoundPred, v bool) bool {
	switch bp.exprKind {
	case sqlast.ExprCompare:
		if bp.op == sqlast.OpEq {
			return v == bp.b1
		}
		return v != bp.b1
	case sqlast.ExprIn:
		found := slices.Contains(bp.bList, v)
		if bp.negated {
			return !found
		}
		return found
	}
	return false
}

func (bp *vrs1BoundPred) evalColValue(cb *vrs1ColBuf, row int, guardNaN bool) bool {
	switch bp.kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		return evalVRS1OrderedPred(bp, cb.ints[row], bp.i1, bp.i2, bp.iList)
	case durable.TypedColFloat64:
		v := cb.floats[row]
		if guardNaN && math.IsNaN(v) {
			return false
		}
		return evalVRS1OrderedPred(bp, v, bp.f1, bp.f2, bp.fList)
	case durable.TypedColBool:
		return evalVRS1BoolPred(bp, cb.bools[row])
	case durable.TypedColText:
		return evalVRS1OrderedPred(bp, byteview.String(cb.tSpans[row]), bp.s1, bp.s2, bp.sList)
	}
	return false
}

func (r *vrs1Rows) evalPredAt(bp *vrs1BoundPred, row int) bool {
	return bp.evalColPredWithNaN(&r.workCols[bp.bufIdx], row, true)
}

func (r *vrs1Rows) rowMatches(preds []vrs1BoundPred, row int) bool {
	for i := range preds {
		bp := &preds[i]
		if bp.skip {
			continue
		}
		if !r.evalPredAt(bp, row) {
			return false
		}
	}
	return true
}

func narrowPKRange(idx *durable.TableVRS1Index, preds []vrs1BoundPred) (lo, hi int, err error) {
	lo, hi = 0, idx.RowCount
	if idx.PKCol < 0 || lo >= hi {
		return lo, hi, nil
	}
	for i := range preds {
		bp := &preds[i]
		if bp.col != idx.PKCol || bp.negated {
			continue
		}
		var rlo, rhi int
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				row, found, lerr := idx.LookupInt64Key(bp.i1)
				if lerr != nil {
					return 0, 0, lerr
				}
				bp.skip = true
				if !found {
					return 0, 0, nil
				}
				rlo, rhi = row, row+1
			case sqlast.OpGe, sqlast.OpGt:
				minVal := bp.i1
				if bp.op == sqlast.OpGt {
					if minVal == math.MaxInt64 {
						bp.skip = true
						return 0, 0, nil
					}
					minVal++
				}
				var lerr error
				rlo, _, lerr = idx.LookupInt64Range(minVal, math.MaxInt64)
				if lerr != nil {
					return 0, 0, lerr
				}
				bp.skip, rhi = true, hi
			case sqlast.OpLe, sqlast.OpLt:
				maxVal := bp.i1
				if bp.op == sqlast.OpLt {
					if maxVal == math.MinInt64 {
						bp.skip = true
						return 0, 0, nil
					}
					maxVal--
				}
				var lerr error
				_, rhi, lerr = idx.LookupInt64Range(math.MinInt64, maxVal)
				if lerr != nil {
					return 0, 0, lerr
				}
				bp.skip, rlo = true, lo
			default:
				continue
			}
		case sqlast.ExprBetween:
			var lerr error
			rlo, rhi, lerr = idx.LookupInt64Range(bp.i1, bp.i2)
			if lerr != nil {
				return 0, 0, lerr
			}
			bp.skip = true
		default:
			continue
		}
		lo = max(lo, rlo)
		hi = min(hi, rhi)
		if lo >= hi {
			return 0, 0, nil
		}
	}
	return lo, hi, nil
}
