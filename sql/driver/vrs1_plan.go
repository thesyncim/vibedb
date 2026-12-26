package driver

import (
	"math"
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

	hasGroupBy   bool
	groupCol     int
	groupKind    durable.TypedColumnKind
	groupIsTime  bool
	aggOutputs   []vrs1AggOutput
	aggNeedCols  []int // deduplicated VRS1 column ordinals needed by agg/group
	aggNeedKinds []durable.TypedColumnKind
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
	isTemp := vrs1ColumnIsTemporal(meta, col)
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

func vrs1AddUniqueCol(cols *[]int, kinds *[]durable.TypedColumnKind, col int, kind durable.TypedColumnKind) int {
	for i, c := range *cols {
		if c == col {
			return i
		}
	}
	idx := len(*cols)
	*cols = append(*cols, col)
	*kinds = append(*kinds, kind)
	return idx
}

func (s *stmt) matchVRS1Query(t *table, schema *durable.TypedTupleSchema, pkCol int, colNames []string) (vrs1QueryPlan, bool) {
	if s.tree == nil || s.tree.Kind != sqlast.KindSelect || s.tree.Select == nil {
		return vrs1QueryPlan{}, false
	}
	sel := s.tree.Select
	if sel.With != nil || sel.Distinct || sel.DistinctGrouped ||
		len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable || sel.From[0].Query != nil ||
		sel.Having != nil || len(sel.Windows) != 0 ||
		len(sel.OrderBy) > 1 || sel.Offset != nil ||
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
			kind, err := schema.ColumnKind(i)
			if err != nil {
				return vrs1QueryPlan{}, false
			}
			plan.colKinds[i] = kind
		}
		plan.outHeaders = s.query.Columns()
	} else {
		plan.projCols = make([]int, len(sel.Columns))
		plan.colKinds = make([]durable.TypedColumnKind, len(sel.Columns))
		for i, rc := range sel.Columns {
			col, found := vrs1FindColumn(colNames, rc.Path)
			if !found {
				return vrs1QueryPlan{}, false
			}
			kind, err := schema.ColumnKind(col)
			if err != nil {
				return vrs1QueryPlan{}, false
			}
			plan.projCols[i] = col
			plan.colKinds[i] = kind
		}
		plan.outHeaders = s.query.Columns()
	}
	if len(plan.outHeaders) != len(plan.projCols) {
		return vrs1QueryPlan{}, false
	}

	if len(sel.OrderBy) == 1 {
		term := sel.OrderBy[0]
		if term.Scalar != nil || term.Output != 0 {
			return vrs1QueryPlan{}, false
		}
		orderCol, found := vrs1FindColumn(colNames, term.Path)
		if !found || vrs1ColumnIsTemporal(t.meta, orderCol) {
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
		plan.groupIsTime = vrs1ColumnIsTemporal(t.meta, gc)
		vrs1AddUniqueCol(&plan.aggNeedCols, &plan.aggNeedKinds, gc, gk)
	}

	plan.aggOutputs = make([]vrs1AggOutput, len(sel.Columns))
	for i, rc := range sel.Columns {
		if rc.AggDistinct || rc.AggFilter != nil || rc.Window != nil || rc.Scalar != nil {
			return vrs1QueryPlan{}, false
		}
		if rc.Agg == sqlast.AggNone {
			if !plan.hasGroupBy {
				return vrs1QueryPlan{}, false
			}
			col, found := vrs1FindColumn(colNames, rc.Path)
			if !found || col != plan.groupCol {
				return vrs1QueryPlan{}, false
			}
			plan.aggOutputs[i] = vrs1AggOutput{
				agg: sqlast.AggNone, col: col, colKind: plan.groupKind, isTime: plan.groupIsTime,
			}
			continue
		}
		switch rc.Agg {
		case sqlast.AggCount:
			if rc.Path == nil {
				plan.aggOutputs[i] = vrs1AggOutput{agg: sqlast.AggCount, col: -1}
				continue
			}
			col, found := vrs1FindColumn(colNames, rc.Path)
			if !found {
				return vrs1QueryPlan{}, false
			}
			kind, err := schema.ColumnKind(col)
			if err != nil {
				return vrs1QueryPlan{}, false
			}
			vrs1AddUniqueCol(&plan.aggNeedCols, &plan.aggNeedKinds, col, kind)
			plan.aggOutputs[i] = vrs1AggOutput{agg: sqlast.AggCount, col: col, colKind: kind}
		case sqlast.AggSum, sqlast.AggAvg:
			col, found := vrs1FindColumn(colNames, rc.Path)
			if !found {
				return vrs1QueryPlan{}, false
			}
			kind, err := schema.ColumnKind(col)
			if err != nil || (kind != durable.TypedColInt64 && kind != durable.TypedColFloat64) {
				return vrs1QueryPlan{}, false
			}
			vrs1AddUniqueCol(&plan.aggNeedCols, &plan.aggNeedKinds, col, kind)
			plan.aggOutputs[i] = vrs1AggOutput{agg: rc.Agg, col: col, colKind: kind}
		case sqlast.AggMin, sqlast.AggMax:
			col, found := vrs1FindColumn(colNames, rc.Path)
			if !found || vrs1ColumnIsTemporal(t.meta, col) {
				return vrs1QueryPlan{}, false
			}
			kind, err := schema.ColumnKind(col)
			if err != nil {
				return vrs1QueryPlan{}, false
			}
			vrs1AddUniqueCol(&plan.aggNeedCols, &plan.aggNeedKinds, col, kind)
			plan.aggOutputs[i] = vrs1AggOutput{agg: rc.Agg, col: col, colKind: kind}
		default:
			return vrs1QueryPlan{}, false
		}
	}

	plan.outHeaders = s.query.Columns()
	if len(plan.outHeaders) != len(plan.aggOutputs) {
		return vrs1QueryPlan{}, false
	}

	if len(sel.OrderBy) == 1 {
		if !plan.hasGroupBy {
			return vrs1QueryPlan{}, false
		}
		term := sel.OrderBy[0]
		if term.Scalar != nil {
			return vrs1QueryPlan{}, false
		}
		ord := -1
		if term.Output > 0 {
			if term.Output > len(plan.aggOutputs) {
				return vrs1QueryPlan{}, false
			}
			ord = term.Output - 1
		} else {
			col, found := vrs1FindColumn(colNames, term.Path)
			if !found || col != plan.groupCol {
				return vrs1QueryPlan{}, false
			}
			for i, out := range plan.aggOutputs {
				if out.agg == sqlast.AggNone {
					ord = i
					break
				}
			}
			if ord < 0 {
				return vrs1QueryPlan{}, false
			}
		}
		if plan.aggOutputs[ord].isTime {
			return vrs1QueryPlan{}, false
		}
		plan.hasOrder = true
		plan.orderOutputOrd = ord
		plan.orderDesc = term.Desc
		plan.orderNullsFirst = (term.Desc && term.Nulls != sqlast.WindowNullsLast) || (!term.Desc && term.Nulls == sqlast.WindowNullsFirst)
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
		bp := vrs1BoundPred{
			col: p.col, kind: p.kind, exprKind: p.exprKind, op: p.op, negated: p.negated,
		}
		switch p.exprKind {
		case sqlast.ExprIsNull:
			// no value operands
		case sqlast.ExprCompare:
			if vrs1OperandIsNull(p.val1, args) {
				bp.alwaysNone = true
				alwaysNone = true
				dst = append(dst, bp)
				continue
			}
			var ok bool
			switch p.kind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				bp.i1, ok = extractVRS1Int64Operand(p.val1, args)
			case durable.TypedColFloat64:
				bp.f1, ok = extractVRS1Float64Operand(p.val1, args)
			case durable.TypedColBool:
				bp.b1, ok = extractVRS1BoolOperand(p.val1, args)
			case durable.TypedColText:
				bp.s1, ok = extractVRS1TextOperand(p.val1, args)
			}
			if !ok {
				return nil, false, false
			}
		case sqlast.ExprBetween:
			if vrs1OperandIsNull(p.val1, args) || vrs1OperandIsNull(p.val2, args) {
				bp.alwaysNone = true
				alwaysNone = true
				dst = append(dst, bp)
				continue
			}
			var ok1, ok2 bool
			switch p.kind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				bp.i1, ok1 = extractVRS1Int64Operand(p.val1, args)
				bp.i2, ok2 = extractVRS1Int64Operand(p.val2, args)
			case durable.TypedColFloat64:
				bp.f1, ok1 = extractVRS1Float64Operand(p.val1, args)
				bp.f2, ok2 = extractVRS1Float64Operand(p.val2, args)
			case durable.TypedColText:
				bp.s1, ok1 = extractVRS1TextOperand(p.val1, args)
				bp.s2, ok2 = extractVRS1TextOperand(p.val2, args)
			}
			if !ok1 || !ok2 {
				return nil, false, false
			}
		case sqlast.ExprIn:
			hasNull := false
			switch p.kind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				list := scratch.inI64[:0]
				for _, op := range p.list {
					if vrs1OperandIsNull(op, args) {
						hasNull = true
						continue
					}
					v, ok := extractVRS1Int64Operand(op, args)
					if !ok {
						return nil, false, false
					}
					list = append(list, v)
				}
				scratch.inI64 = list
				bp.iList = list
			case durable.TypedColFloat64:
				list := scratch.inF64[:0]
				for _, op := range p.list {
					if vrs1OperandIsNull(op, args) {
						hasNull = true
						continue
					}
					v, ok := extractVRS1Float64Operand(op, args)
					if !ok {
						return nil, false, false
					}
					list = append(list, v)
				}
				scratch.inF64 = list
				bp.fList = list
			case durable.TypedColBool:
				list := scratch.inBol[:0]
				for _, op := range p.list {
					if vrs1OperandIsNull(op, args) {
						hasNull = true
						continue
					}
					v, ok := extractVRS1BoolOperand(op, args)
					if !ok {
						return nil, false, false
					}
					list = append(list, v)
				}
				scratch.inBol = list
				bp.bList = list
			case durable.TypedColText:
				list := scratch.inStr[:0]
				for _, op := range p.list {
					if vrs1OperandIsNull(op, args) {
						hasNull = true
						continue
					}
					v, ok := extractVRS1TextOperand(op, args)
					if !ok {
						return nil, false, false
					}
					list = append(list, v)
				}
				scratch.inStr = list
				bp.sList = list
			}
			if p.negated && hasNull {
				bp.alwaysNone = true
				alwaysNone = true
			}
		default:
			return nil, false, false
		}
		dst = append(dst, bp)
	}
	return dst, alwaysNone, true
}

func (r *vrs1Rows) evalPredAt(bp *vrs1BoundPred, row int) bool {
	cb := &r.workCols[bp.bufIdx]
	isNull := len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0
	if bp.exprKind == sqlast.ExprIsNull {
		if bp.negated {
			return !isNull
		}
		return isNull
	}
	if isNull {
		return false
	}
	switch bp.kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		v := cb.ints[row]
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return v == bp.i1
			case sqlast.OpNe:
				return v != bp.i1
			case sqlast.OpLt:
				return v < bp.i1
			case sqlast.OpLe:
				return v <= bp.i1
			case sqlast.OpGt:
				return v > bp.i1
			case sqlast.OpGe:
				return v >= bp.i1
			}
		case sqlast.ExprBetween:
			in := v >= bp.i1 && v <= bp.i2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.iList {
				if v == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColFloat64:
		v := cb.floats[row]
		if math.IsNaN(v) {
			return false
		}
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return v == bp.f1
			case sqlast.OpNe:
				return v != bp.f1
			case sqlast.OpLt:
				return v < bp.f1
			case sqlast.OpLe:
				return v <= bp.f1
			case sqlast.OpGt:
				return v > bp.f1
			case sqlast.OpGe:
				return v >= bp.f1
			}
		case sqlast.ExprBetween:
			in := v >= bp.f1 && v <= bp.f2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.fList {
				if v == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColBool:
		v := cb.bools[row]
		switch bp.exprKind {
		case sqlast.ExprCompare:
			if bp.op == sqlast.OpEq {
				return v == bp.b1
			}
			return v != bp.b1
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.bList {
				if v == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColText:
		raw := byteview.String(cb.tSpans[row])
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return raw == bp.s1
			case sqlast.OpNe:
				return raw != bp.s1
			case sqlast.OpLt:
				return raw < bp.s1
			case sqlast.OpLe:
				return raw <= bp.s1
			case sqlast.OpGt:
				return raw > bp.s1
			case sqlast.OpGe:
				return raw >= bp.s1
			}
		case sqlast.ExprBetween:
			in := raw >= bp.s1 && raw <= bp.s2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.sList {
				if raw == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	}
	return false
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
				if row > lo {
					lo = row
				}
				if row+1 < hi {
					hi = row + 1
				}
			case sqlast.OpGe:
				rlo, _, lerr := idx.LookupInt64Range(bp.i1, math.MaxInt64)
				if lerr != nil {
					return 0, 0, lerr
				}
				bp.skip = true
				if rlo > lo {
					lo = rlo
				}
			case sqlast.OpGt:
				if bp.i1 == math.MaxInt64 {
					bp.skip = true
					return 0, 0, nil
				}
				rlo, _, lerr := idx.LookupInt64Range(bp.i1+1, math.MaxInt64)
				if lerr != nil {
					return 0, 0, lerr
				}
				bp.skip = true
				if rlo > lo {
					lo = rlo
				}
			case sqlast.OpLe:
				_, rhi, lerr := idx.LookupInt64Range(math.MinInt64, bp.i1)
				if lerr != nil {
					return 0, 0, lerr
				}
				bp.skip = true
				if rhi < hi {
					hi = rhi
				}
			case sqlast.OpLt:
				if bp.i1 == math.MinInt64 {
					bp.skip = true
					return 0, 0, nil
				}
				_, rhi, lerr := idx.LookupInt64Range(math.MinInt64, bp.i1-1)
				if lerr != nil {
					return 0, 0, lerr
				}
				bp.skip = true
				if rhi < hi {
					hi = rhi
				}
			}
		case sqlast.ExprBetween:
			rlo, rhi, lerr := idx.LookupInt64Range(bp.i1, bp.i2)
			if lerr != nil {
				return 0, 0, lerr
			}
			bp.skip = true
			if rlo > lo {
				lo = rlo
			}
			if rhi < hi {
				hi = rhi
			}
		}
		if lo >= hi {
			return 0, 0, nil
		}
	}
	return lo, hi, nil
}
