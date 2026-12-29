//go:build !noext

package driver

import (
	"bytes"
	"math"
	"strconv"
	"strings"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibevec/hnsw"
)

type hnswQueryPlan struct {
	tableName       string
	colPath         string
	metric          hnsw.Metric
	nullsFirst      bool // NULL distances sort first, and the index has no NULL vectors
	constVec        []float32
	vecParamOrdinal int // -1 when constVec is used
	constLimit      int
	limitOrdinal    int // -1 when constLimit is used
	constOffset     int
	offsetOrdinal   int // -1 when constOffset is used
	fastPred        []hnswFastPredTerm
	filterStmt      *query.Statement
}

// hnswFastPredTerm is a pre-compiled direct JSON-pointer predicate evaluated
// inside SearchFilteredInto without indexing full documents (0 allocs/op).
type hnswFastPredTerm struct {
	ptr     vibejson.CompiledPointer
	kind    sqlast.ExprKind // ExprCompare or ExprIsNull
	op      sqlast.CmpOp
	negated bool
	val     sqlast.Operand
}

func compileHNSWFastPred(expr *sqlast.Expr) ([]hnswFastPredTerm, bool) {
	if expr == nil {
		return nil, false
	}
	var terms []hnswFastPredTerm
	var walk func(e *sqlast.Expr) bool
	walk = func(e *sqlast.Expr) bool {
		if e == nil {
			return false
		}
		switch e.Kind {
		case sqlast.ExprAnd:
			if len(e.Kids) == 0 {
				return false
			}
			for _, k := range e.Kids {
				if !walk(k) {
					return false
				}
			}
			return true
		case sqlast.ExprCompare:
			if e.Path == nil || e.Path.Source != 0 || len(e.Path.Segments) == 0 ||
				e.RightPath != nil || e.Subquery != nil {
				return false
			}
			switch e.Value.Kind {
			case sqlast.OperandString, sqlast.OperandNumber, sqlast.OperandBool, sqlast.OperandParam:
			default:
				return false
			}
			ptr, err := vibejson.CompilePointer(string(e.Path.AppendPointer(nil)))
			if err != nil {
				return false
			}
			terms = append(terms, hnswFastPredTerm{
				ptr:  ptr,
				kind: sqlast.ExprCompare,
				op:   e.Op,
				val:  e.Value,
			})
			return true
		case sqlast.ExprIsNull:
			if e.Path == nil || e.Path.Source != 0 || len(e.Path.Segments) == 0 {
				return false
			}
			ptr, err := vibejson.CompilePointer(string(e.Path.AppendPointer(nil)))
			if err != nil {
				return false
			}
			terms = append(terms, hnswFastPredTerm{
				ptr:     ptr,
				kind:    sqlast.ExprIsNull,
				negated: e.Negated,
			})
			return true
		default:
			return false
		}
	}
	if !walk(expr) || len(terms) == 0 {
		return nil, false
	}
	return terms, true
}

func evalHNSWFastPred(terms []hnswFastPredTerm, doc []byte, args []any) (matched bool, ok bool) {
	for i := range terms {
		t := &terms[i]
		v, found, err := t.ptr.GetRaw(doc)
		if err != nil {
			return false, false
		}
		if t.kind == sqlast.ExprIsNull {
			isNull := !found || v.IsNull()
			if t.negated {
				if isNull {
					return false, true
				}
			} else if !isNull {
				return false, true
			}
			continue
		}
		if !found || v.IsNull() {
			return false, true
		}
		var cmp int
		switch t.val.Kind {
		case sqlast.OperandString:
			if v.Kind() != jsondoc.String {
				return false, true
			}
			raw := v.Bytes()
			if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' || bytes.IndexByte(raw[1:len(raw)-1], '\\') >= 0 {
				return false, false
			}
			cmp = strings.Compare(byteview.String(raw[1:len(raw)-1]), t.val.Text)
		case sqlast.OperandBool:
			if v.Kind() != jsondoc.Bool {
				return false, true
			}
			bv, _ := v.Bool()
			switch {
			case bv == t.val.Bool:
				cmp = 0
			case !bv && t.val.Bool:
				cmp = -1
			default:
				cmp = 1
			}
		case sqlast.OperandNumber:
			if v.Kind() != jsondoc.Number {
				return false, true
			}
			numBytes, _ := v.NumberBytes()
			lv, err1 := strconv.ParseFloat(byteview.String(numBytes), 64)
			rv, err2 := strconv.ParseFloat(t.val.Text, 64)
			if err1 != nil || err2 != nil {
				return false, false
			}
			switch {
			case lv < rv:
				cmp = -1
			case lv > rv:
				cmp = 1
			default:
				cmp = 0
			}
		case sqlast.OperandParam:
			if t.val.Ordinal >= len(args) {
				return false, false
			}
			arg := args[t.val.Ordinal]
			if arg == nil {
				return false, true
			}
			switch av := arg.(type) {
			case string:
				if v.Kind() != jsondoc.String {
					return false, true
				}
				raw := v.Bytes()
				if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' || bytes.IndexByte(raw[1:len(raw)-1], '\\') >= 0 {
					return false, false
				}
				cmp = strings.Compare(byteview.String(raw[1:len(raw)-1]), av)
			case int64:
				if v.Kind() != jsondoc.Number {
					return false, true
				}
				numBytes, _ := v.NumberBytes()
				lv, err := strconv.ParseInt(byteview.String(numBytes), 10, 64)
				if err != nil {
					lf, err2 := strconv.ParseFloat(byteview.String(numBytes), 64)
					if err2 != nil {
						return false, false
					}
					rf := float64(av)
					if lf < rf {
						cmp = -1
					} else if lf > rf {
						cmp = 1
					}
				} else if lv < av {
					cmp = -1
				} else if lv > av {
					cmp = 1
				}
			case float64:
				if v.Kind() != jsondoc.Number {
					return false, true
				}
				numBytes, _ := v.NumberBytes()
				lf, err := strconv.ParseFloat(byteview.String(numBytes), 64)
				if err != nil {
					return false, false
				}
				if lf < av {
					cmp = -1
				} else if lf > av {
					cmp = 1
				}
			case bool:
				if v.Kind() != jsondoc.Bool {
					return false, true
				}
				bv, _ := v.Bool()
				switch {
				case bv == av:
					cmp = 0
				case !bv && av:
					cmp = -1
				default:
					cmp = 1
				}
			default:
				return false, false
			}
		default:
			return false, false
		}
		var pass bool
		switch t.op {
		case sqlast.OpEq:
			pass = cmp == 0
		case sqlast.OpNe:
			pass = cmp != 0
		case sqlast.OpLt:
			pass = cmp < 0
		case sqlast.OpLe:
			pass = cmp <= 0
		case sqlast.OpGt:
			pass = cmp > 0
		case sqlast.OpGe:
			pass = cmp >= 0
		}
		if !pass {
			return false, true
		}
	}
	return true, true
}

func (p *hnswQueryPlan) release() {
	if p != nil && p.filterStmt != nil {
		p.filterStmt.Release()
		p.filterStmt = nil
	}
}

func extractHNSWDistanceOrder(sel *sqlast.SelectStmt) (colPath string, metric hnsw.Metric, qExpr *sqlast.ScalarExpr, ok bool) {
	if sel == nil || len(sel.OrderBy) == 0 {
		return "", 0, nil, false
	}
	term := sel.OrderBy[0]
	if term.Nulls == sqlast.WindowNullsFirst {
		return "", 0, nil, false
	}
	expr := term.Scalar
	if term.Output > 0 && term.Output <= len(sel.Columns) {
		expr = sel.Columns[term.Output-1].Scalar
	}
	expr = unwrapScalarCast(expr)
	if expr == nil {
		return "", 0, nil, false
	}

	var arg0, arg1 *sqlast.ScalarExpr

	// Handle pgvector binary operators (<=>, <->, <#>) and (const - (col <=> q)) DESC.
	if expr.Kind == sqlast.ScalarBinary {
		switch expr.Op {
		case sqlast.ScalarVecCosineDist:
			if term.Desc {
				return "", 0, nil, false
			}
			metric = hnsw.MetricCosine
			arg0, arg1 = unwrapScalarCast(expr.Left), unwrapScalarCast(expr.Right)
		case sqlast.ScalarVecL2Dist:
			if term.Desc {
				return "", 0, nil, false
			}
			metric = hnsw.MetricL2
			arg0, arg1 = unwrapScalarCast(expr.Left), unwrapScalarCast(expr.Right)
		case sqlast.ScalarVecInnerProduct:
			if term.Desc {
				return "", 0, nil, false
			}
			metric = hnsw.MetricInnerProduct
			arg0, arg1 = unwrapScalarCast(expr.Left), unwrapScalarCast(expr.Right)
		case sqlast.ScalarSubtract:
			// Support ORDER BY (1.0 - (embedding <=> q)) DESC (cosine similarity).
			right := unwrapScalarCast(expr.Right)
			if term.Desc && expr.Left != nil && expr.Left.Kind == sqlast.ScalarLiteral &&
				right != nil && right.Kind == sqlast.ScalarBinary && right.Op == sqlast.ScalarVecCosineDist {
				metric = hnsw.MetricCosine
				arg0, arg1 = unwrapScalarCast(right.Left), unwrapScalarCast(right.Right)
			} else {
				return "", 0, nil, false
			}
		default:
			return "", 0, nil, false
		}
	} else {
		// Recognize function calls: cosine_distance(col, q) ASC, l2_distance(col, q) ASC,
		// -inner_product(col, q) ASC, or inner_product(col, q) DESC.
		negated := false
		if expr.Kind == sqlast.ScalarUnary && expr.Op == sqlast.ScalarNegative {
			negated = true
			expr = unwrapScalarCast(expr.Left)
		}
		if expr == nil || expr.Kind != sqlast.ScalarFunc || len(expr.Whens) != 2 {
			return "", 0, nil, false
		}

		funcName := expr.Value.Text
		switch funcName {
		case "cosine_distance":
			if negated || term.Desc {
				return "", 0, nil, false
			}
			metric = hnsw.MetricCosine
		case "l2_distance":
			if negated || term.Desc {
				return "", 0, nil, false
			}
			metric = hnsw.MetricL2
		case "inner_product":
			if (negated && !term.Desc) || (!negated && term.Desc) {
				metric = hnsw.MetricInnerProduct
			} else {
				return "", 0, nil, false
			}
		default:
			return "", 0, nil, false
		}
		arg0 = unwrapScalarCast(expr.Whens[0].Result)
		arg1 = unwrapScalarCast(expr.Whens[1].Result)
	}

	if arg0 == nil || arg1 == nil {
		return "", 0, nil, false
	}

	var pathExpr *sqlast.PathExpr
	switch {
	case arg0.Kind == sqlast.ScalarPath && arg0.Path != nil && arg0.Path.Source == 0 && len(arg0.Path.Segments) > 0:
		pathExpr = arg0.Path
		qExpr = arg1
	case arg1.Kind == sqlast.ScalarPath && arg1.Path != nil && arg1.Path.Source == 0 && len(arg1.Path.Segments) > 0:
		pathExpr = arg1.Path
		qExpr = arg0
	default:
		return "", 0, nil, false
	}
	if qExpr.Kind != sqlast.ScalarLiteral {
		return "", 0, nil, false
	}
	return string(pathExpr.AppendPointer(nil)), metric, qExpr, true
}

func parseSidecarLimitOffset(sel *sqlast.SelectStmt) (constLimit, limitOrd, constOffset, offsetOrd int, ok bool) {
	if sel.FetchWithTies() {
		return 0, 0, 0, 0, false
	}
	limitOrd, offsetOrd = -1, -1
	switch sel.Limit.Kind {
	case sqlast.OperandNumber:
		n, err := strconv.Atoi(sel.Limit.Text)
		if err != nil || n < 0 {
			return 0, 0, 0, 0, false
		}
		constLimit = n
	case sqlast.OperandParam:
		limitOrd = sel.Limit.Ordinal
	default:
		return 0, 0, 0, 0, false
	}
	if sel.Offset != nil {
		switch sel.Offset.Kind {
		case sqlast.OperandNumber:
			n, err := strconv.Atoi(sel.Offset.Text)
			if err != nil || n < 0 {
				return 0, 0, 0, 0, false
			}
			constOffset = n
		case sqlast.OperandParam:
			offsetOrd = sel.Offset.Ordinal
		default:
			return 0, 0, 0, 0, false
		}
	}
	return constLimit, limitOrd, constOffset, offsetOrd, true
}

func compileSidecarFilter(src string, sel *sqlast.SelectStmt, dummyCol string) ([]hnswFastPredTerm, *query.Statement, bool) {
	if sel.Where == nil {
		return nil, nil, true
	}
	fastPred, _ := compileHNSWFastPred(sel.Where)
	filterSel := &sqlast.SelectStmt{
		Columns: []sqlast.ResultColumn{{
			Path: &sqlast.PathExpr{
				Source:   0,
				Segments: []sqlast.Segment{{Key: dummyCol}},
			},
		}},
		From:   sel.From,
		Where:  sel.Where,
		Params: sel.Params,
	}
	filterStmt, err := query.PrepareParsedStatement(src, filterSel)
	if err != nil || filterStmt.RequiresCatalog() {
		if filterStmt != nil {
			filterStmt.Release()
		}
		return nil, nil, false
	}
	return fastPred, filterStmt, true
}

func compileHNSWQueryPlan(src string, sel *sqlast.SelectStmt) *hnswQueryPlan {
	if sel == nil || len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable {
		return nil
	}
	if sel.Set != nil || sel.With != nil || len(sel.GroupBy) != 0 ||
		sel.Having != nil || sel.Distinct || len(sel.Windows) != 0 ||
		(sel.Extensions != nil && len(sel.Extensions.DistinctOn) != 0) {
		return nil
	}
	if sel.Limit == nil {
		return nil
	}

	colPath, metric, qExpr, ok := extractHNSWDistanceOrder(sel)
	if !ok {
		return nil
	}

	plan := &hnswQueryPlan{
		tableName:       sel.From[0].Name,
		colPath:         colPath,
		metric:          metric,
		nullsFirst:      sel.OrderBy[0].Desc && sel.OrderBy[0].Nulls == sqlast.WindowNullsDefault,
		vecParamOrdinal: -1,
		limitOrdinal:    -1,
		offsetOrdinal:   -1,
	}

	switch qExpr.Value.Kind {
	case sqlast.OperandString:
		vec, err := ext.ParseVectorTextF32(nil, byteview.Bytes(qExpr.Value.Text))
		if err != nil || len(vec) == 0 {
			return nil
		}
		plan.constVec = vec
	case sqlast.OperandParam:
		plan.vecParamOrdinal = qExpr.Value.Ordinal
	default:
		return nil
	}

	var limOK bool
	plan.constLimit, plan.limitOrdinal, plan.constOffset, plan.offsetOrdinal, limOK = parseSidecarLimitOffset(sel)
	if !limOK {
		return nil
	}
	var filtOK bool
	plan.fastPred, plan.filterStmt, filtOK = compileSidecarFilter(src, sel, "__hnsw_f")
	if !filtOK {
		return nil
	}
	return plan
}

func bindHNSWIntOperand(constVal, ordinal int, args []any) (int, bool) {
	if ordinal < 0 {
		return constVal, true
	}
	if ordinal >= len(args) {
		return 0, false
	}
	n, ok := query.RowCountArgument(args[ordinal])
	return n, ok && n <= math.MaxInt32
}

func parseHNSWQueryVectorParam(dst []float32, arg any) ([]float32, bool) {
	switch v := arg.(type) {
	case string:
		vec, err := ext.ParseVectorTextF32(dst[:0], byteview.Bytes(v))
		if err != nil || len(vec) == 0 {
			return dst[:0], false
		}
		return vec, true
	case []byte:
		vec, err := ext.ParseVectorTextF32(dst[:0], v)
		if err != nil || len(vec) == 0 {
			return dst[:0], false
		}
		return vec, true
	case vibejson.RawValue:
		vec, err := ext.ParseVectorTextF32(dst[:0], v.Bytes())
		if err != nil || len(vec) == 0 {
			return dst[:0], false
		}
		return vec, true
	case []float32:
		if len(v) == 0 {
			return dst[:0], false
		}
		dst = append(dst[:0], v...)
		return dst, true
	default:
		return dst[:0], false
	}
}
