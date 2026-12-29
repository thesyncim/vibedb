package driver

import (
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// foldDegenerateConstHaving implements SQL's degenerate HAVING without GROUP BY
// or aggregates when HAVING is a constant boolean expression (e.g. HAVING 1 > 2
// or HAVING 1 < 2). Per SQL and PostgreSQL semantics, the table is not scanned
// and WHERE is not evaluated: a true condition yields one row of the SELECT
// list and a false condition yields zero rows.
func foldDegenerateConstHaving(sel *sqlast.SelectStmt) {
	if sel == nil || sel.Having == nil || sel.Set != nil ||
		len(sel.GroupBy) != 0 || len(sel.GroupByScalarExprs()) != 0 ||
		len(sel.Windows) != 0 {
		return
	}
	for i := range sel.Columns {
		col := &sel.Columns[i]
		if col.Agg != sqlast.AggNone || col.Window != nil {
			return
		}
		if col.Path != nil || scalarHasPathOrAgg(col.Scalar) {
			return
		}
	}
	val, ok := evalConstHavingExpr(sel.Having)
	if !ok {
		return
	}
	sel.From = nil
	sel.Where = nil
	sel.Having = nil
	if !val {
		sel.Limit = &sqlast.Operand{Kind: sqlast.OperandNumber, Text: "0"}
	}
}

func scalarHasPathOrAgg(sc *sqlast.ScalarExpr) bool {
	if sc == nil {
		return false
	}
	switch sc.Kind {
	case sqlast.ScalarPath, sqlast.ScalarAggregate, sqlast.ScalarSubquery:
		return true
	case sqlast.ScalarLiteral:
		return false
	}
	if scalarHasPathOrAgg(sc.Left) || scalarHasPathOrAgg(sc.Right) {
		return true
	}
	for i := range sc.Whens {
		if scalarHasPathOrAgg(sc.Whens[i].Result) {
			return true
		}
	}
	return false
}

func evalConstHavingExpr(e *sqlast.Expr) (bool, bool) {
	if e == nil || e.Subquery != nil || e.Path != nil || e.RightPath != nil || e.Agg != sqlast.AggNone {
		return false, false
	}
	switch e.Kind {
	case sqlast.ExprAnd:
		if len(e.Kids) == 0 {
			return false, false
		}
		res := true
		for _, k := range e.Kids {
			v, ok := evalConstHavingExpr(k)
			if !ok {
				return false, false
			}
			res = res && v
		}
		return res, true
	case sqlast.ExprOr:
		if len(e.Kids) == 0 {
			return false, false
		}
		res := false
		for _, k := range e.Kids {
			v, ok := evalConstHavingExpr(k)
			if !ok {
				return false, false
			}
			res = res || v
		}
		return res, true
	case sqlast.ExprNot:
		if len(e.Kids) != 1 {
			return false, false
		}
		v, ok := evalConstHavingExpr(e.Kids[0])
		return !v, ok
	case sqlast.ExprScalarTruth:
		if e.ScalarLeft == nil || e.ScalarLeft.Kind != sqlast.ScalarLiteral ||
			e.ScalarLeft.Value.Kind != sqlast.OperandBool {
			return false, false
		}
		v := e.ScalarLeft.Value.Bool
		if e.Negated {
			v = !v
		}
		return v, true
	case sqlast.ExprScalarCompare:
		if e.ScalarLeft == nil || e.ScalarRight == nil ||
			e.ScalarLeft.Kind != sqlast.ScalarLiteral ||
			e.ScalarRight.Kind != sqlast.ScalarLiteral {
			return false, false
		}
		return evalConstHavingCompare(e.Op, e.ScalarLeft.Value, e.ScalarRight.Value)
	default:
		return false, false
	}
}

func evalConstHavingCompare(op sqlast.CmpOp, left, right sqlast.Operand) (bool, bool) {
	if left.Kind != right.Kind {
		return false, false
	}
	var cmp int
	switch left.Kind {
	case sqlast.OperandNumber:
		lf, err := strconv.ParseFloat(left.Text, 64)
		if err != nil {
			return false, false
		}
		rf, err := strconv.ParseFloat(right.Text, 64)
		if err != nil {
			return false, false
		}
		switch {
		case lf < rf:
			cmp = -1
		case lf > rf:
			cmp = 1
		}
	case sqlast.OperandString:
		switch {
		case left.Text < right.Text:
			cmp = -1
		case left.Text > right.Text:
			cmp = 1
		}
	case sqlast.OperandBool:
		if left.Bool != right.Bool {
			if !left.Bool {
				cmp = -1
			} else {
				cmp = 1
			}
		}
	default:
		return false, false
	}
	switch op {
	case sqlast.OpEq:
		return cmp == 0, true
	case sqlast.OpNe:
		return cmp != 0, true
	case sqlast.OpLt:
		return cmp < 0, true
	case sqlast.OpLe:
		return cmp <= 0, true
	case sqlast.OpGt:
		return cmp > 0, true
	case sqlast.OpGe:
		return cmp >= 0, true
	default:
		return false, false
	}
}
