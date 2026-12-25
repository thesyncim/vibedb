package sql

import "slices"

// A ComputedOperand is a comparison's constant side that reads parameters or
// calls functions. Its value is the same for every row, so the caller
// evaluates it once per execution and binds it like any other parameter.
type ComputedOperand struct {
	Expr *ScalarExpr
	// Type is the compared column's type.
	Type SQLType
}

// BindComputedOperands turns each WHERE comparison of a typed column with an
// expression over no column, such as id = $1 + 1, into a comparison with a
// new parameter. Key lookups, index probes and range bounds then see the same
// shape as id = $1. The new parameters follow the statement's own, in the
// order of the result; constant refuses functions whose result must be
// computed for each row.
//
// It runs after [BindStatementTypes], whose params it takes, and appends to
// dst.
func BindComputedOperands(dst []ComputedOperand, tree *Statement, params []SQLType, constant func(function string) bool) []ComputedOperand {
	if tree == nil {
		return dst
	}
	var query *SelectStmt
	var count *int
	switch tree.Kind {
	case KindSelect:
		query = tree.Select
	case KindUpdate:
		if tree.Update != nil {
			query, count = tree.Update.Filter, &tree.Update.Params
		}
	case KindDelete:
		if tree.Delete != nil {
			query, count = tree.Delete.Filter, &tree.Delete.Params
		}
	}
	if query == nil || query.Set != nil || query.ParamBase != 0 {
		return dst
	}
	b := operandBinder{
		types: literalBinder{params: params}, constant: constant,
		out: dst, first: len(dst), next: tree.Params(),
	}
	b.predicate(query.Where)
	added := len(b.out) - len(dst)
	if added == 0 {
		return dst
	}
	query.Params = tree.Params() + added
	if count != nil {
		*count = query.Params
	}
	return b.out
}

type operandBinder struct {
	types    literalBinder
	constant func(string) bool
	out      []ComputedOperand
	first    int
	next     int
}

func (b *operandBinder) predicate(e *Expr) {
	if e == nil {
		return
	}
	switch e.Kind {
	case ExprAnd, ExprOr, ExprNot:
		for _, kid := range e.Kids {
			b.predicate(kid)
		}
		if e.Kind == ExprOr {
			mergeEqualities(e)
		}
	case ExprScalarCompare:
		b.compare(e)
	}
}

// mergeEqualities turns id = 1 OR id = 2 into id IN (1, 2), which is how the
// parser delivers an IN list with an expression in it.
func mergeEqualities(e *Expr) {
	first := e.Kids[0]
	for _, kid := range e.Kids {
		if kid.Kind != ExprCompare || kid.Op != OpEq || kid.Negated || kid.Agg != AggNone || kid.Path == nil ||
			kid.RightPath != nil || kid.Subquery != nil || kid.Value.Kind > OperandParam || kid.Value.Kind == OperandJSON ||
			first.Path.Source != kid.Path.Source || first.Path.MergedUsing != kid.Path.MergedUsing ||
			!slices.Equal(first.Path.Segments, kid.Path.Segments) {
			return
		}
	}
	list := make([]Operand, len(e.Kids))
	for i, kid := range e.Kids {
		list[i] = kid.Value
	}
	*e = Expr{Kind: ExprIn, Column: -1, Path: first.Path, List: list, Pos: first.Pos}
}

func (b *operandBinder) compare(e *Expr) {
	if e.Negated || e.Op < OpEq || e.Op > OpGe || e.ScalarLeft == nil || e.ScalarRight == nil {
		return
	}
	column, value, op := e.ScalarLeft, e.ScalarRight, e.Op
	if column.Kind != ScalarPath {
		column, value, op = value, column, reverseComparisonOp(op)
	}
	if column.Kind != ScalarPath || column.Path == nil || b.next+len(b.out)-b.first >= maxParams || !b.rowless(value) {
		return
	}
	t := column.Path.Type
	if !sameOperandDomain(t, b.types.scalarType(value, 0)) {
		return
	}
	operand := value.Value
	if value.Kind != ScalarLiteral {
		operand = Operand{Kind: OperandParam, Ordinal: b.next + len(b.out) - b.first, Pos: value.Pos}
		b.out = append(b.out, ComputedOperand{Expr: value, Type: t})
	}
	*e = Expr{Kind: ExprCompare, Op: op, Column: -1, Path: column.Path, Value: operand, Pos: e.Pos}
}

// sameOperandDomain reports whether a column of type column compares with a
// value of type value as it does with a parameter of its own type.
func sameOperandDomain(column, value SQLType) bool {
	switch column {
	case SQLTypeInt2, SQLTypeInt4, SQLTypeInt8, SQLTypeNumeric:
		return value == SQLTypeInt2 || value == SQLTypeInt4 || value == SQLTypeInt8 || value == SQLTypeNumeric
	case SQLTypeFloat8:
		return value.IsNumeric() && value != SQLTypeFloat4
	case SQLTypeText, SQLTypeTimestamp, SQLTypeTimestampTZ, SQLTypeDate:
		return value == column
	}
	return false
}

// rowless reports whether e has one value for the whole statement.
func (b *operandBinder) rowless(e *ScalarExpr) bool {
	if e == nil {
		return true
	}
	switch e.Kind {
	case ScalarLiteral, ScalarNull:
	case ScalarUnary, ScalarBinary, ScalarCast:
	case ScalarFunc:
		if !b.constant(e.Value.Text) {
			return false
		}
		for i := range e.Whens {
			if w := &e.Whens[i]; w.Predicate != nil || !b.rowless(w.Match) || !b.rowless(w.Result) {
				return false
			}
		}
	default:
		return false
	}
	return b.rowless(e.Left) && b.rowless(e.Right) && b.rowless(e.Else)
}
