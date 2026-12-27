package sql

// SameScalarExpr compares two scalar expression ASTs structurally (ignoring
// source byte positions).
func SameScalarExpr(a, b *ScalarExpr) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if a.Kind != b.Kind || a.Op != b.Op || a.Agg != b.Agg || a.Cast != b.Cast ||
		a.CastHint != b.CastHint || a.TypedConstant != b.TypedConstant || a.Kind == ScalarSubquery {
		return false
	}
	if !sameOperand(a.Value, b.Value) || !sameOptionalSpec(a.Path, b.Path) {
		return false
	}
	if !SameScalarExpr(a.Left, b.Left) || !SameScalarExpr(a.Right, b.Right) || !SameScalarExpr(a.Else, b.Else) {
		return false
	}
	if len(a.Whens) != len(b.Whens) {
		return false
	}
	for i := range a.Whens {
		if !SameScalarExpr(a.Whens[i].Match, b.Whens[i].Match) || !SameScalarExpr(a.Whens[i].Result, b.Whens[i].Result) {
			return false
		}
		if !SamePredicateExpr(a.Whens[i].Predicate, b.Whens[i].Predicate) {
			return false
		}
	}
	return true
}

// SamePredicateExpr reports whether two predicates are structurally the same
// expression, the predicate counterpart of SameScalarExpr. A subquery is
// never the same as another node: two textually equal subqueries can
// differ in correlation, so only the identical node compares equal.
func SamePredicateExpr(a, b *Expr) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil || a.Subquery != nil || b.Subquery != nil {
		return false
	}
	if a.Kind != b.Kind || a.Op != b.Op || a.Negated != b.Negated ||
		a.Agg != b.Agg || a.AggDistinct != b.AggDistinct ||
		a.Insensitive != b.Insensitive || !sameOperand(a.Value, b.Value) ||
		len(a.List) != len(b.List) || len(a.Kids) != len(b.Kids) {
		return false
	}
	if !sameOptionalSpec(a.Path, b.Path) || !sameOptionalSpec(a.RightPath, b.RightPath) ||
		!SameScalarExpr(a.ScalarLeft, b.ScalarLeft) || !SameScalarExpr(a.ScalarRight, b.ScalarRight) {
		return false
	}
	for i := range a.List {
		if !sameOperand(a.List[i], b.List[i]) {
			return false
		}
	}
	for i := range a.Kids {
		if !SamePredicateExpr(a.Kids[i], b.Kids[i]) {
			return false
		}
	}
	return true
}

func sameOperand(a, b Operand) bool {
	return a.Kind == b.Kind && a.Text == b.Text && a.Bool == b.Bool && a.Ordinal == b.Ordinal
}

func sameOptionalSpec(a, b *PathExpr) bool {
	if a == nil || b == nil {
		return a == b
	}
	return sameSpec(a, b)
}
