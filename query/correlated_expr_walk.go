package query

import (
	"fmt"
	"math"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// --- Shared AST / Correlation Helpers ---------------------------------------

func andTerms(where *sqlast.Expr, requireNoNegated bool) []*sqlast.Expr {
	if where == nil {
		return nil
	}
	if where.Kind == sqlast.ExprAnd && (!requireNoNegated || !where.Negated) {
		return where.Kids
	}
	return []*sqlast.Expr{where}
}

func conjoinExprs(exprs []*sqlast.Expr, pos int) *sqlast.Expr {
	switch len(exprs) {
	case 0:
		return nil
	case 1:
		return exprs[0]
	default:
		return &sqlast.Expr{Kind: sqlast.ExprAnd, Kids: exprs, Column: -1, Pos: pos}
	}
}

func operandToScalar(op sqlast.Operand) *sqlast.ScalarExpr {
	kind := sqlast.ScalarLiteral
	if op.Kind == sqlast.OperandNull {
		kind = sqlast.ScalarNull
	}
	return &sqlast.ScalarExpr{Kind: kind, Value: op, Pos: op.Pos}
}

func walkScalarExpr(
	sc *sqlast.ScalarExpr,
	visitScalar func(*sqlast.ScalarExpr) bool,
	visitExpr func(*sqlast.Expr) bool,
) bool {
	if sc == nil {
		return false
	}
	if visitScalar != nil && visitScalar(sc) {
		return true
	}
	if walkScalarExpr(sc.Left, visitScalar, visitExpr) ||
		walkScalarExpr(sc.Right, visitScalar, visitExpr) ||
		walkScalarExpr(sc.Else, visitScalar, visitExpr) {
		return true
	}
	for i := range sc.Whens {
		w := &sc.Whens[i]
		if visitExpr != nil && walkExprTree(w.Predicate, visitScalar, visitExpr) {
			return true
		}
		if walkScalarExpr(w.Match, visitScalar, visitExpr) ||
			walkScalarExpr(w.Result, visitScalar, visitExpr) {
			return true
		}
	}
	return false
}

func walkExprTree(
	expr *sqlast.Expr,
	visitScalar func(*sqlast.ScalarExpr) bool,
	visitExpr func(*sqlast.Expr) bool,
) bool {
	if expr == nil {
		return false
	}
	if visitExpr != nil && visitExpr(expr) {
		return true
	}
	if visitScalar != nil {
		if walkScalarExpr(expr.ScalarLeft, visitScalar, visitExpr) ||
			walkScalarExpr(expr.ScalarRight, visitScalar, visitExpr) {
			return true
		}
	}
	for _, kid := range expr.Kids {
		if walkExprTree(kid, visitScalar, visitExpr) {
			return true
		}
	}
	return false
}

func mapScalarChildren(
	sc *sqlast.ScalarExpr,
	onScalar func(*sqlast.ScalarExpr) (*sqlast.ScalarExpr, bool, error),
	onExpr func(*sqlast.Expr) (*sqlast.Expr, bool, error),
) (*sqlast.ScalarExpr, bool, error) {
	if sc == nil {
		return nil, false, nil
	}
	l, r, e, whens := sc.Left, sc.Right, sc.Else, sc.Whens
	changed, copiedWhens := false, false
	step := func(in *sqlast.ScalarExpr, dst **sqlast.ScalarExpr, mark *bool) error {
		if in == nil {
			return nil
		}
		out, ok, err := onScalar(in)
		if err != nil {
			return err
		}
		if ok {
			*dst, *mark = out, true
		}
		return nil
	}
	if err := step(sc.Left, &l, &changed); err != nil {
		return nil, false, err
	}
	if err := step(sc.Right, &r, &changed); err != nil {
		return nil, false, err
	}
	if err := step(sc.Else, &e, &changed); err != nil {
		return nil, false, err
	}
	for i := range sc.Whens {
		arm, armChanged := sc.Whens[i], false
		if onExpr != nil && arm.Predicate != nil {
			np, ok, err := onExpr(arm.Predicate)
			if err != nil {
				return nil, false, err
			}
			if ok {
				arm.Predicate, armChanged = np, true
			}
		}
		if err := step(arm.Match, &arm.Match, &armChanged); err != nil {
			return nil, false, err
		}
		if err := step(arm.Result, &arm.Result, &armChanged); err != nil {
			return nil, false, err
		}
		if armChanged {
			if !copiedWhens {
				whens = make([]sqlast.ScalarWhen, len(sc.Whens))
				copy(whens, sc.Whens)
				copiedWhens = true
			}
			whens[i] = arm
			changed = true
		}
	}
	if !changed {
		return sc, false, nil
	}
	cp := *sc
	cp.Left, cp.Right, cp.Else, cp.Whens = l, r, e, whens
	return &cp, true, nil
}

func firstUnconsumedCorrelationPosition(
	spec *sqlast.CorrelationSpec,
	keys []statementCorrelatedKey,
	fallback int,
) int {
	if spec == nil {
		return fallback
	}
	for i := range spec.References {
		ref := &spec.References[i]
		if ref.Path != nil && !slices.ContainsFunc(keys, func(k statementCorrelatedKey) bool { return k.outer == ref.Path }) {
			return ref.Path.Pos
		}
	}
	for b := range spec.Bindings {
		if !slices.ContainsFunc(keys, func(k statementCorrelatedKey) bool { return k.binding == b }) {
			return spec.Bindings[b].Pos
		}
	}
	return fallback
}

func extractCorrelatedEquiKeys(
	spec *sqlast.CorrelationSpec,
	where *sqlast.Expr,
	strict bool,
) (keys []statementCorrelatedKey, locals []*sqlast.Expr, errPos int, errMsg string) {
	terms := andTerms(where, strict)
	keys = make([]statementCorrelatedKey, 0, len(spec.References))
	locals = make([]*sqlast.Expr, 0, len(terms))
	consumedBindings := make([]bool, len(spec.Bindings))
	for _, term := range terms {
		if strict && term == nil {
			continue
		}
		if exprUsesCorrelation(term, spec) {
			if term == nil || term.Kind != sqlast.ExprCompare || term.Op != sqlast.OpEq ||
				term.Path == nil || term.RightPath == nil ||
				(strict && (term.Negated || term.Subquery != nil ||
					term.ScalarLeft != nil || term.ScalarRight != nil || term.Agg != sqlast.AggNone)) {
				return nil, nil, termPosition(term, spec.Pos),
					"correlation must be one or more top-level inner = outer path equalities"
			}
			lBind := correlationReferenceBinding(spec, term.Path)
			rBind := correlationReferenceBinding(spec, term.RightPath)
			if (lBind >= 0) == (rBind >= 0) {
				return nil, nil, term.Pos,
					"a correlation equality must compare one inner path with one outer path"
			}
			outer, inner, binding := term.RightPath, term.Path, rBind
			if lBind >= 0 {
				outer, inner, binding = term.Path, term.RightPath, lBind
			}
			if inner.Source != 0 || inner.MergedUsing != 0 ||
				len(inner.Segments) == 0 || len(outer.Segments) == 0 {
				return nil, nil, term.Pos,
					"correlation equalities require non-root paths in the single inner and outer relations"
			}
			consumedBindings[binding] = true
			keys = append(keys, statementCorrelatedKey{
				outer: outer, inner: inner, binding: binding,
				operatorPos: term.Value.Pos, pos: term.Pos, outerFirst: lBind >= 0,
			})
			continue
		}
		if err := validateInnerOnlyPredicate(term, spec); err != nil {
			return nil, nil, termPosition(term, spec.Pos), err.Error()
		}
		if strict && term.Subquery != nil {
			return nil, nil, term.Pos, "correlated predicate residual subqueries need an APPLY plan"
		}
		locals = append(locals, term)
	}
	if len(keys) == 0 {
		return nil, nil, firstUnconsumedCorrelationPosition(spec, keys, spec.Pos),
			"correlated predicate requires at least one top-level inner = outer path equality"
	}
	if len(keys) != len(spec.References) || slices.Contains(consumedBindings, false) {
		return nil, nil, firstUnconsumedCorrelationPosition(spec, keys, spec.Pos),
			"every captured outer reference must be consumed by a correlation equality"
	}
	return keys, locals, 0, ""
}

func validateCorrelationSpecWith(
	spec *sqlast.CorrelationSpec,
	checkBinding func(b *sqlast.CorrelationBinding) (int, string),
	checkRef func(b *sqlast.CorrelationBinding, ref *sqlast.CorrelationReference) (int, string),
) (int, string) {
	if spec == nil {
		return 0, "correlation metadata is absent"
	}
	if checkBinding != nil {
		for i := range spec.Bindings {
			if pos, msg := checkBinding(&spec.Bindings[i]); msg != "" {
				return pos, msg
			}
		}
	}
	for i := range spec.References {
		ref := &spec.References[i]
		if ref.Path == nil || ref.Binding < 0 || ref.Binding >= len(spec.Bindings) {
			return spec.Pos, "correlation reference metadata is invalid"
		}
		for prior := 0; prior < i; prior++ {
			if spec.References[prior].Path == ref.Path {
				return ref.Path.Pos, "one correlated path occurrence maps to multiple references"
			}
		}
		if pos, msg := checkRef(&spec.Bindings[ref.Binding], ref); msg != "" {
			return pos, msg
		}
	}
	return 0, ""
}

func validateCorrelationSpecError(
	spec *sqlast.CorrelationSpec,
	checkBinding func(b *sqlast.CorrelationBinding) (int, string),
	checkRef func(b *sqlast.CorrelationBinding, ref *sqlast.CorrelationReference) (int, string),
) error {
	if _, msg := validateCorrelationSpecWith(spec, checkBinding, checkRef); msg != "" {
		return fmt.Errorf("%s", msg)
	}
	return nil
}

// firstProjectionAggregatePos finds the minimum source position of any
// aggregate in tree's projections (an ungrouped aggregate changes empty-input
// cardinality even when its value is unobserved).
func firstProjectionAggregatePos(tree *sqlast.SelectStmt) (int, bool) {
	if tree == nil {
		return 0, false
	}
	for i := range tree.Columns {
		col := &tree.Columns[i]
		if col.Agg != sqlast.AggNone {
			return col.Pos, true
		}
		if pos, ok := firstScalarAggregatePos(col.Scalar); ok {
			return pos, true
		}
	}
	return 0, false
}

func firstScalarAggregatePos(expr *sqlast.ScalarExpr) (int, bool) {
	best, found := 0, false
	record := func(pos int) {
		if !found || pos < best {
			best, found = pos, true
		}
	}
	walkScalarExpr(expr,
		func(sc *sqlast.ScalarExpr) bool {
			if sc.Kind == sqlast.ScalarAggregate {
				record(sc.Pos)
			}
			return false
		},
		func(e *sqlast.Expr) bool {
			if e.Agg != sqlast.AggNone {
				record(e.Pos)
			}
			return false
		},
	)
	return best, found
}

func firstNestedPredicateSubqueryPos(expr *sqlast.Expr) (int, bool) {
	foundPos, found := 0, false
	walkExprTree(expr,
		func(sc *sqlast.ScalarExpr) bool {
			if sc.Kind == sqlast.ScalarSubquery {
				foundPos, found = sc.Pos, true
				return true
			}
			return false
		},
		func(e *sqlast.Expr) bool {
			if e.Subquery != nil {
				foundPos, found = e.Pos, true
				return true
			}
			return false
		},
	)
	return foundPos, found
}

func correlatedChildRelationPosition(child *sqlast.SelectStmt, fallback int) int {
	switch {
	case child == nil:
		return fallback
	case child.Set != nil:
		return child.Set.Pos
	case child.With != nil:
		return child.With.Pos
	case len(child.From) > 1:
		return child.From[1].Pos
	case len(child.From) == 1:
		return child.From[0].Pos
	default:
		return fallback
	}
}

func correlatedChildTailPosition(child *sqlast.SelectStmt, fallback int) int {
	if child == nil {
		return fallback
	}
	best := -1
	record := func(pos int) {
		if pos >= 0 && (best < 0 || pos < best) {
			best = pos
		}
	}
	if child.Distinct {
		if len(child.Columns) != 0 {
			record(child.Columns[0].Pos)
		} else {
			record(fallback)
		}
	}
	if len(child.GroupBy) != 0 && child.GroupBy[0] != nil {
		record(child.GroupBy[0].Pos)
	}
	if child.Having != nil {
		record(child.Having.Pos)
	}
	for i := range child.Columns {
		if child.Columns[i].Window != nil {
			record(child.Columns[i].Window.Pos)
		}
	}
	if len(child.Windows) != 0 {
		record(child.Windows[0].Pos)
	}
	if len(child.OrderBy) != 0 {
		record(child.OrderBy[0].Pos)
	}
	if child.Limit != nil {
		record(child.Limit.Pos)
	}
	if child.Offset != nil {
		record(child.Offset.Pos)
	}
	if best >= 0 {
		return best
	}
	return fallback
}

func correlatedProjectionPosition(child *sqlast.SelectStmt, fallback int) int {
	if child != nil {
		if len(child.Columns) > 1 {
			return child.Columns[1].Pos
		}
		if len(child.Columns) != 0 {
			return child.Columns[0].Pos
		}
	}
	return fallback
}

func validateCorrelationSpec(spec *sqlast.CorrelationSpec) error {
	return validateCorrelationSpecError(spec,
		func(b *sqlast.CorrelationBinding) (int, string) {
			if b.Depth != 1 || b.Source != 0 || len(b.Segments) == 0 {
				return b.Pos, "correlation metadata does not identify a non-root path in the single outer relation"
			}
			return 0, ""
		},
		func(b *sqlast.CorrelationBinding, ref *sqlast.CorrelationReference) (int, string) {
			if b.Depth != 1 || b.Source != 0 || b.Source != ref.Path.Source ||
				!slices.Equal(b.Segments, ref.Path.Segments) {
				return ref.Path.Pos, "correlated path metadata does not identify the single outer relation"
			}
			return 0, ""
		},
	)
}

func correlationReferenceBinding(spec *sqlast.CorrelationSpec, path *sqlast.PathExpr) int {
	if spec == nil || path == nil {
		return -1
	}
	for i := range spec.References {
		if spec.References[i].Path == path {
			return spec.References[i].Binding
		}
	}
	return -1
}

func correlationReference(spec *sqlast.CorrelationSpec, path *sqlast.PathExpr) bool {
	return correlationReferenceBinding(spec, path) >= 0
}

func exprUsesCorrelation(expr *sqlast.Expr, spec *sqlast.CorrelationSpec) bool {
	return walkExprTree(expr,
		func(sc *sqlast.ScalarExpr) bool { return correlationReference(spec, sc.Path) },
		func(e *sqlast.Expr) bool {
			return correlationReference(spec, e.Path) || correlationReference(spec, e.RightPath)
		},
	)
}

func validateInnerOnlyPredicate(expr *sqlast.Expr, spec *sqlast.CorrelationSpec) error {
	if expr == nil {
		return fmt.Errorf("correlated predicate contains an empty residual predicate")
	}
	if expr.Subquery != nil || expr.Kind == sqlast.ExprExists {
		return fmt.Errorf("correlated predicate residual subqueries need an APPLY plan")
	}
	if expr.ScalarLeft != nil || expr.ScalarRight != nil || expr.Agg != sqlast.AggNone {
		return fmt.Errorf("correlated predicate residual scalar/aggregate expressions need an APPLY plan")
	}
	for _, path := range []*sqlast.PathExpr{expr.Path, expr.RightPath} {
		if path != nil && (correlationReference(spec, path) || path.Source != 0 || path.MergedUsing != 0) {
			return fmt.Errorf("correlated predicate residual predicates must be inner-only")
		}
	}
	if expr.RightPath != nil {
		return fmt.Errorf("correlated predicate residual path-to-path comparisons need an APPLY plan")
	}
	for _, kid := range expr.Kids {
		if err := validateInnerOnlyPredicate(kid, spec); err != nil {
			return err
		}
	}
	return nil
}

func cloneDecorrelatedPredicate(expr *sqlast.Expr, base int) (*sqlast.Expr, error) {
	if expr == nil {
		return nil, nil
	}
	clone := *expr
	var err error
	if clone.Value, err = rebaseDecorrelatedOperand(clone.Value, base); err != nil {
		return nil, err
	}
	if len(expr.List) != 0 {
		clone.List = make([]sqlast.Operand, len(expr.List))
		for i := range expr.List {
			if clone.List[i], err = rebaseDecorrelatedOperand(expr.List[i], base); err != nil {
				return nil, err
			}
		}
	}
	if len(expr.Kids) != 0 {
		clone.Kids = make([]*sqlast.Expr, len(expr.Kids))
		for i := range expr.Kids {
			if clone.Kids[i], err = cloneDecorrelatedPredicate(expr.Kids[i], base); err != nil {
				return nil, err
			}
		}
	}
	return &clone, nil
}

func rebaseDecorrelatedOperand(operand sqlast.Operand, base int) (sqlast.Operand, error) {
	if operand.Kind != sqlast.OperandParam {
		return operand, nil
	}
	if base < 0 || operand.Ordinal < 0 || base > math.MaxInt-operand.Ordinal {
		return sqlast.Operand{}, fmt.Errorf("correlated predicate placeholder range overflows")
	}
	operand.Ordinal += base
	return operand, nil
}

func termPosition(expr *sqlast.Expr, fallback int) int {
	if expr != nil {
		return expr.Pos
	}
	return fallback
}
