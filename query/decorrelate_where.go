package query

import (
	"fmt"
	"sync/atomic"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// disableWhereDecorrelateForTest bypasses decorrelateWhereSubqueries so
// differential parity tests and benchmarks can compare the unnested LEFT JOIN
// plan against the original correlated nested-loop plan on identical SQL.
var disableWhereDecorrelateForTest atomic.Bool

// decorrelateWhereSubqueries rewrites single-level correlated scalar aggregate
// subqueries inside top-level conjunctive WHERE predicates into grouped derived
// LEFT JOINs using Neumann-Kemper unnesting.
//
// Supported shapes:
//   - t1.a <cmp> (SELECT AGG(...) FROM t2 WHERE t2.k1 = t1.k1 [AND t2.k2 = t1.k2 ...] [AND locals])
//   - ExprScalarCompare containing correlated scalar aggregate subqueries
//     (e.g. (SELECT COUNT(*) ...) = 0, t1.a > 2 * (SELECT AVG(...) ...))
//   - Top-level conjunctive AND extraction (other conjuncts stay untouched)
//
// Exact PostgreSQL 16 NULL / 3VL semantics:
//   - COUNT(*)/COUNT(col) -> COALESCE(__dec_v, 0)
//   - SUM/AVG/MIN/MAX -> bare __dec_v (NULL when no group matches or outer key is NULL)
//   - Equality join ON guarantees NULL correlation keys never match
//   - Grouping by all correlation keys guarantees strictly 1:0..1 cardinality
//
// Fail-closed guards:
//   - Declines OR, NOT, IS NULL, CASE, and COALESCE fallback wrappers
//   - Declines outer GROUP BY, HAVING, DISTINCT, DISTINCT ON, aggregates,
//     windows, SET ops, WITH, multi-table FROM, or non-table FROM items
//   - Declines inner LIMIT, OFFSET, HAVING, GROUP BY, DISTINCT, DISTINCT ON,
//     windows, SET ops, WITH, non-equi/nested correlations, or parameters
//   - Declines if another top-level WHERE conjunct carries a correlated
//     predicate subquery (EXISTS/IN/NOT IN) that prepareDecorrelatedExists
//     requires to see len(From) == 1
//   - Never mutates the caller's AST
func (s *Statement) decorrelateWhereSubqueries() bool {
	if disableWhereDecorrelateForTest.Load() || s == nil || s.tree == nil {
		return false
	}
	tree := s.tree
	if !outerSupportsWhereDecorrelate(tree) {
		return false
	}
	terms := andTerms(tree.Where, true)
	if len(terms) == 0 {
		return false
	}

	d := whereDecorrelator{
		outerAlias: tree.From[0].Alias,
		newFrom:    append([]sqlast.TableRef(nil), tree.From...),
	}
	if d.outerAlias == "" {
		d.outerAlias = tree.From[0].Name
	}

	var (
		newTerms  []*sqlast.Expr
		rewritten bool
	)
	for i, term := range terms {
		updated, changed := d.rewriteConjunct(term)
		if !changed {
			// If another conjunct holds a correlated predicate subquery that
			// prepareDecorrelatedExists must prove, keep len(From) == 1.
			if exprHasCorrelatedPredicateSubquery(term) {
				return false
			}
			continue
		}
		if !rewritten {
			newTerms = append([]*sqlast.Expr(nil), terms...)
			rewritten = true
		}
		newTerms[i] = updated
	}
	if !rewritten {
		return false
	}
	if d.newFrom[0].Alias == "" {
		d.newFrom[0].Alias = d.outerAlias
	}
	cloned := *tree
	cloned.From = d.newFrom
	cloned.Where = conjoinExprs(newTerms, tree.Where.Pos)
	s.tree = &cloned
	return true
}

func outerSupportsWhereDecorrelate(tree *sqlast.SelectStmt) bool {
	if tree.Where == nil || tree.Set != nil || tree.With != nil ||
		len(tree.From) != 1 || len(tree.GroupBy) != 0 || tree.Having != nil ||
		tree.Distinct || len(tree.DistinctOnExprs()) != 0 ||
		selectHasWindows(tree) || selectHasAggregate(tree) {
		return false
	}
	if tree.Where.Kind == sqlast.ExprAnd && tree.Where.Negated {
		return false
	}
	ref := &tree.From[0]
	return ref.Kind == sqlast.RelationTable && ref.Name != "" &&
		ref.Lateral == nil && ref.Join == sqlast.JoinNone &&
		ref.Query == nil && ref.Function == nil && ref.On == nil
}

// exprHasCorrelatedPredicateSubquery reports whether expr contains a correlated
// predicate subquery (EXISTS/IN/NOT IN/scalar compare) anywhere in its tree.
func exprHasCorrelatedPredicateSubquery(expr *sqlast.Expr) bool {
	if expr == nil {
		return false
	}
	if expr.Subquery != nil && expr.Subquery.Correlation != nil {
		return true
	}
	for _, kid := range expr.Kids {
		if exprHasCorrelatedPredicateSubquery(kid) {
			return true
		}
	}
	return false
}

func isValidOuterComparePath(p *sqlast.PathExpr) bool {
	return p != nil && p.Source == 0 && p.MergedUsing == 0 && len(p.Segments) > 0
}

func isStandardCmpOp(op sqlast.CmpOp) bool {
	switch op {
	case sqlast.OpEq, sqlast.OpNe, sqlast.OpLt, sqlast.OpLe, sqlast.OpGt, sqlast.OpGe:
		return true
	default:
		return false
	}
}

type whereDecorrelator struct {
	outerAlias string
	newFrom    []sqlast.TableRef
	nextAlias  int
}

func (d *whereDecorrelator) allocAlias() string {
	for {
		cand := fmt.Sprintf("__dec_%d", d.nextAlias)
		d.nextAlias++
		if cand != d.outerAlias {
			return cand
		}
	}
}

func (d *whereDecorrelator) addDerivedJoin(plan correlatedAggPlan, pos int) *sqlast.ScalarExpr {
	derivedRef, valPath := buildGroupedLeftJoin(plan, d.allocAlias(), len(d.newFrom), pos)
	d.newFrom = append(d.newFrom, derivedRef)
	return aggScalarValueExpr(plan, valPath, pos)
}

func (d *whereDecorrelator) rewriteConjunct(term *sqlast.Expr) (*sqlast.Expr, bool) {
	if term == nil || term.Negated {
		return term, false
	}
	switch term.Kind {
	case sqlast.ExprCompare:
		return d.rewriteCompare(term)
	case sqlast.ExprScalarCompare:
		return d.rewriteScalarCompare(term)
	default:
		// Guard strictly against OR, NOT, IS NULL, truth tests, IN/EXISTS, etc.
		return term, false
	}
}

func (d *whereDecorrelator) rewriteCompare(term *sqlast.Expr) (*sqlast.Expr, bool) {
	if term.Subquery == nil || term.Agg != sqlast.AggNone || term.RightPath != nil ||
		!isStandardCmpOp(term.Op) || !isValidOuterComparePath(term.Path) {
		return term, false
	}
	plan, ok := matchCorrelatedScalarAggregate(term.Subquery)
	if !ok {
		return term, false
	}
	right := d.addDerivedJoin(plan, term.Pos)
	return &sqlast.Expr{
		Kind:        sqlast.ExprScalarCompare,
		Op:          term.Op,
		Column:      -1,
		ScalarLeft:  &sqlast.ScalarExpr{Kind: sqlast.ScalarPath, Path: term.Path, Pos: term.Pos},
		ScalarRight: right,
		Value:       term.Value,
		Pos:         term.Pos,
	}, true
}

func (d *whereDecorrelator) rewriteScalarCompare(term *sqlast.Expr) (*sqlast.Expr, bool) {
	if !isStandardCmpOp(term.Op) {
		return term, false
	}
	if !scalarHasDecorrelateSubquery(term.ScalarLeft) && !scalarHasDecorrelateSubquery(term.ScalarRight) {
		return term, false
	}
	left, leftChanged, _ := d.rewriteScalar(term.ScalarLeft)
	right, rightChanged, _ := d.rewriteScalar(term.ScalarRight)
	if !leftChanged && !rightChanged {
		return term, false
	}
	cp := *term
	cp.ScalarLeft = left
	cp.ScalarRight = right
	return &cp, true
}

func (d *whereDecorrelator) rewriteScalar(sc *sqlast.ScalarExpr) (*sqlast.ScalarExpr, bool, error) {
	if sc == nil {
		return nil, false, nil
	}
	// Never hoist a subquery out of a lazy CASE branch or a nested predicate.
	if sc.Kind == sqlast.ScalarCase || sc.Kind == sqlast.ScalarPredicate {
		return sc, false, nil
	}
	// COALESCE evaluates its first argument unconditionally, but later
	// fallback arguments are lazy; only rewrite sc.Left.
	if sc.Kind == sqlast.ScalarBinary && sc.Op == sqlast.ScalarCoalesce {
		left, changed, _ := d.rewriteScalar(sc.Left)
		if !changed {
			return sc, false, nil
		}
		cp := *sc
		cp.Left = left
		return &cp, true, nil
	}
	if sc.Kind == sqlast.ScalarSubquery && !sc.IsExists() {
		plan, ok := matchCorrelatedScalarAggregate(sc.Subquery())
		if !ok {
			return sc, false, nil
		}
		return d.addDerivedJoin(plan, sc.Pos), true, nil
	}
	return mapScalarChildren(sc, d.rewriteScalar, nil)
}
