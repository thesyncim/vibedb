package query

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb/sql"
)

func scalarHasDecorrelateSubquery(sc *sqlast.ScalarExpr) bool {
	return walkScalarExpr(sc, func(n *sqlast.ScalarExpr) bool {
		return n.Kind == sqlast.ScalarSubquery && !n.IsExists()
	}, nil)
}

// decorrelateScalarAggregateSubqueries rewrites single-level correlated scalar
// aggregate subqueries in SELECT projections into grouped derived LEFT JOINs.
// COUNT(*)/COUNT(col) is wrapped in COALESCE(derived.__dec_v, 0) to match
// PostgreSQL 16 NULL semantics; SUM/AVG/MIN/MAX remain bare derived.__dec_v.
// The caller's AST is never mutated.
func (s *Statement) decorrelateScalarAggregateSubqueries() bool {
	if s == nil || s.tree == nil {
		return false
	}
	tree := s.tree
	if tree.Set != nil || tree.With != nil || len(tree.From) != 1 ||
		tree.From[0].Kind != sqlast.RelationTable || tree.From[0].Name == "" ||
		len(tree.GroupBy) != 0 || tree.Having != nil || tree.Distinct ||
		selectHasWindows(tree) || len(tree.Columns) == 0 {
		return false
	}
	hasSubquery := false
	for i := range tree.Columns {
		if tree.Columns[i].Agg != sqlast.AggNone {
			return false
		}
		if scalarHasDecorrelateSubquery(tree.Columns[i].Scalar) {
			hasSubquery = true
		}
	}
	if !hasSubquery {
		return false
	}

	var (
		cloned     sqlast.SelectStmt
		newCols    []sqlast.ResultColumn
		newFrom    []sqlast.TableRef
		nextAlias  int
		rewritten  bool
		outerAlias = tree.From[0].Alias
	)
	if outerAlias == "" {
		outerAlias = tree.From[0].Name
	}
	ensureCloned := func() {
		if rewritten {
			return
		}
		cloned = *tree
		newCols = append([]sqlast.ResultColumn(nil), tree.Columns...)
		newFrom = append([]sqlast.TableRef(nil), tree.From...)
		rewritten = true
	}
	allocAlias := func() string {
		for {
			cand := fmt.Sprintf("__dec_%d", nextAlias)
			nextAlias++
			if cand != outerAlias {
				return cand
			}
		}
	}

	var rewriteScalar func(sc *sqlast.ScalarExpr) (*sqlast.ScalarExpr, bool, error)
	rewriteScalar = func(sc *sqlast.ScalarExpr) (*sqlast.ScalarExpr, bool, error) {
		if sc == nil {
			return nil, false, nil
		}
		if sc.Kind == sqlast.ScalarSubquery && !sc.IsExists() {
			plan, ok := matchCorrelatedScalarAggregate(sc.Subquery())
			if !ok {
				return sc, false, nil
			}
			ensureCloned()
			derivedRef, valPath := buildGroupedLeftJoin(plan, allocAlias(), len(newFrom), sc.Pos)
			newFrom = append(newFrom, derivedRef)
			return aggScalarValueExpr(plan, valPath, sc.Pos), true, nil
		}
		return mapScalarChildren(sc, rewriteScalar, nil)
	}

	for i := range tree.Columns {
		col := tree.Columns[i]
		if col.Scalar == nil {
			continue
		}
		rewrittenExpr, changed, _ := rewriteScalar(col.Scalar)
		if !changed {
			continue
		}
		col.Scalar = rewrittenExpr
		if col.Alias == "" {
			if sub := tree.Columns[i].Scalar.Subquery(); sub != nil && len(sub.Columns) == 1 && sub.Columns[0].Agg != sqlast.AggNone {
				col.Alias = aggName(sub.Columns[0].Agg)
			}
		}
		newCols[i] = col
	}
	if !rewritten {
		return false
	}
	if newFrom[0].Alias == "" {
		newFrom[0].Alias = outerAlias
	}
	cloned.Columns = newCols
	cloned.From = newFrom
	s.tree = &cloned
	return true
}

type correlatedAggPlan struct {
	sub    *sqlast.SelectStmt
	agg    sqlast.AggKind
	aggCol *sqlast.PathExpr
	keys   []statementCorrelatedKey
	locals []*sqlast.Expr
}

func matchCorrelatedScalarAggregate(sub *sqlast.SelectStmt) (correlatedAggPlan, bool) {
	if sub == nil || sub.Correlation == nil || len(sub.Correlation.Bindings) == 0 ||
		sub.Set != nil || sub.With != nil || sub.Params > 0 ||
		len(sub.From) != 1 || sub.From[0].Kind != sqlast.RelationTable || sub.From[0].Name == "" ||
		sub.From[0].Lateral != nil || sub.From[0].Function != nil || sub.From[0].Query != nil ||
		sub.From[0].Join != sqlast.JoinNone || sub.From[0].On != nil ||
		sub.Distinct || len(sub.DistinctOnExprs()) != 0 ||
		len(sub.GroupBy) != 0 || sub.Having != nil ||
		selectHasWindows(sub) || len(sub.OrderBy) != 0 ||
		sub.Limit != nil || sub.Offset != nil || len(sub.Columns) != 1 {
		return correlatedAggPlan{}, false
	}
	sc := &sub.Columns[0]
	if sc.Scalar != nil || sc.Window != nil || sc.AggDistinct || sc.AggFilter != nil {
		return correlatedAggPlan{}, false
	}
	switch sc.Agg {
	case sqlast.AggCount, sqlast.AggSum, sqlast.AggAvg, sqlast.AggMin, sqlast.AggMax:
	default:
		return correlatedAggPlan{}, false
	}
	if (sc.Agg != sqlast.AggCount && sc.Path == nil) || (sc.Path != nil && sc.Path.Source != 0) {
		return correlatedAggPlan{}, false
	}
	if err := validateCorrelationSpec(sub.Correlation); err != nil {
		return correlatedAggPlan{}, false
	}
	keys, locals, _, errMsg := extractCorrelatedEquiKeys(sub.Correlation, sub.Where, true)
	if errMsg != "" {
		return correlatedAggPlan{}, false
	}
	return correlatedAggPlan{sub: sub, agg: sc.Agg, aggCol: sc.Path, keys: keys, locals: locals}, true
}

func buildGroupedLeftJoin(
	plan correlatedAggPlan,
	derAlias string,
	joinIdx int,
	pos int,
) (sqlast.TableRef, *sqlast.PathExpr) {
	innerRef := plan.sub.From[0]
	innerRef.Join, innerRef.On = sqlast.JoinNone, nil

	derCols := make([]sqlast.ResultColumn, len(plan.keys)+1)
	groupBy := make([]*sqlast.PathExpr, len(plan.keys))
	onKeys := make([]sqlast.JoinKeyCond, len(plan.keys))
	onTerms := make([]*sqlast.Expr, len(plan.keys))

	for i, k := range plan.keys {
		kAlias := fmt.Sprintf("__dec_k%d", i)
		innerPath := &sqlast.PathExpr{Source: 0, Segments: k.inner.Segments, Pos: k.pos, Type: k.inner.Type}
		derCols[i] = sqlast.ResultColumn{Path: innerPath, Alias: kAlias, Pos: k.pos}
		groupBy[i] = innerPath
		outerPath := &sqlast.PathExpr{Source: 0, Segments: k.outer.Segments, Pos: k.pos, Type: k.outer.Type}
		rightPath := &sqlast.PathExpr{Source: joinIdx, Segments: []sqlast.Segment{{Key: kAlias}}, Pos: k.pos, Type: k.inner.Type}
		onKeys[i] = sqlast.JoinKeyCond{Left: outerPath, Right: rightPath, Pos: k.pos}
		onTerms[i] = &sqlast.Expr{
			Kind: sqlast.ExprCompare, Op: sqlast.OpEq,
			Path: outerPath, RightPath: rightPath, Column: -1, Pos: k.pos,
		}
	}
	derCols[len(plan.keys)] = sqlast.ResultColumn{Agg: plan.agg, Path: plan.aggCol, Alias: "__dec_v", Pos: pos}

	wherePos := 0
	if plan.sub.Where != nil {
		wherePos = plan.sub.Where.Pos
	}
	derivedStmt := &sqlast.SelectStmt{
		Columns: derCols,
		From:    []sqlast.TableRef{innerRef},
		Where:   conjoinExprs(plan.locals, wherePos),
		GroupBy: groupBy,
	}
	tableRef := sqlast.TableRef{
		Kind: sqlast.RelationDerived, Query: derivedStmt, Alias: derAlias, HasAlias: true,
		Join: sqlast.JoinLeft,
		On: &sqlast.JoinCond{
			Left: onKeys[0].Left, Right: onKeys[0].Right, Keys: onKeys,
			Expr: conjoinExprs(onTerms, onTerms[0].Pos), Pos: pos,
		},
	}
	valPath := &sqlast.PathExpr{
		Source: joinIdx, Segments: []sqlast.Segment{{Key: "__dec_v"}},
		Pos: pos, Type: sqlast.AggregateType(plan.agg, pathSQLType(plan.aggCol)),
	}
	return tableRef, valPath
}

// aggScalarValueExpr produces COALESCE(valPath, 0) for COUNT aggregates and
// bare valPath for SUM/AVG/MIN/MAX to match PostgreSQL 16 NULL semantics across
// unmatched LEFT JOIN rows.
func aggScalarValueExpr(plan correlatedAggPlan, valPath *sqlast.PathExpr, pos int) *sqlast.ScalarExpr {
	valExpr := &sqlast.ScalarExpr{Kind: sqlast.ScalarPath, Path: valPath, Pos: pos}
	if plan.agg != sqlast.AggCount {
		return valExpr
	}
	return &sqlast.ScalarExpr{
		Kind: sqlast.ScalarBinary, Op: sqlast.ScalarCoalesce, Left: valExpr,
		Right: &sqlast.ScalarExpr{
			Kind:  sqlast.ScalarLiteral,
			Value: sqlast.Operand{Kind: sqlast.OperandNumber, Text: "0", Pos: pos},
			Pos:   pos,
		},
		Pos: pos,
	}
}
