package query

import (
	"fmt"
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// decorrelateScalarAggregateSubqueries rewrites single-level correlated scalar
// aggregate subqueries inside SELECT projection expressions into single-pass
// grouped derived LEFT JOINs, eliminating the O(N*M) per-row nested-loop cliff.
//
// Supported shape per subquery:
//
//	(SELECT AGG(expr) FROM inner_tbl [alias]
//	 WHERE inner.k1 = outer.k1 [AND inner.k2 = outer.k2 ...] [AND local_preds])
//
// where AGG is COUNT(*), COUNT(col), SUM(col), AVG(col), MIN(col), or MAX(col).
// Exact PostgreSQL 16 NULL semantics are preserved:
//   - COUNT(*)/COUNT(col) is wrapped in COALESCE(derived.__dec_v, 0) so
//     unmatched outer rows and NULL outer keys produce 0.
//   - SUM/AVG/MIN/MAX remain bare derived.__dec_v so unmatched outer rows and
//     NULL outer keys produce NULL.
//
// The caller's parsed *sqlast.SelectStmt is never mutated; when at least one
// subquery is decorrelated, s.tree is replaced with a private shallow clone.
func scalarHasDecorrelateSubquery(sc *sqlast.ScalarExpr) bool {
	if sc == nil {
		return false
	}
	if sc.Kind == sqlast.ScalarSubquery && !sc.IsExists() {
		return true
	}
	if scalarHasDecorrelateSubquery(sc.Left) || scalarHasDecorrelateSubquery(sc.Right) || scalarHasDecorrelateSubquery(sc.Else) {
		return true
	}
	for i := range sc.Whens {
		if scalarHasDecorrelateSubquery(sc.Whens[i].Match) || scalarHasDecorrelateSubquery(sc.Whens[i].Result) {
			return true
		}
	}
	return false
}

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
	// Bail out if the outer SELECT list already contains a direct aggregate or
	// holds no scalar subqueries (avoids allocating map/closure state on normal queries).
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
		usedAliases map[string]struct{}
		cloned      sqlast.SelectStmt
		newCols     []sqlast.ResultColumn
		newFrom     []sqlast.TableRef
		nextAlias   int
		rewritten   bool
		outerAlias  = tree.From[0].Alias
	)
	if outerAlias == "" {
		outerAlias = tree.From[0].Name
	}

	ensureCloned := func() {
		if rewritten {
			return
		}
		cloned = *tree
		newCols = make([]sqlast.ResultColumn, len(tree.Columns))
		copy(newCols, tree.Columns)
		newFrom = make([]sqlast.TableRef, len(tree.From))
		copy(newFrom, tree.From)
		rewritten = true
	}

	allocAlias := func() string {
		if usedAliases == nil {
			usedAliases = make(map[string]struct{}, len(tree.From)+2)
			for i := range tree.From {
				if tree.From[i].Alias != "" {
					usedAliases[tree.From[i].Alias] = struct{}{}
				} else if tree.From[i].Name != "" {
					usedAliases[tree.From[i].Name] = struct{}{}
				}
			}
		}
		for {
			cand := fmt.Sprintf("__dec_%d", nextAlias)
			nextAlias++
			if _, exists := usedAliases[cand]; !exists {
				usedAliases[cand] = struct{}{}
				return cand
			}
		}
	}

	var rewriteScalar func(sc *sqlast.ScalarExpr) (*sqlast.ScalarExpr, bool)
	rewriteScalar = func(sc *sqlast.ScalarExpr) (*sqlast.ScalarExpr, bool) {
		if sc == nil {
			return nil, false
		}
		if sc.Kind == sqlast.ScalarSubquery && !sc.IsExists() {
			sub := sc.Subquery()
			plan, ok := matchCorrelatedScalarAggregate(sub)
			if !ok {
				return sc, false
			}
			ensureCloned()
			joinIdx := len(newFrom)
			derAlias := allocAlias()
			derivedRef, valPath := buildGroupedLeftJoin(plan, derAlias, joinIdx, sc.Pos)
			newFrom = append(newFrom, derivedRef)
			valExpr := &sqlast.ScalarExpr{
				Kind: sqlast.ScalarPath,
				Path: valPath,
				Pos:  sc.Pos,
			}
			if plan.agg == sqlast.AggCount {
				return &sqlast.ScalarExpr{
					Kind: sqlast.ScalarBinary,
					Op:   sqlast.ScalarCoalesce,
					Left: valExpr,
					Right: &sqlast.ScalarExpr{
						Kind: sqlast.ScalarLiteral,
						Value: sqlast.Operand{
							Kind: sqlast.OperandNumber,
							Text: "0",
							Pos:  sc.Pos,
						},
						Pos: sc.Pos,
					},
					Pos: sc.Pos,
				}, true
			}
			return valExpr, true
		}

		var (
			changed bool
			l, r, e = sc.Left, sc.Right, sc.Else
			whens   = sc.Whens
		)
		if sc.Left != nil {
			if nl, ok := rewriteScalar(sc.Left); ok {
				l = nl
				changed = true
			}
		}
		if sc.Right != nil {
			if nr, ok := rewriteScalar(sc.Right); ok {
				r = nr
				changed = true
			}
		}
		if sc.Else != nil {
			if ne, ok := rewriteScalar(sc.Else); ok {
				e = ne
				changed = true
			}
		}
		if len(sc.Whens) > 0 {
			for i := range sc.Whens {
				arm := sc.Whens[i]
				armChanged := false
				if arm.Match != nil {
					if nm, ok := rewriteScalar(arm.Match); ok {
						arm.Match = nm
						armChanged = true
					}
				}
				if arm.Result != nil {
					if nr, ok := rewriteScalar(arm.Result); ok {
						arm.Result = nr
						armChanged = true
					}
				}
				if armChanged {
					if !changed {
						whens = make([]sqlast.ScalarWhen, len(sc.Whens))
						copy(whens, sc.Whens)
					}
					whens[i] = arm
					changed = true
				}
			}
		}
		if !changed {
			return sc, false
		}
		cp := *sc
		cp.Left = l
		cp.Right = r
		cp.Else = e
		cp.Whens = whens
		return &cp, true
	}

	for i := range tree.Columns {
		col := tree.Columns[i]
		if col.Scalar == nil {
			continue
		}
		rewrittenExpr, changed := rewriteScalar(col.Scalar)
		if !changed {
			continue
		}
		col.Scalar = rewrittenExpr
		if col.Alias == "" {
			if sub := tree.Columns[i].Scalar.Subquery(); sub != nil && len(sub.Columns) == 1 && sub.Columns[0].Agg != sqlast.AggNone {
				col.Alias = strings.ToLower(sub.Columns[0].Agg.String())
			}
		}
		newCols[i] = col
	}

	if !rewritten {
		return false
	}
	// Ensure outer TableRef carries a non-empty alias for qualified ON keys.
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
	aggCol *sqlast.PathExpr // nil for COUNT(*)
	keys   []correlatedAggKey
	locals []*sqlast.Expr
}

type correlatedAggKey struct {
	outer *sqlast.PathExpr
	inner *sqlast.PathExpr
	pos   int
}

func matchCorrelatedScalarAggregate(sub *sqlast.SelectStmt) (correlatedAggPlan, bool) {
	if sub == nil || sub.Correlation == nil || len(sub.Correlation.Bindings) == 0 {
		return correlatedAggPlan{}, false
	}
	if sub.Set != nil || sub.With != nil || sub.Params > 0 ||
		len(sub.From) != 1 || sub.From[0].Kind != sqlast.RelationTable || sub.From[0].Name == "" ||
		sub.Distinct || len(sub.GroupBy) != 0 || sub.Having != nil ||
		selectHasWindows(sub) || len(sub.OrderBy) != 0 ||
		sub.Limit != nil || sub.Offset != nil {
		return correlatedAggPlan{}, false
	}
	if len(sub.Columns) != 1 {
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
	if sc.Agg != sqlast.AggCount && (sc.Path == nil || sc.Path.Source != 0) {
		return correlatedAggPlan{}, false
	}
	if sc.Path != nil && sc.Path.Source != 0 {
		return correlatedAggPlan{}, false
	}

	spec := sub.Correlation
	for i := range spec.Bindings {
		b := &spec.Bindings[i]
		if b.Depth != 1 || b.Source != 0 {
			return correlatedAggPlan{}, false
		}
	}
	if err := validateCorrelationSpec(spec); err != nil {
		return correlatedAggPlan{}, false
	}

	terms := []*sqlast.Expr{sub.Where}
	if sub.Where != nil && sub.Where.Kind == sqlast.ExprAnd && !sub.Where.Negated {
		terms = sub.Where.Kids
	}
	keys := make([]correlatedAggKey, 0, len(spec.References))
	locals := make([]*sqlast.Expr, 0, len(terms))
	consumedBindings := make([]bool, len(spec.Bindings))
	consumedRefs := 0
	for _, term := range terms {
		if term == nil {
			continue
		}
		if exprUsesCorrelation(term, spec) {
			if term.Kind != sqlast.ExprCompare || term.Op != sqlast.OpEq || term.Negated ||
				term.Path == nil || term.RightPath == nil || term.Subquery != nil ||
				term.ScalarLeft != nil || term.ScalarRight != nil || term.Agg != sqlast.AggNone {
				return correlatedAggPlan{}, false
			}
			lBind := correlationReferenceBinding(spec, term.Path)
			rBind := correlationReferenceBinding(spec, term.RightPath)
			if (lBind >= 0) == (rBind >= 0) {
				return correlatedAggPlan{}, false
			}
			outer, inner, binding := term.RightPath, term.Path, rBind
			if lBind >= 0 {
				outer, inner, binding = term.Path, term.RightPath, lBind
			}
			if inner.Source != 0 || inner.MergedUsing != 0 ||
				len(inner.Segments) == 0 || len(outer.Segments) == 0 {
				return correlatedAggPlan{}, false
			}
			consumedBindings[binding] = true
			consumedRefs++
			keys = append(keys, correlatedAggKey{
				outer: outer,
				inner: inner,
				pos:   term.Pos,
			})
			continue
		}
		if err := validateInnerOnlyPredicate(term, spec); err != nil {
			return correlatedAggPlan{}, false
		}
		if term.Subquery != nil {
			return correlatedAggPlan{}, false
		}
		locals = append(locals, term)
	}
	if len(keys) == 0 || consumedRefs != len(spec.References) {
		return correlatedAggPlan{}, false
	}
	for _, ok := range consumedBindings {
		if !ok {
			return correlatedAggPlan{}, false
		}
	}
	return correlatedAggPlan{
		sub:    sub,
		agg:    sc.Agg,
		aggCol: sc.Path,
		keys:   keys,
		locals: locals,
	}, true
}

func buildGroupedLeftJoin(
	plan correlatedAggPlan,
	derAlias string,
	joinIdx int,
	pos int,
) (sqlast.TableRef, *sqlast.PathExpr) {
	innerRef := plan.sub.From[0]
	innerRef.Join = sqlast.JoinNone
	innerRef.On = nil

	// Build derived SELECT inner.k0 AS __dec_k0, ..., AGG(col) AS __dec_v
	// FROM inner_tbl [WHERE local_preds] GROUP BY inner.k0, ...
	derCols := make([]sqlast.ResultColumn, len(plan.keys)+1)
	groupBy := make([]*sqlast.PathExpr, len(plan.keys))
	onKeys := make([]sqlast.JoinKeyCond, len(plan.keys))
	var onExpr *sqlast.Expr

	for i, k := range plan.keys {
		kAlias := fmt.Sprintf("__dec_k%d", i)
		innerPath := &sqlast.PathExpr{
			Source:   0,
			Segments: k.inner.Segments,
			Pos:      k.pos,
			Type:     k.inner.Type,
		}
		derCols[i] = sqlast.ResultColumn{
			Path:  innerPath,
			Alias: kAlias,
			Pos:   k.pos,
		}
		groupBy[i] = innerPath

		outerPath := &sqlast.PathExpr{
			Source:   0,
			Segments: k.outer.Segments,
			Pos:      k.pos,
			Type:     k.outer.Type,
		}
		rightPath := &sqlast.PathExpr{
			Source:   joinIdx,
			Segments: []sqlast.Segment{{Key: kAlias}},
			Pos:      k.pos,
			Type:     k.inner.Type,
		}
		onKeys[i] = sqlast.JoinKeyCond{
			Left:  outerPath,
			Right: rightPath,
			Pos:   k.pos,
		}
		eq := &sqlast.Expr{
			Kind:      sqlast.ExprCompare,
			Op:        sqlast.OpEq,
			Path:      outerPath,
			RightPath: rightPath,
			Column:    -1,
			Pos:       k.pos,
		}
		if onExpr == nil {
			onExpr = eq
		} else if onExpr.Kind == sqlast.ExprAnd {
			onExpr.Kids = append(onExpr.Kids, eq)
		} else {
			onExpr = &sqlast.Expr{
				Kind:   sqlast.ExprAnd,
				Kids:   []*sqlast.Expr{onExpr, eq},
				Column: -1,
				Pos:    k.pos,
			}
		}
	}

	derCols[len(plan.keys)] = sqlast.ResultColumn{
		Agg:   plan.agg,
		Path:  plan.aggCol,
		Alias: "__dec_v",
		Pos:   pos,
	}

	var derWhere *sqlast.Expr
	switch len(plan.locals) {
	case 0:
	case 1:
		derWhere = plan.locals[0]
	default:
		derWhere = &sqlast.Expr{
			Kind:   sqlast.ExprAnd,
			Kids:   plan.locals,
			Column: -1,
			Pos:    plan.sub.Where.Pos,
		}
	}

	derivedStmt := &sqlast.SelectStmt{
		Columns: derCols,
		From:    []sqlast.TableRef{innerRef},
		Where:   derWhere,
		GroupBy: groupBy,
	}
	tableRef := sqlast.TableRef{
		Kind:     sqlast.RelationDerived,
		Query:    derivedStmt,
		Alias:    derAlias,
		HasAlias: true,
		Join:     sqlast.JoinLeft,
		On: &sqlast.JoinCond{
			Left:  onKeys[0].Left,
			Right: onKeys[0].Right,
			Keys:  onKeys,
			Expr:  onExpr,
			Pos:   pos,
		},
	}
	valPath := &sqlast.PathExpr{
		Source:   joinIdx,
		Segments: []sqlast.Segment{{Key: "__dec_v"}},
		Pos:      pos,
		Type:     sqlast.AggregateType(plan.agg, pathSQLType(plan.aggCol)),
	}
	return tableRef, valPath
}
