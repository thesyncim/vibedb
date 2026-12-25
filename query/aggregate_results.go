package query

import (
	"slices"
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// stageAggregateResults plans an expression over a DISTINCT, FILTER, ordered
// or other extended aggregate, such as COUNT(DISTINCT a) + 1 or
// STRING_AGG(s, ',') || '!', as PostgreSQL does: the aggregation produces
// each aggregate's value per group, and a projection over the groups
// evaluates the expressions.
//
// The grouped stage keeps the statement's FROM, WHERE, GROUP BY and, when
// it reads no such expression, HAVING. It outputs every aggregate the
// statement reads as a bare aggregate column, which the extended-aggregate
// operator computes natively, plus every grouping expression and column
// the expressions read outside an aggregate. The outer statement reads the
// staged rows: it evaluates the select list, a HAVING that needs the
// projection (as its WHERE), ORDER BY, DISTINCT and LIMIT, so each
// expression sees the same values in the same order it would over the
// groups themselves. The caller's resolved tree is immutable.
func stageAggregateResults(
	text string,
	tree *sqlast.SelectStmt,
	correlation *lateralPrepareFrame,
) (*sqlast.SelectStmt, error) {
	if tree == nil || tree.Set != nil || selectHasWindows(tree) {
		return tree, nil
	}
	pos, nested := firstNestedExtendedAggregatePos(tree)
	if !nested && hasExtendedAggregate(tree) {
		// The extended-aggregate operator outputs each aggregate as a
		// column of its own, so an expression over even a plain aggregate
		// in the same statement reads it from the staged groups.
		pos, nested = firstNestedAggregatePos(tree)
		if !nested {
			pos, nested = firstComputedResultPos(tree)
		}
	}
	if !nested {
		return tree, nil
	}
	if tree.Correlation != nil || correlation != nil {
		return nil, sqlast.NewFeatureNotSupportedError(text, pos,
			"an expression over a DISTINCT, FILTER or ordered aggregate in a correlated subquery requires a staged correlation frame")
	}
	_, moveHaving := predicateNestedAggregatePos(tree.Having)
	if !moveHaving && hasExtendedAggregate(tree) {
		_, moveHaving = predicateComputedPos(tree.Having)
	}

	groups := *tree
	groups.With, groups.Columns, groups.OrderBy = nil, nil, nil
	groups.Limit, groups.Offset, groups.Distinct, groups.ParamBase = nil, nil, false, 0
	if moveHaving {
		groups.Having = nil
	}
	if tree.Extensions != nil {
		ext := *tree.Extensions
		ext.DistinctOn = nil
		groups.Extensions = &ext
	}
	outer := *tree
	outer.Where, outer.GroupBy, outer.Having = nil, nil, nil
	outer.From = []sqlast.TableRef{{
		Kind: sqlast.RelationDerived, Query: &groups,
		Alias: "__aggregate_groups", HasAlias: true,
	}}
	outer.Columns = append([]sqlast.ResultColumn(nil), tree.Columns...)
	outer.OrderBy = append([]sqlast.OrderTerm(nil), tree.OrderBy...)
	outer.Extensions = nil
	groupKeys := tree.GroupByScalarExprs()

	var (
		staged []*sqlast.ScalarExpr
		paths  []*sqlast.PathExpr
		mapped []*sqlast.PathExpr
	)
	column := func(name string, pos int) *sqlast.PathExpr {
		return &sqlast.PathExpr{Source: 0, Segments: []sqlast.Segment{{Key: name}}, Pos: pos}
	}
	// stage outputs one grouped value, a bare aggregate or a grouping
	// expression, once however often the statement reads it.
	stage := func(expr *sqlast.ScalarExpr) *sqlast.PathExpr {
		for i, prior := range staged {
			if prior != nil && sqlast.SameScalarExpr(expr, prior) {
				return mapped[i]
			}
		}
		name := "__group" + strconv.Itoa(len(mapped))
		col := sqlast.ResultColumn{Scalar: expr, Alias: name, Pos: expr.Pos}
		if expr.Kind == sqlast.ScalarAggregate && expr.Left == nil {
			col.Scalar = nil
			col.Agg, col.Path = expr.Agg, expr.Path
			col.AggDistinct = expr.TypedConstant
			col.AggFilter = expr.Right.Predicate()
			col.AggSeparator = expr.Value.Text
			col.AggOrder = decodeScalarAggOrderWhens(expr.Whens)
		}
		groups.Columns = append(groups.Columns, col)
		out := column(name, expr.Pos)
		out.Type = sqlast.ScalarType(expr)
		staged, paths, mapped = append(staged, expr), append(paths, nil), append(mapped, out)
		return out
	}
	stagePath := func(path *sqlast.PathExpr) *sqlast.PathExpr {
		if path == nil {
			return nil
		}
		for i, prior := range paths {
			if prior != nil && sameWindowPath(path, prior) {
				return mapped[i]
			}
		}
		name := "__group" + strconv.Itoa(len(mapped))
		groups.Columns = append(groups.Columns, sqlast.ResultColumn{Path: path, Alias: name, Pos: path.Pos})
		out := column(name, path.Pos)
		out.Type = path.Type
		staged, paths, mapped = append(staged, nil), append(paths, path), append(mapped, out)
		return out
	}

	var scalar func(*sqlast.ScalarExpr) (*sqlast.ScalarExpr, error)
	var predicate func(*sqlast.Expr) (*sqlast.Expr, error)
	predicate = func(expr *sqlast.Expr) (*sqlast.Expr, error) {
		if expr == nil {
			return nil, nil
		}
		if expr.Subquery != nil && selectTreeCorrelated(expr.Subquery) {
			return nil, sqlast.NewFeatureNotSupportedError(text, expr.Pos,
				"a correlated subquery over grouped rows cannot share an expression with a DISTINCT, FILTER or ordered aggregate")
		}
		out := *expr
		if expr.Agg != sqlast.AggNone {
			// A HAVING leaf such as COUNT(DISTINCT a) > 1 compares the
			// staged aggregate.
			out.Agg, out.AggDistinct = sqlast.AggNone, false
			out.Path = stage(&sqlast.ScalarExpr{
				Kind: sqlast.ScalarAggregate, Agg: expr.Agg, Path: expr.Path,
				TypedConstant: expr.AggDistinct, Pos: expr.Pos,
			})
		} else {
			out.Path = stagePath(expr.Path)
		}
		out.RightPath = stagePath(expr.RightPath)
		var err error
		if out.ScalarLeft, err = scalar(expr.ScalarLeft); err != nil {
			return nil, err
		}
		if out.ScalarRight, err = scalar(expr.ScalarRight); err != nil {
			return nil, err
		}
		if len(expr.Kids) != 0 {
			out.Kids = make([]*sqlast.Expr, len(expr.Kids))
			for i, kid := range expr.Kids {
				if out.Kids[i], err = predicate(kid); err != nil {
					return nil, err
				}
			}
		}
		return &out, nil
	}
	scalar = func(expr *sqlast.ScalarExpr) (*sqlast.ScalarExpr, error) {
		if expr == nil {
			return nil, nil
		}
		if expr.Kind == sqlast.ScalarAggregate {
			return &sqlast.ScalarExpr{Kind: sqlast.ScalarPath, Path: stage(expr), Pos: expr.Pos}, nil
		}
		for _, key := range groupKeys {
			if sqlast.SameScalarExpr(expr, key) {
				return &sqlast.ScalarExpr{Kind: sqlast.ScalarPath, Path: stage(expr), Pos: expr.Pos}, nil
			}
		}
		if sub := expr.Subquery(); sub != nil {
			if !selectTreeCorrelated(sub) {
				return expr, nil
			}
			return retargetCorrelatedScalarSubquery(text, expr, stagePath)
		}
		out := *expr
		out.Path = stagePath(expr.Path)
		var err error
		if out.Left, err = scalar(expr.Left); err != nil {
			return nil, err
		}
		if out.Right, err = scalar(expr.Right); err != nil {
			return nil, err
		}
		if out.Else, err = scalar(expr.Else); err != nil {
			return nil, err
		}
		if len(expr.Whens) != 0 {
			out.Whens = append([]sqlast.ScalarWhen(nil), expr.Whens...)
			for i := range out.Whens {
				arm := &out.Whens[i]
				if arm.Predicate, err = predicate(arm.Predicate); err != nil {
					return nil, err
				}
				if arm.Match, err = scalar(arm.Match); err != nil {
					return nil, err
				}
				if arm.Result, err = scalar(arm.Result); err != nil {
					return nil, err
				}
			}
		}
		return &out, nil
	}

	// Preserve public headers before internal aliases replace the columns.
	namer := Statement{tree: tree}
	for i := range outer.Columns {
		col := &outer.Columns[i]
		authored := &tree.Columns[i]
		*col = sqlast.ResultColumn{Alias: strings.Clone(namer.columnName(authored)), Pos: authored.Pos}
		var err error
		switch {
		case authored.Agg != sqlast.AggNone:
			// A whole-column aggregate is already in the grouped stage's
			// form; it moves there unchanged.
			name := "__group" + strconv.Itoa(len(mapped))
			moved := *authored
			moved.Alias = name
			groups.Columns = append(groups.Columns, moved)
			call := &sqlast.ScalarExpr{
				Kind: sqlast.ScalarAggregate, Agg: authored.Agg, Path: authored.Path,
				TypedConstant: authored.AggDistinct, Pos: authored.Pos,
			}
			col.Path = column(name, authored.Pos)
			col.Path.Type = sqlast.ScalarType(call)
			if authored.AggFilter != nil || authored.AggSeparator != "" || len(authored.AggOrder) != 0 {
				// The call does not spell the column's whole aggregate, so
				// no other reference may share it.
				call = nil
			}
			staged, paths, mapped = append(staged, call), append(paths, nil), append(mapped, col.Path)
		case authored.Scalar != nil:
			if col.Scalar, err = scalar(authored.Scalar); err != nil {
				return nil, err
			}
		default:
			col.Path = stagePath(authored.Path)
		}
	}
	if moveHaving {
		var err error
		if outer.Where, err = predicate(tree.Having); err != nil {
			return nil, err
		}
	}
	for i := range outer.OrderBy {
		order := &outer.OrderBy[i]
		if order.Output != 0 {
			continue
		}
		order.Path = stagePath(order.Path)
		var err error
		if order.Scalar, err = scalar(order.Scalar); err != nil {
			return nil, err
		}
	}
	if tree.Extensions != nil && len(tree.Extensions.DistinctOn) != 0 {
		ext := sqlast.SelectExtensions{DistinctOn: make([]*sqlast.ScalarExpr, len(tree.Extensions.DistinctOn))}
		for i, key := range tree.Extensions.DistinctOn {
			var err error
			if ext.DistinctOn[i], err = scalar(key); err != nil {
				return nil, err
			}
		}
		outer.Extensions = &ext
	}
	return &outer, nil
}

// firstNestedExtendedAggregatePos reports the position of the first extended
// aggregate the statement reads inside an expression rather than as a whole
// output column.
func firstNestedExtendedAggregatePos(tree *sqlast.SelectStmt) (int, bool) {
	for i := range tree.Columns {
		expr := tree.Columns[i].Scalar
		if expr == nil {
			continue
		}
		if _, _, whole := unwrapScalarExtendedAgg(expr); whole {
			continue
		}
		if pos, ok := scalarExtendedAggregatePos(expr); ok {
			return pos, true
		}
	}
	for i := range tree.OrderBy {
		if pos, ok := scalarExtendedAggregatePos(nestedOrderScalar(tree.OrderBy[i].Scalar)); ok {
			return pos, true
		}
	}
	if pos, ok := predicateExtendedAggregatePos(tree.Having); ok {
		return pos, true
	}
	return 0, false
}

// firstNestedAggregatePos reports the position of the first aggregate of
// any kind the statement reads inside an expression.
func firstNestedAggregatePos(tree *sqlast.SelectStmt) (int, bool) {
	for i := range tree.Columns {
		expr := tree.Columns[i].Scalar
		if expr == nil || expr.Kind == sqlast.ScalarAggregate {
			continue
		}
		if _, _, whole := unwrapScalarExtendedAgg(expr); whole {
			continue
		}
		if pos, ok := scalarAggregatePos(expr); ok {
			return pos, true
		}
	}
	for i := range tree.OrderBy {
		if pos, ok := scalarAggregatePos(nestedOrderScalar(tree.OrderBy[i].Scalar)); ok {
			return pos, true
		}
	}
	return predicateNestedAggregatePos(tree.Having)
}

// firstComputedResultPos reports the position of the first output column that
// computes a value from the groups rather than being a grouping expression or
// a whole aggregate. A constant is one.
func firstComputedResultPos(tree *sqlast.SelectStmt) (int, bool) {
	groupKeys := tree.GroupByScalarExprs()
	computed := func(expr *sqlast.ScalarExpr) bool {
		if expr == nil || expr.Kind == sqlast.ScalarAggregate {
			return false
		}
		if _, _, whole := unwrapScalarExtendedAgg(expr); whole {
			return false
		}
		return !slices.ContainsFunc(groupKeys, func(key *sqlast.ScalarExpr) bool {
			return sqlast.SameScalarExpr(expr, key)
		})
	}
	for i := range tree.Columns {
		if expr := tree.Columns[i].Scalar; computed(expr) {
			return expr.Pos, true
		}
	}
	for i := range tree.OrderBy {
		if expr := tree.OrderBy[i].Scalar; computed(expr) {
			return expr.Pos, true
		}
	}
	return predicateComputedPos(tree.Having)
}

// predicateComputedPos reports the position of the first computed value a
// HAVING compares, which its native evaluation over groups does not read.
func predicateComputedPos(expr *sqlast.Expr) (int, bool) {
	if expr == nil {
		return 0, false
	}
	for _, side := range [...]*sqlast.ScalarExpr{expr.ScalarLeft, expr.ScalarRight} {
		if side != nil {
			return side.Pos, true
		}
	}
	for _, kid := range expr.Kids {
		if pos, ok := predicateComputedPos(kid); ok {
			return pos, true
		}
	}
	return 0, false
}

// nestedOrderScalar is a computed ORDER BY key that is more than one
// aggregate call, which the grouped stages sort by natively; nil otherwise.
func nestedOrderScalar(expr *sqlast.ScalarExpr) *sqlast.ScalarExpr {
	if expr == nil || expr.Kind == sqlast.ScalarAggregate {
		return nil
	}
	if _, _, whole := unwrapScalarExtendedAgg(expr); whole {
		return nil
	}
	return expr
}

// predicateNestedAggregatePos reports the position of the first aggregate a
// predicate reads inside a computed value rather than as a HAVING leaf.
func predicateNestedAggregatePos(expr *sqlast.Expr) (int, bool) {
	if expr == nil {
		return 0, false
	}
	if pos, ok := scalarAggregatePos(expr.ScalarLeft); ok {
		return pos, true
	}
	if pos, ok := scalarAggregatePos(expr.ScalarRight); ok {
		return pos, true
	}
	for _, kid := range expr.Kids {
		if pos, ok := predicateNestedAggregatePos(kid); ok {
			return pos, true
		}
	}
	return 0, false
}

func scalarAggregatePos(expr *sqlast.ScalarExpr) (int, bool) {
	if expr == nil || expr.Kind == sqlast.ScalarSubquery {
		return 0, false
	}
	if expr.Kind == sqlast.ScalarAggregate {
		return expr.Pos, true
	}
	for _, kid := range [...]*sqlast.ScalarExpr{expr.Left, expr.Right, expr.Else} {
		if pos, ok := scalarAggregatePos(kid); ok {
			return pos, true
		}
	}
	for i := range expr.Whens {
		arm := &expr.Whens[i]
		if pos, ok := scalarAggregatePos(arm.Match); ok {
			return pos, true
		}
		if pos, ok := scalarAggregatePos(arm.Result); ok {
			return pos, true
		}
		if pos, ok := predicateNestedAggregatePos(arm.Predicate); ok {
			return pos, true
		}
	}
	return 0, false
}

func scalarExtendedAggregatePos(expr *sqlast.ScalarExpr) (int, bool) {
	if expr == nil || expr.Kind == sqlast.ScalarSubquery {
		return 0, false
	}
	if expr.Kind == sqlast.ScalarAggregate {
		return expr.Pos, scalarAggregateExtended(expr)
	}
	for _, kid := range [...]*sqlast.ScalarExpr{expr.Left, expr.Right, expr.Else} {
		if pos, ok := scalarExtendedAggregatePos(kid); ok {
			return pos, true
		}
	}
	for i := range expr.Whens {
		arm := &expr.Whens[i]
		if pos, ok := scalarExtendedAggregatePos(arm.Match); ok {
			return pos, true
		}
		if pos, ok := scalarExtendedAggregatePos(arm.Result); ok {
			return pos, true
		}
		if pos, ok := predicateExtendedAggregatePos(arm.Predicate); ok {
			return pos, true
		}
	}
	return 0, false
}

func predicateExtendedAggregatePos(expr *sqlast.Expr) (int, bool) {
	if expr == nil {
		return 0, false
	}
	if pos, ok := scalarExtendedAggregatePos(expr.ScalarLeft); ok {
		return pos, true
	}
	if pos, ok := scalarExtendedAggregatePos(expr.ScalarRight); ok {
		return pos, true
	}
	for _, kid := range expr.Kids {
		if pos, ok := predicateExtendedAggregatePos(kid); ok {
			return pos, true
		}
	}
	return 0, false
}

// retargetCorrelatedScalarSubquery returns a correlated scalar or EXISTS
// value subquery whose outer references read a staged relation: each
// reference to the statement being staged reads the column mapPath gives
// the path. A value subquery passes its outer values as arguments, so only
// the binding (where the enclosing statement reads each value) changes; the
// references inside keep their binding slots. A deeper subquery that reads
// the staged statement two or more levels up is refused.
func retargetCorrelatedScalarSubquery(
	text string,
	expr *sqlast.ScalarExpr,
	mapPath func(*sqlast.PathExpr) *sqlast.PathExpr,
) (*sqlast.ScalarExpr, error) {
	sub := expr.Subquery()
	var deep *sqlast.CorrelationBinding
	_ = sqlast.WalkSelectStatements(sub, func(s *sqlast.SelectStmt) error {
		if s == sub || s.Correlation == nil {
			return nil
		}
		for i := range s.Correlation.Bindings {
			if s.Correlation.Bindings[i].Depth > 1 && deep == nil {
				deep = &s.Correlation.Bindings[i]
			}
		}
		return nil
	})
	if deep != nil {
		return nil, sqlast.NewFeatureNotSupportedError(text, deep.Pos,
			"a subquery two levels inside a grouped statement cannot read its rows when an aggregate needs a staged input")
	}
	retargeted := *sub
	if sub.Correlation != nil {
		spec := *sub.Correlation
		spec.Bindings = append([]sqlast.CorrelationBinding(nil), sub.Correlation.Bindings...)
		for i := range spec.Bindings {
			binding := &spec.Bindings[i]
			if binding.Depth != 1 {
				continue
			}
			staged := mapPath(&sqlast.PathExpr{Source: binding.Source, Segments: binding.Segments, Pos: binding.Pos})
			binding.Source, binding.Segments = staged.Source, staged.Segments
		}
		retargeted.Correlation = &spec
	}
	predicate := *expr.Whens[0].Predicate
	predicate.Subquery = &retargeted
	out := *expr
	out.Whens = append([]sqlast.ScalarWhen(nil), expr.Whens...)
	out.Whens[0].Predicate = &predicate
	return &out, nil
}
