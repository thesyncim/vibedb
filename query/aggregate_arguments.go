package query

import (
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// stageAggregateArguments plans an aggregate whose argument is an expression
// the way PostgreSQL does: an aggregation over a projection of its inputs.
//
// The input stage keeps the statement's own FROM and WHERE and every
// resolved path, so the argument expressions (subqueries included) evaluate
// in their authored scope. It projects each argument as one column and every
// other input path the grouped stage reads. The outer statement groups the
// staged rows, and its aggregates name the projected columns, so the existing
// grouped operators perform every reduction, FILTER, DISTINCT, ordered input
// and composition over a plain column.
//
// An argument under FILTER is projected as CASE WHEN filter THEN argument
// END. A row the filter rejects therefore never evaluates the argument, which
// is PostgreSQL's evaluation order, and the outer FILTER keeps the row out of
// the reduction. The caller's resolved tree is immutable.
type stagePathMapper struct {
	cols   *[]sqlast.ResultColumn
	prefix string
	paths  []*sqlast.PathExpr
	mapped []*sqlast.PathExpr
}

func stageColumnPath(name string, pos int, typ sqlast.SQLType) *sqlast.PathExpr {
	return &sqlast.PathExpr{Source: 0, Segments: []sqlast.Segment{{Key: name}}, Pos: pos, Type: typ}
}

func (m *stagePathMapper) mapPath(path *sqlast.PathExpr) *sqlast.PathExpr {
	if path == nil {
		return nil
	}
	for i, prior := range m.paths {
		if prior != nil && sameWindowPath(path, prior) {
			return m.mapped[i]
		}
	}
	name := m.prefix + strconv.Itoa(len(m.mapped))
	*m.cols = append(*m.cols, sqlast.ResultColumn{Path: path, Alias: name, Pos: path.Pos})
	out := stageColumnPath(name, path.Pos, path.Type)
	m.paths, m.mapped = append(m.paths, path), append(m.mapped, out)
	return out
}

func rewriteOrderTerms(terms []sqlast.OrderTerm, mapPath func(*sqlast.PathExpr) *sqlast.PathExpr, scalarFn func(*sqlast.ScalarExpr) (*sqlast.ScalarExpr, error)) error {
	for i := range terms {
		order := &terms[i]
		if order.Output != 0 {
			continue
		}
		order.Path = mapPath(order.Path)
		var err error
		if order.Scalar, err = scalarFn(order.Scalar); err != nil {
			return err
		}
	}
	return nil
}

func rewriteScalarSlice(src []*sqlast.ScalarExpr, scalarFn func(*sqlast.ScalarExpr) (*sqlast.ScalarExpr, error)) ([]*sqlast.ScalarExpr, error) {
	if len(src) == 0 {
		return nil, nil
	}
	dst := make([]*sqlast.ScalarExpr, len(src))
	for i, key := range src {
		var err error
		if dst[i], err = scalarFn(key); err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func rewritePredicateChildren(
	out *sqlast.Expr,
	expr *sqlast.Expr,
	scalarFn func(*sqlast.ScalarExpr) (*sqlast.ScalarExpr, error),
	predFn func(*sqlast.Expr) (*sqlast.Expr, error),
) error {
	var err error
	if out.ScalarLeft, err = scalarFn(expr.ScalarLeft); err != nil {
		return err
	}
	if out.ScalarRight, err = scalarFn(expr.ScalarRight); err != nil {
		return err
	}
	if len(expr.Kids) != 0 {
		out.Kids = make([]*sqlast.Expr, len(expr.Kids))
		for i, kid := range expr.Kids {
			if out.Kids[i], err = predFn(kid); err != nil {
				return err
			}
		}
	}
	return nil
}

func rewriteScalarTail(
	out *sqlast.ScalarExpr,
	expr *sqlast.ScalarExpr,
	scalarFn func(*sqlast.ScalarExpr) (*sqlast.ScalarExpr, error),
	predFn func(*sqlast.Expr) (*sqlast.Expr, error),
) error {
	var err error
	if out.Right, err = scalarFn(expr.Right); err != nil {
		return err
	}
	if out.Else, err = scalarFn(expr.Else); err != nil {
		return err
	}
	if len(expr.Whens) != 0 {
		out.Whens = append([]sqlast.ScalarWhen(nil), expr.Whens...)
		for i := range out.Whens {
			arm := &out.Whens[i]
			if arm.Predicate, err = predFn(arm.Predicate); err != nil {
				return err
			}
			if arm.Match, err = scalarFn(arm.Match); err != nil {
				return err
			}
			if arm.Result, err = scalarFn(arm.Result); err != nil {
				return err
			}
		}
	}
	return nil
}

func stageDerivedOuter(tree, input *sqlast.SelectStmt, alias string) sqlast.SelectStmt {
	outer := *tree
	outer.From = []sqlast.TableRef{{
		Kind: sqlast.RelationDerived, Query: input,
		Alias: alias, HasAlias: true,
	}}
	outer.Columns = append([]sqlast.ResultColumn(nil), tree.Columns...)
	outer.OrderBy = append([]sqlast.OrderTerm(nil), tree.OrderBy...)
	return outer
}

func canStageAggregate(tree *sqlast.SelectStmt) bool {
	return tree != nil && tree.Set == nil && !selectHasWindows(tree)
}

func stageAggregateArguments(
	text string,
	tree *sqlast.SelectStmt,
	correlation *lateralPrepareFrame,
) (*sqlast.SelectStmt, error) {
	if !canStageAggregate(tree) {
		return tree, nil
	}
	pos, staged := firstAggregateArgumentPos(tree)
	if !staged {
		return tree, nil
	}
	if tree.Correlation != nil || correlation != nil {
		return nil, sqlast.NewFeatureNotSupportedError(text, pos,
			"an aggregate over a computed argument in a correlated subquery requires a staged correlation frame")
	}
	input := *tree
	input.With, input.Columns, input.GroupBy, input.Having = nil, nil, nil, nil
	input.Windows, input.OrderBy, input.Limit, input.Offset = nil, nil, nil, nil
	input.Distinct, input.ParamBase, input.Extensions = false, 0, nil
	if tree.Extensions != nil {
		// Row-level clauses (AS OF, locked tables) stay with the rows they read;
		// grouped-only extensions move to the outer statement below.
		ext := *tree.Extensions
		ext.GroupByScalars, ext.DistinctOn = nil, nil
		input.Extensions = &ext
	}
	outer := stageDerivedOuter(tree, &input, "__aggregate_input")
	outer.Where = nil
	outer.GroupBy = append([]*sqlast.PathExpr(nil), tree.GroupBy...)

	var (
		args       []*sqlast.ScalarExpr
		mappedArgs []*sqlast.PathExpr
	)
	pm := stagePathMapper{cols: &input.Columns, prefix: "__value"}
	mapPath := pm.mapPath
	mapArgument := func(arg *sqlast.ScalarExpr) *sqlast.PathExpr {
		for i, prior := range args {
			if sqlast.SameScalarExpr(arg, prior) {
				return mappedArgs[i]
			}
		}
		name := "__argument" + strconv.Itoa(len(args))
		input.Columns = append(input.Columns, sqlast.ResultColumn{Scalar: arg, Alias: name, Pos: arg.Pos})
		// The staged column keeps its argument's static type, so the
		// outer aggregate resolves its result type, ordering and
		// undefined-function errors as over the expression itself.
		mapped := stageColumnPath(name, arg.Pos, sqlast.ScalarType(arg))
		args, mappedArgs = append(args, arg), append(mappedArgs, mapped)
		return mapped
	}

	var scalar func(*sqlast.ScalarExpr) (*sqlast.ScalarExpr, error)
	var predicate func(*sqlast.Expr) (*sqlast.Expr, error)
	predicate = func(expr *sqlast.Expr) (*sqlast.Expr, error) {
		if expr == nil {
			return nil, nil
		}
		if expr.Subquery != nil && selectTreeCorrelated(expr.Subquery) {
			return nil, sqlast.NewFeatureNotSupportedError(text, expr.Pos,
				"a correlated subquery over grouped rows cannot share a statement with an aggregate over a computed argument")
		}
		out := *expr
		out.Path, out.RightPath = mapPath(expr.Path), mapPath(expr.RightPath)
		if err := rewritePredicateChildren(&out, expr, scalar, predicate); err != nil {
			return nil, err
		}
		return &out, nil
	}
	scalar = func(expr *sqlast.ScalarExpr) (*sqlast.ScalarExpr, error) {
		if expr == nil {
			return nil, nil
		}
		if sub := expr.Subquery(); sub != nil && selectTreeCorrelated(sub) {
			return retargetCorrelatedScalarSubquery(text, expr, mapPath)
		}
		out := *expr
		if expr.Kind == sqlast.ScalarAggregate && expr.Left != nil {
			arg := expr.Left
			if filter := expr.Right.Predicate(); filter != nil {
				arg = &sqlast.ScalarExpr{
					Kind:  sqlast.ScalarCase,
					Whens: []sqlast.ScalarWhen{{Predicate: filter, Result: arg, Pos: filter.Pos}},
					Else:  &sqlast.ScalarExpr{Kind: sqlast.ScalarNull, Pos: arg.Pos},
					Pos:   arg.Pos,
				}
			}
			out.Left, out.Path = nil, mapArgument(arg)
		} else {
			out.Path = mapPath(expr.Path)
			var err error
			if out.Left, err = scalar(expr.Left); err != nil {
				return nil, err
			}
		}
		if err := rewriteScalarTail(&out, expr, scalar, predicate); err != nil {
			return nil, err
		}
		return &out, nil
	}

	// Preserve public headers before internal aliases replace paths.
	namer := Statement{tree: tree}
	for i := range outer.Columns {
		col := &outer.Columns[i]
		col.Alias = strings.Clone(namer.columnName(&tree.Columns[i]))
		col.Path = mapPath(col.Path)
		var err error
		if col.Scalar, err = scalar(col.Scalar); err != nil {
			return nil, err
		}
		if col.AggFilter, err = predicate(col.AggFilter); err != nil {
			return nil, err
		}
		if call := col.Scalar; call != nil && call.Kind == sqlast.ScalarAggregate {
			// A bare aggregate over a now-plain column is an ordinary
			// aggregate output; the grouped stage carries its FILTER,
			// DISTINCT, ordered input and separator natively.
			col.Scalar = nil
			col.Agg, col.Path = call.Agg, call.Path
			col.AggDistinct = call.TypedConstant
			col.AggFilter = call.Right.Predicate()
			col.AggSeparator = call.Value.Text
			col.AggOrder = decodeScalarAggOrderWhens(call.Whens) // mapped above
		} else if len(col.AggOrder) != 0 {
			col.AggOrder = append([]sqlast.WindowOrderTerm(nil), col.AggOrder...)
			for j := range col.AggOrder {
				term := &col.AggOrder[j]
				term.Path = mapPath(term.Path)
				if term.Scalar, err = scalar(term.Scalar); err != nil {
					return nil, err
				}
			}
		}
	}
	for i, path := range outer.GroupBy {
		outer.GroupBy[i] = mapPath(path)
	}
	if tree.Extensions != nil {
		ext := *tree.Extensions
		ext.AsOf, ext.LockTables = nil, nil
		var err error
		if ext.GroupByScalars, err = rewriteScalarSlice(tree.Extensions.GroupByScalars, scalar); err != nil {
			return nil, err
		}
		if ext.DistinctOn, err = rewriteScalarSlice(tree.Extensions.DistinctOn, scalar); err != nil {
			return nil, err
		}
		outer.Extensions = &ext
	}
	var err error
	if outer.Having, err = predicate(outer.Having); err != nil {
		return nil, err
	}
	if err := rewriteOrderTerms(outer.OrderBy, mapPath, scalar); err != nil {
		return nil, err
	}
	return &outer, nil
}

// firstAggregateArgumentPos reports the position of the first aggregate whose
// argument is an expression rather than a plain path.
func firstAggregateArgumentPos(tree *sqlast.SelectStmt) (int, bool) {
	if pos, ok := firstSelectScalarPos(tree, scalarAggregateArgumentPos); ok {
		return pos, true
	}
	return predicateAggregateArgumentPos(tree.Having)
}

func findScalarExprPos(expr *sqlast.ScalarExpr, match func(*sqlast.ScalarExpr) (int, bool, bool), skipSubquery, skipPredSubquery bool) (int, bool) {
	if expr == nil || (skipSubquery && expr.Kind == sqlast.ScalarSubquery) {
		return 0, false
	}
	if pos, ok, stop := match(expr); stop {
		return pos, ok
	}
	for _, kid := range [...]*sqlast.ScalarExpr{expr.Left, expr.Right, expr.Else} {
		if pos, ok := findScalarExprPos(kid, match, skipSubquery, skipPredSubquery); ok {
			return pos, true
		}
	}
	for i := range expr.Whens {
		arm := &expr.Whens[i]
		if pos, ok := findScalarExprPos(arm.Match, match, skipSubquery, skipPredSubquery); ok {
			return pos, true
		}
		if pos, ok := findScalarExprPos(arm.Result, match, skipSubquery, skipPredSubquery); ok {
			return pos, true
		}
		if arm.Predicate != nil && (!skipPredSubquery || arm.Predicate.Subquery == nil) {
			if pos, ok := findPredicateExprPos(arm.Predicate, match, skipSubquery, skipPredSubquery); ok {
				return pos, true
			}
		}
	}
	return 0, false
}

func findPredicateExprPos(expr *sqlast.Expr, match func(*sqlast.ScalarExpr) (int, bool, bool), skipSubquery, skipPredSubquery bool) (int, bool) {
	if expr == nil {
		return 0, false
	}
	if pos, ok := findScalarExprPos(expr.ScalarLeft, match, skipSubquery, skipPredSubquery); ok {
		return pos, true
	}
	if pos, ok := findScalarExprPos(expr.ScalarRight, match, skipSubquery, skipPredSubquery); ok {
		return pos, true
	}
	for _, kid := range expr.Kids {
		if pos, ok := findPredicateExprPos(kid, match, skipSubquery, skipPredSubquery); ok {
			return pos, true
		}
	}
	return 0, false
}

func matchAggWithArg(expr *sqlast.ScalarExpr) (int, bool, bool) {
	if expr.Kind == sqlast.ScalarAggregate && expr.Left != nil {
		return expr.Pos, true, true
	}
	return 0, false, false
}

func scalarAggregateArgumentPos(expr *sqlast.ScalarExpr) (int, bool) {
	return findScalarExprPos(expr, matchAggWithArg, false, true)
}

func predicateAggregateArgumentPos(expr *sqlast.Expr) (int, bool) {
	return findPredicateExprPos(expr, matchAggWithArg, false, true)
}

func selectTreeCorrelated(root *sqlast.SelectStmt) bool {
	correlated := false
	_ = sqlast.WalkSelectStatements(root, func(s *sqlast.SelectStmt) error {
		correlated = correlated || s.Correlation != nil
		return nil
	})
	return correlated
}
