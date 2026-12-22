package sql

import "slices"

// WalkSelectStatements visits every statement in a SELECT graph once, including
// CTE definitions, derived relations, set leaves, and predicate subqueries in
// scalar CASE expressions. Recursive CTE references cannot recurse indefinitely.
// The visitor sees parser-owned statements and must not mutate them.
func WalkSelectStatements(root *SelectStmt, visit func(*SelectStmt) error) error {
	if visit == nil {
		return nil
	}
	return walkSelect(root, visit, nil)
}

// WalkScalars visits every scalar expression node [WalkSelectStatements]
// reaches, parents first.
func WalkScalars(root *SelectStmt, visit func(*ScalarExpr) error) error {
	return walkSelect(root, nil, visit)
}

func walkSelect(root *SelectStmt, visit func(*SelectStmt) error, visitScalar func(*ScalarExpr) error) error {
	seen := make(map[*SelectStmt]bool)
	var statement func(*SelectStmt) error
	var set func(*SetExpr) error
	var predicate func(*Expr) error
	var scalar func(*ScalarExpr) error
	scalar = func(e *ScalarExpr) error {
		if e == nil {
			return nil
		}
		if visitScalar != nil {
			if err := visitScalar(e); err != nil {
				return err
			}
		}
		for _, child := range []*ScalarExpr{e.Left, e.Right, e.Else} {
			if err := scalar(child); err != nil {
				return err
			}
		}
		for _, arm := range e.Whens {
			if err := predicate(arm.Predicate); err != nil {
				return err
			}
			if err := scalar(arm.Match); err != nil {
				return err
			}
			if err := scalar(arm.Result); err != nil {
				return err
			}
		}
		return nil
	}
	predicate = func(e *Expr) error {
		if e == nil {
			return nil
		}
		if err := statement(e.Subquery); err != nil {
			return err
		}
		if err := scalar(e.ScalarLeft); err != nil {
			return err
		}
		if err := scalar(e.ScalarRight); err != nil {
			return err
		}
		for _, child := range e.Kids {
			if err := predicate(child); err != nil {
				return err
			}
		}
		return nil
	}
	set = func(e *SetExpr) error {
		if e == nil {
			return nil
		}
		if err := statement(e.Select); err != nil {
			return err
		}
		if err := statement(e.First); err != nil {
			return err
		}
		if e.Table != nil {
			if err := statement(e.Table.Ref.Query); err != nil {
				return err
			}
		}
		for _, child := range []*SetExpr{e.Left, e.Right, e.Child} {
			if err := set(child); err != nil {
				return err
			}
		}
		return nil
	}
	statement = func(s *SelectStmt) error {
		if s == nil || seen[s] {
			return nil
		}
		seen[s] = true
		if visit != nil {
			if err := visit(s); err != nil {
				return err
			}
		}
		if s.With != nil {
			for _, cte := range s.With.CTEs {
				if err := statement(cte.Query); err != nil {
					return err
				}
			}
		}
		if s.Set != nil {
			return set(s.Set.Root)
		}
		for _, ref := range s.From {
			if err := statement(ref.Query); err != nil {
				return err
			}
			if ref.On != nil {
				if err := predicate(ref.On.Expr); err != nil {
					return err
				}
			}
		}
		if err := predicate(s.Where); err != nil {
			return err
		}
		if err := predicate(s.Having); err != nil {
			return err
		}
		for _, column := range s.Columns {
			if err := scalar(column.Scalar); err != nil {
				return err
			}
		}
		for _, order := range s.OrderBy {
			if err := scalar(order.Scalar); err != nil {
				return err
			}
		}
		return nil
	}
	return statement(root)
}

// AnyTable reports whether visit answers true for a stored relation that the
// query, or any query inside it, reads. It allocates nothing.
func AnyTable(s *SelectStmt, visit func(*TableRef) bool) bool {
	w := blockWalk{table: visit}
	return w.query(s)
}

// AnyPath reports whether visit answers true for a path that s reads itself,
// or an expression of s holds a query. Column is the SELECT-list position a
// path belongs to, or -1. Paths that DISTINCT repeats as grouping keys and
// those in FROM are not visited.
func AnyPath(s *SelectStmt, visit func(column int, path *PathExpr) bool) bool {
	w := blockWalk{path: visit, column: -1}
	return w.block(s)
}

// blockWalk walks for AnyTable, which follows every query, or for AnyPath,
// which stays in one.
type blockWalk struct {
	table  func(*TableRef) bool
	path   func(int, *PathExpr) bool
	column int
}

func (w *blockWalk) query(s *SelectStmt) bool {
	if s == nil {
		return false
	}
	if w.table == nil {
		return true
	}
	if s.With != nil {
		for i := range s.With.CTEs {
			if w.query(s.With.CTEs[i].Query) {
				return true
			}
		}
	}
	if s.Set != nil {
		return w.set(s.Set.Root)
	}
	for i := range s.From {
		ref := &s.From[i]
		switch ref.Kind {
		case RelationTable:
			if w.table(ref) {
				return true
			}
		case RelationDerived:
			if w.query(ref.Query) {
				return true
			}
		case RelationFunction:
			if slices.ContainsFunc(ref.Function.Args, w.scalar) {
				return true
			}
		}
		if ref.On != nil && w.expr(ref.On.Expr) {
			return true
		}
	}
	return w.block(s)
}

func (w *blockWalk) set(e *SetExpr) bool {
	return e != nil && (w.query(e.Select) || w.set(e.Left) || w.set(e.Right) || w.set(e.Child))
}

// block walks the expressions of s outside FROM.
func (w *blockWalk) block(s *SelectStmt) bool {
	for i := range s.Columns {
		c := &s.Columns[i]
		w.column = i
		if w.read(c.Path) || w.expr(c.AggFilter) || w.scalar(c.Scalar) || w.order(c.AggOrder) ||
			c.Window != nil && (w.read(c.Window.Argument) || w.scalar(c.Window.ArgumentScalar) || w.window(&c.Window.Spec)) {
			return true
		}
	}
	w.column = -1
	if !s.DistinctGrouped && slices.ContainsFunc(s.GroupBy, w.read) {
		return true
	}
	for i := range s.Windows {
		if w.window(&s.Windows[i].Spec) {
			return true
		}
	}
	for i := range s.OrderBy {
		if w.read(s.OrderBy[i].Path) || w.scalar(s.OrderBy[i].Scalar) {
			return true
		}
	}
	return w.expr(s.Where) || w.expr(s.Having) ||
		slices.ContainsFunc(s.GroupByScalarExprs(), w.scalar) || slices.ContainsFunc(s.DistinctOnExprs(), w.scalar)
}

func (w *blockWalk) read(path *PathExpr) bool {
	return path != nil && w.path != nil && w.path(w.column, path)
}

func (w *blockWalk) window(spec *WindowSpec) bool {
	return slices.ContainsFunc(spec.PartitionBy, w.read) || slices.ContainsFunc(spec.PartitionScalars, w.scalar) ||
		w.order(spec.OrderBy)
}

func (w *blockWalk) order(terms []WindowOrderTerm) bool {
	for i := range terms {
		if w.read(terms[i].Path) || w.scalar(terms[i].Scalar) {
			return true
		}
	}
	return false
}

func (w *blockWalk) expr(e *Expr) bool {
	return e != nil && (w.read(e.Path) || w.read(e.RightPath) || w.scalar(e.ScalarLeft) || w.scalar(e.ScalarRight) ||
		w.query(e.Subquery) || slices.ContainsFunc(e.Kids, w.expr))
}

func (w *blockWalk) scalar(e *ScalarExpr) bool {
	if e == nil {
		return false
	}
	if w.read(e.Path) || w.scalar(e.Left) || w.scalar(e.Right) || w.scalar(e.Else) {
		return true
	}
	for i := range e.Whens {
		if w.expr(e.Whens[i].Predicate) || w.scalar(e.Whens[i].Match) || w.scalar(e.Whens[i].Result) {
			return true
		}
	}
	return false
}
