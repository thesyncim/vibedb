package sql

import "slices"

// WalkSelectStatements visits every statement in a SELECT graph once, including
// CTE definitions, derived relations, set leaves, and subqueries in any
// expression. Recursive CTE references cannot recurse indefinitely.
// The visitor sees parser-owned statements and must not mutate them.
func WalkSelectStatements(root *SelectStmt, visit func(*SelectStmt) error) error {
	w := selectWalk{visit: visit}
	return w.query(root)
}

// WalkScalars visits every scalar expression node [WalkSelectStatements]
// reaches, parents first.
func WalkScalars(root *SelectStmt, visit func(*ScalarExpr) error) error {
	w := selectWalk{scalars: visit}
	return w.query(root)
}

// EachSubquery visits the subqueries in the expressions that [EachExpr] visits
// in s, but not the queries inside those subqueries.
func EachSubquery(s *SelectStmt, visit func(*SelectStmt) error) error {
	w := selectWalk{visit: visit, shallow: true}
	return EachExpr(s, w.scalar, w.predicate)
}

// WalkStatementSelects visits, once each, every SELECT that tree holds: its
// own query, the SELECTs that stand for its WHERE and RETURNING clauses, and
// the subqueries of its expressions. A query that tree keeps as text only,
// as a data-modifying CTE does, is not visited.
func WalkStatementSelects(tree *Statement, visit func(*SelectStmt) error) error {
	w := selectWalk{visit: visit}
	return w.statement(tree)
}

type selectWalk struct {
	visit   func(*SelectStmt) error
	scalars func(*ScalarExpr) error
	shallow bool // stop at each query
	first   *SelectStmt
	seen    map[*SelectStmt]bool
}

func (w *selectWalk) statement(tree *Statement) error {
	if tree == nil {
		return nil
	}
	if err := w.query(tree.Select); err != nil {
		return err
	}
	if s := tree.Insert; s != nil {
		if err := w.query(s.Source); err != nil {
			return err
		}
		for i := range s.Rows {
			if err := w.list(s.Rows[i].Exprs); err != nil {
				return err
			}
		}
		if up := s.OnConflictUpdate; up != nil {
			if err := w.assignments(up.Assignments); err != nil {
				return err
			}
			if err := w.predicate(up.Where); err != nil {
				return err
			}
		}
		if err := w.query(s.Returning); err != nil {
			return err
		}
	}
	if s := tree.Update; s != nil {
		if err := w.assignments(s.Assignments); err != nil {
			return err
		}
		if err := w.query(s.Filter); err != nil {
			return err
		}
		if err := w.orderBy(s.OrderBy); err != nil {
			return err
		}
		if err := w.query(s.Returning); err != nil {
			return err
		}
	}
	if s := tree.Delete; s != nil {
		if err := w.query(s.Filter); err != nil {
			return err
		}
		if err := w.orderBy(s.OrderBy); err != nil {
			return err
		}
		if err := w.query(s.Returning); err != nil {
			return err
		}
	}
	if s := tree.Merge; s != nil {
		if err := w.query(s.SourceQuery); err != nil {
			return err
		}
		if err := w.predicate(s.OnCond); err != nil {
			return err
		}
		for i := range s.Clauses {
			clause := &s.Clauses[i]
			if err := w.predicate(clause.Condition); err != nil {
				return err
			}
			for j := range clause.Assignments {
				if err := w.scalar(clause.Assignments[j].Expr); err != nil {
					return err
				}
			}
			if err := w.list(clause.ValueExprs); err != nil {
				return err
			}
		}
		if err := w.query(s.Returning); err != nil {
			return err
		}
	}
	if s := tree.CreateTable; s != nil {
		if err := w.query(s.AsQuery); err != nil {
			return err
		}
		for i := range s.Columns {
			if err := w.columnDef(&s.Columns[i]); err != nil {
				return err
			}
		}
		for _, check := range s.CheckConstraints {
			if err := w.predicate(check); err != nil {
				return err
			}
		}
		for i := range s.Excludes {
			if err := w.predicate(s.Excludes[i].Where); err != nil {
				return err
			}
		}
	}
	if s := tree.AlterTable; s != nil {
		if err := w.alterTable(&s.Column, s.Exclude, s.UsingExpr); err != nil {
			return err
		}
		for i := range s.Actions {
			op := &s.Actions[i]
			if err := w.alterTable(&op.Column, op.Exclude, op.UsingExpr); err != nil {
				return err
			}
		}
	}
	if s := tree.CreateIndex; s != nil {
		if err := w.predicate(s.Where); err != nil {
			return err
		}
	}
	if s := tree.CreatePropertyGraph; s != nil {
		for i := range s.VertexTables {
			if err := w.predicate(s.VertexTables[i].Where); err != nil {
				return err
			}
		}
		for i := range s.EdgeTables {
			if err := w.predicate(s.EdgeTables[i].Where); err != nil {
				return err
			}
		}
	}
	if s := tree.CreateView; s != nil {
		return w.query(s.Query)
	}
	return nil
}

func (w *selectWalk) alterTable(column *ColumnDef, exclude *ExcludeConstraintDef, using *ScalarExpr) error {
	if err := w.columnDef(column); err != nil {
		return err
	}
	if exclude != nil {
		if err := w.predicate(exclude.Where); err != nil {
			return err
		}
	}
	return w.scalar(using)
}

func (w *selectWalk) columnDef(c *ColumnDef) error {
	if err := w.predicate(c.CheckExpr); err != nil {
		return err
	}
	if err := w.scalar(c.DefaultExpr); err != nil {
		return err
	}
	return w.scalar(c.GeneratedExpr)
}

func (w *selectWalk) query(s *SelectStmt) error {
	if s == nil || s == w.first || w.seen[s] {
		return nil
	}
	// A single SELECT needs no visited map.
	if w.first == nil {
		w.first = s
	} else {
		if w.seen == nil {
			w.seen = make(map[*SelectStmt]bool)
		}
		w.seen[s] = true
	}
	if w.visit != nil {
		if err := w.visit(s); err != nil || w.shallow {
			return err
		}
	}
	if s.With != nil {
		for i := range s.With.CTEs {
			cte := &s.With.CTEs[i]
			for _, q := range [...]*SelectStmt{cte.Query, cte.Recursive.Anchor, cte.Recursive.Term} {
				if err := w.query(q); err != nil {
					return err
				}
			}
		}
	}
	if s.Set != nil {
		return w.set(s.Set.Root)
	}
	for i := range s.From {
		if err := w.query(s.From[i].Query); err != nil {
			return err
		}
	}
	return EachExpr(s, w.scalar, w.predicate)
}

func (w *selectWalk) set(e *SetExpr) error {
	if e == nil {
		return nil
	}
	if err := w.query(e.Select); err != nil {
		return err
	}
	if err := w.query(e.First); err != nil {
		return err
	}
	for _, child := range [...]*SetExpr{e.Left, e.Right, e.Child} {
		if err := w.set(child); err != nil {
			return err
		}
	}
	return nil
}

func (w *selectWalk) predicate(e *Expr) error {
	if e == nil {
		return nil
	}
	if err := w.query(e.Subquery); err != nil {
		return err
	}
	if err := w.scalar(e.ScalarLeft); err != nil {
		return err
	}
	if err := w.scalar(e.ScalarRight); err != nil {
		return err
	}
	for _, child := range e.Kids {
		if err := w.predicate(child); err != nil {
			return err
		}
	}
	return nil
}

func (w *selectWalk) scalar(e *ScalarExpr) error {
	if e == nil {
		return nil
	}
	if w.scalars != nil {
		if err := w.scalars(e); err != nil {
			return err
		}
	}
	for _, child := range [...]*ScalarExpr{e.Left, e.Right, e.Else} {
		if err := w.scalar(child); err != nil {
			return err
		}
	}
	for i := range e.Whens {
		arm := &e.Whens[i]
		if err := w.predicate(arm.Predicate); err != nil {
			return err
		}
		if err := w.scalar(arm.Match); err != nil {
			return err
		}
		if err := w.scalar(arm.Result); err != nil {
			return err
		}
	}
	return nil
}

func (w *selectWalk) list(exprs []*ScalarExpr) error {
	for _, e := range exprs {
		if err := w.scalar(e); err != nil {
			return err
		}
	}
	return nil
}

func (w *selectWalk) assignments(set []UpdateAssignment) error {
	for i := range set {
		if err := w.scalar(set[i].Expr); err != nil {
			return err
		}
	}
	return nil
}

func (w *selectWalk) orderBy(terms []OrderTerm) error {
	for i := range terms {
		if err := w.scalar(terms[i].Scalar); err != nil {
			return err
		}
	}
	return nil
}

// EachExpr visits the expressions that stand directly in s, in no particular
// order: function arguments and join conditions of FROM, every part of the
// SELECT list including FILTER, aggregate ORDER BY and window definitions,
// WHERE, HAVING and the keys of WINDOW, DISTINCT ON, GROUP BY and ORDER BY.
// It enters neither the expressions themselves nor the queries of WITH, FROM
// and set operations. A pass over the expressions of a SELECT must use it, so
// that a clause added to the syntax reaches every pass.
func EachExpr(s *SelectStmt, scalar func(*ScalarExpr) error, predicate func(*Expr) error) error {
	list := func(exprs []*ScalarExpr) error {
		for _, e := range exprs {
			if e == nil {
				continue
			}
			if err := scalar(e); err != nil {
				return err
			}
		}
		return nil
	}
	one := func(e *ScalarExpr) error {
		if e == nil {
			return nil
		}
		return scalar(e)
	}
	condition := func(e *Expr) error {
		if e == nil {
			return nil
		}
		return predicate(e)
	}
	order := func(terms []WindowOrderTerm) error {
		for i := range terms {
			if err := one(terms[i].Scalar); err != nil {
				return err
			}
		}
		return nil
	}
	window := func(spec *WindowSpec) error {
		if err := list(spec.PartitionScalars); err != nil {
			return err
		}
		return order(spec.OrderBy)
	}
	for i := range s.From {
		if fn := s.From[i].Function; fn != nil {
			if err := list(fn.Args); err != nil {
				return err
			}
		}
		if on := s.From[i].On; on != nil {
			if err := condition(on.Expr); err != nil {
				return err
			}
		}
	}
	for i := range s.Columns {
		column := &s.Columns[i]
		if err := one(column.Scalar); err != nil {
			return err
		}
		if err := condition(column.AggFilter); err != nil {
			return err
		}
		if err := order(column.AggOrder); err != nil {
			return err
		}
		if column.Window != nil {
			if err := one(column.Window.ArgumentScalar); err != nil {
				return err
			}
			if err := window(&column.Window.Spec); err != nil {
				return err
			}
		}
	}
	for i := range s.Windows {
		if err := window(&s.Windows[i].Spec); err != nil {
			return err
		}
	}
	if err := condition(s.Where); err != nil {
		return err
	}
	if err := condition(s.Having); err != nil {
		return err
	}
	if err := list(s.DistinctOnExprs()); err != nil {
		return err
	}
	if err := list(s.GroupByScalarExprs()); err != nil {
		return err
	}
	for i := range s.OrderBy {
		if err := one(s.OrderBy[i].Scalar); err != nil {
			return err
		}
	}
	return nil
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
