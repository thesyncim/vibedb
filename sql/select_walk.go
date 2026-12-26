package sql

import (
	"fmt"
	"slices"
)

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

func declaresType(t SQLType) bool { return t.IsInteger() || t == SQLTypeText }

// declareParams gives the parameters of tree's expressions that the client
// declared as integers or text their type, which makes the type of an expression over
// them that of the same expression over literals.
func declareParams(tree *Statement, params []SQLType) error {
	if !slices.ContainsFunc(params, declaresType) {
		return nil
	}
	w := selectWalk{params: params}
	return w.statement(tree)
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
//
// It fails on a kind of relation or expression it does not know, because that
// one may hold a query where the walk does not look.
func WalkStatementSelects(tree *Statement, visit func(*SelectStmt) error) error {
	w := selectWalk{visit: visit, strict: true}
	return w.statement(tree)
}

// The last kinds the walks in this file know. A kind added after one of them
// needs a look at what it holds, and where, before the constant moves.
const (
	lastWalkedExpr     = ExprScalarTruth
	lastWalkedScalar   = ScalarSubquery
	lastWalkedRelation = RelationFunction
)

func unknownKindError(what string, kind uint8) error {
	return fmt.Errorf("vibedb/sql: unknown %s kind %d", what, kind)
}

type seenSelects struct {
	first  *SelectStmt
	inline [8]*SelectStmt
	n      uint8
	m      map[*SelectStmt]bool
}

func (v *seenSelects) mark(s *SelectStmt) bool {
	if s == v.first {
		return false
	}
	if v.first == nil {
		v.first = s
		return true
	}
	if v.m != nil {
		if v.m[s] {
			return false
		}
		v.m[s] = true
		return true
	}
	for i := uint8(0); i < v.n; i++ {
		if v.inline[i] == s {
			return false
		}
	}
	if int(v.n) < len(v.inline) {
		v.inline[v.n] = s
		v.n++
		return true
	}
	v.m = make(map[*SelectStmt]bool, len(v.inline)*2)
	for i := uint8(0); i < v.n; i++ {
		v.m[v.inline[i]] = true
	}
	v.m[s] = true
	return true
}

type inlineMap[K comparable, V any] struct {
	inline [8]struct {
		key K
		val V
	}
	n uint8
	m map[K]V
}

func (im *inlineMap[K, V]) get(key K) (V, bool) {
	if im.m != nil {
		v, ok := im.m[key]
		return v, ok
	}
	for i := uint8(0); i < im.n; i++ {
		if im.inline[i].key == key {
			return im.inline[i].val, true
		}
	}
	var zero V
	return zero, false
}

func (im *inlineMap[K, V]) set(key K, val V) {
	if im.m != nil {
		im.m[key] = val
		return
	}
	for i := uint8(0); i < im.n; i++ {
		if im.inline[i].key == key {
			im.inline[i].val = val
			return
		}
	}
	if int(im.n) < len(im.inline) {
		im.inline[im.n].key = key
		im.inline[im.n].val = val
		im.n++
		return
	}
	im.m = make(map[K]V, len(im.inline)*2)
	for i := uint8(0); i < im.n; i++ {
		im.m[im.inline[i].key] = im.inline[i].val
	}
	im.m[key] = val
}

type selectWalk struct {
	visit   func(*SelectStmt) error
	scalars func(*ScalarExpr) error
	shallow bool      // stop at each query
	strict  bool      // fail on an unknown kind
	params  []SQLType // gives parameters their type
	base    int       // the first parameter of the query
	seen    seenSelects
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
	if s == nil || !w.seen.mark(s) {
		return nil
	}
	w.base += s.ParamBase
	defer func() { w.base -= s.ParamBase }()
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
		if kind := s.From[i].Kind; w.strict && kind > lastWalkedRelation {
			return unknownKindError("relation", uint8(kind))
		}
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
	if w.strict && e.Kind > lastWalkedExpr {
		return unknownKindError("condition", uint8(e.Kind))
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
	if w.strict && e.Kind > lastWalkedScalar {
		return unknownKindError("expression", uint8(e.Kind))
	}
	if w.scalars != nil {
		if err := w.scalars(e); err != nil {
			return err
		}
	}
	if e.Kind == ScalarLiteral && e.Value.Kind == OperandParam {
		if slot := w.base + e.Value.Ordinal; slot < len(w.params) && declaresType(w.params[slot]) {
			e.Value.Type = w.params[slot]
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

// ReadsTarget reports whether an INSERT, UPDATE, DELETE or MERGE reads a
// column of the table it writes. As in PostgreSQL, that takes the SELECT
// privilege besides the one to write: a condition, an assigned expression, a
// RETURNING column and the key ON CONFLICT names can each tell what a row
// holds. A reference that cannot be told apart from one to the target counts.
func ReadsTarget(tree *Statement) bool {
	w := blockWalk{column: -1, path: inTarget, nested: nestedReadsTarget}
	return w.statement(tree)
}

func inTarget(_ int, p *PathExpr) bool { return p.Source <= 0 }

// inPostimage tells the new row, slot 0 of [postimage, source1, ...], from the
// joined columns that follow it. See [UpdateStmt.ReturningSources].
func inPostimage(_ int, p *PathExpr) bool {
	return len(p.Segments) == 0 || !p.Segments[0].IsIndex || p.Segments[0].Index == 0
}

func (w *blockWalk) statement(tree *Statement) bool {
	switch {
	case tree == nil:
		return false
	case tree.Insert != nil:
		s := tree.Insert
		return s.OnConflictUpdate != nil || s.ConflictTarget != nil || len(s.ConflictTargets) != 0 ||
			w.clause(s.Returning)
	case tree.Update != nil:
		s := tree.Update
		for i := range s.Assignments {
			if w.scalar(s.Assignments[i].Expr) {
				return true
			}
		}
		if w.clause(s.Filter) || w.sortKeys(s.OrderBy) {
			return true
		}
		if len(s.ReturningSources) != 0 {
			w.path = inPostimage
		}
		return w.clause(s.Returning)
	case tree.Delete != nil:
		s := tree.Delete
		return w.clause(s.Filter) || w.sortKeys(s.OrderBy) || w.clause(s.Returning)
	case tree.Merge != nil:
		// MERGE binds its columns when it runs. Until then a path keeps the
		// qualifier it was written with, and a query inside an expression does
		// not say which of its paths are outer ones: it counts.
		source := tree.Merge.SourceAlias
		if source == "" {
			source = tree.Merge.SourceTable
		}
		w.nested = nil
		w.path = func(_ int, p *PathExpr) bool { return len(p.Segments) < 2 || p.Segments[0].Key != source }
		return w.merge(tree.Merge)
	}
	return false
}

func (w *blockWalk) merge(s *MergeStmt) bool {
	if w.expr(s.OnCond) || w.clause(s.Returning) {
		return true
	}
	for i := range s.Clauses {
		c := &s.Clauses[i]
		// WHEN NOT MATCHED sees only the source row.
		if !c.Matched {
			continue
		}
		if w.expr(c.Condition) {
			return true
		}
		for j := range c.Assignments {
			if w.scalar(c.Assignments[j].Expr) {
				return true
			}
		}
	}
	return false
}

// clause walks a SELECT that stands for a clause of the statement. The target
// is the first relation of its FROM.
func (w *blockWalk) clause(s *SelectStmt) bool {
	if s == nil {
		return false
	}
	for i := range s.From {
		ref := &s.From[i]
		if ref.Kind > lastWalkedRelation || ref.Lateral != nil && (bindsFirst(ref.Lateral) || w.query(ref.Query)) ||
			ref.Function != nil && slices.ContainsFunc(ref.Function.Args, w.scalar) ||
			ref.On != nil && (ref.On.Expr == nil || w.expr(ref.On.Expr)) {
			return true
		}
	}
	return w.block(s)
}

// bindsFirst reports a reference from a nested query to the first relation of
// a query around it. Which query that is does not matter: a reference to the
// target must not be missed, and a nested query's own first relation is rarely
// referred to from deeper still.
func bindsFirst(c *CorrelationSpec) bool {
	return c != nil && slices.ContainsFunc(c.Bindings, func(b CorrelationBinding) bool { return b.Source <= 0 })
}

// nestedReadsTarget reports whether s, a query inside an expression, may refer
// to the target of the statement around it.
func nestedReadsTarget(s *SelectStmt) bool {
	found := false
	err := WalkSelectStatements(s, func(q *SelectStmt) error {
		found = found || bindsFirst(q.Correlation)
		for i := range q.From {
			found = found || bindsFirst(q.From[i].Lateral)
		}
		return nil
	})
	return found || err != nil
}

// blockWalk walks for AnyTable, which follows every query, or for AnyPath and
// ReadsTarget, which stay in one and ask nested, if set, about the others. The
// latter two take an expression of a kind they do not know for a hit.
type blockWalk struct {
	table  func(*TableRef) bool
	path   func(int, *PathExpr) bool
	nested func(*SelectStmt) bool
	column int
}

func (w *blockWalk) query(s *SelectStmt) bool {
	if s == nil {
		return false
	}
	if w.table == nil {
		return w.nested == nil || w.nested(s)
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
	return w.sortKeys(s.OrderBy) || w.expr(s.Where) || w.expr(s.Having) ||
		slices.ContainsFunc(s.GroupByScalarExprs(), w.scalar) || slices.ContainsFunc(s.DistinctOnExprs(), w.scalar)
}

func (w *blockWalk) read(path *PathExpr) bool {
	return path != nil && w.path != nil && w.path(w.column, path)
}

func (w *blockWalk) window(spec *WindowSpec) bool {
	return slices.ContainsFunc(spec.PartitionBy, w.read) || slices.ContainsFunc(spec.PartitionScalars, w.scalar) ||
		w.order(spec.OrderBy)
}

func (w *blockWalk) sortKeys(terms []OrderTerm) bool {
	for i := range terms {
		if w.read(terms[i].Path) || w.scalar(terms[i].Scalar) {
			return true
		}
	}
	return false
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
	return e != nil && (w.table == nil && e.Kind > lastWalkedExpr || w.read(e.Path) || w.read(e.RightPath) || w.scalar(e.ScalarLeft) || w.scalar(e.ScalarRight) ||
		w.query(e.Subquery) || slices.ContainsFunc(e.Kids, w.expr))
}

func (w *blockWalk) scalar(e *ScalarExpr) bool {
	if e == nil {
		return false
	}
	if w.table == nil && e.Kind > lastWalkedScalar || w.read(e.Path) || w.scalar(e.Left) || w.scalar(e.Right) || w.scalar(e.Else) {
		return true
	}
	for i := range e.Whens {
		if w.expr(e.Whens[i].Predicate) || w.scalar(e.Whens[i].Match) || w.scalar(e.Whens[i].Result) {
			return true
		}
	}
	return false
}
