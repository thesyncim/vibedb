package driver

import ast "github.com/thesyncim/vibedb-ext/sql"

type pagesMode uint8

const (
	pagesScan pagesMode = iota + 1
	pagesOrder
	pagesGroups
	pagesWindow
)

// singleTablePages classifies operators that can retain their SQL semantics
// across input boundaries. Each producer checks its own snapshot and
// window support separately.
func (s *stmt) singleTablePages() (pagesMode, bool) {
	if s.tree == nil || s.tree.Kind != ast.KindSelect || s.pointCandidate || s.views != nil || s.query == nil ||
		s.query.RequiresCatalog() || s.explain {
		return 0, false
	}
	t := s.tree.Select
	if t == nil || t.With != nil || t.Set != nil || t.Extensions != nil || (t.Distinct && !s.query.CanPageAggregate()) || t.LockMode != ast.RowLockNone ||
		len(t.From) != 1 || t.From[0].Kind != ast.RelationTable || t.From[0].Query != nil || t.Correlation != nil ||
		serializableExprHasSubquery(t.Where) || serializableExprHasSubquery(t.Having) {
		return 0, false
	}
	if s.query.CanPageWindow() {
		return pagesWindow, true
	}
	if len(t.Windows) != 0 {
		return 0, false
	}
	for i := range t.Columns {
		if t.Columns[i].Window != nil || serializableScalarHasSubquery(t.Columns[i].Scalar) {
			return 0, false
		}
	}
	for i := range t.OrderBy {
		if serializableScalarHasSubquery(t.OrderBy[i].Scalar) {
			return 0, false
		}
	}
	switch {
	case s.query.CanPageAggregate():
		return pagesGroups, true
	case len(t.GroupBy) != 0 || t.Having != nil:
		return 0, false
	}
	for i := range t.Columns {
		if t.Columns[i].Agg != ast.AggNone || scalarHasAggregate(t.Columns[i].Scalar) {
			return 0, false
		}
	}
	for i := range t.OrderBy {
		if scalarHasAggregate(t.OrderBy[i].Scalar) {
			return 0, false
		}
	}
	if len(t.OrderBy) != 0 {
		if !s.query.CanPageOrder() {
			return 0, false
		}
		return pagesOrder, true
	}
	return pagesScan, true
}

func scalarHasAggregate(e *ast.ScalarExpr) bool {
	if e == nil {
		return false
	}
	if e.Kind == ast.ScalarAggregate || e.Agg != ast.AggNone ||
		scalarHasAggregate(e.Left) || scalarHasAggregate(e.Right) || scalarHasAggregate(e.Else) {
		return true
	}
	for i := range e.Whens {
		if predicateHasAggregate(e.Whens[i].Predicate) || scalarHasAggregate(e.Whens[i].Match) || scalarHasAggregate(e.Whens[i].Result) {
			return true
		}
	}
	return false
}

func predicateHasAggregate(e *ast.Expr) bool {
	if e == nil {
		return false
	}
	if e.Agg != ast.AggNone || scalarHasAggregate(e.ScalarLeft) || scalarHasAggregate(e.ScalarRight) {
		return true
	}
	for _, child := range e.Kids {
		if predicateHasAggregate(child) {
			return true
		}
	}
	return false
}

// pageJoinShape reports a join of stored tables without a global operator
// above it. It checks the syntax alone, before any input is resolved.
func (s *stmt) pageJoinShape() bool {
	if s.tree == nil || s.tree.Kind != ast.KindSelect || s.views != nil || s.query == nil || s.explain {
		return false
	}
	t := s.tree.Select
	if t == nil || len(t.From) < 2 || t.With != nil || t.Set != nil || t.Extensions != nil || t.Distinct || t.LockMode != ast.RowLockNone || t.Correlation != nil || len(t.Windows)+len(t.GroupBy)+len(t.OrderBy) != 0 || t.Having != nil || t.Limit != nil || t.Offset != nil || !pageCursorPredicate(t.Where) {
		return false
	}
	for _, f := range t.From[1:] {
		switch f.Join {
		case ast.JoinInner, ast.JoinCross, ast.JoinLeft, ast.JoinRight, ast.JoinFull:
		default:
			return false
		}
	}
	for _, c := range t.Columns {
		if c.Path == nil || c.Agg != ast.AggNone || c.Scalar != nil || c.Window != nil {
			return false
		}
	}
	for i := range t.From {
		f := &t.From[i]
		if f.Kind != ast.RelationTable || f.Query != nil || f.Lateral != nil || f.On != nil && !pageCursorPredicate(f.On.Expr) {
			return false
		}
	}
	return true
}

func (s *stmt) pageJoinEligible(memory bool) bool {
	if !s.pageJoinShape() {
		return false
	}
	t := s.tree.Select
	for i := range t.From {
		f := &t.From[i]
		if memory {
			tbl, _, _ := s.conn.temps.lookup(f.Name)
			if tbl == nil || tbl.meta.isUnpopulatedMatView() {
				return false
			}
		} else {
			d := s.conn.tx.tables.get(f.Name)
			if d == nil || d.snapshot == nil || d.incarnation == nil {
				return false
			}
		}
	}
	return true
}
