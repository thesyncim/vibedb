package driver

import ast "github.com/thesyncim/vibedb/sql"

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
