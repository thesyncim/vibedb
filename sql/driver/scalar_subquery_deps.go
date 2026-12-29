package driver

import sqlast "github.com/thesyncim/vibedb-ext/sql"

// appendSelectScalarSubqueryDependencies discovers physical table
// dependencies referenced inside executable subqueries of any expression
// (excluding dormant unreferenced WITH CTE definitions) and appends any
// missing entries to dst.
func appendSelectScalarSubqueryDependencies(
	dst []physicalDependency,
	root *sqlast.SelectStmt,
) []physicalDependency {
	if root == nil {
		return dst
	}
	w := scalarSubqueryDepWalk{deps: dst}
	w.walkSelect(root, false)
	return w.deps
}

type scalarSubqueryDepWalk struct {
	deps    []physicalDependency
	visited []*sqlast.SelectStmt
}

func (w *scalarSubqueryDepWalk) saw(st *sqlast.SelectStmt) bool {
	for _, seen := range w.visited {
		if seen == st {
			return true
		}
	}
	return false
}

func (w *scalarSubqueryDepWalk) walkSelect(st *sqlast.SelectStmt, collectFrom bool) {
	if st == nil || w.saw(st) {
		return
	}
	w.visited = append(w.visited, st)
	if st.Set != nil {
		w.walkSet(st.Set.Root, collectFrom)
		return
	}
	for i := range st.From {
		ref := &st.From[i]
		switch ref.Kind {
		case sqlast.RelationTable:
			if collectFrom && ref.Name != "" && !hasPhysicalDependency(w.deps, ref.Name) {
				w.deps = append(w.deps, physicalDependency{
					name: ref.Name,
					pos:  ref.Pos,
				})
			}
		case sqlast.RelationDerived, sqlast.RelationCTE:
			w.walkSelect(ref.Query, collectFrom)
		}
	}
	_ = sqlast.EachExpr(st, func(e *sqlast.ScalarExpr) error {
		w.walkScalar(e)
		return nil
	}, func(e *sqlast.Expr) error {
		w.walkExpr(e, collectFrom)
		return nil
	})
}

func (w *scalarSubqueryDepWalk) walkSet(expr *sqlast.SetExpr, collectFrom bool) {
	if expr == nil {
		return
	}
	switch expr.Kind {
	case sqlast.SetSelectExpr, sqlast.SetTableExpr:
		w.walkSelect(expr.Select, collectFrom)
	case sqlast.SetBinaryExpr:
		w.walkSet(expr.Left, collectFrom)
		w.walkSet(expr.Right, collectFrom)
	case sqlast.SetGroupExpr:
		w.walkSet(expr.Child, collectFrom)
	}
}

func (w *scalarSubqueryDepWalk) walkExpr(e *sqlast.Expr, collectFrom bool) {
	if e == nil {
		return
	}
	if e.Subquery != nil {
		w.walkSelect(e.Subquery, true)
	}
	w.walkScalar(e.ScalarLeft)
	w.walkScalar(e.ScalarRight)
	for _, kid := range e.Kids {
		w.walkExpr(kid, collectFrom)
	}
}

func (w *scalarSubqueryDepWalk) walkScalar(sc *sqlast.ScalarExpr) {
	if sc == nil {
		return
	}
	if sc.Kind == sqlast.ScalarSubquery {
		if sub := sc.Subquery(); sub != nil {
			w.walkSelect(sub, true)
		}
		return
	}
	if sc.Kind == sqlast.ScalarPredicate {
		w.walkExpr(sc.Predicate(), true)
		return
	}
	w.walkScalar(sc.Left)
	w.walkScalar(sc.Right)
	w.walkScalar(sc.Else)
	for i := range sc.Whens {
		w.walkExpr(sc.Whens[i].Predicate, true)
		w.walkScalar(sc.Whens[i].Match)
		w.walkScalar(sc.Whens[i].Result)
	}
}
