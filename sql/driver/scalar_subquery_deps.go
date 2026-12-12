package driver

import sqlast "github.com/thesyncim/vibedb/sql"

// appendSelectScalarSubqueryDependencies discovers physical collection
// dependencies referenced inside executable scalar subqueries authored in
// SELECT, ORDER BY, WHERE, HAVING, or JOIN ON expressions (excluding dormant
// unreferenced WITH CTE definitions) and appends any missing entries to dst.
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

func appendDMLScalarSubqueryDependencies(
	dst []physicalDependency,
	statement *sqlast.Statement,
) []physicalDependency {
	if statement == nil {
		return dst
	}
	switch statement.Kind {
	case sqlast.KindInsert:
		if statement.Insert != nil {
			dst = appendSelectScalarSubqueryDependencies(dst, statement.Insert.Source)
		}
	case sqlast.KindUpdate:
		if statement.Update != nil {
			dst = appendSelectScalarSubqueryDependencies(dst, statement.Update.Filter)
			dst = appendSelectScalarSubqueryDependencies(dst, statement.Update.Returning)
		}
	case sqlast.KindDelete:
		if statement.Delete != nil {
			dst = appendSelectScalarSubqueryDependencies(dst, statement.Delete.Filter)
			dst = appendSelectScalarSubqueryDependencies(dst, statement.Delete.Returning)
		}
	}
	return dst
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
		case sqlast.RelationCollection:
			if collectFrom && ref.Name != "" && !hasPhysicalDependency(w.deps, ref.Name) {
				w.deps = append(w.deps, physicalDependency{
					name: ref.Name,
					pos:  ref.Pos,
				})
			}
		case sqlast.RelationDerived, sqlast.RelationCTE:
			w.walkSelect(ref.Query, collectFrom)
		}
		if ref.On != nil {
			w.walkExpr(ref.On.Expr, collectFrom)
		}
	}
	for i := range st.Columns {
		w.walkScalar(st.Columns[i].Scalar)
		w.walkExpr(st.Columns[i].AggFilter, collectFrom)
	}
	w.walkExpr(st.Where, collectFrom)
	w.walkExpr(st.Having, collectFrom)
	for i := range st.OrderBy {
		w.walkScalar(st.OrderBy[i].Scalar)
	}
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
	w.walkScalar(sc.Left)
	w.walkScalar(sc.Right)
	w.walkScalar(sc.Else)
	for i := range sc.Whens {
		w.walkExpr(sc.Whens[i].Predicate, true)
		w.walkScalar(sc.Whens[i].Match)
		w.walkScalar(sc.Whens[i].Result)
	}
}
