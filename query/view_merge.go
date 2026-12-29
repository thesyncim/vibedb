package query

import (
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// mergeViews makes an expanded query read as if it had been written without
// its views. A view that only filters and projects one relation dissolves into
// the query that reads it, so that routing, pushdown and index choice see the
// stored table. A view that several places read becomes one WITH query, and is
// evaluated once.
func (x *sqlViewExpander) mergeViews(root *sqlast.SelectStmt) {
	if owner := withOwner(root); owner != nil {
		var with sqlast.WithClause
		for _, i := range x.completed {
			entry := &x.entries[i]
			if entry.readers < 2 {
				continue
			}
			name := entry.name
			for namesCTE(root, name) {
				name += "_view"
			}
			with.CTEs = append(with.CTEs, sqlast.CommonTableExpr{Name: name, Query: entry.tree})
			for j := range x.patches {
				if ref := x.patches[j].target; ref.Query == entry.tree {
					ref.Kind, ref.Name, ref.HasAlias = sqlast.RelationCTE, name, true
				}
			}
		}
		if len(with.CTEs) != 0 {
			if owner.With != nil {
				with.Recursive, with.Pos = owner.With.Recursive, owner.With.Pos
				with.CTEs = append(with.CTEs, owner.With.CTEs...)
			}
			owner.With = &with
		}
	}
	_ = sqlast.WalkSelectStatements(root, func(s *sqlast.SelectStmt) error {
		for len(s.From) == 1 && s.From[0].Kind == sqlast.RelationDerived &&
			x.readOnce(s.From[0].Query) && mergeView(s, s.From[0].Query) {
		}
		return nil
	})
}

// readOnce reports whether tree is a view that one FROM item reads.
func (x *sqlViewExpander) readOnce(tree *sqlast.SelectStmt) bool {
	return slices.ContainsFunc(x.entries, func(e sqlViewExpansionEntry) bool { return e.tree == tree && e.readers == 1 })
}

// withOwner answers the query whose WITH names are visible in all of root, or
// nil when its syntax has no place for one.
func withOwner(root *sqlast.SelectStmt) *sqlast.SelectStmt {
	if root.Set == nil {
		return root
	}
	first := root.Set.Root
	for first.Kind == sqlast.SetBinaryExpr {
		first = first.Left
	}
	if first.Kind != sqlast.SetSelectExpr {
		return nil
	}
	return first.Select
}

func namesCTE(root *sqlast.SelectStmt, name string) bool {
	taken := false
	_ = sqlast.WalkSelectStatements(root, func(s *sqlast.SelectStmt) error {
		taken = taken || s.With != nil &&
			slices.ContainsFunc(s.With.CTEs, func(c sqlast.CommonTableExpr) bool { return c.Name == name })
		return nil
	})
	return taken
}

// mergeView replaces the view that s reads by the relation under the view and
// reports whether the two could be merged. It changes nothing otherwise.
func mergeView(s, view *sqlast.SelectStmt) bool {
	if s.Set != nil || s.Correlation != nil || s.LockMode != sqlast.RowLockNone || s.From[0].Lateral != nil ||
		view.With != nil || view.Set != nil || view.Correlation != nil || view.Extensions != nil || view.Distinct ||
		view.LockMode != sqlast.RowLockNone || view.Having != nil || view.Limit != nil || view.Offset != nil ||
		len(view.GroupBy)+len(view.Windows)+len(view.OrderBy) != 0 ||
		len(view.From) != 1 || view.From[0].Kind == sqlast.RelationFunction || view.From[0].Lateral != nil {
		return false
	}
	// A view of one star shows the relation as it is. Any other must name
	// plain columns.
	whole := len(view.Columns) == 1 && isStar(&view.Columns[0])
	for i := range view.Columns {
		c := &view.Columns[i]
		if whole {
			break
		}
		if c.Path == nil || c.Agg != sqlast.AggNone || len(c.Path.Segments) != 1 || !plainField(c.Path) {
			return false
		}
	}
	if sqlast.AnyPath(view, func(int, *sqlast.PathExpr) bool { return false }) {
		return false
	}
	stars := false
	for i := range s.Columns {
		stars = stars || isStar(&s.Columns[i])
	}
	// The columns of a star move what stands after them, which an output
	// position or a grouping key would notice.
	if stars && !whole {
		if s.Having != nil || !s.DistinctGrouped && len(s.GroupBy)+len(s.GroupByScalarExprs()) != 0 ||
			slices.ContainsFunc(s.OrderBy, func(o sqlast.OrderTerm) bool { return o.Output != 0 }) {
			return false
		}
	}
	if sqlast.AnyPath(s, func(column int, path *sqlast.PathExpr) bool {
		if whole || column >= 0 && path == s.Columns[column].Path && isStar(&s.Columns[column]) {
			return false
		}
		if !plainField(path) {
			return true
		}
		source := viewColumn(view, path.Segments[0].Key)
		if source == nil {
			return true
		}
		if source.Path.Segments[0].Key == path.Segments[0].Key || column < 0 {
			return false
		}
		// The column's own name hides the change; without one, only a bare
		// column has a name to keep.
		c := &s.Columns[column]
		return c.Alias == "" && (path != c.Path || c.Agg != sqlast.AggNone || len(path.Segments) != 1)
	}) {
		return false
	}

	if !whole {
		var renamedBuf [16]*sqlast.PathExpr
		renamed := renamedBuf[:0]
		sqlast.AnyPath(s, func(column int, path *sqlast.PathExpr) bool {
			if len(path.Segments) == 0 {
				return false
			}
			for _, seen := range renamed {
				if seen == path {
					return false
				}
			}
			renamed = append(renamed, path)
			name := path.Segments[0].Key
			source := viewColumn(view, name).Path.Segments[0]
			if source.Key != name {
				if column >= 0 && s.Columns[column].Alias == "" {
					s.Columns[column].Alias = name
				}
				path.Segments = append([]sqlast.Segment{source}, path.Segments[1:]...)
			}
			return false
		})
		if stars {
			expandStars(s, view)
		}
		if s.DistinctGrouped {
			s.GroupBy = make([]*sqlast.PathExpr, len(s.Columns))
			for i := range s.Columns {
				s.GroupBy[i] = s.Columns[i].Path
			}
		}
	}
	s.Where = andPredicates(view.Where, s.Where)
	alias, pos := s.From[0].Alias, s.From[0].Pos
	s.From[0] = view.From[0]
	s.From[0].Pos = pos
	// No query inside s can name it, so a stored table goes by its own name.
	if s.From[0].Kind != sqlast.RelationTable {
		s.From[0].Alias, s.From[0].HasAlias = alias, true
	} else {
		s.From[0].Alias, s.From[0].HasAlias = s.From[0].Name, false
	}
	return true
}

func isStar(c *sqlast.ResultColumn) bool {
	return c.Agg == sqlast.AggNone && c.Path != nil && len(c.Path.Segments) == 0 && c.Alias == ""
}

// plainField reports whether path starts at a field that a column can name.
func plainField(path *sqlast.PathExpr) bool {
	return path.Source == 0 && path.MergedUsing == 0 && len(path.Segments) != 0 && !path.Segments[0].IsIndex &&
		path.Segments[0].Key != "" && path.Segments[0].Key != "*" && !strings.HasPrefix(path.Segments[0].Key, "$")
}

// viewColumn answers the one column of view that is called name.
func viewColumn(view *sqlast.SelectStmt, name string) *sqlast.ResultColumn {
	var found *sqlast.ResultColumn
	for i := range view.Columns {
		if columnName(&view.Columns[i]) == name {
			if found != nil {
				return nil
			}
			found = &view.Columns[i]
		}
	}
	return found
}

func columnName(c *sqlast.ResultColumn) string {
	if c.Alias != "" {
		return c.Alias
	}
	return c.Path.Segments[0].Key
}

func expandStars(s, view *sqlast.SelectStmt) {
	columns := make([]sqlast.ResultColumn, 0, len(s.Columns)-1+len(view.Columns))
	for i := range s.Columns {
		if !isStar(&s.Columns[i]) {
			columns = append(columns, s.Columns[i])
			continue
		}
		for j := range view.Columns {
			c := view.Columns[j]
			path := *c.Path
			c.Path = &path
			// A bare name that needs escaping would head the column as a pointer.
			if name := columnName(&c); name != path.Segments[0].Key || strings.ContainsAny(name, "./~") {
				c.Alias = name
			} else {
				c.Alias = ""
			}
			columns = append(columns, c)
		}
	}
	s.Columns = columns
}

func andPredicates(a, b *sqlast.Expr) *sqlast.Expr {
	if a == nil || b == nil {
		if a == nil {
			return b
		}
		return a
	}
	and := &sqlast.Expr{Kind: sqlast.ExprAnd, Column: -1, Pos: a.Pos}
	for _, e := range [...]*sqlast.Expr{a, b} {
		if e.Kind == sqlast.ExprAnd {
			and.Kids = append(and.Kids, e.Kids...)
		} else {
			and.Kids = append(and.Kids, e)
		}
	}
	return and
}
