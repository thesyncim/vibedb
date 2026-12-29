package driver

import (
	"context"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func (c *conn) expandStatementDeclaredStars(ctx context.Context, tree *sqlast.Statement, src string) error {
	if tree == nil || c == nil {
		return nil
	}
	var root *sqlast.SelectStmt
	switch tree.Kind {
	case sqlast.KindSelect:
		root = tree.Select
	case sqlast.KindInsert:
		// Without an explicit column list, INSERT ... SELECT uses VibeDB's
		// single JSON-document column contract where `*` and `alias.*` yield
		// the full row document rather than expanding declared table columns.
		if len(tree.Insert.Columns) > 0 {
			root = tree.Insert.Source
		}
		if err := c.expandSelectDeclaredStars(ctx, tree.Insert.Returning, src, nil); err != nil {
			return err
		}
	case sqlast.KindUpdate:
		root = tree.Update.Returning
	case sqlast.KindDelete:
		root = tree.Delete.Returning
	}
	return c.expandSelectDeclaredStars(ctx, root, src, nil)
}

func (c *conn) expandSelectDeclaredStars(
	ctx context.Context,
	sel *sqlast.SelectStmt,
	src string,
	visited map[*sqlast.SelectStmt]bool,
) error {
	if sel == nil {
		return nil
	}
	if visited == nil {
		visited = make(map[*sqlast.SelectStmt]bool)
	}
	if visited[sel] {
		return nil
	}
	visited[sel] = true

	if sel.With != nil {
		for i := range sel.With.CTEs {
			cte := &sel.With.CTEs[i]
			if err := c.expandSelectDeclaredStars(ctx, cte.Query, src, visited); err != nil {
				return err
			}
			if err := c.expandSelectDeclaredStars(ctx, cte.Recursive.Anchor, src, visited); err != nil {
				return err
			}
			if err := c.expandSelectDeclaredStars(ctx, cte.Recursive.Term, src, visited); err != nil {
				return err
			}
		}
	}
	if sel.Set != nil {
		return c.expandSetDeclaredStars(ctx, sel.Set.Root, src, visited)
	}
	for i := range sel.From {
		ref := &sel.From[i]
		if ref.Kind == sqlast.RelationDerived || ref.Kind == sqlast.RelationCTE {
			if err := c.expandSelectDeclaredStars(ctx, ref.Query, src, visited); err != nil {
				return err
			}
		}
		if ref.On != nil {
			if err := c.expandExprDeclaredStars(ctx, ref.On.Expr, src, visited); err != nil {
				return err
			}
		}
	}
	for i := range sel.Columns {
		col := &sel.Columns[i]
		if err := c.expandScalarDeclaredStars(ctx, col.Scalar, src, visited); err != nil {
			return err
		}
		if err := c.expandExprDeclaredStars(ctx, col.AggFilter, src, visited); err != nil {
			return err
		}
	}
	if err := c.expandExprDeclaredStars(ctx, sel.Where, src, visited); err != nil {
		return err
	}
	if err := c.expandExprDeclaredStars(ctx, sel.Having, src, visited); err != nil {
		return err
	}
	for i := range sel.OrderBy {
		if err := c.expandScalarDeclaredStars(ctx, sel.OrderBy[i].Scalar, src, visited); err != nil {
			return err
		}
	}
	return c.expandDeclaredStarColumns(ctx, sel, src)
}

func (c *conn) expandSetDeclaredStars(
	ctx context.Context,
	expr *sqlast.SetExpr,
	src string,
	visited map[*sqlast.SelectStmt]bool,
) error {
	if expr == nil {
		return nil
	}
	if err := c.expandSelectDeclaredStars(ctx, expr.Select, src, visited); err != nil {
		return err
	}
	if err := c.expandSetDeclaredStars(ctx, expr.Left, src, visited); err != nil {
		return err
	}
	if err := c.expandSetDeclaredStars(ctx, expr.Right, src, visited); err != nil {
		return err
	}
	return c.expandSetDeclaredStars(ctx, expr.Child, src, visited)
}

func (c *conn) expandExprDeclaredStars(
	ctx context.Context,
	expr *sqlast.Expr,
	src string,
	visited map[*sqlast.SelectStmt]bool,
) error {
	if expr == nil {
		return nil
	}
	if err := c.expandSelectDeclaredStars(ctx, expr.Subquery, src, visited); err != nil {
		return err
	}
	if err := c.expandScalarDeclaredStars(ctx, expr.ScalarLeft, src, visited); err != nil {
		return err
	}
	if err := c.expandScalarDeclaredStars(ctx, expr.ScalarRight, src, visited); err != nil {
		return err
	}
	for _, kid := range expr.Kids {
		if err := c.expandExprDeclaredStars(ctx, kid, src, visited); err != nil {
			return err
		}
	}
	return nil
}

func (c *conn) expandScalarDeclaredStars(
	ctx context.Context,
	sc *sqlast.ScalarExpr,
	src string,
	visited map[*sqlast.SelectStmt]bool,
) error {
	if sc == nil {
		return nil
	}
	if err := c.expandScalarDeclaredStars(ctx, sc.Left, src, visited); err != nil {
		return err
	}
	if err := c.expandScalarDeclaredStars(ctx, sc.Right, src, visited); err != nil {
		return err
	}
	if err := c.expandScalarDeclaredStars(ctx, sc.Else, src, visited); err != nil {
		return err
	}
	for i := range sc.Whens {
		arm := &sc.Whens[i]
		if err := c.expandExprDeclaredStars(ctx, arm.Predicate, src, visited); err != nil {
			return err
		}
		if err := c.expandScalarDeclaredStars(ctx, arm.Match, src, visited); err != nil {
			return err
		}
		if err := c.expandScalarDeclaredStars(ctx, arm.Result, src, visited); err != nil {
			return err
		}
	}
	return nil
}

func isStarResultColumn(col *sqlast.ResultColumn) bool {
	return col.Agg == sqlast.AggNone && col.Scalar == nil && col.Window == nil &&
		col.Alias == "" && col.Path != nil && len(col.Path.Segments) == 0
}

type expandedStarEntry struct {
	name   string
	source int
	merged int32
}

func (c *conn) expandDeclaredStarColumns(ctx context.Context, sel *sqlast.SelectStmt, src string) error {
	if sel == nil || len(sel.Columns) == 0 || len(sel.From) == 0 {
		return nil
	}
	hasStar := false
	for i := range sel.Columns {
		if isStarResultColumn(&sel.Columns[i]) {
			hasStar = true
			break
		}
	}
	if !hasStar {
		return nil
	}

	var expanded []sqlast.ResultColumn
	for i := range sel.Columns {
		col := sel.Columns[i]
		if !isStarResultColumn(&col) {
			if expanded != nil {
				expanded = append(expanded, col)
			}
			continue
		}
		entries, ok, err := c.resolveStarEntries(ctx, sel, col, src)
		if err != nil {
			return err
		}
		if !ok {
			if expanded != nil {
				expanded = append(expanded, col)
			}
			continue
		}
		if expanded == nil {
			expanded = make([]sqlast.ResultColumn, 0, len(sel.Columns)+len(entries))
			expanded = append(expanded, sel.Columns[:i]...)
		}
		for _, item := range entries {
			seg := []sqlast.Segment{{Key: item.name}}
			path := &sqlast.PathExpr{
				Source:      item.source,
				MergedUsing: item.merged,
				Segments:    seg,
				Pos:         col.Pos,
			}
			expanded = append(expanded, sqlast.ResultColumn{
				Path:  path,
				Alias: item.name,
				Pos:   col.Pos,
			})
		}
	}
	if expanded != nil {
		sel.Columns = expanded
	}
	return nil
}

func (c *conn) resolveStarEntries(
	ctx context.Context,
	sel *sqlast.SelectStmt,
	col sqlast.ResultColumn,
	src string,
) ([]expandedStarEntry, bool, error) {
	// Qualified alias.* always names one FROM item via col.Path.Source.
	// Unqualified * also parses with Source == 0 when len(sel.From) == 1.
	if col.Path.Source >= 0 && col.Path.Source < len(sel.From) &&
		(len(sel.From) == 1 || isQualifiedStarSource(col, src)) {
		ref := &sel.From[col.Path.Source]
		if ref.Kind != sqlast.RelationTable || ref.UnresolvedCTE.Kind != sqlast.CTEReferenceNone {
			return nil, false, nil
		}
		names, err := c.AppendTableColumns(ctx, nil, ref.Name)
		if err != nil || len(names) == 0 {
			return nil, false, err
		}
		out := make([]expandedStarEntry, len(names))
		for i, name := range names {
			out[i] = expandedStarEntry{name: name, source: col.Path.Source}
		}
		return out, true, nil
	}
	// Multi-table unqualified *: expand when every FROM item is a declared table.
	var out []expandedStarEntry
	for i := range sel.From {
		ref := &sel.From[i]
		if ref.Kind != sqlast.RelationTable || ref.UnresolvedCTE.Kind != sqlast.CTEReferenceNone {
			return nil, false, nil
		}
		names, err := c.AppendTableColumns(ctx, nil, ref.Name)
		if err != nil || len(names) == 0 {
			return nil, false, err
		}
		if i == 0 {
			out = make([]expandedStarEntry, 0, len(names))
			for _, name := range names {
				out = append(out, expandedStarEntry{name: name, source: 0})
			}
			continue
		}
		if ref.On != nil && ref.On.Using && len(ref.On.UsingColumns) > 0 {
			usingCols := ref.On.UsingColumns
			next := make([]expandedStarEntry, 0, len(out)+len(names))
			for _, u := range usingCols {
				next = append(next, expandedStarEntry{
					name:   u,
					source: ref.On.Left.Source,
					merged: int32(i),
				})
			}
			for _, prev := range out {
				if !slices.Contains(usingCols, prev.name) {
					next = append(next, prev)
				}
			}
			for _, name := range names {
				if !slices.Contains(usingCols, name) {
					next = append(next, expandedStarEntry{name: name, source: i})
				}
			}
			out = next
		} else {
			for _, name := range names {
				out = append(out, expandedStarEntry{name: name, source: i})
			}
		}
	}
	return out, len(out) > 0, nil
}

// isQualifiedStarSource distinguishes "alias.*" (which references a specific
// FROM item) from unqualified "*" (whose parser PathExpr defaults Source to 0).
func isQualifiedStarSource(col sqlast.ResultColumn, src string) bool {
	if col.Path.Source > 0 {
		return true
	}
	return col.Pos >= 0 && col.Pos < len(src) && src[col.Pos] != '*'
}
