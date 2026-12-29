package driver

import (
	"slices"

	ast "github.com/thesyncim/vibedb-ext/sql"
)

func aggregates(statement *ast.SelectStmt) bool {
	return statement == nil || len(statement.GroupBy) != 0 || statement.Having != nil ||
		slices.ContainsFunc(statement.Columns, func(column ast.ResultColumn) bool {
			return column.Agg != ast.AggNone || scalarHasAggregate(column.Scalar)
		})
}

// readsIndexKey reports whether where requires the first column of an index to
// equal a value.
func readsIndexKey(where *ast.Expr, meta *tableMeta) bool {
	if where == nil || meta == nil {
		return false
	}
	return slices.ContainsFunc(meta.Indexes, func(index indexMeta) bool {
		return index.Method == "" && len(index.Paths) != 0 && requiresEqual(where, index.Paths[0])
	})
}

func requiresEqual(where *ast.Expr, path string) bool {
	switch where.Kind {
	case ast.ExprAnd:
		return slices.ContainsFunc(where.Kids, func(kid *ast.Expr) bool { return requiresEqual(kid, path) })
	case ast.ExprCompare:
		var scratch [128]byte
		return where.Op == ast.OpEq && where.Path != nil && where.Agg == ast.AggNone &&
			where.Subquery == nil && where.RightPath == nil &&
			string(where.Path.AppendPointer(scratch[:0])) == path
	}
	return false
}
