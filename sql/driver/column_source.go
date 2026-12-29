package driver

import (
	"context"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// LookupColumn answers from the declarations visible to this session,
// including temporary tables and DDL inside the open transaction. Never
// consult row values.
func (c *conn) LookupColumn(ctx context.Context, table, column string) (sqlast.ColumnDeclaration, error) {
	if c.db != nil {
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return sqlast.ColumnUnchecked, err
		}
		defer c.db.mu.RUnlock()
	}
	meta := c.columnTableMetaLocked(table)
	if meta == nil || meta.Schema == nil {
		return sqlast.ColumnUnchecked, nil
	}
	var buf [128]byte
	ptr := appendUpdateColumnPointer(buf[:0], column)
	return declaredColumnLookup(meta.Schema.Fields, ptr), nil
}

// declaredColumnLookup is ColumnDeclared when some field is exactly the
// top-level pointer, ColumnUndeclared when every field is top-level, and
// ColumnUnchecked for a nested (document) declaration.
func declaredColumnLookup(fields []schemaFieldMeta, ptr []byte) sqlast.ColumnDeclaration {
	if len(fields) == 0 {
		return sqlast.ColumnUnchecked
	}
	flat := true
	for i := range fields {
		path := fields[i].Path
		if path == string(ptr) {
			return sqlast.ColumnDeclared
		}
		if len(path) <= 1 || path[0] != '/' || strings.IndexByte(path[1:], '/') >= 0 {
			flat = false
		}
	}
	if !flat {
		return sqlast.ColumnUnchecked
	}
	return sqlast.ColumnUndeclared
}

func (c *conn) AppendTableColumns(ctx context.Context, dst []string, table string) ([]string, error) {
	if c.db != nil {
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return dst, err
		}
		defer c.db.mu.RUnlock()
	}
	meta := c.columnTableMetaLocked(table)
	if meta == nil || meta.Schema == nil {
		return dst, nil
	}
	base := len(dst)
	for i := range meta.Schema.Fields {
		name, ok := unescapeTopLevelPointerKey(meta.Schema.Fields[i].Path)
		if !ok {
			return dst[:base], nil
		}
		dst = append(dst, name)
	}
	return dst, nil
}
