package driver

import (
	"context"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// ResolveColumnSource is consulted only after syntax, aliases and JOIN USING
// failed to determine the source. Never guess based on observed row values.
func (c *conn) ResolveColumnSource(ctx context.Context, from []sqlast.TableRef, column string) (int, error) {
	if c.db != nil {
		if err := rlockContext(ctx, &c.db.mu); err != nil {
			return -1, err
		}
		defer c.db.mu.RUnlock()
	}
	var buf [128]byte
	ptr := appendUpdateColumnPointer(buf[:0], column)
	owner := -1
	for i := range from {
		ref := &from[i]
		if ref.Kind != sqlast.RelationTable {
			return -1, nil
		}
		meta := c.columnTableMetaLocked(ref.Name)
		if meta == nil || meta.Schema == nil {
			return -1, nil
		}
		for j := range meta.Schema.Fields {
			if meta.Schema.Fields[j].Path == string(ptr) {
				if owner != -1 {
					return -1, nil
				}
				owner = i
				break
			}
		}
	}
	return owner, nil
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
