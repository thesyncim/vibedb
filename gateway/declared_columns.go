package gateway

import (
	"context"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// Bind against the same immutable declarations as the routing plan. Borrow
// their columns in DDL order without cloning discovery metadata on each parse.
type gatewayColumnResolver struct{ snapshot *Snapshot }

func (r gatewayColumnResolver) columns(name string) []driver.ColumnInfo {
	tables := r.snapshot.replicatedTableDeclarations
	i, ok := slices.BinarySearchFunc(tables, name, func(t replicatedTableDeclaration, key string) int {
		return strings.Compare(t.declaration.Table, key)
	})
	if !ok {
		return nil
	}
	return tables[i].info.Columns
}

func (r gatewayColumnResolver) AppendTableColumns(_ context.Context, dst []string, name string) ([]string, error) {
	base := len(dst)
	for _, col := range r.columns(name) {
		if len(col.Path) <= 1 || col.Path[0] != '/' || strings.Contains(col.Path[1:], "/") {
			return dst[:base], nil
		}
		dst = append(dst, unescapePointerColumn(col.Path))
	}
	return dst, nil
}

func (r gatewayColumnResolver) ResolveColumnSource(_ context.Context, from []sqlast.TableRef, column string) (int, error) {
	var buf [128]byte
	ptr := appendJSONColumnPointer(buf[:0], column)
	owner := -1
	for i := range from {
		if from[i].Kind != sqlast.RelationTable {
			return -1, nil
		}
		cols := r.columns(from[i].Name)
		if len(cols) == 0 {
			return -1, nil
		}
		for _, col := range cols {
			if col.Path == string(ptr) {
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

func (s *Snapshot) parseSQL(ctx context.Context, parser *sqlast.Parser, parsed *sqlast.Statement, text string) error {
	if s == nil || len(s.replicatedTableDeclarations) == 0 {
		return parser.ParseStatement(parsed, text)
	}
	return parser.ParseStatementWithCatalog(ctx, parsed, text, gatewayColumnResolver{s})
}

// An unexpanded star has one document slot at the gateway. A shard can
// have additional local schema information. Ask it for the document
// explicitly so a physical read returns the same row as a CTE or view.
func (s *Snapshot) documentProjection(text string, sel *sqlast.SelectStmt) (string, bool) {
	if s == nil || sel == nil || sel.Set != nil || len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable ||
		len(sel.Columns) != 1 || !isViewWildcardColumn(&sel.Columns[0]) || sel.Columns[0].Alias != "" {
		return text, false
	}
	if _, ok := s.plannerTableOrdinal(sel.From[0].Name); !ok {
		return text, false
	}
	start, end, ok := findWildcardSpan(text, sel.Columns[0].Pos)
	if !ok {
		return text, false
	}
	return text[:start] + `"$doc" AS "*"` + text[end:], true
}
