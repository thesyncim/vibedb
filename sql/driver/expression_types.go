package driver

import (
	"time"

	"github.com/thesyncim/vibejson/x/byteview"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// RelationTypes declares the column types of the relations an engine names
// in an expression statement it builds itself: MERGE's target and source
// aliases, or the row a CHECK reads.
type RelationTypes []RelationType

// RelationType is one named relation: a catalog table read through Columns,
// or, when Query is set, a query already bound by
// [sqlast.BindStatementTypes] whose outputs QueryColumns may rename.
type RelationType struct {
	Name         string
	Table        string
	Columns      sqlast.ColumnTypeResolver
	Query        *sqlast.SelectStmt
	QueryColumns []string
}

// ResolveColumnType implements [sqlast.ColumnTypeResolver].
func (r RelationTypes) ResolveColumnType(table string, segments []sqlast.Segment) sqlast.SQLType {
	for i := range r {
		if r[i].Name != table {
			continue
		}
		if r[i].Query != nil {
			if len(segments) != 1 || segments[0].IsIndex {
				return sqlast.SQLTypeUnknown
			}
			return sqlast.OutputColumnType(r[i].Query, r[i].QueryColumns, segments[0].Key)
		}
		if r[i].Columns != nil {
			return r[i].Columns.ResolveColumnType(r[i].Table, segments)
		}
	}
	return sqlast.SQLTypeUnknown
}

// ParseTypedSelect parses a SELECT and binds its columns, literals and
// parameters to their static types. params is as in
// [sqlast.CoerceUnknownLiterals]. A nil column resolver binds nothing.
func ParseTypedSelect(text string, column sqlast.ColumnTypeResolver, params []sqlast.SQLType, now time.Time, funcs func(string) bool) (*sqlast.SelectStmt, error) {
	var parser sqlast.Parser
	if funcs != nil {
		parser.SetFuncResolver(funcs)
	}
	var parsed sqlast.Statement
	if err := parser.ParseStatement(&parsed, text); err != nil {
		return nil, err
	}
	if parsed.Kind != sqlast.KindSelect || parsed.Select == nil {
		return nil, sqlast.NewFeatureNotSupportedError(text, 0, "expression did not parse as a query")
	}
	if err := sqlast.BindStatementTypes(&parsed, column, params, now); err != nil {
		return nil, err
	}
	return parsed.Select, nil
}

func prepareTypedSelect(text string, column sqlast.ColumnTypeResolver) (*query.Statement, error) {
	tree, err := ParseTypedSelect(text, column, nil, time.Now(), nil)
	if err != nil {
		return nil, err
	}
	return query.PrepareParsedStatement(text, tree)
}

// ResolveColumnType answers for the table's own row, whatever name the
// expression statement gives it. A trigger names its two row images as the
// first path segment.
func (m *tableMeta) ResolveColumnType(_ string, segments []sqlast.Segment) sqlast.SQLType {
	if m == nil || m.Schema == nil {
		return sqlast.SQLTypeUnknown
	}
	if len(segments) > 1 && (segments[0].Key == "__new" || segments[0].Key == "__old") {
		segments = segments[1:]
	}
	var buf [128]byte
	path := sqlast.PathExpr{Segments: segments}
	pointer := byteview.String(path.AppendPointer(buf[:0]))
	for i := range m.Schema.Fields {
		if f := &m.Schema.Fields[i]; f.Path == pointer {
			return columnSQLType(f.SQLType, f.ExactNumeric, jsonTypeFromStore(store.SchemaType(f.Types)))
		}
	}
	return sqlast.SQLTypeUnknown
}
