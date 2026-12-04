package pgwire

import (
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func parseBoolGUC(v string) bool {
	switch strings.ToLower(strings.TrimSpace(strings.Trim(v, "'\""))) {
	case "on", "true", "1", "yes":
		return true
	default:
		return false
	}
}

func nativeColumnTypeForJSONType(jt sqlast.JSONType) (columnType, bool) {
	nonNull := jt &^ sqlast.TypeNull
	switch nonNull {
	case sqlast.TypeInteger:
		return typeInt8, true
	case sqlast.TypeNumber:
		return typeFloat8, true
	case sqlast.TypeBool:
		return typeBool, true
	case sqlast.TypeString:
		return typeText, true
	default:
		return typeJSON, false
	}
}

// applyTypedResultColumns upgrades plain typeJSON projections in cols to native
// PostgreSQL wire types (text, int8, float8, bool) using declared table schemas
// when vibedb.typed_results is enabled.
func (s *session) applyTypedResultColumns(cols []column, sqlText string) {
	if s == nil || s.sql == nil || len(cols) == 0 {
		return
	}
	var parser sqlast.Parser
	var stmt sqlast.Statement
	if err := parser.ParseStatement(&stmt, sqlText); err != nil {
		return
	}
	if stmt.Kind != sqlast.KindSelect || stmt.Select == nil || stmt.Select.Set != nil || stmt.Select.With != nil {
		return
	}
	sel := stmt.Select
	if len(sel.From) == 0 || len(sel.Columns) != len(cols) {
		return
	}
	tables, err := s.sql.Tables(s.operationContext())
	if err != nil || len(tables) == 0 {
		return
	}
	byName := make(map[string]sqldriver.TableInfo, len(tables))
	for _, t := range tables {
		byName[strings.ToLower(t.Name)] = t
	}
	for i, field := range sel.Columns {
		if cols[i].typ != typeJSON {
			continue
		}
		if field.Agg != sqlast.AggNone || field.Window != nil || field.Scalar != nil || field.Path == nil || len(field.Path.Segments) == 0 {
			continue
		}
		srcIdx := field.Path.Source
		if srcIdx < 0 || srcIdx >= len(sel.From) {
			continue
		}
		ref := sel.From[srcIdx]
		if ref.Kind != sqlast.RelationCollection || ref.Name == "" {
			continue
		}
		info, ok := byName[strings.ToLower(ref.Name)]
		if !ok {
			continue
		}
		pointer := string(field.Path.AppendPointer(nil))
		for _, col := range info.Columns {
			if col.Path == pointer {
				if ct, ok := nativeColumnTypeForJSONType(col.Types); ok {
					cols[i].typ = ct
				}
				break
			}
		}
	}
}
