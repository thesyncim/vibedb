package pgwire

import (
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

var (
	jdbcAllTableCols  = [...]int{1, 2, 3, 5, 6, 7, 8, 9}
	jdbcDocCols       = [...]int{0, 1, 2, 3, 4, 5, 6, 7, 8, 13, 14}
	jdbcPKCols        = [...]int{1, 2, 3, 4, 5}
	jdbcIdxCols       = [...]int{1, 2, 3, 5, 6, 7, 8}
	jdbcBestRowIDCols = [...]int{0, 1, 2}
	jdbcTypeInfoCols  = [...]int{0, 1}
	jdbcTypeCacheCols = [...]int{0, 1, 2, 3}
)

// JDBC sometimes processes these raw rows into its own DatabaseMetaData
// result. In particular getColumns expects pg_attribute fields, not the final
// JDBC COLUMN_NAME/DATA_TYPE layout. Keep the captured wire contract exact.
func (s *session) answerJDBCDiscovery(shape *discoveryShape, f discoveryFilter, a *catalogAnswer, args []any) (*fixedResult, error) {
	cols := shape.resultCols
	rb := newDiscoveryRowBuilder(s, len(cols))
	switch shape.Name {
	case "JDBC catalogs":
		rb.emitCols([]int{0}, a.database)
	case "JDBC schemas", "JDBC public schemas":
		if !f.hasSchemaName || discoveryLike("public", f.schemaName) {
			rb.emitCols([]int{0}, "public")
		}
	case "JDBC all tables":
		rb.eachTable(a, f, func(r int, t *sqldriver.TableInfo, _ uint32) error {
			rb.setCols(r, jdbcAllTableCols[:], "public", t.Name, "TABLE", "", "", "", "", "")
			return nil
		})
	case "JDBC columns documents":
		rb.eachTableColumn(a, f, func(t *sqldriver.TableInfo, _ uint32, pos int, path string, required bool, types sqlast.JSONType) {
			name := pointerDisplayName(path)
			if f.hasColumnPattern && !discoveryLike(name, f.columnPattern) {
				return
			}
			rb.emitCols(jdbcDocCols[:],
				"public", t.Name, name, "114", dBoolVal(required && types&sqlast.TypeNull == 0),
				"-1", "-1", "-1", dSmallIntVal(pos), "0", "b")
		})
	case "JDBC primary keys":
		rb.eachTable(a, f, func(r int, t *sqldriver.TableInfo, _ uint32) error {
			rb.setCols(r, jdbcPKCols[:], "public", t.Name, pointerDisplayName(t.PrimaryKey), "1", t.Name+"_pkey")
			return nil
		})
	case "JDBC indexes":
		uniqueOnly := shape.uniqueOnly
		rb.rows.reserve(discoveryIndexHint(a.tables, f, true, uniqueOnly, true))
		rb.eachTableIndex(a, f, true, uniqueOnly, func(t *sqldriver.TableInfo, _ uint32, name string, paths []string, unique, _ bool) {
			nonUnique := dBoolVal(!unique)
			for k, path := range paths {
				if !rb.emitCols(jdbcIdxCols[:], "public", t.Name, nonUnique, name, "3", dSmallIntVal(k+1), pointerDisplayName(path)) {
					return
				}
			}
		})
	case "JDBC best row identifier":
		rb.eachTable(a, f, func(r int, t *sqldriver.TableInfo, _ uint32) error {
			rb.setCols(r, jdbcBestRowIDCols[:], pointerDisplayName(t.PrimaryKey), "114", "-1")
			return nil
		})
	case "JDBC imported keys":
		rb.emitCols([]int{0}, "4") // supported exact-index key arity
	case "JDBC client info properties":
		rb.emitCols([]int{0}, "-1") // no PostgreSQL name-width constraint
	case "JDBC type info":
		rb.rows.reserve(len(jdbcBuiltinTypes))
		for _, t := range jdbcBuiltinTypes {
			rb.emitCols(jdbcTypeInfoCols[:], t.name, t.oid)
		}
	case "JDBC type cache":
		rb.rows.reserve(len(jdbcBuiltinTypes))
		for _, t := range jdbcBuiltinTypes {
			rb.emitCols(jdbcTypeCacheCols[:], "f", "b", t.name, t.oid)
		}
	case "JDBC version columns":
		// There is no xmin/MVCC system column.
	default:
		// No role/column grants, user types, stored functions or procedures.
	}
	if rb.buildErr != nil {
		return nil, rb.buildErr
	}
	return catalogResult(cols, rb.rows), nil
}

var jdbcBuiltinTypes = [...]struct{ name, oid string }{
	{"bool", "16"},
	{"int8", "20"},
	{"int4", "23"},
	{"text", "25"},
	{"json", "114"},
	{"numeric", "1700"},
}

func jdbcDiscoveryColumnTypes(cols []column) {
	for i := range cols {
		switch cols[i].name {
		case "atttypid", "atttypmod", "attlen", "typtypmod", "attnum", "typbasetype", "key_seq", "ordinal_position", "cardinality", "pages", "data_type", "base_type", "function_type", "procedure_type", "typlen", "oid", "type":
			cols[i].typ = typeInt8
		case "attnotnull", "non_unique", "is_array":
			cols[i].typ = typeBool
		}
	}
}
