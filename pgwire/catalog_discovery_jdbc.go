package pgwire

import (
	sqlast "github.com/thesyncim/vibedb/sql"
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
	rows := &rb.rows
	newRow := rb.newRow
	finishRow := rb.finishRow
	setCols := func(r int, colIdxs []int, vals ...string) {
		for i, c := range colIdxs {
			rows.set(r, c, vals[i])
		}
	}
	switch shape.Name {
	case "JDBC catalogs":
		if r := newRow(); r >= 0 {
			rows.set(r, 0, a.database)
			finishRow(r)
		}
	case "JDBC schemas", "JDBC public schemas":
		if !f.hasSchemaName || discoveryLike("public", f.schemaName) {
			if r := newRow(); r >= 0 {
				rows.set(r, 0, "public")
				finishRow(r)
			}
		}
	case "JDBC all tables":
		rows.reserve(len(a.tables))
		for ti := range a.tables {
			t := &a.tables[ti]
			if !f.includes(t.Name) {
				continue
			}
			r := newRow()
			if r < 0 {
				break
			}
			setCols(r, jdbcAllTableCols[:], "public", t.Name, "TABLE", "", "", "", "", "")
			if !finishRow(r) {
				break
			}
		}
	case "JDBC columns documents":
		rows.reserve(discoveryColHint(a.tables, f))
		for ti := range a.tables {
			t := &a.tables[ti]
			if !f.includes(t.Name) {
				continue
			}
			discoveryColumnsVisit(t, func(pos int, path string, required bool, types sqlast.JSONType) {
				if rb.buildErr != nil {
					return
				}
				name := pointerDisplayName(path)
				if f.hasColumnPattern && !discoveryLike(name, f.columnPattern) {
					return
				}
				r := newRow()
				if r < 0 {
					return
				}
				setCols(r, jdbcDocCols[:],
					"public", t.Name, name, "114", dBoolVal(required && types&sqlast.TypeNull == 0),
					"-1", "-1", "-1", dSmallIntVal(pos), "0", "b")
				finishRow(r)
			})
			if rb.buildErr != nil {
				break
			}
		}
	case "JDBC primary keys":
		rows.reserve(len(a.tables))
		for ti := range a.tables {
			t := &a.tables[ti]
			if f.includes(t.Name) {
				r := newRow()
				if r < 0 {
					break
				}
				setCols(r, jdbcPKCols[:], "public", t.Name, pointerDisplayName(t.PrimaryKey), "1", t.Name+"_pkey")
				if !finishRow(r) {
					break
				}
			}
		}
	case "JDBC indexes":
		uniqueOnly := shape.uniqueOnly
		idxHint := 0
		for ti := range a.tables {
			t := &a.tables[ti]
			if !f.includes(t.Name) {
				continue
			}
			idxHint++
			for ii := range t.Indexes {
				if !uniqueOnly || t.Indexes[ii].Unique {
					idxHint += len(t.Indexes[ii].Paths)
				}
			}
		}
		rows.reserve(idxHint)
		for ti := range a.tables {
			t := &a.tables[ti]
			if !f.includes(t.Name) {
				continue
			}
			r := newRow()
			if r < 0 {
				break
			}
			setCols(r, jdbcIdxCols[:], "public", t.Name, "f", t.Name+"_pkey", "3", "1", pointerDisplayName(t.PrimaryKey))
			if !finishRow(r) {
				break
			}
			for ii := range t.Indexes {
				index := &t.Indexes[ii]
				if uniqueOnly && !index.Unique {
					continue
				}
				nonUnique := dBoolVal(!index.Unique)
				for k, path := range index.Paths {
					ir := newRow()
					if ir < 0 {
						break
					}
					setCols(ir, jdbcIdxCols[:], "public", t.Name, nonUnique, index.Name, "3", dSmallIntVal(k+1), pointerDisplayName(path))
					if !finishRow(ir) {
						break
					}
				}
				if rb.buildErr != nil {
					break
				}
			}
			if rb.buildErr != nil {
				break
			}
		}
	case "JDBC best row identifier":
		rows.reserve(len(a.tables))
		for ti := range a.tables {
			t := &a.tables[ti]
			if f.includes(t.Name) {
				r := newRow()
				if r < 0 {
					break
				}
				setCols(r, jdbcBestRowIDCols[:], pointerDisplayName(t.PrimaryKey), "114", "-1")
				if !finishRow(r) {
					break
				}
			}
		}
	case "JDBC imported keys":
		if r := newRow(); r >= 0 {
			rows.set(r, 0, "4") // supported exact-index key arity
			finishRow(r)
		}
	case "JDBC client info properties":
		if r := newRow(); r >= 0 {
			rows.set(r, 0, "-1") // no PostgreSQL name-width constraint
			finishRow(r)
		}
	case "JDBC type info":
		rows.reserve(len(jdbcBuiltinTypes))
		for _, t := range jdbcBuiltinTypes {
			if r := newRow(); r >= 0 {
				setCols(r, jdbcTypeInfoCols[:], t.name, t.oid)
				finishRow(r)
			}
		}
	case "JDBC type cache":
		rows.reserve(len(jdbcBuiltinTypes))
		for _, t := range jdbcBuiltinTypes {
			if r := newRow(); r >= 0 {
				setCols(r, jdbcTypeCacheCols[:], "f", "b", t.name, t.oid)
				finishRow(r)
			}
		}
	case "JDBC version columns":
		// There is no xmin/MVCC system column. No such PostgreSQL type is
		// exported by this catalog; returning a synthetic xid would make JDBC
		// advertise a row-version column the query engine cannot read.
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
