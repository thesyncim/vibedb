package pgwire

import (
	sqlast "github.com/thesyncim/vibedb/sql"
)

// JDBC sometimes processes these raw rows into its own DatabaseMetaData
// result. In particular getColumns expects pg_attribute fields, not the final
// JDBC COLUMN_NAME/DATA_TYPE layout. Keep the captured wire contract exact.
func (s *session) answerJDBCDiscovery(shape *discoveryShape, f discoveryFilter, a *catalogAnswer, args []any) (*fixedResult, error) {
	cols := shape.resultCols
	ncols := len(cols)
	rows := fixedRows{ncols: ncols}
	var buildErr error
	var totalBytes int64
	newRow := func() int {
		if buildErr != nil || ncols == 0 {
			return -1
		}
		if buildErr = s.cancellationError(); buildErr != nil {
			return -1
		}
		if s.server.opts.MaxResultRows >= 0 && rows.nrows >= s.server.opts.MaxResultRows {
			buildErr = newError(sqlstateProgramLimitExceeded, "catalog discovery exceeds its result budget")
			return -1
		}
		return rows.addBlankRow()
	}
	finishRow := func(base int) bool {
		if buildErr != nil {
			return false
		}
		charge := int64(24 + ncols*16)
		for i := range ncols {
			if rows.isValid(base + i) {
				charge += int64(len(rows.vals[base+i]))
			}
		}
		if s.server.opts.MaxResultBytes >= 0 && charge > s.server.opts.MaxResultBytes-totalBytes {
			rows.discardLastRow()
			buildErr = newError(sqlstateProgramLimitExceeded, "catalog discovery exceeds its result budget")
			return false
		}
		totalBytes += charge
		return true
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
				rows.set(r, 0, dValPublic)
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
			rows.set(r, 1, dValPublic)
			rows.set(r, 2, t.Name)
			rows.set(r, 3, dValTable)
			rows.set(r, 5, dValEmpty)
			rows.set(r, 6, dValEmpty)
			rows.set(r, 7, dValEmpty)
			rows.set(r, 8, dValEmpty)
			rows.set(r, 9, dValEmpty)
			if !finishRow(r) {
				break
			}
		}
	case "JDBC columns documents":
		colHint := 0
		for ti := range a.tables {
			t := &a.tables[ti]
			if f.includes(t.Name) {
				// discoveryColumnsVisit always appends /$doc (and PK when absent).
				n := len(t.Columns) + 1
				if t.PrimaryKey != "" {
					foundPK := false
					for ci := range t.Columns {
						if t.Columns[ci].Path == t.PrimaryKey {
							foundPK = true
							break
						}
					}
					if !foundPK {
						n++
					}
				}
				colHint += n
			}
		}
		rows.reserve(colHint)
		for ti := range a.tables {
			t := &a.tables[ti]
			if !f.includes(t.Name) {
				continue
			}
			discoveryColumnsVisit(t, func(pos int, path string, required bool, types sqlast.JSONType) {
				if buildErr != nil {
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
				rows.set(r, 0, dValPublic)
				rows.set(r, 1, t.Name)
				rows.set(r, 2, name)
				rows.set(r, 3, dValJSONOID)
				rows.set(r, 4, dBoolVal(required && types&sqlast.TypeNull == 0))
				rows.set(r, 5, dValNegOne)
				rows.set(r, 6, dValNegOne)
				rows.set(r, 7, dValNegOne)
				rows.set(r, 8, dSmallIntVal(pos))
				rows.set(r, 13, dValZero)
				rows.set(r, 14, dValB)
				finishRow(r)
			})
			if buildErr != nil {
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
				rows.set(r, 1, dValPublic)
				rows.set(r, 2, t.Name)
				rows.set(r, 3, pointerDisplayName(t.PrimaryKey))
				rows.set(r, 4, dValOne)
				rows.set(r, 5, t.Name+"_pkey")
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
			rows.set(r, 1, dValPublic)
			rows.set(r, 2, t.Name)
			rows.set(r, 3, dValFalse)
			rows.set(r, 5, t.Name+"_pkey")
			rows.set(r, 6, dValThree)
			rows.set(r, 7, dValOne)
			rows.set(r, 8, pointerDisplayName(t.PrimaryKey))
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
					rows.set(ir, 1, dValPublic)
					rows.set(ir, 2, t.Name)
					rows.set(ir, 3, nonUnique)
					rows.set(ir, 5, index.Name)
					rows.set(ir, 6, dValThree)
					rows.set(ir, 7, dSmallIntVal(k+1))
					rows.set(ir, 8, pointerDisplayName(path))
					if !finishRow(ir) {
						break
					}
				}
				if buildErr != nil {
					break
				}
			}
			if buildErr != nil {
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
				rows.set(r, 0, pointerDisplayName(t.PrimaryKey))
				rows.set(r, 1, dValJSONOID)
				rows.set(r, 2, dValNegOne)
				if !finishRow(r) {
					break
				}
			}
		}
	case "JDBC imported keys":
		if r := newRow(); r >= 0 {
			rows.set(r, 0, dValFour) // supported exact-index key arity
			finishRow(r)
		}
	case "JDBC client info properties":
		if r := newRow(); r >= 0 {
			rows.set(r, 0, dValNegOne) // no PostgreSQL name-width constraint
			finishRow(r)
		}
	case "JDBC type info":
		rows.reserve(len(jdbcBuiltinTypes))
		for _, t := range jdbcBuiltinTypes {
			if r := newRow(); r >= 0 {
				rows.set(r, 0, t.name)
				rows.set(r, 1, t.oid)
				finishRow(r)
			}
		}
	case "JDBC type cache":
		rows.reserve(len(jdbcBuiltinTypes))
		for _, t := range jdbcBuiltinTypes {
			if r := newRow(); r >= 0 {
				rows.set(r, 0, dValFalse)
				rows.set(r, 1, dValB)
				rows.set(r, 2, t.name)
				rows.set(r, 3, t.oid)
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
	if buildErr != nil {
		return nil, buildErr
	}
	return catalogResult(cols, rows), nil
}

var jdbcBuiltinTypes = [...]struct{ name, oid string }{
	{dValBool, dValOIDBool},
	{dValInt8, dValOIDInt8},
	{dValInt4, dValOIDInt4},
	{dValText, dValOIDText},
	{dValJSON, dValJSONOID},
	{dValNumeric, dValOIDNumeric},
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
