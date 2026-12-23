package pgwire

import (
	sqlast "github.com/thesyncim/vibedb/sql"
)

// JDBC sometimes processes these raw rows into its own DatabaseMetaData
// result. In particular getColumns expects pg_attribute fields, not the final
// JDBC COLUMN_NAME/DATA_TYPE layout. Keep the captured wire contract exact.
func (s *session) answerJDBCDiscovery(shape *discoveryShape, f discoveryFilter, a *catalogAnswer, args []any) (*fixedResult, error) {
	cols := discoveryResultColumns(shape)
	var rows [][]*string
	var buildErr error
	var totalBytes int64
	add := func(v ...*string) bool {
		if buildErr != nil {
			return false
		}
		if buildErr = s.cancellationError(); buildErr != nil {
			return false
		}
		charge := int64(24 + len(v)*24)
		for _, x := range v {
			if x != nil {
				charge += int64(len(*x))
			}
		}
		if (s.server.opts.MaxResultRows >= 0 && len(rows) >= s.server.opts.MaxResultRows) || (s.server.opts.MaxResultBytes >= 0 && charge > s.server.opts.MaxResultBytes-totalBytes) {
			buildErr = newError(sqlstateProgramLimitExceeded, "catalog discovery exceeds its result budget")
			return false
		}
		totalBytes += charge
		rows = append(rows, v)
		return true
	}
	switch shape.Name {
	case "JDBC catalogs":
		add(strPtr(a.database))
	case "JDBC schemas", "JDBC public schemas":
		if !f.hasSchemaName || discoveryLike("public", f.schemaName) {
			add(dPtrPublic, nil)
		}
	case "JDBC all tables":
		rows = make([][]*string, 0, len(a.tables))
		for ti := range a.tables {
			t := &a.tables[ti]
			if !f.includes(t.Name) {
				continue
			}
			if !add(nil, dPtrPublic, strPtr(t.Name), dPtrTable, nil, dPtrEmpty, dPtrEmpty, dPtrEmpty, dPtrEmpty, dPtrEmpty) {
				break
			}
		}
	case "JDBC columns documents":
		for ti := range a.tables {
			t := &a.tables[ti]
			if !f.includes(t.Name) {
				continue
			}
			tNamePtr := strPtr(t.Name)
			discoveryColumnsVisit(t, func(pos int, path string, required bool, types sqlast.JSONType) {
				if buildErr != nil {
					return
				}
				name := pointerDisplayName(path)
				if f.hasColumnPattern && !discoveryLike(name, f.columnPattern) {
					return
				}
				add(dPtrPublic, tNamePtr, strPtr(name), dPtrJSONOID, dBoolPtr(required && types&sqlast.TypeNull == 0), dPtrNegOne, dPtrNegOne, dPtrNegOne, dSmallIntPtr(pos), nil, nil, nil, nil, dPtrZero, dPtrB)
			})
			if buildErr != nil {
				break
			}
		}
	case "JDBC primary keys":
		rows = make([][]*string, 0, len(a.tables))
		for ti := range a.tables {
			t := &a.tables[ti]
			if f.includes(t.Name) {
				if !add(nil, dPtrPublic, strPtr(t.Name), strPtr(pointerDisplayName(t.PrimaryKey)), dPtrOne, strPtr(t.Name+"_pkey")) {
					break
				}
			}
		}
	case "JDBC indexes":
		uniqueOnly := shape.uniqueOnly
		for ti := range a.tables {
			t := &a.tables[ti]
			if !f.includes(t.Name) {
				continue
			}
			tNamePtr := strPtr(t.Name)
			if !add(nil, dPtrPublic, tNamePtr, dPtrFalse, nil, strPtr(t.Name+"_pkey"), dPtrThree, dPtrOne, strPtr(pointerDisplayName(t.PrimaryKey)), nil, nil, nil, nil) {
				break
			}
			for ii := range t.Indexes {
				index := &t.Indexes[ii]
				if uniqueOnly && !index.Unique {
					continue
				}
				idxNamePtr := strPtr(index.Name)
				nonUniquePtr := dBoolPtr(!index.Unique)
				for k, path := range index.Paths {
					if !add(nil, dPtrPublic, tNamePtr, nonUniquePtr, nil, idxNamePtr, dPtrThree, dSmallIntPtr(k+1), strPtr(pointerDisplayName(path)), nil, nil, nil, nil) {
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
		rows = make([][]*string, 0, len(a.tables))
		for ti := range a.tables {
			t := &a.tables[ti]
			if f.includes(t.Name) {
				if !add(strPtr(pointerDisplayName(t.PrimaryKey)), dPtrJSONOID, dPtrNegOne) {
					break
				}
			}
		}
	case "JDBC imported keys":
		add(dPtrFour) // supported exact-index key arity
	case "JDBC client info properties":
		add(dPtrNegOne) // no PostgreSQL name-width constraint
	case "JDBC type info":
		add(dPtrBool, dPtrOIDBool)
		add(dPtrInt8, dPtrOIDInt8)
		add(dPtrInt4, dPtrOIDInt4)
		add(dPtrText, dPtrOIDText)
		add(dPtrJSON, dPtrJSONOID)
		add(dPtrNumeric, dPtrOIDNumeric)
	case "JDBC type cache":
		add(dPtrFalse, dPtrB, dPtrBool, dPtrOIDBool)
		add(dPtrFalse, dPtrB, dPtrInt8, dPtrOIDInt8)
		add(dPtrFalse, dPtrB, dPtrInt4, dPtrOIDInt4)
		add(dPtrFalse, dPtrB, dPtrText, dPtrOIDText)
		add(dPtrFalse, dPtrB, dPtrJSON, dPtrJSONOID)
		add(dPtrFalse, dPtrB, dPtrNumeric, dPtrOIDNumeric)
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
