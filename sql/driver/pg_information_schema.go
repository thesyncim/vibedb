package driver

import (
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/store"
)

func infoSchemaDataType(t pgTypeRow) string {
	switch t.oid {
	case 16:
		return "boolean"
	case 17:
		return "bytea"
	case 19:
		return "name"
	case 20:
		return "bigint"
	case 21:
		return "smallint"
	case 23:
		return "integer"
	case 25:
		return "text"
	case 26:
		return "oid"
	case 114:
		return "json"
	case 700:
		return "real"
	case 701:
		return "double precision"
	case 1042:
		return "character"
	case 1043:
		return "character varying"
	case 1082:
		return "date"
	case 1083:
		return "time without time zone"
	case 1114:
		return "timestamp without time zone"
	case 1184:
		return "timestamp with time zone"
	case 1700:
		return "numeric"
	case 2950:
		return "uuid"
	case 3802:
		return "jsonb"
	default:
		return t.name
	}
}

func infoSchemaColumnDefault(c pgCatalogColSnap) string {
	if c.serial && c.identitySequence != "" {
		wantPlain := "nextval('" + escapeSQLSingleQuote(c.identitySequence) + "')"
		if c.defaultSQL == "" || c.defaultSQL == wantPlain {
			return "nextval('" + escapeSQLSingleQuote(c.identitySequence) + "'::regclass)"
		}
	}
	return c.defaultSQL
}

func pgFKActionSQLName(action string) string {
	trimmed := strings.TrimSpace(action)
	switch {
	case sota5EqFoldASCII(trimmed, "RESTRICT"):
		return "RESTRICT"
	case sota5EqFoldASCII(trimmed, "CASCADE"):
		return "CASCADE"
	case sota5EqFoldASCII(trimmed, "SET NULL") || sota5EqFoldASCII(trimmed, "SET_NULL"):
		return "SET NULL"
	case sota5EqFoldASCII(trimmed, "SET DEFAULT") || sota5EqFoldASCII(trimmed, "SET_DEFAULT"):
		return "SET DEFAULT"
	default:
		return "NO ACTION"
	}
}

func samePointerSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	if slices.Equal(a, b) {
		return true
	}
	for _, p := range a {
		if !slices.Contains(b, p) {
			return false
		}
	}
	return true
}

func resolveReferencedUniqueConstraintSnap(refTable string, refPtrs []string, snap *pgCatalogSnapshot) (string, []string) {
	refTbl := snap.tableByName(refTable)
	if refTbl == nil {
		return refTable + "_pkey", refPtrs
	}
	pkPtrs := tablePrimaryKeyPointers(refTbl.meta)
	if len(refPtrs) == 0 || samePointerSet(refPtrs, pkPtrs) {
		return refTbl.name + "_pkey", pkPtrs
	}
	for _, idx := range refTbl.meta.Indexes {
		if idx.Unique && samePointerSet(refPtrs, idx.Paths) {
			return idx.Name, idx.Paths
		}
	}
	return refTbl.name + "_pkey", pkPtrs
}

func checkConstraintNameAt(t *pgCatalogTableSnap, j int) string {
	if j < len(t.meta.CheckNames) && t.meta.CheckNames[j] != "" {
		return t.meta.CheckNames[j]
	}
	return fmt.Sprintf("%s_check_%d", t.name, j+1)
}

func populateInfoSchemaTables(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	var buf []byte
	seq := 0
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.meta.isMaterializedView() {
			continue
		}
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"table_catalog":`).String(dbName).
			RawUnchecked(`,"table_schema":"public","table_name":`).String(t.name).
			RawUnchecked(`,"table_type":"BASE TABLE","self_referencing_column_name":null,"reference_generation":null,"user_defined_type_catalog":null,"user_defined_type_schema":null,"user_defined_type_name":null,"is_insertable_into":"YES","is_typed":"NO","commit_action":null}`)
		buf = w.Bytes()
		if err := putCatalogRow(col, seq, buf); err != nil {
			return err
		}
	}
	for i := range snap.views {
		v := &snap.views[i]
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"table_catalog":`).String(dbName).
			RawUnchecked(`,"table_schema":"public","table_name":`).String(v.name).
			RawUnchecked(`,"table_type":"VIEW","self_referencing_column_name":null,"reference_generation":null,"user_defined_type_catalog":null,"user_defined_type_schema":null,"user_defined_type_name":null,"is_insertable_into":"NO","is_typed":"NO","commit_action":null}`)
		buf = w.Bytes()
		if err := putCatalogRow(col, seq, buf); err != nil {
			return err
		}
	}
	return nil
}

func populateInfoSchemaColumns(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	var buf []byte
	seq := 0
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.meta.isMaterializedView() {
			continue
		}
		for _, c := range t.cols {
			seq++
			nullable := "YES"
			if c.notNull {
				nullable = "NO"
			}
			colDefault := infoSchemaColumnDefault(c)
			isIdentity := "NO"
			idGen := ""
			switch {
			case sota5EqFoldASCII(c.identity, "ALWAYS"):
				isIdentity = "YES"
				idGen = "ALWAYS"
			case sota5EqFoldASCII(c.identity, "BY DEFAULT") || sota5EqFoldASCII(c.identity, "BY_DEFAULT"):
				isIdentity = "YES"
				idGen = "BY DEFAULT"
			}
			generationMode := "NEVER"
			genExpr := ""
			isUpdatable := "YES"
			if c.generatedExpr != "" {
				generationMode = "ALWAYS"
				genExpr = c.generatedExpr
				isUpdatable = "NO"
			}
			var numPrec, numRadix, numScale int64
			hasNumPrec := false
			hasNumScale := false
			charLen := int64(0)
			switch c.pgType.oid {
			case 1042, 1043:
				charLen = max(c.atttypmod()-4, 0)
			case 1700:
				if m := c.atttypmod() - 4; m >= 0 {
					// information_schema shows the raw 11-bit scale, so
					// PostgreSQL too reports a scale of -2 as 2046.
					numPrec, numScale = m>>16, m&0x7ff
					hasNumPrec, hasNumScale = true, true
				}
				numRadix = 10
			case 21:
				numPrec, numRadix, numScale, hasNumPrec, hasNumScale = 16, 2, 0, true, true
			case 23:
				numPrec, numRadix, numScale, hasNumPrec, hasNumScale = 32, 2, 0, true, true
			case 20:
				numPrec, numRadix, numScale, hasNumPrec, hasNumScale = 64, 2, 0, true, true
			case 700:
				numPrec, numRadix, hasNumPrec = 24, 2, true
			case 701:
				numPrec, numRadix, hasNumPrec = 53, 2, true
			}
			w := newPGJSONBuilder(buf[:0])
			w = w.RawUnchecked(`{"table_catalog":`).String(dbName).
				RawUnchecked(`,"table_schema":"public","table_name":`).String(t.name).
				RawUnchecked(`,"column_name":`).String(c.name).
				RawUnchecked(`,"ordinal_position":`).Int(c.attnum).
				RawUnchecked(`,"column_default":`)
			w = appendOptionalStringJSON(w, colDefault, colDefault != "")
			w = w.RawUnchecked(`,"is_nullable":`).String(nullable).
				RawUnchecked(`,"data_type":`).String(infoSchemaDataType(c.pgType)).
				RawUnchecked(`,"character_maximum_length":`)
			if charLen != 0 {
				// The octet length counts four bytes a character, as UTF8 does.
				w = w.Int(charLen).RawUnchecked(`,"character_octet_length":`).Int(charLen * 4)
			} else {
				w = w.RawUnchecked(`null,"character_octet_length":null`)
			}
			w = w.RawUnchecked(`,"numeric_precision":`)
			if hasNumPrec {
				w = w.Int(numPrec)
			} else {
				w = w.RawUnchecked("null")
			}
			w = w.RawUnchecked(`,"numeric_precision_radix":`)
			if numRadix != 0 {
				w = w.Int(numRadix)
			} else {
				w = w.RawUnchecked("null")
			}
			w = w.RawUnchecked(`,"numeric_scale":`)
			if hasNumScale {
				w = w.Int(numScale)
			} else {
				w = w.RawUnchecked("null")
			}
			w = w.RawUnchecked(`,"datetime_precision":null,"udt_catalog":`).String(dbName).
				RawUnchecked(`,"udt_schema":"pg_catalog","udt_name":`).String(c.pgType.name).
				RawUnchecked(`,"is_self_referencing":"NO","is_identity":`).String(isIdentity).
				RawUnchecked(`,"identity_generation":`)
			w = appendOptionalStringJSON(w, idGen, idGen != "")
			w = w.RawUnchecked(`,"identity_start":null,"identity_increment":null,"identity_maximum":null,"identity_minimum":null,"identity_cycle":`)
			w = appendOptionalStringJSON(w, "NO", isIdentity == "YES")
			w = w.RawUnchecked(`,"is_generated":`).String(generationMode).
				RawUnchecked(`,"generation_expression":`)
			w = appendOptionalStringJSON(w, genExpr, genExpr != "")
			w = w.RawUnchecked(`,"is_updatable":`).String(isUpdatable).
				RawByteUnchecked('}')
			buf = w.Bytes()
			if err := putCatalogRow(col, seq, buf); err != nil {
				return err
			}
		}
	}
	for i := range snap.views {
		v := &snap.views[i]
		for j, outName := range v.meta.Outputs {
			seq++
			w := newPGJSONBuilder(buf[:0])
			w = w.RawUnchecked(`{"table_catalog":`).String(dbName).
				RawUnchecked(`,"table_schema":"public","table_name":`).String(v.name).
				RawUnchecked(`,"column_name":`).String(outName).
				RawUnchecked(`,"ordinal_position":`).Int(int64(j + 1)).
				RawUnchecked(`,"column_default":null,"is_nullable":"YES","data_type":"text","character_maximum_length":null,"character_octet_length":null,"numeric_precision":null,"numeric_precision_radix":null,"numeric_scale":null,"datetime_precision":null,"udt_catalog":`).String(dbName).
				RawUnchecked(`,"udt_schema":"pg_catalog","udt_name":"text","is_self_referencing":"NO","is_identity":"NO","identity_generation":null,"identity_start":null,"identity_increment":null,"identity_maximum":null,"identity_minimum":null,"identity_cycle":null,"is_generated":"NEVER","generation_expression":null,"is_updatable":"NO"}`)
			buf = w.Bytes()
			if err := putCatalogRow(col, seq, buf); err != nil {
				return err
			}
		}
	}
	return nil
}

func populateInfoSchemaViews(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	var buf []byte
	for i := range snap.views {
		v := &snap.views[i]
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"table_catalog":`).String(dbName).
			RawUnchecked(`,"table_schema":"public","table_name":`).String(v.name).
			RawUnchecked(`,"view_definition":`).String(v.meta.Query).
			RawUnchecked(`,"check_option":"NONE","is_updatable":"NO","is_insertable_into":"NO","is_trigger_updatable":"NO","is_trigger_deletable":"NO","is_trigger_insertable_into":"NO"}`)
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}

func populateInfoSchemaTableConstraints(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	var buf []byte
	seq := 0
	emit := func(conName, tblName, conType string) error {
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"constraint_catalog":`).String(dbName).
			RawUnchecked(`,"constraint_schema":"public","constraint_name":`).String(conName).
			RawUnchecked(`,"table_catalog":`).String(dbName).
			RawUnchecked(`,"table_schema":"public","table_name":`).String(tblName).
			RawUnchecked(`,"constraint_type":`).String(conType).
			RawUnchecked(`,"is_deferrable":"NO","initially_deferred":"NO","enforced":"YES"}`)
		buf = w.Bytes()
		return putCatalogRow(col, seq, buf)
	}
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.meta.isMaterializedView() {
			continue
		}
		if t.pkIdxOID != 0 {
			if err := emit(t.name+"_pkey", t.name, "PRIMARY KEY"); err != nil {
				return err
			}
		}
		for _, idx := range t.meta.Indexes {
			if !idx.Unique {
				continue
			}
			if err := emit(idx.Name, t.name, "UNIQUE"); err != nil {
				return err
			}
		}
		for _, fk := range t.meta.ForeignKeys {
			if err := emit(fk.Name, t.name, "FOREIGN KEY"); err != nil {
				return err
			}
		}
		for j := range t.meta.Checks {
			if err := emit(checkConstraintNameAt(t, j), t.name, "CHECK"); err != nil {
				return err
			}
		}
	}
	return nil
}

func populateInfoSchemaKeyColumnUsage(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	var buf []byte
	seq := 0
	emit := func(conName, tblName, colName string, ord int, posInUnique int) error {
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"constraint_catalog":`).String(dbName).
			RawUnchecked(`,"constraint_schema":"public","constraint_name":`).String(conName).
			RawUnchecked(`,"table_catalog":`).String(dbName).
			RawUnchecked(`,"table_schema":"public","table_name":`).String(tblName).
			RawUnchecked(`,"column_name":`).String(colName).
			RawUnchecked(`,"ordinal_position":`).Int(int64(ord)).
			RawUnchecked(`,"position_in_unique_constraint":`)
		if posInUnique > 0 {
			w = w.Int(int64(posInUnique))
		} else {
			w = w.RawUnchecked("null")
		}
		w = w.RawByteUnchecked('}')
		buf = w.Bytes()
		return putCatalogRow(col, seq, buf)
	}
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.meta.isMaterializedView() {
			continue
		}
		if t.pkIdxOID != 0 {
			for k, ptr := range tablePrimaryKeyPointers(t.meta) {
				if err := emit(t.name+"_pkey", t.name, columnNameFromPointer(ptr), k+1, 0); err != nil {
					return err
				}
			}
		}
		for _, idx := range t.meta.Indexes {
			if !idx.Unique {
				continue
			}
			for k, ptr := range idx.Paths {
				if err := emit(idx.Name, t.name, columnNameFromPointer(ptr), k+1, 0); err != nil {
					return err
				}
			}
		}
		for _, fk := range t.meta.ForeignKeys {
			_, refUniquePtrs := resolveReferencedUniqueConstraintSnap(fk.RefTable, fk.RefColumns, snap)
			for k, ptr := range fk.Columns {
				pos := k + 1
				if k < len(fk.RefColumns) {
					if idx := slices.Index(refUniquePtrs, fk.RefColumns[k]); idx >= 0 {
						pos = idx + 1
					}
				}
				if err := emit(fk.Name, t.name, columnNameFromPointer(ptr), k+1, pos); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func populateInfoSchemaReferentialConstraints(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	var buf []byte
	seq := 0
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.meta.isMaterializedView() {
			continue
		}
		for _, fk := range t.meta.ForeignKeys {
			uniqName, _ := resolveReferencedUniqueConstraintSnap(fk.RefTable, fk.RefColumns, snap)
			seq++
			w := newPGJSONBuilder(buf[:0])
			w = w.RawUnchecked(`{"constraint_catalog":`).String(dbName).
				RawUnchecked(`,"constraint_schema":"public","constraint_name":`).String(fk.Name).
				RawUnchecked(`,"unique_constraint_catalog":`).String(dbName).
				RawUnchecked(`,"unique_constraint_schema":"public","unique_constraint_name":`).String(uniqName).
				RawUnchecked(`,"match_option":"NONE","update_rule":`).String(pgFKActionSQLName(fk.OnUpdate)).
				RawUnchecked(`,"delete_rule":`).String(pgFKActionSQLName(fk.OnDelete)).
				RawByteUnchecked('}')
			buf = w.Bytes()
			if err := putCatalogRow(col, seq, buf); err != nil {
				return err
			}
		}
	}
	return nil
}

func populateInfoSchemaConstraintColumnUsage(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	var buf []byte
	seq := 0
	emit := func(tblName, colName, conName string) error {
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"table_catalog":`).String(dbName).
			RawUnchecked(`,"table_schema":"public","table_name":`).String(tblName).
			RawUnchecked(`,"column_name":`).String(colName).
			RawUnchecked(`,"constraint_catalog":`).String(dbName).
			RawUnchecked(`,"constraint_schema":"public","constraint_name":`).String(conName).
			RawByteUnchecked('}')
		buf = w.Bytes()
		return putCatalogRow(col, seq, buf)
	}
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.meta.isMaterializedView() {
			continue
		}
		if t.pkIdxOID != 0 {
			for _, ptr := range tablePrimaryKeyPointers(t.meta) {
				if err := emit(t.name, columnNameFromPointer(ptr), t.name+"_pkey"); err != nil {
					return err
				}
			}
		}
		for _, idx := range t.meta.Indexes {
			if !idx.Unique {
				continue
			}
			for _, ptr := range idx.Paths {
				if err := emit(t.name, columnNameFromPointer(ptr), idx.Name); err != nil {
					return err
				}
			}
		}
		for _, fk := range t.meta.ForeignKeys {
			refPtrs := fk.RefColumns
			if len(refPtrs) == 0 {
				if refTbl := snap.tableByName(fk.RefTable); refTbl != nil {
					refPtrs = tablePrimaryKeyPointers(refTbl.meta)
				}
			}
			for _, ptr := range refPtrs {
				if err := emit(fk.RefTable, columnNameFromPointer(ptr), fk.Name); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func populateInfoSchemaSequencesFromSnap(col *store.Table, snap *pgCatalogSnapshot) error {
	defaultCatalog := snap.catalogName()
	var buf []byte
	for i, s := range snap.sequences {
		catalogName := s.catalog
		if catalogName == "" {
			catalogName = defaultCatalog
		}
		dataType := sota5ToLowerASCIIFast(s.meta.DataType)
		if dataType == "" {
			dataType = "bigint"
		}
		var precision int64 = 64
		switch dataType {
		case "smallint":
			precision = 16
		case "integer":
			precision = 32
		}
		cycleOpt := "NO"
		if s.meta.Cycle {
			cycleOpt = "YES"
		}
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"sequence_catalog":`).String(catalogName).
			RawUnchecked(`,"sequence_schema":"public","sequence_name":`).String(s.name).
			RawUnchecked(`,"data_type":`).String(dataType).
			RawUnchecked(`,"numeric_precision":`).Int(precision).
			RawUnchecked(`,"numeric_precision_radix":2,"numeric_scale":0,"start_value":`).Int(s.meta.Start).
			RawUnchecked(`,"minimum_value":`).Int(s.meta.MinValue).
			RawUnchecked(`,"maximum_value":`).Int(s.meta.MaxValue).
			RawUnchecked(`,"increment":`).Int(s.meta.Increment).
			RawUnchecked(`,"cycle_option":`).String(cycleOpt).
			RawByteUnchecked('}')
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}

func populateInfoSchemaSchemata(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	schemas := []string{"pg_catalog", "public", "information_schema"}
	var buf []byte
	for i, name := range schemas {
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"catalog_name":`).String(dbName).
			RawUnchecked(`,"schema_name":`).String(name).
			RawUnchecked(`,"schema_owner":"postgres","default_character_set_catalog":null,"default_character_set_schema":null,"default_character_set_name":null,"sql_path":null}`)
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}
