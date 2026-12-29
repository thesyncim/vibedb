package pgwire

import (
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func (srv *Server) buildStatActivityTable() ([]column, catalogRowBuilder) {
	cols := textCols("pid", "datname", "usename", "application_name", "client_addr", "backend_start", "state", "query")
	if srv == nil {
		return cols, newCatalogRowBuilder(len(cols), 0)
	}
	snaps := srv.activitySnapshot()
	b := newCatalogRowBuilder(len(cols), len(snaps))
	for _, a := range snaps {
		b.addInt64(int64(a.pid))
		b.addAll(a.datname, a.usename, a.appName, a.clientAddr, a.backendStart, a.state, a.query)
	}
	return cols, b
}

func (srv *Server) buildStatStatementsTable() ([]column, catalogRowBuilder) {
	cols := textCols(
		"queryid",
		"datname",
		"usename",
		"calls",
		"total_exec_time",
		"min_exec_time",
		"max_exec_time",
		"mean_exec_time",
		"rows",
		"query",
	)
	if srv == nil {
		return cols, newCatalogRowBuilder(len(cols), 0)
	}
	snaps := srv.statementStatsSnapshot()
	b := newCatalogRowBuilder(len(cols), len(snaps))
	for _, st := range snaps {
		b.addInt64(st.queryID)
		b.addAll(st.datname, st.usename)
		b.addUint64(st.calls)
		b.addAll(
			strconv.FormatFloat(st.totalExecTime, 'f', 3, 64),
			strconv.FormatFloat(st.minExecTime, 'f', 3, 64),
			strconv.FormatFloat(st.maxExecTime, 'f', 3, 64),
			strconv.FormatFloat(st.meanExecTime, 'f', 3, 64),
		)
		b.addInt64(st.rows)
		b.add(st.query)
	}
	return cols, b
}

func parseSequenceCellInt64(cell query.Cell) (int64, bool) {
	if val, ok := cell.Int64(); ok {
		return val, true
	}
	if !cell.IsNull() {
		if parsed, err := strconv.ParseInt(strings.TrimSpace(string(cell.JSON())), 10, 64); err == nil {
			return parsed, true
		}
	}
	return 0, false
}

func (s *session) probeSequenceCurrval(name string) (int64, bool) {
	if s == nil || s.sql == nil || s.sql.State() != sqldriver.SessionIdle {
		return 0, false
	}
	ctx := s.operationContext()
	escaped := strings.ReplaceAll(name, "'", "''")
	stmt, err := s.sql.Prepare(ctx, "SELECT currval('"+escaped+"')")
	if err != nil {
		return 0, false
	}
	defer func() { _ = stmt.Close() }()
	var rows BackendRows
	if err := stmt.QueryInto(ctx, nil, &rows); err != nil {
		return 0, false
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		return 0, false
	}
	return parseSequenceCellInt64(rows.Cell(0))
}

func (s *session) probeSequenceLastValues(meta *catalogMetadataSnapshot) []catalogSequenceMeta {
	if meta == nil || len(meta.sequences) == 0 {
		return nil
	}
	ctx := s.operationContext()
	live := make([]catalogSequenceMeta, 0, len(meta.sequences))
	for _, seq := range meta.sequences {
		escaped := strings.ReplaceAll(seq.Name, "'", "''")
		stmt, err := s.sql.Prepare(ctx, "SELECT currval('"+escaped+"')")
		if err != nil {
			live = append(live, seq)
			continue
		}
		var rows BackendRows
		qErr := stmt.QueryInto(ctx, nil, &rows)
		if qErr == nil {
			if rows.Next() {
				if val, ok := parseSequenceCellInt64(rows.Cell(0)); ok {
					if !seq.restarted || val != seq.preRestartLast {
						seq.HasLast = true
						seq.LastValue = val
						seq.restarted = false
						s.server.updateSequenceLastValue(seq.Name, val)
					}
				}
			}
			_ = rows.Close()
			_ = stmt.Close()
			live = append(live, seq)
			continue
		}
		_ = stmt.Close()
		if errors.Is(qErr, sqldriver.ErrSequenceNotFound) {
			s.server.deleteCatalogSequence(seq.Name)
			continue
		}
		live = append(live, seq)
	}
	return live
}

func buildSequenceCatalogTable(
	tableName, database, user string,
	seqs []catalogSequenceMeta,
) ([]column, catalogRowBuilder) {
	switch tableName {
	case "pg_catalog.pg_sequences", "pg_sequences":
		cols := textCols("schemaname", "sequencename", "sequenceowner", "data_type", "start_value", "min_value", "max_value", "increment_by", "cycle", "cache_size", "last_value")
		b := newCatalogRowBuilder(len(cols), len(seqs))
		for _, seq := range seqs {
			b.addAll("public", seq.Name, user, seq.DataType)
			b.addInt64(seq.StartValue)
			b.addInt64(seq.MinValue)
			b.addInt64(seq.MaxValue)
			b.addInt64(seq.IncrementBy)
			b.add(boolWord(seq.Cycle, "true", "false"))
			b.addInt64(seq.CacheSize)
			if seq.HasLast {
				b.addInt64(seq.LastValue)
			} else {
				b.addNull()
			}
		}
		return cols, b
	case "information_schema.sequences":
		cols := textCols("sequence_catalog", "sequence_schema", "sequence_name", "data_type", "numeric_precision", "numeric_precision_radix", "numeric_scale", "start_value", "minimum_value", "maximum_value", "increment", "cycle_option")
		b := newCatalogRowBuilder(len(cols), len(seqs))
		for _, seq := range seqs {
			b.addAll(database, "public", seq.Name, seq.DataType, catalogSequenceNumericPrecision(seq.DataType), "2", "0")
			b.addInt64(seq.StartValue)
			b.addInt64(seq.MinValue)
			b.addInt64(seq.MaxValue)
			b.addInt64(seq.IncrementBy)
			b.add(boolWord(seq.Cycle, "YES", "NO"))
		}
		return cols, b
	default:
		return nil, catalogRowBuilder{}
	}
}

func buildVirtualCatalogRows(
	tableName, database, user string,
	tables []sqldriver.TableInfo,
	views []sqldriver.ViewInfo,
) ([]column, fixedRows) {
	return buildVirtualCatalogRowsWithMeta(tableName, database, user, tables, views, nil)
}

func buildVirtualCatalogRowsWithMeta(
	tableName, database, user string,
	tables []sqldriver.TableInfo,
	views []sqldriver.ViewInfo,
	meta *catalogMetadataSnapshot,
) ([]column, fixedRows) {
	cols, b := buildVirtualCatalogTableWithMeta(tableName, database, user, tables, views, meta)
	return cols, b.materialize()
}

func tablePrimaryKeyColumns(t sqldriver.TableInfo, meta *catalogMetadataSnapshot) []string {
	if tm, ok := meta.tableByName(t.Name); ok && len(tm.PrimaryKey) > 0 {
		return tm.PrimaryKey
	}
	if t.PrimaryKey != "" {
		return []string{strings.TrimPrefix(t.PrimaryKey, "/")}
	}
	return nil
}

func tableUniqueConstraints(t sqldriver.TableInfo, meta *catalogMetadataSnapshot) []catalogUniqueMeta {
	var out []catalogUniqueMeta
	if tm, ok := meta.tableByName(t.Name); ok && len(tm.Uniques) > 0 {
		out = make([]catalogUniqueMeta, len(tm.Uniques))
		copy(out, tm.Uniques)
	}
	for _, idx := range t.Indexes {
		if !idx.Unique {
			continue
		}
		cols := make([]string, len(idx.Paths))
		for i, p := range idx.Paths {
			cols[i] = strings.TrimPrefix(p, "/")
		}
		dup := false
		for i := range out {
			if slices.Equal(out[i].Columns, cols) {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		out = append(out, catalogUniqueMeta{Name: idx.Name, Columns: cols})
	}
	return out
}

func sameColumnSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	if slices.Equal(a, b) {
		return true
	}
	for _, col := range a {
		if !slices.Contains(b, col) {
			return false
		}
	}
	return true
}

func buildTableNameIndex(tables []sqldriver.TableInfo) *bytemap.Table[uint32] {
	if len(tables) <= catalogMetaIndexThreshold {
		return nil
	}
	idx := bytemap.NewTable[uint32](len(tables))
	for i := range tables {
		idx.PutString(tables[i].Name, uint32(i))
	}
	return idx
}

func lookupTableInfoByName(tables []sqldriver.TableInfo, idx *bytemap.Table[uint32], name string) (sqldriver.TableInfo, bool) {
	if idx != nil {
		i, ok := idx.GetString(name)
		if !ok {
			return sqldriver.TableInfo{}, false
		}
		return tables[i], true
	}
	for i := range tables {
		if tables[i].Name == name {
			return tables[i], true
		}
	}
	return sqldriver.TableInfo{}, false
}

func resolveReferencedUniqueConstraint(
	refTable string,
	refCols []string,
	tables []sqldriver.TableInfo,
	tableIdx *bytemap.Table[uint32],
	meta *catalogMetadataSnapshot,
) (string, []string) {
	t, ok := lookupTableInfoByName(tables, tableIdx, refTable)
	if !ok {
		return refTable + "_pkey", nil
	}
	pkCols := tablePrimaryKeyColumns(t, meta)
	if len(refCols) == 0 || sameColumnSet(refCols, pkCols) {
		return refTable + "_pkey", pkCols
	}
	for _, u := range tableUniqueConstraints(t, meta) {
		if sameColumnSet(refCols, u.Columns) {
			return u.Name, u.Columns
		}
	}
	return refTable + "_pkey", pkCols
}

func buildVirtualCatalogTableWithMeta(
	tableName, database, user string,
	tables []sqldriver.TableInfo,
	views []sqldriver.ViewInfo,
	meta *catalogMetadataSnapshot,
) ([]column, catalogRowBuilder) {
	switch tableName {
	case "information_schema.tables":
		cols := textCols("table_catalog", "table_schema", "table_name", "table_type")
		b := newCatalogRowBuilder(len(cols), len(tables)+len(views))
		for _, t := range tables {
			if t.MaterializedView != nil {
				continue
			}
			b.addAll(database, "public", t.Name, "BASE TABLE")
		}
		for _, v := range views {
			b.addAll(database, "public", v.Name, "VIEW")
		}
		return cols, b
	case "information_schema.columns":
		cols := textCols("table_catalog", "table_schema", "table_name", "column_name", "ordinal_position", "column_default", "is_nullable", "data_type", "is_identity", "identity_generation", "is_generated", "generation_expression")
		colHint := 0
		for i := range tables {
			colHint += len(tables[i].Columns)
		}
		b := newCatalogRowBuilder(len(cols), colHint)
		for _, t := range tables {
			tm, hasTM := meta.tableByName(t.Name)
			for i, c := range t.Columns {
				colName := strings.TrimPrefix(c.Path, "/")
				var colDefault, idGen, genExpr string
				isIdentity := "NO"
				isGenerated := "NEVER"
				if hasTM {
					if cm, ok := tm.columnByName(colName); ok {
						colDefault = cm.DefaultSQL
						if cm.IsIdentity {
							isIdentity = "YES"
							idGen = cm.IdentityGeneration
						}
						if cm.IsGenerated {
							isGenerated = "ALWAYS"
							genExpr = cm.GenerationExpr
						}
					}
				}
				b.addAll(database, "public", t.Name, colName)
				b.addInt64(int64(i + 1))
				b.addOpt(colDefault, colDefault != "")
				b.addAll(boolWord(c.Required, "NO", "YES"), asciiLowerIfUpper(c.Types.String()), isIdentity)
				b.addOpt(idGen, idGen != "")
				b.add(isGenerated)
				b.addOpt(genExpr, genExpr != "")
			}
		}
		return cols, b
	case "information_schema.views":
		cols := textCols("table_catalog", "table_schema", "table_name", "view_definition")
		b := newCatalogRowBuilder(len(cols), len(views))
		for _, v := range views {
			b.addAll(database, "public", v.Name, v.Query)
		}
		return cols, b
	case "information_schema.table_constraints":
		cols := textCols("constraint_catalog", "constraint_schema", "constraint_name", "table_catalog", "table_schema", "table_name", "constraint_type", "is_deferrable", "initially_deferred", "enforced")
		b := newCatalogRowBuilder(len(cols), len(tables)*2)
		appendRow := func(cName, tName, cType string) {
			b.addAll(database, "public", cName, database, "public", tName, cType, "NO", "NO", "YES")
		}
		for _, t := range tables {
			if pkCols := tablePrimaryKeyColumns(t, meta); len(pkCols) > 0 {
				appendRow(t.Name+"_pkey", t.Name, "PRIMARY KEY")
			}
			for _, u := range tableUniqueConstraints(t, meta) {
				appendRow(u.Name, t.Name, "UNIQUE")
			}
			if tm, ok := meta.tableByName(t.Name); ok {
				for _, fk := range tm.ForeignKeys {
					appendRow(fk.Name, t.Name, "FOREIGN KEY")
				}
				for _, chk := range tm.Checks {
					appendRow(chk.Name, t.Name, "CHECK")
				}
			}
		}
		return cols, b
	case "information_schema.key_column_usage":
		cols := textCols("constraint_catalog", "constraint_schema", "constraint_name", "table_catalog", "table_schema", "table_name", "column_name", "ordinal_position", "position_in_unique_constraint")
		b := newCatalogRowBuilder(len(cols), len(tables)*2)
		appendKCU := func(cName, tName, colName string, ord int, posInUnique int, hasPos bool) {
			b.addAll(database, "public", cName, database, "public", tName, colName)
			b.addInt64(int64(ord))
			if hasPos {
				b.addInt64(int64(posInUnique))
			} else {
				b.addNull()
			}
		}
		tableIdx := buildTableNameIndex(tables)
		for _, t := range tables {
			if pkCols := tablePrimaryKeyColumns(t, meta); len(pkCols) > 0 {
				for i, col := range pkCols {
					appendKCU(t.Name+"_pkey", t.Name, col, i+1, 0, false)
				}
			}
			for _, u := range tableUniqueConstraints(t, meta) {
				for i, col := range u.Columns {
					appendKCU(u.Name, t.Name, col, i+1, 0, false)
				}
			}
			if tm, ok := meta.tableByName(t.Name); ok {
				for _, fk := range tm.ForeignKeys {
					_, refUniqueCols := resolveReferencedUniqueConstraint(fk.RefTable, fk.RefColumns, tables, tableIdx, meta)
					for i, col := range fk.Columns {
						pos := i + 1
						if i < len(fk.RefColumns) {
							if idx := slices.Index(refUniqueCols, fk.RefColumns[i]); idx >= 0 {
								pos = idx + 1
							}
						}
						appendKCU(fk.Name, t.Name, col, i+1, pos, true)
					}
				}
			}
		}
		return cols, b
	case "information_schema.referential_constraints":
		cols := textCols("constraint_catalog", "constraint_schema", "constraint_name", "unique_constraint_catalog", "unique_constraint_schema", "unique_constraint_name", "match_option", "update_rule", "delete_rule")
		if meta == nil {
			return cols, newCatalogRowBuilder(len(cols), 0)
		}
		tableIdx := buildTableNameIndex(tables)
		b := newCatalogRowBuilder(len(cols), len(tables))
		for _, t := range tables {
			tm, ok := meta.tableByName(t.Name)
			if !ok {
				continue
			}
			for _, fk := range tm.ForeignKeys {
				uniqName, _ := resolveReferencedUniqueConstraint(fk.RefTable, fk.RefColumns, tables, tableIdx, meta)
				b.addAll(database, "public", fk.Name, database, "public", uniqName, "NONE", fk.OnUpdate, fk.OnDelete)
			}
		}
		return cols, b
	case "pg_catalog.pg_tables", "pg_tables":
		cols := textCols("schemaname", "tablename", "tableowner", "hasindexes")
		b := newCatalogRowBuilder(len(cols), len(tables))
		for _, t := range tables {
			if t.MaterializedView != nil {
				continue
			}
			b.addAll("public", t.Name, user, boolWord(len(t.Indexes) > 0 || t.PrimaryKey != "", "true", "false"))
		}
		return cols, b
	case "pg_catalog.pg_views", "pg_views":
		cols := textCols("schemaname", "viewname", "viewowner", "definition")
		b := newCatalogRowBuilder(len(cols), len(views))
		for _, v := range views {
			b.addAll("public", v.Name, user, v.Query)
		}
		return cols, b
	case "pg_catalog.pg_matviews", "pg_matviews":
		cols := textCols("schemaname", "matviewname", "matviewowner", "tablespace", "hasindexes", "ispopulated", "definition")
		b := newCatalogRowBuilder(len(cols), 0)
		for _, t := range tables {
			if t.MaterializedView == nil {
				continue
			}
			b.addAll("public", t.Name, user)
			b.addNull()
			b.addAll(boolWord(len(t.Indexes) > 0, "true", "false"), boolWord(t.MaterializedView.Populated, "true", "false"), t.MaterializedView.Query)
		}
		return cols, b
	case "pg_catalog.pg_indexes", "pg_indexes":
		cols := textCols("schemaname", "tablename", "indexname", "indexdef")
		b := newCatalogRowBuilder(len(cols), len(tables))
		for _, t := range tables {
			for _, idx := range t.Indexes {
				paths := make([]string, len(idx.Paths))
				for i, p := range idx.Paths {
					paths[i] = strings.TrimPrefix(p, "/")
				}
				def := "CREATE INDEX " + idx.Name + " ON public." + t.Name + " (" + strings.Join(paths, ", ") + ")"
				b.addAll("public", t.Name, idx.Name, def)
			}
		}
		return cols, b
	default:
		return nil, catalogRowBuilder{}
	}
}
