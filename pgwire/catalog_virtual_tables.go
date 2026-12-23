package pgwire

import (
	"context"
	"errors"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// virtualCatalogShim answers ad-hoc SELECT queries against standard PostgreSQL
// catalog views (information_schema.tables, information_schema.columns,
// information_schema.views, information_schema.sequences,
// information_schema.table_constraints, information_schema.key_column_usage,
// information_schema.referential_constraints, pg_tables, pg_views, pg_indexes,
// pg_sequences, pg_stat_activity, pg_stat_statements) on the cold
// parse-failure path. It never runs on successful SQL queries.
func (s *session) virtualCatalogShim(
	text string,
	check func() error,
) (*fixedResult, bool, error) {
	if s.sql == nil || s.sql.State() != sqldriver.SessionIdle {
		return nil, false, nil
	}
	q, ok := parseVirtualCatalogQuery(text)
	if !ok {
		return nil, false, nil
	}
	if check != nil {
		if err := check(); err != nil {
			return nil, false, err
		}
	}
	result, ok, err := s.virtualCatalogRows(q, true)
	if ok && err == nil && q.table == "vibedb_jobs" {
		result.liveJobs = &q
	}
	return result, ok, err
}

func (s *session) virtualCatalogRows(q virtualCatalogQuery, describe bool) (*fixedResult, bool, error) {
	var allCols []column
	var allRows [][]*string
	switch q.table {
	case "vibedb_jobs":
		source, ok := s.sql.(interface {
			Jobs(context.Context) ([]sqldriver.JobInfo, error)
		})
		if !ok {
			return nil, false, nil
		}
		allCols = textCols("id", "table_name", "operation", "state", "kind", "progress")
		if describe {
			break
		}
		jobs, err := source.Jobs(s.operationContext())
		if err != nil {
			return nil, true, err
		}

		for _, job := range jobs {
			allRows = append(allRows, []*string{strPtr(strconv.FormatUint(job.ID, 10)), strPtr(job.Table), strPtr(job.Operation), strPtr(job.State), strPtr(job.Kind), strPtr(strconv.FormatUint(job.Progress, 10))})
		}
	case "pg_catalog.pg_stat_activity", "pg_stat_activity":
		allCols, allRows = buildStatActivityRows(s.server)
	case "pg_catalog.pg_stat_statements", "pg_stat_statements":
		allCols, allRows = buildStatStatementsRows(s.server)
	case "pg_catalog.pg_settings", "pg_settings":
		allCols, allRows = s.buildSettingsRows()
	case "pg_catalog.pg_db_role_setting", "pg_db_role_setting":
		var err error
		allCols, allRows, err = s.buildDBRoleSettingRows()
		if err != nil {
			return nil, true, err
		}
	case "pg_catalog.pg_sequences", "pg_sequences", "information_schema.sequences":
		meta := s.server.catalogMetaSnapshot()
		seqs := s.probeSequenceLastValues(meta)
		allCols, allRows = buildSequenceCatalogRows(q.table, s.database, s.user, seqs)
	default:
		tables, err := s.sql.Tables(s.operationContext())
		if err != nil {
			return nil, false, nil
		}
		var views []sqldriver.ViewInfo
		if lister, ok := s.sql.(interface {
			Views(context.Context) ([]sqldriver.ViewInfo, error)
		}); ok {
			if v, vErr := lister.Views(s.operationContext()); vErr == nil {
				views = v
			}
		}
		meta := s.server.catalogMetaSnapshot()
		allCols, allRows = buildVirtualCatalogRowsWithMeta(q.table, s.database, s.user, tables, views, meta)
	}
	if len(allCols) == 0 {
		return nil, false, nil
	}
	colIndex := make(map[string]int, len(allCols))
	for i, c := range allCols {
		colIndex[asciiLowerIfUpper(c.name)] = i
	}

	// Filter rows by WHERE predicates.
	filtered := make([][]*string, 0, len(allRows))
	for _, row := range allRows {
		match := true
		for _, pred := range q.preds {
			idx, exists := colIndex[pred.col]
			if !exists {
				return nil, false, nil
			}
			if pred.isNullCheck {
				isNull := row[idx] == nil
				if pred.negated {
					if isNull {
						match = false
						break
					}
				} else if !isNull {
					match = false
					break
				}
				continue
			}
			if row[idx] == nil {
				match = false
				break
			}
			val := *row[idx]
			if pred.negated {
				if val == pred.val {
					match = false
					break
				}
			} else {
				if val != pred.val {
					match = false
					break
				}
			}
		}
		if match {
			filtered = append(filtered, row)
		}
	}

	// Sort if ORDER BY was specified.
	if q.orderCol != "" {
		if idx, exists := colIndex[q.orderCol]; exists {
			mode := virtualCatalogSortMode(q.orderCol)
			sort.SliceStable(filtered, func(i, j int) bool {
				return compareVirtualCatalogCell(filtered[i][idx], filtered[j][idx], mode, q.orderDesc)
			})
		}
	}

	// Apply LIMIT.
	if q.limit >= 0 && q.limit < len(filtered) {
		filtered = filtered[:q.limit]
	}

	// Project columns.
	if q.star {
		return catalogResult(allCols, filtered), true, nil
	}
	projCols := make([]column, len(q.proj))
	projIdxs := make([]int, len(q.proj))
	for i, p := range q.proj {
		idx, exists := colIndex[p.col]
		if !exists {
			return nil, false, nil
		}
		projIdxs[i] = idx
		col := allCols[idx]
		if p.alias != "" {
			col.name = p.alias
		}
		projCols[i] = col
	}
	projRows := make([][]*string, len(filtered))
	for r, row := range filtered {
		out := make([]*string, len(projIdxs))
		for i, idx := range projIdxs {
			out[i] = row[idx]
		}
		projRows[r] = out
	}
	return catalogResult(projCols, projRows), true, nil
}

type virtualCatalogSortKind uint8

const (
	virtualSortString virtualCatalogSortKind = iota
	virtualSortInt64
	virtualSortFloat64
)

func virtualCatalogSortMode(col string) virtualCatalogSortKind {
	switch col {
	case "pid", "queryid", "calls", "rows",
		"ordinal_position", "position_in_unique_constraint",
		"start_value", "min_value", "max_value",
		"minimum_value", "maximum_value",
		"increment_by", "increment", "cache_size", "last_value",
		"numeric_precision":
		return virtualSortInt64
	case "total_exec_time", "min_exec_time", "max_exec_time", "mean_exec_time":
		return virtualSortFloat64
	default:
		return virtualSortString
	}
}

// compareVirtualCatalogCell defines a strict weak ordering over virtual catalog
// cells using column-typed comparisons so int64 columns (such as 64-bit queryid)
// never lose precision via float64 and mixed text values never create cycles.
func compareVirtualCatalogCell(ap, bp *string, mode virtualCatalogSortKind, desc bool) bool {
	var a, b string
	if ap != nil {
		a = *ap
	}
	if bp != nil {
		b = *bp
	}
	switch mode {
	case virtualSortInt64:
		ia, errA := strconv.ParseInt(a, 10, 64)
		ib, errB := strconv.ParseInt(b, 10, 64)
		if errA == nil && errB == nil {
			if desc {
				return ia > ib
			}
			return ia < ib
		}
		if (errA == nil) != (errB == nil) {
			if desc {
				return errA != nil
			}
			return errA == nil
		}
	case virtualSortFloat64:
		fa, errA := strconv.ParseFloat(a, 64)
		fb, errB := strconv.ParseFloat(b, 64)
		okA := errA == nil && !math.IsNaN(fa) && !math.IsInf(fa, 0)
		okB := errB == nil && !math.IsNaN(fb) && !math.IsInf(fb, 0)
		if okA && okB {
			if desc {
				return fa > fb
			}
			return fa < fb
		}
		if okA != okB {
			if desc {
				return !okA
			}
			return okA
		}
	}
	if desc {
		return a > b
	}
	return a < b
}

type virtualCatalogProj struct {
	col   string
	alias string
}

type virtualCatalogPred struct {
	col         string
	val         string
	negated     bool
	isNullCheck bool
}

type virtualCatalogQuery struct {
	table     string
	star      bool
	proj      []virtualCatalogProj
	preds     []virtualCatalogPred
	orderCol  string
	orderDesc bool
	limit     int
}

func normalizeVirtualCatalogTable(tok string) string {
	var stack [64]byte
	if len(tok) <= len(stack) {
		n := 0
		changed := false
		for i := 0; i < len(tok); i++ {
			c := tok[i]
			if c == '"' {
				changed = true
				continue
			}
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
				changed = true
			}
			stack[n] = c
			n++
		}
		if !changed {
			return tok
		}
		return string(stack[:n])
	}
	return strings.ToLower(strings.ReplaceAll(tok, `"`, ""))
}

func parseVirtualCatalogQuery(raw string) (virtualCatalogQuery, bool) {
	s := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(raw), ";"))
	if len(s) < 7 || !hasPrefixFoldASCIIUpper(s, "SELECT") || !isSQLSpace(s[6]) {
		return virtualCatalogQuery{}, false
	}
	fromIdx := findWordBoundaryFold(s, "FROM")
	if fromIdx < 0 {
		return virtualCatalogQuery{}, false
	}
	selectPart := strings.TrimSpace(s[len("SELECT"):fromIdx])
	rest := strings.TrimSpace(s[fromIdx+len("FROM"):])
	if selectPart == "" || rest == "" {
		return virtualCatalogQuery{}, false
	}

	// Extract table name (first token after FROM).
	tableEnd := strings.IndexAny(rest, " \t\n\r")
	var tableTok, tail string
	if tableEnd < 0 {
		tableTok = rest
	} else {
		tableTok = rest[:tableEnd]
		tail = strings.TrimSpace(rest[tableEnd:])
	}
	tableNorm := normalizeVirtualCatalogTable(tableTok)
	switch tableNorm {
	case "information_schema.tables",
		"information_schema.columns",
		"information_schema.views",
		"information_schema.sequences",
		"information_schema.table_constraints",
		"information_schema.key_column_usage",
		"information_schema.referential_constraints",
		"pg_catalog.pg_tables", "pg_tables",
		"pg_catalog.pg_views", "pg_views",
		"pg_catalog.pg_matviews", "pg_matviews",
		"pg_catalog.pg_indexes", "pg_indexes",
		"pg_catalog.pg_sequences", "pg_sequences",
		"vibedb_jobs", "pg_catalog.pg_stat_activity", "pg_stat_activity",
		"pg_catalog.pg_stat_statements", "pg_stat_statements",
		"pg_catalog.pg_settings", "pg_settings",
		"pg_catalog.pg_db_role_setting", "pg_db_role_setting":
	default:
		return virtualCatalogQuery{}, false
	}

	// Strip optional table alias before WHERE / ORDER BY / LIMIT.
	if tail != "" && !hasPrefixFoldASCIIUpper(tail, "WHERE ") &&
		!hasPrefixFoldASCIIUpper(tail, "ORDER ") && !hasPrefixFoldASCIIUpper(tail, "LIMIT ") {
		if hasPrefixFoldASCIIUpper(tail, "AS ") {
			tail = strings.TrimSpace(tail[3:])
		}
		if sp := strings.IndexAny(tail, " \t\n\r"); sp < 0 {
			tail = ""
		} else {
			tail = strings.TrimSpace(tail[sp:])
		}
	}

	q := virtualCatalogQuery{table: tableNorm, limit: -1}
	if selectPart == "*" || strings.HasSuffix(selectPart, ".*") {
		q.star = true
	} else {
		for _, item := range strings.Split(selectPart, ",") {
			item = strings.TrimSpace(item)
			if item == "" {
				return virtualCatalogQuery{}, false
			}
			var colExpr, alias string
			if asIdx := findWordBoundaryFold(item, "AS"); asIdx >= 0 {
				colExpr = strings.TrimSpace(item[:asIdx])
				alias = strings.Trim(strings.TrimSpace(item[asIdx+2:]), `"`)
			} else if parts := strings.Fields(item); len(parts) == 2 {
				colExpr = parts[0]
				alias = strings.Trim(parts[1], `"`)
			} else {
				colExpr = item
			}
			if dot := strings.LastIndexByte(colExpr, '.'); dot >= 0 {
				colExpr = colExpr[dot+1:]
			}
			colExpr = asciiLowerIfUpper(strings.Trim(colExpr, `"`))
			q.proj = append(q.proj, virtualCatalogProj{col: colExpr, alias: alias})
		}
	}

	// Parse optional WHERE, ORDER BY, LIMIT clauses.
	var wherePart, orderPart, limitPart string
	orderIdx := findWordBoundaryFold(tail, "ORDER")
	limitIdx := findWordBoundaryFold(tail, "LIMIT")
	if len(tail) >= 6 && hasPrefixFoldASCIIUpper(tail, "WHERE") && isSQLSpace(tail[5]) {
		end := len(tail)
		if orderIdx >= 0 && orderIdx < end {
			end = orderIdx
		}
		if limitIdx >= 0 && limitIdx < end {
			end = limitIdx
		}
		wherePart = strings.TrimSpace(tail[5:end])
	}
	if orderIdx >= 0 {
		end := len(tail)
		if limitIdx >= 0 && limitIdx > orderIdx {
			end = limitIdx
		}
		orderPart = strings.TrimSpace(tail[orderIdx+5 : end])
		if hasPrefixFoldASCIIUpper(orderPart, "BY ") {
			orderPart = strings.TrimSpace(orderPart[3:])
		}
	}
	if limitIdx >= 0 {
		limitPart = strings.TrimSpace(tail[limitIdx+5:])
	}

	if wherePart != "" {
		// Split simple AND clauses.
		for _, clause := range splitTopLevelAND(wherePart) {
			clause = strings.TrimSpace(clause)
			if clause == "" {
				continue
			}
			if hasSuffixFoldASCIIUpper(clause, " IS NOT NULL") {
				col := strings.TrimSpace(clause[:len(clause)-len(" IS NOT NULL")])
				if dot := strings.LastIndexByte(col, '.'); dot >= 0 {
					col = col[dot+1:]
				}
				col = asciiLowerIfUpper(strings.Trim(col, `"`))
				q.preds = append(q.preds, virtualCatalogPred{col: col, isNullCheck: true, negated: true})
				continue
			}
			if hasSuffixFoldASCIIUpper(clause, " IS NULL") {
				col := strings.TrimSpace(clause[:len(clause)-len(" IS NULL")])
				if dot := strings.LastIndexByte(col, '.'); dot >= 0 {
					col = col[dot+1:]
				}
				col = asciiLowerIfUpper(strings.Trim(col, `"`))
				q.preds = append(q.preds, virtualCatalogPred{col: col, isNullCheck: true})
				continue
			}
			var col, val string
			var negated bool
			if idx := strings.Index(clause, "<>"); idx >= 0 {
				col, val, negated = strings.TrimSpace(clause[:idx]), strings.TrimSpace(clause[idx+2:]), true
			} else if idx := strings.Index(clause, "!="); idx >= 0 {
				col, val, negated = strings.TrimSpace(clause[:idx]), strings.TrimSpace(clause[idx+2:]), true
			} else if idx := strings.IndexByte(clause, '='); idx >= 0 {
				col, val = strings.TrimSpace(clause[:idx]), strings.TrimSpace(clause[idx+1:])
			} else {
				return virtualCatalogQuery{}, false
			}
			if len(val) >= 2 && val[0] == '\'' && val[len(val)-1] == '\'' {
				val = strings.ReplaceAll(val[1:len(val)-1], "''", "'")
			} else if eqFoldASCIIUpper(val, "TRUE") {
				val = "true"
			} else if eqFoldASCIIUpper(val, "FALSE") {
				val = "false"
			} else if _, err := strconv.ParseInt(val, 10, 64); err != nil {
				return virtualCatalogQuery{}, false
			}
			if dot := strings.LastIndexByte(col, '.'); dot >= 0 {
				col = col[dot+1:]
			}
			col = asciiLowerIfUpper(strings.Trim(col, `"`))
			q.preds = append(q.preds, virtualCatalogPred{col: col, val: val, negated: negated})
		}
	}
	if orderPart != "" {
		first := orderPart
		if comma := strings.IndexByte(orderPart, ','); comma >= 0 {
			first = orderPart[:comma]
		}
		fields := strings.Fields(first)
		if len(fields) >= 1 {
			col := fields[0]
			if dot := strings.LastIndexByte(col, '.'); dot >= 0 {
				col = col[dot+1:]
			}
			q.orderCol = asciiLowerIfUpper(strings.Trim(col, `"`))
			if len(fields) >= 2 && eqFoldASCIIUpper(fields[1], "DESC") {
				q.orderDesc = true
			}
		}
	}
	if limitPart != "" {
		n, err := strconv.Atoi(strings.Fields(limitPart)[0])
		if err != nil || n < 0 {
			return virtualCatalogQuery{}, false
		}
		q.limit = n
	}
	return q, true
}

func findWordBoundaryFold(s, upperWord string) int {
	n := len(upperWord)
	for i := 0; i+n <= len(s); i++ {
		if !eqFoldASCIIUpper(s[i:i+n], upperWord) {
			continue
		}
		leftOK := i == 0 || isSQLSpace(s[i-1])
		rightOK := i+n == len(s) || isSQLSpace(s[i+n])
		if leftOK && rightOK {
			return i
		}
	}
	return -1
}

func isSQLSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r'
}

func splitTopLevelAND(s string) []string {
	var out []string
	inQuote := false
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '\'' {
			inQuote = !inQuote
			continue
		}
		if !inQuote && i+5 <= len(s) && isSQLSpace(s[i]) && eqFoldASCIIUpper(s[i+1:i+4], "AND") && isSQLSpace(s[i+4]) {
			out = append(out, s[start:i])
			start = i + 5
			i += 4
		}
	}
	out = append(out, s[start:])
	return out
}

func buildStatActivityRows(srv *Server) ([]column, [][]*string) {
	cols := textCols("pid", "datname", "usename", "application_name", "client_addr", "backend_start", "state", "query")
	if srv == nil {
		return cols, nil
	}
	snaps := srv.activitySnapshot()
	rows := make([][]*string, 0, len(snaps))
	for _, a := range snaps {
		rows = append(rows, []*string{
			strPtr(strconv.FormatInt(int64(a.pid), 10)),
			strPtr(a.datname),
			strPtr(a.usename),
			strPtr(a.appName),
			strPtr(a.clientAddr),
			strPtr(a.backendStart),
			strPtr(a.state),
			strPtr(a.query),
		})
	}
	return cols, rows
}

func buildStatStatementsRows(srv *Server) ([]column, [][]*string) {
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
		return cols, nil
	}
	snaps := srv.statementStatsSnapshot()
	rows := make([][]*string, 0, len(snaps))
	for _, st := range snaps {
		rows = append(rows, []*string{
			strPtr(strconv.FormatInt(st.queryID, 10)),
			strPtr(st.datname),
			strPtr(st.usename),
			strPtr(strconv.FormatUint(st.calls, 10)),
			strPtr(strconv.FormatFloat(st.totalExecTime, 'f', 3, 64)),
			strPtr(strconv.FormatFloat(st.minExecTime, 'f', 3, 64)),
			strPtr(strconv.FormatFloat(st.maxExecTime, 'f', 3, 64)),
			strPtr(strconv.FormatFloat(st.meanExecTime, 'f', 3, 64)),
			strPtr(strconv.FormatInt(st.rows, 10)),
			strPtr(st.query),
		})
	}
	return cols, rows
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
	cell := rows.Cell(0)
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
				cell := rows.Cell(0)
				val, ok := cell.Int64()
				if !ok && !cell.IsNull() {
					if parsed, pErr := strconv.ParseInt(strings.TrimSpace(string(cell.JSON())), 10, 64); pErr == nil {
						val, ok = parsed, true
					}
				}
				if ok {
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

func buildSequenceCatalogRows(
	tableName, database, user string,
	seqs []catalogSequenceMeta,
) ([]column, [][]*string) {
	switch tableName {
	case "pg_catalog.pg_sequences", "pg_sequences":
		cols := textCols(
			"schemaname",
			"sequencename",
			"sequenceowner",
			"data_type",
			"start_value",
			"min_value",
			"max_value",
			"increment_by",
			"cycle",
			"cache_size",
			"last_value",
		)
		rows := make([][]*string, 0, len(seqs))
		for _, seq := range seqs {
			cycleStr := "false"
			if seq.Cycle {
				cycleStr = "true"
			}
			var lastPtr *string
			if seq.HasLast {
				lastPtr = strPtr(strconv.FormatInt(seq.LastValue, 10))
			}
			rows = append(rows, []*string{
				strPtr("public"),
				strPtr(seq.Name),
				strPtr(user),
				strPtr(seq.DataType),
				strPtr(strconv.FormatInt(seq.StartValue, 10)),
				strPtr(strconv.FormatInt(seq.MinValue, 10)),
				strPtr(strconv.FormatInt(seq.MaxValue, 10)),
				strPtr(strconv.FormatInt(seq.IncrementBy, 10)),
				strPtr(cycleStr),
				strPtr(strconv.FormatInt(seq.CacheSize, 10)),
				lastPtr,
			})
		}
		return cols, rows
	case "information_schema.sequences":
		cols := textCols(
			"sequence_catalog",
			"sequence_schema",
			"sequence_name",
			"data_type",
			"numeric_precision",
			"numeric_precision_radix",
			"numeric_scale",
			"start_value",
			"minimum_value",
			"maximum_value",
			"increment",
			"cycle_option",
		)
		rows := make([][]*string, 0, len(seqs))
		for _, seq := range seqs {
			cycleOpt := "NO"
			if seq.Cycle {
				cycleOpt = "YES"
			}
			rows = append(rows, []*string{
				strPtr(database),
				strPtr("public"),
				strPtr(seq.Name),
				strPtr(seq.DataType),
				strPtr(catalogSequenceNumericPrecision(seq.DataType)),
				strPtr("2"),
				strPtr("0"),
				strPtr(strconv.FormatInt(seq.StartValue, 10)),
				strPtr(strconv.FormatInt(seq.MinValue, 10)),
				strPtr(strconv.FormatInt(seq.MaxValue, 10)),
				strPtr(strconv.FormatInt(seq.IncrementBy, 10)),
				strPtr(cycleOpt),
			})
		}
		return cols, rows
	default:
		return nil, nil
	}
}

func buildVirtualCatalogRows(
	tableName, database, user string,
	tables []sqldriver.TableInfo,
	views []sqldriver.ViewInfo,
) ([]column, [][]*string) {
	return buildVirtualCatalogRowsWithMeta(tableName, database, user, tables, views, nil)
}

func tablePrimaryKeyColumns(t sqldriver.TableInfo, meta *catalogMetadataSnapshot) []string {
	if meta != nil {
		if tm, ok := meta.tables[t.Name]; ok && len(tm.PrimaryKey) > 0 {
			return tm.PrimaryKey
		}
	}
	if t.PrimaryKey != "" {
		return []string{strings.TrimPrefix(t.PrimaryKey, "/")}
	}
	return nil
}

func tableUniqueConstraints(t sqldriver.TableInfo, meta *catalogMetadataSnapshot) []catalogUniqueMeta {
	var out []catalogUniqueMeta
	seenCols := make(map[string]struct{})
	if meta != nil {
		if tm, ok := meta.tables[t.Name]; ok {
			for _, u := range tm.Uniques {
				key := strings.Join(u.Columns, "\x00")
				seenCols[key] = struct{}{}
				out = append(out, u)
			}
		}
	}
	for _, idx := range t.Indexes {
		if !idx.Unique {
			continue
		}
		cols := make([]string, len(idx.Paths))
		for i, p := range idx.Paths {
			cols[i] = strings.TrimPrefix(p, "/")
		}
		key := strings.Join(cols, "\x00")
		if _, exists := seenCols[key]; exists {
			continue
		}
		seenCols[key] = struct{}{}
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

func resolveReferencedUniqueConstraint(
	refTable string,
	refCols []string,
	tableByName map[string]sqldriver.TableInfo,
	meta *catalogMetadataSnapshot,
) (string, []string) {
	t, ok := tableByName[refTable]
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

func buildVirtualCatalogRowsWithMeta(
	tableName, database, user string,
	tables []sqldriver.TableInfo,
	views []sqldriver.ViewInfo,
	meta *catalogMetadataSnapshot,
) ([]column, [][]*string) {
	switch tableName {
	case "information_schema.tables":
		cols := textCols("table_catalog", "table_schema", "table_name", "table_type")
		rows := make([][]*string, 0, len(tables)+len(views))
		for _, t := range tables {
			if t.MaterializedView != nil {
				continue
			}
			rows = append(rows, []*string{strPtr(database), strPtr("public"), strPtr(t.Name), strPtr("BASE TABLE")})
		}
		for _, v := range views {
			rows = append(rows, []*string{strPtr(database), strPtr("public"), strPtr(v.Name), strPtr("VIEW")})
		}
		return cols, rows
	case "information_schema.columns":
		cols := textCols(
			"table_catalog",
			"table_schema",
			"table_name",
			"column_name",
			"ordinal_position",
			"column_default",
			"is_nullable",
			"data_type",
			"is_identity",
			"identity_generation",
			"is_generated",
			"generation_expression",
		)
		var rows [][]*string
		for _, t := range tables {
			var tm catalogTableMeta
			hasTM := false
			if meta != nil {
				tm, hasTM = meta.tables[t.Name]
			}
			for i, c := range t.Columns {
				nullable := "YES"
				if c.Required {
					nullable = "NO"
				}
				colName := strings.TrimPrefix(c.Path, "/")
				var colDefault, idGen, genExpr *string
				isIdentity := "NO"
				isGenerated := "NEVER"
				if hasTM {
					if cm, ok := tm.Columns[colName]; ok {
						if cm.DefaultSQL != "" {
							colDefault = strPtr(cm.DefaultSQL)
						}
						if cm.IsIdentity {
							isIdentity = "YES"
							if cm.IdentityGeneration != "" {
								idGen = strPtr(cm.IdentityGeneration)
							}
						}
						if cm.IsGenerated {
							isGenerated = "ALWAYS"
							if cm.GenerationExpr != "" {
								genExpr = strPtr(cm.GenerationExpr)
							}
						}
					}
				}
				rows = append(rows, []*string{
					strPtr(database),
					strPtr("public"),
					strPtr(t.Name),
					strPtr(colName),
					strPtr(strconv.Itoa(i + 1)),
					colDefault,
					strPtr(nullable),
					strPtr(asciiLowerIfUpper(c.Types.String())),
					strPtr(isIdentity),
					idGen,
					strPtr(isGenerated),
					genExpr,
				})
			}
		}
		return cols, rows
	case "information_schema.views":
		cols := textCols("table_catalog", "table_schema", "table_name", "view_definition")
		rows := make([][]*string, 0, len(views))
		for _, v := range views {
			rows = append(rows, []*string{strPtr(database), strPtr("public"), strPtr(v.Name), strPtr(v.Query)})
		}
		return cols, rows
	case "information_schema.table_constraints":
		cols := textCols(
			"constraint_catalog",
			"constraint_schema",
			"constraint_name",
			"table_catalog",
			"table_schema",
			"table_name",
			"constraint_type",
			"is_deferrable",
			"initially_deferred",
			"enforced",
		)
		var rows [][]*string
		appendRow := func(cName, tName, cType string) {
			rows = append(rows, []*string{
				strPtr(database),
				strPtr("public"),
				strPtr(cName),
				strPtr(database),
				strPtr("public"),
				strPtr(tName),
				strPtr(cType),
				strPtr("NO"),
				strPtr("NO"),
				strPtr("YES"),
			})
		}
		for _, t := range tables {
			if pkCols := tablePrimaryKeyColumns(t, meta); len(pkCols) > 0 {
				appendRow(t.Name+"_pkey", t.Name, "PRIMARY KEY")
			}
			for _, u := range tableUniqueConstraints(t, meta) {
				appendRow(u.Name, t.Name, "UNIQUE")
			}
			if meta != nil {
				if tm, ok := meta.tables[t.Name]; ok {
					for _, fk := range tm.ForeignKeys {
						appendRow(fk.Name, t.Name, "FOREIGN KEY")
					}
					for _, chk := range tm.Checks {
						appendRow(chk.Name, t.Name, "CHECK")
					}
				}
			}
		}
		return cols, rows
	case "information_schema.key_column_usage":
		cols := textCols(
			"constraint_catalog",
			"constraint_schema",
			"constraint_name",
			"table_catalog",
			"table_schema",
			"table_name",
			"column_name",
			"ordinal_position",
			"position_in_unique_constraint",
		)
		var rows [][]*string
		appendKCU := func(cName, tName, colName string, ord int, posInUnique *string) {
			rows = append(rows, []*string{
				strPtr(database),
				strPtr("public"),
				strPtr(cName),
				strPtr(database),
				strPtr("public"),
				strPtr(tName),
				strPtr(colName),
				strPtr(strconv.Itoa(ord)),
				posInUnique,
			})
		}
		tableByName := make(map[string]sqldriver.TableInfo, len(tables))
		for _, t := range tables {
			tableByName[t.Name] = t
		}
		for _, t := range tables {
			if pkCols := tablePrimaryKeyColumns(t, meta); len(pkCols) > 0 {
				for i, col := range pkCols {
					appendKCU(t.Name+"_pkey", t.Name, col, i+1, nil)
				}
			}
			for _, u := range tableUniqueConstraints(t, meta) {
				for i, col := range u.Columns {
					appendKCU(u.Name, t.Name, col, i+1, nil)
				}
			}
			if meta != nil {
				if tm, ok := meta.tables[t.Name]; ok {
					for _, fk := range tm.ForeignKeys {
						_, refUniqueCols := resolveReferencedUniqueConstraint(fk.RefTable, fk.RefColumns, tableByName, meta)
						for i, col := range fk.Columns {
							pos := i + 1
							if i < len(fk.RefColumns) {
								if idx := slices.Index(refUniqueCols, fk.RefColumns[i]); idx >= 0 {
									pos = idx + 1
								}
							}
							appendKCU(fk.Name, t.Name, col, i+1, strPtr(strconv.Itoa(pos)))
						}
					}
				}
			}
		}
		return cols, rows
	case "information_schema.referential_constraints":
		cols := textCols(
			"constraint_catalog",
			"constraint_schema",
			"constraint_name",
			"unique_constraint_catalog",
			"unique_constraint_schema",
			"unique_constraint_name",
			"match_option",
			"update_rule",
			"delete_rule",
		)
		if meta == nil {
			return cols, nil
		}
		tableByName := make(map[string]sqldriver.TableInfo, len(tables))
		for _, t := range tables {
			tableByName[t.Name] = t
		}
		var rows [][]*string
		for _, t := range tables {
			tm, ok := meta.tables[t.Name]
			if !ok {
				continue
			}
			for _, fk := range tm.ForeignKeys {
				uniqName, _ := resolveReferencedUniqueConstraint(fk.RefTable, fk.RefColumns, tableByName, meta)
				rows = append(rows, []*string{
					strPtr(database),
					strPtr("public"),
					strPtr(fk.Name),
					strPtr(database),
					strPtr("public"),
					strPtr(uniqName),
					strPtr("NONE"),
					strPtr(fk.OnUpdate),
					strPtr(fk.OnDelete),
				})
			}
		}
		return cols, rows
	case "pg_catalog.pg_tables", "pg_tables":
		cols := textCols("schemaname", "tablename", "tableowner", "hasindexes")
		rows := make([][]*string, 0, len(tables))
		for _, t := range tables {
			if t.MaterializedView != nil {
				continue
			}
			hasIdx := "false"
			if len(t.Indexes) > 0 || t.PrimaryKey != "" {
				hasIdx = "true"
			}
			rows = append(rows, []*string{strPtr("public"), strPtr(t.Name), strPtr(user), strPtr(hasIdx)})
		}
		return cols, rows
	case "pg_catalog.pg_views", "pg_views":
		cols := textCols("schemaname", "viewname", "viewowner", "definition")
		rows := make([][]*string, 0, len(views))
		for _, v := range views {
			rows = append(rows, []*string{strPtr("public"), strPtr(v.Name), strPtr(user), strPtr(v.Query)})
		}
		return cols, rows
	case "pg_catalog.pg_matviews", "pg_matviews":
		cols := textCols("schemaname", "matviewname", "matviewowner", "tablespace", "hasindexes", "ispopulated", "definition")
		var rows [][]*string
		for _, t := range tables {
			if t.MaterializedView == nil {
				continue
			}
			hasIdx := "false"
			if len(t.Indexes) > 0 {
				hasIdx = "true"
			}
			populated := "false"
			if t.MaterializedView.Populated {
				populated = "true"
			}
			rows = append(rows, []*string{
				strPtr("public"),
				strPtr(t.Name),
				strPtr(user),
				nil,
				strPtr(hasIdx),
				strPtr(populated),
				strPtr(t.MaterializedView.Query),
			})
		}
		return cols, rows
	case "pg_catalog.pg_indexes", "pg_indexes":
		cols := textCols("schemaname", "tablename", "indexname", "indexdef")
		var rows [][]*string
		for _, t := range tables {
			for _, idx := range t.Indexes {
				paths := make([]string, len(idx.Paths))
				for i, p := range idx.Paths {
					paths[i] = strings.TrimPrefix(p, "/")
				}
				def := "CREATE INDEX " + idx.Name + " ON public." + t.Name + " (" + strings.Join(paths, ", ") + ")"
				rows = append(rows, []*string{strPtr("public"), strPtr(t.Name), strPtr(idx.Name), strPtr(def)})
			}
		}
		return cols, rows
	default:
		return nil, nil
	}
}
