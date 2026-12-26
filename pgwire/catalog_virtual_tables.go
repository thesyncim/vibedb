package pgwire

import (
	"context"
	"errors"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// catalogRowBuilder stores text result cells in parallel contiguous value and
// validity slices so virtual catalog and psql shim builders avoid per-cell heap
// string pointers and per-row []*string slice allocations while constructing
// rows. materialize() points directly into vals without copying strings.
type catalogRowBuilder struct {
	ncols int
	vals  []string
	valid []bool
}

func newCatalogRowBuilder(ncols, rowHint int) catalogRowBuilder {
	if rowHint > 0 && ncols > 0 {
		capCells := ncols * rowHint
		return catalogRowBuilder{
			ncols: ncols,
			vals:  make([]string, 0, capCells),
			valid: make([]bool, 0, capCells),
		}
	}
	return catalogRowBuilder{ncols: ncols}
}

func (b *catalogRowBuilder) rowCount() int {
	if b.ncols <= 0 {
		return 0
	}
	return len(b.vals) / b.ncols
}

func (b *catalogRowBuilder) add(val string) {
	b.vals = append(b.vals, val)
	b.valid = append(b.valid, true)
}

func (b *catalogRowBuilder) addNull() {
	b.vals = append(b.vals, "")
	b.valid = append(b.valid, false)
}

func (b *catalogRowBuilder) addOpt(val string, valid bool) {
	if valid {
		b.vals = append(b.vals, val)
		b.valid = append(b.valid, true)
	} else {
		b.vals = append(b.vals, "")
		b.valid = append(b.valid, false)
	}
}

func (b *catalogRowBuilder) addBool(v bool) {
	if v {
		b.add("t")
	} else {
		b.add("f")
	}
}

func (b *catalogRowBuilder) addInt64(n int64) {
	b.add(strconv.FormatInt(n, 10))
}

func (b *catalogRowBuilder) addUint64(n uint64) {
	b.add(strconv.FormatUint(n, 10))
}

type catalogCell struct {
	val   string
	valid bool
}

func (b *catalogRowBuilder) cell(row, col int) catalogCell {
	idx := row*b.ncols + col
	return catalogCell{val: b.vals[idx], valid: b.valid[idx]}
}

// materialize packs all rows by pointing directly into the contiguous vals
// slice (zero string copy, 2 heap allocations for ptrs + row headers).
func (b *catalogRowBuilder) materialize() [][]*string {
	nrows := b.rowCount()
	if nrows == 0 {
		return nil
	}
	total := nrows * b.ncols
	ptrs := make([]*string, total)
	rows := make([][]*string, nrows)
	for i := range total {
		if b.valid[i] {
			ptrs[i] = &b.vals[i]
		}
	}
	for r := range nrows {
		off := r * b.ncols
		rows[r] = ptrs[off : off+b.ncols : off+b.ncols]
	}
	return rows
}

func (b *catalogRowBuilder) materializeSelected(rowIdxs, projIdxs []int) [][]*string {
	nrows := len(rowIdxs)
	ncols := len(projIdxs)
	if nrows == 0 {
		return nil
	}
	total := nrows * ncols
	ptrs := make([]*string, total)
	rows := make([][]*string, nrows)
	pos := 0
	for r, ri := range rowIdxs {
		base := ri * b.ncols
		for _, ci := range projIdxs {
			idx := base + ci
			if b.valid[idx] {
				ptrs[pos] = &b.vals[idx]
			}
			pos++
		}
		off := r * ncols
		rows[r] = ptrs[off : off+ncols : off+ncols]
	}
	return rows
}

func findCatalogColIndex(cols []column, name string) (int, bool) {
	for i := range cols {
		if eqFoldASCIIUpper(cols[i].name, name) || asciiLowerIfUpper(cols[i].name) == name {
			return i, true
		}
	}
	return -1, false
}

func resolveCatalogProjection(allCols []column, q *virtualCatalogQuery) ([]column, []int, bool) {
	if q.star {
		idxs := make([]int, len(allCols))
		for i := range idxs {
			idxs[i] = i
		}
		return allCols, idxs, true
	}
	projCols := make([]column, len(q.proj))
	projIdxs := make([]int, len(q.proj))
	for i, p := range q.proj {
		idx, exists := findCatalogColIndex(allCols, p.col)
		if !exists {
			return nil, nil, false
		}
		projIdxs[i] = idx
		col := allCols[idx]
		if p.alias != "" {
			col.name = p.alias
		}
		projCols[i] = col
	}
	return projCols, projIdxs, true
}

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
	var table catalogRowBuilder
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
			table = newCatalogRowBuilder(len(allCols), 0)
			break
		}
		jobs, err := source.Jobs(s.operationContext())
		if err != nil {
			return nil, true, err
		}
		table = newCatalogRowBuilder(len(allCols), len(jobs))
		for _, job := range jobs {
			table.addUint64(job.ID)
			table.add(job.Table)
			table.add(job.Operation)
			table.add(job.State)
			table.add(job.Kind)
			table.addUint64(job.Progress)
		}
	case "pg_catalog.pg_stat_activity", "pg_stat_activity":
		allCols, table = buildStatActivityTable(s.server)
	case "pg_catalog.pg_stat_statements", "pg_stat_statements":
		allCols, table = buildStatStatementsTable(s.server)
	case "pg_catalog.pg_settings", "pg_settings":
		cols, rows := s.buildSettingsRows()
		return filterSortProjectFixedRows(cols, rows, &q)
	case "pg_catalog.pg_db_role_setting", "pg_db_role_setting":
		cols, rows, err := s.buildDBRoleSettingRows()
		if err != nil {
			return nil, true, err
		}
		return filterSortProjectFixedRows(cols, rows, &q)
	case "pg_catalog.pg_sequences", "pg_sequences", "information_schema.sequences":
		meta := s.server.catalogMetaSnapshot()
		seqs := s.probeSequenceLastValues(meta)
		allCols, table = buildSequenceCatalogTable(q.table, s.database, s.user, seqs)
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
		allCols, table = buildVirtualCatalogTableWithMeta(q.table, s.database, s.user, tables, views, meta)
	}
	if len(allCols) == 0 {
		return nil, false, nil
	}

	predIdxs := make([]int, len(q.preds))
	for i, pred := range q.preds {
		idx, exists := findCatalogColIndex(allCols, pred.col)
		if !exists {
			return nil, false, nil
		}
		predIdxs[i] = idx
	}

	nrows := table.rowCount()
	matched := make([]int, 0, nrows)
	for r := range nrows {
		ok := true
		for pi, pred := range q.preds {
			c := table.cell(r, predIdxs[pi])
			if pred.isNullCheck {
				if pred.negated == !c.valid {
					ok = false
					break
				}
				continue
			}
			if !c.valid || (pred.negated && c.val == pred.val) || (!pred.negated && c.val != pred.val) {
				ok = false
				break
			}
		}
		if ok {
			matched = append(matched, r)
		}
	}

	if q.orderCol != "" {
		if idx, exists := findCatalogColIndex(allCols, q.orderCol); exists {
			mode := virtualCatalogSortMode(q.orderCol)
			sort.SliceStable(matched, func(i, j int) bool {
				return compareVirtualCatalogCellVal(table.cell(matched[i], idx), table.cell(matched[j], idx), mode, q.orderDesc)
			})
		}
	}

	if q.limit >= 0 && q.limit < len(matched) {
		matched = matched[:q.limit]
	}

	projCols, projIdxs, ok := resolveCatalogProjection(allCols, &q)
	if !ok {
		return nil, false, nil
	}
	return catalogResult(projCols, table.materializeSelected(matched, projIdxs)), true, nil
}

func filterSortProjectFixedRows(allCols []column, allRows [][]*string, q *virtualCatalogQuery) (*fixedResult, bool, error) {
	if len(allCols) == 0 {
		return nil, false, nil
	}
	predIdxs := make([]int, len(q.preds))
	for i, pred := range q.preds {
		idx, exists := findCatalogColIndex(allCols, pred.col)
		if !exists {
			return nil, false, nil
		}
		predIdxs[i] = idx
	}
	filtered := make([][]*string, 0, len(allRows))
	for _, row := range allRows {
		match := true
		for pi, pred := range q.preds {
			idx := predIdxs[pi]
			if pred.isNullCheck {
				isNull := row[idx] == nil
				if pred.negated == isNull {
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
			if (pred.negated && val == pred.val) || (!pred.negated && val != pred.val) {
				match = false
				break
			}
		}
		if match {
			filtered = append(filtered, row)
		}
	}
	if q.orderCol != "" {
		if idx, exists := findCatalogColIndex(allCols, q.orderCol); exists {
			mode := virtualCatalogSortMode(q.orderCol)
			sort.SliceStable(filtered, func(i, j int) bool {
				return compareVirtualCatalogCell(filtered[i][idx], filtered[j][idx], mode, q.orderDesc)
			})
		}
	}
	if q.limit >= 0 && q.limit < len(filtered) {
		filtered = filtered[:q.limit]
	}
	if q.star {
		return catalogResult(allCols, filtered), true, nil
	}
	projCols, projIdxs, ok := resolveCatalogProjection(allCols, q)
	if !ok {
		return nil, false, nil
	}
	projRows := make([][]*string, len(filtered))
	ptrs := make([]*string, len(filtered)*len(projIdxs))
	for r, row := range filtered {
		off := r * len(projIdxs)
		out := ptrs[off : off+len(projIdxs) : off+len(projIdxs)]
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
func compareVirtualCatalogCellVal(ac, bc catalogCell, mode virtualCatalogSortKind, desc bool) bool {
	var a, b string
	if ac.valid {
		a = ac.val
	}
	if bc.valid {
		b = bc.val
	}
	return compareVirtualCatalogStrings(a, b, mode, desc)
}

func compareVirtualCatalogCell(ap, bp *string, mode virtualCatalogSortKind, desc bool) bool {
	var a, b string
	if ap != nil {
		a = *ap
	}
	if bp != nil {
		b = *bp
	}
	return compareVirtualCatalogStrings(a, b, mode, desc)
}

func compareVirtualCatalogStrings(a, b string, mode virtualCatalogSortKind, desc bool) bool {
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

func buildStatActivityTable(srv *Server) ([]column, catalogRowBuilder) {
	cols := textCols("pid", "datname", "usename", "application_name", "client_addr", "backend_start", "state", "query")
	if srv == nil {
		return cols, newCatalogRowBuilder(len(cols), 0)
	}
	snaps := srv.activitySnapshot()
	b := newCatalogRowBuilder(len(cols), len(snaps))
	for _, a := range snaps {
		b.addInt64(int64(a.pid))
		b.add(a.datname)
		b.add(a.usename)
		b.add(a.appName)
		b.add(a.clientAddr)
		b.add(a.backendStart)
		b.add(a.state)
		b.add(a.query)
	}
	return cols, b
}

func buildStatStatementsTable(srv *Server) ([]column, catalogRowBuilder) {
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
		b.add(st.datname)
		b.add(st.usename)
		b.addUint64(st.calls)
		b.add(strconv.FormatFloat(st.totalExecTime, 'f', 3, 64))
		b.add(strconv.FormatFloat(st.minExecTime, 'f', 3, 64))
		b.add(strconv.FormatFloat(st.maxExecTime, 'f', 3, 64))
		b.add(strconv.FormatFloat(st.meanExecTime, 'f', 3, 64))
		b.addInt64(st.rows)
		b.add(st.query)
	}
	return cols, b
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

func buildSequenceCatalogTable(
	tableName, database, user string,
	seqs []catalogSequenceMeta,
) ([]column, catalogRowBuilder) {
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
		b := newCatalogRowBuilder(len(cols), len(seqs))
		for _, seq := range seqs {
			cycleStr := "false"
			if seq.Cycle {
				cycleStr = "true"
			}
			b.add("public")
			b.add(seq.Name)
			b.add(user)
			b.add(seq.DataType)
			b.addInt64(seq.StartValue)
			b.addInt64(seq.MinValue)
			b.addInt64(seq.MaxValue)
			b.addInt64(seq.IncrementBy)
			b.add(cycleStr)
			b.addInt64(seq.CacheSize)
			if seq.HasLast {
				b.addInt64(seq.LastValue)
			} else {
				b.addNull()
			}
		}
		return cols, b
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
		b := newCatalogRowBuilder(len(cols), len(seqs))
		for _, seq := range seqs {
			cycleOpt := "NO"
			if seq.Cycle {
				cycleOpt = "YES"
			}
			b.add(database)
			b.add("public")
			b.add(seq.Name)
			b.add(seq.DataType)
			b.add(catalogSequenceNumericPrecision(seq.DataType))
			b.add("2")
			b.add("0")
			b.addInt64(seq.StartValue)
			b.addInt64(seq.MinValue)
			b.addInt64(seq.MaxValue)
			b.addInt64(seq.IncrementBy)
			b.add(cycleOpt)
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
) ([]column, [][]*string) {
	return buildVirtualCatalogRowsWithMeta(tableName, database, user, tables, views, nil)
}

func buildVirtualCatalogRowsWithMeta(
	tableName, database, user string,
	tables []sqldriver.TableInfo,
	views []sqldriver.ViewInfo,
	meta *catalogMetadataSnapshot,
) ([]column, [][]*string) {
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
			b.add(database)
			b.add("public")
			b.add(t.Name)
			b.add("BASE TABLE")
		}
		for _, v := range views {
			b.add(database)
			b.add("public")
			b.add(v.Name)
			b.add("VIEW")
		}
		return cols, b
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
		colHint := 0
		for i := range tables {
			colHint += len(tables[i].Columns)
		}
		b := newCatalogRowBuilder(len(cols), colHint)
		for _, t := range tables {
			tm, hasTM := meta.tableByName(t.Name)
			for i, c := range t.Columns {
				nullable := "YES"
				if c.Required {
					nullable = "NO"
				}
				colName := strings.TrimPrefix(c.Path, "/")
				var colDefault, idGen, genExpr string
				var hasDefault, hasIDGen, hasGenExpr bool
				isIdentity := "NO"
				isGenerated := "NEVER"
				if hasTM {
					if cm, ok := tm.columnByName(colName); ok {
						if cm.DefaultSQL != "" {
							colDefault, hasDefault = cm.DefaultSQL, true
						}
						if cm.IsIdentity {
							isIdentity = "YES"
							if cm.IdentityGeneration != "" {
								idGen, hasIDGen = cm.IdentityGeneration, true
							}
						}
						if cm.IsGenerated {
							isGenerated = "ALWAYS"
							if cm.GenerationExpr != "" {
								genExpr, hasGenExpr = cm.GenerationExpr, true
							}
						}
					}
				}
				b.add(database)
				b.add("public")
				b.add(t.Name)
				b.add(colName)
				b.addInt64(int64(i + 1))
				b.addOpt(colDefault, hasDefault)
				b.add(nullable)
				b.add(asciiLowerIfUpper(c.Types.String()))
				b.add(isIdentity)
				b.addOpt(idGen, hasIDGen)
				b.add(isGenerated)
				b.addOpt(genExpr, hasGenExpr)
			}
		}
		return cols, b
	case "information_schema.views":
		cols := textCols("table_catalog", "table_schema", "table_name", "view_definition")
		b := newCatalogRowBuilder(len(cols), len(views))
		for _, v := range views {
			b.add(database)
			b.add("public")
			b.add(v.Name)
			b.add(v.Query)
		}
		return cols, b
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
		b := newCatalogRowBuilder(len(cols), len(tables)*2)
		appendRow := func(cName, tName, cType string) {
			b.add(database)
			b.add("public")
			b.add(cName)
			b.add(database)
			b.add("public")
			b.add(tName)
			b.add(cType)
			b.add("NO")
			b.add("NO")
			b.add("YES")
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
		b := newCatalogRowBuilder(len(cols), len(tables)*2)
		appendKCU := func(cName, tName, colName string, ord int, posInUnique int, hasPos bool) {
			b.add(database)
			b.add("public")
			b.add(cName)
			b.add(database)
			b.add("public")
			b.add(tName)
			b.add(colName)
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
				b.add(database)
				b.add("public")
				b.add(fk.Name)
				b.add(database)
				b.add("public")
				b.add(uniqName)
				b.add("NONE")
				b.add(fk.OnUpdate)
				b.add(fk.OnDelete)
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
			hasIdx := "false"
			if len(t.Indexes) > 0 || t.PrimaryKey != "" {
				hasIdx = "true"
			}
			b.add("public")
			b.add(t.Name)
			b.add(user)
			b.add(hasIdx)
		}
		return cols, b
	case "pg_catalog.pg_views", "pg_views":
		cols := textCols("schemaname", "viewname", "viewowner", "definition")
		b := newCatalogRowBuilder(len(cols), len(views))
		for _, v := range views {
			b.add("public")
			b.add(v.Name)
			b.add(user)
			b.add(v.Query)
		}
		return cols, b
	case "pg_catalog.pg_matviews", "pg_matviews":
		cols := textCols("schemaname", "matviewname", "matviewowner", "tablespace", "hasindexes", "ispopulated", "definition")
		b := newCatalogRowBuilder(len(cols), 0)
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
			b.add("public")
			b.add(t.Name)
			b.add(user)
			b.addNull()
			b.add(hasIdx)
			b.add(populated)
			b.add(t.MaterializedView.Query)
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
				b.add("public")
				b.add(t.Name)
				b.add(idx.Name)
				b.add(def)
			}
		}
		return cols, b
	default:
		return nil, catalogRowBuilder{}
	}
}
