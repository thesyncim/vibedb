package pgwire

import (
	"context"
	"math"
	"sort"
	"strconv"
	"strings"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// catalogRowBuilder stores text result cells in a contiguous []string slice
// (16 B/cell, zero padding) plus a lazy validity bitset (allocated only when
// NULL is inserted) so virtual catalog and psql shim builders avoid per-cell
// heap string pointers and per-row slice allocations. materialize() wraps the
// backing slices directly with zero copying.
type catalogRowBuilder struct {
	ncols int
	vals  []string
	valid []uint64 // nil means all cells non-NULL; bit i == 1 means non-NULL
}

func newCatalogRowBuilder(ncols, rowHint int) catalogRowBuilder {
	if rowHint > 0 && ncols > 0 {
		return catalogRowBuilder{
			ncols: ncols,
			vals:  make([]string, 0, ncols*rowHint),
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
	if b.valid != nil {
		idx := len(b.vals)
		word := idx >> 6
		if word >= len(b.valid) {
			b.valid = append(b.valid, 0)
		}
		b.valid[word] |= uint64(1) << (idx & 63)
	}
	b.vals = append(b.vals, val)
}

func (b *catalogRowBuilder) addNull() {
	idx := len(b.vals)
	word := idx >> 6
	if b.valid == nil {
		b.valid = make([]uint64, word+1, max(word+1, (cap(b.vals)+63)>>6))
		for i := range word {
			b.valid[i] = ^uint64(0)
		}
		if rem := idx & 63; rem != 0 {
			b.valid[word] = (uint64(1) << rem) - 1
		}
	} else if word >= len(b.valid) {
		b.valid = append(b.valid, 0)
	}
	b.vals = append(b.vals, "")
}

func (b *catalogRowBuilder) addOpt(val string, valid bool) {
	if valid {
		b.add(val)
	} else {
		b.addNull()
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

func cellVal(s string) catalogCell { return catalogCell{val: s, valid: true} }

func (b *catalogRowBuilder) cell(row, col int) catalogCell {
	idx := row*b.ncols + col
	if b.valid != nil && b.valid[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
		return catalogCell{}
	}
	return catalogCell{val: b.vals[idx], valid: true}
}

// materialize returns the builder's contiguous backing slices directly with
// zero allocation and zero copy.
func (b *catalogRowBuilder) materialize() fixedRows {
	nrows := b.rowCount()
	if nrows == 0 {
		return fixedRows{ncols: b.ncols}
	}
	return fixedRows{ncols: b.ncols, nrows: nrows, vals: b.vals, valid: b.valid}
}

func (b *catalogRowBuilder) materializeSelected(rowIdxs, projIdxs []int) fixedRows {
	nrows := len(rowIdxs)
	ncols := len(projIdxs)
	if nrows == 0 {
		return fixedRows{ncols: ncols}
	}
	total := nrows * ncols
	vals := make([]string, total)
	var valid []uint64
	pos := 0
	for _, ri := range rowIdxs {
		base := ri * b.ncols
		for _, ci := range projIdxs {
			idx := base + ci
			ok := b.valid == nil || b.valid[idx>>6]&(uint64(1)<<(idx&63)) != 0
			if ok {
				vals[pos] = b.vals[idx]
				if valid != nil {
					valid[pos>>6] |= uint64(1) << (pos & 63)
				}
			} else if valid == nil {
				valid = make([]uint64, (total+63)>>6)
				for j := range pos {
					valid[j>>6] |= uint64(1) << (j & 63)
				}
			}
			pos++
		}
	}
	return fixedRows{ncols: ncols, nrows: nrows, vals: vals, valid: valid}
}

func findCatalogColIndex(cols []column, name string) (int, bool) {
	for i := range cols {
		if eqFoldASCIIUpper(cols[i].name, name) || asciiLowerIfUpper(cols[i].name) == name {
			return i, true
		}
	}
	return -1, false
}

func resolveCatalogPredIdxs(allCols []column, preds []virtualCatalogPred) ([]int, bool) {
	predIdxs := make([]int, len(preds))
	for i, pred := range preds {
		idx, exists := findCatalogColIndex(allCols, pred.col)
		if !exists {
			return nil, false
		}
		predIdxs[i] = idx
	}
	return predIdxs, true
}

func catalogPredMatches(val string, valid bool, pred virtualCatalogPred) bool {
	if pred.isNullCheck {
		return pred.negated != !valid
	}
	return valid && (pred.negated == (val != pred.val))
}

func normalizeCatalogColName(col string) string {
	if dot := strings.LastIndexByte(col, '.'); dot >= 0 {
		col = col[dot+1:]
	}
	return asciiLowerIfUpper(strings.Trim(col, `"`))
}

func boolWord(v bool, trueWord, falseWord string) string {
	if v {
		return trueWord
	}
	return falseWord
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
		allCols, table = s.server.buildStatActivityTable()
	case "pg_catalog.pg_stat_statements", "pg_stat_statements":
		allCols, table = s.server.buildStatStatementsTable()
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

	predIdxs, ok := resolveCatalogPredIdxs(allCols, q.preds)
	if !ok {
		return nil, false, nil
	}

	nrows := table.rowCount()
	matched := make([]int, 0, nrows)
	for r := range nrows {
		match := true
		for pi, pred := range q.preds {
			c := table.cell(r, predIdxs[pi])
			if !catalogPredMatches(c.val, c.valid, pred) {
				match = false
				break
			}
		}
		if match {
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

func filterSortProjectFixedRows(allCols []column, allRows fixedRows, q *virtualCatalogQuery) (*fixedResult, bool, error) {
	if len(allCols) == 0 {
		return nil, false, nil
	}
	predIdxs, ok := resolveCatalogPredIdxs(allCols, q.preds)
	if !ok {
		return nil, false, nil
	}
	matched := make([]int, 0, allRows.nrows)
	for r := range allRows.nrows {
		match := true
		for pi, pred := range q.preds {
			c := allRows.at(r, predIdxs[pi])
			if !catalogPredMatches(c.val, c.valid, pred) {
				match = false
				break
			}
		}
		if match {
			matched = append(matched, r)
		}
	}
	if q.orderCol != "" {
		if idx, exists := findCatalogColIndex(allCols, q.orderCol); exists {
			mode := virtualCatalogSortMode(q.orderCol)
			sort.SliceStable(matched, func(i, j int) bool {
				return compareVirtualCatalogCellVal(allRows.at(matched[i], idx), allRows.at(matched[j], idx), mode, q.orderDesc)
			})
		}
	}
	if q.limit >= 0 && q.limit < len(matched) {
		matched = matched[:q.limit]
	}
	projCols, projIdxs, ok := resolveCatalogProjection(allCols, q)
	if !ok {
		return nil, false, nil
	}
	b := catalogRowBuilder{ncols: allRows.ncols, vals: allRows.vals, valid: allRows.valid}
	if q.star && len(matched) == allRows.nrows {
		return catalogResult(allCols, allRows), true, nil
	}
	return catalogResult(projCols, b.materializeSelected(matched, projIdxs)), true, nil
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
	// Only the listed names can reach a virtual table. Ignore quotes and
	// compare directly to those literals without retaining a token copy.
	var buf [64]byte
	n := 0
	for i := range len(tok) {
		if tok[i] == '"' {
			continue
		}
		if n == len(buf) {
			return ""
		}
		buf[n] = tok[i]
		n++
	}
	return matchLower(string(buf[:n]), "information_schema.tables",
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
		"pg_catalog.pg_db_role_setting", "pg_db_role_setting")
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
	if tableNorm == "" {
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
			q.proj = append(q.proj, virtualCatalogProj{col: normalizeCatalogColName(colExpr), alias: alias})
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
				col := normalizeCatalogColName(strings.TrimSpace(clause[:len(clause)-len(" IS NOT NULL")]))
				q.preds = append(q.preds, virtualCatalogPred{col: col, isNullCheck: true, negated: true})
				continue
			}
			if hasSuffixFoldASCIIUpper(clause, " IS NULL") {
				col := normalizeCatalogColName(strings.TrimSpace(clause[:len(clause)-len(" IS NULL")]))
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
			q.preds = append(q.preds, virtualCatalogPred{col: normalizeCatalogColName(col), val: val, negated: negated})
		}
	}
	if orderPart != "" {
		first := orderPart
		if comma := strings.IndexByte(orderPart, ','); comma >= 0 {
			first = orderPart[:comma]
		}
		fields := strings.Fields(first)
		if len(fields) >= 1 {
			q.orderCol = normalizeCatalogColName(fields[0])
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
