package tpch_test

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

type storageLayer string

const (
	layerPG       storageLayer = "pg18"
	layerDocument storageLayer = "document"
	layerColumnar storageLayer = "columnar"
	layerWide     storageLayer = "wide"
)

type mlQuerySpec struct {
	ID       string
	Category string
	Name     string
	SQL      string
	// Unordered suppresses row-order sensitivity (still checks multiset/bag).
	// Most queries include deterministic ORDER BY so default is ordered.
	Unordered bool
	// ApproxCols marks 0-based column indices where float/division rounding is expected.
	// We STILL report exact differences in diagnostics, classified as "numeric_rounding".
	ApproxCols map[int]bool
}

type layerResult struct {
	cols     []string
	rows     [][]canonCell
	err      string
	panicked bool
	elapsed  time.Duration
}

type cellKind uint8

const (
	ckNull cellKind = iota
	ckBool
	ckNum
	ckStr
	ckJSON
)

type canonCell struct {
	kind cellKind
	b    bool
	raw  string
	rat  *big.Rat // non-nil when kind == ckNum and parsed cleanly
	f64  float64  // fallback when rat == nil
	isF  bool
}

func (c canonCell) String() string {
	switch c.kind {
	case ckNull:
		return "NULL"
	case ckBool:
		if c.b {
			return "true"
		}
		return "false"
	case ckNum:
		if c.rat != nil {
			// Normalize trailing decimal zeros via FloatString if clean decimal,
			// otherwise print the raw text plus exact rat.
			if n, ok := formatNormalizedDecimal(c.raw); ok {
				return n
			}
			return c.raw
		}
		return c.raw
	case ckJSON:
		return "JSON(" + c.raw + ")"
	default:
		return fmt.Sprintf("%q", c.raw)
	}
}

func formatNormalizedDecimal(s string) (string, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", false
	}
	neg := false
	switch s[0] {
	case '-':
		neg = true
		s = s[1:]
	case '+':
		s = s[1:]
	}
	if strings.ContainsAny(s, "eE") {
		return "", false
	}
	intPart, fracPart, hasDot := strings.Cut(s, ".")
	if intPart == "" && fracPart == "" {
		return "", false
	}
	for i := 0; i < len(intPart); i++ {
		if intPart[i] < '0' || intPart[i] > '9' {
			return "", false
		}
	}
	for i := 0; i < len(fracPart); i++ {
		if fracPart[i] < '0' || fracPart[i] > '9' {
			return "", false
		}
	}
	intPart = strings.TrimLeft(intPart, "0")
	if intPart == "" {
		intPart = "0"
	}
	if hasDot {
		fracPart = strings.TrimRight(fracPart, "0")
	}
	isZero := intPart == "0" && fracPart == ""
	var b strings.Builder
	if neg && !isZero {
		b.WriteByte('-')
	}
	b.WriteString(intPart)
	if fracPart != "" {
		b.WriteByte('.')
		b.WriteString(fracPart)
	}
	return b.String(), true
}

func makeNumCell(raw string) canonCell {
	raw = strings.TrimSpace(raw)
	c := canonCell{kind: ckNum, raw: raw}
	if norm, ok := formatNormalizedDecimal(raw); ok {
		c.raw = norm
	}
	if r, ok := new(big.Rat).SetString(raw); ok {
		c.rat = r
		f, _ := r.Float64()
		c.f64 = f
		return c
	}
	if f, err := strconv.ParseFloat(raw, 64); err == nil {
		c.f64 = f
		c.isF = true
		if !math.IsNaN(f) && !math.IsInf(f, 0) {
			c.rat = new(big.Rat).SetFloat64(f)
		}
	}
	return c
}

func canonFromDriverVal(v any) canonCell {
	switch x := v.(type) {
	case nil:
		return canonCell{kind: ckNull}
	case bool:
		return canonCell{kind: ckBool, b: x}
	case int64:
		return canonCell{
			kind: ckNum,
			raw:  strconv.FormatInt(x, 10),
			rat:  new(big.Rat).SetInt64(x),
			f64:  float64(x),
		}
	case int32:
		return canonCell{
			kind: ckNum,
			raw:  strconv.FormatInt(int64(x), 10),
			rat:  new(big.Rat).SetInt64(int64(x)),
			f64:  float64(x),
		}
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return canonCell{kind: ckNum, raw: strconv.FormatFloat(x, 'g', -1, 64), f64: x, isF: true}
		}
		if x == 0 {
			x = 0
		}
		s := strconv.FormatFloat(x, 'f', -1, 64)
		return makeNumCell(s)
	case []byte:
		return canonFromText(string(x))
	case string:
		return canonFromText(x)
	default:
		return canonCell{kind: ckStr, raw: fmt.Sprint(x)}
	}
}

func canonFromText(s string) canonCell {
	// If it parses strictly as a clean finite decimal or integer, preserve as ckStr
	// only when comparing against typed PG cells? Wait: VibeDB database/sql returns
	// NUMERIC as string (e.g. "123.45") and JSONB as string (e.g. `{"a":1}`), while
	// TEXT columns return string too. We preserve string vs num carefully in cellsEqual.
	return canonCell{kind: ckStr, raw: s}
}

func canonFromPGCell(col pgColDesc, cell pgCell) canonCell {
	if cell.null {
		return canonCell{kind: ckNull}
	}
	raw := string(cell.raw)
	switch col.typeOID {
	case pgOIDBool:
		return canonCell{kind: ckBool, b: raw == "t" || raw == "true" || raw == "1"}
	case pgOIDInt2, pgOIDInt4, pgOIDInt8, pgOIDNumeric, pgOIDFloat4, pgOIDFloat8:
		return makeNumCell(raw)
	case pgOIDJSON, pgOIDJSONB:
		return canonCell{kind: ckJSON, raw: strings.TrimSpace(raw)}
	default:
		return canonCell{kind: ckStr, raw: raw}
	}
}

func tryParseStrictNumber(s string) (canonCell, bool) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || trimmed != s {
		return canonCell{}, false
	}
	// Reject leading zero strings like "007" unless it's "0" or "0.xxx" or "-0.xxx".
	check := trimmed
	if check[0] == '-' || check[0] == '+' {
		if len(check) == 1 {
			return canonCell{}, false
		}
		check = check[1:]
	}
	if len(check) > 1 && check[0] == '0' && check[1] >= '0' && check[1] <= '9' {
		return canonCell{}, false
	}
	if norm, ok := formatNormalizedDecimal(trimmed); ok {
		r, rok := new(big.Rat).SetString(trimmed)
		if !rok {
			return canonCell{}, false
		}
		f, _ := r.Float64()
		return canonCell{kind: ckNum, raw: norm, rat: r, f64: f}, true
	}
	// Support scientific notation produced by float/numeric (e.g. "1.25e-05").
	if strings.ContainsAny(check, "eE") {
		if f, err := strconv.ParseFloat(trimmed, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			r, rok := new(big.Rat).SetString(trimmed)
			c := canonCell{kind: ckNum, raw: trimmed, f64: f, isF: true}
			if rok {
				c.rat = r
			}
			return c, true
		}
	}
	return canonCell{}, false
}

// cellsEqual returns (match, diffClass, detail).
// diffClass is "" on match, otherwise one of:
// "null", "type", "numeric_precision", "numeric_rounding", "value".
func cellsEqual(exp, act canonCell, approx bool) (bool, string, string) {
	if exp.kind == ckNull && act.kind == ckNull {
		return true, "", ""
	}
	if exp.kind == ckNull || act.kind == ckNull {
		return false, "null", fmt.Sprintf("expected %s, got %s", exp, act)
	}
	// Compare booleans.
	if exp.kind == ckBool && act.kind == ckBool {
		if exp.b == act.b {
			return true, "", ""
		}
		return false, "value", fmt.Sprintf("expected %s, got %s", exp, act)
	}
	// Compare JSONB / JSON text honestly (report key-order diff distinctly).
	if exp.kind == ckJSON || act.kind == ckJSON {
		es, as := normalizeCompactJSON(exp.raw), normalizeCompactJSON(act.raw)
		if es == as {
			return true, "", ""
		}
		if canonicalizeJSONObjectKeys(es) == canonicalizeJSONObjectKeys(as) {
			return false, "json_key_order", fmt.Sprintf("expected %s, got %s", exp, act)
		}
		return false, "value", fmt.Sprintf("expected %s, got %s", exp, act)
	}
	// Compare exact/string-encoded numbers (VibeDB database/sql returns NUMERIC as string).
	if exp.kind == ckNum || act.kind == ckNum {
		en, eOK := exp, exp.kind == ckNum
		if !eOK && exp.kind == ckStr {
			en, eOK = tryParseStrictNumber(exp.raw)
		}
		an, aOK := act, act.kind == ckNum
		if !aOK && act.kind == ckStr {
			an, aOK = tryParseStrictNumber(act.raw)
		}
		if eOK && aOK {
			if en.rat != nil && an.rat != nil {
				if en.rat.Cmp(an.rat) == 0 {
					return true, "", ""
				}
				diff := new(big.Rat).Sub(en.rat, an.rat)
				diff.Abs(diff)
				// Classify small differences clearly as numeric_rounding vs numeric_precision vs value.
				rel := diff
				absExp := new(big.Rat).Abs(en.rat)
				if absExp.Sign() > 0 {
					rel = new(big.Rat).Quo(diff, absExp)
				}
				tolApprox := big.NewRat(1, 1_000_000)    // 1e-6
				tolExact := big.NewRat(1, 1_000_000_000) // 1e-9
				if approx && rel.Cmp(tolApprox) <= 0 {
					return false, "numeric_rounding", fmt.Sprintf("expected %s, got %s (abs_diff=%s)", en.raw, an.raw, diff.FloatString(12))
				}
				if diff.Cmp(tolExact) <= 0 || rel.Cmp(tolExact) <= 0 {
					return false, "numeric_precision", fmt.Sprintf("expected %s, got %s (abs_diff=%s)", en.raw, an.raw, diff.FloatString(12))
				}
				return false, "value", fmt.Sprintf("expected %s, got %s (abs_diff=%s)", en.raw, an.raw, diff.FloatString(6))
			}
			// Handle NaN/Inf.
			if en.raw == an.raw {
				return true, "", ""
			}
			return false, "value", fmt.Sprintf("expected %s, got %s", en.raw, an.raw)
		}
		// One is numeric, one is non-numeric string.
		if exp.raw == act.raw {
			return false, "type", fmt.Sprintf("kind mismatch: expected %v(%s), got %v(%s)", exp.kind, exp.raw, act.kind, act.raw)
		}
		return false, "value", fmt.Sprintf("expected %s, got %s", exp, act)
	}
	// String vs string (also handle PG array text vs VibeDB array text? No — keep honest!).
	if exp.kind == ckStr && act.kind == ckStr {
		if exp.raw == act.raw {
			return true, "", ""
		}
		// Check if both are decimal strings (doc vs columnar both come back as ckStr).
		if en, eOK := tryParseStrictNumber(exp.raw); eOK {
			if an, aOK := tryParseStrictNumber(act.raw); aOK {
				return cellsEqual(en, an, approx)
			}
		}
		return false, "value", fmt.Sprintf("expected %s, got %s", exp, act)
	}
	return false, "type", fmt.Sprintf("kind mismatch: expected %s, got %s", exp, act)
}

func normalizeCompactJSON(s string) string {
	s = strings.TrimSpace(s)
	// Simple whitespace removal outside quoted strings for readable comparison.
	var b strings.Builder
	b.Grow(len(s))
	inStr := false
	esc := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if inStr {
			b.WriteByte(ch)
			if esc {
				esc = false
			} else if ch == '\\' {
				esc = true
			} else if ch == '"' {
				inStr = false
			}
			continue
		}
		if ch == '"' {
			inStr = true
			b.WriteByte(ch)
			continue
		}
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' {
			continue
		}
		b.WriteByte(ch)
	}
	return b.String()
}

func canonicalizeJSONObjectKeys(s string) string {
	out, err := vibejson.AppendCanonicalize(nil, []byte(s))
	if err != nil {
		return s
	}
	return string(out)
}

type comparisonReport struct {
	status string // "PASS", "MISMATCH", "ROUNDING", "ERROR", "PANIC", "ORDER_ONLY"
	class  string
	detail string
}

func compareLayerResults(q mlQuerySpec, exp, act layerResult) comparisonReport {
	if act.panicked {
		return comparisonReport{status: "PANIC", class: "panic", detail: act.err}
	}
	if exp.err != "" && act.err != "" {
		return comparisonReport{status: "BOTH_ERR", class: "both_error", detail: fmt.Sprintf("exp=%q act=%q", exp.err, act.err)}
	}
	if exp.err != "" && act.err == "" {
		return comparisonReport{status: "DIFF_ERR", class: "exp_error_act_ok", detail: fmt.Sprintf("exp_err=%q act_rows=%d", exp.err, len(act.rows))}
	}
	if exp.err == "" && act.err != "" {
		return comparisonReport{status: "ERROR", class: "error", detail: act.err}
	}
	if len(exp.cols) != len(act.cols) {
		return comparisonReport{status: "MISMATCH", class: "col_count", detail: fmt.Sprintf("cols exp=%d act=%d", len(exp.cols), len(act.cols))}
	}
	if len(exp.rows) != len(act.rows) {
		return comparisonReport{
			status: "MISMATCH",
			class:  "row_count",
			detail: fmt.Sprintf("rows exp=%d act=%d (exp[0]=%s act[0]=%s)", len(exp.rows), len(act.rows), firstRowPreview(exp.rows), firstRowPreview(act.rows)),
		}
	}

	// Check ordered equality first.
	orderedOK := true
	onlyRounding := true
	firstDiff := ""
	firstClass := ""
	for r := range exp.rows {
		for c := range exp.rows[r] {
			approx := q.ApproxCols[c]
			ok, cls, det := cellsEqual(exp.rows[r][c], act.rows[r][c], approx)
			if !ok {
				orderedOK = false
				if firstDiff == "" {
					firstClass = cls
					firstDiff = fmt.Sprintf("row[%d].col[%d](%s): %s", r, c, colName(exp.cols, c), det)
				}
				if cls != "numeric_rounding" {
					onlyRounding = false
				}
			}
		}
	}
	if orderedOK {
		return comparisonReport{status: "PASS"}
	}

	// If ordered failed, check whether it's an order-only mismatch (same multiset).
	expKeys := canonicalRowStrings(exp.rows)
	actKeys := canonicalRowStrings(act.rows)
	slices.Sort(expKeys)
	slices.Sort(actKeys)
	if slices.Equal(expKeys, actKeys) {
		if q.Unordered {
			return comparisonReport{status: "PASS"}
		}
		return comparisonReport{status: "ORDER_ONLY", class: "sort_order", detail: firstDiff}
	}
	if onlyRounding && len(q.ApproxCols) > 0 {
		return comparisonReport{status: "ROUNDING", class: "numeric_rounding", detail: firstDiff}
	}
	return comparisonReport{status: "MISMATCH", class: firstClass, detail: firstDiff}
}

func canonicalRowStrings(rows [][]canonCell) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		var b strings.Builder
		for j, c := range r {
			if j > 0 {
				b.WriteByte('|')
			}
			b.WriteString(c.String())
		}
		out[i] = b.String()
	}
	return out
}

func firstRowPreview(rows [][]canonCell) string {
	if len(rows) == 0 {
		return "<empty>"
	}
	parts := make([]string, len(rows[0]))
	for i, c := range rows[0] {
		parts[i] = c.String()
	}
	s := "[" + strings.Join(parts, ", ") + "]"
	if len(s) > 120 {
		return s[:120] + "..."
	}
	return s
}

func colName(cols []string, idx int) string {
	if idx >= 0 && idx < len(cols) {
		return cols[idx]
	}
	return strconv.Itoa(idx)
}

func openLayerDB(tb testing.TB, name string) *stdsql.DB {
	tb.Helper()
	db, err := stdsql.Open("vibedb", filepath.Join(tb.TempDir(), name+".vdb"))
	if err != nil {
		tb.Fatalf("open vibedb %s: %v", name, err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	return db
}

func maybeDialPG(tb testing.TB, schema string) *pgWireClient {
	tb.Helper()
	dsn := strings.TrimSpace(os.Getenv("VIBEDB_PGDIFF_PG_DSN"))
	if dsn == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	c, err := dialPGWire(ctx, dsn)
	if err != nil {
		tb.Fatalf("dial live PG 18.6 (%s): %v", dsn, err)
	}
	tb.Cleanup(func() { _ = c.Close() })
	setup := []string{
		fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schema),
		fmt.Sprintf("CREATE SCHEMA %s", schema),
		fmt.Sprintf("SET search_path TO %s", schema),
	}
	for _, stmt := range setup {
		res, err := c.Exec(ctx, stmt)
		if err != nil {
			tb.Fatalf("PG setup transport error for %q: %v", stmt, err)
		}
		if res.err != "" {
			tb.Fatalf("PG setup SQL error for %q: %s", stmt, res.err)
		}
	}
	return c
}

func execVibeDDL(ctx context.Context, db *stdsql.DB, stmts []string, layer storageLayer, tableNames []string) []string {
	var errs []string
	for _, raw := range stmts {
		stmt := raw
		if layer == layerColumnar || layer == layerWide {
			trimmed := strings.TrimSpace(stmt)
			if strings.HasPrefix(strings.ToUpper(trimmed), "CREATE TABLE") && !strings.Contains(strings.ToUpper(trimmed), "USING COLUMNAR") {
				stmt = strings.TrimRight(stmt, " \t\r\n;") + " USING columnar"
			}
		}
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			errs = append(errs, fmt.Sprintf("DDL error (%s): %v | SQL: %s", layer, err, oneLine(stmt)))
		}
	}
	return errs
}

func sealVibeTables(ctx context.Context, db *stdsql.DB, tableNames []string) []string {
	var errs []string
	for _, tbl := range tableNames {
		stmt := "ALTER TABLE " + tbl + " SEAL"
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			errs = append(errs, fmt.Sprintf("SEAL error (%s): %v", tbl, err))
		}
	}
	return errs
}

func execPGStatements(ctx context.Context, c *pgWireClient, stmts []string) []string {
	var errs []string
	for _, raw := range stmts {
		stmt := strings.ReplaceAll(raw, " STRING ", " TEXT ")
		res, err := c.Exec(ctx, stmt)
		if err != nil {
			errs = append(errs, fmt.Sprintf("PG transport error: %v | SQL: %s", err, oneLine(stmt)))
			continue
		}
		if res.err != "" {
			errs = append(errs, fmt.Sprintf("PG SQL error: %s | SQL: %s", res.err, oneLine(stmt)))
		}
	}
	return errs
}

func execVibeInserts(ctx context.Context, db *stdsql.DB, stmts []string, layer storageLayer) []string {
	var errs []string
	for _, stmt := range stmts {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			errs = append(errs, fmt.Sprintf("INSERT error (%s): %v | SQL: %s", layer, err, oneLine(stmt)))
			if len(errs) >= 10 {
				errs = append(errs, "... (truncated remaining insert errors)")
				break
			}
		}
	}
	return errs
}

func runVibeQuery(ctx context.Context, db *stdsql.DB, query string) (res layerResult) {
	start := time.Now()
	defer func() {
		res.elapsed = time.Since(start)
		if r := recover(); r != nil {
			res.panicked = true
			res.err = fmt.Sprintf("panic: %v", r)
		}
	}()
	qctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	rows, err := db.QueryContext(qctx, query)
	if err != nil {
		res.err = err.Error()
		return res
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		res.err = err.Error()
		return res
	}
	res.cols = cols
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		for i := range vals {
			vals[i] = nil
		}
		if err := rows.Scan(ptrs...); err != nil {
			res.err = err.Error()
			return res
		}
		row := make([]canonCell, len(cols))
		for i, v := range vals {
			if bs, ok := v.([]byte); ok {
				cp := make([]byte, len(bs))
				copy(cp, bs)
				v = cp
			}
			row[i] = canonFromDriverVal(v)
		}
		res.rows = append(res.rows, row)
	}
	if err := rows.Err(); err != nil {
		res.err = err.Error()
	}
	return res
}

func runPGQuery(ctx context.Context, c *pgWireClient, query string) layerResult {
	start := time.Now()
	qctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	qr, err := c.Exec(qctx, query)
	res := layerResult{elapsed: time.Since(start)}
	if err != nil {
		res.err = "transport: " + err.Error()
		return res
	}
	if qr.err != "" {
		res.err = qr.err
		return res
	}
	res.cols = make([]string, len(qr.cols))
	for i, col := range qr.cols {
		res.cols[i] = col.name
	}
	res.rows = make([][]canonCell, len(qr.rows))
	for r, row := range qr.rows {
		out := make([]canonCell, len(row))
		for i, cell := range row {
			out[i] = canonFromPGCell(qr.cols[i], cell)
		}
		res.rows[r] = out
	}
	return res
}

func oneLine(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > 160 {
		return s[:160] + "..."
	}
	return s
}

func runMultiLayerSuite(
	t *testing.T,
	suiteName string,
	schemaName string,
	ddl []string,
	tables []string,
	inserts []string,
	queries []mlQuerySpec,
) {
	t.Helper()
	ctx := context.Background()

	pg := maybeDialPG(t, schemaName)
	docDB := openLayerDB(t, suiteName+"_doc")
	colDB := openLayerDB(t, suiteName+"_col")
	wideDB := openLayerDB(t, suiteName+"_wide")

	if pg != nil {
		if errs := execPGStatements(ctx, pg, ddl); len(errs) > 0 {
			for _, e := range errs {
				t.Errorf("[%s][pg18] %s", suiteName, e)
			}
		}
		if errs := execPGStatements(ctx, pg, inserts); len(errs) > 0 {
			for _, e := range errs {
				t.Errorf("[%s][pg18] %s", suiteName, e)
			}
		}
	}

	layerDBs := []struct {
		layer storageLayer
		db    *stdsql.DB
	}{
		{layerDocument, docDB},
		{layerColumnar, colDB},
		{layerWide, wideDB},
	}

	for _, ld := range layerDBs {
		if errs := execVibeDDL(ctx, ld.db, ddl, ld.layer, tables); len(errs) > 0 {
			for _, e := range errs {
				t.Logf("[%s][%s] SETUP %s", suiteName, ld.layer, e)
			}
		}
		if errs := execVibeInserts(ctx, ld.db, inserts, ld.layer); len(errs) > 0 {
			for _, e := range errs {
				t.Logf("[%s][%s] SETUP %s", suiteName, ld.layer, e)
			}
		}
		if ld.layer == layerWide {
			if errs := sealVibeTables(ctx, ld.db, tables); len(errs) > 0 {
				for _, e := range errs {
					t.Logf("[%s][%s] SETUP %s", suiteName, ld.layer, e)
				}
			}
		}
	}

	type stats struct {
		pass, mismatch, rounding, orderOnly, errCnt, panicCnt, diffErr, bothErr int
	}
	totals := map[storageLayer]*stats{
		layerDocument: {},
		layerColumnar: {},
		layerWide:     {},
	}

	oracleLabel := layerDocument
	if pg != nil {
		oracleLabel = layerPG
	}

	t.Logf("=== %s (oracle=%s, queries=%d) ===", suiteName, oracleLabel, len(queries))
	var emptyQueries []string

	for _, q := range queries {
		var oracleRes layerResult
		if pg != nil {
			oracleRes = runPGQuery(ctx, pg, q.SQL)
			if oracleRes.err == "" && len(oracleRes.rows) == 0 {
				emptyQueries = append(emptyQueries, q.ID)
			}
			if oracleRes.err != "" {
				t.Logf("ORACLE_ERR [%s] %s (%s): %s", q.Category, q.ID, q.Name, oracleRes.err)
			}
		}

		results := make(map[storageLayer]layerResult, 3)
		for _, ld := range layerDBs {
			results[ld.layer] = runVibeQuery(ctx, ld.db, q.SQL)
		}
		if pg == nil {
			oracleRes = results[layerDocument]
		}

		parts := make([]string, 0, 3)
		anyIssue := false
		for _, ld := range layerDBs {
			var rep comparisonReport
			if pg == nil && ld.layer == layerDocument {
				if results[ld.layer].panicked {
					rep = comparisonReport{status: "PANIC", class: "panic", detail: results[ld.layer].err}
				} else if results[ld.layer].err != "" {
					rep = comparisonReport{status: "ERROR", class: "error", detail: results[ld.layer].err}
				} else {
					rep = comparisonReport{status: "PASS"}
				}
			} else {
				rep = compareLayerResults(q, oracleRes, results[ld.layer])
			}
			st := totals[ld.layer]
			switch rep.status {
			case "PASS":
				st.pass++
			case "MISMATCH":
				st.mismatch++
				anyIssue = true
			case "ROUNDING":
				st.rounding++
				anyIssue = true
			case "ORDER_ONLY":
				st.orderOnly++
				anyIssue = true
			case "ERROR":
				st.errCnt++
				anyIssue = true
			case "PANIC":
				st.panicCnt++
				anyIssue = true
			case "DIFF_ERR":
				st.diffErr++
				anyIssue = true
			case "BOTH_ERR":
				st.bothErr++
			}
			parts = append(parts, fmt.Sprintf("%s=%s(%s)", ld.layer, rep.status, rep.class))
			if rep.status != "PASS" && rep.status != "BOTH_ERR" {
				t.Logf("  DIFF [%s][%s][%s] %s (%s): status=%s class=%s detail=%s",
					suiteName, q.ID, ld.layer, q.Category, q.Name, rep.status, rep.class, rep.detail)
			}
		}

		// Also explicitly check doc vs columnar vs wide when PG oracle is active so
		// inter-layer divergences stand out clearly even if both differ from PG.
		if pg != nil {
			for _, pair := range [][2]storageLayer{{layerDocument, layerColumnar}, {layerDocument, layerWide}, {layerColumnar, layerWide}} {
				r := compareLayerResults(q, results[pair[0]], results[pair[1]])
				if r.status != "PASS" && r.status != "BOTH_ERR" {
					t.Logf("  LAYER_DIFF [%s][%s][%s_vs_%s]: status=%s class=%s detail=%s",
						suiteName, q.ID, pair[0], pair[1], r.status, r.class, r.detail)
				}
			}
		}

		if anyIssue || oracleRes.elapsed >= 500*time.Millisecond || results[layerDocument].elapsed >= 500*time.Millisecond || results[layerColumnar].elapsed >= 500*time.Millisecond || results[layerWide].elapsed >= 500*time.Millisecond {
			t.Logf("QUERY [%s] %s (%s) oracle_rows=%d oracle_err=%q dur(pg=%v doc=%v col=%v wide=%v): %s",
				q.Category, q.ID, q.Name, len(oracleRes.rows), oracleRes.err,
				oracleRes.elapsed.Round(time.Millisecond),
				results[layerDocument].elapsed.Round(time.Millisecond),
				results[layerColumnar].elapsed.Round(time.Millisecond),
				results[layerWide].elapsed.Round(time.Millisecond),
				strings.Join(parts, " "))
		}
	}

	if len(emptyQueries) > 0 {
		t.Logf("EMPTY_ORACLE_RESULTS [%s]: %v", suiteName, emptyQueries)
	}
	for _, ld := range layerDBs {
		st := totals[ld.layer]
		t.Logf("SUMMARY [%s][%s vs %s]: pass=%d mismatch=%d rounding=%d order_only=%d error=%d panic=%d diff_err=%d both_err=%d",
			suiteName, ld.layer, oracleLabel,
			st.pass, st.mismatch, st.rounding, st.orderOnly, st.errCnt, st.panicCnt, st.diffErr, st.bothErr)
	}
}
