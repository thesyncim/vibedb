package pgdiff

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"
)

// TableStorageMode selects the VibeDB storage layout under test.
type TableStorageMode string

const (
	StorageDocument       TableStorageMode = "document"
	StorageColumnar       TableStorageMode = "columnar"
	StorageColumnarSealed TableStorageMode = "columnar_sealed"
)

// AllStorageModes returns the three VibeDB storage modes exercised by NoREC/PQS.
func AllStorageModes() []TableStorageMode {
	return []TableStorageMode{
		StorageDocument,
		StorageColumnar,
		StorageColumnarSealed,
	}
}

// StressRow is one deterministic row inserted into the NoREC/PQS stress table.
// Non-PK columns are shaped to trigger VibeDB's columnar encodings:
//   - grp / i_val: small clustered BIGINTs (+ negatives, 0, large, NULL) -> EncFOR / EncRLE
//   - f_val: decimal DOUBLE PRECISION (+ NULL) -> EncALP
//   - host: low-cardinality domain strings (+ NULL) -> EncDict
//   - url: URL template strings (+ NULL) -> EncTemplate
//   - req_uuid: mixed-case RFC-4122 UUID strings (+ NULL) -> EncUUID
//   - body: high-diversity multi-word text (+ NULL) -> EncFSST
//   - active: nullable BOOLEAN
type StressRow struct {
	ID         int64
	Grp        *int64
	IVal       *int64
	FVal       *float64
	Active     *bool
	Host       *string
	URL        *string
	ReqUUID    *string
	Body       *string
}

func ptrI64(v int64) *int64     { return &v }
func ptrF64(v float64) *float64 { return &v }
func ptrBool(v bool) *bool      { return &v }
func ptrStr(v string) *string   { return &v }

// BuildStressRows returns n deterministic rows with realistic NULL ratios and
// encoding-triggering values across all columns.
func BuildStressRows(seed uint64, n int) []StressRow {
	if n <= 0 {
		n = 256
	}
	rng := rand.New(rand.NewPCG(seed^0x9e3779b97f4a7c15, seed^0xbf58476d1ce4e5b9))
	hosts := []string{
		"svc-00.edge.example.net",
		"svc-01.edge.example.net",
		"svc-02.edge.example.net",
		"svc-03.edge.example.net",
		"api-00.core.example.net",
		"api-01.core.example.net",
		"cdn-00.edge.example.net",
		"auth-00.core.example.net",
		"NULL",
		"",
	}
	rows := make([]StressRow, 0, n)
	for i := 1; i <= n; i++ {
		r := StressRow{ID: int64(i)}

		// Reserve rows 257..320 as mostly-NULL (all nullable columns NULL on
		// odd rows, extreme bounds on even rows) and rows 321..384 as disjoint
		// high-range block so WSK1 min/max + nullCount skip filters are stressed.
		if i > 256 && i <= 320 && i%2 == 1 {
			rows = append(rows, r)
			continue
		}
		disjointHigh := i > 320 && i <= 384
		disjointNeg := i > 384 && i <= 448

		if i%11 != 0 {
			switch {
			case disjointHigh:
				r.Grp = ptrI64(10 + int64(rng.IntN(4))) // 10..13 (disjoint from -1..4)
			case disjointNeg:
				r.Grp = ptrI64(-20 + int64(rng.IntN(4))) // -20..-17
			default:
				r.Grp = ptrI64(int64(rng.IntN(6) - 1)) // -1..4
			}
		}
		if i%9 != 0 {
			switch {
			case disjointHigh:
				r.IVal = ptrI64(500000 + int64(rng.IntN(500)))
			case disjointNeg:
				r.IVal = ptrI64(-5000 - int64(rng.IntN(500)))
			case i%15 == 0:
				r.IVal = ptrI64(0)
			case i%15 == 1:
				r.IVal = ptrI64(-10 - int64(rng.IntN(50)))
			case i%15 == 2:
				r.IVal = ptrI64(100000 + int64(rng.IntN(500)))
			default:
				r.IVal = ptrI64(1000 + int64(rng.IntN(160)))
			}
		}
		if i%10 != 0 {
			switch {
			case disjointHigh:
				r.FVal = ptrF64(500.0 + float64(rng.IntN(200))*0.25)
			case disjointNeg:
				r.FVal = ptrF64(-500.0 - float64(rng.IntN(200))*0.25)
			case i%12 == 0:
				r.FVal = ptrF64(0)
			case i%12 == 1:
				r.FVal = ptrF64(-12.5)
			default:
				quarters := int64(rng.IntN(400) - 80)
				r.FVal = ptrF64(float64(quarters) * 0.25)
			}
		}
		if i%7 != 0 {
			switch {
			case disjointHigh:
				r.Active = ptrBool(true)
			case disjointNeg:
				r.Active = ptrBool(false)
			default:
				r.Active = ptrBool(rng.IntN(2) == 0)
			}
		}
		if i%13 != 0 {
			switch {
			case i%53 == 0:
				r.Host = ptrStr(hosts[8]) // literal "NULL"
			case i%59 == 0:
				r.Host = ptrStr(hosts[9]) // empty string
			case disjointHigh:
				r.Host = ptrStr("z-high.edge.example.net")
			case disjointNeg:
				r.Host = ptrStr("a-low.core.example.net")
			default:
				r.Host = ptrStr(hosts[rng.IntN(8)])
			}
		}
		if i%17 != 0 {
			u := fmt.Sprintf("https://api.example.com/v2/items/%d/detail?tab=overview", i)
			if i%2 == 0 {
				u = fmt.Sprintf("https://cdn.example.com/v3/assets/%d/render?fmt=webp", i*3)
			}
			if disjointHigh {
				u = fmt.Sprintf("https://z.example.org/v9/bulk/%d/export?format=parquet", i)
			}
			r.URL = ptrStr(u)
		}
		if i%19 != 0 {
			r.ReqUUID = ptrStr(makeMixedCaseUUID(int64(i), seed))
		}
		if i%14 != 0 {
			b := fmt.Sprintf(
				"log-entry alpha-%04d beta-%04d gamma-%04d delta-%04d status=%s",
				(i*7)%997, (i*13)%991, (i*19)%983, (i*23)%977,
				[]string{"OK", "WARN", "ERR", "Timeout", "retry_ok"}[i%5],
			)
			if i%31 == 0 {
				b = "needle_pct_%_under_x_quote's_here"
			}
			r.Body = ptrStr(b)
		}
		rows = append(rows, r)
	}
	return rows
}

func makeMixedCaseUUID(id int64, seed uint64) string {
	h := uint64(id)*0x9e3779b97f4a7c15 ^ seed ^ 0x517cc1b727220a95
	l := uint64(id)*0xbf58476d1ce4e5b9 ^ seed ^ 0x94d049bb133111eb
	raw := fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		uint32(h>>32), uint16(h>>16), uint16(h), uint16(l>>48), l&0xffffffffffff)
	// Deterministically mix upper/lower hex characters to stress EncUUID case handling.
	buf := []byte(raw)
	for i := range buf {
		if buf[i] >= 'a' && buf[i] <= 'f' && ((id+int64(i))%2 == 0) {
			buf[i] -= 'a' - 'A'
		}
	}
	return string(buf)
}

// StressTableDDL returns the CREATE TABLE statement for the given storage mode.
// For PostgreSQL reference tables, always pass StorageDocument.
func StressTableDDL(table string, mode TableStorageMode) string {
	body := fmt.Sprintf(
		"CREATE TABLE %s ("+
			"id BIGINT PRIMARY KEY, "+
			"grp BIGINT, "+
			"i_val BIGINT, "+
			"f_val DOUBLE PRECISION, "+
			"active BOOLEAN, "+
			"host TEXT, "+
			"url TEXT, "+
			"req_uuid TEXT, "+
			"body TEXT"+
			")",
		table,
	)
	switch mode {
	case StorageColumnar, StorageColumnarSealed:
		return body + " USING columnar"
	default:
		return body
	}
}

func sqlQuoteText(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func formatStressRowSQL(r StressRow) string {
	var b strings.Builder
	b.WriteByte('(')
	b.WriteString(strconv.FormatInt(r.ID, 10))
	b.WriteByte(',')
	if r.Grp == nil {
		b.WriteString("NULL")
	} else {
		b.WriteString(strconv.FormatInt(*r.Grp, 10))
	}
	b.WriteByte(',')
	if r.IVal == nil {
		b.WriteString("NULL")
	} else {
		b.WriteString(strconv.FormatInt(*r.IVal, 10))
	}
	b.WriteByte(',')
	if r.FVal == nil {
		b.WriteString("NULL")
	} else {
		b.WriteString(strconv.FormatFloat(*r.FVal, 'f', -1, 64))
	}
	b.WriteByte(',')
	if r.Active == nil {
		b.WriteString("NULL")
	} else if *r.Active {
		b.WriteString("TRUE")
	} else {
		b.WriteString("FALSE")
	}
	b.WriteByte(',')
	for idx, sp := range []*string{r.Host, r.URL, r.ReqUUID, r.Body} {
		if idx > 0 {
			b.WriteByte(',')
		}
		if sp == nil {
			b.WriteString("NULL")
		} else {
			b.WriteString(sqlQuoteText(*sp))
		}
	}
	b.WriteByte(')')
	return b.String()
}

// SetupStressTable drops, creates, populates (in multi-row chunks so columnar
// tables build multiple stripes/blocks), and optionally SEALs table.
func SetupStressTable(
	ctx context.Context,
	client *Client,
	table string,
	mode TableStorageMode,
	rows []StressRow,
	chunkSize int,
	timeout time.Duration,
) error {
	if chunkSize <= 0 {
		chunkSize = 128
	}
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	mustExec := func(sql string) error {
		res, err := execWithTimeout(ctx, timeout, client, sql)
		if err != nil {
			return fmt.Errorf("transport error running %q: %w", truncateSQL(sql, 160), err)
		}
		if res.Err != nil {
			return fmt.Errorf("SQL error running %q: %s", truncateSQL(sql, 160), res.Err.Error())
		}
		return nil
	}
	if err := mustExec(fmt.Sprintf("DROP TABLE IF EXISTS %s", table)); err != nil {
		return err
	}
	if err := mustExec(StressTableDDL(table, mode)); err != nil {
		return err
	}
	for start := 0; start < len(rows); start += chunkSize {
		end := min(start+chunkSize, len(rows))
		var sb strings.Builder
		fmt.Fprintf(&sb, "INSERT INTO %s (id, grp, i_val, f_val, active, host, url, req_uuid, body) VALUES ", table)
		for i := start; i < end; i++ {
			if i > start {
				sb.WriteByte(',')
			}
			sb.WriteString(formatStressRowSQL(rows[i]))
		}
		if err := mustExec(sb.String()); err != nil {
			return err
		}
	}
	if mode == StorageColumnarSealed {
		if err := mustExec(fmt.Sprintf("ALTER TABLE %s SEAL", table)); err != nil {
			return err
		}
	}
	return nil
}

func truncateSQL(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}

// NoRECViolation records a single NoREC self-consistency or PG-oracle failure.
type NoRECViolation struct {
	Seed         uint64           `json:"seed"`
	StorageMode  TableStorageMode `json:"storage_mode"`
	Kind         string           `json:"kind"` // "norec_sum", "norec_coalesce", "pg_diff", "error_mismatch"
	Predicate    string           `json:"predicate"`
	Minimized    string           `json:"minimized,omitempty"`
	OptimizedSQL string           `json:"optimized_sql"`
	UnoptSQL     string           `json:"unopt_sql"`
	Reason       string           `json:"reason"`
	Optimized    ResultSummary    `json:"optimized"`
	Unopt        ResultSummary    `json:"unopt"`
	PGResult     *ResultSummary   `json:"pg_result,omitempty"`
}

// NoRECReport summarizes a NoREC run on one storage mode.
type NoRECReport struct {
	StorageMode    TableStorageMode `json:"storage_mode"`
	PredicatesRun  int              `json:"predicates_run"`
	Passed         int              `json:"passed"`
	BothErrored    int              `json:"both_errored"`
	SelfViolations int              `json:"self_violations"`
	PGChecked      int              `json:"pg_checked"`
	PGViolations   int              `json:"pg_violations"`
	ViolationCount int              `json:"violation_count"`
	Violations     []NoRECViolation `json:"violations,omitempty"`
}

// NoRECConfig configures a NoREC run.
type NoRECConfig struct {
	Seed           uint64
	Table          string
	PGTable        string // defaults to Table when PGClient != nil
	Mode           TableStorageMode
	Predicates     []string
	PGClient       *Client
	Timeout        time.Duration
	MaxViolations  int // 0 means default 20
	Minimize       bool
}

// RunNoREC executes for each predicate P:
//   - Optimized: SELECT COUNT(*) FROM t WHERE (P)
//   - Unopt A:   SELECT SUM(CASE WHEN (P) THEN 1 ELSE 0 END) FROM t
//   - Unopt B:   SELECT COALESCE(SUM(CASE WHEN (P) THEN 1 ELSE 0 END), 0) FROM t
//
// When PGClient is provided, it also cross-checks VibeDB's optimized result
// against PostgreSQL's optimized result (and checks SQLSTATE error agreement).
func RunNoREC(ctx context.Context, vibeClient *Client, cfg NoRECConfig) (*NoRECReport, error) {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	if cfg.MaxViolations <= 0 {
		cfg.MaxViolations = 20
	}
	if cfg.PGTable == "" {
		cfg.PGTable = cfg.Table
	}
	report := &NoRECReport{StorageMode: cfg.Mode}

	checkOne := func(pred string) (failed bool, v NoRECViolation, err error) {
		optSQL := fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE (%s)", cfg.Table, pred)
		sumSQL := fmt.Sprintf("SELECT SUM(CASE WHEN (%s) THEN 1 ELSE 0 END) FROM %s", pred, cfg.Table)
		coalSQL := fmt.Sprintf("SELECT COALESCE(SUM(CASE WHEN (%s) THEN 1 ELSE 0 END), 0) FROM %s", pred, cfg.Table)

		optRes, err := execWithTimeout(ctx, cfg.Timeout, vibeClient, optSQL)
		if err != nil {
			return false, v, fmt.Errorf("norec opt transport error: %w", err)
		}
		sumRes, err := execWithTimeout(ctx, cfg.Timeout, vibeClient, sumSQL)
		if err != nil {
			return false, v, fmt.Errorf("norec sum transport error: %w", err)
		}
		coalRes, err := execWithTimeout(ctx, cfg.Timeout, vibeClient, coalSQL)
		if err != nil {
			return false, v, fmt.Errorf("norec coalesce transport error: %w", err)
		}

		// Optional PG oracle check.
		var pgRes QueryResult
		hasPG := cfg.PGClient != nil
		if hasPG {
			pgOptSQL := fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE (%s)", cfg.PGTable, pred)
			pgRes, err = execWithTimeout(ctx, cfg.Timeout, cfg.PGClient, pgOptSQL)
			if err != nil {
				return false, v, fmt.Errorf("norec pg transport error: %w", err)
			}
			report.PGChecked++
		}

		if optRes.Err != nil || sumRes.Err != nil || coalRes.Err != nil {
			if hasPG && pgRes.Err != nil && optRes.Err != nil && sumRes.Err != nil && coalRes.Err != nil {
				report.BothErrored++
				return false, v, nil
			}
			if !hasPG && optRes.Err != nil && sumRes.Err != nil && coalRes.Err != nil {
				report.BothErrored++
				return false, v, nil
			}
			pgSum := summarizeIfPG(hasPG, pgRes)
			return true, NoRECViolation{
				Seed:         cfg.Seed,
				StorageMode:  cfg.Mode,
				Kind:         "error_mismatch",
				Predicate:    pred,
				OptimizedSQL: optSQL,
				UnoptSQL:     sumSQL,
				Reason:       "error mismatch among COUNT(*), SUM(CASE...), COALESCE(SUM(...), 0), or PG oracle",
				Optimized:    summarizeResult(optRes, nil),
				Unopt:        summarizeResult(sumRes, nil),
				PGResult:     pgSum,
			}, nil
		}

		optCount, optOK := parseSingleInt64(optRes)
		coalCount, coalOK := parseSingleInt64(coalRes)
		sumCount, sumIsNull, sumOK := parseSingleNullableInt64(sumRes)

		if !optOK || !coalOK || (!sumOK && !sumIsNull) {
			pgSum := summarizeIfPG(hasPG, pgRes)
			return true, NoRECViolation{
				Seed:         cfg.Seed,
				StorageMode:  cfg.Mode,
				Kind:         "norec_coalesce",
				Predicate:    pred,
				OptimizedSQL: optSQL,
				UnoptSQL:     coalSQL,
				Reason:       fmt.Sprintf("unexpected scalar result: optOK=%v coalOK=%v sumOK=%v sumNull=%v", optOK, coalOK, sumOK, sumIsNull),
				Optimized:    summarizeResult(optRes, nil),
				Unopt:        summarizeResult(coalRes, nil),
				PGResult:     pgSum,
			}, nil
		}

		if optCount != coalCount {
			pgSum := summarizeIfPG(hasPG, pgRes)
			return true, NoRECViolation{
				Seed:         cfg.Seed,
				StorageMode:  cfg.Mode,
				Kind:         "norec_coalesce",
				Predicate:    pred,
				OptimizedSQL: optSQL,
				UnoptSQL:     coalSQL,
				Reason:       fmt.Sprintf("NoREC COUNT(*)=%d != COALESCE(SUM(CASE...),0)=%d", optCount, coalCount),
				Optimized:    summarizeResult(optRes, nil),
				Unopt:        summarizeResult(coalRes, nil),
				PGResult:     pgSum,
			}, nil
		}

		// SUM returns NULL only on an empty table (where COUNT(*)=0).
		if (!sumIsNull && optCount != sumCount) || (sumIsNull && optCount != 0) {
			pgSum := summarizeIfPG(hasPG, pgRes)
			return true, NoRECViolation{
				Seed:         cfg.Seed,
				StorageMode:  cfg.Mode,
				Kind:         "norec_sum",
				Predicate:    pred,
				OptimizedSQL: optSQL,
				UnoptSQL:     sumSQL,
				Reason:       fmt.Sprintf("NoREC COUNT(*)=%d != SUM(CASE...)=%v (isNull=%v)", optCount, sumCount, sumIsNull),
				Optimized:    summarizeResult(optRes, nil),
				Unopt:        summarizeResult(sumRes, nil),
				PGResult:     pgSum,
			}, nil
		}

		if hasPG {
			if pgRes.Err != nil {
				pgSum := summarizeResult(pgRes, nil)
				return true, NoRECViolation{
					Seed:         cfg.Seed,
					StorageMode:  cfg.Mode,
					Kind:         "pg_diff",
					Predicate:    pred,
					OptimizedSQL: optSQL,
					UnoptSQL:     sumSQL,
					Reason:       fmt.Sprintf("VibeDB succeeded (%d) but PG errored (%s)", optCount, pgRes.Err.Error()),
					Optimized:    summarizeResult(optRes, nil),
					Unopt:        summarizeResult(sumRes, nil),
					PGResult:     &pgSum,
				}, nil
			}
			pgCount, pgOK := parseSingleInt64(pgRes)
			if !pgOK || pgCount != optCount {
				pgSum := summarizeResult(pgRes, nil)
				return true, NoRECViolation{
					Seed:         cfg.Seed,
					StorageMode:  cfg.Mode,
					Kind:         "pg_diff",
					Predicate:    pred,
					OptimizedSQL: optSQL,
					UnoptSQL:     sumSQL,
					Reason:       fmt.Sprintf("VibeDB COUNT(*)=%d != PG COUNT(*)=%d", optCount, pgCount),
					Optimized:    summarizeResult(optRes, nil),
					Unopt:        summarizeResult(sumRes, nil),
					PGResult:     &pgSum,
				}, nil
			}
		}

		return false, v, nil
	}

	for _, pred := range cfg.Predicates {
		report.PredicatesRun++
		failed, viol, err := checkOne(pred)
		if err != nil {
			return report, err
		}
		if !failed {
			report.Passed++
			continue
		}
		if viol.Kind == "pg_diff" {
			report.PGViolations++
		} else {
			report.SelfViolations++
		}
		if len(report.Violations) < cfg.MaxViolations {
			if cfg.Minimize {
				viol.Minimized = MinimizeBooleanPredicate(pred, func(cand string) bool {
					f, _, e := checkOne(cand)
					return e == nil && f
				})
			}
			report.Violations = append(report.Violations, viol)
		}
	}
	report.ViolationCount = report.SelfViolations + report.PGViolations
	return report, nil
}

func summarizeIfPG(hasPG bool, pgRes QueryResult) *ResultSummary {
	if !hasPG {
		return nil
	}
	s := summarizeResult(pgRes, nil)
	return &s
}

func parseSingleInt64(res QueryResult) (int64, bool) {
	v, isNull, ok := parseSingleNullableInt64(res)
	return v, ok && !isNull
}

func parseSingleNullableInt64(res QueryResult) (val int64, isNull bool, ok bool) {
	if res.Err != nil || len(res.Rows) != 1 || len(res.Rows[0]) != 1 {
		return 0, false, false
	}
	var col ColumnDesc
	if len(res.Columns) > 0 {
		col = res.Columns[0]
	}
	cv := CanonicalizeCell(col, res.Rows[0][0])
	switch cv.Kind {
	case KindNull:
		return 0, true, true
	case KindNumber:
		i, err := strconv.ParseInt(cv.Text, 10, 64)
		if err != nil {
			return 0, false, false
		}
		return i, false, true
	default:
		return 0, false, false
	}
}

// MinimizeBooleanPredicate greedily shrinks a boolean predicate composed of
// top-level AND/OR clauses or outer NOT(...) while preservesFailure returns true.
func MinimizeBooleanPredicate(pred string, preservesFailure func(candidate string) bool) string {
	cur := strings.TrimSpace(pred)
	for {
		improved := false
		// Strip redundant outer parentheses.
		if stripped, ok := stripOuterParens(cur); ok && preservesFailure(stripped) {
			cur = stripped
			improved = true
			continue
		}
		// Try removing outer NOT(...).
		if strings.HasPrefix(strings.ToUpper(cur), "NOT ") {
			inner := strings.TrimSpace(cur[4:])
			if stripped, ok := stripOuterParens(inner); ok {
				inner = stripped
			}
			if inner != "" && preservesFailure(inner) {
				cur = inner
				improved = true
				continue
			}
		}
		// Try each top-level AND / OR conjunct/disjunct individually.
		parts := splitTopLevelBoolOp(cur, "AND")
		if len(parts) == 1 {
			parts = splitTopLevelBoolOp(cur, "OR")
		}
		if len(parts) > 1 {
			for _, p := range parts {
				p = strings.TrimSpace(p)
				if p != "" && p != cur && preservesFailure(p) {
					cur = p
					improved = true
					break
				}
			}
		}
		if !improved {
			break
		}
	}
	return cur
}

func stripOuterParens(s string) (string, bool) {
	if len(s) < 2 || s[0] != '(' || s[len(s)-1] != ')' {
		return "", false
	}
	depth := 0
	inStr := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch == '\'' {
			if inStr && i+1 < len(s) && s[i+1] == '\'' {
				i++
				continue
			}
			inStr = !inStr
			continue
		}
		if inStr {
			continue
		}
		if ch == '(' {
			depth++
		} else if ch == ')' {
			depth--
			if depth == 0 && i < len(s)-1 {
				return "", false
			}
		}
	}
	if depth != 0 {
		return "", false
	}
	return strings.TrimSpace(s[1 : len(s)-1]), true
}

func splitTopLevelBoolOp(s, op string) []string {
	var parts []string
	depth := 0
	inStr := false
	start := 0
	upper := strings.ToUpper(s)
	opLen := len(op)
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch == '\'' {
			if inStr && i+1 < len(s) && s[i+1] == '\'' {
				i++
				continue
			}
			inStr = !inStr
			continue
		}
		if inStr {
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			depth--
		default:
			if depth == 0 && i+opLen <= len(s) && upper[i:i+opLen] == op {
				leftOK := i == 0 || isWordSep(s[i-1])
				rightOK := i+opLen == len(s) || isWordSep(s[i+opLen])
				if leftOK && rightOK {
					parts = append(parts, strings.TrimSpace(s[start:i]))
					start = i + opLen
					i += opLen - 1
				}
			}
		}
	}
	parts = append(parts, strings.TrimSpace(s[start:]))
	return parts
}

func isWordSep(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '(' || b == ')'
}
