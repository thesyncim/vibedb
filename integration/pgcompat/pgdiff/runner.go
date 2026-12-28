package pgdiff

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/thesyncim/vibejson"
)

// DefaultBaseSeed is the deterministic starting seed when --base-seed is not set.
const DefaultBaseSeed uint64 = 0x5649424544423031 // "VIBEDB01"

// EndpointDialer opens a fresh PostgreSQL v3 wire connection for one session.
type EndpointDialer func(ctx context.Context) (*Client, error)

// Config controls a differential fuzzing run.
type Config struct {
	VibeDBDSN           string
	PostgresDSN         string
	Profile             string
	Seeds               int
	QueriesPerSeed      int
	ExplicitSeed        *uint64
	BaseSeed            uint64
	QueryTimeout        time.Duration
	StopOnFirstMismatch bool
	EnableTLP           bool
	TLPPredicates       int
	EnableDQP           bool
	Minimize            bool
}

func (c *Config) normalize() {
	if c.Profile == "" {
		c.Profile = ProfileCore
	}
	if c.Seeds <= 0 {
		c.Seeds = 5
	}
	if c.QueriesPerSeed <= 0 {
		c.QueriesPerSeed = 40
	}
	if c.BaseSeed == 0 {
		c.BaseSeed = DefaultBaseSeed
	}
	if c.QueryTimeout <= 0 {
		c.QueryTimeout = 10 * time.Second
	}
	if c.TLPPredicates <= 0 {
		c.TLPPredicates = 10
	}
}

// ResultSummary is a concise, serializable snapshot of one engine's output.
type ResultSummary struct {
	Error      *PGError   `json:"error,omitempty"`
	CommandTag string     `json:"command_tag,omitempty"`
	Columns    []string   `json:"columns,omitempty"`
	RowCount   int        `json:"row_count"`
	Rows       [][]string `json:"rows,omitempty"`
	Truncated  bool       `json:"truncated,omitempty"`
}

func summarizeResult(res QueryResult, canonRows [][]CanonicalValue) ResultSummary {
	s := ResultSummary{
		Error:      res.Err,
		CommandTag: res.CommandTag,
		RowCount:   len(res.Rows),
	}
	if len(res.Columns) > 0 {
		s.Columns = make([]string, len(res.Columns))
		for i, c := range res.Columns {
			s.Columns[i] = c.Name
		}
	}
	if canonRows == nil && len(res.Rows) > 0 {
		canonRows = CanonicalizeRows(res)
	}
	const maxPreviewRows = 50
	limit := len(canonRows)
	if limit > maxPreviewRows {
		limit = maxPreviewRows
		s.Truncated = true
	}
	if limit > 0 {
		s.Rows = make([][]string, limit)
		for i := 0; i < limit; i++ {
			row := make([]string, len(canonRows[i]))
			for j, cell := range canonRows[i] {
				row[j] = cell.String()
			}
			s.Rows[i] = row
		}
	}
	return s
}

// Mismatch captures a single differential discrepancy with full replay context.
type Mismatch struct {
	Seed           uint64        `json:"seed"`
	SeedHex        string        `json:"seed_hex"`
	QueriesPerSeed int           `json:"queries_per_seed"`
	StepIndex      int           `json:"step_index"`
	Kind           MismatchKind  `json:"kind"`
	Reason         string        `json:"reason"`
	Ordered        bool          `json:"ordered"`
	SQL            string        `json:"sql"`
	History        []string      `json:"history"`
	Minimized      bool          `json:"minimized,omitempty"`
	Postgres       ResultSummary `json:"postgres"`
	VibeDB         ResultSummary `json:"vibedb"`
}

// FormatReproducer formats a copy-pasteable minimal reproducer for stderr/logs.
func (m Mismatch) FormatReproducer() string {
	var b strings.Builder
	fmt.Fprintf(&b, "=== PGDIFF MISMATCH DETECTED ===\n")
	fmt.Fprintf(&b, "Seed:    %s\n", m.SeedHex)
	fmt.Fprintf(&b, "Replay:  vibedb-pgdiff --seed %s --queries %d\n", m.SeedHex, m.QueriesPerSeed)
	fmt.Fprintf(&b, "Step:    %d (ordered=%v, kind=%s)\n", m.StepIndex, m.Ordered, m.Kind)
	fmt.Fprintf(&b, "Reason:  %s\n\n", m.Reason)

	b.WriteString("-- Setup + prior DML/DDL history:\n")
	for _, stmt := range m.History {
		b.WriteString(stmt)
		b.WriteString(";\n")
	}
	b.WriteString("\n-- Failing statement:\n")
	b.WriteString(m.SQL)
	b.WriteString(";\n\n")

	b.WriteString("-- PostgreSQL result:\n")
	writeResultSummary(&b, m.Postgres)
	b.WriteString("\n-- VibeDB result:\n")
	writeResultSummary(&b, m.VibeDB)
	b.WriteString("================================\n")
	return b.String()
}

func writeResultSummary(b *strings.Builder, s ResultSummary) {
	if s.Error != nil {
		fmt.Fprintf(b, "ERROR (%s): %s\n", s.Error.Code, s.Error.Message)
		if s.Error.Detail != "" {
			fmt.Fprintf(b, "DETAIL: %s\n", s.Error.Detail)
		}
		return
	}
	fmt.Fprintf(b, "OK (%s), %d row(s)\n", s.CommandTag, s.RowCount)
	if len(s.Columns) > 0 {
		fmt.Fprintf(b, "Columns: [%s]\n", strings.Join(s.Columns, ", "))
	}
	for i, row := range s.Rows {
		fmt.Fprintf(b, "  row[%d]: [%s]\n", i, strings.Join(row, ", "))
	}
	if s.Truncated {
		fmt.Fprintf(b, "  ... (%d total rows, truncated)\n", s.RowCount)
	}
}

// Report aggregates statistics and any mismatches across a differential run.
type Report struct {
	Profile               string     `json:"profile,omitempty"`
	SeedsRun              int        `json:"seeds_run"`
	StatementsExecuted    int        `json:"statements_executed"`
	StatementsSucceeded   int        `json:"statements_succeeded"`
	StatementsBothErrored int        `json:"statements_both_errored"`
	DDLCount              int        `json:"ddl_count"`
	DMLCount              int        `json:"dml_count"`
	QueryCount            int        `json:"query_count"`
	MismatchCount         int        `json:"mismatch_count"`
	Mismatches            []Mismatch `json:"mismatches,omitempty"`
	TLP                   *TLPReport `json:"tlp,omitempty"`
	DQP                   *DQPReport `json:"dqp,omitempty"`
	DurationMS            int64      `json:"duration_ms"`
}

// MarshalJSONBytes encodes the report using vibejson.
func (r *Report) MarshalJSONBytes() ([]byte, error) {
	return vibejson.Marshal(r)
}

// Run executes the differential oracle against the configured PostgreSQL and
// VibeDB DSNs.
func Run(ctx context.Context, cfg Config) (*Report, error) {
	pgDialer := func(dctx context.Context) (*Client, error) {
		// Replay uses deterministic table names. Keep setup and cleanup
		// private, even when two runs use the same seed on the same server.
		client, err := Dial(dctx, cfg.PostgresDSN)
		if err != nil {
			return nil, err
		}
		result, err := client.Exec(dctx, "SET search_path = pg_temp")
		if err == nil && result.Err != nil {
			err = result.Err
		}
		if err != nil {
			_ = client.Close()
			return nil, fmt.Errorf("isolate PostgreSQL reference schema: %w", err)
		}
		return client, nil
	}
	vibeDialer := func(dctx context.Context) (*Client, error) {
		return Dial(dctx, cfg.VibeDBDSN)
	}
	return RunWithDialers(ctx, cfg, pgDialer, vibeDialer)
}

// RunWithDialers executes the differential oracle using custom connection
// dialers (for example, in-process pgwire.Server over net.Pipe).
func RunWithDialers(ctx context.Context, cfg Config, pgDialer, vibeDialer EndpointDialer) (*Report, error) {
	cfg.normalize()
	start := time.Now()
	report := &Report{Profile: cfg.Profile}
	if cfg.EnableTLP {
		report.TLP = &TLPReport{}
	}
	if cfg.EnableDQP {
		report.DQP = &DQPReport{}
	}

	var seeds []uint64
	if cfg.ExplicitSeed != nil {
		seeds = []uint64{*cfg.ExplicitSeed}
	} else {
		seeds = make([]uint64, cfg.Seeds)
		for i := 0; i < cfg.Seeds; i++ {
			// SplitMix64 mixing from BaseSeed so consecutive indices explore distinct state spaces.
			seeds[i] = splitMix64(cfg.BaseSeed + uint64(i)*0x9e3779b97f4a7c15)
		}
	}

	for _, seed := range seeds {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		var plan SessionPlan
		if cfg.Profile == ProfileExtended {
			plan = GenerateExtendedSession(seed, cfg.QueriesPerSeed)
		} else {
			plan = GenerateSession(seed, cfg.QueriesPerSeed)
		}
		mismatch, err := runSession(ctx, cfg, plan, pgDialer, vibeDialer, report)
		if err != nil {
			report.DurationMS = time.Since(start).Milliseconds()
			return report, fmt.Errorf("seed 0x%016x: %w", seed, err)
		}
		report.SeedsRun++
		if mismatch != nil {
			if cfg.Minimize {
				mismatch = minimizeMismatch(ctx, cfg, plan.Cleanup, *mismatch, pgDialer, vibeDialer)
			}
			report.Mismatches = append(report.Mismatches, *mismatch)
			report.MismatchCount = len(report.Mismatches)
			if cfg.StopOnFirstMismatch {
				break
			}
		}
	}

	report.DurationMS = time.Since(start).Milliseconds()
	return report, nil
}

func dialWithTimeout(ctx context.Context, timeout time.Duration, dial EndpointDialer) (*Client, error) {
	dctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return dial(dctx)
}

func execWithTimeout(ctx context.Context, timeout time.Duration, client *Client, sql string) (QueryResult, error) {
	qctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return client.Exec(qctx, sql)
}

func runSession(
	ctx context.Context,
	cfg Config,
	plan SessionPlan,
	pgDialer, vibeDialer EndpointDialer,
	report *Report,
) (*Mismatch, error) {
	pgClient, err := dialWithTimeout(ctx, cfg.QueryTimeout, pgDialer)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	defer func() { _ = pgClient.Close() }()

	vibeClient, err := dialWithTimeout(ctx, cfg.QueryTimeout, vibeDialer)
	if err != nil {
		return nil, fmt.Errorf("connect vibedb: %w", err)
	}
	defer func() { _ = vibeClient.Close() }()

	// Clean up persistent VibeDB tables and any custom dialer fixtures.
	// Run isolates the reference schema before issuing any DROP statements.
	runCleanup := func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), cfg.QueryTimeout)
		defer cancel()
		for _, stmt := range plan.Cleanup {
			_, _ = pgClient.Exec(cleanCtx, stmt.SQL)
			_, _ = vibeClient.Exec(cleanCtx, stmt.SQL)
		}
	}
	runCleanup()
	defer runCleanup()

	all := slices.Concat(plan.Setup, plan.Queries)

	// Keep only DDL and mutating DML statements in the minimal history needed
	// to reproduce a failing statement.
	history := make([]string, 0, len(plan.Setup))

	for idx, stmt := range all {
		pgRes, pgErr := execWithTimeout(ctx, cfg.QueryTimeout, pgClient, stmt.SQL)
		if pgErr != nil {
			return nil, fmt.Errorf("postgres transport error at step %d (%s): %w", idx, stmt.SQL, pgErr)
		}

		vibeRes, vibeErr := execWithTimeout(ctx, cfg.QueryTimeout, vibeClient, stmt.SQL)
		if vibeErr != nil {
			return nil, fmt.Errorf("vibedb transport error at step %d (%s): %w", idx, stmt.SQL, vibeErr)
		}

		report.StatementsExecuted++
		switch stmt.Kind {
		case StmtDDL:
			report.DDLCount++
		case StmtDML:
			report.DMLCount++
		case StmtQuery:
			report.QueryCount++
		}

		comp := CompareResults(pgRes, vibeRes, stmt.Ordered)
		if !comp.Match {
			return &Mismatch{
				Seed:           plan.Seed,
				SeedHex:        fmt.Sprintf("0x%016x", plan.Seed),
				QueriesPerSeed: cfg.QueriesPerSeed,
				StepIndex:      idx,
				Kind:           comp.Kind,
				Reason:         comp.Reason,
				Ordered:        stmt.Ordered,
				SQL:            stmt.SQL,
				History:        slices.Clone(history),
				Postgres:       summarizeResult(pgRes, comp.PGRows),
				VibeDB:         summarizeResult(vibeRes, comp.VibeRows),
			}, nil
		}

		if pgRes.Err != nil {
			report.StatementsBothErrored++
		} else {
			report.StatementsSucceeded++
			if stmt.Kind == StmtDDL || stmt.Kind == StmtDML {
				history = append(history, stmt.SQL)
			}
		}
	}

	if cfg.EnableTLP && cfg.Profile == ProfileExtended {
		preds := GenerateTLPPredicates(plan.Seed, cfg.TLPPredicates)
		pTable := plan.Prefix + "_p"
		cTable := plan.Prefix + "_c"
		tlpCols := "id, grp, val, amt, active, label"
		tlpRes, err := RunTLPExtended(ctx, vibeClient, "vibedb", plan.Seed, pTable, cTable, tlpCols, preds, false, cfg.QueryTimeout)
		if err != nil {
			return nil, fmt.Errorf("tlp vibedb: %w", err)
		}
		report.TLP.ChecksRun += tlpRes.ChecksRun
		report.TLP.ChecksPassed += tlpRes.ChecksPassed
		report.TLP.ChecksErrored += tlpRes.ChecksErrored
		report.TLP.Violations = append(report.TLP.Violations, tlpRes.Violations...)
		report.TLP.ViolationCount = len(report.TLP.Violations)
	}

	if cfg.EnableDQP {
		var dqpQueries []Statement
		for _, q := range plan.Queries {
			if q.Kind == StmtQuery {
				dqpQueries = append(dqpQueries, q)
				if len(dqpQueries) >= 20 {
					break
				}
			}
		}
		if cfg.Profile == ProfileExtended {
			dqpQueries = append(dqpQueries, GenerateDQPQueries(plan.Prefix)...)
		}
		dqpRes, err := RunDQP(ctx, pgClient, "postgres", dqpQueries, nil, cfg.QueryTimeout)
		if err != nil {
			return nil, fmt.Errorf("dqp postgres: %w", err)
		}
		report.DQP.ChecksRun += dqpRes.ChecksRun
		report.DQP.ChecksPassed += dqpRes.ChecksPassed
		if len(report.DQP.KnobsSkipped) == 0 && len(dqpRes.KnobsSkipped) > 0 {
			report.DQP.KnobsSkipped = dqpRes.KnobsSkipped
		}
		report.DQP.Violations = append(report.DQP.Violations, dqpRes.Violations...)
		report.DQP.ViolationCount = len(report.DQP.Violations)
	}

	return nil, nil
}

func minimizeMismatch(
	ctx context.Context,
	cfg Config,
	cleanup []Statement,
	m Mismatch,
	pgDialer, vibeDialer EndpointDialer,
) *Mismatch {
	reproduces := func(history []string) bool {
		pgClient, err := dialWithTimeout(ctx, cfg.QueryTimeout, pgDialer)
		if err != nil {
			return false
		}
		defer func() { _ = pgClient.Close() }()
		vibeClient, err := dialWithTimeout(ctx, cfg.QueryTimeout, vibeDialer)
		if err != nil {
			return false
		}
		defer func() { _ = vibeClient.Close() }()

		runClean := func() {
			cctx, cancel := context.WithTimeout(context.Background(), cfg.QueryTimeout)
			defer cancel()
			for _, st := range cleanup {
				_, _ = pgClient.Exec(cctx, st.SQL)
				_, _ = vibeClient.Exec(cctx, st.SQL)
			}
		}
		runClean()
		defer runClean()

		for _, sql := range history {
			if _, err := execWithTimeout(ctx, cfg.QueryTimeout, pgClient, sql); err != nil {
				return false
			}
			if _, err := execWithTimeout(ctx, cfg.QueryTimeout, vibeClient, sql); err != nil {
				return false
			}
		}
		pgRes, err := execWithTimeout(ctx, cfg.QueryTimeout, pgClient, m.SQL)
		if err != nil {
			return false
		}
		vibeRes, err := execWithTimeout(ctx, cfg.QueryTimeout, vibeClient, m.SQL)
		if err != nil {
			return false
		}
		comp := CompareResults(pgRes, vibeRes, m.Ordered)
		return !comp.Match && comp.Kind == m.Kind
	}

	if len(m.History) > 0 {
		m.History = MinimizeHistory(m.History, reproduces)
		m.Minimized = true
	}
	return &m
}

func splitMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}
