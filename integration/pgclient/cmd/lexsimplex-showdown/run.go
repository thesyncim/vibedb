package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"
)

// stepError names the statement that failed inside a multi-step query.
type stepError struct {
	sql  string
	args []any
	err  error
}

func (e *stepError) Error() string { return e.err.Error() }
func (e *stepError) Unwrap() error { return e.err }

// execQuery runs every step of q for one parameter tuple and returns the
// final step's rows.
func execQuery(ctx context.Context, s session, q querySpec, p []any) ([][]any, error) {
	var prev [][]any
	for i, st := range q.steps {
		switch {
		case i == 0:
			args := p
			if st.args != nil {
				args = st.args(p, nil)
			}
			rows, err := safeQuery(ctx, s, st.sql, args)
			if err != nil {
				return nil, &stepError{st.sql, args, err}
			}
			prev = rows
		case st.each:
			var acc [][]any
			for _, r := range prev {
				args := st.args(p, r)
				rows, err := safeQuery(ctx, s, st.sql, args)
				if err != nil {
					return nil, &stepError{st.sql, args, err}
				}
				acc = append(acc, rows...)
			}
			prev = acc
		default:
			if len(prev) == 0 {
				return nil, nil
			}
			args := st.args(p, prev[0])
			rows, err := safeQuery(ctx, s, st.sql, args)
			if err != nil {
				return nil, &stepError{st.sql, args, err}
			}
			prev = rows
		}
	}
	return prev, nil
}

type verification struct {
	Status      string `json:"status"`
	ParamSets   int    `json:"param_sets"`
	Matched     int    `json:"matched_param_sets"`
	PGRows      int    `json:"pg_rows_total"`
	VDBRows     int    `json:"vibedb_rows_total"`
	PGEmptySets int    `json:"pg_empty_param_sets"`
	// FloatTolerant counts matched parameter sets whose rows agree only
	// within floatTolerance (for example real columns stored as float4 by
	// PostgreSQL and at higher precision by VibeDB).
	FloatTolerant int      `json:"float_tolerant_param_sets,omitempty"`
	MinOverlap    float64  `json:"min_overlap,omitempty"`
	MeanOverlap   float64  `json:"mean_overlap,omitempty"`
	PGHash        string   `json:"pg_hash"`
	VDBHash       string   `json:"vibedb_hash,omitempty"`
	Detail        string   `json:"detail,omitempty"`
	Error         string   `json:"error,omitempty"`
	FailingSQL    string   `json:"failing_sql,omitempty"`
	FailingArgs   []string `json:"failing_args,omitempty"`
}

type planInfo struct {
	PG         string   `json:"pg,omitempty"`
	PGError    string   `json:"pg_error,omitempty"`
	Missing    []string `json:"missing_indexes,omitempty"`
	IndexesHit bool     `json:"indexes_hit"`
	VibeDB     string   `json:"vibedb,omitempty"`
	VDBError   string   `json:"vibedb_error,omitempty"`
}

type engineLatency struct {
	FirstNS    int64         `json:"first_exec_ns"`
	Serial     *latencyStats `json:"serial,omitempty"`
	Concurrent *latencyStats `json:"concurrent,omitempty"`
	Skipped    string        `json:"skipped,omitempty"`
}

type queryResult struct {
	Name         string         `json:"name"`
	Pattern      string         `json:"pattern"`
	Tables       []string       `json:"tables"`
	Indexes      []string       `json:"pg_indexes"`
	Compare      compareMode    `json:"compare"`
	Heavy        bool           `json:"heavy"`
	SQL          []string       `json:"sql"`
	SampleError  string         `json:"sample_error,omitempty"`
	Verification verification   `json:"verification"`
	Plan         *planInfo      `json:"plan,omitempty"`
	PG           *engineLatency `json:"pg,omitempty"`
	VibeDB       *engineLatency `json:"vibedb,omitempty"`
	RatioP50     float64        `json:"vibedb_pg_ratio_p50,omitempty"`
	RatioP99     float64        `json:"vibedb_pg_ratio_p99,omitempty"`
	RatioConcTP  float64        `json:"vibedb_pg_ratio_concurrent_throughput,omitempty"`
}

type probeResult struct {
	Name     string `json:"name"`
	SQL      string `json:"sql"`
	PG       string `json:"pg,omitempty"`
	PGError  string `json:"pg_error,omitempty"`
	VibeDB   string `json:"vibedb,omitempty"`
	VDBError string `json:"vibedb_error,omitempty"`
	Match    bool   `json:"match"`
}

// pool holds one engine's sessions: sessions[0] does verification and the
// serial phase; all of them run the concurrent phase.
type pool struct {
	eng      engine
	sessions []session
}

func openPool(ctx context.Context, e engine, n int) (*pool, error) {
	p := &pool{eng: e}
	for i := 0; i < n; i++ {
		s, err := e.newSession(ctx)
		if err != nil {
			p.close()
			return nil, fmt.Errorf("%s session %d: %w", e.label(), i, err)
		}
		p.sessions = append(p.sessions, s)
	}
	return p, nil
}

func (p *pool) close() {
	for _, s := range p.sessions {
		s.close()
	}
	p.sessions = nil
}

type runner struct {
	cfg        config
	pg, vdb    *pool
	dataDiffer map[string]bool
}

func (r *runner) timeoutCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), r.cfg.timeout)
}

func (r *runner) runQuery(q querySpec, params [][]any) queryResult {
	res := queryResult{
		Name: q.name, Pattern: q.pattern, Tables: q.tables, Indexes: q.indexes,
		Compare: q.compare, Heavy: q.heavy,
	}
	for _, st := range q.steps {
		res.SQL = append(res.SQL, st.sql)
	}
	pgFirst, vdbFirst, pgOK, vdbOK := r.verify(q, params, &res.Verification)
	if r.cfg.explain {
		res.Plan = r.explain(q, params[0])
	}
	if r.cfg.verifyOnly {
		res.PG = &engineLatency{FirstNS: pgFirst, Skipped: "verify-only"}
		if r.vdb != nil {
			res.VibeDB = &engineLatency{FirstNS: vdbFirst, Skipped: "verify-only"}
		}
		return res
	}
	res.PG = r.measure(r.pg, q, params, pgOK)
	res.PG.FirstNS = pgFirst
	if r.vdb != nil {
		res.VibeDB = r.measure(r.vdb, q, params, vdbOK)
		res.VibeDB.FirstNS = vdbFirst
		if res.PG.Serial != nil && res.VibeDB.Serial != nil {
			res.RatioP50 = ratio(res.VibeDB.Serial.P50NS, res.PG.Serial.P50NS)
			res.RatioP99 = ratio(res.VibeDB.Serial.P99NS, res.PG.Serial.P99NS)
		}
		if res.PG.Concurrent != nil && res.VibeDB.Concurrent != nil && res.PG.Concurrent.Throughput > 0 {
			res.RatioConcTP = res.VibeDB.Concurrent.Throughput / res.PG.Concurrent.Throughput
		}
	}
	return res
}

// verify runs every parameter tuple once on each engine and compares.
func (r *runner) verify(q querySpec, params [][]any, v *verification) (pgFirst, vdbFirst int64, pgOK, vdbOK bool) {
	v.ParamSets = len(params)
	var pgAll, vdbAll []string
	var overlapSum float64
	v.MinOverlap = 1
	pgOK, vdbOK = true, r.vdb != nil
	for i, p := range params {
		ctx, cancel := r.timeoutCtx()
		start := time.Now()
		pgRows, pgErr := execQuery(ctx, r.pg.sessions[0], q, p)
		if i == 0 {
			pgFirst = int64(time.Since(start))
		}
		cancel()
		if pgErr != nil {
			pgOK = false
			if v.Error == "" {
				v.Status = "pg-error"
				v.Error = "postgres: " + pgErr.Error()
				v.FailingSQL, v.FailingArgs = failingStatement(q, pgErr, p)
			}
			continue
		}
		v.PGRows += len(pgRows)
		if len(pgRows) == 0 {
			v.PGEmptySets++
		}
		pgCanon := canonRows(pgRows, false)
		pgAll = append(pgAll, pgCanon...)
		pgAll = append(pgAll, "")
		if r.vdb == nil {
			continue
		}
		ctx, cancel = r.timeoutCtx()
		start = time.Now()
		vdbRows, vdbErr := execQuery(ctx, r.vdb.sessions[0], q, p)
		if i == 0 {
			vdbFirst = int64(time.Since(start))
		}
		cancel()
		if vdbErr != nil {
			vdbOK = false
			if v.Status != "vibedb-error" && v.Status != "pg-error" {
				v.Status = "vibedb-error"
				v.Error = vdbErr.Error()
				v.FailingSQL, v.FailingArgs = failingStatement(q, vdbErr, p)
			}
			continue
		}
		v.VDBRows += len(vdbRows)
		vdbCanon := canonRows(vdbRows, false)
		vdbAll = append(vdbAll, vdbCanon...)
		vdbAll = append(vdbAll, "")
		if hashRows(pgCanon) == hashRows(vdbCanon) {
			v.Matched++
			overlapSum++
			continue
		}
		if rowsClose(pgCanon, vdbCanon) {
			v.Matched++
			v.FloatTolerant++
			overlapSum++
			continue
		}
		if q.compare == compareTopK {
			ov := keyOverlap(pgRows, vdbRows, q.keyCols)
			overlapSum += ov
			v.MinOverlap = min(v.MinOverlap, ov)
		} else {
			v.MinOverlap = 0
		}
		if v.Detail == "" {
			v.Detail = fmt.Sprintf("param set %d %v: %s", i, shortArgs(p), firstDifference(pgCanon, vdbCanon))
		}
	}
	v.PGHash = hashRows(pgAll)
	if r.vdb == nil {
		if v.Status == "" {
			v.Status = "pg-only"
		}
		v.MinOverlap = 0
		return
	}
	v.VDBHash = hashRows(vdbAll)
	if v.Status != "" {
		v.MinOverlap = 0
		return
	}
	v.MeanOverlap = overlapSum / float64(len(params))
	differs := false
	for _, t := range q.tables {
		if r.dataDiffer[t] {
			differs = true
		}
	}
	switch {
	case v.Matched == len(params):
		v.Status = "match"
		v.MinOverlap, v.MeanOverlap = 0, 0
	case differs:
		v.Status = "data-differs"
	case q.compare == compareTopK:
		v.Status = "approx"
	default:
		v.Status = "mismatch"
		v.MinOverlap, v.MeanOverlap = 0, 0
	}
	return
}

func failingStatement(q querySpec, err error, p []any) (string, []string) {
	var se *stepError
	if errors.As(err, &se) {
		return oneLine(se.sql), shortArgs(se.args)
	}
	return oneLine(q.steps[0].sql), shortArgs(p)
}

func shortArgs(args []any) []string {
	out := make([]string, len(args))
	for i, a := range args {
		s := canonValue(a)
		if len(s) > 60 {
			s = s[:60] + fmt.Sprintf("...(%d bytes)", len(s))
		}
		out[i] = s
	}
	return out
}

// measure runs warmup, a serial phase on one session and a concurrent phase
// on every session, each bounded by --iterations and --phase-budget.
func (r *runner) measure(p *pool, q querySpec, params [][]any, ok bool) *engineLatency {
	lat := &engineLatency{}
	if !ok {
		lat.Skipped = "query failed verification on this engine"
		return lat
	}
	iters := r.cfg.iterations
	if q.heavy {
		iters = r.cfg.heavyIterations
	}
	warm := min(r.cfg.warmup, iters)
	for i := 0; i < warm; i++ {
		ctx, cancel := r.timeoutCtx()
		_, _ = execQuery(ctx, p.sessions[0], q, params[i%len(params)])
		cancel()
	}
	lat.Serial = r.phase([]session{p.sessions[0]}, q, params, iters)
	if len(p.sessions) > 1 {
		lat.Concurrent = r.phase(p.sessions, q, params, iters)
	}
	return lat
}

func (r *runner) phase(sessions []session, q querySpec, params [][]any, perWorker int) *latencyStats {
	var mu sync.Mutex
	var all []time.Duration
	errCount := 0
	deadline := time.Now().Add(r.cfg.phaseBudget)
	var wg sync.WaitGroup
	start := time.Now()
	for w, s := range sessions {
		wg.Add(1)
		go func(w int, s session) {
			defer wg.Done()
			local := make([]time.Duration, 0, perWorker)
			errs := 0
			for i := 0; i < perWorker && time.Now().Before(deadline); i++ {
				ctx, cancel := r.timeoutCtx()
				t := time.Now()
				_, err := execQuery(ctx, s, q, params[(w*7+i)%len(params)])
				d := time.Since(t)
				cancel()
				if err != nil {
					errs++
					continue
				}
				local = append(local, d)
			}
			mu.Lock()
			all = append(all, local...)
			errCount += errs
			mu.Unlock()
		}(w, s)
	}
	wg.Wait()
	st := summarize(all, errCount, time.Since(start))
	return &st
}

func (r *runner) explain(q querySpec, p []any) *planInfo {
	info := &planInfo{}
	st := q.steps[0]
	args := p
	if st.args != nil {
		args = st.args(p, nil)
	}
	text := "EXPLAIN " + st.sql
	ctx, cancel := r.timeoutCtx()
	rows, err := safeQuery(ctx, r.pg.sessions[0], text, args)
	cancel()
	if err != nil {
		info.PGError = err.Error()
	} else {
		info.PG = planText(rows)
		// Each entry names one index, or alternatives separated by "|" when
		// the schema offers more than one index for the same access path.
		for _, idx := range q.indexes {
			hit := false
			for _, alt := range strings.Split(idx, "|") {
				if strings.Contains(info.PG, alt) {
					hit = true
				}
			}
			if !hit {
				info.Missing = append(info.Missing, idx)
			}
		}
		info.IndexesHit = len(info.Missing) == 0
	}
	if r.vdb != nil {
		ctx, cancel := r.timeoutCtx()
		rows, err := safeQuery(ctx, r.vdb.sessions[0], text, args)
		cancel()
		if err != nil {
			info.VDBError = err.Error()
		} else {
			info.VibeDB = planText(rows)
		}
	}
	return info
}

func planText(rows [][]any) string {
	var b strings.Builder
	for _, r := range rows {
		for i, v := range r {
			if i > 0 {
				b.WriteString(" ")
			}
			b.WriteString(fmt.Sprint(v))
		}
		b.WriteByte('\n')
	}
	return b.String()
}

func (r *runner) runProbes() []probeResult {
	var out []probeResult
	for _, fp := range featureProbes() {
		pr := probeResult{Name: fp.name, SQL: fp.sql}
		args := probeArgs(fp)
		ctx, cancel := r.timeoutCtx()
		rows, err := safeQuery(ctx, r.pg.sessions[0], fp.sql, args)
		cancel()
		if err != nil {
			pr.PGError = err.Error()
		} else {
			pr.PG = strings.Join(canonRows(rows, false), "; ")
		}
		if r.vdb != nil {
			ctx, cancel := r.timeoutCtx()
			rows, err := safeQuery(ctx, r.vdb.sessions[0], fp.sql, args)
			cancel()
			if err != nil {
				pr.VDBError = err.Error()
			} else {
				pr.VibeDB = strings.Join(canonRows(rows, false), "; ")
			}
			pr.Match = pr.PGError == "" && pr.VDBError == "" && pr.PG == pr.VibeDB
		}
		out = append(out, pr)
	}
	return out
}

// tableCounts compares row counts of every suite table on both engines;
// queries over a table whose counts differ report "data-differs" instead of
// a mismatch, because their inputs are not the same data.
func (r *runner) tableCounts(tables []string) []tableCount {
	r.dataDiffer = map[string]bool{}
	var out []tableCount
	for _, t := range tables {
		tc := tableCount{Table: t}
		sql := "SELECT count(*) FROM " + t
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		rows, err := safeQuery(ctx, r.pg.sessions[0], sql, nil)
		cancel()
		if err != nil {
			tc.PGError = err.Error()
		} else {
			tc.PG = canonValue(rows[0][0])
		}
		if r.vdb != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
			rows, err := safeQuery(ctx, r.vdb.sessions[0], sql, nil)
			cancel()
			if err != nil {
				tc.VDBError = err.Error()
			} else {
				tc.VibeDB = canonValue(rows[0][0])
			}
			tc.Same = tc.PGError == "" && tc.VDBError == "" && tc.PG == tc.VibeDB
			r.dataDiffer[t] = !tc.Same
		}
		log.Printf("count %-32s pg=%s vibedb=%s", t, tc.PG, tc.VibeDB)
		out = append(out, tc)
	}
	return out
}

type tableCount struct {
	Table    string `json:"table"`
	PG       string `json:"pg"`
	PGError  string `json:"pg_error,omitempty"`
	VibeDB   string `json:"vibedb,omitempty"`
	VDBError string `json:"vibedb_error,omitempty"`
	Same     bool   `json:"same"`
}
