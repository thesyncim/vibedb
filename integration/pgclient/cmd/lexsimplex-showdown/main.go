// lexsimplex-showdown runs the LexSimplex application's access patterns,
// written once in PostgreSQL SQL against the real schema, on a live
// PostgreSQL 16 database and on the same data imported into VibeDB. Each
// query is first checked for result equivalence, then timed on both engines
// with identical parameters sampled from the PostgreSQL data.
//
// PostgreSQL is only read: every session runs with
// default_transaction_read_only=on and the harness issues SELECT and EXPLAIN
// only.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type config struct {
	pgURL           string
	vibedbPath      string
	vibedbDSN       string
	vibedbMode      string
	pgOnly          bool
	verifyOnly      bool
	explain         bool
	probes          bool
	countTables     bool
	iterations      int
	heavyIterations int
	warmup          int
	concurrency     int
	paramSets       int
	seed            uint64
	timeout         time.Duration
	phaseBudget     time.Duration
	only, skip      string
	out             string
	pgContainer     string
	sampleFrom      string
	rewriteParams   bool
}

func parseFlags() config {
	var c config
	flag.StringVar(&c.pgURL, "pg-url", os.Getenv("LEXSIMPLEX_PG_URL"), "PostgreSQL URL (default $LEXSIMPLEX_PG_URL)")
	flag.StringVar(&c.vibedbPath, "vibedb", "", "path to the imported VibeDB database (.vdb), opened in-process")
	flag.StringVar(&c.vibedbDSN, "vibedb-dsn", "", "postgres:// URL of an external VibeDB pgwire server (instead of --vibedb)")
	flag.StringVar(&c.vibedbMode, "vibedb-mode", "embedded", "with --vibedb: embedded (database/sql driver) or pgwire (in-process loopback pgwire server, queried through pgx)")
	flag.BoolVar(&c.pgOnly, "pg-only", false, "run against PostgreSQL alone")
	flag.BoolVar(&c.verifyOnly, "verify-only", false, "check equivalence only; skip latency phases")
	flag.BoolVar(&c.explain, "explain", true, "EXPLAIN each query on PostgreSQL and check it uses the intended indexes")
	flag.BoolVar(&c.probes, "probes", true, "run the FROM-less feature probes on both engines")
	flag.BoolVar(&c.countTables, "count-tables", true, "compare count(*) of every suite table on both engines before verifying")
	flag.IntVar(&c.iterations, "iterations", 200, "timed executions per phase (per client in the concurrent phase)")
	flag.IntVar(&c.heavyIterations, "heavy-iterations", 5, "timed executions per phase for full-scan analytics")
	flag.IntVar(&c.warmup, "warmup", 20, "untimed executions before each engine's serial phase")
	flag.IntVar(&c.concurrency, "concurrency", 8, "clients in the concurrent phase (1 disables it)")
	flag.IntVar(&c.paramSets, "param-sets", 16, "distinct parameter tuples sampled per query")
	flag.Uint64Var(&c.seed, "seed", 20261213, "sampling seed")
	flag.DurationVar(&c.timeout, "timeout", 2*time.Minute, "per-execution timeout")
	flag.DurationVar(&c.phaseBudget, "phase-budget", 20*time.Second, "wall-clock cap per measured phase")
	flag.StringVar(&c.only, "only", "", "regexp: run only matching query names")
	flag.StringVar(&c.skip, "skip", "", "regexp: skip matching query names")
	flag.StringVar(&c.out, "out", filepath.Join(os.TempDir(), "lexsimplex-showdown.json"), "JSON report path; the Markdown report is written next to it with a .md extension")
	flag.StringVar(&c.sampleFrom, "sample-from", "pg", "engine that parameters are sampled from: pg, or vibedb (pgwire modes only; for a VibeDB database holding a subset of the PostgreSQL rows, so sampled keys exist on both engines)")
	flag.BoolVar(&c.rewriteParams, "embedded-rewrite-placeholders", false, "embedded mode only: rewrite $n placeholders to '?' because the embedded driver rejects $n (the queries are then no longer run verbatim; the report says so)")
	flag.StringVar(&c.pgContainer, "pg-container", "lexsimplex-postgres", "docker container running PostgreSQL, for docker stats (empty disables)")
	flag.Parse()
	return c
}

func main() {
	log.SetFlags(log.Ltime)
	cfg := parseFlags()
	if err := run(cfg); err != nil {
		log.Fatal(err)
	}
}

func run(cfg config) error {
	if cfg.pgURL == "" {
		return fmt.Errorf("--pg-url or LEXSIMPLEX_PG_URL is required")
	}
	if !cfg.pgOnly && cfg.vibedbPath == "" && cfg.vibedbDSN == "" {
		return fmt.Errorf("--vibedb or --vibedb-dsn is required unless --pg-only")
	}
	if cfg.concurrency < 1 {
		cfg.concurrency = 1
	}
	if cfg.paramSets < 1 {
		cfg.paramSets = 1
	}
	if cfg.iterations < 1 {
		cfg.iterations = 1
	}
	if cfg.heavyIterations < 1 {
		cfg.heavyIterations = 1
	}
	suite, err := filterSuite(buildSuite(), cfg.only, cfg.skip)
	if err != nil {
		return err
	}
	started := time.Now()
	ctx := context.Background()

	rep := &report{
		GeneratedAt: started.UTC().Format(time.RFC3339),
		Host:        hostInfo{GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, NumCPU: runtime.NumCPU(), GoVersion: runtime.Version()},
	}
	rep.Config = reportConfig{
		Seed: cfg.seed, ParamSets: cfg.paramSets, Iterations: cfg.iterations, HeavyIterations: cfg.heavyIterations,
		Warmup: cfg.warmup, Concurrency: cfg.concurrency, PhaseBudgetSec: cfg.phaseBudget.Seconds(),
		TimeoutSec: cfg.timeout.Seconds(), Only: cfg.only, Skip: cfg.skip, SampleFrom: cfg.sampleFrom,
	}

	pgEng, err := newPGXEngine("postgres", cfg.pgURL, true)
	if err != nil {
		return err
	}
	meta, err := pgx.ConnectConfig(ctx, pgEng.cfg.Copy())
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer meta.Close(ctx)

	tables := suiteTables(suite)
	rep.PG = collectPG(ctx, meta, tables, cfg.pgContainer)
	log.Printf("postgres: %s", rep.PG.Version)

	r := &runner{cfg: cfg}
	r.pg, err = openPool(ctx, pgEng, cfg.concurrency)
	if err != nil {
		return err
	}
	defer r.pg.close()

	rep.MemoryBefore = selfMemory()
	var vdbEng engine
	switch {
	case cfg.pgOnly:
		rep.Config.Mode = "pg-only"
	case cfg.vibedbDSN != "":
		e, err := newPGXEngine("vibedb", cfg.vibedbDSN, false)
		if err != nil {
			return err
		}
		vdbEng = e
		rep.Config.Mode = "pgwire-external"
		rep.VibeDB = vibedbEnvironment{Mode: "external pgwire server via pgx", DSN: true, Path: cfg.vibedbPath}
	case cfg.vibedbMode == "pgwire":
		e, err := newLoopbackPGWireEngine(cfg.vibedbPath, cfg.concurrency)
		if err != nil {
			return fmt.Errorf("open vibedb: %w", err)
		}
		vdbEng = e
		rep.Config.Mode = "pgwire-loopback"
		rep.VibeDB = vibedbEnvironment{Mode: "in-process pgwire server on 127.0.0.1, queried through pgx", Path: cfg.vibedbPath}
	case cfg.vibedbMode == "embedded":
		e, err := newEmbeddedEngine(cfg.vibedbPath, cfg.concurrency, cfg.rewriteParams)
		if err != nil {
			return fmt.Errorf("open vibedb: %w", err)
		}
		vdbEng = e
		rep.Config.Mode = "embedded"
		rep.VibeDB = vibedbEnvironment{Mode: "embedded database/sql driver \"vibedb\" (prepared statements)", Path: cfg.vibedbPath}
		if cfg.rewriteParams {
			rep.VibeDB.Mode += "; $n placeholders rewritten to '?'"
		}
	default:
		return fmt.Errorf("unknown --vibedb-mode %q", cfg.vibedbMode)
	}
	if vdbEng != nil {
		defer func() {
			if err := vdbEng.close(); err != nil {
				log.Printf("close vibedb: %v", err)
			}
		}()
		r.vdb, err = openPool(ctx, vdbEng, cfg.concurrency)
		if err != nil {
			return err
		}
		defer r.vdb.close()
	}
	if rep.VibeDB.Path != "" {
		a, al, n, err := collectVibeDBDisk(rep.VibeDB.Path)
		rep.VibeDB.ApparentBytes, rep.VibeDB.AllocatedBytes, rep.VibeDB.Files = a, al, n
		if err != nil {
			rep.VibeDB.DiskError = err.Error()
		}
	}
	rep.Caveats = caveats(cfg, rep.Config.Mode)

	// Sample parameters once, before any measurement, so both engines see the
	// same list and sampling cost stays out of every timing.
	sampleConn := meta
	if cfg.sampleFrom == "vibedb" {
		pe, ok := vdbEng.(*pgxEngine)
		if !ok {
			return fmt.Errorf("--sample-from vibedb needs --vibedb-mode pgwire or --vibedb-dsn")
		}
		sc, err := pgx.ConnectConfig(ctx, pe.cfg.Copy())
		if err != nil {
			return fmt.Errorf("connect vibedb for sampling: %w", err)
		}
		defer sc.Close(ctx)
		sampleConn = sc
	} else if cfg.sampleFrom != "pg" {
		return fmt.Errorf("unknown --sample-from %q", cfg.sampleFrom)
	}
	params := make(map[string][][]any, len(suite))
	sampleErrs := map[string]string{}
	smp := newSampler(ctx, sampleConn, cfg.seed, cfg.paramSets)
	for _, q := range suite {
		smp.forQuery(q.name)
		p, err := safeSample(q, smp)
		if err != nil {
			sampleErrs[q.name] = err.Error()
			log.Printf("sample %s: %v", q.name, err)
			continue
		}
		params[q.name] = p
	}
	log.Printf("sampled parameters for %d/%d queries", len(params), len(suite))

	if cfg.countTables {
		rep.TableCounts = r.tableCounts(tables)
	}
	if cfg.probes {
		rep.Probes = r.runProbes()
	}
	for _, q := range suite {
		p, ok := params[q.name]
		if !ok {
			res := queryResult{Name: q.name, Pattern: q.pattern, Tables: q.tables, Indexes: q.indexes, Compare: q.compare, Heavy: q.heavy,
				SampleError: sampleErrs[q.name]}
			res.Verification.Status = "sample-error"
			res.Verification.Error = sampleErrs[q.name]
			rep.Queries = append(rep.Queries, res)
			continue
		}
		t := time.Now()
		res := r.runQuery(q, p)
		rep.Queries = append(rep.Queries, res)
		log.Printf("%-32s %-13s pg p50=%sms vibedb p50=%sms (%.1fs)%s", q.name, res.Verification.Status,
			ms(serialP50(res.PG)), ms(serialP50(res.VibeDB)), time.Since(t).Seconds(), errSuffix(res.Verification.Error))
	}
	rep.Failures = collectFailures(rep.Queries)
	rep.MemoryAfter = selfMemory()
	if cfg.pgContainer != "" {
		rep.PGStatsAfter, _ = dockerStats(cfg.pgContainer)
	}
	rep.ElapsedSec = time.Since(started).Seconds()
	return writeReports(cfg.out, rep)
}

// safeSample turns a sampler panic (for example an unexpected value type
// from the sampling engine) into a per-query sample error.
func safeSample(q querySpec, s *sampler) (p [][]any, err error) {
	defer func() {
		if r := recover(); r != nil {
			p, err = nil, fmt.Errorf("sampler panic: %v", r)
		}
	}()
	return q.sample(s)
}

func serialP50(l *engineLatency) int64 {
	if l == nil || l.Serial == nil {
		return 0
	}
	return l.Serial.P50NS
}

func errSuffix(e string) string {
	if e == "" {
		return ""
	}
	if i := strings.IndexByte(e, '\n'); i >= 0 {
		e = e[:i]
	}
	if len(e) > 160 {
		e = e[:160] + "..."
	}
	return " err=" + e
}

func filterSuite(all []querySpec, only, skip string) ([]querySpec, error) {
	var onlyRE, skipRE *regexp.Regexp
	var err error
	if only != "" {
		if onlyRE, err = regexp.Compile(only); err != nil {
			return nil, fmt.Errorf("--only: %w", err)
		}
	}
	if skip != "" {
		if skipRE, err = regexp.Compile(skip); err != nil {
			return nil, fmt.Errorf("--skip: %w", err)
		}
	}
	var out []querySpec
	for _, q := range all {
		if onlyRE != nil && !onlyRE.MatchString(q.name) {
			continue
		}
		if skipRE != nil && skipRE.MatchString(q.name) {
			continue
		}
		if q.compare == "" {
			q.compare = compareOrdered
		}
		out = append(out, q)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no queries selected")
	}
	return out, nil
}

func suiteTables(suite []querySpec) []string {
	seen := map[string]bool{}
	var out []string
	for _, q := range suite {
		for _, t := range q.tables {
			if !seen[t] {
				seen[t] = true
				out = append(out, t)
			}
		}
	}
	sort.Strings(out)
	return out
}

func caveats(cfg config, mode string) []string {
	c := []string{
		"Parameters are sampled from the PostgreSQL data with a fixed seed; both engines receive the identical parameter list.",
		"PostgreSQL runs with its real indexes and the settings found (listed below); no tuning was applied. Sessions are read-only.",
		"Latencies are warm: each engine runs untimed warmup executions first. First-execution latency (including statement preparation) is reported separately in the JSON as first_exec_ns; OS page cache was not dropped, so no cold-cache numbers are claimed.",
	}
	switch mode {
	case "embedded":
		c = append(c, "PostgreSQL runs inside the Docker container (on macOS: inside Docker Desktop's Linux VM, behind its virtualised network and file system) and is reached over TCP through pgx; embedded VibeDB runs natively in this process with no network or protocol hop. Latency is therefore not apples-to-apples; --vibedb-mode=pgwire (or --vibedb-dsn) puts a pgwire round trip through the same client library on the VibeDB side as well.")
	case "pgwire-loopback":
		c = append(c, "VibeDB is served by an in-process pgwire server on 127.0.0.1 and queried through pgx with prepared statements, the same client path as PostgreSQL. Remaining differences: PostgreSQL runs in a container (on macOS inside Docker Desktop's Linux VM with virtualised I/O and networking) while VibeDB runs natively; VibeDB's server shares this process (and its CPU) with the client goroutines.")
	case "pgwire-external":
		c = append(c, "VibeDB is reached through an external pgwire server with pgx prepared statements, the same client path as PostgreSQL. Its resident memory is not measured here; the harness RSS covers only the client.")
	}
	if cfg.concurrency > 1 {
		c = append(c, fmt.Sprintf("The concurrent phase runs %d clients against each engine in turn, never both engines at once.", cfg.concurrency))
	}
	if cfg.rewriteParams && mode == "embedded" {
		c = append(c, "Embedded VibeDB received each query with its $n placeholders rewritten to '?' (--embedded-rewrite-placeholders), because the embedded driver rejects $n; everything else in the statement text is unchanged.")
	}
	if cfg.sampleFrom == "vibedb" {
		c = append(c, "Parameters were sampled from the VibeDB database (--sample-from vibedb), which is meant for a VibeDB database holding a subset of the PostgreSQL rows; sampled keys then exist on both engines.")
	}
	c = append(c, "Top-K full-text and vector queries report key overlap with PostgreSQL's result (recall) instead of failing: ranking functions and approximate HNSW search may legitimately order ties or neighbours differently.")
	return c
}

func writeReports(path string, rep *report) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return err
	}
	mdPath := strings.TrimSuffix(path, filepath.Ext(path)) + ".md"
	f, err := os.Create(mdPath)
	if err != nil {
		return err
	}
	writeErr := writeMarkdown(f, rep)
	if err := errors.Join(writeErr, f.Close()); err != nil {
		return err
	}
	log.Printf("wrote %s and %s", path, mdPath)
	failures := len(rep.Failures)
	if failures > 0 {
		log.Printf("%d queries failed or mismatched on VibeDB", failures)
	}
	return nil
}
