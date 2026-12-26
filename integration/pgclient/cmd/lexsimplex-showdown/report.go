package main

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"time"
)

type hostInfo struct {
	GOOS      string `json:"goos"`
	GOARCH    string `json:"goarch"`
	NumCPU    int    `json:"num_cpu"`
	GoVersion string `json:"go_version"`
}

type reportConfig struct {
	Mode            string  `json:"mode"`
	Seed            uint64  `json:"seed"`
	ParamSets       int     `json:"param_sets"`
	Iterations      int     `json:"iterations"`
	HeavyIterations int     `json:"heavy_iterations"`
	Warmup          int     `json:"warmup"`
	Concurrency     int     `json:"concurrency"`
	PhaseBudgetSec  float64 `json:"phase_budget_seconds"`
	TimeoutSec      float64 `json:"timeout_seconds"`
	Only            string  `json:"only,omitempty"`
	Skip            string  `json:"skip,omitempty"`
	SampleFrom      string  `json:"sample_from"`
}

type report struct {
	GeneratedAt  string            `json:"generated_at"`
	Config       reportConfig      `json:"config"`
	Host         hostInfo          `json:"host"`
	Caveats      []string          `json:"caveats"`
	PG           pgEnvironment     `json:"postgres"`
	VibeDB       vibedbEnvironment `json:"vibedb"`
	MemoryBefore processMemory     `json:"harness_memory_before"`
	MemoryAfter  processMemory     `json:"harness_memory_after"`
	PGStatsAfter string            `json:"postgres_docker_stats_after,omitempty"`
	TableCounts  []tableCount      `json:"table_counts"`
	Probes       []probeResult     `json:"feature_probes"`
	Queries      []queryResult     `json:"queries"`
	Failures     []failure         `json:"vibedb_failures"`
	ElapsedSec   float64           `json:"elapsed_seconds"`
}

type failure struct {
	Query  string   `json:"query"`
	Status string   `json:"status"`
	Error  string   `json:"error,omitempty"`
	Detail string   `json:"detail,omitempty"`
	SQL    string   `json:"sql,omitempty"`
	Args   []string `json:"args,omitempty"`
}

func collectFailures(qs []queryResult) []failure {
	var out []failure
	for _, q := range qs {
		v := q.Verification
		switch v.Status {
		case "vibedb-error", "mismatch", "approx":
			out = append(out, failure{Query: q.Name, Status: v.Status, Error: v.Error, Detail: v.Detail, SQL: v.FailingSQL, Args: v.FailingArgs})
		}
	}
	return out
}

func ms(ns int64) string {
	if ns <= 0 {
		return "-"
	}
	d := time.Duration(ns)
	switch {
	case d < time.Millisecond:
		return fmt.Sprintf("%.3f", float64(ns)/1e6)
	case d < 100*time.Millisecond:
		return fmt.Sprintf("%.2f", float64(ns)/1e6)
	default:
		return fmt.Sprintf("%.0f", float64(ns)/1e6)
	}
}

func fx(f float64) string {
	if f <= 0 {
		return "-"
	}
	return fmt.Sprintf("%.2fx", f)
}

func tput(s *latencyStats) string {
	if s == nil || s.Throughput <= 0 {
		return "-"
	}
	return fmt.Sprintf("%.0f", s.Throughput)
}

func mdEscape(s string) string {
	s = strings.ReplaceAll(s, "|", "\\|")
	s = strings.ReplaceAll(s, "\n", " ")
	return s
}

func writeMarkdown(w io.Writer, r *report) error {
	var writeErr error
	p := func(format string, args ...any) {
		if writeErr != nil {
			return
		}
		_, writeErr = fmt.Fprintf(w, format, args...)
	}
	p("# LexSimplex live showdown: PostgreSQL vs VibeDB\n\n")
	p("Generated %s in %s mode; %.0fs elapsed. Seed %d, %d parameter sets per query, %d iterations (%d for heavy queries), warmup %d, concurrency %d, phase budget %.0fs.\n\n",
		r.GeneratedAt, r.Config.Mode, r.ElapsedSec, r.Config.Seed, r.Config.ParamSets, r.Config.Iterations,
		r.Config.HeavyIterations, r.Config.Warmup, r.Config.Concurrency, r.Config.PhaseBudgetSec)
	p("## Caveats\n\n")
	for _, c := range r.Caveats {
		p("- %s\n", c)
	}
	p("\n## Environment\n\n")
	p("- Host: %s/%s, %d CPUs, %s\n", r.Host.GOOS, r.Host.GOARCH, r.Host.NumCPU, r.Host.GoVersion)
	p("- PostgreSQL: %s\n", r.PG.Version)
	keys := make([]string, 0, len(r.PG.Settings))
	for k := range r.PG.Settings {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		p("  - `%s` = %s\n", k, r.PG.Settings[k])
	}
	if r.PG.DockerStats != "" {
		p("- PostgreSQL container `%s` before run: %s; after run: %s\n", r.PG.Container, r.PG.DockerStats, r.PGStatsAfter)
	} else if r.PG.DockerError != "" {
		p("- PostgreSQL container stats unavailable: %s\n", mdEscape(r.PG.DockerError))
	}
	if r.VibeDB.Mode != "" {
		p("- VibeDB mode: %s\n", r.VibeDB.Mode)
		p("- Harness process RSS (embedded VibeDB lives here in embedded/loopback modes): before %s, after %s (Go heap in use %s)\n",
			humanBytes(r.MemoryBefore.RSSBytes), humanBytes(r.MemoryAfter.RSSBytes), humanBytes(int64(r.MemoryAfter.GoHeapInuse)))
	}

	p("\n## Storage\n\n")
	p("| Engine | Bytes | Human |\n|---|---:|---:|\n")
	p("| PostgreSQL `pg_database_size` | %d | %s |\n", r.PG.DatabaseBytes, humanBytes(r.PG.DatabaseBytes))
	if r.VibeDB.Path != "" {
		p("| VibeDB directory, apparent (sum of file sizes) | %d | %s |\n", r.VibeDB.ApparentBytes, humanBytes(r.VibeDB.ApparentBytes))
		p("| VibeDB directory, allocated (`du -sh` equivalent) | %d | %s |\n", r.VibeDB.AllocatedBytes, humanBytes(r.VibeDB.AllocatedBytes))
		if r.VibeDB.DiskError != "" {
			p("\nVibeDB disk walk error: %s\n", mdEscape(r.VibeDB.DiskError))
		}
	}
	if len(r.PG.Tables) > 0 {
		p("\nPostgreSQL per-table sizes (suite tables):\n\n| Table | Heap+TOAST | Indexes | Total |\n|---|---:|---:|---:|\n")
		for _, t := range r.PG.Tables {
			p("| %s | %s | %s | %s |\n", t.Table, humanBytes(t.TableBytes), humanBytes(t.IndexBytes), humanBytes(t.TotalBytes))
		}
	}
	if len(r.TableCounts) > 0 {
		p("\n## Row counts\n\n| Table | PostgreSQL | VibeDB | Same data |\n|---|---:|---:|---|\n")
		for _, t := range r.TableCounts {
			vdb := t.VibeDB
			if t.VDBError != "" {
				vdb = "error: " + mdEscape(t.VDBError)
			}
			p("| %s | %s | %s | %v |\n", t.Table, t.PG, vdb, t.Same)
		}
	}

	p("\n## Queries\n\n")
	p("Latencies in milliseconds (serial = one client; conc = %d clients, throughput in queries/s). Ratio = VibeDB / PostgreSQL (lower is better for VibeDB on latency, higher on throughput).\n\n", r.Config.Concurrency)
	p("| Query | Verify | PG p50 | PG p95 | PG p99 | PG mean | PG conc q/s | VDB p50 | VDB p95 | VDB p99 | VDB mean | VDB conc q/s | p50 ratio | p99 ratio | conc q/s ratio |\n")
	p("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, q := range r.Queries {
		verify := q.Verification.Status
		if q.Verification.Status == "approx" || q.Verification.Status == "data-differs" {
			verify += fmt.Sprintf(" (%d/%d exact", q.Verification.Matched, q.Verification.ParamSets)
			if q.Compare == compareTopK {
				verify += fmt.Sprintf(", overlap mean %.2f min %.2f", q.Verification.MeanOverlap, q.Verification.MinOverlap)
			}
			verify += ")"
		}
		if q.Verification.PGEmptySets > 0 {
			verify += fmt.Sprintf(" [pg empty %d/%d]", q.Verification.PGEmptySets, q.Verification.ParamSets)
		}
		pgS, pgC := latencyCols(q.PG)
		vdbS, vdbC := latencyCols(q.VibeDB)
		p("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n",
			q.Name, verify,
			ms(pgS.P50NS), ms(pgS.P95NS), ms(pgS.P99NS), ms(pgS.MeanNS), tput(pgC),
			ms(vdbS.P50NS), ms(vdbS.P95NS), ms(vdbS.P99NS), ms(vdbS.MeanNS), tput(vdbC),
			fx(q.RatioP50), fx(q.RatioP99), fx(q.RatioConcTP))
	}

	if len(r.Failures) > 0 {
		p("\n## VibeDB failures and mismatches\n\n")
		for _, f := range r.Failures {
			p("### %s (%s)\n\n", f.Query, f.Status)
			if f.Error != "" {
				p("Error:\n\n```\n%s\n```\n\n", f.Error)
			}
			if f.Detail != "" {
				p("Detail: %s\n\n", mdEscape(f.Detail))
			}
			if f.SQL != "" {
				p("Statement:\n\n```sql\n%s\n```\n\n", f.SQL)
				if len(f.Args) > 0 {
					p("Arguments: `%s`\n\n", strings.Join(f.Args, "`, `"))
				}
			}
		}
	}
	if len(r.Probes) > 0 {
		p("\n## Feature probes\n\n| Probe | PostgreSQL | VibeDB | Same |\n|---|---|---|---|\n")
		for _, pr := range r.Probes {
			pg := pr.PG
			if pr.PGError != "" {
				pg = "error: " + pr.PGError
			}
			vdb := pr.VibeDB
			if pr.VDBError != "" {
				vdb = "error: " + pr.VDBError
			}
			p("| %s | %s | %s | %v |\n", pr.Name, mdEscape(pg), mdEscape(vdb), pr.Match)
		}
	}
	p("\n## Query catalogue\n\n| Query | Pattern | Tables | PG indexes | PG plan uses them |\n|---|---|---|---|---|\n")
	for _, q := range r.Queries {
		hit := "-"
		if q.Plan != nil {
			switch {
			case q.Plan.PGError != "":
				hit = "explain error"
			case q.Plan.IndexesHit:
				hit = "yes"
			default:
				hit = "no (missing " + strings.Join(q.Plan.Missing, ", ") + ")"
			}
		}
		p("| %s | %s | %s | %s | %s |\n", q.Name, mdEscape(q.Pattern), strings.Join(q.Tables, ", "), strings.Join(q.Indexes, ", "), hit)
	}
	return writeErr
}

func latencyCols(l *engineLatency) (latencyStats, *latencyStats) {
	if l == nil {
		return latencyStats{}, nil
	}
	var serial latencyStats
	if l.Serial != nil {
		serial = *l.Serial
	}
	return serial, l.Concurrent
}
