// Command vibedb-pgdiff executes grammar-guided deterministic SQL sessions
// identically against VibeDB and live PostgreSQL over the PostgreSQL v3 wire
// protocol, printing a copy-pasteable minimal reproducer on any mismatch.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/pgdiff"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	return runWith(args, pgdiff.Run)
}

func runWith(args []string, compare func(context.Context, pgdiff.Config) (*pgdiff.Report, error)) int {
	fs := flag.NewFlagSet("vibedb-pgdiff", flag.ContinueOnError)
	vibedbDSN := fs.String("vibedb-dsn", os.Getenv("VIBEDB_PGDIFF_VIBEDB_DSN"), "VibeDB PostgreSQL-wire DSN (or VIBEDB_PGDIFF_VIBEDB_DSN)")
	postgresDSN := fs.String("postgres-dsn", os.Getenv("VIBEDB_PGDIFF_PG_DSN"), "PostgreSQL 18.6 DSN (or VIBEDB_PGDIFF_PG_DSN)")
	profile := fs.String("profile", pgdiff.ProfileCore, "SQL generator profile: core or extended")
	storageMode := fs.String("storage-mode", pgdiff.StorageDocument, "VibeDB storage mode: document, columnar, wide, or all")
	seeds := fs.Int("seeds", 5, "number of deterministic sessions to execute")
	queries := fs.Int("queries", 40, "number of mixed DML/SELECT statements per session")
	seedFlag := fs.String("seed", "", "single explicit seed (0x... hex or decimal) for instant 1-line replay")
	baseSeedFlag := fs.String("base-seed", fmt.Sprintf("0x%016x", pgdiff.DefaultBaseSeed), "base seed for multi-seed runs")
	timeout := fs.Duration("timeout", 10*time.Second, "per-query timeout")
	stopOnMismatch := fs.Bool("stop-on-mismatch", true, "stop after the first mismatch")
	enableTLP := fs.Bool("tlp", false, "run SQLancer Ternary Logic Partitioning (extended profile)")
	tlpPreds := fs.Int("tlp-predicates", 10, "number of TLP predicates per seed")
	enableDQP := fs.Bool("dqp", false, "run Differential Query Plan checks on the reference engine")
	minimize := fs.Bool("minimize", false, "apply delta-debugging minimizer to diverging histories")
	jsonReportPath := fs.String("json-report", "", "optional path to write a JSON summary report")

	if err := fs.Parse(args); err != nil {
		return 2
	}

	if *profile != pgdiff.ProfileCore && *profile != pgdiff.ProfileExtended {
		fmt.Fprintf(os.Stderr, "vibedb-pgdiff: invalid --profile %q (want core or extended)\n", *profile)
		return 2
	}
	if err := pgdiff.ValidateStorageMode(*storageMode); err != nil {
		fmt.Fprintf(os.Stderr, "vibedb-pgdiff: invalid --storage-mode %q (want document, columnar, wide, or all)\n", *storageMode)
		return 2
	}

	if strings.TrimSpace(*vibedbDSN) == "" || strings.TrimSpace(*postgresDSN) == "" {
		fmt.Fprintln(os.Stderr, "vibedb-pgdiff: both --vibedb-dsn and --postgres-dsn are required")
		fs.Usage()
		return 2
	}

	baseSeed, err := parseUint64Auto(*baseSeedFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "vibedb-pgdiff: invalid --base-seed %q: %v\n", *baseSeedFlag, err)
		return 2
	}

	var explicitSeed *uint64
	if strings.TrimSpace(*seedFlag) != "" {
		parsed, err := parseUint64Auto(*seedFlag)
		if err != nil {
			fmt.Fprintf(os.Stderr, "vibedb-pgdiff: invalid --seed %q: %v\n", *seedFlag, err)
			return 2
		}
		explicitSeed = &parsed
	}

	cfg := pgdiff.Config{
		VibeDBDSN:           *vibedbDSN,
		PostgresDSN:         *postgresDSN,
		Profile:             *profile,
		StorageMode:         *storageMode,
		Seeds:               *seeds,
		QueriesPerSeed:      *queries,
		ExplicitSeed:        explicitSeed,
		BaseSeed:            baseSeed,
		QueryTimeout:        *timeout,
		StopOnFirstMismatch: *stopOnMismatch,
		EnableTLP:           *enableTLP,
		TLPPredicates:       *tlpPreds,
		EnableDQP:           *enableDQP,
		Minimize:            *minimize,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	report, err := compare(ctx, cfg)
	if *jsonReportPath != "" && report != nil {
		if writeErr := writeJSONReport(*jsonReportPath, report); writeErr != nil {
			fmt.Fprintf(os.Stderr, "vibedb-pgdiff: write json report: %v\n", writeErr)
			return 2
		}
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "vibedb-pgdiff: runtime error: %v\n", err)
		return 2
	}

	fmt.Printf(
		"pgdiff: profile=%s storage=%s seeds=%d statements=%d (ok=%d both_err=%d ddl=%d dml=%d queries=%d seals=%d) mismatches=%d duration=%dms\n",
		report.Profile,
		report.StorageMode,
		report.SeedsRun,
		report.StatementsExecuted,
		report.StatementsSucceeded,
		report.StatementsBothErrored,
		report.DDLCount,
		report.DMLCount,
		report.QueryCount,
		report.SealCount,
		report.MismatchCount,
		report.DurationMS,
	)
	for _, mr := range report.ModeReports {
		fmt.Printf(
			"pgdiff-layer: storage=%s seeds=%d statements=%d (ok=%d both_err=%d seals=%d) mismatches=%d duration=%dms",
			mr.StorageMode,
			mr.SeedsRun,
			mr.StatementsExecuted,
			mr.StatementsSucceeded,
			mr.StatementsBothErrored,
			mr.SealCount,
			mr.MismatchCount,
			mr.DurationMS,
		)
		if mr.TLP != nil {
			fmt.Printf(" tlp(checks=%d passed=%d both_err=%d violations=%d)",
				mr.TLP.ChecksRun, mr.TLP.ChecksPassed, mr.TLP.ChecksErrored, mr.TLP.ViolationCount)
		}
		fmt.Println()
	}
	if report.TLP != nil {
		fmt.Printf(
			"pgdiff-tlp: checks=%d passed=%d both_err=%d violations=%d\n",
			report.TLP.ChecksRun, report.TLP.ChecksPassed, report.TLP.ChecksErrored, report.TLP.ViolationCount,
		)
	}
	if report.DQP != nil {
		fmt.Printf(
			"pgdiff-dqp: checks=%d passed=%d skipped_knobs=%v violations=%d\n",
			report.DQP.ChecksRun, report.DQP.ChecksPassed, report.DQP.KnobsSkipped, report.DQP.ViolationCount,
		)
	}

	failed := report.MismatchCount > 0 ||
		(report.TLP != nil && report.TLP.ViolationCount > 0) ||
		(report.DQP != nil && report.DQP.ViolationCount > 0)
	if failed {
		for _, m := range report.Mismatches {
			fmt.Fprint(os.Stderr, m.FormatReproducer())
		}
		if report.TLP != nil {
			for _, v := range report.TLP.Violations {
				fmt.Fprint(os.Stderr, v.Format())
			}
		}
		return 1
	}
	return 0
}

func parseUint64Auto(s string) (uint64, error) {
	return strconv.ParseUint(strings.TrimSpace(s), 0, 64)
}

func writeJSONReport(path string, report *pgdiff.Report) error {
	raw, err := report.MarshalJSONBytes()
	if err != nil {
		return err
	}
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	raw = append(raw, '\n')
	return os.WriteFile(path, raw, 0o600)
}
