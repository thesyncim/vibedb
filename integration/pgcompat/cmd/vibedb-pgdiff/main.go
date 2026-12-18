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
	seeds := fs.Int("seeds", 5, "number of deterministic sessions to execute")
	queries := fs.Int("queries", 40, "number of mixed DML/SELECT statements per session")
	seedFlag := fs.String("seed", "", "single explicit seed (0x... hex or decimal) for instant 1-line replay")
	baseSeedFlag := fs.String("base-seed", fmt.Sprintf("0x%016x", pgdiff.DefaultBaseSeed), "base seed for multi-seed runs")
	timeout := fs.Duration("timeout", 10*time.Second, "per-query timeout")
	stopOnMismatch := fs.Bool("stop-on-mismatch", true, "stop after the first mismatch")
	jsonReportPath := fs.String("json-report", "", "optional path to write a JSON summary report")

	if err := fs.Parse(args); err != nil {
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
		Seeds:               *seeds,
		QueriesPerSeed:      *queries,
		ExplicitSeed:        explicitSeed,
		BaseSeed:            baseSeed,
		QueryTimeout:        *timeout,
		StopOnFirstMismatch: *stopOnMismatch,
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
		"pgdiff: seeds=%d statements=%d (ok=%d both_err=%d ddl=%d dml=%d queries=%d) mismatches=%d duration=%dms\n",
		report.SeedsRun,
		report.StatementsExecuted,
		report.StatementsSucceeded,
		report.StatementsBothErrored,
		report.DDLCount,
		report.DMLCount,
		report.QueryCount,
		report.MismatchCount,
		report.DurationMS,
	)

	if report.MismatchCount > 0 {
		for _, m := range report.Mismatches {
			fmt.Fprint(os.Stderr, m.FormatReproducer())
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
