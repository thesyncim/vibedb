//go:build !norepl

package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/internal/pgdump"
	_ "github.com/thesyncim/vibedb/sql/driver"
)

func runImport(args []string) int {
	return runImportIO(args, os.Stdin, os.Stdout, os.Stderr)
}

func runImportIO(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("import", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		dbPath           string
		dsn              string
		filePath         string
		batchSize        int
		maxBatchBytes    int
		insertBatchRows  int
		skipUnsupported  bool
		bulk             bool
		showProgress     bool
		progressInterval time.Duration
		jsonOutput       bool
		continueOnError  bool
	)
	fs.StringVar(&dbPath, "db", "", "path to embedded VibeDB database file")
	fs.StringVar(&dsn, "dsn", "", "PostgreSQL/pgwire connection URI (e.g. postgres://user@127.0.0.1:5432/db)")
	fs.StringVar(&filePath, "file", "", "pg_dump SQL file to import (or '-' / omitted for stdin)")
	fs.IntVar(&batchSize, "batch-size", pgdump.DefaultBatchSize, "maximum COPY rows committed per transaction")
	fs.IntVar(&maxBatchBytes, "batch-bytes", pgdump.DefaultMaxBatchBytes, "maximum COPY payload bytes committed per transaction")
	fs.IntVar(&insertBatchRows, "insert-batch", pgdump.DefaultInsertBatchRows, "rows per multi-row INSERT statement during COPY")
	fs.BoolVar(&skipUnsupported, "skip-unsupported", false, "skip unsupported statements (e.g. CREATE POLICY, CREATE TRIGGER) instead of failing")
	fs.BoolVar(&continueOnError, "continue-on-error", false, "pass over a statement or COPY block that fails and go on, like psql without ON_ERROR_STOP; a failed COPY keeps the rows committed before the failure; every failure is reported and the exit status is 1")
	fs.BoolVar(&bulk, "bulk", false, "embedded --db only: defer per-commit fsync for the whole import and fence every table once at the end; the database must be new, and an interrupted bulk import leaves a database that refuses to open; post-data statements other than PRIMARY KEY are replayed after the data, so the schema may be piped before the data")
	fs.BoolVar(&showProgress, "progress", false, "periodically log live import progress to stderr")
	fs.DurationVar(&progressInterval, "progress-interval", 5*time.Second, "interval between progress lines when --progress is set")
	fs.BoolVar(&jsonOutput, "json", false, "output final import statistics as JSON")

	fs.Usage = func() {
		fmt.Fprintln(stderr, "usage: vibedb import (--db <path> | --dsn <postgres://...>) [--file <dump.sql | ->] [--batch-size 2000] [--batch-bytes 4194304] [--skip-unsupported] [--bulk] [--progress] [--json] [dump.sql | -]")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		return 2
	}
	if (dbPath == "" && dsn == "") || (dbPath != "" && dsn != "") {
		fmt.Fprintln(stderr, "vibedb import: specify exactly one of --db <path> or --dsn <postgres://...>")
		fs.Usage()
		return 2
	}
	if bulk && dsn != "" {
		fmt.Fprintln(stderr, "vibedb import: --bulk requires --db; a pgwire server owns its own durability")
		fs.Usage()
		return 2
	}
	if continueOnError && dsn != "" {
		fmt.Fprintln(stderr, "vibedb import: --continue-on-error requires --db")
		fs.Usage()
		return 2
	}
	if filePath == "" && fs.NArg() > 0 {
		filePath = fs.Arg(0)
	}
	if fs.NArg() > 1 {
		fmt.Fprintln(stderr, "vibedb import: too many positional arguments")
		fs.Usage()
		return 2
	}

	var reader io.Reader = stdin
	var closer io.Closer
	if filePath != "" && filePath != "-" {
		f, err := os.Open(filePath)
		if err != nil {
			fmt.Fprintf(stderr, "vibedb import: open %s: %v\n", filePath, err)
			return 1
		}
		reader = f
		closer = f
	}
	if closer != nil {
		defer closer.Close()
	}

	opts := []pgdump.Option{
		pgdump.WithBatchSize(batchSize),
		pgdump.WithMaxBatchBytes(maxBatchBytes),
		pgdump.WithInsertBatchRows(insertBatchRows),
		pgdump.WithSkipUnsupported(skipUnsupported),
		pgdump.WithBulk(bulk),
	}
	if skipUnsupported {
		opts = append(opts, pgdump.WithOnSkipped(func(sqlText string, err error) {
			snippet := strings.TrimSpace(sqlText)
			if len(snippet) > 96 {
				snippet = snippet[:96] + "..."
			}
			fmt.Fprintf(stderr, "vibedb import: skipped unsupported statement (%v): %s\n", err, snippet)
		}))
	}
	if continueOnError {
		opts = append(opts,
			pgdump.WithContinueOnError(true),
			pgdump.WithOnFailure(func(f pgdump.Failure) {
				fmt.Fprintf(stderr, "vibedb import: failed, continuing: %s\n", describeFailure(f))
			}),
		)
	}
	if showProgress {
		if progressInterval <= 0 {
			progressInterval = 5 * time.Second
		}
		opts = append(opts, pgdump.WithProgress(progressInterval, func(p pgdump.Progress) {
			sec := p.Elapsed.Seconds()
			if sec <= 0 {
				sec = 1e-6
			}
			mb := float64(p.BytesRead) / (1024 * 1024)
			mbps := mb / sec
			rps := float64(p.RowsImported) / sec
			if p.Phase == pgdump.PhasePostData {
				fmt.Fprintf(stderr,
					"[vibedb import] elapsed=%s phase=%s stmt=%d/%d rows=%d: %s\n",
					p.Elapsed.Round(100*time.Millisecond), p.Phase, p.Replay, p.ReplayTotal, p.RowsImported, oneLine(p.Statement),
				)
				return
			}
			table := p.Table
			if table == "" {
				table = "(sql)"
			}
			fmt.Fprintf(stderr,
				"[vibedb import] elapsed=%s table=%s rows=%d bytes=%.2fMiB rate=%.2fMiB/s %.0f rows/s stmts=%d\n",
				p.Elapsed.Round(100*time.Millisecond), table, p.RowsImported, mb, mbps, rps, p.Statements,
			)
		}))
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var (
		stats pgdump.Stats
		err   error
	)
	if dbPath != "" {
		db, openErr := sql.Open("vibedb", dbPath)
		if openErr != nil {
			fmt.Fprintf(stderr, "vibedb import: open %s: %v\n", dbPath, openErr)
			return 1
		}
		stats, err = pgdump.Import(ctx, db, reader, opts...)
		closeErr := db.Close()
		if err == nil && closeErr != nil {
			err = closeErr
		}
	} else {
		stats, err = pgdump.ImportPGWire(ctx, dsn, reader, opts...)
	}
	if err != nil {
		fmt.Fprintf(stderr, "vibedb import: %v\n", err)
		return 1
	}

	if bulk && stats.EarlyReplays > 0 {
		fmt.Fprintf(stderr, "vibedb import: deferred post-data replayed early (%d time(s)) before: %s\n",
			stats.EarlyReplays, oneLine(stats.EarlyReplayCause))
	}
	if bulk && stats.PrimaryKeyRewrites > 0 {
		fmt.Fprintf(stderr, "vibedb import: %d table(s) were rewritten to add a primary key after their rows; "+
			"pipe the schema (pg_dump --schema-only) before the data (--data-only) to load them under their key directly\n",
			stats.PrimaryKeyRewrites)
	}

	// As with pg_restore, failures passed over leave a non-zero exit status.
	status := 0
	if stats.FailureCount > 0 {
		status = 1
		fmt.Fprintf(stderr, "vibedb import: %d statement(s) or COPY block(s) failed and were passed over (--continue-on-error)\n",
			stats.FailureCount)
	}

	if jsonOutput {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(stats); err != nil {
			fmt.Fprintf(stderr, "vibedb import: encode json: %v\n", err)
			return 1
		}
		return status
	}

	sec := stats.Duration.Seconds()
	if sec <= 0 {
		sec = 1e-6
	}
	mb := float64(stats.BytesRead) / (1024 * 1024)
	fmt.Fprintf(stdout,
		"imported %d statements (%d COPY tables, %d rows, %.2f MiB) in %s (%.2f MiB/s, %.0f rows/s",
		stats.Statements, stats.CopyTables, stats.RowsImported, mb,
		stats.Duration.Round(time.Millisecond), mb/sec, float64(stats.RowsImported)/sec,
	)
	if stats.SkippedStatements > 0 {
		fmt.Fprintf(stdout, ", %d skipped", stats.SkippedStatements)
	}
	if stats.DeferredStatements > 0 {
		fmt.Fprintf(stdout, ", %d post-data deferred", stats.DeferredStatements)
	}
	if stats.FailureCount > 0 {
		fmt.Fprintf(stdout, ", %d failed", stats.FailureCount)
	}
	fmt.Fprintln(stdout, ")")
	return status
}

// oneLine collapses a statement snippet's whitespace runs to single spaces.
func oneLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// describeFailure renders one passed-over failure on a single line.
func describeFailure(f pgdump.Failure) string {
	var b strings.Builder
	if f.Phase != "" {
		b.WriteString(f.Phase)
		b.WriteString(": ")
	}
	b.WriteString(oneLine(f.Statement))
	if f.Table != "" {
		fmt.Fprintf(&b, " (kept %d rows)", f.RowsKept)
	}
	b.WriteString(": ")
	b.WriteString(oneLine(f.Error))
	return b.String()
}
