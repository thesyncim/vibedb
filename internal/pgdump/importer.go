package pgdump

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	// DefaultBatchSize is the default maximum number of COPY rows committed per
	// transaction to amortize fsync overhead on multi-million-row dumps.
	DefaultBatchSize = 2000
	// DefaultMaxBatchBytes bounds the raw payload bytes staged in a single COPY
	// transaction commit so wide rows (e.g. 20 KiB–2 MiB full_text + vectors)
	// stay comfortably inside VibeDB's durable batch budget.
	DefaultMaxBatchBytes = 4 << 20
	// DefaultInsertBatchRows is the default number of rows packed into one
	// multi-row INSERT statement inside each transaction.
	DefaultInsertBatchRows = 64
	// maxParamsPerInsert caps parameter count per prepared multi-row INSERT.
	maxParamsPerInsert = 16384
	// DefaultMaxDeferredBytes bounds the statement text a bulk import holds
	// back for its post-data replay. A real schema's post-data is tens to
	// hundreds of KiB; the bound only stops a pathological stream.
	DefaultMaxDeferredBytes = 64 << 20
)

// PhasePostData is Progress.Phase while a bulk import replays its deferred
// post-data statements.
const PhasePostData = "post-data"

// Stats reports summary counters for a completed pg_dump import.
type Stats struct {
	Statements        int64         `json:"statements"`
	SkippedStatements int64         `json:"skipped_statements,omitempty"`
	CopyTables        int64         `json:"copy_tables"`
	RowsImported      int64         `json:"rows_imported"`
	BytesRead         int64         `json:"bytes_read"`
	Duration          time.Duration `json:"duration_ns"`
	// DeferredStatements counts post-data statements a bulk import held back
	// and replayed (or skipped) after the data. See WithBulk.
	DeferredStatements int64 `json:"deferred_statements,omitempty"`
	// EarlyReplays counts replays of the deferred queue forced before the
	// end of the stream by a statement that could observe deferred objects;
	// EarlyReplayCause is the first such statement, abbreviated.
	EarlyReplays     int64  `json:"early_replays,omitempty"`
	EarlyReplayCause string `json:"early_replay_cause,omitempty"`
	// PrimaryKeyRewrites counts ADD PRIMARY KEY statements that rebuilt a
	// table already holding rows (embedded targets only).
	PrimaryKeyRewrites int64 `json:"primary_key_rewrites,omitempty"`
	// FailureCount counts the statements and COPY blocks that failed and were
	// passed over under WithContinueOnError; Failures holds the first
	// MaxRecordedFailures of them, in stream order.
	FailureCount int64     `json:"failures,omitempty"`
	Failures     []Failure `json:"failure_list,omitempty"`
}

// MaxRecordedFailures bounds Stats.Failures. Stats.FailureCount keeps counting.
const MaxRecordedFailures = 256

// Failure describes one statement or COPY block that failed and was passed
// over under WithContinueOnError.
type Failure struct {
	// Statement abbreviates the failed statement; a COPY block is
	// "COPY <table>".
	Statement string `json:"statement"`
	// Table is set for a COPY block.
	Table string `json:"table,omitempty"`
	// Phase is PhasePostData for a deferred post-data statement of a bulk
	// import, otherwise empty.
	Phase string `json:"phase,omitempty"`
	// RowsKept counts the rows of a failed COPY block that were committed
	// before the failure. The rest of the block was discarded, so the table
	// holds a prefix of its rows.
	RowsKept int64  `json:"rows_kept,omitempty"`
	Error    string `json:"error"`
}

// Progress reports live import progress during streaming ingestion.
type Progress struct {
	Table        string
	Statements   int64
	CopyTables   int64
	RowsImported int64
	BytesRead    int64
	Elapsed      time.Duration
	// Phase is PhasePostData while deferred post-data statements replay,
	// otherwise empty. Replay (1-based) and ReplayTotal locate the running
	// statement in the queue and Statement abbreviates it.
	Phase       string
	Replay      int
	ReplayTotal int
	Statement   string
}

// Options configures Import and ImportPGWire.
type Options struct {
	BatchSize        int
	MaxBatchBytes    int
	InsertBatchRows  int
	SkipUnsupported  bool
	Bulk             bool
	MaxDeferredBytes int
	OnSkipped        func(sqlText string, err error)
	ContinueOnError  bool
	OnFailure        func(Failure)
	ProgressInterval time.Duration
	OnProgress       func(Progress)
}

// Option customizes Options.
type Option func(*Options)

// WithBatchSize sets the maximum number of COPY rows committed per transaction.
func WithBatchSize(rows int) Option {
	return func(o *Options) {
		if rows > 0 {
			o.BatchSize = rows
		}
	}
}

// WithMaxBatchBytes sets the maximum raw COPY payload bytes committed per transaction.
func WithMaxBatchBytes(n int) Option {
	return func(o *Options) {
		if n > 0 {
			o.MaxBatchBytes = n
		}
	}
}

// WithInsertBatchRows sets the multi-row INSERT width used inside each COPY transaction.
func WithInsertBatchRows(rows int) Option {
	return func(o *Options) {
		if rows > 0 {
			o.InsertBatchRows = rows
		}
	}
}

// WithSkipUnsupported skips unsupported DDL/DCL such as CREATE POLICY
// outside explicit transactions. Inside a transaction the server may have
// aborted the entire unit of work, so the importer returns the error.
func WithSkipUnsupported(skip bool) Option {
	return func(o *Options) {
		o.SkipUnsupported = skip
	}
}

// WithBulk selects bulk-load mode for Import. The target driver must support
// it (embedded VibeDB does) and the database must hold no tables. Per-commit
// durability barriers are deferred for the whole import behind a durable
// in-progress marker, and Import makes every table durable and removes the
// marker before it returns success: a successful bulk import is exactly as
// durable as an ordinary one, while an interrupted one leaves a database that
// refuses to open. ImportPGWire rejects it.
//
// Bulk mode also defers post-data. ALTER TABLE ... ADD PRIMARY KEY runs when
// it arrives; every other post-data statement (indexes, UNIQUE, FOREIGN KEY,
// EXCLUDE and CHECK constraints, triggers, rules, policies, statistics,
// publications, subscriptions, event triggers, REFRESH MATERIALIZED VIEW, and
// comments or ALTERs on those objects) is queued and replayed in its original
// order after the last statement of the stream, before the final durable
// fence. A stream may therefore carry the whole schema before the data
// (pg_dump --schema-only, then --data-only): rows load under their final
// primary key with no index or constraint maintenance, and the result is the
// database the pre-data, data, post-data order builds. A statement that could
// observe a queued one (anything but session settings, pg_dump's setval and
// set_config calls, plain INSERT ... VALUES, COPY, and GRANT/REVOKE) replays
// the queue first. Statements inside an explicit BEGIN ... COMMIT are never
// deferred. Place foreign keys before triggers on the same table. An ALTER
// after trigger creation fails with a dependency error in either mode.
func WithBulk(bulk bool) Option {
	return func(o *Options) {
		o.Bulk = bulk
	}
}

// WithMaxDeferredBytes bounds the statement text a bulk import queues for its
// post-data replay (default DefaultMaxDeferredBytes); exceeding it fails the
// import.
func WithMaxDeferredBytes(n int) Option {
	return func(o *Options) {
		if n > 0 {
			o.MaxDeferredBytes = n
		}
	}
}

// WithContinueOnError makes Import pass over a statement or COPY block that
// fails, as psql does without ON_ERROR_STOP: the failure is recorded in
// Stats.Failures and the import goes on with the next statement. A failed
// COPY block keeps the rows committed before the failure and discards the
// rest of the block. Import then returns a nil error; the caller must check
// Stats.FailureCount.
//
// Three failures still stop the import: a failure of the input stream itself,
// a cancelled context, and a failure inside an explicit transaction block
// (BEGIN ... COMMIT in the dump), whose later statements depend on it.
func WithContinueOnError(on bool) Option {
	return func(o *Options) {
		o.ContinueOnError = on
	}
}

// WithOnFailure installs an optional callback invoked for every failure
// passed over under WithContinueOnError, including those beyond
// MaxRecordedFailures.
func WithOnFailure(fn func(Failure)) Option {
	return func(o *Options) {
		o.OnFailure = fn
	}
}

// WithOnSkipped installs an optional callback invoked whenever a statement is
// skipped under WithSkipUnsupported(true).
func WithOnSkipped(fn func(sqlText string, err error)) Option {
	return func(o *Options) {
		o.OnSkipped = fn
	}
}

// WithProgress installs a periodic progress callback invoked at most once per
// interval during streaming import. While a deferred post-data statement
// replays, the callback is also invoked once per interval from a timer
// goroutine; calls are never concurrent.
func WithProgress(interval time.Duration, fn func(Progress)) Option {
	return func(o *Options) {
		o.ProgressInterval = interval
		o.OnProgress = fn
	}
}

func resolveOptions(opts []Option) Options {
	cfg := Options{
		BatchSize:        DefaultBatchSize,
		MaxBatchBytes:    DefaultMaxBatchBytes,
		InsertBatchRows:  DefaultInsertBatchRows,
		MaxDeferredBytes: DefaultMaxDeferredBytes,
	}
	for _, fn := range opts {
		if fn != nil {
			fn(&cfg)
		}
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = DefaultBatchSize
	}
	if cfg.MaxBatchBytes <= 0 {
		cfg.MaxBatchBytes = DefaultMaxBatchBytes
	}
	if cfg.InsertBatchRows <= 0 {
		cfg.InsertBatchRows = DefaultInsertBatchRows
	}
	if cfg.InsertBatchRows > cfg.BatchSize {
		cfg.InsertBatchRows = cfg.BatchSize
	}
	if cfg.MaxDeferredBytes <= 0 {
		cfg.MaxDeferredBytes = DefaultMaxDeferredBytes
	}
	return cfg
}

type tableIntrospector interface {
	Tables(ctx context.Context) ([]sqldriver.TableInfo, error)
}

type copyBatchLimiter interface {
	CopyBatchLimits() (maxRows int, maxBytes int)
}

type primaryKeyRewriteCounter interface {
	PrimaryKeyRewrites() uint64
}

type bulkLoader interface {
	BeginBulkLoad(ctx context.Context) error
	EndBulkLoad(ctx context.Context) error
}

// ErrContinueOnErrorUnsupported reports WithContinueOnError(true) against a
// target whose import path stops at the first failure.
var ErrContinueOnErrorUnsupported = errors.New("pgdump: continue-on-error is not supported by this target")

// ErrBulkUnsupported reports WithBulk(true) against a target that cannot defer
// durability for a bulk load.
var ErrBulkUnsupported = errors.New("pgdump: bulk import is not supported by this target")

func withBulkLoader(conn *sql.Conn, fn func(bulkLoader) error) error {
	found := false
	err := conn.Raw(func(driverConn any) error {
		loader, ok := driverConn.(bulkLoader)
		if !ok {
			return nil
		}
		found = true
		return fn(loader)
	})
	if err == nil && !found {
		return ErrBulkUnsupported
	}
	return err
}

func probePrimaryKeyRewrites(conn *sql.Conn) (n uint64, ok bool) {
	_ = conn.Raw(func(driverConn any) error {
		if c, has := driverConn.(primaryKeyRewriteCounter); has {
			n, ok = c.PrimaryKeyRewrites(), true
		}
		return nil
	})
	return n, ok
}

func probeDriverCopyLimits(conn *sql.Conn) (maxRows, maxBytes int) {
	_ = conn.Raw(func(driverConn any) error {
		if lim, ok := driverConn.(copyBatchLimiter); ok {
			maxRows, maxBytes = lim.CopyBatchLimits()
		}
		return nil
	})
	return maxRows, maxBytes
}

// Import streams a PostgreSQL 16/17 pg_dump script (both `--schema-only`,
// `COPY ... FROM stdin; ... \.`, and `--inserts`) directly into db in O(1)
// streaming memory.
func Import(ctx context.Context, db *sql.DB, r io.Reader, opts ...Option) (Stats, error) {
	if db == nil {
		return Stats{}, errors.New("pgdump: nil *sql.DB")
	}
	if r == nil {
		return Stats{}, errors.New("pgdump: nil io.Reader")
	}
	cfg := resolveOptions(opts)
	start := time.Now()
	lastProgress := start

	conn, err := db.Conn(ctx)
	if err != nil {
		return Stats{}, fmt.Errorf("pgdump: acquire sql.Conn: %w", err)
	}
	defer conn.Close()

	// Respect the underlying driver's per-table durable write-batch bounds
	// (e.g. VibeDB's store.MaxChunkDocuments = 64 rows per atomic table
	// update) so multi-million-row dumps never overflow MaxBatchDocuments.
	if drvMaxRows, drvMaxBytes := probeDriverCopyLimits(conn); drvMaxRows > 0 {
		if cfg.BatchSize > drvMaxRows {
			cfg.BatchSize = drvMaxRows
		}
		if cfg.InsertBatchRows > cfg.BatchSize {
			cfg.InsertBatchRows = cfg.BatchSize
		}
		if drvMaxBytes > 0 && cfg.MaxBatchBytes > drvMaxBytes/2 {
			cfg.MaxBatchBytes = drvMaxBytes / 2
		}
	}

	if cfg.Bulk {
		if err := withBulkLoader(conn, func(l bulkLoader) error { return l.BeginBulkLoad(ctx) }); err != nil {
			return Stats{}, fmt.Errorf("pgdump: begin bulk import: %w", err)
		}
	}

	rewritesBefore, countsRewrites := probePrimaryKeyRewrites(conn)

	sr := NewStreamReader(r)
	var stats Stats
	// deferred holds bulk mode's post-data statements, in stream order, until
	// replayDeferred runs them.
	var deferred []string
	var deferredBytes int
	var rowScratch CopyRowScratch
	var batchArena []byte
	var argsBuf []any
	var inUserTx bool
	var insertTx *sql.Tx
	var insertTxCount int
	var insertTxBytes int

	flushInsertTx := func() error {
		if insertTx == nil {
			return nil
		}
		cErr := insertTx.Commit()
		insertTx = nil
		insertTxCount = 0
		insertTxBytes = 0
		return cErr
	}
	defer func() {
		if insertTx != nil {
			_ = insertTx.Rollback()
			insertTx = nil
		}
	}()

	reportProgress := func(table string, force bool) {
		if cfg.OnProgress == nil {
			return
		}
		now := time.Now()
		if !force && cfg.ProgressInterval > 0 && now.Sub(lastProgress) < cfg.ProgressInterval {
			return
		}
		lastProgress = now
		cfg.OnProgress(Progress{
			Table:        table,
			Statements:   stats.Statements,
			CopyTables:   stats.CopyTables,
			RowsImported: stats.RowsImported,
			BytesRead:    sr.BytesRead(),
			Elapsed:      now.Sub(start),
		})
	}

	// passOver records a failure that WithContinueOnError allows the import
	// to continue past. It reports false when the import must stop instead.
	passOver := func(f Failure, cause error) bool {
		if !cfg.ContinueOnError || ctx.Err() != nil || errors.Is(cause, context.Canceled) ||
			errors.Is(cause, context.DeadlineExceeded) {
			return false
		}
		f.Error = cause.Error()
		stats.FailureCount++
		if len(stats.Failures) < MaxRecordedFailures {
			stats.Failures = append(stats.Failures, f)
		}
		if cfg.OnFailure != nil {
			cfg.OnFailure(f)
		}
		return true
	}

	// replayDeferred runs the deferred post-data statements in their
	// original order and empties the queue. cause is the statement that forced
	// an early replay, empty at the end of the stream.
	replayDeferred := func(cause string) error {
		if len(deferred) == 0 {
			return nil
		}
		if err := flushInsertTx(); err != nil {
			return fmt.Errorf("pgdump: commit INSERT batch: %w", err)
		}
		if cause != "" {
			stats.EarlyReplays++
			if stats.EarlyReplayCause == "" {
				stats.EarlyReplayCause = truncateSnippet(cause, 120)
			}
		}
		total := len(deferred)
		for i, sqlText := range deferred {
			if err := ctx.Err(); err != nil {
				return err
			}
			p := Progress{
				Statements:   stats.Statements,
				CopyTables:   stats.CopyTables,
				RowsImported: stats.RowsImported,
				BytesRead:    sr.BytesRead(),
				Phase:        PhasePostData,
				Replay:       i + 1,
				ReplayTotal:  total,
				Statement:    truncateSnippet(sqlText, 96),
			}
			if cfg.OnProgress != nil {
				now := time.Now()
				if i == 0 || cfg.ProgressInterval <= 0 || now.Sub(lastProgress) >= cfg.ProgressInterval {
					lastProgress = now
					p.Elapsed = now.Sub(start)
					cfg.OnProgress(p)
				}
			}
			var execErr error
			run := withProgressHeartbeat(cfg, start, p, &lastProgress, func() {
				_, execErr = execDumpSQL(ctx, conn, sqlText)
			})
			run()
			stats.DeferredStatements++
			if execErr != nil {
				if !inUserTx && cfg.SkipUnsupported && isSkippableDumpError(sqlText, execErr) {
					stats.SkippedStatements++
					if cfg.OnSkipped != nil {
						cfg.OnSkipped(sqlText, execErr)
					}
					continue
				}
				if passOver(Failure{Statement: truncateSnippet(sqlText, 120), Phase: PhasePostData}, execErr) {
					continue
				}
				return fmt.Errorf("pgdump: deferred post-data statement %d of %d (%s): %w", i+1, total, truncateSnippet(sqlText, 120), execErr)
			}
			stats.Statements++
		}
		deferred = nil
		deferredBytes = 0
		return nil
	}

	for {
		if err := ctx.Err(); err != nil {
			stats.BytesRead = sr.BytesRead()
			stats.Duration = time.Since(start)
			return stats, err
		}
		kind, sqlBytes, copyHdr, err := sr.NextStatement()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			stats.BytesRead = sr.BytesRead()
			stats.Duration = time.Since(start)
			return stats, err
		}

		switch kind {
		case ChunkSQL:
			sqlText := string(sqlBytes)
			if cfg.Bulk && !inUserTx {
				switch classifyDumpStatement(sqlBytes) {
				case stmtDeferred:
					if deferredBytes+len(sqlText) > cfg.MaxDeferredBytes {
						stats.BytesRead = sr.BytesRead()
						stats.Duration = time.Since(start)
						return stats, fmt.Errorf(
							"pgdump: bulk import: deferred post-data statements exceed %d bytes at statement %q; "+
								"import the dump in pg_dump's own order (pre-data, data, post-data) instead",
							cfg.MaxDeferredBytes, truncateSnippet(sqlText, 120))
					}
					deferred = append(deferred, sqlText)
					deferredBytes += len(sqlText)
					continue
				case stmtBarrier:
					if err := replayDeferred(sqlText); err != nil {
						stats.BytesRead = sr.BytesRead()
						stats.Duration = time.Since(start)
						return stats, err
					}
				}
			}
			isInsert := hasLeadingKeywordFold(sqlBytes, "INSERT") && !strings.Contains(strings.ToUpper(sqlText), "RETURNING")
			// Under WithContinueOnError each INSERT commits on its own, so a
			// failing row cannot take the rest of a shared batch with it.
			if isInsert && !inUserTx && !cfg.ContinueOnError {
				if insertTx != nil && (insertTxCount >= cfg.BatchSize || insertTxBytes+len(sqlBytes) > cfg.MaxBatchBytes) {
					if err := flushInsertTx(); err != nil {
						stats.BytesRead = sr.BytesRead()
						stats.Duration = time.Since(start)
						return stats, fmt.Errorf("pgdump: commit INSERT batch: %w", err)
					}
				}
				if insertTx == nil {
					insertTx, err = conn.BeginTx(ctx, nil)
					if err != nil {
						stats.BytesRead = sr.BytesRead()
						stats.Duration = time.Since(start)
						return stats, fmt.Errorf("pgdump: begin INSERT batch tx: %w", err)
					}
				}
				res, execErr := insertTx.ExecContext(ctx, sqlText)
				if execErr != nil {
					stats.BytesRead = sr.BytesRead()
					stats.Duration = time.Since(start)
					return stats, fmt.Errorf("pgdump: statement #%d (%s): %w", stats.Statements+1, truncateSnippet(sqlText, 120), execErr)
				}
				if n, rErr := res.RowsAffected(); rErr == nil && n > 0 {
					stats.RowsImported += n
				} else {
					stats.RowsImported++
				}
				stats.Statements++
				insertTxCount++
				insertTxBytes += len(sqlBytes)
				reportProgress("", false)
				continue
			}

			if err := flushInsertTx(); err != nil {
				stats.BytesRead = sr.BytesRead()
				stats.Duration = time.Since(start)
				return stats, fmt.Errorf("pgdump: commit INSERT batch: %w", err)
			}
			if hasLeadingKeywordFold(sqlBytes, "BEGIN") || hasLeadingKeywordFold(sqlBytes, "START") {
				inUserTx = true
			} else if hasLeadingKeywordFold(sqlBytes, "COMMIT") || hasLeadingKeywordFold(sqlBytes, "END") ||
				hasLeadingKeywordFold(sqlBytes, "ROLLBACK") || hasLeadingKeywordFold(sqlBytes, "ABORT") {
				inUserTx = false
			}

			affected, execErr := execDumpSQL(ctx, conn, sqlText)
			if execErr != nil {
				if !inUserTx && cfg.SkipUnsupported && isSkippableDumpError(sqlText, execErr) {
					stats.SkippedStatements++
					if cfg.OnSkipped != nil {
						cfg.OnSkipped(sqlText, execErr)
					}
					continue
				}
				if !inUserTx && passOver(Failure{Statement: truncateSnippet(sqlText, 120)}, execErr) {
					continue
				}
				stats.BytesRead = sr.BytesRead()
				stats.Duration = time.Since(start)
				return stats, fmt.Errorf("pgdump: statement #%d (%s): %w", stats.Statements+1, truncateSnippet(sqlText, 120), execErr)
			}
			if hasLeadingKeywordFold(sqlBytes, "INSERT") && affected > 0 {
				stats.RowsImported += affected
			}
			stats.Statements++
			reportProgress("", false)

		case ChunkCopy:
			if err := flushInsertTx(); err != nil {
				stats.BytesRead = sr.BytesRead()
				stats.Duration = time.Since(start)
				return stats, fmt.Errorf("pgdump: commit INSERT batch: %w", err)
			}
			var blockRows int64
			rows, err := importCopyBlock(
				ctx, conn, sr, copyHdr, cfg,
				&rowScratch, &batchArena, &argsBuf,
				func(delta int64) {
					blockRows += delta
					stats.RowsImported += delta
					reportProgress(copyHdr.Table, false)
				},
			)
			if err != nil {
				var stream *copyStreamError
				if !errors.As(err, &stream) &&
					passOver(Failure{Statement: "COPY " + copyHdr.Table, Table: copyHdr.Table, RowsKept: rows}, err) {
					// rows counts what was committed; rows inserted in the
					// batch that failed were rolled back with it.
					stats.RowsImported -= blockRows - rows
					var tail *copyTailError
					if !errors.As(err, &tail) {
						if skipErr := skipCopyBlock(sr); skipErr != nil {
							stats.BytesRead = sr.BytesRead()
							stats.Duration = time.Since(start)
							return stats, fmt.Errorf("pgdump: COPY %s: skip the rest of the failed block: %w", copyHdr.Table, skipErr)
						}
					}
					reportProgress(copyHdr.Table, false)
					continue
				}
				stats.BytesRead = sr.BytesRead()
				stats.Duration = time.Since(start)
				return stats, fmt.Errorf("pgdump: COPY %s: %w", copyHdr.Table, err)
			}
			stats.CopyTables++
			stats.Statements++
			reportProgress(copyHdr.Table, false)
		}
	}

	if err := flushInsertTx(); err != nil {
		stats.BytesRead = sr.BytesRead()
		stats.Duration = time.Since(start)
		return stats, fmt.Errorf("pgdump: final INSERT batch commit: %w", err)
	}
	if err := replayDeferred(""); err != nil {
		stats.BytesRead = sr.BytesRead()
		stats.Duration = time.Since(start)
		return stats, err
	}
	if countsRewrites {
		if after, ok := probePrimaryKeyRewrites(conn); ok && after >= rewritesBefore {
			stats.PrimaryKeyRewrites = int64(after - rewritesBefore)
		}
	}
	if cfg.Bulk {
		// The final durable fence: success is reported only after every table
		// is fenced and the in-progress marker is gone.
		if err := withBulkLoader(conn, func(l bulkLoader) error { return l.EndBulkLoad(ctx) }); err != nil {
			stats.BytesRead = sr.BytesRead()
			stats.Duration = time.Since(start)
			return stats, fmt.Errorf("pgdump: finish bulk import: %w", err)
		}
	}

	stats.BytesRead = sr.BytesRead()
	stats.Duration = time.Since(start)
	reportProgress("", true)
	return stats, nil
}

// withProgressHeartbeat returns a function that runs fn and, while it runs,
// reports p once per progress interval from a timer goroutine, so a long
// replayed statement (an index build) stays visible. The returned function
// waits for the goroutine before it returns, so progress calls never overlap
// with the caller's, and records the last report in *lastProgress.
func withProgressHeartbeat(cfg Options, start time.Time, p Progress, lastProgress *time.Time, fn func()) func() {
	if cfg.OnProgress == nil || cfg.ProgressInterval <= 0 {
		return fn
	}
	return func() {
		stop := make(chan struct{})
		done := make(chan time.Time, 1)
		go func() {
			var last time.Time
			ticker := time.NewTicker(cfg.ProgressInterval)
			defer func() {
				ticker.Stop()
				done <- last
			}()
			for {
				select {
				case <-stop:
					return
				case now := <-ticker.C:
					p.Elapsed = now.Sub(start)
					cfg.OnProgress(p)
					last = now
				}
			}
		}()
		fn()
		close(stop)
		if last := <-done; !last.IsZero() {
			*lastProgress = last
		}
	}
}

func execDumpSQL(ctx context.Context, conn *sql.Conn, sqlText string) (int64, error) {
	if isQueryStatement(sqlText) {
		rows, err := conn.QueryContext(ctx, sqlText)
		if err != nil {
			return 0, err
		}
		for rows.Next() {
		}
		rErr := rows.Err()
		cErr := rows.Close()
		if rErr != nil {
			return 0, rErr
		}
		return 0, cErr
	}
	res, err := conn.ExecContext(ctx, sqlText)
	if err != nil {
		return 0, err
	}
	if res == nil {
		return 0, nil
	}
	n, _ := res.RowsAffected()
	return n, nil
}

func isQueryStatement(sqlText string) bool {
	trimmed := strings.TrimSpace(sqlText)
	b := byteview.Bytes(trimmed)
	return hasLeadingKeywordFold(b, "SELECT") ||
		hasLeadingKeywordFold(b, "VALUES") ||
		hasLeadingKeywordFold(b, "WITH") ||
		hasLeadingKeywordFold(b, "TABLE") ||
		hasLeadingKeywordFold(b, "SHOW")
}

func isSkippableDumpError(sqlText string, err error) bool {
	if err == nil {
		return false
	}
	var unsupported *sqlast.FeatureNotSupportedError
	if errors.As(err, &unsupported) {
		return true
	}
	var pgErr *PGError
	if errors.As(err, &pgErr) && pgErr.Code == "0A000" {
		return true
	}
	upper := strings.ToUpper(strings.TrimSpace(sqlText))
	if strings.HasPrefix(upper, "CREATE POLICY") ||
		strings.HasPrefix(upper, "ALTER POLICY") ||
		strings.HasPrefix(upper, "DROP POLICY") ||
		strings.HasPrefix(upper, "CREATE RULE") ||
		strings.HasPrefix(upper, "GRANT ") ||
		strings.HasPrefix(upper, "REVOKE ") ||
		strings.HasPrefix(upper, "ALTER DEFAULT PRIVILEGES") ||
		strings.HasPrefix(upper, "SECURITY LABEL") {
		return true
	}
	return false
}

func truncateSnippet(s string, maxLen int) string {
	s = strings.TrimSpace(s)
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}

func appendLowerKey(dst []byte, s string) []byte {
	dst = dst[:0]
	for i := range len(s) {
		c := s[i]
		if c >= utf8.RuneSelf {
			return append(dst[:0], strings.ToLower(s)...)
		}
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst = append(dst, c)
	}
	return dst
}

type columnInfoIndex struct {
	idx      bytemap.Table[uint32]
	infos    []sqldriver.ColumnInfo
	lowerBuf []byte
}

func (c *columnInfoIndex) put(name string, info sqldriver.ColumnInfo) {
	key := appendLowerKey(c.lowerBuf, name)
	c.lowerBuf = key
	if pos, ok := c.idx.Get(key); ok {
		c.infos[pos] = info
		return
	}
	c.idx.Put(key, uint32(len(c.infos)))
	c.infos = append(c.infos, info)
}

func (c *columnInfoIndex) get(name string) (sqldriver.ColumnInfo, bool) {
	key := appendLowerKey(c.lowerBuf, name)
	c.lowerBuf = key
	pos, ok := c.idx.Get(key)
	if !ok {
		return sqldriver.ColumnInfo{}, false
	}
	return c.infos[pos], true
}

func resolveCopyTableColumns(
	ctx context.Context,
	conn *sql.Conn,
	hdr CopyHeader,
) ([]string, []sqldriver.ColumnInfo, error) {
	var tableInfo *sqldriver.TableInfo
	var introspectHit bool
	_ = conn.Raw(func(driverConn any) error {
		intro, ok := driverConn.(tableIntrospector)
		if !ok {
			return nil
		}
		tables, err := intro.Tables(ctx)
		if err != nil {
			return err
		}
		introspectHit = true
		for i := range tables {
			if strings.EqualFold(tables[i].Name, hdr.Table) {
				cp := tables[i]
				tableInfo = &cp
				return nil
			}
		}
		return nil
	})

	if introspectHit {
		if tableInfo == nil {
			return nil, nil, fmt.Errorf("relation %q does not exist", hdr.Table)
		}
		var byName columnInfoIndex
		if len(tableInfo.Columns) > 0 {
			byName.idx.Reserve(len(tableInfo.Columns))
			byName.infos = make([]sqldriver.ColumnInfo, 0, len(tableInfo.Columns))
		}
		for _, c := range tableInfo.Columns {
			byName.put(strings.TrimPrefix(c.Path, "/"), c)
		}
		cols := hdr.Columns
		if len(cols) == 0 {
			cols = make([]string, 0, len(tableInfo.Columns))
			for _, c := range tableInfo.Columns {
				if c.GeneratedExpr != "" {
					continue
				}
				cols = append(cols, strings.TrimPrefix(c.Path, "/"))
			}
		}
		infos := make([]sqldriver.ColumnInfo, len(cols))
		for i, name := range cols {
			if ci, ok := byName.get(name); ok {
				infos[i] = ci
			} else {
				infos[i] = sqldriver.ColumnInfo{Path: "/" + name, Types: sqlast.TypeAny}
			}
		}
		return cols, infos, nil
	}

	// Fallback for generic database/sql drivers via information_schema.columns.
	rows, err := conn.QueryContext(ctx,
		`SELECT column_name, data_type FROM information_schema.columns WHERE table_name = ? ORDER BY ordinal_position`,
		hdr.Table,
	)
	if err != nil {
		if len(hdr.Columns) == 0 {
			return nil, nil, err
		}
		infos := make([]sqldriver.ColumnInfo, len(hdr.Columns))
		for i, name := range hdr.Columns {
			infos[i] = sqldriver.ColumnInfo{Path: "/" + name, Types: sqlast.TypeAny}
		}
		return hdr.Columns, infos, nil
	}
	defer rows.Close()
	var byName columnInfoIndex
	var declared []string
	for rows.Next() {
		var colName, dataType string
		if err := rows.Scan(&colName, &dataType); err != nil {
			return nil, nil, err
		}
		declared = append(declared, colName)
		byName.put(colName, sqldriver.ColumnInfo{
			Path:    "/" + colName,
			Types:   inferJSONTypeFromInfoSchema(dataType),
			SQLType: strings.ToUpper(dataType),
		})
	}
	cols := hdr.Columns
	if len(cols) == 0 {
		cols = declared
	}
	infos := make([]sqldriver.ColumnInfo, len(cols))
	for i, name := range cols {
		if ci, ok := byName.get(name); ok {
			infos[i] = ci
		} else {
			infos[i] = sqldriver.ColumnInfo{Path: "/" + name, Types: sqlast.TypeAny}
		}
	}
	return cols, infos, nil
}

func inferJSONTypeFromInfoSchema(dataType string) sqlast.JSONType {
	switch strings.ToLower(strings.TrimSpace(dataType)) {
	case "integer", "bigint", "smallint", "int2", "int4", "int8":
		return sqlast.TypeInteger | sqlast.TypeNull
	case "numeric", "decimal", "real", "double precision", "float4", "float8":
		return sqlast.TypeNumber | sqlast.TypeNull
	case "boolean", "bool":
		return sqlast.TypeBool | sqlast.TypeNull
	case "array":
		return sqlast.TypeArray | sqlast.TypeNull
	case "json", "jsonb":
		return sqlast.TypeAny
	default:
		return sqlast.TypeString | sqlast.TypeNull
	}
}

type copyValKind uint8

const (
	copyValNull copyValKind = iota
	copyValInt
	copyValFloat
	copyValBool
	copyValBytes
	copyValRawJSON
)

type stagedCopyVal struct {
	kind  copyValKind
	i64   int64
	f64   float64
	b     bool
	start int
	end   int
}

// copyStreamError marks a COPY failure of the input stream itself: a read
// error or a missing terminator. The block cannot be skipped, so the import
// stops there even under WithContinueOnError.
type copyStreamError struct{ err error }

func (e *copyStreamError) Error() string { return e.err.Error() }
func (e *copyStreamError) Unwrap() error { return e.err }

// copyTailError marks a COPY failure raised after the block's terminator was
// consumed: the stream already stands at the next statement.
type copyTailError struct{ err error }

func (e *copyTailError) Error() string { return e.err.Error() }
func (e *copyTailError) Unwrap() error { return e.err }

// copyReadError wraps a ReadCopyLine failure as a copyStreamError.
func copyReadError(err error) error {
	if errors.Is(err, io.EOF) {
		err = errors.New("unexpected EOF before COPY terminator \\.")
	}
	return &copyStreamError{err: err}
}

// skipCopyBlock discards the rest of a COPY data block through its terminator.
func skipCopyBlock(sr *StreamReader) error {
	for {
		line, err := sr.ReadCopyLine()
		if err != nil {
			return copyReadError(err)
		}
		if IsCopyTerminator(line) {
			return nil
		}
	}
}

func importCopyBlock(
	ctx context.Context,
	conn *sql.Conn,
	sr *StreamReader,
	hdr CopyHeader,
	cfg Options,
	scratch *CopyRowScratch,
	arenaPtr *[]byte,
	argsPtr *[]any,
	onRows func(delta int64),
) (int64, error) {
	cols, colInfos, err := resolveCopyTableColumns(ctx, conn, hdr)
	if err != nil {
		return 0, err
	}
	numCols := len(cols)
	if numCols == 0 {
		return 0, fmt.Errorf("table %q has no target COPY columns", hdr.Table)
	}

	insertBatch := cfg.InsertBatchRows
	if insertBatch*numCols > maxParamsPerInsert {
		insertBatch = maxParamsPerInsert / numCols
		if insertBatch < 1 {
			insertBatch = 1
		}
	}
	if insertBatch > cfg.BatchSize {
		insertBatch = cfg.BatchSize
	}

	// Direct autocommit fast path: when an entire commit batch fits into a
	// single multi-row INSERT (e.g. 64 rows on embedded VibeDB), prepare the
	// multi-row INSERT ONCE for the entire table on conn (avoiding per-batch
	// BEGIN/PREPARE/COMMIT overhead and tx overlay map allocations).
	if insertBatch == cfg.BatchSize {
		return importCopyBlockDirect(ctx, conn, sr, hdr, cols, colInfos, insertBatch, cfg.MaxBatchBytes, scratch, arenaPtr, argsPtr, onRows)
	}

	fullInsertSQL := buildBatchInsertSQL(hdr.Table, cols, insertBatch)
	oneInsertSQL := buildBatchInsertSQL(hdr.Table, cols, 1)

	arena := (*arenaPtr)[:0]
	staged := make([]stagedCopyVal, 0, insertBatch*numCols)
	args := (*argsPtr)[:0]
	if cap(args) < insertBatch*numCols {
		args = make([]any, 0, insertBatch*numCols)
	}

	var (
		tx        *sql.Tx
		fullStmt  *sql.Stmt
		oneStmt   *sql.Stmt
		txRows    int
		txBytes   int
		batchRows int
		totalRows int64
		// committed counts the rows whose transaction committed; it is what
		// a failed block leaves in the table.
		committed int64
		lineNum   int64
	)

	closeTxStmts := func() {
		if fullStmt != nil {
			_ = fullStmt.Close()
			fullStmt = nil
		}
		if oneStmt != nil {
			_ = oneStmt.Close()
			oneStmt = nil
		}
	}

	ensureTx := func() error {
		if tx != nil {
			return nil
		}
		var txErr error
		tx, txErr = conn.BeginTx(ctx, nil)
		if txErr != nil {
			return txErr
		}
		txRows = 0
		txBytes = 0
		return nil
	}

	flushInsertBatch := func() error {
		if batchRows == 0 {
			return nil
		}
		if err := ensureTx(); err != nil {
			return err
		}
		if batchRows == insertBatch && insertBatch > 1 {
			if fullStmt == nil {
				var pErr error
				fullStmt, pErr = tx.PrepareContext(ctx, fullInsertSQL)
				if pErr != nil {
					return pErr
				}
			}
			args = materializeStagedArgs(args[:0], staged, arena)
			if _, err := fullStmt.ExecContext(ctx, args...); err != nil {
				return err
			}
		} else {
			if oneStmt == nil {
				var pErr error
				oneStmt, pErr = tx.PrepareContext(ctx, oneInsertSQL)
				if pErr != nil {
					return pErr
				}
			}
			for r := 0; r < batchRows; r++ {
				rowSlice := staged[r*numCols : (r+1)*numCols]
				args = materializeStagedArgs(args[:0], rowSlice, arena)
				if _, err := oneStmt.ExecContext(ctx, args...); err != nil {
					return err
				}
			}
		}
		flushed := int64(batchRows)
		txRows += batchRows
		totalRows += flushed
		batchRows = 0
		staged = staged[:0]
		if cap(arena) > maxRetainedLineBytes {
			arena = make([]byte, 0, 64<<10)
		} else {
			arena = arena[:0]
		}
		if onRows != nil {
			onRows(flushed)
		}
		return nil
	}

	commitTx := func() error {
		if err := flushInsertBatch(); err != nil {
			return err
		}
		if tx == nil {
			return nil
		}
		closeTxStmts()
		cErr := tx.Commit()
		tx = nil
		txRows = 0
		txBytes = 0
		if cErr == nil {
			committed = totalRows
		}
		return cErr
	}

	rollbackTx := func() {
		closeTxStmts()
		if tx != nil {
			_ = tx.Rollback()
			tx = nil
		}
	}

	defer func() {
		rollbackTx()
		if cap(arena) <= maxRetainedLineBytes {
			*arenaPtr = arena[:0]
		} else {
			*arenaPtr = nil
		}
		*argsPtr = args[:0]
	}()

	for {
		line, err := sr.ReadCopyLine()
		if err != nil {
			return committed, copyReadError(err)
		}
		if IsCopyTerminator(line) {
			break
		}
		lineNum++
		if err := DecodeCopyRow(line, scratch); err != nil {
			return committed, fmt.Errorf("line %d: %w", lineNum, err)
		}
		if len(scratch.Fields) != numCols {
			return committed, fmt.Errorf("line %d: expected %d columns, got %d", lineNum, numCols, len(scratch.Fields))
		}

		// If adding this row would push the active transaction over MaxBatchBytes,
		// commit first so even multi-MB full_text rows never hit MaxBatchBytes.
		rowApproxBytes := len(line) + 64
		if (txRows+batchRows) > 0 && (txBytes+rowApproxBytes > cfg.MaxBatchBytes || txRows+batchRows >= cfg.BatchSize) {
			if err := commitTx(); err != nil {
				return committed, fmt.Errorf("commit batch before line %d: %w", lineNum, err)
			}
		}

		for i := 0; i < numCols; i++ {
			f := scratch.Fields[i]
			if f.IsNull {
				staged = append(staged, stagedCopyVal{kind: copyValNull})
				continue
			}
			var sv stagedCopyVal
			arena, sv, err = stageCopyField(arena, f.Data, colInfos[i])
			if err != nil {
				return committed, fmt.Errorf("line %d column %q: %w", lineNum, cols[i], err)
			}
			staged = append(staged, sv)
		}
		batchRows++
		txBytes += rowApproxBytes

		if batchRows >= insertBatch {
			if err := flushInsertBatch(); err != nil {
				return committed, fmt.Errorf("insert batch at line %d: %w", lineNum, err)
			}
		}
		if txRows >= cfg.BatchSize || txBytes >= cfg.MaxBatchBytes {
			if err := commitTx(); err != nil {
				return committed, fmt.Errorf("commit at line %d: %w", lineNum, err)
			}
		}
	}

	if err := commitTx(); err != nil {
		return committed, &copyTailError{err: fmt.Errorf("final commit: %w", err)}
	}
	return totalRows, nil
}

// importCopyBlockDirect prepares ONE full-batch multi-row INSERT on conn for
// the entire COPY table, executing each batch as a single atomic table
// update with zero per-batch SQL re-preparation and zero tx overlay allocations.
func importCopyBlockDirect(
	ctx context.Context,
	conn *sql.Conn,
	sr *StreamReader,
	hdr CopyHeader,
	cols []string,
	colInfos []sqldriver.ColumnInfo,
	batchLimit int,
	maxBatchBytes int,
	scratch *CopyRowScratch,
	arenaPtr *[]byte,
	argsPtr *[]any,
	onRows func(delta int64),
) (int64, error) {
	numCols := len(cols)
	fullInsertSQL := buildBatchInsertSQL(hdr.Table, cols, batchLimit)
	oneInsertSQL := buildBatchInsertSQL(hdr.Table, cols, 1)

	var (
		fullStmt   *sql.Stmt
		oneStmt    *sql.Stmt
		arena      = (*arenaPtr)[:0]
		staged     = make([]stagedCopyVal, 0, batchLimit*numCols)
		args       = (*argsPtr)[:0]
		batchRows  int
		batchBytes int
		totalRows  int64
		lineNum    int64
	)
	if cap(args) < batchLimit*numCols {
		args = make([]any, 0, batchLimit*numCols)
	}
	defer func() {
		if fullStmt != nil {
			_ = fullStmt.Close()
		}
		if oneStmt != nil {
			_ = oneStmt.Close()
		}
		if cap(arena) <= maxRetainedLineBytes {
			*arenaPtr = arena[:0]
		} else {
			*arenaPtr = nil
		}
		*argsPtr = args[:0]
	}()

	flush := func() error {
		if batchRows == 0 {
			return nil
		}
		if batchRows == batchLimit && batchLimit > 1 {
			if fullStmt == nil {
				var pErr error
				fullStmt, pErr = conn.PrepareContext(ctx, fullInsertSQL)
				if pErr != nil {
					return pErr
				}
			}
			args = materializeStagedArgs(args[:0], staged, arena)
			if _, err := fullStmt.ExecContext(ctx, args...); err != nil {
				return err
			}
		} else if batchRows == 1 {
			if oneStmt == nil {
				var pErr error
				oneStmt, pErr = conn.PrepareContext(ctx, oneInsertSQL)
				if pErr != nil {
					return pErr
				}
			}
			args = materializeStagedArgs(args[:0], staged, arena)
			if _, err := oneStmt.ExecContext(ctx, args...); err != nil {
				return err
			}
		} else {
			// Exact-size multi-row INSERT for partial/tail batch: single atomic commit!
			partialSQL := buildBatchInsertSQL(hdr.Table, cols, batchRows)
			args = materializeStagedArgs(args[:0], staged, arena)
			if _, err := conn.ExecContext(ctx, partialSQL, args...); err != nil {
				return err
			}
		}
		flushed := int64(batchRows)
		totalRows += flushed
		batchRows = 0
		batchBytes = 0
		staged = staged[:0]
		if cap(arena) > maxRetainedLineBytes {
			arena = make([]byte, 0, 64<<10)
		} else {
			arena = arena[:0]
		}
		if onRows != nil {
			onRows(flushed)
		}
		return nil
	}

	for {
		line, err := sr.ReadCopyLine()
		if err != nil {
			return totalRows, copyReadError(err)
		}
		if IsCopyTerminator(line) {
			break
		}
		lineNum++
		if err := DecodeCopyRow(line, scratch); err != nil {
			return totalRows, fmt.Errorf("line %d: %w", lineNum, err)
		}
		if len(scratch.Fields) != numCols {
			return totalRows, fmt.Errorf("line %d: expected %d columns, got %d", lineNum, numCols, len(scratch.Fields))
		}

		rowApproxBytes := len(line) + 64
		if batchRows > 0 && batchBytes+rowApproxBytes > maxBatchBytes {
			if err := flush(); err != nil {
				return totalRows, fmt.Errorf("insert batch before line %d: %w", lineNum, err)
			}
		}

		for i := 0; i < numCols; i++ {
			f := scratch.Fields[i]
			if f.IsNull {
				staged = append(staged, stagedCopyVal{kind: copyValNull})
				continue
			}
			var sv stagedCopyVal
			arena, sv, err = stageCopyField(arena, f.Data, colInfos[i])
			if err != nil {
				return totalRows, fmt.Errorf("line %d column %q: %w", lineNum, cols[i], err)
			}
			staged = append(staged, sv)
		}
		batchRows++
		batchBytes += rowApproxBytes

		if batchRows >= batchLimit || batchBytes >= maxBatchBytes {
			if err := flush(); err != nil {
				return totalRows, fmt.Errorf("insert batch at line %d: %w", lineNum, err)
			}
		}
	}

	if err := flush(); err != nil {
		return totalRows, &copyTailError{err: fmt.Errorf("final flush: %w", err)}
	}
	return totalRows, nil
}

func stageCopyField(arena, raw []byte, col sqldriver.ColumnInfo) ([]byte, stagedCopyVal, error) {
	t := col.Types &^ sqlast.TypeNull
	switch t {
	case sqlast.TypeInteger:
		v, err := strconv.ParseInt(byteview.String(raw), 10, 64)
		if err != nil {
			return arena, stagedCopyVal{}, fmt.Errorf("invalid integer %q: %w", raw, err)
		}
		return arena, stagedCopyVal{kind: copyValInt, i64: v}, nil

	case sqlast.TypeNumber, sqlast.TypeInteger | sqlast.TypeNumber:
		s := byteview.String(raw)
		if isPlainIntBytes(raw) {
			if v, err := strconv.ParseInt(s, 10, 64); err == nil {
				return arena, stagedCopyVal{kind: copyValInt, i64: v}, nil
			}
		}
		v, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return arena, stagedCopyVal{}, fmt.Errorf("invalid numeric %q", raw)
		}
		return arena, stagedCopyVal{kind: copyValFloat, f64: v}, nil

	case sqlast.TypeBool:
		b, ok := parseCopyBool(raw)
		if !ok {
			return arena, stagedCopyVal{}, fmt.Errorf("invalid boolean %q", raw)
		}
		return arena, stagedCopyVal{kind: copyValBool, b: b}, nil

	case sqlast.TypeArray:
		trimmed := (vibejson.RawValue{Src: raw}).TrimSpace().Src
		start := len(arena)
		if len(trimmed) >= 2 && trimmed[0] == '{' && trimmed[len(trimmed)-1] == '}' {
			var err error
			arena, err = AppendPGArrayToJSON(arena, trimmed)
			if err != nil {
				return arena[:start], stagedCopyVal{}, err
			}
			return arena, stagedCopyVal{kind: copyValRawJSON, start: start, end: len(arena)}, nil
		}
		if len(trimmed) == 0 || trimmed[0] != '[' || vibejson.Validate(trimmed) != nil {
			return arena, stagedCopyVal{}, fmt.Errorf("invalid array value %q", truncateSnippet(string(raw), 64))
		}
		arena = append(arena, trimmed...)
		return arena, stagedCopyVal{kind: copyValRawJSON, start: start, end: len(arena)}, nil

	case sqlast.TypeObject:
		trimmed := (vibejson.RawValue{Src: raw}).TrimSpace().Src
		if len(trimmed) == 0 || trimmed[0] != '{' || vibejson.Validate(trimmed) != nil {
			return arena, stagedCopyVal{}, fmt.Errorf("invalid json object")
		}
		start := len(arena)
		arena = append(arena, trimmed...)
		return arena, stagedCopyVal{kind: copyValRawJSON, start: start, end: len(arena)}, nil

	case sqlast.TypeObject | sqlast.TypeArray:
		trimmed := (vibejson.RawValue{Src: raw}).TrimSpace().Src
		if len(trimmed) == 0 || (trimmed[0] != '{' && trimmed[0] != '[') || vibejson.Validate(trimmed) != nil {
			return arena, stagedCopyVal{}, fmt.Errorf("invalid json value")
		}
		start := len(arena)
		arena = append(arena, trimmed...)
		return arena, stagedCopyVal{kind: copyValRawJSON, start: start, end: len(arena)}, nil

	case sqlast.TypeAny &^ sqlast.TypeNull:
		trimmed := (vibejson.RawValue{Src: raw}).TrimSpace().Src
		if len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') && vibejson.Valid(trimmed) {
			start := len(arena)
			arena = append(arena, trimmed...)
			return arena, stagedCopyVal{kind: copyValRawJSON, start: start, end: len(arena)}, nil
		}
		start := len(arena)
		arena = append(arena, raw...)
		return arena, stagedCopyVal{kind: copyValBytes, start: start, end: len(arena)}, nil

	default:
		start := len(arena)
		arena = append(arena, raw...)
		return arena, stagedCopyVal{kind: copyValBytes, start: start, end: len(arena)}, nil
	}
}

func materializeStagedArgs(dst []any, staged []stagedCopyVal, arena []byte) []any {
	for i := range staged {
		sv := staged[i]
		switch sv.kind {
		case copyValNull:
			dst = append(dst, nil)
		case copyValInt:
			dst = append(dst, sv.i64)
		case copyValFloat:
			dst = append(dst, sv.f64)
		case copyValBool:
			dst = append(dst, sv.b)
		case copyValRawJSON:
			dst = append(dst, vibejson.RawValue{Src: arena[sv.start:sv.end]})
		case copyValBytes:
			dst = append(dst, arena[sv.start:sv.end])
		}
	}
	return dst
}

func isPlainIntBytes(b []byte) bool {
	if len(b) == 0 {
		return false
	}
	i := 0
	if b[0] == '-' || b[0] == '+' {
		if len(b) == 1 {
			return false
		}
		i = 1
	}
	for ; i < len(b); i++ {
		if b[i] < '0' || b[i] > '9' {
			return false
		}
	}
	return true
}

func parseCopyBool(b []byte) (bool, bool) {
	switch len(b) {
	case 1:
		switch b[0] | 0x20 {
		case 't', 'y':
			return true, true
		case 'f', 'n':
			return false, true
		}
		if b[0] == '1' {
			return true, true
		}
		if b[0] == '0' {
			return false, true
		}
	case 2:
		if strings.EqualFold(byteview.String(b), "on") {
			return true, true
		}
	case 3:
		if strings.EqualFold(byteview.String(b), "yes") {
			return true, true
		}
		if strings.EqualFold(byteview.String(b), "off") {
			return false, true
		}
	case 4:
		if strings.EqualFold(byteview.String(b), "true") {
			return true, true
		}
	case 5:
		if strings.EqualFold(byteview.String(b), "false") {
			return false, true
		}
	}
	return false, false
}

func buildBatchInsertSQL(table string, cols []string, rows int) string {
	var sb strings.Builder
	sb.WriteString("INSERT INTO ")
	quoteIdent(&sb, table)
	sb.WriteString(" (")
	for i, c := range cols {
		if i > 0 {
			sb.WriteString(", ")
		}
		quoteIdent(&sb, c)
	}
	sb.WriteString(") VALUES ")
	for r := 0; r < rows; r++ {
		if r > 0 {
			sb.WriteString(", ")
		}
		sb.WriteByte('(')
		for c := range cols {
			if c > 0 {
				sb.WriteString(", ")
			}
			sb.WriteByte('?')
		}
		sb.WriteByte(')')
	}
	return sb.String()
}

func quoteIdent(sb *strings.Builder, name string) {
	sb.WriteByte('"')
	for i := 0; i < len(name); i++ {
		if name[i] == '"' {
			sb.WriteString(`""`)
		} else {
			sb.WriteByte(name[i])
		}
	}
	sb.WriteByte('"')
}
