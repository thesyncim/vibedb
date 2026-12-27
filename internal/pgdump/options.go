package pgdump

import "time"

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
