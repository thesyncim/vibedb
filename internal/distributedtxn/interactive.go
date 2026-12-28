package distributedtxn

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

const (
	// DefaultMaxUncertaintyRestarts bounds in-place ReadCut restarts on a single Read.
	DefaultMaxUncertaintyRestarts = 8

	// DefaultIntentConflictRetries bounds intent-resolution retries on a single Read.
	DefaultIntentConflictRetries = 4

	// DefaultPendingTxnTTL is the default age after which an unresolved PENDING
	// coordinator decision is considered abandoned and eligible for deterministic
	// push-abort by competing transactions or recovery.
	DefaultPendingTxnTTL = 10 * time.Second

	// DefaultContentionWaitTimeout bounds how long a higher-priority transaction
	// or reader waits for a live local in-flight commit to finish resolving
	// conflicting intents before failing fast with ErrWriteConflict.
	DefaultContentionWaitTimeout = 25 * time.Millisecond

	// DefaultContentionBackoffBase is the initial backoff used by ContentionBackoff
	// and RunWithRetry after a retryable transaction conflict.
	DefaultContentionBackoffBase = 200 * time.Microsecond

	// DefaultContentionBackoffMax caps exponential contention backoff.
	DefaultContentionBackoffMax = 10 * time.Millisecond

	// DefaultMaxCommitTSBumps bounds commit-timestamp bumping retries caused by
	// pure participant timestamp-cache pushes (lastReadTS / absentReadTS).
	DefaultMaxCommitTSBumps = 4

	activeTxnShards   = 64
	coordCacheLinePad = 128
)

var (
	// ErrTxnClosed is returned when operating on an already committed or rolled-back transaction.
	ErrTxnClosed = errors.New("distributed transaction is already closed")

	// ErrTransactionExpired is returned when operating on or committing an
	// interactive transaction that was aborted after it stayed idle for its
	// configured IdleTimeout.
	ErrTransactionExpired = errors.New("distributed transaction expired")

	// ErrTxnRestartRequired is returned when a read encounters a version inside
	// the HLC uncertainty window after prior reads/writes have already occurred,
	// requiring the caller to retry the transaction at a newer snapshot timestamp.
	ErrTxnRestartRequired = errors.New("distributed transaction restart required due to read uncertainty")

	// ErrSavepointNotFound is returned when RollbackTo or ReleaseSavepoint
	// references a savepoint name that does not exist in the active transaction.
	ErrSavepointNotFound = errors.New("distributed transaction savepoint not found")

	// ErrInvalidSavepoint is returned when a savepoint name is empty.
	ErrInvalidSavepoint = errors.New("distributed transaction savepoint name must not be empty")

	// ErrTxnLimitExceeded is returned when a transaction exceeds its
	// operator-configured MaxGroups, MaxKeys or MaxBytes bound.
	ErrTxnLimitExceeded = errors.New("distributed transaction resource limit exceeded")

	// ErrInvalidConfig is returned by NewInteractiveCoordinator when required
	// dependencies are missing or invalid.
	ErrInvalidConfig = errors.New("distributed transaction coordinator configuration is invalid")
)

// RestartRequiredError wraps ErrTxnRestartRequired with the conflicting
// timestamp observed inside the HLC uncertainty window.
type RestartRequiredError struct {
	GroupID    uint64
	ObservedTS hlc.Timestamp
}

func (e *RestartRequiredError) Error() string {
	return ErrTxnRestartRequired.Error()
}

func (e *RestartRequiredError) Unwrap() error {
	return ErrTxnRestartRequired
}

// IsolationLevel controls commit-time conflict validation for interactive transactions.
type IsolationLevel uint8

const (
	// IsolationSerializable validates both write-write conflicts and read-set
	// freshness (preventing write-skew across shards).
	IsolationSerializable IsolationLevel = iota

	// IsolationSnapshot enforces globally consistent MVCC snapshots and
	// first-committer-wins write-write conflict detection without read-set validation.
	IsolationSnapshot
)

// InteractiveConfig configures an InteractiveCoordinator.
type InteractiveConfig struct {
	Clock        *hlc.Clock
	Decisions    DecisionStore
	Participants ParticipantStore

	Isolation IsolationLevel
	// Zero leaves admission to the participant and durable decision formats.
	// Positive values impose additional operator limits.
	MaxGroups int
	MaxKeys   int
	MaxBytes  int64
	// ScratchDir holds workspace scratch files (os.TempDir when empty).
	ScratchDir string

	MaxUncertaintyRestarts int
	IntentConflictRetries  int

	// IdleTimeout, when > 0, bounds how long an interactive transaction may
	// remain open without activity. Zero disables idle expiration. Expiry
	// follows progress, never age: every operation on the transaction
	// restarts the window, and a transaction in the middle of an operation or
	// a commit never expires, so a statement or commit that runs for hours is
	// not cut off. There is deliberately no total-lifetime bound.
	//
	// No background task enforces it. An expired transaction is settled
	// (aborted, unregistered, its locks and any staged intents released) by
	// the first operation that meets it: its own next call, SafeGCTimestamp,
	// or a conflicting transaction that meets it as an intent owner.
	IdleTimeout time.Duration

	// Now provides the clock used for transaction start and activity
	// timestamps and idle expiry. When nil, time.Now is used.
	Now func() time.Time

	// PendingTxnTTL controls when unresolved PENDING decisions expire for
	// deterministic push-abort and recovery. Zero uses DefaultPendingTxnTTL;
	// negative disables automatic push-abort on PENDING decisions.
	PendingTxnTTL time.Duration

	// ContentionWaitTimeout bounds Wait-Die and reader waits on live local
	// in-flight 2PC commits. Zero uses DefaultContentionWaitTimeout; negative
	// disables waiting.
	ContentionWaitTimeout time.Duration

	// ContentionBackoffBase and ContentionBackoffMax bound jittered exponential
	// backoff returned by ContentionBackoff and used by RunWithRetry.
	ContentionBackoffBase time.Duration
	ContentionBackoffMax  time.Duration
}

// ReapReport summarizes one pass of InteractiveCoordinator.ReapExpiredDecisions.
type ReapReport struct {
	Scanned               int
	ExpiredPendingAborted int
	RolledForward         int
	RolledBack            int
}

// BeginOptions allows per-transaction overrides on BeginWithOptions.
type BeginOptions struct {
	Isolation *IsolationLevel
	ReadCut   *hlc.ReadCut
	// ReadOnly starts a transaction that can never write; row locks are
	// tracked as usual (READ ONLY admits FOR SHARE). A
	// write-free commit validates no reads, so its reads are counted but
	// their keys are not retained: a read-only scan is bounded by neither
	// MaxKeys nor the read arena.
	ReadOnly bool
	// MaxWriteKeys and MaxWriteBytes are this transaction's operator limits
	// on distinct written keys and staged key+value bytes (the
	// vibedb.max_transaction_write_keys and _bytes settings); zero means
	// unlimited. A write past either fails with SQLSTATE 53400.
	MaxWriteKeys  int64
	MaxWriteBytes int64
}

// ErrTxnReadOnly refuses a write in a read-only transaction.
var ErrTxnReadOnly = errors.New("distributed transaction is read-only")

// InteractiveCoordinator coordinates multi-statement interactive distributed
// transactions with HLC global MVCC read cuts and atomic 2-phase write-intent commits.
type InteractiveCoordinator struct {
	scanValidator ScanFenceValidator
	// Bind optional scan capabilities once for the life of the participant.
	pager       scratchPager
	colPager    ParticipantColumnPager
	pageSupport interface{ SupportsKeyPages() bool }
	// spans reports that the participant validates read spans.
	spans              bool
	batchReader        ParticipantBatchReader
	batchScratchReader ParticipantBatchScratchReader
	cfg                InteractiveConfig
	nextTxnID          atomic.Uint64
	reapedCount        atomic.Uint64
	backoffJitter      atomic.Uint64

	_ [coordCacheLinePad]byte

	activeShards [activeTxnShards]activeTxnShard
	commitShards [activeTxnShards]commitWaiterShard
}

// NewInteractiveCoordinator validates cfg and constructs an InteractiveCoordinator.
func NewInteractiveCoordinator(cfg InteractiveConfig) (*InteractiveCoordinator, error) {
	if cfg.Clock == nil || cfg.Decisions == nil || cfg.Participants == nil {
		return nil, ErrInvalidConfig
	}
	if cfg.IdleTimeout < 0 {
		return nil, ErrInvalidConfig
	}
	if cfg.MaxGroups < 0 || cfg.MaxKeys < 0 || cfg.MaxBytes < 0 {
		return nil, ErrInvalidConfig
	}
	if cfg.MaxUncertaintyRestarts <= 0 {
		cfg.MaxUncertaintyRestarts = DefaultMaxUncertaintyRestarts
	}
	if cfg.IntentConflictRetries <= 0 {
		cfg.IntentConflictRetries = DefaultIntentConflictRetries
	}
	if cfg.PendingTxnTTL == 0 {
		cfg.PendingTxnTTL = DefaultPendingTxnTTL
	}
	if cfg.ContentionWaitTimeout == 0 {
		cfg.ContentionWaitTimeout = DefaultContentionWaitTimeout
	}
	if cfg.ContentionBackoffBase <= 0 {
		cfg.ContentionBackoffBase = DefaultContentionBackoffBase
	}
	if cfg.ContentionBackoffMax <= 0 {
		cfg.ContentionBackoffMax = DefaultContentionBackoffMax
	}
	if cfg.ContentionBackoffMax < cfg.ContentionBackoffBase {
		cfg.ContentionBackoffMax = cfg.ContentionBackoffBase
	}
	coord := &InteractiveCoordinator{
		cfg: cfg,
	}
	coord.pager, _ = cfg.Participants.(scratchPager)
	coord.colPager, _ = cfg.Participants.(ParticipantColumnPager)
	coord.pageSupport, _ = cfg.Participants.(interface{ SupportsKeyPages() bool })
	coord.spans = CanValidateSpans(cfg.Participants)
	if !coord.spans {
		coord.scanValidator, _ = cfg.Participants.(ScanFenceValidator)
		if provider, ok := cfg.Participants.(interface{ ScanFenceValidator() ScanFenceValidator }); ok {
			coord.scanValidator = provider.ScanFenceValidator()
		}
	}
	coord.batchReader, _ = cfg.Participants.(ParticipantBatchReader)
	coord.batchScratchReader, _ = cfg.Participants.(ParticipantBatchScratchReader)
	coord.backoffJitter.Store(0x9e3779b97f4a7c15)
	if maxProvider, ok := cfg.Decisions.(interface{ MaxDecisionTxnID() uint64 }); ok {
		if maxID := maxProvider.MaxDecisionTxnID(); maxID > 0 {
			coord.advanceNextTxnID(maxID)
		}
	}
	return coord, nil
}

func (c *InteractiveCoordinator) now() time.Time {
	if c != nil && c.cfg.Now != nil {
		return c.cfg.Now()
	}
	return time.Now()
}

func (c *InteractiveCoordinator) advanceNextTxnID(minID uint64) {
	for {
		cur := c.nextTxnID.Load()
		if cur >= minID {
			return
		}
		if c.nextTxnID.CompareAndSwap(cur, minID) {
			return
		}
	}
}

func (c *InteractiveCoordinator) cleanupParticipantTxn(txnID uint64) {
	if c == nil || txnID == 0 {
		return
	}
	if cleaner, ok := c.cfg.Participants.(ParticipantTxnCleaner); ok {
		cleaner.CleanupTxn(txnID)
	}
}

// Clock returns the coordinator's Hybrid Logical Clock.
func (c *InteractiveCoordinator) Clock() *hlc.Clock {
	return c.cfg.Clock
}

// Participants returns the coordinator's shard participant store.
func (c *InteractiveCoordinator) Participants() ParticipantStore {
	return c.cfg.Participants
}

// Begin starts a new interactive distributed transaction with a fresh global
// HLC ReadCut spanning [ReadTS, ReadTS + MaxOffset].
func (c *InteractiveCoordinator) Begin(ctx context.Context) (*InteractiveTxn, error) {
	return c.BeginWithOptions(ctx, BeginOptions{})
}

// BeginWithOptions starts a new interactive distributed transaction with optional
// isolation level or explicit ReadCut (e.g., closed-timestamp follower read cut).
func (c *InteractiveCoordinator) BeginWithOptions(ctx context.Context, opts BeginOptions) (*InteractiveTxn, error) {
	tx := new(InteractiveTxn)
	if err := c.BeginInto(ctx, opts, tx); err != nil {
		return nil, err
	}
	return tx, nil
}

// BeginInto starts a transaction in caller-owned storage. Pass a zero value
// or a completed transaction with no outstanding user references. Never copy
// or clear dst after first use. A settling caller may still reference its
// mutex.
// Reuse via BeginInto only after all user operations, including commit or
// rollback, have returned.
func (c *InteractiveCoordinator) BeginInto(ctx context.Context, opts BeginOptions, dst *InteractiveTxn) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if dst == nil {
		return ErrInvalidConfig
	}
	id := c.nextTxnID.Add(1)
	c.settleIdleExpiredInShard(ctx, id)
	dst.mu.Lock()
	defer dst.mu.Unlock()
	if dst.coord != nil {
		switch txnLifecycleState(dst.state.Load()) {
		case txnActive, txnCommitting:
			return ErrInvalidConfig
		}
	}
	cut := c.cfg.Clock.NewReadCut()
	if opts.ReadCut != nil {
		cut = *opts.ReadCut
	}
	iso := c.cfg.Isolation
	if opts.Isolation != nil {
		iso = *opts.Isolation
	}
	dst.startedAt = c.now()
	dst.coord = c
	dst.id = id
	dst.isolation = iso
	dst.readOnly = opts.ReadOnly
	dst.maxWriteKeys, dst.maxWriteBytes = opts.MaxWriteKeys, opts.MaxWriteBytes
	dst.readCut = cut
	dst.maxConflictTS = hlc.Timestamp{}
	dst.lastActivityOffsetNS.Store(0)
	dst.lockLeaseUntil.Store(0)
	dst.inFlight.Store(dst.id << 32)
	dst.state.Store(uint32(txnActive))
	c.registerActive(dst.id, dst, cut.ReadTS)
	return nil
}

// ContentionBackoff computes a bounded, jittered exponential backoff duration
// for retry attempt (0-based) to break hot-key livelock without CPU spinning.
func (c *InteractiveCoordinator) ContentionBackoff(attempt int, txnID uint64) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	base := c.cfg.ContentionBackoffBase
	if base <= 0 {
		base = DefaultContentionBackoffBase
	}
	maxBackoff := c.cfg.ContentionBackoffMax
	if maxBackoff < base {
		maxBackoff = base
	}
	shift := min(attempt, 16)
	capDur := base << shift
	if capDur <= 0 || capDur > maxBackoff {
		capDur = maxBackoff
	}
	// Equal jitter in [capDur/2, capDur] using lock-free splitmix64 mixing.
	x := c.backoffJitter.Add(0x9e3779b97f4a7c15) ^ (txnID * 0xbf58476d1ce4e5b9)
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	x ^= x >> 31
	half := capDur / 2
	if half <= 0 {
		return capDur
	}
	return half + time.Duration(x%uint64(half+1))
}

// RunWithRetry executes fn inside an interactive transaction, automatically
// retrying on retryable contention/serialization/uncertainty errors with
// bounded jittered contention backoff.
func (c *InteractiveCoordinator) RunWithRetry(
	ctx context.Context,
	maxAttempts int,
	fn func(tx *InteractiveTxn) error,
) (hlc.Timestamp, error) {
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return hlc.Timestamp{}, err
		}
		tx, err := c.Begin(ctx)
		if err != nil {
			return hlc.Timestamp{}, err
		}
		txnID := tx.ID()
		if err := fn(tx); err != nil {
			_ = tx.Rollback(ctx)
			lastErr = err
			if !isRetryableInteractiveErr(err) || attempt+1 >= maxAttempts {
				return hlc.Timestamp{}, err
			}
			if !sleepContext(ctx, c.ContentionBackoff(attempt, txnID)) {
				return hlc.Timestamp{}, ctx.Err()
			}
			continue
		}
		commitTS, err := tx.Commit(ctx)
		if err != nil {
			_ = tx.Rollback(ctx)
			lastErr = err
			if !isRetryableInteractiveErr(err) || attempt+1 >= maxAttempts {
				return hlc.Timestamp{}, err
			}
			if !sleepContext(ctx, c.ContentionBackoff(attempt, txnID)) {
				return hlc.Timestamp{}, ctx.Err()
			}
			continue
		}
		return commitTS, nil
	}
	return hlc.Timestamp{}, lastErr
}

func isRetryableInteractiveErr(err error) bool {
	return errors.Is(err, ErrWriteConflict) ||
		errors.Is(err, ErrSerializationFailure) ||
		errors.Is(err, ErrTxnRestartRequired)
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
