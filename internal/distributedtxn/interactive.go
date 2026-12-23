package distributedtxn

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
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

type activeTxnEntry struct {
	txn    *InteractiveTxn
	readTS hlc.Timestamp
}

type activeTxnShard struct {
	mu sync.Mutex
	// Move to a map only when concurrent IDs share this shard.
	id    uint64
	first activeTxnEntry
	txns  map[uint64]activeTxnEntry
	_     [coordCacheLinePad]byte
}

// entries requires the caller to hold s.mu throughout iteration.
func (s *activeTxnShard) entries(yield func(uint64, activeTxnEntry) bool) {
	if s.first.txn != nil {
		yield(s.id, s.first)
		return
	}
	for id, e := range s.txns {
		if !yield(id, e) {
			return
		}
	}
}

type inFlightCommitEntry struct {
	done chan struct{}
}

type commitWaiterShard struct {
	mu      sync.Mutex
	id      uint64
	first   inFlightCommitEntry
	entries map[uint64]*inFlightCommitEntry
	_       [coordCacheLinePad]byte
}

// InteractiveCoordinator coordinates multi-statement interactive distributed
// transactions with HLC global MVCC read cuts and atomic 2-phase write-intent commits.
type InteractiveCoordinator struct {
	scanValidator ScanFenceValidator
	// Bind optional scan capabilities once for the life of the participant.
	pager       scratchPager
	colPager    ParticipantColumnPager
	pageSupport interface{ SupportsKeyPages() bool }
	// spans reports that the participant validates read spans.
	spans         bool
	batchReader   ParticipantBatchReader
	cfg           InteractiveConfig
	nextTxnID     atomic.Uint64
	reapedCount   atomic.Uint64
	backoffJitter atomic.Uint64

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

func (c *InteractiveCoordinator) idleExpiryEnabled() bool {
	return c != nil && c.cfg.IdleTimeout > 0
}

// idleExpiredAt reports, without locks, whether tx is idle-expired at now
// and may be settled by someone other than its owner: nothing is in flight,
// and either an entry already found the idle window spent or it has run
// out since the last activity. A transaction with work in flight is never
// expired by another caller; its owner settles it on its own next check.
func (c *InteractiveCoordinator) idleExpiredAt(tx *InteractiveTxn, now time.Time) bool {
	v := uint32(tx.inFlight.Load())
	if v&inFlightCountMask != 0 {
		// A running operation or statement is progress, however long it
		// runs without calling the transaction.
		return false
	}
	if v&inFlightIdleExpired != 0 {
		return true
	}
	idle := now.Sub(tx.startedAt) - time.Duration(tx.lastActivityOffsetNS.Load())
	return idle >= c.cfg.IdleTimeout
}

// settleIdleExpired settles tx (registered as id) if it is idle-expired at
// now and its owner is not inside a call. It reports whether it settled it.
// The caller saw tx expired under its active shard's lock (which keeps the
// storage from being recycled while it reads it); this rechecks under
// tx.mu. A transaction it cannot fence stays registered and is settled
// later by its owner or another touch.
func (c *InteractiveCoordinator) settleIdleExpired(ctx context.Context, tx *InteractiveTxn, id uint64, now time.Time) bool {
	if !tx.tryLockForSettle() {
		return false
	}
	if tx.coord != c || tx.id != id || txnLifecycleState(tx.state.Load()) != txnActive || !c.idleExpiredAt(tx, now) {
		tx.mu.Unlock()
		return false
	}
	dirty, locked := c.fenceExpiredLocked(tx)
	tx.mu.Unlock()
	c.releaseExpired(ctx, id, dirty, locked)
	return true
}

// settleContext is the context an irreversible settle runs under: ctx's
// values (authority, tracing) without its cancellation, since a fenced
// transaction must still release what it holds when the statement that
// met its expiry is canceled.
func settleContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return context.WithoutCancel(ctx)
}

// settleIdleExpiredInShard settles at most one idle-expired transaction of
// the active shard that transaction id is about to join. Begin calls it,
// and IDs are sequential, so the stream of new transactions visits every
// shard in turn: an abandoned transaction that no owner touch or conflict
// meets is settled by later traffic, with no reaper. A shard holding one
// transaction costs one compare; the scan stops at the first victim.
func (c *InteractiveCoordinator) settleIdleExpiredInShard(ctx context.Context, id uint64) {
	if !c.idleExpiryEnabled() {
		return
	}
	shard := &c.activeShards[id&(activeTxnShards-1)]
	now := c.now()
	var (
		victim   *InteractiveTxn
		victimID uint64
	)
	shard.mu.Lock()
	for txnID, entry := range shard.entries {
		if entry.txn != nil && c.idleExpiredAt(entry.txn, now) {
			victim, victimID = entry.txn, txnID
			break
		}
	}
	shard.mu.Unlock()
	if victim != nil {
		c.settleIdleExpired(settleContext(ctx), victim, victimID, now)
	}
}

// idleDeadlineOf returns when the local transaction txnID would
// idle-expire if it stays as it is: its last activity plus the idle
// timeout, or a full idle timeout from now while it has work in flight
// (its window cannot end before that work does). Zero when idle expiry is
// off or txnID is not an active transaction of this coordinator.
func (c *InteractiveCoordinator) idleDeadlineOf(txnID uint64) time.Time {
	if !c.idleExpiryEnabled() || txnID == 0 {
		return time.Time{}
	}
	shard := &c.activeShards[txnID&(activeTxnShards-1)]
	shard.mu.Lock()
	entry := shard.first
	if shard.id != txnID {
		entry = shard.txns[txnID]
	}
	shard.mu.Unlock()
	tx := entry.txn
	if tx == nil {
		return time.Time{}
	}
	if uint32(tx.inFlight.Load())&inFlightCountMask != 0 {
		return c.now().Add(c.cfg.IdleTimeout)
	}
	return tx.startedAt.Add(time.Duration(tx.lastActivityOffsetNS.Load()) + c.cfg.IdleTimeout)
}

// settleIdleExpiredOwner settles the local transaction txnID if it is
// idle-expired, so a conflicting transaction does not wait on an abandoned
// one. A transaction of another gateway is never in this map; recovery
// settles those.
func (c *InteractiveCoordinator) settleIdleExpiredOwner(ctx context.Context, txnID uint64) bool {
	if !c.idleExpiryEnabled() || txnID == 0 {
		return false
	}
	shard := &c.activeShards[txnID&(activeTxnShards-1)]
	shard.mu.Lock()
	entry := shard.first
	if shard.id != txnID {
		entry = shard.txns[txnID]
	}
	if entry.txn == nil {
		shard.mu.Unlock()
		return false
	}
	now := c.now()
	expired := c.idleExpiredAt(entry.txn, now)
	shard.mu.Unlock()
	return expired && c.settleIdleExpired(ctx, entry.txn, txnID, now)
}

// fenceExpiredLocked marks tx expired and unregisters it. tx.mu is held and
// tx is active. It returns the groups whose staged intents and row locks
// releaseExpired must release.
func (c *InteractiveCoordinator) fenceExpiredLocked(tx *InteractiveTxn) (dirtyGroups, lockedGroups []uint64) {
	if tx.ws != nil && tx.writeKeys > 0 {
		for i := range tx.ws.groups {
			if tx.ws.groups[i].activeWrites > 0 {
				dirtyGroups = append(dirtyGroups, tx.ws.groups[i].groupID)
			}
		}
		if len(dirtyGroups) > 1 {
			slices.Sort(dirtyGroups)
		}
	}
	lockedGroups = tx.collectLockedGroupsLocked(nil)
	tx.clearLocalStateLocked()
	tx.state.Store(uint32(txnExpired))
	c.unregisterActive(tx.id)
	return dirtyGroups, lockedGroups
}

// releaseExpired aborts the staged intents and releases the row locks of
// the expired transaction txnID, under the touching caller's ctx (bounded
// like any participant call it makes). A release cut short is safe: row
// locks lapse with their lease, and an intent left by a commit is settled
// by recovery or by the next reader that meets it.
func (c *InteractiveCoordinator) releaseExpired(ctx context.Context, txnID uint64, dirtyGroups, lockedGroups []uint64) {
	if len(dirtyGroups) > 0 {
		_ = c.resolveAllParticipants(ctx, dirtyGroups, txnID, hlc.Timestamp{}, false)
	}
	if len(lockedGroups) > 0 {
		c.releaseAllRowLocks(ctx, lockedGroups, txnID)
	}
	c.cleanupParticipantTxn(txnID)
	c.reapedCount.Add(1)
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

func (c *InteractiveCoordinator) registerActive(txnID uint64, tx *InteractiveTxn, readTS hlc.Timestamp) {
	shard := &c.activeShards[txnID&(activeTxnShards-1)]
	shard.mu.Lock()
	if shard.txns == nil {
		if shard.first.txn == nil || shard.id == txnID {
			shard.id, shard.first = txnID, activeTxnEntry{txn: tx, readTS: readTS}
			shard.mu.Unlock()
			return
		}
		shard.txns = map[uint64]activeTxnEntry{shard.id: shard.first}
		shard.id, shard.first = 0, activeTxnEntry{}
	}
	shard.txns[txnID] = activeTxnEntry{txn: tx, readTS: readTS}
	shard.mu.Unlock()
}

func (c *InteractiveCoordinator) updateActiveReadTS(txnID uint64, readTS hlc.Timestamp) {
	shard := &c.activeShards[txnID&(activeTxnShards-1)]
	shard.mu.Lock()
	if shard.id == txnID {
		shard.first.readTS = readTS
	} else if shard.txns != nil {
		if entry, ok := shard.txns[txnID]; ok {
			entry.readTS = readTS
			shard.txns[txnID] = entry
		}
	}
	shard.mu.Unlock()
}

func (c *InteractiveCoordinator) unregisterActive(txnID uint64) {
	shard := &c.activeShards[txnID&(activeTxnShards-1)]
	shard.mu.Lock()
	if shard.id == txnID {
		shard.first = activeTxnEntry{}
		shard.id = 0
	} else if shard.txns != nil {
		delete(shard.txns, txnID)
	}
	shard.mu.Unlock()
}

func (c *InteractiveCoordinator) startInFlightCommit(txnID uint64) {
	shard := &c.commitShards[txnID&(activeTxnShards-1)]
	shard.mu.Lock()
	if shard.id == 0 {
		shard.id = txnID
		shard.first = inFlightCommitEntry{}
		shard.mu.Unlock()
		return
	}
	if shard.entries == nil {
		shard.entries = make(map[uint64]*inFlightCommitEntry)
	}
	shard.entries[txnID] = &inFlightCommitEntry{}
	shard.mu.Unlock()
}

func (c *InteractiveCoordinator) finishInFlightCommit(txnID uint64) {
	shard := &c.commitShards[txnID&(activeTxnShards-1)]
	shard.mu.Lock()
	var done chan struct{}
	if shard.id == txnID {
		done = shard.first.done
		shard.first = inFlightCommitEntry{}
		shard.id = 0
	} else if shard.entries != nil {
		if entry := shard.entries[txnID]; entry != nil {
			done = entry.done
			delete(shard.entries, txnID)
		}
	}
	shard.mu.Unlock()
	if done != nil {
		close(done)
	}
}

func (c *InteractiveCoordinator) isInFlightCommit(txnID uint64) bool {
	shard := &c.commitShards[txnID&(activeTxnShards-1)]
	shard.mu.Lock()
	present := shard.id == txnID || (shard.entries != nil && shard.entries[txnID] != nil)
	shard.mu.Unlock()
	return present
}

func (c *InteractiveCoordinator) waitForInFlightCommit(ctx context.Context, conflictTxnID uint64, maxWait time.Duration) bool {
	if maxWait <= 0 || conflictTxnID == 0 {
		return false
	}
	shard := &c.commitShards[conflictTxnID&(activeTxnShards-1)]
	shard.mu.Lock()
	var done chan struct{}
	if shard.id == conflictTxnID {
		if shard.first.done == nil {
			shard.first.done = make(chan struct{})
		}
		done = shard.first.done
	} else if shard.entries != nil {
		if entry := shard.entries[conflictTxnID]; entry != nil {
			if entry.done == nil {
				entry.done = make(chan struct{})
			}
			done = entry.done
		}
	}
	shard.mu.Unlock()
	if done == nil {
		return false
	}
	timer := time.NewTimer(maxWait)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	case <-timer.C:
		return false
	}
}

// ActiveTxnCount returns the number of currently open interactive
// transactions. An idle-expired transaction is not counted: it can never
// operate again, and the next touch settles it.
func (c *InteractiveCoordinator) ActiveTxnCount() int {
	n := 0
	expiry := c.idleExpiryEnabled()
	var now time.Time
	for i := range c.activeShards {
		shard := &c.activeShards[i]
		shard.mu.Lock()
		if !expiry {
			n += len(shard.txns)
			if shard.first.txn != nil {
				n++
			}
			shard.mu.Unlock()
			continue
		}
		for _, entry := range shard.entries {
			if entry.txn != nil {
				if now.IsZero() {
					now = c.now()
				}
				if c.idleExpiredAt(entry.txn, now) {
					continue
				}
			}
			n++
		}
		shard.mu.Unlock()
	}
	return n
}

// BegunTxnCount returns the total number of interactive transactions started
// through this coordinator (monotonically increasing).
func (c *InteractiveCoordinator) BegunTxnCount() uint64 {
	if c == nil {
		return 0
	}
	return c.nextTxnID.Load()
}

// ReapedCount returns the total number of interactive transactions settled
// after their idle timeout (monotonically increasing).
func (c *InteractiveCoordinator) ReapedCount() uint64 {
	if c == nil {
		return 0
	}
	return c.reapedCount.Load()
}

// IdleTimeout returns the configured interactive transaction idle timeout (0 if disabled).
func (c *InteractiveCoordinator) IdleTimeout() time.Duration {
	if c == nil {
		return 0
	}
	return c.cfg.IdleTimeout
}

func (c *InteractiveCoordinator) cleanupParticipantTxn(txnID uint64) {
	if c == nil || txnID == 0 {
		return
	}
	if cleaner, ok := c.cfg.Participants.(ParticipantTxnCleaner); ok {
		cleaner.CleanupTxn(txnID)
	}
}

// SafeGCTimestamp computes the highest HLC timestamp that is safe for MVCC
// version garbage collection: no newer than the closed timestamp
// (now - maxOffset - retentionWindow) and bounded at or below the minimum
// ReadTS of all currently active transactions. It settles, inline and
// under ctx's values (its cancellation is ignored, since a fence is
// irreversible), every idle-expired transaction it meets, so an abandoned
// transaction never pins the horizon.
// Returns an empty Timestamp when no safe horizon can be established yet.
func (c *InteractiveCoordinator) SafeGCTimestamp(ctx context.Context, retentionWindow time.Duration) hlc.Timestamp {
	return c.gcHorizon(ctx, retentionWindow, true)
}

// GCHorizon is SafeGCTimestamp without settling: an idle-expired
// transaction pins the horizon until its owner, a conflicting transaction
// or a later Begin settles it. It takes only the coordinator's own short
// shard locks and calls nothing else, so a participant store may call it
// while holding its own locks, from its write path.
func (c *InteractiveCoordinator) GCHorizon(retentionWindow time.Duration) hlc.Timestamp {
	return c.gcHorizon(nil, retentionWindow, false)
}

func (c *InteractiveCoordinator) gcHorizon(ctx context.Context, retentionWindow time.Duration, settle bool) hlc.Timestamp {
	if c == nil || c.cfg.Clock == nil {
		return hlc.Timestamp{}
	}
	if retentionWindow < 0 {
		retentionWindow = 0
	}
	now := c.cfg.Clock.Now()
	maxOff := int64(c.cfg.Clock.MaxOffset())
	if maxOff < 0 {
		maxOff = 0
	}
	horizon := now.WallTime > maxOff && now.WallTime-maxOff > int64(retentionWindow)
	var safe hlc.Timestamp
	if horizon {
		safe = hlc.Timestamp{WallTime: now.WallTime - maxOff - int64(retentionWindow), Logical: 0}
	}
	pin := func(readTS hlc.Timestamp) {
		if readTS.IsEmpty() {
			horizon = false
		} else if readTS.Less(safe) {
			safe = readTS
		}
	}

	// An idle-expired transaction must not pin the horizon. It is settled
	// here, inline, and excluded only once settled: GC is irreversible, so a
	// transaction this call cannot fence keeps pinning. Settling runs even
	// when no horizon can be established.
	expiry := settle && c.idleExpiryEnabled()
	var wall time.Time
	if expiry {
		wall = c.now()
	}
	for i := range c.activeShards {
		shard := &c.activeShards[i]
		settling := expiry
		for {
			var (
				victim   *InteractiveTxn
				victimID uint64
				victimTS hlc.Timestamp
			)
			shard.mu.Lock()
			for id, entry := range shard.entries {
				if settling && victim == nil && entry.txn != nil && c.idleExpiredAt(entry.txn, wall) {
					victim, victimID, victimTS = entry.txn, id, entry.readTS
					continue
				}
				pin(entry.readTS)
			}
			shard.mu.Unlock()
			if victim == nil {
				break
			}
			if c.settleIdleExpired(settleContext(ctx), victim, victimID, wall) {
				// Rescan: the settle removed one entry, so this terminates.
				continue
			}
			// Not fenced: it pins like any active transaction, and the
			// scan above already folded every other entry of this shard.
			pin(victimTS)
			break
		}
		if !horizon && !expiry {
			return hlc.Timestamp{}
		}
	}
	if !horizon {
		return hlc.Timestamp{}
	}
	return safe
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

// Recover scans all unresolved durable coordinator decisions left behind by a
// previous process incarnation and resolves their participant intents:
//   - PENDING (in-doubt): transitions to ABORTED and aborts intents on all participants.
//   - COMMITTED: rolls forward intents on all participants at CommitTS.
//   - ABORTED: rolls back intents on all participants.
//
// When the DecisionStore implements DecisionResolutionStore, successfully
// resolved transactions are durably marked resolved so subsequent restarts
// do not re-drive them.
func (c *InteractiveCoordinator) Recover(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var (
		decisions []DecisionRecord
		err       error
	)
	resStore, hasResStore := c.cfg.Decisions.(DecisionResolutionStore)
	if hasResStore {
		decisions, err = resStore.ListUnresolvedDecisions(ctx)
	} else if enum, ok := c.cfg.Decisions.(DecisionEnumerator); ok {
		decisions, err = enum.ListDecisions(ctx)
	} else {
		return nil
	}
	if err != nil {
		return err
	}
	slices.SortFunc(decisions, func(a, b DecisionRecord) int {
		switch {
		case a.TxnID < b.TxnID:
			return -1
		case a.TxnID > b.TxnID:
			return 1
		default:
			return 0
		}
	})
	var recoverErr error
	for _, rec := range decisions {
		c.advanceNextTxnID(rec.TxnID)
		if _, err := c.RecoverTransaction(ctx, rec.TxnID); err != nil {
			recoverErr = errors.Join(recoverErr, err)
			continue
		}
		if hasResStore {
			if err := resStore.MarkDecisionResolved(ctx, rec.TxnID); err != nil {
				recoverErr = errors.Join(recoverErr, err)
			}
		}
	}
	return recoverErr
}

// ResolveIntent resolves all write intents for txnID on groupID either forward
// (commit=true) or backward (commit=false).
func (c *InteractiveCoordinator) ResolveIntent(ctx context.Context, groupID uint64, txnID uint64, commitTS hlc.Timestamp, commit bool) error {
	return c.cfg.Participants.ResolveIntent(ctx, groupID, txnID, commitTS, commit)
}

// RecoverTransaction performs dead-coordinator recovery for txnID:
//   - If PENDING: atomically transitions PENDING -> ABORTED in DecisionStore, then
//     aborts intents on all participants (or rolls forward if a concurrent commit won).
//   - If COMMITTED: rolls forward intents on all participants at CommitTS.
//   - If ABORTED: rolls back intents on all participants.
//   - If not found: returns TxnDecisionUnknown, nil.
func (c *InteractiveCoordinator) RecoverTransaction(ctx context.Context, txnID uint64) (TxnDecisionStatus, error) {
	return c.recoverTransaction(ctx, txnID, nil)
}

// An observed intent can live outside the recorded participant list after
// routing changes. Release it using the winning decision before marking
// the record resolved, even when a commit races an attempted abort.
type observedIntent struct {
	group uint64
	ts    hlc.Timestamp
}

func (c *InteractiveCoordinator) recoverTransaction(ctx context.Context, txnID uint64, observed *observedIntent) (TxnDecisionStatus, error) {
	if err := ctx.Err(); err != nil {
		return TxnDecisionUnknown, err
	}
	rec, found, err := c.cfg.Decisions.GetDecision(ctx, txnID)
	if err != nil {
		return TxnDecisionUnknown, err
	}
	if !found {
		return TxnDecisionUnknown, nil
	}

	if rec.Status == TxnDecisionPending {
		abortRec := DecisionRecord{
			TxnID:        rec.TxnID,
			Status:       TxnDecisionAborted,
			CommitTS:     rec.CommitTS,
			Participants: rec.Participants,
		}
		if putErr := c.cfg.Decisions.PutDecision(ctx, abortRec); putErr != nil {
			if !errors.Is(putErr, ErrDecisionConflict) {
				return TxnDecisionUnknown, putErr
			}
			// Another coordinator or recovery won the race; re-read authoritative state.
			rec, found, err = c.cfg.Decisions.GetDecision(ctx, txnID)
			if err != nil {
				return TxnDecisionUnknown, err
			}
			if !found {
				return TxnDecisionUnknown, nil
			}
		} else {
			rec.Status = TxnDecisionAborted
		}
	}

	if err := c.resolveDecision(ctx, rec, observed); err != nil {
		return rec.Status, err
	}
	if rec.Status == TxnDecisionCommitted && !rec.CommitTS.IsEmpty() {
		c.cfg.Clock.Absorb(rec.CommitTS)
	}
	return rec.Status, nil
}

func (c *InteractiveCoordinator) resolveDecision(ctx context.Context, rec DecisionRecord, observed *observedIntent) error {
	if rec.Status != TxnDecisionCommitted && rec.Status != TxnDecisionAborted {
		return ErrCommitOutcomeUnknown
	}
	commit := rec.Status == TxnDecisionCommitted
	ts := c.releaseTimestamp(rec)
	if err := c.resolveAllParticipants(ctx, rec.Participants, rec.TxnID, ts, commit); err != nil {
		return err
	}
	if observed != nil && !slices.Contains(rec.Participants, observed.group) {
		if rec.CommitTS.IsEmpty() {
			ts = observed.ts
		}
		if err := c.cfg.Participants.ResolveIntent(ctx, observed.group, rec.TxnID, ts, commit); err != nil {
			return err
		}
	}
	c.markDecisionResolvedBestEffort(ctx, rec.TxnID)
	return nil
}

// A pre-upgrade RF3 commit used an unstamped release. Replay the exact
// command even when the journal's provisional clock predates the vote.
func (c *InteractiveCoordinator) releaseTimestamp(rec DecisionRecord) hlc.Timestamp {
	if !rec.SharedClock && rec.Status == TxnDecisionCommitted {
		if _, replicated := c.cfg.Participants.(preparedClock); replicated {
			return hlc.Timestamp{}
		}
	}
	return rec.CommitTS
}

func (c *InteractiveCoordinator) isPendingDecisionExpired(rec DecisionRecord) bool {
	if rec.Status != TxnDecisionPending || c.cfg.PendingTxnTTL <= 0 || rec.CommitTS.IsEmpty() {
		return false
	}
	now := c.cfg.Clock.PeekNow()
	if now.WallTime <= rec.CommitTS.WallTime {
		return false
	}
	return uint64(now.WallTime)-uint64(rec.CommitTS.WallTime) >= uint64(c.cfg.PendingTxnTTL)
}

// ReapExpiredDecisions scans unresolved coordinator decisions and:
//   - deterministically aborts PENDING decisions older than PendingTxnTTL and
//     cleans up all participant intents;
//   - finishes resolving leftover COMMITTED or ABORTED decisions whose intents
//     were stranded by a crash or transient Phase 3 failure.
func (c *InteractiveCoordinator) ReapExpiredDecisions(ctx context.Context) (ReapReport, error) {
	if err := ctx.Err(); err != nil {
		return ReapReport{}, err
	}
	var (
		decisions []DecisionRecord
		err       error
	)
	if resStore, ok := c.cfg.Decisions.(DecisionResolutionStore); ok {
		decisions, err = resStore.ListUnresolvedDecisions(ctx)
	} else if enum, ok := c.cfg.Decisions.(DecisionEnumerator); ok {
		decisions, err = enum.ListDecisions(ctx)
	} else {
		return ReapReport{}, nil
	}
	if err != nil {
		return ReapReport{}, err
	}
	var (
		report  ReapReport
		reapErr error
	)
	for _, rec := range decisions {
		if err := ctx.Err(); err != nil {
			return report, errors.Join(reapErr, err)
		}
		report.Scanned++
		switch rec.Status {
		case TxnDecisionPending:
			if !c.isPendingDecisionExpired(rec) {
				continue
			}
			status, rerr := c.RecoverTransaction(ctx, rec.TxnID)
			if rerr != nil {
				reapErr = errors.Join(reapErr, rerr)
				continue
			}
			if status == TxnDecisionCommitted {
				report.RolledForward++
			} else if status == TxnDecisionAborted {
				report.ExpiredPendingAborted++
			}
		case TxnDecisionCommitted, TxnDecisionAborted:
			// Let a live local Phase 3 finish naturally without racing it.
			if c.isInFlightCommit(rec.TxnID) {
				continue
			}
			status, rerr := c.RecoverTransaction(ctx, rec.TxnID)
			if rerr != nil {
				reapErr = errors.Join(reapErr, rerr)
				continue
			}
			if status == TxnDecisionCommitted {
				report.RolledForward++
			} else if status == TxnDecisionAborted {
				report.RolledBack++
			}
		}
	}
	return report, reapErr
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

func (c *InteractiveCoordinator) resolveAllParticipants(ctx context.Context, groups []uint64, txnID uint64, commitTS hlc.Timestamp, commit bool) error {
	if len(groups) == 0 {
		return nil
	}
	if len(groups) == 1 {
		return c.cfg.Participants.ResolveIntent(ctx, groups[0], txnID, commitTS, commit)
	}
	var w participantWindow
	var first error
	// Once a decision is durable, try every participant, even after errors.
	for i, group := range groups {
		err := w.enqueue(participantTask{ctx: ctx, participants: c.cfg.Participants, group: group, id: txnID, ts: commitTS, commit: commit}, i+1 == len(groups))
		first = participantError(first, err)
	}
	return first
}

// The low half of InteractiveTxn.inFlight: a count of calls and statements
// in flight, and the flag an entry sets when it ends an idle stretch that
// already spent the idle timeout.
const (
	inFlightCountMask   = 1<<31 - 1
	inFlightIdleExpired = 1 << 31
)

type txnLifecycleState uint8

const (
	txnActive txnLifecycleState = iota
	txnCommitting
	txnCommitted
	txnAborted
	txnExpired
)

type InteractiveTxn struct {
	mu                   sync.Mutex
	coord                *InteractiveCoordinator
	id                   uint64
	isolation            IsolationLevel
	readOnly             bool
	maxWriteKeys         int64
	maxWriteBytes        int64
	readCut              hlc.ReadCut
	state                atomic.Uint32 // stores txnLifecycleState; mutations occur under mu
	maxConflictTS        hlc.Timestamp
	startedAt            time.Time
	lastActivityOffsetNS atomic.Int64
	// lockLeaseUntil is when the shortest row-lock lease this transaction
	// holds ends, in Unix nanoseconds of the coordinator clock, taken
	// before the request that granted it, or 0 when it holds none. See
	// RenewRowLocksIfDue.
	lockLeaseUntil atomic.Int64
	// inFlight packs the transaction generation (high 32 bits, from the
	// ID) with the number of operations and statements in progress (low 31
	// bits) and inFlightIdleExpired. The idle timeout measures only time
	// with none in flight, and a stale exit from an earlier use of this
	// recycled object is ignored.
	inFlight atomic.Uint64

	ws *txnWorkspace

	writeKeys  int
	readKeys   int
	lockKeys   int
	writeBytes int64
}

// Completed reports whether no further transaction activity is possible.
func (t *InteractiveTxn) Completed() bool {
	switch txnLifecycleState(t.state.Load()) {
	case txnCommitted, txnAborted, txnExpired:
		return true
	default:
		return false
	}
}

// DetachCompleted drops the coordinator reference before an exclusively
// owned transaction goes into a reuse pool. A canceled Commit may leave the
// transaction active. Never publish that storage back to another caller.
// As with BeginInto, the mutex must survive callers that are settling it.
func (t *InteractiveTxn) DetachCompleted() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.Completed() {
		return false
	}
	t.coord = nil
	return true
}

// Expired reports whether the transaction expired after it stayed idle for
// IdleTimeout. It is the owner's touch: a transaction whose idle window is
// spent is settled here, inline, so the owner's next statement sees the
// expiry before doing anything. While the window is open it costs one
// atomic load, or a clock read and a compare when nothing is in flight.
func (t *InteractiveTxn) Expired(ctx context.Context) bool {
	if t == nil {
		return false
	}
	switch txnLifecycleState(t.state.Load()) {
	case txnExpired:
		return true
	case txnActive:
	default:
		return false
	}
	if !t.idleExpiredOwner() {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if txnLifecycleState(t.state.Load()) == txnActive && t.idleExpiredLocked() {
		dirty, locked := t.coord.fenceExpiredLocked(t)
		t.coord.releaseExpired(settleContext(ctx), t.id, dirty, locked)
	}
	return txnLifecycleState(t.state.Load()) == txnExpired
}

func (t *InteractiveTxn) checkActiveLocked(ctx context.Context) error {
	switch txnLifecycleState(t.state.Load()) {
	case txnActive:
		if t.idleExpiredLocked() {
			// The owner met its own expiry: settle it inline. t.mu is
			// held, so no other caller can fence it meanwhile.
			dirty, locked := t.coord.fenceExpiredLocked(t)
			t.coord.releaseExpired(settleContext(ctx), t.id, dirty, locked)
			return ErrTransactionExpired
		}
		// A workspace whose scratch file failed is rollback-only.
		return t.ws.spillErr()
	case txnExpired:
		return ErrTransactionExpired
	default:
		return ErrTxnClosed
	}
}

// idleExpiredLocked reports whether the owner, holding t.mu, finds its
// transaction idle-expired. Inside a call or statement this is the flag set
// when that work entered after a spent idle window, an atomic load. Outside
// one, it is a clock read and a compare.
func (t *InteractiveTxn) idleExpiredLocked() bool { return t.idleExpiredOwner() }

// idleExpiredOwner is idleExpiredLocked for the owner of an active
// transaction, which may call it without t.mu: only the owner begins or
// recycles the transaction, so its fields are stable for it.
func (t *InteractiveTxn) idleExpiredOwner() bool {
	c := t.coord
	if !c.idleExpiryEnabled() {
		return false
	}
	v := uint32(t.inFlight.Load())
	if v&inFlightIdleExpired != 0 {
		return true
	}
	if v&inFlightCountMask != 0 {
		return false
	}
	idle := c.now().Sub(t.startedAt) - time.Duration(t.lastActivityOffsetNS.Load())
	return idle >= c.cfg.IdleTimeout
}

func (t *InteractiveTxn) touchActivityLocked() {
	off := int64(t.coord.now().Sub(t.startedAt))
	if off <= 0 {
		return
	}
	for {
		cur := t.lastActivityOffsetNS.Load()
		if off <= cur {
			return
		}
		if t.lastActivityOffsetNS.CompareAndSwap(cur, off) {
			return
		}
	}
}

// EnterStatement marks a statement in progress on the transaction and
// returns the token for the matching ExitStatement. Until then the idle
// timeout cannot expire the transaction, so a statement that spends hours
// between transaction calls (an external sort, a long computation) is never
// cut off. Calls nest.
func (t *InteractiveTxn) EnterStatement() uint32 {
	if t == nil {
		return 0
	}
	return t.enterInFlight()
}

// ExitStatement ends a statement begun with EnterStatement and restarts
// the idle window. A token from an earlier transaction on this object is
// ignored.
func (t *InteractiveTxn) ExitStatement(token uint32) {
	if t != nil {
		t.exitInFlight(token)
	}
}

// enterOp marks an operation that may block outside t.mu (a remote read,
// scan or lock) as in flight; exitOp ends it and restarts the idle window.
func (t *InteractiveTxn) enterOp() uint32 { return t.enterInFlight() }

func (t *InteractiveTxn) exitOp(token uint32) { t.exitInFlight(token) }

// exitMaintenance ends a call that keeps the transaction's resources alive
// (lease renewal) without being progress, so it does not restart the idle
// window.
func (t *InteractiveTxn) exitMaintenance(token uint32) {
	for {
		cur := t.inFlight.Load()
		if uint32(cur>>32) != token || uint32(cur)&inFlightCountMask == 0 {
			return
		}
		if t.inFlight.CompareAndSwap(cur, cur-1) {
			return
		}
	}
}

// enterInFlight counts one call or statement in flight. The call that ends
// an idle stretch (count 0 to 1) checks whether the stretch spent the idle
// timeout, with one clock read; if it did, the transaction already expired
// and the flag makes the owner's next check settle it instead of reviving
// it. Nested entries cost one atomic add.
func (t *InteractiveTxn) enterInFlight() uint32 {
	v := t.inFlight.Add(1)
	token := uint32(v >> 32)
	if uint32(v)&inFlightCountMask != 1 {
		return token
	}
	c := t.coord
	if !c.idleExpiryEnabled() {
		return token
	}
	idle := c.now().Sub(t.startedAt) - time.Duration(t.lastActivityOffsetNS.Load())
	if idle < c.cfg.IdleTimeout {
		return token
	}
	for {
		cur := t.inFlight.Load()
		if uint32(cur>>32) != token || uint32(cur)&inFlightIdleExpired != 0 {
			return token
		}
		if t.inFlight.CompareAndSwap(cur, cur|inFlightIdleExpired) {
			return token
		}
	}
}

func (t *InteractiveTxn) exitInFlight(token uint32) {
	for {
		cur := t.inFlight.Load()
		if uint32(cur>>32) != token || uint32(cur)&inFlightCountMask == 0 {
			return
		}
		off := int64(t.coord.now().Sub(t.startedAt))
		for {
			last := t.lastActivityOffsetNS.Load()
			if off <= last || t.lastActivityOffsetNS.CompareAndSwap(last, off) {
				break
			}
		}
		if t.inFlight.CompareAndSwap(cur, cur-1) {
			return
		}
	}
}

func (t *InteractiveTxn) tryLockForSettle() bool {
	for range 8 {
		if txnLifecycleState(t.state.Load()) != txnActive {
			return false
		}
		if t.mu.TryLock() {
			return true
		}
		runtime.Gosched()
	}
	return false
}

// StartedAt returns the timestamp at which this transaction began.
func (t *InteractiveTxn) StartedAt() time.Time {
	return t.startedAt
}

// LastActivityAt returns the timestamp of the most recent recorded activity on
// this transaction.
func (t *InteractiveTxn) LastActivityAt() time.Time {
	return t.startedAt.Add(time.Duration(t.lastActivityOffsetNS.Load()))
}

func (t *InteractiveTxn) ensureWorkspaceLocked() *txnWorkspace {
	if t.ws == nil {
		t.ws = txnWorkspacePool.Get().(*txnWorkspace)
		t.ws.scratchDir = t.coord.cfg.ScratchDir
	}
	return t.ws
}

// ID returns the unique transaction identifier.
func (t *InteractiveTxn) ID() uint64 {
	return t.id
}

// ReadCut returns the transaction's current global MVCC ReadCut.
func (t *InteractiveTxn) ReadCut() hlc.ReadCut {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.readCut
}

// Isolation returns the transaction's configured isolation level.
func (t *InteractiveTxn) Isolation() IsolationLevel {
	return t.isolation
}

// IsClean reports whether the transaction is active and has neither staged
// writes, recorded reads, nor active row locks.
// SetWriteLimits replaces the transaction's operator write limits (see
// BeginOptions.MaxWriteKeys) for its later writes: a SET or SET LOCAL inside
// an open transaction takes effect at once, as in PostgreSQL.
func (t *InteractiveTxn) SetWriteLimits(keys, bytes int64) {
	t.mu.Lock()
	t.maxWriteKeys, t.maxWriteBytes = keys, bytes
	t.mu.Unlock()
}

func (t *InteractiveTxn) IsClean() bool {
	t.mu.Lock()
	clean := txnLifecycleState(t.state.Load()) == txnActive && t.writeKeys == 0 && t.readKeys == 0 && t.lockKeys == 0
	t.mu.Unlock()
	return clean
}

func (t *InteractiveTxn) hasGroupLocked(groupID uint64) bool {
	if t.ws == nil {
		return false
	}
	idx := t.ws.findGroup(groupID)
	if idx < 0 {
		return false
	}
	g := &t.ws.groups[idx]
	return g.activeWrites > 0 || g.reads.Len() > 0 || g.spans.Len() > 0
}

func (t *InteractiveTxn) groupCountLocked() int {
	if t.ws == nil {
		return 0
	}
	n := 0
	for i := range t.ws.groups {
		if t.ws.groups[i].activeWrites > 0 || t.ws.groups[i].reads.Len() > 0 || t.ws.groups[i].spans.Len() > 0 {
			n++
		}
	}
	return n
}

// writes and read set. Duplicate names shadow earlier savepoints per SQL semantics.
func (t *InteractiveTxn) Savepoint(ctx context.Context, name string) error {
	if name == "" {
		return ErrInvalidSavepoint
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.checkActiveLocked(ctx); err != nil {
		return err
	}
	t.touchActivityLocked()
	ws := t.ensureWorkspaceLocked()
	ws.savepoints = append(ws.savepoints, savepointEntry{
		name:        name,
		writeLogLen: ws.writeLog.Len(),
		readLogLen:  ws.readLog.Len(),
		lockLogLen:  len(ws.lockLog),
		checks:      len(ws.checks),
	})
	return nil
}

// AddCommitCheck registers check, which runs at every isolation level.

// while any nested savepoints created after it are discarded.
func (t *InteractiveTxn) RollbackTo(ctx context.Context, name string) error {
	if name == "" {
		return ErrInvalidSavepoint
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.checkActiveLocked(ctx); err != nil {
		return err
	}
	t.touchActivityLocked()
	if t.ws == nil {
		return ErrSavepointNotFound
	}
	ws := t.ws
	idx := -1
	for i := len(ws.savepoints) - 1; i >= 0; i-- {
		if ws.savepoints[i].name == name {
			idx = i
			break
		}
	}
	if idx < 0 {
		return ErrSavepointNotFound
	}
	sp := ws.savepoints[idx]
	clear(ws.checks[sp.checks:])
	ws.checks = ws.checks[:sp.checks]

	// Undo staged writes back to sp.writeLogLen.
	var undoErr error
	for i := ws.writeLog.Len() - 1; i >= sp.writeLogLen; i-- {
		entry := ws.writeLog.At(i)
		g := &ws.groups[entry.groupIdx]
		cur := g.writes.At(entry.writeIdx)
		if entry.existed {
			undoErr = errors.Join(undoErr, g.writes.Set(entry.writeIdx, entry.prev))
			t.writeBytes += entry.prev.byteSize() - cur.byteSize()
		} else {
			if g.writeMap.active() {
				undoErr = errors.Join(undoErr, g.writeMap.remove(ws.slice(cur.key), entry.writeIdx))
			}
			cur.active = false
			undoErr = errors.Join(undoErr, g.writes.Set(entry.writeIdx, cur))
			if entry.writeIdx == g.writes.Len()-1 {
				g.writes.Truncate(entry.writeIdx)
			}
			g.activeWrites--
			t.writeKeys--
			t.writeBytes -= cur.byteSize()
		}
	}
	if ws.writeLog.Len() > sp.writeLogLen {
		ws.logCuts = append(ws.logCuts, ws.logBase+sp.writeLogLen)
	}
	ws.writeLog.Truncate(sp.writeLogLen)

	// Undo tracked reads back to sp.readLogLen.
	for i := ws.readLog.Len() - 1; i >= sp.readLogLen; i-- {
		entry := ws.readLog.At(i)
		g := &ws.groups[entry.groupIdx]
		if n := g.reads.Len(); n > 0 {
			last := g.reads.At(n - 1)
			if g.readMap.active() {
				undoErr = errors.Join(undoErr, g.readMap.remove(ws.slice(last), n-1))
			}
			g.reads.Truncate(n - 1)
			t.readKeys--
		}
	}
	ws.readLog.Truncate(sp.readLogLen)
	if undoErr != nil {
		return undoErr
	}

	// Undo row locks acquired after sp.lockLogLen.
	releaseBatches := t.undoLocksToLocked(sp.lockLogLen)
	txnID := t.id

	// Keep sp itself active; discard nested savepoints after idx.
	clear(ws.savepoints[idx+1:])
	ws.savepoints = ws.savepoints[:idx+1]

	if len(releaseBatches) > 0 {
		if locker, ok := t.coord.cfg.Participants.(ParticipantRowLocker); ok {
			t.mu.Unlock()
			for _, batch := range releaseBatches {
				_ = locker.ReleaseRowLocks(settleContext(ctx), batch.groupID, txnID, batch.keys)
			}
			t.mu.Lock()
		}
	}
	return nil
}

// ReleaseSavepoint destroys the most recent savepoint with the given name and
// any nested savepoints created after it without rolling back their changes.
func (t *InteractiveTxn) ReleaseSavepoint(ctx context.Context, name string) error {
	if name == "" {
		return ErrInvalidSavepoint
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.checkActiveLocked(ctx); err != nil {
		return err
	}
	t.touchActivityLocked()
	if t.ws == nil {
		return ErrSavepointNotFound
	}
	ws := t.ws
	idx := -1
	for i := len(ws.savepoints) - 1; i >= 0; i-- {
		if ws.savepoints[i].name == name {
			idx = i
			break
		}
	}
	if idx < 0 {
		return ErrSavepointNotFound
	}
	clear(ws.savepoints[idx:])
	ws.savepoints = ws.savepoints[:idx]
	if idx == 0 {
		ws.logBase += ws.writeLog.Len()
		ws.writeLog.Truncate(0)
		ws.readLog.Truncate(0)
	}
	return nil
}

// Rollback aborts the active transaction and discards all staged state.
// Rolling back an already-aborted transaction is idempotent.
func (t *InteractiveTxn) Rollback(ctx context.Context) error {
	t.mu.Lock()

	switch txnLifecycleState(t.state.Load()) {
	case txnAborted, txnExpired:
		t.mu.Unlock()
		return nil
	case txnCommitted, txnCommitting:
		t.mu.Unlock()
		return ErrTxnClosed
	default:
		lockedGroups := t.collectLockedGroupsLocked(nil)
		txnID := t.id
		t.clearLocalStateLocked()
		t.state.Store(uint32(txnAborted))
		t.coord.unregisterActive(txnID)
		t.mu.Unlock()
		if len(lockedGroups) > 0 {
			t.coord.releaseAllRowLocks(ctx, lockedGroups, txnID)
		}
		t.coord.cleanupParticipantTxn(txnID)
		return nil
	}
}

func (t *InteractiveTxn) clearLocalStateLocked() {
	if t.ws != nil {
		t.ws.reset()
		txnWorkspacePool.Put(t.ws)
		t.ws = nil
	}
	t.writeKeys = 0
	t.readKeys = 0
	t.lockKeys = 0
	t.lockLeaseUntil.Store(0)
	t.writeBytes = 0
}

// Commit atomically commits the interactive distributed transaction across all
