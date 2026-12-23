package distributedtxn

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/settings"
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
	if shard.entries != nil {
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
	present := shard.entries != nil && shard.entries[txnID] != nil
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
	if shard.entries != nil {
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

type stagedWrite struct {
	op     WriteOp
	active bool
	// timed says the row's hlc.StatementTimes follow value in its arena. The
	// span covers the row alone, so readers of value never see them.
	timed bool
	key   arenaSpan
	value arenaSpan
	// seq is the write-log position that staged this version. The log entry
	// there holds the version it replaced, so a scan fenced at log position
	// f finds the version it must see by following prev while seq >= f.
	seq int
}

func (w stagedWrite) byteSize() int64 {
	if w.op == WriteOpDelete {
		return int64(w.key.length)
	}
	size := int64(w.key.length) + int64(w.value.length)
	if w.timed {
		size += hlc.StatementTimesBytes
	}
	return size
}

// statementTimes borrows w's times from the workspace.
func (ws *txnWorkspace) statementTimes(w stagedWrite) *hlc.StatementTimes {
	if !w.timed {
		return nil
	}
	span := w.value
	span.length += hlc.StatementTimesBytes
	return (*hlc.StatementTimes)(ws.slice(span)[w.value.length:])
}

type writeLogEntry struct {
	groupIdx int
	writeIdx int
	existed  bool
	prev     stagedWrite
}

type readLogEntry struct {
	groupIdx int
}

type savepointEntry struct {
	name        string
	writeLogLen int
	readLogLen  int
	lockLogLen  int
	checks      int
}

const txnGroupLinearThreshold = 16

type txnGroupState struct {
	fenceIndex   int // one-based offset into txnWorkspace.fences
	groupID      uint64
	writes       spillVec[stagedWrite]
	activeWrites int
	writeMap     keyIndex
	reads        spillVec[arenaSpan]
	readMap      keyIndex
	// spans holds the merged scanned ranges; spanTail is the span the last
	// page extended, so a scan's next page merges without a search.
	spans       spillVec[readSpanRec]
	spanTail    int
	locks       []stagedRowLock
	activeLocks int
	lockMap     map[string]int
}

func (g *txnGroupState) reset() {
	g.groupID = 0
	g.fenceIndex = 0
	g.writes.reset(512)
	g.activeWrites = 0
	g.writeMap.reset()
	g.reads.reset(256)
	g.readMap.reset()
	g.spans.reset(16)
	g.spanTail = 0
	g.locks = g.locks[:0]
	g.activeLocks = 0
	if g.lockMap != nil {
		clear(g.lockMap)
		g.lockMap = nil
	}
}

// CommitCheck is a condition a transaction verifies at commit, after every one
// of its writes is staged. A transaction it conflicts with must stage its own
// writes before it reads this one's, so that at least one of the two sees the
// other. staged reports whether txn writes key in group. A
// SerializationFailureError that names a conflicting transaction is settled
// like a read conflict and the check runs again; a check that cannot decide
// must return an error.
type CommitCheck func(ctx context.Context, txn uint64, staged func(group uint64, key []byte) bool) error

type txnWorkspace struct {
	checks     []CommitCheck
	fences     []ScanFence
	wide       *wideDirectory
	prefix     *writePrefix
	spareSpill *wsSpill
	arena      []byte
	groups     []txnGroupState
	groupIndex map[uint64]int
	writeLog   spillVec[writeLogEntry]
	readLog    spillVec[readLogEntry]
	lockLog    []lockLogEntry
	savepoints []savepointEntry
	// logBase counts write-log entries dropped when the outermost savepoint
	// was released, so logBase+i is entry i's position for the whole
	// transaction. Staged versions and scan fences use these positions.
	logBase int
	// logCuts lists, in order, the positions rollbacks cut the log back to.
	// A scan compares the cuts made since it last looked against its fence,
	// which a cut followed by new writes would otherwise reuse.
	logCuts         []int
	intentsBuf      []WriteIntent
	readKeysBuf     [][]byte
	participantsBuf []uint64
	// sp holds whatever outgrew the heap; scratchDir is where it lives.
	sp         *wsSpill
	scratchDir string
	// timed joins a row and its times for one arena append.
	timed []byte
}

func (ws *txnWorkspace) reset() {
	ws.closeSpill()
	clear(ws.checks)
	ws.checks = ws.checks[:0]
	if cap(ws.fences) > 64 {
		ws.fences = nil
	} else {
		ws.fences = ws.fences[:0]
	}
	if ws.prefix != nil {
		ws.releaseWritePrefix()
	}
	if cap(ws.arena) > 256<<10 {
		ws.arena = nil
	} else {
		ws.arena = ws.arena[:0]
	}
	for i := range ws.groups {
		ws.groups[i].reset()
	}
	if ws.wide != nil {
		ws.releaseDirectory()
	}
	// Retain a modest fanout only when each group has little scratch.
	// A wide transaction must not pin hundreds of full key indexes.
	if cap(ws.groups) > 384 {
		ws.groupIndex = nil
		ws.groups = nil
	} else {
		if len(ws.groups) > 32 {
			for i := range ws.groups {
				g := &ws.groups[i]
				if cap(g.writes.heap) > 1 || cap(g.reads.heap) > 1 || cap(g.locks) > 1 || cap(g.writeMap.slots) > 0 || cap(g.readMap.slots) > 0 {
					*g = txnGroupState{}
				}
			}
		}
		clear(ws.groupIndex)
		ws.groups = ws.groups[:0]
	}
	if cap(ws.timed) > 64<<10 {
		ws.timed = nil
	}
	ws.writeLog.reset(512)
	ws.readLog.reset(256)
	if cap(ws.lockLog) > 256 {
		ws.lockLog = nil
	} else {
		ws.lockLog = ws.lockLog[:0]
	}
	ws.logBase = 0
	if cap(ws.logCuts) > 32 {
		ws.logCuts = nil
	} else {
		ws.logCuts = ws.logCuts[:0]
	}
	clear(ws.savepoints)
	if cap(ws.savepoints) > 32 {
		ws.savepoints = nil
	} else {
		ws.savepoints = ws.savepoints[:0]
	}
	clear(ws.intentsBuf)
	if cap(ws.intentsBuf) > 256 {
		ws.intentsBuf = nil
	} else {
		ws.intentsBuf = ws.intentsBuf[:0]
	}
	clear(ws.readKeysBuf)
	if cap(ws.readKeysBuf) > 256 {
		ws.readKeysBuf = nil
	} else {
		ws.readKeysBuf = ws.readKeysBuf[:0]
	}
	if cap(ws.participantsBuf) > 32 {
		ws.participantsBuf = nil
	} else {
		ws.participantsBuf = ws.participantsBuf[:0]
	}
}

// overKeyLimitLocked reports an operator-configured key limit reached.
func (t *InteractiveTxn) overKeyLimitLocked() bool {
	limit := t.coord.cfg.MaxKeys
	return limit > 0 && t.writeKeys+t.readKeys >= limit
}

func (ws *txnWorkspace) findGroup(groupID uint64) int {
	if ws.groupIndex != nil {
		if i, ok := ws.groupIndex[groupID]; ok {
			return i
		}
		return -1
	}
	for i := range ws.groups {
		if ws.groups[i].groupID == groupID {
			return i
		}
	}
	return -1
}

func (ws *txnWorkspace) getOrCreateGroup(groupID uint64) int {
	if idx := ws.findGroup(groupID); idx >= 0 {
		return idx
	}
	idx := len(ws.groups)
	if idx == smallDirectory {
		ws.growDirectory()
	}
	if idx < cap(ws.groups) {
		ws.groups = ws.groups[:idx+1]
		ws.groups[idx].reset()
		ws.groups[idx].groupID = groupID
	} else {
		ws.groups = append(ws.groups, txnGroupState{groupID: groupID})
	}
	if ws.groupIndex != nil {
		ws.groupIndex[groupID] = idx
	} else if idx == txnGroupLinearThreshold {
		ws.groupIndex = make(map[uint64]int, len(ws.groups))
		for i := range ws.groups {
			ws.groupIndex[ws.groups[i].groupID] = i
		}
	}
	return idx
}

func (ws *txnWorkspace) findWrite(g *txnGroupState, key []byte) int {
	if g.writeMap.active() {
		if idx, ok := g.writeMap.find(key, func(i int) []byte { return ws.slice(g.writes.At(i).key) }); ok {
			return idx
		}
		return -1
	}
	for i := 0; i < g.writes.Len(); i++ {
		if w := g.writes.At(i); w.active && bytes.Equal(ws.slice(w.key), key) {
			return i
		}
	}
	return -1
}

func (ws *txnWorkspace) findRead(g *txnGroupState, key []byte) int {
	if g.readMap.active() {
		if idx, ok := g.readMap.find(key, func(i int) []byte { return ws.slice(g.reads.At(i)) }); ok {
			return idx
		}
		return -1
	}
	for i := 0; i < g.reads.Len(); i++ {
		if bytes.Equal(ws.slice(g.reads.At(i)), key) {
			return i
		}
	}
	return -1
}

// hasUncoveredReads reports whether g recorded any read key that is not an
// active write in g. StageIntents checks and intent-locks every active write
// key, so a group whose reads are all covered needs no ValidateReads round.
func (ws *txnWorkspace) hasUncoveredReads(g *txnGroupState) bool {
	if g.reads.Len() == 0 {
		return false
	}
	if g.activeWrites == 0 || g.reads.Len() > g.activeWrites {
		return true
	}
	for i := 0; i < g.reads.Len(); i++ {
		rk := ws.slice(g.reads.At(i))
		if i < g.writes.Len() {
			if w := g.writes.At(i); w.active && bytes.Equal(ws.slice(w.key), rk) {
				continue
			}
		}
		idx := ws.findWrite(g, rk)
		if idx < 0 || !g.writes.At(idx).active {
			return true
		}
	}
	return false
}

var txnWorkspacePool = sync.Pool{
	New: func() any {
		return &txnWorkspace{}
	},
}

// InteractiveTxn is an active multi-statement distributed transaction spanning
// independent shard/Raft groups.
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

func (t *InteractiveTxn) recordReadLocked(groupID uint64, key []byte) error {
	if t.readOnly {
		// Nothing validates the reads of a transaction that cannot
		// write. The count still blocks a later uncertainty restart from
		// moving the read timestamp under rows already returned.
		t.readKeys++
		return nil
	}
	if t.ws != nil {
		if gidx := t.ws.findGroup(groupID); gidx >= 0 {
			if t.ws.findRead(&t.ws.groups[gidx], key) >= 0 {
				return nil
			}
		}
	}
	if limit := t.coord.cfg.MaxGroups; limit > 0 && !t.hasGroupLocked(groupID) && t.groupCountLocked() >= limit {
		return ErrTxnLimitExceeded
	}
	if t.overKeyLimitLocked() {
		return ErrTxnLimitExceeded
	}
	ws := t.ensureWorkspaceLocked()
	gidx := ws.getOrCreateGroup(groupID)
	g := &ws.groups[gidx]
	span, err := ws.appendBytes(key)
	if err != nil {
		return err
	}
	ridx := g.reads.Len()
	if err := g.reads.Append(ws, span); err != nil {
		return err
	}
	if err := ws.indexRead(g, key, ridx); err != nil {
		return err
	}
	t.readKeys++
	if len(ws.savepoints) == 0 {
		return nil
	}
	return ws.readLog.Append(ws, readLogEntry{groupIdx: gidx})
}

// indexRead and indexWrite build a group's key index once it outgrows a
// linear scan, then keep it current.
func (ws *txnWorkspace) indexRead(g *txnGroupState, key []byte, ridx int) error {
	if g.readMap.active() {
		return g.readMap.insert(ws, key, ridx)
	}
	if g.reads.Len() <= txnGroupLinearThreshold {
		return nil
	}
	for i := 0; i < g.reads.Len(); i++ {
		if err := g.readMap.insert(ws, ws.slice(g.reads.At(i)), i); err != nil {
			return err
		}
	}
	return nil
}

func (ws *txnWorkspace) indexWrite(g *txnGroupState, key []byte, widx int) error {
	if g.writeMap.active() {
		return g.writeMap.insert(ws, key, widx)
	}
	if g.writes.Len() <= txnGroupLinearThreshold {
		return nil
	}
	for i := 0; i < g.writes.Len(); i++ {
		if w := g.writes.At(i); w.active {
			if err := g.writeMap.insert(ws, ws.slice(w.key), i); err != nil {
				return err
			}
		}
	}
	return nil
}

// Read reads key from groupID under the transaction's global MVCC ReadCut.
// Own staged writes are observed first (read-your-writes). When a storage read
// encounters ReadUncertainRestart, ReadTS is bumped in-place if no prior reads
// or writes have occurred; otherwise ErrTxnRestartRequired is returned.
func (t *InteractiveTxn) Read(ctx context.Context, groupID uint64, key []byte) ([]byte, bool, error) {
	return t.ReadInto(ctx, groupID, key, nil)
}

func detachReadImage(dst, value []byte) []byte {
	// Preserve Read's distinction between nil and empty payloads.
	if dst == nil || value == nil {
		return bytes.Clone(value)
	}
	return append(dst[:0], value...)
}

// ReadInto returns the same detached image as Read, reusing dst for the
// returned bytes. The buffer must not overlap key or other active reads.
func (t *InteractiveTxn) ReadInto(ctx context.Context, groupID uint64, key, dst []byte) ([]byte, bool, error) {
	return t.readInto(ctx, groupID, key, dst, false, noFence)
}

// readInto reads one key. A covered key lies inside a read span recorded
// by the page that returned it, so it needs no per-key read record. A
// fence other than noFence hides staged versions written at or after it.
func (t *InteractiveTxn) readInto(ctx context.Context, groupID uint64, key, dst []byte, covered bool, fence int) ([]byte, bool, error) {
	defer t.exitOp(t.enterOp())
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if err := t.RenewRowLocksIfDue(ctx); err != nil {
		return nil, false, err
	}

	t.mu.Lock()
	if err := t.checkActiveLocked(ctx); err != nil {
		t.mu.Unlock()
		return nil, false, err
	}
	t.touchActivityLocked()

	// 1. Read-your-writes: check local staged buffer first.
	if t.ws != nil {
		if gidx := t.ws.findGroup(groupID); gidx >= 0 {
			if staged, ok := t.ws.stagedVersion(&t.ws.groups[gidx], key, fence); ok {
				t.mu.Unlock()
				if staged.op == WriteOpDelete {
					return nil, false, nil
				}
				return detachReadImage(dst, t.ws.slice(staged.value)), true, nil
			}
		}
	}
	cut := t.readCut
	txnID := t.id
	t.mu.Unlock()

	// 2. Read shard MVCC state at cut without holding t.mu, so concurrent
	// single-key reads across shards run in parallel.
	uncertaintyRestarts := 0
	intentRetries := 0

	for {
		res, err := t.coord.cfg.Participants.ReadMVCC(ctx, groupID, key, cut, txnID)
		if err != nil {
			return nil, false, err
		}

		if res.IntentConflict {
			if intentRetries < t.coord.cfg.IntentConflictRetries {
				resolved, resolveErr := t.coord.resolveConflictingIntent(ctx, groupID, res.ConflictTxnID, res.VersionTS, 0, true)
				if resolveErr != nil {
					return nil, false, resolveErr
				}
				if resolved {
					intentRetries++
					continue
				}
			}
			t.mu.Lock()
			t.bumpConflictTSLocked(res.VersionTS)
			t.mu.Unlock()
			return nil, false, &WriteConflictError{
				GroupID:       groupID,
				Key:           bytes.Clone(key),
				ConflictTxnID: res.ConflictTxnID,
				ConflictTS:    res.VersionTS,
			}
		}

		t.mu.Lock()
		if err := t.checkActiveLocked(ctx); err != nil {
			t.mu.Unlock()
			return nil, false, err
		}
		t.touchActivityLocked()
		if !t.readCut.ReadTS.Equal(cut.ReadTS) {
			// Another concurrent reader restarted the cut; re-read at the new cut.
			cut = t.readCut
			t.mu.Unlock()
			continue
		}

		if res.Decision == hlc.ReadUncertainRestart {
			// Best-effort HLC causal update so future transactions advance past observedTS.
			_, _ = t.coord.cfg.Clock.Update(res.VersionTS)
			t.bumpConflictTSLocked(res.VersionTS)

			// Only safe to bump ReadTS in-place if this transaction has not yet
			// observed any prior storage reads or staged any writes.
			if t.readKeys == 0 && t.writeKeys == 0 && uncertaintyRestarts < t.coord.cfg.MaxUncertaintyRestarts {
				nextCut := t.readCut.Restart(res.VersionTS)
				if !nextCut.ReadTS.Equal(t.readCut.ReadTS) {
					t.readCut = nextCut
					t.coord.updateActiveReadTS(t.id, t.readCut.ReadTS)
					cut = nextCut
					uncertaintyRestarts++
					t.mu.Unlock()
					continue
				}
			}
			t.mu.Unlock()
			return nil, false, &RestartRequiredError{
				GroupID:    groupID,
				ObservedTS: res.VersionTS,
			}
		}

		// ReadVisible: record key in readSet for serializable commit validation.
		if !covered {
			if err := t.recordReadLocked(groupID, key); err != nil {
				t.mu.Unlock()
				return nil, false, err
			}
		}
		t.touchActivityLocked()
		t.mu.Unlock()
		if !res.Found {
			return nil, false, nil
		}
		return detachReadImage(dst, res.Value), true, nil
	}
}

// resolveConflictingIntent resolves a conflicting intent on groupID owned by
// conflictTxnID:
//   - If already COMMITTED or ABORTED in DecisionStore, resolves the intent on groupID.
//   - If PENDING and past PendingTxnTTL, pushes/aborts via RecoverTransaction.
//   - If PENDING, live, and allowWait is true, applies Wait-Die (readers or
//     pre-stage writers with selfTxnID==0, or older writers with selfTxnID < conflictTxnID)
//     to wait boundedly for the local in-flight commit to finish.
func (c *InteractiveCoordinator) resolveConflictingIntent(
	ctx context.Context,
	groupID uint64,
	conflictTxnID uint64,
	intentTS hlc.Timestamp,
	selfTxnID uint64,
	allowWait bool,
) (bool, error) {
	if conflictTxnID == 0 {
		return false, nil
	}
	if c.settleIdleExpiredOwner(ctx, conflictTxnID) {
		// The owner was a local transaction abandoned past its idle
		// timeout; settling it released what blocked us.
		return true, nil
	}
	rec, found, err := c.cfg.Decisions.GetDecision(ctx, conflictTxnID)
	if err != nil {
		return false, err
	}
	if !found {
		return false, nil
	}
	if rec.Status == TxnDecisionCommitted || rec.Status == TxnDecisionAborted {
		commit := rec.Status == TxnDecisionCommitted
		ts := c.releaseTimestamp(rec)
		if rec.CommitTS.IsEmpty() {
			ts = intentTS
		}
		if err := c.cfg.Participants.ResolveIntent(ctx, groupID, conflictTxnID, ts, commit); err != nil {
			return false, err
		}
		if commit && !ts.IsEmpty() {
			c.cfg.Clock.Absorb(ts)
		}
		return true, nil
	}
	if rec.Status == TxnDecisionPending {
		if c.isPendingDecisionExpired(rec) {
			status, err := c.recoverTransaction(ctx, conflictTxnID, &observedIntent{group: groupID, ts: intentTS})
			return status != TxnDecisionUnknown && err == nil, err
		}
		if allowWait && c.cfg.ContentionWaitTimeout > 0 && (selfTxnID == 0 || selfTxnID < conflictTxnID) {
			if c.waitForInFlightCommit(ctx, conflictTxnID, c.cfg.ContentionWaitTimeout) {
				return true, nil
			}
		}
	}
	return false, nil
}

func (t *InteractiveTxn) bumpConflictTSLocked(ts hlc.Timestamp) {
	if t.maxConflictTS.Less(ts) {
		t.maxConflictTS = ts
	}
}

// ReadBatch reads keys from groupID under the transaction's global MVCC
// ReadCut, using ParticipantBatchReader when supported to avoid N+1 point RPCs.
// Any key hitting an intent conflict or uncertainty restart falls back to Read.
func (t *InteractiveTxn) ReadBatch(ctx context.Context, groupID uint64, keys [][]byte) ([][]byte, []bool, error) {
	return t.ReadBatchInto(ctx, groupID, keys, nil)
}

// ScanScratch belongs to one scan. Pages borrow detached values until the
// next ReadBatchInto call. Key storage lasts until the next ScanPrefixPage.
// No pointers into the transaction or remote responses are retained.
type ScanScratch struct {
	token                [16]byte
	keys, values         [][]byte
	found                []bool
	keyArena, valueArena []byte
	// paged reports that keys is the latest page of pageGroup, scanned at
	// write-log fence. covered additionally reports that the page lies inside
	// a recorded read span, so reading its keys needs no per-key record.
	paged     bool
	covered   bool
	pageGroup uint64
	fence     int
	// remoteIdx and remoteKeys hold a batched read's keys that missed the
	// write set, reused so a warmed batched read does not allocate them.
	remoteIdx  []int
	remoteKeys [][]byte
}

// pageOf reports whether keys is (a prefix of) the scratch's current page.
func (s *ScanScratch) pageOf(groupID uint64, keys [][]byte) bool {
	return s != nil && s.paged && s.pageGroup == groupID && len(keys) > 0 &&
		len(keys) <= len(s.keys) && &keys[0] == &s.keys[0]
}

// Reset drops oversized backing stores and all borrowed key references.
func (s *ScanScratch) Reset() {
	if cap(s.keys) > 1024 || cap(s.values) > 256 || cap(s.keyArena)+cap(s.valueArena) > 64<<10 {
		*s = ScanScratch{}
		return
	}
	clear(s.keys)
	clear(s.values)
	s.paged, s.covered = false, false
	s.keys = s.keys[:0]
	s.values = s.values[:0]
	s.keyArena = s.keyArena[:0]
	s.valueArena = s.valueArena[:0]
}

// Clear drops every borrowed key reference and keeps all capacity, for a
// scratch its owner reuses scan after scan.
func (s *ScanScratch) Clear() {
	clear(s.keys)
	clear(s.values)
	clear(s.remoteKeys)
	s.paged, s.covered = false, false
	s.keys, s.values, s.remoteKeys = s.keys[:0], s.values[:0], s.remoteKeys[:0]
	s.keyArena, s.valueArena = s.keyArena[:0], s.valueArena[:0]
}

func (s *ScanScratch) copyValue(value []byte) []byte {
	if s == nil || len(value) == 0 {
		return bytes.Clone(value)
	}
	start := len(s.valueArena)
	s.valueArena = append(s.valueArena, value...)
	end := len(s.valueArena)
	return s.valueArena[start:end:end]
}

// ReadBatchInto shares the snapshot, conflict and intent checks of ReadBatch.
// A nil scratch returns independent, caller-owned results.
func (t *InteractiveTxn) ReadBatchInto(ctx context.Context, groupID uint64, keys [][]byte, scratch *ScanScratch) ([][]byte, []bool, error) {
	if len(keys) == 1 {
		return t.readOneInto(ctx, groupID, keys, scratch)
	}
	defer t.exitOp(t.enterOp())
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if err := t.RenewRowLocksIfDue(ctx); err != nil {
		return nil, nil, err
	}
	if len(keys) == 0 {
		return nil, nil, nil
	}
	// A page is read as its scan's fence saw the write set: staged versions
	// written after the fence are invisible, so a statement that rewrites
	// the rows it scans never reads its own output.
	fence, covered := noFence, false
	if scratch.pageOf(groupID, keys) {
		fence, covered = scratch.fence, scratch.covered
	}
	var vals [][]byte
	var founds []bool
	if scratch == nil {
		vals = make([][]byte, len(keys))
		founds = make([]bool, len(keys))
	} else {
		clear(scratch.values)
		scratch.valueArena = scratch.valueArena[:0]
		scratch.values = slices.Grow(scratch.values[:0], len(keys))[:len(keys)]
		scratch.found = slices.Grow(scratch.found[:0], len(keys))[:len(keys)]
		vals, founds = scratch.values, scratch.found
		clear(founds)
	}

	t.mu.Lock()
	if err := t.checkActiveLocked(ctx); err != nil {
		t.mu.Unlock()
		return nil, nil, err
	}
	t.touchActivityLocked()
	var remoteIdx []int
	var remoteKeys [][]byte
	if scratch != nil {
		clear(scratch.remoteKeys)
		remoteIdx, remoteKeys = scratch.remoteIdx[:0], scratch.remoteKeys[:0]
		defer func() {
			clear(remoteKeys)
			scratch.remoteIdx, scratch.remoteKeys = remoteIdx[:0], remoteKeys[:0]
		}()
	}
	var g *txnGroupState
	if t.ws != nil {
		if gidx := t.ws.findGroup(groupID); gidx >= 0 {
			g = &t.ws.groups[gidx]
		}
	}
	for i, key := range keys {
		if g != nil {
			if staged, ok := t.ws.stagedVersion(g, key, fence); ok {
				if staged.op != WriteOpDelete {
					vals[i] = scratch.copyValue(t.ws.slice(staged.value))
					founds[i] = true
				}
				continue
			}
		}
		remoteIdx = append(remoteIdx, i)
		remoteKeys = append(remoteKeys, key)
	}
	batchReader := t.coord.batchReader
	cut := t.readCut
	txnID := t.id
	t.mu.Unlock()

	if len(remoteKeys) == 0 {
		return vals, founds, nil
	}
	if batchReader == nil || len(remoteKeys) == 1 {
		for j, idx := range remoteIdx {
			val, found, err := t.readInto(ctx, groupID, remoteKeys[j], nil, covered, fence)
			if err != nil {
				return nil, nil, err
			}
			vals[idx] = val
			founds[idx] = found
		}
		return vals, founds, nil
	}

	uncertaintyRestarts := 0
	for {
		batchRes, err := batchReader.ReadMVCCBatch(ctx, groupID, remoteKeys, cut, txnID)
		if err != nil || len(batchRes) != len(remoteKeys) {
			if err != nil {
				return nil, nil, err
			}
			return nil, nil, ErrTxnClosed
		}
		var fallback []int
		t.mu.Lock()
		if err := t.checkActiveLocked(ctx); err != nil {
			t.mu.Unlock()
			return nil, nil, err
		}
		t.touchActivityLocked()
		if !t.readCut.ReadTS.Equal(cut.ReadTS) {
			// ReadCut changed concurrently; fall back to Read so all keys observe the current cut.
			t.mu.Unlock()
			for j, idx := range remoteIdx {
				val, found, rerr := t.readInto(ctx, groupID, remoteKeys[j], nil, covered, fence)
				if rerr != nil {
					return nil, nil, rerr
				}
				vals[idx] = val
				founds[idx] = found
			}
			return vals, founds, nil
		}
		// If clean and any key in this batch hit ReadUncertainRestart without
		// an intent conflict, advance ReadCut past the maximum uncertain TS and
		// re-read the entire batch so keys in the batch never mix snapshots.
		if t.readKeys == 0 && t.writeKeys == 0 && uncertaintyRestarts < t.coord.cfg.MaxUncertaintyRestarts {
			var maxUncertain hlc.Timestamp
			for _, res := range batchRes {
				if !res.IntentConflict && res.Decision == hlc.ReadUncertainRestart && maxUncertain.Less(res.VersionTS) {
					maxUncertain = res.VersionTS
				}
			}
			if !maxUncertain.IsEmpty() {
				_, _ = t.coord.cfg.Clock.Update(maxUncertain)
				t.bumpConflictTSLocked(maxUncertain)
				nextCut := t.readCut.Restart(maxUncertain)
				if !nextCut.ReadTS.Equal(t.readCut.ReadTS) {
					t.readCut = nextCut
					t.coord.updateActiveReadTS(t.id, t.readCut.ReadTS)
					cut = nextCut
					uncertaintyRestarts++
					t.mu.Unlock()
					continue
				}
			}
		}
		for j, res := range batchRes {
			if res.IntentConflict || res.Decision != hlc.ReadVisible {
				fallback = append(fallback, j)
				continue
			}
			idx := remoteIdx[j]
			if !covered {
				if err := t.recordReadLocked(groupID, remoteKeys[j]); err != nil {
					t.mu.Unlock()
					return nil, nil, err
				}
			}
			if res.Found {
				vals[idx] = scratch.copyValue(res.Value)
				founds[idx] = true
			}
		}
		t.mu.Unlock()

		for _, j := range fallback {
			idx := remoteIdx[j]
			val, found, err := t.readInto(ctx, groupID, remoteKeys[j], nil, covered, fence)
			if err != nil {
				return nil, nil, err
			}
			vals[idx] = val
			founds[idx] = found
		}
		return vals, founds, nil
	}
}

// readOneInto is ReadBatchInto for one key. readInto does the operation and
// lease accounting, so it runs once.
func (t *InteractiveTxn) readOneInto(ctx context.Context, groupID uint64, keys [][]byte, scratch *ScanScratch) ([][]byte, []bool, error) {
	if scratch == nil {
		val, found, err := t.Read(ctx, groupID, keys[0])
		if err != nil {
			return nil, nil, err
		}
		return [][]byte{val}, []bool{found}, nil
	}
	fence, covered := noFence, false
	if scratch.pageOf(groupID, keys) {
		fence, covered = scratch.fence, scratch.covered
	}
	clear(scratch.values)
	val, found, err := t.readInto(ctx, groupID, keys[0], scratch.valueArena[:0], covered, fence)
	if err != nil {
		return nil, nil, err
	}
	if val != nil {
		scratch.valueArena = val
	}
	scratch.values = append(scratch.values[:0], val)
	scratch.found = append(scratch.found[:0], found)
	return scratch.values, scratch.found, nil
}

// Put stages a key-value write on groupID within the active transaction.
func (t *InteractiveTxn) Put(ctx context.Context, groupID uint64, key, value []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return t.stageLocalWrite(ctx, groupID, WriteOpPut, key, value, nil)
}

// PutTimed is Put for a row whose table has a rule that reads the clock. The
// row carries times to every replica that judges it.
func (t *InteractiveTxn) PutTimed(ctx context.Context, groupID uint64, key, value []byte, times hlc.StatementTimes) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return t.stageLocalWrite(ctx, groupID, WriteOpPut, key, value, &times)
}

// Delete stages a key deletion (tombstone) on groupID within the active transaction.
func (t *InteractiveTxn) Delete(ctx context.Context, groupID uint64, key []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return t.stageLocalWrite(ctx, groupID, WriteOpDelete, key, nil, nil)
}

func (t *InteractiveTxn) stageLocalWrite(ctx context.Context, groupID uint64, op WriteOp, key, value []byte, times *hlc.StatementTimes) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if err := t.checkActiveLocked(ctx); err != nil {
		return err
	}
	if t.readOnly {
		return ErrTxnReadOnly
	}
	t.touchActivityLocked()

	var (
		prev    stagedWrite
		existed bool
		gidx    = -1
		widx    = -1
	)
	if t.ws != nil {
		gidx = t.ws.findGroup(groupID)
		if gidx >= 0 {
			widx = t.ws.findWrite(&t.ws.groups[gidx], key)
			if widx >= 0 {
				prev = t.ws.groups[gidx].writes.At(widx)
				existed = true
			}
		}
	}

	nextSize := int64(len(key))
	if op == WriteOpPut {
		nextSize += int64(len(value))
		if times != nil {
			nextSize += hlc.StatementTimesBytes
		}
	}

	var oldBytes int64
	if existed {
		oldBytes = prev.byteSize()
	} else {
		if limit := t.coord.cfg.MaxGroups; limit > 0 && !t.hasGroupLocked(groupID) && t.groupCountLocked() >= limit {
			return ErrTxnLimitExceeded
		}
		if t.overKeyLimitLocked() {
			return ErrTxnLimitExceeded
		}
		if t.maxWriteKeys > 0 && int64(t.writeKeys) >= t.maxWriteKeys {
			return writeLimitError(settings.MaxTransactionWriteKeys, "transaction write key count", t.maxWriteKeys)
		}
	}

	newBytes := t.writeBytes - oldBytes + nextSize
	if limit := t.coord.cfg.MaxBytes; limit > 0 && newBytes > limit {
		return ErrTxnLimitExceeded
	}
	if t.maxWriteBytes > 0 && newBytes > t.maxWriteBytes {
		return writeLimitError(settings.MaxTransactionWriteBytes, "transaction write size", t.maxWriteBytes)
	}
	ws := t.ensureWorkspaceLocked()
	if gidx < 0 {
		gidx = ws.getOrCreateGroup(groupID)
	}
	g := &ws.groups[gidx]
	if gidx == 0 && !existed && g.writes.Len() == prefixThreshold && ws.prefix == nil {
		ws.growWritePrefix(g)
	}
	next := stagedWrite{
		op:     op,
		active: true,
		seq:    ws.logPos(),
	}
	var err error
	if existed {
		next.key = prev.key
	} else if next.key, err = ws.appendBytes(key); err != nil {
		return err
	}
	if op == WriteOpPut {
		if times == nil {
			next.value, err = ws.appendBytes(value)
		} else {
			ws.timed = append(append(ws.timed[:0], value...), times[:]...)
			next.value, err = ws.appendBytes(ws.timed)
			next.value.length -= min(next.value.length, hlc.StatementTimesBytes)
			next.timed = true
		}
		if err != nil {
			return err
		}
	}
	if existed {
		if err := g.writes.Set(widx, next); err != nil {
			return err
		}
	} else {
		widx = g.writes.Len()
		if err := g.writes.Append(ws, next); err != nil {
			return err
		}
		g.activeWrites++
		t.writeKeys++
		if err := ws.indexWrite(g, key, widx); err != nil {
			return err
		}
	}
	t.writeBytes = newBytes
	// Full rollback discards the workspace. Only savepoints replay undo.
	if len(ws.savepoints) == 0 {
		// The log is empty outside savepoints. Count the write as a
		// dropped entry so every staged version keeps a distinct position.
		ws.logBase++
		return nil
	}
	return ws.writeLog.Append(ws, writeLogEntry{
		groupIdx: gidx,
		writeIdx: widx,
		existed:  existed,
		prev:     prev,
	})
}

// Savepoint creates a named savepoint over the transaction's multi-shard staged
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
// Rolling back to an earlier savepoint drops it.
func (t *InteractiveTxn) AddCommitCheck(ctx context.Context, check CommitCheck) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.checkActiveLocked(ctx); err != nil {
		return err
	}
	ws := t.ensureWorkspaceLocked()
	ws.checks = append(ws.checks, check)
	return nil
}

func (t *InteractiveTxn) runCommitChecksLocked(ctx context.Context) error {
	ws := t.ws
	staged := func(group uint64, key []byte) bool {
		g := ws.group(group)
		return g != nil && groupWriteSet{ws: ws, g: g}.Has(key)
	}
	maxRetries := max(t.coord.cfg.IntentConflictRetries, 8)
	for _, check := range ws.checks {
		for attempt := 0; ; attempt++ {
			err := check(ctx, t.id, staged)
			if err == nil {
				break
			}
			var conflict *SerializationFailureError
			if attempt >= maxRetries || !errors.As(err, &conflict) || conflict.ConflictTxnID == 0 {
				return err
			}
			resolved, rerr := t.coord.resolveConflictingIntent(ctx, conflict.GroupID, conflict.ConflictTxnID, conflict.ConflictTS, t.id, true)
			if rerr != nil {
				return rerr
			}
			if !resolved {
				return err
			}
		}
	}
	return nil
}

// ValidatesReadsWithWrites reports whether a read of group is validated in the
// one command that commits the transaction, if the transaction ends as it is
// now: it validates reads and writes to no other group.
func (t *InteractiveTxn) ValidatesReadsWithWrites(group uint64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.isolation != IsolationSerializable || t.ws == nil || len(t.ws.checks) != 0 {
		return false
	}
	written := false
	for i := range t.ws.groups {
		if g := &t.ws.groups[i]; g.activeWrites > 0 {
			if g.groupID != group {
				return false
			}
			written = true
		}
	}
	return written
}

// StagedWrites calls fn with the transaction's pending write of each key in
// group that has prefix; a delete has a nil value. fn must not use the
// transaction, and its arguments are borrowed until it returns.
func (t *InteractiveTxn) StagedWrites(group uint64, prefix []byte, fn func(key, value []byte) error) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ws == nil {
		return nil
	}
	g := t.ws.group(group)
	if g == nil || g.activeWrites == 0 {
		return nil
	}
	return groupWriteSet{ws: t.ws, g: g}.Range(func(w WriteIntent) error {
		if !bytes.HasPrefix(w.Key, prefix) {
			return nil
		}
		if w.Op == WriteOpDelete {
			return fn(w.Key, nil)
		}
		return fn(w.Key, w.Value)
	})
}

// RollbackTo rolls back all staged writes and reads performed after the most
// recent savepoint with the given name. The named savepoint itself remains active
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
// dirty shard groups using either the single-shard fast path or the 2-phase
// parallel-commit write-intent protocol.
func (t *InteractiveTxn) Commit(ctx context.Context) (hlc.Timestamp, error) {
	if err := ctx.Err(); err != nil {
		return hlc.Timestamp{}, err
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if spillErr := t.ws.spillErr(); spillErr != nil && txnLifecycleState(t.state.Load()) == txnActive {
		// The workspace lost data to a scratch-file failure: abort.
		lockedGroups := t.collectLockedGroupsLocked(nil)
		t.clearLocalStateLocked()
		t.state.Store(uint32(txnAborted))
		t.coord.unregisterActive(t.id)
		if len(lockedGroups) > 0 {
			t.coord.releaseAllRowLocks(ctx, lockedGroups, t.id)
		}
		t.coord.cleanupParticipantTxn(t.id)
		return hlc.Timestamp{}, spillErr
	}
	if err := t.checkActiveLocked(ctx); err != nil {
		return hlc.Timestamp{}, err
	}
	t.state.Store(uint32(txnCommitting))
	t.touchActivityLocked()
	defer t.coord.unregisterActive(t.id)
	lockedGroups := t.collectLockedGroupsLocked(nil)

	// Read-only fast path: MVCC snapshot consistency was already enforced on every Read.
	if t.writeKeys == 0 || t.ws == nil {
		t.clearLocalStateLocked()
		t.state.Store(uint32(txnCommitted))
		if len(lockedGroups) > 0 {
			t.coord.releaseAllRowLocks(ctx, lockedGroups, t.id)
		}
		t.coord.cleanupParticipantTxn(t.id)
		return t.readCut.ReadTS, nil
	}

	minFloor := t.readCut.ReadTS
	if minFloor.Less(t.maxConflictTS) {
		minFloor = t.maxConflictTS
	}
	commitTS := t.coord.cfg.Clock.Now()
	if !minFloor.Less(commitTS) {
		// Ensure the coordinator clock advances past any explicit future
		// ReadCut or conflict timestamp so subsequent Begin() calls causally
		// observe this commit.
		commitTS = t.coord.cfg.Clock.Absorb(minFloor)
	}

	// Collect sorted dirty groups using workspace buffer.
	ws := t.ws
	dirtyGroups := ws.participantsBuf[:0]
	for i := range ws.groups {
		if ws.groups[i].activeWrites > 0 {
			dirtyGroups = append(dirtyGroups, ws.groups[i].groupID)
		}
	}
	if len(dirtyGroups) > 1 {
		slices.Sort(dirtyGroups)
	}
	ws.participantsBuf = dirtyGroups

	// Single-shard 1PC fast path when all writes and (if serializable) all reads
	// target the same single shard group and the participant supports atomic 1PC.
	if len(ws.fences) == 0 && len(ws.checks) == 0 && len(dirtyGroups) == 1 && t.canUseSingleGroupFastPathLocked(dirtyGroups[0]) && t.fitsSingleGroupLocked(dirtyGroups[0]) {
		if committer, ok := t.coord.cfg.Participants.(SingleGroupCommitter); ok {
			gid := dirtyGroups[0]
			intents := t.collectGroupIntentsLocked(gid, ws.intentsBuf[:0])
			ws.intentsBuf = intents

			var readKeys [][]byte
			if t.isolation == IsolationSerializable {
				readKeys = t.collectGroupReadKeysLocked(gid, ws.readKeysBuf[:0])
				ws.readKeysBuf = readKeys
			}

			var spans ReadSpanSet
			spanCommitter, _ := t.coord.cfg.Participants.(SingleGroupSpanCommitter)
			if t.isolation == IsolationSerializable && groupSpanCount(ws, gid) > 0 {
				spans = groupSpanSet{ws: ws, g: ws.group(gid)}
			}

			intentRetries := 0
			tsBumps := 0
			maxIntentRetries := max(t.coord.cfg.IntentConflictRetries, 8)
			for {
				var err error
				if spans != nil {
					err = spanCommitter.CommitSingleGroupSpans(ctx, gid, t.id, t.readCut.ReadTS, commitTS, readKeys, spans, intents)
				} else {
					err = committer.CommitSingleGroup(ctx, gid, t.id, t.readCut.ReadTS, commitTS, readKeys, intents)
				}
				if errors.Is(err, ErrSingleGroupNeedsTwoPhase) {
					// Nothing was proposed; continue with two-phase commit.
					break
				}
				if err == nil {
					t.clearLocalStateLocked()
					t.state.Store(uint32(txnCommitted))
					t.coord.releaseRowLocksNotIn(ctx, lockedGroups, dirtyGroups, t.id)
					return commitTS, nil
				}
				if nextTS, retry, resolveErr := t.handleSingleGroupConflictLocked(ctx, gid, err, commitTS, &intentRetries, maxIntentRetries, &tsBumps); resolveErr != nil {
					err = resolveErr
				} else if retry {
					commitTS = nextTS
					continue
				}
				t.observeConflictError(err)
				t.clearLocalStateLocked()
				t.state.Store(uint32(txnAborted))
				t.coord.releaseAllRowLocks(ctx, lockedGroups, t.id)
				return hlc.Timestamp{}, err
			}
		}
	}

	// Register this 2PC transaction in the local in-flight commit waiter table
	// so higher-priority transactions and readers can wait cleanly instead of
	// spinning or livelocking. finishInFlightCommit runs via defer AFTER all
	// participant intent resolution completes.
	t.coord.startInFlightCommit(t.id)
	defer t.coord.finishInFlightCommit(t.id)

	// Multi-shard Atomic 2-Phase Parallel-Commit / Write-Intent Protocol.
	// Phase 0: Durably record PENDING decision with exact sorted participant list.
	participantsCopy := slices.Clone(dirtyGroups)
	pendingRec := DecisionRecord{
		TxnID:        t.id,
		Status:       TxnDecisionPending,
		CommitTS:     commitTS,
		Participants: participantsCopy,
	}
	if err := t.coord.cfg.Decisions.PutDecision(ctx, pendingRec); err != nil {
		t.clearLocalStateLocked()
		t.state.Store(uint32(txnAborted))
		t.coord.releaseAllRowLocks(ctx, lockedGroups, t.id)
		t.coord.cleanupParticipantTxn(t.id)
		return hlc.Timestamp{}, err
	}

	// Phase 1: Stage intents on all dirty groups + validate read set in parallel.
	// Pure timestamp-cache pushes (ReadTimestampOnly, no write-write conflict)
	// safely bump commitTS and re-stage up to DefaultMaxCommitTSBumps times.
	var phase1Err error
	for tsBumps := 0; ; tsBumps++ {
		phase1Err = t.executePhase1Locked(ctx, dirtyGroups, &commitTS)
		if phase1Err == nil {
			break
		}
		var wce *WriteConflictError
		if tsBumps < DefaultMaxCommitTSBumps &&
			errors.As(phase1Err, &wce) &&
			wce.ConflictTxnID == 0 &&
			wce.ReadTimestampOnly &&
			!wce.ConflictTS.IsEmpty() {
			commitTS = t.coord.cfg.Clock.Absorb(wce.ConflictTS)
			continue
		}
		break
	}
	// Phase 2: resolve only from a confirmed terminal decision. Either
	// write can lose its acknowledgment, including abort after a failed vote.
	decision := pendingRec
	decision.CommitTS = commitTS
	decisionErr := phase1Err
	if phase1Err == nil {
		decision.Status = TxnDecisionCommitted
		_, decision.SharedClock = t.coord.cfg.Participants.(preparedClock)
		decisionErr = t.coord.cfg.Decisions.PutDecision(ctx, decision)
	} else {
		t.observeConflictError(phase1Err)
	}
	if decisionErr != nil {
		cleanupCtx := context.WithoutCancel(ctx)
		confirmedAbort := false
		if phase1Err != nil || !errors.Is(decisionErr, ErrDecisionConflict) {
			decision.Status = TxnDecisionAborted
			decision.SharedClock = false
			if abortErr := t.coord.cfg.Decisions.PutDecision(cleanupCtx, decision); abortErr == nil {
				confirmedAbort = true
			} else {
				decisionErr = errors.Join(decisionErr, abortErr)
			}
		}
		if !confirmedAbort {
			existing, found, readErr := t.coord.cfg.Decisions.GetDecision(cleanupCtx, t.id)
			if readErr != nil || !found || (existing.Status != TxnDecisionCommitted && existing.Status != TxnDecisionAborted) {
				// Leave intents intact for RecoverTransaction.
				t.clearLocalStateLocked()
				t.state.Store(uint32(txnAborted))
				t.coord.releaseAllRowLocks(cleanupCtx, lockedGroups, t.id)
				return hlc.Timestamp{}, errors.Join(ErrCommitOutcomeUnknown, decisionErr, readErr)
			}
			confirmedAbort = existing.Status == TxnDecisionAborted
			decision = existing
			commitTS = existing.CommitTS
		}
		if confirmedAbort {
			_ = t.coord.resolveDecision(cleanupCtx, decision, nil)
			t.clearLocalStateLocked()
			t.state.Store(uint32(txnAborted))
			t.coord.releaseAllRowLocks(cleanupCtx, lockedGroups, t.id)
			return hlc.Timestamp{}, decisionErr
		}
	}

	// Phase 3: Transaction is durably COMMITTED; resolve intents forward across all participants.
	// Use WithoutCancel so a late caller timeout cannot leave intents unresolved after commit.
	resolveCtx := context.WithoutCancel(ctx)
	_ = t.coord.resolveDecision(resolveCtx, decision, nil)
	t.clearLocalStateLocked()
	t.state.Store(uint32(txnCommitted))
	t.coord.releaseRowLocksNotIn(resolveCtx, lockedGroups, dirtyGroups, t.id)
	return commitTS, nil
}

func (c *InteractiveCoordinator) markDecisionResolvedBestEffort(ctx context.Context, txnID uint64) {
	if resStore, ok := c.cfg.Decisions.(DecisionResolutionStore); ok {
		_ = resStore.MarkDecisionResolved(ctx, txnID)
	}
}

// fitsSingleGroupLocked reports whether the group is small enough for the
// participant's one-phase commit, so a larger one is never materialized
// for it.
func (t *InteractiveTxn) fitsSingleGroupLocked(groupID uint64) bool {
	limit, ok := t.coord.cfg.Participants.(SingleGroupCapacity)
	if !ok || t.ws == nil {
		return true
	}
	g := t.ws.group(groupID)
	if g == nil {
		return true
	}
	n := g.activeWrites
	if t.isolation == IsolationSerializable {
		n += g.reads.Len() + g.spans.Len()
	}
	return n <= limit.SingleGroupCapacity()
}

func (t *InteractiveTxn) canUseSingleGroupFastPathLocked(dirtyGroup uint64) bool {
	if t.isolation != IsolationSerializable || t.readKeys == 0 || t.ws == nil {
		return true
	}
	for i := range t.ws.groups {
		g := &t.ws.groups[i]
		if g.groupID == dirtyGroup {
			if _, ok := t.coord.cfg.Participants.(SingleGroupSpanCommitter); !ok && g.spans.Len() > 0 {
				return false
			}
			continue
		}
		if g.reads.Len() > 0 || g.spans.Len() > 0 {
			return false
		}
	}
	return true
}

// groupWriteSet and groupKeySet view one workspace group in place.
type groupWriteSet struct {
	ws *txnWorkspace
	g  *txnGroupState
}

func (v groupWriteSet) Len() int { return v.g.activeWrites }

func (v groupWriteSet) Range(fn func(WriteIntent) error) error {
	for i := 0; i < v.g.writes.Len(); i++ {
		w := v.g.writes.At(i)
		if !w.active {
			continue
		}
		if err := fn(WriteIntent{Op: w.op, Key: v.ws.slice(w.key), Value: v.ws.slice(w.value), Times: v.ws.statementTimes(w)}); err != nil {
			return err
		}
	}
	return nil
}

func (v groupWriteSet) Has(key []byte) bool {
	idx := v.ws.findWrite(v.g, key)
	return idx >= 0 && v.g.writes.At(idx).active
}

type groupKeySet struct {
	ws *txnWorkspace
	g  *txnGroupState
}

func (v groupKeySet) Len() int { return v.g.reads.Len() }

// Range skips keys the group also writes: a participant checks those with
// the write itself.
func (v groupKeySet) Range(fn func([]byte) error) error {
	for i := 0; i < v.g.reads.Len(); i++ {
		key := v.ws.slice(v.g.reads.At(i))
		if idx := v.ws.findWrite(v.g, key); idx >= 0 && v.g.writes.At(idx).active {
			continue
		}
		if err := fn(key); err != nil {
			return err
		}
	}
	return nil
}

func (ws *txnWorkspace) group(groupID uint64) *txnGroupState {
	if idx := ws.findGroup(groupID); idx >= 0 {
		return &ws.groups[idx]
	}
	return nil
}

func (t *InteractiveTxn) collectGroupIntentsLocked(groupID uint64, dst []WriteIntent) []WriteIntent {
	if t.ws == nil {
		return dst
	}
	gidx := t.ws.findGroup(groupID)
	if gidx < 0 {
		return dst
	}
	g := &t.ws.groups[gidx]
	for i := 0; i < g.writes.Len(); i++ {
		w := g.writes.At(i)
		if !w.active {
			continue
		}
		dst = append(dst, WriteIntent{
			Op:    w.op,
			Key:   t.ws.slice(w.key),
			Value: t.ws.slice(w.value),
			Times: t.ws.statementTimes(w),
		})
	}
	return dst
}

func (t *InteractiveTxn) collectGroupReadKeysLocked(groupID uint64, dst [][]byte) [][]byte {
	if t.ws == nil {
		return dst
	}
	gidx := t.ws.findGroup(groupID)
	if gidx < 0 {
		return dst
	}
	g := &t.ws.groups[gidx]
	for i := 0; i < g.reads.Len(); i++ {
		dst = append(dst, t.ws.slice(g.reads.At(i)))
	}
	return dst
}

func (t *InteractiveTxn) handleSingleGroupConflictLocked(
	ctx context.Context,
	gid uint64,
	err error,
	commitTS hlc.Timestamp,
	intentRetries *int,
	maxIntentRetries int,
	tsBumps *int,
) (hlc.Timestamp, bool, error) {
	var wce *WriteConflictError
	if errors.As(err, &wce) {
		if wce.ConflictTxnID != 0 && *intentRetries < maxIntentRetries {
			resolved, rerr := t.coord.resolveConflictingIntent(ctx, gid, wce.ConflictTxnID, wce.ConflictTS, 0, true)
			if rerr != nil {
				return commitTS, false, rerr
			}
			if resolved {
				*intentRetries++
				return commitTS, true, nil
			}
			return commitTS, false, nil
		}
		if wce.ConflictTxnID == 0 && wce.ReadTimestampOnly && !wce.ConflictTS.IsEmpty() && *tsBumps < DefaultMaxCommitTSBumps {
			*tsBumps++
			return t.coord.cfg.Clock.Absorb(wce.ConflictTS), true, nil
		}
		return commitTS, false, nil
	}
	var sfe *SerializationFailureError
	if errors.As(err, &sfe) && sfe.ConflictTxnID != 0 && *intentRetries < maxIntentRetries {
		resolved, rerr := t.coord.resolveConflictingIntent(ctx, gid, sfe.ConflictTxnID, sfe.ConflictTS, 0, true)
		if rerr != nil {
			return commitTS, false, rerr
		}
		if resolved {
			*intentRetries++
			return commitTS, true, nil
		}
	}
	return commitTS, false, nil
}

func (t *InteractiveTxn) stageGroupWithRetry(
	ctx context.Context,
	groupID uint64,
	intents []WriteIntent,
	writes WriteSet,
	commitTS hlc.Timestamp,
) error {
	maxRetries := max(t.coord.cfg.IntentConflictRetries, 8)
	for attempt := 0; ; attempt++ {
		var err error
		if writes != nil {
			err = t.coord.cfg.Participants.(WriteSetStager).StageWriteSet(ctx, groupID, t.id, t.readCut.ReadTS, commitTS, writes)
		} else {
			err = t.coord.cfg.Participants.StageIntents(ctx, groupID, t.id, t.readCut.ReadTS, commitTS, intents)
		}
		if err == nil {
			return nil
		}
		var wce *WriteConflictError
		if attempt < maxRetries && errors.As(err, &wce) && wce.ConflictTxnID != 0 {
			// Wait-Die: older txn (t.id < wce.ConflictTxnID) waits boundedly for
			// younger in-flight commits; younger txn dies immediately to break
			// multi-shard deadlocks and symmetric livelock.
			resolved, rerr := t.coord.resolveConflictingIntent(ctx, groupID, wce.ConflictTxnID, wce.ConflictTS, t.id, true)
			if rerr != nil {
				return rerr
			}
			if resolved {
				continue
			}
		}
		return err
	}
}

func (t *InteractiveTxn) validateReadsGroupWithRetry(
	ctx context.Context,
	groupID uint64,
	readKeys [][]byte,
	reads KeySet,
	spans ReadSpanSet,
	commitTS hlc.Timestamp,
) error {
	// Run the barrier on this group's existing validation worker, before
	// point checks advance its log. Every participant has already staged.
	if len(t.ws.fences) != 0 {
		if i := t.ws.group(groupID).fenceIndex; i != 0 {
			if err := t.coord.scanValidator.ValidateScanFence(ctx, groupID, t.id, t.readCut.ReadTS, t.ws.fences[i-1]); err != nil {
				return err
			}
		}
	}
	maxRetries := max(t.coord.cfg.IntentConflictRetries, 8)
	for attempt := 0; ; attempt++ {
		var err error
		if spans != nil {
			// Spans validate with the keys, after staging, so a range read
			// conflicts with every concurrent insert. They go first: a
			// participant may build span checks from the same read state
			// that key validation consumes.
			err = t.coord.cfg.Participants.(ReadSpanValidator).ValidateReadSpans(ctx, groupID, t.id, t.readCut.ReadTS, commitTS, spans)
		}
		if err == nil {
			if reads != nil {
				if reads.Len() > 0 {
					err = t.coord.cfg.Participants.(WriteSetStager).ValidateReadSet(ctx, groupID, t.id, t.readCut.ReadTS, commitTS, reads)
				}
			} else if len(readKeys) > 0 {
				err = t.coord.cfg.Participants.ValidateReads(ctx, groupID, t.id, t.readCut.ReadTS, commitTS, readKeys)
			}
		}
		if err == nil {
			return nil
		}
		var sfe *SerializationFailureError
		if attempt < maxRetries && errors.As(err, &sfe) && sfe.ConflictTxnID != 0 {
			resolved, rerr := t.coord.resolveConflictingIntent(ctx, groupID, sfe.ConflictTxnID, sfe.ConflictTS, t.id, true)
			if rerr != nil {
				return rerr
			}
			if resolved {
				continue
			}
		}
		return err
	}
}

// preparedClock is implemented by stores whose durable prepare votes carry
// independent clock floors. Local participants use the proposed timestamp.
type preparedClock interface {
	PreparedTimestamp(groupID, txnID uint64) (hlc.Timestamp, error)
}

func (t *InteractiveTxn) executePhase1Locked(ctx context.Context, dirtyGroups []uint64, decisionTS *hlc.Timestamp) error {
	commitTS := *decisionTS
	ws := t.ws
	// Phase 1a: Stage write intents across all dirty groups in parallel.
	// Staging MUST complete before read-set validation so concurrent write-skew
	// transactions are guaranteed to observe each other's intents or commits.
	_, streams := t.coord.cfg.Participants.(WriteSetStager)
	if len(dirtyGroups) == 1 {
		var (
			intents []WriteIntent
			writes  WriteSet
		)
		if streams {
			writes = groupWriteSet{ws: ws, g: ws.group(dirtyGroups[0])}
		} else {
			intents = t.collectGroupIntentsLocked(dirtyGroups[0], ws.intentsBuf[:0])
			ws.intentsBuf = intents
		}
		if err := t.stageGroupWithRetry(ctx, dirtyGroups[0], intents, writes, commitTS); err != nil {
			return err
		}
	} else {
		phaseCtx, cancel := context.WithCancel(sharedFanoutContext{Context: ctx})
		defer cancel()
		var w participantWindow
		if !streams {
			ws.intentsBuf = slices.Grow(ws.intentsBuf[:0], t.writeKeys)
		}
		for i, gid := range dirtyGroups {
			task := participantTask{ctx: phaseCtx, txn: t, ts: commitTS, group: gid, cancel: cancel}
			if streams {
				task.writes = groupWriteSet{ws: ws, g: ws.group(gid)}
			} else {
				start := len(ws.intentsBuf)
				ws.intentsBuf = t.collectGroupIntentsLocked(gid, ws.intentsBuf)
				end := len(ws.intentsBuf)
				task.intents = ws.intentsBuf[start:end:end]
			}
			if err := w.enqueue(task, i+1 == len(dirtyGroups)); err != nil {
				return err
			}
		}
	}

	// Raft may have advanced past the provisional timestamp while staging.
	// Join all votes before validating reads, including on a restage.
	if votes, ok := t.coord.cfg.Participants.(preparedClock); ok {
		floor := commitTS
		for _, gid := range dirtyGroups {
			ts, err := votes.PreparedTimestamp(gid, t.id)
			if err != nil {
				return err
			}
			if floor.Less(ts) {
				floor = ts
			}
		}
		if commitTS.Less(floor) {
			commitTS = t.coord.cfg.Clock.Absorb(floor)
			*decisionTS = commitTS
		}
	}

	if err := t.runCommitChecksLocked(ctx); err != nil {
		return err
	}

	// Phase 1b: For Serializable isolation, validate all read keys across all
	// read groups in parallel after all write intents are durably staged.
	if t.isolation != IsolationSerializable || t.readKeys == 0 {
		return nil
	}
	count := 0
	var inlineUncovered [16]bool
	var uncovered []bool
	if len(ws.groups) <= len(inlineUncovered) {
		uncovered = inlineUncovered[:len(ws.groups)]
	} else {
		uncovered = make([]bool, len(ws.groups))
	}
	for i := range ws.groups {
		g := &ws.groups[i]
		hasReads := ws.hasUncoveredReads(g)
		uncovered[i] = hasReads
		if hasReads || g.spans.Len() != 0 || g.fenceIndex != 0 {
			count++
		}
	}
	if count == 0 {
		return nil
	}
	var w participantWindow
	var cancel context.CancelFunc
	if count > 1 {
		ctx, cancel = context.WithCancel(sharedFanoutContext{Context: ctx})
		defer cancel()
	}
	_, streams = t.coord.cfg.Participants.(WriteSetStager)
	if !streams {
		ws.readKeysBuf = slices.Grow(ws.readKeysBuf[:0], t.readKeys)
	}
	for i := range ws.groups {
		g := &ws.groups[i]
		hasReads := uncovered[i]
		if !hasReads && g.spans.Len() == 0 && g.fenceIndex == 0 {
			continue
		}
		var (
			keys  [][]byte
			reads KeySet
			spans ReadSpanSet
		)
		if g.spans.Len() != 0 {
			spans = groupSpanSet{ws: ws, g: g}
		}
		if hasReads {
			if streams {
				reads = groupKeySet{ws: ws, g: g}
			} else {
				start := len(ws.readKeysBuf)
				for j := 0; j < g.reads.Len(); j++ {
					key := ws.slice(g.reads.At(j))
					if idx := ws.findWrite(g, key); idx >= 0 && g.writes.At(idx).active {
						continue
					}
					ws.readKeysBuf = append(ws.readKeysBuf, key)
				}
				end := len(ws.readKeysBuf)
				if end > start {
					keys = ws.readKeysBuf[start:end:end]
				}
			}
		}
		if cancel == nil {
			return t.validateReadsGroupWithRetry(ctx, g.groupID, keys, reads, spans, commitTS)
		}
		count--
		task := participantTask{ctx: ctx, txn: t, ts: commitTS, group: g.groupID, reads: keys, readSet: reads, spans: spans, validate: true, cancel: cancel}
		if err := w.enqueue(task, count == 0); err != nil {
			return err
		}
	}
	return nil
}

// sharedFanoutContext hides caller-owned single-goroutine reusable context
// types (such as gateway.statementContext) when fanning out work across
// concurrent goroutines.
type sharedFanoutContext struct {
	context.Context
}

func (t *InteractiveTxn) observeConflictError(err error) {
	var wce *WriteConflictError
	if errors.As(err, &wce) && !wce.ConflictTS.IsEmpty() {
		_, _ = t.coord.cfg.Clock.Update(wce.ConflictTS)
		return
	}
	var sfe *SerializationFailureError
	if errors.As(err, &sfe) && !sfe.ConflictTS.IsEmpty() {
		_, _ = t.coord.cfg.Clock.Update(sfe.ConflictTS)
	}
}

// writeLimitError is the 53400 refusal of a write past a per-transaction
// operator limit.
func writeLimitError(name, what string, limit int64) error {
	def, _ := settings.Lookup(name)
	return def.Exceeded(what, limit)
}
