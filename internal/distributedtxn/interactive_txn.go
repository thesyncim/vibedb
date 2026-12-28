package distributedtxn

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/cpuwait"
	"github.com/thesyncim/vibedb/internal/hlc"
)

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

// InteractiveTxn is an active multi-statement transaction spanning independent
// shard groups.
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
	var backoff cpuwait.Backoff
	for range 8 {
		if txnLifecycleState(t.state.Load()) != txnActive {
			return false
		}
		if t.mu.TryLock() {
			return true
		}
		backoff.Spin()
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
		t.ws = txnWorkspacePool.Get()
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

// SetWriteLimits replaces the transaction's operator write limits (see
// BeginOptions.MaxWriteKeys) for its later writes: a SET or SET LOCAL inside
// an open transaction takes effect at once, as in PostgreSQL.
func (t *InteractiveTxn) SetWriteLimits(keys, bytes int64) {
	t.mu.Lock()
	t.maxWriteKeys, t.maxWriteBytes = keys, bytes
	t.mu.Unlock()
}

// IsClean reports whether the transaction is active and has no staged writes,
// recorded reads, or active row locks.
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

// Savepoint records the current writes, reads, locks, and commit checks.
// Duplicate names shadow earlier savepoints.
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

func (ws *txnWorkspace) latestSavepoint(name string) int {
	if ws == nil {
		return -1
	}
	for i := len(ws.savepoints) - 1; i >= 0; i-- {
		if ws.savepoints[i].name == name {
			return i
		}
	}
	return -1
}

// RollbackTo undoes changes since the most recent matching savepoint.
// The named savepoint remains active and any nested savepoints are discarded.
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
	ws := t.ws
	idx := ws.latestSavepoint(name)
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
	ws := t.ws
	idx := ws.latestSavepoint(name)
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
		txnWorkspacePool.Put(t.ws)
		t.ws = nil
	}
	t.writeKeys = 0
	t.readKeys = 0
	t.lockKeys = 0
	t.lockLeaseUntil.Store(0)
	t.writeBytes = 0
}
