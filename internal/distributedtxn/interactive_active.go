package distributedtxn

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

type activeTxnEntry struct {
	txn    *InteractiveTxn
	readTS hlc.Timestamp
}

type activeTxnShard struct {
	mu sync.Mutex
	// Overflow to a flat table only when concurrent IDs share this shard.
	id    uint64
	first activeTxnEntry
	txns  u64Table[activeTxnEntry]
	_     [coordCacheLinePad]byte
}

// entries requires the caller to hold s.mu throughout iteration.
func (s *activeTxnShard) entries(yield func(uint64, activeTxnEntry) bool) {
	if s.first.txn != nil {
		yield(s.id, s.first)
		return
	}
	for i := range s.txns.slots {
		if !s.txns.slots[i].used {
			continue
		}
		if !yield(s.txns.slots[i].key, s.txns.slots[i].val) {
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
	entries u64Table[*inFlightCommitEntry]
	_       [coordCacheLinePad]byte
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
		entry = shard.txns.getOrZero(txnID)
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
		entry = shard.txns.getOrZero(txnID)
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

func (c *InteractiveCoordinator) registerActive(txnID uint64, tx *InteractiveTxn, readTS hlc.Timestamp) {
	shard := &c.activeShards[txnID&(activeTxnShards-1)]
	shard.mu.Lock()
	if shard.txns.len() == 0 {
		if shard.first.txn == nil || shard.id == txnID {
			shard.id, shard.first = txnID, activeTxnEntry{txn: tx, readTS: readTS}
			shard.mu.Unlock()
			return
		}
		shard.txns.set(shard.id, shard.first)
		shard.id, shard.first = 0, activeTxnEntry{}
	}
	shard.txns.set(txnID, activeTxnEntry{txn: tx, readTS: readTS})
	shard.mu.Unlock()
}

func (c *InteractiveCoordinator) updateActiveReadTS(txnID uint64, readTS hlc.Timestamp) {
	shard := &c.activeShards[txnID&(activeTxnShards-1)]
	shard.mu.Lock()
	if shard.id == txnID {
		shard.first.readTS = readTS
	} else if shard.txns.len() > 0 {
		if entry, ok := shard.txns.get(txnID); ok {
			entry.readTS = readTS
			shard.txns.set(txnID, entry)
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
	} else if shard.txns.len() > 0 {
		shard.txns.delete(txnID)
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
	shard.entries.set(txnID, &inFlightCommitEntry{})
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
	} else if shard.entries.len() > 0 {
		if entry := shard.entries.getOrZero(txnID); entry != nil {
			done = entry.done
			shard.entries.delete(txnID)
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
	present := shard.id == txnID || shard.entries.getOrZero(txnID) != nil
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
	} else if shard.entries.len() > 0 {
		if entry := shard.entries.getOrZero(conflictTxnID); entry != nil {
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
			n += shard.txns.len()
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
