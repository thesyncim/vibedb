package distributedtxn

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/cpu"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/hlc"
)

var (
	// ErrRowLocked is returned when a row lock cannot be acquired (NOWAIT or lock_timeout).
	ErrRowLocked = errors.New("distributed transaction row locked")

	// ErrDeadlockDetected is returned when Wait-Die or local cycle detection aborts a
	// lock acquisition to prevent a distributed deadlock (SQLSTATE 40P01).
	ErrDeadlockDetected = errors.New("distributed transaction deadlock detected")
)

// RowLockStrength classifies SQL row-level lock modes.
type RowLockStrength uint8

const (
	RowLockStrengthNone        RowLockStrength = 0
	RowLockStrengthKeyShare    RowLockStrength = 1
	RowLockStrengthShare       RowLockStrength = 2
	RowLockStrengthNoKeyUpdate RowLockStrength = 3
	RowLockStrengthUpdate      RowLockStrength = 4
)

// IsExclusive reports whether the lock strength conflicts with other writers and shared locks.
func (s RowLockStrength) IsExclusive() bool {
	return s == RowLockStrengthNoKeyUpdate || s == RowLockStrengthUpdate
}

// ConflictsWith reports whether a lock of strength s held by one transaction
// blocks another from taking requested, per PostgreSQL's "Conflicting
// Row-Level Locks" table.
func (s RowLockStrength) ConflictsWith(requested RowLockStrength) bool {
	return rowLockConflictTable[s&7]&(1<<(requested&7)) != 0
}

// rowLockConflictTable[held] has bit m set when held conflicts with strength m.
var rowLockConflictTable = [8]uint8{
	RowLockStrengthKeyShare:    1 << RowLockStrengthUpdate,
	RowLockStrengthShare:       1<<RowLockStrengthNoKeyUpdate | 1<<RowLockStrengthUpdate,
	RowLockStrengthNoKeyUpdate: 1<<RowLockStrengthShare | 1<<RowLockStrengthNoKeyUpdate | 1<<RowLockStrengthUpdate,
	RowLockStrengthUpdate:      1<<RowLockStrengthKeyShare | 1<<RowLockStrengthShare | 1<<RowLockStrengthNoKeyUpdate | 1<<RowLockStrengthUpdate,
}

// RowLockWaitMode controls contention behavior during lock acquisition.
type RowLockWaitMode uint8

const (
	RowLockWaitBlock      RowLockWaitMode = 0
	RowLockWaitNoWait     RowLockWaitMode = 1
	RowLockWaitSkipLocked RowLockWaitMode = 2
)

// RowLockHolderError is a refused acquire (ErrRowLocked or
// ErrDeadlockDetected) that names its blocking holder. Local is the
// holder's transaction ID when the participant proved the holder is a
// transaction of this coordinator: the waiter settles it inline once its
// idle window is spent. Otherwise Remote is the holder's 16-byte
// transaction ID, which another gateway owns: a participant that
// implements RowLockHolderSettler settles it through its replicated
// record once the record's recovery lease runs out. errors.Is matches
// Err.
type RowLockHolderError struct {
	Local  uint64
	Remote ID
	Err    error
}

// RowLockHolderSettler is an optional ParticipantRowLocker extension that
// settles a row-lock holder of another gateway. SettleRowLockHolder
// reports whether it settled holder and released its locks on groupID,
// so the acquire can retry at once; when it did not, recheck is the
// earliest time a settle could succeed (the holder's recovery lease
// expiry), or zero when only the holder's lock lease can free the rows.
type RowLockHolderSettler interface {
	SettleRowLockHolder(ctx context.Context, groupID uint64, holder ID) (settled bool, recheck time.Time)
}

func (e *RowLockHolderError) Error() string { return e.Err.Error() }
func (e *RowLockHolderError) Unwrap() error { return e.Err }

// DefaultRowLockLeaseTTL is the default shard-leader lock lease duration.
const DefaultRowLockLeaseTTL = 30 * time.Second

// RowLockAcquireRequest describes one shard-group lock acquisition batch.
type RowLockAcquireRequest struct {
	Keys          [][]byte
	Strength      RowLockStrength
	WaitMode      RowLockWaitMode
	HasPriorLocks bool
	LeaseTTL      time.Duration
	WaitTimeout   time.Duration
}

// RowLockResult reports the outcome of a shard-group row-lock RPC.
type RowLockResult struct {
	OwnerActive   bool
	Term          uint64
	KeyCount      int
	AcquiredCount int
	AcquiredMask  []byte
}

// Acquired reports whether request key index i was acquired or verified.
func (r RowLockResult) Acquired(i int) bool {
	if i < 0 || i >= r.KeyCount {
		return false
	}
	byteIdx := i >> 3
	if byteIdx >= len(r.AcquiredMask) {
		return false
	}
	return r.AcquiredMask[byteIdx]&(1<<(uint(i)&7)) != 0
}

// ParticipantRowLocker is an optional ParticipantStore extension implemented by
// shard participant backends that support distributed pessimistic row locks.
type ParticipantRowLocker interface {
	AcquireRowLocks(ctx context.Context, groupID uint64, txnID uint64, ownerTS hlc.Timestamp, req RowLockAcquireRequest) (RowLockResult, error)
	ReleaseRowLocks(ctx context.Context, groupID uint64, txnID uint64, keys [][]byte) error
	RenewRowLocks(ctx context.Context, groupID uint64, txnID uint64, leaseTTL time.Duration) (bool, error)
	VerifyRowLocks(ctx context.Context, groupID uint64, txnID uint64, keys [][]byte) (RowLockResult, error)
}

type stagedRowLock struct {
	key      arenaSpan
	strength RowLockStrength
	active   bool
}

type lockLogEntry struct {
	groupIdx     int
	lockIdx      int
	existed      bool
	prevStrength RowLockStrength
}

func (ws *txnWorkspace) findLock(g *txnGroupState, key []byte) int {
	if g.lockMap.active() {
		if idx, ok := g.lockMap.find(key, func(i int) []byte { return ws.slice(g.locks[i].key) }); ok && g.locks[idx].active {
			return idx
		}
		return -1
	}
	for i := range g.locks {
		if g.locks[i].active && bytes.Equal(ws.slice(g.locks[i].key), key) {
			return i
		}
	}
	return -1
}

func (ws *txnWorkspace) indexLock(g *txnGroupState, key []byte, lidx int) error {
	if g.lockMap.active() {
		return g.lockMap.insert(ws, key, lidx)
	}
	if len(g.locks) <= txnGroupLinearThreshold {
		return nil
	}
	for j := range g.locks {
		if g.locks[j].active {
			if err := g.lockMap.insert(ws, ws.slice(g.locks[j].key), j); err != nil {
				return err
			}
		}
	}
	return nil
}

// HasRowLocks reports whether this transaction currently holds any active row locks.
func (t *InteractiveTxn) HasRowLocks() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	has := t.lockKeys > 0
	t.mu.Unlock()
	return has
}

// LockLogLen returns the current length of the transaction's row-lock undo log,
// allowing callers to release newly acquired locks if a statement re-evaluation
// drops candidate rows without disturbing locks acquired by earlier statements.
func (t *InteractiveTxn) LockLogLen() int {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	n := 0
	if t.ws != nil {
		n = len(t.ws.lockLog)
	}
	t.mu.Unlock()
	return n
}

// LockedGroups returns a sorted slice of shard group IDs where this transaction
// currently holds at least one row lock.
func (t *InteractiveTxn) LockedGroups() []uint64 {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	groups := t.collectLockedGroupsLocked(nil)
	t.mu.Unlock()
	return groups
}

func (t *InteractiveTxn) collectLockedGroupsLocked(dst []uint64) []uint64 {
	if t.ws == nil || t.lockKeys == 0 {
		return dst
	}
	for i := range t.ws.groups {
		if t.ws.groups[i].activeLocks > 0 {
			dst = append(dst, t.ws.groups[i].groupID)
		}
	}
	if len(dst) > 1 {
		slices.Sort(dst)
	}
	return dst
}

// AcquireRowLocks acquires pessimistic row locks on keys in groupID for this transaction.
// Locks are recorded in the transaction's lock log so ROLLBACK TO SAVEPOINT, ROLLBACK,
// COMMIT, and coordinator reaping all release locks cleanly without leaks.
func (t *InteractiveTxn) AcquireRowLocks(
	ctx context.Context,
	groupID uint64,
	keys [][]byte,
	strength RowLockStrength,
	waitMode RowLockWaitMode,
	waitTimeout time.Duration,
) (RowLockResult, error) {
	defer t.exitOp(t.enterOp())
	if err := ctx.Err(); err != nil {
		return RowLockResult{}, err
	}
	if len(keys) == 0 {
		return RowLockResult{OwnerActive: true}, nil
	}
	if err := t.RenewRowLocksIfDue(ctx); err != nil {
		return RowLockResult{}, err
	}
	locker, ok := t.coord.cfg.Participants.(ParticipantRowLocker)
	if !ok {
		return RowLockResult{}, errors.New("participant store does not support distributed row locks")
	}

	t.mu.Lock()
	if err := t.checkActiveLocked(ctx); err != nil {
		t.mu.Unlock()
		return RowLockResult{}, err
	}
	t.touchActivityLocked()
	txnID := t.id
	ownerTS := t.readCut.ReadTS
	hasPriorLocks := t.lockKeys > 0
	t.mu.Unlock()

	// A blocking acquire first probes without waiting when idle expiry can
	// settle a holder of ours: a refusal names the holder, and one this
	// coordinator owns that sat idle past its timeout is settled here, so
	// the acquire never parks behind an abandoned transaction. A live
	// holder costs the one probe, then the acquire parks as asked.
	settler, canSettle := locker.(RowLockHolderSettler)
	probe := waitMode == RowLockWaitBlock && (t.coord.idleExpiryEnabled() || canSettle)
	leaseTTL := t.coord.rowLockLeaseTTL()
	var userDeadline time.Time
	if waitMode == RowLockWaitBlock && waitTimeout > 0 {
		userDeadline = t.coord.now().Add(waitTimeout)
	}
	var (
		res RowLockResult
		err error
		// holderDeadline is when the last holder a refusal named could
		// next be settled: its idle expiry if it is ours, its recovery
		// lease expiry if it is another gateway's. A park ends there, so
		// a waiter already parked notices the holder going stale with no
		// poll; zero when only the holder's release or lock lease can.
		holderDeadline time.Time
	)
	for {
		mode := waitMode
		if probe {
			mode = RowLockWaitNoWait
		}
		wait, parkBounded := waitTimeout, false
		if mode == RowLockWaitBlock {
			if wait, parkBounded, err = t.rowLockParkBound(ctx, userDeadline, holderDeadline, hasPriorLocks); err != nil {
				return RowLockResult{}, err
			}
		}
		sent := t.coord.now()
		res, err = locker.AcquireRowLocks(ctx, groupID, txnID, ownerTS, RowLockAcquireRequest{
			Keys:          keys,
			Strength:      strength,
			WaitMode:      mode,
			HasPriorLocks: hasPriorLocks,
			LeaseTTL:      leaseTTL,
			WaitTimeout:   wait,
		})
		if err == nil {
			if res.AcquiredCount > 0 && (!hasPriorLocks || t.lockLeaseUntil.Load() == 0) {
				t.lockLeaseUntil.Store(sent.Add(leaseTTL).UnixNano())
			}
			break
		}
		holderDeadline = time.Time{}
		var holder *RowLockHolderError
		if errors.As(err, &holder) {
			switch {
			case holder.Local != 0 && holder.Local != txnID:
				if t.coord.settleIdleExpiredOwner(ctx, holder.Local) {
					// Each settle unregisters one transaction, so this terminates.
					continue
				}
				holderDeadline = t.coord.idleDeadlineOf(holder.Local)
			case holder.Remote != (ID{}) && canSettle:
				settled, recheck := settler.SettleRowLockHolder(ctx, groupID, holder.Remote)
				if settled {
					continue
				}
				holderDeadline = recheck
			}
		}
		if probe && errors.Is(err, ErrRowLocked) {
			probe = false
			continue
		}
		if parkBounded && errors.Is(err, ErrRowLocked) && !errors.Is(err, ErrDeadlockDetected) {
			// The park ended at this transaction's own renewal point or at
			// the holder's settle point, not at the caller's lock timeout:
			// renew if due, settle if it can, and park again.
			continue
		}
		return RowLockResult{}, err
	}
	if res.AcquiredCount == 0 {
		return res, nil
	}

	t.mu.Lock()
	if activeErr := t.checkActiveLocked(ctx); activeErr != nil {
		t.mu.Unlock()
		// Transaction closed or expired while waiting for locks; immediately release.
		toRelease := make([][]byte, 0, res.AcquiredCount)
		for i, k := range keys {
			if res.Acquired(i) {
				toRelease = append(toRelease, k)
			}
		}
		if len(toRelease) > 0 {
			_ = locker.ReleaseRowLocks(context.WithoutCancel(ctx), groupID, txnID, toRelease)
		}
		return RowLockResult{}, activeErr
	}
	t.touchActivityLocked()
	ws := t.ensureWorkspaceLocked()
	gidx := ws.getOrCreateGroup(groupID)
	g := &ws.groups[gidx]
	for i, key := range keys {
		if !res.Acquired(i) {
			continue
		}
		lidx := ws.findLock(g, key)
		if lidx >= 0 {
			prev := g.locks[lidx].strength
			if strength > prev {
				g.locks[lidx].strength = strength
				ws.lockLog = append(ws.lockLog, lockLogEntry{
					groupIdx:     gidx,
					lockIdx:      lidx,
					existed:      true,
					prevStrength: prev,
				})
			}
			continue
		}
		span, spanErr := ws.appendBytes(key)
		if spanErr != nil {
			t.mu.Unlock()
			return res, spanErr
		}
		lidx = len(g.locks)
		g.locks = append(g.locks, stagedRowLock{
			key:      span,
			strength: strength,
			active:   true,
		})
		g.activeLocks++
		t.lockKeys++
		if idxErr := ws.indexLock(g, key, lidx); idxErr != nil {
			t.mu.Unlock()
			return res, idxErr
		}
		ws.lockLog = append(ws.lockLog, lockLogEntry{
			groupIdx: gidx,
			lockIdx:  lidx,
			existed:  false,
		})
	}
	t.mu.Unlock()
	return res, nil
}

// ReleaseRowLocksSince releases specific keys in groupID ONLY if they were newly
// acquired after sinceLockLogLen (preserving any lock already held by an earlier
// statement in this transaction).
func (t *InteractiveTxn) ReleaseRowLocksSince(ctx context.Context, sinceLockLogLen int, groupID uint64, keys [][]byte) error {
	defer t.exitOp(t.enterOp())
	if len(keys) == 0 {
		return nil
	}
	locker, ok := t.coord.cfg.Participants.(ParticipantRowLocker)
	if !ok {
		return nil
	}
	var keySet bytemap.Set
	keySet.Reserve(len(keys))
	for _, k := range keys {
		keySet.Add(k)
	}

	t.mu.Lock()
	if err := t.checkActiveLocked(ctx); err != nil {
		t.mu.Unlock()
		return err
	}
	if t.ws == nil || sinceLockLogLen < 0 || sinceLockLogLen >= len(t.ws.lockLog) {
		t.mu.Unlock()
		return nil
	}
	ws := t.ws
	gidx := ws.findGroup(groupID)
	if gidx < 0 {
		t.mu.Unlock()
		return nil
	}
	g := &ws.groups[gidx]
	txnID := t.id

	var toRelease [][]byte
	for i := len(ws.lockLog) - 1; i >= sinceLockLogLen; i-- {
		entry := ws.lockLog[i]
		if entry.groupIdx != gidx || entry.existed {
			continue
		}
		if entry.lockIdx < 0 || entry.lockIdx >= len(g.locks) || !g.locks[entry.lockIdx].active {
			continue
		}
		kBytes := ws.slice(g.locks[entry.lockIdx].key)
		if !keySet.Has(kBytes) {
			continue
		}
		toRelease = append(toRelease, bytes.Clone(kBytes))
		if g.lockMap.active() {
			_ = g.lockMap.remove(kBytes, entry.lockIdx)
		}
		g.locks[entry.lockIdx].active = false
		g.activeLocks--
		t.lockKeys--
	}
	t.mu.Unlock()

	if len(toRelease) == 0 {
		return nil
	}
	return locker.ReleaseRowLocks(context.WithoutCancel(ctx), groupID, txnID, toRelease)
}

// rowLockLeaseWindow is how long a row lock must outlive the holder's last
// activity: the idle timeout, after which the transaction is expired
// anyway, or DefaultRowLockLeaseTTL when idle expiry is off. A holder whose
// gateway died is freed once it passes, by the shard's waiters, inline.
func (c *InteractiveCoordinator) rowLockLeaseWindow() time.Duration {
	if c.cfg.IdleTimeout > 0 {
		return c.cfg.IdleTimeout
	}
	return DefaultRowLockLeaseTTL
}

// rowLockLeaseTTL is the lease each acquire and renewal asks for: the
// window plus a quarter, so a renewal is due once per quarter window of
// activity and never per statement.
func (c *InteractiveCoordinator) rowLockLeaseTTL() time.Duration {
	w := c.rowLockLeaseWindow()
	return w + w/4
}

// RenewRowLocksIfDue renews this transaction's row-lock leases inline when
// what is left of the shortest one no longer covers a full lease window
// from now. Callers touch it at the end of each statement, where the idle
// window restarts, and at the start of each read, scan page and lock call,
// so a lock outlives the holder's idle window with no timer: there is no
// renewal goroutine. It is one atomic load for a transaction without
// locks, and a clock read when nothing is due; only a due renewal
// allocates.
//
// A shard that no longer holds a lock (its lease lapsed, or a new leader
// dropped the lock table) is not an error here, as it never was for the
// renewal goroutine this replaces: commit checks each locked row's
// preimage by digest, so a row another transaction changed meanwhile
// fails the commit with a serialization failure.
func (t *InteractiveTxn) RenewRowLocksIfDue(ctx context.Context) error {
	if t == nil {
		return nil
	}
	until := t.lockLeaseUntil.Load()
	if until == 0 {
		return nil
	}
	c := t.coord
	if c == nil {
		return nil
	}
	if until-c.now().UnixNano() > int64(c.rowLockLeaseWindow()) {
		return nil
	}
	return t.renewRowLocksNow(ctx)
}

// renewRowLocksNow renews every locked group's lease. It ignores the
// caller's cancellation, since a statement that ends canceled still holds
// its transaction's locks, and gives up after a quarter window: the next
// touch finds the renewal due again.
func (t *InteractiveTxn) renewRowLocksNow(ctx context.Context) error {
	c := t.coord
	ttl := c.rowLockLeaseTTL()
	ctx, cancel := context.WithTimeout(settleContext(ctx), c.rowLockLeaseWindow()/4)
	defer cancel()
	sent := c.now()
	if _, err := t.RenewRowLocks(ctx, ttl); err != nil {
		if errors.Is(err, ErrTransactionExpired) {
			return err
		}
		return nil
	}
	for {
		cur := t.lockLeaseUntil.Load()
		if cur == 0 || t.lockLeaseUntil.CompareAndSwap(cur, sent.Add(ttl).UnixNano()) {
			return nil
		}
	}
}

// rowLockParkBound returns how long a blocking acquire may park: until the
// earliest of the caller's deadline, this transaction's own renewal point
// (a waiter that holds locks must renew them before its lease runs out)
// and holderDeadline, when the blocking holder could next be settled.
// parkBounded reports that the park ends before the caller's deadline, so
// the acquire renews or settles and parks again. A deadline, not a poll:
// a waiter whose holder releases first is woken by the shard at once.
func (t *InteractiveTxn) rowLockParkBound(
	ctx context.Context,
	userDeadline, holderDeadline time.Time,
	hasPriorLocks bool,
) (wait time.Duration, parkBounded bool, err error) {
	now := t.coord.now()
	if !userDeadline.IsZero() {
		wait = max(userDeadline.Sub(now), time.Millisecond)
	}
	bound := func(d time.Duration) {
		d = max(d, time.Millisecond)
		if wait == 0 || d < wait {
			wait, parkBounded = d, true
		}
	}
	if !holderDeadline.IsZero() {
		bound(holderDeadline.Sub(now))
	}
	if !hasPriorLocks {
		return wait, parkBounded, nil
	}
	if err := t.RenewRowLocksIfDue(ctx); err != nil {
		return 0, false, err
	}
	if until := t.lockLeaseUntil.Load(); until != 0 {
		bound(time.Duration(until-now.UnixNano()) - t.coord.rowLockLeaseWindow())
	}
	return wait, parkBounded, nil
}

// RenewRowLocks refreshes row-lock leases across all shard groups currently locked
// by this transaction. Returns false if any locked shard reports the lease was lost.
// Renewal keeps locks alive but is not progress: it never restarts the idle
// window, and an idle-expired transaction is settled (its locks released)
// instead of renewed, returning ErrTransactionExpired.
func (t *InteractiveTxn) RenewRowLocks(ctx context.Context, leaseTTL time.Duration) (bool, error) {
	if t == nil {
		return true, nil
	}
	defer t.exitMaintenance(t.enterOp())
	locker, ok := t.coord.cfg.Participants.(ParticipantRowLocker)
	if !ok {
		return true, nil
	}
	t.mu.Lock()
	if txnLifecycleState(t.state.Load()) != txnActive {
		t.mu.Unlock()
		return true, nil
	}
	if err := t.checkActiveLocked(ctx); errors.Is(err, ErrTransactionExpired) {
		t.mu.Unlock()
		return false, err
	}
	if t.lockKeys == 0 {
		t.mu.Unlock()
		return true, nil
	}
	txnID := t.id
	groups := t.collectLockedGroupsLocked(nil)
	t.mu.Unlock()

	if len(groups) == 0 {
		return true, nil
	}
	allActive := true
	for _, gid := range groups {
		active, err := locker.RenewRowLocks(ctx, gid, txnID, leaseTTL)
		if err != nil {
			return false, err
		}
		if !active {
			allActive = false
		}
	}
	return allActive, nil
}

// VerifyRowLocks verifies that all currently locked keys across every locked shard
// group remain actively held by this transaction on each shard leader.
func (t *InteractiveTxn) VerifyRowLocks(ctx context.Context) (bool, error) {
	if t == nil {
		return true, nil
	}
	defer t.exitOp(t.enterOp())
	locker, ok := t.coord.cfg.Participants.(ParticipantRowLocker)
	if !ok {
		return true, nil
	}
	type groupKeys struct {
		groupID uint64
		keys    [][]byte
	}
	t.mu.Lock()
	if txnLifecycleState(t.state.Load()) != txnActive {
		t.mu.Unlock()
		return true, nil
	}
	if err := t.checkActiveLocked(ctx); errors.Is(err, ErrTransactionExpired) {
		t.mu.Unlock()
		return false, err
	}
	if t.lockKeys == 0 || t.ws == nil {
		t.mu.Unlock()
		return true, nil
	}
	txnID := t.id
	var checks []groupKeys
	for i := range t.ws.groups {
		g := &t.ws.groups[i]
		if g.activeLocks == 0 {
			continue
		}
		keys := make([][]byte, 0, g.activeLocks)
		for j := range g.locks {
			if g.locks[j].active {
				keys = append(keys, bytes.Clone(t.ws.slice(g.locks[j].key)))
			}
		}
		if len(keys) > 0 {
			checks = append(checks, groupKeys{groupID: g.groupID, keys: keys})
		}
	}
	t.mu.Unlock()

	for _, chk := range checks {
		res, err := locker.VerifyRowLocks(ctx, chk.groupID, txnID, chk.keys)
		if err != nil {
			return false, err
		}
		if !res.OwnerActive || res.AcquiredCount != len(chk.keys) {
			return false, nil
		}
	}
	return true, nil
}

type groupReleaseBatch struct {
	groupID uint64
	keys    [][]byte
}

func (t *InteractiveTxn) undoLocksToLocked(targetLen int) []groupReleaseBatch {
	if t.ws == nil || targetLen >= len(t.ws.lockLog) {
		return nil
	}
	ws := t.ws
	var batches []groupReleaseBatch
	for i := len(ws.lockLog) - 1; i >= targetLen; i-- {
		entry := ws.lockLog[i]
		g := &ws.groups[entry.groupIdx]
		if entry.lockIdx < 0 || entry.lockIdx >= len(g.locks) {
			continue
		}
		if entry.existed {
			// Restore pre-savepoint strength locally (do not release key on shard
			// since an earlier statement before the savepoint still holds it).
			if g.locks[entry.lockIdx].active {
				g.locks[entry.lockIdx].strength = entry.prevStrength
			}
			continue
		}
		if !g.locks[entry.lockIdx].active {
			continue
		}
		kBytes := ws.slice(g.locks[entry.lockIdx].key)
		bidx := -1
		for j := range batches {
			if batches[j].groupID == g.groupID {
				bidx = j
				break
			}
		}
		if bidx < 0 {
			bidx = len(batches)
			batches = append(batches, groupReleaseBatch{groupID: g.groupID})
		}
		batches[bidx].keys = append(batches[bidx].keys, bytes.Clone(kBytes))
		if g.lockMap.active() {
			_ = g.lockMap.remove(kBytes, entry.lockIdx)
		}
		g.locks[entry.lockIdx].active = false
		if entry.lockIdx == len(g.locks)-1 {
			g.locks = g.locks[:entry.lockIdx]
		}
		g.activeLocks--
		t.lockKeys--
	}
	ws.lockLog = ws.lockLog[:targetLen]
	if len(batches) == 0 {
		return nil
	}
	if len(batches) > 1 {
		slices.SortFunc(batches, func(a, b groupReleaseBatch) int {
			switch {
			case a.groupID < b.groupID:
				return -1
			case a.groupID > b.groupID:
				return 1
			default:
				return 0
			}
		})
	}
	return batches
}

func (c *InteractiveCoordinator) releaseAllRowLocks(ctx context.Context, groups []uint64, txnID uint64) {
	if c == nil || len(groups) == 0 || txnID == 0 {
		return
	}
	locker, ok := c.cfg.Participants.(ParticipantRowLocker)
	if !ok {
		return
	}
	releaseCtx := context.WithoutCancel(ctx)
	if len(groups) == 1 {
		_ = locker.ReleaseRowLocks(releaseCtx, groups[0], txnID, nil)
		return
	}
	var wg sync.WaitGroup
	for _, gid := range groups {
		wg.Add(1)
		go func(groupID uint64) {
			defer wg.Done()
			_ = locker.ReleaseRowLocks(releaseCtx, groupID, txnID, nil)
		}(gid)
	}
	wg.Wait()
}

func (c *InteractiveCoordinator) releaseRowLocksNotIn(ctx context.Context, lockedGroups, excludeGroups []uint64, txnID uint64) {
	if len(lockedGroups) == 0 {
		return
	}
	if len(excludeGroups) == 0 {
		c.releaseAllRowLocks(ctx, lockedGroups, txnID)
		return
	}
	var remaining []uint64
	for _, gid := range lockedGroups {
		if !slices.Contains(excludeGroups, gid) {
			remaining = append(remaining, gid)
		}
	}
	if len(remaining) > 0 {
		c.releaseAllRowLocks(ctx, remaining, txnID)
	}
}

// --- MemoryParticipantStore implementation of ParticipantRowLocker ---

var _ ParticipantRowLocker = (*MemoryParticipantStore)(nil)

type memRowLockHolder struct {
	txnID    uint64
	ownerTS  hlc.Timestamp
	strength RowLockStrength
	expires  time.Time
}

type memRowLockSlot struct {
	holders   []memRowLockHolder
	holderBuf [1]memRowLockHolder
	waiters   []*memRowLockWaiter
}

type memRowLockWaiter struct {
	txnID    uint64
	ownerTS  hlc.Timestamp
	strength RowLockStrength
	wake     chan struct{}
}

const (
	memRowLockShardCount = 16
	memRowLockShardMask  = memRowLockShardCount - 1
)

func hashLockKeyBytes(k []byte) int {
	var h uint32 = 2166136261
	for _, b := range k {
		h ^= uint32(b)
		h *= 16777619
	}
	return int(h & memRowLockShardMask)
}

const (
	memRowLockPoolMax   = 128
	memRowLockKeyCapMax = 16
)

type memRowLockShard struct {
	mu          sync.Mutex
	slots       *bytemap.Table[*memRowLockSlot]
	ownerKeys   map[uint64]*bytemap.OrderedSlab // pointer-free key slabs per txn
	slotPool    []*memRowLockSlot
	slabPool    []*bytemap.OrderedSlab
	scratchSlab *bytemap.OrderedSlab
	_           cpu.CacheLinePad
}

func (sh *memRowLockShard) acquireSlotLocked() *memRowLockSlot {
	n := len(sh.slotPool)
	if n > 0 {
		slot := sh.slotPool[n-1]
		sh.slotPool[n-1] = nil
		sh.slotPool = sh.slotPool[:n-1]
		slot.holders = slot.holderBuf[:0]
		return slot
	}
	slot := new(memRowLockSlot)
	slot.holders = slot.holderBuf[:0]
	return slot
}

func (sh *memRowLockShard) releaseSlotLocked(key []byte, slot *memRowLockSlot, active *atomic.Int64) {
	sh.slots.Delete(key)
	active.Add(-1)
	if len(sh.slotPool) < memRowLockPoolMax && cap(slot.holders) <= 1 && cap(slot.waiters) == 0 {
		slot.holderBuf[0] = memRowLockHolder{}
		slot.holders = nil
		slot.waiters = nil
		sh.slotPool = append(sh.slotPool, slot)
	}
}

func (sh *memRowLockShard) releaseSlabLocked(slab *bytemap.OrderedSlab) {
	if slab == nil {
		return
	}
	if len(sh.slabPool) < memRowLockPoolMax && slab.Len() <= memRowLockKeyCapMax && slab.Bytes() <= 1024 {
		slab.Reset()
		sh.slabPool = append(sh.slabPool, slab)
	}
}

func (sh *memRowLockShard) appendOwnerKeyLocked(txnID uint64, key []byte) {
	slab := sh.ownerKeys[txnID]
	if slab == nil {
		if n := len(sh.slabPool); n > 0 {
			slab = sh.slabPool[n-1]
			sh.slabPool[n-1] = nil
			sh.slabPool = sh.slabPool[:n-1]
			slab.Reset()
		} else {
			slab = bytemap.NewOrderedSlab(2, max(len(key), 32))
		}
		sh.ownerKeys[txnID] = slab
	}
	slab.Append(key)
}

type memRowLockTable struct {
	active atomic.Int64
	_      cpu.CacheLinePad
	shards [memRowLockShardCount]memRowLockShard

	// waitMu guards wait-for edges for deadlock detection (rare contended path).
	// Lock order: ascending shard.mu, then waitMu.
	waitMu    sync.Mutex
	waitingOn map[uint64][]uint64
}

func newMemRowLockTable() *memRowLockTable {
	t := &memRowLockTable{
		waitingOn: make(map[uint64][]uint64),
	}
	for i := range t.shards {
		t.shards[i].slots = bytemap.NewTable[*memRowLockSlot](0)
		t.shards[i].ownerKeys = make(map[uint64]*bytemap.OrderedSlab)
	}
	return t
}

func memOwnerOlder(tsA hlc.Timestamp, idA uint64, tsB hlc.Timestamp, idB uint64) bool {
	if tsA != tsB {
		return tsA.Less(tsB)
	}
	return idA < idB
}

func (sh *memRowLockShard) removeOwnerKeyLocked(txnID uint64, key []byte) {
	slab := sh.ownerKeys[txnID]
	if slab == nil {
		return
	}
	n := slab.Len()
	if n == 0 {
		delete(sh.ownerKeys, txnID)
		sh.releaseSlabLocked(slab)
		return
	}
	if n == 1 {
		if bytes.Equal(slab.Get(0), key) {
			delete(sh.ownerKeys, txnID)
			sh.releaseSlabLocked(slab)
		}
		return
	}
	hit := -1
	for i := range n {
		if bytes.Equal(slab.Get(i), key) {
			hit = i
			break
		}
	}
	if hit < 0 {
		return
	}
	dst := sh.scratchSlab
	if dst == nil {
		dst = bytemap.NewOrderedSlab(n-1, slab.Bytes())
	} else {
		dst.Reset()
	}
	for i := range n {
		if i != hit {
			dst.Append(slab.Get(i))
		}
	}
	sh.ownerKeys[txnID] = dst
	slab.Reset()
	sh.scratchSlab = slab
}

func (sh *memRowLockShard) addOwnerKeyLocked(txnID uint64, key []byte) {
	slab := sh.ownerKeys[txnID]
	if slab != nil {
		for i := range slab.Len() {
			if bytes.Equal(slab.Get(i), key) {
				return
			}
		}
	}
	sh.appendOwnerKeyLocked(txnID, key)
}

func (t *memRowLockTable) reapSlotLocked(sh *memRowLockShard, key []byte, slot *memRowLockSlot, now time.Time) bool {
	if slot == nil {
		return true
	}
	n := 0
	removed := false
	for _, h := range slot.holders {
		if !h.expires.IsZero() && !now.Before(h.expires) {
			sh.removeOwnerKeyLocked(h.txnID, key)
			removed = true
			continue
		}
		slot.holders[n] = h
		n++
	}
	slot.holders = slot.holders[:n]
	if removed {
		t.wakeSlotWaitersLocked(slot)
	}
	if len(slot.holders) == 0 && len(slot.waiters) == 0 {
		sh.releaseSlotLocked(key, slot, &t.active)
		return true
	}
	return false
}

func (t *memRowLockTable) wakeSlotWaitersLocked(slot *memRowLockSlot) {
	for _, w := range slot.waiters {
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
}

func (t *memRowLockTable) slotConflictLocked(slot *memRowLockSlot, txnID uint64, strength RowLockStrength) (bool, memRowLockHolder) {
	if slot == nil || len(slot.holders) == 0 {
		return false, memRowLockHolder{}
	}
	for _, h := range slot.holders {
		if h.txnID != txnID && h.strength.ConflictsWith(strength) {
			return true, h
		}
	}
	return false, memRowLockHolder{}
}

func (t *memRowLockTable) wouldCycleWaitLocked(waiter uint64, blocker uint64) bool {
	if waiter == blocker {
		return true
	}
	var visitedBuf [16]uint64
	visitedLen := 0
	var visitedMap map[uint64]struct{}
	var stackBuf [16]uint64
	stack := stackBuf[:1]
	stack[0] = blocker
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if cur == waiter {
			return true
		}
		if visitedMap != nil {
			if _, seen := visitedMap[cur]; seen {
				continue
			}
			visitedMap[cur] = struct{}{}
		} else {
			seen := false
			for i := range visitedLen {
				if visitedBuf[i] == cur {
					seen = true
					break
				}
			}
			if seen {
				continue
			}
			if visitedLen < len(visitedBuf) {
				visitedBuf[visitedLen] = cur
				visitedLen++
			} else {
				visitedMap = make(map[uint64]struct{}, 32)
				for i := range visitedLen {
					visitedMap[visitedBuf[i]] = struct{}{}
				}
				visitedMap[cur] = struct{}{}
			}
		}
		for _, next := range t.waitingOn[cur] {
			stack = append(stack, next)
		}
	}
	return false
}

func (t *memRowLockTable) grantKeyLocked(sh *memRowLockShard, key []byte, txnID uint64, ownerTS hlc.Timestamp, strength RowLockStrength, expires time.Time) {
	slot, _ := sh.slots.Get(key)
	if slot == nil {
		slot = sh.acquireSlotLocked()
		sh.slots.Put(key, slot)
		t.active.Add(1)
	}
	for i := range slot.holders {
		if slot.holders[i].txnID == txnID {
			if strength > slot.holders[i].strength {
				slot.holders[i].strength = strength
			}
			slot.holders[i].expires = expires
			return
		}
	}
	slot.holders = append(slot.holders, memRowLockHolder{
		txnID:    txnID,
		ownerTS:  ownerTS,
		strength: strength,
		expires:  expires,
	})
	sh.addOwnerKeyLocked(txnID, key)
}

func (t *memRowLockTable) txnHasAnyLock(txnID uint64) bool {
	for i := range t.shards {
		sh := &t.shards[i]
		sh.mu.Lock()
		slab := sh.ownerKeys[txnID]
		has := slab != nil && slab.Len() > 0
		sh.mu.Unlock()
		if has {
			return true
		}
	}
	return false
}

func (t *memRowLockTable) lockShards(mask uint16) {
	for i := range memRowLockShardCount {
		if mask&(1<<uint(i)) != 0 {
			t.shards[i].mu.Lock()
		}
	}
}

func (t *memRowLockTable) unlockShards(mask uint16) {
	for i := memRowLockShardCount - 1; i >= 0; i-- {
		if mask&(1<<uint(i)) != 0 {
			t.shards[i].mu.Unlock()
		}
	}
}

func (s *MemoryParticipantStore) getOrCreateLockTable(g *memoryGroupStore) *memRowLockTable {
	if lt := g.locks.Load(); lt != nil {
		return lt
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if lt := g.locks.Load(); lt != nil {
		return lt
	}
	lt := newMemRowLockTable()
	g.locks.Store(lt)
	return lt
}

func (s *MemoryParticipantStore) getLockTable(g *memoryGroupStore) *memRowLockTable {
	return g.locks.Load()
}

// AcquireRowLocks implements ParticipantRowLocker on MemoryParticipantStore.
func (s *MemoryParticipantStore) AcquireRowLocks(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	ownerTS hlc.Timestamp,
	req RowLockAcquireRequest,
) (RowLockResult, error) {
	if err := ctx.Err(); err != nil {
		return RowLockResult{}, err
	}
	if len(req.Keys) == 0 {
		return RowLockResult{OwnerActive: true}, nil
	}
	leaseTTL := req.LeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = DefaultRowLockLeaseTTL
	}
	g := s.getOrCreateGroup(groupID)
	lt := s.getOrCreateLockTable(g)

	var (
		uniqueKeys [][]byte
		singleKey  [1][]byte
		shardMask  uint16
	)
	if len(req.Keys) == 1 {
		singleKey[0] = req.Keys[0]
		uniqueKeys = singleKey[:]
		shardMask = 1 << uint(hashLockKeyBytes(req.Keys[0]))
	} else {
		// Deduplicate and canonicalize keys while computing touched shard mask.
		uniqueKeys = make([][]byte, len(req.Keys))
		for i, k := range req.Keys {
			uniqueKeys[i] = k
			shardMask |= 1 << uint(hashLockKeyBytes(k))
		}
		slices.SortFunc(uniqueKeys, bytes.Compare)
		out := 1
		for i := 1; i < len(uniqueKeys); i++ {
			if !bytes.Equal(uniqueKeys[i], uniqueKeys[out-1]) {
				uniqueKeys[out] = uniqueKeys[i]
				out++
			}
		}
		uniqueKeys = uniqueKeys[:out]
	}

	bitmapBytes := (len(req.Keys) + 7) / 8
	bitmap := make([]byte, bitmapBytes)

	if req.WaitMode == RowLockWaitSkipLocked {
		lt.lockShards(shardMask)
		now := time.Now()
		expires := now.Add(leaseTTL)
		if len(uniqueKeys) == 1 {
			k := uniqueKeys[0]
			sh := &lt.shards[hashLockKeyBytes(k)]
			slot, _ := sh.slots.Get(k)
			lt.reapSlotLocked(sh, k, slot, now)
			slot, _ = sh.slots.Get(k)
			conflict, _ := lt.slotConflictLocked(slot, txnID, req.Strength)
			count := 0
			if !conflict {
				lt.grantKeyLocked(sh, k, txnID, ownerTS, req.Strength, expires)
				count = 1
			}
			lt.unlockShards(shardMask)
			if count == 1 {
				for i := range req.Keys {
					bitmap[i>>3] |= 1 << (uint(i) & 7)
				}
				count = len(req.Keys)
			}
			return RowLockResult{
				OwnerActive:   true,
				Term:          1,
				KeyCount:      len(req.Keys),
				AcquiredCount: count,
				AcquiredMask:  bitmap,
			}, nil
		}
		var acquiredSet bytemap.Set
		acquiredSet.Reserve(len(uniqueKeys))
		for _, k := range uniqueKeys {
			sh := &lt.shards[hashLockKeyBytes(k)]
			slot, _ := sh.slots.Get(k)
			lt.reapSlotLocked(sh, k, slot, now)
			slot, _ = sh.slots.Get(k)
			conflict, _ := lt.slotConflictLocked(slot, txnID, req.Strength)
			if conflict {
				continue
			}
			lt.grantKeyLocked(sh, k, txnID, ownerTS, req.Strength, expires)
			acquiredSet.Add(k)
		}
		lt.unlockShards(shardMask)
		count := 0
		for i, k := range req.Keys {
			if acquiredSet.Has(k) {
				bitmap[i>>3] |= 1 << (uint(i) & 7)
				count++
			}
		}
		return RowLockResult{
			OwnerActive:   true,
			Term:          1,
			KeyCount:      len(req.Keys),
			AcquiredCount: count,
			AcquiredMask:  bitmap,
		}, nil
	}

	var deadline time.Time
	if req.WaitTimeout > 0 {
		deadline = time.Now().Add(req.WaitTimeout)
	}
	if ctxDeadline, ok := ctx.Deadline(); ok && (deadline.IsZero() || ctxDeadline.Before(deadline)) {
		deadline = ctxDeadline
	}

	for {
		lt.lockShards(shardMask)
		now := time.Now()
		expires := now.Add(leaseTTL)

		var (
			conflictKey      []byte
			conflictShardIdx int
			conflictFound    bool
			conflictHolders  []memRowLockHolder
			earliestExpiry   time.Time
		)
		for _, k := range uniqueKeys {
			si := hashLockKeyBytes(k)
			sh := &lt.shards[si]
			slot, _ := sh.slots.Get(k)
			lt.reapSlotLocked(sh, k, slot, now)
			slot, _ = sh.slots.Get(k)
			if slot == nil {
				continue
			}
			conflict, _ := lt.slotConflictLocked(slot, txnID, req.Strength)
			if !conflict {
				continue
			}
			conflictKey = k
			conflictShardIdx = si
			conflictFound = true
			for _, h := range slot.holders {
				if h.txnID == txnID {
					continue
				}
				if h.strength.ConflictsWith(req.Strength) {
					conflictHolders = append(conflictHolders, h)
					if !h.expires.IsZero() && (earliestExpiry.IsZero() || h.expires.Before(earliestExpiry)) {
						earliestExpiry = h.expires
					}
				}
			}
			break
		}

		if !conflictFound {
			for _, k := range uniqueKeys {
				sh := &lt.shards[hashLockKeyBytes(k)]
				lt.grantKeyLocked(sh, k, txnID, ownerTS, req.Strength, expires)
			}
			lt.unlockShards(shardMask)
			for i := range req.Keys {
				bitmap[i>>3] |= 1 << (uint(i) & 7)
			}
			return RowLockResult{
				OwnerActive:   true,
				Term:          1,
				KeyCount:      len(req.Keys),
				AcquiredCount: len(req.Keys),
				AcquiredMask:  bitmap,
			}, nil
		}

		if req.WaitMode == RowLockWaitNoWait {
			lt.unlockShards(shardMask)
			if len(conflictHolders) != 0 {
				return RowLockResult{}, &RowLockHolderError{Local: conflictHolders[0].txnID, Err: ErrRowLocked}
			}
			return RowLockResult{}, ErrRowLocked
		}

		lt.unlockShards(shardMask)

		// Local cycle check + cross-shard Wait-Die when requester already holds locks.
		hasPrior := req.HasPriorLocks || lt.txnHasAnyLock(txnID)
		lt.waitMu.Lock()
		for _, h := range conflictHolders {
			if lt.wouldCycleWaitLocked(txnID, h.txnID) {
				lt.waitMu.Unlock()
				return RowLockResult{}, ErrDeadlockDetected
			}
			if hasPrior && !memOwnerOlder(ownerTS, txnID, h.ownerTS, h.txnID) {
				lt.waitMu.Unlock()
				return RowLockResult{}, ErrDeadlockDetected
			}
		}
		lt.waitMu.Unlock()

		// Re-lock conflict shard and register waiter (lock order: shard.mu, then waitMu).
		cSh := &lt.shards[conflictShardIdx]
		cSh.mu.Lock()
		curSlot, _ := cSh.slots.Get(conflictKey)
		stillConflict, _ := lt.slotConflictLocked(curSlot, txnID, req.Strength)
		if !stillConflict || curSlot == nil {
			cSh.mu.Unlock()
			continue
		}
		w := &memRowLockWaiter{
			txnID:    txnID,
			ownerTS:  ownerTS,
			strength: req.Strength,
			wake:     make(chan struct{}, 1),
		}
		curSlot.waiters = append(curSlot.waiters, w)
		lt.waitMu.Lock()
		edges := lt.waitingOn[txnID]
		for _, h := range curSlot.holders {
			if h.txnID != txnID && h.strength.ConflictsWith(req.Strength) && !slices.Contains(edges, h.txnID) {
				edges = append(edges, h.txnID)
			}
		}
		if len(edges) > 0 {
			lt.waitingOn[txnID] = edges
		}
		lt.waitMu.Unlock()
		cSh.mu.Unlock()

		waitUntil := deadline
		if !earliestExpiry.IsZero() && (waitUntil.IsZero() || earliestExpiry.Before(waitUntil)) {
			waitUntil = earliestExpiry
		}

		var waitErr error
		if !waitUntil.IsZero() {
			rem := time.Until(waitUntil)
			if rem <= 0 {
				if !deadline.IsZero() && !time.Now().Before(deadline) {
					waitErr = ErrRowLocked
				}
			} else {
				timer := time.NewTimer(rem)
				select {
				case <-w.wake:
				case <-ctx.Done():
					waitErr = ctx.Err()
				case <-timer.C:
					if !deadline.IsZero() && !time.Now().Before(deadline) {
						waitErr = ErrRowLocked
					}
				}
				timer.Stop()
			}
		} else {
			select {
			case <-w.wake:
			case <-ctx.Done():
				waitErr = ctx.Err()
			}
		}

		// Cleanup waiter registration.
		cSh.mu.Lock()
		if curSlot, _ = cSh.slots.Get(conflictKey); curSlot != nil {
			for i, cand := range curSlot.waiters {
				if cand == w {
					curSlot.waiters = append(curSlot.waiters[:i], curSlot.waiters[i+1:]...)
					break
				}
			}
			if len(curSlot.holders) == 0 && len(curSlot.waiters) == 0 {
				cSh.slots.Delete(conflictKey)
				lt.active.Add(-1)
			}
		}
		lt.waitMu.Lock()
		delete(lt.waitingOn, txnID)
		lt.waitMu.Unlock()
		cSh.mu.Unlock()

		if waitErr != nil {
			if errors.Is(waitErr, context.DeadlineExceeded) && ctx.Err() == nil {
				return RowLockResult{}, ErrRowLocked
			}
			return RowLockResult{}, waitErr
		}
	}
}

// ReleaseRowLocks implements ParticipantRowLocker on MemoryParticipantStore.
func (s *MemoryParticipantStore) ReleaseRowLocks(_ context.Context, groupID uint64, txnID uint64, keys [][]byte) error {
	g := s.getGroup(groupID)
	if g == nil {
		return nil
	}
	lt := s.getLockTable(g)
	if lt == nil || lt.active.Load() == 0 {
		return nil
	}
	if len(keys) == 0 {
		for i := range lt.shards {
			sh := &lt.shards[i]
			sh.mu.Lock()
			lt.releaseShardAllLocked(sh, txnID)
			sh.mu.Unlock()
		}
		return nil
	}
	if len(keys) == 1 {
		sh := &lt.shards[hashLockKeyBytes(keys[0])]
		sh.mu.Lock()
		lt.releaseShardKeyLocked(sh, txnID, keys[0])
		sh.mu.Unlock()
		return nil
	}
	var shardMask uint16
	for _, k := range keys {
		shardMask |= 1 << uint(hashLockKeyBytes(k))
	}
	lt.lockShards(shardMask)
	for _, k := range keys {
		sh := &lt.shards[hashLockKeyBytes(k)]
		lt.releaseShardKeyLocked(sh, txnID, k)
	}
	lt.unlockShards(shardMask)
	return nil
}

func (t *memRowLockTable) releaseShardKeyLocked(sh *memRowLockShard, txnID uint64, k []byte) {
	slot, _ := sh.slots.Get(k)
	if slot != nil {
		n := 0
		for _, h := range slot.holders {
			if h.txnID == txnID {
				continue
			}
			slot.holders[n] = h
			n++
		}
		slot.holders = slot.holders[:n]
		t.wakeSlotWaitersLocked(slot)
		if len(slot.holders) == 0 && len(slot.waiters) == 0 {
			sh.releaseSlotLocked(k, slot, &t.active)
		}
	}
	sh.removeOwnerKeyLocked(txnID, k)
}

func (t *memRowLockTable) releaseAll(txnID uint64) {
	for i := range t.shards {
		sh := &t.shards[i]
		sh.mu.Lock()
		t.releaseShardAllLocked(sh, txnID)
		sh.mu.Unlock()
	}
}

func (t *memRowLockTable) releaseShardAllLocked(sh *memRowLockShard, txnID uint64) {
	slab := sh.ownerKeys[txnID]
	if slab == nil || slab.Len() == 0 {
		return
	}
	for i := range slab.Len() {
		k := slab.Get(i)
		slot, _ := sh.slots.Get(k)
		if slot == nil {
			continue
		}
		n := 0
		for _, h := range slot.holders {
			if h.txnID == txnID {
				continue
			}
			slot.holders[n] = h
			n++
		}
		slot.holders = slot.holders[:n]
		t.wakeSlotWaitersLocked(slot)
		if len(slot.holders) == 0 && len(slot.waiters) == 0 {
			sh.releaseSlotLocked(k, slot, &t.active)
		}
	}
	delete(sh.ownerKeys, txnID)
	sh.releaseSlabLocked(slab)
}

// RenewRowLocks implements ParticipantRowLocker on MemoryParticipantStore.
func (s *MemoryParticipantStore) RenewRowLocks(_ context.Context, groupID uint64, txnID uint64, leaseTTL time.Duration) (bool, error) {
	g := s.getGroup(groupID)
	if g == nil {
		return false, nil
	}
	lt := s.getLockTable(g)
	if lt == nil {
		return false, nil
	}
	if leaseTTL <= 0 {
		leaseTTL = DefaultRowLockLeaseTTL
	}
	now := time.Now()
	expires := now.Add(leaseTTL)
	active := false
	var keyBuf [64]byte
	for i := range lt.shards {
		sh := &lt.shards[i]
		sh.mu.Lock()
		slab := sh.ownerKeys[txnID]
		if slab == nil || slab.Len() == 0 {
			sh.mu.Unlock()
			continue
		}
		for idx := 0; idx < slab.Len(); {
			raw := slab.Get(idx)
			var k []byte
			if len(raw) <= len(keyBuf) {
				n := copy(keyBuf[:], raw)
				k = keyBuf[:n]
			} else {
				k = bytes.Clone(raw)
			}
			slot, _ := sh.slots.Get(k)
			before := slab.Len()
			lt.reapSlotLocked(sh, k, slot, now)
			slab = sh.ownerKeys[txnID]
			if slab == nil {
				break
			}
			if slab.Len() < before {
				continue
			}
			slot, _ = sh.slots.Get(k)
			if slot != nil {
				for j := range slot.holders {
					if slot.holders[j].txnID == txnID {
						slot.holders[j].expires = expires
						active = true
					}
				}
			}
			idx++
		}
		sh.mu.Unlock()
	}
	return active, nil
}

// VerifyRowLocks implements ParticipantRowLocker on MemoryParticipantStore.
func (s *MemoryParticipantStore) VerifyRowLocks(_ context.Context, groupID uint64, txnID uint64, keys [][]byte) (RowLockResult, error) {
	g := s.getGroup(groupID)
	if g == nil {
		return RowLockResult{KeyCount: len(keys)}, nil
	}
	lt := s.getLockTable(g)
	if lt == nil {
		return RowLockResult{KeyCount: len(keys)}, nil
	}
	var shardMask uint16
	for _, k := range keys {
		shardMask |= 1 << uint(hashLockKeyBytes(k))
	}
	lt.lockShards(shardMask)
	now := time.Now()
	bitmap := make([]byte, (len(keys)+7)/8)
	count := 0
	ownerActive := false
	for i, k := range keys {
		sh := &lt.shards[hashLockKeyBytes(k)]
		slot, _ := sh.slots.Get(k)
		lt.reapSlotLocked(sh, k, slot, now)
		slot, _ = sh.slots.Get(k)
		if slot == nil {
			continue
		}
		for _, h := range slot.holders {
			if h.txnID == txnID {
				bitmap[i>>3] |= 1 << (uint(i) & 7)
				count++
				ownerActive = true
				break
			}
		}
	}
	lt.unlockShards(shardMask)
	if !ownerActive {
		ownerActive = lt.txnHasAnyLock(txnID)
	}
	return RowLockResult{
		OwnerActive:   ownerActive,
		Term:          1,
		KeyCount:      len(keys),
		AcquiredCount: count,
		AcquiredMask:  bitmap,
	}, nil
}

// ReadLatest reads the latest committed value of key on groupID (checking own
// staged writes first) using a fresh coordinator ReadCut. Used after acquiring
// pessimistic row locks to implement READ COMMITTED re-evaluation and
// REPEATABLE READ/SERIALIZABLE concurrent-update detection.
func (t *InteractiveTxn) ReadLatest(ctx context.Context, groupID uint64, key []byte) (value []byte, found bool, versionTS hlc.Timestamp, err error) {
	defer t.exitOp(t.enterOp())
	if err := ctx.Err(); err != nil {
		return nil, false, hlc.Timestamp{}, err
	}
	if err := t.RenewRowLocksIfDue(ctx); err != nil {
		return nil, false, hlc.Timestamp{}, err
	}
	t.mu.Lock()
	if err := t.checkActiveLocked(ctx); err != nil {
		t.mu.Unlock()
		return nil, false, hlc.Timestamp{}, err
	}
	t.touchActivityLocked()
	// Own staged writes always win (read-your-writes).
	if t.ws != nil {
		if gidx := t.ws.findGroup(groupID); gidx >= 0 {
			g := &t.ws.groups[gidx]
			if widx := t.ws.findWrite(g, key); widx >= 0 {
				staged := g.writes.At(widx)
				if staged.op == WriteOpDelete {
					t.mu.Unlock()
					return nil, false, hlc.Timestamp{}, nil
				}
				val := bytes.Clone(t.ws.slice(staged.value))
				t.mu.Unlock()
				return val, true, hlc.Timestamp{}, nil
			}
		}
	}
	txnID := t.id
	t.mu.Unlock()

	intentRetries := 0
	for {
		nowTS := t.coord.cfg.Clock.Now()
		freshCut := hlc.ReadCut{ReadTS: nowTS, MaxTS: nowTS}
		res, readErr := t.coord.cfg.Participants.ReadMVCC(ctx, groupID, key, freshCut, txnID)
		if readErr != nil {
			return nil, false, hlc.Timestamp{}, readErr
		}
		if res.IntentConflict {
			if intentRetries < t.coord.cfg.IntentConflictRetries {
				resolved, resolveErr := t.coord.resolveConflictingIntent(ctx, groupID, res.ConflictTxnID, res.VersionTS, 0, true)
				if resolveErr != nil {
					return nil, false, hlc.Timestamp{}, resolveErr
				}
				if resolved {
					intentRetries++
					continue
				}
			}
			return nil, false, res.VersionTS, &WriteConflictError{
				GroupID:       groupID,
				Key:           bytes.Clone(key),
				ConflictTxnID: res.ConflictTxnID,
				ConflictTS:    res.VersionTS,
			}
		}
		if !res.VersionTS.IsEmpty() {
			t.coord.cfg.Clock.Absorb(res.VersionTS)
		}
		if !res.Found {
			return nil, false, res.VersionTS, nil
		}
		return bytes.Clone(res.Value), true, res.VersionTS, nil
	}
}

// ReadLatestBatchInto reports which of keys exist at the current latest visible
// state (reading own staged writes first, then one ReadMVCCBatch RPC), reusing
// scratch so a warmed call allocates nothing. Keys hitting an active intent
// conflict fall back to ReadLatest.
func (t *InteractiveTxn) ReadLatestBatchInto(ctx context.Context, groupID uint64, keys [][]byte, scratch *ScanScratch) ([]bool, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	if len(keys) == 1 {
		_, found, _, err := t.ReadLatest(ctx, groupID, keys[0])
		if err != nil {
			return nil, err
		}
		if scratch == nil {
			return []bool{found}, nil
		}
		scratch.found = append(scratch.found[:0], found)
		return scratch.found, nil
	}
	defer t.exitOp(t.enterOp())
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := t.RenewRowLocksIfDue(ctx); err != nil {
		return nil, err
	}
	var founds []bool
	if scratch == nil {
		founds = make([]bool, len(keys))
	} else {
		scratch.found = slices.Grow(scratch.found[:0], len(keys))[:len(keys)]
		founds = scratch.found
		clear(founds)
	}
	t.mu.Lock()
	if err := t.checkActiveLocked(ctx); err != nil {
		t.mu.Unlock()
		return nil, err
	}
	t.touchActivityLocked()
	var g *txnGroupState
	if t.ws != nil {
		if gidx := t.ws.findGroup(groupID); gidx >= 0 {
			g = &t.ws.groups[gidx]
		}
	}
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
	for i, key := range keys {
		if g != nil {
			if widx := t.ws.findWrite(g, key); widx >= 0 {
				founds[i] = g.writes.At(widx).op != WriteOpDelete
				continue
			}
		}
		remoteIdx = append(remoteIdx, i)
		remoteKeys = append(remoteKeys, key)
	}
	batchReader := t.coord.batchReader
	txnID := t.id
	t.mu.Unlock()

	if len(remoteKeys) == 0 {
		return founds, nil
	}
	if batchReader == nil || len(remoteKeys) == 1 {
		for j, idx := range remoteIdx {
			_, found, _, err := t.ReadLatest(ctx, groupID, remoteKeys[j])
			if err != nil {
				return nil, err
			}
			founds[idx] = found
		}
		return founds, nil
	}
	nowTS := t.coord.cfg.Clock.Now()
	freshCut := hlc.ReadCut{ReadTS: nowTS, MaxTS: nowTS}
	batchRes, err := batchReader.ReadMVCCBatch(ctx, groupID, remoteKeys, freshCut, txnID)
	if err != nil || len(batchRes) != len(remoteKeys) {
		if err != nil {
			return nil, err
		}
		return nil, ErrTxnClosed
	}
	var fallback []int
	for j, res := range batchRes {
		if res.IntentConflict {
			fallback = append(fallback, j)
			continue
		}
		if !res.VersionTS.IsEmpty() {
			t.coord.cfg.Clock.Absorb(res.VersionTS)
		}
		founds[remoteIdx[j]] = res.Found
	}
	for _, j := range fallback {
		_, found, _, err := t.ReadLatest(ctx, groupID, remoteKeys[j])
		if err != nil {
			return nil, err
		}
		founds[remoteIdx[j]] = found
	}
	return founds, nil
}

// AdvanceReadCut advances the transaction's ReadCut to at least minTS (or a fresh
// coordinator clock cut). Used in READ COMMITTED mode after waking from a row lock
// so subsequent writes against the newly observed committed row do not hit stale-snapshot
// write-write conflicts.
func (t *InteractiveTxn) AdvanceReadCut(minTS hlc.Timestamp) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if txnLifecycleState(t.state.Load()) != txnActive {
		return
	}
	if !minTS.IsEmpty() {
		t.coord.cfg.Clock.Absorb(minTS)
	}
	nextCut := t.coord.cfg.Clock.NewReadCut()
	if !minTS.IsEmpty() && nextCut.ReadTS.Less(minTS) {
		nextCut.ReadTS = minTS
		if nextCut.MaxTS.Less(minTS) {
			nextCut.MaxTS = minTS
		}
	}
	if t.readCut.ReadTS.Less(nextCut.ReadTS) {
		t.readCut = nextCut
		t.coord.updateActiveReadTS(t.id, t.readCut.ReadTS)
	}
}

// gateMemoryRowLocks ensures writes in StageIntents / CommitSingleGroup wait for
// conflicting pessimistic row locks held by other transactions without acquiring
// a persistent lock of their own.
func (s *MemoryParticipantStore) gateMemoryRowLocks(ctx context.Context, groupID uint64, txnID uint64, ownerTS hlc.Timestamp, intents []WriteIntent) error {
	if len(intents) == 0 {
		return nil
	}
	g := s.getGroup(groupID)
	if g == nil {
		return nil
	}
	lt := s.getLockTable(g)
	if lt == nil || lt.active.Load() == 0 {
		return nil
	}
	var shardMask uint16
	for i := range intents {
		shardMask |= 1 << uint(hashLockKeyBytes(intents[i].Key))
	}
	for {
		lt.lockShards(shardMask)
		now := time.Now()
		var (
			conflictKey      []byte
			conflictShardIdx int
			conflictFound    bool
			conflictHolders  []memRowLockHolder
			earliestExpiry   time.Time
		)
		for i := range intents {
			si := hashLockKeyBytes(intents[i].Key)
			sh := &lt.shards[si]
			slot, _ := sh.slots.Get(intents[i].Key)
			if slot == nil {
				continue
			}
			lt.reapSlotLocked(sh, intents[i].Key, slot, now)
			slot, _ = sh.slots.Get(intents[i].Key)
			if slot == nil {
				continue
			}
			conflict, _ := lt.slotConflictLocked(slot, txnID, RowLockStrengthUpdate)
			if !conflict {
				continue
			}
			conflictKey = intents[i].Key
			conflictShardIdx = si
			conflictFound = true
			for _, h := range slot.holders {
				if h.txnID == txnID {
					continue
				}
				conflictHolders = append(conflictHolders, h)
				if !h.expires.IsZero() && (earliestExpiry.IsZero() || h.expires.Before(earliestExpiry)) {
					earliestExpiry = h.expires
				}
			}
			break
		}
		lt.unlockShards(shardMask)
		if !conflictFound {
			return nil
		}
		hasPrior := lt.txnHasAnyLock(txnID)
		lt.waitMu.Lock()
		for _, h := range conflictHolders {
			if txnID != 0 && lt.wouldCycleWaitLocked(txnID, h.txnID) {
				lt.waitMu.Unlock()
				return ErrDeadlockDetected
			}
			if hasPrior && !memOwnerOlder(ownerTS, txnID, h.ownerTS, h.txnID) {
				lt.waitMu.Unlock()
				return ErrDeadlockDetected
			}
		}
		lt.waitMu.Unlock()

		cSh := &lt.shards[conflictShardIdx]
		cSh.mu.Lock()
		curSlot, _ := cSh.slots.Get(conflictKey)
		stillConflict, _ := lt.slotConflictLocked(curSlot, txnID, RowLockStrengthUpdate)
		if !stillConflict || curSlot == nil {
			cSh.mu.Unlock()
			continue
		}
		w := &memRowLockWaiter{
			txnID:    txnID,
			ownerTS:  ownerTS,
			strength: RowLockStrengthUpdate,
			wake:     make(chan struct{}, 1),
		}
		curSlot.waiters = append(curSlot.waiters, w)
		if txnID != 0 {
			lt.waitMu.Lock()
			edges := lt.waitingOn[txnID]
			for _, h := range curSlot.holders {
				if h.txnID != txnID && !slices.Contains(edges, h.txnID) {
					edges = append(edges, h.txnID)
				}
			}
			if len(edges) > 0 {
				lt.waitingOn[txnID] = edges
			}
			lt.waitMu.Unlock()
		}
		cSh.mu.Unlock()

		var waitErr error
		if !earliestExpiry.IsZero() {
			rem := time.Until(earliestExpiry)
			if rem > 0 {
				timer := time.NewTimer(rem)
				select {
				case <-w.wake:
				case <-ctx.Done():
					waitErr = ctx.Err()
				case <-timer.C:
				}
				timer.Stop()
			}
		} else {
			select {
			case <-w.wake:
			case <-ctx.Done():
				waitErr = ctx.Err()
			}
		}

		cSh.mu.Lock()
		if curSlot, _ = cSh.slots.Get(conflictKey); curSlot != nil {
			for i, cand := range curSlot.waiters {
				if cand == w {
					curSlot.waiters = append(curSlot.waiters[:i], curSlot.waiters[i+1:]...)
					break
				}
			}
			if len(curSlot.holders) == 0 && len(curSlot.waiters) == 0 {
				cSh.slots.Delete(conflictKey)
				lt.active.Add(-1)
			}
		}
		if txnID != 0 {
			lt.waitMu.Lock()
			delete(lt.waitingOn, txnID)
			lt.waitMu.Unlock()
		}
		cSh.mu.Unlock()

		if waitErr != nil {
			if errors.Is(waitErr, context.DeadlineExceeded) {
				return ErrRowLocked
			}
			return waitErr
		}
	}
}
