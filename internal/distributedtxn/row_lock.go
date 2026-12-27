package distributedtxn

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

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
