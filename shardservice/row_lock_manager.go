package shardservice

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/rowlock"
)

const (
	// MaxRowLocksPerGroup bounds memory per shard group.
	MaxRowLocksPerGroup = 65536

	// MaxRowLocksTotal bounds aggregate active row-lock slots across all groups.
	MaxRowLocksTotal = 262144

	rowLockLazySweepMask = 255
)

var (
	// ErrRowLocked is returned when a row lock cannot be acquired due to NOWAIT
	// or wait-timeout expiration (PostgreSQL SQLSTATE 55P03).
	ErrRowLocked = errors.New("shardservice: could not obtain lock on row")

	// ErrRowLockDeadlock is returned when local wait-for cycle detection or
	// cross-shard Wait-Die aborts a conflicting lock request (SQLSTATE 40P01).
	ErrRowLockDeadlock = errors.New("shardservice: deadlock detected")

	// ErrRowLockStaleTerm is returned when a request's Raft term is older than
	// the shard leader's active lock table term.
	ErrRowLockStaleTerm = errors.New("shardservice: row lock term is stale")

	// ErrRowLockLimit is returned when acquiring new locks would exceed bounded
	// lock-table capacity.
	ErrRowLockLimit = errors.New("shardservice: row lock table capacity reached")

	// ErrRowLockInvalid is returned when a row-lock request payload is malformed.
	ErrRowLockInvalid = errors.New("shardservice: invalid row lock request")
)

type groupLockEntry struct {
	key   raftmember.GroupKey
	table *groupLockTable
}

type groupLockMap struct {
	entries []groupLockEntry
	mask    uint64
}

func mix64(h uint64) uint64 {
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	return h ^ (h >> 31)
}

func hashGroupKey64(k raftmember.GroupKey) uint64 {
	return mix64(binary.LittleEndian.Uint64(k.GroupID[0:8]) ^
		(binary.LittleEndian.Uint64(k.GroupID[8:16]) * 0x9e3779b97f4a7c15) ^
		binary.LittleEndian.Uint64(k.ShardIncarnation[0:8]) ^
		(k.TopologyRecoveryEpoch * 0xbf58476d1ce4e5b9))
}

func buildGroupLockMap(items []groupLockEntry) *groupLockMap {
	if len(items) == 0 {
		return nil
	}
	need := len(items) * 2
	if need < 8 {
		need = 8
	}
	capPow2 := 1 << bits.Len(uint(need-1))
	entries := make([]groupLockEntry, capPow2)
	mask := uint64(capPow2 - 1)
	for _, item := range items {
		idx := hashGroupKey64(item.key) & mask
		for entries[idx].table != nil {
			idx = (idx + 1) & mask
		}
		entries[idx] = item
	}
	return &groupLockMap{entries: entries, mask: mask}
}

func (m *groupLockMap) get(group raftmember.GroupKey) *groupLockTable {
	if m == nil || len(m.entries) == 0 {
		return nil
	}
	idx := hashGroupKey64(group) & m.mask
	for {
		e := &m.entries[idx]
		if e.table == nil {
			return nil
		}
		if e.key == group {
			return e.table
		}
		idx = (idx + 1) & m.mask
	}
}

// RowLockManager manages in-memory, Raft-term-fenced pessimistic row locks on
// one ReplicatedServer shard process.
//
// Group lookups use a wait-free RCU snapshot (atomic.Pointer) over a flat
// open-addressed table, and each group's lock table is partitioned across 16
// cache-line-padded shards. When no row locks are active, GateWrite performs a
// single atomic load and allocates zero bytes (0 B/op, 0 allocs/op).
type RowLockManager struct {
	totalActive atomic.Int64
	groupsMu    sync.Mutex
	groups      []groupLockEntry
	groupsSnap  atomic.Pointer[groupLockMap]
	nowFn       atomic.Pointer[func() time.Time]
}

// NewRowLockManager creates a new shard-leader RowLockManager.
func NewRowLockManager() *RowLockManager {
	return &RowLockManager{}
}

// SetClock overrides the clock used for lease expiry (intended for tests).
func (m *RowLockManager) SetClock(nowFn func() time.Time) {
	if m == nil {
		return
	}
	if nowFn == nil {
		m.nowFn.Store(nil)
		return
	}
	f := nowFn
	m.nowFn.Store(&f)
}

func (m *RowLockManager) now() time.Time {
	if fn := m.nowFn.Load(); fn != nil {
		return (*fn)()
	}
	return time.Now()
}

// ActiveCount returns the total number of active row-lock slots across all groups.
func (m *RowLockManager) ActiveCount() int64 {
	if m == nil {
		return 0
	}
	return m.totalActive.Load()
}

func (m *RowLockManager) getGroup(group raftmember.GroupKey) *groupLockTable {
	return m.groupsSnap.Load().get(group)
}

func (m *RowLockManager) getOrCreateGroup(group raftmember.GroupKey, term uint64) *groupLockTable {
	if gt := m.getGroup(group); gt != nil {
		return gt
	}
	m.groupsMu.Lock()
	defer m.groupsMu.Unlock()
	for i := range m.groups {
		if m.groups[i].key == group {
			return m.groups[i].table
		}
	}
	gt := newGroupLockTable(term)
	m.groups = append(m.groups, groupLockEntry{key: group, table: gt})
	m.groupsSnap.Store(buildGroupLockMap(m.groups))
	return gt
}

// DropGroup immediately discards all row locks held for group and wakes any
// blocked waiters.
func (m *RowLockManager) DropGroup(group raftmember.GroupKey) {
	if m == nil {
		return
	}
	gt := m.getGroup(group)
	if gt == nil {
		return
	}
	const allShards = uint16((1 << rowLockShards) - 1)
	gt.lockShards(allShards)
	retired := m.dropAllShardsLocked(gt, gt.term.Load()+1, nil)
	gt.unlockShards(allShards)
	gt.waitMu.Lock()
	gt.waitingOn.clear()
	gt.waitMu.Unlock()
	gt.retireOwnerLeases(retired)
}

// DropBelowTerm immediately drops all locks on group if its stored term is
// strictly below newTerm.
func (m *RowLockManager) DropBelowTerm(group raftmember.GroupKey, newTerm uint64) {
	if m == nil || newTerm == 0 {
		return
	}
	gt := m.getGroup(group)
	if gt == nil || gt.term.Load() >= newTerm {
		return
	}
	m.advanceGroupTerm(gt, newTerm)
}

func (m *RowLockManager) advanceGroupTerm(gt *groupLockTable, newTerm uint64) {
	const allShards = uint16((1 << rowLockShards) - 1)
	gt.lockShards(allShards)
	var retired []*rowLockOwnerLease
	changed := gt.shards[0].term < newTerm
	if changed {
		retired = m.dropAllShardsLocked(gt, newTerm, nil)
	}
	gt.unlockShards(allShards)
	if changed {
		gt.waitMu.Lock()
		gt.waitingOn.clear()
		gt.waitMu.Unlock()
		gt.retireOwnerLeases(retired)
	}
}

func (m *RowLockManager) dropAllShardsLocked(gt *groupLockTable, nextTerm uint64, retired []*rowLockOwnerLease) []*rowLockOwnerLease {
	for i := range gt.shards {
		sh := &gt.shards[i]
		for rel := range sh.byRel {
			if tbl := sh.byRel[rel]; tbl != nil {
				tbl.Iterate(func(_ []byte, idx uint32) bool {
					sh.slots[idx].notifyWaiters()
					return true
				})
				tbl.Reset()
			}
		}
		clear(sh.slots)
		sh.slots = sh.slots[:0]
		sh.freeSlots = sh.freeSlots[:0]
		for i := range sh.ownerLocks.slots {
			s := &sh.ownerLocks.slots[i]
			if s.state != ownerSlotOccupied {
				continue
			}
			entry := s.val
			if n := len(entry.locks); n > 0 {
				if entry.lease.state.Add(-int64(n)) == 0 {
					retired = append(retired, entry.lease)
				}
			}
			sh.deleteOwnerEntryLocked(s.key, entry)
		}
		if prev := sh.active.Swap(0); prev != 0 {
			gt.activeCount.Add(-prev)
			m.totalActive.Add(-prev)
		}
		sh.term = nextTerm
	}
	gt.term.Store(nextTerm)
	return retired
}

func effectiveLeaseTTL(ms uint32) time.Duration {
	return rowlock.LeaseTTL(time.Duration(ms) * time.Millisecond)
}

// ReapExpired sweeps all expired lock owners across all shard groups at now
// and returns the number of expired owner-shard entries reclaimed.
func (m *RowLockManager) ReapExpired(now time.Time) int {
	if m == nil || m.totalActive.Load() == 0 {
		return 0
	}
	if now.IsZero() {
		now = m.now()
	}
	snap := m.groupsSnap.Load()
	if snap == nil || len(snap.entries) == 0 {
		return 0
	}
	nowNs := timeToUnixNano(now)
	reaped := 0
	var retiredBuf [8]*rowLockOwnerLease
	for _, entry := range snap.entries {
		gt := entry.table
		if gt == nil || gt.activeCount.Load() == 0 {
			continue
		}
		for i := range gt.shards {
			sh := &gt.shards[i]
			if sh.active.Load() == 0 {
				continue
			}
			sh.mu.Lock()
			n, retired := m.sweepExpiredInShardLocked(gt, sh, nowNs, retiredBuf[:0])
			sh.mu.Unlock()
			reaped += n
			if len(retired) > 0 {
				gt.retireOwnerLeases(retired)
			}
		}
	}
	return reaped
}

type sortedLockKey struct {
	key       []byte
	origIndex int
	rel       replication.RelationID
	shard     uint8
	sameAsPrv bool
}

func sortRowLockKeys(keys []ReplicatedRowLockKey, buf []sortedLockKey) []sortedLockKey {
	n := len(keys)
	if cap(buf) >= n {
		buf = buf[:n]
	} else {
		buf = make([]sortedLockKey, n)
	}
	for i := 0; i < n; i++ {
		buf[i] = sortedLockKey{
			rel:       keys[i].Relation,
			key:       keys[i].Key,
			origIndex: i,
		}
	}
	if n > 1 {
		slices.SortFunc(buf, func(a, b sortedLockKey) int {
			if a.rel < b.rel {
				return -1
			}
			if a.rel > b.rel {
				return 1
			}
			if cmp := bytes.Compare(a.key, b.key); cmp != 0 {
				return cmp
			}
			if a.origIndex < b.origIndex {
				return -1
			}
			return 1
		})
		for i := 1; i < n; i++ {
			if buf[i].rel == buf[i-1].rel && bytes.Equal(buf[i].key, buf[i-1].key) {
				buf[i].sameAsPrv = true
			}
		}
	}
	return buf
}

// Acquire acquires row locks for req on (group, term).
func (m *RowLockManager) Acquire(
	ctx context.Context,
	group raftmember.GroupKey,
	term uint64,
	req ReplicatedRowLockRequest,
) (ReplicatedRowLockResultValue, error) {
	if m == nil || term == 0 {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	if _, err := req.validatedSize(); err != nil || req.Action != RowLockActionAcquire {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	if err := ctx.Err(); err != nil {
		return ReplicatedRowLockResultValue{}, err
	}

	leaseTTL := effectiveLeaseTTL(req.LeaseTTLMs)
	var waitDeadline time.Time
	if req.WaitMode == RowLockWaitBlock && req.WaitTimeoutMs > 0 {
		waitDeadline = m.now().Add(time.Duration(req.WaitTimeoutMs) * time.Millisecond)
	}

	var sortBuf [16]sortedLockKey
	sorted := sortRowLockKeys(req.Keys, sortBuf[:0])
	var shardMask uint16
	for i := range sorted {
		if !sorted[i].sameAsPrv {
			sorted[i].shard = uint8(hashRowLockKey(sorted[i].rel, sorted[i].key))
			shardMask |= 1 << sorted[i].shard
		}
	}
	firstShardIdx := bits.TrailingZeros16(shardMask)
	bitmapLen := rowlock.BitmapBytes(len(req.Keys))
	bitmap := make([]byte, bitmapLen)

	gt := m.getOrCreateGroup(group, term)
	if gt.term.Load() > term {
		return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
	}

	var retiredBuf [8]*rowLockOwnerLease
	var blockersBuf [8]RowLockOwnerID
	waitExpired := false
	for {
		if err := ctx.Err(); err != nil {
			return ReplicatedRowLockResultValue{}, err
		}
		now := m.now()
		nowNs := timeToUnixNano(now)
		expiryNs := timeToUnixNano(now.Add(leaseTTL))
		lease := gt.getOrCreateOwnerLease(req.OwnerID, req.OwnerTS, req.OwnerTag, expiryNs)
		if lease.state.Load() > 0 && nowNs >= lease.expiresAt.Load() && uint16(lease.shardMask.Load()) != 0 {
			// Do not resurrect an owner's already-expired locks on other keys
			// by refreshing its lease on a new Acquire.
			m.releaseOwnerAll(gt, req.OwnerID)
			continue
		}

		gt.lockShards(shardMask)
		firstSh := &gt.shards[firstShardIdx]
		if firstSh.term < term {
			gt.unlockShards(shardMask)
			m.advanceGroupTerm(gt, term)
			continue
		}
		if firstSh.term > term {
			gt.unlockShards(shardMask)
			gt.tryRetireOwnerLease(lease)
			return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
		}

		retired := retiredBuf[:0]
		firstSh.opCounter++
		if firstSh.opCounter&rowLockLazySweepMask == 0 {
			for sm := shardMask; sm != 0; sm &= sm - 1 {
				sh := &gt.shards[bits.TrailingZeros16(sm)]
				_, retired = m.sweepExpiredInShardLocked(gt, sh, nowNs, retired)
			}
		}

		// Reap expired holders on every key in this batch first.
		for i := range sorted {
			item := &sorted[i]
			if item.sameAsPrv {
				continue
			}
			sh := &gt.shards[item.shard]
			if slot := sh.lookupSlotLocked(item.rel, item.key); slot != nil {
				retired = m.reapSlotExpiredInShardLocked(gt, sh, slot, nowNs, retired)
			}
		}

		if req.WaitMode == RowLockWaitSkipLocked {
			if !lease.tryAcquireRef() {
				gt.unlockShards(shardMask)
				gt.retireOwnerLeases(retired)
				continue
			}
			clear(bitmap)
			var acquired uint16
			var lastGranted bool
			grantedAny := false
			for i := range sorted {
				item := sorted[i]
				if item.sameAsPrv {
					if lastGranted {
						rowlock.SetAcquired(bitmap, item.origIndex)
						acquired++
					}
					continue
				}
				lastGranted = false
				sh := &gt.shards[item.shard]
				slot := sh.lookupSlotLocked(item.rel, item.key)
				if slot != nil && !slot.canAcquire(req.OwnerID, req.Strength) {
					continue
				}
				if slot == nil && (gt.activeCount.Load() >= MaxRowLocksPerGroup || m.totalActive.Load() >= MaxRowLocksTotal) {
					rem := lease.state.Add(-1)
					gt.unlockShards(shardMask)
					if rem == 0 {
						gt.tryRetireOwnerLease(lease)
					}
					gt.retireOwnerLeases(retired)
					return ReplicatedRowLockResultValue{}, ErrRowLockLimit
				}
				if !grantedAny {
					lease.updateOnGrant(req.OwnerTS, expiryNs)
					grantedAny = true
				}
				m.grantKeyInShardLocked(gt, sh, lease, item.rel, item.key, req.Strength)
				rowlock.SetAcquired(bitmap, item.origIndex)
				acquired++
				lastGranted = true
			}
			rem := lease.state.Add(-1)
			active := rem > 0
			gt.unlockShards(shardMask)
			if rem == 0 {
				gt.tryRetireOwnerLease(lease)
			}
			gt.retireOwnerLeases(retired)
			return ReplicatedRowLockResultValue{
				OwnerActive:    active,
				Term:           term,
				KeyCount:       uint16(len(req.Keys)),
				AcquiredCount:  acquired,
				AcquiredBitmap: bitmap,
			}, nil
		}

		// All-or-nothing check for Block and NoWait modes.
		var conflictSlot *rowLockSlot
		newSlots := int64(0)
		for i := range sorted {
			item := sorted[i]
			if item.sameAsPrv {
				continue
			}
			sh := &gt.shards[item.shard]
			slot := sh.lookupSlotLocked(item.rel, item.key)
			if slot == nil {
				newSlots++
				continue
			}
			if !slot.canAcquire(req.OwnerID, req.Strength) {
				conflictSlot = slot
				break
			}
		}

		if conflictSlot == nil {
			if newSlots > 0 &&
				(gt.activeCount.Load()+newSlots > MaxRowLocksPerGroup || m.totalActive.Load()+newSlots > MaxRowLocksTotal) {
				gt.unlockShards(shardMask)
				gt.tryRetireOwnerLease(lease)
				gt.retireOwnerLeases(retired)
				return ReplicatedRowLockResultValue{}, ErrRowLockLimit
			}
			if !lease.tryAcquireRef() {
				gt.unlockShards(shardMask)
				gt.retireOwnerLeases(retired)
				continue
			}
			lease.updateOnGrant(req.OwnerTS, expiryNs)
			for i := range sorted {
				item := sorted[i]
				if !item.sameAsPrv {
					sh := &gt.shards[item.shard]
					m.grantKeyInShardLocked(gt, sh, lease, item.rel, item.key, req.Strength)
				}
				rowlock.SetAcquired(bitmap, item.origIndex)
			}
			rem := lease.state.Add(-1)
			gt.unlockShards(shardMask)
			if rem == 0 {
				gt.tryRetireOwnerLease(lease)
			}
			gt.retireOwnerLeases(retired)
			return ReplicatedRowLockResultValue{
				OwnerActive:    true,
				Term:           term,
				KeyCount:       uint16(len(req.Keys)),
				AcquiredCount:  uint16(len(req.Keys)),
				AcquiredBitmap: bitmap,
			}, nil
		}

		var refusal error
		var blockers []RowLockOwnerID
		if req.WaitMode == RowLockWaitNoWait {
			refusal = ErrRowLocked
		} else {
			blockers = conflictSlot.collectBlockers(req.OwnerID, req.Strength, blockersBuf[:0])
			switch {
			case gt.wouldCycle(req.OwnerID, blockers):
				refusal = ErrRowLockDeadlock
			case (req.HasPriorLocks || lease.state.Load() > 0) &&
				conflictSlot.waitDieMustAbortLocked(req.OwnerID, req.OwnerTS, req.Strength):
				refusal = ErrRowLockDeadlock
			case waitExpired || !waitDeadline.IsZero() && !now.Before(waitDeadline):
				refusal = ErrRowLocked
			}
		}
		if refusal != nil {
			err := conflictSlot.conflictLocked(req.OwnerID, refusal)
			gt.unlockShards(shardMask)
			gt.tryRetireOwnerLease(lease)
			gt.retireOwnerLeases(retired)
			return ReplicatedRowLockResultValue{}, err
		}

		gt.setWaitingOn(req.OwnerID, blockers)
		ch := conflictSlot.ensureWaitCh()
		earliestExpiry := conflictSlot.earliestConflictExpiryLocked(req.OwnerID)
		gt.unlockShards(shardMask)
		gt.retireOwnerLeases(retired)

		timedOut, ctxErr := waitLockSignal(ctx, ch, now, waitDeadline, earliestExpiry)

		gt.clearWaitingOn(req.OwnerID)
		if gt.term.Load() != term {
			gt.tryRetireOwnerLease(lease)
			return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
		}
		if ctxErr != nil {
			gt.tryRetireOwnerLease(lease)
			return ReplicatedRowLockResultValue{}, ctxErr
		}
		waitExpired = waitExpired || timedOut
	}
}

func rowLockKeyMask(keys []ReplicatedRowLockKey) uint16 {
	var shardMask uint16
	for i := range keys {
		if keys[i].Relation != 0 && keys[i].Relation <= replication.MaxRelationID {
			shardMask |= 1 << uint(hashRowLockKey(keys[i].Relation, keys[i].Key))
		}
	}
	return shardMask
}

// Release releases either all locks held by ownerID (when len(keys) == 0) or
// only the listed keys on (group, term).
func (m *RowLockManager) Release(
	group raftmember.GroupKey,
	term uint64,
	ownerID RowLockOwnerID,
	keys []ReplicatedRowLockKey,
) (ReplicatedRowLockResultValue, error) {
	if m == nil || term == 0 || ownerID == (RowLockOwnerID{}) {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	if m.totalActive.Load() == 0 {
		return ReplicatedRowLockResultValue{Term: term}, nil
	}
	gt := m.getGroup(group)
	if gt == nil {
		return ReplicatedRowLockResultValue{Term: term}, nil
	}
	if cur := gt.term.Load(); cur < term {
		m.advanceGroupTerm(gt, term)
		return ReplicatedRowLockResultValue{Term: term}, nil
	} else if cur > term {
		return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
	}
	if len(keys) == 0 {
		m.releaseOwnerAll(gt, ownerID)
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term}, nil
	}
	shardMask := rowLockKeyMask(keys)
	if shardMask == 0 {
		return ReplicatedRowLockResultValue{OwnerActive: gt.ownerHasLocks(ownerID), Term: term}, nil
	}
	var retiredBuf [4]*rowLockOwnerLease
	firstIdx := bits.TrailingZeros16(shardMask)
	gt.lockShards(shardMask)
	if gt.shards[firstIdx].term < term {
		gt.unlockShards(shardMask)
		m.advanceGroupTerm(gt, term)
		return ReplicatedRowLockResultValue{Term: term}, nil
	}
	if gt.shards[firstIdx].term > term {
		gt.unlockShards(shardMask)
		return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
	}
	retired := m.releaseOwnerKeysInShardsLocked(gt, ownerID, keys, retiredBuf[:0])
	gt.unlockShards(shardMask)
	gt.retireOwnerLeases(retired)
	return ReplicatedRowLockResultValue{
		OwnerActive: gt.ownerHasLocks(ownerID),
		Term:        term,
	}, nil
}

// ReleaseAll releases every lock held by ownerID on (group, term). Used after
// Raft Apply settles a terminal transaction command.
func (m *RowLockManager) ReleaseAll(group raftmember.GroupKey, term uint64, ownerID RowLockOwnerID) {
	if m == nil || ownerID == (RowLockOwnerID{}) || m.totalActive.Load() == 0 {
		return
	}
	gt := m.getGroup(group)
	if gt == nil || gt.activeCount.Load() == 0 {
		return
	}
	cur := gt.term.Load()
	if term != 0 && cur < term {
		m.advanceGroupTerm(gt, term)
		return
	}
	if term != 0 && cur != term {
		return
	}
	m.releaseOwnerAll(gt, ownerID)
}

// Renew extends ownerID's lock lease on (group, term) in O(1) without locking
// any key shard.
func (m *RowLockManager) Renew(
	group raftmember.GroupKey,
	term uint64,
	ownerID RowLockOwnerID,
	leaseTTLMs uint32,
) (ReplicatedRowLockResultValue, error) {
	if m == nil || term == 0 || ownerID == (RowLockOwnerID{}) {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	gt := m.getGroup(group)
	if gt == nil {
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term}, nil
	}
	if cur := gt.term.Load(); cur < term {
		m.advanceGroupTerm(gt, term)
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term}, nil
	} else if cur > term {
		return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
	}
	now := m.now()
	nowNs := timeToUnixNano(now)
	l := gt.lookupOwnerLease(ownerID)
	if l == nil || l.state.Load() <= 0 {
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term}, nil
	}
	if nowNs >= l.expiresAt.Load() {
		m.releaseOwnerAll(gt, ownerID)
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term}, nil
	}
	l.expiresAt.Store(timeToUnixNano(now.Add(effectiveLeaseTTL(leaseTTLMs))))
	return ReplicatedRowLockResultValue{OwnerActive: true, Term: term}, nil
}

// Verify checks whether ownerID still holds active locks on (group, term) and
// returns a bitmap indicating which requested keys remain held.
func (m *RowLockManager) Verify(
	group raftmember.GroupKey,
	term uint64,
	ownerID RowLockOwnerID,
	keys []ReplicatedRowLockKey,
) (ReplicatedRowLockResultValue, error) {
	if m == nil || term == 0 || ownerID == (RowLockOwnerID{}) || len(keys) > MaxReplicatedRowLockKeys {
		return ReplicatedRowLockResultValue{}, ErrRowLockInvalid
	}
	gt := m.getGroup(group)
	if gt == nil {
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term, KeyCount: uint16(len(keys))}, nil
	}
	if cur := gt.term.Load(); cur < term {
		m.advanceGroupTerm(gt, term)
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term, KeyCount: uint16(len(keys))}, nil
	} else if cur > term {
		return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
	}
	nowNs := timeToUnixNano(m.now())
	l := gt.lookupOwnerLease(ownerID)
	if l == nil || l.state.Load() <= 0 {
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term, KeyCount: uint16(len(keys))}, nil
	}
	if nowNs >= l.expiresAt.Load() {
		m.releaseOwnerAll(gt, ownerID)
		return ReplicatedRowLockResultValue{OwnerActive: false, Term: term, KeyCount: uint16(len(keys))}, nil
	}
	var bitmap []byte
	var held uint16
	if len(keys) > 0 {
		shardMask := rowLockKeyMask(keys)
		bitmap = make([]byte, rowlock.BitmapBytes(len(keys)))
		if shardMask != 0 {
			firstIdx := bits.TrailingZeros16(shardMask)
			gt.lockShards(shardMask)
			if gt.shards[firstIdx].term < term {
				gt.unlockShards(shardMask)
				m.advanceGroupTerm(gt, term)
				return ReplicatedRowLockResultValue{OwnerActive: false, Term: term, KeyCount: uint16(len(keys))}, nil
			}
			if gt.shards[firstIdx].term > term {
				gt.unlockShards(shardMask)
				return ReplicatedRowLockResultValue{}, ErrRowLockStaleTerm
			}
			for i, k := range keys {
				if k.Relation == 0 || k.Relation > replication.MaxRelationID {
					continue
				}
				sh := &gt.shards[hashRowLockKey(k.Relation, k.Key)]
				if slot := sh.lookupSlotLocked(k.Relation, k.Key); slot != nil && slot.heldBy(ownerID) {
					rowlock.SetAcquired(bitmap, i)
					held++
				}
			}
			gt.unlockShards(shardMask)
		}
	}
	return ReplicatedRowLockResultValue{
		OwnerActive:    true,
		Term:           term,
		KeyCount:       uint16(len(keys)),
		AcquiredCount:  held,
		AcquiredBitmap: bitmap,
	}, nil
}
