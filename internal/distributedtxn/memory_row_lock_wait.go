package distributedtxn

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/rowlock"
)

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
	leaseTTL := rowlock.LeaseTTL(req.LeaseTTL)
	g := s.getOrCreateGroup(groupID)
	lt := g.getOrCreateLockTable()

	uniqueKeys := req.Keys
	var shardMask uint16
	if len(req.Keys) == 1 {
		shardMask = 1 << uint(hashLockKeyBytes(req.Keys[0]))
	} else {
		// Sort a copy so the result bitmap still indexes the caller's keys.
		uniqueKeys = make([][]byte, len(req.Keys))
		for i, k := range req.Keys {
			uniqueKeys[i] = k
			shardMask |= 1 << uint(hashLockKeyBytes(k))
		}
		slices.SortFunc(uniqueKeys, bytes.Compare)
		uniqueKeys = slices.CompactFunc(uniqueKeys, bytes.Equal)
	}

	result := RowLockResult{
		OwnerActive: true,
		Term:        1,
		KeyCount:    len(req.Keys),
	}
	if req.WaitMode == RowLockWaitSkipLocked {
		lt.lockShards(shardMask)
		now := time.Now()
		expires := now.Add(leaseTTL)
		var acquired bytemap.Set
		if len(uniqueKeys) > 1 {
			acquired.Reserve(len(uniqueKeys))
		}
		for _, k := range uniqueKeys {
			sh := &lt.shards[hashLockKeyBytes(k)]
			slot := lt.liveSlotLocked(sh, k, now)
			if slot.conflictsWith(txnID, req.Strength) {
				continue
			}
			lt.grantKeyLocked(sh, k, txnID, ownerTS, req.Strength, expires)
			if len(uniqueKeys) == 1 {
				lt.unlockShards(shardMask)
				result.markAllAcquired()
				return result, nil
			}
			acquired.Add(k)
		}
		lt.unlockShards(shardMask)
		if len(uniqueKeys) > 1 {
			count := 0
			for _, k := range req.Keys {
				if acquired.Has(k) {
					count++
				}
			}
			if count == len(req.Keys) {
				result.AcquiredCount = count
				return result, nil
			}
			if count > 0 {
				result.AcquiredMask = make([]byte, rowlock.BitmapBytes(len(req.Keys)))
				for i, k := range req.Keys {
					if acquired.Has(k) {
						rowlock.SetAcquired(result.AcquiredMask, i)
					}
				}
				result.AcquiredCount = count
			}
		}
		return result, nil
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

		conflict := lt.firstConflictLocked(uniqueKeys, txnID, req.Strength, now, false)

		if conflict.shard == nil {
			for _, k := range uniqueKeys {
				sh := &lt.shards[hashLockKeyBytes(k)]
				lt.grantKeyLocked(sh, k, txnID, ownerTS, req.Strength, expires)
			}
			lt.unlockShards(shardMask)
			result.markAllAcquired()
			return result, nil
		}
		lt.unlockShards(shardMask)

		if req.WaitMode == RowLockWaitNoWait {
			return RowLockResult{}, &RowLockHolderError{Local: conflict.holders[0].txnID, Err: ErrRowLocked}
		}
		hasPrior := req.HasPriorLocks || lt.txnHasAnyLock(txnID)
		if err := lt.waitForRowLock(ctx, &conflict, txnID, ownerTS, hasPrior, deadline); err != nil {
			if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
				return RowLockResult{}, ErrRowLocked
			}
			return RowLockResult{}, err
		}
	}
}

func (lt *memRowLockTable) firstConflictLocked(keys [][]byte, txnID uint64, strength RowLockStrength, now time.Time, writeGate bool) rowLockConflict {
	for _, k := range keys {
		sh := &lt.shards[hashLockKeyBytes(k)]
		slot := lt.liveSlotLocked(sh, k, now)
		if slot.conflictsWith(txnID, strength) {
			conflict := rowLockConflict{shard: sh, key: k, strength: strength, writeGate: writeGate}
			conflict.captureLocked(slot, txnID)
			return conflict
		}
	}
	return rowLockConflict{}
}

func (r *RowLockResult) markAllAcquired() {
	r.AcquiredMask = nil
	r.AcquiredCount = r.KeyCount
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
	lt := g.locks.Load()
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
		var conflict rowLockConflict
		for i := range intents {
			key := intents[i].Key
			sh := &lt.shards[hashLockKeyBytes(key)]
			slot := lt.liveSlotLocked(sh, key, now)
			if slot.conflictsWith(txnID, RowLockStrengthUpdate) {
				conflict = rowLockConflict{shard: sh, key: key, strength: RowLockStrengthUpdate, writeGate: true}
				conflict.captureLocked(slot, txnID)
				break
			}
		}
		lt.unlockShards(shardMask)
		if conflict.shard == nil {
			return nil
		}
		if err := lt.waitForRowLock(ctx, &conflict, txnID, ownerTS, lt.txnHasAnyLock(txnID), time.Time{}); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return ErrRowLocked
			}
			return err
		}
	}
}

// rowLockConflict snapshots the first blocked key before the batch drops
// its shard locks. Never retain a slot across the unlock.
type rowLockConflict struct {
	shard          *memRowLockShard
	key            []byte
	strength       RowLockStrength
	writeGate      bool
	holders        []memRowLockHolder
	earliestExpiry time.Time
}

// A blocked write waits on every other holder. An explicit lock request
// waits only on holders with a conflicting strength.
func (c *rowLockConflict) blocks(h memRowLockHolder, txnID uint64) bool {
	return h.txnID != txnID && (c.writeGate || h.strength.ConflictsWith(c.strength))
}

func (c *rowLockConflict) captureLocked(slot *memRowLockSlot, txnID uint64) {
	for _, h := range slot.holders {
		if !c.blocks(h, txnID) {
			continue
		}
		c.holders = append(c.holders, h)
		if !h.expires.IsZero() && (c.earliestExpiry.IsZero() || h.expires.Before(c.earliestExpiry)) {
			c.earliestExpiry = h.expires
		}
	}
}

// waitForRowLock checks the local wait graph and the cross-shard Wait-Die
// rule. A nil return means the caller must retry the entire batch.
func (t *memRowLockTable) waitForRowLock(
	ctx context.Context, conflict *rowLockConflict, txnID uint64, ownerTS hlc.Timestamp,
	hasPrior bool, deadline time.Time,
) error {
	track := !conflict.writeGate || txnID != 0
	t.waitMu.Lock()
	for _, h := range conflict.holders {
		if (track && t.wouldCycleWaitLocked(txnID, h.txnID)) ||
			(hasPrior && !memOwnerOlder(ownerTS, txnID, h.ownerTS, h.txnID)) {
			t.waitMu.Unlock()
			return ErrDeadlockDetected
		}
	}
	t.waitMu.Unlock()

	// Recheck under the shard lock to avoid missing a release. Registration
	// and cleanup both take the shard lock before waitMu.
	sh := conflict.shard
	sh.mu.Lock()
	slot, _ := sh.slots.Get(conflict.key)
	if !slot.conflictsWith(txnID, conflict.strength) {
		sh.mu.Unlock()
		return nil
	}
	wake := make(chan struct{}, 1)
	slot.waiters = append(slot.waiters, wake)
	if track {
		t.waitMu.Lock()
		edges := t.waitingOn.getOrZero(txnID)
		for _, h := range slot.holders {
			if conflict.blocks(h, txnID) && !slices.Contains(edges, h.txnID) {
				edges = append(edges, h.txnID)
			}
		}
		if len(edges) > 0 {
			t.waitingOn.set(txnID, edges)
		}
		t.waitMu.Unlock()
	}
	sh.mu.Unlock()

	err := parkRowLockWaiter(ctx, wake, deadline, conflict.earliestExpiry)

	sh.mu.Lock()
	if slot, _ := sh.slots.Get(conflict.key); slot != nil {
		if i := slices.Index(slot.waiters, wake); i >= 0 {
			slot.waiters = slices.Delete(slot.waiters, i, i+1)
		}
		if len(slot.holders) == 0 && len(slot.waiters) == 0 {
			sh.releaseSlotLocked(conflict.key, slot, &t.active)
		}
	}
	if track {
		t.waitMu.Lock()
		t.waitingOn.delete(txnID)
		t.waitMu.Unlock()
	}
	sh.mu.Unlock()
	return err
}

// A holder lease expiring invites a retry. Only the request deadline
// turns a timer wakeup into ErrRowLocked.
func parkRowLockWaiter(ctx context.Context, wake <-chan struct{}, deadline, expiry time.Time) error {
	until := deadline
	if !expiry.IsZero() && (until.IsZero() || expiry.Before(until)) {
		until = expiry
	}
	var timeout <-chan time.Time
	if !until.IsZero() {
		remaining := time.Until(until)
		if remaining <= 0 {
			if !deadline.IsZero() && !time.Now().Before(deadline) {
				return ErrRowLocked
			}
			return nil
		}
		timer := time.NewTimer(remaining)
		defer timer.Stop()
		timeout = timer.C
	}
	select {
	case <-wake:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timeout:
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			return ErrRowLocked
		}
		return nil
	}
}
