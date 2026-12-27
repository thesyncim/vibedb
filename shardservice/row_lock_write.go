package shardservice

import (
	"context"
	"math/bits"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replication"
)

// GateWrite checks every mutating key in view.RelationBatches() against active
// row locks held by owners other than proposerOwnerID on (group, term).
//
// When no row locks are active on the server (or on group), GateWrite returns
// immediately after an atomic load with 0 B/op and 0 allocs/op.
// Read-only check mutations (MutationCheckDigestEqual, MutationCheckAbsent) do
// not conflict with row locks.
func (m *RowLockManager) GateWrite(
	ctx context.Context,
	group raftmember.GroupKey,
	term uint64,
	proposerOwnerID RowLockOwnerID,
	view replication.CommandView,
	waitTimeout time.Duration,
) error {
	if m == nil || m.totalActive.Load() == 0 {
		return nil
	}
	gt := m.getGroup(group)
	if gt == nil || gt.activeCount.Load() == 0 {
		return nil
	}

	var shardMask uint16
	var singleRel replication.RelationID
	var singleKey []byte
	mutCount := 0
	for relIt := view.RelationBatches(); relIt.Next(); {
		batch := relIt.Batch()
		if batch.Relation == 0 || batch.Relation > replication.MaxRelationID {
			continue
		}
		for mutIt := batch.Mutations(); mutIt.Next(); {
			mut := mutIt.Mutation()
			if mut.Kind == replication.MutationCheckDigestEqual || mut.Kind == replication.MutationCheckAbsent {
				continue
			}
			shardMask |= 1 << uint(hashRowLockKey(batch.Relation, mut.Key))
			if mutCount == 0 {
				singleRel = batch.Relation
				singleKey = mut.Key
			}
			mutCount++
		}
	}
	if shardMask == 0 {
		return nil
	}
	first := &gt.shards[bits.TrailingZeros16(shardMask)]
	isSingle := mutCount == 1

	var waitDeadline time.Time
	deadlineInit := false
	var retiredBuf [4]*rowLockOwnerLease
	var blockersBuf [8]RowLockOwnerID

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if isSingle {
			first.mu.Lock()
		} else {
			gt.lockShards(shardMask)
		}
		if term != 0 {
			if first.term < term {
				gt.unlockShards(shardMask)
				m.advanceGroupTerm(gt, term)
				return nil
			}
			if first.term > term {
				gt.unlockShards(shardMask)
				return ErrRowLockStaleTerm
			}
		}
		if isSingle {
			// Term validation still applies to an empty shard. Once it
			// passes, a disjoint write needs no group-wide counter read.
			if first.active.Load() == 0 {
				first.mu.Unlock()
				return nil
			}
		} else if gt.activeCount.Load() == 0 {
			gt.unlockShards(shardMask)
			return nil
		}

		var conflictSlot *rowLockSlot
		var now time.Time
		var nowNs int64
		nowInit := false
		retired := retiredBuf[:0]

		// Read the clock only on a potential conflict, once per attempt.
		check := func(sh *rowLockShard, rel replication.RelationID, key []byte) *rowLockSlot {
			slot := sh.lookupSlotLocked(rel, key)
			if slot == nil || !slot.conflictsWithWrite(proposerOwnerID) {
				return nil
			}
			if !nowInit {
				now = m.now()
				nowNs = timeToUnixNano(now)
				nowInit = true
			}
			retired = m.reapSlotExpiredInShardLocked(gt, sh, slot, nowNs, retired)
			if slot.conflictsWithWrite(proposerOwnerID) {
				return slot
			}
			return nil
		}
		if isSingle {
			conflictSlot = check(first, singleRel, singleKey)
		} else {
		batches:
			for relIt := view.RelationBatches(); relIt.Next(); {
				batch := relIt.Batch()
				if batch.Relation == 0 || batch.Relation > replication.MaxRelationID {
					continue
				}
				for mutIt := batch.Mutations(); mutIt.Next(); {
					mut := mutIt.Mutation()
					if mut.Kind == replication.MutationCheckDigestEqual || mut.Kind == replication.MutationCheckAbsent {
						continue
					}
					sh := &gt.shards[hashRowLockKey(batch.Relation, mut.Key)]
					if conflictSlot = check(sh, batch.Relation, mut.Key); conflictSlot != nil {
						break batches
					}
				}
			}
		}

		if conflictSlot == nil {
			gt.unlockShards(shardMask)
			if len(retired) > 0 {
				gt.retireOwnerLeases(retired)
			}
			return nil
		}

		var blockers []RowLockOwnerID
		if proposerOwnerID != (RowLockOwnerID{}) {
			blockers = collectBlockers(proposerOwnerID, conflictSlot, RowLockStrengthUpdate, blockersBuf[:0])
			if gt.wouldCycle(proposerOwnerID, blockers) {
				gt.unlockShards(shardMask)
				gt.retireOwnerLeases(retired)
				return ErrRowLockDeadlock
			}
			if l := gt.lookupOwnerLease(proposerOwnerID); l != nil && l.state.Load() > 0 {
				if waitDieMustAbortLocked(proposerOwnerID, l.ts.Load(), RowLockStrengthUpdate, conflictSlot) {
					gt.unlockShards(shardMask)
					gt.retireOwnerLeases(retired)
					return ErrRowLockDeadlock
				}
			}
		}

		if !deadlineInit && waitTimeout > 0 {
			waitDeadline = now.Add(waitTimeout)
			deadlineInit = true
		}
		if !waitDeadline.IsZero() && !now.Before(waitDeadline) {
			gt.unlockShards(shardMask)
			gt.retireOwnerLeases(retired)
			return ErrRowLocked
		}

		if proposerOwnerID != (RowLockOwnerID{}) {
			gt.setWaitingOn(proposerOwnerID, blockers)
		}
		ch := conflictSlot.ensureWaitCh()
		earliestExpiry := earliestConflictExpiryLocked(proposerOwnerID, conflictSlot)
		gt.unlockShards(shardMask)
		gt.retireOwnerLeases(retired)

		timedOut, ctxErr := waitLockSignal(ctx, ch, now, waitDeadline, earliestExpiry)

		if proposerOwnerID != (RowLockOwnerID{}) {
			gt.clearWaitingOn(proposerOwnerID)
		}
		if ctxErr != nil {
			return ctxErr
		}
		if timedOut {
			return ErrRowLocked
		}
	}
}
