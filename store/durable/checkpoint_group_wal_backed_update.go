package durable

import (
	"errors"
	"fmt"
	"math"
)

func (g *CheckpointGroup) updateWALBackedLocked(
	update checkpointGroupUpdate,
	members []NamedTable,
	limits TxnLimits,
	fn func(*DatabaseBatch) error,
) error {
	if update.consecutive {
		if g.applied == math.MaxUint64 || update.firstApplied != g.applied+1 ||
			update.lastApplied < update.firstApplied ||
			update.lastApplied == math.MaxUint64 ||
			update.lastApplied-update.firstApplied >= MaxCheckpointGroupUpdateEntries {
			return fmt.Errorf(
				"%w: have %d, consecutive range [%d,%d]",
				ErrCheckpointGroupSequence, g.applied,
				update.firstApplied, update.lastApplied,
			)
		}
	} else if update.lastApplied < g.applied ||
		update.lastApplied > g.applied+1 || update.lastApplied == math.MaxUint64 {
		return fmt.Errorf(
			"%w: have %d, transition %d",
			ErrCheckpointGroupSequence, g.applied, update.lastApplied,
		)
	}
	batch, err := g.batch.prepare(members)
	if err != nil {
		return err
	}
	if batch == nil {
		return fmt.Errorf("%w: transition has no durable mutation", ErrCheckpointGroupSequence)
	}
	defer g.batch.release()
	for i, member := range members {
		if i < len(g.members) && g.members[i].name == member.Name && g.members[i].collection == member.Table {
			continue
		}
		if owned := g.memberByName(member.Name); owned == nil || owned != member.Table {
			return fmt.Errorf(
				"%w: member %q is outside the fixed group",
				ErrCheckpointGroupOwned, member.Name,
			)
		}
	}
	if g.txn >= math.MaxUint64-1 || g.rootVectorSequence > math.MaxUint64-2 {
		return ErrCheckpointGroupSequence
	}

	if g.txn-g.certTxn.Load() >= g.opts.CheckpointEvery {
		before := g.physicalCheckpoints.Load()
		if err := g.checkpointWALBackedLocked(); err != nil {
			return err
		}
		if g.physicalCheckpoints.Load() != before {
			g.periodicCheckpoints.Add(1)
		}
	} else if trigger := g.walBackedBudgetExceededLocked(members); trigger != walBackedTriggerNone {
		before := g.physicalCheckpoints.Load()
		if err := g.checkpointWALBackedLocked(); err != nil {
			return err
		}
		if g.physicalCheckpoints.Load() != before {
			g.budgetCheckpoints.Add(1)
			g.budgetTriggers[trigger].Add(1)
		}
	}

	if err := fn(batch); err != nil {
		return err
	}

	dirty := g.batch.dirty[:0]
	totalDocs := 0
	var totalBytes int64
	for i, member := range members {
		wb := batch.batches[i]
		if wb.Len() == 0 {
			continue
		}
		dirty = append(dirty, member)
		totalDocs += wb.Len()
		totalBytes += int64(len(wb.keys) + len(wb.values))
	}
	g.batch.dirty = dirty
	if len(dirty) == 0 {
		return fmt.Errorf("%w: transition has no durable mutation", ErrCheckpointGroupSequence)
	}
	if err := checkTxnLimits(limits, len(dirty), totalDocs, totalBytes); err != nil {
		return err
	}

	for _, member := range dirty {
		member.Table.walBackedSupersededBeforeUpdate = member.Table.walBackedSupersededBytes()
	}
	certificationRetry := false
	pressureRetry := false
	for attempt := 0; attempt < 3; attempt++ {
		err = g.commitTransitionWALBackedLocked(g.txn+1, update.lastApplied, dirty, batch.batchIndex(), limits)
		if isExactCheckpointGroupCertificationRequired(err) {
			if certificationRetry {
				return err
			}
			certificationRetry = true
			// WAL-backed groups have no per-member recovery journal to certify;
			// fold all members and publish checkpoint.roots before retrying so
			// table-local structural splits operate on a certified cut.
			before := g.physicalCheckpoints.Load()
			if err := g.checkpointWALBackedLocked(); err != nil {
				return err
			}
			if g.physicalCheckpoints.Load() != before {
				g.pressureCheckpoints.Add(1)
			}
			continue
		}
		if errors.Is(err, errCheckpointGroupCertificationRequired) {
			return err
		}
		if !errors.Is(err, ErrCheckpointGroupPressure) {
			if err == nil {
				if update.consecutive {
					span := update.lastApplied - update.firstApplied + 1
					if span > 1 && uint8(span) > g.maxApplySpan {
						g.maxApplySpan = uint8(span)
						g.maxSpanTxn = g.txn + 1
						g.maxSpanFirst = update.firstApplied
						g.maxSpanLast = update.lastApplied
					}
				}
				g.txn++
				g.applied = update.lastApplied
				g.updates.Add(1)
				g.walBackedLogicalBytes += uint64(totalBytes)
				for _, member := range dirty {
					member.Table.noteWALBackedUpdateSuperseded()
				}
			}
			return err
		}
		if pressureRetry {
			return err
		}
		pressureRetry = true
		before := g.physicalCheckpoints.Load()
		if err := g.checkpointWALBackedLocked(); err != nil {
			return err
		}
		if g.physicalCheckpoints.Load() != before {
			g.pressureCheckpoints.Add(1)
		}
	}
	return ErrCheckpointGroupPressure
}

func (g *CheckpointGroup) commitTransitionWALBackedLocked(
	txnID uint64,
	applied uint64,
	dirty []NamedTable,
	batches writeBatchIndex,
	limits TxnLimits,
) (err error) {
	log := g.log
	log.commitMu.Lock()
	defer log.commitMu.Unlock()
	if log.checkpointGroup != g {
		return ErrCheckpointGroupOwned
	}
	if log.poison != nil {
		return fmt.Errorf("%w: %w", ErrTxnLogPoisoned, log.poison)
	}

	if cap(g.batch.order) < len(dirty) {
		g.batch.order = make([]NamedTable, len(dirty))
	} else {
		g.batch.order = g.batch.order[:len(dirty)]
	}
	order := g.batch.order
	copy(order, dirty)
	sortNamedTableSnapshotOrder(order)
	for i := range order {
		order[i].Table.writer.Lock()
	}
	defer func() {
		for i := len(order) - 1; i >= 0; i-- {
			order[i].Table.writer.Unlock()
		}
		clear(order)
		g.batch.order = g.batch.order[:0]
	}()

	for i := range order {
		c := order[i].Table
		if c.checkpointGroup.Load() != g || c.closed {
			return ErrCheckpointGroupOwned
		}
	}
	if err := canonicalizePrimaryTransactionBatches(dirty, batches, limits); err != nil {
		return err
	}
	if cap(g.batch.staged) < len(order) {
		g.batch.staged = make([]stagedPrimaryBatch, len(order))
	} else {
		g.batch.staged = g.batch.staged[:len(order)]
		clear(g.batch.staged)
	}
	staged := g.batch.staged
	stagedLive := 0
	defer func() {
		if err != nil {
			for i := stagedLive - 1; i >= 0; i-- {
				order[i].Table.unwindStagedPrimaryBatch(&staged[i])
			}
		}
		clear(staged)
		g.batch.staged = g.batch.staged[:0]
	}()
	for i := range order {
		c := order[i].Table
		st, stageErr := c.stagePrimaryBatchConditionalLocked(batches.get(order[i].Name))
		if stageErr != nil {
			return stageErr
		}
		if !st.live {
			return fmt.Errorf("%w: staged empty member %q", ErrTxnTable, order[i].Name)
		}
		staged[i] = st
		stagedLive = i + 1
	}

	// Publish all dirty members atomically in RAM. Durability is guaranteed by
	// the external Raft WAL up to the next exact-root-vector checkpoint.
	for i := range order {
		order[i].Table.snapshotGate.Lock()
	}
	for i := range order {
		c := order[i].Table
		c.batchPrimaryAdmitted = c.batchPrimaryAdmitted[:0]
		c.publishPrimaryBatchGateHeld(staged[i])
		staged[i].live = false
	}
	g.visibleTxn.Store(txnID)
	g.visibleApplied.Store(applied)
	for i := len(order) - 1; i >= 0; i-- {
		order[i].Table.snapshotGate.Unlock()
	}
	stagedLive = 0
	// The transition is published. Remove the leaves it emptied and merge the
	// ones it left underfilled now, while their routes are hot, instead of at
	// the next checkpoint. Both are content-preserving structural generations
	// on the device-silent lane: the next checkpoint persists them, and a crash
	// before it replays the WAL, whose deletes record and reclaim the same
	// leaves again.
	for i := range order {
		order[i].Table.reclaimPrimaryLeavesInlineLocked()
	}
	return nil
}

// reclaimPrimaryLeavesInlineLocked removes the primary leaves the preceding
// publication emptied and merges the ones it left underfilled, each bounded by
// its per-fold budget. It runs only on the device-silent structural lane, so
// neither publishes a durable root or certifies the owning group. Failures are
// best-effort, exactly as at a fold: the published transition stays intact.
// The caller holds writer.
func (c *Table) reclaimPrimaryLeavesInlineLocked() {
	if c.closed || c.primaryStructuralActive || !c.deviceSilentStructuralLane() {
		return
	}
	if c.primaryEmptyCount > 0 {
		c.reclaimEmptyPrimaryLeavesLocked()
	}
	if c.primaryUnderfilledCount > 0 {
		c.mergeUnderfilledPrimaryLeavesLocked()
	}
}

// walBackedBudgetExceededLocked returns the budget that requires a checkpoint
// before the next update, or walBackedTriggerNone: the logical bytes applied since the last
// checkpoint reached the logical budget, or a member reached half of a
// bounded staging resource or its superseded-bytes budget. Checking at half
// leaves the other half for the update itself (one transition can publish
// several structural generations), so the bounded staging never refuses a
// publication and the group never takes a pressure checkpoint mid-update.
// Every check reads a maintained counter; none walks pages.
func (g *CheckpointGroup) walBackedBudgetExceededLocked(members []NamedTable) walBackedTrigger {
	if g.walBackedLogicalBytes >= g.opts.CheckpointBytes*walBackedLogicalBudgetFactor {
		return walBackedTriggerLogical
	}
	// Only the update's own members: a member's windows grow only under
	// group-held work, and every such step (an update naming it, an index
	// build's checkpointIfDue) checks the member it touches. The check costs
	// the update's width, not the group's.
	for _, member := range members {
		if trigger := member.Table.walBackedBudgetExceeded(g.opts.CheckpointBytes); trigger != walBackedTriggerNone {
			return trigger
		}
	}
	return walBackedTriggerNone
}

// walBackedTrigger names the budget that made a WAL-backed group checkpoint
// before an update.
type walBackedTrigger uint8

const (
	walBackedTriggerNone walBackedTrigger = iota
	walBackedTriggerLogical
	walBackedTriggerQueue
	walBackedTriggerDirty
	walBackedTriggerRetired
	walBackedTriggerSuperseded
	walBackedTriggers
)

// walBackedBudgetExceeded is one member's share of
// walBackedBudgetExceededLocked. Superseded bytes are the bytes retired since
// the member's last durable root: exactly the extents that root's recovery
// floor still fences from reuse. Extents an open snapshot pins across a
// checkpoint are not counted again, so a long reader cannot cause a storm of
// checkpoints that free nothing.
func (c *Table) walBackedBudgetExceeded(budget uint64) walBackedTrigger {
	if c == nil || c.closed || c.committer == nil || c.cache == nil || c.reclaimer == nil {
		return walBackedTriggerNone
	}
	if queued, slots := c.committer.QueueWindow(); slots != 0 && 2*queued >= slots {
		return walBackedTriggerQueue
	}
	if dirty, capacity := c.cache.DirtyWindow(); capacity != 0 && 2*dirty >= capacity {
		return walBackedTriggerDirty
	}
	if retired := c.reclaimer.Stats(); retired.Capacity != 0 && 2*retired.Pending >= retired.Capacity {
		return walBackedTriggerRetired
	}
	superseded := c.walBackedSupersededBytes()
	if superseded >= budget || c.walBackedSupersededPerUpdate >= budget-superseded {
		return walBackedTriggerSuperseded
	}
	return walBackedTriggerNone
}

// walBackedSupersededBytes is the space this member has superseded since its
// last durable root: the bytes retired since then, which that root's recovery
// floor fences from reuse until the next checkpoint. A fold retires the base
// pages of every leaf it re-places at once, so the count advances in steps of
// at most one fold (bounded by the pending-parent budget). Dirty page-cache
// bytes are deliberately not counted: they include new data and frame-class
// reservations, which are not amplification.
func (c *Table) walBackedSupersededBytes() uint64 {
	if c.reclaimer == nil {
		return 0
	}
	return c.walBackedRetiredBytes() - c.walBackedRetiredBaseline.Load()
}

// walBackedRetiredBytes is the cumulative retired length that a durable root
// can still fence: every retirement except the never-written extents that
// went straight back to the allocator.
func (c *Table) walBackedRetiredBytes() uint64 {
	return c.reclaimer.Stats().RetiredBytes - c.neverDurableReclaimedBytes.Load()
}

// noteWALBackedUpdateSuperseded folds the superseded bytes the update just added
// into a decaying peak per update. walBackedBudgetExceeded adds it
// to the superseded bytes, so the group checkpoints before the update that
// would cross the budget rather than after it.
func (c *Table) noteWALBackedUpdateSuperseded() {
	var delta uint64
	if now := c.walBackedSupersededBytes(); now > c.walBackedSupersededBeforeUpdate {
		delta = now - c.walBackedSupersededBeforeUpdate
	}
	c.walBackedSupersededPerUpdate = max(delta, c.walBackedSupersededPerUpdate-c.walBackedSupersededPerUpdate/8)
}
