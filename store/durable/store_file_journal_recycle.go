package durable

import (
	"errors"
	"runtime"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func (c *Table) recycleRecoveryJournalLocked(baseGeneration uint64) error {
	if c.journalReplaying {
		// A checkpoint forced mid-replay (staging pressure from the replayed
		// mutations) must leave the journal intact: records past the replay
		// cursor exist nowhere else, and a crash before replay completes must
		// find them again. The post-replay checkpoint recycles explicitly.
		return nil
	}
	if !c.journalEnabled() || baseGeneration == 0 {
		return nil
	}
	// Committer staging pressure may flush an older rooted cut while either an
	// atomic or delta journal window still carries newer logical generations.
	// Retain every such window until the selected physical root covers its
	// authenticated end; Recycle independently enforces the same invariant.
	if c.journal.Cursor() != 0 &&
		baseGeneration < c.journal.LiveEndGeneration() {
		return nil
	}
	if baseGeneration < c.journal.BaseGeneration() {
		// The durable generation never regressed; nothing to recycle past.
		return nil
	}
	if runtime.GOOS == "darwin" && !c.closed && c.journalPowerSafe && c.pendingSplitFence == 0 {
		if c.orderSplitHeader {
			ordered, err := c.journal.OrderRecycleBeforeBatch(baseGeneration)
			if ordered {
				c.pendingSplitFence = baseGeneration
			}
			return c.finishRecoveryJournalRecycleLocked(baseGeneration, err, ordered)
		}
		// On an already-empty sync journal with a durably synced root, order
		// the BaseGeneration advance with F_BARRIERFSYNC instead of a second
		// F_FULLFSYNC. The next append's F_FULLFSYNC persists both header and
		// record together, and no older logical suffix exists for recovery.
		if c.syncJournalLane() && !c.journalBypass && c.journal.Cursor() == 0 && c.imageSplit.Load() == nil {
			ordered, err := c.journal.OrderRecycleBeforeBatch(baseGeneration)
			return c.finishRecoveryJournalRecycleLocked(baseGeneration, err, ordered)
		}
	}
	if c.closed && c.syncJournalLane() {
		return c.finishRecoveryJournalRecycleLocked(baseGeneration, c.journal.RecycleForClose(baseGeneration, c.journalPowerSafe), false)
	}
	var capture *storeio.ImageSplit
	if !c.closed && !c.journalBypass && c.journal.Cursor() != 0 && baseGeneration == c.journal.LiveEndGeneration() {
		capture = c.imageSplit.Load()
		if capture != nil {
			_ = c.journal.Flush()
			capture.CaptureCheckpoint(c.journal, baseGeneration)
		}
	}
	err := c.finishRecoveryJournalRecycleLocked(
		baseGeneration,
		c.journal.Recycle(baseGeneration, c.journalPowerSafe),
		false,
	)
	if capture != nil && err == nil {
		c.confirmImageSplit(capture, baseGeneration)
	}
	return err
}

func (c *Table) recycleRecoveryJournalResolvedLocked(
	baseGeneration uint64, resolve storeio.RecoveryConditionalResolver,
) error {
	if !c.journalEnabled() || baseGeneration == 0 {
		return nil
	}
	if baseGeneration < c.journal.BaseGeneration() {
		return nil
	}
	return c.finishRecoveryJournalRecycleLocked(
		baseGeneration,
		c.journal.RecycleResolved(
			baseGeneration, c.journalPowerSafe, resolve,
		),
		false,
	)
}

func (c *Table) recycleRecoveryJournalCertifiedPrefixLocked(
	baseGeneration uint64, resolve storeio.RecoveryConditionalResolver,
) error {
	if !c.journalEnabled() || baseGeneration == 0 {
		return nil
	}
	if baseGeneration < c.journal.BaseGeneration() {
		return nil
	}
	return c.finishRecoveryJournalRecycleLocked(
		baseGeneration,
		c.journal.RecycleCertifiedPrefix(
			baseGeneration, c.journalPowerSafe, resolve,
		),
		false,
	)
}

func (c *Table) finishRecoveryJournalRecycleLocked(
	baseGeneration uint64, recycleErr error, skipShrink bool,
) error {
	if recycleErr != nil {
		// A failed recycle is a device write or sync failure on the journal
		// header (Recycle never reports full), and it is terminal the same way a
		// failed record append is: the caller's mutation may already be
		// published, so returning a plain error would let every later Put
		// re-publish and re-fail forever with PersistenceError still nil.
		// Poison die-don't-retry and fail the shared group fence so no deposited
		// waiter is acknowledged out of a journal whose head can no longer move.
		poisoned := c.poisonJournal(recycleErr)
		c.journalGroup.fail(poisoned)
		return poisoned
	}
	if !skipShrink {
		if shrinkErr := c.shrinkRecoveryJournalIfGrownLocked(); shrinkErr != nil {
			poisoned := c.poisonJournal(shrinkErr)
			c.journalGroup.fail(poisoned)
			return poisoned
		}
	}
	c.journalDeltaGeneration.Store(baseGeneration)
	c.journalDeltaAppendedGeneration.Store(baseGeneration)
	// The checkpoint folded every deposited record into the durable root before
	// this recycle, so any group-commit waiter parked on an earlier ticket is now
	// durable via the root and must complete without waiting for a sync of the
	// records the recycle just discarded.
	c.journalGroup.recycleAdvance(c)
	return nil
}

// ensurePrimaryBatchConditionalJournalRoom guarantees a kind-4 record carrying
// entries fits before prepare appends. Capacity shortfalls take the ordinary
// pressure-checkpoint path and are not persistence poisons. A bypassed sync
// lane appends no conditional record either, so it needs no room.
func (c *Table) ensurePrimaryBatchConditionalJournalRoom(
	entries []storeio.RecoveryBatchEntry,
) error {
	if c.journalReplaying || !c.journalEnabled() || c.journalBypassed() {
		return nil
	}
	if c.checkpointGroup.Load() != nil {
		return c.ensurePrimaryBatchConditionalJournalRoomNoCheckpoint(entries)
	}
	plan, err := c.journal.PrepareConditionalBatch(entries)
	if err != nil {
		return err
	}
	if c.journal.PreparedBatchFitsAllocated(plan) {
		return nil
	}
	if c.journal.PreparedBatchFits(plan) {
		if err := c.journal.EnsureAdaptiveCapacityForBatch(
			plan, c.journalPowerSafe,
		); err != nil {
			return err
		}
		if c.journal.PreparedBatchFitsAllocated(plan) {
			return nil
		}
	}
	if err := c.growJournalForRecordLocked(plan.PaddedSize()); err != nil {
		return err
	}
	if c.journal.PreparedBatchFitsAllocated(plan) {
		return nil
	}
	if err := c.checkpointBufferedLocked(); err != nil {
		return err
	}
	c.automaticCheckpoints.Add(1)
	plan, err = c.journal.PrepareConditionalBatch(entries)
	if err != nil {
		return err
	}
	if c.journal.PreparedBatchFitsAllocated(plan) {
		return nil
	}
	if c.journal.PreparedBatchFits(plan) {
		if err := c.journal.EnsureAdaptiveCapacityForBatch(
			plan, c.journalPowerSafe,
		); err != nil {
			return err
		}
		if c.journal.PreparedBatchFitsAllocated(plan) {
			return nil
		}
	}
	if err := c.growJournalForRecordLocked(plan.PaddedSize()); err != nil {
		return err
	}
	if !c.journal.PreparedBatchFitsAllocated(plan) {
		return storeio.ErrRecoveryJournalFull
	}
	return nil
}

// journalHoldsConditional reports whether the journal's live window still holds
// any kind-4 record for markerID at epoch. The caller must hold the writer.
// Used by decision-log recycle legality and table-retirement barriers.
func (c *Table) journalHoldsConditional(
	markerID [16]byte, epoch uint64,
) (bool, error) {
	if !c.journalEnabled() || c.journal.Cursor() == 0 {
		return false, nil
	}
	found := false
	err := c.journal.Replay(c.journal.BaseGeneration(), func(rec storeio.RecoveryRecord) error {
		if rec.Kind == storeio.RecoveryRecordKindConditionalBatch &&
			rec.Conditional.MarkerID == markerID &&
			rec.Conditional.MarkerEpoch == epoch {
			found = true
		}
		return nil
	})
	return found, err
}

// journalHoldsAnyConditional reports whether the live window contains any
// database-transaction prepare. The caller holds writer. Checkpoint-group cold
// activation uses this before folding ordinary journals with a nil decision
// resolver; keeping the proof on the already-open journal also covers opaque
// caller-owned filenames that a conservative directory namespace scan must
// deliberately ignore.
func (c *Table) journalHoldsAnyConditional() (bool, error) {
	if !c.journalEnabled() || c.journal.Cursor() == 0 {
		return false, nil
	}
	found := false
	err := c.journal.Replay(c.journal.BaseGeneration(), func(rec storeio.RecoveryRecord) error {
		if rec.Kind == storeio.RecoveryRecordKindConditionalBatch {
			found = true
		}
		return nil
	})
	return found, err
}

// checkpointPastConditionalsLocked performs one bounded foreground checkpoint
// plus recycle that folds the live window past every conditional record. Used
// by the table-retirement barrier and laggard folding under decision-log
// region pressure. The caller holds the writer.
func (c *Table) checkpointPastConditionalsLocked(
	resolve recoveryJournalDecisionResolver, markerEpoch uint64,
) error {
	if failure := c.PersistenceError(); failure != nil {
		return failure
	}
	if err := c.preflightRecoveryJournalResolved(resolve, markerEpoch); err != nil {
		return err
	}
	if err := c.checkpointBufferedLocked(); err != nil {
		return err
	}
	physicalGeneration := c.committer.DurableGeneration()
	if err := c.recycleRecoveryJournalResolvedLocked(
		physicalGeneration,
		func(
			header storeio.RecoveryConditionalHeader, generation uint64,
		) (bool, error) {
			if resolve == nil {
				return false, ErrTableInDoubt
			}
			return resolve(
				header.MarkerID, header.MarkerEpoch, header.TxnID, generation,
			)
		},
	); err != nil {
		return err
	}
	c.automaticCheckpoints.Add(1)
	return nil
}

// checkpointPastCertifiedPrefixConditionalsLocked is the fixed-group variant.
// The authenticated certificate commits one prefix and aborts every later
// prepare. Aborted physical generations are validated and discarded without
// requiring the durable root to cover them.
func (c *Table) checkpointPastCertifiedPrefixConditionalsLocked(
	resolve recoveryJournalDecisionResolver, markerEpoch uint64,
) error {
	if failure := c.PersistenceError(); failure != nil {
		return failure
	}
	if err := c.preflightRecoveryJournalCertifiedPrefix(resolve, markerEpoch); err != nil {
		return err
	}
	if err := c.checkpointBufferedLocked(); err != nil {
		return err
	}
	physicalGeneration := c.committer.DurableGeneration()
	if err := c.recycleRecoveryJournalCertifiedPrefixLocked(
		physicalGeneration,
		func(
			header storeio.RecoveryConditionalHeader, generation uint64,
		) (bool, error) {
			if resolve == nil {
				return false, ErrTableInDoubt
			}
			return resolve(
				header.MarkerID, header.MarkerEpoch, header.TxnID, generation,
			)
		},
	); err != nil {
		return err
	}
	c.automaticCheckpoints.Add(1)
	return nil
}

// journalDepositLocked appends one redo record for a frame-deferred
// (buffered-visible) mutation under the writer and returns the group-commit
// ticket the caller waits on for the shared sync. It does NOT sync: the sync is
// amortized across concurrent callers by journalGroupAwait after the writer is
// released (phase 1 group commit, store_file_journal_group.go). Append order
// under the writer equals publish order equals generation order, so the on-disk
// record stream is byte-for-byte the per-caller path's — only the fsync is
// shared.
//
// A full journal forces a checkpoint — which folds the just-published mutation,
// and every earlier deposit, into a durable root and recycles the journal —
// exactly like dirty-cache pressure, after which the mutation is durable without
// its own record, so the ack is counted against the chain lane and a zero ticket
// is returned (there is no sync to wait for). The caller holds the writer and
// has already published the mutation's state. A returned ticket of zero means
// "already durable, do not wait"; any device append error poisons
// die-don't-retry and fails every waiter parked on the shared fence.
func (c *Table) journalDepositLocked(
	kind uint16, generation uint64, key, value []byte,
) (uint64, error) {
	if !c.bufferedJournalAckLane() || c.journalReplaying {
		return 0, nil
	}
	if !c.journal.Fits(len(key), len(value)) {
		return c.checkpointDepositLocked()
	}
	before := c.journal.Cursor()
	_, err := c.journal.Append(kind, generation, key, value)
	return c.finishDepositLocked(before, 1, err)
}

// The checkpoint includes the published mutation, so no sync ticket remains.
func (c *Table) checkpointDepositLocked() (uint64, error) {
	if err := c.checkpointBufferedLocked(); err != nil {
		return 0, err
	}
	c.automaticCheckpoints.Add(1)
	c.chainAcks.Add(1)
	return 0, nil
}

func (c *Table) finishDepositLocked(before, mutations uint64, err error) (uint64, error) {
	if err != nil {
		if errors.Is(err, storeio.ErrRecoveryJournalFull) {
			return c.checkpointDepositLocked()
		}
		// A checksummed body can survive a failed padding write.
		poisoned := c.poisonJournalCommitOutcomeUnknown(err)
		c.journalGroup.fail(poisoned)
		return 0, poisoned
	}
	c.journalAcks.Add(1)
	return c.journalGroup.depositBump(c.journal.Cursor()-before, mutations), nil
}

// journalBeforePublishLocked is the journal-backed synchronous lane's
// acknowledgement. It appends one redo record and syncs it at the point of no
// return of a primary canonical-frame mutation — after every fallible prepare
// step (routing, eligibility, split detection, dirty admission) has succeeded
// and before any reader-visible or in-memory-committed state changes — so
// visibility strictly follows durability. It is a no-op for buffered-visible
// (which journals after publishing, per its volatile-window contract), during
// replay, and while the lane is bypassed (journalBypassed). Journal capacity is
// ensured before the leaf frame is prepared
// (ensureBufferedPrimaryMutationCapacity), so the append cannot report full
// here; any append or sync error is a device failure and is terminal for the
// journal lane, poisoning die-don't-retry with nothing published. Append and
// Sync failures both have unknown commit outcome because a complete
// checksummed body may replay after reopen even when the padded write failed.
func (c *Table) journalBeforePublishLocked(
	deleting bool, generation uint64, key, value []byte,
) error {
	kind := uint16(storeio.RecoveryRecordKindPut)
	if deleting {
		kind = storeio.RecoveryRecordKindDelete
		value = nil
	}
	c.logRowChange(deleting, generation, key, value)
	return c.journalRecordBeforePublishLocked(kind, generation, key, value)
}

func (c *Table) journalRecordBeforePublishLocked(
	kind uint16, generation uint64, key, value []byte,
) error {
	if !c.syncJournalLane() || c.journalReplaying || c.journalBypass {
		return nil
	}
	before := c.journal.Cursor()
	if _, err := c.journal.Append(kind, generation, key, value); err != nil {
		return c.poisonJournalCommitOutcomeUnknown(err)
	}
	return c.syncBeforePublishLocked(before, 1)
}

func (c *Table) syncBeforePublishLocked(before, mutations uint64) error {
	bytes := c.journal.Cursor() - before
	started := time.Now()
	if err := c.journal.Sync(c.journalPowerSafe); err != nil {
		return c.poisonJournalCommitOutcomeUnknown(err)
	}
	syncNS := uint64(time.Since(started))
	c.heldSyncedLocked()
	if recoveryJournalPostSyncHook != nil {
		recoveryJournalPostSyncHook()
	}
	c.journalAcks.Add(1)
	c.journalStrictSyncs.Add(1)
	c.journalStrictRecords.Add(1)
	c.journalStrictMutations.Add(mutations)
	c.journalStrictBytes.Add(bytes)
	c.journalStrictSyncNS.observe(syncNS)
	return nil
}

// journalBatchBeforePublishLocked is the sync lane's batch acknowledgement: it
// appends the batch's single redo record and syncs it at the batch's point of no
// return — after every document's fallible prepare and every leaf frame's dirty
// admission, and before any leaf pointer is published — so no reader observes any
// member of the batch before the whole group is durable. Journal capacity is
// ensured for the whole record before prepare (ensurePrimaryBatchJournalRoom), so
// the append cannot report full here; an append or sync error is a device failure
// and poisons die-don't-retry with unknown outcome because recovery may accept
// the checksummed body and replay it atomically. It is a no-op for buffered-
// visible (which journals its batch after publishing), during replay, and while
// the lane is bypassed (journalBypassed).
func (c *Table) journalBatchBeforePublishLocked(generation uint64) error {
	if !c.syncJournalLane() || c.journalReplaying || c.journalBypass {
		return nil
	}
	before := c.journal.Cursor()
	if err := c.appendJournalBatchLocked(generation); err != nil {
		return c.poisonJournalCommitOutcomeUnknown(err)
	}
	return c.syncBeforePublishLocked(before, uint64(len(c.batchJournalEntries)))
}

// The writer resets the plan with the entries on every rebuild. Capacity
// changes leave record sizing intact. The encoder still validates final bytes.
func (c *Table) prepareJournalBatchLocked() (storeio.RecoveryBatchPlan, error) {
	if c.batchJournalPlan.PaddedSize() == 0 {
		plan, err := c.journal.PrepareBatch(c.batchJournalEntries)
		if err != nil {
			return plan, err
		}
		c.batchJournalPlan = plan
	}
	return c.batchJournalPlan, nil
}

func (c *Table) appendJournalBatchLocked(generation uint64) error {
	plan, err := c.prepareJournalBatchLocked()
	if err != nil {
		return err
	}
	_, err = c.journal.AppendPreparedBatch(generation, c.batchJournalEntries, plan)
	return err
}

// journalBatchDepositLocked is the buffered-visible lane's batch acknowledgement:
// it appends the already-published batch's single redo record under the writer
// and returns the group-commit ticket the caller waits on for the shared sync,
// the group-commit analogue of journalDepositLocked. The whole batch is one
// record and thus one ticket. Capacity is ensured before prepare, but the
// full-journal fallback is kept for the same reason the single-record path keeps
// it — a checkpoint folds the just-published batch into a durable root and
// recycles, after which the batch is durable without its own record (zero ticket
// returned). The caller holds the writer and has already published the batch's
// state.
func (c *Table) journalBatchDepositLocked(generation uint64) (uint64, error) {
	if !c.bufferedJournalAckLane() || c.journalReplaying {
		return 0, nil
	}
	before := c.journal.Cursor()
	err := c.appendJournalBatchLocked(generation)
	return c.finishDepositLocked(before, uint64(len(c.batchJournalEntries)), err)
}

// ensurePrimaryBatchJournalRoom guarantees the whole batch record fits the
// preallocated journal before the batch prepares any frame, folding and recycling
// a full journal now — exactly as the single-document sync lane folds a full
// journal in ensureBufferedPrimaryMutationCapacity — so neither the sync lane's
// point-of-no-return append nor the buffered lane's post-publish append can meet
// a full journal mid-commit. It is a no-op when no journal is configured and
// while the sync lane is bypassed, which appends no record to make room for.
func (c *Table) ensurePrimaryBatchJournalRoom() error {
	if c.journalReplaying || c.journalBypassed() ||
		!c.bufferedJournalAckLane() && !c.syncJournalLane() {
		return nil
	}
	plan, err := c.prepareJournalBatchLocked()
	if err != nil {
		return err
	}
	if c.journal.PreparedBatchFits(plan) {
		return nil
	}
	if c.bufferedJournalAckLane() {
		if uint64(plan.PaddedSize()) > c.journal.MaxCapacity() {
			// The buffered acknowledgement lane publishes before depositing its
			// kind-3 record. An oversized record deliberately takes that deposit's
			// physical-checkpoint fallback; pre-publish checkpoint/replan would
			// repeat forever because this compact journal never grows for kind 3.
			return nil
		}
	}
	if c.syncJournalLane() {
		if err := c.growJournalForRecordLocked(plan.PaddedSize()); err != nil {
			return err
		}
		if c.journal.PreparedBatchFits(plan) {
			return nil
		}
		if grown, err := c.growJournalWindowLocked(plan.PaddedSize()); err != nil {
			return err
		} else if grown && c.journal.PreparedBatchFits(plan) {
			return nil
		}
	}
	if err := c.checkpointBufferedLocked(); err != nil {
		return err
	}
	c.automaticCheckpoints.Add(1)
	if c.syncJournalLane() && !c.journal.PreparedBatchFits(plan) {
		if err := c.growJournalForRecordLocked(plan.PaddedSize()); err != nil {
			return err
		}
		if !c.journal.PreparedBatchFits(plan) {
			return storeio.ErrRecoveryJournalFull
		}
	}
	return nil
}

// bufferedJournalDeltaStagingCovered reports whether the committer either has
// no device-silent root or its newest staged root is exactly the heap fold named
// by primaryCheckpointBase and is already represented by complete journal
// appends through coveredGeneration. An arbitrary structural/COW publication
// must never borrow the overlay delta lane.
