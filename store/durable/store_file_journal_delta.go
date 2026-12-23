package durable

import (
	"errors"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const maxPooledJournalDeltaEntries = 4096

var journalDeltaOverflowPool = sync.Pool{}

func takeJournalDeltaEntries(n int) []storeio.RecoveryBatchEntry {
	if p := journalDeltaOverflowPool.Get(); p != nil {
		buf := *(p.(*[]storeio.RecoveryBatchEntry))
		if cap(buf) >= n {
			return buf[:0]
		}
	}
	return make([]storeio.RecoveryBatchEntry, 0, n)
}

func putJournalDeltaEntries(entries []storeio.RecoveryBatchEntry) {
	if entries == nil || cap(entries) > maxPooledJournalDeltaEntries {
		return
	}
	clear(entries)
	s := entries[:0]
	journalDeltaOverflowPool.Put(&s)
}

func (c *Table) bufferedJournalDeltaStagingCovered(
	coveredGeneration uint64,
) bool {
	published := c.committer.PublishedGeneration()
	physicalDurable := c.committer.DurableGeneration()
	if published == physicalDurable {
		return true
	}
	if published > coveredGeneration {
		return false
	}
	base := c.primaryCheckpointBase
	return base != nil && base.root.Generation == published
}

// bufferedJournalDeltaStateEligible rejects every non-overlay source of a
// visible generation. Exact-index resident deltas are deliberately allowed:
// replaying the same ordered primary mutations rebuilds identical postings.
func (c *Table) bufferedJournalDeltaStateEligible(
	coveredGeneration uint64,
) bool {
	return c.bufferedJournalDeltaStagingCovered(coveredGeneration) &&
		len(c.primaryPendingParents) == 0 &&
		len(c.primaryVolatileRetired) == 0 &&
		len(c.primaryMutationAdmitted) == 0 &&
		len(c.batchPrimaryAdmitted) == 0
}

// appendBufferedJournalDeltaLocked appends exactly one complete consecutive
// overlay interval without syncing it. Success advances only the appended
// watermark; the durable watermark remains unchanged until an explicit Flush
// fences the journal. complete=false is a conservative physical-fallback
// signal, including a gap, structural staging, or bounded journal capacity.
// preparedBufferedJournalDelta carries a prepared delta batch's pointer-free
// arena descriptors plus an optional transient heap-materialized slice when
// len(descs) > journalDeltaStackBatchCap so the prepare + append pair
// materializes large batches only once (while keeping <= 128-entry batches
// purely stack-allocated with zero heap allocations).
type preparedBufferedJournalDelta struct {
	descs           []journalDeltaDesc
	overflowEntries []storeio.RecoveryBatchEntry
}

func (c *Table) prepareBufferedJournalDeltaLocked(
	after, target uint64,
) (
	prepared preparedBufferedJournalDelta,
	plan storeio.RecoveryBatchPlan,
	complete bool,
	err error,
) {
	if target == after {
		return preparedBufferedJournalDelta{}, storeio.RecoveryBatchPlan{}, true, nil
	}
	if target < after ||
		after < c.journalDeltaGeneration.Load() {
		return preparedBufferedJournalDelta{}, storeio.RecoveryBatchPlan{}, false,
			storeio.ErrGenerationOrder
	}
	if !c.bufferedJournalDeltaStateEligible(after) {
		return preparedBufferedJournalDelta{}, storeio.RecoveryBatchPlan{}, false, nil
	}
	if c.journalDeltaDescs == nil {
		// This framing window is needed only by a foreground Flush that found a
		// consecutive overlay delta. Read-only opens and stores that close without
		// a logical delta never materialize it.
		c.journalDeltaDescs = newBufferedJournalDeltaDescScratch(c.options)
	}
	descs, covered, entryErr :=
		c.primaryUnifiedOverlay.checkpointDescs(
			c.journalDeltaDescs[:0], after, target,
		)
	if entryErr != nil {
		return preparedBufferedJournalDelta{}, storeio.RecoveryBatchPlan{}, false, entryErr
	}
	if !covered || len(descs) == 0 {
		return preparedBufferedJournalDelta{}, storeio.RecoveryBatchPlan{}, false, nil
	}
	var entries []storeio.RecoveryBatchEntry
	var overflowEntries []storeio.RecoveryBatchEntry
	if len(descs) <= journalDeltaStackBatchCap {
		var stackEntries [journalDeltaStackBatchCap]storeio.RecoveryBatchEntry
		entries = materializeJournalDeltaEntries(
			stackEntries[:0], c.primaryUnifiedOverlay.arena, descs,
		)
	} else {
		overflowEntries = materializeJournalDeltaEntries(
			takeJournalDeltaEntries(len(descs)), c.primaryUnifiedOverlay.arena, descs,
		)
		entries = overflowEntries
	}
	plan, planErr := c.journal.PrepareDeltaBatch(entries)
	if planErr != nil {
		putJournalDeltaEntries(overflowEntries)
		return preparedBufferedJournalDelta{}, storeio.RecoveryBatchPlan{}, false, planErr
	}
	if !c.journal.PreparedBatchFits(plan) {
		putJournalDeltaEntries(overflowEntries)
		return preparedBufferedJournalDelta{}, storeio.RecoveryBatchPlan{}, false, nil
	}
	return preparedBufferedJournalDelta{
		descs:           descs,
		overflowEntries: overflowEntries,
	}, plan, true, nil
}

func (c *Table) appendPreparedBufferedJournalDeltaLocked(
	target uint64, prepared preparedBufferedJournalDelta,
	plan storeio.RecoveryBatchPlan,
) (complete bool, err error) {
	entries := prepared.overflowEntries
	defer putJournalDeltaEntries(prepared.overflowEntries)
	if entries == nil {
		var stackEntries [journalDeltaStackBatchCap]storeio.RecoveryBatchEntry
		entries = materializeJournalDeltaEntries(
			stackEntries[:0], c.primaryUnifiedOverlay.arena, prepared.descs,
		)
	}
	before := c.journal.Cursor()
	if _, appendErr := c.journal.AppendPreparedDeltaBatch(
		target, entries, plan,
	); appendErr != nil {
		if errors.Is(appendErr, storeio.ErrRecoveryJournalFull) {
			return false, nil
		}
		return false, c.poisonJournalCommitOutcomeUnknown(appendErr)
	}
	written := c.journal.Cursor() - before
	c.journalDeltaAppendedGeneration.Store(target)
	c.journalDeltaRecords.Add(uint64(len(prepared.descs)))
	c.journalDeltaBytes.Add(written)
	c.journalDeltaBatchRecords.observe(uint64(len(prepared.descs)))
	c.journalDeltaBatchBytes.observe(written)
	return true, nil
}

func (c *Table) appendBufferedJournalDeltaLocked(
	after, target uint64,
) (complete bool, err error) {
	entries, plan, complete, prepareErr :=
		c.prepareBufferedJournalDeltaLocked(after, target)
	if prepareErr != nil || !complete || target == after {
		return complete, prepareErr
	}
	return c.appendPreparedBufferedJournalDeltaLocked(
		target, entries, plan,
	)
}

// carryBufferedJournalDeltaBeforeFoldLocked preserves a complete non-aligned
// overlay suffix before pressure materializes and recycles the overlay. It never
// syncs. A later explicit Flush fences this append plus any later suffix with
// one Sync. Gaps, structural state, and journal capacity return handled=false
// so the pressure caller takes the ordinary physical checkpoint instead.
func (c *Table) carryBufferedJournalDeltaBeforeFoldLocked() (
	handled bool, err error,
) {
	if !c.bufferedJournalDeltaLane() {
		return false, nil
	}
	if failure := c.PersistenceError(); failure != nil {
		return true, failure
	}
	view, logicalOK := c.writerLogicalView()
	if !logicalOK || view.state == nil {
		return true, ErrClosed
	}
	target := view.generation
	after := c.journalDeltaAppendedGeneration.Load()
	complete, appendErr :=
		c.appendBufferedJournalDeltaLocked(after, target)
	if appendErr != nil || !complete {
		return complete, appendErr
	}
	if recoveryJournalDeltaCarryHook != nil && target > after {
		recoveryJournalDeltaCarryHook(target)
	}
	return true, nil
}

type bufferedJournalDeltaDrainReason uint8

const (
	bufferedJournalDeltaDrainResource bufferedJournalDeltaDrainReason = 1 << iota
	bufferedJournalDeltaDrainJournal
)

// bufferedJournalDeltaPhysicalDrainReason classifies why another journal-only
// checkpoint would leave too little bounded staging for the next overlay fold.
// Journal durability may run arbitrarily far ahead of the rooted durability
// floor, but the resources held by those device-silent roots may not: committer
// descriptors, dirty cache frames, the free-log lineage they fence, and the
// bounded redo region are all finite.
//
// Half the descriptor arena, capped at 32 staged roots, is a deterministic
// upper bound independent of page shape. The dirty-byte guard retains one
// complete worst-case materialization. A second simultaneous reserve is not a
// safety requirement: materializePrimaryParentsLocked already drains a prior
// published cut and retries the intact overlay when the next fold cannot acquire
// frames. Reserving two made a wider but still resident-bounded dirty-leaf
// window force every cheap Flush onto the physical path.
func (c *Table) bufferedJournalDeltaPhysicalDrainReason(
	pendingBytes int,
) bufferedJournalDeltaDrainReason {
	if !c.bufferedJournalDeltaLane() {
		return 0
	}
	var reason bufferedJournalDeltaDrainReason
	queueLimit := min(
		32, max(1, fileVisibilitySlots(c.options.QueueSlots)/2),
	)
	if c.committer.Stats().QueuedGenerations >= uint64(queueLimit) {
		reason |= bufferedJournalDeltaDrainResource
	}
	reserve := c.options.maxTransactionBytes
	if c.cache.DirtyCapacityAvailable() < reserve {
		reason |= bufferedJournalDeltaDrainResource
	}

	// Budget this explicit Flush suffix plus one policy-sized future carry.
	// RecoveryBatchRecordPaddedSizeForPayload describes put/delete framing only;
	// a delta batch can add scalar metadata, and the compact lane caps this
	// estimate at 512 KiB. Exact planning still gates every current append, while
	// a future window larger than the reserve takes the bounded physical fallback.
	futureBytes := storeio.RecoveryBatchRecordPaddedSizeForPayload(
		c.journal.Header().SectorSize, primaryUnifiedOverlayRecords,
		c.primaryUnifiedOverlay.capacityBytes(),
	)
	futureBytes = min(
		futureBytes,
		int(recoveryJournalCompactFutureReserveBytes),
	)
	capacity := c.journal.MaxCapacity()
	cursor := c.journal.Cursor()
	if cursor > capacity {
		return reason | bufferedJournalDeltaDrainJournal
	}
	remaining := capacity - cursor
	current := uint64(pendingBytes)
	future := uint64(futureBytes)
	if current > remaining || future > remaining-current {
		reason |= bufferedJournalDeltaDrainJournal
	}
	return reason
}

// bufferedJournalDeltaPhysicalDrainNeeded is the boolean form used by callers
// and tests that do not need to distinguish finite staging from journal room.
func (c *Table) bufferedJournalDeltaPhysicalDrainNeeded(
	pendingBytes int,
) bool {
	return c.bufferedJournalDeltaPhysicalDrainReason(pendingBytes) != 0
}

// drainBufferedJournalDeltaResourcesLocked releases an older staged root when
// finite committer/cache resources are the only reason the current logical cut
// cannot remain journal-only. The caller restarts delta planning after success:
// recycling may have advanced both journal watermarks when the older root
// covered LiveEndGeneration, or retained them when a newer suffix still exists.
func (c *Table) drainBufferedJournalDeltaResourcesLocked(
	reason bufferedJournalDeltaDrainReason, alreadyDrained bool,
) (bool, error) {
	if reason != bufferedJournalDeltaDrainResource || alreadyDrained ||
		c.committer.PublishedGeneration() <=
			c.committer.DurableGeneration() {
		return false, nil
	}
	if err := c.flushBufferedPublishedLocked(); err != nil {
		return false, err
	}
	return true, nil
}

// drainBufferedJournalDeltaPhysicalLocked advances the physical durability and
// reclamation floor through the current explicit Flush cut. Ordinarily one
// checkpoint both materializes the pending overlay and drains the committer.
// If prior staged cuts have already consumed the materialization reserve, drain
// those first, then retry the still-intact overlay. Recycling is generation
// guarded, so the first drain cannot discard journal records newer than its
// rooted cut.
func (c *Table) drainBufferedJournalDeltaPhysicalLocked(
	target uint64,
) error {
	if c.cache.DirtyCapacityAvailable() < c.options.maxTransactionBytes ||
		c.committer.NeedsFrameCheckpointFor(c.options.maxTransactionPages) {
		if err := c.flushBufferedPublishedLocked(); err != nil {
			return err
		}
		if c.committer.DurableGeneration() >= target {
			return nil
		}
	}
	return c.checkpointBufferedLocked()
}

// checkpointBufferedJournalDeltaLocked makes the current ordinary
// buffered-visible cut durable with one journal Sync. Any suffix not already
// carried by non-aligned overlay pressure is appended first; a carried suffix
// needs no second append. It returns handled=false for any partial coverage,
// structural state, or journal-capacity failure, so the caller performs the
// existing full leaf/root checkpoint and recycles the journal.
//
// The batch retains every raw record rather than coalescing repeated keys.
// Recovery applies one entry per logical generation, so the reopened public
// generation lands exactly on target as well as reconstructing the same rows
// and exact-index postings. Once a complete suffix has been appended, a failed
// Sync is an unknown outcome: recovery may replay that suffix even though this
// Flush could not acknowledge it.
func (c *Table) checkpointBufferedJournalDeltaLocked() (
	handled bool, err error,
) {
	if !c.bufferedJournalDeltaLane() {
		return false, nil
	}
	if failure := c.PersistenceError(); failure != nil {
		return true, failure
	}
	view, logicalOK := c.writerLogicalView()
	if !logicalOK || view.state == nil {
		return true, ErrClosed
	}
	target := view.generation
	resourceDrained := false

restart:
	durableAfter := c.journalDeltaGeneration.Load()
	appendedAfter := c.journalDeltaAppendedGeneration.Load()
	if target < durableAfter || target < appendedAfter ||
		appendedAfter < durableAfter {
		return true, storeio.ErrGenerationOrder
	}
	reason := c.bufferedJournalDeltaPhysicalDrainReason(0)
	// Resource relief is profitable only for a cut this lane can finish with a
	// journal fence. An exceptional/structural cut must retain the old behavior:
	// publish its current physical state first, then let one committer Flush
	// coalesce that root with any older staged cut.
	if target > durableAfter &&
		!c.bufferedJournalDeltaStateEligible(appendedAfter) {
		if reason != 0 {
			return true, c.drainBufferedJournalDeltaPhysicalLocked(target)
		}
		return false, nil
	}
	if reason != 0 {
		drained, drainErr := c.drainBufferedJournalDeltaResourcesLocked(
			reason, resourceDrained,
		)
		if drainErr != nil {
			return true, drainErr
		}
		if drained {
			resourceDrained = true
			goto restart
		}
		return true, c.drainBufferedJournalDeltaPhysicalLocked(target)
	}
	if target == durableAfter {
		return true, nil
	}
	// The cheap cut may coexist with resident exact-index deltas: recovery
	// deterministically rebuilds them by replaying the same primary mutations.
	//
	// A device-silent row-overlay fold is also safe once the appended journal
	// watermark covers its complete generation. The committer's newer root is
	// only staged in memory; after a crash the old durable root plus the retained
	// journal reconstructs the same cut. primaryCheckpointBase identifies that
	// staged root exactly. Do not admit an arbitrary physical gap here: a
	// structural/COW publication newer than the appended watermark is not
	// represented by checkpointEntries and must take the ordinary full
	// checkpoint.
	if target > appendedAfter {
		entries, plan, complete, prepareErr :=
			c.prepareBufferedJournalDeltaLocked(appendedAfter, target)
		if prepareErr != nil {
			return true, prepareErr
		}
		if !complete {
			return false, nil
		}
		reason = c.bufferedJournalDeltaPhysicalDrainReason(
			plan.PaddedSize(),
		)
		if reason != 0 {
			drained, drainErr := c.drainBufferedJournalDeltaResourcesLocked(
				reason, resourceDrained,
			)
			if drainErr != nil {
				return true, drainErr
			}
			if drained {
				resourceDrained = true
				goto restart
			}
			return true, c.drainBufferedJournalDeltaPhysicalLocked(target)
		}
		complete, appendErr := c.appendPreparedBufferedJournalDeltaLocked(
			target, entries, plan,
		)
		if appendErr != nil {
			return true, appendErr
		}
		if !complete {
			return false, nil
		}
	}
	if recoveryJournalDeltaPreSyncHook != nil {
		recoveryJournalDeltaPreSyncHook(target)
	}
	started := time.Now()
	if syncErr := c.journal.Sync(c.journalPowerSafe); syncErr != nil {
		return true, c.poisonJournalCommitOutcomeUnknown(syncErr)
	}
	syncNS := uint64(time.Since(started))
	if recoveryJournalDeltaPostSyncHook != nil {
		recoveryJournalDeltaPostSyncHook(target)
	}

	// The watermark is the point of no return: only a completed journal fence
	// may make this generation observable as crash-safe. The physical committer
	// generation deliberately remains at the old root for allocator/recycle
	// decisions until pressure or Close performs a full fold.
	c.journalDeltaGeneration.Store(target)
	c.journalDeltaCheckpoints.Add(1)
	c.journalDeltaSyncNS.observe(syncNS)
	return true, nil
}

// closeRecoveryJournalLocked closes the journal file. The final checkpoint on
// Close already recycled it to the durable generation, so a reopen replays
// nothing.
func (c *Table) closeRecoveryJournalLocked() error {
	if c.journal == nil {
		return nil
	}
	journal := c.journal
	c.journal = nil
	return journal.Close()
}
