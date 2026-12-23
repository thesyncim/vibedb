package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// ErrPrimaryBatchUnsupportedLane reports an Update on an ordered-primary
// table whose durability lane publishes through the committer generation
// fence rather than the canonical dirty frames a primary batch commits on. That
// is DurabilityAsyncVisible and the journal-less synchronous lane reached by
// reopening an async-created store as DurabilitySync. The three logical lanes a
// primary batch supports — buffered-visible, buffered-visible+journal, and
// sync-journal — all take the deferred canonical path, where one generation
// carries the whole group.
var ErrPrimaryBatchUnsupportedLane = errors.New(
	"vibedb: ordered primary Update requires a buffered-visible or sync-journal lane",
)

var errPrimaryBatchExactCheckpointRequired = errors.New(
	"vibedb: ordered primary stable-slot exact delta requires checkpoint",
)

// Ordinary overlay pressure folds the live window and retries a handful of
// times, matching point Put. Declining to COW after the first exact-overlay
// fill would rewrite compact primary leaves for the rest of a write burst.
const primaryOrdinaryOverlayPressureRetries = 3

// primaryWaitingRowsPerLeaf is how many changes a batch may bring to each leaf
// and still wait in memory: half of what one leaf can have waiting.
const primaryWaitingRowsPerLeaf = storeio.CommonPrimaryLeafWideSlots / 2

// primarySlotGeometryMaintained reports whether the table keeps the
// 256-slot leaf geometry mask probes address. Exact indexes have always
// required it; tin indexes need the same stable slots for pruned candidate
// masks, and declare it through the tin flag rather than the physical
// index count. Scan-oriented tables without either keep unindexed
// stripes of any width.
func primarySlotGeometryMaintained(root storeio.StateRoot) bool {
	return root.IndexCount != 0 ||
		root.Options&storeio.StateOptionTinIndexes != 0
}

// primaryBatchMaintainOverlaySlots reports whether leaves should stay within
// the 256-slot geometry so every row has a stable 8-bit PostingSlot. Replicated
// CheckpointGroup tables with primaryUnifiedOverlay maintain 256-slot
// leaves even when unindexed so high-churn UPDATEs and bulk DELETEs absorb
// directly into the in-memory overlay instead of re-encoding wide stripes.
func (c *Table) primaryBatchMaintainOverlaySlots(root storeio.StateRoot) bool {
	if primarySlotGeometryMaintained(root) {
		return true
	}
	if c == nil || c.primaryUnifiedOverlay == nil {
		return false
	}
	g := c.checkpointGroup.Load()
	return g != nil && g.opts.OverlaySlotGeometry
}

func primaryUnifiedOverlayFoldExtent(
	payloadBytes int, quantum, maxLeafBytes uint32,
) (uint32, bool) {
	if payloadBytes < 0 || quantum == 0 || maxLeafBytes < quantum {
		return 0, false
	}
	need := uint64(storeio.PageHeaderSize) + uint64(payloadBytes) +
		uint64(storeio.PageTrailerSize)
	quantum64 := uint64(quantum)
	if need > ^uint64(0)-(quantum64-1) {
		return 0, false
	}
	extent := (need + quantum64 - 1) / quantum64 * quantum64
	if extent < quantum64 || extent > uint64(maxLeafBytes) ||
		extent > uint64(storeio.CommonPrimaryLeafMaxExtentBytes) ||
		extent > uint64(^uint32(0)) {
		return 0, false
	}
	return uint32(extent), true
}

// primaryBatchMutation is one resolved key in a primary Update: its resident
// route and document bytes (nil for a delete). Keys and values borrow the
// WriteBatch arena, stable for the whole Update.
type primaryBatchMutation struct {
	key            []byte
	value          []byte
	stored         storeio.CommonPrimaryLeafValue
	resident       storeio.ResidentPrimaryRoute
	remove         bool
	found          bool
	oldSlot        uint8
	capturedOldRaw bool
	oldRawOff      int
	oldRawLen      int
}

// primaryBatchLeaf accumulates every mutation a batch routes to one leaf and the
// single rewritten frame they fold into. One frame is admitted per touched leaf,
// no matter how many of the batch's documents land in it: N puts into one leaf
// rewrite the leaf once, not N times.
type primaryBatchLeaf struct {
	resident     storeio.ResidentPrimaryRoute
	firstKey     []byte
	pending      filePrimaryPendingParent
	pendingIndex int
	// tailLineageIndex is the current descendant in primaryTailSplit, or -1
	// when the resident route still resolves through the sealed graph/pending
	// parent table.
	tailLineageIndex int
	nextLeaf         storeio.PageRef
	imageOffset      int
	imageLength      int
	applied          int
	frameGen         uint64
	initialLen       int
	finalLen         int
	docDelta         int
	mutationAt       int
	mutationEnd      int
	stableSlots      bool
	columnMerged     bool // built without rows, so structuralRows is empty
	// tailAppendOnly is true only when this build successfully encoded an
	// append-only image for the active trailing volatile lineage leaf. It
	// carries the already-rendered source proof into tail fitting so that helper
	// need not reacquire and render the same leaf a second time.
	tailAppendOnly bool
	skip           bool
	// basePage is a copy of the leaf's pre-batch page, kept only when the
	// batch rewrites slots with exact indexes active. It lets exact-index
	// preparation diff the base and final bucket contributions and emit
	// overlay records solely for changed (term, tile) pairs instead of a
	// whole-bucket rebase on every insert/delete batch.
	basePage []byte
}

// stagedPrimaryBatch is the opaque product of stagePrimaryBatchLocked: dirty
// frames and exact-index prep are admitted but not reader-visible. The single-
// table Update path fences with a kind-3 journal record before publish;
// multi-table commit (T4) fences with a kind-4 conditional record via
// preparePrimaryBatchConditionalLocked, then publishes under externally held
// snapshot gates.
type stagedPrimaryBatch struct {
	state           *fileStoreState
	generation      uint64
	preparedExact   primaryExactPrepared
	preparedOverlay primaryUnifiedOverlayBatchPrepared
	overlayCount    uint64
	tailSplit       *primaryTailSplitStage
	syncOverlay     bool
	columnarCut     bool
	live            bool
}

// updatePrimaryBatch applies one WriteBatch to the ordered primary graph as one
// logical failure-atomic publication. It is the engine of Table.Update.
//
// Every document is routed and its final leaf frame is prepared before the
// logical batch becomes durable. If that final image does not fit, one
// content-equivalent topology generation prepares all required ranges and the
// batch is replanned. One journal record then covers the complete logical group
// with one sync, and every logical leaf change publishes in one generation, so a
// reader sees all of the batch or none of it. A failure after topology preparation
// can leave logical content unchanged while Generation advances.
//
// Single-table Update recomposes stage → kind-3 journal fence → publish
// with its own snapshotGate acquisition so on-disk journal bytes stay
// byte-identical to the pre-phase-split path.
func (c *Table) updatePrimaryBatch(fn func(*WriteBatch) error) error {
	return c.updatePrimaryBatchWithHandle(fn, false)
}

// updatePrimaryBatchPrivate uses the reusable internal owner wrapper. The
// callback must remain package-private and must never retain the batch.
func (c *Table) updatePrimaryBatchPrivate(fn func(*WriteBatch) error) error {
	return c.updatePrimaryBatchWithHandle(fn, true)
}

// applyPreparedPrimaryBatch commits an already-staged, caller-owned WriteBatch
// (for example a single-table Database.Update / UpdateTables) without
// cloning its entries, keys, or values into the table's scratch batch.
func (c *Table) applyPreparedPrimaryBatch(batch *WriteBatch) (err error) {
	if c == nil {
		return ErrClosed
	}
	c.writer.Lock()
	var journalTarget uint64
	defer func() {
		groupWait := journalTarget != 0
		if groupWait {
			c.durabilityWait.Add(1)
		}
		c.writer.Unlock()
		if groupWait {
			err = errors.Join(err, c.journalGroupAwait(journalTarget))
			c.durabilityWait.Done()
		}
	}()
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		return err
	}
	if c.closed {
		return ErrClosed
	}
	if failure := c.PersistenceError(); failure != nil {
		return failure
	}
	if !c.deferredCanonicalLane() {
		return ErrPrimaryBatchUnsupportedLane
	}
	if batch == nil || len(batch.entries) == 0 {
		return nil
	}
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return err
	}
	if err := c.ensureOrdinaryBufferedRecoveryJournalLocked(); err != nil {
		return err
	}
	_, target, applyErr := c.applyPrimaryBatch(batch)
	journalTarget = target
	return applyErr
}

func (c *Table) updatePrimaryBatchWithHandle(
	fn func(*WriteBatch) error,
	private bool,
) (err error) {
	if c == nil {
		return ErrClosed
	}
	c.writer.Lock()
	var journalTarget uint64
	defer func() {
		// The buffered-journal lane deposited the batch's single redo record under
		// the writer; release the writer, then share one journal sync across
		// concurrent Update/Put callers on the group fence (phase 1 group commit).
		groupWait := journalTarget != 0
		if groupWait {
			c.durabilityWait.Add(1)
		}
		c.writer.Unlock()
		if groupWait {
			err = errors.Join(err, c.journalGroupAwait(journalTarget))
			c.durabilityWait.Done()
		}
	}()
	if err := c.rejectCheckpointGroupOwner(); err != nil {
		return err
	}
	if c.closed {
		return ErrClosed
	}
	if failure := c.PersistenceError(); failure != nil {
		return failure
	}
	if !c.deferredCanonicalLane() {
		return ErrPrimaryBatchUnsupportedLane
	}
	var batch *WriteBatch
	if private {
		batch = c.filePrivateWriteBatch()
		defer c.releasePrivateFileWriteBatch(batch)
	} else {
		batch = c.fileWriteBatch()
		defer c.releaseFileWriteBatch(batch)
	}
	if err := fn(batch); err != nil {
		return err
	}
	if len(batch.entries) == 0 {
		return nil
	}
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return err
	}
	if err := c.ensureOrdinaryBufferedRecoveryJournalLocked(); err != nil {
		return err
	}
	_, target, applyErr := c.applyPrimaryBatch(batch)
	journalTarget = target
	return applyErr
}

// applyPrimaryBatch runs the stage/durability/publish protocol, retrying inside
// stage after a leaf split or a capacity checkpoint. It reports whether a
// generation was published and, for the buffered-journal lane, the group-commit
// ticket the caller must wait on for the shared sync after releasing the writer
// (zero when there is nothing to wait on). The sync lane fences before publish
// inside this call and returns a zero ticket.
func (c *Table) applyPrimaryBatch(batch *WriteBatch) (published bool, ticket uint64, resultErr error) {
	// When the split header used an ordering barrier, the following batch
	// sync covers it. On a rejected batch finish the header independently.
	// Keep deallocation behind both fences and outside staged page ownership.
	defer func() {
		generation := c.pendingSplitFence
		if generation == 0 {
			return
		}
		c.pendingSplitFence = 0
		if c.PersistenceError() != nil {
			return
		}
		if !published {
			if err := c.journal.Sync(true); err != nil {
				resultErr = errors.Join(resultErr, c.poisonJournal(err))
				return
			}
		}
		err := c.punchNewPhysicalGenerationLocked(generation)
		if err == nil {
			err = c.truncateTailIfSafeLocked()
		}
		if err != nil {
			// The caller must never treat an already published batch as
			// rejected and safe to retry after a reclamation error.
			if published {
				err = c.poisonJournalCommitOutcomeUnknown(err)
			}
			resultErr = errors.Join(resultErr, err)
		}
	}()
	staged, err := c.stagePrimaryBatchLocked(batch)
	if err != nil {
		return false, 0, err
	}
	if !staged.live {
		return false, 0, nil
	}
	// Point of no return for the sync lane: every fallible prepare has
	// succeeded and every leaf frame is admitted dirty but not yet
	// reader-visible. One kind-3 batch record covers the whole group with one
	// sync; a device failure poisons and publishes nothing.
	if err := c.journalBatchBeforePublishLocked(
		staged.generation,
	); err != nil {
		c.unwindStagedPrimaryBatch(&staged)
		return false, 0, err
	}
	// Point of no return passed: these frames are about to become reachable
	// through the batch's atomic router publication. Retire only the failure-
	// unwind bookkeeping; MarkUnreachable would discard live pages. Leaving
	// this slice populated also falsely makes every later buffered journal-
	// delta checkpoint ineligible.
	c.batchPrimaryAdmitted = c.batchPrimaryAdmitted[:0]
	c.publishPrimaryBatch(staged)
	if c.buffered() {
		// Buffered-visible deposits its already-published batch's redo record
		// for the shared group sync after the writer is released.
		target, ackErr := c.journalBatchDepositLocked(
			staged.generation,
		)
		if ackErr != nil {
			return true, 0, ackErr
		}
		return true, target, nil
	}
	return true, 0, nil
}

// stagePrimaryBatchLocked materializes any pending overlay, plans and builds
// every touched leaf, reserves capacity, and admits overflow chains plus leaf
// frames. It stops before any journal fence: the caller chooses kind-3
// (single-table Update) or kind-4 (conditional prepare). The writer must
// already be held. On success with live == true the returned unwind clears
// every admitted frame; call it on any failure before publish. On a no-op
// batch (absent deletes only) live is false and unwind is a no-op.
func (c *Table) stagePrimaryBatchLocked(
	batch *WriteBatch,
) (stagedPrimaryBatch, error) {
	// Repeated snapshots can seal every batch without advancing the
	// reader floor. If those folds have exhausted the epoch
	// reuse pool, let the next split advance the physical root. A single
	// continuous append window can still extend its existing lineage.
	if len(c.primaryEpochRetired) >= primaryEpochPoolMaxSlabRetained &&
		c.primaryTailSplit == nil && c.canSplitIndexedOverlay() && !c.primaryUnifiedOverlay.hasPending() {
		c.primaryTailFallbackOnce = true
	}
	// A tail can run out of journal, posting or page capacity. Fold
	// the published window once, then retry from its new physical root.
	// A second miss uses the general splitter without another tail attempt.
	staged, err := c.stagePrimaryBatchForJournalLocked(batch, false)
	if err != errIndexedTailRetry {
		return staged, err
	}
	c.absorbOverlayOnCOW = false
	if c.primaryTailSplit != nil {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return stagedPrimaryBatch{}, err
		}
		staged, err = c.stagePrimaryBatchForJournalLocked(batch, false)
		if err != errIndexedTailRetry {
			return staged, err
		}
		c.absorbOverlayOnCOW = false
	}
	c.primaryTailFallbackOnce = true
	return c.stagePrimaryBatchForJournalLocked(batch, false)
}

// A standalone transaction log acknowledges every participant journal
// before its decision. It can therefore extend the same logical cut as a
// synchronous single-table batch. Keep the larger conditional record and
// the transaction's joint snapshot gates. Group checkpoints own a different
// recovery boundary and continue to stage against their physical roots.
func (c *Table) stageTxnParticipantLocked(batch *WriteBatch) (stagedPrimaryBatch, error) {
	if c.checkpointGroup.Load() == nil && c.useSyncPointCut() {
		if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
			return stagedPrimaryBatch{}, err
		}
		if staged, handled, err := c.stagePrimaryBatchConditionalOverlayLocked(batch); handled {
			return staged, err
		}
	}
	return c.stagePrimaryBatchConditionalLocked(batch)
}

// stagePrimaryBatchConditionalLocked stages a multi-table target
// after reserving room for its larger kind-4 conditional journal record. The
// ordinary buffered single-table lane keeps its compact kind-3 journal
// policy and physical-checkpoint fallback.
func (c *Table) stagePrimaryBatchConditionalLocked(
	batch *WriteBatch,
) (stagedPrimaryBatch, error) {
	// Conditional planners read the physical root directly. Fold a pending
	// point-write suffix before they assign the next journal generation.
	if c.packedLogicalCutPending() {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationSnapshot); err != nil {
			return stagedPrimaryBatch{}, err
		}
	}
	return c.stagePrimaryBatchForJournalLocked(batch, true)
}

// stagePrimaryBatchOrdinaryOverlayLocked publishes one inline Put batch
// through the same unified row overlay as point Put, plus exact-index overlay
// deltas. Replacements keep posting slots; inserts claim hashed free slots.
// Primary leaves stay clean until Flush. Deletes, overflow, overlay tombstones,
// and geometry that cannot fit decline to the compact COW path without mutating
// overlay state. A declined overlay window is absorbed into that dirty COW
// image (or into a later topology split) instead of barrier-folding first.
// Overlay record or intern pressure folds the live window and retries so a
// long indexed burst does not fall back to rewriting compact leaves.
func (c *Table) stagePrimaryBatchOrdinaryOverlayLocked(
	batch *WriteBatch,
) (staged stagedPrimaryBatch, handled bool, err error) {
	if c == nil || batch == nil || len(batch.entries) == 0 ||
		c.primaryUnifiedOverlay == nil {
		return stagedPrimaryBatch{}, false, nil
	}
	if len(c.primaryPendingOverflowRetire) != 0 ||
		len(c.primaryMutationAdmitted) != 0 ||
		len(c.batchPrimaryAdmitted) != 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	for attempt := 0; attempt < primaryOrdinaryOverlayPressureRetries; attempt++ {
		// Journaled batches can extend a synchronous point-write cut.
		// Concurrent buffered writers still need a physical barrier.
		if c.packedLogicalCutPending() && !c.useSyncPointCut() {
			if err := c.materializePrimaryParentsLocked(
				primaryMaterializationBarrier,
			); err != nil {
				return stagedPrimaryBatch{}, true, err
			}
		}
		staged, handled, pressure, err :=
			c.tryStagePrimaryBatchOrdinaryOverlayLocked(batch, false)
		if err != nil {
			return staged, true, err
		}
		if handled {
			return staged, true, nil
		}
		if !pressure {
			return stagedPrimaryBatch{}, false, nil
		}
		if !c.primaryUnifiedOverlay.hasPending() &&
			len(c.primaryPendingParents) == 0 {
			return stagedPrimaryBatch{}, false, nil
		}
		if err := c.materializePrimaryOverlayPressureLocked(); err != nil {
			return stagedPrimaryBatch{}, true, err
		}
	}
	return stagedPrimaryBatch{}, false, nil
}

// Both conditional paths reserve a prepare record before admission.
// Pressure declines the overlay so the caller can retry with physical pages.
func (c *Table) stagePrimaryBatchConditionalOverlayLocked(
	batch *WriteBatch,
) (staged stagedPrimaryBatch, handled bool, err error) {
	if c == nil || batch == nil || len(batch.entries) == 0 ||
		c.primaryUnifiedOverlay == nil {
		return stagedPrimaryBatch{}, false, nil
	}
	if len(c.primaryPendingOverflowRetire) != 0 ||
		len(c.primaryMutationAdmitted) != 0 ||
		len(c.batchPrimaryAdmitted) != 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	staged, handled, _, err = c.tryStagePrimaryBatchOrdinaryOverlayLocked(batch, true)
	return staged, handled || err != nil, err
}

func (c *Table) primaryBatchShouldSkipInsertOverlay(
	state *fileStoreState, batch *WriteBatch,
) (bool, error) {
	if c == nil || batch == nil || state == nil || len(batch.entries) == 0 {
		return false, nil
	}
	router := c.primaryRouter.Load()
	overlay := c.primaryUnifiedOverlay
	if router == nil || overlay == nil {
		return false, nil
	}
	// Sample evenly across the batch (or inspect every entry for batches up to
	// 64 entries) and skip the overlay only when a strict majority of sampled
	// entries are new-key inserts. Checking only entry 0 mistakenly bypassed
	// the overlay for update-heavy batches that happened to begin with one new
	// key.
	n := len(batch.entries)
	sampleCount := n
	if sampleCount > 64 {
		sampleCount = 32
	}
	majority := sampleCount / 2
	nonInsertCutoff := (sampleCount + 1) / 2
	newInserts := 0
	nonInserts := 0
	for si := 0; si < sampleCount; si++ {
		ei := si
		if sampleCount < n {
			ei = (si * n) / sampleCount
		}
		entry := batch.entries[ei]
		if entry.remove {
			nonInserts++
			if nonInserts >= nonInsertCutoff {
				return false, nil
			}
			continue
		}
		key := batch.key(entry)
		resident, err := c.currentPrimaryResidentRoute(state, key)
		if err != nil {
			return false, err
		}
		lease, err := router.AcquireLeaf(c.cache, resident)
		if err != nil {
			return false, err
		}
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
			lease.Header(), lease.Payload(), c.storeID, resident.Bucket,
		)
		if !ok {
			lease.Release()
			return false, nil
		}
		_, baseFound := stripe.FindKey(key)
		lease.Release()
		_, disposition, _ := overlay.lookup(
			resident.Bucket, resident.Hash, key, state.root.Generation,
		)
		isNewInsert := disposition == primaryUnifiedOverlayMissing && !baseFound
		if isNewInsert {
			newInserts++
			if newInserts > majority {
				return true, nil
			}
		} else {
			nonInserts++
			if nonInserts >= nonInsertCutoff {
				return false, nil
			}
		}
	}
	return newInserts > majority, nil
}

// Indexed batches can keep a single bucket in the overlay across a split
// when the structural commit owns both the root and the journal cut.
func (c *Table) canSplitIndexedOverlay() bool {
	return c.primaryExactActive() && c.syncJournalLane() &&
		c.checkpointGroup.Load() == nil && !c.journalReplaying &&
		!c.journalBypass && c.journalEnabled() && !c.isColumnar()
}

func (c *Table) tryStagePrimaryBatchOrdinaryOverlayLocked(
	batch *WriteBatch,
	conditional bool,
) (staged stagedPrimaryBatch, handled bool, pressure bool, err error) {
	// Only the physical base escapes to the staged batch. Plan against
	// the visible generation so point writes and batches see each other.
	base := c.state.Load()
	state := base
	grouped := conditional && c.checkpointGroup.Load() != nil
	syncOverlay := !grouped && c.useSyncPointCut()
	var current fileStoreState
	if syncOverlay {
		view, ok := c.writerLogicalView()
		if !ok || view.state == nil {
			return stagedPrimaryBatch{}, true, false, storeio.ErrGenerationOrder
		}
		current = view.planningState()
		state = &current
	}
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return stagedPrimaryBatch{}, false, false, nil
	}
	if state.root.Generation == 0 ||
		state.root.Generation >= uint64(1)<<48 {
		return stagedPrimaryBatch{}, true, false, storeio.ErrGenerationOrder
	}
	c.primaryUnifiedSeen = true
	c.recyclePrimaryUnifiedOverlayIfSafe()
	c.batchOverlayFilledEmpty = c.batchOverlayFilledEmpty[:0]
	c.batchOverlayPlanned = false
	if len(batch.entries) > 32 && (conditional || primarySlotGeometryMaintained(state.root) && !c.canSplitIndexedOverlay()) {
		skip, skipErr := c.primaryBatchShouldSkipInsertOverlay(state, batch)
		if skipErr != nil {
			return stagedPrimaryBatch{}, true, false, skipErr
		}
		if skip {
			return stagedPrimaryBatch{}, false, false, nil
		}
	}
	if err := c.planPrimaryBatch(state, batch); err != nil {
		return stagedPrimaryBatch{}, true, false, err
	}
	c.batchOverlayPlanned = true
	if len(c.batchPrimaryLeaves) == 0 || len(c.batchPrimaryMutations) == 0 {
		return stagedPrimaryBatch{}, false, false, nil
	}
	if !conditional && len(c.batchPrimaryMutations) > primaryWaitingRowsPerLeaf*len(c.batchPrimaryLeaves) {
		// Each leaf gets enough rows to pay for its own rewrite.
		return stagedPrimaryBatch{}, false, false, nil
	}
	allowDeletes := state.root.Options&storeio.StateOptionTinIndexes == 0
	for index := range c.batchPrimaryMutations {
		mutation := &c.batchPrimaryMutations[index]
		if mutation.remove {
			if !allowDeletes {
				return stagedPrimaryBatch{}, false, false, nil
			}
			continue
		}
		if mutation.stored.IsOverflow() ||
			len(mutation.stored.Inline) == 0 ||
			len(mutation.stored.Inline) > c.options.InlineValueBytes {
			return stagedPrimaryBatch{}, false, false, nil
		}
	}

	generation := state.root.Generation + 1
	overlay := c.primaryUnifiedOverlay
	if overlay.waitingBytesExceeded() {
		return stagedPrimaryBatch{}, false, false, nil
	}
	maxPayload := storeio.CommonPrimaryLeafMaxExtentBytes -
		storeio.PageHeaderSize - storeio.PageTrailerSize
	c.batchOverlayMutations = c.batchOverlayMutations[:0]
	c.batchOldRawArena = c.batchOldRawArena[:0]
	overlayDocDelta := 0
	skippedDeletes := 0
	router := c.primaryRouter.Load()
	if router == nil {
		return stagedPrimaryBatch{}, false, false, nil
	}

	for leafIndex := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[leafIndex]
		lease, acquireErr := router.AcquireLeaf(c.cache, leaf.resident)
		if acquireErr != nil {
			return stagedPrimaryBatch{}, true, false, acquireErr
		}
		if storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
			lease.Release()
			return stagedPrimaryBatch{}, false, false, nil
		}
		stripe, stripeOK := storeio.AdmittedCachedCompactPrimaryStripe(
			lease.Header(), lease.Payload(), c.storeID, leaf.resident.Bucket,
		)
		if !stripeOK {
			lease.Release()
			return stagedPrimaryBatch{}, true, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if stripe.Len() > storeio.CommonPrimaryLeafWideSlots &&
			primarySlotGeometryMaintained(state.root) {
			lease.Release()
			return stagedPrimaryBatch{}, false, false, nil
		}
		pendingRaw, pendingRows := overlay.pendingBucketDeltas(leaf.resident.Bucket)
		if stripe.Len()+pendingRows > storeio.CommonPrimaryLeafWideSlots &&
			primarySlotGeometryMaintained(state.root) {
			lease.Release()
			return stagedPrimaryBatch{}, false, false, nil
		}
		occupied := overlay.pendingInsertSlots(leaf.resident.Bucket)
		// Rows of a wide leaf have no slot of their own. A waiting row gets one
		// that no other waiting row of the leaf has.
		wide := stripe.Len() > storeio.CommonPrimaryLeafWideSlots
		var chosen [4]uint64
		waitingSlot := func(hash uint64) (uint8, bool) {
			slot, ok := overlay.chooseLargeUnindexedSlotWithAdditional(leaf.resident.Bucket, hash, chosen)
			if ok {
				chosen[slot>>6] |= uint64(1) << uint(slot&63)
			}
			return slot, ok
		}
		// storedSlot is the slot of a stored row, unless an insert waiting on a
		// full leaf already took it.
		storedSlot := func(rank int, hash uint64) (uint8, bool) {
			if wide {
				return waitingSlot(hash)
			}
			slot, ok := stripe.PostingSlot(rank)
			return slot, ok && occupied[slot>>6]&(uint64(1)<<uint(slot&63)) == 0
		}
		leafWasEmpty := stripe.Len()+pendingRows == 0
		denseSlots := !conditional && c.canSplitIndexedOverlay()
		filledEmpty := false
		leafInserts := 0
		leafRowDelta := 0
		rawDelta := 0
		for mutationAt := leaf.mutationAt; mutationAt < leaf.mutationEnd; mutationAt++ {
			mutation := &c.batchPrimaryMutations[mutationAt]
			if mutation.resident.Bucket != leaf.resident.Bucket {
				lease.Release()
				return stagedPrimaryBatch{}, true, false,
					storeio.ErrSegmentedTabletRouterCorrupt
			}
			rank, baseFound := stripe.FindKey(mutation.key)
			current, disposition, overlaySlot := overlay.lookup(
				leaf.resident.Bucket, mutation.resident.Hash, mutation.key,
				state.root.Generation,
			)
			if mutation.remove {
				if disposition == primaryUnifiedOverlayDeleted ||
					(disposition == primaryUnifiedOverlayMissing && !baseFound) {
					skippedDeletes++
					continue
				}
				var stableSlot uint8
				var oldLen int
				var oldRaw []byte
				switch disposition {
				case primaryUnifiedOverlayValue:
					stableSlot = overlaySlot
					oldLen = len(current)
					oldRaw = current
				case primaryUnifiedOverlayMissing:
					if _, overflow := stripe.OverflowRef(rank); overflow {
						lease.Release()
						return stagedPrimaryBatch{}, false, false, nil
					}
					var slotOK bool
					stableSlot, slotOK = storedSlot(rank, mutation.resident.Hash)
					if !slotOK {
						lease.Release()
						return stagedPrimaryBatch{}, false, false, nil
					}
					var decoded bool
					c.overflowValueScratch, decoded = stripe.AppendValue(
						c.overflowValueScratch[:0], rank,
					)
					if !decoded {
						lease.Release()
						return stagedPrimaryBatch{}, true, false,
							storeio.ErrCommonPrimaryLeafCorrupt
					}
					oldLen = len(c.overflowValueScratch)
					oldRaw = c.overflowValueScratch
				default:
					lease.Release()
					return stagedPrimaryBatch{}, true, false,
						storeio.ErrCommonPrimaryLeafCorrupt
				}
				if oldLen <= 0 {
					lease.Release()
					return stagedPrimaryBatch{}, false, false, nil
				}
				mutation.found = true
				mutation.oldSlot = stableSlot
				if state.root.IndexCount != 0 {
					off := len(c.batchOldRawArena)
					c.batchOldRawArena = append(c.batchOldRawArena, oldRaw...)
					mutation.oldRawOff = off
					mutation.oldRawLen = len(oldRaw)
					mutation.capturedOldRaw = true
				}
				rawDelta -= oldLen
				leafRowDelta--
				overlayDocDelta--
				c.batchOverlayMutations = append(c.batchOverlayMutations, primaryUnifiedOverlayBatchMutation{
					bucket:          leaf.resident.Bucket,
					hash:            mutation.resident.Hash,
					key:             mutation.key,
					rawDelta:        -oldLen,
					countDelta:      -1,
					kind:            primaryUnifiedOverlayDelete,
					stableSlot:      stableSlot,
					fixedLeafBytes:  overlay.maxLeafBytes,
					reservationWide: true,
				})
				continue
			}
			found := baseFound
			stableSlot := uint8(0)
			oldLen := 0
			countDelta := 0
			var oldRaw []byte
			switch disposition {
			case primaryUnifiedOverlayValue:
				found = true
				stableSlot = overlaySlot
				oldLen = len(current)
				oldRaw = current
			case primaryUnifiedOverlayDeleted:
				lease.Release()
				return stagedPrimaryBatch{}, false, false, nil
			case primaryUnifiedOverlayMissing:
				if !baseFound {
					if grouped && !c.options.OpaqueValues {
						// Keep bulk user-table INSERTs on the append-only tail-split
						// COW path instead of churning overlay buckets.
						lease.Release()
						return stagedPrimaryBatch{}, false, false, nil
					}
					if leaf.resident.Ref.Length ==
						storeio.CommonPrimaryLeafMaxExtentBytes {
						// A packed max-extent leaf still needs the COW builder
						// to prove the prospective image before splitting.
						lease.Release()
						return stagedPrimaryBatch{}, false, false, nil
					}
					leafInserts++
					if state.root.IndexCount != 0 &&
						stripe.Len()+pendingRows+leafInserts >
							storeio.CommonPrimaryLeafWideSlots {
						lease.Release()
						return stagedPrimaryBatch{}, false, false, nil
					}
					var slotOK bool
					// Prefer the next compact slot on indexed batches. The
					// stripe still checks sealed and pending occupancy, so
					// out-of-order insertion and gaps remain safe.
					start := mutation.resident.Hash
					if denseSlots {
						start = uint64(stripe.Len() + pendingRows + leafInserts - 1)
					}
					if wide {
						stableSlot, slotOK = waitingSlot(start)
					} else if stableSlot, slotOK = stripe.ChooseInsertSlotHashed(start, occupied); slotOK {
						occupied[stableSlot>>6] |= uint64(1) << uint(stableSlot&63)
					}
					if !slotOK {
						lease.Release()
						return stagedPrimaryBatch{}, false, false, nil
					}
					countDelta = 1
					if leafWasEmpty {
						filledEmpty = true
					}
					break
				}
				if _, overflow := stripe.OverflowRef(rank); overflow {
					lease.Release()
					return stagedPrimaryBatch{}, false, false, nil
				}
				var slotOK bool
				stableSlot, slotOK = storedSlot(rank, mutation.resident.Hash)
				if !slotOK {
					lease.Release()
					return stagedPrimaryBatch{}, false, false, nil
				}
				var decoded bool
				c.overflowValueScratch, decoded = stripe.AppendValue(
					c.overflowValueScratch[:0], rank,
				)
				if !decoded {
					lease.Release()
					return stagedPrimaryBatch{}, true, false,
						storeio.ErrCommonPrimaryLeafCorrupt
				}
				oldLen = len(c.overflowValueScratch)
				oldRaw = c.overflowValueScratch
			default:
				lease.Release()
				return stagedPrimaryBatch{}, true, false,
					storeio.ErrCommonPrimaryLeafCorrupt
			}
			if found && oldLen <= 0 {
				lease.Release()
				return stagedPrimaryBatch{}, false, false, nil
			}
			value := mutation.stored.Inline
			if found &&
				leaf.resident.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes &&
				len(value) > oldLen {
				lease.Release()
				return stagedPrimaryBatch{}, false, false, nil
			}
			mutation.found = found
			mutation.oldSlot = stableSlot
			mutationDelta := len(value) - oldLen
			if !found {
				mutationDelta = storeio.CommonPrimaryUnifiedInsertedTrivialBytes(
					mutation.key, len(value),
				)
				if mutationDelta == 0 {
					lease.Release()
					return stagedPrimaryBatch{}, true, false, storeio.ErrInvalidWrite
				}
			} else {
				off := len(c.batchOldRawArena)
				c.batchOldRawArena = append(c.batchOldRawArena, oldRaw...)
				mutation.oldRawOff = off
				mutation.oldRawLen = len(oldRaw)
				mutation.capturedOldRaw = true
			}
			rawDelta += mutationDelta
			leafRowDelta += countDelta
			overlayDocDelta += countDelta
			c.batchOverlayMutations = append(c.batchOverlayMutations, primaryUnifiedOverlayBatchMutation{
				bucket:          leaf.resident.Bucket,
				hash:            mutation.resident.Hash,
				key:             mutation.key,
				value:           value,
				rawDelta:        mutationDelta,
				countDelta:      countDelta,
				kind:            primaryUnifiedOverlayPut,
				stableSlot:      stableSlot,
				fixedLeafBytes:  overlay.maxLeafBytes,
				reservationWide: true,
			})
		}
		if leafRowDelta < 0 && stripe.Len()+pendingRows+leafRowDelta <= 0 {
			// Emptying a leaf updates router empty-leaf accounting; let the
			// COW path maintain that structural transition cleanly.
			lease.Release()
			return stagedPrimaryBatch{}, false, false, nil
		}
		if stripe.EncodedPayloadBytes()+pendingRaw+rawDelta > maxPayload ||
			stripe.Len()+pendingRows+leafRowDelta > storeio.CompactPrimaryStripeMaxRows {
			// Uncompressed overlay reservation is not a topology signal.
			// Decline to copy-on-write so compression can absorb the pending
			// rows into the same leaf; split only if that image cannot encode.
			lease.Release()
			return stagedPrimaryBatch{}, false, false, nil
		}
		if filledEmpty {
			c.batchOverlayFilledEmpty = append(
				c.batchOverlayFilledEmpty, leaf.resident,
			)
		}
		lease.Release()
	}
	if len(c.batchOverlayMutations) == 0 &&
		skippedDeletes == len(c.batchPrimaryMutations) {
		return stagedPrimaryBatch{}, true, false, nil
	}
	if len(c.batchOverlayMutations) == 0 ||
		len(c.batchOverlayMutations)+skippedDeletes != len(c.batchPrimaryMutations) {
		return stagedPrimaryBatch{}, false, false, nil
	}
	if err := c.validatePrimaryUniqueBatch(); err != nil {
		return stagedPrimaryBatch{}, true, false, err
	}
	count, valid := fileLogicalDocumentCount(state.root.DocumentCount, overlayDocDelta)
	if !valid {
		return stagedPrimaryBatch{}, true, false, storeio.ErrInvalidWrite
	}
	if grouped {
		if err := c.reservePrimaryUnifiedOverlayRetentionLocked(
			c.batchPrimaryLeaves,
		); err != nil {
			return stagedPrimaryBatch{}, true, false, err
		}
	}
	if conditional {
		if err := c.ensurePrimaryBatchConditionalJournalRoom(
			c.batchJournalEntries,
		); err != nil {
			return stagedPrimaryBatch{}, true, false, err
		}
	} else if c.syncJournalLane() {
		// An append window can now outlive the allocated journal. Reserve
		// the record before overlay admission, while a checkpoint and replan
		// are still safe. A later append failure poisons the writer.
		if err := c.ensurePrimaryBatchJournalRoom(); err != nil {
			return stagedPrimaryBatch{}, true, false, err
		}
	}
	if c.state.Load() != base {
		return stagedPrimaryBatch{}, false, false, nil
	}
	if grouped {
		c.clearPrimaryVolatileRetiredLocked()
		if c.cache == nil || c.cache.DirtyCapacityAvailable() <
			c.primaryTailCurrentChargeBytes.Load() {
			return stagedPrimaryBatch{}, true, false, ErrCheckpointGroupPressure
		}
	}
	if !c.primaryOverlayFoldFitsLocked(len(c.batchPrimaryLeaves)) {
		return stagedPrimaryBatch{}, false, true, nil
	}
	prepared, prepareErr := overlay.prepareBatch(generation, c.batchOverlayMutations)
	if prepareErr != nil {
		if errors.Is(prepareErr, storeio.ErrPageCachePinned) {
			return stagedPrimaryBatch{}, false, overlay.hasPending(), nil
		}
		return stagedPrimaryBatch{}, true, false, prepareErr
	}
	preparedExact, exactPressure, exactErr :=
		c.preparePrimaryBatchExactOverlayDeltas(generation)
	if exactErr != nil {
		overlay.abortBatch(&prepared)
		return stagedPrimaryBatch{}, true, false, exactErr
	}
	if exactPressure {
		overlay.abortBatch(&prepared)
		c.unwindPrimaryExactPrepared(&preparedExact)
		if grouped {
			return stagedPrimaryBatch{}, true, false, ErrCheckpointGroupPressure
		}
		return stagedPrimaryBatch{}, false, overlay.hasPending(), nil
	}
	return stagedPrimaryBatch{
		state:           base,
		generation:      generation,
		preparedExact:   preparedExact,
		preparedOverlay: prepared,
		overlayCount:    count,
		syncOverlay:     syncOverlay,
		live:            true,
	}, true, false, nil
}

// stagePrimaryBatchUnifiedOverlayLocked stages the narrow checkpoint-group
// row-overlay batch. It deliberately declines unless every mutation is an
// existing inline replacement in an unindexed, nonopaque table. The
// caller can then use the established COW batch path without changing its
// topology, overflow, exact-index, or journal behavior.
func (c *Table) stagePrimaryBatchUnifiedOverlayLocked(
	batch *WriteBatch,
) (staged stagedPrimaryBatch, handled bool, err error) {
	if c == nil || batch == nil || len(batch.entries) == 0 ||
		c.checkpointGroup.Load() == nil || c.primaryUnifiedOverlay == nil ||
		c.options.OpaqueValues {
		return stagedPrimaryBatch{}, false, nil
	}
	if len(c.primaryPendingOverflowRetire) != 0 ||
		len(c.primaryMutationAdmitted) != 0 ||
		len(c.batchPrimaryAdmitted) != 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) ||
		state.root.IndexCount != 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	if state.root.Generation == 0 ||
		state.root.Generation >= uint64(1)<<48 {
		return stagedPrimaryBatch{}, true, storeio.ErrGenerationOrder
	}
	if err := c.planPrimaryBatch(state, batch); err != nil {
		return stagedPrimaryBatch{}, true, err
	}
	if len(c.batchPrimaryLeaves) == 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	for index := range c.batchPrimaryMutations {
		mutation := &c.batchPrimaryMutations[index]
		if mutation.remove || mutation.stored.IsOverflow() ||
			len(mutation.stored.Inline) == 0 {
			return stagedPrimaryBatch{}, false, nil
		}
	}

	generation := state.root.Generation + 1
	// Both plans borrow batch data only until prepareBatch copies it into
	// the overlay. Use the same writer-owned scratch as the other batch lanes.
	n := len(c.batchPrimaryMutations)
	c.batchOverlayMutations = slices.Grow(c.batchOverlayMutations[:0], n)
	mutations := c.batchOverlayMutations[:0]
	defer clear(c.batchOverlayMutations[:n])
	var maxReplacements int
	for i := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[i]
		maxReplacements = max(maxReplacements, leaf.mutationEnd-leaf.mutationAt)
	}
	c.batchPrimaryReplacements = slices.Grow(c.batchPrimaryReplacements[:0], maxReplacements)
	defer clear(c.batchPrimaryReplacements[:maxReplacements])
	overlay := c.primaryUnifiedOverlay
	if overlay.waitingBytesExceeded() {
		return stagedPrimaryBatch{}, false, nil
	}
	maxPayload := storeio.CommonPrimaryLeafMaxExtentBytes -
		storeio.PageHeaderSize - storeio.PageTrailerSize
	if configured := int(overlay.maxLeafBytes) -
		storeio.PageHeaderSize - storeio.PageTrailerSize; configured < maxPayload {
		maxPayload = configured
	}
	if maxPayload <= 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	for leafIndex := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[leafIndex]
		lease, acquireErr := c.primaryRouter.Load().AcquireLeaf(
			c.cache, leaf.resident,
		)
		if acquireErr != nil {
			return stagedPrimaryBatch{}, true, acquireErr
		}
		stripe, stripeOK := storeio.AdmittedCachedCompactPrimaryStripe(
			lease.Header(), lease.Payload(), c.storeID, leaf.resident.Bucket,
		)
		if !stripeOK {
			lease.Release()
			return stagedPrimaryBatch{}, false, nil
		}
		if stripe.HasOverflowRows() {
			lease.Release()
			return stagedPrimaryBatch{}, false, nil
		}
		_, pendingRows := overlay.pendingBucketDeltas(
			leaf.resident.Bucket,
		)
		// A nonzero pending row delta means an earlier overlay changed the
		// bucket cardinality. This batch's proof is replacement-only; the
		// existing fold/COW path remains responsible for mixed row geometry.
		if pendingRows != 0 {
			lease.Release()
			return stagedPrimaryBatch{}, false, nil
		}
		boundShape, boundHole, boundFixedBytes, boundColumn, compatible :=
			overlay.scalarColumnForBatch(
				leaf.resident.Bucket, leaf.resident.Ref,
			)
		if !compatible || !boundColumn && overlay.pendingBucket(
			leaf.resident.Bucket,
		) {
			lease.Release()
			return stagedPrimaryBatch{}, false, nil
		}
		var privateSlots [4]uint64
		leafReplacements := c.batchPrimaryReplacements[:0]
		batchColumnSet := false
		batchShape, batchHole := 0, 0
		for mutationAt := leaf.mutationAt; mutationAt < leaf.mutationEnd; mutationAt++ {
			mutation := &c.batchPrimaryMutations[mutationAt]
			if mutation.resident.Bucket != leaf.resident.Bucket {
				lease.Release()
				return stagedPrimaryBatch{}, true,
					storeio.ErrSegmentedTabletRouterCorrupt
			}
			hash := mutation.resident.Hash
			rank, baseFound := stripe.FindKey(mutation.key)
			if !baseFound {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
			if _, overflow := stripe.OverflowRef(rank); overflow {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
			largeUnindexed := stripe.Len() > storeio.CommonPrimaryLeafWideSlots
			stableSlot := uint8(0)
			if !largeUnindexed {
				var slotOK bool
				stableSlot, slotOK = stripe.PostingSlot(rank)
				if !slotOK {
					lease.Release()
					return stagedPrimaryBatch{}, false, nil
				}
			}
			current, disposition, overlaySlot := overlay.lookup(
				leaf.resident.Bucket, hash, mutation.key,
				state.root.Generation,
			)
			oldLen := 0
			switch disposition {
			case primaryUnifiedOverlayValue:
				oldLen = len(current)
				stableSlot = overlaySlot
			case primaryUnifiedOverlayDeleted:
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			case primaryUnifiedOverlayMissing:
				var decoded bool
				c.overflowValueScratch, decoded = stripe.AppendValue(
					c.overflowValueScratch[:0], rank,
				)
				if !decoded {
					lease.Release()
					return stagedPrimaryBatch{}, true,
						storeio.ErrCommonPrimaryLeafCorrupt
				}
				oldLen = len(c.overflowValueScratch)
				if largeUnindexed {
					var slotOK bool
					stableSlot, slotOK =
						overlay.chooseLargeUnindexedSlotWithAdditional(
							leaf.resident.Bucket, hash,
							privateSlots,
						)
					if !slotOK {
						lease.Release()
						return stagedPrimaryBatch{}, false, nil
					}
				} else if stripe.Len() == storeio.CommonPrimaryLeafWideSlots &&
					overlay.pendingInsertSlotOccupied(leaf.resident.Bucket, stableSlot) {
					lease.Release()
					return stagedPrimaryBatch{}, false, nil
				}
			default:
				lease.Release()
				return stagedPrimaryBatch{}, true,
					storeio.ErrCommonPrimaryLeafCorrupt
			}
			if oldLen <= 0 {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
			if largeUnindexed {
				privateSlots[stableSlot>>6] |=
					uint64(1) << uint(stableSlot&63)
			}
			rawDelta := len(mutation.stored.Inline) - oldLen
			canonical, canonicalOK, canonicalErr :=
				c.primaryUnifiedBuilder.CanonicalSpanIndex(mutation.stored.Inline)
			if canonicalErr != nil {
				lease.Release()
				return stagedPrimaryBatch{}, true, canonicalErr
			}
			if !canonicalOK {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
			scalarPatch, scratch, resolved, patchErr :=
				stripe.PatchStableCanonicalReplacementScalarPatch(
					mutation.key, stableSlot, canonical,
					c.overflowValueScratch[:0],
				)
			c.overflowValueScratch = scratch
			if patchErr != nil {
				lease.Release()
				return stagedPrimaryBatch{}, true, patchErr
			}
			if !resolved || scalarPatch ==
				(storeio.CommonPrimaryUnifiedScalarPatch{}) {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
			scalarShape, scalarHole, columnOK, columnErr :=
				stripe.ScalarReplacementColumn(
					mutation.key, stableSlot, scalarPatch,
				)
			if columnErr != nil {
				lease.Release()
				return stagedPrimaryBatch{}, true, columnErr
			}
			if !columnOK {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
			if scalarShape >= 0 {
				if boundColumn && (boundShape != scalarShape ||
					boundHole != scalarHole) {
					lease.Release()
					return stagedPrimaryBatch{}, false, nil
				}
				if batchColumnSet && (batchShape != scalarShape ||
					batchHole != scalarHole) {
					lease.Release()
					return stagedPrimaryBatch{}, false, nil
				}
				batchColumnSet = true
				batchShape, batchHole = scalarShape, scalarHole
			}
			leafReplacements = append(leafReplacements,
				storeio.CommonPrimaryUnifiedReplacement{
					Key: mutation.key, Value: mutation.stored.Inline,
					ScalarPatch: scalarPatch, Slot: stableSlot,
				})
			mutation.found = true
			mutation.oldSlot = stableSlot
			mutations = append(mutations, primaryUnifiedOverlayBatchMutation{
				bucket:          leaf.resident.Bucket,
				hash:            hash,
				key:             mutation.key,
				value:           mutation.stored.Inline,
				rawDelta:        rawDelta,
				countDelta:      0,
				kind:            primaryUnifiedOverlayPut,
				stableSlot:      stableSlot,
				fixedLeafBytes:  boundFixedBytes,
				reservationWide: false,
				scalarPatch:     scalarPatch,
				scalarBase:      leaf.resident.Ref,
				scalarShape:     scalarShape,
				scalarHole:      scalarHole,
			})
		}
		leafExtent := boundFixedBytes
		if !boundColumn {
			// The first batch on an immutable leaf proves the complete target
			// stream and reserves its worst-case fold envelope. Later batches are
			// admitted only after ScalarReplacementColumn has bound every changed
			// patch to that same PageRef/shape/hole, so repeating the dictionary
			// census here would turn the row-sized lane back into a fold-sized
			// walk. Exact replacements are already checked by the scalar patch
			// verifier; the retained certificate is the cumulative geometry proof.
			reservedPayload, geometryOK, geometryErr :=
				stripe.ConservativeScalarReplacementBatchPayload(leafReplacements)
			if geometryErr != nil {
				lease.Release()
				return stagedPrimaryBatch{}, true, geometryErr
			}
			if !geometryOK || reservedPayload < 0 || reservedPayload > maxPayload {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
			var extentOK bool
			leafExtent, extentOK = primaryUnifiedOverlayFoldExtent(
				reservedPayload, state.root.PageSize, overlay.maxLeafBytes,
			)
			if !extentOK {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
		}
		if leafExtent == 0 {
			lease.Release()
			return stagedPrimaryBatch{}, false, nil
		}
		for mutationIndex := len(mutations) - len(leafReplacements); mutationIndex < len(mutations); mutationIndex++ {
			mutations[mutationIndex].fixedLeafBytes = leafExtent
			mutations[mutationIndex].reservationWide = false
		}
		lease.Release()
	}
	if len(mutations) == 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	// A future fold must be able to retain every superseded volatile frame
	// while an old reader is pinned. Reserve that retention before any overlay
	// record is written, matching materializePrimaryParentsOnceLocked's veto.
	if err := c.reservePrimaryUnifiedOverlayRetentionLocked(
		c.batchPrimaryLeaves,
	); err != nil {
		return stagedPrimaryBatch{}, true, err
	}
	// Conditional journal room is part of staging. If it checkpoints an older
	// visible cut, the route/value proof above is stale and the caller retries
	// through the established planner against the new state.
	if err := c.ensurePrimaryBatchConditionalJournalRoom(
		c.batchJournalEntries,
	); err != nil {
		return stagedPrimaryBatch{}, true, err
	}
	if c.state.Load() != state {
		return stagedPrimaryBatch{}, false, nil
	}
	c.clearPrimaryVolatileRetiredLocked()
	if c.cache == nil || c.cache.DirtyCapacityAvailable() <
		c.primaryTailCurrentChargeBytes.Load() ||
		!c.primaryOverlayFoldFitsLocked(len(c.batchPrimaryLeaves)) {
		return stagedPrimaryBatch{}, true, ErrCheckpointGroupPressure
	}
	prepared, prepareErr := overlay.prepareBatch(generation, mutations)
	if prepareErr != nil {
		if errors.Is(prepareErr, storeio.ErrPageCachePinned) {
			return stagedPrimaryBatch{}, true, ErrCheckpointGroupPressure
		}
		return stagedPrimaryBatch{}, true, prepareErr
	}
	return stagedPrimaryBatch{
		state:           state,
		generation:      generation,
		preparedOverlay: prepared,
		overlayCount:    state.root.DocumentCount,
		live:            true,
	}, true, nil
}

// reservePrimaryUnifiedOverlayRetentionLocked computes the complete pending
// parent set a later fold will have to materialize. A row-overlay batch does not
// publish parent descriptors while it is staged, so counting only its current
// leaves would miss older overlay-only buckets and could publish a cut that an
// active reader cannot retain. The union is also checked against the bounded
// pending-parent table even when no reader is active; the materializer appends
// overlay buckets into that table before it can run its own retirement check.
func (c *Table) reservePrimaryUnifiedOverlayRetentionLocked(
	leaves []primaryBatchLeaf,
) error {
	if c == nil || c.primaryUnifiedOverlay == nil {
		return nil
	}
	var seen [primaryUnifiedOverlayBuckets]storeio.BucketID
	count := 0
	add := func(bucket storeio.BucketID) bool {
		for index := 0; index < count; index++ {
			if seen[index] == bucket {
				return true
			}
		}
		if count == len(seen) {
			return false
		}
		seen[count] = bucket
		count++
		return true
	}
	for index := range c.primaryPendingParents {
		if !add(c.primaryPendingParents[index].leafRoute.Bucket) {
			return ErrCheckpointGroupPressure
		}
	}
	var overlayBuckets [primaryUnifiedOverlayBuckets]storeio.BucketID
	var overlayKeys [primaryUnifiedOverlayBuckets][]byte
	overlayCount, err := c.primaryUnifiedOverlay.pendingBuckets(
		&overlayBuckets, &overlayKeys,
	)
	if err != nil {
		if errors.Is(err, storeio.ErrPageCachePinned) {
			return ErrCheckpointGroupPressure
		}
		return err
	}
	for index := 0; index < overlayCount; index++ {
		if !add(overlayBuckets[index]) {
			return ErrCheckpointGroupPressure
		}
	}
	for index := range leaves {
		if !add(leaves[index].resident.Bucket) {
			return ErrCheckpointGroupPressure
		}
	}
	if !c.reservePrimaryParents(count) {
		return ErrCheckpointGroupPressure
	}
	if err := c.reservePrimaryVolatileRetiredCapacityLocked(
		len(c.primaryVolatileRetired) + count,
	); err != nil {
		return ErrCheckpointGroupPressure
	}
	return nil
}

// canAbsorbAllOverlayIntoBatchCOW reports whether the current batch can fold
// every pending overlay bucket into volatile COW leaves in memory in the same
// generation without forcing a synchronous disk fsync checkpoint.
func (c *Table) canAbsorbTouchedOverlayIntoBatchCOW() bool {
	if c == nil || c.primaryUnifiedOverlay == nil ||
		!c.primaryUnifiedOverlay.hasPending() ||
		c.primaryUnifiedOverlay.nearFull() ||
		len(c.primaryPendingOverflowRetire) != 0 ||
		c.primaryTailSplit != nil ||
		c.primaryExactActive() {
		return false
	}
	state := c.state.Load()
	return state != nil && state.root.IndexCount == 0
}

func (c *Table) canAbsorbAllOverlayIntoBatchCOW() bool {
	if c == nil || c.primaryUnifiedOverlay == nil ||
		!c.primaryUnifiedOverlay.hasPending() ||
		len(c.primaryPendingOverflowRetire) != 0 ||
		c.primaryTailSplit != nil {
		return false
	}
	state := c.state.Load()
	return state != nil && state.root.IndexCount == 0
}

// appendPendingOverlayLeavesLocked appends any pending overlay bucket not
// already touched by the current batch as an overlay-only leaf so one volatile
// COW pass absorbs the entire overlay window in RAM with zero disk fsync.
func (c *Table) appendPendingOverlayLeavesLocked(state *fileStoreState) error {
	var overlayBuckets [primaryUnifiedOverlayBuckets]storeio.BucketID
	var overlayKeys [primaryUnifiedOverlayBuckets][]byte
	count, err := c.primaryUnifiedOverlay.pendingBuckets(
		&overlayBuckets, &overlayKeys,
	)
	if err != nil {
		if errors.Is(err, storeio.ErrPageCachePinned) {
			return ErrCheckpointGroupPressure
		}
		return err
	}
	for i := 0; i < count; i++ {
		bucket := overlayBuckets[i]
		present := false
		for j := range c.batchPrimaryLeaves {
			if c.batchPrimaryLeaves[j].resident.Bucket == bucket {
				present = true
				break
			}
		}
		if present {
			continue
		}
		if !c.reservePrimaryParents(len(c.batchPrimaryLeaves) + 1) {
			return ErrCheckpointGroupPressure
		}
		resident, routeErr := c.currentPrimaryResidentRoute(state, overlayKeys[i])
		if routeErr != nil {
			return routeErr
		}
		c.batchPrimaryLeaves = append(c.batchPrimaryLeaves, primaryBatchLeaf{
			resident:         resident,
			firstKey:         overlayKeys[i],
			pendingIndex:     c.primaryPendingParentIndex(bucket),
			tailLineageIndex: -1,
		})
	}
	return nil
}

func (c *Table) stagePrimaryBatchForJournalLocked(
	batch *WriteBatch, conditional bool,
) (stagedPrimaryBatch, error) {
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return stagedPrimaryBatch{}, err
	}
	if c.primaryTailSplit != nil && !conditional && !c.canSplitIndexedOverlay() {
		// A lineaged source has one representative physical parent and several
		// current resident descendants. Ordinary writes cannot extend that
		// conditional-only state, so fold it before entering the established lane.
		if err := c.materializePrimaryParentsLocked(
			primaryMaterializationBarrier,
		); err != nil {
			return stagedPrimaryBatch{}, err
		}
	}
	suppressTailOnce := c.primaryTailFallbackOnce && c.primaryTailSplit == nil
	if suppressTailOnce {
		c.primaryTailFallbackOnce = false
	}
	if !c.isColumnar() {
		if c.primaryTailSplit == nil && conditional && c.checkpointGroup.Load() != nil {
			if staged, handled, err := c.stagePrimaryBatchUnifiedOverlayLocked(batch); handled {
				return staged, err
			}
			if staged, handled, err := c.stagePrimaryBatchConditionalOverlayLocked(batch); handled {
				return staged, err
			}
		} else if c.primaryTailSplit == nil && !conditional {
			if staged, handled, err := c.stagePrimaryBatchOrdinaryOverlayLocked(batch); handled {
				return staged, err
			}
		}
	}
	// A single indexed leaf can carry its pending rows into the upcoming
	// structural commit. Give the physical planner the already synced
	// generation without writing an intermediate checkpoint.
	c.absorbOverlayOnCOW = false
	c.absorbTouchedOnly = false
	single := c.batchOverlayPlanned && len(c.batchPrimaryLeaves) == 1 &&
		c.canAbsorbOverlayIntoBatchCOW(c.batchPrimaryLeaves[0].resident.Bucket)
	if c.packedLogicalCutPending() {
		if !conditional && single && c.useSyncPointCut() && c.canSplitIndexedOverlay() {
			if err := c.expandSyncCutLocked(); err != nil {
				return stagedPrimaryBatch{}, err
			}
		} else if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return stagedPrimaryBatch{}, err
		}
	}
	if c.primaryUnifiedOverlay.hasPending() {
		if single {
			c.absorbOverlayOnCOW = true
		} else if c.canAbsorbTouchedOverlayIntoBatchCOW() {
			c.absorbOverlayOnCOW = true
			c.absorbTouchedOnly = true
		} else if c.canAbsorbAllOverlayIntoBatchCOW() {
			c.absorbOverlayOnCOW = true
		} else if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return stagedPrimaryBatch{}, err
		}
	}
	// Each split strictly grows its tablet and each capacity checkpoint drains the
	// pending set, so both make monotonic progress; the budget bounds a pathological
	// placement loop the way primaryStructuralRetryLimit does for a single Put.
	budget, ok := primaryBatchStageAttemptBudget(len(batch.entries))
	if !ok {
		return stagedPrimaryBatch{}, ErrBatchTooLarge
	}
	var lastErr error
	splitRelieved := false
	for attempt := 0; attempt < budget; attempt++ {
		// A topology or checkpoint retry starts from no staged frames and no
		// retirements borrowed from the superseded state. The ordinary retry paths
		// occur before admission, but unadmitting defensively here keeps a future
		// retry insertion from turning stale staged pages into dirty-capacity leaks.
		c.unadmitPrimaryBatchLeaves()
		c.batchPrimaryOverflowVolatile = c.batchPrimaryOverflowVolatile[:0]
		c.batchPrimaryOverflowDurable = c.batchPrimaryOverflowDurable[:0]
		state := c.state.Load()
		if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
			return stagedPrimaryBatch{}, ErrClosed
		}
		if state.root.Generation == 0 || state.root.Generation >= uint64(1)<<48 {
			return stagedPrimaryBatch{}, storeio.ErrGenerationOrder
		}
		if err := c.planPrimaryBatch(state, batch); err != nil {
			return stagedPrimaryBatch{}, err
		}
		if c.absorbOverlayOnCOW && !c.absorbTouchedOnly && c.primaryUnifiedOverlay.hasPending() {
			if err := c.appendPendingOverlayLeavesLocked(state); err != nil {
				return stagedPrimaryBatch{}, err
			}
		}
		tailCandidate := conditional && !c.isColumnar() && !c.absorbOverlayOnCOW && !suppressTailOnce &&
			c.primaryTailBatchCandidate(state, conditional)
		indexedTail := !conditional && !suppressTailOnce && c.primaryTailBatchCandidate(state, false)
		if c.primaryTailSplit != nil && !conditional && !indexedTail {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		if c.primaryTailSplit != nil && !tailCandidate && !indexedTail {
			if c.deviceSilentStructuralLane() {
				if err := c.materializePrimaryParentsLocked(
					primaryMaterializationStructural,
				); err != nil {
					return stagedPrimaryBatch{}, err
				}
				continue
			}
			return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
		}
		// Validate the complete final image before leaf rendering or structural
		// preparation. A conflicting insert routed to a highly compressed leaf
		// must report the typed constraint error without first trying an
		// unnecessary split. Certified sequential recovery already validated its
		// whole original record, so its one-entry intermediate images are exempt.
		if !(c.journalReplaying && c.primaryUniqueReplayValidated) {
			if err := c.validatePrimaryUniqueRecoveryBatch(
				c.batchJournalEntries,
			); err != nil {
				return stagedPrimaryBatch{}, err
			}
		}
		leafCount := len(c.batchPrimaryLeaves)
		if leafCount == 0 {
			// Every mutation resolved to a delete of an absent key: nothing changes,
			// nothing is journaled, nothing is published.
			return stagedPrimaryBatch{}, nil
		}
		if !c.reservePrimaryParents(leafCount) {
			// More distinct leaves than one atomic generation can hold pending. This
			// is the reservation ceiling; a batch that would exceed it is refused
			// whole rather than split across generations.
			return stagedPrimaryBatch{}, ErrBatchTooLarge
		}
		splitKey, generation, buildErr := c.buildPrimaryBatchLeaves(state)
		if indexedTail && (errors.Is(buildErr, ErrPrimaryLeafSplitRequired) || buildErr == nil && c.primaryTailSplit != nil) {
			return c.stageIndexedTail(state, buildErr != nil)
		}
		if errors.Is(buildErr, ErrPrimaryLeafSplitRequired) {
			lastErr = buildErr
			wasAbsorb := c.absorbOverlayOnCOW
			wasTouchedOnly := c.absorbTouchedOnly
			c.absorbOverlayOnCOW = false
			c.absorbTouchedOnly = false
			if wasAbsorb && !wasTouchedOnly && c.primaryUnifiedOverlay.hasPending() &&
				c.primaryUnifiedOverlay.bucketCount.Load() > 1 {
				if err := c.materializePrimaryParentsLocked(
					primaryMaterializationBarrier,
				); err != nil {
					return stagedPrimaryBatch{}, err
				}
				continue
			}
			if tailCandidate {
				staged, tailErr := c.preparePrimaryTailBatchSplitLocked(
					state, state.root.Generation+1,
				)
				if tailErr == nil {
					return staged, nil
				}
				if errors.Is(tailErr, ErrCheckpointGroupPressure) &&
					c.deviceSilentStructuralLane() {
					// The deferred tail cannot extend (its anchor is full or a
					// reservation refuses it). Fold it into real pages without a
					// durable root and retry; with nothing left to fold, take the
					// structural splitter, which is also device-silent here.
					if c.primaryTailSplit != nil || len(c.primaryPendingParents) != 0 {
						if err := c.materializePrimaryParentsLocked(
							primaryMaterializationStructural,
						); err != nil {
							return stagedPrimaryBatch{}, err
						}
					} else {
						suppressTailOnce = true
					}
					continue
				}
				if errors.Is(tailErr, ErrCheckpointGroupPressure) {
					group := c.checkpointGroup.Load()
					if c.primaryTailSplit == nil &&
						len(c.primaryPendingParents) == 0 &&
						group.foldedAtVisibleCut() {
						// Every member in the group is already certified and folded
						// at the visible cut, so a pressure checkpoint would be a
						// no-op. Fall back directly to the structural splitter.
						suppressTailOnce = true
						continue
					}
					// The owning group gets one pressure checkpoint, then retries via
					// the established structural splitter once the prior lineage has
					// also folded. This prevents repeating an impossible reservation.
					c.primaryTailFallbackOnce = true
				}
				return stagedPrimaryBatch{}, tailErr
			}
			if group := c.checkpointGroup.Load(); group != nil && !c.deviceSilentStructuralLane() &&
				group.visibleTxn.Load() > group.certTxn.Load() {
				// The failed leaf build has not admitted frames or prepared a
				// conditional record. Let the owning group certify (or, for
				// WAL-backed groups, fold and publish checkpoint.roots for) the
				// preceding visible cut before this table mutates its topology.
				// Return the exact private sentinel so arbitrary structural or
				// storage errors remain terminal and cannot be mistaken for this
				// bounded retry.
				return stagedPrimaryBatch{}, errCheckpointGroupCertificationRequired
			}
			if splitErr := c.preparePrimaryBatchTopology(
				state, batch, splitKey,
			); splitErr != nil {
				// Admission keeps the buffered window's fold placeable, and the
				// fold drains published cuts itself. A topology transaction that
				// absorbs the overlay skips that fold, so published or buffered
				// frames can still hold the zones it needs: checkpoint them once.
				// A full manual committer can also refuse the structural
				// reservation before it owns any pages. Drain the preceding
				// cut through the same group fence. A joined abort failure
				// must never become a retryable queue refusal.
				if (splitErr == storeio.ErrCheckpointRequired || errors.Is(splitErr, storeio.ErrPageCachePinned)) &&
					!splitRelieved && c.primaryFoldReliefAvailableLocked() {
					splitRelieved = true
					// The checkpoint's own error (ErrCheckpointGroupPressure for a
					// group member) is returned bare, as at the exact-index
					// checkpoint below, so callers match it first.
					if err := c.checkpointBufferedLocked(); err != nil {
						return stagedPrimaryBatch{}, err
					}
					c.automaticCheckpoints.Add(1)
					continue
				}
				return stagedPrimaryBatch{}, errors.Join(buildErr, splitErr)
			}
			// Re-plan directly into the new range. Starting it with a
			// deferred parent would force a checkpoint at the next split.
			if !conditional && c.canSplitIndexedOverlay() && !c.primaryUnifiedOverlay.hasPending() {
				c.absorbOverlayOnCOW = false
				c.absorbTouchedOnly = false
				if staged, handled, err := c.stagePrimaryBatchOrdinaryOverlayLocked(batch); handled {
					return staged, err
				}
			}
			if c.primaryUnifiedOverlay.hasPending() {
				if c.canAbsorbTouchedOverlayIntoBatchCOW() {
					c.absorbOverlayOnCOW = true
					c.absorbTouchedOnly = true
				} else if c.canAbsorbAllOverlayIntoBatchCOW() {
					c.absorbOverlayOnCOW = true
				}
			}
			continue
		}
		if buildErr != nil {
			return stagedPrimaryBatch{}, buildErr
		}
		if !c.primaryBatchHasLiveLeaf() {
			return stagedPrimaryBatch{}, nil
		}
		if tailCandidate && c.primaryTailSplit != nil {
			staged, tailErr := c.preparePrimaryTailBatchUpdateLocked(
				state, generation,
			)
			if tailErr == nil {
				return staged, nil
			}
			if errors.Is(tailErr, ErrCheckpointGroupPressure) && c.deviceSilentStructuralLane() {
				if err := c.materializePrimaryParentsLocked(
					primaryMaterializationStructural,
				); err != nil {
					return stagedPrimaryBatch{}, err
				}
				continue
			}
			if errors.Is(tailErr, ErrCheckpointGroupPressure) {
				c.primaryTailFallbackOnce = true
			}
			return stagedPrimaryBatch{}, tailErr
		}
		if err := c.validatePrimaryUniqueBatch(); err != nil {
			return stagedPrimaryBatch{}, err
		}
		checkpointed, err := c.ensurePrimaryBatchCapacity(conditional)
		if err != nil {
			return stagedPrimaryBatch{}, err
		}
		if checkpointed {
			// A checkpoint advanced FileEnd, NextLogicalID, and every resident route;
			// discard this read-only plan and assign all overflow identities again.
			continue
		}
		c.batchPrimaryAdmitted = c.batchPrimaryAdmitted[:0]
		if err := c.admitPrimaryBatchOverflow(); err != nil {
			c.unadmitPrimaryBatchLeaves()
			return stagedPrimaryBatch{}, err
		}
		preparedExact, err := c.preparePrimaryBatchExact(state, generation)
		if errors.Is(err, errPrimaryBatchExactCheckpointRequired) {
			c.unadmitPrimaryBatchLeaves()
			if checkpointErr := c.checkpointBufferedLocked(); checkpointErr != nil {
				return stagedPrimaryBatch{}, checkpointErr
			}
			c.automaticCheckpoints.Add(1)
			lastErr = err
			continue
		}
		if err != nil {
			c.unadmitPrimaryBatchLeaves()
			return stagedPrimaryBatch{}, err
		}
		if err := c.admitPrimaryBatchLeaves(); err != nil {
			c.unwindPrimaryExactPrepared(&preparedExact)
			c.unadmitPrimaryBatchLeaves()
			return stagedPrimaryBatch{}, err
		}
		return stagedPrimaryBatch{
			state:         state,
			generation:    generation,
			preparedExact: preparedExact,
			live:          true,
		}, nil
	}
	if lastErr == nil {
		lastErr = ErrPrimaryLeafSplitRequired
	}
	return stagedPrimaryBatch{}, lastErr
}

func primaryBatchStageAttemptBudget(documents int) (int, bool) {
	constant := primaryStructuralRetryLimit + 8
	if documents < 0 || documents > (math.MaxInt-constant)/2 {
		return 0, false
	}
	return 2*documents + constant, true
}

// unwindStagedPrimaryBatch discards every dirty frame and exact-index record
// staged for a batch that will not publish. It is idempotent.
func (c *Table) unwindStagedPrimaryBatch(staged *stagedPrimaryBatch) {
	if staged == nil || !staged.live {
		return
	}
	if staged.preparedOverlay.live {
		c.primaryUnifiedOverlay.abortBatch(&staged.preparedOverlay)
	}
	c.unwindPrimaryExactPrepared(&staged.preparedExact)
	c.unadmitPrimaryBatchLeaves()
	staged.live = false
}

// preparePrimaryBatchConditionalLocked appends one kind-4 conditional batch
// record for a previously staged batch. forceSync makes the append durable in
// place; multi-table commit always passes true so every supported lane
// fences before the decision record. An append may report failure after its
// complete checksummed body reached the page cache, and a sync failure may have
// made that body durable. Both poison with ErrCommitOutcomeUnknown: recovery can
// observe the prepare even though the transaction itself remains unresolved.
// Conditional staging has already reserved the exact kind-4 bytes before any
// frame admission. This phase therefore only rechecks that immutable plan and
// appends it; it must never checkpoint or grow after dirty frames have
// been admitted. The writer must already be held.
func (c *Table) preparePrimaryBatchConditionalLocked(
	staged *stagedPrimaryBatch,
	markerID [16]byte,
	markerEpoch, txnID uint64,
	forceSync bool,
) error {
	if staged == nil || !staged.live {
		return fmt.Errorf("%w: conditional prepare without staged batch", ErrClosed)
	}
	if failure := c.PersistenceError(); failure != nil {
		return failure
	}
	if !c.journalEnabled() || c.journalReplaying {
		return fmt.Errorf(
			"%w: conditional prepare requires an open recovery journal",
			ErrConditionalPrepareUnsupportedJournal,
		)
	}
	if c.redoOwned {
		// A redo-owned window recovers to its last checkpoint, which a
		// decision log resolving this prepare would not see.
		return fmt.Errorf("%w: redo-owned window open", ErrConditionalPrepareUnsupportedJournal)
	}
	if c.journalBypassed() {
		// The prepare record exists only for recovery to resolve against the
		// decision log, and nothing written while bypassed is recovered.
		return nil
	}
	plan, err := c.journal.PrepareConditionalBatch(c.batchJournalEntries)
	if err != nil {
		return err
	}
	if !c.journal.PreparedBatchFitsAllocated(plan) {
		return storeio.ErrRecoveryJournalFull
	}
	if _, err := c.journal.AppendPreparedConditionalBatch(
		staged.generation, markerID, markerEpoch, txnID,
		c.batchJournalEntries, plan,
	); err != nil {
		return c.poisonJournalCommitOutcomeUnknown(err)
	}
	if forceSync {
		if err := c.journal.Sync(c.journalPowerSafe); err != nil {
			return c.poisonJournalCommitOutcomeUnknown(err)
		}
	}
	c.journalAcks.Add(1)
	return nil
}

// preparePrimaryBatchExact stages the exact-index half of one batch.
// Slot-stable replacements (every existing PUT keeps its posting slot) emit
// the same O(touched terms) overlay records as a point mutation. Leaves that
// reassign slots still emit one absolute rebase group.
//
// The resident overlay is deliberately fixed-size. If the complete batch does
// not fit, discard its unreachable records and either checkpoint (when a
// live window already occupies the overlay) or build one fresh foreground
// epoch from the final images of all touched buckets. Publication stays
// atomic and no background or offline maintenance is required.
func (c *Table) preparePrimaryBatchExact(
	state *fileStoreState, generation uint64,
) (primaryExactPrepared, error) {
	epoch := c.primaryEpoch
	if epoch == nil {
		return primaryExactPrepared{}, nil
	}
	certifiedReplay := c.journalReplaying && c.primaryUniqueReplayValidated
	prepared := primaryExactPrepared{
		active:         true,
		gen:            generation,
		termLinks:      c.exactTermLinkScratch[:0],
		tileLinks:      c.exactTileLinkScratch[:0],
		termRecordMark: epoch.termRecordN,
		tileRecordMark: epoch.tileRecordN,
	}
	bounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           c.batchPrimaryFileEnd,
		NextLogicalID:     c.batchPrimaryNextLogicalID,
		AllocationQuantum: state.root.PageSize,
	}
	pressure := false
	stablePressure := false
	for i := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[i]
		if leaf.skip {
			continue
		}
		if leaf.stableSlots {
			for mutationAt := leaf.mutationAt; mutationAt < leaf.mutationEnd; mutationAt++ {
				mutation := &c.batchPrimaryMutations[mutationAt]
				if !mutation.found {
					continue
				}
				var oldRaw []byte
				if mutation.capturedOldRaw {
					oldRaw = c.batchOldRawArena[mutation.oldRawOff : mutation.oldRawOff+mutation.oldRawLen]
				} else {
					resolved, found, resolveErr := c.resolvePrimaryGraph(
						c.overflowValueScratch[:0], state, mutation.key,
					)
					if resolveErr != nil {
						c.unwindPrimaryExactPrepared(&prepared)
						return primaryExactPrepared{}, resolveErr
					}
					if !found {
						c.unwindPrimaryExactPrepared(&prepared)
						return primaryExactPrepared{}, storeio.ErrPrimaryExactIndexCorrupt
					}
					c.overflowValueScratch = resolved
					oldRaw = resolved
				}
				ok, deltaErr := c.preparePrimaryExactDeltaRaw(
					epoch, &prepared, mutation.resident,
					oldRaw, mutation.value, mutation.remove, true,
					mutation.oldSlot, mutation.oldSlot, generation,
				)
				if deltaErr != nil {
					c.unwindPrimaryExactPrepared(&prepared)
					return primaryExactPrepared{}, deltaErr
				}
				if !ok {
					pressure = true
					stablePressure = true
					break
				}
			}
			if pressure {
				break
			}
			continue
		}
		image := c.batchPrimaryLeafArena[leaf.imageOffset : leaf.imageOffset+leaf.imageLength]
		var ok bool
		var err error
		if len(leaf.basePage) != 0 {
			// Slot-rewriting batch with the base page retained: publish
			// records only for changed pairs instead of a whole-bucket
			// rebase.
			var checkpoint bool
			ok, checkpoint, err = c.preparePrimaryExactBucketDiff(
				epoch, &prepared, leaf.basePage, image,
				leaf.resident.Bucket, generation, bounds,
			)
			if err == nil && !ok && checkpoint {
				// The diff fits a drained window: fold the window with a
				// checkpoint and retry the batch instead of rebuilding.
				// The retry re-derives from the checkpoint's fresh epoch,
				// so the same emission is guaranteed room.
				c.unwindPrimaryExactPrepared(&prepared)
				return primaryExactPrepared{}, errPrimaryBatchExactCheckpointRequired
			}
		} else {
			ok, err = c.preparePrimaryExactRebase(
				epoch, &prepared, image, leaf.resident.Bucket,
				generation, bounds,
			)
		}
		if err != nil {
			c.unwindPrimaryExactPrepared(&prepared)
			return primaryExactPrepared{}, err
		}
		if !ok {
			pressure = true
			break
		}
	}
	// Slot-stable batches, including indexed-field updates, publish overlay
	// records. The checkpoint dirty-fold re-encodes only those terms; a full
	// structural rebuild here was rewriting every leaf on every Update.
	if !pressure {
		return prepared, nil
	}

	c.unwindPrimaryExactPrepared(&prepared)
	if stablePressure && (certifiedReplay || !epoch.overlayEmpty()) {
		return primaryExactPrepared{}, errPrimaryBatchExactCheckpointRequired
	}
	c.primaryExactStructuralRebuilds.Add(1)
	c.resetStructuralExactLocked()
	defer c.resetStructuralExactLocked()
	for i := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[i]
		if leaf.skip {
			continue
		}
		image := c.batchPrimaryLeafArena[leaf.imageOffset : leaf.imageOffset+leaf.imageLength]
		if err := c.accumulateStructuralLeafLocked(
			leaf.resident.Bucket, image, bounds,
		); err != nil {
			return primaryExactPrepared{}, err
		}
	}
	return c.prepareStructuralExactLocked(generation)
}

// preparePrimaryBatchExactOverlayDeltas stages exact overlay records for a
// row-overlay batch. pressure asks the caller to fold the live overlay window
// and retry rather than rebuild from leaf images the overlay path never
// materialized.
func (c *Table) preparePrimaryBatchExactOverlayDeltas(
	generation uint64,
) (primaryExactPrepared, bool, error) {
	epoch := c.primaryEpoch
	if epoch == nil {
		return primaryExactPrepared{}, false, nil
	}
	prepared := primaryExactPrepared{
		active:         true,
		gen:            generation,
		termLinks:      c.exactTermLinkScratch[:0],
		tileLinks:      c.exactTileLinkScratch[:0],
		termRecordMark: epoch.termRecordN,
		tileRecordMark: epoch.tileRecordN,
	}
	for i := range c.batchPrimaryMutations {
		mutation := &c.batchPrimaryMutations[i]
		if mutation.remove && !mutation.found {
			continue
		}
		var oldRaw []byte
		if mutation.capturedOldRaw {
			oldRaw = c.batchOldRawArena[mutation.oldRawOff : mutation.oldRawOff+mutation.oldRawLen]
		}
		var newRaw []byte
		if !mutation.remove {
			newRaw = mutation.value
		}
		ok, deltaErr := c.preparePrimaryExactDeltaRaw(
			epoch, &prepared, mutation.resident,
			oldRaw, newRaw, mutation.remove, mutation.found,
			mutation.oldSlot, mutation.oldSlot, generation,
		)
		if deltaErr != nil {
			c.unwindPrimaryExactPrepared(&prepared)
			return primaryExactPrepared{}, false, deltaErr
		}
		if !ok {
			c.unwindPrimaryExactPrepared(&prepared)
			return primaryExactPrepared{}, true, nil
		}
	}
	return prepared, false, nil
}

// planPrimaryBatch validates and routes every WriteBatch entry, groups the
// mutations by the leaf they land in, and builds the batch's journal record —
// every entry in WriteBatch order, so replay reproduces the group. An absent-key
// delete is still journaled (it replays as a harmless no-op) but produces no leaf
// change; the build discovers that and skips it. Nothing here mutates state, so a
// validation error rejects the whole batch with nothing done.
func (c *Table) planPrimaryBatch(state *fileStoreState, batch *WriteBatch) error {
	c.batchPrimaryLeaves = c.batchPrimaryLeaves[:0]
	c.batchPrimaryMutations = c.batchPrimaryMutations[:0]
	c.batchJournalPlan = storeio.RecoveryBatchPlan{}
	c.batchJournalEntries = c.batchJournalEntries[:0]
	c.batchOldRawArena = c.batchOldRawArena[:0]
	if err := c.canonicalizePrimaryBatchValues(batch); err != nil {
		return err
	}
	needJournalEntries := !c.walBackedCheckpointGroup() || len(c.options.uniqueIndexIDs) != 0
	for ei := range batch.entries {
		entry := batch.entries[ei]
		key := batch.key(entry)
		if len(key) == 0 || len(key) > c.options.MaxKeyBytes ||
			len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
			return ErrKeyTooLarge
		}
		var value []byte
		if !entry.remove {
			value = batch.value(entry)
			if len(value) == 0 || len(value) > c.options.MaxDocumentBytes {
				return ErrDocumentTooLarge
			}
		}
		resident, err := c.currentPrimaryResidentRoute(state, key)
		if err != nil {
			return err
		}
		c.batchPrimaryMutations = append(c.batchPrimaryMutations, primaryBatchMutation{
			key: key, value: value, resident: resident, remove: entry.remove,
		})
		if needJournalEntries {
			kind := uint16(storeio.RecoveryRecordKindPut)
			var journalValue []byte
			if entry.remove {
				kind = storeio.RecoveryRecordKindDelete
			} else {
				journalValue = value
			}
			c.batchJournalEntries = append(c.batchJournalEntries, storeio.RecoveryBatchEntry{
				Kind: kind, Key: key, Value: journalValue,
			})
		}
	}
	if needJournalEntries {
		// Atomic and conditional journal batches use a canonical strict key order.
		// WriteBatch has already deduplicated keys, and final-key mutations commute,
		// so this changes neither the published state nor generation semantics.
		slices.SortFunc(
			c.batchJournalEntries,
			func(a, b storeio.RecoveryBatchEntry) int {
				return bytes.Compare(a.Key, b.Key)
			},
		)
	}
	// The WriteBatch already deduplicated keys. Sort by the full stable bucket
	// identity and key, then form leaf ranges in one pass. This avoids the old
	// O(batch*touched-leaves) linear leaf lookup for dispersed batches and turns
	// final-image construction into one linear merge per leaf.
	slices.SortFunc(
		c.batchPrimaryMutations,
		func(a, b primaryBatchMutation) int {
			if a.resident.Bucket < b.resident.Bucket {
				return -1
			}
			if a.resident.Bucket > b.resident.Bucket {
				return 1
			}
			return bytes.Compare(a.key, b.key)
		},
	)
	leafIndex := -1
	var previousBucket storeio.BucketID
	for i := range c.batchPrimaryMutations {
		mutation := &c.batchPrimaryMutations[i]
		if leafIndex < 0 || mutation.resident.Bucket != previousBucket {
			c.batchPrimaryLeaves = append(c.batchPrimaryLeaves, primaryBatchLeaf{
				resident: mutation.resident, firstKey: mutation.key,
				pendingIndex: c.primaryPendingParentIndex(
					mutation.resident.Bucket,
				),
				tailLineageIndex: c.primaryTailSplitLeafIndex(
					mutation.resident.Bucket,
				),
				mutationAt: i, mutationEnd: i + 1,
			})
			leafIndex++
			previousBucket = mutation.resident.Bucket
		} else {
			c.batchPrimaryLeaves[leafIndex].mutationEnd = i + 1
		}
	}
	return c.planPrimaryBatchOverflow(state)
}

// planPrimaryBatchOverflow assigns every new out-of-line value a stable volatile
// PageRef range. It performs no cache admission: the complete batch can still be
// rejected for topology, journal, retirement, or cache pressure without leaving
// a dirty frame behind. All chains precede all rewritten leaves, making one
// monotonically checked FileEnd interval sufficient for the generation.
func (c *Table) planPrimaryBatchOverflow(state *fileStoreState) error {
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return storeio.ErrGenerationOrder
	}
	running := state.fileEnd
	if len(c.primaryPendingParents) == 0 {
		var reserveErr error
		running, reserveErr = c.primaryVolatileReservationEnd(running)
		if reserveErr != nil {
			return reserveErr
		}
	}
	nextLogicalID := state.root.NextLogicalID
	c.batchPrimaryOverflowPages = 0
	c.batchPrimaryOverflowQuanta = 0
	c.batchPrimaryOverflowDirty = 0
	c.resetBatchOverflowPrepared(0)
	if c.isColumnar() {
		for i := range c.batchPrimaryMutations {
			mutation := &c.batchPrimaryMutations[i]
			mutation.stored = storeio.CommonPrimaryLeafValue{}
			if !mutation.remove {
				mutation.stored.Inline = mutation.value
			}
		}
		c.batchPrimaryOverflowFileEnd = running
		c.batchPrimaryNextLogicalID = nextLogicalID
		return nil
	}
	arenaBytes := 0
	for i := range c.batchPrimaryMutations {
		mutation := &c.batchPrimaryMutations[i]
		if mutation.remove || c.primaryOverflowValueIsInline(len(mutation.value)) {
			continue
		}
		bound, ok := c.primaryOverflowCompressBound(len(mutation.value))
		if !ok || arenaBytes > math.MaxInt-bound {
			return storeio.ErrInvalidWrite
		}
		arenaBytes += bound
	}
	c.resetBatchOverflowPrepared(arenaBytes)
	for i := range c.batchPrimaryMutations {
		mutation := &c.batchPrimaryMutations[i]
		mutation.stored = storeio.CommonPrimaryLeafValue{}
		if mutation.remove {
			continue
		}
		if c.primaryOverflowValueIsInline(len(mutation.value)) {
			mutation.stored.Inline = mutation.value
			continue
		}
		head, bytes, dirtyBytes, pages, err := c.planPreparedPrimaryOverflowChain(
			mutation.value, generation, running, nextLogicalID,
		)
		if err != nil {
			return err
		}
		mutation.stored.Overflow = head
		if running > math.MaxUint64-bytes ||
			uint64(pages) > math.MaxUint64-nextLogicalID ||
			c.batchPrimaryOverflowDirty > math.MaxUint64-dirtyBytes {
			return storeio.ErrInvalidWrite
		}
		running += bytes
		nextLogicalID += uint64(pages)
		if pages > math.MaxInt-c.batchPrimaryOverflowPages {
			return storeio.ErrInvalidWrite
		}
		c.batchPrimaryOverflowPages += pages
		if bytes == uint64(pages)*uint64(c.options.PageSize) {
			// Every page of this chain is one quantum.
			c.batchPrimaryOverflowQuanta += pages
		}
		c.batchPrimaryOverflowDirty += dirtyBytes
	}
	c.batchPrimaryOverflowFileEnd = running
	c.batchPrimaryNextLogicalID = nextLogicalID
	return nil
}

func (c *Table) primaryBatchHasLiveLeaf() bool {
	for i := range c.batchPrimaryLeaves {
		if !c.batchPrimaryLeaves[i].skip {
			return true
		}
	}
	return false
}

// ensurePrimaryBatchCapacity reserves everything the batch's publish will consume
// before it admits a single frame, checkpointing to make room exactly as the
// single-document path does. It reports whether it checkpointed, because a
// checkpoint moves the published cut and the caller must re-plan. This runs
// after the read-only leaf/overflow plan, so every byte and retirement is exact:
//
//   - one pending-parent slot per newly touched leaf (a checkpoint drains the set);
//   - room in the preallocated journal for the whole batch record;
//   - dirty-cache room for every rounded overflow extent and encoded leaf frame;
//   - deferred retirement room for superseded leaves and volatile overflow pages;
//   - durable retirement room for every superseded on-device overflow page;
//   - admission bookkeeping for every new chain page and leaf.
func (c *Table) ensurePrimaryBatchCapacity(conditional bool) (bool, error) {
	return c.ensurePrimaryBatchCapacityWithCharge(conditional, 0)
}

// ensurePrimaryBatchCapacityWithCharge reserves ordinary batch resources and
// a caller-supplied bounded metadata allowance from the same dirty-capacity
// headroom. It prevents tail-router/fold reservations from being treated as a
// second independent budget beside the pending leaf frames.
func (c *Table) ensurePrimaryBatchCapacityWithCharge(
	conditional bool, extraCharge uint64,
) (bool, error) {
	return c.ensurePrimaryBatchCapacityWithPolicy(conditional, extraCharge, true)
}

func (c *Table) ensurePrimaryBatchCapacityWithPolicy(
	conditional bool, extraCharge uint64, checkpointOnPressure bool,
) (bool, error) {
	before := c.automaticCheckpoints.Load()
	// Retired immutable routers consume metadata headroom just like page-cache
	// dirty frames. Reclaim them before calculating every batch admission; a
	// held reader keeps the charge live through the reader fence.
	c.clearPrimaryVolatileRetiredLocked()
	newDistinct := 0
	liveLeaves := 0
	volatileRetirements := len(c.batchPrimaryOverflowVolatile)
	requiredDirty := c.batchPrimaryOverflowDirty
	for i := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[i]
		if leaf.skip {
			continue
		}
		liveLeaves++
		if leaf.pendingIndex < 0 {
			newDistinct++
		}
		if leaf.pending.volatileRef != (storeio.PageRef{}) {
			volatileRetirements++
		}
		reserved := c.cache.ReservationBytes(uint32(leaf.imageLength))
		if requiredDirty > math.MaxUint64-reserved {
			return false, storeio.ErrInvalidWrite
		}
		requiredDirty += reserved
	}
	if requiredDirty > math.MaxUint64-extraCharge {
		return false, storeio.ErrInvalidWrite
	}
	requiredDirty += extraCharge
	historyCharge := c.primaryTailRetiredRouterBytes.Load()
	if requiredDirty > math.MaxUint64-historyCharge {
		return false, storeio.ErrInvalidWrite
	}
	requiredDirty += historyCharge
	if !c.reservePrimaryParents(len(c.primaryPendingParents) + newDistinct) {
		if !checkpointOnPressure {
			return false, ErrCheckpointGroupPressure
		}
		if err := c.checkpointBufferedLocked(); err != nil {
			return false, err
		}
		c.automaticCheckpoints.Add(1)
		return true, nil
	}
	// A bypassed lane reserves no journal room below; this is its cadence.
	if checkpointed, err := c.ensureBypassedFoldHeadroomLocked(
		requiredDirty, checkpointOnPressure,
	); err != nil || checkpointed {
		return checkpointed, err
	}
	var journalErr error
	if !conditional && !checkpointOnPressure {
		// The indexed append lane may neither checkpoint nor grow the
		// journal between proving the source and admitting its replacement.
		plan, err := c.prepareJournalBatchLocked()
		if err != nil {
			return false, err
		}
		if !c.journal.PreparedBatchFitsAllocated(plan) {
			return false, ErrCheckpointGroupPressure
		}
	} else if conditional {
		if checkpointOnPressure {
			journalErr = c.ensurePrimaryBatchConditionalJournalRoom(c.batchJournalEntries)
		} else {
			journalErr = c.ensurePrimaryBatchConditionalJournalRoomNoCheckpoint(
				c.batchJournalEntries,
			)
		}
	} else {
		journalErr = c.ensurePrimaryBatchJournalRoom()
	}
	if journalErr != nil {
		return false, journalErr
	}
	if c.automaticCheckpoints.Load() != before {
		return true, nil
	}
	if c.cache.DirtyCapacityAvailable() < requiredDirty {
		if !checkpointOnPressure {
			return false, ErrCheckpointGroupPressure
		}
		if err := c.checkpointBufferedLocked(); err != nil {
			return false, err
		}
		c.automaticCheckpoints.Add(1)
		// The checkpoint may have retired the lineage router history and then
		// swept it if no reader remained. Recompute that component before testing
		// the post-checkpoint admission instead of retaining a stale reservation.
		requiredDirty -= historyCharge
		c.clearPrimaryVolatileRetiredLocked()
		historyCharge = c.primaryTailRetiredRouterBytes.Load()
		if requiredDirty > math.MaxUint64-historyCharge {
			return false, storeio.ErrInvalidWrite
		}
		requiredDirty += historyCharge
		if c.cache.DirtyCapacityAvailable() < requiredDirty {
			return false, fmt.Errorf(
				"%w: ordered primary batch needs %d dirty bytes",
				storeio.ErrPageCachePinned, requiredDirty,
			)
		}
		return true, nil
	}
	// Bytes are not placement: the window this batch leaves must still fit its
	// fold extent by extent (see store_file_fold_placement.go).
	if relieved, err := c.ensurePrimaryFoldPlacementLocked(primaryFoldWrite{
		place: liveLeaves + c.batchPrimaryOverflowPages -
			c.batchPrimaryOverflowQuanta,
		placeValues: c.batchPrimaryOverflowQuanta,
		superseded:  volatileRetirements,
		batch:       true,
	}, checkpointOnPressure); err != nil || relieved {
		return relieved, err
	}
	// primaryPendingOverflowRetire grows lazily up to MaxRetiredExtents before
	// admission; check the configured bound here and reserve concrete slice
	// capacity below so post-publish appends never allocate or fail.
	if len(c.batchPrimaryOverflowDurable) > c.options.MaxRetiredExtents {
		return false, fmt.Errorf(
			"%w: ordered primary batch durable overflow retirements %d",
			storeio.ErrRetiredExtentCapacity,
			len(c.batchPrimaryOverflowDurable),
		)
	}
	if len(c.primaryPendingOverflowRetire)+
		len(c.batchPrimaryOverflowDurable) > c.options.MaxRetiredExtents {
		if !checkpointOnPressure {
			return false, ErrCheckpointGroupPressure
		}
		if err := c.checkpointBufferedLocked(); err != nil {
			return false, err
		}
		c.automaticCheckpoints.Add(1)
		return true, nil
	}
	volatileNeeded := len(c.primaryVolatileRetired) + volatileRetirements
	if volatileNeeded > c.options.MaxRetiredExtents {
		if !checkpointOnPressure {
			return false, ErrCheckpointGroupPressure
		}
		c.retirementPressureCheckpoints.Add(1)
		if err := c.checkpointBufferedLocked(); err != nil {
			return false, err
		}
		c.clearPrimaryVolatileRetiredLocked()
		volatileNeeded = len(c.primaryVolatileRetired) + volatileRetirements
		if volatileNeeded > c.options.MaxRetiredExtents {
			return false, c.absorbRetirementPressure(fmt.Errorf(
				"%w: buffered primary volatile-reference capacity %d",
				storeio.ErrRetiredExtentCapacity,
				c.options.MaxRetiredExtents,
			))
		}
		c.automaticCheckpoints.Add(1)
		return true, nil
	}
	if err := c.reservePrimaryVolatileRetiredCapacityLocked(
		volatileNeeded,
	); err != nil {
		if !checkpointOnPressure {
			return false, ErrCheckpointGroupPressure
		}
		return false, c.absorbRetirementPressure(
			primaryVolatileRetiredCapacityError(
				c.options.MaxRetiredExtents,
			),
		)
	}
	if len(c.batchPrimaryOverflowDurable) != 0 {
		if err := c.ensurePrimaryPendingOverflowRetireCapacityLocked(
			len(c.primaryPendingOverflowRetire) + len(c.batchPrimaryOverflowDurable),
		); err != nil {
			return false, err
		}
	}
	if liveLeaves > math.MaxInt-c.batchPrimaryOverflowPages {
		return false, storeio.ErrInvalidWrite
	}
	requiredFrames := c.batchPrimaryOverflowPages + liveLeaves
	if requiredFrames > cap(c.batchPrimaryAdmitted) {
		c.batchPrimaryAdmitted = slices.Grow(
			c.batchPrimaryAdmitted,
			requiredFrames-len(c.batchPrimaryAdmitted),
		)
	}
	return false, nil
}

// buildPrimaryBatchLeaves rewrites one frame per touched leaf, laying every frame
// out in the memory-only append region past FileEnd (the same virtual extents a
// single buffered mutation uses) so the batch reserves no physical space until a
// later checkpoint materializes it. On a split-required signal it returns the
// offending key so the caller can run the split as its own transaction and retry.
//
// It returns the batch's one published generation. Every final leaf image is
// derived directly from the previous cut and stamped base+1; mutation count does
// not inflate generations because no intermediate leaf image is published.
func (c *Table) buildPrimaryBatchLeaves(
	state *fileStoreState,
) ([]byte, uint64, error) {
	baseGen := state.root.Generation
	c.batchPrimaryLeafArena = c.batchPrimaryLeafArena[:0]
	c.batchOldRawArena = c.batchOldRawArena[:0]
	c.batchPrimaryOverflowVolatile = c.batchPrimaryOverflowVolatile[:0]
	c.batchPrimaryOverflowDurable = c.batchPrimaryOverflowDurable[:0]
	running := c.batchPrimaryOverflowFileEnd
	live := false
	for li := range c.batchPrimaryLeaves {
		splitKey, err := c.buildPrimaryBatchLeaf(state, baseGen, li)
		if err != nil {
			return splitKey, 0, err
		}
		leaf := &c.batchPrimaryLeaves[li]
		if leaf.skip {
			continue
		}
		live = true
		if running > math.MaxUint64-uint64(leaf.imageLength) {
			return nil, 0, storeio.ErrInvalidWrite
		}
		leaf.nextLeaf = storeio.PageRef{
			Offset: running, LogicalID: leaf.resident.Ref.LogicalID,
			Generation: leaf.frameGen, Length: uint32(leaf.imageLength),
			Kind: storeio.PagePrimaryLeaf,
		}
		running += uint64(leaf.imageLength)
	}
	generation := baseGen
	if live {
		generation++
	}
	if generation == 0 || generation >= uint64(1)<<48 {
		return nil, 0, storeio.ErrGenerationOrder
	}
	router := c.primaryRouter.Load()
	for li := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[li]
		if leaf.skip {
			continue
		}
		if !router.CanUpdateLeaf(leaf.resident, leaf.nextLeaf, generation) {
			return nil, 0, storeio.ErrSegmentedTabletRouterCorrupt
		}
	}
	c.batchPrimaryFileEnd = running
	return nil, generation, nil
}

var errBatchLeafFull = errors.Join(ErrPrimaryLeafSplitRequired, storeio.ErrCommonPrimaryLeafFull)

// buildPrimaryBatchLeaf merges the leaf's mutations into its stored columns if
// it can. Otherwise it renders the base leaf once, linearly merges its sorted
// rows with the leaf's sorted, deduplicated mutations, places the complete final
// set once, and encodes one final image. Work is O(base rows + mutations): no
// intermediate image exists and generation advances exactly once for the leaf.
func (c *Table) buildPrimaryBatchLeaf(
	state *fileStoreState, baseGen uint64, li int,
) ([]byte, error) {
	leaf := &c.batchPrimaryLeaves[li]
	leaf.tailAppendOnly, leaf.columnMerged = false, false
	replayStableSlots := c.journalReplaying && c.primaryUniqueReplayValidated &&
		state.root.IndexCount != 0
	leaf.stableSlots = replayStableSlots
	inputBounds := c.primaryLeafBounds(state)
	var (
		path      filePrimaryMutationPath
		lease     storeio.PageLease
		leafLease *storeio.PageLease
		page      []byte
	)
	if c.primaryTailSplit != nil && leaf.tailLineageIndex >= 0 {
		lineage := c.primaryTailSplit
		if lineage == nil || leaf.tailLineageIndex >= len(lineage.leaves) {
			return nil, storeio.ErrSegmentedTabletRouterCorrupt
		}
		tailLeaf := lineage.leaves[leaf.tailLineageIndex]
		if tailLeaf.volatile == (storeio.PageRef{}) {
			return nil, storeio.ErrSegmentedTabletRouterCorrupt
		}
		acquired, err := c.cache.Acquire(tailLeaf.volatile)
		if err != nil {
			return nil, err
		}
		lease = acquired
		defer lease.Release()
		leaf.pending = lineage.source
		// Capacity preflight needs the one superseded volatile tail image. The
		// published representative retains no single-descendant volatile ref.
		leaf.pending.volatileRef = tailLeaf.volatile
		page = lease.Page()
		leafLease = &lease
	} else if leaf.pendingIndex < 0 {
		if err := c.acquirePrimaryRoutingPath(
			&path, state, leaf.firstKey, leaf.resident,
		); err != nil {
			return nil, err
		}
		defer path.Release()
		leaf.pending = filePrimaryPendingParentFromPath(leaf.resident, &path)
		page = path.leafLease.Page()
		leafLease = &path.leafLease
	} else {
		acquired, err := c.cache.Acquire(leaf.resident.Ref)
		if err != nil {
			return nil, err
		}
		lease = acquired
		defer lease.Release()
		leaf.pending = c.primaryPendingParents[leaf.pendingIndex]
		page = lease.Page()
		leafLease = &lease
	}
	if c.isColumnar() {
		return c.buildColumnarPrimaryBatchLeaf(baseGen, leaf, leafLease)
	}
	if storeio.PrimaryLeafClassPayload(leafLease.Payload()) != storeio.CommonPrimaryLeafCompact {
		return nil, storeio.ErrCommonPrimaryLeafCorrupt
	}
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripePage(
		leafLease.Header(), page, c.storeID, leaf.resident.Bucket,
	)
	if !ok {
		return nil, storeio.ErrCommonPrimaryLeafCorrupt
	}
	if c.canMergePrimaryBatchColumns(state, leaf, &stripe) {
		return c.mergePrimaryBatchColumns(
			baseGen, leaf, &stripe, inputBounds, c.primaryBatchMaintainOverlaySlots(state.root),
		)
	}
	baseRows, err := stripe.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
	if err != nil {
		return nil, err
	}
	if err := c.collectPrimaryBatchOverflowRetirements(
		baseRows, leaf, inputBounds,
	); err != nil {
		return nil, err
	}
	overlayApplied := false
	if c.absorbOverlayOnCOW && c.primaryUnifiedOverlay.pendingBucket(leaf.resident.Bucket) {
		overlayApplied = true
		baseRows = slices.Grow(baseRows, storeio.CommonPrimaryLeafWideSlots)
		appliedRows, applyErr := c.primaryUnifiedOverlay.applyBucket(
			baseRows, leaf.resident.Bucket, state.root.Generation,
		)
		if applyErr != nil {
			if errors.Is(applyErr, storeio.ErrCommonPrimaryLeafFull) {
				c.primaryLeafSplitRequired.Add(1)
				c.absorbOverlayOnCOW = false
				return c.primaryBatchProspectiveSplitKey(appliedRows), errors.Join(
					ErrPrimaryLeafSplitRequired, applyErr,
				)
			}
			c.absorbOverlayOnCOW = false
			return nil, applyErr
		}
		baseRows = appliedRows
	}
	leaf.initialLen = len(baseRows)
	leaf.docDelta = 0
	final, applied, err := c.mergePrimaryBatchLeafRows(
		baseRows, leaf, c.structuralRows[:0],
	)
	if err != nil {
		return nil, err
	}
	leaf.applied = applied
	c.structuralRows = final
	if leaf.applied == 0 && !overlayApplied {
		leaf.skip = true
		return nil, nil
	}
	// The fit helper may reuse this build's source proof only for the active
	// lineage's trailing descendant. Merge has now populated each mutation's
	// found bit, so the proof can require genuine inserts strictly beyond the
	// source maximum. Publish the boolean only after the new image is complete.
	tailAppendOnly := false
	if lineage := c.primaryTailSplit; lineage != nil &&
		len(lineage.leaves) > 0 &&
		leaf.tailLineageIndex == len(lineage.leaves)-1 {
		tailAppendOnly = c.validatePrimaryTailAppendOnly(leaf, baseRows) == nil
	}
	if c.canSplitIndexedOverlay() {
		tailAppendOnly = c.validatePrimaryTailAppendOnly(leaf, baseRows) == nil
		for i := range baseRows {
			if int(baseRows[i].Slot) != i {
				tailAppendOnly = false
				break
			}
		}
		leaf.tailAppendOnly = tailAppendOnly
	}
	if replayStableSlots {
		for mutationAt := leaf.mutationAt; mutationAt < leaf.mutationEnd; mutationAt++ {
			if !c.batchPrimaryMutations[mutationAt].found {
				leaf.stableSlots = false
				break
			}
		}
	} else if state.root.IndexCount != 0 && len(final) == len(baseRows) {
		// An ordinary all-existing PUT batch can retain every row's posting
		// slot. Inserts, deletes, and mixed topology keep the established
		// placement and exact-rebase path below.
		leaf.stableSlots = true
		for mutationAt := leaf.mutationAt; mutationAt < leaf.mutationEnd; mutationAt++ {
			mutation := &c.batchPrimaryMutations[mutationAt]
			if !mutation.found || mutation.remove {
				leaf.stableSlots = false
				break
			}
		}
	}
	leaf.docDelta = len(final) - len(baseRows)
	leaf.finalLen = len(final)
	if len(final) > storeio.CompactPrimaryStripeMaxRows {
		c.primaryLeafSplitRequired.Add(1)
		return c.primaryBatchProspectiveSplitKey(final), errBatchLeafFull
	}
	maintainSlots := c.primaryBatchMaintainOverlaySlots(state.root)
	if len(final) > storeio.CommonPrimaryLeafWideSlots && maintainSlots {
		c.primaryLeafSplitRequired.Add(1)
		return c.primaryBatchProspectiveSplitKey(final), errBatchLeafFull
	}
	if !leaf.stableSlots &&
		(len(final) <= storeio.CommonPrimaryLeafWideSlots || maintainSlots) {
		placeCompactSlots(final)
	}
	leaf.frameGen = baseGen + 1
	var image []byte
	// The column patcher rewrites the published base stripe in place of a full
	// encode, so it sees only this batch's replacements. A leaf that absorbed
	// overlay rows must take the complete planner over final instead: the
	// overlay is marked folded when this image publishes, and a patched base
	// stripe would drop every absorbed row.
	if leaf.stableSlots && !overlayApplied {
		c.batchPrimaryReplacements = c.batchPrimaryReplacements[:0]
		for mutationAt := leaf.mutationAt; mutationAt < leaf.mutationEnd; mutationAt++ {
			mutation := &c.batchPrimaryMutations[mutationAt]
			c.batchPrimaryReplacements = append(
				c.batchPrimaryReplacements,
				storeio.CommonPrimaryUnifiedReplacement{
					Key: mutation.key, Value: mutation.value, Slot: mutation.oldSlot,
				},
			)
		}
		patched, ok, patchErr := stripe.PatchCompactPrimaryStripeReplacements(
			c.primaryLeafScratch, leaf.frameGen,
			c.batchPrimaryReplacements, c.primaryUnifiedBuilder,
		)
		c.primaryCompactColumnPatchAttempts.Add(1)
		if patchErr != nil {
			return nil, patchErr
		}
		if ok {
			c.primaryCompactColumnPatches.Add(1)
			image = patched
		}
	}
	if image == nil {
		encoded, err := storeio.EncodeBestCompactPrimaryStripe(
			c.primaryLeafScratch,
			storeio.CommonPrimaryLeafHeader{
				StoreID: c.storeID, Generation: leaf.frameGen,
				Bucket: leaf.resident.Bucket,
			},
			c.storeID, final, c.primaryUnifiedBuilder,
		)
		if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
			c.primaryLeafSplitRequired.Add(1)
			return c.primaryBatchProspectiveSplitKey(final), errors.Join(
				ErrPrimaryLeafSplitRequired, err,
			)
		}
		if err != nil {
			return nil, err
		}
		image = encoded
	}
	var firstKey []byte
	if len(final) > 0 {
		firstKey = final[0].Key
	}
	c.keepPrimaryBatchLeafImage(leaf, &stripe, image, firstKey)
	if !leaf.stableSlots && c.primaryEpoch != nil && !c.absorbOverlayOnCOW && c.primaryTailSplit == nil {
		// Slot-rewriting batch on an indexed table: retain the base
		// page so exact preparation can diff contributions. Overlay-absorbed
		// leaves keep the whole-bucket rebase (the base image alone no
		// longer describes the read-rule state once overlay rows merge in).
		leaf.basePage = append(leaf.basePage[:0], page...)
	}
	leaf.tailAppendOnly = tailAppendOnly
	return nil, nil
}

// keepPrimaryBatchLeafImage copies a leaf's new page into the batch arena and
// notes a leaf the batch left empty or underfilled.
func (c *Table) keepPrimaryBatchLeafImage(
	leaf *primaryBatchLeaf, stripe *storeio.CompactPrimaryStripeView, image, firstKey []byte,
) {
	if leaf.finalLen == 0 && stripe.Len() > 0 && c.primaryEmptyCount < primaryLeafEmptyReclaimBudgetPerFold {
		slot := c.primaryEmptyCount
		if key, ok := stripe.AppendKey(c.primaryEmptyKeys[slot][:0], 0); ok && len(key) > 0 {
			c.primaryEmptyKeys[slot] = key
			c.primaryEmptyCount++
		}
	} else if (leaf.docDelta < 0 || leaf.finalLen < stripe.Len()) && leaf.finalLen > 0 && c.primaryUnderfilledCount < primaryLeafMergeBudgetPerFold {
		if hdr, _, hdrErr := storeio.OpenPage(image); hdrErr == nil &&
			primaryLeafIsUnderfilled(leaf.finalLen, int(hdr.PayloadLength), len(image)) {
			c.recordUnderfilledPrimaryLeafLocked(firstKey)
		}
	}
	leaf.imageOffset = len(c.batchPrimaryLeafArena)
	if need := len(c.batchPrimaryLeafArena) + len(image); need > cap(c.batchPrimaryLeafArena) {
		newCap := max(cap(c.batchPrimaryLeafArena)*2, need)
		if newCap >= 64<<10 {
			newCap = (newCap + (64<<10 - 1)) &^ (64<<10 - 1)
		}
		grown := make([]byte, len(c.batchPrimaryLeafArena), newCap)
		copy(grown, c.batchPrimaryLeafArena)
		c.batchPrimaryLeafArena = grown
	}
	c.batchPrimaryLeafArena = append(c.batchPrimaryLeafArena, image...)
	leaf.imageLength = len(c.batchPrimaryLeafArena) - leaf.imageOffset
}

// mergePrimaryBatchLeafRows computes one leaf's final logical row set. Both
// inputs are lexical and batch keys are deduplicated, so the merge is linear.
// dst may reuse Table structural scratch. applied counts effective puts,
// replacements, and present deletes; absent deletes do not force publication.
func (c *Table) mergePrimaryBatchLeafRows(
	baseRows []storeio.CommonPrimaryLeafRecord,
	leaf *primaryBatchLeaf,
	dst []storeio.CommonPrimaryLeafRecord,
) ([]storeio.CommonPrimaryLeafRecord, int, error) {
	final := dst
	applied := 0
	baseAt := 0
	mutationAt := leaf.mutationAt
	for baseAt < len(baseRows) || mutationAt < leaf.mutationEnd {
		if mutationAt >= leaf.mutationEnd {
			final = append(final, baseRows[baseAt:]...)
			break
		}
		mutation := &c.batchPrimaryMutations[mutationAt]
		if baseAt >= len(baseRows) {
			if !mutation.remove {
				final = append(final, storeio.CommonPrimaryLeafRecord{
					Key: mutation.key, Value: mutation.stored,
				})
				applied++
			}
			mutationAt++
			continue
		}
		base := baseRows[baseAt]
		order := bytes.Compare(base.Key, mutation.key)
		switch {
		case order < 0:
			final = append(final, base)
			baseAt++
		case order > 0:
			if !mutation.remove {
				final = append(final, storeio.CommonPrimaryLeafRecord{
					Key: mutation.key, Value: mutation.stored,
				})
				applied++
			}
			mutationAt++
		default:
			mutation.found = true
			mutation.oldSlot = base.Slot
			// Copy inline bodies now: RenderRecords aliases mutation scratch
			// that the next leaf reset, and prepare must not re-read the graph.
			if !base.Value.IsOverflow() && len(base.Value.Inline) > 0 {
				off := len(c.batchOldRawArena)
				c.batchOldRawArena = append(c.batchOldRawArena, base.Value.Inline...)
				mutation.oldRawOff = off
				mutation.oldRawLen = len(base.Value.Inline)
				mutation.capturedOldRaw = true
			}
			if !mutation.remove {
				final = append(final, storeio.CommonPrimaryLeafRecord{
					Key: mutation.key, Value: mutation.stored, Slot: base.Slot,
				})
			}
			applied++
			baseAt++
			mutationAt++
		}
	}
	return final, applied, nil
}

// collectPrimaryBatchOverflowRetirements enumerates old chains replaced or
// deleted in this leaf. A chain at or above the checkpoint base is volatile and
// can be dropped with its old leaf after the atomic router flip; a lower chain
// is durable and must be retired by the next checkpoint transaction.
func (c *Table) collectPrimaryBatchOverflowRetirements(
	baseRows []storeio.CommonPrimaryLeafRecord,
	leaf *primaryBatchLeaf,
	bounds storeio.CommonPrimaryLeafBounds,
) error {
	baseAt := 0
	mutationAt := leaf.mutationAt
	for baseAt < len(baseRows) && mutationAt < leaf.mutationEnd {
		mutation := &c.batchPrimaryMutations[mutationAt]
		order := bytes.Compare(baseRows[baseAt].Key, mutation.key)
		switch {
		case order < 0:
			baseAt++
		case order > 0:
			mutationAt++
		default:
			old := baseRows[baseAt].Value
			if old.IsOverflow() {
				if err := c.retirePrimaryBatchOverflow(old.Overflow, bounds); err != nil {
					return err
				}
			}
			baseAt++
			mutationAt++
		}
	}
	return nil
}

// retirePrimaryBatchOverflow records the extents of one replaced or deleted
// chain, by whether a checkpoint has made them durable.
func (c *Table) retirePrimaryBatchOverflow(ref storeio.PageRef, bounds storeio.CommonPrimaryLeafBounds) error {
	target := &c.batchPrimaryOverflowDurable
	if base := c.primaryCheckpointBaseState(); base != nil && ref.Offset >= base.fileEnd {
		target = &c.batchPrimaryOverflowVolatile
	}
	extents, err := c.collectPrimaryOverflowExtents(*target, ref, bounds)
	if err != nil {
		return err
	}
	*target = extents
	return nil
}

func (c *Table) primaryBatchProspectiveSplitKey(
	rows []storeio.CommonPrimaryLeafRecord,
) []byte {
	if len(rows) == 0 {
		return nil
	}
	key := rows[len(rows)/2].Key
	c.batchPrimarySplitKey = append(c.batchPrimarySplitKey[:0], key...)
	return c.batchPrimarySplitKey
}

// admitPrimaryBatchOverflow materializes every pre-planned new chain. None of
// these PageRefs is reachable yet; batchPrimaryAdmitted records the exact prefix
// so any encode/cache/exact/WAL failure can discard all staged frames.
func (c *Table) admitPrimaryBatchOverflow() error {
	generation := uint64(0)
	next := 0
	// The prepared pieces serve one admission; a repeated admission compresses.
	defer func() { c.batchOverflowChains = c.batchOverflowChains[:0] }()
	for i := range c.batchPrimaryMutations {
		mutation := &c.batchPrimaryMutations[i]
		if mutation.remove || !mutation.stored.IsOverflow() {
			continue
		}
		if generation == 0 {
			generation = mutation.stored.Overflow.Generation
		} else if generation != mutation.stored.Overflow.Generation {
			return storeio.ErrGenerationOrder
		}
		// The plan compressed this value's pieces already; a value the plan did
		// not prepare (or prepared from other bytes) is compressed here.
		if next < len(c.batchOverflowChains) {
			chain := c.batchOverflowChains[next]
			if chain.value == &mutation.value[0] && chain.length == len(mutation.value) {
				next++
				if err := c.admitPreparedPrimaryOverflowChain(
					mutation.value, generation, mutation.stored.Overflow,
					c.batchPrimaryFileEnd, c.batchPrimaryNextLogicalID,
					&c.batchPrimaryAdmitted, chain.totalBytes,
					c.batchOverflowPieces[chain.first:chain.first+chain.count],
					c.batchOverflowOffsets[chain.first:chain.first+chain.count],
				); err != nil {
					return err
				}
				continue
			}
		}
		if err := c.admitBufferedPrimaryOverflowChain(
			mutation.value, generation, mutation.stored.Overflow,
			c.batchPrimaryFileEnd, c.batchPrimaryNextLogicalID,
			&c.batchPrimaryAdmitted,
		); err != nil {
			return err
		}
	}
	return nil
}

// admitPrimaryBatchLeaves admits every rewritten leaf frame into the cache as a
// buffered dirty page. The frames are not reader-visible until publishPrimaryBatch
// flips the router, so admitting them all before the journal fence changes nothing
// a reader can observe. Capacity was reserved, so a failure here is unexpected and
// unadmits what it staged, leaving nothing visible and nothing journaled.
func (c *Table) admitPrimaryBatchLeaves() error {
	for i := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[i]
		if leaf.skip {
			continue
		}
		image := c.batchPrimaryLeafArena[leaf.imageOffset : leaf.imageOffset+leaf.imageLength]
		if err := c.cache.AdmitBufferedDirty(leaf.nextLeaf, image, math.MaxUint64); err != nil {
			return err
		}
		c.batchPrimaryAdmitted = append(c.batchPrimaryAdmitted, leaf.nextLeaf)
	}
	return nil
}

func (c *Table) unadmitPrimaryBatchLeaves() {
	if len(c.batchPrimaryAdmitted) == 0 {
		return
	}
	c.cache.MarkUnreachable(c.batchPrimaryAdmitted)
	c.batchPrimaryAdmitted = c.batchPrimaryAdmitted[:0]
}

// publishPrimaryBatch makes the whole batch visible under one generation. Every
// step here is infallible by construction — routing, admission, split detection,
// and capacity all succeeded in prepare — so a reader that samples the router
// after the snapshotGate sees every rewritten leaf or, before it, none of them.
//
// The reader fence wraps the swap exactly as the single-document canonical
// publish does: retirePrimaryVolatileRefLocked decides each superseded volatile
// frame's immediate-versus-deferred reclaim from anyActiveReaders, which is a
// meaningful veto only while the fence diverts new epoch entries to the gated
// path and the writer holds the snapshot gate. The router flip and state
// publish precede the retirement scans, so a reader admitted before the fence
// is seen by those scans and its frame is deferred, and a reader arriving after
// the fence takes the gated slow path against the new root.
func (c *Table) publishPrimaryBatch(staged stagedPrimaryBatch) {
	c.snapshotGate.Lock()
	staged.columnarCut = c.isColumnar() && c.syncJournalLane() && !c.journalReplaying && !c.journalBypass &&
		c.checkpointGroup.Load() == nil && !c.onlineIndexBuild.Load() && staged.state.root.IndexCount == 0
	c.publishPrimaryBatchGateHeld(staged)
	c.snapshotGate.Unlock()
}

// publishPrimaryBatchGateHeld is the gate-held body of publishPrimaryBatch.
// Multi-table commit acquires every target's snapshotGate write side
// in process-global order before calling this per member; single-table
// Update acquires the gate itself via publishPrimaryBatch. The writer must
// already be held. Infallible by construction — see publishPrimaryBatch.
func (c *Table) publishPrimaryBatchGateHeld(staged stagedPrimaryBatch) {
	if staged.tailSplit != nil {
		c.publishPrimaryTailBatchGateHeld(staged)
		return
	}
	state := staged.state
	generation := staged.generation
	if staged.preparedOverlay.live {
		nextRoot := state.root
		nextRoot.Generation = generation
		nextRoot.DocumentCount = staged.overlayCount
		var nextState *fileStoreState
		var cut uint64
		if staged.syncOverlay {
			nextState, cut = c.prepareOverlayPublication(state, nextRoot)
		} else {
			nextState = c.nextFileState(nextRoot, state.fileEnd, state.freeHead)
		}
		c.beginReaderFence()
		c.primaryUnifiedOverlay.publishBatch(&staged.preparedOverlay)
		c.installPrimaryExactResidentLocked(staged.preparedExact)
		router := c.primaryRouter.Load()
		router.AdvanceGeneration(generation)
		for _, route := range c.batchOverlayFilledEmpty {
			if router.ClearEmpty(route) {
				c.removePrimaryEmptyLeaf()
			}
		}
		c.batchOverlayFilledEmpty = c.batchOverlayFilledEmpty[:0]
		c.publishOverlayState(nextState, cut, generation)
		c.endReaderFence()
		return
	}
	preparedExact := staged.preparedExact
	totalDelta := 0
	for i := range c.batchPrimaryLeaves {
		if c.batchPrimaryLeaves[i].skip {
			continue
		}
		totalDelta += c.batchPrimaryLeaves[i].docDelta
	}
	nextRoot := state.root
	nextRoot.Generation = generation
	nextRoot.NextLogicalID = c.batchPrimaryNextLogicalID
	nextRoot.DocumentCount = uint64(int64(state.root.DocumentCount) + int64(totalDelta))
	var nextState *fileStoreState
	if !staged.columnarCut {
		nextState = c.nextFileState(nextRoot, c.batchPrimaryFileEnd, state.freeHead)
	}

	c.batchPrimaryPrevVolatile = c.batchPrimaryPrevVolatile[:0]
	for i := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[i]
		if leaf.skip {
			continue
		}
		prev := leaf.pending.volatileRef
		leaf.pending.volatileRef = leaf.nextLeaf
		if leaf.pendingIndex < 0 {
			c.primaryPendingParents = append(c.primaryPendingParents, leaf.pending)
			c.primaryPendingParentsNonEmpty.Store(true)
		} else {
			c.primaryPendingParents[leaf.pendingIndex] = leaf.pending
		}
		c.batchPrimaryPrevVolatile = append(c.batchPrimaryPrevVolatile, prev)
	}

	router := c.primaryRouter.Load()
	c.beginReaderFence()
	for i := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[i]
		if leaf.skip {
			continue
		}
		router.UpdateLeaf(leaf.resident, leaf.nextLeaf, generation)
	}
	c.installPrimaryExactResidentLocked(preparedExact)
	if staged.columnarCut {
		c.publishColumnarCut(fileStoreState{root: nextRoot, fileEnd: c.batchPrimaryFileEnd, freeHead: state.freeHead})
	} else {
		c.pageValidator.update(nextState)
		c.publishFileState(nextState)
	}
	if c.absorbOverlayOnCOW {
		if c.absorbTouchedOnly {
			for i := range c.batchPrimaryLeaves {
				leaf := &c.batchPrimaryLeaves[i]
				if leaf.skip {
					continue
				}
				c.primaryUnifiedOverlay.markBucketFolded(leaf.resident.Bucket, generation-1)
			}
			c.absorbTouchedOnly = false
		} else {
			// The absorbed records end at the generation this batch built on, and
			// this batch's own rows supersede them in the leaves it just routed. A
			// reader at this generation must resolve against those leaves alone;
			// only a reader still at the prior generation keeps the overlay.
			c.primaryUnifiedOverlay.markFolded(generation-1, false)
		}
		c.absorbOverlayOnCOW = false
	}
	for _, prev := range c.batchPrimaryPrevVolatile {
		c.retirePrimaryVolatileRefLocked(prev)
	}
	for _, prev := range c.batchPrimaryOverflowVolatile {
		c.retirePrimaryVolatileRefLocked(prev)
	}
	c.endReaderFence()
	if len(c.batchPrimaryOverflowDurable) != 0 {
		// ensurePrimaryBatchCapacity proved len+batch <= cap, and setup fixes cap to
		// MaxRetiredExtents. append therefore neither allocates nor exposes a
		// recoverable failure after the router/state publication point of no return.
		c.primaryPendingOverflowRetire = append(
			c.primaryPendingOverflowRetire,
			c.batchPrimaryOverflowDurable...,
		)
	}

	for i := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[i]
		if leaf.skip {
			continue
		}
		becameEmpty := leaf.initialLen > 0 && leaf.finalLen == 0
		filledEmpty := leaf.initialLen == 0 && leaf.finalLen > 0
		if becameEmpty && router.MarkEmpty(leaf.resident) {
			c.primaryEmptyLeaves.Add(1)
		}
		if filledEmpty && router.ClearEmpty(leaf.resident) {
			c.removePrimaryEmptyLeaf()
		}
	}
}

// placeCompactSlots assigns lexical ranks when the whole leaf is being
// rebased. A compact stripe searches keys directly and omits the slot
// column for this identity mapping. Updates retaining live postings must
// preserve their existing slots instead.
func placeCompactSlots(rows []storeio.CommonPrimaryLeafRecord) {
	for i := range rows {
		rows[i].Slot = uint8(i)
	}
}
