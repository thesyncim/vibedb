package durable

import (
	"errors"

	"github.com/thesyncim/vibedb/pkg/storeio"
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
	if c == nil || c.overlay() == nil {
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
	txnWatermark    storeio.TxnWatermark
	syncOverlay     bool
	held            heldWrite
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

func (c *Table) withPrimaryBatchWriter(
	fn func() (journalTarget uint64, err error),
) (err error) {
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
	journalTarget, err = fn()
	return err
}

func (c *Table) commitPrimaryBatchLocked(batch *WriteBatch) (uint64, error) {
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return 0, err
	}
	if err := c.ensureOrdinaryBufferedRecoveryJournalLocked(); err != nil {
		return 0, err
	}
	_, target, err := c.applyPrimaryBatch(batch)
	return target, err
}

// applyPreparedPrimaryBatch commits an already-staged, caller-owned WriteBatch
// (for example a single-table Database.Update / UpdateTables) without
// cloning its entries, keys, or values into the table's scratch batch.
func (c *Table) applyPreparedPrimaryBatch(batch *WriteBatch) error {
	return c.withPrimaryBatchWriter(func() (uint64, error) {
		if batch == nil || len(batch.entries) == 0 {
			return 0, nil
		}
		return c.commitPrimaryBatchLocked(batch)
	})
}

func (c *Table) updatePrimaryBatchWithHandle(
	fn func(*WriteBatch) error,
	private bool,
) error {
	return c.withPrimaryBatchWriter(func() (uint64, error) {
		var batch *WriteBatch
		if private {
			batch = c.filePrivateWriteBatch()
			defer c.releasePrivateFileWriteBatch(batch)
		} else {
			batch = c.fileWriteBatch()
			defer c.releaseFileWriteBatch(batch)
		}
		if err := fn(batch); err != nil {
			return 0, err
		}
		if len(batch.entries) == 0 {
			return 0, c.settleUnheldLocked()
		}
		return c.commitPrimaryBatchLocked(batch)
	})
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
		return false, 0, c.settleUnheldLocked()
	}
	if staged.syncOverlay && staged.preparedOverlay.live && staged.tailSplit == nil {
		staged.held.cut, _ = c.heldCut(staged.state, staged.generation, staged.overlayCount)
	}
	// Point of no return for the sync lane: every fallible prepare has
	// succeeded and every leaf frame is admitted dirty but not yet
	// reader-visible. One kind-3 batch record covers the whole group with one
	// sync; a device failure poisons and publishes nothing.
	if staged.held.cut != 0 {
		staged.held, err = c.journalHeldBatchLocked(staged.held.cut, staged.generation)
	} else {
		err = c.journalBatchBeforePublishLocked(staged.generation)
	}
	if err != nil {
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
	if staged.tailSplit != nil && staged.tailSplit.nextRouter != nil {
		c.advanceLeafDirLCITailLocked(staged.tailSplit.nextRouter, staged.generation)
	}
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
func (c *Table) maybePreGrowAdaptiveJournalLocked() {
	// Pre-grow adaptive journals on populated tables (>= 4,096 rows) once to
	// 256 KiB so subsequent autocommit writes avoid 4 KiB -> 64 KiB -> 256 KiB
	// header growth syncs. Fresh tables remain at 64 KiB.
	const adaptivePreGrowRowThreshold = 4096
	const adaptivePreGrowCapacityBytes = uint64(256 << 10)
	if cur := c.state.Load(); cur != nil &&
		cur.root.DocumentCount >= adaptivePreGrowRowThreshold &&
		c.syncJournalLane() && !c.journalReplaying {
		if h := c.journal.Header(); h.AdaptiveCapacity && !h.SealedCapacity &&
			h.Capacity < adaptivePreGrowCapacityBytes &&
			h.MaxCapacity >= adaptivePreGrowCapacityBytes {
			_ = c.journal.RaiseAdaptiveFloor(adaptivePreGrowCapacityBytes, c.journalPowerSafe)
		}
	}
}

func (c *Table) stagePrimaryBatchLocked(
	batch *WriteBatch,
) (stagedPrimaryBatch, error) {
	c.maybePreGrowAdaptiveJournalLocked()
	// Repeated snapshots can seal every batch without advancing the
	// reader floor. If those folds have exhausted the epoch
	// reuse pool, let the next split advance the physical root. A single
	// continuous append window can still extend its existing lineage.
	if len(c.primaryEpochRetired) >= primaryEpochPoolMaxSlabRetained &&
		c.primaryTailSplit == nil && c.canSplitIndexedOverlay() && !c.overlay().hasPending() {
		c.recyclePrimaryExactEpochsLocked()
		if len(c.primaryEpochRetired) >= primaryEpochPoolMaxSlabRetained {
			c.primaryTailFallbackOnce = true
		}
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
	if err := c.settleHeldLocked(); err != nil {
		return stagedPrimaryBatch{}, err
	}
	c.maybePreGrowAdaptiveJournalLocked()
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
// batchAdmissionSlicesClean reports whether no prior mutation or batch still
// owns uncommitted dirty frames or durable overflow retirements.
func (c *Table) batchAdmissionSlicesClean() bool {
	return len(c.primaryPendingOverflowRetire) == 0 &&
		len(c.primaryMutationAdmitted) == 0 &&
		len(c.batchPrimaryAdmitted) == 0
}

func (c *Table) canStagePrimaryBatchOverlay(batch *WriteBatch) bool {
	return c != nil && batch != nil && len(batch.entries) != 0 &&
		c.overlay() != nil && c.batchAdmissionSlicesClean()
}

func (c *Table) batchMutationsAllInline() bool {
	for i := range c.batchPrimaryMutations {
		m := &c.batchPrimaryMutations[i]
		if !m.remove && !c.primaryOverflowValueIsInline(len(m.value)) {
			return false
		}
	}
	return true
}

func (c *Table) primaryBatchLeafImage(leaf *primaryBatchLeaf) []byte {
	return c.batchPrimaryLeafArena[leaf.imageOffset : leaf.imageOffset+leaf.imageLength]
}

func (c *Table) primaryBatchLeafBounds(state *fileStoreState) storeio.CommonPrimaryLeafBounds {
	return storeio.CommonPrimaryLeafBounds{
		FileEnd:           c.batchPrimaryFileEnd,
		NextLogicalID:     c.batchPrimaryNextLogicalID,
		AllocationQuantum: state.root.PageSize,
	}
}

func (c *Table) checkpointPrimaryBatchLocked() error {
	if err := c.checkpointBufferedLocked(); err != nil {
		return err
	}
	c.automaticCheckpoints.Add(1)
	return nil
}

func (c *Table) checkpointBatchIfAllowedLocked(checkpointOnPressure bool) (bool, error) {
	if !checkpointOnPressure {
		return false, ErrCheckpointGroupPressure
	}
	if err := c.checkpointPrimaryBatchLocked(); err != nil {
		return false, err
	}
	return true, nil
}

func (c *Table) stagePrimaryBatchOrdinaryOverlayLocked(
	batch *WriteBatch,
) (staged stagedPrimaryBatch, handled bool, err error) {
	if !c.canStagePrimaryBatchOverlay(batch) {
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
		state := c.state.Load()
		if state == nil {
			return stagedPrimaryBatch{}, false, nil
		}
		before := state.root.Generation
		staged, handled, pressure, err :=
			c.tryStagePrimaryBatchOrdinaryOverlayLocked(batch, false)
		if err != nil {
			return staged, true, err
		}
		if handled {
			return staged, true, nil
		}
		if c.state.Load() != state || state.root.Generation != before {
			// A checkpoint made room in the journal. Plan for its leaves.
			continue
		}
		if !pressure {
			return stagedPrimaryBatch{}, false, nil
		}
		if !c.overlay().hasPending() &&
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
	if !c.canStagePrimaryBatchOverlay(batch) {
		return stagedPrimaryBatch{}, false, nil
	}
	staged, handled, _, err = c.tryStagePrimaryBatchOrdinaryOverlayLocked(batch, true)
	return staged, handled || err != nil, err
}
