package durable

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

// A page whose offset is at or above this base's FileEnd is volatile (minted by a
// buffered mutation since the base and never written to device); one below it is
// durable. It is the discriminator for retiring a superseded overflow chain.
func (c *Table) primaryCheckpointBaseState() *fileStoreState {
	base := c.durableState.Load()
	if cp := c.primaryCheckpointBase; cp != nil &&
		(base == nil || cp.root.Generation > base.root.Generation) {
		base = cp
	}
	return base
}

type primaryMaterializationReason uint8

const (
	primaryMaterializationCheckpoint primaryMaterializationReason = iota
	primaryMaterializationPressure
	primaryMaterializationSnapshot
	primaryMaterializationBarrier
	// primaryMaterializationStructural is the device-silent fold that precedes
	// a structural transaction on a deviceSilentStructuralLane table. Like a
	// snapshot fold it makes no root durable, so it needs no group fence.
	primaryMaterializationStructural
)

func (c *Table) materializePrimaryParentsLocked(
	reason primaryMaterializationReason,
) (err error) {
	if err := c.settleHeldLocked(); err != nil {
		return err
	}
	// A snapshot materialization publishes no root: the manual-checkpoint
	// committer syncs nothing and writes no header at publication, the fold
	// keeps the visible generation, and extent reuse stays behind
	// effectiveRecoveryFloor. Its new pages land in extents the durable root
	// does not reference, so recovery from the certified cut never reads them
	// and returns them to the free set. It therefore cannot persist a
	// checkpoint group's uncertified suffix and needs no group fence. Every
	// transition that can make a root durable (committer flush, member
	// checkpoint, dirty or retirement pressure, the buffered-journal carry)
	// keeps checkpointGroupPhysicalFence, so a fold that escalates, as it does
	// once uncertified folds fill the page cache's dirty zones, still surfaces
	// ErrCheckpointGroupPressure to the group owner.
	if reason != primaryMaterializationSnapshot && reason != primaryMaterializationStructural {
		if err := c.checkpointGroupPhysicalFence(); err != nil {
			return err
		}
	}
	c.primaryUnderfilledCount = 0
	overlayPending := c.overlay().hasPending()
	if overlayPending {
		started := time.Now()
		defer func() {
			if err != nil {
				c.primaryOverlayMaterializationFailures.Add(1)
				return
			}
			c.primaryOverlayFoldNS.observe(uint64(time.Since(started)))
			switch reason {
			case primaryMaterializationCheckpoint:
				c.primaryOverlayCheckpointFolds.Add(1)
			case primaryMaterializationPressure:
				c.primaryOverlayPressureFolds.Add(1)
				c.primaryOverlayFolds.Add(1)
			case primaryMaterializationSnapshot:
				c.primaryOverlaySnapshotFolds.Add(1)
				c.primaryOverlayFolds.Add(1)
			case primaryMaterializationBarrier, primaryMaterializationStructural:
				c.primaryOverlayBarrierFolds.Add(1)
				c.primaryOverlayFolds.Add(1)
			}
		}()
	}
	err = c.materializePrimaryParentsOnceLocked()
	if !c.deferredCanonicalLane() {
		return err
	}
	switch {
	case errors.Is(err, storeio.ErrCheckpointRequired):
	case errors.Is(err, storeio.ErrPageCachePinned) &&
		c.committer.PublishedGeneration() > c.committer.DurableGeneration():
		// A device-silent cut (an overlay-pressure, snapshot or barrier fold)
		// keeps its pages dirty at its generation until a flush, and those
		// frames can hold the zones this fold needs. Flushing them is the one
		// relief that does not change the window.
	default:
		return err
	}
	// A deferred cut is intentionally device-silent, but each published cut
	// keeps its frames dirty, and a cut the committer cannot merge into its
	// pending descriptor occupies a queue entry. Snapshot-heavy workloads and
	// long repacks can exhaust those entries, or the cache zones the next fold
	// needs, before an application Flush. The failed materialization has published nothing and its
	// transaction has already unwound here, so drain the previously published
	// cuts and retry the unchanged VCS1 overlay against the newly durable base.
	// The internal sentinel is bounded backpressure, not a user-visible
	// mutation failure.
	if c.runsFlushing {
		// The published roots miss rows that this fold adds, so none of them may
		// become the durable one. Admission leaves a flush of RAM splits enough
		// room that this does not happen.
		return err
	}
	if err := c.flushBufferedPublishedLocked(); err != nil {
		return err
	}
	c.automaticCheckpoints.Add(1)
	return c.materializePrimaryParentsOnceLocked()
}

// materializePrimaryOverlayPressureLocked drains a full/non-admissible VCS1
// overlay without accidentally discarding a volatile generation interval. The
// ordinary buffered delta lane first carries a complete suffix into the journal
// without syncing; only then may a device-silent fold recycle the overlay. If
// the suffix is incomplete or the bounded journal is full, use the physical
// checkpoint path instead. Other durability lanes retain their existing
// device-silent materialization behavior.
func (c *Table) materializePrimaryOverlayPressureLocked() error {
	if !c.bufferedJournalDeltaLane() {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationPressure); err != nil {
			return err
		}
		return nil
	}
	handled, err := c.carryBufferedJournalDeltaBeforeFoldLocked()
	if err != nil {
		return err
	}
	if handled {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationPressure); err != nil {
			return err
		}
		return nil
	}
	c.journalDeltaFullFallbacks.Add(1)
	if err := c.checkpointBufferedLocked(); err != nil {
		return err
	}
	c.automaticCheckpoints.Add(1)
	return nil
}

// encodeFullLeafWithOverflow encodes a leaf whose pending changes left it
// larger than the largest extent, by moving its longest values to overflow
// pages. Any change to a nearly full leaf can end here, even a delete or a
// shorter value, because the rows that stay may compress worse without it. A
// fold cannot split the leaf, but the leaf's next write does.
func (c *Table) encodeFullLeafWithOverflow(
	lane *primaryFoldLane, tx *storeio.WriteTransaction, header storeio.CommonPrimaryLeafHeader,
	records []storeio.CommonPrimaryLeafRecord, generation uint64,
) ([]byte, error) {
	for target := storeio.CommonPrimaryLeafMaxExtentBytes / 16; ; target *= 2 {
		for moved := 0; moved < target; {
			longest := -1
			for row := range records {
				if !records[row].Value.IsOverflow() && (longest < 0 ||
					len(records[row].Value.Inline) > len(records[longest].Value.Inline)) {
					longest = row
				}
			}
			if longest < 0 {
				return nil, storeio.ErrCommonPrimaryLeafFull
			}
			value := records[longest].Value.Inline
			ref, err := c.stagePrimaryOverflowChain(tx, value, generation)
			if err != nil {
				return nil, err
			}
			records[longest].Value = storeio.CommonPrimaryLeafValue{Overflow: ref}
			moved += len(value)
		}
		image, err := storeio.EncodeBestCompactPrimaryStripe(
			lane.page, header, c.storeID, records, lane.builder,
		)
		if !errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
			return image, err
		}
	}
}

// stageFoldedPrimaryLeaf writes a leaf's image near its place in key order and
// retires the leaf's last page.
func (c *Table) stageFoldedPrimaryLeaf(
	tx *storeio.WriteTransaction, base *fileStoreState, pending *filePrimaryPendingParent,
	dataStart uint64, leaf *primaryFoldedLeaf,
) error {
	page, err := tx.AllocateNear(
		storeio.PagePrimaryLeaf, uint32(len(leaf.image)), pending.volatileRef.LogicalID,
		primaryLeafPlacementHint(pending.leafRoute.Bucket, dataStart),
	)
	if err != nil {
		return err
	}
	copy(page.Bytes(), leaf.image)
	if err := page.Stage(); err != nil {
		return err
	}
	if leaf.rows > 0 && leaf.rows < leaf.was && c.primaryUnderfilledCount < primaryLeafMergeBudgetPerFold {
		if header, _, err := storeio.OpenPage(leaf.image); err == nil &&
			primaryLeafIsUnderfilled(leaf.rows, int(header.PayloadLength), len(leaf.image)) {
			c.recordUnderfilledPrimaryLeafLocked(leaf.firstKey)
		}
	}
	pending.checkpointLeaf = page.Ref()
	return c.appendPrimaryRetirement(base, pending.leafRoute.Ref)
}

func (c *Table) materializePrimaryParentsOnceLocked() error {
	if err := c.flushRAMSplitsLocked(); err != nil {
		return err
	}
	for c.foldNeedsPartsLocked() {
		if err := c.foldPartLocked(); err != nil {
			return err
		}
	}
	if err := c.leaveLastPartGenerationLocked(); err != nil {
		return err
	}
	if err := c.materializePrimaryCutLocked(0); err != nil || !c.journal.WindowEnded() {
		return err
	}
	// The journal has no record of a generation that a part skipped, so its next
	// record needs a new window.
	return c.flushPublishedPhysicalLocked()
}

// primaryCheckpointCut binds every stage of a fold to one base and generation.
// The writer owns it until publication or abort.
type primaryCheckpointCut struct {
	table               *Table
	tx                  *storeio.WriteTransaction
	base, visible       *fileStoreState
	generation          uint64
	part                bool
	root                storeio.PageRef
	promoted            bool
	reserved, published bool
}

// These private logical views are never published. Fold workers join
// before stageLeaves returns, including on failure. Only the newly
// committed root can outlive the cut.
var primaryCutViews scratchlease.Pool[fileStoreState]

// materializePrimaryCutLocked writes the leaves of every pending change in one
// commit. With a partGeneration it is one part of a checkpoint that needs
// several: it writes some of the leaves under a root of that generation, and
// the rows of the others keep waiting. The visible rows stay the same.
func (c *Table) materializePrimaryCutLocked(partGeneration uint64) (err error) {
	part := partGeneration != 0
	overlayPending := c.overlay().hasPending()
	if len(c.primaryPendingParents) == 0 &&
		!overlayPending && c.primaryTailSplit == nil {
		return nil
	}
	if overlayPending {
		c.primaryOverlayMaterializationAttempts.Add(1)
		defer func() {
			if err == nil {
				c.primaryOverlayMaterializations.Add(1)
			}
		}()
	}
	logical, logicalOK := c.writerLogicalView()
	if !logicalOK || logical.state == nil {
		return storeio.ErrGenerationOrder
	}
	// A packed logical update leaves the physical base immutable.
	visible := primaryCutViews.Get()
	if visible == nil {
		visible = new(fileStoreState)
	}
	defer primaryCutViews.Put(visible)
	*visible = *logical.state
	visible.root.Generation = logical.generation
	visible.root.DocumentCount = logical.documentCount
	if c.overlay().hasPending() {
		limit := uint64(0)
		if part {
			limit = c.overlay().partBytes()
		}
		if err := c.preparePrimaryUnifiedOverlayParentsLocked(
			visible, limit,
		); err != nil {
			return err
		}
	}
	if len(c.primaryPendingParents) == 0 && c.primaryTailSplit == nil && !c.overlay().hasPending() {
		return nil
	}
	c.clearPrimaryVolatileRetiredLocked()
	if err := c.reserveFoldRetirements(0); err != nil {
		return err
	}
	// The base is the previous primary checkpoint, not necessarily the durable
	// one. A flush-less materialize (Snapshot, snapshot-contended mutation) leaves
	// durableState behind but records its published cut in primaryCheckpointBase;
	// deriving the next checkpoint from that in-memory cut is what keeps repeated
	// buffered materializes between flushes from re-retiring the durable root and
	// rebuilding from a stale graph. Once a flush advances durableState past the
	// recorded cut, the stale pointer is dropped and the durable state resumes as
	// the base. See primaryCheckpointBase.
	base := c.durableState.Load()
	if cp := c.primaryCheckpointBase; cp != nil {
		if base == nil || cp.root.Generation > base.root.Generation {
			base = cp
		} else {
			c.primaryCheckpointBase = nil
		}
	}
	if base == nil ||
		visible.root.Generation <= base.root.Generation ||
		visible.root.Generation >= uint64(1)<<48 {
		return storeio.ErrGenerationOrder
	}
	generation := visible.root.Generation
	if part {
		generation = partGeneration
	}
	cut := primaryCheckpointCut{table: c, base: base, visible: visible, generation: generation, part: part, root: base.root.PrimaryRoot}
	if err := cut.begin(); err != nil {
		return err
	}
	defer func() {
		if !cut.published {
			if cut.reserved {
				err = errors.Join(err, c.reclaimer.CancelRetiredGeneration(base.root.Generation))
			}
			err = errors.Join(err, cut.tx.Abort())
		}
	}()
	var pair [2]primaryTailSplitFoldLeaf
	tailFold, err := cut.stageLeaves(pair[:0])
	if err != nil {
		return err
	}
	if err := cut.stageGraph(); err != nil {
		return err
	}
	return cut.commit(tailFold)
}

func (cut *primaryCheckpointCut) begin() error {
	c, base, generation := cut.table, cut.base, cut.generation
	for index := range c.primaryPendingParents {
		pending := &c.primaryPendingParents[index]
		pending.checkpointLeaf = storeio.PageRef{}
		pending.checkpointAnchor = storeio.PageRef{}
		pending.checkpointTablet = storeio.PageRef{}
		pending.checkpointCatalog = storeio.PageRef{}
		pending.checkpointBranch = storeio.PageRef{}
	}

	if err := c.refreshReusableFor(
		base,
		c.options.maxTransactionPages,
		c.options.freeFoldLimit,
	); err != nil {
		return err
	}
	tx, err := c.beginWriteTransaction(
		c.options.maxTransactionPages,
		c.primaryWriteTxOptions(base, generation),
	)
	if err != nil {
		return err
	}
	cut.tx = tx
	c.retireScratch = c.retireScratch[:0]
	c.retireRefScratch = c.retireRefScratch[:0]
	c.primaryCheckpointVolatileOverflow =
		c.primaryCheckpointVolatileOverflow[:0]
	return nil
}

// Reserve before writing leaves and again once overflow restaging has
// determined the final number of volatile references.
func (c *Table) reserveFoldRetirements(extra int) error {
	pendingRetirements := 0
	if c.primaryTailSplit != nil {
		pendingRetirements = len(c.primaryTailSplit.leaves)
	} else {
		for index := range c.primaryPendingParents {
			if c.primaryPendingParents[index].volatileRef != (storeio.PageRef{}) {
				pendingRetirements++
			}
		}
	}
	if err := c.reservePrimaryVolatileRetiredCapacityLocked(
		len(c.primaryVolatileRetired) + pendingRetirements + extra,
	); err != nil {
		// An active reader may keep the existing entries pinned, but the configured
		// maximum is still the hard bound. Reserve before staging so every later
		// retirePrimaryVolatileRefLocked call is infallible and publication remains
		// failure-atomic.
		return c.absorbRetirementPressure(
			primaryVolatileRetiredCapacityError(
				c.options.MaxRetiredExtents,
			),
		)
	}
	return nil
}

func (cut *primaryCheckpointCut) commit(tailFold []primaryTailSplitFoldLeaf) (err error) {
	c, tx, base, generation := cut.table, cut.tx, cut.base, cut.generation
	// Fold the overlay into durable exact pages in the same checkpoint
	// transaction that seals the graph. Per-mutation buffered edits only
	// append overlay records; this is where they resolve onto the base
	// through the read rule at the fold generation and re-encode ONLY the
	// dirty leaves — the runs and stripes the window's touched terms name —
	// via the same cutter+builder a bulk build uses (byte-identical output —
	// the identity anchor), becoming durable with the state root's
	// ExactIndexRoot advancing to match, so a crash after this checkpoint
	// recovers a consistent index without replay. Untouched leaves keep
	// their durable pages by reference and a quiet window — no overlay
	// records, the same-value replacement shape the mixed harness's update
	// lane is made of — rewrites only the small root and catalog pages,
	// which is what keeps the amortized indexed checkpoint within the
	// unindexed arm's class.
	var exactRoot storeio.PageRef
	var exactPrepared primaryExactPrepared
	var quietExact []primaryExactResident
	defer func() {
		if !cut.published && exactPrepared.epoch != nil {
			c.unwindPrimaryExactPrepared(&exactPrepared)
		}
	}()
	exactActive := c.primaryExactActive()
	if exactActive && cut.part {
		exactRoot = base.root.ExactIndexRoot
	} else if exactActive {
		if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
			return err
		}
		c.recyclePrimaryExactEpochsLocked()
		staged := c.primaryEpoch.exact
		if !c.primaryEpoch.overlayEmpty() {
			exactPrepared, err = c.prepareDirtyPrimaryExactFold(
				generation, generation, nil,
			)
			if err != nil {
				return err
			}
			staged = exactPrepared.epoch.exact
		} else {
			// Staging assigns fresh root/catalog identities. Keep those writes
			// off the installed epoch until the transaction publishes: a later
			// free-log or state-root failure must leave retry metadata intact.
			quietExact = clonePrimaryExactResidentsForStaging(c.quietExactScratch, staged)
			defer c.releaseQuietExactScratch(quietExact)
			staged = quietExact
		}
		exactRoot, err = c.stagePrimaryExactPagesLocked(
			tx, base, generation, staged,
		)
		if err != nil {
			return err
		}
	}

	freeLog, err := c.syncFreeLogFor(
		tx, base, c.options.freeFoldLimit,
	)
	if err != nil {
		return fmt.Errorf(
			"vibedb: persist primary checkpoint reusable extents: %w",
			err,
		)
	}
	value, err := c.primaryStateValue(
		tx, base, generation, cut.root,
		freeLog.head, freeLog.inline,
		cut.visible.root.DocumentCount,
	)
	if err != nil {
		return err
	}
	nextInline := *freeLog.inline
	storedRoot := value.root
	if err := cut.prepareRoot(&value, &storedRoot); err != nil {
		return err
	}
	if exactActive {
		value.root.ExactIndexRoot = exactRoot
		storedRoot.ExactIndexRoot = exactRoot
	}
	extra := 0
	for _, ref := range c.primaryCheckpointVolatileOverflow {
		if ref != (storeio.PageRef{}) {
			extra++
		}
	}
	if err := c.reserveFoldRetirements(extra); err != nil {
		return err
	}
	if err := c.reserveFileRetirements(); err != nil {
		return fmt.Errorf(
			"vibedb: reserve primary checkpoint retirements: %w",
			err,
		)
	}
	cut.reserved = true
	c.snapshotGate.Lock()
	c.beginReaderFence()
	retiring := !c.anyActiveReaders()
	absorbedStart := len(c.retirementAbsorbed)
	if err := c.publishPrimaryMutationInline(tx, storedRoot, nextInline, retiring); err != nil {
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return err
	}
	cut.published = true
	// Reserve a publication only after the last fallible step. A full
	// synchronous fold holds the same gate and reader fence as a columnar
	// publication. Partial folds and grouped commits retain immutable roots.
	var nextState *fileStoreState
	if !cut.part && c.takesSyncPointCuts() && c.checkpointGroup.Load() == nil {
		c.visibilityMu.Lock()
		nextState = c.publicationLocked(value, retiring)
		c.visibilityMu.Unlock()
	} else {
		nextState = c.nextFileState(value.root, value.fileEnd, value.freeHead)
	}
	cut.install(nextState, tailFold, exactPrepared, quietExact, retiring, absorbedStart)
	c.endReaderFence()
	c.snapshotGate.Unlock()
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline
	clear(c.primaryPendingParents)
	c.primaryPendingParents = c.primaryPendingParents[:0]
	c.primaryPendingParentsNonEmpty.Store(false)
	c.clearPrimaryPendingOverflowRetireLocked()
	// Record the published cut so the next materialize derives its base from it
	// rather than a durableState a flush has not yet advanced. A following
	// checkpointBufferedLocked flush advances durableState past this generation,
	// and the base selection above then drops the pointer.
	c.primaryCheckpointBase = nextState
	return nil
}

func (cut *primaryCheckpointCut) prepareRoot(nextState *fileStoreState, storedRoot *storeio.StateRoot) error {
	c, part, base, tx := cut.table, cut.part, cut.base, cut.tx
	storedRoot.Options &^= storeio.StateOptionPartialFold
	if part {
		// Readers add the logical cut's row count to that of their state, and the
		// cut does not change here. Only the stored root counts the rows that
		// its leaves have.
		waiting := c.overlay().waitingRowsExcept(c.primaryPendingParents)
		stored, ok := fileLogicalDocumentCount(storedRoot.DocumentCount, -waiting)
		if !ok {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		storedRoot.DocumentCount = stored
		nextState.root.DocumentCount = c.state.Load().root.DocumentCount
	}
	if part || c.replayingPartialFold {
		storedRoot.Options |= storeio.StateOptionPartialFold
	}
	nextState.root.Options = storedRoot.Options
	if wm := c.effectiveTxnWatermark(cut.visible.root.TxnWatermark); wm != (storeio.TxnWatermark{}) {
		nextState.root.TxnWatermark = advanceTxnWatermark(nextState.root.TxnWatermark, wm)
		storedRoot.TxnWatermark = nextState.root.TxnWatermark
	}
	// Volatile primary frames begin at this exact persisted-address boundary.
	// Keep the normalization proof executable: if a future page kind or fold
	// geometry can append more than the byte-exact transaction budget, refuse
	// publication before it can alias an acknowledged frame. Reuse only lowers
	// tx.FileEnd, so the append high-water is the complete collision condition.
	reservationEnd, err := c.primaryVolatileReservationEnd(base.fileEnd)
	if err != nil {
		return err
	}
	if tx.FileEnd() > reservationEnd {
		return fmt.Errorf(
			"%w: primary checkpoint append high-water %d exceeds reserved boundary %d",
			storeio.ErrTooManyPages, tx.FileEnd(), reservationEnd,
		)
	}
	return nil
}

// install runs after the transaction publishes, inside the reader fence.
func (cut *primaryCheckpointCut) install(nextState *fileStoreState, tailFold []primaryTailSplitFoldLeaf,
	exactPrepared primaryExactPrepared, quietExact []primaryExactResident, retiring bool, absorbedStart int,
) {
	c, generation := cut.table, cut.generation
	if cut.promoted && c.primaryNextCatalogLeafID == 0 {
		c.primaryNextCatalogLeafID = 1
	}
	router := c.primaryRouter.Load()
	if tailFold != nil {
		for index := range tailFold {
			leaf := &tailFold[index]
			router.UpdateLeaf(leaf.route, leaf.checkpoint, generation)
		}
	} else {
		for index := range c.primaryPendingParents {
			pending := &c.primaryPendingParents[index]
			router.UpdateLeaf(
				pending.resident, pending.checkpointLeaf,
				generation,
			)
		}
	}
	// The fold's fresh epoch (empty overlay) publishes in the same gate +
	// fence section as the checkpointed state, retiring the consumed epoch
	// onto the generation-keyed pending list. A quiet window keeps its epoch
	// and overlay but adopts the newly published catalog/root identities now
	// that no fallible transaction step remains.
	if quietExact != nil {
		installPrimaryExactDurableMetadata(
			c.primaryEpoch.exact, quietExact,
		)
		c.primaryEpoch.superseded = c.primaryEpoch.superseded[:0]
	}
	c.installPrimaryExactResidentLocked(exactPrepared)
	c.pageValidator.update(nextState)
	if cut.part {
		c.publishFoldPart(nextState, cut.visible.root.Generation)
	} else {
		c.publishFileState(nextState)
		c.foldOverlayLocked(generation, !retiring)
	}
	if retiring {
		c.cache.MarkUnreachable(c.retireRefScratch)
		c.cache.MarkUnreachable(c.primaryVolatileRetired)
		clear(c.primaryVolatileRetired)
		c.primaryVolatileRetired =
			c.primaryVolatileRetired[:0]
		c.primaryVolatileEpochs = primaryVolatileEpochs{}
		c.extractNeverDurableRetirements(absorbedStart)
	}
	if tailFold != nil {
		for index := range tailFold {
			c.retirePrimaryVolatileRefLocked(
				tailFold[index].volatile,
			)
		}
		c.primaryTailSplit = nil
		c.refreshPrimaryTailSplitChargeLocked()
	} else {
		for index := range c.primaryPendingParents {
			c.retirePrimaryVolatileRefLocked(
				c.primaryPendingParents[index].volatileRef,
			)
		}
	}
	// Drop the memory-only frames of every volatile overflow chain this checkpoint
	// re-minted durable, deferring past an active reader exactly as the volatile
	// leaves above do (a snapshot pinning the pre-checkpoint leaf still resolves the
	// old chain until it releases).
	for _, ref := range c.primaryCheckpointVolatileOverflow {
		c.retirePrimaryVolatileRefLocked(ref)
	}
}

// primaryVolatileReservationEnd returns the first address available to
// buffered primary frames while a durable checkpoint still allocates from
// fileEnd. The namespace remains the ordinary persisted file-offset namespace:
// identities survive journal replay and require no process-local discriminator.
//
// maxTransactionPhysicalBytes is the normalized sum of the transaction's
// actual persisted extent classes: variable leaf/overflow/index extents at
// their certified maxima plus the routing metadata's exact physical widths. A
// tail allocation advances by exactly its extent length and reusable allocations
// do not advance it, so this is a strict append bound. The publication check in
// materializePrimaryParentsOnceLocked keeps that derivation fail-closed as the
// transaction grammar evolves.
func (c *Table) primaryVolatileReservationEnd(fileEnd uint64) (uint64, error) {
	reserve := c.options.maxTransactionPhysicalBytes
	if reserve == 0 || fileEnd > math.MaxUint64-reserve {
		return 0, storeio.ErrInvalidWrite
	}
	return fileEnd + reserve, nil
}
