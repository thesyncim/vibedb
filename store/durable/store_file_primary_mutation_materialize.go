package durable

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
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
	// The packed lane deliberately leaves state at the physical fold base.
	// Materialization is an exceptional path, so derive one private logical view
	// for the existing planner rather than allocating a state per ordinary write.
	visibleValue := *logical.state
	visibleValue.root.Generation = logical.generation
	visibleValue.root.DocumentCount = logical.documentCount
	visible := &visibleValue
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
		len(c.primaryVolatileRetired) + pendingRetirements,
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
	if base == nil || visible == nil ||
		visible.root.Generation <= base.root.Generation ||
		visible.root.Generation >= uint64(1)<<48 {
		return storeio.ErrGenerationOrder
	}
	generation := visible.root.Generation
	if part {
		generation = partGeneration
	}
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
		storeio.WriteTransactionOptions{
			StoreID: c.storeID, Generation: generation,
			PageSize:         uint32(c.options.PageSize),
			FileEnd:          base.fileEnd,
			NextLogicalID:    base.root.NextLogicalID,
			Reusable:         c.reusable,
			ReuseJournal:     c.reuseJournal,
			ReusableIndex:    &c.freeExtentIndex,
			ReusablePromoter: c.reusableExtentPromoter(),
		},
	)
	if err != nil {
		return err
	}
	abort := true
	retirementReserved := false
	defer func() {
		if abort {
			if retirementReserved {
				_ = c.reclaimer.CancelRetiredGeneration(
					base.root.Generation,
				)
			}
			err = errors.Join(err, tx.Abort())
		}
	}()
	c.retireScratch = c.retireScratch[:0]
	c.retireRefScratch = c.retireRefScratch[:0]
	c.primaryCheckpointVolatileOverflow =
		c.primaryCheckpointVolatileOverflow[:0]
	var tailFold []primaryTailSplitFoldLeaf

	layout, layoutErr := storeio.MutableStoreLayout(uint32(c.options.PageSize))
	if layoutErr != nil {
		return layoutErr
	}

	if c.primaryTailSplit != nil {
		var pair [2]primaryTailSplitFoldLeaf
		tailFold, err = c.stagePrimaryTailSplitCheckpointLocked(
			tx, base, visible, generation, pair[:0],
		)
		if err != nil {
			return err
		}
	} else if len(c.primaryPendingParents) != 0 {
		// Allocate the checkpointed leaves in ascending lexical rank so consecutive
		// ranks claim consecutive reusable extents. The nearest-fit placement below
		// only preserves order if the requests arrive in order: an out-of-order high
		// rank would otherwise take a low reusable slot a lower rank wanted. The
		// subsequent parent loops group by page reference and are order independent,
		// so this reordering is confined to placement quality.
		slices.SortFunc(c.primaryPendingParents, func(a, b filePrimaryPendingParent) int {
			switch {
			case a.leafRoute.Bucket < b.leafRoute.Bucket:
				return -1
			case a.leafRoute.Bucket > b.leafRoute.Bucket:
				return 1
			default:
				return 0
			}
		})

		// Native compact VCS1 work is CPU-only until a sealed image exists. Run that
		// qualification and encoding in small foreground waves, then consume every
		// result in the same lexical order as before. AllocateNear, Stage, retirement,
		// parent rewrites, and publication therefore remain strictly serial.
		nativeContexts := 0
		if !part {
			nativeContexts = c.primaryNativeFoldActiveContexts(
				len(c.primaryPendingParents),
			)
		}
		if nativeContexts != 0 {
			// Results borrow the overlay arena. Drop their live slice prefixes after
			// workers have stopped, including every error/abort path.
			defer c.resetPrimaryNativeFoldResults(nativeContexts)
		}
		nativeWorkersRunning := false
		if nativeContexts > 1 {
			c.startPrimaryNativeFoldWorkers(nativeContexts)
			nativeWorkersRunning = true
			defer func() {
				if nativeWorkersRunning {
					c.stopPrimaryNativeFoldWorkers(nativeContexts)
				}
			}()
		}
		lane := primaryFoldLane{
			page: c.primaryLeafScratch, rows: c.primaryLeafMutationScratch,
			builder: c.primaryUnifiedBuilder,
			changes: c.batchPrimaryChanges, replacements: c.batchPrimaryReplacements,
		}
		defer func() {
			c.batchPrimaryChanges, c.batchPrimaryReplacements = lane.changes, lane.replacements
		}()
		var crew *primaryFoldCrew
		var folded []primaryFoldSlot
		if nativeContexts == 0 {
			if crew, err = c.startPrimaryFoldCrew(base, visible, generation); err != nil {
				return err
			}
			defer func() {
				if crew != nil {
					crew.finish()
				}
			}()
		}
		waveWidth := max(1, nativeContexts)
		for index := range c.primaryPendingParents {
			waveIndex := index % waveWidth
			if nativeContexts != 0 && waveIndex == 0 {
				waveCount := min(
					waveWidth, len(c.primaryPendingParents)-index,
				)
				c.preparePrimaryNativeFoldWave(
					index, waveCount, base, generation,
				)
			}
			pending := &c.primaryPendingParents[index]
			var prepared *primaryNativeFoldContext
			if nativeContexts != 0 {
				prepared = &c.primaryNativeFoldContexts[waveIndex]
				if prepared.retrySerial {
					// Every worker in this wave has joined and released its lease.
					// Retry the native certificate once on the coordinator so a
					// transient parallel cache pin cannot select a different extent
					// or force the expensive full planner nondeterministically.
					c.preparePrimaryNativeFold(
						prepared, pending, base, generation,
					)
				}
				if prepared.err != nil {
					return prepared.err
				}
				if prepared.native {
					page, allocateErr := tx.AllocateNear(
						storeio.PagePrimaryLeaf,
						uint32(len(prepared.image)),
						pending.volatileRef.LogicalID,
						primaryLeafPlacementHint(
							pending.leafRoute.Bucket, layout.DataStart,
						),
					)
					if allocateErr == nil {
						copy(page.Bytes(), prepared.image)
						allocateErr = page.Stage()
					}
					if allocateErr != nil {
						return allocateErr
					}
					pending.checkpointLeaf = page.Ref()
					if appendErr := c.appendPrimaryRetirement(
						base, pending.leafRoute.Ref,
					); appendErr != nil {
						return appendErr
					}
					continue
				}
			}
			if crew != nil {
				if len(folded) == 0 {
					folded = crew.encode(c.primaryPendingParents[index:])
				}
				leaf := &folded[0]
				folded = folded[1:]
				if leaf.ok {
					if stageErr := c.stageFoldedPrimaryLeaf(
						tx, base, pending, layout.DataStart, &leaf.primaryFoldedLeaf,
					); stageErr != nil {
						return stageErr
					}
					continue
				}
			}
			lease, acquireErr := c.cache.Acquire(
				pending.volatileRef,
			)
			if acquireErr != nil {
				return acquireErr
			}
			header := lease.Header()
			if storeio.PrimaryLeafClassPayload(lease.Payload()) ==
				storeio.CommonPrimaryLeafCompact {
				stripe, ok := storeio.AdmittedCachedCompactPrimaryStripePage(
					header, lease.Page(), c.storeID, pending.leafRoute.Bucket,
				)
				if !ok {
					pageBytes := len(lease.Page())
					lease.Release()
					return fmt.Errorf(
						"%w: checkpoint compact bucket=%d ref=%+v header=%+v bytes=%d",
						storeio.ErrCommonPrimaryLeafCorrupt,
						pending.leafRoute.Bucket, pending.volatileRef,
						header, pageBytes,
					)
				}
				leaf, encodeErr := c.encodeFoldedPrimaryLeaf(
					&lane, tx, base, visible, pending.volatileRef, lease.Page(), &stripe,
					pending.leafRoute.Bucket, generation,
				)
				if encodeErr == nil {
					encodeErr = c.stageFoldedPrimaryLeaf(tx, base, pending, layout.DataStart, &leaf)
				}
				if encodeErr == nil && leaf.rows == 0 && leaf.was > 0 &&
					c.primaryEmptyCount < primaryLeafEmptyReclaimBudgetPerFold {
					slot := c.primaryEmptyCount
					if key, ok := stripe.AppendKey(c.primaryEmptyKeys[slot][:0], 0); ok && len(key) > 0 {
						c.primaryEmptyKeys[slot] = key
						c.primaryEmptyCount++
					}
				}
				lease.Release()
				if encodeErr != nil {
					return encodeErr
				}
				continue
			}
			// Draw the checkpointed leaf toward its sorted-rank target rather than its
			// last physical offset, so churn pulls each leaf back into lexical order
			// instead of scattering it. See primaryLeafPlacementHint.
			page, allocateErr := tx.AllocateNear(
				storeio.PagePrimaryLeaf, header.PageSize,
				pending.volatileRef.LogicalID,
				primaryLeafPlacementHint(pending.leafRoute.Bucket, layout.DataStart),
			)
			if allocateErr != nil {
				lease.Release()
				return allocateErr
			}
			header.Generation = generation
			var initErr error
			if storeio.PrimaryLeafClassPayload(lease.Payload()) == storeio.CommonPrimaryLeafColumnar {
				initErr = storeio.RestampColumnarPrimaryLeafPage(
					page.Bytes(), lease.Page(), generation, pending.leafRoute.Bucket,
				)
			} else {
				var payload []byte
				payload, initErr = storeio.InitPage(
					page.Bytes(), header,
				)
				if initErr == nil {
					copy(payload, lease.Payload())
					// A leaf carrying a volatile overflow head must have its chain minted
					// durable in this checkpoint transaction and its head patched to the
					// durable one in place before the leaf seals; a head the base already
					// made durable is carried forward untouched. Reading the volatile chain
					// resolves against the visible bounds it was minted under.
					view := storeio.AdmittedCommonPrimaryLeaf(
						lease.Page(), c.storeID, pending.leafRoute.Bucket,
						c.primaryLeafBounds(visible),
					)
					if view.HasOverflowRows() {
						initErr = view.RewriteOverflowRefs(
							payload, func(head storeio.PageRef) (storeio.PageRef, error) {
								if head.Offset < base.fileEnd {
									return head, nil
								}
								// The volatile chain is superseded by the durable one minted
								// here; restaging records its extents so their memory-only
								// frames drop once this checkpoint publishes.
								return c.restagePrimaryOverflowChain(
									tx, head, c.primaryLeafBounds(visible), generation,
								)
							},
						)
					}
					if initErr == nil {
						_, initErr = storeio.SealPage(page.Bytes())
					}
				}
			}
			lease.Release()
			if initErr != nil {
				return initErr
			}
			if stageErr := page.Stage(); stageErr != nil {
				return stageErr
			}
			pending.checkpointLeaf = page.Ref()
			if appendErr := c.appendPrimaryRetirement(
				base, pending.leafRoute.Ref,
			); appendErr != nil {
				return appendErr
			}
		}
		if crew != nil {
			crew.finish()
			crew = nil
		}
		if nativeWorkersRunning {
			c.stopPrimaryNativeFoldWorkers(nativeContexts)
			nativeWorkersRunning = false
		}
	}

	// Retire the durable overflow chains that buffered Puts and Deletes superseded
	// since the base. Their pages predate this checkpoint, so they retire against
	// the base generation through the same reclaim accounting as the graph pages
	// above; the just-minted durable re-materializations above are unaffected.
	for _, ref := range c.primaryPendingOverflowRetire {
		if appendErr := c.appendPrimaryRetirement(base, ref); appendErr != nil {
			return appendErr
		}
	}

	nextPrimaryRoot := base.root.PrimaryRoot
	promotedDirectLeaf := false
	if base.root.PrimaryRoot.Kind == storeio.PagePrimaryLeaf {
		if len(c.primaryPendingParents) != 1 ||
			c.primaryPendingParents[0].checkpointLeaf == (storeio.PageRef{}) {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		leafRef := c.primaryPendingParents[0].checkpointLeaf
		if leafRef.Length <= storeio.DirectPrimaryLeafMaxBytes {
			nextPrimaryRoot = leafRef
		} else {
			promotedRoot, promoteErr := storeio.PromotePrimaryLeavesToCatalog(
				tx, []storeio.SegmentedTabletRouterLeaf{{
					LocalID: 0, Ref: leafRef,
				}},
			)
			if promoteErr != nil {
				return promoteErr
			}
			nextPrimaryRoot = promotedRoot
			promotedDirectLeaf = true
		}
		goto stageCheckpointExactAndState
	}

	if len(c.primaryPendingParents) != 0 || c.primaryTailSplit != nil {
		bounds := func() storeio.GlobalTabletCatalogBounds {
			return storeio.GlobalTabletCatalogBounds{
				StoreID:                c.storeID,
				SelectedRootGeneration: generation,
				FileEnd:                tx.FileEnd(),
				NextLogicalID:          tx.NextLogicalID(),
			}
		}
		var anchorRewrites [filePrimaryPendingParentLimit]storeio.GlobalTabletCatalogAnchorHandleRewrite
		for index := range c.primaryPendingParents {
			pending := &c.primaryPendingParents[index]
			if pending.checkpointAnchor != (storeio.PageRef{}) {
				continue
			}
			tabletLease, acquireErr := c.cache.Acquire(
				pending.tabletRoute.Ref,
			)
			if acquireErr != nil {
				return acquireErr
			}
			tablet := storeio.AdmittedGlobalTabletCatalogTabletRoot(
				tabletLease.Page(),
				storeio.GlobalTabletCatalogBounds{
					StoreID:                c.storeID,
					SelectedRootGeneration: base.root.Generation,
					FileEnd:                base.fileEnd,
					NextLogicalID:          base.root.NextLogicalID,
				},
			)
			anchorLease, anchorErr := c.cache.Acquire(
				pending.anchorRoute.Ref,
			)
			if anchorErr != nil {
				tabletLease.Release()
				return anchorErr
			}
			anchor := storeio.AdmittedGlobalTabletCatalogAnchor(
				anchorLease.Page(), &tablet,
				pending.anchorRoute.PageID,
			)
			rewriteCount := 0
			for candidate := range c.primaryPendingParents {
				other := &c.primaryPendingParents[candidate]
				if other.anchorRoute.Ref !=
					pending.anchorRoute.Ref {
					continue
				}
				anchorRewrites[rewriteCount] =
					storeio.GlobalTabletCatalogAnchorHandleRewrite{
						Route: other.leafRoute,
						Ref:   other.checkpointLeaf,
					}
				rewriteCount++
			}
			anchorPage, allocateErr := tx.AllocateNear(
				storeio.PagePrimaryAnchor,
				storeio.SegmentedTabletRouterAnchorPageBytes,
				pending.anchorRoute.Ref.LogicalID, pending.anchorRoute.Ref.Offset,
			)
			if allocateErr == nil {
				_, allocateErr = tablet.RewriteAnchorHandles(
					anchorPage.Bytes(), generation,
					anchorRewrites[:rewriteCount],
					anchorPage.Ref(), &anchor,
				)
			}
			anchorLease.Release()
			tabletLease.Release()
			if allocateErr != nil {
				return allocateErr
			}
			if stageErr := anchorPage.Stage(); stageErr != nil {
				return stageErr
			}
			for candidate := range c.primaryPendingParents {
				other := &c.primaryPendingParents[candidate]
				if other.anchorRoute.Ref ==
					pending.anchorRoute.Ref {
					other.checkpointAnchor = anchorPage.Ref()
				}
			}
			if appendErr := c.appendPrimaryRetirement(
				base, pending.anchorRoute.Ref,
			); appendErr != nil {
				return appendErr
			}
		}

		var rootRewrites [storeio.SegmentedTabletRouterMaxPages]storeio.GlobalTabletCatalogAnchorRefRewrite
		for index := range c.primaryPendingParents {
			pending := &c.primaryPendingParents[index]
			if pending.checkpointTablet != (storeio.PageRef{}) {
				continue
			}
			tabletLease, acquireErr := c.cache.Acquire(
				pending.tabletRoute.Ref,
			)
			if acquireErr != nil {
				return acquireErr
			}
			tablet := storeio.AdmittedGlobalTabletCatalogTabletRoot(
				tabletLease.Page(),
				storeio.GlobalTabletCatalogBounds{
					StoreID:                c.storeID,
					SelectedRootGeneration: base.root.Generation,
					FileEnd:                base.fileEnd,
					NextLogicalID:          base.root.NextLogicalID,
				},
			)
			rewriteCount := 0
			for candidate := range c.primaryPendingParents {
				other := &c.primaryPendingParents[candidate]
				if other.tabletRoute.Ref !=
					pending.tabletRoute.Ref {
					continue
				}
				duplicate := false
				for prior := 0; prior < rewriteCount; prior++ {
					if rootRewrites[prior].PageID ==
						other.anchorRoute.PageID {
						duplicate = true
						break
					}
				}
				if duplicate {
					continue
				}
				rootRewrites[rewriteCount] =
					storeio.GlobalTabletCatalogAnchorRefRewrite{
						PageID: other.anchorRoute.PageID,
						Ref:    other.checkpointAnchor,
					}
				rewriteCount++
			}
			tabletPage, allocateErr := tx.AllocateNear(
				storeio.PageTabletRoute,
				storeio.GlobalTabletCatalogTabletBytes,
				pending.tabletRoute.Ref.LogicalID, pending.tabletRoute.Ref.Offset,
			)
			var rawRoot []byte
			if allocateErr == nil {
				rawRoot, allocateErr = tablet.RewriteAnchorRefs(
					c.primaryRootScratch, generation,
					rootRewrites[:rewriteCount],
				)
			}
			locator, locatorOK := tablet.LocatorRef()
			if allocateErr == nil && !locatorOK {
				allocateErr = storeio.ErrGlobalTabletCatalogCorrupt
			}
			if allocateErr == nil {
				_, allocateErr =
					storeio.EncodeGlobalTabletCatalogTabletRoot(
						tabletPage.Bytes(),
						storeio.PageHeader{
							StoreID:    c.storeID,
							Generation: generation,
							LogicalID:  tabletPage.Ref().LogicalID,
							PageSize: storeio.
								GlobalTabletCatalogTabletBytes,
							PayloadLength: storeio.
								GlobalTabletCatalogRootHeader +
								storeio.
									SegmentedTabletRouterRootBytes,
							Kind: storeio.PageTabletRoute,
						},
						bounds(), locator, rawRoot,
					)
			}
			tabletLease.Release()
			if allocateErr != nil {
				return allocateErr
			}
			if stageErr := tabletPage.Stage(); stageErr != nil {
				return stageErr
			}
			for candidate := range c.primaryPendingParents {
				other := &c.primaryPendingParents[candidate]
				if other.tabletRoute.Ref ==
					pending.tabletRoute.Ref {
					other.checkpointTablet = tabletPage.Ref()
				}
			}
			if appendErr := c.appendPrimaryRetirement(
				base, pending.tabletRoute.Ref,
			); appendErr != nil {
				return appendErr
			}
		}

		var nodeRewrites [filePrimaryPendingParentLimit]storeio.GlobalTabletCatalogNodeHandleRewrite
		for index := range c.primaryPendingParents {
			pending := &c.primaryPendingParents[index]
			if pending.checkpointCatalog != (storeio.PageRef{}) {
				continue
			}
			catalogLease, acquireErr := c.cache.Acquire(
				pending.catalogRef,
			)
			if acquireErr != nil {
				return acquireErr
			}
			catalog := storeio.AdmittedGlobalTabletCatalogNode(
				catalogLease.Page(),
				storeio.GlobalTabletCatalogBounds{
					StoreID:                c.storeID,
					SelectedRootGeneration: base.root.Generation,
					FileEnd:                base.fileEnd,
					NextLogicalID:          base.root.NextLogicalID,
				},
			)
			rewriteCount := 0
			for candidate := range c.primaryPendingParents {
				other := &c.primaryPendingParents[candidate]
				if other.catalogRef != pending.catalogRef {
					continue
				}
				duplicate := false
				for prior := 0; prior < rewriteCount; prior++ {
					if nodeRewrites[prior].ID ==
						other.tabletRoute.ID {
						duplicate = true
						break
					}
				}
				if duplicate {
					continue
				}
				nodeRewrites[rewriteCount] =
					storeio.GlobalTabletCatalogNodeHandleRewrite{
						ID:  other.tabletRoute.ID,
						Ref: other.checkpointTablet,
					}
				rewriteCount++
			}
			catalogPage, allocateErr := tx.AllocateNear(
				storeio.PagePrimaryCatalog,
				storeio.GlobalTabletCatalogNodeBytes,
				pending.catalogRef.LogicalID, pending.catalogRef.Offset,
			)
			if allocateErr == nil {
				_, allocateErr = catalog.RewriteHandles(
					catalogPage.Bytes(), generation, bounds(),
					nodeRewrites[:rewriteCount],
				)
			}
			catalogLease.Release()
			if allocateErr != nil {
				return allocateErr
			}
			if stageErr := catalogPage.Stage(); stageErr != nil {
				return stageErr
			}
			for candidate := range c.primaryPendingParents {
				other := &c.primaryPendingParents[candidate]
				if other.catalogRef == pending.catalogRef {
					other.checkpointCatalog = catalogPage.Ref()
				}
			}
			if appendErr := c.appendPrimaryRetirement(
				base, pending.catalogRef,
			); appendErr != nil {
				return appendErr
			}
		}

		for index := range c.primaryPendingParents {
			pending := &c.primaryPendingParents[index]
			if !pending.hasBranch ||
				pending.checkpointBranch != (storeio.PageRef{}) {
				continue
			}
			branchLease, acquireErr := c.cache.Acquire(
				pending.branchRef,
			)
			if acquireErr != nil {
				return acquireErr
			}
			branch := storeio.AdmittedGlobalTabletCatalogNode(
				branchLease.Page(),
				storeio.GlobalTabletCatalogBounds{
					StoreID:                c.storeID,
					SelectedRootGeneration: base.root.Generation,
					FileEnd:                base.fileEnd,
					NextLogicalID:          base.root.NextLogicalID,
				},
			)
			rewriteCount := 0
			for candidate := range c.primaryPendingParents {
				other := &c.primaryPendingParents[candidate]
				if other.branchRef != pending.branchRef {
					continue
				}
				duplicate := false
				for prior := 0; prior < rewriteCount; prior++ {
					if nodeRewrites[prior].ID ==
						other.catalogRoute.ID {
						duplicate = true
						break
					}
				}
				if duplicate {
					continue
				}
				nodeRewrites[rewriteCount] =
					storeio.GlobalTabletCatalogNodeHandleRewrite{
						ID:  other.catalogRoute.ID,
						Ref: other.checkpointCatalog,
					}
				rewriteCount++
			}
			branchPage, allocateErr := tx.AllocateNear(
				storeio.PagePrimaryCatalog,
				storeio.GlobalTabletCatalogNodeBytes,
				pending.branchRef.LogicalID, pending.branchRef.Offset,
			)
			if allocateErr == nil {
				_, allocateErr = branch.RewriteHandles(
					branchPage.Bytes(), generation, bounds(),
					nodeRewrites[:rewriteCount],
				)
			}
			branchLease.Release()
			if allocateErr != nil {
				return allocateErr
			}
			if stageErr := branchPage.Stage(); stageErr != nil {
				return stageErr
			}
			for candidate := range c.primaryPendingParents {
				other := &c.primaryPendingParents[candidate]
				if other.branchRef == pending.branchRef {
					other.checkpointBranch = branchPage.Ref()
				}
			}
			if appendErr := c.appendPrimaryRetirement(
				base, pending.branchRef,
			); appendErr != nil {
				return appendErr
			}
		}

		rootLease, err := c.cache.Acquire(base.root.PrimaryRoot)
		if err != nil {
			return err
		}
		root := storeio.AdmittedGlobalTabletCatalogNode(
			rootLease.Page(),
			storeio.GlobalTabletCatalogBounds{
				StoreID:                c.storeID,
				SelectedRootGeneration: base.root.Generation,
				FileEnd:                base.fileEnd,
				NextLogicalID:          base.root.NextLogicalID,
			},
		)
		rewriteCount := 0
		for index := range c.primaryPendingParents {
			pending := &c.primaryPendingParents[index]
			id := pending.catalogRoute.ID
			ref := pending.checkpointCatalog
			if pending.hasBranch {
				id = pending.rootRoute.ID
				ref = pending.checkpointBranch
			}
			duplicate := false
			for prior := 0; prior < rewriteCount; prior++ {
				if nodeRewrites[prior].ID == id {
					duplicate = true
					break
				}
			}
			if duplicate {
				continue
			}
			nodeRewrites[rewriteCount] =
				storeio.GlobalTabletCatalogNodeHandleRewrite{
					ID: id, Ref: ref,
				}
			rewriteCount++
		}
		rootPage, err := tx.AllocateNear(
			storeio.PagePrimaryCatalog,
			base.root.PrimaryRoot.Length,
			base.root.PrimaryRoot.LogicalID, base.root.PrimaryRoot.Offset,
		)
		if err == nil {
			_, err = root.RewriteHandles(
				rootPage.Bytes(), generation, bounds(),
				nodeRewrites[:rewriteCount],
			)
		}
		rootLease.Release()
		if err != nil {
			return err
		}
		if err := rootPage.Stage(); err != nil {
			return err
		}
		if err := c.appendPrimaryRetirement(
			base, base.root.PrimaryRoot,
		); err != nil {
			return err
		}
		nextPrimaryRoot = rootPage.Ref()
	}

stageCheckpointExactAndState:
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
		if abort && exactPrepared.epoch != nil {
			c.unwindPrimaryExactPrepared(&exactPrepared)
		}
	}()
	exactActive := c.primaryExactActive()
	if exactActive && part {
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
			c.unwindPrimaryExactPrepared(&exactPrepared)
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
	nextState, nextInline, err := c.stagePrimaryState(
		tx, base, generation, nextPrimaryRoot,
		freeLog.head, freeLog.inline,
		visible.root.DocumentCount,
	)
	if err != nil {
		return err
	}
	storedRoot := nextState.root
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
	if exactActive {
		nextState.root.ExactIndexRoot = exactRoot
		storedRoot.ExactIndexRoot = exactRoot
	}
	volatileRetirements := 0
	if tailFold != nil {
		volatileRetirements = len(tailFold)
	} else {
		for index := range c.primaryPendingParents {
			if c.primaryPendingParents[index].volatileRef != (storeio.PageRef{}) {
				volatileRetirements++
			}
		}
	}
	for _, ref := range c.primaryCheckpointVolatileOverflow {
		if ref != (storeio.PageRef{}) {
			volatileRetirements++
		}
	}
	if err := c.reservePrimaryVolatileRetiredCapacityLocked(
		len(c.primaryVolatileRetired) + volatileRetirements,
	); err != nil {
		// All volatile leaf and overflow references that will be retired are
		// known before PublishInline. Reserve their complete count against the
		// configured limit while the transaction can still abort atomically.
		return c.absorbRetirementPressure(
			primaryVolatileRetiredCapacityError(
				c.options.MaxRetiredExtents,
			),
		)
	}
	if err := c.reserveFileRetirements(); err != nil {
		return fmt.Errorf(
			"vibedb: reserve primary checkpoint retirements: %w",
			err,
		)
	}
	retirementReserved = true

	c.snapshotGate.Lock()
	c.beginReaderFence()
	retiring := !c.anyActiveReaders()
	absorbedStart := len(c.retirementAbsorbed)
	if retiring {
		absorbed := c.retirementAbsorbed
		var extracted []storeio.FreeExtent
		extracted, err = tx.PublishInlineRetiring(
			storedRoot, nextInline,
			c.retireRefScratch, c.retireScratch,
			c.neverDurableRetirementOutput(),
		)
		c.retirementAbsorbed = absorbed[:len(extracted)]
	} else {
		err = tx.PublishInline(storedRoot, nextInline)
	}
	if err != nil {
		clear(c.retirementAbsorbed[absorbedStart:])
		c.retirementAbsorbed =
			c.retirementAbsorbed[:absorbedStart]
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return err
	}
	abort = false
	if promotedDirectLeaf && c.primaryNextCatalogLeafID == 0 {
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
	if part {
		c.publishFoldPart(nextState, visible.root.Generation)
	} else {
		c.declareSameRows(generation)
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
