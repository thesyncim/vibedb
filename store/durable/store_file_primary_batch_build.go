package durable

import (
	"bytes"
	"errors"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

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
	stripe := &c.batchPrimaryStripe
	var ok bool
	*stripe, ok = storeio.AdmittedCachedCompactPrimaryStripePage(
		leafLease.Header(), page, c.storeID, leaf.resident.Bucket,
	)
	if !ok {
		return nil, storeio.ErrCommonPrimaryLeafCorrupt
	}
	defer func() { *stripe = storeio.CompactPrimaryStripeView{} }()
	// A batch that adds many rows fills its leaves and pays for rewriting them.
	if !c.journalReplaying && leaf.resident.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes &&
		stripe.Len() >= primarySplitFullLeafRows &&
		leaf.mutationEnd-leaf.mutationAt <= primarySplitFullLeafRows && c.primaryBatchLeafChanges(leaf, stripe) {
		key, ok := stripe.AppendKey(c.batchPrimarySplitKey[:0], stripe.Len()/2)
		if !ok {
			return nil, storeio.ErrCommonPrimaryLeafCorrupt
		}
		c.batchPrimarySplitKey = key
		c.primaryLeafSplitRequired.Add(1)
		return key, errBatchLeafFull
	}
	if c.canMergePrimaryBatchColumns(state, leaf, stripe) {
		return c.mergePrimaryBatchColumns(
			baseGen, leaf, stripe, inputBounds, c.primaryBatchMaintainOverlaySlots(state.root),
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
	if c.absorbOverlayOnCOW && c.overlay().pendingBucket(leaf.resident.Bucket) {
		overlayApplied = true
		baseRows = slices.Grow(baseRows, storeio.CommonPrimaryLeafWideSlots)
		appliedRows, applyErr := c.overlay().applyBucket(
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
	c.keepPrimaryBatchLeafImage(leaf, stripe, image, firstKey)
	if !leaf.stableSlots && c.primaryEpoch != nil && !c.absorbOverlayOnCOW &&
		(c.primaryTailSplit == nil || !leaf.tailAppendOnly) {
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
	final := slices.Grow(dst, len(baseRows)+leaf.mutationEnd-leaf.mutationAt)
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
			// Copy inline bodies now when exact indexes are active: RenderRecords
			// aliases mutation scratch that the next leaf resets, and exact
			// preparation must not re-read the graph.
			if c.primaryEpoch != nil && !base.Value.IsOverflow() && len(base.Value.Inline) > 0 {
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

// primaryBatchLeafChanges reports whether the batch makes a small change to the
// leaf: it changes a stored row, or it is a small batch that adds one. A large
// batch counts only when its rows are scattered over the leaf, as the leaves at
// the ends of a bulk rewrite are better kept full.
func (c *Table) primaryBatchLeafChanges(leaf *primaryBatchLeaf, stripe *storeio.CompactPrimaryStripeView) bool {
	small := len(c.batchPrimaryMutations) <= primarySplitFullLeafRows
	changed, count, first, last := false, 0, 0, 0
	for i := leaf.mutationAt; i < leaf.mutationEnd; i++ {
		mutation := &c.batchPrimaryMutations[i]
		if mutation.remove {
			continue
		}
		rank, found := stripe.FindKey(mutation.key)
		if !found {
			if small {
				return true
			}
			continue
		}
		if count == 0 {
			first = rank
		}
		first, last = min(first, rank), max(last, rank)
		count++
		if changed {
			continue
		}
		if _, overflow := stripe.OverflowRef(rank); overflow || mutation.stored.IsOverflow() {
			changed = true
		} else {
			stored, ok := stripe.AppendValue(c.overflowValueScratch[:0], rank)
			c.overflowValueScratch = stored
			changed = !ok || !bytes.Equal(stored, mutation.stored.Inline)
		}
		if changed && small {
			return true
		}
	}
	return changed && last-first >= 2*count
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
	c.logBatchRowChanges(staged.generation)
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
		if wm := c.effectiveTxnWatermark(staged.txnWatermark); wm != (storeio.TxnWatermark{}) {
			c.txnWatermark = wm
			nextRoot.TxnWatermark = advanceTxnWatermark(nextRoot.TxnWatermark, wm)
		}
		var nextState *fileStoreState
		var cut uint64
		if staged.syncOverlay && staged.held.cut == 0 {
			nextState, cut = c.prepareOverlayPublication(state, nextRoot)
		} else if staged.held.cut == 0 {
			nextState = c.nextFileState(nextRoot, state.fileEnd, state.freeHead)
		}
		c.beginReaderFence()
		c.overlay().publishBatch(&staged.preparedOverlay)
		c.installPrimaryExactInRAMLocked(staged.preparedExact)
		router := c.primaryRouter.Load()
		if staged.held.cut == 0 {
			router.AdvanceGeneration(generation)
		}
		for _, route := range c.batchOverlayFilledEmpty {
			if router.ClearEmpty(route) {
				c.removePrimaryEmptyLeaf()
			}
		}
		c.batchOverlayFilledEmpty = c.batchOverlayFilledEmpty[:0]
		if staged.held.cut != 0 {
			c.holdPublished(staged.held, uint64(len(c.batchJournalEntries)))
		} else {
			c.publishOverlayState(nextState, cut, generation)
		}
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
	if wm := c.effectiveTxnWatermark(staged.txnWatermark); wm != (storeio.TxnWatermark{}) {
		c.txnWatermark = wm
		nextRoot.TxnWatermark = advanceTxnWatermark(nextRoot.TxnWatermark, wm)
	}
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
	c.installPrimaryExactInRAMLocked(preparedExact)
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
				c.overlay().markBucketFolded(leaf.resident.Bucket, generation-1)
			}
			c.absorbTouchedOnly = false
		} else {
			// The absorbed records end at the generation this batch built on, and
			// this batch's own rows supersede them in the leaves it just routed. A
			// reader at this generation must resolve against those leaves alone;
			// only a reader still at the prior generation keeps the overlay.
			c.overlay().markFolded(generation-1, false)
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
