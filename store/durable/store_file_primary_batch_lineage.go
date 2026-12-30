package durable

import (
	"bytes"
	"errors"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

// multiLeafLineageCandidate reports whether a non-conditional batch on an
// indexed sync-journal table touches only descendants of the active RAM-only
// primaryTailSplit lineage. Keeping those updates and interior splits inside
// the lineage avoids flushPendingForStructural(), DB-file DataSync, and
// foldDirtyIndex() across disjoint multi-writer insert bursts while keeping
// the durable root on disk at G_base backed by the strict VJW WAL chain.
func (c *Table) multiLeafLineageCandidate(
	state *fileStoreState, conditional bool,
) bool {
	if conditional || c == nil || state == nil || c.primaryTailSplit == nil ||
		!c.canSplitIndexedOverlay() || c.journalReplaying ||
		state.root.PrimaryRoot.Kind == storeio.PagePrimaryLeaf ||
		state.root.Options&storeio.StateOptionTinIndexes != 0 ||
		c.overlay() == nil || c.overlay().hasPending() ||
		!c.batchAdmissionSlicesClean() ||
		len(c.batchPrimaryLeaves) == 0 ||
		len(c.batchPrimaryLeaves) > indexedTailLimit ||
		len(c.batchPrimaryMutations) == 0 {
		return false
	}
	if len(c.batchPrimaryLeaves) > 1 && len(c.batchPrimaryMutations) < 2*len(c.batchPrimaryLeaves) {
		// Tiny multi-leaf waves (e.g., pipe=1 across 8 leaves) are cheaper on
		// primaryUnifiedOverlay than rewriting and diffing 8 full compact leaves.
		return false
	}
	lineage := c.primaryTailSplit
	if len(lineage.leaves) == 0 || len(lineage.leaves) > indexedTailLimit ||
		len(c.primaryPendingParents) != 1 ||
		c.primaryPendingParents[0].leafRoute.Bucket != lineage.source.leafRoute.Bucket {
		return false
	}
	router := c.primaryRouter.Load()
	if router == nil || router.Generation() != state.root.Generation {
		return false
	}
	if !c.batchMutationsAllInline() {
		return false
	}
	for i := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[i]
		idx := leaf.tailLineageIndex
		if idx < 0 || idx >= len(lineage.leaves) {
			return false
		}
		tl := lineage.leaves[idx]
		bucket, ok := storeio.MakeTabletLocalIdentityBucket(lineage.tabletID, uint32(tl.localID))
		if !ok || storeio.BucketID(bucket) != leaf.resident.Bucket || tl.volatile != leaf.resident.Ref {
			return false
		}
	}
	return true
}

// canStartLineageFromSingleLeafSplit reports whether a single-leaf split
// (even non-append-only, e.g., 16 disjoint workers inserting into the
// rightmost leaf before its first split) can seed a new RAM-only lineage.
func (c *Table) canStartLineageFromSingleLeafSplit(
	state *fileStoreState, conditional bool,
) bool {
	if conditional || c == nil || state == nil || c.primaryTailSplit != nil ||
		!c.canSplitIndexedOverlay() || c.journalReplaying ||
		state.root.PrimaryRoot.Kind == storeio.PagePrimaryLeaf ||
		state.root.Options&storeio.StateOptionTinIndexes != 0 ||
		len(c.primaryPendingParents) != 0 ||
		!c.batchAdmissionSlicesClean() ||
		len(c.batchPrimaryLeaves) != 1 ||
		len(c.batchPrimaryMutations) < 32 {
		return false
	}
	overlay := c.overlay()
	if overlay == nil {
		return false
	}
	if overlay.hasPending() {
		if !c.absorbOverlayOnCOW || overlay.bucketCount.Load() != 1 ||
			!overlay.pendingBucket(c.batchPrimaryLeaves[0].resident.Bucket) {
			return false
		}
	}
	if !c.batchMutationsAllInline() {
		return false
	}
	router := c.primaryRouter.Load()
	return router != nil && router.Generation() == state.root.Generation
}

func (c *Table) prepareLineageExactLocked(
	state *fileStoreState, generation uint64, freshMask uint64,
) (primaryExactPrepared, bool, error) {
	prepared, pressure, _, _, err := c.preparePrimaryBatchExactLeaves(state, generation, freshMask, false)
	return prepared, pressure, err
}

// prepareLineageExactWithRAMFoldLocked prepares exact-index overlay records
// for a lineage batch. On overlay pressure it folds c.primaryEpoch in RAM
// (keeping primaryTailSplit and the durable root untouched) and retries once
// against the fresh empty-overlay epoch before falling back to a barrier fold.
func (c *Table) prepareLineageExactWithRAMFoldLocked(
	state *fileStoreState, generation uint64, freshMask uint64,
) (primaryExactPrepared, bool, error) {
	prepared, pressure, err := c.prepareLineageExactLocked(state, generation, freshMask)
	if err != nil || !pressure {
		return prepared, pressure, err
	}
	folded, foldErr := c.foldPrimaryExactEpochInRAMLocked(state.root.Generation)
	if foldErr != nil {
		return primaryExactPrepared{}, false, foldErr
	}
	if !folded {
		return primaryExactPrepared{}, true, nil
	}
	return c.prepareLineageExactLocked(state, generation, freshMask)
}

// stageMultiLeafLineageUpdateLocked stages a non-splitting batch touching one
// or more leaves inside the active RAM-only primaryTailSplit lineage.
func (c *Table) stageMultiLeafLineageUpdateLocked(
	state *fileStoreState, generation uint64,
) (stagedPrimaryBatch, error) {
	oldLineage := c.primaryTailSplit
	if oldLineage == nil || c.indexedTailScratch == nil {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	s := c.indexedTailScratch
	docDelta := 0
	live := 0
	for i := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[i]
		if leaf.skip {
			continue
		}
		docDelta += leaf.docDelta
		live++
	}
	if live == 0 {
		return stagedPrimaryBatch{}, nil
	}
	nextDocumentCount, ok := fileLogicalDocumentCount(state.root.DocumentCount, docDelta)
	if !ok {
		return stagedPrimaryBatch{}, storeio.ErrInvalidWrite
	}

	lineage := c.nextIndexedTail()
	dstLeaves := lineage.leaves[:0]
	*lineage = *oldLineage
	lineage.leaves = append(dstLeaves, oldLineage.leaves...)
	stage := &s.stage
	*stage = primaryTailSplitStage{}
	stage.nextLineage = lineage
	stage.nextFileEnd = c.batchPrimaryFileEnd
	stage.nextLogicalID = c.batchPrimaryNextLogicalID
	stage.nextDocumentCount = nextDocumentCount
	stage.documentCountDelta = docDelta
	stage.nextExtraFenceUsed = s.extraFenceUsed

	retiredN := 0
	updatedN := 0
	for i := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[i]
		if leaf.skip {
			continue
		}
		idx := leaf.tailLineageIndex
		if idx < 0 || idx >= len(lineage.leaves) {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		prev := lineage.leaves[idx].volatile
		lineage.leaves[idx].volatile = leaf.nextLeaf
		if prev != (storeio.PageRef{}) {
			s.retired[retiredN] = prev
			retiredN++
		}
		s.updated[updatedN] = primaryTailUpdatedLeaf{route: leaf.resident, ref: leaf.nextLeaf}
		updatedN++
	}
	stage.retireAtPublish = s.retired[:retiredN]
	stage.updatedLeaves = s.updated[:updatedN]
	if updatedN == 1 {
		stage.updatedRoute = s.updated[0].route
		stage.updatedRef = s.updated[0].ref
	}

	metadata, metaOK := lineage.metadataCharge()
	if !metaOK {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	lineage.chargedBytes = metadata
	lineage.peakChargedBytes = max(oldLineage.peakChargedBytes, metadata)

	if _, err := c.chargeAndReserveTailStageLocked(lineage, stage, 0, 0, false); err != nil {
		if errors.Is(err, ErrCheckpointGroupPressure) || errors.Is(err, storeio.ErrPageCachePinned) {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		return stagedPrimaryBatch{}, err
	}
	preparedExact, pressure, err := c.prepareLineageExactWithRAMFoldLocked(state, generation, 0)
	if err != nil {
		return stagedPrimaryBatch{}, err
	}
	if pressure {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	return c.admitAndFinishBatchLeaves(state, generation, preparedExact, stage)
}

// assignStableLineageSlots preserves existing rows' Slot identities from
// baseRows and assigns unused uint8 slots to newly inserted rows so
// preparePrimaryExactBucketDiff emits O(new/updated rows) instead of shifting
// every surviving row in the leaf.
func assignStableLineageSlots(baseRows, finalRows []storeio.CommonPrimaryLeafRecord) {
	if len(finalRows) > storeio.CommonPrimaryLeafWideSlots {
		placeCompactSlots(finalRows)
		return
	}
	var used [4]uint64
	bi := 0
	for fi := range finalRows {
		for bi < len(baseRows) && bytes.Compare(baseRows[bi].Key, finalRows[fi].Key) < 0 {
			bi++
		}
		if bi < len(baseRows) && bytes.Equal(baseRows[bi].Key, finalRows[fi].Key) {
			slot := baseRows[bi].Slot
			finalRows[fi].Slot = slot
			used[slot>>6] |= uint64(1) << uint(slot&63)
			bi++
		}
	}
	word := 0
	bi = 0
	for fi := range finalRows {
		for bi < len(baseRows) && bytes.Compare(baseRows[bi].Key, finalRows[fi].Key) < 0 {
			bi++
		}
		if bi < len(baseRows) && bytes.Equal(baseRows[bi].Key, finalRows[fi].Key) {
			bi++
			continue
		}
		for word < 4 && used[word] == ^uint64(0) {
			word++
		}
		if word >= 4 {
			placeCompactSlots(finalRows)
			return
		}
		bit := bits.TrailingZeros64(^used[word])
		slot := uint8(word*64 + bit)
		used[word] |= uint64(1) << uint(bit)
		finalRows[fi].Slot = slot
	}
}

func copyTabletLocalIDUsage(
	router *storeio.ResidentPrimaryRouter, tabletID uint32,
) (used [storeio.TabletLocalIdentityLocalCount / 64]uint64, count int, ok bool) {
	if !router.CopyTabletLocalIDs(tabletID, &used) {
		return used, 0, false
	}
	for _, word := range used {
		count += bits.OnesCount64(word)
	}
	return used, count, true
}

func tabletRankSpan(
	router *storeio.ResidentPrimaryRouter, tabletID uint32, rank int,
) (first, last int, ok bool) {
	inTablet := func(r int) bool {
		rt, rtOK := router.RouteAtRank(r)
		if !rtOK {
			return false
		}
		tid, _, tOK := storeio.SplitTabletLocalIdentityBucket(uint32(rt.Bucket))
		return tOK && tid == tabletID
	}
	first, last = rank, rank
	for first > 0 && inTablet(first-1) {
		first--
	}
	for last+1 < router.Len() && inTablet(last+1) {
		last++
	}
	return first, last, true
}

func allocNextTabletLocal(allUsed *[storeio.TabletLocalIdentityLocalCount / 64]uint64) (uint16, bool) {
	for w := range allUsed {
		if inv := ^allUsed[w]; inv != 0 {
			bit := bits.TrailingZeros64(inv)
			allUsed[w] |= uint64(1) << uint(bit)
			return uint16(w*64 + bit), true
		}
	}
	return 0, false
}

func (c *Table) encodeBatchLeafIntoArena(
	bucket storeio.BucketID,
	generation uint64,
	running *uint64,
	rows []storeio.CommonPrimaryLeafRecord,
	preserveSlots bool,
) (ref storeio.PageRef, off, length int, err error) {
	if !preserveSlots && len(rows) <= storeio.CommonPrimaryLeafWideSlots {
		placeCompactSlots(rows)
	}
	img, err := storeio.EncodeBestCompactPrimaryStripe(
		c.primaryLeafScratch,
		storeio.CommonPrimaryLeafHeader{StoreID: c.storeID, Generation: generation, Bucket: bucket},
		c.storeID, rows, c.primaryUnifiedBuilder,
	)
	if err != nil {
		return storeio.PageRef{}, 0, 0, err
	}
	off = len(c.batchPrimaryLeafArena)
	c.batchPrimaryLeafArena = append(c.batchPrimaryLeafArena, img...)
	length = len(c.batchPrimaryLeafArena) - off
	logicalID, lOK := storeio.CommonPrimaryLeafLogicalID(bucket)
	if !lOK || *running > math.MaxUint64-uint64(length) || uint64(length) > uint64(storeio.CommonPrimaryLeafMaxExtentBytes) {
		return storeio.PageRef{}, 0, 0, errIndexedTailRetry
	}
	ref = storeio.PageRef{
		Offset: *running, LogicalID: logicalID,
		Generation: generation, Length: uint32(length), Kind: storeio.PagePrimaryLeaf,
	}
	*running += uint64(length)
	return ref, off, length, nil
}

type pendingLineageRouterSplit struct {
	oldBucket   storeio.BucketID
	rightBucket storeio.BucketID
	leftRef     storeio.PageRef
	rightFloor  []byte
	rightRef    storeio.PageRef
}

func spliceMultiSplitRouter(
	router *storeio.ResidentPrimaryRouter,
	tabletID uint32,
	sourceBucket storeio.BucketID,
	splits []pendingLineageRouterSplit,
	generation uint64,
) (*storeio.ResidentPrimaryRouter, error) {
	if len(splits) == 1 {
		sp := &splits[0]
		sel, selOK := router.ResolveBucketID(sp.oldBucket)
		if !selOK {
			return nil, errIndexedTailRetry
		}
		return router.SplitLeaf(sel, sp.leftRef, sp.rightBucket, sp.rightFloor, sp.rightRef, generation)
	}
	srcRoute, srcOK := router.ResolveBucketID(sourceBucket)
	if !srcOK {
		return nil, errIndexedTailRetry
	}
	startRank, endRank, _ := tabletRankSpan(router, tabletID, srcRoute.Rank())
	var leafStack [indexedTailLimit + 16]storeio.SegmentedTabletRouterLeaf
	allLeaves := leafStack[:0]
	for r := startRank; r <= endRank; r++ {
		rt, rOK := router.RouteAtRank(r)
		if !rOK {
			return nil, errIndexedTailRetry
		}
		_, curLocal, lOK := storeio.SplitTabletLocalIdentityBucket(uint32(rt.Bucket))
		if !lOK {
			return nil, errIndexedTailRetry
		}
		var fence []byte
		if r > startRank {
			_, f, fOK := router.ResolveBucketFloor(rt.Bucket)
			if !fOK {
				return nil, errIndexedTailRetry
			}
			fence = f
		}
		var matched *pendingLineageRouterSplit
		for i := range splits {
			if splits[i].oldBucket == rt.Bucket {
				matched = &splits[i]
				break
			}
		}
		if matched != nil {
			_, rightLocal, rlOK := storeio.SplitTabletLocalIdentityBucket(uint32(matched.rightBucket))
			if !rlOK {
				return nil, errIndexedTailRetry
			}
			allLeaves = append(allLeaves, storeio.SegmentedTabletRouterLeaf{
				LocalID: uint16(curLocal), Fence: fence, Ref: matched.leftRef,
			})
			allLeaves = append(allLeaves, storeio.SegmentedTabletRouterLeaf{
				LocalID: uint16(rightLocal), Fence: matched.rightFloor, Ref: matched.rightRef,
			})
		} else {
			allLeaves = append(allLeaves, storeio.SegmentedTabletRouterLeaf{
				LocalID: uint16(curLocal), Fence: fence, Ref: rt.Ref,
			})
		}
	}
	return router.ReplaceTablets(
		tabletID,
		[]storeio.ResidentPrimaryTabletReplacement{{TabletID: tabletID, Leaves: allLeaves}},
		generation,
	)
}

// chargeAndReserveTailStageLocked computes the combined admission charge for
// a staged tail-lineage mutation or split, enforces dirty-cache and journal
// capacity without checkpointing, and records the admission peak.
func (c *Table) chargeAndReserveTailStageLocked(
	lineage *primaryTailSplitLineage,
	stage *primaryTailSplitStage,
	routerWorstCase, planningCharge uint64,
	conditional bool,
) (uint64, error) {
	extra, ok := c.primaryTailSplitAdmissionCharge(lineage, routerWorstCase)
	if !ok {
		return 0, ErrCheckpointGroupPressure
	}
	if planningCharge != 0 {
		extra, ok = primaryTailAddCharge(extra, planningCharge)
		if !ok {
			return 0, ErrCheckpointGroupPressure
		}
	}
	stage.reservationBytes, ok = c.primaryTailBatchReservationBytes(extra)
	if !ok {
		return 0, ErrCheckpointGroupPressure
	}
	if _, err := c.ensurePrimaryBatchCapacityWithPolicy(conditional, extra, false); err != nil {
		return 0, err
	}
	if stage.routerRetireBytes != 0 {
		stage.routerRetiredNextBytes, ok = primaryTailAddCharge(
			c.primaryTailRetiredRouterBytes.Load(), stage.routerRetireBytes,
		)
		if !ok {
			return 0, ErrCheckpointGroupPressure
		}
	}
	if !c.recordPrimaryTailAdmissionPeak(stage.reservationBytes) {
		return 0, ErrCheckpointGroupPressure
	}
	return extra, nil
}

func (c *Table) admitAndFinishBatchLeaves(
	state *fileStoreState,
	generation uint64,
	preparedExact primaryExactPrepared,
	stage *primaryTailSplitStage,
) (stagedPrimaryBatch, error) {
	c.batchPrimaryAdmitted = c.batchPrimaryAdmitted[:0]
	if err := c.admitPrimaryBatchOverflow(); err != nil {
		c.unwindPrimaryExactPrepared(&preparedExact)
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
		tailSplit:     stage,
		live:          true,
	}, nil
}
