package durable

import (
	"bytes"
	"errors"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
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

// stageMultiLeafLineageSplitLocked splits one overflowing leaf inside the
// active lineage (or starts a new lineage from a single non-append-only leaf
// with bucketCount <= 1) purely in RAM + VJW WAL. All sibling leaves in the
// lineage and unrelated leaves stay untouched with zero DB-file DataSync and
// zero foldDirtyIndex.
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
	leftRef     storeio.PageRef
	rightBucket storeio.BucketID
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

func (c *Table) resolveLineageSplitSource(
	state *fileStoreState,
	oldLineage *primaryTailSplitLineage,
	splitLeaf *primaryBatchLeaf,
	s *indexedTailScratch,
) (source filePrimaryPendingParent, tabletID uint32, sourceLocal uint16, absorbOverlay bool, err error) {
	if oldLineage != nil {
		lineageIdx := splitLeaf.tailLineageIndex
		if lineageIdx < 0 || lineageIdx >= len(oldLineage.leaves) {
			return source, 0, 0, false, errIndexedTailRetry
		}
		return oldLineage.source, oldLineage.tabletID, oldLineage.leaves[lineageIdx].localID, false, nil
	}
	var tmpPath filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(&tmpPath, state, splitLeaf.firstKey, splitLeaf.resident); err != nil {
		return source, 0, 0, false, err
	}
	source = filePrimaryPendingParentFromPath(splitLeaf.resident, &tmpPath)
	source.volatileRef = storeio.PageRef{}
	tmpPath.Release()
	tid, lid, ok := storeio.SplitTabletLocalIdentityBucket(uint32(splitLeaf.resident.Bucket))
	if !ok {
		return source, 0, 0, false, storeio.ErrSegmentedTabletRouterCorrupt
	}
	s.extraFenceUsed = 0
	return source, tid, uint16(lid), c.absorbOverlayOnCOW && c.overlay().hasPending(), nil
}

func (c *Table) stageMultiLeafLineageSplitLocked(
	state *fileStoreState, splitKey []byte, generation uint64,
) (stagedPrimaryBatch, error) {
	if c.indexedTailScratch == nil {
		c.indexedTailScratch = new(indexedTailScratch)
	}
	s := c.indexedTailScratch
	oldLineage := c.primaryTailSplit
	if oldLineage != nil && len(oldLineage.leaves) >= indexedTailLimit {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	if len(c.batchPrimaryLeaves) == 0 || len(c.batchPrimaryLeaves) > indexedTailLimit {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	router := c.primaryRouter.Load()
	if router == nil || router.Generation() != state.root.Generation {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	if generation == 0 || generation >= uint64(1)<<48 {
		return stagedPrimaryBatch{}, storeio.ErrGenerationOrder
	}

	origCount := len(c.batchPrimaryLeaves)
	copy(s.origLeaves[:origCount], c.batchPrimaryLeaves)
	origLeaves := s.origLeaves[:origCount]
	splitRoute, rok := router.Route(splitKey)
	splitLeafPos := -1
	if rok {
		for i := range origLeaves {
			if splitRoute.Bucket == origLeaves[i].resident.Bucket {
				splitLeafPos = i
				break
			}
		}
	}
	if splitLeafPos < 0 {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	splitLeaf := &origLeaves[splitLeafPos]
	source, tabletID, sourceLocal, absorbOverlay, err := c.resolveLineageSplitSource(state, oldLineage, splitLeaf, s)
	if err != nil {
		return stagedPrimaryBatch{}, err
	}

	var path filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(&path, state, splitLeaf.firstKey, source.resident); err != nil {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	defer path.Release()
	if path.directLeaf || path.leafRoute.Ref != source.leafRoute.Ref ||
		path.leafRoute.Bucket != source.leafRoute.Bucket ||
		path.tablet.TabletID() != tabletID {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	anchorCount := path.anchor.Count()
	if anchorCount <= 0 || anchorCount >= storeio.SegmentedTabletRouterRowsPerPage {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	allUsed, usedCount, usedOK := copyTabletLocalIDUsage(router, tabletID)
	if !usedOK {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	if usedCount >= storeio.TabletLocalIdentityLocalCount {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}

	var splits [indexedTailLimit]pendingLineageRouterSplit
	splitsN := 0
	var addedFenceBytes uint64
	nextExtraFenceUsed := s.extraFenceUsed
	takeExtraFence := func(n int) []byte {
		if nextExtraFenceUsed+n <= len(s.extraFences) {
			b := s.extraFences[nextExtraFenceUsed : nextExtraFenceUsed+n : nextExtraFenceUsed+n]
			nextExtraFenceUsed += n
			return b
		}
		return make([]byte, n)
	}

	var touchedByOldIdx [indexedTailLimit]int
	for i := range touchedByOldIdx {
		touchedByOldIdx[i] = -1
	}
	for i := range origLeaves {
		li := 0
		if oldLineage != nil {
			li = origLeaves[i].tailLineageIndex
		}
		if li >= 0 && li < len(touchedByOldIdx) {
			touchedByOldIdx[li] = i
		}
	}

	lineage := c.nextIndexedTail()
	newLeaves := lineage.leaves[:0]
	c.batchPrimaryLeafArena = c.batchPrimaryLeafArena[:0]
	running := c.batchPrimaryOverflowFileEnd
	c.batchPrimaryLeaves = c.batchPrimaryLeaves[:0]
	retiredN, updatedN, totalDocDelta := 0, 0, 0
	var freshMask uint64
	oldCount := 1
	if oldLineage != nil {
		oldCount = len(oldLineage.leaves)
	}
	appendLeaf := func(bucketU uint32, rows []storeio.CommonPrimaryLeafRecord, tailIdx int, preserveSlots bool) (storeio.PageRef, error) {
		if len(rows) == 0 {
			return storeio.PageRef{}, errIndexedTailRetry
		}
		ref, off, length, eErr := c.encodeBatchLeafIntoArena(storeio.BucketID(bucketU), generation, &running, rows, preserveSlots)
		if eErr != nil {
			return storeio.PageRef{}, eErr
		}
		c.batchPrimaryLeaves = append(c.batchPrimaryLeaves, primaryBatchLeaf{
			resident:         storeio.ResidentPrimaryRoute{Ref: ref, Bucket: storeio.BucketID(bucketU)},
			firstKey:         rows[0].Key,
			pending:          source,
			pendingIndex:     0,
			tailLineageIndex: tailIdx,
			nextLeaf:         ref,
			imageOffset:      off,
			imageLength:      length,
			finalLen:         len(rows),
		})
		return ref, nil
	}

	for oldIdx := range oldCount {
		var dl primaryTailSplitLeaf
		if oldLineage != nil {
			dl = oldLineage.leaves[oldIdx]
		} else {
			sourceRank := -1
			for r := range anchorCount {
				if rt, rOK := path.anchor.RouteAt(r, 0); rOK && rt.Bucket == source.leafRoute.Bucket {
					sourceRank = r
					break
				}
			}
			if sourceRank < 0 {
				return stagedPrimaryBatch{}, errIndexedTailRetry
			}
			fBuf := takeExtraFence(storeio.CommonPrimaryLeafMaxKeyBytes)
			floor, floorOK := path.anchor.AppendFenceAt(fBuf[:0], sourceRank)
			if !floorOK {
				return stagedPrimaryBatch{}, errIndexedTailRetry
			}
			dl = primaryTailSplitLeaf{localID: sourceLocal, localFloor: floor, zone: source.leafRoute.Zone}
		}
		pos := touchedByOldIdx[oldIdx]
		if pos < 0 {
			newLeaves = append(newLeaves, dl)
			continue
		}
		tl := &origLeaves[pos]
		acquireRef := tl.resident.Ref
		if oldLineage != nil {
			acquireRef = dl.volatile
		}
		leafLease, err := c.cache.Acquire(acquireRef)
		if err != nil {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		if storeio.PrimaryLeafClassPayload(leafLease.Payload()) != storeio.CommonPrimaryLeafCompact {
			leafLease.Release()
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		st, sOK := storeio.AdmittedCachedCompactPrimaryStripe(
			leafLease.Header(), leafLease.Payload(), c.storeID, tl.resident.Bucket,
		)
		if !sOK || st.HasOverflowRows() {
			leafLease.Release()
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		var leftBasePage []byte
		if !(absorbOverlay && oldLineage == nil) {
			s.sibBase[oldIdx] = append(s.sibBase[oldIdx][:0], leafLease.Page()...)
			leftBasePage = s.sibBase[oldIdx]
		}
		bRows, rErr := st.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
		leafLease.Release()
		if rErr != nil {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		if absorbOverlay && oldLineage == nil {
			bRows = slices.Grow(bRows, storeio.CommonPrimaryLeafWideSlots)
			bRows, err = c.overlay().applyBucket(bRows, tl.resident.Bucket, state.root.Generation)
			if err != nil && !errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
				return stagedPrimaryBatch{}, errIndexedTailRetry
			}
		}
		finalRows, _, mErr := c.mergePrimaryBatchLeafRows(bRows, tl, c.structuralRows[:0])
		if mErr != nil || len(finalRows) == 0 {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		c.structuralRows = finalRows
		totalDocDelta += len(finalRows) - len(bRows)
		if acquireRef != (storeio.PageRef{}) {
			s.retired[retiredN] = acquireRef
			retiredN++
		}

		needSplit := pos == splitLeafPos || len(finalRows) > storeio.CommonPrimaryLeafWideSlots
		leftBucketU, bOK := storeio.MakeTabletLocalIdentityBucket(tabletID, uint32(dl.localID))
		if !bOK {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		if !needSplit {
			preserveSlots := len(leftBasePage) != 0 && len(finalRows) <= storeio.CommonPrimaryLeafWideSlots
			if preserveSlots {
				assignStableLineageSlots(bRows, finalRows)
			}
			ref, eErr := appendLeaf(leftBucketU, finalRows, len(newLeaves), preserveSlots)
			if eErr != nil {
				if !errors.Is(eErr, storeio.ErrCommonPrimaryLeafFull) {
					return stagedPrimaryBatch{}, errIndexedTailRetry
				}
				needSplit = true
			} else {
				newLeaves = append(newLeaves, primaryTailSplitLeaf{
					localID: dl.localID, localFloor: dl.localFloor, zone: dl.zone, volatile: ref,
				})
				s.updated[updatedN] = primaryTailUpdatedLeaf{route: tl.resident, ref: ref}
				c.batchPrimaryLeaves[len(c.batchPrimaryLeaves)-1].basePage = leftBasePage
				updatedN++
				continue
			}
		}
		if len(finalRows) < 2 || len(newLeaves)+2 > indexedTailLimit || usedCount >= storeio.TabletLocalIdentityLocalCount {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		mid := len(finalRows) / 2
		if len(finalRows)-mid > storeio.CommonPrimaryLeafWideSlots {
			mid = len(finalRows) - storeio.CommonPrimaryLeafWideSlots
		}
		if mid <= 0 || mid >= len(finalRows) || mid > storeio.CommonPrimaryLeafWideSlots {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		rightLocalID, idOK := allocNextTabletLocal(&allUsed)
		if !idOK {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		usedCount++
		rightFloor, fErr := storeio.ShortestPrimaryFence(takeExtraFence(len(finalRows[mid].Key)), finalRows[mid-1].Key, finalRows[mid].Key)
		if fErr != nil || bytes.Compare(dl.localFloor, rightFloor) >= 0 {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		if oldLineage != nil && oldIdx+1 < oldCount && bytes.Compare(rightFloor, oldLineage.leaves[oldIdx+1].localFloor) >= 0 {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		rightBucketU, rOK := storeio.MakeTabletLocalIdentityBucket(tabletID, uint32(rightLocalID))
		if !rOK {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		leftLeafPos := len(c.batchPrimaryLeaves)
		preserveLeft := len(leftBasePage) != 0 && mid <= storeio.CommonPrimaryLeafWideSlots
		if preserveLeft {
			assignStableLineageSlots(bRows, finalRows[:mid])
		}
		leftRef, lErr := appendLeaf(leftBucketU, finalRows[:mid], len(newLeaves), preserveLeft)
		if lErr != nil {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		rightLeafPos := len(c.batchPrimaryLeaves)
		rightRef, rErr := appendLeaf(rightBucketU, finalRows[mid:], len(newLeaves)+1, false)
		if rErr != nil {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		c.batchPrimaryLeaves[leftLeafPos].basePage = leftBasePage
		freshMask |= uint64(1) << uint(rightLeafPos)
		newLeaves = append(newLeaves,
			primaryTailSplitLeaf{localID: dl.localID, localFloor: dl.localFloor, zone: dl.zone, volatile: leftRef},
			primaryTailSplitLeaf{localID: rightLocalID, localFloor: rightFloor, volatile: rightRef},
		)
		splits[splitsN] = pendingLineageRouterSplit{
			oldBucket: storeio.BucketID(leftBucketU), leftRef: leftRef,
			rightBucket: storeio.BucketID(rightBucketU), rightFloor: rightFloor, rightRef: rightRef,
		}
		splitsN++
		addedFenceBytes += uint64(cap(rightFloor))
	}
	if splitsN == 0 || len(newLeaves) > indexedTailLimit {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	c.batchPrimaryFileEnd = running

	return c.finishMultiLeafLineageSplitLocked(
		state, router, &path, source, tabletID, lineage, newLeaves,
		splits[:splitsN], addedFenceBytes, totalDocDelta,
		s, retiredN, updatedN, nextExtraFenceUsed, freshMask, generation,
	)
}

func (c *Table) finishMultiLeafLineageSplitLocked(
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	path *filePrimaryMutationPath,
	source filePrimaryPendingParent,
	tabletID uint32,
	lineage *primaryTailSplitLineage,
	newLeaves []primaryTailSplitLeaf,
	splits []pendingLineageRouterSplit,
	addedFenceBytes uint64,
	totalDocDelta int,
	s *indexedTailScratch,
	retiredN, updatedN, nextExtraFenceUsed int,
	freshMask uint64,
	generation uint64,
) (stagedPrimaryBatch, error) {
	var rightFencesBuf [indexedTailLimit][]byte
	rightFences := rightFencesBuf[:len(newLeaves)-1]
	for i := 1; i < len(newLeaves); i++ {
		rightFences[i-1] = newLeaves[i].localFloor
	}
	partition, err := path.tablet.PlanLeafPartition(&path.anchor, source.leafRoute, rightFences)
	if err != nil || partition.RequiresTabletRebuild() || int(partition.ReplacementCount()) != len(newLeaves) {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	if _, ok := c.primaryTailFoldResourceCharge(len(newLeaves)); !ok {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	routerWorstCase, rwOK := router.SplitLeafPartitionAllocationUpperBound(1+len(splits), int(addedFenceBytes))
	if !rwOK {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	*lineage = primaryTailSplitLineage{
		source: source, tabletID: tabletID, leaves: newLeaves,
		routerWorstCaseBytes: routerWorstCase,
		peakRouterBytes:      routerWorstCase,
	}
	metadata, metaOK := lineage.metadataCharge()
	if !metaOK {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	lineage.chargedBytes = metadata
	lineage.peakChargedBytes = metadata
	nextDocumentCount, docOK := fileLogicalDocumentCount(state.root.DocumentCount, totalDocDelta)
	if !docOK {
		return stagedPrimaryBatch{}, storeio.ErrInvalidWrite
	}
	stage := &s.stage
	*stage = primaryTailSplitStage{
		nextLineage:          lineage,
		nextFileEnd:          c.batchPrimaryFileEnd,
		nextLogicalID:        c.batchPrimaryNextLogicalID,
		nextDocumentCount:    nextDocumentCount,
		documentCountDelta:   totalDocDelta,
		routerWorstCaseBytes: routerWorstCase,
		routerRetireBytes:    uint64(router.ResidentBytes()),
		retireAtPublish:      s.retired[:retiredN],
		nextExtraFenceUsed:   nextExtraFenceUsed,
	}
	if _, err := c.chargeAndReserveTailStageLocked(lineage, stage, routerWorstCase, 0, false); err != nil {
		if errors.Is(err, ErrCheckpointGroupPressure) || errors.Is(err, storeio.ErrPageCachePinned) {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		return stagedPrimaryBatch{}, err
	}
	nextRouter, sErr := spliceMultiSplitRouter(router, tabletID, source.leafRoute.Bucket, splits, generation)
	if sErr != nil {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	actualRouterBytes := uint64(nextRouter.ResidentBytes())
	if actualRouterBytes > routerWorstCase {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	lineage.routerRetainedBytes = actualRouterBytes
	lineage.peakRouterBytes = max(lineage.peakRouterBytes, actualRouterBytes)
	stage.nextRouter = nextRouter
	stage.updatedLeaves = s.updated[:updatedN]
	for i := range c.batchPrimaryLeaves {
		cur, curOK := nextRouter.ResolveBucketID(c.batchPrimaryLeaves[i].resident.Bucket)
		if !curOK {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		cur.Ref = c.batchPrimaryLeaves[i].nextLeaf
		c.batchPrimaryLeaves[i].resident = cur
	}
	preparedExact, pressure, err := c.prepareLineageExactWithRAMFoldLocked(state, generation, freshMask)
	if err != nil {
		return stagedPrimaryBatch{}, err
	}
	if pressure {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	return c.admitAndFinishBatchLeaves(state, generation, preparedExact, stage)
}
