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
		c.primaryUnifiedOverlay == nil || c.primaryUnifiedOverlay.hasPending() ||
		len(c.primaryPendingOverflowRetire) != 0 ||
		len(c.primaryMutationAdmitted) != 0 ||
		len(c.batchPrimaryAdmitted) != 0 ||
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
	for i := range c.batchPrimaryMutations {
		m := &c.batchPrimaryMutations[i]
		if !m.remove && !c.primaryOverflowValueIsInline(len(m.value)) {
			return false
		}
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
		len(c.primaryPendingOverflowRetire) != 0 ||
		len(c.primaryMutationAdmitted) != 0 ||
		len(c.batchPrimaryAdmitted) != 0 ||
		len(c.batchPrimaryLeaves) != 1 ||
		len(c.batchPrimaryMutations) == 0 {
		return false
	}
	overlay := c.primaryUnifiedOverlay
	if overlay == nil {
		return false
	}
	if overlay.hasPending() {
		if !c.absorbOverlayOnCOW || overlay.bucketCount.Load() != 1 ||
			!overlay.pendingBucket(c.batchPrimaryLeaves[0].resident.Bucket) {
			return false
		}
	}
	for i := range c.batchPrimaryMutations {
		m := &c.batchPrimaryMutations[i]
		if !m.remove && !c.primaryOverflowValueIsInline(len(m.value)) {
			return false
		}
	}
	router := c.primaryRouter.Load()
	return router != nil && router.Generation() == state.root.Generation
}

func (c *Table) prepareLineageExactLocked(
	state *fileStoreState, generation uint64,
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
	bounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           c.batchPrimaryFileEnd,
		NextLogicalID:     c.batchPrimaryNextLogicalID,
		AllocationQuantum: state.root.PageSize,
	}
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
						return primaryExactPrepared{}, false, resolveErr
					}
					if !found {
						c.unwindPrimaryExactPrepared(&prepared)
						return primaryExactPrepared{}, false, storeio.ErrPrimaryExactIndexCorrupt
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
					return primaryExactPrepared{}, false, deltaErr
				}
				if !ok {
					c.unwindPrimaryExactPrepared(&prepared)
					return primaryExactPrepared{}, true, nil
				}
			}
			continue
		}
		image := c.batchPrimaryLeafArena[leaf.imageOffset : leaf.imageOffset+leaf.imageLength]
		var ok bool
		var err error
		if len(leaf.basePage) != 0 {
			var checkpoint bool
			ok, checkpoint, err = c.preparePrimaryExactBucketDiff(
				epoch, &prepared, leaf.basePage, image,
				leaf.resident.Bucket, generation, bounds,
			)
			if err == nil && !ok && checkpoint {
				c.unwindPrimaryExactPrepared(&prepared)
				return primaryExactPrepared{}, true, nil
			}
		} else {
			ok, err = c.preparePrimaryExactRebase(
				epoch, &prepared, image, leaf.resident.Bucket, generation, bounds,
			)
		}
		if err != nil {
			c.unwindPrimaryExactPrepared(&prepared)
			return primaryExactPrepared{}, false, err
		}
		if !ok {
			c.unwindPrimaryExactPrepared(&prepared)
			return primaryExactPrepared{}, true, nil
		}
	}
	return prepared, false, nil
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

	metadata, metaOK := primaryTailLineageMetadataCharge(lineage)
	if !metaOK {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	lineage.chargedBytes = metadata
	lineage.peakChargedBytes = max(oldLineage.peakChargedBytes, metadata)

	extra, extraOK := c.primaryTailSplitAdmissionCharge(lineage, 0)
	if !extraOK {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	stage.reservationBytes, extraOK = c.primaryTailBatchReservationBytes(extra)
	if !extraOK {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	if _, err := c.ensurePrimaryBatchCapacityWithPolicy(false, extra, false); err != nil {
		if errors.Is(err, ErrCheckpointGroupPressure) || errors.Is(err, storeio.ErrPageCachePinned) {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		return stagedPrimaryBatch{}, err
	}
	if !c.recordPrimaryTailAdmissionPeak(stage.reservationBytes) {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	preparedExact, pressure, err := c.prepareLineageExactLocked(state, generation)
	if err != nil {
		return stagedPrimaryBatch{}, err
	}
	if pressure {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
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

// stageMultiLeafLineageSplitLocked splits one overflowing leaf inside the
// active lineage (or starts a new lineage from a single non-append-only leaf
// with bucketCount <= 1) purely in RAM + VJW WAL. All sibling leaves in the
// lineage and unrelated leaves stay untouched with zero DB-file DataSync and
// zero foldDirtyIndex.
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

	splitLeafPos := -1
	for i := range origLeaves {
		l := &origLeaves[i]
		route, rok := router.Route(splitKey)
		if rok && route.Bucket == l.resident.Bucket {
			splitLeafPos = i
			break
		}
	}
	if splitLeafPos < 0 {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	splitLeaf := &origLeaves[splitLeafPos]

	// Determine the lineage source physical parent and anchor route.
	var (
		source        filePrimaryPendingParent
		tabletID      uint32
		sourceLocal   uint16
		lineageIdx    int
		prefixCount   int
		absorbOverlay bool
	)
	if oldLineage != nil {
		source = oldLineage.source
		tabletID = oldLineage.tabletID
		lineageIdx = splitLeaf.tailLineageIndex
		if lineageIdx < 0 || lineageIdx >= len(oldLineage.leaves) {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		sourceLocal = oldLineage.leaves[lineageIdx].localID
		prefixCount = len(oldLineage.leaves)
	} else {
		var tmpPath filePrimaryMutationPath
		if err := c.acquirePrimaryRoutingPath(&tmpPath, state, splitLeaf.firstKey, splitLeaf.resident); err != nil {
			return stagedPrimaryBatch{}, err
		}
		source = filePrimaryPendingParentFromPath(splitLeaf.resident, &tmpPath)
		source.volatileRef = storeio.PageRef{}
		tmpPath.Release()
		tid, lid, ok := storeio.SplitTabletLocalIdentityBucket(uint32(splitLeaf.resident.Bucket))
		if !ok {
			return stagedPrimaryBatch{}, storeio.ErrSegmentedTabletRouterCorrupt
		}
		tabletID = tid
		sourceLocal = uint16(lid)
		lineageIdx = 0
		prefixCount = 1
		absorbOverlay = c.absorbOverlayOnCOW && c.primaryUnifiedOverlay.hasPending()
		s.extraFenceUsed = 0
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
	var allUsed [storeio.TabletLocalIdentityLocalCount / 64]uint64
	if !router.CopyTabletLocalIDs(tabletID, &allUsed) {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	usedCount := 0
	for _, word := range allUsed {
		usedCount += bits.OnesCount64(word)
	}
	if usedCount >= storeio.TabletLocalIdentityLocalCount {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	// Stage every leaf touched in this batch, splitting any leaf (the primary
	// offending leaf AND any sibling leaf in the same wave) that exceeds 256
	// rows or fails single-leaf compact encoding into two balanced halves.
	type pendingRouterSplit struct {
		oldBucket   storeio.BucketID
		leftRef     storeio.PageRef
		rightBucket storeio.BucketID
		rightFloor  []byte
		rightRef    storeio.PageRef
	}
	var splits [indexedTailLimit]pendingRouterSplit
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
	allocRightLocal := func() (uint16, bool) {
		for local := 0; local < storeio.TabletLocalIdentityLocalCount; local++ {
			if allUsed[local>>6]&(uint64(1)<<uint(local&63)) == 0 {
				allUsed[local>>6] |= uint64(1) << uint(local&63)
				usedCount++
				return uint16(local), true
			}
		}
		return 0, false
	}

	// Build a map from old lineage index -> position in origLeaves (-1 if untouched).
	var touchedByOldIdx [indexedTailLimit]int
	for i := range touchedByOldIdx {
		touchedByOldIdx[i] = -1
	}
	for i := range origLeaves {
		li := origLeaves[i].tailLineageIndex
		if oldLineage == nil {
			li = 0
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
	retiredN := 0
	updatedN := 0
	totalDocDelta := 0
	oldCount := 1
	if oldLineage != nil {
		oldCount = len(oldLineage.leaves)
	}

	encodeOne := func(bucketU uint32, rows []storeio.CommonPrimaryLeafRecord, tailIdx int) (storeio.PageRef, error) {
		if len(rows) == 0 {
			return storeio.PageRef{}, errIndexedTailRetry
		}
		if len(rows) <= storeio.CommonPrimaryLeafWideSlots {
			placeCompactSlots(rows)
		}
		img, eErr := storeio.EncodeBestCompactPrimaryStripe(
			c.primaryLeafScratch,
			storeio.CommonPrimaryLeafHeader{
				StoreID: c.storeID, Generation: generation, Bucket: storeio.BucketID(bucketU),
			},
			c.storeID, rows, c.primaryUnifiedBuilder,
		)
		if eErr != nil {
			return storeio.PageRef{}, eErr
		}
		off := len(c.batchPrimaryLeafArena)
		c.batchPrimaryLeafArena = append(c.batchPrimaryLeafArena, img...)
		length := len(c.batchPrimaryLeafArena) - off
		logicalID, lOK := storeio.CommonPrimaryLeafLogicalID(storeio.BucketID(bucketU))
		if !lOK || running > math.MaxUint64-uint64(length) || uint64(length) > uint64(storeio.CommonPrimaryLeafMaxExtentBytes) {
			return storeio.PageRef{}, errIndexedTailRetry
		}
		ref := storeio.PageRef{
			Offset: running, LogicalID: logicalID,
			Generation: generation, Length: uint32(length), Kind: storeio.PagePrimaryLeaf,
		}
		running += uint64(length)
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

	// Render base+prospective rows for each touched leaf using a local scratch
	// slice so multiple splits in the same wave never alias c.structuralRows.
	for oldIdx := range oldCount {
		var dl primaryTailSplitLeaf
		if oldLineage != nil {
			dl = oldLineage.leaves[oldIdx]
		} else {
			sourceRank := -1
			for r := range anchorCount {
				rt, rOK := path.anchor.RouteAt(r, 0)
				if rOK && rt.Bucket == source.leafRoute.Bucket {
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
			dl = primaryTailSplitLeaf{
				localID: sourceLocal, localFloor: floor, zone: source.leafRoute.Zone,
			}
		}
		pos := touchedByOldIdx[oldIdx]
		if pos < 0 {
			newLeaves = append(newLeaves, dl)
			continue
		}
		tl := &origLeaves[pos]
		var leafLease storeio.PageLease
		var err error
		if oldLineage != nil {
			leafLease, err = c.cache.Acquire(dl.volatile)
		} else {
			leafLease, err = c.cache.Acquire(tl.resident.Ref)
		}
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
		var sibBasePage []byte
		if pos != splitLeafPos {
			// Retain the sibling's pre-mutation page before releasing its lease
			// so prepareLineageExactLocked diffs only changed rows instead of
			// rebasing the whole bucket into the fixed-size exact overlay.
			s.sibBase[updatedN] = append(s.sibBase[updatedN][:0], leafLease.Page()...)
			sibBasePage = s.sibBase[updatedN]
		}
		bRows, rErr := st.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
		leafLease.Release()
		if rErr != nil {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		if absorbOverlay && oldLineage == nil {
			bRows = slices.Grow(bRows, storeio.CommonPrimaryLeafWideSlots)
			bRows, err = c.primaryUnifiedOverlay.applyBucket(bRows, tl.resident.Bucket, state.root.Generation)
			if err != nil && !errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
				return stagedPrimaryBatch{}, errIndexedTailRetry
			}
		}
		finalRows, _, mErr := c.mergePrimaryBatchLeafRows(bRows, tl, c.structuralRows[:0])
		if mErr != nil {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		c.structuralRows = finalRows
		if len(finalRows) == 0 {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		totalDocDelta += len(finalRows) - len(bRows)
		oldRef := tl.resident.Ref
		if oldLineage != nil {
			oldRef = dl.volatile
		}
		if oldRef != (storeio.PageRef{}) {
			s.retired[retiredN] = oldRef
			retiredN++
		}

		needSplit := pos == splitLeafPos || len(finalRows) > storeio.CommonPrimaryLeafWideSlots
		leftBucketU, bOK := storeio.MakeTabletLocalIdentityBucket(tabletID, uint32(dl.localID))
		if !bOK {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		if !needSplit {
			ref, eErr := encodeOne(leftBucketU, finalRows, len(newLeaves))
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
				c.batchPrimaryLeaves[len(c.batchPrimaryLeaves)-1].basePage = sibBasePage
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
		rightLocalID, idOK := allocRightLocal()
		if !idOK {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		rightFloorBuf := takeExtraFence(len(finalRows[mid].Key))
		rightFloor, fErr := storeio.ShortestPrimaryFence(rightFloorBuf, finalRows[mid-1].Key, finalRows[mid].Key)
		if fErr != nil || bytes.Compare(dl.localFloor, rightFloor) >= 0 {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		if oldLineage != nil && oldIdx+1 < oldCount &&
			bytes.Compare(rightFloor, oldLineage.leaves[oldIdx+1].localFloor) >= 0 {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		rightBucketU, rOK := storeio.MakeTabletLocalIdentityBucket(tabletID, uint32(rightLocalID))
		if !rOK {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		leftRef, lErr := encodeOne(leftBucketU, finalRows[:mid], len(newLeaves))
		if lErr != nil {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		rightRef, rErr := encodeOne(rightBucketU, finalRows[mid:], len(newLeaves)+1)
		if rErr != nil {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		newLeaves = append(newLeaves, primaryTailSplitLeaf{
			localID: dl.localID, localFloor: dl.localFloor, zone: dl.zone, volatile: leftRef,
		})
		newLeaves = append(newLeaves, primaryTailSplitLeaf{
			localID: rightLocalID, localFloor: rightFloor, volatile: rightRef,
		})
		splits[splitsN] = pendingRouterSplit{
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
	routerWorstCase, rwOK := router.SplitLeafPartitionAllocationUpperBound(1+splitsN, int(addedFenceBytes))
	if !rwOK {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	// Multi-split waves allocate a bit per split call; multiply worst-case bound
	// conservatively by splitsN so actualRouterBytes always stays under budget.
	if splitsN > 1 {
		routerWorstCase = routerWorstCase * uint64(splitsN)
	}
	*lineage = primaryTailSplitLineage{
		source: source, tabletID: tabletID, leaves: newLeaves,
		routerWorstCaseBytes: routerWorstCase,
		peakRouterBytes:      routerWorstCase,
	}
	metadata, metaOK := primaryTailLineageMetadataCharge(lineage)
	if !metaOK {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	lineage.chargedBytes = metadata
	lineage.peakChargedBytes = metadata

	nextDocumentCount, docOK := fileLogicalDocumentCount(state.root.DocumentCount, totalDocDelta)
	if !docOK {
		return stagedPrimaryBatch{}, storeio.ErrInvalidWrite
	}
	extra, extraOK := c.primaryTailSplitAdmissionCharge(lineage, routerWorstCase)
	if !extraOK {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	stage := &s.stage
	*stage = primaryTailSplitStage{}
	stage.nextLineage = lineage
	stage.nextFileEnd = c.batchPrimaryFileEnd
	stage.nextLogicalID = c.batchPrimaryNextLogicalID
	stage.nextDocumentCount = nextDocumentCount
	stage.documentCountDelta = totalDocDelta
	stage.routerWorstCaseBytes = routerWorstCase
	stage.routerRetireBytes = uint64(router.ResidentBytes())
	stage.retireAtPublish = s.retired[:retiredN]
	stage.nextExtraFenceUsed = nextExtraFenceUsed
	stage.reservationBytes, extraOK = c.primaryTailBatchReservationBytes(extra)
	if !extraOK {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	if _, err := c.ensurePrimaryBatchCapacityWithPolicy(false, extra, false); err != nil {
		if errors.Is(err, ErrCheckpointGroupPressure) || errors.Is(err, storeio.ErrPageCachePinned) {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		return stagedPrimaryBatch{}, err
	}
	stage.routerRetiredNextBytes, extraOK = primaryTailAddCharge(
		c.primaryTailRetiredRouterBytes.Load(), stage.routerRetireBytes,
	)
	if !extraOK || !c.recordPrimaryTailAdmissionPeak(stage.reservationBytes) {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	nextRouter := router
	for i := range splitsN {
		sp := &splits[i]
		sel, selOK := nextRouter.ResolveBucketID(sp.oldBucket)
		if !selOK {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		var sErr error
		nextRouter, sErr = nextRouter.SplitLeaf(
			sel, sp.leftRef, sp.rightBucket, sp.rightFloor, sp.rightRef, generation,
		)
		if sErr != nil {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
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
	preparedExact, pressure, err := c.prepareLineageExactLocked(state, generation)
	if err != nil {
		return stagedPrimaryBatch{}, err
	}
	if pressure {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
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
	_ = prefixCount
	return stagedPrimaryBatch{
		state:         state,
		generation:    generation,
		preparedExact: preparedExact,
		tailSplit:     stage,
		live:          true,
	}, nil
}
