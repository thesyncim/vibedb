package durable

import (
	"bytes"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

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

type lineageSplitCtx struct {
	state                                                                       *fileStoreState
	oldLineage                                                                  *primaryTailSplitLineage
	s                                                                           *indexedTailScratch
	origLeaves                                                                  []primaryBatchLeaf
	newLeaves                                                                   []primaryTailSplitLeaf
	source                                                                      filePrimaryPendingParent
	running, addedFenceBytes, freshMask, generation                             uint64
	oldCount, splitLeafPos, anchorCount, usedCount, splitsN, nextExtraFenceUsed int
	retiredN, updatedN, totalDocDelta                                           int
	tabletID                                                                    uint32
	sourceLocal                                                                 uint16
	absorbOverlay                                                               bool
	allUsed                                                                     [storeio.TabletLocalIdentityLocalCount / 64]uint64
	touchedByOldIdx                                                             [indexedTailLimit]int
	splits                                                                      [indexedTailLimit]pendingLineageRouterSplit
}

func (sc *lineageSplitCtx) takeExtraFence(n int) []byte {
	if sc.nextExtraFenceUsed+n <= len(sc.s.extraFences) {
		b := sc.s.extraFences[sc.nextExtraFenceUsed : sc.nextExtraFenceUsed+n : sc.nextExtraFenceUsed+n]
		sc.nextExtraFenceUsed += n
		return b
	}
	return make([]byte, n)
}

func (c *Table) appendLineageSplitLeaf(
	sc *lineageSplitCtx,
	bucketU uint32,
	rows []storeio.CommonPrimaryLeafRecord,
	tailIdx int,
	preserveSlots bool,
) (storeio.PageRef, error) {
	if len(rows) == 0 {
		return storeio.PageRef{}, errIndexedTailRetry
	}
	ref, off, length, eErr := c.encodeBatchLeafIntoArena(storeio.BucketID(bucketU), sc.generation, &sc.running, rows, preserveSlots)
	if eErr != nil {
		return storeio.PageRef{}, eErr
	}
	c.batchPrimaryLeaves = append(c.batchPrimaryLeaves, primaryBatchLeaf{
		resident:         storeio.ResidentPrimaryRoute{Ref: ref, Bucket: storeio.BucketID(bucketU)},
		firstKey:         rows[0].Key,
		pending:          sc.source,
		pendingIndex:     0,
		tailLineageIndex: tailIdx,
		nextLeaf:         ref,
		imageOffset:      off,
		imageLength:      length,
		finalLen:         len(rows),
	})
	return ref, nil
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
	if (oldLineage != nil && len(oldLineage.leaves) >= indexedTailLimit) ||
		len(c.batchPrimaryLeaves) == 0 || len(c.batchPrimaryLeaves) > indexedTailLimit {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	router := c.primaryRouter.Load()
	if router == nil || router.Generation() != state.root.Generation {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	if generation == 0 || generation >= uint64(1)<<48 {
		return stagedPrimaryBatch{}, storeio.ErrGenerationOrder
	}

	var sc lineageSplitCtx
	if err := c.initLineageSplitCtx(&sc, state, oldLineage, router, splitKey, generation, s); err != nil {
		return stagedPrimaryBatch{}, err
	}
	var path filePrimaryMutationPath
	splitLeaf := &sc.origLeaves[sc.splitLeafPos]
	if err := c.acquirePrimaryRoutingPath(&path, state, splitLeaf.firstKey, sc.source.resident); err != nil {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	defer path.Release()
	if err := validateLineageSplitPath(&sc, router, &path); err != nil {
		return stagedPrimaryBatch{}, err
	}

	lineage := c.nextIndexedTail()
	sc.newLeaves = lineage.leaves[:0]
	c.batchPrimaryLeafArena = c.batchPrimaryLeafArena[:0]
	sc.running = c.batchPrimaryOverflowFileEnd
	c.batchPrimaryLeaves = c.batchPrimaryLeaves[:0]
	for oldIdx := range sc.oldCount {
		if err := c.processLineageSplitLeafLocked(&sc, &path, oldIdx); err != nil {
			return stagedPrimaryBatch{}, err
		}
	}
	if sc.splitsN == 0 || len(sc.newLeaves) > indexedTailLimit {
		return stagedPrimaryBatch{}, errIndexedTailRetry
	}
	c.batchPrimaryFileEnd = sc.running

	return c.finishMultiLeafLineageSplitLocked(
		state, router, &path, sc.source, sc.tabletID, lineage, sc.newLeaves,
		sc.splits[:sc.splitsN], sc.addedFenceBytes, sc.totalDocDelta,
		s, sc.retiredN, sc.updatedN, sc.nextExtraFenceUsed, sc.freshMask, generation,
	)
}

func (c *Table) initLineageSplitCtx(
	sc *lineageSplitCtx, state *fileStoreState, oldLineage *primaryTailSplitLineage,
	router *storeio.ResidentPrimaryRouter, splitKey []byte, generation uint64, s *indexedTailScratch,
) error {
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
		return errIndexedTailRetry
	}
	source, tabletID, sourceLocal, absorbOverlay, err := c.resolveLineageSplitSource(state, oldLineage, &origLeaves[splitLeafPos], s)
	if err != nil {
		return err
	}
	*sc = lineageSplitCtx{
		state: state, oldLineage: oldLineage, s: s, origLeaves: origLeaves,
		source: source, tabletID: tabletID, sourceLocal: sourceLocal, absorbOverlay: absorbOverlay,
		splitLeafPos: splitLeafPos, oldCount: 1, nextExtraFenceUsed: s.extraFenceUsed, generation: generation,
	}
	if oldLineage != nil {
		sc.oldCount = len(oldLineage.leaves)
	}
	for i := range sc.touchedByOldIdx {
		sc.touchedByOldIdx[i] = -1
	}
	for i := range origLeaves {
		li := 0
		if oldLineage != nil {
			li = origLeaves[i].tailLineageIndex
		}
		if li >= 0 && li < len(sc.touchedByOldIdx) {
			sc.touchedByOldIdx[li] = i
		}
	}
	return nil
}

func validateLineageSplitPath(
	sc *lineageSplitCtx,
	router *storeio.ResidentPrimaryRouter,
	path *filePrimaryMutationPath,
) error {
	if path.directLeaf || path.leafRoute.Ref != sc.source.leafRoute.Ref ||
		path.leafRoute.Bucket != sc.source.leafRoute.Bucket ||
		path.tablet.TabletID() != sc.tabletID {
		return errIndexedTailRetry
	}
	anchorCount := path.anchor.Count()
	if anchorCount <= 0 || anchorCount >= storeio.SegmentedTabletRouterRowsPerPage {
		return errIndexedTailRetry
	}
	allUsed, usedCount, usedOK := copyTabletLocalIDUsage(router, sc.tabletID)
	if !usedOK || usedCount >= storeio.TabletLocalIdentityLocalCount {
		return errIndexedTailRetry
	}
	sc.anchorCount = anchorCount
	sc.allUsed = allUsed
	sc.usedCount = usedCount
	return nil
}

func (c *Table) resolveLineageSplitLeafEntry(
	sc *lineageSplitCtx, path *filePrimaryMutationPath, oldIdx int,
) (primaryTailSplitLeaf, error) {
	if sc.oldLineage != nil {
		return sc.oldLineage.leaves[oldIdx], nil
	}
	sourceRank := -1
	for r := range sc.anchorCount {
		if rt, rOK := path.anchor.RouteAt(r, 0); rOK && rt.Bucket == sc.source.leafRoute.Bucket {
			sourceRank = r
			break
		}
	}
	if sourceRank < 0 {
		return primaryTailSplitLeaf{}, errIndexedTailRetry
	}
	fBuf := sc.takeExtraFence(storeio.CommonPrimaryLeafMaxKeyBytes)
	floor, floorOK := path.anchor.AppendFenceAt(fBuf[:0], sourceRank)
	if !floorOK {
		return primaryTailSplitLeaf{}, errIndexedTailRetry
	}
	return primaryTailSplitLeaf{localID: sc.sourceLocal, localFloor: floor, zone: sc.source.leafRoute.Zone}, nil
}

func (c *Table) processLineageSplitLeafLocked(
	sc *lineageSplitCtx, path *filePrimaryMutationPath, oldIdx int,
) error {
	dl, err := c.resolveLineageSplitLeafEntry(sc, path, oldIdx)
	if err != nil {
		return err
	}
	pos := sc.touchedByOldIdx[oldIdx]
	if pos < 0 {
		sc.newLeaves = append(sc.newLeaves, dl)
		return nil
	}
	tl := &sc.origLeaves[pos]
	acquireRef := tl.resident.Ref
	if sc.oldLineage != nil {
		acquireRef = dl.volatile
	}
	leafLease, err := c.cache.Acquire(acquireRef)
	if err != nil {
		return errIndexedTailRetry
	}
	if storeio.PrimaryLeafClassPayload(leafLease.Payload()) != storeio.CommonPrimaryLeafCompact {
		leafLease.Release()
		return errIndexedTailRetry
	}
	st, sOK := storeio.AdmittedCachedCompactPrimaryStripe(
		leafLease.Header(), leafLease.Payload(), c.storeID, tl.resident.Bucket,
	)
	if !sOK || st.HasOverflowRows() {
		leafLease.Release()
		return errIndexedTailRetry
	}
	var leftBasePage []byte
	if !(sc.absorbOverlay && sc.oldLineage == nil) {
		sc.s.sibBase[oldIdx] = append(sc.s.sibBase[oldIdx][:0], leafLease.Page()...)
		leftBasePage = sc.s.sibBase[oldIdx]
	}
	bRows, rErr := st.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
	leafLease.Release()
	if rErr != nil {
		return errIndexedTailRetry
	}
	if sc.absorbOverlay && sc.oldLineage == nil {
		bRows = slices.Grow(bRows, storeio.CommonPrimaryLeafWideSlots)
		bRows, err = c.overlay().applyBucket(bRows, tl.resident.Bucket, sc.state.root.Generation)
		if err != nil && !errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
			return errIndexedTailRetry
		}
	}
	finalRows, _, mErr := c.mergePrimaryBatchLeafRows(bRows, tl, c.structuralRows[:0])
	if mErr != nil || len(finalRows) == 0 {
		return errIndexedTailRetry
	}
	c.structuralRows = finalRows
	sc.totalDocDelta += len(finalRows) - len(bRows)
	if acquireRef != (storeio.PageRef{}) {
		sc.s.retired[sc.retiredN] = acquireRef
		sc.retiredN++
	}

	leftBucketU, bOK := storeio.MakeTabletLocalIdentityBucket(sc.tabletID, uint32(dl.localID))
	if !bOK {
		return errIndexedTailRetry
	}
	needSplit := pos == sc.splitLeafPos || len(finalRows) > storeio.CommonPrimaryLeafWideSlots
	if !needSplit {
		preserveSlots := len(leftBasePage) != 0 && len(finalRows) <= storeio.CommonPrimaryLeafWideSlots
		if preserveSlots {
			assignStableLineageSlots(bRows, finalRows)
		}
		ref, eErr := c.appendLineageSplitLeaf(sc, leftBucketU, finalRows, len(sc.newLeaves), preserveSlots)
		if eErr != nil {
			if !errors.Is(eErr, storeio.ErrCommonPrimaryLeafFull) {
				return errIndexedTailRetry
			}
		} else {
			sc.newLeaves = append(sc.newLeaves, primaryTailSplitLeaf{
				localID: dl.localID, localFloor: dl.localFloor, zone: dl.zone, volatile: ref,
			})
			sc.s.updated[sc.updatedN] = primaryTailUpdatedLeaf{route: tl.resident, ref: ref}
			c.batchPrimaryLeaves[len(c.batchPrimaryLeaves)-1].basePage = leftBasePage
			sc.updatedN++
			return nil
		}
	}
	return c.emitLineageSplitPairLocked(sc, oldIdx, dl, leftBucketU, leftBasePage, bRows, finalRows)
}

func (c *Table) emitLineageSplitPairLocked(
	sc *lineageSplitCtx,
	oldIdx int,
	dl primaryTailSplitLeaf,
	leftBucketU uint32,
	leftBasePage []byte,
	bRows, finalRows []storeio.CommonPrimaryLeafRecord,
) error {
	if len(finalRows) < 2 || len(sc.newLeaves)+2 > indexedTailLimit || sc.usedCount >= storeio.TabletLocalIdentityLocalCount {
		return errIndexedTailRetry
	}
	mid := len(finalRows) / 2
	if len(finalRows)-mid > storeio.CommonPrimaryLeafWideSlots {
		mid = len(finalRows) - storeio.CommonPrimaryLeafWideSlots
	}
	if mid <= 0 || mid >= len(finalRows) || mid > storeio.CommonPrimaryLeafWideSlots {
		return errIndexedTailRetry
	}
	rightLocalID, idOK := allocNextTabletLocal(&sc.allUsed)
	if !idOK {
		return errIndexedTailRetry
	}
	sc.usedCount++
	rightFloor, fErr := storeio.ShortestPrimaryFence(sc.takeExtraFence(len(finalRows[mid].Key)), finalRows[mid-1].Key, finalRows[mid].Key)
	if fErr != nil || bytes.Compare(dl.localFloor, rightFloor) >= 0 {
		return errIndexedTailRetry
	}
	if sc.oldLineage != nil && oldIdx+1 < sc.oldCount && bytes.Compare(rightFloor, sc.oldLineage.leaves[oldIdx+1].localFloor) >= 0 {
		return errIndexedTailRetry
	}
	rightBucketU, rOK := storeio.MakeTabletLocalIdentityBucket(sc.tabletID, uint32(rightLocalID))
	if !rOK {
		return errIndexedTailRetry
	}
	leftLeafPos := len(c.batchPrimaryLeaves)
	preserveLeft := len(leftBasePage) != 0 && mid <= storeio.CommonPrimaryLeafWideSlots
	if preserveLeft {
		assignStableLineageSlots(bRows, finalRows[:mid])
	}
	leftRef, lErr := c.appendLineageSplitLeaf(sc, leftBucketU, finalRows[:mid], len(sc.newLeaves), preserveLeft)
	if lErr != nil {
		return errIndexedTailRetry
	}
	rightLeafPos := len(c.batchPrimaryLeaves)
	rightRef, rErr := c.appendLineageSplitLeaf(sc, rightBucketU, finalRows[mid:], len(sc.newLeaves)+1, false)
	if rErr != nil {
		return errIndexedTailRetry
	}
	c.batchPrimaryLeaves[leftLeafPos].basePage = leftBasePage
	sc.freshMask |= uint64(1) << uint(rightLeafPos)
	sc.newLeaves = append(sc.newLeaves,
		primaryTailSplitLeaf{localID: dl.localID, localFloor: dl.localFloor, zone: dl.zone, volatile: leftRef},
		primaryTailSplitLeaf{localID: rightLocalID, localFloor: rightFloor, volatile: rightRef},
	)
	sc.splits[sc.splitsN] = pendingLineageRouterSplit{
		oldBucket: storeio.BucketID(leftBucketU), leftRef: leftRef,
		rightBucket: storeio.BucketID(rightBucketU), rightFloor: rightFloor, rightRef: rightRef,
	}
	sc.splitsN++
	sc.addedFenceBytes += uint64(cap(rightFloor))
	return nil
}

func (c *Table) finishMultiLeafLineageSplitLocked(
	state *fileStoreState, router *storeio.ResidentPrimaryRouter, path *filePrimaryMutationPath,
	source filePrimaryPendingParent, tabletID uint32, lineage *primaryTailSplitLineage,
	newLeaves []primaryTailSplitLeaf, splits []pendingLineageRouterSplit, addedFenceBytes uint64,
	totalDocDelta int, s *indexedTailScratch, retiredN, updatedN, nextExtraFenceUsed int,
	freshMask, generation uint64,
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
