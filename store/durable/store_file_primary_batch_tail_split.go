package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

func (c *Table) encodePrimaryTailSplitLeaves(
	generation uint64,
	source filePrimaryPendingParent,
	tabletID uint32,
	oldTailRef storeio.PageRef,
	baseRows, prospective []storeio.CommonPrimaryLeafRecord,
	newFloors [][]byte,
	outputIDs []uint16,
	prefixLen int,
	newLeaves []primaryTailSplitLeaf,
	originalMutationAt, originalMutationEnd int,
) error {
	c.batchPrimaryLeafArena = c.batchPrimaryLeafArena[:0]
	c.batchPrimaryLeaves = slices.Grow(c.batchPrimaryLeaves[:0], len(newFloors))
	running := c.batchPrimaryOverflowFileEnd
	baseAt, finalAt := 0, 0
	for rank := range newFloors {
		baseEnd, finalEnd := len(baseRows), len(prospective)
		if rank+1 < len(newFloors) {
			baseEnd = primaryBatchTopologyLowerBound(baseRows, baseAt, newFloors[rank+1])
			finalEnd = primaryBatchTopologyLowerBound(prospective, finalAt, newFloors[rank+1])
		}
		if baseEnd < baseAt || finalEnd < finalAt || finalEnd == finalAt {
			return ErrCheckpointGroupPressure
		}
		bucketValue, bucketOK := storeio.MakeTabletLocalIdentityBucket(tabletID, uint32(outputIDs[rank]))
		if !bucketOK {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		rows := prospective[finalAt:finalEnd]
		ref, imageOffset, imageLength, encodeErr := c.encodeBatchLeafIntoArena(
			storeio.BucketID(bucketValue), generation, &running, rows, false,
		)
		if encodeErr != nil {
			if errors.Is(encodeErr, storeio.ErrCommonPrimaryLeafFull) || errors.Is(encodeErr, errIndexedTailRetry) {
				return ErrCheckpointGroupPressure
			}
			return encodeErr
		}
		newLeaves[prefixLen+rank].volatile = ref
		pendingIndex := 0
		if rank == 0 && len(c.primaryPendingParents) == 0 {
			pendingIndex = -1
		}
		pending := source
		if rank == 0 {
			pending.volatileRef = oldTailRef
		} else {
			pending.volatileRef = storeio.PageRef{}
		}
		c.batchPrimaryLeaves = append(c.batchPrimaryLeaves, primaryBatchLeaf{
			resident:         storeio.ResidentPrimaryRoute{Ref: ref, Bucket: storeio.BucketID(bucketValue)},
			firstKey:         rows[0].Key,
			pending:          pending,
			pendingIndex:     pendingIndex,
			tailLineageIndex: prefixLen + rank,
			nextLeaf:         ref,
			imageOffset:      imageOffset,
			imageLength:      imageLength,
			initialLen:       baseEnd - baseAt,
			finalLen:         finalEnd - finalAt,
			docDelta:         (finalEnd - finalAt) - (baseEnd - baseAt),
			applied:          finalEnd - finalAt,
			mutationAt:       originalMutationAt,
			mutationEnd:      originalMutationEnd,
		})
		baseAt, finalAt = baseEnd, finalEnd
	}
	if baseAt != len(baseRows) || finalAt != len(prospective) {
		return storeio.ErrInvalidWrite
	}
	c.batchPrimaryOverflowFileEnd = running
	c.batchPrimaryFileEnd = running
	for rank := range newFloors {
		newLeaves[prefixLen+rank].volatile = c.batchPrimaryLeaves[rank].nextLeaf
	}
	return nil
}

func (c *Table) finishPrimaryTailBatchSplitLocked(
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	selected storeio.ResidentPrimaryRoute,
	generation uint64,
	source filePrimaryPendingParent,
	tabletID uint32,
	oldTailRef storeio.PageRef,
	lineage *primaryTailSplitLineage,
	newLeaves []primaryTailSplitLeaf,
	outputIDs []uint16,
	replacementFences [][]byte,
	prefixLen int,
	originalDocDelta int,
	planningCharge, routerWorstCase uint64,
) (stagedPrimaryBatch, error) {
	*lineage = primaryTailSplitLineage{
		source: source, tabletID: tabletID, leaves: newLeaves,
		routerWorstCaseBytes: routerWorstCase,
		peakRouterBytes:      routerWorstCase,
	}
	metadata, ok := lineage.metadataCharge()
	if !ok {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	lineage.chargedBytes = metadata
	lineage.peakChargedBytes = metadata
	nextDocumentCount, ok := fileLogicalDocumentCount(state.root.DocumentCount, originalDocDelta)
	if !ok {
		return stagedPrimaryBatch{}, storeio.ErrInvalidWrite
	}
	var added [2]storeio.SegmentedTabletRouterLeaf
	addedRouterFences := slices.Grow(added[:0], len(outputIDs))[:len(outputIDs)]
	for rank := range outputIDs {
		addedRouterFences[rank] = storeio.SegmentedTabletRouterLeaf{
			LocalID: outputIDs[rank], Fence: replacementFences[rank],
			Ref:  c.batchPrimaryLeaves[rank].nextLeaf,
			Zone: newLeaves[prefixLen+rank].zone,
		}
	}
	stage := c.tailStage(oldTailRef)
	stage.nextLineage = lineage
	stage.nextFileEnd = c.batchPrimaryFileEnd
	stage.nextLogicalID = c.batchPrimaryNextLogicalID
	stage.nextDocumentCount = nextDocumentCount
	stage.documentCountDelta = originalDocDelta
	stage.routerWorstCaseBytes = routerWorstCase
	stage.routerRetireBytes = uint64(router.ResidentBytes())
	if _, err := c.chargeAndReserveTailStageLocked(
		lineage, stage, routerWorstCase, planningCharge, !c.primaryExactActive(),
	); err != nil {
		return stagedPrimaryBatch{}, err
	}
	c.batchPrimaryAdmitted = c.batchPrimaryAdmitted[:0]
	if err := c.admitPrimaryBatchOverflow(); err != nil {
		c.unadmitPrimaryBatchLeaves()
		return stagedPrimaryBatch{}, err
	}
	var err error
	if c.primaryExactActive() {
		stage.nextRouter, err = router.SplitLeaf(selected, addedRouterFences[0].Ref, c.batchPrimaryLeaves[1].resident.Bucket, addedRouterFences[1].Fence, addedRouterFences[1].Ref, generation)
	} else {
		stage.nextRouter, err = router.SplitLeafPartition(selected, addedRouterFences, generation)
	}
	if err != nil {
		c.unadmitPrimaryBatchLeaves()
		return stagedPrimaryBatch{}, err
	}
	actualRouterBytes := uint64(stage.nextRouter.ResidentBytes())
	if actualRouterBytes > routerWorstCase {
		c.unadmitPrimaryBatchLeaves()
		return stagedPrimaryBatch{}, fmt.Errorf(
			"%w: resident router allocation bound actual=%d reserved=%d",
			ErrCheckpointGroupPressure, actualRouterBytes, routerWorstCase,
		)
	}
	lineage.routerRetainedBytes = actualRouterBytes
	lineage.peakRouterBytes = max(lineage.peakRouterBytes, actualRouterBytes)
	for rank := range c.batchPrimaryLeaves {
		current, routeOK := stage.nextRouter.ResolveBucketID(c.batchPrimaryLeaves[rank].resident.Bucket)
		if !routeOK || current.Ref != c.batchPrimaryLeaves[rank].nextLeaf {
			c.unadmitPrimaryBatchLeaves()
			return stagedPrimaryBatch{}, storeio.ErrSegmentedTabletRouterCorrupt
		}
		c.batchPrimaryLeaves[rank].resident = current
	}
	if err := c.admitPrimaryBatchLeaves(); err != nil {
		c.unadmitPrimaryBatchLeaves()
		return stagedPrimaryBatch{}, err
	}
	return stagedPrimaryBatch{state: state, generation: generation, tailSplit: stage, live: true}, nil
}

type primaryTailSplitSource struct {
	source          filePrimaryPendingParent
	old             *primaryTailSplitLineage
	router          *storeio.ResidentPrimaryRouter
	selected        storeio.ResidentPrimaryRoute
	residentFloor   []byte
	allUsed         [storeio.TabletLocalIdentityLocalCount / 64]uint64
	tabletID        uint32
	prefixCount     int
	usedCount       int
	tailSourceLocal uint16
}

func (c *Table) resolvePrimaryTailSplitSource(
	leaf *primaryBatchLeaf,
) (primaryTailSplitSource, uint16, error) {
	tabletID, sourceLocalID, ok := storeio.SplitTabletLocalIdentityBucket(uint32(leaf.pending.leafRoute.Bucket))
	if !ok {
		return primaryTailSplitSource{}, 0, storeio.ErrSegmentedTabletRouterCorrupt
	}
	tailSourceLocal := uint16(sourceLocalID)
	old, router := c.primaryTailSplit, c.primaryRouter.Load()
	if router == nil {
		return primaryTailSplitSource{}, 0, ErrCheckpointGroupPressure
	}
	var source filePrimaryPendingParent
	prefixCount := 0
	if old != nil {
		if old.tabletID != tabletID || len(old.leaves) < 2 || leaf.tailLineageIndex != len(old.leaves)-1 {
			return primaryTailSplitSource{}, 0, ErrCheckpointGroupPressure
		}
		source, prefixCount, tailSourceLocal = old.source, len(old.leaves)-1, old.leaves[len(old.leaves)-1].localID
	} else {
		source = leaf.pending
	}
	source.volatileRef = storeio.PageRef{}
	source.resident = storeio.ResidentPrimaryRoute{
		Ref: source.resident.Ref, Bucket: source.resident.Bucket, Hash: source.resident.Hash,
	}
	lineageTablet, originalLocal, valid := storeio.SplitTabletLocalIdentityBucket(uint32(source.leafRoute.Bucket))
	if !valid || lineageTablet != tabletID || uint16(originalLocal) != uint16(sourceLocalID) {
		return primaryTailSplitSource{}, 0, ErrCheckpointGroupPressure
	}
	return primaryTailSplitSource{
		source: source, old: old, router: router, tabletID: tabletID,
		prefixCount: prefixCount, tailSourceLocal: tailSourceLocal,
	}, uint16(sourceLocalID), nil
}

func (c *Table) validatePrimaryTailSplitPathLocked(
	path *filePrimaryMutationPath,
	leaf *primaryBatchLeaf,
	src *primaryTailSplitSource,
	sourceLocalID uint16,
) error {
	source, old, router, tabletID := src.source, src.old, src.router, src.tabletID
	if path.directLeaf || path.leafRoute.Ref != source.leafRoute.Ref ||
		path.leafRoute.Bucket != source.leafRoute.Bucket || path.tablet.TabletID() != tabletID {
		return ErrCheckpointGroupPressure
	}
	anchorCount, anchorPages := path.anchor.Count(), path.tablet.AnchorCount()
	if anchorCount <= 0 || anchorPages <= 0 {
		return ErrCheckpointGroupPressure
	}
	lastAnchor, lastAnchorOK := path.tablet.AnchorAt(anchorPages - 1)
	lastPhysicalLeaf, lastPhysicalLeafOK := path.anchor.RouteAt(anchorCount-1, 0)
	physicalTablet, physicalLocal, physicalIdentityOK := storeio.SplitTabletLocalIdentityBucket(uint32(lastPhysicalLeaf.Bucket))
	if !lastAnchorOK || lastAnchor != source.anchorRoute || path.anchorRoute != lastAnchor ||
		!lastPhysicalLeafOK || !physicalIdentityOK ||
		physicalTablet != tabletID || uint16(physicalLocal) != sourceLocalID ||
		lastPhysicalLeaf.Ref != source.leafRoute.Ref || lastPhysicalLeaf.Bucket != source.leafRoute.Bucket ||
		lastPhysicalLeaf.PageID != source.leafRoute.PageID || lastPhysicalLeaf.Zone != source.leafRoute.Zone {
		return ErrCheckpointGroupPressure
	}
	if old == nil {
		if leaf.pending.resident.Bucket != source.leafRoute.Bucket {
			return ErrCheckpointGroupPressure
		}
	} else {
		if len(old.leaves) == 0 || old.leaves[0].localID != sourceLocalID || old.source.leafRoute.Ref != source.leafRoute.Ref {
			return ErrCheckpointGroupPressure
		}
		for index := range old.leaves {
			bucket, bucketOK := storeio.MakeTabletLocalIdentityBucket(old.tabletID, uint32(old.leaves[index].localID))
			route, routeOK := router.ResolveBucketID(storeio.BucketID(bucket))
			if !bucketOK || !routeOK || route.Ref != old.leaves[index].volatile {
				return ErrCheckpointGroupPressure
			}
		}
	}
	selected, residentFloor, selectedOK := router.ResolveBucketFloor(leaf.resident.Bucket)
	lastRoute, lastOK := router.RouteAtRank(router.Len() - 1)
	if !selectedOK || selected.Ref != leaf.resident.Ref || selected.Bucket != leaf.resident.Bucket ||
		!lastOK || lastRoute.Bucket != selected.Bucket || lastRoute.Ref != selected.Ref {
		return ErrCheckpointGroupPressure
	}
	allUsed, usedCount, usedOK := copyTabletLocalIDUsage(router, tabletID)
	if !usedOK || usedCount == 0 || allUsed[src.tailSourceLocal>>6]&(uint64(1)<<uint(src.tailSourceLocal&63)) == 0 {
		return ErrCheckpointGroupPressure
	}
	src.selected, src.residentFloor, src.allUsed, src.usedCount = selected, residentFloor, allUsed, usedCount
	return nil
}

type primaryTailSplitPlan struct {
	lineage           *primaryTailSplitLineage
	newLeaves         []primaryTailSplitLeaf
	newFloors         [][]byte
	outputIDs         []uint16
	replacementFences [][]byte
	prefixLen         int
	planningCharge    uint64
	routerWorstCase   uint64
}

func (c *Table) planPrimaryTailSplitCutsLocked(
	anchorCount int,
	src *primaryTailSplitSource,
	baseRows, prospective []storeio.CommonPrimaryLeafRecord,
	singleCut *[1][]byte,
) (cuts, unionKeys [][]byte, planningCharge uint64, err error) {
	maxFinalLeaves := 1 + storeio.SegmentedTabletRouterRowsPerPage - anchorCount
	if maxFinalLeaves < src.prefixCount+2 {
		return nil, nil, 0, ErrCheckpointGroupPressure
	}
	oldLeafCount := 0
	if src.old != nil {
		oldLeafCount = len(src.old.leaves)
	}
	planningCharge, chargeOK := primaryTailSplitPlanningScratchCharge(len(baseRows), len(prospective), oldLeafCount, maxFinalLeaves)
	if !chargeOK {
		return nil, nil, 0, ErrCheckpointGroupPressure
	}
	preflight := c.primaryTailCurrentChargeBytes.Load()
	if src.old == nil {
		preflight, chargeOK = primaryTailAddCharge(preflight, uint64(src.router.ResidentBytes()))
		if !chargeOK {
			return nil, nil, 0, ErrCheckpointGroupPressure
		}
	}
	preflight, chargeOK = primaryTailAddCharge(preflight, planningCharge)
	if !chargeOK || c.cache == nil || c.cache.DirtyCapacityAvailable() < preflight {
		return nil, nil, 0, ErrCheckpointGroupPressure
	}
	preplannerPeak, peakOK := primaryTailAddCharge(c.cache.DirtyReservedBytes(), preflight)
	if !peakOK {
		return nil, nil, 0, ErrCheckpointGroupPressure
	}
	c.recordPrimaryTailSplitPeak(preplannerPeak)
	if c.primaryExactActive() {
		singleCut[0] = prospective[len(baseRows)].Key
		cuts = singleCut[:]
	} else if cuts, unionKeys, err = c.planPrimaryBatchTopologyCuts(baseRows, prospective, false); err != nil {
		return nil, nil, 0, ErrCheckpointGroupPressure
	}
	newFloorCount := len(cuts) + 1
	if len(cuts) == 0 || src.prefixCount+newFloorCount > maxFinalLeaves ||
		src.usedCount-1+newFloorCount > storeio.TabletLocalIdentityLocalCount {
		return nil, nil, 0, ErrCheckpointGroupPressure
	}
	return cuts, unionKeys, planningCharge, nil
}

func (c *Table) planPrimaryTailSplitLayoutLocked(
	path *filePrimaryMutationPath,
	src *primaryTailSplitSource,
	baseRows, prospective []storeio.CommonPrimaryLeafRecord,
) (primaryTailSplitPlan, error) {
	anchorCount := path.anchor.Count()
	var singleCut [1][]byte
	cuts, unionKeys, planningCharge, err := c.planPrimaryTailSplitCutsLocked(anchorCount, src, baseRows, prospective, &singleCut)
	if err != nil {
		return primaryTailSplitPlan{}, err
	}
	newFloorCount := len(cuts) + 1

	var prefix []primaryTailSplitLeaf
	if src.old != nil {
		prefix = src.old.leaves[:len(src.old.leaves)-1]
	}
	var lineage *primaryTailSplitLineage
	var space tailFenceSpace
	if c.primaryExactActive() {
		lineage, space = c.nextIndexedTail(), c.indexedTailScratch.unusedFences(src.old)
	} else {
		lineage = new(primaryTailSplitLineage)
	}
	var floors [2][]byte
	newFloors := slices.Grow(floors[:0], newFloorCount)[:newFloorCount]
	if src.old == nil {
		floor, floorOK := path.anchor.AppendFenceAt(space.take(storeio.CommonPrimaryLeafMaxKeyBytes)[:0], anchorCount-1)
		if !floorOK || len(floor) > storeio.CommonPrimaryLeafMaxKeyBytes {
			return primaryTailSplitPlan{}, ErrCheckpointGroupPressure
		}
		newFloors[0] = floor
	} else {
		newFloors[0] = src.old.leaves[len(src.old.leaves)-1].localFloor
	}
	for at, cut := range cuts {
		var prevKey []byte
		if c.primaryExactActive() {
			prevKey = baseRows[len(baseRows)-1].Key
		} else {
			position, found := slices.BinarySearchFunc(unionKeys, cut, bytes.Compare)
			if !found || position <= 0 {
				return primaryTailSplitPlan{}, storeio.ErrInvalidWrite
			}
			prevKey = unionKeys[position-1]
		}
		floor, floorErr := storeio.ShortestPrimaryFence(space.take(len(cut)), prevKey, cut)
		if floorErr != nil {
			return primaryTailSplitPlan{}, floorErr
		}
		newFloors[at+1] = floor
	}

	var ids [2]uint16
	outputIDs := slices.Grow(ids[:0], newFloorCount)[:newFloorCount]
	outputIDs[0] = src.tailSourceLocal
	for i := 1; i < len(outputIDs); i++ {
		id, idOK := allocNextTabletLocal(&src.allUsed)
		if !idOK {
			return primaryTailSplitPlan{}, ErrCheckpointGroupPressure
		}
		outputIDs[i] = id
	}
	newLeaves := append(slices.Grow(lineage.leaves[:0], len(prefix)+len(newFloors)), prefix...)
	for rank := range newFloors {
		leafZone := storeio.BucketZone{}
		if rank == 0 {
			leafZone = src.source.leafRoute.Zone
		}
		newLeaves = append(newLeaves, primaryTailSplitLeaf{
			localID: outputIDs[rank], localFloor: newFloors[rank], zone: leafZone,
		})
	}
	for index := 1; index < len(newLeaves); index++ {
		if bytes.Compare(newLeaves[index-1].localFloor, newLeaves[index].localFloor) >= 0 {
			return primaryTailSplitPlan{}, ErrCheckpointGroupPressure
		}
	}
	var right [indexedTailLimit][]byte
	rightFences := slices.Grow(right[:0], len(newLeaves)-1)[:len(newLeaves)-1]
	for index := 1; index < len(newLeaves); index++ {
		rightFences[index-1] = newLeaves[index].localFloor
	}
	partition, err := path.tablet.PlanLeafPartition(&path.anchor, src.source.leafRoute, rightFences)
	if err != nil {
		return primaryTailSplitPlan{}, err
	}
	if partition.RequiresTabletRebuild() || int(partition.ReplacementCount()) != len(newLeaves) {
		return primaryTailSplitPlan{}, ErrCheckpointGroupPressure
	}
	if _, ok := c.primaryTailFoldResourceCharge(len(newLeaves)); !ok {
		return primaryTailSplitPlan{}, ErrCheckpointGroupPressure
	}
	var repl [2][]byte
	replacementFences := slices.Grow(repl[:0], newFloorCount)[:newFloorCount]
	replacementFences[0] = src.residentFloor
	var addedFenceBytes uint64
	for rank := 1; rank < len(newFloors); rank++ {
		replacementFences[rank] = newFloors[rank]
		var ok bool
		addedFenceBytes, ok = primaryTailAddCharge(addedFenceBytes, uint64(cap(newFloors[rank])))
		if !ok || addedFenceBytes > math.MaxInt {
			return primaryTailSplitPlan{}, ErrCheckpointGroupPressure
		}
	}
	routerWorstCase, ok := src.router.SplitLeafPartitionAllocationUpperBound(len(newFloors), int(addedFenceBytes))
	if !ok {
		return primaryTailSplitPlan{}, ErrCheckpointGroupPressure
	}
	return primaryTailSplitPlan{
		lineage: lineage, newLeaves: newLeaves, newFloors: newFloors,
		outputIDs: outputIDs, replacementFences: replacementFences,
		prefixLen: len(prefix), planningCharge: planningCharge, routerWorstCase: routerWorstCase,
	}, nil
}

func (c *Table) preparePrimaryTailBatchSplitLocked(
	state *fileStoreState, generation uint64,
) (stagedPrimaryBatch, error) {
	if !c.primaryTailBatchCandidate(state, !c.primaryExactActive()) ||
		len(c.batchPrimaryLeaves) != 1 || generation != state.root.Generation+1 {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	leaf := &c.batchPrimaryLeaves[0]
	var baseRows []storeio.CommonPrimaryLeafRecord
	var err error
	if c.primaryExactActive() {
		if !leaf.tailAppendOnly || leaf.initialLen == 0 ||
			leaf.initialLen > storeio.CommonPrimaryLeafWideSlots ||
			leaf.initialLen >= len(c.structuralRows) ||
			len(c.structuralRows)-leaf.initialLen > storeio.CommonPrimaryLeafWideSlots {
			return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
		}
		baseRows = c.structuralRows[:leaf.initialLen]
	} else {
		var rowLease storeio.PageLease
		baseRows, rowLease, err = c.primaryTailBatchBaseRows(state, leaf)
		if err != nil {
			return stagedPrimaryBatch{}, err
		}
		defer rowLease.Release()
	}
	if err := c.validatePrimaryTailAppendOnly(leaf, baseRows); err != nil {
		return stagedPrimaryBatch{}, err
	}
	if leaf.columnMerged {
		if c.structuralRows, _, err = c.mergePrimaryBatchLeafRows(baseRows, leaf, c.structuralRows[:0]); err != nil {
			return stagedPrimaryBatch{}, err
		}
	}
	if len(c.structuralRows) == 0 {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	prospective := c.structuralRows

	src, sourceLocalID, err := c.resolvePrimaryTailSplitSource(leaf)
	if err != nil {
		return stagedPrimaryBatch{}, err
	}
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(&path, state, leaf.firstKey, src.source.resident); err != nil {
		return stagedPrimaryBatch{}, err
	}
	defer path.Release()

	if err := c.validatePrimaryTailSplitPathLocked(&path, leaf, &src, sourceLocalID); err != nil {
		return stagedPrimaryBatch{}, err
	}
	plan, err := c.planPrimaryTailSplitLayoutLocked(&path, &src, baseRows, prospective)
	if err != nil {
		return stagedPrimaryBatch{}, err
	}
	var oldTailRef storeio.PageRef
	if src.old != nil {
		oldTailRef = src.old.leaves[len(src.old.leaves)-1].volatile
	} else if leaf.pending.volatileRef != (storeio.PageRef{}) {
		oldTailRef = leaf.pending.volatileRef
	}
	originalDocDelta := leaf.docDelta
	if err := c.encodePrimaryTailSplitLeaves(
		generation, src.source, src.tabletID, oldTailRef, baseRows, prospective,
		plan.newFloors, plan.outputIDs, plan.prefixLen, plan.newLeaves, leaf.mutationAt, leaf.mutationEnd,
	); err != nil {
		return stagedPrimaryBatch{}, err
	}
	return c.finishPrimaryTailBatchSplitLocked(
		state, src.router, src.selected, generation, src.source, src.tabletID, oldTailRef,
		plan.lineage, plan.newLeaves, plan.outputIDs, plan.replacementFences, plan.prefixLen,
		originalDocDelta, plan.planningCharge, plan.routerWorstCase,
	)
}
