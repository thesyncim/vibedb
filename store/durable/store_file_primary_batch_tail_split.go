package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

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
		// The builder merged columns and left no rows.
		if c.structuralRows, _, err = c.mergePrimaryBatchLeafRows(
			baseRows, leaf, c.structuralRows[:0],
		); err != nil {
			return stagedPrimaryBatch{}, err
		}
	}
	if len(c.structuralRows) == 0 {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	prospective := c.structuralRows

	var source filePrimaryPendingParent
	var prefix []primaryTailSplitLeaf
	prefixCount := 0
	tabletID, sourceLocalID, ok := storeio.SplitTabletLocalIdentityBucket(
		uint32(leaf.pending.leafRoute.Bucket),
	)
	if !ok {
		return stagedPrimaryBatch{}, storeio.ErrSegmentedTabletRouterCorrupt
	}
	tailSourceLocal := uint16(sourceLocalID)
	if c.primaryTailSplit != nil {
		old := c.primaryTailSplit
		if old.tabletID != tabletID || len(old.leaves) < 2 ||
			leaf.tailLineageIndex != len(old.leaves)-1 {
			return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
		}
		source = old.source
		prefixCount = len(old.leaves) - 1
		tailSourceLocal = old.leaves[len(old.leaves)-1].localID
	} else {
		source = leaf.pending
	}
	source.volatileRef = storeio.PageRef{}
	source.resident = storeio.ResidentPrimaryRoute{
		Ref: source.resident.Ref, Bucket: source.resident.Bucket,
		Hash: source.resident.Hash,
	}
	lineageTablet, originalLocal, valid := storeio.SplitTabletLocalIdentityBucket(
		uint32(source.leafRoute.Bucket),
	)
	if !valid || lineageTablet != tabletID || uint16(originalLocal) !=
		uint16(sourceLocalID) {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}

	// Root the physical metadata path at the original sealed source while rows
	// are read from the current trailing volatile descendant. Its whole unsplit
	// range still belongs to this physical leaf until the final fold.
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(
		&path, state, leaf.firstKey, source.resident,
	); err != nil {
		return stagedPrimaryBatch{}, err
	}
	defer path.Release()
	if path.directLeaf ||
		path.leafRoute.Ref != source.leafRoute.Ref ||
		path.leafRoute.Bucket != source.leafRoute.Bucket ||
		path.tablet.TabletID() != tabletID {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	anchorCount := path.anchor.Count()
	anchorPages := path.tablet.AnchorCount()
	if anchorCount <= 0 || anchorPages <= 0 {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	lastAnchor, lastAnchorOK := path.tablet.AnchorAt(anchorPages - 1)
	if !lastAnchorOK || lastAnchor != source.anchorRoute ||
		path.anchorRoute != lastAnchor {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	lastPhysicalLeaf, lastPhysicalLeafOK := path.anchor.RouteAt(anchorCount-1, 0)
	physicalTablet, physicalLocal, physicalIdentityOK :=
		storeio.SplitTabletLocalIdentityBucket(uint32(lastPhysicalLeaf.Bucket))
	if !lastPhysicalLeafOK || !physicalIdentityOK ||
		physicalTablet != tabletID || uint16(physicalLocal) != uint16(sourceLocalID) ||
		lastPhysicalLeaf.Ref != source.leafRoute.Ref ||
		lastPhysicalLeaf.Bucket != source.leafRoute.Bucket ||
		lastPhysicalLeaf.PageID != source.leafRoute.PageID ||
		lastPhysicalLeaf.Zone != source.leafRoute.Zone {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	if c.primaryTailSplit == nil {
		if leaf.pending.resident.Bucket != source.leafRoute.Bucket {
			return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
		}
	} else {
		old := c.primaryTailSplit
		if len(old.leaves) == 0 || old.leaves[0].localID != uint16(sourceLocalID) ||
			old.source.leafRoute.Ref != source.leafRoute.Ref {
			return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
		}
		currentRouter := c.primaryRouter.Load()
		if currentRouter == nil {
			return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
		}
		for index := range old.leaves {
			bucket, bucketOK := storeio.MakeTabletLocalIdentityBucket(
				old.tabletID, uint32(old.leaves[index].localID),
			)
			route, routeOK := currentRouter.ResolveBucketID(
				storeio.BucketID(bucket),
			)
			if !bucketOK || !routeOK || route.Ref != old.leaves[index].volatile {
				return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
			}
		}
	}

	router := c.primaryRouter.Load()
	if router == nil {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	selected, residentFloor, selectedOK := router.ResolveBucketFloor(
		leaf.resident.Bucket,
	)
	lastRoute, lastOK := router.RouteAtRank(router.Len() - 1)
	if !selectedOK || selected.Ref != leaf.resident.Ref ||
		selected.Bucket != leaf.resident.Bucket ||
		!lastOK || lastRoute.Bucket != selected.Bucket ||
		lastRoute.Ref != selected.Ref {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	var allUsed [storeio.TabletLocalIdentityLocalCount / 64]uint64
	if !router.CopyTabletLocalIDs(tabletID, &allUsed) {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	usedCount := 0
	for _, word := range allUsed {
		usedCount += bits.OnesCount64(word)
	}
	if usedCount == 0 ||
		allUsed[tailSourceLocal>>6]&(uint64(1)<<uint(tailSourceLocal&63)) == 0 {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}

	maxFinalLeaves := 1 + storeio.SegmentedTabletRouterRowsPerPage - anchorCount
	if maxFinalLeaves < prefixCount+2 {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	planningCharge, chargeOK := primaryTailSplitPlanningScratchCharge(
		len(baseRows), len(prospective),
		func() int {
			if c.primaryTailSplit == nil {
				return 0
			}
			return len(c.primaryTailSplit.leaves)
		}(), maxFinalLeaves,
	)
	if !chargeOK {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	preflight := c.primaryTailCurrentChargeBytes.Load()
	if c.primaryTailSplit == nil {
		preflight, chargeOK = primaryTailAddCharge(
			preflight, uint64(router.ResidentBytes()),
		)
		if !chargeOK {
			return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
		}
	}
	preflight, chargeOK = primaryTailAddCharge(preflight, planningCharge)
	if !chargeOK || c.cache == nil ||
		c.cache.DirtyCapacityAvailable() < preflight {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	preplannerPeak, peakOK := primaryTailAddCharge(
		c.cache.DirtyReservedBytes(), preflight,
	)
	if !peakOK {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	c.recordPrimaryTailSplitPeak(preplannerPeak)

	var cuts, unionKeys [][]byte
	var singleCut [1][]byte
	if c.primaryExactActive() {
		// Split strictly at len(baseRows) so every existing row keeps its
		// stable slot and only incoming rows enter the new trailing leaf.
		// EncodeBestCompactPrimaryStripe below still validates both pages fit.
		singleCut[0] = prospective[len(baseRows)].Key
		cuts = singleCut[:]
	} else {
		cuts, unionKeys, err = c.planPrimaryBatchTopologyCuts(
			baseRows, prospective, false,
		)
		if err != nil {
			return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
		}
	}
	newFloorCount := len(cuts) + 1
	if len(cuts) == 0 || prefixCount+newFloorCount > maxFinalLeaves ||
		usedCount-1+newFloorCount > storeio.TabletLocalIdentityLocalCount {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}

	if c.primaryTailSplit != nil {
		prefix = c.primaryTailSplit.leaves[:len(c.primaryTailSplit.leaves)-1]
	}
	var lineage *primaryTailSplitLineage
	var space tailFenceSpace
	if c.primaryExactActive() {
		lineage = c.nextIndexedTail()
		space = c.indexedTailScratch.unusedFences(c.primaryTailSplit)
	} else {
		lineage = new(primaryTailSplitLineage)
	}
	var floors [2][]byte
	newFloors := slices.Grow(floors[:0], newFloorCount)[:newFloorCount]
	if c.primaryTailSplit == nil {
		floor, floorOK := path.anchor.AppendFenceAt(
			space.take(storeio.CommonPrimaryLeafMaxKeyBytes)[:0], anchorCount-1,
		)
		if !floorOK || len(floor) > storeio.CommonPrimaryLeafMaxKeyBytes {
			return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
		}
		newFloors[0] = floor
	} else {
		// Published local floors are immutable and independent of page leases.
		newFloors[0] = c.primaryTailSplit.leaves[len(c.primaryTailSplit.leaves)-1].localFloor
	}
	for at, cut := range cuts {
		var prevKey []byte
		if c.primaryExactActive() {
			prevKey = baseRows[len(baseRows)-1].Key
		} else {
			lo, hi := 0, len(unionKeys)
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if bytes.Compare(unionKeys[mid], cut) < 0 {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			position := lo
			if position <= 0 || position >= len(unionKeys) ||
				!bytes.Equal(unionKeys[position], cut) {
				return stagedPrimaryBatch{}, storeio.ErrInvalidWrite
			}
			prevKey = unionKeys[position-1]
		}
		floor, floorErr := storeio.ShortestPrimaryFence(
			space.take(len(cut)), prevKey, cut,
		)
		if floorErr != nil {
			return stagedPrimaryBatch{}, floorErr
		}
		newFloors[at+1] = floor
	}

	allUsed[tailSourceLocal>>6] &^= uint64(1) << uint(tailSourceLocal&63)
	var ids [2]uint16
	outputIDs := slices.Grow(ids[:0], newFloorCount)[:newFloorCount]
	outputIDs[0] = tailSourceLocal
	allUsed[tailSourceLocal>>6] |= uint64(1) << uint(tailSourceLocal&63)
	nextOutputID := 1
	for local := 0; local < storeio.TabletLocalIdentityLocalCount &&
		nextOutputID < len(outputIDs); local++ {
		if allUsed[local>>6]&(uint64(1)<<uint(local&63)) != 0 {
			continue
		}
		outputIDs[nextOutputID] = uint16(local)
		allUsed[local>>6] |= uint64(1) << uint(local&63)
		nextOutputID++
	}
	if nextOutputID != len(outputIDs) {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}

	newLeaves := slices.Grow(lineage.leaves[:0], len(prefix)+len(newFloors))
	newLeaves = append(newLeaves, prefix...)
	zone := source.leafRoute.Zone
	for rank := range newFloors {
		leafZone := storeio.BucketZone{}
		if rank == 0 {
			leafZone = zone
		}
		newLeaves = append(newLeaves, primaryTailSplitLeaf{
			localID: outputIDs[rank], localFloor: newFloors[rank], zone: leafZone,
		})
	}
	for index := 1; index < len(newLeaves); index++ {
		if bytes.Compare(newLeaves[index-1].localFloor,
			newLeaves[index].localFloor) >= 0 {
			return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
		}
	}
	var right [indexedTailLimit][]byte
	rightFences := slices.Grow(right[:0], len(newLeaves)-1)[:len(newLeaves)-1]
	for index := 1; index < len(newLeaves); index++ {
		rightFences[index-1] = newLeaves[index].localFloor
	}
	partition, err := path.tablet.PlanLeafPartition(
		&path.anchor, source.leafRoute, rightFences,
	)
	if err != nil {
		return stagedPrimaryBatch{}, err
	}
	if partition.RequiresTabletRebuild() ||
		int(partition.ReplacementCount()) != len(newLeaves) {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}

	if _, ok := c.primaryTailFoldResourceCharge(len(newLeaves)); !ok {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	var repl [2][]byte
	replacementFences := slices.Grow(repl[:0], newFloorCount)[:newFloorCount]
	replacementFences[0] = residentFloor
	var addedFenceBytes uint64
	for rank := 1; rank < len(newFloors); rank++ {
		replacementFences[rank] = newFloors[rank]
		addedFenceBytes, ok = primaryTailAddCharge(
			addedFenceBytes, uint64(cap(newFloors[rank])),
		)
		if !ok || addedFenceBytes > math.MaxInt {
			return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
		}
	}
	routerWorstCase, ok := router.SplitLeafPartitionAllocationUpperBound(
		len(newFloors), int(addedFenceBytes),
	)
	if !ok {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}

	// Encode the prospective batch image into one frame per final range. The
	// planner used both current and prospective rows above, so the same topology
	// is safe for content-equivalent recovery and for this atomic publication.
	originalDocDelta := leaf.docDelta
	originalMutationAt, originalMutationEnd := leaf.mutationAt, leaf.mutationEnd
	c.batchPrimaryLeafArena = c.batchPrimaryLeafArena[:0]
	var oldTailRef storeio.PageRef
	if c.primaryTailSplit != nil {
		oldTailRef = c.primaryTailSplit.leaves[len(c.primaryTailSplit.leaves)-1].volatile
	} else if leaf.pending.volatileRef != (storeio.PageRef{}) {
		oldTailRef = leaf.pending.volatileRef
	}
	c.batchPrimaryLeaves = c.batchPrimaryLeaves[:0]
	if cap(c.batchPrimaryLeaves) < len(newFloors) {
		c.batchPrimaryLeaves = slices.Grow(
			c.batchPrimaryLeaves, len(newFloors)-len(c.batchPrimaryLeaves),
		)
	}
	baseAt, finalAt := 0, 0
	for rank := range newFloors {
		baseEnd, finalEnd := len(baseRows), len(prospective)
		if rank+1 < len(newFloors) {
			baseEnd = primaryBatchTopologyLowerBound(
				baseRows, baseAt, newFloors[rank+1],
			)
			finalEnd = primaryBatchTopologyLowerBound(
				prospective, finalAt, newFloors[rank+1],
			)
		}
		if baseEnd < baseAt || finalEnd < finalAt || finalEnd == finalAt {
			return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
		}
		bucketValue, bucketOK := storeio.MakeTabletLocalIdentityBucket(
			tabletID, uint32(outputIDs[rank]),
		)
		logicalID, logicalOK := storeio.CommonPrimaryLeafLogicalID(
			storeio.BucketID(bucketValue),
		)
		if !bucketOK || !logicalOK {
			return stagedPrimaryBatch{}, storeio.ErrSegmentedTabletRouterCorrupt
		}
		// prospective is the private c.structuralRows workspace; slot placement
		// mutates only these copied record headers, while key/value bodies remain
		// borrowed from the private merge and source rows.
		rows := prospective[finalAt:finalEnd]
		if len(rows) <= storeio.CommonPrimaryLeafWideSlots {
			placeCompactSlots(rows)
		}
		image, encodeErr := storeio.EncodeBestCompactPrimaryStripe(
			c.primaryLeafScratch,
			storeio.CommonPrimaryLeafHeader{
				StoreID: c.storeID, Generation: generation,
				Bucket: storeio.BucketID(bucketValue),
			},
			c.storeID, rows, c.primaryUnifiedBuilder,
		)
		if encodeErr != nil {
			if errors.Is(encodeErr, storeio.ErrCommonPrimaryLeafFull) {
				return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
			}
			return stagedPrimaryBatch{}, encodeErr
		}
		imageOffset := len(c.batchPrimaryLeafArena)
		c.batchPrimaryLeafArena = append(c.batchPrimaryLeafArena, image...)
		imageLength := len(c.batchPrimaryLeafArena) - imageOffset
		if uint64(imageLength) > uint64(storeio.CommonPrimaryLeafMaxExtentBytes) {
			return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
		}
		ref := storeio.PageRef{
			Offset: c.batchPrimaryOverflowFileEnd, LogicalID: logicalID,
			Generation: generation, Length: uint32(imageLength),
			Kind: storeio.PagePrimaryLeaf,
		}
		if ref.Offset > math.MaxUint64-uint64(imageLength) {
			return stagedPrimaryBatch{}, storeio.ErrInvalidWrite
		}
		c.batchPrimaryOverflowFileEnd = ref.Offset + uint64(imageLength)
		newLeaves[len(prefix)+rank].volatile = ref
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
			resident: storeio.ResidentPrimaryRoute{
				Ref: ref, Bucket: storeio.BucketID(bucketValue),
			},
			firstKey: rows[0].Key, pending: pending,
			pendingIndex:     pendingIndex,
			tailLineageIndex: len(prefix) + rank,
			nextLeaf:         ref, imageOffset: imageOffset, imageLength: imageLength,
			initialLen: baseEnd - baseAt, finalLen: finalEnd - finalAt,
			docDelta:   (finalEnd - finalAt) - (baseEnd - baseAt),
			applied:    finalEnd - finalAt,
			mutationAt: originalMutationAt, mutationEnd: originalMutationEnd,
		})
		baseAt, finalAt = baseEnd, finalEnd
	}
	if baseAt != len(baseRows) || finalAt != len(prospective) {
		return stagedPrimaryBatch{}, storeio.ErrInvalidWrite
	}
	c.batchPrimaryFileEnd = c.batchPrimaryOverflowFileEnd
	for rank := range newFloors {
		newLeaves[len(prefix)+rank].volatile = c.batchPrimaryLeaves[rank].nextLeaf
	}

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
	nextDocumentCount, ok := fileLogicalDocumentCount(
		state.root.DocumentCount, originalDocDelta,
	)
	if !ok {
		return stagedPrimaryBatch{}, storeio.ErrInvalidWrite
	}
	var added [2]storeio.SegmentedTabletRouterLeaf
	addedRouterFences := slices.Grow(added[:0], newFloorCount)[:newFloorCount]
	for rank := range newFloors {
		addedRouterFences[rank] = storeio.SegmentedTabletRouterLeaf{
			LocalID: outputIDs[rank], Fence: replacementFences[rank],
			Ref:  c.batchPrimaryLeaves[rank].nextLeaf,
			Zone: newLeaves[len(prefix)+rank].zone,
		}
	}
	extra, ok := c.primaryTailSplitAdmissionCharge(lineage, routerWorstCase)
	if !ok {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	extra, ok = primaryTailAddCharge(extra, planningCharge)
	if !ok {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	stage := c.tailStage(oldTailRef)
	stage.nextLineage = lineage
	stage.nextFileEnd = c.batchPrimaryFileEnd
	stage.nextLogicalID = c.batchPrimaryNextLogicalID
	stage.nextDocumentCount = nextDocumentCount
	stage.documentCountDelta = originalDocDelta
	stage.routerWorstCaseBytes = routerWorstCase
	stage.routerRetireBytes = uint64(router.ResidentBytes())
	stage.reservationBytes, ok = c.primaryTailBatchReservationBytes(extra)
	if !ok {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	if _, err := c.ensurePrimaryBatchCapacityWithPolicy(
		!c.primaryExactActive(), extra, false,
	); err != nil {
		return stagedPrimaryBatch{}, err
	}
	stage.routerRetiredNextBytes, ok = primaryTailAddCharge(
		c.primaryTailRetiredRouterBytes.Load(), stage.routerRetireBytes,
	)
	if !ok {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	if !c.recordPrimaryTailAdmissionPeak(stage.reservationBytes) {
		return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
	}
	c.batchPrimaryAdmitted = c.batchPrimaryAdmitted[:0]
	if err := c.admitPrimaryBatchOverflow(); err != nil {
		c.unadmitPrimaryBatchLeaves()
		return stagedPrimaryBatch{}, err
	}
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
		current, routeOK := stage.nextRouter.ResolveBucketID(
			c.batchPrimaryLeaves[rank].resident.Bucket,
		)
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
	return stagedPrimaryBatch{
		state: state, generation: generation,
		tailSplit: stage, live: true,
	}, nil
}
