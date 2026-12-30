package durable

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

func (c *Table) resolveTopologyTarget(
	batch *WriteBatch, offendingKey []byte, cut *runCut,
) (topologyTarget, error) {
	if len(offendingKey) == 0 {
		return topologyTarget{}, storeio.ErrInvalidWrite
	}
	// Without a batch the waiting rows of the leaf are what fills it. The
	// caller owns their fold.
	target := topologyTarget{
		run:       batch == nil,
		leafIndex: -1,
		cut:       cut,
	}
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return target, ErrClosed
	}
	route, err := c.currentPrimaryResidentRoute(state, offendingKey)
	if err != nil {
		return target, err
	}
	if target.cut != nil && target.cut.route.Ref != route.Ref {
		target.cut = nil
	}
	target.absorb = target.run || c.canAbsorbOverlayIntoBatchTopology(route.Bucket)
	if !target.absorb {
		// A structural transaction rebuilds sealed parent pages. Materialize every
		// deferred leaf first, then derive the topology from that exact published cut.
		target.deferRecycle = c.syncJournalLane() && c.checkpointGroup.Load() == nil &&
			!c.journalReplaying && !c.journalBypass && c.journalEnabled()
		c.deferTopologyRecycle = target.deferRecycle
		flushErr := c.flushPendingForStructural()
		c.deferTopologyRecycle = false
		if flushErr != nil {
			return target, flushErr
		}
		state = c.state.Load()
		if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
			return target, ErrClosed
		}
		route, err = c.currentPrimaryResidentRoute(state, offendingKey)
		if err != nil {
			return target, err
		}
	}
	if !target.run {
		if err := c.planPrimaryBatch(state, batch); err != nil {
			return target, err
		}
		for at := range c.batchPrimaryLeaves {
			if c.batchPrimaryLeaves[at].resident.Bucket == route.Bucket {
				target.leafIndex = int32(at)
				break
			}
		}
		if target.leafIndex < 0 {
			return target, storeio.ErrSegmentedTabletRouterCorrupt
		}
	}
	target.state = state
	target.route = route
	target.pendingParentSplit = target.absorb && len(c.primaryPendingParents) == 1 &&
		c.primaryPendingParents[0].resident.Bucket == route.Bucket &&
		!c.primaryExactActive() && !c.isColumnar() &&
		!primarySlotGeometryMaintained(state.root)
	target.routeForPath = route
	target.pathState = state
	if target.pendingParentSplit {
		target.routeForPath = c.primaryPendingParents[0].resident
		target.pendingVolatileRef = c.primaryPendingParents[0].volatileRef
		if base := c.primaryCheckpointBaseState(); base != nil {
			target.pathState = base
		}
	}
	return target, nil
}

func (c *Table) loadTopologyRows(
	target *topologyTarget,
	path *filePrimaryMutationPath,
	scratch *primaryBatchSplitScratch,
	volatileLease *storeio.PageLease,
) (rows topologyRows, err error) {
	defer func() {
		if err == nil {
			return
		}
		if rows.hasVolatile {
			volatileLease.Release()
			rows.hasVolatile = false
		}
		if rows.typed != nil {
			splitRowsPool.Put(rows.typed)
			rows.typed = nil
		}
	}()
	currentLeaves, err := c.enumerateRewriteLeaves(path, scratch)
	if err != nil {
		return rows, err
	}
	rows.currentLeaves = currentLeaves
	rows.sourceIndex = int32(structuralIndexOfBucket(currentLeaves, target.route.Bucket))
	if rows.sourceIndex < 0 {
		return rows, storeio.ErrSegmentedTabletRouterCorrupt
	}
	if target.cut != nil {
		return rows, nil // Its leaves are encoded already.
	}
	if c.isColumnar() {
		rows.typed = splitRowsPool.Get()
		if err = c.loadColumnarSplit(rows.typed, &path.leafLease, target.route.Bucket); err != nil {
			return rows, err
		}
		rows.baseRows = rows.typed.records
	} else {
		sourceHeader, sourcePayload := path.leafLease.Header(), path.leafLease.Payload()
		if target.pendingParentSplit {
			acquired, vErr := c.cache.Acquire(target.pendingVolatileRef)
			if vErr != nil {
				return rows, vErr
			}
			*volatileLease = acquired
			rows.hasVolatile = true
			sourceHeader, sourcePayload = volatileLease.Header(), volatileLease.Payload()
		}
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(sourceHeader, sourcePayload, c.storeID, target.route.Bucket)
		if !ok {
			return rows, storeio.ErrCommonPrimaryLeafCorrupt
		}
		rows.baseRows, err = stripe.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
		if err != nil {
			return rows, err
		}
	}
	rows.stored = rows.baseRows
	err = c.mergeTopologyOverlayAndBatch(target, &rows)
	return rows, err
}

func (c *Table) mergeTopologyOverlayAndBatch(
	target *topologyTarget, rows *topologyRows,
) error {
	if target.run {
		var err error
		if c.structuralRows, err = c.overlay().mergeBucketRows(c.structuralRows[:0], rows.baseRows, target.route.Bucket, target.state.root.Generation); err != nil {
			return err
		}
		rows.baseRows = c.structuralRows
		rows.prospective = c.structuralRows
		return nil
	}
	if target.absorb {
		rows.baseRows = slices.Grow(rows.baseRows, storeio.CommonPrimaryLeafWideSlots)
		appliedRows, applyErr := c.overlay().applyBucket(rows.baseRows, target.route.Bucket, target.state.root.Generation)
		if applyErr != nil {
			return applyErr
		}
		rows.baseRows = appliedRows
		if c.primaryExactActive() {
			if len(rows.baseRows) > len(rows.slots) {
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			for i := range rows.baseRows {
				rows.slots[i] = rows.baseRows[i].Slot
			}
		}
	}
	prospective, applied, err := c.mergePrimaryBatchLeafRows(rows.baseRows, &c.batchPrimaryLeaves[target.leafIndex], c.structuralRows[:0])
	if err != nil {
		return err
	}
	if applied == 0 || len(prospective) == 0 {
		// Deletes can shrink a leaf and never require topology preparation. An
		// oversized signal without a live prospective row is an internal drift.
		return storeio.ErrInvalidWrite
	}
	rows.prospective = prospective
	c.structuralRows = prospective
	return nil
}

func (c *Table) planTopologyFloors(
	target *topologyTarget,
	rows *topologyRows,
	scratch *primaryBatchSplitScratch,
) (floorPlan topologyFloors, fitSingle bool, err error) {
	if target.cut != nil {
		floorPlan.floors = target.cut.floors
		floorPlan.floors[0] = rows.currentLeaves[rows.sourceIndex].fence
		return floorPlan, false, nil
	}
	var cuts, unionKeys [][]byte
	if target.run {
		// Rows that go on after the leaf fill the next leaves. Rows between its
		// rows are followed by more of them, so each leaf gets some room.
		if rows.planned = runAppends(rows.stored, rows.prospective); rows.planned {
			cuts, unionKeys, err = c.planRunCuts(rows.prospective)
		} else {
			cuts, unionKeys, err = c.planPrimaryBatchTopologyCuts(rows.stored, rows.prospective, false)
		}
		if err == nil && len(cuts) == 0 {
			return floorPlan, true, nil // The rows fit one leaf, so the fold needs no help.
		}
	} else if c.isColumnar() {
		cuts, unionKeys, err = c.planColumnarPrimaryBatchTopologyCuts(rows.typed, rows.baseRows, rows.prospective)
	} else {
		cuts, unionKeys, err = c.planPrimaryBatchTopologyCuts(rows.baseRows, rows.prospective, c.primaryBatchMaintainOverlaySlots(target.state.root))
	}
	if err != nil {
		return floorPlan, false, err
	}
	if len(cuts) == 0 && len(unionKeys) > 1 {
		// The final image still fits, but its leaf has the largest extent and
		// is split early. Rows past the end of the leaf start the new one.
		var single []byte
		if last := len(rows.baseRows) - 1; last >= 0 {
			tail := primaryBatchTopologyLowerBound(rows.prospective, 0, rows.baseRows[last].Key)
			if tail == last && tail+1 < len(rows.prospective) {
				single = rows.prospective[tail+1].Key
			}
		}
		if single == nil {
			single = unionKeys[len(unionKeys)/2]
			c.primaryBalancedTopologyCuts.Add(1)
		}
		var singleCut [1][]byte
		singleCut[0] = single
		cuts = singleCut[:]
	}
	if len(cuts) == 0 {
		// The planner found no legal subdivision, so one row cannot fit any
		// leaf extent.
		return floorPlan, false, fmt.Errorf("%w: primary row %q cannot fit one leaf", ErrDocumentTooLarge, rows.prospective[0].Key)
	}
	floors, err := buildTopologyFloors(cuts, unionKeys, rows.currentLeaves[rows.sourceIndex].fence, scratch)
	if err != nil {
		return floorPlan, false, err
	}
	floorPlan.floors = floors
	return floorPlan, false, nil
}

func buildTopologyFloors(
	cuts, unionKeys [][]byte,
	sourceFence []byte,
	scratch *primaryBatchSplitScratch,
) ([][]byte, error) {
	floors := scratch.floors[:]
	var fenceArena []byte
	if len(cuts) != 1 {
		floors = slices.Grow(scratch.multiFloors[:0], len(cuts)+1)[:len(cuts)+1]
		scratch.multiFloors = floors
		totalFenceBytes := 0
		for _, cut := range cuts {
			totalFenceBytes += len(cut)
		}
		if totalFenceBytes > 0 {
			if cap(scratch.multiFenceArena) < totalFenceBytes {
				scratch.multiFenceArena = make([]byte, 0, totalFenceBytes)
			}
			fenceArena = scratch.multiFenceArena[:0]
		}
	}
	floors[0] = sourceFence
	searchStart := 0
	for at, cut := range cuts {
		offset, _ := slices.BinarySearchFunc(unionKeys[searchStart:], cut, bytes.Compare)
		position := searchStart + offset
		if position <= 0 || position >= len(unionKeys) ||
			!bytes.Equal(unionKeys[position], cut) {
			return nil, storeio.ErrInvalidWrite
		}
		searchStart = position + 1
		var floor []byte
		if len(cuts) == 1 && len(cut) <= len(scratch.fence) {
			floor = scratch.fence[:]
		} else if len(cuts) != 1 {
			start := len(fenceArena)
			fenceArena = fenceArena[:start+len(cut)]
			floor = fenceArena[start : start+len(cut) : start+len(cut)]
		} else {
			floor = make([]byte, len(cut))
		}
		floor, err := storeio.ShortestPrimaryFence(floor, unionKeys[position-1], cut)
		if err != nil {
			return nil, err
		}
		floors[at+1] = floor
	}
	if len(cuts) != 1 && fenceArena != nil {
		scratch.multiFenceArena = fenceArena
	}
	return floors, nil
}

func (c *Table) planTopologyPlacement(
	target *topologyTarget,
	path *filePrimaryMutationPath,
	rows *topologyRows,
	floorPlan *topologyFloors,
	scratch *primaryBatchSplitScratch,
	localIDs []uint16,
) (topologyPlacement, error) {
	placement := topologyPlacement{}
	var err error
	// A two-way batch cut uses the scalar localized representation. Larger cuts
	// can use the bounded one-anchor partition representation when its exact
	// compressed fence geometry admits every output leaf; all other geometry
	// keeps the complete-tablet fallback below.
	if !path.directLeaf && len(floorPlan.floors) == 2 {
		if placement.localizedPlan, err = path.tablet.PlanLeafSplit(&path.anchor, path.leafRoute, floorPlan.floors[1]); err != nil {
			return placement, err
		}
		placement.isLocalized = !placement.localizedPlan.RequiresTabletRebuild()
	} else if !path.directLeaf && len(floorPlan.floors) > 2 {
		if placement.localizedPartPlan, err = path.tablet.PlanLeafPartition(&path.anchor, path.leafRoute, floorPlan.floors[1:]); err != nil {
			return placement, err
		}
		placement.isPartitionLocalized = !placement.localizedPartPlan.RequiresTabletRebuild()
		placement.isLocalized = placement.isPartitionLocalized
	}
	placement.finalLeafCount = int32(len(rows.currentLeaves) - 1 + len(floorPlan.floors))
	if int(placement.finalLeafCount) > storeio.TabletLocalIdentityLocalCount ||
		(int(placement.finalLeafCount)+storeio.SegmentedTabletRouterRowsPerPage-1)/storeio.SegmentedTabletRouterRowsPerPage > storeio.SegmentedTabletRouterMaxPages {
		// The K-way replacement may exhaust either the local-ID namespace or
		// the bounded anchor-page geometry. Spill two trailing leaves and retry
		// the exact batch plan after that publication, as structuralSplitPrimaryLeaf
		// does when a single split reaches the same bound.
		placement.spilled = true
		return placement, c.spillPrimaryBatchTopologyTablet(target.state, path, rows.currentLeaves, target.absorb)
	}
	if !path.directLeaf {
		placement.retiredAnchors = int32(path.tablet.AnchorCount())
	}
	if placement.isLocalized {
		// The localized stager COWs the selected anchor and allocates one more only
		// when the scalar PlanLeafSplit says the new row needs it. All other anchors remain
		// reachable and are neither staged nor retired.
		placement.anchorPages = 1
		if !placement.isPartitionLocalized && placement.localizedPlan.NeedsNewAnchor() {
			placement.anchorPages++
		}
		placement.retiredAnchors = 1
	} else {
		// Build the identity/fence-only final tablet now. This validates every
		// anchor and root fence arena before commitPrimaryStructural allocates its
		// first page. Physical refs for the K replacement leaves are filled by the
		// transaction stager below.
		geometry := slices.Grow(scratch.routerLeaves[:0], int(placement.finalLeafCount))[:0]
		for at := range rows.currentLeaves {
			if at != int(rows.sourceIndex) {
				geometry = append(geometry, storeio.SegmentedTabletRouterLeaf{
					LocalID: rows.currentLeaves[at].localID,
					Fence:   rows.currentLeaves[at].fence,
				})
				continue
			}
			for rank := range floorPlan.floors {
				geometry = append(geometry, storeio.SegmentedTabletRouterLeaf{
					LocalID: localIDs[rank], Fence: floorPlan.floors[rank],
				})
			}
		}
		scratch.routerLeaves = geometry
		var anchorPages int
		_, anchorPages, err = storeio.PlanSegmentedTabletRouterAnchors(geometry)
		placement.anchorPages = int32(anchorPages)
		if errors.Is(err, storeio.ErrSegmentedTabletRouterNoSpace) {
			// Byte-packed fences can exhaust the anchor geometry before the simple
			// leaf-count bound. The macro spill frees bounded routing space without
			// touching the pending logical batch; the outer stage loop then re-plans.
			placement.spilled = true
			return placement, c.spillPrimaryBatchTopologyTablet(target.state, path, rows.currentLeaves, target.absorb)
		}
		if err != nil {
			return placement, err
		}
	}
	return placement, c.preflightPrimaryBatchTopologyCapacity(path, len(floorPlan.floors), int(placement.anchorPages), int(placement.retiredAnchors))
}

func (c *Table) prepareTopologyExactContribution(
	tx *storeio.WriteTransaction,
	target *topologyTarget,
	path *filePrimaryMutationPath,
	rows *topologyRows,
	floorPlan *topologyFloors,
	placement *topologyPlacement,
	localIDs []uint16,
) (unchanged bool, err error) {
	if !c.primaryExactActive() {
		return false, nil
	}
	// Fences partition keyspace, not merely the prospective rows. This is
	// load-bearing for deletes: a row removed by the logical batch still
	// exists in this content-equivalent generation and must land in the
	// range its key routes to.
	// A tail split can retain the complete source bucket and put
	// only future inserts in the new ranges. The encoder assigns
	// slots in key order. Prove identity against the published slots
	// saved before planning, including pending inserts.
	if target.absorb {
		unchanged = localIDs[0] == rows.currentLeaves[rows.sourceIndex].localID &&
			(len(rows.baseRows) == 0 || bytes.Compare(rows.baseRows[len(rows.baseRows)-1].Key, floorPlan.floors[1]) < 0)
		for i := range rows.baseRows {
			rows.baseRows[i].Slot = rows.slots[i]
			if int(rows.slots[i]) != i {
				unchanged = false
			}
		}
		if !unchanged {
			bounds := c.primaryLeafBounds(target.state)
			if err := c.captureStructuralContribution(&c.structuralExactOld, target.route.Bucket, nil, bounds, rows.baseRows); err != nil {
				return false, err
			}
		}
		c.structuralExactOldReady = true
		return unchanged, nil
	}
	// Capture the source bucket's pre-split contribution from
	// the held routing lease, so the commit diffs old against
	// new instead of re-resolving the index. Floor zero reuses
	// the source bucket; the remaining floors are fresh tiles.
	if err := c.captureStructuralOldLocked(target.route.Bucket, path.leafLease.Page(), c.structuralLeafBounds(tx)); err != nil {
		return false, err
	}
	c.structuralExactOldReady = true
	return false, nil
}

func (c *Table) encodeTopologyLeaves(
	tx *storeio.WriteTransaction,
	generation uint64,
	tabletID uint32,
	target *topologyTarget,
	rows *topologyRows,
	floorPlan *topologyFloors,
	localIDs []uint16,
	scratch *primaryBatchSplitScratch,
	unchanged bool,
) ([]storeio.PageRef, error) {
	encoded := scratch.refs[:]
	if len(floorPlan.floors) != 2 {
		encoded = slices.Grow(scratch.multiRefs[:0], len(floorPlan.floors))[:len(floorPlan.floors)]
		scratch.multiRefs = encoded
	}
	baseAt := 0
	for rank := range floorPlan.floors {
		baseEnd := len(rows.baseRows)
		if rank+1 < len(floorPlan.floors) {
			baseEnd = primaryBatchTopologyLowerBound(rows.baseRows, baseAt, floorPlan.floors[rank+1])
		}
		bucketU, bucketOK := storeio.MakeTabletLocalIdentityBucket(tabletID, uint32(localIDs[rank]))
		if !bucketOK {
			return nil, storeio.ErrSegmentedTabletRouterCorrupt
		}
		var ref storeio.PageRef
		var encodeErr error
		if target.cut != nil {
			var image []byte
			if image, encodeErr = target.cut.seal(c.primaryLeafScratch, rank, generation, storeio.BucketID(bucketU)); encodeErr == nil {
				ref, encodeErr = c.stageStructuralLeaf(tx, storeio.BucketID(bucketU), image)
			}
		} else if rows.typed != nil {
			var extent int
			extent, encodeErr = rows.typed.fit(c, rows.baseRows[baseAt:baseEnd], generation, storeio.BucketID(bucketU))
			if errors.Is(encodeErr, storeio.ErrCommonPrimaryLeafFull) {
				return nil, errors.Join(ErrPrimaryLeafSplitRequired, encodeErr)
			}
			if encodeErr == nil {
				ref, encodeErr = c.stageFittedStructuralLeaf(tx, storeio.BucketID(bucketU), extent, !unchanged)
			}
		} else if rows.planned && baseEnd-baseAt > storeio.CommonPrimaryLeafWideSlots {
			var image []byte
			image, encodeErr = storeio.SealPlannedCompactPrimaryStripe(c.primaryLeafScratch,
				storeio.CommonPrimaryLeafHeader{StoreID: c.storeID, Generation: generation, Bucket: storeio.BucketID(bucketU)},
				c.runPayload(rank), baseEnd-baseAt)
			if encodeErr == nil {
				ref, encodeErr = c.stageFittedStructuralLeaf(tx, storeio.BucketID(bucketU), len(image), false)
			}
		} else {
			ref, encodeErr = c.encodeStructuralLeafExact(tx, generation, storeio.BucketID(bucketU), rows.baseRows[baseAt:baseEnd], !unchanged)
		}
		if encodeErr != nil {
			return nil, encodeErr
		}
		encoded[rank] = ref
		baseAt = baseEnd
	}
	if baseAt != len(rows.baseRows) {
		return nil, storeio.ErrInvalidWrite
	}
	return encoded, nil
}
