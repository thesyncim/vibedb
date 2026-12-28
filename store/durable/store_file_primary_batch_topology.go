package durable

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// preparePrimaryBatchTopology performs the shape-only half of an oversized
// primary batch. It replaces one source leaf with K deterministic ranges in a
// single structural publication, redistributing only rows that are already
// published. The caller then re-plans and publishes the logical batch at the
// following generation.
//
// This two-generation protocol preserves the batch's content atomicity: the
// first generation is content-equivalent and crash-safe on its own; the second
// contains every logical mutation and its one journal record. It also avoids a
// retry train of median splits. K is derived once from the canonical byte-aware
// VCS1 planner and is bounded by the configured batch and tablet namespaces.
func (c *Table) canAbsorbOverlayIntoBatchTopology(
	source storeio.BucketID,
) bool {
	if c == nil || c.overlay() == nil ||
		c.overlay().ramSplitActive.Load() ||
		len(c.primaryPendingOverflowRetire) != 0 {
		return false
	}
	if c.primaryExactActive() && !c.canSplitIndexedOverlay() {
		return false
	}
	if c.journalEnabled() && c.overlay().hasPending() &&
		(c.overlay().bucketCount.Load() > 1 || !c.overlay().pendingBucket(source)) {
		// The split's flush recycles the journal, which would lose the waiting
		// rows of any other leaf.
		return false
	}
	if len(c.primaryPendingParents) != 0 {
		state := c.state.Load()
		if len(c.primaryPendingParents) != 1 ||
			c.primaryPendingParents[0].resident.Bucket != source ||
			c.primaryExactActive() || c.isColumnar() ||
			c.cache == nil ||
			state == nil || state.root.IndexCount != 0 ||
			primarySlotGeometryMaintained(state.root) {
			return false
		}
		// A buffered pending parent may carry volatile overflow heads above
		// primaryCheckpointBaseState().fileEnd; splitting it straight into a
		// durable structural transaction would publish dangling refs without
		// restaging those chains. Fall back to flushPendingForStructural().
		pending := c.primaryPendingParents[0]
		if pending.volatileRef == (storeio.PageRef{}) {
			return false
		}
		lease, err := c.cache.Acquire(pending.volatileRef)
		if err != nil {
			return false
		}
		defer lease.Release()
		if storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
			return false
		}
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
			lease.Header(), lease.Payload(), c.storeID, pending.resident.Bucket,
		)
		return ok && !stripe.HasOverflowRows()
	}
	return c.overlay().hasPending() &&
		c.overlay().pendingBucket(source)
}

// canAbsorbOverlayIntoBatchCOW and its siblings refuse while leaves are split
// only in RAM. The file's root has no path to those leaves, so the splits must
// be written out before a copy-on-write batch can start.
func (c *Table) canAbsorbOverlayIntoBatchCOW(
	source storeio.BucketID,
) bool {
	if c == nil || c.overlay() == nil ||
		!c.overlay().hasPending() ||
		c.overlay().ramSplitActive.Load() ||
		len(c.primaryPendingOverflowRetire) != 0 {
		return false
	}
	overlay := c.overlay()
	if overlay.bucketCount.Load() != 1 || !overlay.pendingBucket(source) {
		return false
	}
	switch len(c.primaryPendingParents) {
	case 0:
		return true
	case 1:
		return c.primaryPendingParents[0].resident.Bucket == source
	default:
		return false
	}
}

// Only the writer uses these buffers. The persistent router owns its
// fences before commitPrimaryStructural returns. Larger partitions use
// transient storage instead of enlarging the retained workspace.
type primaryBatchSplitScratch struct {
	floors          [2][]byte
	fence           [128]byte
	refs            [2]storeio.PageRef
	retired         [1]storeio.PageRef
	split           primaryLocalizedLeafSplit
	partition       primaryLocalizedLeafPartition
	leaves          []structuralLeaf
	arena           []byte
	multiFloors     [][]byte
	multiFenceArena []byte
	multiRefs       []storeio.PageRef
	routerLeaves    []storeio.SegmentedTabletRouterLeaf
	finalLeaves     []storeio.SegmentedTabletRouterLeaf

	// payloads holds the encoded leaves of a run, which end at ends.
	payloads []byte
	ends     []int
}

func (c *Table) preparePrimaryBatchTopology(
	_ *fileStoreState,
	batch *WriteBatch,
	offendingKey []byte,
) (resultErr error) {
	return c.prepareTopology(batch, offendingKey, nil)
}

type topologyTarget struct {
	state              *fileStoreState
	route              storeio.ResidentPrimaryRoute
	routeForPath       storeio.ResidentPrimaryRoute
	pathState          *fileStoreState
	cut                *runCut
	run                bool
	absorb             bool
	deferRecycle       bool
	leafIndex          int
	pendingParentSplit bool
	pendingVolatileRef storeio.PageRef
}

type topologyRows struct {
	currentLeaves []structuralLeaf
	sourceIndex   int
	typed         *columnarSplitRows
	baseRows      []storeio.CommonPrimaryLeafRecord
	stored        []storeio.CommonPrimaryLeafRecord
	prospective   []storeio.CommonPrimaryLeafRecord
	slots         [storeio.CommonPrimaryLeafWideSlots]uint8
	planned       bool
	hasVolatile   bool
}

type topologyFloors struct {
	floors [][]byte
}

type topologyPlacement struct {
	localizedPlan        storeio.GlobalTabletCatalogLeafSplitPlan
	localizedPartPlan    storeio.GlobalTabletCatalogLeafPartitionPlan
	isLocalized          bool
	isPartitionLocalized bool
	finalLeafCount       int
	anchorPages          int
	retiredAnchors       int
	spilled              bool
}

func resetPrimaryBatchSplitScratch(scratch *primaryBatchSplitScratch) {
	clear(scratch.floors[:])
	clear(scratch.multiFloors)
	scratch.multiFloors = scratch.multiFloors[:0]
	scratch.multiFenceArena = scratch.multiFenceArena[:0]
	scratch.multiRefs = scratch.multiRefs[:0]
	clear(scratch.routerLeaves)
	scratch.routerLeaves = scratch.routerLeaves[:0]
	clear(scratch.finalLeaves)
	scratch.finalLeaves = scratch.finalLeaves[:0]
	scratch.split = primaryLocalizedLeafSplit{}
	scratch.partition = primaryLocalizedLeafPartition{}
	clear(scratch.leaves)
}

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
				target.leafIndex = at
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
) (topologyRows, error) {
	var rows topologyRows
	currentLeaves, err := c.enumerateRewriteLeaves(path, scratch)
	if err != nil {
		return rows, err
	}
	rows.currentLeaves = currentLeaves
	rows.sourceIndex = structuralIndexOfBucket(currentLeaves, target.route.Bucket)
	if rows.sourceIndex < 0 {
		return rows, storeio.ErrSegmentedTabletRouterCorrupt
	}
	if target.cut != nil {
		// Its leaves are encoded already.
		return rows, nil
	}
	if c.isColumnar() {
		rows.typed = splitRowsPool.Get()
		if err = c.loadColumnarSplit(rows.typed, &path.leafLease, target.route.Bucket); err != nil {
			splitRowsPool.Put(rows.typed)
			rows.typed = nil
			return rows, err
		}
		rows.baseRows = rows.typed.records
	} else {
		sourceHeader := path.leafLease.Header()
		sourcePayload := path.leafLease.Payload()
		if target.pendingParentSplit {
			acquired, vErr := c.cache.Acquire(target.pendingVolatileRef)
			if vErr != nil {
				return rows, vErr
			}
			*volatileLease = acquired
			rows.hasVolatile = true
			sourceHeader = volatileLease.Header()
			sourcePayload = volatileLease.Payload()
		}
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
			sourceHeader, sourcePayload, c.storeID, target.route.Bucket,
		)
		if !ok {
			if rows.hasVolatile {
				volatileLease.Release()
				rows.hasVolatile = false
			}
			return rows, storeio.ErrCommonPrimaryLeafCorrupt
		}
		rows.baseRows, err = stripe.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
		if err != nil {
			if rows.hasVolatile {
				volatileLease.Release()
				rows.hasVolatile = false
			}
			return rows, err
		}
	}
	rows.stored = rows.baseRows
	if err = c.mergeTopologyOverlayAndBatch(target, &rows); err != nil {
		if rows.hasVolatile {
			volatileLease.Release()
			rows.hasVolatile = false
		}
		if rows.typed != nil {
			splitRowsPool.Put(rows.typed)
			rows.typed = nil
		}
		return rows, err
	}
	return rows, nil
}

func (c *Table) mergeTopologyOverlayAndBatch(
	target *topologyTarget, rows *topologyRows,
) error {
	if target.run {
		var err error
		if c.structuralRows, err = c.overlay().mergeBucketRows(
			c.structuralRows[:0], rows.baseRows, target.route.Bucket, target.state.root.Generation,
		); err != nil {
			return err
		}
		rows.baseRows = c.structuralRows
		rows.prospective = c.structuralRows
		return nil
	}
	if target.absorb {
		rows.baseRows = slices.Grow(rows.baseRows, storeio.CommonPrimaryLeafWideSlots)
		appliedRows, applyErr := c.overlay().applyBucket(
			rows.baseRows, target.route.Bucket, target.state.root.Generation,
		)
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
	prospective, applied, err := c.mergePrimaryBatchLeafRows(
		rows.baseRows, &c.batchPrimaryLeaves[target.leafIndex], c.structuralRows[:0],
	)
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
		cuts, unionKeys, err = c.planPrimaryBatchTopologyCuts(
			rows.baseRows, rows.prospective, c.primaryBatchMaintainOverlaySlots(target.state.root),
		)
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
		return floorPlan, false, fmt.Errorf(
			"%w: primary row %q cannot fit one leaf",
			ErrDocumentTooLarge, rows.prospective[0].Key,
		)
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
		lo, hi := searchStart, len(unionKeys)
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
		placement.localizedPlan, err = path.tablet.PlanLeafSplit(
			&path.anchor, path.leafRoute, floorPlan.floors[1],
		)
		if err != nil {
			return placement, err
		}
		placement.isLocalized = !placement.localizedPlan.RequiresTabletRebuild()
	} else if !path.directLeaf && len(floorPlan.floors) > 2 {
		placement.localizedPartPlan, err = path.tablet.PlanLeafPartition(
			&path.anchor, path.leafRoute, floorPlan.floors[1:],
		)
		if err != nil {
			return placement, err
		}
		placement.isPartitionLocalized = !placement.localizedPartPlan.RequiresTabletRebuild()
		placement.isLocalized = placement.isPartitionLocalized
	}
	placement.finalLeafCount = len(rows.currentLeaves) - 1 + len(floorPlan.floors)
	if placement.finalLeafCount > storeio.TabletLocalIdentityLocalCount ||
		(placement.finalLeafCount+storeio.SegmentedTabletRouterRowsPerPage-1)/
			storeio.SegmentedTabletRouterRowsPerPage >
			storeio.SegmentedTabletRouterMaxPages {
		// The K-way replacement may exhaust either the local-ID namespace or
		// the bounded anchor-page geometry. Spill two trailing leaves and retry
		// the exact batch plan after that publication, as structuralSplitPrimaryLeaf
		// does when a single split reaches the same bound.
		placement.spilled = true
		return placement, c.spillPrimaryBatchTopologyTablet(
			target.state, path, rows.currentLeaves, target.absorb,
		)
	}
	if !path.directLeaf {
		placement.retiredAnchors = path.tablet.AnchorCount()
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
		geometry := slices.Grow(scratch.routerLeaves[:0], placement.finalLeafCount)[:0]
		for at := range rows.currentLeaves {
			if at != rows.sourceIndex {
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
		_, placement.anchorPages, err = storeio.PlanSegmentedTabletRouterAnchors(geometry)
		if errors.Is(err, storeio.ErrSegmentedTabletRouterNoSpace) {
			// Byte-packed fences can exhaust the anchor geometry before the simple
			// leaf-count bound. The macro spill frees bounded routing space without
			// touching the pending logical batch; the outer stage loop then re-plans.
			placement.spilled = true
			return placement, c.spillPrimaryBatchTopologyTablet(
				target.state, path, rows.currentLeaves, target.absorb,
			)
		}
		if err != nil {
			return placement, err
		}
	}
	return placement, c.preflightPrimaryBatchTopologyCapacity(
		path, len(floorPlan.floors), placement.anchorPages, placement.retiredAnchors,
	)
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
			bounds := storeio.CommonPrimaryLeafBounds{
				FileEnd: target.state.fileEnd, NextLogicalID: target.state.root.NextLogicalID,
				AllocationQuantum: target.state.root.PageSize,
			}
			if err := c.captureStructuralContribution(
				&c.structuralExactOld, target.route.Bucket, nil, bounds, rows.baseRows,
			); err != nil {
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
	if err := c.captureStructuralOldLocked(
		target.route.Bucket, path.leafLease.Page(),
		storeio.CommonPrimaryLeafBounds{
			FileEnd:           tx.FileEnd(),
			NextLogicalID:     tx.NextLogicalID(),
			AllocationQuantum: uint32(c.options.PageSize),
		},
	); err != nil {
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
			baseEnd = primaryBatchTopologyLowerBound(
				rows.baseRows, baseAt, floorPlan.floors[rank+1],
			)
		}
		bucketU, bucketOK := storeio.MakeTabletLocalIdentityBucket(
			tabletID, uint32(localIDs[rank]),
		)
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

func buildTopologyCommitResult(
	tabletID uint32,
	target *topologyTarget,
	path *filePrimaryMutationPath,
	rows *topologyRows,
	floorPlan *topologyFloors,
	placement *topologyPlacement,
	localIDs []uint16,
	encoded []storeio.PageRef,
	scratch *primaryBatchSplitScratch,
) ([]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef, *primaryLocalizedLeafSplit, error) {
	if placement.isPartitionLocalized {
		replacements := slices.Grow(scratch.routerLeaves[:0], len(floorPlan.floors))[:len(floorPlan.floors)]
		scratch.routerLeaves = replacements
		for rank := range floorPlan.floors {
			zone := storeio.BucketZone{}
			if rank == 0 {
				zone = rows.currentLeaves[rows.sourceIndex].zone
			}
			replacements[rank] = storeio.SegmentedTabletRouterLeaf{
				LocalID: localIDs[rank], Fence: floorPlan.floors[rank],
				Ref: encoded[rank], Zone: zone,
			}
		}
		scratch.retired[0] = rows.currentLeaves[rows.sourceIndex].ref
		scratch.partition = primaryLocalizedLeafPartition{
			plan: placement.localizedPartPlan, leaves: replacements,
		}
		scratch.split = primaryLocalizedLeafSplit{
			partition: &scratch.partition,
			resident:  target.route, route: path.leafRoute,
		}
		return nil, scratch.retired[:], &scratch.split, nil
	}
	if placement.isLocalized {
		rightBucketU, bucketOK := storeio.MakeTabletLocalIdentityBucket(
			tabletID, uint32(localIDs[1]),
		)
		if !bucketOK {
			return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
		}
		scratch.retired[0] = rows.currentLeaves[rows.sourceIndex].ref
		scratch.split = primaryLocalizedLeafSplit{
			plan: placement.localizedPlan, resident: target.route, route: path.leafRoute,
			leftRef: encoded[0], rightRef: encoded[1],
			rightBucket:  storeio.BucketID(rightBucketU),
			rightLocalID: localIDs[1], rightFence: floorPlan.floors[1],
		}
		return nil, scratch.retired[:], &scratch.split, nil
	}

	final := slices.Grow(scratch.finalLeaves[:0], placement.finalLeafCount)[:0]
	for at := range rows.currentLeaves {
		if at != rows.sourceIndex {
			final = append(final, storeio.SegmentedTabletRouterLeaf{
				LocalID: rows.currentLeaves[at].localID,
				Fence:   rows.currentLeaves[at].fence,
				Ref:     rows.currentLeaves[at].ref,
				Zone:    rows.currentLeaves[at].zone,
			})
			continue
		}
		for rank := range floorPlan.floors {
			zone := storeio.BucketZone{}
			if rank == 0 {
				zone = rows.currentLeaves[at].zone
			}
			final = append(final, storeio.SegmentedTabletRouterLeaf{
				LocalID: localIDs[rank], Fence: floorPlan.floors[rank],
				Ref: encoded[rank], Zone: zone,
			})
		}
	}
	scratch.finalLeaves = final
	scratch.retired[0] = rows.currentLeaves[rows.sourceIndex].ref
	return final, scratch.retired[:], nil, nil
}

// prepareTopology splits the leaf of offendingKey for batch or, without one,
// for the rows that wait for it. cut has the leaves of such a run, unless they
// are still to be planned.
func (c *Table) prepareTopology(batch *WriteBatch, offendingKey []byte, cut *runCut) (resultErr error) {
	target, err := c.resolveTopologyTarget(batch, offendingKey, cut)
	if err != nil {
		return err
	}
	if target.deferRecycle {
		// On success commitPrimaryStructural advances both authorities.
		// If planning aborts, finish the pre-split checkpoint instead.
		defer func() {
			generation := c.committer.DurableGeneration()
			if c.PersistenceError() == nil && generation > c.journal.BaseGeneration() {
				if err := c.completePhysicalDurabilityLocked(generation); err != nil {
					resultErr = errors.Join(resultErr, err)
				}
			}
		}()
	}

	var path filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(
		&path, target.pathState, offendingKey, target.routeForPath,
	); err != nil {
		return err
	}
	defer path.Release()
	if c.batchSplitScratch == nil {
		c.batchSplitScratch = new(primaryBatchSplitScratch)
	}
	scratch := c.batchSplitScratch
	defer resetPrimaryBatchSplitScratch(scratch)

	var volatileLease storeio.PageLease
	rows, err := c.loadTopologyRows(&target, &path, scratch, &volatileLease)
	if err != nil {
		return err
	}
	if rows.typed != nil {
		defer splitRowsPool.Put(rows.typed)
	}
	if rows.hasVolatile {
		defer volatileLease.Release()
	}
	if !target.run && c.isColumnar() {
		defer clear(rows.prospective)
	}

	floorPlan, fitSingle, err := c.planTopologyFloors(&target, &rows, scratch)
	if err != nil || fitSingle {
		return err
	}
	var pair [2]uint16
	localIDs, ok := primaryBatchTopologyLocalIDs(pair[:0],
		rows.currentLeaves, rows.currentLeaves[rows.sourceIndex].localID, len(floorPlan.floors),
	)
	if !ok {
		// A batch topology can need more identities than the current tablet can
		// provide even though the triggering leaf itself is still splittable. Use
		// the same bounded content-equivalent spill as the single-write path,
		// then let the caller re-plan the untouched logical batch against the new
		// generation. Keeping this one structural publication separate preserves
		// the batch's journal and content-atomicity contract.
		return c.spillPrimaryBatchTopologyTablet(
			target.state, &path, rows.currentLeaves, target.absorb,
		)
	}
	placement, err := c.planTopologyPlacement(&target, &path, &rows, &floorPlan, scratch, localIDs)
	if placement.spilled || err != nil {
		return err
	}

	tabletID := path.tabletID()
	generation := target.state.root.Generation + 1
	c.absorbOverlayOnStructural = target.absorb && c.overlay().pendingBucket(target.route.Bucket)
	c.absorbOverlayStructuralSingle = c.absorbOverlayOnStructural && c.overlay().bucketCount.Load() > 1
	c.absorbOverlayStructuralBucket = target.route.Bucket
	c.absorbOverlayStructuralPendingParent = target.pendingParentSplit
	c.absorbOverlayStructuralVolatile = target.pendingVolatileRef
	c.orderSplitHeader = target.absorb && c.canSplitIndexedOverlay() && c.journalPowerSafe
	defer func() { c.orderSplitHeader = false }()
	// This split redistributes existing rows without applying the pending
	// batch. Only a successful content-preserving generation can bridge it.
	var capture *storeio.ImageSplit
	if c.isColumnar() && !target.absorb && !c.journalReplaying && !c.journalBypass {
		capture = c.imageSplit.Load()
		if capture != nil {
			capture.Capture(c.journal, target.state.root.Generation)
		}
	}
	err = c.commitPrimaryStructural(
		target.state, &path, structuralSplit,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			unchanged, prepErr := c.prepareTopologyExactContribution(
				tx, &target, &path, &rows, &floorPlan, &placement, localIDs,
			)
			if prepErr != nil {
				return nil, nil, nil, prepErr
			}
			encoded, encErr := c.encodeTopologyLeaves(
				tx, generation, tabletID, &target, &rows, &floorPlan, localIDs, scratch, unchanged,
			)
			if encErr != nil {
				return nil, nil, nil, encErr
			}
			return buildTopologyCommitResult(
				tabletID, &target, &path, &rows, &floorPlan, &placement, localIDs, encoded, scratch,
			)
		},
	)
	if err != nil {
		c.absorbOverlayOnStructural = false
		c.absorbOverlayStructuralSingle = false
		c.absorbOverlayStructuralBucket = 0
		c.absorbOverlayStructuralPendingParent = false
		c.absorbOverlayStructuralVolatile = storeio.PageRef{}
		return err
	}
	if capture != nil {
		c.confirmImageSplit(capture, generation)
	}
	c.coalesceInlineAfterWriteLocked()
	return nil
}
