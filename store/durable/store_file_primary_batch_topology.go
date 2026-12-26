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

// prepareTopology splits the leaf of offendingKey for batch or, without one,
// for the rows that wait for it. cut has the leaves of such a run, unless they
// are still to be planned.
func (c *Table) prepareTopology(batch *WriteBatch, offendingKey []byte, cut *runCut) (resultErr error) {
	if len(offendingKey) == 0 {
		return storeio.ErrInvalidWrite
	}
	// Without a batch the waiting rows of the leaf are what fills it. The
	// caller owns their fold.
	run := batch == nil
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return ErrClosed
	}
	route, err := c.currentPrimaryResidentRoute(state, offendingKey)
	if err != nil {
		return err
	}
	if cut != nil && cut.route.Ref != route.Ref {
		cut = nil
	}
	absorb := run || c.canAbsorbOverlayIntoBatchTopology(route.Bucket)
	if !absorb {
		// A structural transaction rebuilds sealed parent pages. Materialize every
		// deferred leaf first, then derive the topology from that exact published cut.
		deferRecycle := c.syncJournalLane() && c.checkpointGroup.Load() == nil &&
			!c.journalReplaying && !c.journalBypass && c.journalEnabled()
		c.deferTopologyRecycle = deferRecycle
		flushErr := c.flushPendingForStructural()
		c.deferTopologyRecycle = false
		if flushErr != nil {
			return flushErr
		}
		if deferRecycle {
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
		state = c.state.Load()
		if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
			return ErrClosed
		}
		route, err = c.currentPrimaryResidentRoute(state, offendingKey)
		if err != nil {
			return err
		}
	}
	leafIndex := -1
	if !run {
		if err := c.planPrimaryBatch(state, batch); err != nil {
			return err
		}
		for at := range c.batchPrimaryLeaves {
			if c.batchPrimaryLeaves[at].resident.Bucket == route.Bucket {
				leafIndex = at
				break
			}
		}
		if leafIndex < 0 {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
	}

	var path filePrimaryMutationPath
	pendingParentSplit := absorb && len(c.primaryPendingParents) == 1 &&
		c.primaryPendingParents[0].resident.Bucket == route.Bucket &&
		!c.primaryExactActive() && !c.isColumnar() &&
		!primarySlotGeometryMaintained(state.root)
	routeForPath := route
	pathState := state
	var pendingVolatileRef storeio.PageRef
	if pendingParentSplit {
		routeForPath = c.primaryPendingParents[0].resident
		pendingVolatileRef = c.primaryPendingParents[0].volatileRef
		if base := c.primaryCheckpointBaseState(); base != nil {
			pathState = base
		}
	}
	if err := c.acquirePrimaryRoutingPath(
		&path, pathState, offendingKey, routeForPath,
	); err != nil {
		return err
	}
	defer path.Release()
	if c.batchSplitScratch == nil {
		c.batchSplitScratch = new(primaryBatchSplitScratch)
	}
	scratch := c.batchSplitScratch
	defer func() {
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
	}()
	currentLeaves, err := c.enumerateRewriteLeaves(&path, scratch)
	if err != nil {
		return err
	}
	sourceIndex := structuralIndexOfBucket(currentLeaves, route.Bucket)
	if sourceIndex < 0 {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}

	var typed *columnarSplitRows
	var baseRows []storeio.CommonPrimaryLeafRecord
	if cut != nil {
		// Its leaves are encoded already.
	} else if c.isColumnar() {
		typed = splitRowsPool.Get().(*columnarSplitRows)
		defer typed.release()
		err = c.loadColumnarSplit(typed, &path.leafLease, route.Bucket)
		baseRows = typed.records
		if err != nil {
			return err
		}
	} else {
		sourceHeader := path.leafLease.Header()
		sourcePayload := path.leafLease.Payload()
		if pendingParentSplit {
			volatileLease, vErr := c.cache.Acquire(pendingVolatileRef)
			if vErr != nil {
				return vErr
			}
			defer volatileLease.Release()
			sourceHeader = volatileLease.Header()
			sourcePayload = volatileLease.Payload()
		}
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
			sourceHeader, sourcePayload, c.storeID, route.Bucket,
		)
		if !ok {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		baseRows, err = stripe.RenderRecordsWithScratch(
			c.primaryLeafMutationScratch,
		)
		if err != nil {
			return err
		}
	}
	var slots [storeio.CommonPrimaryLeafWideSlots]uint8
	var prospective []storeio.CommonPrimaryLeafRecord
	stored, planned := baseRows, false
	if cut != nil {
	} else if run {
		if c.structuralRows, err = c.overlay().mergeBucketRows(
			c.structuralRows[:0], baseRows, route.Bucket, state.root.Generation,
		); err != nil {
			return err
		}
		baseRows, prospective = c.structuralRows, c.structuralRows
	} else if absorb {
		baseRows = slices.Grow(baseRows, storeio.CommonPrimaryLeafWideSlots)
		appliedRows, applyErr := c.overlay().applyBucket(
			baseRows, route.Bucket, state.root.Generation,
		)
		if applyErr != nil {
			return applyErr
		}
		baseRows = appliedRows
		if c.primaryExactActive() {
			if len(baseRows) > len(slots) {
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			for i := range baseRows {
				slots[i] = baseRows[i].Slot
			}
		}

	}
	if !run {
		var applied int
		prospective, applied, err = c.mergePrimaryBatchLeafRows(
			baseRows, &c.batchPrimaryLeaves[leafIndex], c.structuralRows[:0],
		)
		if err != nil {
			return err
		}
		if applied == 0 || len(prospective) == 0 {
			// Deletes can shrink a leaf and never require topology preparation. An
			// oversized signal without a live prospective row is an internal drift.
			return storeio.ErrInvalidWrite
		}
		c.structuralRows = prospective
	}

	var cuts, unionKeys [][]byte
	if cut != nil {
	} else if run {
		// Rows that go on after the leaf fill the next leaves. Rows between its
		// rows are followed by more of them, so each leaf gets some room.
		if planned = runAppends(stored, prospective); planned {
			cuts, unionKeys, err = c.planRunCuts(prospective)
		} else {
			cuts, unionKeys, err = c.planPrimaryBatchTopologyCuts(stored, prospective, false)
		}
		if err == nil && len(cuts) == 0 {
			return nil // The rows fit one leaf, so the fold needs no help.
		}
	} else if c.isColumnar() {
		defer clear(prospective)
		cuts, unionKeys, err = c.planColumnarPrimaryBatchTopologyCuts(typed, baseRows, prospective)
	} else {
		cuts, unionKeys, err = c.planPrimaryBatchTopologyCuts(
			baseRows, prospective, c.primaryBatchMaintainOverlaySlots(state.root),
		)
	}
	if err != nil {
		return err
	}
	if cut == nil && len(cuts) == 0 && len(unionKeys) > 1 {
		// The final image still fits, but its leaf has the largest extent and
		// is split early. Rows past the end of the leaf start the new one.
		var cut []byte
		if last := len(baseRows) - 1; last >= 0 {
			tail := primaryBatchTopologyLowerBound(prospective, 0, baseRows[last].Key)
			if tail == last && tail+1 < len(prospective) {
				cut = prospective[tail+1].Key
			}
		}
		if cut == nil {
			cut = unionKeys[len(unionKeys)/2]
			c.primaryBalancedTopologyCuts.Add(1)
		}
		var singleCut [1][]byte
		singleCut[0] = cut
		cuts = singleCut[:]
	}
	if cut == nil && len(cuts) == 0 {
		// The planner found no legal subdivision, so one row cannot fit any
		// leaf extent.
		return fmt.Errorf(
			"%w: primary row %q cannot fit one leaf",
			ErrDocumentTooLarge, prospective[0].Key,
		)
	}

	floors := scratch.floors[:]
	var fenceArena []byte
	if cut != nil {
		floors = cut.floors
	} else if len(cuts) != 1 {
		floors = slices.Grow(scratch.multiFloors[:0], len(cuts)+1)[:len(cuts)+1]
		scratch.multiFloors = floors
		totalFenceBytes := 0
		for _, c := range cuts {
			totalFenceBytes += len(c)
		}
		if totalFenceBytes > 0 {
			if cap(scratch.multiFenceArena) < totalFenceBytes {
				scratch.multiFenceArena = make([]byte, 0, totalFenceBytes)
			}
			fenceArena = scratch.multiFenceArena[:0]
		}
	}
	floors[0] = currentLeaves[sourceIndex].fence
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
			return storeio.ErrInvalidWrite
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
		floor, err = storeio.ShortestPrimaryFence(
			floor, unionKeys[position-1], cut,
		)
		if err != nil {
			return err
		}
		floors[at+1] = floor
	}
	if len(cuts) != 1 && fenceArena != nil {
		scratch.multiFenceArena = fenceArena
	}

	var pair [2]uint16
	localIDs, ok := primaryBatchTopologyLocalIDs(pair[:0],
		currentLeaves, currentLeaves[sourceIndex].localID, len(floors),
	)
	if !ok {
		// A batch topology can need more identities than the current tablet can
		// provide even though the triggering leaf itself is still splittable. Use
		// the same bounded content-equivalent spill as the single-write path,
		// then let the caller re-plan the untouched logical batch against the new
		// generation. Keeping this one structural publication separate preserves
		// the batch's journal and content-atomicity contract.
		return c.spillPrimaryBatchTopologyTablet(
			state, &path, currentLeaves, absorb,
		)
	}
	// A two-way batch cut uses the scalar localized representation. Larger cuts
	// can use the bounded one-anchor partition representation when its exact
	// compressed fence geometry admits every output leaf; all other geometry
	// keeps the complete-tablet fallback below.
	var localizedPlan storeio.GlobalTabletCatalogLeafSplitPlan
	var localizedPartitionPlan storeio.GlobalTabletCatalogLeafPartitionPlan
	isLocalized := false
	isPartitionLocalized := false
	if !path.directLeaf && len(floors) == 2 {
		localizedPlan, err = path.tablet.PlanLeafSplit(
			&path.anchor, path.leafRoute, floors[1],
		)
		if err != nil {
			return err
		}
		isLocalized = !localizedPlan.RequiresTabletRebuild()
	} else if !path.directLeaf && len(floors) > 2 {
		localizedPartitionPlan, err = path.tablet.PlanLeafPartition(
			&path.anchor, path.leafRoute, floors[1:],
		)
		if err != nil {
			return err
		}
		isPartitionLocalized = !localizedPartitionPlan.RequiresTabletRebuild()
		isLocalized = isPartitionLocalized
	}
	finalLeafCount := len(currentLeaves) - 1 + len(floors)
	if finalLeafCount > storeio.TabletLocalIdentityLocalCount ||
		(finalLeafCount+storeio.SegmentedTabletRouterRowsPerPage-1)/
			storeio.SegmentedTabletRouterRowsPerPage >
			storeio.SegmentedTabletRouterMaxPages {
		// The K-way replacement may exhaust either the local-ID namespace or
		// the bounded anchor-page geometry. Spill two trailing leaves and retry
		// the exact batch plan after that publication, as structuralSplitPrimaryLeaf
		// does when a single split reaches the same bound.
		return c.spillPrimaryBatchTopologyTablet(
			state, &path, currentLeaves, absorb,
		)
	}

	anchorPages := 0
	retiredAnchors := 0
	if !path.directLeaf {
		retiredAnchors = path.tablet.AnchorCount()
	}
	if isLocalized {
		// The localized stager COWs the selected anchor and allocates one more only
		// when the scalar PlanLeafSplit says the new row needs it. All other anchors remain
		// reachable and are neither staged nor retired.
		anchorPages = 1
		if !isPartitionLocalized && localizedPlan.NeedsNewAnchor() {
			anchorPages++
		}
		retiredAnchors = 1
	} else {
		// Build the identity/fence-only final tablet now. This validates every
		// anchor and root fence arena before commitPrimaryStructural allocates its
		// first page. Physical refs for the K replacement leaves are filled by the
		// transaction stager below.
		geometry := slices.Grow(scratch.routerLeaves[:0], finalLeafCount)[:0]
		for at := range currentLeaves {
			if at != sourceIndex {
				geometry = append(geometry, storeio.SegmentedTabletRouterLeaf{
					LocalID: currentLeaves[at].localID,
					Fence:   currentLeaves[at].fence,
				})
				continue
			}
			for rank := range floors {
				geometry = append(geometry, storeio.SegmentedTabletRouterLeaf{
					LocalID: localIDs[rank], Fence: floors[rank],
				})
			}
		}
		scratch.routerLeaves = geometry
		_, anchorPages, err = storeio.PlanSegmentedTabletRouterAnchors(geometry)
		if errors.Is(err, storeio.ErrSegmentedTabletRouterNoSpace) {
			// Byte-packed fences can exhaust the anchor geometry before the simple
			// leaf-count bound. The macro spill frees bounded routing space without
			// touching the pending logical batch; the outer stage loop then re-plans.
			return c.spillPrimaryBatchTopologyTablet(
				state, &path, currentLeaves, absorb,
			)
		}
		if err != nil {
			return err
		}
	}
	if err := c.preflightPrimaryBatchTopologyCapacity(
		&path, len(floors), anchorPages, retiredAnchors,
	); err != nil {
		return err
	}

	tabletID := path.tabletID()
	generation := state.root.Generation + 1
	c.absorbOverlayOnStructural = absorb && c.overlay().pendingBucket(route.Bucket)
	c.absorbOverlayStructuralSingle = c.absorbOverlayOnStructural && c.overlay().bucketCount.Load() > 1
	c.absorbOverlayStructuralBucket = route.Bucket
	c.absorbOverlayStructuralPendingParent = pendingParentSplit
	c.absorbOverlayStructuralVolatile = pendingVolatileRef
	c.orderSplitHeader = absorb && c.canSplitIndexedOverlay() && c.journalPowerSafe
	defer func() { c.orderSplitHeader = false }()
	// This split redistributes existing rows without applying the pending
	// batch. Only a successful content-preserving generation can bridge it.
	var capture *storeio.ImageSplit
	if c.isColumnar() && !absorb && !c.journalReplaying && !c.journalBypass {
		capture = c.imageSplit.Load()
		if capture != nil {
			capture.Capture(c.journal, state.root.Generation)
		}
	}
	err = c.commitPrimaryStructural(
		state, &path, structuralSplit,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			// Fences partition keyspace, not merely the prospective rows. This is
			// load-bearing for deletes: a row removed by the logical batch still
			// exists in this content-equivalent generation and must land in the
			// range its key routes to.
			// A tail split can retain the complete source bucket and put
			// only future inserts in the new ranges. The encoder assigns
			// slots in key order. Prove identity against the published slots
			// saved before planning, including pending inserts.
			unchanged := false
			if absorb && c.primaryExactActive() {
				unchanged = localIDs[0] == currentLeaves[sourceIndex].localID && (len(baseRows) == 0 || bytes.Compare(baseRows[len(baseRows)-1].Key, floors[1]) < 0)
				for i := range baseRows {
					baseRows[i].Slot = slots[i]
					if int(slots[i]) != i {
						unchanged = false
					}
				}
				if !unchanged {
					bounds := storeio.CommonPrimaryLeafBounds{
						FileEnd: state.fileEnd, NextLogicalID: state.root.NextLogicalID,
						AllocationQuantum: state.root.PageSize,
					}
					if err := c.captureStructuralContribution(&c.structuralExactOld, route.Bucket, nil, bounds, baseRows); err != nil {
						return nil, nil, nil, err
					}
				}
				c.structuralExactOldReady = true
			} else if c.primaryExactActive() {
				// Capture the source bucket's pre-split contribution from
				// the held routing lease, so the commit diffs old against
				// new instead of re-resolving the index. Floor zero reuses
				// the source bucket; the remaining floors are fresh tiles.
				if err := c.captureStructuralOldLocked(
					route.Bucket, path.leafLease.Page(),
					storeio.CommonPrimaryLeafBounds{
						FileEnd:           tx.FileEnd(),
						NextLogicalID:     tx.NextLogicalID(),
						AllocationQuantum: uint32(c.options.PageSize),
					},
				); err != nil {
					return nil, nil, nil, err
				}
				c.structuralExactOldReady = true
			}
			encoded := scratch.refs[:]
			if len(floors) != 2 {
				encoded = slices.Grow(scratch.multiRefs[:0], len(floors))[:len(floors)]
				scratch.multiRefs = encoded
			}
			baseAt := 0
			for rank := range floors {
				baseEnd := len(baseRows)
				if rank+1 < len(floors) {
					baseEnd = primaryBatchTopologyLowerBound(
						baseRows, baseAt, floors[rank+1],
					)
				}
				bucketU, bucketOK := storeio.MakeTabletLocalIdentityBucket(
					tabletID, uint32(localIDs[rank]),
				)
				if !bucketOK {
					return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
				}
				var ref storeio.PageRef
				var encodeErr error
				if cut != nil {
					var image []byte
					if image, encodeErr = cut.seal(c.primaryLeafScratch, rank, generation, storeio.BucketID(bucketU)); encodeErr == nil {
						ref, encodeErr = c.stageStructuralLeaf(tx, storeio.BucketID(bucketU), image)
					}
				} else if typed != nil {
					var extent int
					extent, encodeErr = typed.fit(c, baseRows[baseAt:baseEnd], generation, storeio.BucketID(bucketU))
					if errors.Is(encodeErr, storeio.ErrCommonPrimaryLeafFull) {
						return nil, nil, nil, errors.Join(ErrPrimaryLeafSplitRequired, encodeErr)
					}
					if encodeErr == nil {
						ref, encodeErr = c.stageFittedStructuralLeaf(tx, storeio.BucketID(bucketU), extent, !unchanged)
					}
				} else if planned && baseEnd-baseAt > storeio.CommonPrimaryLeafWideSlots {
					var image []byte
					image, encodeErr = storeio.SealPlannedCompactPrimaryStripe(c.primaryLeafScratch,
						storeio.CommonPrimaryLeafHeader{StoreID: c.storeID, Generation: generation, Bucket: storeio.BucketID(bucketU)},
						c.runPayload(rank), baseEnd-baseAt)
					if encodeErr == nil {
						ref, encodeErr = c.stageFittedStructuralLeaf(tx, storeio.BucketID(bucketU), len(image), false)
					}
				} else {
					ref, encodeErr = c.encodeStructuralLeafExact(tx, generation, storeio.BucketID(bucketU), baseRows[baseAt:baseEnd], !unchanged)
				}
				if encodeErr != nil {
					return nil, nil, nil, encodeErr
				}
				encoded[rank] = ref
				baseAt = baseEnd
			}
			if baseAt != len(baseRows) {
				return nil, nil, nil, storeio.ErrInvalidWrite
			}
			if isPartitionLocalized {
				replacements := slices.Grow(scratch.routerLeaves[:0], len(floors))[:len(floors)]
				scratch.routerLeaves = replacements
				for rank := range floors {
					zone := storeio.BucketZone{}
					if rank == 0 {
						zone = currentLeaves[sourceIndex].zone
					}
					replacements[rank] = storeio.SegmentedTabletRouterLeaf{
						LocalID: localIDs[rank], Fence: floors[rank],
						Ref: encoded[rank], Zone: zone,
					}
				}
				scratch.retired[0] = currentLeaves[sourceIndex].ref
				scratch.partition = primaryLocalizedLeafPartition{
					plan: localizedPartitionPlan, leaves: replacements,
				}
				scratch.split = primaryLocalizedLeafSplit{
					partition: &scratch.partition,
					resident:  route, route: path.leafRoute,
				}
				return nil, scratch.retired[:], &scratch.split, nil
			}
			if isLocalized {
				rightBucketU, bucketOK := storeio.MakeTabletLocalIdentityBucket(
					tabletID, uint32(localIDs[1]),
				)
				if !bucketOK {
					return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
				}
				scratch.retired[0] = currentLeaves[sourceIndex].ref
				scratch.split = primaryLocalizedLeafSplit{
					plan: localizedPlan, resident: route, route: path.leafRoute,
					leftRef: encoded[0], rightRef: encoded[1],
					rightBucket:  storeio.BucketID(rightBucketU),
					rightLocalID: localIDs[1], rightFence: floors[1],
				}
				return nil, scratch.retired[:], &scratch.split, nil
			}

			final := slices.Grow(scratch.finalLeaves[:0], finalLeafCount)[:0]
			for at := range currentLeaves {
				if at != sourceIndex {
					final = append(final, storeio.SegmentedTabletRouterLeaf{
						LocalID: currentLeaves[at].localID,
						Fence:   currentLeaves[at].fence,
						Ref:     currentLeaves[at].ref,
						Zone:    currentLeaves[at].zone,
					})
					continue
				}
				for rank := range floors {
					zone := storeio.BucketZone{}
					if rank == 0 {
						zone = currentLeaves[at].zone
					}
					final = append(final, storeio.SegmentedTabletRouterLeaf{
						LocalID: localIDs[rank], Fence: floors[rank],
						Ref: encoded[rank], Zone: zone,
					})
				}
			}
			scratch.finalLeaves = final
			scratch.retired[0] = currentLeaves[sourceIndex].ref
			return final, scratch.retired[:], nil, nil
		},
	)
	if err != nil {
		c.absorbOverlayOnStructural = false
		c.absorbOverlayStructuralSingle = false
		c.absorbOverlayStructuralBucket = 0
		c.absorbOverlayStructuralPendingParent = false
		c.absorbOverlayStructuralVolatile = storeio.PageRef{}
	} else if capture != nil {
		c.confirmImageSplit(capture, generation)
	}
	if err == nil {
		c.coalesceInlineAfterWriteLocked()
	}
	return err
}

// spillPrimaryBatchTopologyTablet frees local identities for a batch topology
// whose tablet cannot hold the replacement leaves. The macro spill re-encodes
// the tablet's two trailing leaves from their published images under the
// sibling tablet's bucket identities and never marks the row overlay folded,
// so it cannot run while the batch means to absorb a pending overlay: were the
// source leaf one of the two, its acknowledged overlay rows would stay keyed by
// a bucket the router no longer names. Fold the overlay instead and let the
// caller re-plan; the next attempt has nothing to absorb and takes the spill.
func (c *Table) spillPrimaryBatchTopologyTablet(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	currentLeaves []structuralLeaf,
	absorb bool,
) error {
	if absorb {
		path.Release()
		return c.flushPendingForStructural()
	}
	if c.isColumnar() {
		return c.structuralSplitColumnarMacroTablet(state, path, currentLeaves)
	}
	return c.structuralSplitPrimaryMacroTablet(state, path, currentLeaves)
}

// appendPrimaryTopologyKeyBounded grows geometrically but never beyond
// maxCapacity, so planner scratch has an admission bound before the first
// materialization. The planner keeps its existing sort-and-compact pass.
func appendPrimaryTopologyKeyBounded(
	dst [][]byte, key []byte, maxCapacity int,
) ([][]byte, bool) {
	if maxCapacity < len(dst)+1 {
		return dst, false
	}
	if len(dst) == cap(dst) {
		newCapacity := maxCapacity
		if cap(dst) <= maxCapacity/2 {
			newCapacity = max(1, cap(dst)*2)
		}
		if newCapacity < len(dst)+1 {
			return dst, false
		}
		grown := make([][]byte, len(dst), newCapacity)
		copy(grown, dst)
		dst = grown
	}
	return append(dst, key), true
}

// planPrimaryBatchTopologyCuts returns the cut set for a batch topology: the
// canonical cuts, rebalanced by balancePrimaryBatchTopologyCuts when that is
// legal. Every resulting key range is one canonical VCS1 span for both the
// currently published rows and the prospective post-batch rows.
func (c *Table) planPrimaryBatchTopologyCuts(
	current, prospective []storeio.CommonPrimaryLeafRecord,
	maintainSlots bool,
) (cuts, unionKeys [][]byte, err error) {
	cuts, unionKeys, err = c.planPrimaryBatchTopologyCanonicalCuts(
		current, prospective, maintainSlots,
	)
	if err != nil || len(cuts) == 0 {
		return cuts, unionKeys, err
	}
	if balanced, ok := c.balancePrimaryBatchTopologyCuts(
		current, prospective, cuts, unionKeys, maintainSlots,
	); ok {
		c.primaryBalancedTopologyCuts.Add(1)
		return balanced, unionKeys, nil
	}
	return cuts, unionKeys, nil
}

// primaryBatchTopologyStarts is the canonical span planner for the selected
// leaf geometry.
func (c *Table) primaryBatchTopologyStarts(
	dst []int, rows []storeio.CommonPrimaryLeafRecord, maintainSlots bool,
) ([]int, error) {
	if maintainSlots {
		return storeio.AppendCommonPrimaryUnifiedLeafStarts(
			dst, c.primaryUnifiedBuilder, c.storeID, rows,
		)
	}
	return storeio.AppendCommonPrimaryCompactLeafStarts(
		dst, c.primaryUnifiedBuilder, c.storeID, rows,
	)
}

// planPrimaryBatchTopologyCanonicalCuts refines a shared cut set until every
// resulting key range is one canonical VCS1 span for both the currently
// published rows and the prospective post-batch rows. Planning only the latter
// is insufficient: a delete or a size-changing replacement can remove the
// compression context that made the content-equivalent intermediate fit.
// Planning only the former fails symmetrically for inserts and growth.
func (c *Table) planPrimaryBatchTopologyCanonicalCuts(
	current, prospective []storeio.CommonPrimaryLeafRecord,
	maintainSlots bool,
) (cuts, unionKeys [][]byte, err error) {
	planStarts := func(
		dst []int, rows []storeio.CommonPrimaryLeafRecord,
	) ([]int, error) {
		return c.primaryBatchTopologyStarts(dst, rows, maintainSlots)
	}
	// The sparse-empty case is important enough to keep direct: the prospective
	// image is already strictly sorted and its canonical spans are self-validating.
	// There is no current content for another dataset's cuts to subdivide, so a
	// second complete planner pass could not refine the answer.
	if len(current) == 0 {
		unionKeys = slices.Grow(c.topologyUnionKeys[:0], len(prospective))[:len(prospective)]
		for at := range prospective {
			unionKeys[at] = prospective[at].Key
		}
		c.topologyUnionKeys = unionKeys
		starts, planErr := planStarts(
			slices.Grow(c.topologyStarts[:0], len(prospective))[:0], prospective,
		)
		c.topologyStarts = starts
		if planErr != nil {
			for at := range prospective {
				_, singleErr := planStarts(nil, prospective[at:at+1])
				if singleErr != nil {
					return nil, nil, fmt.Errorf(
						"%w: primary row %q cannot fit one leaf: %v",
						ErrDocumentTooLarge, prospective[at].Key, singleErr,
					)
				}
			}
			return nil, nil, planErr
		}
		cuts = slices.Grow(c.topologyCuts[:0], max(0, len(starts)-1))[:0]
		for at := 1; at < len(starts); at++ {
			cuts = append(cuts, prospective[starts[at]].Key)
		}
		c.topologyCuts = cuts
		return cuts, unionKeys, nil
	}

	maxInt := int(^uint(0) >> 1)
	if len(current) > maxInt-len(prospective) {
		return nil, nil, storeio.ErrInvalidWrite
	}
	keyCapacity := len(current) + len(prospective)
	if keyCapacity == 0 || keyCapacity > maxInt/2 {
		return nil, nil, storeio.ErrInvalidWrite
	}
	unionKeys = slices.Grow(c.topologyUnionKeys[:0], keyCapacity)[:0]
	for i, j := 0, 0; i < len(current) || j < len(prospective); {
		var key []byte
		switch {
		case i == len(current):
			key = prospective[j].Key
			j++
		case j == len(prospective):
			key = current[i].Key
			i++
		default:
			cmp := bytes.Compare(current[i].Key, prospective[j].Key)
			switch {
			case cmp < 0:
				key = current[i].Key
				i++
			case cmp > 0:
				key = prospective[j].Key
				j++
			default:
				key = current[i].Key
				i++
				j++
			}
		}
		if len(unionKeys) == 0 || !bytes.Equal(unionKeys[len(unionKeys)-1], key) {
			unionKeys = append(unionKeys, key)
		}
	}
	c.topologyUnionKeys = unionKeys
	if len(unionKeys) == 0 {
		return nil, nil, storeio.ErrInvalidWrite
	}

	starts := slices.Grow(c.topologyStarts[:0], max(len(current), len(prospective)))[:0]
	cuts = c.topologyCuts[:0]
	datasets := [...]struct {
		rows        []storeio.CommonPrimaryLeafRecord
		prospective bool
	}{
		{rows: current},
		{rows: prospective, prospective: true},
	}
	additions := c.topologyAdditions[:0]
	for {
		before := len(cuts)
		additions = additions[:0]
		for _, dataset := range datasets {
			at := 0
			for rangeIndex := 0; rangeIndex <= len(cuts); rangeIndex++ {
				end := len(dataset.rows)
				if rangeIndex < len(cuts) {
					end = primaryBatchTopologyLowerBound(
						dataset.rows, at, cuts[rangeIndex],
					)
				}
				if end > at {
					starts, err = planStarts(starts[:0], dataset.rows[at:end])
					c.topologyStarts = starts
					if err != nil {
						if dataset.prospective {
							for rowAt := at; rowAt < end; rowAt++ {
								_, singleErr := planStarts(
									nil, dataset.rows[rowAt:rowAt+1],
								)
								if singleErr != nil {
									return nil, nil, fmt.Errorf(
										"%w: primary row %q cannot fit one leaf: %v",
										ErrDocumentTooLarge,
										dataset.rows[rowAt].Key, singleErr,
									)
								}
							}
						}
						return nil, nil, err
					}
					for startAt := 1; startAt < len(starts); startAt++ {
						var inserted bool
						additions, inserted = appendPrimaryTopologyKeyBounded(
							additions,
							dataset.rows[at+starts[startAt]].Key,
							keyCapacity,
						)
						if !inserted {
							return nil, nil, storeio.ErrInvalidWrite
						}
					}
				}
				at = end
			}
		}
		for _, addition := range additions {
			var appended bool
			cuts, appended = appendPrimaryTopologyKeyBounded(
				cuts, addition, 2*keyCapacity,
			)
			if !appended {
				return nil, nil, storeio.ErrInvalidWrite
			}
		}
		slices.SortFunc(cuts, bytes.Compare)
		cuts = slices.CompactFunc(cuts, bytes.Equal)
		c.topologyCuts = cuts
		c.topologyAdditions = additions
		if len(cuts) == before {
			break
		}
		if len(cuts) >= len(unionKeys) {
			return nil, nil, storeio.ErrInvalidWrite
		}
	}
	return cuts, unionKeys, nil
}

// primaryBatchTopologyRowWeight approximates one row's share of an encoded
// leaf: its key, its inline value or overflow descriptor, and a fixed
// per-row directory charge. It only positions candidate cuts; the canonical
// planner remains the sole judge of whether a range fits.
func primaryBatchTopologyRowWeight(row *storeio.CommonPrimaryLeafRecord) uint64 {
	const rowOverhead = 8
	value := len(row.Value.Inline)
	if row.Value.IsOverflow() {
		value = storeio.PageRefSize
	}
	return uint64(len(row.Key)+value) + rowOverhead
}

// balancePrimaryBatchTopologyCuts replaces the canonical cut set with the same
// number of cuts placed at equal-weight quantiles of the union keys.
//
// The canonical fixed point cuts each range at a prefix that fills its leaf.
// That is the right density for append-shaped batches, whose later rows
// keep arriving beyond the last leaf. For any other batch it leaves the left
// range at its hard cap, so the next key routed into it splits again: one
// structural split, with its checkpoints and syncs, per insert. Equal-weight
// ranges leave every output leaf room to absorb later inserts.
//
// canonical supplies the range count and stays the fallback. Append-shaped
// batches (at least one new key, and every new key beyond the current leaf's
// last row) keep it unchanged, as does the 256-slot geometry. Every balanced range must be exactly one canonical span for both
// the current and the prospective rows under the same planner, which is the
// invariant the canonical cuts satisfy; otherwise ok is false and the caller
// keeps the canonical cuts. The result reuses writer-owned scratch.
func (c *Table) balancePrimaryBatchTopologyCuts(
	current, prospective []storeio.CommonPrimaryLeafRecord,
	canonical, unionKeys [][]byte, maintainSlots bool,
) (cuts [][]byte, ok bool) {
	if len(canonical) == 0 || len(current) == 0 ||
		len(unionKeys) < 2 {
		return nil, false
	}
	// Merge once: weigh every union key by the larger of its current and
	// prospective row, and note whether any new key precedes the current
	// leaf's last row. A batch with no new key at all (replacements that grow
	// rows in place) is not append-shaped: its growth lands inside the leaf.
	weights := slices.Grow(c.topologyWeights[:0], len(unionKeys))[:0]
	last := current[len(current)-1].Key
	appendShaped := true
	newKeys := 0
	var total uint64
	for i, j := 0, 0; i < len(current) || j < len(prospective); {
		var weight uint64
		switch {
		case j == len(prospective):
			weight = primaryBatchTopologyRowWeight(&current[i])
			i++
		case i == len(current):
			weight = primaryBatchTopologyRowWeight(&prospective[j])
			j++
			newKeys++
		default:
			switch cmp := bytes.Compare(current[i].Key, prospective[j].Key); {
			case cmp < 0:
				weight = primaryBatchTopologyRowWeight(&current[i])
				i++
			case cmp > 0:
				if bytes.Compare(prospective[j].Key, last) < 0 {
					appendShaped = false
				}
				newKeys++
				weight = primaryBatchTopologyRowWeight(&prospective[j])
				j++
			default:
				weight = max(
					primaryBatchTopologyRowWeight(&current[i]),
					primaryBatchTopologyRowWeight(&prospective[j]),
				)
				i++
				j++
			}
		}
		weights = append(weights, weight)
		total += weight
	}
	c.topologyWeights = weights
	if appendShaped && newKeys != 0 || len(weights) != len(unionKeys) {
		return nil, false
	}

	// Cut rank r starts at the first union key whose preceding weight reaches
	// r/K of the total, keeping at least one union key in every range.
	ranges := len(canonical) + 1
	cuts = slices.Grow(c.topologyBalancedCuts[:0], len(canonical))[:0]
	var prefix uint64
	at, previous := 0, 0
	for rank := 1; rank < ranges; rank++ {
		target := total / uint64(ranges) * uint64(rank)
		for at < len(unionKeys) && (at <= previous || prefix < target) {
			prefix += weights[at]
			at++
		}
		previous = at
		if at > len(unionKeys)-(ranges-rank) {
			c.topologyBalancedCuts = cuts
			return nil, false
		}
		cuts = append(cuts, unionKeys[at])
	}
	c.topologyBalancedCuts = cuts
	if slices.EqualFunc(cuts, canonical, bytes.Equal) {
		return nil, false
	}
	for _, rows := range [...][]storeio.CommonPrimaryLeafRecord{current, prospective} {
		first := 0
		for rangeIndex := 0; rangeIndex <= len(cuts); rangeIndex++ {
			end := len(rows)
			if rangeIndex < len(cuts) {
				end = primaryBatchTopologyLowerBound(rows, first, cuts[rangeIndex])
			}
			if end > first {
				if !c.fitsSinglePrimaryLeaf(rows[first:end], maintainSlots) {
					return nil, false
				}
			}
			first = end
		}
	}
	return cuts, true
}

func (c *Table) fitsSinglePrimaryLeaf(
	rows []storeio.CommonPrimaryLeafRecord, maintainSlots bool,
) bool {
	if len(rows) == 0 {
		return true
	}
	if !maintainSlots {
		starts, err := c.primaryBatchTopologyStarts(
			c.topologyStarts[:0], rows, false,
		)
		c.topologyStarts = starts
		return err == nil && len(starts) == 1
	}
	if len(rows) > storeio.CommonPrimaryLeafWideSlots {
		return false
	}
	placeCompactSlots(rows)
	_, err := storeio.EncodeBestCompactPrimaryStripe(
		c.primaryLeafScratch,
		storeio.CommonPrimaryLeafHeader{
			StoreID: c.storeID, Generation: 1, Bucket: 1,
		},
		c.storeID, rows, c.primaryUnifiedBuilder,
	)
	return err == nil
}

func primaryBatchTopologyLowerBound(
	rows []storeio.CommonPrimaryLeafRecord, first int, key []byte,
) int {
	lo, hi := first, len(rows)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if bytes.Compare(rows[mid].Key, key) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func primaryBatchTopologyLocalIDs(result []uint16,
	current []structuralLeaf, source uint16, count int,
) ([]uint16, bool) {
	if count < 1 || count > storeio.TabletLocalIdentityLocalCount {
		return nil, false
	}
	var used [storeio.TabletLocalIdentityLocalCount / 64]uint64
	for at := range current {
		id := current[at].localID
		used[id>>6] |= uint64(1) << (id & 63)
	}
	result = slices.Grow(result[:0], count)[:count]
	result[0] = source
	at := 1
	for id := 0; id < storeio.TabletLocalIdentityLocalCount && at < count; id++ {
		if used[id>>6]&(uint64(1)<<uint(id&63)) != 0 {
			continue
		}
		result[at] = uint16(id)
		used[id>>6] |= uint64(1) << uint(id&63)
		at++
	}
	return result, at == count
}

// preflightPrimaryBatchTopologyCapacity proves the K-way primary topology fits
// the fixed transaction and retirement arenas before its stager writes a leaf.
// Exact-index and free-log staging retain their own complete bounded checks in
// commitPrimaryStructural; option normalization guarantees those maxima fit the
// same transaction reservation.
func (c *Table) preflightPrimaryBatchTopologyCapacity(
	path *filePrimaryMutationPath,
	newLeaves, stagedAnchors, retiredAnchors int,
) error {
	// K leaves, the staged anchor COW set, locator, tablet root, catalog leaf,
	// optional branch, and the global primary root. The retirement set mirrors
	// the actual localized or full-tablet replacement rather than charging the
	// whole live anchor set to a localized split.
	pages := newLeaves + stagedAnchors + 4
	retirements := 1 + retiredAnchors + 4
	if path.hasBranch {
		pages++
		retirements++
	}
	if pages > c.options.maxTransactionPages {
		return fmt.Errorf(
			"%w: primary topology needs %d of %d transaction pages",
			storeio.ErrTooManyPages, pages, c.options.maxTransactionPages,
		)
	}
	if retirements > cap(c.retireScratch) ||
		retirements > c.options.MaxRetiredExtents {
		return fmt.Errorf(
			"%w: primary topology needs %d retirement slots",
			storeio.ErrRetiredExtentCapacity, retirements,
		)
	}
	return nil
}

// Reuse one anchor's leaf descriptors and flattened fences while the writer
// holds the mutation path. Wider routers retain the general allocation path.
func (c *Table) enumerateRewriteLeaves(path *filePrimaryMutationPath, scratch *primaryBatchSplitScratch) ([]structuralLeaf, error) {
	if path.directLeaf {
		if cap(scratch.leaves) == 0 {
			scratch.leaves = make([]structuralLeaf, 1)
		}
		scratch.leaves[0] = structuralLeaf{bucket: path.leafRoute.Bucket, ref: path.leafRoute.Ref}
		return scratch.leaves[:1], nil
	}
	anchorCount := path.tablet.AnchorCount()
	needLeaves := min(
		anchorCount*storeio.SegmentedTabletRouterRowsPerPage,
		storeio.TabletLocalIdentityLocalCount,
	)
	if anchorCount == 1 {
		count := path.anchor.Count()
		needLeaves = min(storeio.SegmentedTabletRouterRowsPerPage, max(16, count*2))
	}
	if cap(scratch.leaves) < needLeaves {
		scratch.leaves = make([]structuralLeaf, needLeaves)
	}
	needArena := anchorCount * storeio.SegmentedTabletRouterAnchorPageBytes
	if cap(scratch.arena) < needArena {
		scratch.arena = make([]byte, 0, needArena)
	}
	return c.enumerateTabletLeavesInto(&path.tablet, scratch)
}
