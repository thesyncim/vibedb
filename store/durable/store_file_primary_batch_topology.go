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
		typed = splitRowsPool.Get()
		defer splitRowsPool.Put(typed)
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
