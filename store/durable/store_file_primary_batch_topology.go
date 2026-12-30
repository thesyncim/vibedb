package durable

import (
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/pkg/storeio"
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
	pendingVolatileRef storeio.PageRef
	leafIndex          int32
	run                bool
	absorb             bool
	deferRecycle       bool
	pendingParentSplit bool
}

type topologyRows struct {
	currentLeaves []structuralLeaf
	typed         *columnarSplitRows
	baseRows      []storeio.CommonPrimaryLeafRecord
	stored        []storeio.CommonPrimaryLeafRecord
	prospective   []storeio.CommonPrimaryLeafRecord
	slots         [storeio.CommonPrimaryLeafWideSlots]uint8
	sourceIndex   int32
	planned       bool
	hasVolatile   bool
}

type topologyFloors struct {
	floors [][]byte
}

type topologyPlacement struct {
	finalLeafCount       int32
	anchorPages          int32
	retiredAnchors       int32
	localizedPlan        storeio.GlobalTabletCatalogLeafSplitPlan
	localizedPartPlan    storeio.GlobalTabletCatalogLeafPartitionPlan
	isLocalized          bool
	isPartitionLocalized bool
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

	final := slices.Grow(scratch.finalLeaves[:0], int(placement.finalLeafCount))[:0]
	for at := range rows.currentLeaves {
		if at != int(rows.sourceIndex) {
			final = append(final, structuralRouterLeaf(rows.currentLeaves[at]))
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
	if err := c.acquirePrimaryRoutingPath(&path, target.pathState, offendingKey, target.routeForPath); err != nil {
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
	localIDs, ok := primaryBatchTopologyLocalIDs(pair[:0], rows.currentLeaves, rows.currentLeaves[rows.sourceIndex].localID, len(floorPlan.floors))
	if !ok {
		// A batch topology can need more identities than the current tablet can
		// provide even though the triggering leaf itself is still splittable. Use
		// the same bounded content-equivalent spill as the single-write path,
		// then let the caller re-plan the untouched logical batch against the new
		// generation. Keeping this one structural publication separate preserves
		// the batch's journal and content-atomicity contract.
		return c.spillPrimaryBatchTopologyTablet(target.state, &path, rows.currentLeaves, target.absorb)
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
		if capture = c.imageSplit.Load(); capture != nil {
			capture.Capture(c.journal, target.state.root.Generation)
		}
	}
	err = c.commitPrimaryStructural(
		target.state, &path, structuralSplit,
		func(tx *storeio.WriteTransaction) ([]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef, *primaryLocalizedLeafSplit, error) {
			unchanged, prepErr := c.prepareTopologyExactContribution(tx, &target, &path, &rows, &floorPlan, &placement, localIDs)
			if prepErr != nil {
				return nil, nil, nil, prepErr
			}
			encoded, encErr := c.encodeTopologyLeaves(tx, generation, tabletID, &target, &rows, &floorPlan, localIDs, scratch, unchanged)
			if encErr != nil {
				return nil, nil, nil, encErr
			}
			return buildTopologyCommitResult(tabletID, &target, &path, &rows, &floorPlan, &placement, localIDs, encoded, scratch)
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
