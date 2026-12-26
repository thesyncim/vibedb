package durable

import (
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// Checkpoint-fold placement admission.
//
// The deferred-canonical lanes (buffered-visible and the journal-backed
// synchronous lane) keep every rewritten leaf and every out-of-line value page
// of the buffered window as a page-cache frame at
// storeio.UnfencedDirtyGeneration: no durability mark releases it. A
// checkpoint folds the window in one transaction. That transaction stages a
// durable copy of every buffered extent and every distinct parent page above
// them, then the catalog root, the exact-index pages and the free log. The
// buffered originals stay dirty until it publishes, so the fold needs about as
// many extents again as the window holds.
//
// Admission therefore has to keep the fold placeable. Room for an extent is
// placement, not bytes: an extent is one contiguous run inside a single
// MaxPageSize zone, and the free quanta left beside dirty extents across many
// zones add up to bytes but not to a 48 KiB leaf. The bound is the count of
// zones that hold no dirty frame (storeio.PageCache.DirtyPlacement): an extent
// longer than one quantum takes at most one of them, whatever its length and
// order, and single-quantum extents fill zones that already hold dirty frames
// before they take one, so s of them take at most ceil(s/zoneSlots). Value
// pages and free-log pages are charged that way. A buffered leaf is charged a
// zone even when it is one quantum: the fold re-encodes it, and the copy can
// be longer.
//
// Every writer that adds frames to the buffered window checks
// ensurePrimaryFoldPlacementLocked before admitting anything. When the fold
// after the write would not fit, the one relief is a checkpoint of the window,
// or ErrCheckpointGroupPressure where the checkpoint group owns that decision.
// When nothing is buffered or awaiting a flush, the write itself is the
// smallest window there is and is admitted; if the cache cannot place it, the
// reservation's own refusal names what holds the zones. The row overlay owns
// no frames, but the same fold renders its buckets, so it grows on top of a
// pending window only while primaryOverlayFoldFitsLocked holds; otherwise the
// caller treats it as overlay pressure and folds. A fold that still meets a
// full cache while published cuts await their flush drains them and retries
// once (materializePrimaryParentsLocked).

const (
	// primaryFoldParentLevels is the parent pages one leaf can add to a fold:
	// its anchor, tablet, catalog and branch.
	primaryFoldParentLevels = 4
	// primaryFoldTabletParents bounds the parent pages any number of one
	// tablet's leaves add to a fold: its anchors, tablet, catalog and branch.
	primaryFoldTabletParents = storeio.SegmentedTabletRouterMaxPages + 3
	// primaryFoldLeasedZones covers the clean parent pages the fold holds
	// leased while it allocates (a tablet and its anchor at most). A pinned
	// clean frame keeps its zone from taking a full-length extent.
	primaryFoldLeasedZones = 2
	// primaryFoldPromotionPages is what promoting a direct-leaf root to a
	// catalog stages besides the leaf: an anchor, a locator, a tablet route and
	// the catalog root.
	primaryFoldPromotionPages = 4
	// primaryFoldTailLineagePages is what folding a tail-split lineage stages
	// besides its leaves: a locator, an anchor and a tablet route.
	primaryFoldTailLineagePages = 3
)

// primaryFoldWrite describes what one write adds to the buffered window.
type primaryFoldWrite struct {
	// place is the extents longer than one quantum, and every leaf, the write
	// admits now; placeValues is its single-quantum value pages. The fold
	// copies each of them later, a value page at the same length.
	place       int
	placeValues int
	// superseded is the buffered extents the write retires when it publishes.
	superseded int
	// deferred is extents the fold renders for this write without the write
	// placing anything now: new overlay buckets.
	deferred int
	// batch reports that the parent routes of c.batchPrimaryLeaves are known
	// and can be counted exactly.
	batch bool
	// unroutedLeaves is new leaves whose parents are not known yet; each is
	// charged primaryFoldParentLevels parent pages.
	unroutedLeaves int
}

// ensurePrimaryFoldPlacementLocked keeps the buffered window foldable after
// write. It reports whether it checkpointed, which moves the published cut
// and leaves the caller's plan stale. The caller holds writer.
func (c *Table) ensurePrimaryFoldPlacementLocked(
	write primaryFoldWrite, checkpointOnPressure bool,
) (bool, error) {
	if c.cache == nil || !c.deferredCanonicalLane() {
		return false, nil
	}
	if need, free := c.primaryFoldPlacementLocked(write); need <= free ||
		!c.primaryFoldReliefAvailableLocked() {
		return false, nil
	}
	if !checkpointOnPressure {
		return false, ErrCheckpointGroupPressure
	}
	if err := c.checkpointBufferedLocked(); err != nil {
		return false, err
	}
	c.automaticCheckpoints.Add(1)
	return true, nil
}

// primaryOverlayFoldFitsLocked reports whether the row overlay may take up to
// buckets more buckets. The overlay's own byte budget bounds a fold of the
// overlay alone; while a buffered window is pending the same fold also copies
// that window, so the overlay grows only while the combined fold still places.
// A false answer is overlay pressure: the caller folds and retries.
func (c *Table) primaryOverlayFoldFitsLocked(buckets int) bool {
	if c.cache == nil || len(c.primaryPendingParents) == 0 ||
		!c.deferredCanonicalLane() {
		return true
	}
	need, free := c.primaryFoldPlacementLocked(primaryFoldWrite{
		deferred: buckets, unroutedLeaves: buckets,
	})
	return need <= free
}

// primaryFoldReliefAvailableLocked reports whether a checkpoint would release
// any dirty frame: a buffered window to fold, or published cuts whose frames
// wait for their device flush.
func (c *Table) primaryFoldReliefAvailableLocked() bool {
	return len(c.primaryPendingParents) != 0 ||
		c.primaryTailSplit != nil ||
		c.overlay().hasPending() ||
		c.committer.PublishedGeneration() > c.committer.DurableGeneration()
}

// primaryFoldPlacementLocked returns the zones the write and the next fold
// after it need, and the zones currently free of dirty frames. The write's
// extents take their zones first and are then copied again by the fold.
func (c *Table) primaryFoldPlacementLocked(
	write primaryFoldWrite,
) (need, free int) {
	placement := c.cache.DirtyPlacement()
	free = placement.FreeZones
	retired := len(c.primaryVolatileRetired) + write.superseded
	// Every buffered extent the fold copies is an unfenced frame, except the
	// superseded ones readers still hold, the overlay buckets, which own no
	// frame until the fold renders them, and pending parents whose leaf has no
	// buffered frame (counted below).
	copies := placement.UnfencedExtents - retired + write.place +
		write.placeValues + write.deferred
	unrouted := write.unroutedLeaves
	// A batch that absorbs the overlay carries its buckets as batch leaves. A
	// checkpoint of several parts folds them after the buffered leaves.
	if overlay := c.overlay(); overlay.hasPending() &&
		!(write.batch && c.absorbOverlayOnCOW) &&
		!(len(c.primaryPendingParents) == 0 && c.canFoldInPartsLocked()) {
		buckets := int(overlay.bucketCount.Load())
		copies += buckets
		unrouted += buckets
	}
	// Any retired extent may be a value page, so only what remains is sure to
	// be one; the rest of the copies are charged a zone each.
	valueCopies := max(placement.UnfencedValuePages-retired, 0) + write.placeValues
	zoneCopies := max(max(copies, 0)-valueCopies, 0)
	fixed, fixedQuanta := c.primaryFoldFixedZones()
	zoneSlots := c.options.MaxPageSize / c.options.PageSize
	quanta := write.placeValues + valueCopies + fixedQuanta
	base := write.place + zoneCopies + fixed + (quanta+zoneSlots-1)/zoneSlots +
		primaryFoldParentLevels*unrouted
	// Each routed leaf adds at most one page per parent level, and each
	// pending parent at most one copy beyond the unfenced frames. That bound
	// settles the common case without walking the window; only a window near
	// the limit pays for the exact count of distinct parents and of pending
	// parents without a buffered frame.
	pending := len(c.primaryPendingParents)
	routed := pending
	if write.batch {
		routed += len(c.batchPrimaryLeaves)
	}
	if need = base + pending + primaryFoldParentLevels*routed; need <= free {
		return need, free
	}
	if unrouted > write.unroutedLeaves {
		// The overlay's buckets share the parents of the tablets they are in.
		shared := c.overlay().pendingTablets() * primaryFoldTabletParents
		if own := primaryFoldParentLevels * (unrouted - write.unroutedLeaves); shared < own {
			base -= own - shared
			if need = base + pending + primaryFoldParentLevels*routed; need <= free {
				return need, free
			}
		}
	}
	unbuffered := 0
	for index := range c.primaryPendingParents {
		if c.primaryPendingParents[index].volatileRef == (storeio.PageRef{}) {
			unbuffered++
		}
	}
	return base + unbuffered + c.countPrimaryFoldParentsLocked(write.batch), free
}

// primaryFoldFixedZones is the fold's demand that does not scale with the
// window: the catalog root, the exact-index pages, the parent leases it holds
// while allocating, and the extra pages of a root promotion or a tail-split
// lineage, in zones; and the free log, in single-quantum pages.
func (c *Table) primaryFoldFixedZones() (zones, quanta int) {
	quanta = c.options.freeFoldLimit + storeio.FreeLogMaxIndexPages +
		storeio.FreeLogMaxDeltaPages
	zones = 1 + primaryFoldLeasedZones
	if c.primaryExactActive() {
		zones += c.options.exactIndexPages
	}
	if state := c.state.Load(); state != nil &&
		state.root.PrimaryRoot.Kind == storeio.PagePrimaryLeaf {
		zones += primaryFoldPromotionPages
	}
	if c.primaryTailSplit != nil {
		zones += primaryFoldTailLineagePages
	}
	return zones, quanta
}

// countPrimaryFoldParentsLocked counts the distinct parent pages the fold
// rewrites for the pending window and, with batch, the batch's new leaves.
// The scratch grows once to the window's bound and is reused.
func (c *Table) countPrimaryFoldParentsLocked(batch bool) int {
	scratch := c.foldParentScratch[:0]
	add := func(pending *filePrimaryPendingParent) {
		for _, ref := range [...]storeio.PageRef{
			pending.anchorRoute.Ref, pending.tabletRoute.Ref, pending.catalogRef,
		} {
			if ref != (storeio.PageRef{}) {
				scratch = append(scratch, ref.Offset)
			}
		}
		if pending.hasBranch && pending.branchRef != (storeio.PageRef{}) {
			scratch = append(scratch, pending.branchRef.Offset)
		}
	}
	for index := range c.primaryPendingParents {
		add(&c.primaryPendingParents[index])
	}
	if batch {
		for index := range c.batchPrimaryLeaves {
			leaf := &c.batchPrimaryLeaves[index]
			if !leaf.skip && leaf.pendingIndex < 0 {
				add(&leaf.pending)
			}
		}
	}
	slices.Sort(scratch)
	c.foldParentScratch = scratch
	return len(slices.Compact(scratch))
}
