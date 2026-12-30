package durable

import (
	"errors"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

// freeFoldPlan is the segment layout one fold will publish, expressed as ranges
// of the in-memory free set. It is computed before anything is allocated
// because a fold that discovered halfway through that it needed one more page
// would already have staged pages it cannot now describe.
type freeFoldPlan struct {
	// rebuilt are half-open [lo,hi) ranges of c.reusable, one per new segment
	// page. carried names, for each entry, the published segment it replaces, or
	// -1 for a segment that is new.
	rebuilt [][2]int
	// slots maps each new segment page to its rank in the published order, so
	// clean segments can be spliced back in without being read.
	order []freeFoldSlot
}

// freeFoldSlot is one entry in the folded index: either a segment carried
// forward untouched, or one of the pages this fold is about to write.
type freeFoldSlot struct {
	carried  storeio.FreeSegment
	rebuilt  int
	fresh    bool
	resident bool
}

func (c *Table) freeLogHeader(tx *storeio.WriteTransaction, ref storeio.PageRef) storeio.FreeLogHeader {
	return storeio.FreeLogHeader{
		StoreID: c.storeID, Generation: tx.Generation(),
		LogicalID: ref.LogicalID, PageSize: ref.Length,
	}
}

// planFreeFold decides which segments this fold rewrites and how the rewritten
// extents divide into pages.
//
// A dirty segment is rebuilt from whatever c.reusable now holds inside the
// offset range that segment owns, which may be more extents than one page holds
// — so it splits — or none at all — so it disappears. Neither case propagates:
// the index is an array that is rewritten whole at every fold, so adding or
// removing an entry costs nothing beyond the index rewrite already being paid.
// That is the property a B+tree could not have here, where an insert splits a
// node, the split allocates a page, the allocation changes the free set, and
// the changed free set may split again.
func (c *Table) planFreeFold(live []storeio.FreeExtent) (freeFoldPlan, error) {
	return c.planFreeFoldFor(live, c.freeFoldLimit)
}

func (c *Table) planFreeFoldFor(
	live []storeio.FreeExtent, foldLimit int,
) (freeFoldPlan, error) {
	if cap(c.freeFoldRanges) == 0 || cap(c.freeFoldOrder) == 0 {
		if err := c.ensureFreeScratchCapacityLocked(0, 0); err != nil {
			return freeFoldPlan{}, err
		}
	}
	plan := freeFoldPlan{rebuilt: c.freeFoldRanges[:0], order: c.freeFoldOrder[:0]}
	// readBack reports whether a page built from live[start:end] holds an
	// extent this fold read from a nonresident segment. Only such a page is
	// published nonresident: memory holds none of its disk-loaded extents, and
	// commitFreeLog then hands the page the memory-held ones too, so the page
	// is their single holder.
	readBack := func(start, end int) bool {
		for _, extent := range live[start:end] {
			if i := c.segmentOfFreeOffset(extent.Offset); i >= 0 && i < len(c.freeReadBack) && c.freeReadBack[i] {
				return true
			}
		}
		return false
	}
	appendRebuilt := func(lo, hi int) error {
		// An empty range emits nothing: a dirty segment whose extents have all
		// been consumed simply stops existing, and allocating a page for it
		// would leave an unstaged page that fails publication.
		for start := lo; start < hi; start += c.freeImagePerPage {
			end := min(start+c.freeImagePerPage, hi)
			if len(plan.rebuilt) == c.freeFoldPageLimitFor(foldLimit) {
				return storeio.ErrRetiredExtentCapacity
			}
			plan.order = append(plan.order, freeFoldSlot{
				rebuilt: len(plan.rebuilt), fresh: true,
				// A page holding extents this fold had to read is not resident
				// afterwards: those extents went into the fold's scratch, not into
				// the allocator's array, so the next reader must take the page as
				// the truth about its range rather than trust a span that does not
				// describe it.
				resident: !readBack(start, end),
			})
			plan.rebuilt = append(plan.rebuilt, [2]int{start, end})
		}
		return nil
	}
	if c.freeDirtyAll || len(c.freeSegments) == 0 {
		if err := appendRebuilt(0, len(live)); err != nil {
			return freeFoldPlan{}, err
		}
		c.freeFoldRanges, c.freeFoldOrder = plan.rebuilt, plan.order
		return plan, nil
	}
	for i, segment := range c.freeSegments {
		lo, hi := c.segmentSpan(live, i)
		// A segment may be carried forward only if its durable page still says
		// what the in-memory set says. The dirty marks are the primary answer,
		// but they are maintained by every path that touches an extent, and a
		// path that forgets to mark publishes a stale segment — free space
		// overlapping a live page, discovered commits later. Comparing the
		// published extent count against the range the segment owns is a cheap
		// independent check that cannot be forgotten, because it is derived from
		// the set itself rather than maintained alongside it.
		// A segment the store has never read is carried forward unconditionally.
		// Its page is the whole truth about its own offset range and memory holds
		// none of it, so the count check below would compare the published count
		// against an empty span and rebuild the segment out of nothing — dropping
		// every extent it holds. Nothing can have changed inside it either:
		// allocating from an extent and coalescing one both require having read
		// it, and a retirement landing in its range marks it dirty, which is the
		// branch below.
		if !c.freeResident[i] && !c.freeDirty[i] {
			plan.order = append(plan.order, freeFoldSlot{carried: segment, resident: false})
			continue
		}
		if !c.freeDirty[i] && hi-lo == int(segment.Count) {
			plan.order = append(plan.order, freeFoldSlot{carried: segment, resident: true})
			continue
		}
		c.freeDirty[i] = true
		// Segment i owns [FirstOffset(i), FirstOffset(i+1)); the first segment
		// also owns everything below its own first offset, and the last owns
		// everything above, so the partition covers the whole file however far
		// the free set has moved since the index was written.
		if err := appendRebuilt(lo, hi); err != nil {
			return freeFoldPlan{}, err
		}
	}
	if len(plan.order) > storeio.FreeLogMaxIndexPages*c.freeIndexPerPage {
		return freeFoldPlan{}, storeio.ErrRetiredExtentCapacity
	}
	c.freeFoldRanges, c.freeFoldOrder = plan.rebuilt, plan.order
	return plan, nil
}

// planFreeFoldWithRepack preserves the cheap incremental plan when its carried
// and rebuilt slots fit the segment index, and falls back to one compact
// whole-image repartition when skew makes that layout exceed the format bound.
//
// A half-capacity free set can still occupy nearly every index slot: some
// segments may be full while many others contain one extent. If the full
// segments split, carrying the tiny segments verbatim can overflow the index
// even though repacking the same complete set would use roughly half as many
// pages. The fallback sets dirty-all before rebuilding the image, which makes
// loadDirtySegments read every clean nonresident segment. buildFoldImage also
// re-adds reusable, fenced, and newly retired extents, so compaction cannot
// silently omit space merely because the incremental plan had carried it.
func (c *Table) planFreeFoldWithRepack(
	live []storeio.FreeExtent, bounds storeio.FreeLogBounds,
	state *fileStoreState,
) (freeFoldPlan, []storeio.FreeExtent, error) {
	return c.planFreeFoldWithRepackFor(
		live, bounds, state, c.freeFoldLimit,
	)
}

func (c *Table) planFreeFoldWithRepackFor(
	live []storeio.FreeExtent, bounds storeio.FreeLogBounds,
	state *fileStoreState,
	foldLimit int,
) (freeFoldPlan, []storeio.FreeExtent, error) {
	plan, err := c.planFreeFoldFor(live, foldLimit)
	if !errors.Is(err, storeio.ErrRetiredExtentCapacity) {
		return plan, live, err
	}
	c.freeDirtyAll = true
	// The incremental plan would have carried clean segment pages by
	// reference. A whole-image repack replaces them too, so they become free
	// space and must enter both retireScratch and the image being rebuilt.
	if err := c.retireDirtyFreeSegments(state); err != nil {
		return freeFoldPlan{}, nil, err
	}
	live, err = c.buildFoldImage(bounds)
	if err != nil {
		return freeFoldPlan{}, nil, err
	}
	plan, err = c.planFreeFoldFor(live, foldLimit)
	return plan, live, err
}

func (c *Table) freeFoldPageLimitFor(limit int) int {
	if limit < storeio.FreeLogMaxFoldSegments {
		return storeio.FreeLogMaxFoldSegments
	}
	return limit
}

// writeFreeSegments allocates and encodes the segment pages the plan calls for,
// and leaves c.freeNewSegments holding the complete published order: carried
// descriptors unchanged, rewritten ones pointing at the pages just staged.
func (c *Table) writeFreeSegments(
	tx *storeio.WriteTransaction, plan freeFoldPlan, live []storeio.FreeExtent,
) error {
	// The plan lists fresh segments in allocation order. Their extents
	// come from the frozen pre-fold image and already fit the file. Encode
	// and stage each page immediately. The delta chain records all reuse.
	c.freeNewSegments = c.freeNewSegments[:0]
	c.freeNewResident = c.freeNewResident[:0]
	for _, slot := range plan.order {
		if !slot.fresh {
			c.freeNewSegments = append(c.freeNewSegments, slot.carried)
			// A carried segment keeps whatever residency it had. Carrying is
			// precisely the case where the store did not need to look inside it.
			c.freeNewResident = append(c.freeNewResident, slot.resident)
			continue
		}
		span := plan.rebuilt[slot.rebuilt]
		extents := live[span[0]:span[1]]
		page, err := tx.AllocateLow(storeio.PageFreeImage, uint32(c.options.PageSize), 0)
		if err != nil {
			return err
		}
		if _, err := storeio.EncodeFreeImagePage(page.Bytes(), c.freeLogHeader(tx, page.Ref()),
			extents, tx.FileEnd(), tx.NextLogicalID()); err != nil {
			return err
		}
		if err := page.Stage(); err != nil {
			return err
		}
		largest := uint64(0)
		for _, extent := range extents {
			largest = max(largest, extent.Length)
		}
		c.freeNewSegments = append(c.freeNewSegments, storeio.FreeSegment{
			Ref: page.Ref(), FirstOffset: extents[0].Offset,
			LargestFree: largest, Count: uint32(len(extents)),
		})
		c.freeNewResident = append(c.freeNewResident, slot.resident)
	}
	return nil
}

// writeFreeIndex publishes the whole segment index and returns its newest page.
//
// The index is rewritten in full even though only some segments moved. That is
// the deliberate stopping point of this design: at 4 KiB the index is smaller
// than the free set by the segment fan-out — 165 extents per segment and 70
// segments per index page — so rewriting all of it costs a small fraction of
// rewriting the image, and stopping here avoids a third level whose only job
// would be to make this rewrite partial too.
func (c *Table) writeFreeIndex(tx *storeio.WriteTransaction) (storeio.PageRef, error) {
	segments := c.freeNewSegments
	if len(segments) == 0 {
		return storeio.PageRef{}, nil
	}
	pageCount := freeLogPageCount(len(segments), c.freeIndexPerPage)
	if pageCount > storeio.FreeLogMaxIndexPages {
		return storeio.PageRef{}, storeio.ErrRetiredExtentCapacity
	}
	c.freeNewIndex = c.freeNewIndex[:0]
	var prev storeio.PageRef
	for i := range pageCount {
		lower := i * c.freeIndexPerPage
		upper := min(lower+c.freeIndexPerPage, len(segments))
		page, err := tx.AllocateLow(storeio.PageFreeIndex, uint32(c.options.PageSize), 0)
		if err != nil {
			return storeio.PageRef{}, err
		}
		if _, err := storeio.EncodeFreeIndexPage(page.Bytes(), c.freeLogHeader(tx, page.Ref()),
			segments[lower:upper], prev, tx.FileEnd(), tx.NextLogicalID()); err != nil {
			return storeio.PageRef{}, err
		}
		if err := page.Stage(); err != nil {
			return storeio.PageRef{}, err
		}
		c.freeNewIndex = append(c.freeNewIndex, page.Ref())
		prev = page.Ref()
	}
	return prev, nil
}

// retireFreeLogPages hands the superseded pages to the reclaimer and folds them
// into the free set this same commit is writing.
//
// Only the segments this fold actually rewrote are retired. A segment carried
// forward by reference is still live — it is named by the new index — and
// retiring it would advertise as free the very bytes the next open reads the
// free set out of. That distinction is new with the segment index: when the
// image was a linked list every fold replaced every page, so retiring the whole
// image was correct by construction and there was nothing to get wrong.
//
// The fixed point is the price of that. Retiring a page makes it free, a free
// extent has to be described by the segment that owns its offset, and that
// segment may have been clean — so retiring dirties it, which retires its page,
// which may dirty another. Each round can only add segments and there are
// finitely many, so it terminates; the bound exists so that termination does not
// depend on that argument being right, and falling back to rebuilding every
// segment is always correct because the whole set is in memory.
//
// Retiring at the outgoing generation fences these pages exactly as state roots
// are fenced: they stay reserved until neither an active reader nor the
// alternate superblock can still name the generation that referenced them.
func (c *Table) retireFreeLogPages(state *fileStoreState, folded bool) error {
	if !folded {
		return nil
	}
	for _, ref := range c.freeIndexPages {
		if err := c.appendFreeLogRetirement(state, ref); err != nil {
			return err
		}
	}
	for _, ref := range c.freeDeltaPages {
		if err := c.appendFreeLogRetirement(state, ref); err != nil {
			return err
		}
	}
	c.freeRetired = resetBoolSlice(c.freeRetired, len(c.freeSegments))
	return c.retireDirtyFreeSegments(state)
}

func (c *Table) appendFreeLogRetirement(
	state *fileStoreState, ref storeio.PageRef,
) error {
	if state == nil {
		return storeio.ErrInvalidWrite
	}
	if len(c.retireScratch) == cap(c.retireScratch) {
		return storeio.ErrRetiredExtentCapacity
	}
	c.retireScratch = append(c.retireScratch, storeio.FreeExtent{
		Offset: ref.Offset, Length: uint64(ref.Length),
		RetiredGeneration: state.root.Generation,
	})
	c.rememberRetiredRef(ref)
	c.markFreeDirty(ref.Offset)
	return nil
}

// retireDirtyFreeSegments advances the self-retirement fixed point without
// restating the index and delta pages already appended by retireFreeLogPages.
// The repack fallback calls it a second time after setting dirty-all so every
// formerly carried segment page is retired exactly once.
func (c *Table) retireDirtyFreeSegments(state *fileStoreState) error {
	if len(c.freeRetired) != len(c.freeSegments) {
		return storeio.ErrInvalidWrite
	}
	for round := 0; ; round++ {
		added := false
		for i, segment := range c.freeSegments {
			if c.freeRetired[i] || !c.freeDirtyAll && !c.freeDirty[i] {
				continue
			}
			c.freeRetired[i] = true
			added = true
			if err := c.appendFreeLogRetirement(state, segment.Ref); err != nil {
				return err
			}
		}
		if !added {
			return nil
		}
		if round == len(c.freeSegments) {
			c.freeDirtyAll = true
		}
	}
}
