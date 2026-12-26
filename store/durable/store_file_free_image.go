package durable

import (
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// foldFreeLog rewrites the segments this store has changed since the last fold,
// republishes the segment index, and starts a fresh one-link delta chain.
//
// It is the whole point of the segment index. The flat image was a linked list,
// so changing one extent changed the page holding it, which changed that page's
// offset, which changed the reference in the page before it: a fold rewrote
// every image page no matter how little had moved. That is why the image had to
// stay inside sixteen pages, and why the free set could hold only about 2,700
// extents — roughly 11 MiB of trackable free space at the 4 KiB page size,
// against the millions of extents a multi-terabyte store fragments into.
//
// Here a fold writes only the segments whose extents changed plus the index,
// and the index is smaller than the set it describes by the segment fan-out. So
// the per-commit cost stopped being a function of how much free space exists
// and became a function of how much of it this commit touched, which is what
// "O(1)-ish per commit" has to mean for a structure that must also be complete.
//
// Segment contents are dumped straight from c.reusable rather than replayed
// forward from the old chain. c.reusable is already the complete authoritative
// set; an incremental rebuild would only add a second, less direct way to be
// wrong, and it is the disagreement between the two that corrupts.
func (c *Table) foldFreeLog(
	tx *storeio.WriteTransaction,
	state *fileStoreState,
	liveCount, foldLimit int,
) (freeLogCommit, error) {
	c.freeFoldEditsNext = c.freeFoldEditsNext[:0]
	if liveCount == 0 && len(c.retireScratch) == 0 && c.reclaimer.PendingCount() == 0 &&
		len(c.freeIndexPages) == 0 && len(c.freeDeltaPages) == 0 && len(c.freeSegments) == 0 {
		// An empty free set with no on-disk free-log pages to retire is fully
		// described by publishing no free reference at all: a replay of nothing
		// is the empty set, which is the right answer rather than a missing one.
		c.nextInlineFree = storeio.NewInlineFreeDelta(storeio.PageRef{}, storeio.PageRef{})
		return freeLogCommit{
			inline: &c.nextInlineFree, changed: true, folded: true,
		}, nil
	}
	// When no external free-log pages exist yet (e.g. a small/direct-leaf store
	// that triggered a fold via TrimTailFreeExtent) and the complete live+fenced
	// set fits inside the superblock's inline delta slot, rebuild the inline
	// delta directly instead of allocating 3 external segment/index/delta pages.
	if len(c.freeIndexPages) == 0 && len(c.freeDeltaPages) == 0 && len(c.freeSegments) == 0 &&
		c.freeNonResident == 0 && !c.freeImageScratchInUse {
		c.freeImageScratchInUse = true
		bounds := fileStoreFreeLogBounds(state)
		bounds.FileEnd = tx.FileEnd()
		live, buildErr := c.buildFoldImage(bounds)
		if buildErr == nil && len(live) <= storeio.InlineFreeDeltaCapacity {
			deltas := c.freeDeltas[:0]
			for _, extent := range live {
				deltas = append(deltas, storeio.FreeDelta{Op: storeio.FreeOpSet, Extent: extent})
			}
			c.freeDeltas = deltas
			c.nextInlineFree = storeio.NewInlineFreeDelta(storeio.PageRef{}, storeio.PageRef{})
			appendErr := c.nextInlineFree.Append(deltas, uint32(c.options.PageSize), tx.FileEnd())
			c.freeImageScratchInUse = false
			if appendErr == nil {
				return freeLogCommit{
					inline: &c.nextInlineFree, changed: true, folded: true,
				}, nil
			}
		} else {
			c.freeImageScratchInUse = false
			if buildErr != nil {
				return freeLogCommit{}, buildErr
			}
		}
	}
	if liveCount == 0 && c.freeNonResident == 0 &&
		len(c.retireScratch) == 0 && c.reclaimer.PendingCount() == 0 {
		// Every resident extent was consumed or trimmed, so no existing segment
		// page can be carried forward; retire all of them and record their
		// retirements in the new fold image.
		c.freeDirtyAll = true
	}
	if c.freeImageScratchInUse {
		return freeLogCommit{}, fmt.Errorf(
			"%w: nested free-image planner", storeio.ErrFreeLogCorrupt,
		)
	}
	c.freeImageScratchInUse = true
	defer func() { c.freeImageScratchInUse = false }()
	// Retire the superseded pages before the image is built, not after. They are
	// free space the instant this commit publishes, so the segments this fold is
	// about to write have to contain them — a fold that retired afterwards left
	// its own predecessor undescribed until some later commit noticed, and at
	// Close there is no later commit.
	if err := c.retireFreeLogPages(state, true); err != nil {
		return freeLogCommit{}, err
	}
	bounds := fileStoreFreeLogBounds(state)
	live, err := c.buildFoldImage(bounds)
	if err != nil {
		return freeLogCommit{}, err
	}
	plan, live, err := c.planFreeFoldWithRepackFor(
		live, bounds, state, foldLimit,
	)
	if err != nil {
		return freeLogCommit{}, err
	}
	// The segment contents are the free set as it stood after every other
	// allocation this commit made and before any the fold makes. Everything the
	// fold itself consumes from here — segment pages, index pages, delta pages —
	// is therefore recorded in the fresh chain rather than being inside the
	// segments, which is the same self-describing trick the chain has always
	// used and the reason a fold needs no second commit to describe its own
	// allocation. Taking the mark before the first allocation rather than after
	// is what makes that true; taking it later would leave the segment pages'
	// own extents advertised as free by the very segments they were cut from.
	editStart := len(tx.ReuseEdits())
	if err := c.writeFreeSegments(tx, plan, live); err != nil {
		return freeLogCommit{}, err
	}
	indexHead, err := c.writeFreeIndex(tx)
	if err != nil {
		return freeLogCommit{}, err
	}
	return c.writeFreeDeltaChain(tx, storeio.PageRef{}, indexHead, editStart, true, nil)
}

// buildFoldImage assembles the complete durable free set: what the allocator may
// hand out, what is still fenced in the reclaimer, and what this commit has just
// retired.
//
// All three are free space; only the generation stamp distinguishes them, and a
// replay applies that stamp to decide which of the three a reopened store puts
// each extent back into. Leaving the fenced ones out of the image is exactly the
// restart leak: they existed only in the reclaimer's memory, so every Close threw
// away whatever the last two commits had retired.
//
// Entries an in-flight transaction consumed whole are zeroed rather than removed
// — finalizeReusable only compacts after Publish — and a zeroed entry has no
// offset, so they are dropped here rather than encoded as an extent at zero.
func (c *Table) buildFoldImage(bounds storeio.FreeLogBounds) ([]storeio.FreeExtent, error) {
	dirtyExtents := 0
	for i, segment := range c.freeSegments {
		if c.freeResident[i] || (!c.freeDirtyAll && !c.freeDirty[i]) {
			continue
		}
		segExtents, ok := checkedFileFreeScratchSum(
			dirtyExtents,
			max(int(segment.Count), c.freeImagePerPage),
			len(c.freeFoldEdits),
		)
		if !ok {
			return nil, storeio.ErrRetiredExtentCapacity
		}
		dirtyExtents = segExtents
	}
	fencedNeed, ok := checkedFileFreeScratchSum(
		c.reclaimer.PendingCount(), len(c.retireScratch), dirtyExtents,
	)
	if !ok {
		return nil, storeio.ErrRetiredExtentCapacity
	}
	imageNeed, ok := checkedFileFreeScratchSum(fencedNeed, len(c.reusable))
	if !ok {
		return nil, storeio.ErrRetiredExtentCapacity
	}
	if err := c.ensureFreeScratchCapacityLocked(fencedNeed, imageNeed); err != nil {
		return nil, err
	}
	fenced := c.reclaimer.AppendPending(c.freeFenced[:0])
	fenced = append(fenced, c.retireScratch...)
	fenced, err := c.loadDirtySegments(fenced, bounds)
	if err != nil {
		return nil, err
	}
	c.freeFenced = fenced
	slices.SortFunc(fenced, compareFreeExtentOffset)
	live := c.freeImageScratch[:0]
	i, j := 0, 0
	for i < len(c.reusable) || j < len(fenced) {
		var extent storeio.FreeExtent
		switch {
		case i < len(c.reusable) && c.reusable[i].Length == 0:
			i++
			continue
		case j == len(fenced) || i < len(c.reusable) && c.reusable[i].Offset < fenced[j].Offset:
			extent = c.reusable[i]
			i++
		default:
			extent = fenced[j]
			j++
		}
		if bounds.ExtentOverlapsProtected(extent) {
			return nil, fmt.Errorf(
				"%w: free-set fold overlaps canonical catalog",
				storeio.ErrFreeLogCorrupt,
			)
		}
		// Overlap or overflow between the three sources means the same range
		// was retired twice or was never live. Refusing the commit only stalls
		// reclamation; publishing it would advertise a live page as free.
		if len(live) != 0 {
			previous := live[len(live)-1]
			if end, ok := freeExtentEnd(previous); !ok || end > extent.Offset {
				return nil, fmt.Errorf(
					"%w: overlapping free and retired extents prev=[%d+%d g%d] next=[%d+%d g%d]",
					storeio.ErrFreeLogCorrupt,
					previous.Offset, previous.Length, previous.RetiredGeneration,
					extent.Offset, extent.Length, extent.RetiredGeneration,
				)
			}
		}
		live = append(live, extent)
	}
	c.freeImageScratch = live
	return live, nil
}

// loadDirtySegments reads the segments a fold must rewrite but the store has
// never looked inside.
//
// A segment becomes dirty without being resident in exactly one way: a
// retirement landed in the range it owns. The retired extent is in memory, but
// everything else the segment holds is only on disk, and a fold rebuilds a
// segment from the in-memory set — so rebuilding this one without reading it
// first would publish a segment holding one extent and silently drop the rest.
// Allocation and coalescing cannot create this case, because both require
// having read the segment already.
//
// It is bounded by the fold reserve, since that is what bounds how many segments
// one fold rewrites, and the pages are read through the ordinary cache.
func (c *Table) loadDirtySegments(
	dst []storeio.FreeExtent, bounds storeio.FreeLogBounds,
) ([]storeio.FreeExtent, error) {
	c.freeReadBack = resetBoolSlice(c.freeReadBack, len(c.freeSegments))
	if c.freeDirtyAll {
		// Rebuilding everything from memory is only correct when memory holds
		// everything. Any segment the store never read has to be read now.
		for i := range c.freeSegments {
			if !c.freeResident[i] {
				c.freeDirty[i] = true
			}
		}
	}
	for i, segment := range c.freeSegments {
		if c.freeResident[i] || !c.freeDirtyAll && !c.freeDirty[i] {
			continue
		}
		lease, err := c.cache.Acquire(segment.Ref)
		if err != nil {
			return nil, err
		}
		view, err := storeio.OpenFreeImagePage(lease.Page(), bounds.FileEnd, bounds.NextLogicalID)
		if err != nil {
			lease.Release()
			return nil, err
		}
		start := len(dst)
		for rank := range view.Len() {
			extent, ok := view.ExtentAt(rank)
			if !ok {
				lease.Release()
				return nil, storeio.ErrFreeLogCorrupt
			}
			dst = append(dst, extent)
		}
		lease.Release()
		loaded, err := c.overlayFreeFoldEdits(dst[start:], i)
		if err != nil {
			return nil, err
		}
		dst = dst[:start+len(loaded)]
		c.freeReadBack[i] = true
	}
	return dst, nil
}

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
		if _, err := storeio.EncodeFreeImagePage(page.Bytes(), storeio.FreeLogHeader{
			StoreID: c.storeID, Generation: tx.Generation(),
			LogicalID: page.Ref().LogicalID, PageSize: page.Ref().Length,
		}, extents, tx.FileEnd(), tx.NextLogicalID()); err != nil {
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
		if _, err := storeio.EncodeFreeIndexPage(page.Bytes(), storeio.FreeLogHeader{
			StoreID: c.storeID, Generation: tx.Generation(),
			LogicalID: page.Ref().LogicalID, PageSize: page.Ref().Length,
		}, segments[lower:upper], prev, tx.FileEnd(), tx.NextLogicalID()); err != nil {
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

// writeFreeDeltaChain allocates the diff's pages and then encodes them, in that
// order. That is the whole trick: a delta page allocated before its content is
// fixed can record its own allocation, so the diff is complete without a second
// commit to describe the first one. p pages hold d records, allocating them
// adds at most p records, and recomputing converges — a shape a tree cannot
// have, because writing a tree may split it, splitting allocates, and
// allocating changes the shape again.
func (c *Table) writeFreeDeltaChain(
	tx *storeio.WriteTransaction, prev, indexHead storeio.PageRef, editStart int, folded bool,
	prefix []storeio.FreeDelta,
) (freeLogCommit, error) {
	var pages [storeio.FreeLogMaxDeltaPages]storeio.TransactionPage
	allocated, rounds := 0, 0
	for {
		deltas := append(c.freeDeltas[:0], prefix...)
		// A fold's segments already carry everything the pending list and this
		// commit's retirements described, so replaying them on top would restate
		// settled facts and could only disagree with them.
		if !folded {
			deltas = append(deltas, c.freePending...)
		}
		deltas, err := c.appendFreeAllocationDeltas(deltas, tx.ReuseEdits(), editStart)
		if err != nil {
			return freeLogCommit{}, err
		}
		// Retirements go last so that they win. An offset can appear both as an
		// extent this commit allocated from — recorded as a delete or a shortened
		// set — and as a page this commit retired, and the retirement is the
		// truth at commit end: the page is dead and its bytes are free. Ordering
		// them earlier let an allocation record for the same offset supersede the
		// retirement, which lost the extent silently and permanently, since a
		// later fold rebuilds segments from a set that no longer mentions it.
		if !folded {
			deltas = c.appendRetirementDeltas(deltas)
		}
		c.freeDeltas = deltas
		need := max(1, freeLogPageCount(len(deltas), c.freeDeltaPerPage))
		if need <= allocated {
			break
		}
		if need > storeio.FreeLogMaxDeltaPages {
			return freeLogCommit{}, storeio.ErrRetiredExtentCapacity
		}
		for allocated < need {
			page, allocErr := tx.AllocateLow(storeio.PageFreeDelta, uint32(c.options.PageSize), 0)
			if allocErr != nil {
				return freeLogCommit{}, allocErr
			}
			pages[allocated] = page
			allocated++
		}
		rounds++
		if rounds == freeLogAllocationRounds {
			// Appending consumes no free extent, so it adds no record and the
			// next round is guaranteed to be the last. Termination stops
			// depending on the convergence argument being right.
			tx.DisableReuse()
		}
	}
	for i := range allocated {
		lower := min(i*c.freeDeltaPerPage, len(c.freeDeltas))
		upper := min(lower+c.freeDeltaPerPage, len(c.freeDeltas))
		link := prev
		if i != 0 {
			link = pages[i-1].Ref()
		}
		if _, err := storeio.EncodeFreeDeltaPage(pages[i].Bytes(), storeio.FreeLogHeader{
			StoreID: c.storeID, Generation: tx.Generation(),
			LogicalID: pages[i].Ref().LogicalID, PageSize: pages[i].Ref().Length,
		}, c.freeDeltas[lower:upper], link, indexHead, tx.FileEnd(), tx.NextLogicalID()); err != nil {
			return freeLogCommit{}, err
		}
		if err := pages[i].Stage(); err != nil {
			return freeLogCommit{}, err
		}
		c.freeNewDelta = append(c.freeNewDelta, pages[i].Ref())
	}
	if folded {
		// A fold's chain is exactly the allocations it made after cutting its
		// segment pages. Keep them: until the next fold they are the only
		// record of how those pages differ from the free set.
		if len(c.freeDeltas) > cap(c.freeFoldEditsNext) {
			return freeLogCommit{}, storeio.ErrRetiredExtentCapacity
		}
		c.freeFoldEditsNext = append(c.freeFoldEditsNext[:0], c.freeDeltas...)
	}
	head := pages[allocated-1]
	c.nextInlineFree = storeio.NewInlineFreeDelta(head.Ref(), indexHead)
	return freeLogCommit{
		head:    head.Ref(),
		inline:  &c.nextInlineFree,
		changed: true, folded: folded,
	}, nil
}

// appendRetirementDeltas states this commit's retirements as free-set records.
//
// They are ordinary FreeOpSet records carrying the outgoing generation, which is
// the fence: a replay puts an extent whose retired generation is at or above the
// recovery floor back into the reclaimer rather than into the allocator's array.
// Nothing else distinguishes them, and nothing else needs to — an extent is free
// space from the instant the commit that retires it publishes, and the only
// question is who may take it.
func (c *Table) appendRetirementDeltas(dst []storeio.FreeDelta) []storeio.FreeDelta {
	for _, extent := range c.retireScratch {
		dst = append(dst, storeio.FreeDelta{Op: storeio.FreeOpSet, Extent: extent})
	}
	return dst
}

// markRetirementsDirty routes each retired extent to the segment that will have
// to describe it. A retirement recorded in the chain but not marked would be
// dropped by the next fold, which truncates the chain and rebuilds only the
// segments it believes changed.
func (c *Table) markRetirementsDirty() {
	for _, extent := range c.retireScratch {
		c.markFreeDirty(extent.Offset)
	}
}

// appendFreeAllocationDeltas records what this transaction took from the free
// set. edits before start are already reflected in a base image written during
// this same commit and must not be restated.
func (c *Table) appendFreeAllocationDeltas(
	dst []storeio.FreeDelta, edits []storeio.ReuseEdit, start int,
) ([]storeio.FreeDelta, error) {
	if start >= len(edits) {
		return dst, nil
	}
	// Small free sets need only one stack word to suppress duplicate edits.
	// For large sets, grow the stamp table with actual residency. Preserve
	// O(edits) work even when most resident extents are untouched.
	var seen uint64
	large := len(c.reusable) > 64
	if large {
		need := min(len(c.reusable), c.freeSetLimit)
		if len(c.freeAllocMark) < need {
			size := min(c.freeSetLimit, max(need, 2*len(c.freeAllocMark)))
			c.freeAllocMark = make([]uint32, size)
			c.freeAllocStamp = 0
		}
		c.freeAllocStamp++
		if c.freeAllocStamp == 0 {
			clear(c.freeAllocMark)
			c.freeAllocStamp = 1
		}
	}
	// Walk the journal oldest first so the first edit for each index carries
	// the exact pre-transaction offset on disk while c.reusable[index] holds
	// the final post-transaction extent.
	for i := start; i < len(edits); i++ {
		index := int(edits[i].Index)
		if index < 0 || index >= c.freeSetLimit || index >= len(c.reusable) {
			return dst, fmt.Errorf("%w: reuse journal index", storeio.ErrInvalidWrite)
		}
		if large {
			if c.freeAllocMark[index] == c.freeAllocStamp {
				continue
			}
			c.freeAllocMark[index] = c.freeAllocStamp
		} else {
			bit := uint64(1) << index
			if seen&bit != 0 {
				continue
			}
			seen |= bit
		}
		origOffset := edits[i].Before.Offset
		if current := c.reusable[index]; current.Length != 0 {
			if current.Offset != origOffset {
				c.markFreeDirty(origOffset)
				dst = append(dst, storeio.FreeDelta{
					Op: storeio.FreeOpDelete, Extent: storeio.FreeExtent{Offset: origOffset},
				})
			}
			c.markFreeDirty(current.Offset)
			dst = append(dst, storeio.FreeDelta{Op: storeio.FreeOpSet, Extent: current})
			continue
		}
		c.markFreeDirty(origOffset)
		// The extent was consumed whole. Its transaction-local entry retains the
		// offset so lazy promotion can remap rollback ranks; the journal remains
		// authoritative and finalize removes the zero-length entry.
		dst = append(dst, storeio.FreeDelta{
			Op: storeio.FreeOpDelete, Extent: storeio.FreeExtent{Offset: origOffset},
		})
	}
	return dst, nil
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

// commitFreeLog adopts a published commit's chain and drops the diff it carried
// to disk. Nothing here may run before Publish returns.
func (c *Table) commitFreeLog(commit freeLogCommit) {
	if !commit.changed {
		return
	}
	if commit.folded {
		c.freeSegments = append(c.freeSegments[:0], c.freeNewSegments...)
		c.freeResident = append(c.freeResident[:0], c.freeNewResident...)
		c.freeIndexPages = append(c.freeIndexPages[:0], c.freeNewIndex...)
		c.freeDeltaPages = append(c.freeDeltaPages[:0], c.freeNewDelta...)
		c.freeFoldEdits, c.freeFoldEditsNext = c.freeFoldEditsNext, c.freeFoldEdits[:0]
		c.resetFreeNonResident()
		c.releaseNonResidentHolders()
		c.resetFreeDirty()
		// The fold cut its pages before allocating its own pages from the free
		// set, so the segments it allocated from differ from their pages by
		// exactly those edits. They stay dirty until the next fold rewrites
		// them; carrying one forward clean would drop the edits with the chain
		// that recorded them.
		for _, edit := range c.freeFoldEdits {
			c.markFreeDirty(edit.Extent.Offset)
		}
		c.freeFoldRequired = false
	} else {
		c.freeDeltaPages = append(c.freeDeltaPages, c.freeNewDelta...)
	}
	c.freePending = c.freePending[:0]
}

// overlayFreeFoldEdits brings extents read from segment rank's page up to
// date with the last fold's own allocations in that segment's range, in place.
// Those allocations postdate the page and are recorded nowhere else in
// memory; a page read without them would advertise as free the pages that
// fold wrote.
func (c *Table) overlayFreeFoldEdits(
	extents []storeio.FreeExtent, rank int,
) ([]storeio.FreeExtent, error) {
	for _, edit := range c.freeFoldEdits {
		if c.segmentOfFreeOffset(edit.Extent.Offset) != rank {
			continue
		}
		at := freeLowerBound(extents, edit.Extent.Offset)
		found := at < len(extents) && extents[at].Offset == edit.Extent.Offset
		if edit.Op == storeio.FreeOpDelete {
			if !found {
				return extents, fmt.Errorf(
					"%w: fold edit deletes an extent its segment page does not hold",
					storeio.ErrFreeLogCorrupt,
				)
			}
			copy(extents[at:], extents[at+1:])
			extents[len(extents)-1] = storeio.FreeExtent{}
			extents = extents[:len(extents)-1]
			continue
		}
		if found {
			extents[at] = edit.Extent
			continue
		}
		if len(extents) == cap(extents) {
			return extents, storeio.ErrRetiredExtentCapacity
		}
		extents = extents[:len(extents)+1]
		copy(extents[at+1:], extents[at:])
		extents[at] = edit.Extent
	}
	for i := 1; i < len(extents); i++ {
		if end, ok := freeExtentEnd(extents[i-1]); !ok || end > extents[i].Offset {
			return extents, fmt.Errorf("%w: segment page and fold edits overlap", storeio.ErrFreeLogCorrupt)
		}
	}
	return extents, nil
}

// freeFoldThreshold is the chain length past which folding is worth its cost.
//
// A delta chain is live space and is read in full at every open, so its cost
// grows with every commit; a fold's cost does not. Break-even is therefore the
// size of the write the fold would make: once the chain is longer than the
// dirty segments plus the index that would replace it, the chain is pure
// overhead.
//
// This is where the segment index changes the arithmetic rather than merely the
// cost. The old threshold was the size of the whole image, because the whole
// image was what a fold rewrote, so a store with a large free set folded rarely
// and paid a large write when it did. The fold write is now bounded by the fold
// reserve however large the free set is, so the threshold no longer grows with
// the store and a terabyte store folds as cheaply as a megabyte one.
func (c *Table) freeFoldThreshold() int {
	return min(storeio.FreeLogMaxChainPages,
		max(freeLogMinFoldChain, c.freeDirtySegments()+len(c.freeIndexPages)))
}

// freeFoldEditCapacity bounds the edits one fold makes to the free set by
// allocating its own pages: at most its reserve of segment, index, and delta
// pages, each stated as at most a delete and a set.
func freeFoldEditCapacity(foldLimit int) int {
	return 2 * (max(foldLimit, storeio.FreeLogMaxFoldSegments) +
		storeio.FreeLogMaxIndexPages + storeio.FreeLogMaxDeltaPages)
}
