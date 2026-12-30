package durable

import (
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/pkg/storeio"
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
		bounds := state.freeLogBounds()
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
	bounds := state.freeLogBounds()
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
		dst, err = c.loadAndOverlayFreeSegmentView(&lease, view, dst, i, false, 0, 0)
		if err != nil {
			return nil, err
		}
		c.freeReadBack[i] = true
	}
	return dst, nil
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
		if _, err := storeio.EncodeFreeDeltaPage(pages[i].Bytes(), c.freeLogHeader(tx, pages[i].Ref()),
			c.freeDeltas[lower:upper], link, indexHead, tx.FileEnd(), tx.NextLogicalID()); err != nil {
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
