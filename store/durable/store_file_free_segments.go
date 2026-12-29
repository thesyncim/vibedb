package durable

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// segmentSpan returns the half-open range of an offset-sorted set that published
// segment i owns. The first segment also owns everything below its own first
// offset and the last owns everything above, so the spans partition the set
// however far it has drifted from the index.
func (c *Table) segmentSpan(set []storeio.FreeExtent, i int) (int, int) {
	lo := 0
	if i != 0 {
		lo = freeLowerBound(set, c.freeSegments[i].FirstOffset)
	}
	hi := len(set)
	if i+1 < len(c.freeSegments) {
		hi = freeLowerBound(set, c.freeSegments[i+1].FirstOffset)
	}
	return lo, hi
}

// freeLowerBound returns the first index in an offset-sorted set whose extent
// starts at or after offset.
func freeLowerBound(set []storeio.FreeExtent, offset uint64) int {
	lo, hi := 0, len(set)
	for lo < hi {
		middle := int(uint(lo+hi) >> 1)
		if set[middle].Offset < offset {
			lo = middle + 1
		} else {
			hi = middle
		}
	}
	return lo
}

func (c *Table) rebuildReusableIndexOrInvalidate() {
	if !c.freeExtentIndex.Rebuild(c.reusable, c.freeExtentMaxima) {
		// Construction sizes the maxima arena from cap(c.reusable), so this can
		// only fail after an internal slice-capacity violation. Publication has
		// already succeeded; leave an invalid index that makes the next writer
		// fail closed rather than silently falling back to an inexact lookup.
		c.freeExtentIndex = storeio.FreeExtentIndex{}
	}
}

func (c *Table) loadAndOverlayFreeSegmentView(
	lease *storeio.PageLease,
	view storeio.FreeImageView,
	dst []storeio.FreeExtent,
	segmentRank int,
	strict bool,
	firstOffset, nextOffset uint64,
) ([]storeio.FreeExtent, error) {
	start := len(dst)
	var previousEnd uint64
	for rank := range view.Len() {
		extent, ok := view.ExtentAt(rank)
		if !ok {
			lease.Release()
			if strict {
				return dst, fmt.Errorf("%w: promoted segment extent order", storeio.ErrFreeLogCorrupt)
			}
			return dst, storeio.ErrFreeLogCorrupt
		}
		if strict {
			end, endOK := freeExtentEnd(extent)
			if !endOK || rank == 0 && extent.Offset != firstOffset ||
				rank != 0 && previousEnd > extent.Offset ||
				end > nextOffset {
				lease.Release()
				return dst, fmt.Errorf("%w: promoted segment extent order", storeio.ErrFreeLogCorrupt)
			}
			previousEnd = end
		}
		dst = append(dst, extent)
	}
	lease.Release()
	loaded, err := c.overlayFreeFoldEdits(dst[start:], segmentRank)
	if err != nil {
		return dst, err
	}
	return dst[:start+len(loaded)], nil
}

func (c *Table) rebuildReusableIndex() error {
	if c == nil ||
		!c.freeExtentIndex.Rebuild(c.reusable, c.freeExtentMaxima) {
		return fmt.Errorf("%w: reusable extent index capacity", storeio.ErrInvalidWrite)
	}
	return nil
}

func (c *Table) resetFreeNonResident() {
	c.freeNonResident = 0
	for _, resident := range c.freeResident {
		if !resident {
			c.freeNonResident++
		}
	}
}

// fileReusablePromoter keeps the internal transaction hook off Table's
// public method set without adding a wrapper allocation to each transaction.
type fileReusablePromoter Table

func (c *Table) reusableExtentPromoter() storeio.ReusableExtentPromoter {
	if c == nil || c.freeNonResident == 0 {
		return nil
	}
	return (*fileReusablePromoter)(c)
}

func (p *fileReusablePromoter) PromoteReusable(
	want, beforeOffset uint64, edits []storeio.ReuseEdit,
) ([]storeio.FreeExtent, bool, error) {
	return (*Table)(p).promoteReusable(want, beforeOffset, edits)
}

// promoteReusable lazily reads the earliest nonresident free-image segment
// that can change exact lowest-offset first-fit for want. Clean resident
// segments may be evicted to make room; their immutable page remains the
// authoritative copy, so the arena stays bounded and the segment can be
// promoted again later. Dirty, partially fenced, and transaction-touched
// segments are never evicted.
func (c *Table) promoteReusable(
	want, beforeOffset uint64, edits []storeio.ReuseEdit,
) ([]storeio.FreeExtent, bool, error) {
	if c == nil {
		return nil, false, fmt.Errorf(
			"%w: reusable promotion request", storeio.ErrInvalidWrite,
		)
	}
	if want == 0 {
		return c.reusable, false, fmt.Errorf(
			"%w: reusable promotion request", storeio.ErrInvalidWrite,
		)
	}
	if c.freeNonResident == 0 {
		return c.reusable, false, nil
	}
	if len(c.freeResident) != len(c.freeSegments) {
		return c.reusable, false, fmt.Errorf(
			"%w: reusable segment residency", storeio.ErrFreeLogCorrupt,
		)
	}
	changed := false
	for {
		target := -1
		for i, segment := range c.freeSegments {
			if segment.FirstOffset >= beforeOffset {
				break
			}
			if !c.freeResident[i] && segment.LargestFree >= want {
				target = i
				break
			}
		}
		if target < 0 {
			return c.reusable, changed, nil
		}
		// An attempted promotion may evict clean resident segments before a
		// later read/reclaimer error. Report the possible shape change so the
		// transaction remaps its rollback journal even on failure.
		changed = true
		if err := c.promoteFreeSegment(target, edits); err != nil {
			if errors.Is(err, storeio.ErrRetiredExtentCapacity) {
				// No room in memory for the segment's extents. They stay free
				// on disk and the file grows instead.
				return c.reusable, changed, c.rebuildReusableIndex()
			}
			return c.reusable, changed, err
		}
		if rank, ok := c.freeExtentIndex.FirstFit(c.reusable, want); ok &&
			c.reusable[rank].Offset < beforeOffset {
			return c.reusable, changed, nil
		}
		// The index descriptor can name an extent that is still fenced by the
		// alternate recovery root. Once loaded it lives in the reclaimer, and
		// this loop advances to the next eligible segment without rereading it.
	}
}

func (c *Table) promoteFreeSegment(
	segmentRank int, edits []storeio.ReuseEdit,
) error {
	if segmentRank < 0 || segmentRank >= len(c.freeSegments) ||
		segmentRank >= len(c.freeResident) || c.freeResident[segmentRank] {
		return fmt.Errorf("%w: reusable segment rank", storeio.ErrInvalidWrite)
	}
	state := c.state.Load()
	if state == nil {
		return storeio.ErrInvalidWrite
	}
	segment := c.freeSegments[segmentRank]
	lease, err := c.cache.Acquire(segment.Ref)
	if err != nil {
		return err
	}
	view, err := storeio.OpenFreeImagePage(
		lease.Page(), state.fileEnd, state.root.NextLogicalID,
	)
	if err != nil {
		lease.Release()
		return err
	}
	if uint64(view.Len()) != uint64(segment.Count) {
		lease.Release()
		return fmt.Errorf(
			"%w: promoted segment count disagrees with index",
			storeio.ErrFreeLogCorrupt,
		)
	}
	imageNeed, ok := checkedFileFreeScratchSum(
		max(int(segment.Count), c.freeImagePerPage),
		len(c.freeFoldEdits),
	)
	if !ok {
		lease.Release()
		return storeio.ErrRetiredExtentCapacity
	}
	if err := c.ensureFreeScratchCapacityLocked(0, imageNeed); err != nil {
		lease.Release()
		return err
	}
	nextOffset := ^uint64(0)
	if segmentRank+1 < len(c.freeSegments) {
		nextOffset = c.freeSegments[segmentRank+1].FirstOffset
	}
	loaded, err := c.loadAndOverlayFreeSegmentView(
		&lease, view, c.freeImageScratch[:0], segmentRank, true, segment.FirstOffset, nextOffset,
	)
	if err != nil {
		return err
	}
	c.freeImageScratch = loaded
	defer func() {
		clear(c.freeImageScratch)
		c.freeImageScratch = c.freeImageScratch[:0]
	}()

	floor := c.effectiveRecoveryFloor(state.root.Generation)
	safe := loaded[:0]
	fenced := c.freeReclaimed[:0]
	for _, extent := range loaded {
		if extent.RetiredGeneration >= floor {
			fenced = append(fenced, extent)
		} else {
			safe = append(safe, extent)
		}
	}
	c.freeReclaimed = fenced
	if err := c.makeReusableRoom(len(safe), edits); err != nil {
		return err
	}
	for _, extent := range safe {
		at := freeLowerBound(c.reusable, extent.Offset)
		if at != 0 {
			previous := c.reusable[at-1]
			if previous.Length != 0 {
				if end, ok := freeExtentEnd(previous); !ok || end > extent.Offset {
					return fmt.Errorf(
						"%w: promoted reusable overlap", storeio.ErrFreeLogCorrupt,
					)
				}
			}
		}
		if at != len(c.reusable) && c.reusable[at].Length != 0 {
			if end, ok := freeExtentEnd(extent); !ok || end > c.reusable[at].Offset {
				return fmt.Errorf(
					"%w: promoted reusable overlap", storeio.ErrFreeLogCorrupt,
				)
			}
		}
	}
	if err := c.reclaimer.RetireBatch(fenced); err != nil {
		return err
	}
	for _, extent := range safe {
		at := freeLowerBound(c.reusable, extent.Offset)
		c.reusable = c.reusable[:len(c.reusable)+1]
		copy(c.reusable[at+1:], c.reusable[at:])
		c.reusable[at] = extent
	}
	c.freeResident[segmentRank] = true
	c.freeNonResident--
	return c.rebuildReusableIndex()
}

func (c *Table) makeReusableRoom(
	count int, edits []storeio.ReuseEdit,
) error {
	if count < 0 || count > cap(c.reusable) {
		return storeio.ErrRetiredExtentCapacity
	}
	changed := false
	for cap(c.reusable)-len(c.reusable) < count {
		evict := -1
		evictLo, evictHi := 0, 0
		for i := len(c.freeSegments) - 1; i >= 0; i-- {
			if !c.freeResident[i] || i < len(c.freeDirty) && c.freeDirty[i] ||
				c.freeSegmentProtected(i, edits) {
				continue
			}
			lo, hi := c.segmentSpan(c.reusable, i)
			// A clean page can replace memory only when every extent it names
			// is in the resident set. A smaller span means some are fenced in
			// the reclaimer and rereading would duplicate them.
			if hi-lo != int(c.freeSegments[i].Count) {
				continue
			}
			evict, evictLo, evictHi = i, lo, hi
			break
		}
		if evict < 0 {
			if changed {
				_ = c.rebuildReusableIndex()
			}
			return storeio.ErrRetiredExtentCapacity
		}
		copy(c.reusable[evictLo:], c.reusable[evictHi:])
		clear(c.reusable[len(c.reusable)-(evictHi-evictLo):])
		c.reusable = c.reusable[:len(c.reusable)-(evictHi-evictLo)]
		c.freeResident[evict] = false
		c.freeNonResident++
		changed = true
	}
	if changed {
		return c.rebuildReusableIndex()
	}
	return nil
}

func (c *Table) freeSegmentProtected(
	segmentRank int, edits []storeio.ReuseEdit,
) bool {
	for _, edit := range edits {
		if c.segmentOfFreeOffset(edit.Before.Offset) == segmentRank {
			return true
		}
	}
	return false
}

// releaseNonResidentHolders makes each nonresident segment page the only
// holder of the extents in its range. A fold writes into a page every free
// extent in that page's range, including ones memory still holds: allocatable
// extents in c.reusable and fenced ones in the reclaimer. If memory kept them,
// the next read of the page would count each twice, or count as free an
// extent memory has since handed out. So memory lets them go here, after the
// fold is published. Reading the page back restores them exactly as a replay
// at open does: allocatable ones into c.reusable, and ones still fenced by
// their retired generation into the reclaimer.
func (c *Table) releaseNonResidentHolders() {
	ranges := c.freeNonResidentRanges[:0]
	for i, segment := range c.freeSegments {
		if i < len(c.freeResident) && c.freeResident[i] {
			continue
		}
		low, high := segment.FirstOffset, ^uint64(0)
		if i == 0 {
			low = 0
		}
		if i+1 < len(c.freeSegments) {
			high = c.freeSegments[i+1].FirstOffset
		}
		if n := len(ranges); n != 0 && ranges[n-1][1] == low {
			ranges[n-1][1] = high
			continue
		}
		ranges = append(ranges, [2]uint64{low, high})
	}
	c.freeNonResidentRanges = ranges
	if len(ranges) == 0 {
		return
	}
	kept, at := c.reusable[:0], 0
	for _, extent := range c.reusable {
		for at < len(ranges) && ranges[at][1] <= extent.Offset {
			at++
		}
		if at < len(ranges) && ranges[at][0] <= extent.Offset {
			continue
		}
		kept = append(kept, extent)
	}
	if len(kept) != len(c.reusable) {
		clear(c.reusable[len(kept):])
		c.reusable = kept
		c.rebuildReusableIndexOrInvalidate()
	}
	c.reclaimer.ForgetPendingRanges(ranges)
	// The publication may have moved extents that no durable root named from
	// the reclaimer to retirementAbsorbed. The pages hold those as well.
	absorbed := slices.DeleteFunc(c.retirementAbsorbed, func(extent storeio.FreeExtent) bool {
		at, inside := slices.BinarySearchFunc(ranges, extent.Offset, func(r [2]uint64, offset uint64) int {
			return cmp.Compare(r[0], offset)
		})
		return inside || at != 0 && extent.Offset < ranges[at-1][1]
	})
	if len(absorbed) != len(c.retirementAbsorbed) {
		c.retirementAbsorbed = absorbed
		c.holePunchScheduler.ResetAbsorbedCursor()
	}
}

// resetFreeDirty declares every published segment to match the in-memory set,
// which is true exactly after a fold has written the ones that did not.
func (c *Table) resetFreeDirty() {
	c.freeDirty = resetBoolSlice(c.freeDirty, len(c.freeSegments))
	c.freeNamed = resetBoolSlice(c.freeNamed, len(c.freeSegments))
	c.freeDirtyCount = 0
	c.freeDirtyAll = len(c.freeSegments) == 0
	if len(c.freeResident) != len(c.freeSegments) {
		// A fold republishes the whole index, so residency has to be restated
		// against the new segment list. Everything a fold wrote it also read, and
		// everything it carried forward it did not: the two lists are rebuilt
		// together in commitFreeLog, and this is the fallback for the paths that
		// do not go through it.
		c.freeResident = resetBoolSlice(c.freeResident, len(c.freeSegments))
	}
}

// segmentOfFreeOffset returns the published segment that owns offset, or -1 when
// no index has been published yet.
//
// The first segment owns everything below its own first offset and the last
// owns everything above, so every offset in the file has exactly one owner
// however far the free set has drifted from the index. Routing a change to one
// owner is what lets a fold rewrite one segment instead of all of them.
func (c *Table) segmentOfFreeOffset(offset uint64) int {
	if len(c.freeSegments) == 0 {
		return -1
	}
	lo, hi := 0, len(c.freeSegments)
	for lo < hi {
		middle := int(uint(lo+hi) >> 1)
		if c.freeSegments[middle].FirstOffset <= offset {
			lo = middle + 1
		} else {
			hi = middle
		}
	}
	if lo == 0 {
		return 0
	}
	return lo - 1
}

// markFreeDirty records that the segment owning offset no longer matches its
// durable page. Marking is deliberately conservative: a segment marked without
// having changed costs one page rewrite at the next fold, while a segment that
// changed without being marked is published stale, and a stale segment
// advertises space a live page occupies.
func (c *Table) markFreeDirty(offset uint64) {
	index := c.segmentOfFreeOffset(offset)
	if index >= 0 && index < len(c.freeNamed) {
		c.freeNamed[index] = true
	}
	if c.freeDirtyAll {
		return
	}
	if index < 0 {
		c.freeDirtyAll = true
		return
	}
	if index < len(c.freeDirty) && !c.freeDirty[index] {
		c.freeDirty[index] = true
		c.freeDirtyCount++
	}
}

// freeReplayDemand bounds the free set a replay of the published chain plus
// this commit's deltas would build: the published extents of every segment
// the chain names, and one possible insertion per chain record. Spilled delta
// pages are counted full.
func (c *Table) freeReplayDemand() int {
	// Name segments from the records themselves, so the bound cannot depend
	// on every producer of a delta having marked its segment.
	for _, delta := range c.freeDeltas {
		if index := c.segmentOfFreeOffset(delta.Extent.Offset); index >= 0 && index < len(c.freeNamed) {
			c.freeNamed[index] = true
		}
	}
	extents := 0
	for i, segment := range c.freeSegments {
		if i < len(c.freeNamed) && c.freeNamed[i] {
			if uint64(segment.Count) > uint64(math.MaxInt-extents) {
				return math.MaxInt
			}
			extents += int(segment.Count)
		}
	}
	spilledRecords, ok := checkedFileFreeScratchProduct(len(c.freeDeltaPages), c.freeDeltaPerPage)
	if !ok {
		return math.MaxInt
	}
	records, ok := checkedFileFreeScratchSum(
		c.inlineFree.Len(),
		spilledRecords,
		len(c.freeDeltas),
	)
	if !ok {
		return math.MaxInt
	}
	return storeio.FreeLogReplayDemand(extents, records)
}

// freeDirtySegments reports how many segments the next fold would rewrite.
func (c *Table) freeDirtySegments() int {
	if c.freeDirtyAll {
		return max(1, freeLogPageCount(len(c.reusable), c.freeImagePerPage))
	}
	return c.freeDirtyCount
}
