package durable

import (
	"cmp"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// A commit holds every page it writes in the cache, so one commit can write
// only so many leaves. A table whose journal has every waiting row does not
// need its checkpoint to fit: it writes the leaves in several commits, the
// parts, and the journal keeps its rows until the last one. The root of an
// earlier part is marked with StateOptionPartialFold, so a crash between two
// parts replays the whole journal over leaves that have some of its rows.
//
// Without parts, the rows that may wait shrink with the size of the table:
// rows with random keys fill the budget with leaves that have one row each,
// and each checkpoint writes 64 KiB for every one of them.

// foldPartHook lets a test copy the files after a part.
var foldPartHook func()

// canFoldInPartsLocked reports whether the journal can restore the leaves that a
// part leaves out. An index has one overlay for all leaves, so its table can't
// fold only some of them.
func (c *Table) canFoldInPartsLocked() bool {
	if !c.syncPointCuts || !c.packedLogicalCutEnabled() || !c.syncJournalLane() ||
		c.isColumnar() || c.primaryTailSplit != nil || c.checkpointGroup.Load() != nil ||
		c.primaryExactActive() {
		return false
	}
	state := c.state.Load()
	return state != nil && !primarySlotGeometryMaintained(state.root)
}

// foldNeedsPartsLocked reports whether the waiting rows need another part
// before the last commit of the checkpoint.
func (c *Table) foldNeedsPartsLocked() bool {
	overlay := c.overlay()
	return overlay != nil && overlay.dirtyBytes.Load() > overlay.dirtyByteLimit &&
		!overlay.ramSplitActive.Load() && overlay.runCount == 0 && c.canFoldInPartsLocked()
}

// foldPartLocked commits some of the waiting leaves and writes the commit to
// the file, so that the next part finds a clean cache. It reports whether the
// table's rows moved to a generation that the journal has no record of.
func (c *Table) foldPartLocked() (skips bool, err error) {
	view, ok := c.writerLogicalView()
	if !ok || view.state == nil {
		return false, storeio.ErrGenerationOrder
	}
	// The root of a part takes a generation between the last root's and that of
	// the newest row, which the last commit takes.
	generation := view.state.root.Generation
	if base := c.primaryCheckpointBaseState(); base != nil {
		generation = max(generation, base.root.Generation)
	}
	generation++
	if generation >= view.generation {
		skips = true
		if err := c.advanceLogicalCutLocked(view, generation+1); err != nil {
			return skips, err
		}
	}
	if err := c.materializePrimaryCutLocked(generation); err != nil {
		return skips, err
	}
	deferred := c.deferTopologyRecycle
	c.deferTopologyRecycle = true
	err = c.flushPublishedPhysicalLocked()
	c.deferTopologyRecycle = deferred
	if err == nil && foldPartHook != nil {
		foldPartHook()
	}
	return skips, err
}

// advanceLogicalCutLocked shows the same rows at a later generation.
func (c *Table) advanceLogicalCutLocked(view fileLogicalView, generation uint64) error {
	cut, ok := packFileLogicalCut(generation, view.delta)
	if !ok {
		return storeio.ErrGenerationOrder
	}
	c.declareSameRows(generation)
	c.snapshotGate.Lock()
	c.beginReaderFence()
	c.primaryRouter.Load().AdvanceGeneration(generation)
	c.publishOverlayState(nil, cut, generation)
	c.endReaderFence()
	c.snapshotGate.Unlock()
	return nil
}

// publishFoldPart installs the state of a part, whose leaves the router already
// has. The logical cut stays at visible, the generation of the newest row.
// The caller holds the snapshot gate and the reader fence.
func (c *Table) publishFoldPart(state *fileStoreState, visible uint64) {
	c.pageValidator.advanceGeneration(visible)
	c.primaryRouter.Load().AdvanceGeneration(visible)
	c.installFileState(state)
	overlay := c.overlay()
	for i := range c.primaryPendingParents {
		overlay.markBucketFolded(c.primaryPendingParents[i].leafRoute.Bucket, visible)
	}
}

// partBytes is how many reserved bytes one part folds. The first part shares
// the cache with the leaf splits that wait for the same checkpoint.
func (o *primaryUnifiedOverlay) partBytes() uint64 { return o.dirtyByteLimit / 2 }

// firstBuckets moves the first buckets in key order with up to limit reserved
// bytes to the front, and returns their number. It always takes one.
func (o *primaryUnifiedOverlay) firstBuckets(
	buckets []storeio.BucketID, keys [][]byte, limit uint64,
) int {
	type entry struct {
		bucket storeio.BucketID
		key    []byte
	}
	var space [primaryUnifiedOverlayBuckets]entry
	sorted := space[:len(buckets)]
	for i := range sorted {
		sorted[i] = entry{buckets[i], keys[i]}
	}
	slices.SortFunc(sorted, func(a, b entry) int { return cmp.Compare(a.bucket, b.bucket) })
	count, total := 0, uint64(0)
	for ; count < len(sorted); count++ {
		slot, _ := o.bucketSlot(sorted[count].bucket)
		total += uint64(o.buckets[slot].reservedBytes.Load())
		if count != 0 && total > limit {
			break
		}
		buckets[count], keys[count] = sorted[count].bucket, sorted[count].key
	}
	return count
}

// waitingRowsExcept is the net number of rows that the waiting changes add to
// all leaves but those of parents.
func (o *primaryUnifiedOverlay) waitingRowsExcept(parents []filePrimaryPendingParent) int {
	rows, folded := 0, o.folded.Load()
	for i := range o.buckets {
		bucket := &o.buckets[i]
		if head := bucket.head.Load(); head != 0 && o.records[head-1].generation > folded {
			rows += int(bucket.rows.Load())
		}
	}
	for i := range parents {
		_, own := o.pendingBucketDeltas(parents[i].leafRoute.Bucket)
		rows -= own
	}
	return rows
}
