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
// part leaves out. An exact index keeps the changes of all leaves until the
// last commit.
func (c *Table) canFoldInPartsLocked() bool {
	if !c.syncPointCuts || !c.packedLogicalCutEnabled() || !c.syncJournalLane() ||
		c.primaryTailSplit != nil {
		return false
	}
	state := c.state.Load()
	return state != nil && c.waitsForPartsLocked(state)
}

// waitsForPartsLocked reports whether a table with that state takes parts at
// all.
func (c *Table) waitsForPartsLocked(state *fileStoreState) bool {
	return !c.isColumnar() && c.checkpointGroup.Load() == nil &&
		(c.primaryExactActive() && state.root.Options&storeio.StateOptionTinIndexes == 0 ||
			!primarySlotGeometryMaintained(state.root))
}

// waitsInPartsLocked reports whether the next rows may wait for a checkpoint of
// several parts. Those that Open replays may as well: the journal keeps them
// until the last commit.
func (c *Table) waitsInPartsLocked(state *fileStoreState) bool {
	return c.waitsForPartsLocked(state) &&
		(c.useSyncPointCut() || c.journalReplaying && c.canFoldInPartsLocked())
}

// foldNeedsPartsLocked reports whether the waiting rows need another part
// before the last commit of the checkpoint.
func (c *Table) foldNeedsPartsLocked() bool {
	overlay := c.overlay()
	return overlay != nil &&
		(overlay.dirtyBytes.Load() > overlay.dirtyByteLimit || overlay.bucketCount.Load() > overlay.bucketLimit) &&
		!overlay.ramSplitActive.Load() && overlay.runs.count == 0 && c.canFoldInPartsLocked()
}

// foldPartLocked commits some of the waiting leaves and writes the commit to
// the file, so that the next part finds a clean cache.
func (c *Table) foldPartLocked() error {
	view, ok := c.writerLogicalView()
	if !ok || view.state == nil {
		return storeio.ErrGenerationOrder
	}
	// The root of a part takes a generation between the last root's and that of
	// the newest row, which the last commit takes.
	generation := view.state.root.Generation
	if base := c.primaryCheckpointBaseState(); base != nil {
		generation = max(generation, base.root.Generation)
	}
	generation++
	if generation >= view.generation {
		if err := c.advanceLogicalCutLocked(view, generation+1); err != nil {
			return err
		}
		c.journal.EndWindow()
	}
	if err := c.materializePrimaryCutLocked(generation); err != nil {
		return err
	}
	err := c.flushPartLocked()
	if err == nil && foldPartHook != nil {
		foldPartHook()
	}
	return err
}

// leaveLastPartGenerationLocked makes the visible rows newer than the root of the
// last part, because the last commit takes their generation.
func (c *Table) leaveLastPartGenerationLocked() error {
	overlay := c.overlay()
	if overlay == nil || !overlay.partial.Load() {
		return nil
	}
	view, ok := c.writerLogicalView()
	base := c.primaryCheckpointBaseState()
	if !ok || view.state == nil || base == nil {
		return storeio.ErrGenerationOrder
	}
	if view.generation > base.root.Generation {
		return nil
	}
	if err := c.advanceLogicalCutLocked(view, base.root.Generation+1); err != nil {
		return err
	}
	c.journal.EndWindow()
	return nil
}

// flushPartLocked writes the commits of a part to the file. The journal keeps
// its rows.
func (c *Table) flushPartLocked() error {
	deferred := c.deferTopologyRecycle
	c.deferTopologyRecycle = true
	err := c.flushPublishedPhysicalLocked()
	c.deferTopologyRecycle = deferred
	return err
}

// structuralPart makes a structural commit one part of a checkpoint. The commit
// moves leaves from memory to the file, so the routes in memory stay and only
// the places of its leaves change.
type structuralPart struct {
	visible    storeio.StateRoot // what readers see before and after
	storedRows uint64            // the rows in the leaves under the new root
	leaves     []structuralPartLeaf
}

type structuralPartLeaf struct {
	route  storeio.ResidentPrimaryRoute
	stored storeio.PageRef
}

// publishStructuralPart installs the state of a structural part. The caller
// holds the snapshot gate and the reader fence.
func (c *Table) publishStructuralPart(state *fileStoreState, part *structuralPart, cut uint64) {
	c.pageValidator.update(state)
	router := c.primaryRouter.Load()
	for i := range part.leaves {
		leaf := &part.leaves[i]
		memory := leaf.route.Ref
		router.UpdateLeaf(leaf.route, leaf.stored, part.visible.Generation)
		c.retirePrimaryVolatileRefLocked(memory)
	}
	c.pageValidator.advanceGeneration(part.visible.Generation)
	c.installFileState(state)
	c.writerCut.Store(cut)
	c.logicalCut.Store(cut)
	c.primaryCheckpointBase = state
	c.overlay().partial.Store(true)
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
	overlay.partial.Store(true)
	for i := range c.primaryPendingParents {
		overlay.markBucketFolded(c.primaryPendingParents[i].leafRoute.Bucket, visible)
	}
}

// partBytes is how many reserved bytes one part folds. The first part shares
// the cache with the leaf splits that wait for the same checkpoint.
func (o *primaryUnifiedOverlay) partBytes() uint64 { return o.dirtyByteLimit / 2 }

// firstLeaves returns the first leaves by bucket with up to limit reserved
// bytes, and no more than one commit takes. It always returns one.
func (o *primaryUnifiedOverlay) firstLeaves(leaves []primaryWaitingLeaf, limit uint64) []primaryWaitingLeaf {
	slices.SortFunc(leaves, func(a, b primaryWaitingLeaf) int { return cmp.Compare(a.bucket, b.bucket) })
	total := uint64(0)
	for i := range leaves {
		slot, ok := o.bucketSlot(leaves[i].bucket)
		if !ok {
			continue
		}
		total += uint64(o.buckets[slot].reservedBytes.Load())
		if i != 0 && total > limit || i == int(o.bucketLimit) {
			return leaves[:i]
		}
	}
	return leaves
}

// waitingRowsExcept is the net number of rows that the waiting changes add to
// all leaves but those of parents.
func (o *primaryUnifiedOverlay) waitingRowsExcept(parents []filePrimaryPendingParent) int {
	rows, folded := 0, o.folded.Load()
	for i := range o.usedBuckets {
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
