package durable

import (
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// The durable free set, and why it is a log rather than a tree.
//
// Reclaimed space is only free once it is written down. The B+tree that used to
// hold it could persist exactly one edit per commit, because mutating a tree
// costs pages, allocating those pages changes the free set, and a changed free
// set changes the tree's shape. Everything a commit reclaimed past the first
// extent stayed in memory and was abandoned at the next restart, clean or not,
// so identical write volume consumed progressively more space across restarts.
// The measured reproduction lives in docs/performance.md.
//
// A flat log breaks that cycle because a record can describe its own
// allocation. Content is fixed once an extent is chosen, so d records need
// p = ceil(d/capacity) pages, allocating those adds at most p more records, and
// the recomputation converges. A commit therefore writes its complete diff, and
// the in-memory set and the durable set are the same set — which is the
// property the tests assert after every commit, because its violation is what
// corrupts.
//
// Two failure directions are not symmetric. Under-reporting free space leaks
// and is recoverable; over-reporting hands out space a live page occupies and
// is not. Every bound here therefore refuses to reclaim rather than refusing to
// be exact: a full arena stops taking extents, an oversized diff folds instead
// of truncating, and a replay that cannot prove its result is disjoint fails.
//
// What the log costs per commit is a second question, and it is the one that
// decides whether this scales. Folding used to rewrite the whole image, so the
// image had to be small enough to rewrite — sixteen pages, about 2,700 extents,
// roughly 11 MiB of trackable free space at the 4 KiB page size — and a store
// that fragmented past that could no longer write down space it had reclaimed.
// The image is now a set of independently addressed segments named by an index,
// a fold rewrites only the segments a commit changed, and what must fit inside
// one commit is a directory of the free set rather than the free set. See
// foldFreeLog in store_file_free_image.go for the mechanics and
// internal/storeio/free_index.go for the durable shape.

const (
	// freeReclaimBatch bounds how many retired extents one commit folds into the
	// free set. A maximum-width primary checkpoint retires about 509 extents, so
	// 512 lets the next foreground checkpoint service that complete fixed window
	// instead of accumulating roughly half of it on every cycle. The merge
	// scratch remains a fixed allocation. A batch whose exact delta does not fit
	// FreeLogMaxDeltaPages takes the already-bounded segmented fold path; the
	// reclaimer keeps whatever does not fit and offers it again next commit.
	freeReclaimBatch = 512
	// One reclaimed extent can coalesce with the durable neighbours on both
	// sides. Retain that complete worst-case representation until syncFreeLogFor
	// selects its bounded segmented fold. A second batch after an aborted
	// transaction still hits appendFreePending's conservative whole-image
	// fallback, keeping repeated-failure memory fixed.
	freePendingCapacity = 2*freeReclaimBatch + 1
	// freeLogMinFoldChain is the shortest chain worth folding. The fold point is
	// otherwise the size of the image, and an image of one page would then force
	// a fold every commit, doubling metadata writes to save four pages.
	freeLogMinFoldChain = 4
	// freeLogAllocationRounds bounds the delta-page fixed point before the
	// writer stops reusing space and appends the remainder instead. Two rounds
	// suffice in every case the arithmetic admits; the third exists so that
	// termination does not depend on that argument being right.
	freeLogAllocationRounds = 3
)

// freeLogCommit is what one commit decided to do to the durable free log. It is
// applied to in-memory bookkeeping only after Publish succeeds: an aborted
// transaction leaves the previously published chain on disk, and the store must
// go on describing the free set relative to that chain rather than to pages
// that were never written.
type freeLogCommit struct {
	head   storeio.PageRef
	inline *storeio.InlineFreeDelta
	// changed distinguishes "wrote a new chain head" from "the free set did not
	// move, so the published head still describes it".
	changed bool
	folded  bool
}

// freeExtentEnd returns extent.Offset + extent.Length and false on uint64 overflow.
func freeExtentEnd(extent storeio.FreeExtent) (uint64, bool) {
	if extent.Length > math.MaxUint64-extent.Offset {
		return 0, false
	}
	return extent.Offset + extent.Length, true
}

func compareFreeExtentOffset(a, b storeio.FreeExtent) int {
	switch {
	case a.Offset < b.Offset:
		return -1
	case a.Offset > b.Offset:
		return 1
	default:
		return 0
	}
}

// restoreFencedExtents splits the replayed free set into what the allocator may
// hand out now and what is still fenced, and gives the fenced part back to the
// reclaimer.
//
// This is the other half of writing retirements down at the commit that makes
// them. The durable free set is the whole free set, including extents a reader
// or the alternate recovery root can still reach; only the generation stamp
// distinguishes them, and only the store applies it. Putting a fenced extent
// into c.reusable would hand it out — c.reusable is exactly the array the
// allocator scans and it carries no floor — so the split has to happen here,
// once, before anything can allocate.
//
// The floor is the same one refreshReusable uses every commit: an extent is
// reusable when no active reader and no recovery root can still name the
// generation that retired it. At open there are no readers, so the floor is the
// alternate superblock's generation, and everything the last session retired in
// its final two commits comes back fenced rather than free — which is exactly
// what it is.
func (c *Table) restoreFencedExtents(state *fileStoreState, before int) error {
	floor := c.effectiveRecoveryFloor(state.root.Generation)
	fenced := c.freeReclaimed[:0]
	kept := c.reusable[:before]
	for _, extent := range c.reusable[before:] {
		if extent.RetiredGeneration >= floor {
			fenced = append(fenced, extent)
			continue
		}
		kept = append(kept, extent)
	}
	c.freeReclaimed = fenced
	if err := c.reclaimer.Restore(fenced); err != nil {
		return err
	}
	clear(c.reusable[len(kept):])
	c.reusable = kept
	return nil
}

// refreshReusable brings the in-memory free set up to date before a commit
// begins: it replays the durable log once per open, then folds in whatever the
// reclaimer can now prove no reader and no recovery root can still reach.
func (c *Table) refreshReusable(state *fileStoreState) error {
	return c.refreshReusableFor(
		state, c.options.maxTransactionPages, c.freeFoldLimit,
	)
}

// refreshReusableFor applies the reservation geometry of the operation about
// to begin. Point mutations neither reserve the batch retirement headroom nor
// let reclamation dirty more free-image segments than their smaller fold can
// rewrite.
func (c *Table) refreshReusableFor(
	state *fileStoreState, transactionPages, foldLimit int,
) error {
	if !c.freeLoaded {
		before := len(c.reusable)
		reusable, pages, err := storeio.ReplayInlineFreeLog(
			c.cache, &c.inlineFree,
			fileStoreFreeLogBounds(state),
			c.reusable, c.freeSetLimit, c.freeResidentBudget,
		)
		if err != nil {
			clear(c.reusable[before:])
			c.reusable = c.reusable[:before]
			return err
		}
		c.reusable = reusable
		if err := c.restoreFencedExtents(state, before); err != nil {
			clear(c.reusable[before:])
			c.reusable = c.reusable[:before]
			return err
		}
		if len(c.reusable) > before {
			// A no-op Flush may have completed an empty process-local sweep before
			// the durable free log is lazily replayed. Make the first replayed
			// reusable identity visible without discarding any earlier progress.
			c.rewindHolePunchReusable(c.reusable[before].Offset)
		}
		c.freeSegments = append(c.freeSegments[:0], pages.Segments...)
		c.freeResident = append(c.freeResident[:0], pages.Resident...)
		c.freeIndexPages = append(c.freeIndexPages[:0], pages.Index...)
		c.freeDeltaPages = append(c.freeDeltaPages[:0], pages.Delta...)
		c.resetFreeNonResident()
		// Every segment the replayed chain had records for is already stale on
		// disk: the records won, so the page they overrode no longer describes
		// what the store now holds. Marking them here is what lets the first fold
		// after an open rewrite exactly those and carry the rest by reference.
		c.resetFreeDirty()
		// The replay just read every segment the published chain names, and
		// nothing else beyond its residency budget: the resident set bounds the
		// named set from above.
		copy(c.freeNamed, c.freeResident)
		for _, record := range c.freePending {
			c.markFreeDirty(record.Extent.Offset)
		}
		if len(pages.Delta) != 0 {
			c.freeDirtyAll = true
		}
		if err := c.rebuildReusableIndex(); err != nil {
			return err
		}
		c.freeLoaded = true
	}
	if len(c.retirementAbsorbed) != 0 {
		slices.SortFunc(c.retirementAbsorbed, compareFreeExtentOffset)
		if err := c.mergeReusable(c.retirementAbsorbed); err != nil {
			return err
		}
		clear(c.retirementAbsorbed)
		c.retirementAbsorbed = c.retirementAbsorbed[:0]
		c.holePunchAbsorbedCursor = 0
	}
	durable := c.committer.DurableGeneration()
	c.cache.MarkDurable(durable)
	// Async publication can fill the retirement table behind the physical
	// committer even after the reader that caused the pressure has released its
	// lease. Waiting only when the remaining slots cannot hold one worst-case
	// transaction advances the recovery-root fence before this transaction
	// starts, so the ordinary drain below can make room without mutating an
	// in-flight allocator. This is pressure relief, not a steady-state fence:
	// the normal async path remains wait-free while it has configured headroom.
	//
	// A manual committer must not take this wait. Its worker deliberately stays
	// asleep until Flush authorizes a checkpoint, so waiting for a merely
	// published generation here would deadlock Snapshot while holding writer.
	// Manual publication also has a stronger no-reader proof available later:
	// PublishInlineRetiring can supersede and extract exact never-durable writes.
	// Let the exact RetireBatch admission at the end of preparation enforce the
	// bound on that lane; it fails before publication if the actual retirement
	// set (rather than this worst-case estimate) cannot fit.
	retired := c.reclaimer.Stats()
	leases := c.leases.Stats(state.root.Generation)
	reserve := uint64(min(transactionPages, int(retired.Capacity)))
	if c.options.Durability == DurabilityAsyncVisible &&
		leases.Active == 0 && retired.Pending > retired.Capacity-reserve &&
		durable < state.root.Generation {
		if err := c.waitPublished(state.root.Generation); err != nil {
			return err
		}
	}
	// Reclaim as many extents as the arena has room for, rather than declining
	// the batch whenever the pending set is larger than the room left. That
	// guard protected a real invariant — c.reusable is backed by a fixed
	// off-heap block and must never be reallocated onto the Go heap — but it
	// enforced it by doing nothing at all, which is self-defeating: this call
	// is the only drain of the pending set. Once it declined, the pending set
	// could only grow, so it never fell back under the bound, so the call
	// never resumed. It reached its own capacity a few commits later and
	// RetireBatch began failing every write, and releasing the snapshot that
	// started it did not recover the store — only restarting the process did,
	// abandoning every pending extent. The bound now limits how much moves
	// instead of whether anything moves.
	oldestRecovery := c.effectiveRecoveryFloor(state.root.Generation)
	room := max(0, c.freeSetLimit-len(c.reusable))
	batch, err := c.reclaimer.AppendReusable(
		c.freeReclaimed[:0], state.root.Generation, oldestRecovery,
		min(room, freeReclaimBatch),
	)
	if err != nil {
		return err
	}
	// Reclamation is the only thing that scatters changes across segments, and a
	// fold has to rewrite every segment one commit dirtied. Trimming the batch by
	// the segments it would dirty is therefore what keeps a fold bounded, and it
	// costs nothing: what does not fit stays pending and is offered again at the
	// next commit, exactly as an over-large batch already was.
	batch, err = c.trimBatchToFoldReserve(batch, foldLimit)
	if err != nil {
		return err
	}
	if len(batch) == 0 {
		return nil
	}
	slices.SortFunc(batch, compareFreeExtentOffset)
	c.freeReclaimed = batch
	return c.mergeReusable(batch)
}

func fileStoreFreeLogBounds(
	state *fileStoreState,
) storeio.FreeLogBounds {
	bounds := storeio.FreeLogBounds{
		FileEnd:       state.fileEnd,
		NextLogicalID: state.root.NextLogicalID,
	}
	if extent, ok := storeio.StateRootPageCatalogExtent(state.root); ok {
		bounds.ProtectedExtent = extent
	}
	return bounds
}

// trimBatchToFoldReserve drops the tail of an offset-sorted batch that would
// push the number of dirty segments past what one fold may rewrite.
//
// It counts segments rather than extents because the fold reserve is a page
// budget: a hundred reclaimed extents inside one segment cost one page, and
// two extents in two segments cost two. Dropping the tail rather than the whole
// batch matters for the same reason refreshReusable stopped declining batches
// outright — this call is the only drain of the pending set, and a drain that
// refuses to move anything is a drain that never resumes.
func (c *Table) trimBatchToFoldReserve(
	batch []storeio.FreeExtent,
	foldLimit int,
) ([]storeio.FreeExtent, error) {
	if c.freeDirtyAll || len(c.freeSegments) == 0 {
		return batch, nil
	}
	// Half the reserve is left for the segments this commit's own allocations
	// dirty and for the splits a grown segment causes.
	budget := c.freeFoldPageLimitFor(foldLimit)/2 - c.freeDirtyCount
	if budget <= 0 {
		budget = 1
	}
	seen, last := 0, -1
	for i, extent := range batch {
		index := c.segmentOfFreeOffset(extent.Offset)
		if index == last || index >= 0 && index < len(c.freeDirty) && c.freeDirty[index] {
			continue
		}
		last = index
		seen++
		if seen > budget {
			// AppendReusable has already taken these out of the reclaimer, so the
			// tail has to be handed back rather than simply not used. Dropping it
			// would lose the extents outright: nothing else remembers them, which
			// is the same shape as the restart leak this subsystem just closed.
			if err := c.reclaimer.RetireBatch(batch[i:]); err != nil {
				return nil, err
			}
			return batch[:i], nil
		}
	}
	return batch, nil
}

// mergeReusable folds an offset-sorted batch of newly reclaimed extents into
// the offset-sorted free set and records the resulting durable diff.
//
// It coalesces across the whole set, not merely within the batch. The tree
// coalesced only within a batch because it could not afford to edit a neighbour
// it had not already touched; a free set that never re-merges fragments until
// no single extent can serve a document page, at which point a store with
// megabytes free grows the file anyway.
func (c *Table) mergeReusable(batch []storeio.FreeExtent) error {
	head, count := len(c.reusable), len(batch)
	if count > cap(c.reusable)-head || head+count > c.freeSetLimit {
		return storeio.ErrRetiredExtentCapacity
	}
	// Everything strictly below, and not adjacent to, the batch's lowest extent
	// is untouched: the set is kept coalesced, so nothing before this point can
	// absorb or be absorbed by anything in the batch. Skipping that prefix makes
	// the cost proportional to the affected region instead of to the whole set.
	low, high := 0, head
	for low < high {
		middle := int(uint(low+high) >> 1)
		if end, ok := freeExtentEnd(c.reusable[middle]); ok && end < batch[0].Offset {
			low = middle + 1
		} else {
			high = middle
		}
	}
	base := low
	// A reclaimed range can merge with the existing predecessor selected at
	// base, producing one new identity whose offset is below batch[0]. Rewind
	// only to that first affected identity so the monotone foreground punch
	// sweep sees the new bytes without rescanning the stable prefix.
	affectedOffset := batch[0].Offset
	if base < head {
		affectedOffset = min(affectedOffset, c.reusable[base].Offset)
	}
	c.rewindHolePunchReusable(affectedOffset)
	c.reusable = c.reusable[:head+count]
	// Merge right to left, in place. The write cursor stays strictly above the
	// unread set-side index — w = i + j + 2 (+1 while an extent is held) with
	// j >= -1 — so output can overwrite the region the merge has already
	// consumed. That is what the batch's separate scratch buys: two adjacent
	// runs inside one array cannot be merged in place in either direction.
	i, j, w := head-1, count-1, head+count
	var held storeio.FreeExtent
	holding, durable, changed := false, false, false
	flush := func() {
		w--
		c.reusable[w] = held
		// A record is needed when the offset is new to the durable set or when
		// what lives at that offset has changed length. An extent that passed
		// through untouched is already on disk.
		if !durable || changed {
			c.appendFreePending(storeio.FreeDelta{Op: storeio.FreeOpSet, Extent: held})
		}
	}
	for i >= base || j >= 0 {
		var extent storeio.FreeExtent
		fromSet := j < 0 || i >= base && c.reusable[i].Offset > batch[j].Offset
		if fromSet {
			extent = c.reusable[i]
			i--
		} else {
			extent = batch[j]
			j--
		}
		if holding {
			end, ok := freeExtentEnd(extent)
			// Overlap or overflow means the same range was reclaimed twice or
			// was never retired. Publishing it would advertise live space;
			// refusing the commit only stalls reclamation.
			if !ok || end > held.Offset {
				return fmt.Errorf("%w: overlapping reclaimed extents", storeio.ErrFreeLogCorrupt)
			}
			if end == held.Offset {
				if held.Length > math.MaxUint64-extent.Length {
					return fmt.Errorf("%w: free extent length overflow", storeio.ErrFreeLogCorrupt)
				}
				if durable {
					// The absorbed extent's offset stops naming anything. Its
					// space is not lost: it is now the tail of the extent below.
					c.appendFreePending(storeio.FreeDelta{
						Op: storeio.FreeOpDelete, Extent: storeio.FreeExtent{Offset: held.Offset},
					})
				}
				held = storeio.FreeExtent{
					Offset: extent.Offset, Length: extent.Length + held.Length,
					RetiredGeneration: max(extent.RetiredGeneration, held.RetiredGeneration),
				}
				durable, changed = true, true
				continue
			}
			flush()
		}
		held, holding, durable, changed = extent, true, true, false
	}
	if holding {
		flush()
	}
	moved := copy(c.reusable[base:], c.reusable[w:head+count])
	clear(c.reusable[base+moved:])
	c.reusable = c.reusable[:base+moved]
	return c.rebuildReusableIndex()
}

// appendFreePending records a change the durable log does not yet carry. The
// list survives an aborted transaction, because refreshReusable's edits to the
// in-memory set are not rolled back and would otherwise never reach disk.
func (c *Table) appendFreePending(delta storeio.FreeDelta) {
	// Once a fold is required the list is dead weight: the fold rebuilds every
	// segment straight from memory, so nothing accumulated here can still matter.
	// Overflowing into a fold is also what keeps the list bounded across a run
	// of consecutive aborts.
	//
	// Requiring a fold therefore has to dirty everything. The list is what told
	// the next fold which segments had moved, and a fold that dropped the list
	// without dirtying every segment would carry stale segment pages forward by
	// reference — publishing, as free, space the store had already taken back.
	if c.freeFoldRequired {
		return
	}
	c.markFreeDirty(delta.Extent.Offset)
	if len(c.freePending) == cap(c.freePending) {
		c.freeFoldRequired = true
		c.freeDirtyAll = true
		c.freePending = c.freePending[:0]
		return
	}
	c.freePending = append(c.freePending, delta)
}

func (c *Table) syncFreeLogFor(
	tx *storeio.WriteTransaction, state *fileStoreState, foldLimit int,
) (freeLogCommit, error) {
	// The fold planner retains ranges into c.reusable and uses
	// freeImageScratch until every free-log page is staged. Lazy promotion may
	// reorder the resident slice and uses the same bounded scratch, so freeze
	// promotion here. Allocation from extents already made resident remains
	// indexed and enabled.
	tx.DisableReusablePromotion()
	c.freeNewSegments = c.freeNewSegments[:0]
	c.freeNewIndex = c.freeNewIndex[:0]
	c.freeNewDelta = c.freeNewDelta[:0]
	forceFold := false
	if c.canTrimTailFreeExtent(tx, state, foldLimit) {
		if trimmed := tx.TrimTailFreeExtent(c.tailTrimFloorLocked(state)); trimmed > 0 {
			forceFold = true
		}
	}
	// The extents this commit retires are free space the moment it publishes,
	// fenced only by their generation, so they belong in the durable set now.
	// They used to live in the reclaimer's memory until the fence lifted, which
	// meant the last two commits of every session were never written down: an
	// open-write-close cycle abandoned a fixed three pages and the file grew
	// linearly with restart count while the content did not.
	c.markRetirementsDirty()
	deltas, err := c.appendFreeAllocationDeltas(
		append(c.freeDeltas[:0], c.freePending...), tx.ReuseEdits(), 0)
	if err != nil {
		return freeLogCommit{}, err
	}
	c.freeDeltas = c.appendRetirementDeltas(deltas)
	c.nextInlineFree = c.inlineFree
	// A commit that neither consumed nor reclaimed free space leaves the durable
	// set exactly as the published chain already describes it. Keeping the old
	// head is not a micro-optimisation: writing an empty delta every commit
	// would drive the chain to its fold threshold, and rewrite the whole image,
	// for no change at all.
	if !c.freeFoldRequired && !forceFold && len(c.freeDeltas) == 0 {
		return freeLogCommit{
			head: state.freeHead, inline: &c.nextInlineFree,
		}, nil
	}
	live := c.liveReusable()
	// A fold must rewrite every dirty segment in one commit, because the delta
	// chain it truncates is what described those segments' changes. So the
	// number of dirty segments is also a fold trigger: letting it drift past the
	// fold reserve would leave a commit that must fold and cannot.
	// The chain also has to stay replayable: an open reads every segment the
	// chain names, so the chain must be folded before those segments' extents
	// and its records outgrow the free set an open may build.
	if c.freeFoldRequired || forceFold ||
		c.freeDirtySegments() >= c.freeFoldPageLimitFor(foldLimit)/2 {
		return c.foldFreeLog(tx, state, live, foldLimit)
	}
	if c.freeReplayDemand() > c.freeSetLimit {
		c.freeReplayFolds++
		return c.foldFreeLog(tx, state, live, foldLimit)
	}
	if err := c.nextInlineFree.Append(
		c.freeDeltas, uint32(c.options.PageSize), tx.FileEnd(),
	); err == nil {
		return freeLogCommit{
			head:   c.nextInlineFree.ExternalPrev(),
			inline: &c.nextInlineFree, changed: true,
		}, nil
	} else if !errors.Is(err, storeio.ErrInlineFreeDeltaFull) {
		return freeLogCommit{}, err
	}

	// Size a spill against the worst case before allocating anything. A commit
	// that discovered halfway through that it needed to fold would already own
	// unstaged delta pages and could not publish.
	room := storeio.FreeLogMaxChainPages - len(c.freeDeltaPages)
	need := freeLogPageCount(
		c.inlineFree.Len()+len(c.freeDeltas)+2*storeio.FreeLogMaxDeltaPages,
		c.freeDeltaPerPage,
	)
	if need > min(room, storeio.FreeLogMaxDeltaPages) ||
		len(c.freeDeltaPages)+need > c.freeFoldThreshold() {
		return c.foldFreeLog(tx, state, live, foldLimit)
	}
	c.freeSpill = c.freeSpill[:0]
	for rank := 0; rank < c.inlineFree.Len(); rank++ {
		delta, ok := c.inlineFree.DeltaAt(rank)
		if !ok {
			return freeLogCommit{}, storeio.ErrFreeLogCorrupt
		}
		c.freeSpill = append(c.freeSpill, delta)
	}
	return c.writeFreeDeltaChain(
		tx, c.inlineFree.ExternalPrev(), c.inlineFree.IndexHead(), 0, false,
		c.freeSpill,
	)
}

// finalizeReusable drops the entries this commit consumed whole. Their removal
// is already on disk as a delete record, so the in-memory set and the durable
// set agree again the moment this returns.
func (c *Table) finalizeReusable() {
	out := c.reusable[:0]
	for _, extent := range c.reusable {
		if extent.Length != 0 {
			out = append(out, extent)
		}
	}
	clear(c.reusable[len(out):])
	c.reusable = out
	if !c.freeExtentIndex.Rebuild(c.reusable, c.freeExtentMaxima) {
		// Construction sizes the maxima arena from cap(c.reusable), so this can
		// only fail after an internal slice-capacity violation. Publication has
		// already succeeded; leave an invalid index that makes the next writer
		// fail closed rather than silently falling back to an inexact lookup.
		c.freeExtentIndex = storeio.FreeExtentIndex{}
	}
}

func (c *Table) liveReusable() int {
	live := 0
	for _, extent := range c.reusable {
		if extent.Length != 0 {
			live++
		}
	}
	return live
}

func resetBoolSlice(dst []bool, n int) []bool {
	dst = slices.Grow(dst[:0], n)[:n]
	clear(dst)
	return dst
}

func freeLogPageCount(records, perPage int) int {
	if records <= 0 || perPage <= 0 {
		return 0
	}
	return (records-1)/perPage + 1
}
