package durable

import (
	"bytes"
	"errors"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// overlayRAMSplitTablet records the durable anchor coordinates and replaced
// durable leaf refs for one tablet that has volatile RAM-only split leaves
// coexisting with pending primaryUnifiedOverlay buckets.
type overlayRAMSplitTablet struct {
	tabletID       uint32
	sampleKey      []byte
	sampleResident storeio.ResidentPrimaryRoute
	retiredDurable []storeio.PageRef
	// volatileLeaves counts the leaves the flush has to write.
	volatileLeaves int
	// mergedRows is how many more rows those leaves have than the ones they
	// replace, because a split merges the rows that wait for its leaf.
	mergedRows int
	// fences proves the tablet's routing still fits its anchor pages.
	fences storeio.TabletFencePages
}

// ramSplitTablet returns the pending entry for tabletID, or -1.
func (o *primaryUnifiedOverlay) ramSplitTablet(tabletID uint32) int {
	for i := range o.ramSplits {
		if o.ramSplits[i].tabletID == tabletID {
			return i
		}
	}
	return -1
}

// leafSplit is a full leaf that is about to become two in memory.
type leafSplit struct {
	route       storeio.ResidentPrimaryRoute
	rows, left  []storeio.CommonPrimaryLeafRecord // in key order, at their posting slots
	right       []storeio.CommonPrimaryLeafRecord
	stored      int // rows of the leaf's page
	waited      bool
	rightBucket storeio.BucketID
	fence       []byte // between the halves
	entry       overlayRAMSplitTablet
	at          int // the entry's place in the overlay, or -1
}

// splitFullLeavesLocked splits the leaves that have no room for the rows batch
// adds to them. The new leaves exist only in memory until the next flush of RAM
// splits. A split changes no row, so the journal needs no record of it and it
// waits for no sync. retry reports whether the batch may fit now. The writer
// must be held, and the batch is planned again after this returns.
func (c *Table) splitFullLeavesLocked(batch *WriteBatch) (retry bool, err error) {
	if c == nil || batch == nil || !c.splitsLeavesInMemory() || c.cache == nil ||
		!c.canFoldInPartsLocked() ||
		len(c.primaryPendingParents) != 0 || len(c.primaryPendingOverflowRetire) != 0 ||
		len(c.primaryMutationAdmitted) != 0 || len(c.batchPrimaryAdmitted) != 0 {
		return false, nil
	}
	overlay := c.overlay()
	if overlay == nil || overlay.nearFull() || overlay.waitingBytesExceeded() {
		return false, nil
	}
	// A split takes one leaf from the batch's plan, and moves the rest.
	for range 2 * indexedTailLimit {
		view, ok := c.writerLogicalView()
		if !ok || view.state == nil || view.state.root.PrimaryRoot == (storeio.PageRef{}) ||
			view.state.root.PrimaryRoot.Kind == storeio.PagePrimaryLeaf {
			return false, nil
		}
		state := view.planningState()
		if err := c.planPrimaryBatch(&state, batch); err != nil {
			return false, nil
		}
		full, err := c.fullBatchLeafLocked()
		if err != nil || full == nil {
			return retry, err
		}
		rawKey := c.batchPrimaryMutations[full.mutationAt].key
		var keyStack [128]byte
		var key []byte
		if len(rawKey) <= len(keyStack) {
			key = keyStack[:copy(keyStack[:], rawKey)]
		} else {
			key = bytes.Clone(rawKey)
		}
		split, err := c.splitLeafInMemoryLocked(full.resident, key)
		if err != nil || !split {
			return retry && err == nil, err
		}
		retry = true
	}
	return retry, nil
}

// fullBatchLeafLocked returns the first planned leaf that lacks a posting slot,
// or bytes, for a row the batch writes, or nil.
func (c *Table) fullBatchLeafLocked() (*primaryBatchLeaf, error) {
	const mostBytes = storeio.CommonPrimaryLeafMaxExtentBytes -
		storeio.PageHeaderSize - storeio.PageTrailerSize
	overlay, router := c.overlay(), c.primaryRouter.Load()
	for li := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[li]
		lease, err := router.AcquireLeaf(c.cache, leaf.resident)
		if err != nil {
			return nil, err
		}
		stripe, ok := lease.CompactPrimaryStripe(c.storeID, leaf.resident.Bucket)
		if !ok {
			lease.Release()
			return nil, nil
		}
		raw, _ := overlay.pendingBucketDeltas(leaf.resident.Bucket)
		size, slots := stripe.EncodedPayloadBytes()+raw, stripe.Len()
		for _, word := range overlay.pendingInsertSlots(leaf.resident.Bucket) {
			slots += bits.OnesCount64(word)
		}
		for mi := leaf.mutationAt; mi < leaf.mutationEnd; mi++ {
			m := &c.batchPrimaryMutations[mi]
			if m.remove {
				continue
			}
			_, found := stripe.FindKey(m.key)
			value, disp, _ := overlay.lookupPending(leaf.resident.Bucket, m.resident.Hash, m.key)
			switch {
			case disp == primaryUnifiedOverlayValue:
				size += len(m.stored.Inline) - len(value)
			case !found:
				slots++
				size += storeio.CommonPrimaryUnifiedInsertedTrivialBytes(m.key, len(m.stored.Inline))
			}
		}
		lease.Release()
		if slots > storeio.CommonPrimaryLeafWideSlots || size > mostBytes {
			return leaf, nil
		}
	}
	return nil, nil
}

// splitLeafInMemoryLocked splits the leaf of route, which has no room for key.
// It reports false when the leaf has to split another way.
func (c *Table) splitLeafInMemoryLocked(route storeio.ResidentPrimaryRoute, key []byte) (bool, error) {
	overlay := c.overlay()
	// Readers stay on the last synced generation while newer rows are held. The
	// new leaves show the rows of that generation, so none of them may be newer.
	if c.heldGeneration != 0 && overlay.newestInBucket(route.Bucket) > c.primaryRouter.Load().Generation() {
		if err := c.settleHeldLocked(); err != nil {
			return false, err
		}
	}
	split := leafSplit{route: route}
	if ok, err := c.openLeafSplitLocked(&split, key); err != nil || !ok {
		return false, err
	}
	if room, err := c.leafSplitRoomLocked(&split); err != nil || !room {
		// A flush of the splits before this one moved the leaf's page.
		return err == nil && len(overlay.ramSplits) == 0 && overlay.partial.Load(), err
	}
	// Without readers the split can take effect at the generation that is
	// visible now. A reader has the old leaf and needs to keep its postings, so
	// then the split takes a generation of its own.
	if !c.anyActiveReaders() {
		done, err := c.publishLeafSplitLocked(&split, c.primaryRouter.Load().Generation(), true)
		if done || err != nil {
			return done, err
		}
	}
	generation, ok, err := c.sameRowsGenerationLocked(&split)
	if err != nil || !ok {
		return false, err
	}
	return c.publishLeafSplitLocked(&split, generation, false)
}

// newestInBucket returns the generation of the newest waiting row of bucket.
func (o *primaryUnifiedOverlay) newestInBucket(bucket storeio.BucketID) uint64 {
	if !o.pendingBucket(bucket) {
		return 0
	}
	slot, _ := o.bucketSlot(bucket)
	return o.records[o.buckets[slot].head.Load()-1].generation
}

// openLeafSplitLocked reads the leaf with its waiting rows and divides it.
func (c *Table) openLeafSplitLocked(split *leafSplit, key []byte) (bool, error) {
	overlay, router := c.overlay(), c.primaryRouter.Load()
	bucket := split.route.Bucket
	lease, err := router.AcquireLeaf(c.cache, split.route)
	if err != nil {
		return false, err
	}
	stripe, ok := lease.CompactPrimaryStripe(c.storeID, bucket)
	if !ok || stripe.HasOverflowRows() {
		lease.Release()
		return false, nil
	}
	split.stored = stripe.Len()
	rows, err := stripe.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
	lease.Release()
	if err != nil {
		return false, err
	}
	if split.waited = overlay.pendingBucket(bucket); split.waited {
		rows = slices.Grow(rows, storeio.CommonPrimaryLeafWideSlots)
		if rows, err = overlay.applyBucket(rows, bucket, ^uint64(0)); err != nil {
			return false, err
		}
	}
	if len(rows) < 2 || len(rows) > storeio.CommonPrimaryLeafWideSlots {
		return false, nil
	}
	mid := len(rows) / 2
	if split.route.Rank() == router.Len()-1 && bytes.Compare(key, rows[len(rows)-1].Key) > 0 {
		// Rows that go on after the last leaf leave the leaves before full.
		mid = len(rows) - 1
	}
	split.rows, split.left = rows, append(c.structuralRows[:0], rows...)
	c.structuralRows = split.left
	split.left, split.right = split.left[:mid], split.left[mid:]
	// The rows that stay keep their slots, and so their postings.
	placeCompactSlots(split.right)

	tabletID, _, ok := storeio.SplitTabletLocalIdentityBucket(uint32(bucket))
	if !ok {
		return false, storeio.ErrSegmentedTabletRouterCorrupt
	}
	if split.at = overlay.ramSplitTablet(tabletID); split.at >= 0 {
		split.entry = overlay.ramSplits[split.at]
	} else if split.entry, ok = c.newRAMSplitTablet(router, tabletID, split.route); !ok {
		return false, nil
	}
	local, ok := c.freeTabletLocalLocked(tabletID)
	if !ok {
		return false, nil // The structural lane moves leaves out of a full tablet.
	}
	right, ok := storeio.MakeTabletLocalIdentityBucket(tabletID, local)
	if !ok {
		return false, storeio.ErrSegmentedTabletRouterCorrupt
	}
	split.rightBucket = storeio.BucketID(right)
	split.fence, err = storeio.ShortestPrimaryFence(
		make([]byte, len(split.right[0].Key)), split.left[mid-1].Key, split.right[0].Key,
	)
	return err == nil, err
}

// freeTabletLocalLocked returns the lowest free local ID of a tablet.
func (c *Table) freeTabletLocalLocked(tabletID uint32) (uint32, bool) {
	var used [storeio.TabletLocalIdentityLocalCount / 64]uint64
	if !c.primaryRouter.Load().CopyTabletLocalIDs(tabletID, &used) {
		return 0, false
	}
	for i, word := range used {
		if word != ^uint64(0) {
			return uint32(i*64 + bits.TrailingZeros64(^word)), true
		}
	}
	return 0, false
}

// leafSplitRoomLocked reports whether the cache and the next flush have room
// for the two leaves. When they do not, it flushes the splits so far.
func (c *Table) leafSplitRoomLocked(split *leafSplit) (bool, error) {
	c.clearPrimaryVolatileRetiredLocked()
	superseded := 0
	if c.isRAMSplitLeaf(split.route.Ref) {
		superseded = 1
	}
	fits := c.cache.DirtyCapacityAvailable() >= 2*c.cache.ReservationBytes(storeio.CommonPrimaryLeafMaxExtentBytes) &&
		!c.structuralTxExceedsBudget(
			split.entry.volatileLeaves+2, len(split.entry.retiredDurable)+1, storeio.SegmentedTabletRouterMaxPages,
		)
	if fits {
		_, err := c.ensurePrimaryFoldPlacementLocked(primaryFoldWrite{place: 2, superseded: superseded}, false)
		fits = err == nil
	}
	if fits {
		return true, c.reservePrimaryVolatileRetiredCapacityLocked(len(c.primaryVolatileRetired) + superseded)
	}
	return false, c.flushRAMSplitsLocked()
}

// isRAMSplitLeaf reports whether a leaf exists only in memory.
func (c *Table) isRAMSplitLeaf(ref storeio.PageRef) bool {
	overlay := c.overlay()
	return len(overlay.ramSplits) != 0 && ref.Offset >= overlay.ramSplitStart
}

// sameRowsGenerationLocked opens a generation with the rows of the one before.
// The journal's records follow each other by generation, so it gets one that
// writes a row again as it is. That record needs no sync of its own: what is
// lost with it changes nothing.
func (c *Table) sameRowsGenerationLocked(split *leafSplit) (uint64, bool, error) {
	row := &split.rows[0]
	if err := c.settleHeldLocked(); err != nil {
		return 0, false, err
	}
	if !c.journal.Fits(len(row.Key), len(row.Value.Inline)) {
		return 0, false, nil
	}
	view, ok := c.writerLogicalView()
	if !ok || view.state == nil || view.generation+1 >= uint64(1)<<48 {
		return 0, false, storeio.ErrGenerationOrder
	}
	generation := view.generation + 1
	if _, err := c.journal.Append(storeio.RecoveryRecordKindPut, generation, row.Key, row.Value.Inline); err != nil {
		return 0, false, c.poisonJournalCommitOutcomeUnknown(err)
	}
	return generation, true, nil
}

// publishLeafSplitLocked replaces the leaf at generation. A quiet split takes
// effect at the generation that readers see already. It reports false, without
// a change, when a reader came in the meantime.
func (c *Table) publishLeafSplitLocked(split *leafSplit, generation uint64, quiet bool) (done bool, err error) {
	overlay, router := c.overlay(), c.primaryRouter.Load()
	view, ok := c.writerLogicalView()
	base := c.primaryCheckpointBaseState()
	if !ok || view.state == nil || base == nil {
		return false, storeio.ErrGenerationOrder
	}
	state, bucket := view.state, split.route.Bucket

	left, right := split.left, split.right
	// A flush writes pages of newer generations than the last commit's, maybe
	// at the offsets that the leaves have in the cache.
	written := base.root.Generation
	images := c.batchPrimaryLeafArena[:0]
	var refs [2]storeio.PageRef
	end := state.fileEnd
	for i, half := range [2]struct {
		bucket storeio.BucketID
		rows   []storeio.CommonPrimaryLeafRecord
	}{{bucket, left}, {split.rightBucket, right}} {
		image, err := storeio.EncodeBestCompactPrimaryStripe(
			c.primaryLeafScratch,
			storeio.CommonPrimaryLeafHeader{StoreID: c.storeID, Generation: written, Bucket: half.bucket},
			c.storeID, half.rows, c.primaryUnifiedBuilder,
		)
		if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
			return false, nil
		} else if err != nil {
			return false, err
		}
		logical, ok := storeio.CommonPrimaryLeafLogicalID(half.bucket)
		if !ok || end > math.MaxUint64-uint64(len(image)) {
			return false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		images = append(images, image...)
		refs[i] = storeio.PageRef{
			Offset: end, LogicalID: logical, Generation: written, Length: uint32(len(image)), Kind: storeio.PagePrimaryLeaf,
		}
		end += uint64(len(image))
	}
	c.batchPrimaryLeafArena = images
	nextRouter, err := router.SplitLeaves([]storeio.ResidentPrimaryLeafSplit{{
		Bucket: bucket, LeftRef: refs[0], RightBucket: split.rightBucket, RightFence: split.fence, RightRef: refs[1],
	}}, generation)
	if err != nil {
		return false, err
	}
	entry := split.entry
	if entry.fences.Add(split.fence); !entry.fences.Fits() {
		leaves, ok := c.ramSplitTabletLeaves(nextRouter, bucket)
		if !ok {
			return false, storeio.ErrSegmentedTabletRouterCorrupt
		}
		if entry.fences.Plan(leaves); !entry.fences.Fits() {
			if _, _, err := storeio.PlanSegmentedTabletRouterAnchors(leaves); err != nil {
				return false, nil // As with a tablet that is full.
			}
		}
	}

	exact, err := c.prepareLeafSplitExactLocked(split, state, view.generation, generation)
	if err != nil || !exact.active {
		return false, err
	}
	admitted := 0
	for i := range refs {
		image := images[:refs[i].Length]
		images = images[refs[i].Length:]
		if err = c.cache.AdmitBufferedDirty(refs[i], image, math.MaxUint64); err != nil {
			break
		}
		admitted++
	}
	unwind := func() {
		c.cache.MarkUnreachable(refs[:admitted])
		c.unwindPrimaryExactPrepared(&exact)
	}
	if err != nil {
		unwind()
		return false, err
	}

	memory := c.isRAMSplitLeaf(split.route.Ref)
	entry.mergedRows += len(split.rows) - split.stored
	entry.volatileLeaves++
	if !memory {
		entry.volatileLeaves++
		entry.retiredDurable = append(entry.retiredDurable, split.route.Ref)
	}
	root := state.root
	if !quiet {
		root.Generation, root.DocumentCount = generation, view.documentCount
		c.declareSameRows(generation)
	}
	next := c.nextFileState(root, end, state.freeHead)

	c.snapshotGate.Lock()
	c.beginReaderFence()
	if quiet && c.anyActiveReaders() {
		c.endReaderFence()
		c.snapshotGate.Unlock()
		unwind()
		return false, nil
	}
	if split.waited {
		folded := generation
		if !quiet {
			folded--
		}
		overlay.markBucketFolded(bucket, folded)
	}
	if quiet {
		// A sync by another writer moves the readers' generation meanwhile.
		c.journalGroup.mu.Lock()
		nextRouter.AdvanceGeneration(router.Generation())
		c.primaryRouter.Store(nextRouter)
		c.journalGroup.mu.Unlock()
	} else {
		c.primaryRouter.Store(nextRouter)
	}
	c.installPrimaryExactInRAMLocked(exact)
	if len(overlay.ramSplits) == 0 {
		overlay.ramSplitStart = base.fileEnd
	}
	if split.at >= 0 {
		overlay.ramSplits[split.at] = entry
	} else {
		overlay.ramSplits = append(overlay.ramSplits, entry)
	}
	overlay.ramSplitLeaves = append(overlay.ramSplitLeaves,
		ramSplitLeaf{bucket, refs[0]}, ramSplitLeaf{split.rightBucket, refs[1]})
	overlay.ramSplitActive.Store(true)
	c.pageValidator.update(next)
	if quiet {
		c.pageValidator.advanceGeneration(view.generation)
		c.installFileState(next)
	} else {
		c.publishFileState(next)
	}
	if memory {
		c.retirePrimaryVolatileRefLocked(split.route.Ref)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	return true, nil
}

// splitMoves says where the rows of a leaf's right half go.
type splitMoves struct {
	live [4]uint64  // the slots of all rows
	gone [4]uint64  // those of the right half
	to   [256]uint8 // their slots in the new leaf
}

// moved returns the slots in the new leaf of those rows of slots that move.
func (m *splitMoves) moved(slots *[4]uint64) (to [4]uint64) {
	for q, word := range slots {
		for word &= m.gone[q]; word != 0; word &= word - 1 {
			slot := m.to[q<<6+bits.TrailingZeros64(word)]
			to[slot>>6] |= 1 << (slot & 63)
		}
	}
	return to
}

// cost bounds the records that emitSplitMoves makes.
func (m *splitMoves) cost(terms []exactBucketIndexContribution) (cost exactDiffCost) {
	cost.tiles, cost.tileRecords = 8, 8
	for i := range terms {
		for id := range terms[i].masks {
			slots := &terms[i].masks[id]
			moves := 0
			for q, word := range slots {
				if word &= m.gone[q]; word != 0 {
					cost.termRecords++
					moves += bits.OnesCount64(word)
				}
			}
			if moves != 0 {
				cost.termRecords += min(moves, 4)
				cost.terms++
				cost.termBytes += len(terms[i].termBytes(uint16(id)))
			}
		}
	}
	return cost
}

// emitSplitMoves records the postings that leave a leaf for the new one. False
// means pressure, and the caller unwinds prepared.
func (c *Table) emitSplitMoves(
	epoch *primaryExactEpoch, prepared *primaryExactPrepared, m *splitMoves,
	terms []exactBucketIndexContribution, from, to storeio.BucketID, generation uint64,
) bool {
	arrived := m.moved(&m.live)
	for q := range uint32(4) {
		if m.gone[q] != 0 && !c.emitPrimaryExactTileRecord(
			epoch, prepared, uint32(from)<<2|q, generation, m.live[q]&^m.gone[q], false,
		) || arrived[q] != 0 && !c.emitPrimaryExactTileRecord(
			epoch, prepared, uint32(to)<<2|q, generation, arrived[q], false,
		) {
			return false
		}
	}
	for i := range terms {
		for id := range terms[i].masks {
			slots := &terms[i].masks[id]
			arrived := m.moved(slots)
			if arrived == ([4]uint64{}) {
				continue
			}
			term := terms[i].termBytes(uint16(id))
			hash := primaryExactTermChainHash(storeio.IndexTermRouteHash(c.storeID, term), uint32(i))
			for q := range uint32(4) {
				if slots[q]&m.gone[q] != 0 && !c.emitPrimaryExactTermRecord(
					epoch, prepared, hash, uint32(i), term, uint32(from)<<2|q, generation, slots[q]&^m.gone[q],
				) || arrived[q] != 0 && !c.emitPrimaryExactTermRecord(
					epoch, prepared, hash, uint32(i), term, uint32(to)<<2|q, generation, arrived[q],
				) {
					return false
				}
			}
		}
	}
	return true
}

// prepareLeafSplitExactLocked records the postings that move with the right
// half. The result is inactive when the index window has no room even after its
// changes went into the leaves in memory.
func (c *Table) prepareLeafSplitExactLocked(
	split *leafSplit, state *fileStoreState, visible, generation uint64,
) (primaryExactPrepared, error) {
	bounds := storeio.CommonPrimaryLeafBounds{
		FileEnd: state.fileEnd, NextLogicalID: state.root.NextLogicalID, AllocationQuantum: state.root.PageSize,
	}
	bucket := split.route.Bucket
	if c.structuralScratch == nil {
		c.structuralScratch = new(structuralPostingScratch)
	}
	live, terms, err := c.derivePublishedContribution(nil, bucket, bounds, split.rows, c.structuralScratch)
	if err != nil {
		return primaryExactPrepared{}, err
	}
	defer c.structuralScratch.put(terms)
	moves := splitMoves{live: live}
	for i, row := range split.rows[len(split.left):] {
		moves.gone[row.Slot>>6] |= 1 << (row.Slot & 63)
		moves.to[row.Slot] = split.right[i].Slot
	}
	cost := moves.cost(terms)
	for range 2 {
		epoch := c.primaryEpoch
		if epoch == nil {
			break
		}
		prepared := primaryExactPrepared{
			active: true, gen: generation,
			termLinks: c.exactTermLinkScratch[:0], tileLinks: c.exactTileLinkScratch[:0],
			termRecordMark: epoch.termRecordN, tileRecordMark: epoch.tileRecordN,
		}
		if cost.fitsExactWindowRoom(exactWindowRoom(epoch)) &&
			c.emitSplitMoves(epoch, &prepared, &moves, terms, bucket, split.rightBucket, generation) {
			return prepared, nil
		}
		c.unwindPrimaryExactPrepared(&prepared)
		if err := c.settleHeldLocked(); err != nil {
			return primaryExactPrepared{}, err
		}
		if folded, err := c.foldPrimaryExactEpochInRAMLocked(visible); err != nil || !folded {
			return primaryExactPrepared{}, err
		}
	}
	return primaryExactPrepared{}, nil
}

// ramSplitTabletFlushedHook lets a test copy the files between two tablets.
var ramSplitTabletFlushedHook func()

// flushRAMSplitsLocked writes the leaves that split in memory and the routing
// that names them, one commit for each tablet. Each commit is a part of the next
// checkpoint: the rows that wait for other leaves keep waiting, the journal
// keeps all rows, and the indexes on disk stay as they are. The visible rows do
// not change.
func (c *Table) flushRAMSplitsLocked() error {
	overlay := c.overlay()
	if overlay == nil || len(overlay.ramSplits) == 0 {
		return nil
	}
	if err := c.expandSyncCutLocked(); err != nil {
		return err
	}
	visible := c.state.Load().root
	stored := int64(visible.DocumentCount) - int64(overlay.waitingRowsExcept(nil))
	for i := range overlay.ramSplits {
		stored -= int64(overlay.ramSplits[i].mergedRows)
	}
	for len(overlay.ramSplits) != 0 {
		last := len(overlay.ramSplits) - 1
		entry := &overlay.ramSplits[last]
		stored += int64(entry.mergedRows)
		if stored < 0 {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		part := structuralPart{visible: visible, storedRows: uint64(stored)}
		if err := c.flushRAMSplitTabletLocked(entry, &part); err != nil {
			return err
		}
		*entry = overlayRAMSplitTablet{}
		overlay.ramSplits = overlay.ramSplits[:last]
		if last == 0 {
			overlay.ramSplitLeaves = nil
			overlay.ramSplitActive.Store(false)
		}
		if err := c.flushPartLocked(); err != nil {
			return err
		}
		if ramSplitTabletFlushedHook != nil {
			ramSplitTabletFlushedHook()
		}
	}
	return nil
}

// flushRAMSplitTabletLocked commits one tablet's memory-only leaves and the
// routing that names them.
func (c *Table) flushRAMSplitTabletLocked(rs *overlayRAMSplitTablet, part *structuralPart) error {
	base, router := c.primaryCheckpointBaseState(), c.primaryRouter.Load()
	if base == nil {
		return ErrClosed
	}
	if router == nil {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(&path, base, rs.sampleKey, rs.sampleResident); err != nil {
		return err
	}
	defer path.Release()

	volatileStart := c.overlay().ramSplitStart
	generation := base.root.Generation + 1
	return c.commitPrimaryStructuralPart(base, &path, part,
		func(tx *storeio.WriteTransaction) (
			[]storeio.SegmentedTabletRouterLeaf, []storeio.PageRef,
			*primaryLocalizedLeafSplit, error,
		) {
			layout, err := storeio.MutableStoreLayout(uint32(c.options.PageSize))
			if err != nil {
				return nil, nil, nil, err
			}
			borrowed, ok := c.ramSplitTabletLeaves(router, rs.sampleResident.Bucket)
			if !ok {
				return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
			}
			leaves := slices.Clone(borrowed)
			part.leaves = slices.Grow(part.leaves[:0], rs.volatileLeaves)
			for i := range leaves {
				leaf := &leaves[i]
				if leaf.Ref.Offset < volatileStart {
					continue
				}
				lease, err := c.cache.Acquire(leaf.Ref)
				if err != nil {
					return nil, nil, nil, err
				}
				img, err := restampPrimaryLeaf(
					c.primaryLeafScratch, lease.Page(), lease.Header().Generation, generation,
				)
				lease.Release()
				if err != nil {
					return nil, nil, nil, err
				}
				bucketU, ok := storeio.MakeTabletLocalIdentityBucket(rs.tabletID, uint32(leaf.LocalID))
				if !ok {
					return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
				}
				bucket := storeio.BucketID(bucketU)
				route, ok := router.ResolveBucketID(bucket)
				if !ok {
					return nil, nil, nil, storeio.ErrSegmentedTabletRouterCorrupt
				}
				page, err := tx.AllocateNear(
					storeio.PagePrimaryLeaf, uint32(len(img)), leaf.Ref.LogicalID,
					primaryLeafPlacementHint(bucket, layout.DataStart),
				)
				if err != nil {
					return nil, nil, nil, err
				}
				copy(page.Bytes(), img)
				if err := page.Stage(); err != nil {
					return nil, nil, nil, err
				}
				leaf.Ref = page.Ref()
				part.leaves = append(part.leaves, structuralPartLeaf{route: route, stored: leaf.Ref})
			}
			return leaves, rs.retiredDurable, nil, nil
		},
	)
}

// newRAMSplitTablet starts the pending record of a tablet that is about to
// split its first leaf in RAM. route is a leaf the durable root still names.
func (c *Table) newRAMSplitTablet(
	router *storeio.ResidentPrimaryRouter, tabletID uint32, route storeio.ResidentPrimaryRoute,
) (overlayRAMSplitTablet, bool) {
	entry := overlayRAMSplitTablet{tabletID: tabletID, sampleResident: route}
	lease, err := router.AcquireLeaf(c.cache, route)
	if err != nil {
		return entry, false
	}
	defer lease.Release()
	stripe, ok := lease.CompactPrimaryStripe(c.storeID, route.Bucket)
	if !ok || stripe.Len() == 0 {
		return entry, false
	}
	if entry.sampleKey, ok = stripe.AppendKey(nil, 0); !ok {
		return entry, false
	}
	leaves, ok := c.ramSplitTabletLeaves(router, route.Bucket)
	if !ok {
		return entry, false
	}
	entry.fences.Plan(leaves)
	return entry, true
}

// ramSplitTabletLeaves lists, in key order, the leaves of the tablet that owns
// bucket. The slice is scratch and its fences belong to router.
func (c *Table) ramSplitTabletLeaves(
	router *storeio.ResidentPrimaryRouter, bucket storeio.BucketID,
) ([]storeio.SegmentedTabletRouterLeaf, bool) {
	c.ramSplitLeafScratch = c.ramSplitLeafScratch[:0]
	tabletID, _, ok := storeio.SplitTabletLocalIdentityBucket(uint32(bucket))
	source, found := router.ResolveBucketID(bucket)
	if !ok || !found {
		return nil, false
	}
	inTablet := func(rank int) bool {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			return false
		}
		id, _, ok := storeio.SplitTabletLocalIdentityBucket(uint32(route.Bucket))
		return ok && id == tabletID
	}
	first := source.Rank()
	for first > 0 && inTablet(first-1) {
		first--
	}
	for rank := first; rank < router.Len() && inTablet(rank); rank++ {
		route, _ := router.RouteAtRank(rank)
		_, local, _ := storeio.SplitTabletLocalIdentityBucket(uint32(route.Bucket))
		leaf := storeio.SegmentedTabletRouterLeaf{LocalID: uint16(local), Ref: route.Ref}
		if rank > first {
			if _, leaf.Fence, ok = router.ResolveBucketFloor(route.Bucket); !ok {
				return nil, false
			}
		}
		c.ramSplitLeafScratch = append(c.ramSplitLeafScratch, leaf)
	}
	return c.ramSplitLeafScratch, true
}
