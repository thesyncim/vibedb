package durable

import (
	"bytes"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// Exact-index posting maintenance for the ordered primary graph.
//
// A mutation rewrites exactly one leaf, and a leaf owns exactly the four
// quadrant posting tiles bucket<<2 | q (q in 0..3). Every posting bit for a
// row is a deterministic function of that row's stable slot in its leaf, so
// the whole exact-index effect of a mutation is confined to those tiles.
//
// The buffered write rule appends O(touched terms) overlay records instead of
// re-encoding the resident term leaves:
//
//   - update with the indexed value unchanged: zero records. The slot is
//     stable (UpdateTo/DeleteTo/PromoteCommonPrimaryLeaf* preserve published
//     slots by contract) and the term is identical, so the index is
//     untouched. This is the YCSB-dominant same-size replacement shape.
//   - update with the value changed: ≤ 2 absolute term records per physical
//     index — the old term's tile bits minus the slot, the new term's plus it
//     — using the pre-image the leaf lookup already has in hand.
//   - insert / delete: one term record per index carrying a term, plus one
//     tile record for the touched quadrant's live mask.
//   - slot-reassigning batch leaf rewrite (an insert or delete forces
//     PlaceCommonPrimaryLeafRecords, whose cuckoo placement may displace
//     unmutated rows): diff the retained base page against the final image —
//     both derivations O(leaf rows), the leaf class bounds slots — and emit
//     absolute non-rebased records solely for changed live words and
//     (term, tile) pairs. A batch that would overflow the overlay window
//     folds the window with a checkpoint and retries when the diff fits a
//     drained window, so steady batches never take the structural rebuild.
//   - slot-reassigning compact VCS1 workspace rewrite outside the batch
//     lane (PlaceCommonPrimaryLeafRecords reassigns every slot): fall back
//     to deriveBucketExactContribution (O(leaf rows), exactly the old cost,
//     once per leaf-class transition) and emit a rebase group — 4 rebased
//     tile records plus absolute term records for every term present in the
//     bucket, all at one generation.
//   - structural split: the stager captures each affected bucket's old
//     contribution from the lease it already holds, the commit publishes the
//     old→new diff as absolute non-rebased records, and the checkpoint dirty
//     fold re-encodes only the dirty term runs — O(affected rows) per split.
//     Stagers that cannot capture (pressure fallback, empty-leaf reclaim)
//     keep the full structural rebuild.
//
// The canonical per-mutation-transaction lane and structural transactions
// keep their fold-first shape: they resolve base+overlay through the
// read rule, re-encode with the unchanged builder, and install a fresh epoch,
// so an incrementally maintained index stays byte-identical to a fresh
// CreateFromPrimary of the same final graph — the anchor the
// mutation-vs-rebuild determinism tests pin. Re-derivation, not term-deltas,
// is still what makes the rebase group correct under every slot-reassignment
// class: both sides route through VisitPrimaryLeafPostingRows.

// primaryExactTileBucket recovers the BucketID that owns a posting tile. A leaf
// with BucketID b owns the four quadrant tiles b<<2 | q for q in 0..3.
func primaryExactTileBucket(tileID uint32) storeio.BucketID {
	return storeio.BucketID(tileID >> 2)
}

// primaryExactBounds are the publication bounds shared by the exact root and
// leaf envelopes for state.
func (c *Table) primaryExactBounds(
	state *fileStoreState,
) storeio.PrimaryExactIndexBounds {
	return storeio.PrimaryExactIndexBounds{
		StoreID: c.storeID, Generation: state.root.Generation,
		FileEnd: state.fileEnd, NextLogicalID: state.root.NextLogicalID,
		AllocationQuantum: state.root.PageSize,
		MaxPageSize:       state.root.MaxPageSize, IndexCount: state.root.IndexCount,
	}
}

// primaryExactLink is one prepared chain-head publication: head's
// next-chain was threaded onto entry's current chain during the fallible
// prepare, and the install stores headIdx with one atomic write.
type primaryExactLink struct {
	entryIdx, headIdx uint32
}

// linkPrimaryExact returns the former head for the immutable record's next
// field. The new head remains writer-private until publication. place is where
// the entry remembers its position in links, so that a large batch finds it at
// once; it counts only while the link there names the entry.
func linkPrimaryExact(links *[]primaryExactLink, place *uint32, entry, head, published uint32) uint32 {
	if at := *place; at < uint32(len(*links)) && (*links)[at].entryIdx == entry {
		old := (*links)[at].headIdx
		(*links)[at].headIdx = head
		return old
	}
	*place = uint32(len(*links))
	*links = append(*links, primaryExactLink{entryIdx: entry, headIdx: head})
	return published
}

// primaryExactPrepared is a prepared exact-index effect not yet installed.
// Separating prepare from install lets every fallible step run before a
// mutation's point of no return and the install stay infallible under
// snapshotGate, exactly like the journal's fallible-append /
// infallible-publish split. Two shapes:
//
//   - epoch != nil: a complete fresh epoch (fold output, empty overlay) to
//     swap in — the canonical mutation lane, structural transactions,
//     checkpoint folds, and overlay-pressure escalations.
//   - epoch == nil: overlay chain heads to link into the current epoch — the
//     common buffered mutation. Link slices alias writer-owned scratch on the
//     Table, so a steady-state mutation allocates nothing here.
type primaryExactPrepared struct {
	active bool
	gen    uint64
	epoch  *primaryExactEpoch

	termLinks        []primaryExactLink
	tileLinks        []primaryExactLink
	termRecordsAdded uint32
	tileRecordsAdded uint32
	// Unwind cursors: records are bump-allocated and unreachable until their
	// heads are stored, so a failed mutation restores the cursors. Entries
	// and interned term bytes published during prepare persist — a nil-head
	// entry is semantically absent, so they are harmless until the next fold
	// resets the overlay.
	termRecordMark int
	tileRecordMark int
}

// Retain only private writer buffers, never slices into mapped or decoded
// packs. A carried leaf keeps its first key and byte address. Skip pieces
// (which can repeat keys), and bound both the scan and retained capacity.
// Retired readers still own these bytes until the epoch is recycled.
func (old *primaryExactEpoch) retainDisplacedLeaves(next *primaryExactEpoch) {
	clear(old.spareLeaves)
	old.spareLeaves = old.spareLeaves[:0]
	if !old.hydrated.Load() || !next.hydrated.Load() || len(old.exact) != 1 || len(next.exact) != 1 {
		return
	}
	prev, now := old.exact[0].leaves, next.exact[0].leaves
	if len(prev) > 128 || len(now) > 128 {
		return
	}
	remaining := 64 << 10
	j := 0
	for i := range prev {
		leaf := &prev[i]
		buf := leaf.encoded
		if !leaf.writerOwned || leaf.piece || len(buf) == 0 || cap(buf) > remaining {
			continue
		}
		for j < len(now) && bytes.Compare(now[j].firstKey, leaf.firstKey) < 0 {
			j++
		}
		if j < len(now) && bytes.Equal(now[j].firstKey, leaf.firstKey) && (now[j].piece || len(now[j].encoded) == 0 || &now[j].encoded[0] == &buf[0]) {
			continue
		}
		old.spareLeaves = append(old.spareLeaves, buf[:0])
		remaining -= cap(buf)
	}
	slices.Reverse(old.spareLeaves)
}

// installPrimaryExactInRAMLocked is installPrimaryExactResidentLocked for a
// publication that leaves the file's root in place.
func (c *Table) installPrimaryExactInRAMLocked(prepared primaryExactPrepared) {
	if prepared.active && prepared.epoch != nil && c.primaryEpoch != nil {
		prepared.epoch.inheritSuperseded(c.primaryEpoch)
	}
	c.installPrimaryExactResidentLocked(prepared)
}

// installPrimaryExactResidentLocked installs a prepared exact-index effect.
// It must run inside the same snapshotGate (+ reader fence on the buffered
// lane) section that publishes the mutation's state, so "state at G visible"
// implies "every record ≤ G linked" and a reader captures base and overlay
// as one epoch pointer. Infallible; a no-op for the unindexed path.
func (c *Table) installPrimaryExactResidentLocked(
	prepared primaryExactPrepared,
) {
	if !prepared.active {
		return
	}
	if prepared.epoch != nil {
		old := c.primaryEpoch
		c.primaryEpoch = prepared.epoch
		if old != nil {
			old.retainDisplacedLeaves(prepared.epoch)
			// The generation-keyed pending list: a Snapshot pinned below
			// prepared.gen still resolves through the old epoch; it recycles
			// once the reclaim floor passes (invariant 6).
			c.primaryEpochRetired = append(
				c.primaryEpochRetired,
				retiredPrimaryExactEpoch{epoch: old, gen: prepared.gen},
			)
		}
		return
	}
	epoch := c.primaryEpoch
	for i := range prepared.termLinks {
		link := &prepared.termLinks[i]
		epoch.postings.at(link.entryIdx).head.Store(link.headIdx)
	}
	for i := range prepared.tileLinks {
		link := &prepared.tileLinks[i]
		epoch.tileEntries.at(link.entryIdx).head.Store(link.headIdx)
	}
	if prepared.termRecordsAdded != 0 {
		epoch.termRecordCount.Add(prepared.termRecordsAdded)
	}
	if prepared.tileRecordsAdded != 0 {
		epoch.tileRecordCount.Add(prepared.tileRecordsAdded)
	}
	c.exactTermLinkScratch = prepared.termLinks[:0]
	c.exactTileLinkScratch = prepared.tileLinks[:0]
}

// unwindPrimaryExactPrepared discards a prepared effect after a later
// prepare step failed (journal fence, admission): overlay records return to
// the bump allocator, a prepared fresh epoch returns to the pool. Nothing
// was linked or swapped, so no reader can hold any of it.
func (c *Table) unwindPrimaryExactPrepared(
	prepared *primaryExactPrepared,
) {
	if !prepared.active {
		return
	}
	if prepared.epoch != nil {
		c.returnPrimaryExactEpochLocked(prepared.epoch)
		prepared.epoch = nil
		return
	}
	epoch := c.primaryEpoch
	epoch.termRecordN = prepared.termRecordMark
	epoch.tileRecordN = prepared.tileRecordMark
	c.exactTermLinkScratch = prepared.termLinks[:0]
	c.exactTileLinkScratch = prepared.tileLinks[:0]
	prepared.termLinks, prepared.tileLinks = nil, nil
}

// emitPrimaryExactTermRecord threads one absolute term record onto the
// pending chain for (indexID, term). false reports overlay pressure; the
// caller unwinds and escalates to a fold. Multiple records for one entry in
// one mutation (a rebase group's tiles) chain through the pending head, so
// one atomic store at install publishes them all.
func (c *Table) emitPrimaryExactTermRecord(
	epoch *primaryExactEpoch, prepared *primaryExactPrepared,
	chainHash uint64, indexID uint32, term []byte,
	tileID uint32, gen, bits uint64,
) bool {
	entryIdx, ok := epoch.reserveTermEntry(chainHash, indexID, term)
	if !ok {
		return false
	}
	postingID, ok := epoch.reservePosting(entryIdx, tileID)
	if !ok {
		return false
	}
	recIdx, ok := epoch.allocTermRecord()
	if !ok {
		return false
	}
	posting := epoch.postings.at(postingID)
	nextIdx := linkPrimaryExact(&prepared.termLinks, &posting.link, postingID, recIdx, posting.head.Load())
	*epoch.termRecords.at(recIdx) = primaryExactTermRecord{next: nextIdx, gen: gen, bits: bits}
	prepared.termRecordsAdded++
	return true
}

func (c *Table) emitPrimaryExactTileRecordAt(
	epoch *primaryExactEpoch, prepared *primaryExactPrepared,
	entryIdx, tileID uint32, gen, live uint64, rebased bool,
) bool {
	if entryIdx == primaryExactNilIdx {
		var ok bool
		entryIdx, ok = epoch.reserveTileEntryMiss(tileID)
		if !ok {
			return false
		}
	}
	recIdx, ok := epoch.allocTileRecord()
	if !ok {
		return false
	}
	entry := epoch.tileEntries.at(entryIdx)
	nextIdx := linkPrimaryExact(&prepared.tileLinks, &entry.link, entryIdx, recIdx, entry.head.Load())
	*epoch.tileRecords.at(recIdx) = primaryExactTileRecord{
		next: nextIdx, gen: gen, live: live, rebased: rebased,
	}
	if rebased {
		epoch.mayHaveRebase.Store(true)
	}
	prepared.tileRecordsAdded++
	return true
}

func (c *Table) emitPrimaryExactTileRecord(
	epoch *primaryExactEpoch, prepared *primaryExactPrepared,
	tileID uint32, gen, live uint64, rebased bool,
) bool {
	entryIdx, ok := epoch.reserveTileEntry(tileID)
	if !ok {
		return false
	}
	return c.emitPrimaryExactTileRecordAt(
		epoch, prepared, entryIdx, tileID, gen, live, rebased,
	)
}

func (c *Table) resolvePrimaryExactBaseTermTileBits(
	epoch *primaryExactEpoch,
	indexID uint32,
	keyRecord storeio.IndexTermKeyRecord,
	tileID uint32,
) (uint64, error) {
	leaves := epoch.exact[indexID].leaves
	if len(leaves) == 0 {
		return 0, nil
	}
	at := primaryExactLeafAt(leaves, keyRecord.Canonical, tileID)
	if at < 0 {
		return 0, nil
	}
	match, found := leaves[at].view.LookupRecord(keyRecord)
	if !found {
		return 0, nil
	}
	iterator := match.MaskIterator()
	tile, mask, more := iterator.Seek(tileID)
	if !more || tile != tileID {
		return 0, nil
	}
	if mask.Chunk != 0 {
		return 0, storeio.ErrPrimaryExactIndexCorrupt
	}
	return mask.Bits, nil
}

// emitPrimaryExactTermDelta resolves the current tile bits and links the
// updated absolute record in one lookup pass, skipping emission when XOR diff
// is zero (the bit already holds the requested state).
func (c *Table) emitPrimaryExactTermDelta(
	epoch *primaryExactEpoch,
	prepared *primaryExactPrepared,
	indexID uint32,
	route, chainHash uint64,
	term []byte,
	tileID uint32,
	rebase, generation, bit uint64,
	add bool,
) (bool, error) {
	entryIdx := epoch.lookupTermEntry(chainHash, indexID, term)
	var entry *primaryExactTermEntry
	postingID := primaryExactNilIdx
	var bits uint64
	resolved := false
	if entryIdx != primaryExactNilIdx {
		entry = epoch.termEntries.at(entryIdx)
		postingID = epoch.lookupPostingEntry(entry, entryIdx, tileID)
		if postingID != primaryExactNilIdx {
			if recIdx := pendingPostingHead(epoch, prepared, postingID); recIdx != primaryExactNilIdx {
				record := epoch.termRecords.at(recIdx)
				if record.gen >= rebase {
					bits = record.bits
				}
				resolved = true
			}
		}
	}
	if !resolved {
		if rebase == 0 {
			baseBits, err := c.resolvePrimaryExactBaseTermTileBits(
				epoch, indexID,
				storeio.IndexTermKeyRecord{RouteHash: route, Canonical: term},
				tileID,
			)
			if err != nil {
				return false, err
			}
			bits = baseBits
		}
	}
	newBits := bits
	if add {
		newBits |= bit
	} else {
		newBits &^= bit
	}
	if newBits^bits == 0 {
		return true, nil
	}
	var ok bool
	if entryIdx == primaryExactNilIdx {
		entryIdx, ok = epoch.reserveTermEntryMiss(chainHash, indexID, term)
		if !ok {
			return false, nil
		}
		entry = epoch.termEntries.at(entryIdx)
	}
	if postingID == primaryExactNilIdx {
		postingID, ok = epoch.reservePostingMissEntry(entry, entryIdx, tileID)
		if !ok {
			return false, nil
		}
	}
	recIdx, ok := epoch.allocTermRecordReady()
	if !ok {
		return false, nil
	}
	posting := epoch.postings.at(postingID)
	nextIdx := linkPrimaryExact(&prepared.termLinks, &posting.link, postingID, recIdx, posting.head.Load())
	*epoch.termRecords.at(recIdx) = primaryExactTermRecord{next: nextIdx, gen: generation, bits: newBits}
	prepared.termRecordsAdded++
	return true, nil
}

// resolvePrimaryExactTermTileBits is the writer's probe-shaped read of the
// current absolute bits for (index, term, tile): newest overlay record for
// the tile if any (a record older than the tile's newest rebase is void),
// else the fold base unless a rebase voided it. The spanned base routes by
// one router binary search on (term, tile) — for a striped giant term that
// lands directly on the stripe piece owning the tile — then seeks that
// leaf's ascending mask iterator, so its cost is O(one leaf's postings
// before the touched tile), corpus-size-independent by construction.

// resolvePrimaryExactTermTileBitsPrepared extends the writer's normal exact
// probe to records staged by the current, not-yet-published mutation. A batch
// can remove several stable slots from the same term/tile; each absolute delta
// must therefore start from the preceding staged delta instead of the epoch's
// still-published head.
func (c *Table) resolvePrimaryExactTermTileBitsPrepared(
	epoch *primaryExactEpoch,
	prepared *primaryExactPrepared,
	indexID uint32,
	keyRecord storeio.IndexTermKeyRecord,
	chainHash uint64,
	tileID uint32,
) (uint64, error) {
	rebase := uint64(0)
	if epoch.mayHaveRebase.Load() {
		if entryIdx := epoch.lookupTileEntry(tileID); entryIdx != primaryExactNilIdx {
			rebase = epoch.rebaseFrom(pendingTileHead(epoch, prepared, entryIdx), ^uint64(0))
		}
	}
	if entryIdx := epoch.lookupTermEntry(
		chainHash, indexID, keyRecord.Canonical,
	); entryIdx != primaryExactNilIdx {
		if id := epoch.lookupPosting(entryIdx, tileID); id != primaryExactNilIdx {
			if recIdx := pendingPostingHead(epoch, prepared, id); recIdx != primaryExactNilIdx {
				record := epoch.termRecords.at(recIdx)
				if record.gen < rebase {
					return 0, nil
				}
				return record.bits, nil
			}
		}
	}
	if rebase != 0 {
		// The rebase group re-recorded every surviving term absolutely; no
		// record at or above it means "no bits" and the base is void.
		return 0, nil
	}
	leaves := epoch.exact[indexID].leaves
	if len(leaves) == 0 {
		return 0, nil
	}
	at := primaryExactLeafAt(leaves, keyRecord.Canonical, tileID)
	if at < 0 {
		return 0, nil
	}
	match, found := leaves[at].view.LookupRecord(keyRecord)
	if !found {
		return 0, nil
	}
	iterator := match.MaskIterator()
	tile, mask, more := iterator.Seek(tileID)
	if !more || tile != tileID {
		return 0, nil
	}
	if mask.Chunk != 0 {
		return 0, storeio.ErrPrimaryExactIndexCorrupt
	}
	return mask.Bits, nil
}

func resolvePrimaryExactLiveWordPrepared(
	epoch *primaryExactEpoch,
	prepared *primaryExactPrepared,
	tileID uint32,
) uint64 {
	if entryIdx := epoch.lookupTileEntry(tileID); entryIdx != primaryExactNilIdx {
		for recIdx := pendingTileHead(epoch, prepared, entryIdx); recIdx != primaryExactNilIdx; recIdx = epoch.tileRecords.at(recIdx).next {
			return epoch.tileRecords.at(recIdx).live
		}
	}
	return epoch.live.word(tileID)
}

// preparePrimaryExactRebase emits the rebase group for a slot-reassigning
// leaf rewrite: 4 rebased tile records covering the bucket's quadrants
// (empty quadrants included — the rebase is what voids the base's postings
// and liveness for them) plus absolute term records for every term present
// in the rewritten bucket, all at one generation. ok=false reports overlay
// pressure with the prepared records already unwound by the caller.
func (c *Table) preparePrimaryExactRebase(
	epoch *primaryExactEpoch, prepared *primaryExactPrepared,
	leafImage []byte, bucket storeio.BucketID,
	generation uint64,
	bounds storeio.CommonPrimaryLeafBounds,
) (ok bool, err error) {
	ws := getBucketDiffWorkspace()
	defer putBucketDiffWorkspace(ws)
	bucketLive, byIndex, err := c.derivePublishedContribution(
		leafImage, bucket, bounds, nil, &ws.finalWork,
	)
	if err != nil {
		return false, err
	}
	defer ws.finalWork.put(byIndex)
	for quadrant := uint32(0); quadrant < 4; quadrant++ {
		tileID := uint32(bucket)<<2 | quadrant
		if !c.emitPrimaryExactTileRecord(
			epoch, prepared, tileID, generation, bucketLive[quadrant], true,
		) {
			return false, nil
		}
	}
	for indexID := range byIndex {
		contrib := &byIndex[indexID]
		for i := range contrib.masks {
			masks := contrib.masks[i]
			if (masks[0] | masks[1] | masks[2] | masks[3]) == 0 {
				continue
			}
			termBytes := contrib.termBytes(uint16(i))
			chainHash := primaryExactTermChainHash(
				storeio.IndexTermRouteHash(c.storeID, termBytes),
				uint32(indexID),
			)
			for quadrant := uint32(0); quadrant < 4; quadrant++ {
				if masks[quadrant] == 0 {
					continue
				}
				tileID := uint32(bucket)<<2 | quadrant
				if !c.emitPrimaryExactTermRecord(
					epoch, prepared, chainHash, uint32(indexID), termBytes,
					tileID, generation, masks[quadrant],
				) {
					return false, nil
				}
			}
		}
	}
	return true, nil
}

// preparePrimaryExactBufferedMutation rebases the exact contribution after the
// exceptional structural lane has placed an owned raw workspace back into
// compact VCS1. Steady-state VCS1 overlay mutations use
// preparePrimaryExactUnifiedMutation instead.
func (c *Table) preparePrimaryExactBufferedMutation(
	leafImage []byte,
	resident storeio.ResidentPrimaryRoute,
	generation uint64,
	newBounds storeio.CommonPrimaryLeafBounds,
) (primaryExactPrepared, error) {
	epoch := c.primaryEpoch
	if epoch == nil {
		return primaryExactPrepared{}, nil
	}
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return primaryExactPrepared{}, err
	}
	prepared := primaryExactPrepared{
		active:         true,
		gen:            generation,
		termLinks:      c.exactTermLinkScratch[:0],
		tileLinks:      c.exactTileLinkScratch[:0],
		termRecordMark: epoch.termRecordN,
		tileRecordMark: epoch.tileRecordN,
	}
	// The compact VCS1 leaf was rendered into an owned raw workspace and placed
	// wholesale, so no pre-image slot can be assumed to map to the new image.
	// Re-derive the bucket instead of attempting a slot delta.
	ok, err := c.preparePrimaryExactRebase(
		epoch, &prepared, leafImage, resident.Bucket, generation, newBounds,
	)
	if err != nil {
		c.unwindPrimaryExactPrepared(&prepared)
		return primaryExactPrepared{}, err
	}
	pressure := !ok
	if !pressure {
		return prepared, nil
	}
	// Overlay pressure: the window (or this one rebase group) does not fit
	// the arena. Escalate to a resident fold — resolve base+overlay through
	// the read rule with this bucket re-derived fresh, encode, and install a
	// fresh epoch whose empty overlay has full capacity. This is the
	// ensureBufferedPrimaryMutationCapacity escalation discipline applied at
	// the fold layer: never resize the tables readers are probing; swap the
	// whole epoch instead. O(index) once, then the window restarts.
	c.unwindPrimaryExactPrepared(&prepared)
	bucketLive, byIndex, err := c.deriveBucketExactContribution(
		leafImage, resident.Bucket, newBounds,
	)
	if err != nil {
		return primaryExactPrepared{}, err
	}
	bucket := resident.Bucket
	return c.prepareFoldedPrimaryExact(
		^uint64(0), generation,
		func(b storeio.BucketID) bool { return b == bucket },
		&primaryExactBucketOverride{
			bucket: bucket, live: bucketLive, byIndex: byIndex,
		},
		nil, nil,
	)
}

// errExactPlanEmitStop signals early exit from PlanMutationInto when the
// overlay window declines a record (backpressure, not a hard error).
var errExactPlanEmitStop = errors.New("durable: exact plan emit stopped")

// invalidateExactIndexPlanLocked drops the cached compiled trie/DAG plan so
// the next write or leaf derivation recompiles it for the new index catalog.
// Caller holds writeMu and snapshotGate.
func (c *Table) invalidateExactIndexPlanLocked() {
	c.exactIndexPlan = nil
	c.exactIndexPlanHash = 0
	c.exactIndexPlanReady = false
}

// cachedExactIndexPlan returns the compiled ExactIndexPlan for the current
// c.options.indexes epoch, compiling once per index catalog hash and failing
// closed to nil (fallback path) on >64 unique leaf paths or unsupported specs.
// Writer-owned; do not call concurrently from reader goroutines.
func (c *Table) cachedExactIndexPlan() *ExactIndexPlan {
	indexes := c.options.indexes
	if len(indexes) == 0 {
		return nil
	}
	hash := c.options.indexCatalogHash
	if c.exactIndexPlanReady && c.exactIndexPlanHash == hash {
		return c.exactIndexPlan
	}
	plan, err := CompileExactIndexPlan(indexes)
	c.exactIndexPlanHash = hash
	c.exactIndexPlanReady = true
	if err != nil {
		c.exactIndexPlan = nil
		return nil
	}
	c.exactIndexPlan = plan
	return plan
}

// exactTermScratch returns the writer-owned reusable trie/DAG scratch arena.
func (c *Table) exactTermScratch() *ExactTermScratch {
	if c.exactTrieScratch == nil {
		c.exactTrieScratch = new(ExactTermScratch)
	}
	return c.exactTrieScratch
}

// preparePrimaryExactDeltaRaw is the representation-independent exact-index
// write rule. oldRaw is the logical pre-image already resolved by the primary
// mutation lane; compact VCS1 can therefore share the same slot-stable posting
// overlay without de-templating or synthesizing a raw leaf view.
func (c *Table) preparePrimaryExactDeltaRaw(
	epoch *primaryExactEpoch, prepared *primaryExactPrepared,
	resident storeio.ResidentPrimaryRoute,
	oldRaw, src []byte,
	deleting, found bool,
	oldSlot, newSlot uint8,
	generation uint64,
) (ok bool, err error) {
	indexes := c.options.indexes
	var oldComponents [store.MaxIndexColumns]storeio.IndexTermComponent
	var newComponents [store.MaxIndexColumns]storeio.IndexTermComponent
	var oldCanonical [storeio.IndexTermMaxKeyBytes]byte
	var newCanonical [storeio.IndexTermMaxKeyBytes]byte

	slot := oldSlot
	if !found {
		slot = newSlot
	}
	tileID := uint32(resident.Bucket)<<2 | uint32(slot>>6)
	bit := uint64(1) << uint(slot&63)

	tileLookedUp := false
	tileEntryIdx := primaryExactNilIdx
	rebase := uint64(0)
	mayHaveRebase := epoch.mayHaveRebase.Load()
	ensureTile := func() uint32 {
		if !tileLookedUp {
			tileLookedUp = true
			tileEntryIdx = epoch.lookupTileEntry(tileID)
			if tileEntryIdx != primaryExactNilIdx && mayHaveRebase {
				rebase = epoch.rebaseFrom(pendingTileHead(epoch, prepared, tileEntryIdx), ^uint64(0))
			}
		}
		return tileEntryIdx
	}

	emitTerm := func(
		indexID int, term []byte, add bool,
	) (bool, error) {
		if mayHaveRebase {
			ensureTile()
		}
		route := storeio.IndexTermRouteHash(c.storeID, term)
		chainHash := primaryExactTermChainHash(route, uint32(indexID))
		return c.emitPrimaryExactTermDelta(
			epoch, prepared, uint32(indexID), route, chainHash, term,
			tileID, rebase, generation, bit, add,
		)
	}

	// Single-pass static prefix trie + dirty-column bitmask + shared-prefix
	// DAG encoding for both top-level and arbitrarily nested RFC 6901 JSONB
	// paths (up to 64 unique leaf columns). Falls back cleanly if the plan is
	// unavailable (>64 unique leaf paths / unsupported spec) or if JSON input
	// is malformed or exceeds MaxExactTrieDepth.
	handled := false
	vrtSchema := c.TypedTupleSchema()
	isVRT := vrtSchema != nil && ((found && IsTypedTuple(oldRaw)) || (!deleting && IsTypedTuple(src)))
	if !isVRT {
		if plan := c.cachedExactIndexPlan(); plan != nil {
			sc := c.exactTermScratch()
			emitOK := true
			_, planErr := plan.PlanMutationInto(
				oldRaw, src, found, deleting, sc,
				func(indexID int, term []byte, add bool) error {
					stepOK, stepErr := emitTerm(indexID, term, add)
					if stepErr != nil {
						return stepErr
					}
					if !stepOK {
						emitOK = false
						return errExactPlanEmitStop
					}
					return nil
				},
			)
			if planErr == nil {
				handled = true
			} else if errors.Is(planErr, errExactPlanEmitStop) && !emitOK {
				return false, nil
			} else if !errors.Is(planErr, ErrExactPlanMalformedJSON) {
				return false, planErr
			}
		}
	}

	if !handled {
		for indexID, exact := range indexes {
			var oldTerm, newTerm []byte
			oldPresent, newPresent := false, false
			if found {
				if vrtSchema != nil && IsTypedTuple(oldRaw) {
					oldTerm, oldPresent, err = appendVRT1ExactTerm(
						oldCanonical[:0], oldComponents[:], exact, vrtSchema, oldRaw,
					)
				} else {
					oldTerm, oldPresent, err = appendPrimaryExactDocumentTerm(
						oldCanonical[:0], oldComponents[:], exact, oldRaw,
					)
				}
				if err != nil {
					return false, err
				}
			}
			if !deleting {
				if vrtSchema != nil && IsTypedTuple(src) {
					newTerm, newPresent, err = appendVRT1ExactTerm(
						newCanonical[:0], newComponents[:], exact, vrtSchema, src,
					)
				} else {
					newTerm, newPresent, err = appendPrimaryExactDocumentTerm(
						newCanonical[:0], newComponents[:], exact, src,
					)
				}
				if err != nil {
					return false, err
				}
			}
			if oldPresent && newPresent && bytes.Equal(oldTerm, newTerm) {
				// The dominant case: same slot, same term — the index is
				// untouched and this mutation writes nothing for it.
				continue
			}
			if oldPresent {
				ok, err = emitTerm(indexID, oldTerm, false)
				if err != nil || !ok {
					return ok, err
				}
			}
			if newPresent {
				ok, err = emitTerm(indexID, newTerm, true)
				if err != nil || !ok {
					return ok, err
				}
			}
		}
	}
	if !found || deleting {
		// Insert and delete move a live bit; a slot-stable update does not.
		entryIdx := ensureTile()
		live := epoch.live.word(tileID)
		if entryIdx != primaryExactNilIdx {
			if recIdx := pendingTileHead(epoch, prepared, entryIdx); recIdx != primaryExactNilIdx {
				live = epoch.tileRecords.at(recIdx).live
			}
		}
		newLive := live
		if deleting {
			newLive &^= bit
		} else {
			newLive |= bit
		}
		if newLive^live != 0 {
			if !c.emitPrimaryExactTileRecordAt(
				epoch, prepared, entryIdx, tileID, generation, newLive, false,
			) {
				return false, nil
			}
		}
	}
	return true, nil
}

// preparePrimaryExactUnifiedMutation stages the exact-index half of one
// VCS1 overlay mutation. Both overlays install inside the same snapshot
// fence. pressure leaves neither half published and asks the caller to fold the
// current window before retrying.
func (c *Table) preparePrimaryExactUnifiedMutation(
	resident storeio.ResidentPrimaryRoute,
	oldRaw, src []byte,
	deleting, found bool,
	oldSlot, newSlot uint8,
	generation uint64,
) (prepared primaryExactPrepared, pressure bool, err error) {
	epoch := c.primaryEpoch
	if epoch == nil {
		return primaryExactPrepared{}, false, nil
	}
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return primaryExactPrepared{}, false, err
	}
	prepared = primaryExactPrepared{
		active:         true,
		gen:            generation,
		termLinks:      c.exactTermLinkScratch[:0],
		tileLinks:      c.exactTileLinkScratch[:0],
		termRecordMark: epoch.termRecordN,
		tileRecordMark: epoch.tileRecordN,
	}
	ok, err := c.preparePrimaryExactDeltaRaw(
		epoch, &prepared, resident, oldRaw, src,
		deleting, found, oldSlot, newSlot, generation,
	)
	if err != nil {
		c.unwindPrimaryExactPrepared(&prepared)
		return primaryExactPrepared{}, false, err
	}
	if !ok {
		c.unwindPrimaryExactPrepared(&prepared)
		return primaryExactPrepared{}, true, nil
	}
	return prepared, false, nil
}

// preparePrimaryExactLeaf is the fold-first exceptional structural lane. Its
// owned workspace placement may reassign every stable slot, so it derives the
// complete bucket contribution and publishes a fresh folded epoch atomically
// with the rewritten compact VCS1 leaf.
func (c *Table) preparePrimaryExactLeaf(
	leafImage []byte,
	resident storeio.ResidentPrimaryRoute,
	generation uint64,
	bounds storeio.CommonPrimaryLeafBounds,
) (primaryExactPrepared, error) {
	if !c.primaryExactActive() {
		return primaryExactPrepared{}, nil
	}
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return primaryExactPrepared{}, err
	}
	bucketLive, byIndex, err := c.deriveBucketExactContribution(
		leafImage, resident.Bucket, bounds,
	)
	if err != nil {
		return primaryExactPrepared{}, err
	}
	bucket := resident.Bucket
	return c.prepareFoldedPrimaryExact(
		^uint64(0), generation,
		func(b storeio.BucketID) bool { return b == bucket },
		&primaryExactBucketOverride{
			bucket: bucket, live: bucketLive, byIndex: byIndex,
		},
		nil, nil,
	)
}
