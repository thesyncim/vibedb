package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/bits"
	"slices"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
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

// exactBucketIndexContribution stores one physical index's per-term quadrant
// masks for a single bucket in pointer-free (noscan) flat slabs with zero
// per-term map entries or Go string headers. A bucket owns at most four
// quadrant tiles (bucket<<2 | q for q in 0..3).
type exactBucketIndexContribution struct {
	slots    []uint32 // open-addressed table: 0 = empty, (tag16<<16)|(id+1) = occupied
	ends     []uint32 // exclusive end offset of each term in keyArena
	hashes   []uint64 // cached 64-bit hashes parallel to ends/masks (noscan)
	masks    [][4]uint64
	keyArena []byte
}

func exactContribHash(data []byte) uint64 {
	const (
		seed = 0x9e3779b97f4a7c15
		mul  = 0xbf58476d1ce4e5b9
	)
	h := uint64(len(data)) ^ seed
	for len(data) >= 8 {
		h ^= binary.LittleEndian.Uint64(data)
		h *= mul
		h ^= h >> 30
		data = data[8:]
	}
	var tail uint64
	if len(data) >= 4 {
		tail = uint64(binary.LittleEndian.Uint32(data))
		for i := 4; i < len(data); i++ {
			tail |= uint64(data[i]) << (uint(i) * 8)
		}
	} else {
		for i, b := range data {
			tail |= uint64(b) << (uint(i) * 8)
		}
	}
	h ^= tail
	h *= mul
	return h ^ (h >> 31)
}

func exactContribSlotTag(h uint64) uint32 {
	return uint32(h>>48) << 16
}

func exactContribTableSize(terms int) int {
	size := 16
	for size < terms*2 {
		size <<= 1
	}
	return size
}

// Reserve only after observing a term. If the first 17 terms are mostly
// distinct, grow once toward the stripe's row count. The estimate affects
// capacity only. Bound speculative key bytes even for very wide values.
func (c *exactBucketIndexContribution) reserveTerm(rows, seen, width int) {
	const sample = 16
	n := len(c.masks)
	if n == 0 {
		size := min(rows, sample)
		if len(c.slots) == 0 {
			c.slots = make([]uint32, exactContribTableSize(size))
			c.ends = make([]uint32, 0, size)
			c.hashes = make([]uint64, 0, size)
			c.masks = make([][4]uint64, 0, size)
		}
		if want := size * min(64, width); cap(c.keyArena) < want {
			c.keyArena = make([]byte, 0, want)
		} else {
			c.keyArena = c.keyArena[:0]
		}
		return
	}
	if n != sample || seen > 24 || rows <= 2*sample {
		return
	}
	size := min(rows, storeio.CommonPrimaryLeafWideSlots)
	if cap(c.masks) < size {
		c.rehash(exactContribTableSize(size))
		c.ends = slices.Grow(c.ends, size-n)
		c.hashes = slices.Grow(c.hashes, size-n)
		c.masks = slices.Grow(c.masks, size-n)
	}
	c.keyArena = slices.Grow(c.keyArena, (size-n)*min(64, (len(c.keyArena)+n-1)/n))
}

func (c *exactBucketIndexContribution) rehash(size int) {
	if cap(c.slots) < size {
		c.slots = make([]uint32, size)
	} else {
		c.slots = c.slots[:size]
		clear(c.slots)
	}
	for i, h := range c.hashes {
		c.insertSlotHash(h, uint16(i))
	}
}

func (c *exactBucketIndexContribution) insertSlotHash(h uint64, id uint16) {
	mask := uint64(len(c.slots) - 1)
	slot := h & mask
	tagged := exactContribSlotTag(h) | uint32(id+1)
	for {
		if c.slots[slot] == 0 {
			c.slots[slot] = tagged
			return
		}
		slot = (slot + 1) & mask
	}
}

func (c *exactBucketIndexContribution) termBytes(id uint16) []byte {
	start := uint32(0)
	if id > 0 {
		start = c.ends[id-1]
	}
	return c.keyArena[start:c.ends[id]]
}

func (c *exactBucketIndexContribution) lookupIDHash(key []byte, h uint64) (uint16, bool) {
	if len(c.slots) == 0 {
		return 0, false
	}
	mask := uint64(len(c.slots) - 1)
	slot := h & mask
	tag := exactContribSlotTag(h)
	for {
		v := c.slots[slot]
		if v == 0 {
			return 0, false
		}
		if (v & 0xffff0000) == tag {
			id := uint16(v) - 1
			if bytes.Equal(c.termBytes(id), key) {
				return id, true
			}
		}
		slot = (slot + 1) & mask
	}
}

func (c *exactBucketIndexContribution) lookupID(key []byte) (uint16, bool) {
	if len(c.slots) == 0 {
		return 0, false
	}
	return c.lookupIDHash(key, exactContribHash(key))
}

func (c *exactBucketIndexContribution) intern(key []byte, rows, seen int) uint16 {
	h := exactContribHash(key)
	if id, ok := c.lookupIDHash(key, h); ok {
		return id
	}
	c.reserveTerm(rows, seen, len(key))
	id := uint16(len(c.masks))
	c.keyArena = append(c.keyArena, key...)
	c.ends = append(c.ends, uint32(len(c.keyArena)))
	c.hashes = append(c.hashes, h)
	c.masks = append(c.masks, [4]uint64{})
	if len(c.slots) == 0 || len(c.ends)*2 > len(c.slots) {
		c.rehash(exactContribTableSize(len(c.ends)))
	} else {
		c.insertSlotHash(h, id)
	}
	return id
}

func (c exactBucketIndexContribution) lookup(term string) ([4]uint64, bool) {
	return c.lookupBytes(byteview.Bytes(term))
}

func (c exactBucketIndexContribution) lookupBytes(key []byte) ([4]uint64, bool) {
	if id, ok := c.lookupID(key); ok {
		return c.masks[id], true
	}
	return [4]uint64{}, false
}

func (c *exactBucketIndexContribution) reset() {
	clear(c.slots)
	c.ends = c.ends[:0]
	c.hashes = c.hashes[:0]
	c.masks = c.masks[:0]
	if cap(c.keyArena) <= 64<<10 {
		c.keyArena = c.keyArena[:0]
	} else {
		c.keyArena = nil
	}
}

// deriveBucketExactContribution visits the live rows of the rewritten leaf image
// and returns, for the four tiles of bucket, the new live slot mask and, per
// physical index, the canonical term -> quadrant masks the bucket now contributes.
// It is fold-side and rebase-side code — the common buffered mutation never
// calls it on the ordinary buffered mutation path.
func (c *Table) deriveBucketExactContribution(
	leafPage []byte, bucket storeio.BucketID,
	bounds storeio.CommonPrimaryLeafBounds,
) (
	bucketLive [4]uint64,
	byIndex []exactBucketIndexContribution,
	err error,
) {
	return c.derivePublishedContribution(leafPage, bucket, bounds, nil, nil)
}

// rows, when supplied, includes published overlay changes at their original
// posting slots. The sealed page alone would miss those postings.
func (c *Table) derivePublishedContribution(
	leafPage []byte, bucket storeio.BucketID,
	bounds storeio.CommonPrimaryLeafBounds, rows []storeio.CommonPrimaryLeafRecord,
	work *structuralPostingScratch,
) (
	bucketLive [4]uint64,
	byIndex []exactBucketIndexContribution,
	err error,
) {
	indexes := c.options.indexes
	byIndex = work.take(len(indexes))
	var stripe storeio.CompactPrimaryStripeView
	count := len(rows)
	if rows == nil {
		stripe, err = storeio.OpenPostingStripe(leafPage, c.storeID, bucket)
		if err != nil {
			return [4]uint64{}, nil, err
		}
		count = stripe.Len()
	}
	plan := c.cachedExactIndexPlan()
	var ts *ExactTermScratch
	if plan != nil {
		ts = c.exactTermScratch()
	}
	vrtSchema := c.TypedTupleSchema()
	seen := 0
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	var canonical [storeio.IndexTermMaxKeyBytes]byte
	visit := func(slot uint8, _, raw []byte, overflow bool) error {
		if overflow {
			// The row stores its value out of line, so raw is the chain head
			// descriptor, not the document. Resolve the value through the shared
			// overflow reader and index the reassembled document exactly as an
			// inline row: term derivation is a pure function of the value bytes,
			// so an out-of-line value contributes the identical postings a fitting
			// one would. The chain is cache-resident here (volatile on the buffered
			// lane, durable after checkpoint), so resolution reads no device.
			resolved, resolveErr := c.appendPrimaryOverflowValue(
				c.overflowValueScratch[:0],
				storeio.DecodePrimaryOverflowRef(raw), bounds,
			)
			if resolveErr != nil {
				return resolveErr
			}
			c.overflowValueScratch = resolved
			raw = resolved
		}
		seen++
		quadrant := slot >> 6
		bit := uint64(1) << uint(slot&63)
		bucketLive[quadrant] |= bit
		if plan != nil && !(vrtSchema != nil && IsTypedTuple(raw)) {
			mask, extractErr := plan.ExtractFieldsInto(raw, &ts.extractSc)
			if extractErr == nil {
				ts.resetForPlan(plan, mask)
				for indexID := range indexes {
					key, present, termErr := plan.EncodeIndexTermInto(
						indexID, &ts.extractSc, ts,
					)
					if termErr != nil {
						return termErr
					}
					if !present {
						continue
					}
					contrib := &byIndex[indexID]
					termID := contrib.intern(key, count, seen)
					contrib.masks[termID][quadrant] |= bit
				}
				return nil
			}
			if !errors.Is(extractErr, ErrExactPlanMalformedJSON) {
				return extractErr
			}
		}
		for indexID, exact := range indexes {
			var (
				key     []byte
				present bool
				termErr error
			)
			if vrtSchema != nil && IsTypedTuple(raw) {
				key, present, termErr = appendVRT1ExactTerm(
					canonical[:0], components[:], exact, vrtSchema, raw,
				)
			} else {
				key, present, termErr = appendPrimaryExactDocumentTerm(
					canonical[:0], components[:], exact, raw,
				)
			}
			if termErr != nil {
				return termErr
			}
			if !present {
				continue
			}
			contrib := &byIndex[indexID]
			termID := contrib.intern(key, count, seen)
			contrib.masks[termID][quadrant] |= bit
		}
		return nil
	}
	if rows == nil {
		var buf []byte
		if work != nil {
			buf = work.row
		}
		buf, err = stripe.VisitPostingRows(buf, visit)
		if work != nil && cap(buf) <= 4096 {
			work.row = buf[:0]
		}
	} else {
		for _, row := range rows {
			raw := row.Value.Inline
			if row.Value.IsOverflow() {
				raw, err = c.appendPrimaryOverflowValue(c.overflowValueScratch[:0], row.Value.Overflow, bounds)
				if err != nil {
					break
				}
				c.overflowValueScratch = raw
			}
			if err = visit(row.Slot, row.Key, raw, false); err != nil {
				break
			}
		}
	}
	if err != nil {
		return [4]uint64{}, nil, err
	}
	return bucketLive, byIndex, nil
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

type exactDiffEntry struct {
	ref        uint32 // bit 16: 0 = final, 1 = base; low 16 bits: term id
	qMask      uint8  // bit q set iff finalMasks[q] ^ baseMasks[q] != 0
	finalMasks [4]uint64
}

type bucketDiffWorkspace struct {
	baseWork    structuralPostingScratch
	finalWork   structuralPostingScratch
	seenBase    []uint64
	diffEntries []exactDiffEntry
	indexRanges [][2]int
}

var bucketDiffPool scratchlease.Pool[bucketDiffWorkspace]

func getBucketDiffWorkspace() *bucketDiffWorkspace {
	if ws := bucketDiffPool.Get(); ws != nil {
		return ws
	}
	return new(bucketDiffWorkspace)
}

func putBucketDiffWorkspace(ws *bucketDiffWorkspace) {
	ws.diffEntries = ws.diffEntries[:0]
	ws.indexRanges = ws.indexRanges[:0]
	ws.seenBase = ws.seenBase[:0]
	bucketDiffPool.Put(ws)
}

func exactContribSeenWords(stack *[4]uint64, n int) []uint64 {
	words := (n + 63) >> 6
	if words <= len(stack) {
		s := stack[:words]
		clear(s)
		return s
	}
	return make([]uint64, words)
}

// unionSortedExactDiffTermRefs lists every term present on either side of a
// bucket-contribution diff in byte order using pointer-free uint32 handles
// (bit 16: 0 = final, 1 = base; low 16 bits: term ID).
func unionSortedExactDiffTermRefs(
	scratch []uint32,
	finalContrib, baseContrib exactBucketIndexContribution,
) []uint32 {
	union := slices.Grow(scratch[:0], len(finalContrib.masks)+len(baseContrib.masks))
	for i := range finalContrib.masks {
		union = append(union, uint32(i))
	}
	baseLen := len(baseContrib.masks)
	if baseLen > 0 {
		if baseLen <= len(finalContrib.masks) {
			for i := range baseContrib.masks {
				termBytes := baseContrib.termBytes(uint16(i))
				var h uint64
				if i < len(baseContrib.hashes) {
					h = baseContrib.hashes[i]
				} else {
					h = exactContribHash(termBytes)
				}
				if _, ok := finalContrib.lookupIDHash(termBytes, h); !ok {
					union = append(union, (1<<16)|uint32(i))
				}
			}
		} else {
			var seenStack [4]uint64
			seen := exactContribSeenWords(&seenStack, baseLen)
			for i := range finalContrib.masks {
				termBytes := finalContrib.termBytes(uint16(i))
				var h uint64
				if i < len(finalContrib.hashes) {
					h = finalContrib.hashes[i]
				} else {
					h = exactContribHash(termBytes)
				}
				if baseID, ok := baseContrib.lookupIDHash(termBytes, h); ok {
					seen[baseID>>6] |= uint64(1) << uint(baseID&63)
				}
			}
			for w, used := range seen {
				rem := ^used
				if w == len(seen)-1 {
					if tail := uint(baseLen & 63); tail != 0 {
						rem &= (uint64(1) << tail) - 1
					}
				}
				for rem != 0 {
					bit := bits.TrailingZeros64(rem)
					rem &= rem - 1
					union = append(union, (1<<16)|uint32(w<<6+bit))
				}
			}
		}
	}
	refBytes := func(ref uint32) []byte {
		if ref&(1<<16) == 0 {
			return finalContrib.termBytes(uint16(ref))
		}
		return baseContrib.termBytes(uint16(ref))
	}
	slices.SortFunc(union, func(a, b uint32) int {
		return bytes.Compare(refBytes(a), refBytes(b))
	})
	return union
}

// exactDiffCost is the overlay-window cost of publishing one bucket
// contribution diff: record counts plus upper bounds on the new entries and
// interned term bytes the records need.
type exactDiffCost struct {
	termRecords int
	tileRecords int
	terms       int
	tiles       int
	termBytes   int
}

func (d *exactDiffCost) add(o exactDiffCost) {
	d.termRecords += o.termRecords
	d.tileRecords += o.tileRecords
	d.terms += o.terms
	d.tiles += o.tiles
	d.termBytes += o.termBytes
}

// countExactContributionDiff tallies the absolute records publishing the
// base→final bucket change needs: one per changed live word and per changed
// (term, tile) pair, with the union terms/tiles/bytes bounding new entries.
func countExactContributionDiff(
	baseLive, finalLive [4]uint64,
	baseByIndex, finalByIndex []exactBucketIndexContribution,
) exactDiffCost {
	var cost exactDiffCost
	for q := range 4 {
		if finalLive[q] != 0 || baseLive[q] != 0 {
			cost.tiles++
			if finalLive[q]^baseLive[q] != 0 {
				cost.tileRecords++
			}
		}
	}
	var seenStack [4]uint64
	for indexID := range finalByIndex {
		finalContrib := finalByIndex[indexID]
		var baseContrib exactBucketIndexContribution
		if indexID < len(baseByIndex) {
			baseContrib = baseByIndex[indexID]
		}
		baseLen := len(baseContrib.masks)
		seen := exactContribSeenWords(&seenStack, baseLen)
		for finalID := range finalContrib.masks {
			termBytes := finalContrib.termBytes(uint16(finalID))
			cost.terms++
			cost.termBytes += len(termBytes)
			finalMasks := finalContrib.masks[finalID]
			var baseMasks [4]uint64
			if baseLen > 0 {
				var h uint64
				if finalID < len(finalContrib.hashes) {
					h = finalContrib.hashes[finalID]
				} else {
					h = exactContribHash(termBytes)
				}
				if baseID, ok := baseContrib.lookupIDHash(termBytes, h); ok {
					seen[baseID>>6] |= uint64(1) << uint(baseID&63)
					baseMasks = baseContrib.masks[baseID]
				}
			}
			d0 := finalMasks[0] ^ baseMasks[0]
			d1 := finalMasks[1] ^ baseMasks[1]
			d2 := finalMasks[2] ^ baseMasks[2]
			d3 := finalMasks[3] ^ baseMasks[3]
			if (d0 | d1 | d2 | d3) != 0 {
				if d0 != 0 {
					cost.termRecords++
				}
				if d1 != 0 {
					cost.termRecords++
				}
				if d2 != 0 {
					cost.termRecords++
				}
				if d3 != 0 {
					cost.termRecords++
				}
			}
		}
		for w, used := range seen {
			rem := ^used
			if w == len(seen)-1 {
				if tail := uint(baseLen & 63); tail != 0 {
					rem &= (uint64(1) << tail) - 1
				}
			}
			for rem != 0 {
				bit := bits.TrailingZeros64(rem)
				rem &= rem - 1
				baseID := uint16(w<<6 + bit)
				termBytes := baseContrib.termBytes(baseID)
				cost.terms++
				cost.termBytes += len(termBytes)
				bm := baseContrib.masks[baseID]
				if bm[0] != 0 {
					cost.termRecords++
				}
				if bm[1] != 0 {
					cost.termRecords++
				}
				if bm[2] != 0 {
					cost.termRecords++
				}
				if bm[3] != 0 {
					cost.termRecords++
				}
			}
		}
	}
	for indexID := len(finalByIndex); indexID < len(baseByIndex); indexID++ {
		baseContrib := baseByIndex[indexID]
		for baseID := range baseContrib.masks {
			cost.terms++
			cost.termBytes += len(baseContrib.termBytes(uint16(baseID)))
			bm := baseContrib.masks[baseID]
			if bm[0] != 0 {
				cost.termRecords++
			}
			if bm[1] != 0 {
				cost.termRecords++
			}
			if bm[2] != 0 {
				cost.termRecords++
			}
			if bm[3] != 0 {
				cost.termRecords++
			}
		}
	}
	return cost
}

// fitsDrainedExactWindow reports whether the diff would fit a freshly folded
// (empty) overlay window. A diff that fits drained but not the current window
// earns a checkpoint-and-retry instead of a full rebuild: after the drain the
// same emission is guaranteed room by these same caps.
func (d exactDiffCost) fitsDrainedExactWindow(epoch *primaryExactEpoch) bool {
	return d.termRecords <= epoch.termRecordCap() &&
		d.tileRecords <= epoch.tileRecordCap() &&
		d.terms <= epoch.termEntryCap() &&
		d.tiles <= epoch.tileEntryCap() &&
		d.termBytes <= epoch.termBytesCap()
}

// exactWindowRoom returns the current overlay window's remaining record,
// entry, and byte room, saturated at zero.
func exactWindowRoom(epoch *primaryExactEpoch) exactDiffCost {
	if epoch == nil {
		return exactDiffCost{
			termRecords: primaryExactOverlayTermRecordCap,
			tileRecords: primaryExactOverlayTileRecordCap,
			terms:       primaryExactOverlayTermEntryCap,
			tiles:       primaryExactOverlayTileEntryCap,
			termBytes:   primaryExactOverlayTermBytesCap,
		}
	}
	room := exactDiffCost{
		termRecords: epoch.termRecordCap() - max(epoch.termRecordN, epoch.postingN),
		tileRecords: epoch.tileRecordCap() - epoch.tileRecordN,
		terms:       epoch.termEntryCap() - epoch.termEntryN,
		tiles:       epoch.tileEntryCap() - epoch.tileEntryN,
		termBytes:   epoch.termBytesCap() - epoch.termBytesN,
	}
	if room.termRecords < 0 {
		room.termRecords = 0
	}
	if room.tileRecords < 0 {
		room.tileRecords = 0
	}
	if room.terms < 0 {
		room.terms = 0
	}
	if room.tiles < 0 {
		room.tiles = 0
	}
	if room.termBytes < 0 {
		room.termBytes = 0
	}
	return room
}

// fitsExactWindowRoom reports whether every cost component fits the room.
func (d exactDiffCost) fitsExactWindowRoom(room exactDiffCost) bool {
	return d.termRecords <= room.termRecords &&
		d.tileRecords <= room.tileRecords &&
		d.terms <= room.terms &&
		d.tiles <= room.tiles &&
		d.termBytes <= room.termBytes
}

// preparePrimaryExactBucketDiff maintains the exact index for a slot-rewriting
// batch leaf without a whole-bucket rebase. It derives the base and final
// bucket contributions — both O(leaf rows); the leaf class bounds slots — and
// emits absolute overlay records solely for live words and (term, tile) pairs
// whose bits changed. Unchanged pairs keep resolving through the published
// base and overlay, so a steady insert/delete batch publishes O(changed terms)
// records and never trips overlay pressure into a full structural rebuild.
//
// Each emitted record carries exactly the absolute value a rebase group would
// hold for that pair, newest-wins at a newer generation, so the resolved index
// is identical to the rebase output. The records are non-rebased: they void
// nothing and set no rebase floor, keeping the checkpoint dirty fold eligible.
// ok=false reports overlay pressure with the prepared records already unwound
// by the caller; checkpoint then reports whether a drained window would fit,
// in which case the caller folds the window and retries instead of rebuilding.
func (c *Table) preparePrimaryExactBucketDiff(
	epoch *primaryExactEpoch, prepared *primaryExactPrepared,
	basePage, leafImage []byte, bucket storeio.BucketID,
	generation uint64,
	bounds storeio.CommonPrimaryLeafBounds,
) (ok, checkpoint bool, err error) {
	ws := getBucketDiffWorkspace()
	defer putBucketDiffWorkspace(ws)

	baseLive, baseByIndex, err := c.derivePublishedContribution(
		basePage, bucket, bounds, nil, &ws.baseWork,
	)
	if err != nil {
		return false, false, err
	}
	defer ws.baseWork.put(baseByIndex)

	finalLive, finalByIndex, err := c.derivePublishedContribution(
		leafImage, bucket, bounds, nil, &ws.finalWork,
	)
	if err != nil {
		return false, false, err
	}
	defer ws.finalWork.put(finalByIndex)

	// Single-pass XOR-diff tally and changed-term collection: each final term
	// probes baseContrib once using its cached hash, unmatched base terms are
	// enumerated via bits.TrailingZeros64 with zero hash probes, and unchanged
	// terms never enter the sort or emission loop.
	var cost exactDiffCost
	for q := range 4 {
		if finalLive[q] != 0 || baseLive[q] != 0 {
			cost.tiles++
			if finalLive[q]^baseLive[q] != 0 {
				cost.tileRecords++
			}
		}
	}
	totalIndexes := max(len(finalByIndex), len(baseByIndex))
	ws.indexRanges = slices.Grow(ws.indexRanges[:0], totalIndexes)[:totalIndexes]
	entries := ws.diffEntries[:0]
	for indexID := range finalByIndex {
		start := len(entries)
		finalContrib := finalByIndex[indexID]
		var baseContrib exactBucketIndexContribution
		if indexID < len(baseByIndex) {
			baseContrib = baseByIndex[indexID]
		}
		baseLen := len(baseContrib.masks)
		words := (baseLen + 63) >> 6
		seen := slices.Grow(ws.seenBase[:0], words)[:words]
		clear(seen)
		for finalID := range finalContrib.masks {
			termBytes := finalContrib.termBytes(uint16(finalID))
			cost.terms++
			cost.termBytes += len(termBytes)
			fm := finalContrib.masks[finalID]
			var bm [4]uint64
			if baseLen > 0 {
				if baseID, found := baseContrib.lookupIDHash(termBytes, finalContrib.hashes[finalID]); found {
					seen[baseID>>6] |= uint64(1) << uint(baseID&63)
					bm = baseContrib.masks[baseID]
				}
			}
			d0 := fm[0] ^ bm[0]
			d1 := fm[1] ^ bm[1]
			d2 := fm[2] ^ bm[2]
			d3 := fm[3] ^ bm[3]
			if (d0 | d1 | d2 | d3) != 0 {
				var qMask uint8
				if d0 != 0 {
					qMask |= 1
					cost.termRecords++
				}
				if d1 != 0 {
					qMask |= 2
					cost.termRecords++
				}
				if d2 != 0 {
					qMask |= 4
					cost.termRecords++
				}
				if d3 != 0 {
					qMask |= 8
					cost.termRecords++
				}
				entries = append(entries, exactDiffEntry{
					ref: uint32(finalID), qMask: qMask, finalMasks: fm,
				})
			}
		}
		for w, used := range seen {
			rem := ^used
			if w == len(seen)-1 {
				if tail := uint(baseLen & 63); tail != 0 {
					rem &= (uint64(1) << tail) - 1
				}
			}
			for rem != 0 {
				bit := bits.TrailingZeros64(rem)
				rem &= rem - 1
				baseID := uint16(w<<6 + bit)
				cost.terms++
				cost.termBytes += len(baseContrib.termBytes(baseID))
				bm := baseContrib.masks[baseID]
				var qMask uint8
				if bm[0] != 0 {
					qMask |= 1
					cost.termRecords++
				}
				if bm[1] != 0 {
					qMask |= 2
					cost.termRecords++
				}
				if bm[2] != 0 {
					qMask |= 4
					cost.termRecords++
				}
				if bm[3] != 0 {
					qMask |= 8
					cost.termRecords++
				}
				if qMask != 0 {
					entries = append(entries, exactDiffEntry{
						ref: (1 << 16) | uint32(baseID), qMask: qMask,
					})
				}
			}
		}
		ws.seenBase = seen[:0]
		ws.indexRanges[indexID] = [2]int{start, len(entries)}
	}
	for indexID := len(finalByIndex); indexID < len(baseByIndex); indexID++ {
		start := len(entries)
		baseContrib := baseByIndex[indexID]
		for baseID := range baseContrib.masks {
			cost.terms++
			cost.termBytes += len(baseContrib.termBytes(uint16(baseID)))
			bm := baseContrib.masks[baseID]
			var qMask uint8
			if bm[0] != 0 {
				qMask |= 1
				cost.termRecords++
			}
			if bm[1] != 0 {
				qMask |= 2
				cost.termRecords++
			}
			if bm[2] != 0 {
				qMask |= 4
				cost.termRecords++
			}
			if bm[3] != 0 {
				qMask |= 8
				cost.termRecords++
			}
			if qMask != 0 {
				entries = append(entries, exactDiffEntry{
					ref: (1 << 16) | uint32(baseID), qMask: qMask,
				})
			}
		}
		ws.indexRanges[indexID] = [2]int{start, len(entries)}
	}
	ws.diffEntries = entries

	checkpoint = cost.fitsDrainedExactWindow(epoch)
	if !cost.fitsExactWindowRoom(exactWindowRoom(epoch)) {
		return false, checkpoint, nil
	}
	for quadrant := uint32(0); quadrant < 4; quadrant++ {
		if finalLive[quadrant]^baseLive[quadrant] == 0 {
			continue
		}
		tileID := uint32(bucket)<<2 | quadrant
		if !c.emitPrimaryExactTileRecord(
			epoch, prepared, tileID, generation, finalLive[quadrant], false,
		) {
			return false, checkpoint, nil
		}
	}
	for indexID := range totalIndexes {
		rng := ws.indexRanges[indexID]
		if rng[0] == rng[1] {
			continue
		}
		var finalContrib, baseContrib exactBucketIndexContribution
		if indexID < len(finalByIndex) {
			finalContrib = finalByIndex[indexID]
		}
		if indexID < len(baseByIndex) {
			baseContrib = baseByIndex[indexID]
		}
		refBytes := func(ref uint32) []byte {
			if ref&(1<<16) == 0 {
				return finalContrib.termBytes(uint16(ref))
			}
			return baseContrib.termBytes(uint16(ref))
		}
		changed := entries[rng[0]:rng[1]]
		if len(changed) > 1 {
			slices.SortFunc(changed, func(a, b exactDiffEntry) int {
				return bytes.Compare(refBytes(a.ref), refBytes(b.ref))
			})
		}
		for i := range changed {
			entry := &changed[i]
			termBytes := refBytes(entry.ref)
			chainHash := primaryExactTermChainHash(
				storeio.IndexTermRouteHash(c.storeID, termBytes),
				uint32(indexID),
			)
			for qMask := entry.qMask; qMask != 0; qMask &= qMask - 1 {
				quadrant := uint32(bits.TrailingZeros8(qMask))
				tileID := uint32(bucket)<<2 | quadrant
				if !c.emitPrimaryExactTermRecord(
					epoch, prepared, chainHash, uint32(indexID), termBytes,
					tileID, generation, entry.finalMasks[quadrant],
				) {
					return false, checkpoint, nil
				}
			}
		}
	}
	return true, false, nil
}

// prepareExactContributionDiff emits the diff between two derived contributions
// of one bucket when the overlay window has room for all of it. False means
// pressure; the caller unwinds prepared.
func (c *Table) prepareExactContributionDiff(
	epoch *primaryExactEpoch, prepared *primaryExactPrepared,
	baseLive [4]uint64, baseByIndex []exactBucketIndexContribution,
	finalLive [4]uint64, finalByIndex []exactBucketIndexContribution,
	bucket storeio.BucketID, generation uint64,
) bool {
	return countExactContributionDiff(baseLive, finalLive, baseByIndex, finalByIndex).
		fitsExactWindowRoom(exactWindowRoom(epoch)) &&
		c.emitExactContributionDiff(
			epoch, prepared, baseLive, baseByIndex, finalLive, finalByIndex, bucket, generation,
		)
}

// emitExactContributionDiff publishes the absolute records taking one
// bucket's tiles from the base contribution to the final contribution: one
// live-word record per changed quadrant tile and one term record per changed
// (term, tile) pair, in deterministic order. Either side may be nil (a fresh
// or a removed bucket). Every pair emits at most once; false reports overlay
// pressure mid-emission.
func (c *Table) emitExactContributionDiff(
	epoch *primaryExactEpoch, prepared *primaryExactPrepared,
	baseLive [4]uint64, baseByIndex []exactBucketIndexContribution,
	finalLive [4]uint64, finalByIndex []exactBucketIndexContribution,
	bucket storeio.BucketID, generation uint64,
) bool {
	for quadrant := uint32(0); quadrant < 4; quadrant++ {
		if finalLive[quadrant]^baseLive[quadrant] == 0 {
			continue
		}
		tileID := uint32(bucket)<<2 | quadrant
		if !c.emitPrimaryExactTileRecord(
			epoch, prepared, tileID, generation, finalLive[quadrant], false,
		) {
			return false
		}
	}
	for indexID := range finalByIndex {
		finalContrib := finalByIndex[indexID]
		var baseContrib exactBucketIndexContribution
		if indexID < len(baseByIndex) {
			baseContrib = baseByIndex[indexID]
		}
		var refs [16]uint32
		for _, ref := range unionSortedExactDiffTermRefs(refs[:0], finalContrib, baseContrib) {
			var termBytes []byte
			var finalMasks, baseMasks [4]uint64
			if ref&(1<<16) == 0 {
				id := uint16(ref)
				termBytes = finalContrib.termBytes(id)
				finalMasks = finalContrib.masks[id]
				if len(baseContrib.masks) > 0 {
					var h uint64
					if int(id) < len(finalContrib.hashes) {
						h = finalContrib.hashes[id]
					} else {
						h = exactContribHash(termBytes)
					}
					if baseID, ok := baseContrib.lookupIDHash(termBytes, h); ok {
						baseMasks = baseContrib.masks[baseID]
					}
				}
			} else {
				id := uint16(ref)
				termBytes = baseContrib.termBytes(id)
				baseMasks = baseContrib.masks[id]
			}
			d0 := finalMasks[0] ^ baseMasks[0]
			d1 := finalMasks[1] ^ baseMasks[1]
			d2 := finalMasks[2] ^ baseMasks[2]
			d3 := finalMasks[3] ^ baseMasks[3]
			if (d0 | d1 | d2 | d3) == 0 {
				continue
			}
			chainHash := primaryExactTermChainHash(
				storeio.IndexTermRouteHash(c.storeID, termBytes),
				uint32(indexID),
			)
			diffs := [4]uint64{d0, d1, d2, d3}
			for quadrant := uint32(0); quadrant < 4; quadrant++ {
				if diffs[quadrant] == 0 {
					continue
				}
				tileID := uint32(bucket)<<2 | quadrant
				if !c.emitPrimaryExactTermRecord(
					epoch, prepared, chainHash, uint32(indexID), termBytes,
					tileID, generation, finalMasks[quadrant],
				) {
					return false
				}
			}
		}
	}
	for indexID := range baseByIndex {
		if indexID < len(finalByIndex) {
			continue
		}
		baseContrib := baseByIndex[indexID]
		for baseID := range baseContrib.masks {
			masks := baseContrib.masks[baseID]
			if (masks[0] | masks[1] | masks[2] | masks[3]) == 0 {
				continue
			}
			termBytes := baseContrib.termBytes(uint16(baseID))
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
					tileID, generation, 0,
				) {
					return false
				}
			}
		}
	}
	return true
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

// structuralBucketContribution is one leaf's exact-index contribution captured
// while a structural transaction re-encodes it: the bucket's new live tile masks
// and, per physical index, its new canonical term -> tile -> bits.
type structuralBucketContribution struct {
	live    [4]uint64
	byIndex []exactBucketIndexContribution
}

// A common split reads one source and builds two leaves. Retain at most
// three index workspaces in total, regardless of split fanout or schema size.
// Only the writer uses these buffers. Term bytes may outlive the fold.
type structuralPostingScratch struct {
	row  []byte
	free [3][]exactBucketIndexContribution
	used int
}

func (w *structuralPostingScratch) take(n int) []exactBucketIndexContribution {
	if w != nil && w.used > 0 {
		i := w.used - 1
		if len(w.free[i]) == n {
			out := w.free[i]
			w.free[i] = nil
			w.used--
			return out
		}
		// An index was added or dropped.
		clear(w.free[:])
		w.used = 0
	}
	return make([]exactBucketIndexContribution, n)
}

func (w *structuralPostingScratch) recycle(buckets map[storeio.BucketID]*structuralBucketContribution) {
	for _, b := range buckets {
		if !w.put(b.byIndex) {
			break
		}
	}
}

// put keeps byIndex for the next take, or reports that it holds enough.
// Allow at least one workspace for any schema size and up to 24 total
// index workspaces (e.g. 3 splits x 8 indexes) so multi-index leaf
// derivation and splits stay allocation-free when warm.
func (w *structuralPostingScratch) put(byIndex []exactBucketIndexContribution) bool {
	if len(byIndex) == 0 || w.used >= len(w.free) {
		return false
	}
	if w.used > 0 && (w.used+1)*len(byIndex) > 24 {
		return false
	}
	for i := range byIndex {
		byIndex[i].reset()
	}
	w.free[w.used] = byIndex
	w.used++
	return true
}

func (c *Table) resetStructuralExactLocked() {
	if w := c.structuralScratch; w != nil {
		w.recycle(c.structuralExactOld)
		w.recycle(c.structuralExactReencoded)
	}
	c.structuralExactReencoded = nil
	c.structuralExactRemoved = c.structuralExactRemoved[:0]
	c.structuralExactOld = nil
	c.structuralExactOldReady = false
}

func (c *Table) captureStructuralContribution(
	dst *map[storeio.BucketID]*structuralBucketContribution,
	bucket storeio.BucketID, page []byte, bounds storeio.CommonPrimaryLeafBounds,
	rows []storeio.CommonPrimaryLeafRecord,
) error {
	if !c.primaryExactActive() {
		return nil
	}
	if c.structuralScratch == nil {
		c.structuralScratch = new(structuralPostingScratch)
	}
	live, byIndex, err := c.derivePublishedContribution(page, bucket, bounds, rows, c.structuralScratch)
	if err != nil {
		return err
	}
	if *dst == nil {
		*dst = make(map[storeio.BucketID]*structuralBucketContribution)
	}
	(*dst)[bucket] = &structuralBucketContribution{live: live, byIndex: byIndex}
	return nil
}

// captureStructuralOldLocked records one affected bucket's pre-transaction
// exact-index contribution from its published leaf image, so the structural
// commit can diff old against new instead of re-resolving the index. The
// image must be the bucket's whole published state: stagers capture from the
// routing or enumeration lease they already hold, after the row overlay has
// been folded into it. A pending overlay row has published exact records at
// its overlay slot that the image does not contain, so a diff taken across an
// unfolded overlay would leave those records in place; batch topology
// therefore never absorbs the overlay of an exact-indexed table.
func (c *Table) captureStructuralOldLocked(
	bucket storeio.BucketID, leafPage []byte,
	bounds storeio.CommonPrimaryLeafBounds,
) error {
	return c.captureStructuralContribution(&c.structuralExactOld, bucket, leafPage, bounds, nil)
}

// accumulateStructuralLeafLocked records one re-encoded leaf's exact-index
// contribution so prepareStructuralExactLocked can rebuild the affected postings
// atomically with the tablet. leafPage is the freshly encoded leaf image.
func (c *Table) accumulateStructuralLeafLocked(
	bucket storeio.BucketID, leafPage []byte,
	bounds storeio.CommonPrimaryLeafBounds,
) error {
	return c.captureStructuralContribution(&c.structuralExactReencoded, bucket, leafPage, bounds, nil)
}

// recordStructuralRemovedBucketLocked marks a bucket removed by a structural
// transaction (a merged-away or emptied leaf), so its postings are dropped.
func (c *Table) recordStructuralRemovedBucketLocked(
	bucket storeio.BucketID,
) {
	c.structuralExactRemoved = append(c.structuralExactRemoved, bucket)
}

// A structural fold over a clean base has no published overlay to
// consult. Stage its differences privately instead of allocating a full
// write window on the epoch that is about to retire. The common two-leaf
// split fits here. Larger diffs keep the ordinary admission path.
type structuralExactSlabs struct {
	termTable   [1024]atomic.Uint32
	tileTable   [32]atomic.Uint32
	termEntries [512]primaryExactTermEntry
	postings    [512]primaryExactPosting
	tileEntries [16]primaryExactTileEntry
	termRecords [512]primaryExactTermRecord
	tileRecords [16]primaryExactTileRecord
	towers      [512]atomic.Uint32
	terms       [primaryExactInitialTermBytes]byte
}

var structuralEpochs scratchlease.Pool[primaryExactEpoch]

func structuralEpoch(base *primaryExactEpoch, cost exactDiffCost) *primaryExactEpoch {
	if base.overlayAllocated() || !base.overlayEmpty() {
		return nil
	}
	var size *structuralExactSlabs
	if !cost.fitsExactWindowRoom(exactDiffCost{
		terms: len(size.termEntries), tiles: len(size.tileEntries),
		termRecords: len(size.termRecords), tileRecords: len(size.tileRecords), termBytes: len(size.terms),
	}) {
		return nil
	}
	e := structuralEpochs.Get()
	if e == nil {
		slab := new(structuralExactSlabs)
		e = &primaryExactEpoch{
			termEntries:  exactChunks[primaryExactTermEntry]{first: slab.termEntries[:], limit: len(slab.termEntries)},
			postings:     exactChunks[primaryExactPosting]{first: slab.postings[:], limit: len(slab.postings)},
			tileEntries:  exactChunks[primaryExactTileEntry]{first: slab.tileEntries[:], limit: len(slab.tileEntries)},
			termRecords:  exactChunks[primaryExactTermRecord]{first: slab.termRecords[:], limit: len(slab.termRecords)},
			tileRecords:  exactChunks[primaryExactTileRecord]{first: slab.tileRecords[:], limit: len(slab.tileRecords)},
			towers:       exactChunks[atomic.Uint32]{first: slab.towers[:], limit: len(slab.towers)},
			initialTerms: slab.terms[:],
		}
		e.termTable.init(slab.termTable[:])
		e.tileTable.init(slab.tileTable[:])
		e.termBytes.Store(&e.initialTerms)
		e.hydrated.Store(true)
	}
	e.exact, e.live, e.baseGen = base.exact, base.live, base.baseGen
	e.order = slices.Grow(e.order[:0], len(e.exact))[:len(e.exact)]
	return e
}

func releaseStructuralEpoch(e *primaryExactEpoch) {
	// Detach borrowed immutable leaves before reset clears owned slices.
	e.exact = nil
	e.reset()
	structuralEpochs.Put(e)
}

// prepareStructuralExactDirtyLocked folds a structural transaction whose
// stager captured every affected bucket's old contribution: it publishes
// absolute overlay records for the old→new diff of every affected bucket and
// folds them with the checkpoint dirty fold, which re-encodes only the dirty
// term runs and carries every other leaf forward by reference. Staging then
// persists only the re-encoded leaves, so a split costs O(affected rows),
// never O(index).
//
// ok=false asks the caller to keep the full structural rebuild: the diff does
// not fit the current overlay window (no checkpoint can run mid-transaction).
// Every record is absolute and non-rebased, so the resolved index is identical
// to the rebuild output and the fold stays escalation-free.
func (c *Table) prepareStructuralExactDirtyLocked(
	generation uint64,
) (prepared primaryExactPrepared, ok bool, err error) {
	epoch := c.primaryEpoch
	var buckets [8]storeio.BucketID
	affected := slices.Grow(buckets[:0], len(c.structuralExactReencoded)+len(c.structuralExactRemoved))
	for bucket := range c.structuralExactReencoded {
		affected = append(affected, bucket)
	}
	for _, bucket := range c.structuralExactRemoved {
		if _, ok := c.structuralExactReencoded[bucket]; !ok {
			affected = append(affected, bucket)
		}
	}
	slices.Sort(affected)
	var cost exactDiffCost
	for _, bucket := range affected {
		var oldLive [4]uint64
		var oldByIndex []exactBucketIndexContribution
		if old := c.structuralExactOld[bucket]; old != nil {
			oldLive, oldByIndex = old.live, old.byIndex
		} else if _, reencoded := c.structuralExactReencoded[bucket]; reencoded {
			// A re-encoded bucket without a captured old is a fresh tile
			// set with no base state to retract: diff against empty.
		} else {
			// A removed bucket without a captured old may still hold
			// postings the diff cannot see: keep the full rebuild.
			return primaryExactPrepared{}, false, nil
		}
		var newLive [4]uint64
		var newByIndex []exactBucketIndexContribution
		if new := c.structuralExactReencoded[bucket]; new != nil {
			newLive, newByIndex = new.live, new.byIndex
		}
		cost.add(countExactContributionDiff(
			oldLive, newLive, oldByIndex, newByIndex,
		))
	}
	// A tail partition can leave the entire old key set in the source
	// bucket with identical slots. The existing root and immutable epoch
	// already describe that cut. A pending overlay still needs folding.
	if cost == (exactDiffCost{}) && epoch.overlayEmpty() && c.state.Load().root.ExactIndexRoot != (storeio.PageRef{}) {
		return primaryExactPrepared{}, true, nil
	}
	prepared = primaryExactPrepared{
		active:         true,
		gen:            generation,
		termLinks:      c.exactTermLinkScratch[:0],
		tileLinks:      c.exactTileLinkScratch[:0],
		termRecordMark: epoch.termRecordN,
		tileRecordMark: epoch.tileRecordN,
	}
	if !cost.fitsExactWindowRoom(exactWindowRoom(epoch)) {
		return primaryExactPrepared{}, false, nil
	}
	if scratch := structuralEpoch(epoch, cost); scratch != nil {
		defer releaseStructuralEpoch(scratch)
		epoch = scratch
	}
	for _, bucket := range affected {
		var oldLive [4]uint64
		var oldByIndex []exactBucketIndexContribution
		if old := c.structuralExactOld[bucket]; old != nil {
			oldLive, oldByIndex = old.live, old.byIndex
		}
		var newLive [4]uint64
		var newByIndex []exactBucketIndexContribution
		if new := c.structuralExactReencoded[bucket]; new != nil {
			newLive, newByIndex = new.live, new.byIndex
		}
		if !c.emitExactContributionDiff(
			epoch, &prepared, oldLive, oldByIndex,
			newLive, newByIndex, bucket, generation,
		) {
			c.unwindPrimaryExactPrepared(&prepared)
			return primaryExactPrepared{}, false, nil
		}
	}
	folded, err := c.prepareDirtyPrimaryExactFoldOf(
		epoch, generation, generation, &prepared,
	)
	if err != nil {
		c.unwindPrimaryExactPrepared(&prepared)
		return primaryExactPrepared{}, false, err
	}
	return folded, true, nil
}

// prepareStructuralExactLocked folds the structural accumulators into a
// fresh epoch. When the stager captured every affected bucket's old
// contribution it publishes overlay diff records and folds them with the
// bounded dirty fold; otherwise it drops the tiles of every re-encoded or
// removed bucket, resolves every untouched tile through the read rule, and
// merges the re-encoded contributions, so it is correct whether a tablet
// rebuild reassigned slots, added a leaf, or removed one. Structural
// transactions fold first (flushPendingForStructural checkpoints the deferred
// lanes), so the overlay it resolves is empty in practice. Returns
// active=false for a table without exact indexes.
func (c *Table) prepareStructuralExactLocked(
	generation uint64,
) (primaryExactPrepared, error) {
	if !c.primaryExactActive() {
		return primaryExactPrepared{}, nil
	}
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return primaryExactPrepared{}, err
	}
	if c.structuralExactOldReady {
		if prepared, ok, err := c.prepareStructuralExactDirtyLocked(
			generation,
		); err != nil {
			return primaryExactPrepared{}, err
		} else if ok {
			return prepared, nil
		}
		// Too large for the overlay window: splice the captured diff
		// straight into the fold.
		if prepared, ok, err := c.prepareStructuralExactStreamLocked(
			generation,
		); err != nil {
			return primaryExactPrepared{}, err
		} else if ok {
			return prepared, nil
		}
	}
	c.primaryExactStructuralRebuilds.Add(1)
	if len(c.structuralExactReencoded)+len(c.structuralExactRemoved) <= 16 {
		var affectedBuf [16]storeio.BucketID
		n := 0
		for bucket := range c.structuralExactReencoded {
			affectedBuf[n] = bucket
			n++
		}
		for _, bucket := range c.structuralExactRemoved {
			affectedBuf[n] = bucket
			n++
		}
		affected := affectedBuf[:n]
		return c.prepareFoldedPrimaryExact(
			^uint64(0), generation,
			func(b storeio.BucketID) bool {
				for _, cand := range affected {
					if cand == b {
						return true
					}
				}
				return false
			},
			nil,
			c.structuralExactReencoded,
			nil,
		)
	}
	affected := make(map[storeio.BucketID]bool, len(c.structuralExactReencoded)+len(c.structuralExactRemoved))
	for bucket := range c.structuralExactReencoded {
		affected[bucket] = true
	}
	for _, bucket := range c.structuralExactRemoved {
		affected[bucket] = true
	}
	return c.prepareFoldedPrimaryExact(
		^uint64(0), generation,
		func(b storeio.BucketID) bool { return affected[b] },
		nil,
		c.structuralExactReencoded,
		nil,
	)
}

// lowExactSink selects low-offset placement for rewritten exact pages.
// Primary leaf relocation cannot move an index page pinning the file tail.
// The embedded transaction still owns every allocation and retirement.
type lowExactSink struct{ *storeio.WriteTransaction }

func (s lowExactSink) Allocate(kind storeio.PageKind, length uint32, logicalID uint64) (storeio.TransactionPage, error) {
	return s.AllocateLow(kind, length, logicalID)
}

// stagePrimaryExactPagesLocked persists the exact indexes inside tx and
// returns the new PagePrimaryExactRoot ref: it writes packs for consecutive
// dirty leaves (carried leaves keep the pack their ref names — the O(dirty
// leaves) half of the fold), rebuilds each index's ordered catalog and root
// (both small), and retires exactly the superseded pages: the old root, the
// old catalog pages, and unique packs that no live member still names. It
// stages nothing and returns a zero ref for a table without exact indexes.
//
// exact is the resident term-leaf set to persist: a freshly folded epoch's
// base for a per-mutation transaction, structural transaction, or dirty
// checkpoint, or the current epoch's base for a quiet checkpoint (whose
// leaves all carry refs, so only root+catalog pages are written). Encoded
// bytes are already canonical; this only wraps dirty leaves in packs.
// Fresh page refs are recorded on the staged leaves, so the epoch installed
// at publish carries the durable identity of every leaf.
type exactStageScratch struct {
	live   map[storeio.PageRef]int
	seen   map[storeio.PageRef]struct{}
	staged []primaryExactStagedLeaf
}

var exactStageScratchPool scratchlease.Pool[exactStageScratch]

func getExactStageScratch() *exactStageScratch {
	if ws := exactStageScratchPool.Get(); ws != nil {
		return ws
	}
	return &exactStageScratch{
		live:   make(map[storeio.PageRef]int),
		seen:   make(map[storeio.PageRef]struct{}),
		staged: make([]primaryExactStagedLeaf, 0, 96),
	}
}

func putExactStageScratch(ws *exactStageScratch) {
	clear(ws.live)
	clear(ws.seen)
	clear(ws.staged)
	ws.staged = ws.staged[:0]
	exactStageScratchPool.Put(ws)
}

func (c *Table) stagePrimaryExactPagesLocked(
	tx *storeio.WriteTransaction,
	state *fileStoreState,
	generation uint64,
	exact []primaryExactResident,
) (storeio.PageRef, error) {
	if len(exact) == 0 {
		return storeio.PageRef{}, nil
	}
	pageSize := uint32(c.options.PageSize)
	maxPageSize := uint32(c.options.MaxPageSize)

	for i := range exact {
		extendExactTail(exact[i].leaves, maxPageSize)
	}

	ws := getExactStageScratch()
	defer putExactStageScratch(ws)

	// Retire superseded packs against the currently installed epoch (the
	// fold's input). A pack survives while any staged leaf still names it;
	// dirty leaves still carry a zero ref, so they do not keep a pack alive.
	if state.root.ExactIndexRoot != (storeio.PageRef{}) {
		old := c.primaryEpoch.exact
		for indexID := range old {
			clear(ws.live)
			if indexID < len(exact) {
				retainExactPacks(exact[indexID].leaves, ws.live)
			}
			clear(ws.seen)
			for at := range old[indexID].leaves {
				ref := old[indexID].leaves[at].ref
				if ref == (storeio.PageRef{}) {
					continue
				}
				if _, kept := ws.live[ref]; kept {
					continue
				}
				if _, retired := ws.seen[ref]; retired {
					continue
				}
				ws.seen[ref] = struct{}{}
				if err := c.appendPrimaryRetirement(state, ref); err != nil {
					return storeio.PageRef{}, err
				}
			}
			for _, ref := range old[indexID].catalog {
				if err := c.appendPrimaryRetirement(state, ref); err != nil {
					return storeio.PageRef{}, err
				}
			}
		}
		for _, ref := range c.primaryEpoch.superseded {
			if err := c.appendPrimaryRetirement(state, ref); err != nil {
				return storeio.PageRef{}, err
			}
		}
		if err := c.appendPrimaryRetirement(
			state, state.root.ExactIndexRoot,
		); err != nil {
			return storeio.PageRef{}, err
		}
	}

	// Match the allocator's bounded best-fit search. Do not scan a large
	// free list or change placement for capacity-sealed stores.
	var sink exactTransactionSink = tx
	if c.options.PhysicalCapacityBytes == 0 && state.fileEnd >= tailReclaimMinFileBytes && len(c.reusable) <= 64 &&
		tailRelocateThresholdMet(c.totalReusableBytesLocked(), state.fileEnd) {
		sink = lowExactSink{tx}
	}
	var localRoots [8]storeio.PrimaryExactRootEntry
	rootEntries := localRoots[:0]
	if len(exact) > cap(rootEntries) {
		rootEntries = make([]storeio.PrimaryExactRootEntry, len(exact))
	}
	rootEntries = rootEntries[:len(exact)]
	stagedScratch := ws.staged[:0]
	for indexID := range exact {
		resident := &exact[indexID]
		if !resident.present() {
			resident.catalog = resident.catalog[:0]
			continue
		}
		staged, err := stagePackedExactLeaves(
			sink, pageSize, maxPageSize, uint32(indexID),
			resident.leaves, stagedScratch[:0], &c.exactPackEncoder,
			&c.exactPackWire,
		)
		if err != nil {
			return storeio.PageRef{}, err
		}
		stagedScratch = staged[:0]
		ws.staged = stagedScratch
		catalogRef, pages, err := stagePrimaryExactCatalog(
			sink, pageSize, maxPageSize, staged, resident.catalog[:0],
		)
		if err != nil {
			return storeio.PageRef{}, err
		}
		resident.catalog = pages
		rootEntries[indexID] = storeio.PrimaryExactRootEntry{
			Catalog: catalogRef, LeafCount: uint32(len(staged)),
		}
	}
	rootPage, err := sink.Allocate(storeio.PagePrimaryExactRoot, pageSize, 0)
	if err != nil {
		return storeio.PageRef{}, err
	}
	if _, err := storeio.EncodePrimaryExactRootPage(
		rootPage.Bytes(), c.storeID, generation, rootPage.Ref().LogicalID,
		rootEntries,
	); err != nil {
		return storeio.PageRef{}, err
	}
	if err := rootPage.Stage(); err != nil {
		return storeio.PageRef{}, err
	}
	return rootPage.Ref(), nil
}

// clonePrimaryExactResidentsForStaging makes a metadata-private copy of an
// installed epoch's fold base. Encoded bytes, admitted views, and first keys
// remain immutable and may be shared; leaf refs and catalog slices must not be
// shared because staging replaces them before publication can still fail.
func clonePrimaryExactResidentsForStaging(
	dst, src []primaryExactResident,
) []primaryExactResident {
	out := slices.Grow(dst[:0], len(src))[:len(src)]
	for indexID := range src {
		resident := &out[indexID]
		resident.leaves = append(resident.leaves[:0], src[indexID].leaves...)
		resident.catalog = append(resident.catalog[:0], src[indexID].catalog...)
	}
	return out
}

// Keep the small checkpoint workspace, but never pin borrowed images, live
// lookup closures or an unbounded copy of a large resident routing table.
func (c *Table) releaseQuietExactScratch(work []primaryExactResident) {
	for i := range work {
		if cap(work[i].leaves) > 16 {
			work[i] = primaryExactResident{}
			continue
		}
		clear(work[i].leaves)
		work[i].leaves = work[i].leaves[:0]
		work[i].catalog = work[i].catalog[:0]
	}
	c.quietExactScratch = work[:0]
}

// installPrimaryExactDurableMetadata copies page identities from a successfully
// published staging copy into the installed epoch. Readers use only the
// immutable encoded/view routing fields, so this writer-gated update changes no
// query-visible state.
func installPrimaryExactDurableMetadata(
	dst, src []primaryExactResident,
) {
	if len(dst) != len(src) {
		return
	}
	for indexID := range src {
		if len(dst[indexID].leaves) != len(src[indexID].leaves) {
			return
		}
		for leafAt := range src[indexID].leaves {
			dst[indexID].leaves[leafAt].ref =
				src[indexID].leaves[leafAt].ref
			dst[indexID].leaves[leafAt].member =
				src[indexID].leaves[leafAt].member
		}
		dst[indexID].catalog = append(
			dst[indexID].catalog[:0], src[indexID].catalog...,
		)
	}
}
