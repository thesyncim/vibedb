package durable

import (
	"bytes"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibedb/internal/storeio"
)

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
