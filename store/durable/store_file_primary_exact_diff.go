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

func (ws *bucketDiffWorkspace) release() {
	ws.diffEntries = ws.diffEntries[:0]
	ws.indexRanges = ws.indexRanges[:0]
	ws.seenBase = ws.seenBase[:0]
	bucketDiffPool.Put(ws)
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

func exactNonZeroQMask(masks [4]uint64) uint8 {
	var qMask uint8
	for q := range 4 {
		if masks[q] != 0 {
			qMask |= 1 << uint(q)
		}
	}
	return qMask
}

func exactDiffQMask(d0, d1, d2, d3 uint64, cost *exactDiffCost) uint8 {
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
	return qMask
}

func exactDiffUnseenBase(seen []uint64, baseLen int, fn func(baseID uint16)) {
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
			fn(uint16(w<<6 + bit))
		}
	}
}

func exactContribLookupBase(base, final exactBucketIndexContribution, id int, termBytes []byte) (uint16, bool) {
	if len(base.masks) == 0 {
		return 0, false
	}
	var h uint64
	if id < len(final.hashes) {
		h = final.hashes[id]
	} else {
		h = exactContribHash(termBytes)
	}
	return base.lookupIDHash(termBytes, h)
}

func collectExactBucketDiff(
	ws *bucketDiffWorkspace,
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
	totalIndexes := max(len(finalByIndex), len(baseByIndex))
	ws.indexRanges = slices.Grow(ws.indexRanges[:0], totalIndexes)[:totalIndexes]
	entries := ws.diffEntries[:0]
	appendBaseOnly := func(baseContrib exactBucketIndexContribution, baseID uint16) {
		cost.terms++
		cost.termBytes += len(baseContrib.termBytes(baseID))
		bm := baseContrib.masks[baseID]
		if qMask := exactDiffQMask(bm[0], bm[1], bm[2], bm[3], &cost); qMask != 0 {
			entries = append(entries, exactDiffEntry{
				ref: (1 << 16) | uint32(baseID), qMask: qMask,
			})
		}
	}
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
			if baseID, found := exactContribLookupBase(baseContrib, finalContrib, finalID, termBytes); found {
				seen[baseID>>6] |= uint64(1) << uint(baseID&63)
				bm = baseContrib.masks[baseID]
			}
			if qMask := exactDiffQMask(fm[0]^bm[0], fm[1]^bm[1], fm[2]^bm[2], fm[3]^bm[3], &cost); qMask != 0 {
				entries = append(entries, exactDiffEntry{
					ref: uint32(finalID), qMask: qMask, finalMasks: fm,
				})
			}
		}
		exactDiffUnseenBase(seen, baseLen, func(baseID uint16) {
			appendBaseOnly(baseContrib, baseID)
		})
		ws.seenBase = seen[:0]
		ws.indexRanges[indexID] = [2]int{start, len(entries)}
	}
	for indexID := len(finalByIndex); indexID < len(baseByIndex); indexID++ {
		start := len(entries)
		baseContrib := baseByIndex[indexID]
		for baseID := range baseContrib.masks {
			appendBaseOnly(baseContrib, uint16(baseID))
		}
		ws.indexRanges[indexID] = [2]int{start, len(entries)}
	}
	ws.diffEntries = entries
	return cost
}

func (c *Table) emitExactDiffTermQuadrants(
	epoch *primaryExactEpoch, prepared *primaryExactPrepared,
	indexID uint32, termBytes []byte,
	bucket storeio.BucketID, generation uint64,
	qMask uint8, finalMasks [4]uint64,
) bool {
	chainHash := primaryExactTermChainHash(
		storeio.IndexTermRouteHash(c.storeID, termBytes), indexID,
	)
	for ; qMask != 0; qMask &= qMask - 1 {
		quadrant := uint32(bits.TrailingZeros8(qMask))
		tileID := uint32(bucket)<<2 | quadrant
		if !c.emitPrimaryExactTermRecord(
			epoch, prepared, chainHash, indexID, termBytes,
			tileID, generation, finalMasks[quadrant],
		) {
			return false
		}
	}
	return true
}

func (c *Table) emitCollectedExactBucketDiff(
	epoch *primaryExactEpoch, prepared *primaryExactPrepared,
	ws *bucketDiffWorkspace,
	baseLive, finalLive [4]uint64,
	baseByIndex, finalByIndex []exactBucketIndexContribution,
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
	entries := ws.diffEntries
	for indexID, rng := range ws.indexRanges {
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
			if !c.emitExactDiffTermQuadrants(
				epoch, prepared, uint32(indexID), refBytes(entry.ref),
				bucket, generation, entry.qMask, entry.finalMasks,
			) {
				return false
			}
		}
	}
	return true
}

// countExactContributionDiff tallies the absolute records publishing the
// base→final bucket change needs: one per changed live word and per changed
// (term, tile) pair, with the union terms/tiles/bytes bounding new entries.
func countExactContributionDiff(
	baseLive, finalLive [4]uint64,
	baseByIndex, finalByIndex []exactBucketIndexContribution,
) exactDiffCost {
	ws := getBucketDiffWorkspace()
	defer ws.release()
	return collectExactBucketDiff(ws, baseLive, finalLive, baseByIndex, finalByIndex)
}

// fitsDrainedExactWindow reports whether the diff would fit a freshly folded
// (empty) overlay window.
func (d exactDiffCost) fitsDrainedExactWindow(epoch *primaryExactEpoch) bool {
	return d.termRecords <= epoch.termRecordCap() &&
		d.tileRecords <= epoch.tileRecordCap() &&
		d.terms <= epoch.termEntryCap() &&
		d.tiles <= epoch.tileEntryCap() &&
		d.termBytes <= epoch.termBytesCap()
}

// windowRoom returns the current overlay window's remaining record,
// entry, and byte room, saturated at zero.
func (e *primaryExactEpoch) windowRoom() exactDiffCost {
	if e == nil {
		return exactDiffCost{
			termRecords: primaryExactOverlayTermRecordCap,
			tileRecords: primaryExactOverlayTileRecordCap,
			terms:       primaryExactOverlayTermEntryCap,
			tiles:       primaryExactOverlayTileEntryCap,
			termBytes:   primaryExactOverlayTermBytesCap,
		}
	}
	return exactDiffCost{
		termRecords: max(0, e.termRecordCap()-max(e.termRecordN, e.postingN)),
		tileRecords: max(0, e.tileRecordCap()-e.tileRecordN),
		terms:       max(0, e.termEntryCap()-e.termEntryN),
		tiles:       max(0, e.tileEntryCap()-e.tileEntryN),
		termBytes:   max(0, e.termBytesCap()-e.termBytesN),
	}
}

// fitsExactWindowRoom reports whether every cost component fits the room.
func (d exactDiffCost) fitsExactWindowRoom(room exactDiffCost) bool {
	return d.termRecords <= room.termRecords &&
		d.tileRecords <= room.tileRecords &&
		d.terms <= room.terms &&
		d.tiles <= room.tiles &&
		d.termBytes <= room.termBytes
}

func (c *Table) emitCollectedExactBucketDiffIfFits(
	epoch *primaryExactEpoch, prepared *primaryExactPrepared,
	ws *bucketDiffWorkspace, cost exactDiffCost,
	baseLive, finalLive [4]uint64,
	baseByIndex, finalByIndex []exactBucketIndexContribution,
	bucket storeio.BucketID, generation uint64,
) (ok, checkpoint bool) {
	checkpoint = cost.fitsDrainedExactWindow(epoch)
	if !cost.fitsExactWindowRoom(epoch.windowRoom()) {
		return false, checkpoint
	}
	if !c.emitCollectedExactBucketDiff(
		epoch, prepared, ws, baseLive, finalLive, baseByIndex, finalByIndex,
		bucket, generation,
	) {
		return false, checkpoint
	}
	return true, false
}

// preparePrimaryExactBucketDiff maintains the exact index for a slot-rewriting
// batch leaf without a whole-bucket rebase.
func (c *Table) preparePrimaryExactBucketDiff(
	epoch *primaryExactEpoch, prepared *primaryExactPrepared,
	basePage, leafImage []byte, bucket storeio.BucketID,
	generation uint64,
	bounds storeio.CommonPrimaryLeafBounds,
) (ok, checkpoint bool, err error) {
	ws := getBucketDiffWorkspace()
	defer ws.release()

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

	cost := collectExactBucketDiff(ws, baseLive, finalLive, baseByIndex, finalByIndex)
	ok, checkpoint = c.emitCollectedExactBucketDiffIfFits(
		epoch, prepared, ws, cost, baseLive, finalLive, baseByIndex, finalByIndex,
		bucket, generation,
	)
	return ok, checkpoint, nil
}

// emitExactContributionDiff publishes the absolute records taking one
// bucket's tiles from the base contribution to the final contribution.
func (c *Table) emitExactContributionDiff(
	epoch *primaryExactEpoch, prepared *primaryExactPrepared,
	baseLive [4]uint64, baseByIndex []exactBucketIndexContribution,
	finalLive [4]uint64, finalByIndex []exactBucketIndexContribution,
	bucket storeio.BucketID, generation uint64,
) bool {
	ws := getBucketDiffWorkspace()
	defer ws.release()
	collectExactBucketDiff(ws, baseLive, finalLive, baseByIndex, finalByIndex)
	return c.emitCollectedExactBucketDiff(
		epoch, prepared, ws, baseLive, finalLive, baseByIndex, finalByIndex,
		bucket, generation,
	)
}
