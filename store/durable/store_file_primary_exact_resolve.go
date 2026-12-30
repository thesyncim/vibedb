package durable

import (
	"cmp"
	"slices"
	"sync/atomic"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

// primaryExactBucketOverride carries a freshly re-derived bucket
// contribution into a fold resolve: the bucket's tiles are dropped from
// base+overlay and replaced by the derivation from the rewritten leaf image
// (the canonical mutation lane's rebase fallback and pressure-escalated
// buffered mutations).
type primaryExactBucketOverride struct {
	live    [4]uint64
	byIndex []exactBucketIndexContribution
	bucket  storeio.BucketID
}

func pendingExactHead(links []primaryExactLink, place, entryIdx uint32, fallback *atomic.Uint32) uint32 {
	if place < uint32(len(links)) && links[place].entryIdx == entryIdx {
		return links[place].headIdx
	}
	return fallback.Load()
}

// pendingPostingHead resolves a posting's effective 1-based chain head index when
// a prepared but not yet installed record set is in flight (the canonical
// mutation lane folds inside the same transaction that will publish the
// records, so its fold must see them before the install links them).
func (e *primaryExactEpoch) pendingPostingHead(
	pending *primaryExactPrepared, id uint32,
) uint32 {
	posting := e.postings.at(id)
	if pending != nil {
		return pendingExactHead(pending.termLinks, posting.link, id, &posting.head)
	}
	return posting.head.Load()
}

func (e *primaryExactEpoch) pendingTileHead(
	pending *primaryExactPrepared, entryIdx uint32,
) uint32 {
	entry := e.tileEntries.at(entryIdx)
	if pending != nil {
		return pendingExactHead(pending.tileLinks, entry.link, entryIdx, &entry.head)
	}
	return entry.head.Load()
}

// resolvePrimaryExactState resolves the epoch through the newest-wins read rule at
// generation atGen into the canonical (term → tile → bits) maps and live word map
// the cutter-backed encoder consumes. drop excludes every tile of the
// buckets a caller is about to re-derive (structural rebuilds, the canonical
// mutation lane's rebase fallback); override merges one bucket's fresh
// derivation; pending exposes a prepared-but-unlinked record set. This is
// fold-side code: it may allocate (the per-mutation path never enters here
// on the buffered lane).
func (c *Table) resolvePrimaryExactState(
	epoch *primaryExactEpoch,
	atGen uint64,
	drop func(storeio.BucketID) bool,
	override *primaryExactBucketOverride,
	structural map[storeio.BucketID]*structuralBucketContribution,
	pending *primaryExactPrepared,
) (
	byIndex []primaryExactTermSet,
	live map[uint32]uint64,
	err error,
) {
	overlayTiles := epoch.tileRecordCount.Load() != 0 ||
		pending != nil && pending.tileRecordsAdded != 0
	dropTile := func(tileID uint32) bool {
		return drop != nil && drop(primaryExactTileBucket(tileID))
	}
	checkRebase := epoch.mayHaveRebase.Load()
	rebaseFloorAt := func(tileID uint32) uint64 {
		if !checkRebase {
			return 0
		}
		entryIdx := epoch.lookupTileEntry(tileID)
		if entryIdx == primaryExactNilIdx {
			return 0
		}
		return epoch.rebaseFrom(epoch.pendingTileHead(pending, entryIdx), atGen)
	}

	// Liveness: flat table, minus dropped tiles, overlaid with the newest
	// tile record ≤ atGen, then the fresh derivations.
	live = make(map[uint32]uint64, epoch.live.count+8)
	for at := range epoch.live.slots {
		slot := &epoch.live.slots[at]
		if !slot.occupied || slot.word == 0 || dropTile(slot.tileID) {
			continue
		}
		live[slot.tileID] = slot.word
	}
	if overlayTiles {
		for i := 0; i < epoch.tileEntryN; i++ {
			entryIdx := uint32(i + 1)
			entry := epoch.tileEntries.at(entryIdx)
			if dropTile(entry.tileID) {
				continue
			}
			record := epoch.tileRecordAt(epoch.pendingTileHead(pending, entryIdx), atGen)
			if record == nil {
				continue
			}
			if record.live == 0 {
				delete(live, entry.tileID)
			} else {
				live[entry.tileID] = record.live
			}
		}
	}
	applyLiveOverride := func(bucket storeio.BucketID, bucketLive [4]uint64) {
		for quadrant := uint32(0); quadrant < 4; quadrant++ {
			bits := bucketLive[quadrant]
			tileID := uint32(bucket)<<2 | quadrant
			if bits == 0 {
				delete(live, tileID)
				continue
			}
			live[tileID] = bits
		}
	}
	if override != nil {
		applyLiveOverride(override.bucket, override.live)
	}
	for bucket, contribution := range structural {
		applyLiveOverride(bucket, contribution.live)
	}

	// Postings, per physical index: base first (skipping dropped tiles and
	// tiles a rebase ≤ atGen voided), then overlay records applied with
	// newest-wins set/delete semantics, then the fresh derivations. The base
	// walks every spanned leaf in order; stripe pieces of one term merge in
	// the map through the same |= a bulk derivation uses.
	byIndex = make([]primaryExactTermSet, len(epoch.exact))
	for indexID := range epoch.exact {
		terms := &byIndex[indexID]
		*terms = newPrimaryExactTermSet()
		for leafAt := range epoch.exact[indexID].leaves {
			it := epoch.exact[indexID].leaves[leafAt].view.Ordered()
			for {
				key, match, ok := it.Next()
				if !ok {
					break
				}
				termID := -1
				mi := match.MaskIterator()
				for {
					tileID, mask, more := mi.Next()
					if !more {
						break
					}
					if mask.Chunk != 0 {
						return nil, nil, storeio.ErrPrimaryExactIndexCorrupt
					}
					if dropTile(tileID) {
						continue
					}
					if overlayTiles && rebaseFloorAt(tileID) != 0 {
						// The bucket was slot-reassigned after this base was
						// folded; its rebase group re-recorded every surviving
						// term absolutely, so the base posting is void.
						continue
					}
					if termID < 0 {
						termID = terms.getOrAdd(key)
					}
					terms.terms[termID].orTile(tileID, mask.Bits)
				}
			}
		}
	}
	if epoch.termRecordCount.Load() != 0 ||
		pending != nil && pending.termRecordsAdded != 0 {
		for i := range epoch.termEntryN {
			entry := epoch.termEntries.at(uint32(i + 1))
			terms := &byIndex[entry.indexID]
			termBytes := epoch.termBytesFor(entry)
			termID := -1
			for id := entry.newest.Load(); id != primaryExactNilIdx; {
				posting := epoch.postings.at(id)
				record := epoch.recordAt(epoch.pendingPostingHead(pending, id), atGen)
				id = posting.next
				if record == nil || dropTile(posting.tileID) {
					continue
				}
				bits := record.bits
				if record.gen < rebaseFloorAt(posting.tileID) {
					bits = 0 // pre-rebase record: superseded slot assignment
				}
				if termID < 0 {
					if existing, ok := terms.get(termBytes); ok {
						termID = existing
					}
				}
				if bits == 0 {
					if termID >= 0 {
						terms.terms[termID].delete(posting.tileID)
					}
					continue
				}
				if termID < 0 {
					termID = terms.getOrAdd(termBytes)
				}
				terms.terms[termID].set(posting.tileID, bits)
			}
		}
	}
	applyTermOverride := func(bucket storeio.BucketID, contribution []exactBucketIndexContribution) {
		for indexID := range contribution {
			terms := &byIndex[indexID]
			contrib := &contribution[indexID]
			for termID := range contrib.masks {
				masks := contrib.masks[termID]
				termBytes := contrib.termBytes(uint16(termID))
				id := terms.getOrAdd(termBytes)
				for quadrant := uint32(0); quadrant < 4; quadrant++ {
					if masks[quadrant] != 0 {
						terms.terms[id].orTile(uint32(bucket)<<2|quadrant, masks[quadrant])
					}
				}
			}
		}
	}
	if override != nil {
		applyTermOverride(override.bucket, override.byIndex)
	}
	for bucket, contribution := range structural {
		applyTermOverride(bucket, contribution.byIndex)
	}
	return byIndex, live, nil
}

// prepareFoldedPrimaryExact resolves base+overlay at atGen (plus optional
// fresh bucket derivations) and encodes a complete fresh epoch with an empty
// overlay. The full fold is used by structural transactions, rebase
// windows, the canonical lane's slot-reassignment fallback, and overlay
// pressure escapes. baseGen stamps the new epoch; installing it under the
// publish gate is the epoch swap. The encode routes through the shared
// cutter, so the output leaf set is byte-identical to a from-scratch rebuild
// of the same final graph.
func (c *Table) prepareFoldedPrimaryExact(
	atGen uint64,
	baseGen uint64,
	drop func(storeio.BucketID) bool,
	override *primaryExactBucketOverride,
	structural map[storeio.BucketID]*structuralBucketContribution,
	pending *primaryExactPrepared,
) (primaryExactPrepared, error) {
	return c.prepareFoldedPrimaryExactOf(
		c.primaryEpoch, atGen, baseGen, drop, override, structural, pending,
	)
}

// prepareFoldedPrimaryExactOf is prepareFoldedPrimaryExact over an explicit
// source epoch. The online index closing step folds a private, never
// published epoch through it.
func (c *Table) prepareFoldedPrimaryExactOf(
	epoch *primaryExactEpoch,
	atGen uint64,
	baseGen uint64,
	drop func(storeio.BucketID) bool,
	override *primaryExactBucketOverride,
	structural map[storeio.BucketID]*structuralBucketContribution,
	pending *primaryExactPrepared,
) (primaryExactPrepared, error) {
	byIndex, live, err := c.resolvePrimaryExactState(
		epoch, atGen, drop, override, structural, pending,
	)
	if err != nil {
		return primaryExactPrepared{}, err
	}
	fresh := c.takePrimaryExactEpochLocked(len(epoch.exact))
	fresh.live = newPrimaryLiveTableWords(live)
	fresh.baseGen = baseGen
	for indexID := range byIndex {
		leaves, encErr := c.encodePrimaryExactLeavesWords(
			&byIndex[indexID], live, fresh.live,
		)
		if encErr != nil {
			return primaryExactPrepared{}, encErr
		}
		fresh.exact[indexID].leaves = append(
			fresh.exact[indexID].leaves[:0], leaves...,
		)
	}
	return primaryExactPrepared{active: true, epoch: fresh, gen: baseGen}, nil
}

// preparePrimaryExactNewBucket emits non-rebased overlay records for a newly
// allocated bucket that has zero prior rows or postings in epoch. Checking
// exactDiffCost up front and omitting rebased=true keeps subsequent folds on
// the O(dirty leaves) path instead of escalating via mayHaveRebase.
func (c *Table) preparePrimaryExactNewBucket(
	epoch *primaryExactEpoch, prepared *primaryExactPrepared,
	leafImage []byte, bucket storeio.BucketID,
	generation uint64,
	bounds storeio.CommonPrimaryLeafBounds,
) (ok, checkpoint bool, err error) {
	ws := getBucketDiffWorkspace()
	defer ws.release()
	finalLive, finalByIndex, err := c.derivePublishedContribution(
		leafImage, bucket, bounds, nil, &ws.finalWork,
	)
	if err != nil {
		return false, false, err
	}
	defer ws.finalWork.put(finalByIndex)
	var emptyLive [4]uint64
	cost := collectExactBucketDiff(ws, emptyLive, finalLive, nil, finalByIndex)
	ok, checkpoint = c.emitCollectedExactBucketDiffIfFits(
		epoch, prepared, ws, cost, emptyLive, finalLive, nil, finalByIndex,
		bucket, generation,
	)
	return ok, checkpoint, nil
}

// foldPrimaryExactEpochInRAMLocked folds c.primaryEpoch's overlay records
// through atGen into a fresh empty-overlay epoch purely in RAM, leaving
// c.primaryTailSplit, c.primaryRouter, and the durable root on disk untouched.
// The caller must hold the writer lock and must NOT hold c.snapshotGate.
// Returns folded=false without error when there is no overlay to reclaim or
// retired epochs are already at primaryEpochPoolMaxSlabRetained under pinned
// snapshots.
func (c *Table) foldPrimaryExactEpochInRAMLocked(atGen uint64) (bool, error) {
	epoch := c.primaryEpoch
	if epoch == nil || epoch.overlayEmpty() {
		return false, nil
	}
	c.recyclePrimaryExactEpochsLocked()
	if len(c.primaryEpochRetired) >= primaryEpochPoolMaxSlabRetained {
		return false, nil
	}
	prepared, err := c.prepareDirtyPrimaryExactFoldOf(epoch, atGen, atGen, nil)
	if err != nil {
		return false, err
	}
	c.snapshotGate.Lock()
	c.beginReaderFence()
	c.installPrimaryExactInRAMLocked(prepared)
	c.endReaderFence()
	c.snapshotGate.Unlock()
	c.primaryExactRAMFolds.Add(1)
	return true, nil
}

// inheritSuperseded notes the durable pages that no leaf of e names any more
// after a fold of old in RAM.
func (e *primaryExactEpoch) inheritSuperseded(old *primaryExactEpoch) {
	e.superseded = append(e.superseded[:0], old.superseded...)
	for indexID := range old.exact {
		e.superseded = append(e.superseded, old.exact[indexID].catalog...)
		// Leaves the fold carried keep their order and their pack, so the packs
		// of e are a subsequence of old's. Only a pack left out of it is a
		// candidate, and another of its members may have been carried.
		leaves := e.exact[indexID].leaves
		start, at := len(e.superseded), 0
		for i := range old.exact[indexID].leaves {
			ref := old.exact[indexID].leaves[i].ref
			if ref == (storeio.PageRef{}) {
				continue
			}
			for at < len(leaves) && leaves[at].ref == (storeio.PageRef{}) {
				at++
			}
			if at < len(leaves) && leaves[at].ref == ref {
				at++
			} else {
				e.superseded = append(e.superseded, ref)
			}
		}
		dropped := e.superseded[start:]
		if len(dropped) == 0 {
			continue
		}
		slices.SortFunc(dropped, func(a, b storeio.PageRef) int { return cmp.Compare(a.Offset, b.Offset) })
		dropped = slices.Compact(dropped)
		for i := range leaves {
			if len(dropped) == 0 {
				break
			}
			found, ok := slices.BinarySearchFunc(dropped, leaves[i].ref.Offset, func(ref storeio.PageRef, offset uint64) int {
				return cmp.Compare(ref.Offset, offset)
			})
			if ok && dropped[found] == leaves[i].ref {
				dropped = slices.Delete(dropped, found, found+1)
			}
		}
		e.superseded = e.superseded[:start+len(dropped)]
	}
}
