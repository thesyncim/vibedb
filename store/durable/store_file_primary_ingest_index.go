package durable

import (
	"bytes"
	"cmp"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// Exact-index maintenance for structural transactions too large for the
// overlay window, such as a sorted-ingest step that rewrites hundreds of
// leaves.
//
// The stager captures every affected bucket's old contribution and every
// re-encoded bucket's new one, as for a leaf split. Instead of publishing the
// old→new diff as overlay records (bounded by the window's entry and byte
// caps), the diff is collected into a single flat change slab, grouped by
// physical index via counting sort, sorted per index, and handed straight to
// the dirty fold's splice: dirty rule-1 runs are re-cut from base plus changes,
// every other term leaf is carried by reference. The result is the same leaf
// set the overlay route or a full rebuild produces, at
// O(changed terms + dirty runs) per transaction and independent of the window
// size.

// exactChange is one (index, term, tile) whose absolute posting bits change.
// Packed to 24 bytes (down from 32) with no internal padding.
type exactChange struct {
	termOff uint32
	termLen uint32
	tile    uint32
	indexID uint32
	bits    uint64
}

// exactStreamScratch is the writer-owned workspace of
// prepareStructuralExactStreamLocked, reused across transactions.
type exactStreamScratch struct {
	affected     []storeio.BucketID
	tiles        []primaryExactProbeTile
	changes      []exactChange
	grouped      []exactChange
	indexCounts  []int
	indexOffsets []int
	terms        []byte
	plans        []primaryExactFoldPlan
	slab         []primaryExactProbeTile
}

// prepareStructuralExactStreamLocked folds the captured structural
// contributions without the overlay window. ok=false means the transaction
// cannot take this route (a pending overlay, or a removed bucket whose old
// contribution was not captured) and the caller keeps the full rebuild.
func (c *Table) prepareStructuralExactStreamLocked(
	generation uint64,
) (prepared primaryExactPrepared, ok bool, err error) {
	epoch := c.primaryEpoch
	if epoch == nil || !epoch.overlayEmpty() {
		return primaryExactPrepared{}, false, nil
	}
	ws := c.structuralExactStream
	if ws == nil {
		ws = new(exactStreamScratch)
		c.structuralExactStream = ws
	}
	affected := ws.affected[:0]
	for bucket := range c.structuralExactReencoded {
		affected = append(affected, bucket)
	}
	hasRemoved := false
	for _, bucket := range c.structuralExactRemoved {
		if _, ok := c.structuralExactReencoded[bucket]; ok {
			continue
		}
		if c.structuralExactOld[bucket] == nil {
			ws.affected = affected
			return primaryExactPrepared{}, false, nil
		}
		affected = append(affected, bucket)
		hasRemoved = true
	}
	slices.Sort(affected)
	if hasRemoved {
		affected = slices.Compact(affected)
	}
	ws.affected = affected

	indexes := len(epoch.exact)
	if cap(ws.indexCounts) < indexes {
		ws.indexCounts = make([]int, indexes)
		ws.indexOffsets = make([]int, indexes)
	}
	ws.indexCounts = ws.indexCounts[:indexes]
	ws.indexOffsets = ws.indexOffsets[:indexes]
	clear(ws.indexCounts)
	ws.changes = ws.changes[:0]
	ws.tiles, ws.terms = ws.tiles[:0], ws.terms[:0]
	for _, bucket := range affected {
		var oldLive, newLive [4]uint64
		var oldByIndex, newByIndex []exactBucketIndexContribution
		if old := c.structuralExactOld[bucket]; old != nil {
			oldLive, oldByIndex = old.live, old.byIndex
		}
		if next := c.structuralExactReencoded[bucket]; next != nil {
			newLive, newByIndex = next.live, next.byIndex
		}
		base := uint32(bucket) << 2
		for q := range 4 {
			if oldLive[q] != newLive[q] {
				ws.tiles = append(ws.tiles, primaryExactProbeTile{tileID: base | uint32(q), bits: newLive[q]})
			}
		}
		for indexID := range indexes {
			var oldContrib, newContrib exactBucketIndexContribution
			if indexID < len(oldByIndex) {
				oldContrib = oldByIndex[indexID]
			}
			if indexID < len(newByIndex) {
				newContrib = newByIndex[indexID]
			}
			for id := range newContrib.masks {
				termBytes := newContrib.termBytes(uint16(id))
				newMasks := newContrib.masks[id]
				oldMasks, _ := oldContrib.lookupBytes(termBytes)
				if err := ws.addChanges(indexID, termBytes, base, oldMasks, newMasks); err != nil {
					return primaryExactPrepared{}, false, err
				}
			}
			for id := range oldContrib.masks {
				termBytes := oldContrib.termBytes(uint16(id))
				if _, ok := newContrib.lookupID(termBytes); ok {
					continue
				}
				if err := ws.addChanges(indexID, termBytes, base, oldContrib.masks[id], [4]uint64{}); err != nil {
					return primaryExactPrepared{}, false, err
				}
			}
		}
	}
	if len(ws.tiles) == 0 && ws.empty() &&
		c.state.Load().root.ExactIndexRoot != (storeio.PageRef{}) {
		// The existing root and epoch already describe the result.
		return primaryExactPrepared{}, true, nil
	}

	// Group flat changes by indexID: zero-copy when indexes == 1, O(M) counting sort otherwise.
	grouped := ws.changes
	if indexes > 1 && len(ws.changes) > 0 {
		off := 0
		for i := range indexes {
			ws.indexOffsets[i] = off
			off += ws.indexCounts[i]
		}
		if cap(ws.grouped) < len(ws.changes) {
			ws.grouped = make([]exactChange, len(ws.changes))
		}
		grouped = ws.grouped[:len(ws.changes)]
		for i := range ws.changes {
			ch := ws.changes[i]
			pos := ws.indexOffsets[ch.indexID]
			ws.indexOffsets[ch.indexID] = pos + 1
			grouped[pos] = ch
		}
	}

	fresh := c.takePrimaryExactEpochLocked(indexes)
	fresh.baseGen = generation
	slices.SortFunc(ws.tiles, func(a, b primaryExactProbeTile) int { return cmp.Compare(a.tileID, b.tileID) })
	c.installPatchedLiveTable(epoch.live, fresh, ws.tiles)
	budget := storeio.IndexTermLeafPackCutBudget(uint32(c.options.MaxPageSize))
	terms := ws.terms
	groupStart := 0
	for indexID := range indexes {
		leaves := epoch.exact[indexID].leaves
		out := fresh.exact[indexID].leaves[:0]
		count := ws.indexCounts[indexID]
		if count == 0 {
			for at := range leaves {
				leaf := leaves[at]
				leaf.view = leaf.view.WithLive(fresh.foldLookup)
				out = append(out, leaf)
			}
			fresh.exact[indexID].leaves = out
			continue
		}
		changes := grouped[groupStart : groupStart+count]
		groupStart += count
		slices.SortFunc(changes, func(a, b exactChange) int {
			if r := bytes.Compare(terms[a.termOff:a.termOff+a.termLen], terms[b.termOff:b.termOff+b.termLen]); r != 0 {
				return r
			}
			return cmp.Compare(a.tile, b.tile)
		})
		plans, slab := ws.plans[:0], ws.slab[:0]
		for i := 0; i < len(changes); {
			tOff, tLen := changes[i].termOff, changes[i].termLen
			term := terms[tOff : tOff+tLen : tOff+tLen]
			lo := len(slab)
			j := i
			for ; j < len(changes) && bytes.Equal(terms[changes[j].termOff:changes[j].termOff+changes[j].termLen], term); j++ {
				if j > i && changes[j].tile == changes[j-1].tile {
					// A tile belongs to one bucket and each bucket
					// contributes a term once.
					return primaryExactPrepared{}, false, storeio.ErrPrimaryExactIndexCorrupt
				}
				slab = append(slab, primaryExactProbeTile{tileID: changes[j].tile, bits: changes[j].bits})
			}
			plan := primaryExactFoldPlan{
				term: term, routeHash: storeio.IndexTermRouteHash(c.storeID, term),
				overlayLo: lo, overlayHi: len(slab),
			}
			if err := c.classifyFoldPlan(leaves, &plan, slab, budget); err != nil {
				return primaryExactPrepared{}, false, err
			}
			plans = append(plans, plan)
			i = j
		}
		out, err = c.foldDirtyPlans(fresh, leaves, plans, slab, budget, out)
		clear(plans)
		ws.plans, ws.slab = plans[:0], slab[:0]
		if err != nil {
			return primaryExactPrepared{}, false, err
		}
		fresh.exact[indexID].leaves = out
	}
	return primaryExactPrepared{active: true, epoch: fresh, gen: generation}, true, nil
}

func (ws *exactStreamScratch) empty() bool {
	return len(ws.changes) == 0
}

// addChanges records the quadrant tiles whose bits for term differ without
// converting term to string.
func (ws *exactStreamScratch) addChanges(indexID int, term []byte, base uint32, oldMasks, newMasks [4]uint64) error {
	var off uint32
	recorded := false
	for q := range 4 {
		if oldMasks[q] == newMasks[q] {
			continue
		}
		if !recorded {
			if uint64(len(ws.terms)) > math.MaxUint32 || uint64(len(term)) > math.MaxUint32-uint64(len(ws.terms)) {
				return storeio.ErrPrimaryExactIndexCorrupt
			}
			off = uint32(len(ws.terms))
			ws.terms = append(ws.terms, term...)
			recorded = true
		}
		ws.changes = append(ws.changes, exactChange{
			termOff: off, termLen: uint32(len(term)), tile: base | uint32(q),
			indexID: uint32(indexID), bits: newMasks[q],
		})
		ws.indexCounts[indexID]++
	}
	return nil
}
