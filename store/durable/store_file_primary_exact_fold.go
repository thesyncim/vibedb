package durable

import (
	"bytes"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// primaryExactFoldPlan is one touched (index, term)'s dirty classification
// inside a dirty fold: its resolved overlay tiles (a range in the fold's
// tile slab), where the term lives in the base leaf set, and whether its
// giant status lets the fold patch stripes instead of re-cutting a run.
type primaryExactFoldPlan struct {
	entryIdx    uint32
	term        []byte
	routeHash   uint64
	overlayLo   int
	overlayHi   int
	homeLeaf    int // last leaf ≤ (term, 0); -1 before every leaf
	pieceLo     int // first leaf whose firstKey == term, -1 when none
	pieceHi     int
	newPostings int // overlay postings without a matching base tile
	giantBefore bool
	giantNow    bool
	presentNow  bool
	stripePatch bool // giantBefore && giantNow: touch only stripes
}

// prepareDirtyPrimaryExactFold is the checkpoint fold on its hot path:
// it resolves base+overlay through the read rule at atGen and re-encodes
// ONLY the leaves whose content the window's records can have changed —
// dirty rule-1 runs, or single touched stripes of a term that is giant on
// both sides of the window — carrying every other leaf forward by reference
// (bytes, admitted view with the live lookup rebound, durable page ref).
// Cut-boundary locality makes the splice byte-exact:
// cutting the whole final content and cutting only the dirty runs/stripes
// produce the same leaf set, and the rebuild-identity tests enforce it
// against the bulk-build oracle. pending exposes the canonical mutation
// lane's prepared-but-unlinked records; a rebase anywhere in the window
// escalates to the full fold (a rebase voids base postings of terms that
// received no record, which per-term dirty tracking cannot see).
func (c *Table) prepareDirtyPrimaryExactFold(
	atGen, baseGen uint64, pending *primaryExactPrepared,
) (primaryExactPrepared, error) {
	return c.prepareDirtyPrimaryExactFoldOf(c.primaryEpoch, atGen, baseGen, pending)
}

// prepareDirtyPrimaryExactFoldOf is prepareDirtyPrimaryExactFold over an
// explicit source epoch.
func (c *Table) prepareDirtyPrimaryExactFoldOf(
	epoch *primaryExactEpoch, atGen, baseGen uint64, pending *primaryExactPrepared,
) (primaryExactPrepared, error) {
	if epoch.mayHaveRebase.Load() {
		for i := range epoch.tileEntryN {
			if epoch.rebaseFrom(pendingTileHead(epoch, pending, uint32(i+1)), atGen) != 0 {
				return c.prepareFoldedPrimaryExactOf(epoch, atGen, baseGen, nil, nil, nil, pending)
			}
		}
	}
	fresh := c.takePrimaryExactEpochLocked(len(epoch.exact))
	fresh.baseGen = baseGen
	if err := c.foldLiveTable(epoch, fresh, atGen, pending); err != nil {
		return primaryExactPrepared{}, err
	}
	budget := storeio.IndexTermLeafPackCutBudget(uint32(c.options.MaxPageSize))

	for indexID := range epoch.exact {
		resident := &epoch.exact[indexID]
		entries := c.foldEntryScratch[:0]
		for id := epoch.firstTerm(uint32(indexID), nil); id != primaryExactNilIdx; id = epoch.nextTerm(id) {
			if epoch.termTouched(id, atGen, pending) {
				entries = append(entries, id)
			}
		}
		c.foldEntryScratch = entries
		out := fresh.exact[indexID].leaves[:0]
		if len(entries) == 0 {
			// Quiet index: carry every leaf, rebinding the admitted views to
			// this epoch's live table (containment holds — no record means no
			// posting of these leaves changed liveness, see WithLive).
			for at := range resident.leaves {
				leaf := resident.leaves[at]
				leaf.view = leaf.view.WithLive(fresh.foldLookup)
				out = append(out, leaf)
			}
			fresh.exact[indexID].leaves = out
			continue
		}
		var err error
		out, err = c.foldDirtyIndex(
			epoch, fresh, resident, entries, atGen, pending, budget, out,
		)
		if err != nil {
			return primaryExactPrepared{}, err
		}
		fresh.exact[indexID].leaves = out
	}
	return primaryExactPrepared{active: true, epoch: fresh, gen: baseGen}, nil
}

// foldLiveTable produces the fresh epoch's flat live table: the previous
// table's slots copied verbatim into epoch-owned storage, patched with the
// newest tile record ≤ atGen per touched tile. Growth pressure falls back to a
// full re-insert into a larger table. Zero per-tile heap allocations and zero
// GC pointers.
func (c *Table) foldLiveTable(
	epoch, fresh *primaryExactEpoch, atGen uint64,
	pending *primaryExactPrepared,
) error {
	changed := c.foldChangedTiles[:0]
	for i := 0; i < epoch.tileEntryN; i++ {
		entryIdx := uint32(i + 1)
		entry := epoch.tileEntries.at(entryIdx)
		for recIdx := pendingTileHead(epoch, pending, entryIdx); recIdx != primaryExactNilIdx; {
			record := epoch.tileRecords.at(recIdx)
			recIdx = record.next
			if record.gen <= atGen {
				changed = append(changed, primaryExactProbeTile{
					tileID: entry.tileID, bits: record.live,
				})
				break
			}
		}
	}
	c.foldChangedTiles = changed
	c.installPatchedLiveTable(epoch.live, fresh, changed)
	return nil
}

// installPatchedLiveTable gives fresh an epoch-owned copy of old (nil is
// empty) with changed patched in: one memcpy plus O(changed) when the table
// does not need to grow.
func (c *Table) installPatchedLiveTable(
	old *primaryLiveTable, fresh *primaryExactEpoch,
	changed []primaryExactProbeTile,
) {
	oldSlots := 0
	oldCount := 0
	if old != nil {
		oldSlots = len(old.slots)
		oldCount = old.count
	}
	need := oldSlots
	if need == 0 {
		need = 8
	}
	// Overwrites and absent tombstones need no slots. Check only when
	// the conservative upper bound would force allocation and rehashing.
	if oldCount+len(changed) > need/2 {
		count := oldCount
		for _, tile := range changed {
			if tile.bits == 0 {
				continue
			}
			if _, present := old.lookupWord(tile.tileID); !present {
				count++
			}
		}
		need = max(need, primaryLiveSlots(count))
	}
	if cap(fresh.liveStorage.slots) < need {
		fresh.liveStorage.slots = make([]primaryLiveTableSlot, need)
	} else {
		fresh.liveStorage.slots = fresh.liveStorage.slots[:need]
	}
	fresh.liveStorage.count = 0
	fresh.live = &fresh.liveStorage
	if fresh.foldLookup == nil {
		fresh.foldLookup = fresh.liveStorage.lookup
		fresh.foldAdmit = fresh.liveStorage.admitLookup(new([storeio.TermPostingTileChunks]uint64))
	}
	if need == oldSlots {
		copy(fresh.liveStorage.slots, old.slots)
		fresh.liveStorage.count = oldCount
	} else {
		clear(fresh.liveStorage.slots)
		if old != nil {
			for at := range old.slots {
				slot := &old.slots[at]
				if !slot.occupied {
					continue
				}
				fresh.liveStorage.insert(slot.tileID, slot.word)
			}
		}
	}
	for i := range changed {
		fresh.liveStorage.patch(changed[i].tileID, changed[i].bits)
	}
}

// foldDirtyIndex splices one physical index: dirty rule-1 runs are re-cut
// from merged base+overlay content, still-giant terms with touched stripes
// are patched stripe by stripe, and everything else carries forward.
func (c *Table) foldDirtyIndex(
	epoch, fresh *primaryExactEpoch,
	resident *primaryExactResident,
	entries []uint32,
	atGen uint64,
	pending *primaryExactPrepared,
	budget int,
	out []primaryExactLeaf,
) ([]primaryExactLeaf, error) {
	leaves := resident.leaves

	// Resolve every touched term's overlay tiles into one shared slab
	// (sorted ascending, newest record ≤ atGen wins; no rebase exists in a
	// dirty window) and classify the term against the base.
	// A record may overwrite an older version of the same tile. Bound
	// initial growth by both the observed window and a modest tile count,
	// leaving the append path free to grow for larger sparse workloads.
	hint := min(epoch.termRecordN, 1024, len(entries)*fresh.live.count)
	overlaySlab := slices.Grow(c.foldTileScratch[:0], hint)
	plans := slices.Grow(c.foldPlanScratch[:0], len(entries))
	for _, entryIdx := range entries {
		entry := epoch.termEntries.at(entryIdx)
		term := epoch.termBytesFor(entry)
		lo := len(overlaySlab)
		for id := entry.newest.Load(); id != primaryExactNilIdx; {
			posting := epoch.postings.at(id)
			if record := epoch.recordAt(pendingPostingHead(epoch, pending, id), atGen); record != nil {
				overlaySlab = append(overlaySlab, primaryExactProbeTile{
					tileID: posting.tileID, bits: record.bits,
				})
			}
			id = posting.next
		}
		sortProbeTiles(overlaySlab[lo:])
		plan := primaryExactFoldPlan{
			entryIdx: entryIdx, term: term,
			routeHash: storeio.IndexTermRouteHash(c.storeID, term),
			overlayLo: lo, overlayHi: len(overlaySlab),
		}
		if err := c.classifyFoldPlan(leaves, &plan, overlaySlab, budget); err != nil {
			return nil, err
		}
		plans = append(plans, plan)
	}
	c.foldTileScratch = overlaySlab
	c.foldPlanScratch = plans
	defer clear(plans)
	return c.foldDirtyPlans(fresh, leaves, plans, overlaySlab, budget, out)
}

// foldDirtyPlans splices one physical index from its classified touched
// terms: plans in ascending term order, each naming its absolute overlay
// tiles in overlaySlab (ascending tile order; zero bits remove the posting).
func (c *Table) foldDirtyPlans(
	fresh *primaryExactEpoch,
	leaves []primaryExactLeaf,
	plans []primaryExactFoldPlan,
	overlaySlab []primaryExactProbeTile,
	budget int,
	out []primaryExactLeaf,
) ([]primaryExactLeaf, error) {
	if len(leaves) == 0 {
		// Empty base: the whole index is one dirty run built from overlay
		// content alone.
		return c.foldRebuildRange(
			fresh, leaves, 0, 0, plans, overlaySlab, budget, out,
		)
	}

	// Run decomposition: runs[i] is the leaf position starting run i.
	runs := c.foldRunScratch[:0]
	for at := range leaves {
		if primaryExactRunHead(leaves, at) {
			runs = append(runs, at)
		}
	}
	c.foldRunScratch = runs
	runOfLeaf := func(leafAt int) int {
		lo, hi := 0, len(runs)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if runs[mid] <= leafAt {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		return lo - 1
	}

	// Mark dirty runs. A stripe-patchable term dirties nothing here; every
	// other touched term dirties the run containing its position, and a
	// deleted rule-1 cut term additionally dirties the previous run (its
	// wall falls, so the two runs' contents re-cut as one).
	dirty := slices.Grow(c.foldDirtyRunScratch[:0], len(runs))[:len(runs)]
	clear(dirty)
	c.foldDirtyRunScratch = dirty
	for at := range plans {
		plan := &plans[at]
		if plan.stripePatch {
			continue
		}
		home := plan.homeLeaf
		if plan.pieceLo >= 0 {
			home = plan.pieceLo
		}
		if home < 0 {
			home = 0
		}
		run := runOfLeaf(home)
		dirty[run] = true
		if storeio.IndexTermLeafRunCut(plan.routeHash) && !plan.presentNow &&
			run > 0 {
			dirty[run-1] = true
		}
	}

	// Splice: walk runs in order; carry clean runs (patching still-giant
	// touched stripes in place), re-cut dirty ones. Consecutive dirty runs
	// re-cut as one range: the wall between them may have fallen, and the
	// cutter must then continue the left run's last leaf into the right
	// run's terms exactly as a cut of the whole content would.
	for runAt := 0; runAt < len(runs); runAt++ {
		runStart := runs[runAt]
		if dirty[runAt] {
			for runAt+1 < len(runs) && dirty[runAt+1] {
				runAt++
			}
		}
		runEnd := len(leaves)
		if runAt+1 < len(runs) {
			runEnd = runs[runAt+1]
		}
		if !dirty[runAt] {
			var err error
			out, err = c.foldCarryRun(
				fresh, leaves, runStart, runEnd, plans, overlaySlab,
				budget, out,
			)
			if err != nil {
				return nil, err
			}
			continue
		}
		var err error
		out, err = c.foldRebuildRange(
			fresh, leaves, runStart, runEnd, plans, overlaySlab,
			budget, out,
		)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// classifyFoldPlan locates plan's term in the fold base and derives its
// merged posting count and giant status. plan.term, routeHash and the overlay
// range must be set.
func (c *Table) classifyFoldPlan(
	leaves []primaryExactLeaf, plan *primaryExactFoldPlan,
	overlaySlab []primaryExactProbeTile, budget int,
) error {
	plan.homeLeaf, plan.pieceLo, plan.pieceHi = -1, -1, -1
	term := plan.term
	if len(leaves) != 0 {
		plan.homeLeaf = primaryExactLeafAt(leaves, term, 0)
		scan := plan.homeLeaf
		if scan < 0 {
			scan = 0
		}
		for at := scan; at < len(leaves) && at <= scan+1; at++ {
			if bytes.Equal(leaves[at].firstKey, term) {
				plan.pieceLo = at
				break
			}
		}
		if plan.pieceLo >= 0 {
			plan.pieceHi = plan.pieceLo
			for plan.pieceHi < len(leaves) &&
				bytes.Equal(leaves[plan.pieceHi].firstKey, term) {
				plan.pieceHi++
			}
			plan.giantBefore = leaves[plan.pieceLo].piece
		}
	}
	baseCount, err := c.foldBaseTermPostingCount(leaves, plan)
	if err != nil {
		return err
	}
	mergedCount := baseCount
	probe := &c.foldProbe
	probe.leaf = -1
	for at := plan.overlayLo; at < plan.overlayHi; at++ {
		baseBits, bitsErr := probe.bits(
			leaves, plan, overlaySlab[at].tileID,
		)
		if bitsErr != nil {
			return bitsErr
		}
		if baseBits != 0 && overlaySlab[at].bits == 0 {
			mergedCount--
		} else if baseBits == 0 && overlaySlab[at].bits != 0 {
			mergedCount++
			plan.newPostings++
		}
	}
	plan.presentNow = mergedCount > 0
	plan.giantNow = storeio.IndexTermLeafGiant(
		storeio.IndexTermLeafEstimateChunk0TermBytes(
			len(term), mergedCount,
		), budget,
	)
	plan.stripePatch = plan.giantBefore && plan.giantNow
	return nil
}

// foldBaseTermPostingCount counts the term's base tile-postings: the sum of
// its stripe pieces' posting counts (piece leaves are single-term, so their
// posting count is the term's), or its packed match length in the one leaf
// that can hold it.
func (c *Table) foldBaseTermPostingCount(
	leaves []primaryExactLeaf, plan *primaryExactFoldPlan,
) (int, error) {
	if plan.giantBefore {
		count := 0
		for at := plan.pieceLo; at < plan.pieceHi; at++ {
			count += leaves[at].view.PostingLen()
		}
		return count, nil
	}
	at := plan.pieceLo
	if at < 0 {
		at = plan.homeLeaf
	}
	if at < 0 {
		return 0, nil
	}
	match, found := leaves[at].view.LookupRecord(
		storeio.IndexTermKeyRecord{
			RouteHash: plan.routeHash, Canonical: plan.term,
		},
	)
	if !found {
		return 0, nil
	}
	return match.Len(), nil
}

// foldBaseProbe reads one term's base posting bits for ascending tiles, so a
// fold passes over each touched leaf once however many of its tiles changed.
type foldBaseProbe struct {
	it     storeio.IndexTermLeafAggregateIterator
	leaf   int // leaf that it reads, -1 before the first
	tile   uint32
	mask   storeio.TermPostingMask
	loaded bool // tile and mask hold an unconsumed posting
}

func (p *foldBaseProbe) bits(
	leaves []primaryExactLeaf, plan *primaryExactFoldPlan, tileID uint32,
) (uint64, error) {
	at := -1
	if plan.giantBefore {
		at = primaryExactLeafAt(
			leaves[plan.pieceLo:plan.pieceHi], plan.term, tileID,
		)
		if at >= 0 {
			at += plan.pieceLo
		}
	} else if plan.pieceLo >= 0 {
		at = plan.pieceLo
	} else if plan.homeLeaf >= 0 {
		at = plan.homeLeaf
	}
	if at < 0 {
		return 0, nil
	}
	if at != p.leaf {
		match, found := leaves[at].view.LookupRecord(storeio.IndexTermKeyRecord{
			RouteHash: plan.routeHash, Canonical: plan.term,
		})
		if !found {
			return 0, nil
		}
		p.leaf = at
		p.it = match.MaskIterator()
		p.tile, p.mask, p.loaded = p.it.Seek(tileID)
	} else if p.loaded && p.tile < tileID {
		p.tile, p.mask, p.loaded = p.it.Seek(tileID)
	}
	if !p.loaded || p.tile != tileID {
		return 0, nil
	}
	if p.mask.Chunk != 0 {
		return 0, storeio.ErrPrimaryExactIndexCorrupt
	}
	return p.mask.Bits, nil
}

// foldCarryRun copies one clean run's leaves into the fresh epoch, patching
// the stripe pieces of still-giant touched terms in place. Untouched leaves
// keep their encoded bytes and durable refs; only rebuilt stripe pieces are
// fresh.
func (c *Table) foldCarryRun(
	fresh *primaryExactEpoch,
	leaves []primaryExactLeaf,
	runStart, runEnd int,
	plans []primaryExactFoldPlan,
	overlaySlab []primaryExactProbeTile,
	budget int,
	out []primaryExactLeaf,
) ([]primaryExactLeaf, error) {
	at := runStart
	for at < runEnd {
		leaf := &leaves[at]
		plan := foldStripePlanFor(plans, leaf, at)
		if plan == nil {
			carried := *leaf
			carried.view = carried.view.WithLive(fresh.foldLookup)
			out = append(out, carried)
			at++
			continue
		}
		var err error
		out, err = c.foldPatchGiantTerm(
			fresh, leaves, plan, overlaySlab, budget, out,
		)
		if err != nil {
			return nil, err
		}
		at = plan.pieceHi
	}
	return out, nil
}

// foldStripePlanFor returns the stripe-patch plan owning leaf at, if any.
func foldStripePlanFor(
	plans []primaryExactFoldPlan, leaf *primaryExactLeaf, at int,
) *primaryExactFoldPlan {
	if !leaf.piece {
		return nil
	}
	for i := range plans {
		if plans[i].stripePatch && at >= plans[i].pieceLo &&
			at < plans[i].pieceHi {
			return &plans[i]
		}
	}
	return nil
}
