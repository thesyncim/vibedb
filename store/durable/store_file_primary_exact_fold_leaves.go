package durable

import (
	"bytes"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	primaryExactFoldPoolMaxPostings = 65536   // ~6.5 MiB worst-case (104 B/posting)
	primaryExactFoldPoolMaxTerms    = 16384   // ~896 KiB worst-case (56 B/term)
	primaryExactFoldPoolMaxOffsets  = 16384   // ~128 KiB worst-case (8 B/offset)
	primaryExactFoldPoolMaxArena    = 4 << 20 // 4 MiB worst-case
)

type primaryExactFoldScratch struct {
	terms      []storeio.IndexTermLeafTerm
	postings   []storeio.IndexTermLeafPosting
	keyArena   []byte
	keyOffsets []int
}

// primaryExactFoldScratchSlot and primaryExactFoldScratchOverflow retain
// reusable scratch slabs across GC cycles so low GOGC (e.g. GOGC=25) does not
// wipe a sync.Pool between consecutive leaf splits and trigger multi-MB
// mallocgcLarge/madvise churn.
var (
	primaryExactFoldScratchSlot     atomic.Pointer[primaryExactFoldScratch]
	primaryExactFoldScratchOverflow [3]atomic.Pointer[primaryExactFoldScratch]
)

func getPrimaryExactFoldScratch() *primaryExactFoldScratch {
	if p := primaryExactFoldScratchSlot.Swap(nil); p != nil {
		return p
	}
	for i := range primaryExactFoldScratchOverflow {
		if p := primaryExactFoldScratchOverflow[i].Swap(nil); p != nil {
			return p
		}
	}
	return &primaryExactFoldScratch{}
}

func (sc *primaryExactFoldScratch) release() {
	if sc == nil {
		return
	}
	// Drop only individual oversized slices so GC reclaims peak buffers
	// without forcing every subsequent fold to reallocate all four slabs.
	if cap(sc.terms) > primaryExactFoldPoolMaxTerms {
		sc.terms = nil
	} else {
		if len(sc.terms) > 0 {
			clear(sc.terms)
		}
		sc.terms = sc.terms[:0]
	}
	// Every posting written by foldRebuildRange/foldPatchGiantTerm sets
	// Component=nil and Live=&primaryExactChunk0LiveSentinel (a package-level
	// sentinel), and TermPosting holds only value fields, so resetting len to 0
	// retains no heap objects and skips multi-MB memclr calls per leaf split.
	if cap(sc.postings) > primaryExactFoldPoolMaxPostings {
		sc.postings = nil
	} else {
		sc.postings = sc.postings[:0]
	}
	if cap(sc.keyArena) > primaryExactFoldPoolMaxArena {
		sc.keyArena = nil
	} else {
		sc.keyArena = sc.keyArena[:0]
	}
	if cap(sc.keyOffsets) > primaryExactFoldPoolMaxOffsets {
		sc.keyOffsets = nil
	} else {
		sc.keyOffsets = sc.keyOffsets[:0]
	}
	if sc.terms == nil && sc.postings == nil && sc.keyArena == nil && sc.keyOffsets == nil {
		return
	}
	if primaryExactFoldScratchSlot.CompareAndSwap(nil, sc) {
		return
	}
	for i := range primaryExactFoldScratchOverflow {
		if primaryExactFoldScratchOverflow[i].CompareAndSwap(nil, sc) {
			return
		}
	}
}

func growFoldCap(cur, need int) int {
	if cur*2 > need {
		return cur * 2
	}
	return need
}

// foldPatchGiantTerm re-emits one still-giant term's pieces: untouched
// stripes carry their leaves forward; touched stripes resolve base+overlay
// and re-cut through the same rule-2/rule-3 path the full cutter uses, so
// the piece set matches a from-scratch cut of the merged term byte for byte.
func primaryExactLiveContains(liveSlots []primaryLiveTableSlot, liveMask uint32, tileID uint32) bool {
	for at := primaryExactTileSlotHash(tileID) & liveMask; ; at = (at + 1) & liveMask {
		slot := &liveSlots[at]
		if !slot.occupied {
			return false
		}
		if slot.tileID == tileID {
			return true
		}
	}
}

func appendMergedPosting(
	postings []storeio.IndexTermLeafPosting,
	liveSlots []primaryLiveTableSlot,
	liveMask uint32,
	tileID uint32,
	maskBits uint64,
) ([]storeio.IndexTermLeafPosting, error) {
	if !primaryExactLiveContains(liveSlots, liveMask, tileID) {
		return nil, storeio.ErrPrimaryExactIndexCorrupt
	}
	return append(postings, primaryExactChunk0Posting(tileID, maskBits)), nil
}

func mergeBaseMatchWithOverlay(
	postings []storeio.IndexTermLeafPosting,
	liveSlots []primaryLiveTableSlot,
	liveMask uint32,
	match storeio.IndexTermLeafMatch,
	overlay []primaryExactProbeTile,
	oi int,
) ([]storeio.IndexTermLeafPosting, int, error) {
	mi := match.MaskIterator()
	for {
		tileID, mask, more := mi.Next()
		if !more {
			return postings, oi, nil
		}
		if mask.Chunk != 0 {
			return nil, 0, storeio.ErrPrimaryExactIndexCorrupt
		}
		for oi < len(overlay) && overlay[oi].tileID < tileID {
			if overlay[oi].bits != 0 {
				var err error
				if postings, err = appendMergedPosting(postings, liveSlots, liveMask, overlay[oi].tileID, overlay[oi].bits); err != nil {
					return nil, 0, err
				}
			}
			oi++
		}
		if oi < len(overlay) && overlay[oi].tileID == tileID {
			if overlay[oi].bits != 0 {
				var err error
				if postings, err = appendMergedPosting(postings, liveSlots, liveMask, overlay[oi].tileID, overlay[oi].bits); err != nil {
					return nil, 0, err
				}
			}
			oi++
			continue
		}
		var err error
		if postings, err = appendMergedPosting(postings, liveSlots, liveMask, tileID, mask.Bits); err != nil {
			return nil, 0, err
		}
	}
}

func flushOverlayPostings(
	postings []storeio.IndexTermLeafPosting,
	liveSlots []primaryLiveTableSlot,
	liveMask uint32,
	overlay []primaryExactProbeTile,
	oi int,
) ([]storeio.IndexTermLeafPosting, error) {
	for ; oi < len(overlay); oi++ {
		if overlay[oi].bits != 0 {
			var err error
			if postings, err = appendMergedPosting(postings, liveSlots, liveMask, overlay[oi].tileID, overlay[oi].bits); err != nil {
				return nil, err
			}
		}
	}
	return postings, nil
}

func (c *Table) foldPatchGiantTerm(
	fresh *primaryExactEpoch,
	leaves []primaryExactLeaf,
	plan *primaryExactFoldPlan,
	overlaySlab []primaryExactProbeTile,
	budget int,
	out []primaryExactLeaf,
) ([]primaryExactLeaf, error) {
	sc := getPrimaryExactFoldScratch()
	defer sc.release()
	overlay := overlaySlab[plan.overlayLo:plan.overlayHi]
	pieceAt := plan.pieceLo
	oi := 0
	for pieceAt < plan.pieceLo || oi < len(overlay) || pieceAt < plan.pieceHi {
		// Select the next stripe present on either side.
		var stripe uint32
		haveBase := pieceAt < plan.pieceHi
		haveOverlay := oi < len(overlay)
		if !haveBase && !haveOverlay {
			break
		}
		baseStripe := uint32(0)
		if haveBase {
			baseStripe = storeio.IndexTermLeafStripe(leaves[pieceAt].firstTile)
		}
		overlayStripe := uint32(0)
		if haveOverlay {
			overlayStripe = storeio.IndexTermLeafStripe(overlay[oi].tileID)
		}
		switch {
		case haveBase && (!haveOverlay || baseStripe < overlayStripe):
			stripe = baseStripe
		case haveOverlay && (!haveBase || overlayStripe < baseStripe):
			stripe = overlayStripe
		default:
			stripe = baseStripe
		}
		basePieceEnd := pieceAt
		for basePieceEnd < plan.pieceHi &&
			storeio.IndexTermLeafStripe(leaves[basePieceEnd].firstTile) == stripe {
			basePieceEnd++
		}
		overlayEnd := oi
		for overlayEnd < len(overlay) &&
			storeio.IndexTermLeafStripe(overlay[overlayEnd].tileID) == stripe {
			overlayEnd++
		}
		if overlayEnd == oi {
			// Untouched stripe: carry its pieces byte-for-byte.
			for ; pieceAt < basePieceEnd; pieceAt++ {
				carried := leaves[pieceAt]
				carried.view = carried.view.WithLive(fresh.foldLookup)
				out = append(out, carried)
			}
			continue
		}
		// Touched stripe: merge base masks with the overlay's absolute tiles
		// and re-cut the stripe.
		postings := sc.postings[:0]
		stripeOverlay := overlay[oi:overlayEnd]
		soi := 0
		if fresh.live == nil || len(fresh.live.slots) == 0 {
			return nil, storeio.ErrPrimaryExactIndexCorrupt
		}
		liveSlots := fresh.live.slots
		liveMask := uint32(len(liveSlots) - 1)
		for base := pieceAt; base < basePieceEnd; base++ {
			match, found := leaves[base].view.LookupRecord(
				storeio.IndexTermKeyRecord{
					RouteHash: plan.routeHash, Canonical: plan.term,
				},
			)
			if !found {
				return nil, storeio.ErrPrimaryExactIndexCorrupt
			}
			var mErr error
			if postings, soi, mErr = mergeBaseMatchWithOverlay(postings, liveSlots, liveMask, match, stripeOverlay, soi); mErr != nil {
				return nil, mErr
			}
		}
		var fErr error
		if postings, fErr = flushOverlayPostings(postings, liveSlots, liveMask, stripeOverlay, soi); fErr != nil {
			return nil, fErr
		}
		pieceAt = basePieceEnd
		oi = overlayEnd
		sc.postings = postings
		if len(postings) == 0 {
			continue // stripe emptied; its pieces drop
		}
		record, ok := storeio.OpenIndexTermKeyRecord(c.storeID, plan.term)
		if !ok {
			return nil, storeio.ErrPrimaryExactIndexCorrupt
		}
		term := storeio.IndexTermLeafTerm{Key: record, Postings: postings}
		var cutErr error
		out, cutErr = c.foldEmitCutLeaves(
			fresh, []storeio.IndexTermLeafTerm{term}, budget, out, true,
		)
		if cutErr != nil {
			return nil, cutErr
		}
	}
	return out, nil
}

// foldRebuildRange re-cuts one dirty run: the base terms of leaves
// [runStart, runEnd) merged with every touched term in the run's key range,
// streamed through the shared cutter and encoded fresh.
func (c *Table) foldRebuildRange(
	fresh *primaryExactEpoch,
	leaves []primaryExactLeaf,
	runStart, runEnd int,
	plans []primaryExactFoldPlan,
	overlaySlab []primaryExactProbeTile,
	budget int,
	out []primaryExactLeaf,
) ([]primaryExactLeaf, error) {
	// The run's touched terms: plans whose term falls inside
	// [firstKey(runStart), firstKey(runEnd)) — with open bounds at the
	// index's edges. Plans are entry-sorted, so this is one range scan.
	var lowKey, highKey []byte
	if runStart < len(leaves) && runStart > 0 {
		lowKey = leaves[runStart].firstKey
	}
	if runEnd < len(leaves) {
		highKey = leaves[runEnd].firstKey
	}
	planLo := 0
	for planLo < len(plans) && lowKey != nil &&
		bytes.Compare(plans[planLo].term, lowKey) < 0 {
		planLo++
	}
	planHi := planLo
	for planHi < len(plans) && (highKey == nil ||
		bytes.Compare(plans[planHi].term, highKey) < 0) {
		planHi++
	}
	runPlans := plans[planLo:planHi]

	// Scratch ceilings so the posting slab never reallocates mid-run (terms
	// hold sub-slices of it). The key arena MAY grow — prefix-compressed
	// keys can decompress past any cheap bound — so arena-sourced term keys
	// are rebound after the merge.
	maxPostings, maxTerms, maxKeyBytes := 0, 0, 0
	for at := runStart; at < runEnd; at++ {
		maxPostings += leaves[at].view.PostingLen()
		maxTerms += leaves[at].view.Len()
		maxKeyBytes += leaves[at].view.EncodedBytes()
	}
	for at := range runPlans {
		// Replaced and deleted tiles are already counted in the base.
		maxPostings += runPlans[at].newPostings
		maxTerms++
	}
	sc := getPrimaryExactFoldScratch()
	defer sc.release()
	if cap(sc.postings) < maxPostings {
		sc.postings = make([]storeio.IndexTermLeafPosting, 0, growFoldCap(cap(sc.postings), maxPostings))
	}
	if cap(sc.terms) < maxTerms {
		sc.terms = make([]storeio.IndexTermLeafTerm, 0, growFoldCap(cap(sc.terms), maxTerms))
	}
	if cap(sc.keyArena) < maxKeyBytes {
		sc.keyArena = make([]byte, 0, growFoldCap(cap(sc.keyArena), maxKeyBytes))
	}
	if cap(sc.keyOffsets) < maxTerms {
		sc.keyOffsets = make([]int, 0, growFoldCap(cap(sc.keyOffsets), maxTerms))
	}
	terms := sc.terms[:0]
	postings := sc.postings[:0]
	keyArena := sc.keyArena[:0]
	keyOffsets := sc.keyOffsets[:0]

	if fresh.live == nil || len(fresh.live.slots) == 0 {
		return nil, storeio.ErrPrimaryExactIndexCorrupt
	}
	liveSlots := fresh.live.slots
	liveMask := uint32(len(liveSlots) - 1)

	// Base stream across the run's leaves; pieces of one term appear as
	// consecutive equal keys and merge into one posting run.
	baseLeaf := runStart
	var baseIt storeio.IndexTermLeafIterator
	var baseKey []byte
	var baseMatch storeio.IndexTermLeafMatch
	baseOK := false
	advance := func() {
		for {
			if baseOK {
				return
			}
			if baseLeaf >= runEnd {
				return
			}
			baseIt = leaves[baseLeaf].view.Ordered()
			baseLeaf++
			baseKey, baseMatch, baseOK = baseIt.Next()
			if baseOK {
				return
			}
		}
	}
	nextBase := func() {
		baseKey, baseMatch, baseOK = baseIt.Next()
		if !baseOK {
			advance()
		}
	}
	advance()
	pi := 0
	for baseOK || pi < len(runPlans) {
		cmp := 0
		switch {
		case !baseOK:
			cmp = 1
		case pi >= len(runPlans):
			cmp = -1
		default:
			cmp = bytes.Compare(baseKey, runPlans[pi].term)
		}
		var termBytes []byte
		var plan *primaryExactFoldPlan
		keyOffset := -1
		useBase := cmp <= 0
		if useBase {
			// The iterator's key scratch is overwritten by its next advance;
			// the arena copy survives (rebound below if the arena
			// reallocated) until the builder copies it out.
			keyOffset = len(keyArena)
			keyArena = append(keyArena, baseKey...)
			termBytes = keyArena[keyOffset:]
		} else {
			termBytes = runPlans[pi].term
		}
		if cmp >= 0 {
			plan = &runPlans[pi]
			if !useBase {
				termBytes = plan.term
			}
			pi++
		}
		var overlay []primaryExactProbeTile
		if plan != nil {
			overlay = overlaySlab[plan.overlayLo:plan.overlayHi]
		}
		postingStart := len(postings)
		oi := 0
		for useBase {
			var mErr error
			if postings, oi, mErr = mergeBaseMatchWithOverlay(postings, liveSlots, liveMask, baseMatch, overlay, oi); mErr != nil {
				return nil, mErr
			}
			nextBase()
			if !baseOK || !bytes.Equal(baseKey, termBytes) {
				break
			}
		}
		var fErr error
		if postings, fErr = flushOverlayPostings(postings, liveSlots, liveMask, overlay, oi); fErr != nil {
			return nil, fErr
		}
		if len(postings) != postingStart {
			var record storeio.IndexTermKeyRecord
			if useBase {
				record = storeio.AdmittedIndexTermKeyRecord(c.storeID, termBytes)
			} else {
				var ok bool
				if record, ok = storeio.OpenIndexTermKeyRecord(c.storeID, termBytes); !ok {
					return nil, storeio.ErrPrimaryExactIndexCorrupt
				}
			}
			terms = append(terms, storeio.IndexTermLeafTerm{
				Key:      record,
				Postings: postings[postingStart:len(postings):len(postings)],
			})
			keyOffsets = append(keyOffsets, keyOffset)
		}
	}
	// Rebind arena-sourced keys: the arena may have reallocated while
	// growing, and the route hash is a pure function of the bytes, so only
	// the slice pointers need refreshing.
	for i := range terms {
		if keyOffsets[i] < 0 {
			continue
		}
		length := len(terms[i].Key.Canonical)
		terms[i].Key.Canonical = keyArena[keyOffsets[i] : keyOffsets[i]+length]
	}
	sc.terms = terms
	sc.postings = postings
	sc.keyArena = keyArena
	sc.keyOffsets = keyOffsets
	if len(terms) == 0 {
		return out, nil
	}
	// A byte-capped run may span many leaves. Retain the durable
	// identity of unchanged subdivisions, including after a cut shifts.
	// Keep the new view because it is bound to the new live-slot table.
	first := len(out)
	out, err := c.foldEmitCutLeaves(fresh, terms, budget, out, false)
	if err != nil {
		return nil, err
	}
	old := runStart
	for i := first; i < len(out) && old < runEnd; i++ {
		next := &out[i]
		for old < runEnd && (bytes.Compare(leaves[old].firstKey, next.firstKey) < 0 ||
			bytes.Equal(leaves[old].firstKey, next.firstKey) && leaves[old].firstTile < next.firstTile) {
			old++
		}
		if old < runEnd && leaves[old].piece == next.piece && bytes.Equal(leaves[old].encoded, next.encoded) {
			next.ref, next.member = leaves[old].ref, leaves[old].member
			old++
		}
	}
	return out, nil
}

// admitBuiltIndexLeaves makes folds check every index leaf they encode as if it
// came from disk. Tests set it; it takes half of an index fold's time.
var admitBuiltIndexLeaves = false

// foldEmitCutLeaves runs the shared cutter over a merged term sequence and
// encodes each emitted leaf into a fresh resident leaf (GC-owned bytes,
// admitted view, zero ref — the staging layer writes it durable).
// stripeOnly restricts the cutter to the giant-term stripe path so a patched
// stripe's pieces carry the piece flag exactly as a full cut would.
func (c *Table) foldEmitCutLeaves(
	fresh *primaryExactEpoch,
	terms []storeio.IndexTermLeafTerm,
	budget int,
	out []primaryExactLeaf,
	stripeOnly bool,
) ([]primaryExactLeaf, error) {
	// Online index building runs outside the writer lock. Only the
	// foreground fold, whose live table is epoch-owned, can borrow
	// the table's encoder.
	writer := fresh.live == &fresh.liveStorage
	admit, lookup := fresh.foldAdmit, fresh.foldLookup
	if !writer {
		admit = fresh.live.admitLookup(new([storeio.TermPostingTileChunks]uint64))
		lookup = fresh.live.lookup
	}
	emit := func(leafTerms []storeio.IndexTermLeafTerm, piece bool) error {
		var encoded []byte
		var err error
		if writer {
			encoded, err = c.foldLeafBuilder.AppendReusing(&fresh.spareLeaves, c.storeID, leafTerms)
		} else {
			encoded, err = storeio.AppendIndexTermLeaf(nil, c.storeID, leafTerms)
		}
		if err != nil {
			return err
		}
		if admitBuiltIndexLeaves {
			if _, err := storeio.OpenIndexTermLeaf(encoded, c.storeID, admit); err != nil {
				return err
			}
		}
		view, err := storeio.OpenBuiltIndexTermLeaf(encoded, c.storeID, lookup)
		if err != nil {
			return err
		}
		leaf, err := c.newPrimaryExactResidentLeaf(encoded, view, piece)
		leaf.writerOwned = writer
		if err != nil {
			return err
		}
		out = append(out, leaf)
		return nil
	}
	if stripeOnly {
		if err := storeio.CutGiantIndexTerm(&terms[0], budget, emit); err != nil {
			return nil, err
		}
		return out, nil
	}
	if err := storeio.CutIndexTermLeaves(terms, budget, emit); err != nil {
		return nil, err
	}
	return out, nil
}
