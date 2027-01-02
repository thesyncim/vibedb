package durable

import (
	"bytes"
	"math/bits"

	vibejson "github.com/thesyncim/vibejson"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store"
)

// appendPrimaryExactMasks is the exact-match read path for an ordered-primary
// index: it canonicalizes the needle term and resolves it through the pinned
// index epoch's read rule at the snapshot's generation G — the newest overlay
// term record ≤ G per tile,
// else the fold base unless a rebase ≤ G voided it — and appends one
// (tile, mask) per live posting in ascending tile order. The base is spanned
// across bounded leaves: the probe binary-searches the resident leaf router once, opens the
// admitted view it lands on, and streams; while the following leaves continue
// the same term (stripe pieces of a giant term) it advances and repeats —
// sequential leaf views, no per-leaf search, zero allocations. Every posting
// bit is rechecked against the resolved liveness so a stale or grafted
// posting fails closed. Post-fold (both overlay counters zero) this is the
// pre-overlay probe plus one router binary search.
func (s *Snapshot) appendPrimaryExactMasks(
	dst []store.Mask, workspace *IndexWorkspace,
	name string, values []vibejson.Index,
) ([]store.Mask, error) {
	// LastProbeStats describes this call even when validation fails before any
	// posting work. Clear it before every early return so a caller never
	// mistakes the preceding successful probe's counters for the failed one.
	if workspace != nil {
		workspace.lastProbe = IndexProbeStats{}
	}
	indexID, ok := lookupIndexNameID(s.indexNameIDs, name)
	if !ok {
		return dst, store.ErrIndexNotFound
	}
	exact := s.indexes[indexID]
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	// The needle canonicalization scratch comes from the workspace: a stack
	// array of IndexTermMaxKeyBytes would be re-zeroed on every probe (a
	// measured ~2% of the mid-window gate), and the workspace already exists
	// to retain exactly this kind of high-water storage.
	needle := []byte(nil)
	if workspace != nil {
		needle = workspace.needle[:0]
	}
	key, err := appendPrimaryExactNeedleTerm(
		needle, components[:], exact, values,
	)
	if workspace != nil && cap(key) > cap(workspace.needle) {
		workspace.needle = key
	}
	if err != nil {
		return dst, err
	}
	return s.appendPrimaryExactMasksKey(dst, workspace, indexID, key)
}

func nextPrimaryExactTermMatch(
	leaves []primaryExactLeaf,
	leafAt int,
	key []byte,
	keyRecord storeio.IndexTermKeyRecord,
	at int,
) (nextAt int, match storeio.IndexTermLeafMatch, found bool) {
	for ; at < len(leaves); at++ {
		leaf := &leaves[at]
		if at != leafAt && !bytes.Equal(leaf.firstKey, key) {
			return len(leaves), storeio.IndexTermLeafMatch{}, false
		}
		m, ok := leaf.view.LookupRecord(keyRecord)
		if !ok {
			if at == leafAt && at+1 < len(leaves) &&
				bytes.Equal(leaves[at+1].firstKey, key) {
				continue // the term begins at the next leaf
			}
			return len(leaves), storeio.IndexTermLeafMatch{}, false
		}
		return at + 1, m, true
	}
	return len(leaves), storeio.IndexTermLeafMatch{}, false
}

func routePrimaryExactLeaf(leaves []primaryExactLeaf, key []byte) int {
	if len(leaves) == 0 {
		return 0
	}
	leafAt := primaryExactLeafAt(leaves, key, 0)
	if leafAt < 0 && !bytes.Equal(leaves[0].firstKey, key) {
		return len(leaves) // sorts before every leaf: absent
	}
	if leafAt < 0 {
		return 0
	}
	return leafAt
}

// appendPrimaryExactMasksKey is the canonical-term core shared by equality
// and ordered range probes. key is already a validated single- or compound-
// index term owned by the caller for this call.
func (s *Snapshot) appendPrimaryExactMasksKey(
	dst []store.Mask,
	workspace *IndexWorkspace,
	indexID uint32,
	key []byte,
) ([]store.Mask, error) {
	epoch := s.epoch
	if epoch == nil {
		return dst, nil
	}
	if !epoch.hydrated.Load() {
		if err := epoch.ensureHydrated(s.collection); err != nil {
			return dst, err
		}
	}
	if int(indexID) >= len(epoch.exact) {
		return dst, nil
	}
	atGen := s.state.root.Generation
	keyRecord := storeio.IndexTermKeyRecord{
		RouteHash: storeio.IndexTermRouteHash(s.collection.storeID, key),
		Canonical: key,
	}
	var entryIdx uint32
	if epoch.termRecordCount.Load() != 0 {
		entryIdx = epoch.lookupTermEntry(
			primaryExactTermChainHash(keyRecord.RouteHash, uint32(indexID)),
			uint32(indexID), key,
		)
	}
	overlayTiles := epoch.tileRecordCount.Load() != 0
	leaves := epoch.exact[indexID].leaves
	// Route to the first leaf that can hold the term. The predecessor search
	// on (term, 0) lands one leaf early when the term's own first leaf starts
	// at a non-zero tile — a stripe piece, or a packed leaf whose first term
	// is the needle — so a miss on the routed leaf falls through to the next
	// leaf exactly when that leaf's first term IS the needle.
	leafAt := routePrimaryExactLeaf(leaves, key)

	if entryIdx == primaryExactNilIdx && !overlayTiles {
		// Post-fold fast path: no record can affect this probe, so the base
		// is the whole answer and the only overlay cost was the two counter
		// loads and one empty table probe above.
		return appendPrimaryExactBaseMasks(dst, workspace, epoch, leaves, leafAt, key, keyRecord)
	}

	// Stable-slot writes update liveness without invalidating older
	// postings. Avoid walking every tile chain twice in that case.
	checkRebase := overlayTiles && epoch.mayHaveRebase.Load()
	var overlay, base []primaryExactProbeTile
	if workspace != nil {
		overlay = workspace.overlayTiles[:0]
		base = workspace.baseTiles[:0]
	}
	overlay = collectPrimaryExactOverlayTiles(overlay, epoch, entryIdx, atGen, checkRebase)
	base, err := collectPrimaryExactBaseTiles(base, epoch, leaves, leafAt, key, keyRecord, atGen, checkRebase)
	if err != nil {
		return dst, err
	}
	// Sentinel-terminated two-array merge: both sides end on an impossible
	// tile id, so the hot loop carries no bounds checks, and the flat-table
	// liveness probe is inlined (hoisted slot array + mask). The scratch
	// write-back happens after the sentinels so their grown capacity is what the
	// workspace retains. BenchmarkPrimaryExactProbe owns the measured gate.
	overlay = append(overlay, primaryExactProbeTile{tileID: ^uint32(0)})
	base = append(base, primaryExactProbeTile{tileID: ^uint32(0)})
	if workspace != nil {
		workspace.overlayTiles = overlay
		workspace.baseTiles = base
	}
	return mergePrimaryExactProbeTiles(dst, workspace, epoch, overlay, base, atGen, overlayTiles)
}

func appendPrimaryExactBaseMasks(
	dst []store.Mask,
	workspace *IndexWorkspace,
	epoch *primaryExactEpoch,
	leaves []primaryExactLeaf,
	leafAt int,
	key []byte,
	keyRecord storeio.IndexTermKeyRecord,
) ([]store.Mask, error) {
	pages := 0
	for at := leafAt; ; {
		var match storeio.IndexTermLeafMatch
		var found bool
		at, match, found = nextPrimaryExactTermMatch(leaves, leafAt, key, keyRecord, at)
		if !found {
			break
		}
		pages++
		iterator := match.MaskIterator()
		for {
			tileID, mask, next := iterator.Next()
			if !next {
				break
			}
			if mask.Chunk != 0 || mask.Bits == 0 ||
				mask.Bits&^epoch.live.word(tileID) != 0 {
				return dst, storeio.ErrPrimaryExactIndexCorrupt
			}
			dst = append(dst, store.Mask{Chunk: tileID, Bits: mask.Bits})
			if workspace != nil {
				rows := uint64(bits.OnesCount64(mask.Bits))
				workspace.lastProbe.CandidateRows += rows
				workspace.lastProbe.CertificateRows += rows
				workspace.lastProbe.MatchedRows += rows
				workspace.lastProbe.CandidateChunks++
			}
		}
	}
	if workspace != nil {
		workspace.lastProbe.PostingPages = pages
	}
	return dst, nil
}

// collectPrimaryExactOverlayTiles gathers overlay contributions into scratch,
// one for each posting of the term: the newest record <= G wins, and a record
// older than the tile's newest rebase <= G contributes no bits.
func collectPrimaryExactOverlayTiles(
	overlay []primaryExactProbeTile,
	epoch *primaryExactEpoch,
	entryIdx uint32,
	atGen uint64,
	checkRebase bool,
) []primaryExactProbeTile {
	if entryIdx == primaryExactNilIdx {
		return overlay
	}
	for id := epoch.termEntries.at(entryIdx).newest.Load(); id != primaryExactNilIdx; {
		posting := epoch.postings.at(id)
		id = posting.next
		record := epoch.recordAt(posting.head.Load(), atGen)
		if record == nil {
			continue
		}
		recordBits := record.bits
		if checkRebase &&
			record.gen < epoch.rebaseFloor(posting.tileID, atGen) {
			recordBits = 0 // pre-rebase record: superseded slot assignment
		}
		overlay = append(overlay, primaryExactProbeTile{
			tileID: posting.tileID, bits: recordBits,
		})
	}
	sortProbeTiles(overlay)
	return overlay
}

// collectPrimaryExactBaseTiles decodes the base postings into scratch,
// applying the rebase-void rule. The spanned base streams pieces in leaf
// order, so tiles stay ascending.
func collectPrimaryExactBaseTiles(
	base []primaryExactProbeTile,
	epoch *primaryExactEpoch,
	leaves []primaryExactLeaf,
	leafAt int,
	key []byte,
	keyRecord storeio.IndexTermKeyRecord,
	atGen uint64,
	checkRebase bool,
) ([]primaryExactProbeTile, error) {
	for at := leafAt; ; {
		var match storeio.IndexTermLeafMatch
		var found bool
		at, match, found = nextPrimaryExactTermMatch(leaves, leafAt, key, keyRecord, at)
		if !found {
			break
		}
		iterator := match.MaskIterator()
		for {
			tileID, mask, next := iterator.Next()
			if !next {
				break
			}
			if mask.Chunk != 0 || mask.Bits == 0 {
				return base, storeio.ErrPrimaryExactIndexCorrupt
			}
			if checkRebase && epoch.rebaseFloor(tileID, atGen) != 0 {
				// Rebased bucket: base postings void; the rebase group's
				// absolute records are the only truth for its tiles.
				continue
			}
			base = append(base, primaryExactProbeTile{
				tileID: tileID, bits: mask.Bits,
			})
		}
	}
	return base, nil
}

func mergePrimaryExactProbeTiles(
	dst []store.Mask,
	workspace *IndexWorkspace,
	epoch *primaryExactEpoch,
	overlay, base []primaryExactProbeTile,
	atGen uint64,
	overlayTiles bool,
) ([]store.Mask, error) {
	liveSlots := epoch.live.slots
	liveMask := uint32(len(liveSlots) - 1)
	var candidateRows uint64
	var candidateChunks int
	at, bt := 0, 0
	for {
		tileID := overlay[at].tileID
		var maskBits uint64
		if tileID <= base[bt].tileID {
			if tileID == ^uint32(0) {
				break
			}
			// An overlay record <= G owns its tile absolutely; a base posting
			// for the same tile is superseded whether the record adds,
			// moves, or clears bits.
			maskBits = overlay[at].bits
			if base[bt].tileID == tileID {
				bt++
			}
			at++
			if maskBits == 0 {
				continue
			}
		} else {
			tileID, maskBits = base[bt].tileID, base[bt].bits
			bt++
		}
		var live uint64
		h := tileID
		h ^= h >> 16
		h *= 0x45d9f3b
		h ^= h >> 16
		for slot := h & liveMask; ; slot = (slot + 1) & liveMask {
			entry := &liveSlots[slot]
			if !entry.occupied {
				break
			}
			if entry.tileID == tileID {
				live = entry.word
				break
			}
		}
		if overlayTiles {
			if tileEntryIdx := epoch.lookupTileEntry(tileID); tileEntryIdx != primaryExactNilIdx {
				for recIdx := epoch.tileEntries.at(tileEntryIdx).head.Load(); recIdx != primaryExactNilIdx; {
					record := epoch.tileRecords.at(recIdx)
					recIdx = record.next
					if record.gen <= atGen {
						live = record.live
						break
					}
				}
			}
		}
		if maskBits&^live != 0 {
			return dst, storeio.ErrPrimaryExactIndexCorrupt
		}
		dst = append(dst, store.Mask{Chunk: tileID, Bits: maskBits})
		candidateRows += uint64(bits.OnesCount64(maskBits))
		candidateChunks++
	}
	if workspace != nil && candidateChunks != 0 {
		workspace.lastProbe.CandidateRows += candidateRows
		workspace.lastProbe.CertificateRows += candidateRows
		workspace.lastProbe.MatchedRows += candidateRows
		workspace.lastProbe.CandidateChunks += candidateChunks
		workspace.lastProbe.PostingPages = 1
	}
	return dst, nil
}

// primaryExactRangeMaxTerms bounds the number of distinct ordered terms a
// candidate range will union before declining to the ordinary scan. It is a
// latency guard, not a correctness limit: declining exposes no partial masks.
const (
	primaryExactRangeMaxTerms         = 4096
	primaryExactRangeMaxMaskMergeWork = 1 << 20
)

// primaryExactCountedTerms is the most terms whose rows an estimate counts.
const primaryExactCountedTerms = 16

// EstimateIndexRows returns about how many rows an ordered exact index holds
// for a prefix of its columns and a range of the next one. It counts the rows
// of a few terms, and otherwise takes each term for an average one.
func (s *Snapshot) EstimateIndexRows(
	workspace *IndexWorkspace, name string, prefix []vibejson.Index, span store.IndexRange,
) (uint64, error) {
	workspace.estimating, workspace.terms = true, 0
	masks, _, err := s.AppendIndexPrefixRangeCandidateMasksInto(workspace.estimate[:0], workspace, name, prefix, span)
	workspace.estimating, workspace.estimate = false, masks
	if err != nil {
		return 0, err
	}
	if workspace.terms == 0 {
		rows := uint64(0)
		for _, m := range masks {
			rows += uint64(bits.OnesCount64(m.Bits))
		}
		return rows, nil
	}
	total := 0
	indexID, _ := lookupIndexNameID(s.indexNameIDs, name)
	leaves := s.epoch.exact[indexID].leaves
	for i := range leaves {
		total += leaves[i].view.Len()
	}
	return uint64(float64(s.Len()) * float64(workspace.terms) / float64(max(total, workspace.terms))), nil
}
