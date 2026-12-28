package tin

import (
	"encoding/binary"
	"fmt"
	"math/bits"
	"slices"
)

// Distributed segments: the shippable queryable unit.
//
// A Segment is one immutable snapshot slice — sealed term lists plus the
// sorted pointer-free vocabulary, lengths, and statistics a receiver needs to
// answer Match and Score with no re-indexing. Per-term bytes ride the sealed
// wire codec, so this file only frames the snapshot around them. Lengths ship
// as (id, length) pairs, which stays exact for sparse heap DocIDs where a
// dense array would not. All sections serialize in sorted key order, so
// remarshal is byte-stable.
//
// The distributed contract is per-segment scoring (Lucene-segment
// semantics): the receiver answers with the segment's own document
// frequencies, and the gatherer merges across segments. Open (unsealed)
// lists never ship — the sender seals first, as durable generation
// builds already do. Id gaps past 2^32 cannot seal (delta-coded ids)
// and stay open, so only dense or generation-local id spaces ship;
// sparse heap DocIDs beyond that range are a documented non-goal. An
// opened segment answers queries exactly like the sender; it is built
// for the query-only replica case (a later Add transparently unseals,
// as usual).

// SegmentList pairs one term hash with its sealed posting payload.
type SegmentList struct {
	Term     uint64
	Postings *sealedPostings
}

// Segment stores a sorted, pointer-free (for Dict and Lens) queryable snapshot.
type Segment struct {
	Dict    CompactDict
	LenIDs  []DocID
	LenVals []uint32
	NDocs   int
	Tokens  uint64
	Lists   []SegmentList
}

// ExportSegment collects the index's sealed lists with the vocabulary,
// lengths, and statistics a receiver needs. It takes the index lock like
// any other reader.
func (ix *Index) ExportSegment() *Segment {
	ix.mu.RLock()
	defer ix.mu.RUnlock()

	dictHashes := make([]uint64, 0, ix.dict.Len())
	for gi := range ix.dict.groups {
		gr := &ix.dict.groups[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			dictHashes = append(dictHashes, gr.keys[slot])
		}
	}
	slices.Sort(dictHashes)
	dictOffsets := make([]uint32, len(dictHashes)+1)
	arenaBytes := 0
	for i, h := range dictHashes {
		sp, _ := ix.dict.Get(h)
		arenaBytes += int(sp.length)
		dictOffsets[i+1] = uint32(arenaBytes)
	}
	dictArena := make([]byte, 0, arenaBytes)
	for _, h := range dictHashes {
		sp, _ := ix.dict.Get(h)
		dictArena = append(dictArena, ix.spellArena[sp.off:sp.off+sp.length]...)
	}

	docIDs := make([]DocID, 0, ix.docs.Len())
	for gi := range ix.docs.groups {
		gr := &ix.docs.groups[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			docIDs = append(docIDs, DocID(gr.keys[slot]))
		}
	}
	slices.Sort(docIDs)
	docLens := make([]uint32, len(docIDs))
	for i, id := range docIDs {
		meta, _ := ix.docs.Get(uint64(id))
		docLens[i] = meta.length
	}

	lists := make([]SegmentList, 0, ix.postIdx.Len())
	for gi := range ix.postIdx.groups {
		gr := &ix.postIdx.groups[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			p := &ix.postHdrs[gr.vals[slot]]
			if p.sealed != nil {
				lists = append(lists, SegmentList{Term: gr.keys[slot], Postings: p.sealed})
			}
		}
	}
	slices.SortFunc(lists, func(a, b SegmentList) int {
		if a.Term < b.Term {
			return -1
		}
		if a.Term > b.Term {
			return 1
		}
		return 0
	})

	return &Segment{
		Dict: CompactDict{
			Hashes:  dictHashes,
			Offsets: dictOffsets,
			Arena:   dictArena,
		},
		LenIDs:  docIDs,
		LenVals: docLens,
		NDocs:   ix.nDocs,
		Tokens:  ix.tokens,
		Lists:   lists,
	}
}

// OpenSegment builds a queryable index from a shipped segment, failing
// closed on accounting the wire codec cannot see (document counts,
// list sizes). Vocabulary relearns through learnLocked, so the spelling
// index arrives sorted and parse-ready.
func OpenSegment(seg *Segment) (*Index, error) {
	if seg == nil {
		return nil, fmt.Errorf("tin segment: nil")
	}
	if seg.NDocs != len(seg.LenIDs) || len(seg.LenIDs) != len(seg.LenVals) {
		return nil, fmt.Errorf("tin segment: %d lengths for %d docs", len(seg.LenIDs), seg.NDocs)
	}
	if len(seg.Dict.Offsets) != len(seg.Dict.Hashes)+1 {
		return nil, fmt.Errorf("tin segment: bad dict offsets")
	}
	ix := NewIndex()
	ix.nDocs = seg.NDocs
	ix.tokens = seg.Tokens
	ix.docs.Reserve(seg.NDocs)
	minLen := uint32(0)
	first := true
	for i, id := range seg.LenIDs {
		length := seg.LenVals[i]
		if i > 0 && id <= seg.LenIDs[i-1] {
			return nil, fmt.Errorf("tin segment: duplicate or unsorted lens id %d", id)
		}
		ix.docs.Set(uint64(id), docMeta{length: length})
		if first || length < minLen {
			minLen, first = length, false
		}
	}
	ix.minDocLen = minLen
	ix.postIdx.Reserve(len(seg.Lists))
	for _, entry := range seg.Lists {
		if entry.Postings == nil || uint64(entry.Postings.n) > uint64(seg.NDocs) {
			return nil, fmt.Errorf("tin segment: bad list for term %d", entry.Term)
		}
		ix.putPostingsLocked(entry.Term, postings{sealed: entry.Postings})
	}
	ix.dict.Reserve(len(seg.Dict.Hashes))
	for i, h := range seg.Dict.Hashes {
		start, end := seg.Dict.Offsets[i], seg.Dict.Offsets[i+1]
		if end < start || int(end) > len(seg.Dict.Arena) {
			return nil, fmt.Errorf("tin segment: bad dict span for term %d", h)
		}
		ix.learnLocked(h, seg.Dict.Arena[start:end])
	}
	ix.sorted = true
	return ix, nil
}

const (
	segmentWireMagic   = "tinG"
	segmentWireVersion = 1
)

// Marshal encodes a segment for shipment: header, vocabulary,
// lengths, then each sealed list framed by its own length.
func (seg *Segment) Marshal() ([]byte, error) {
	if seg == nil {
		return nil, fmt.Errorf("tin segment: nothing to marshal")
	}
	if len(seg.LenIDs) != len(seg.LenVals) {
		return nil, fmt.Errorf("tin segment: length table mismatch")
	}
	if len(seg.Dict.Offsets) != len(seg.Dict.Hashes)+1 {
		return nil, fmt.Errorf("tin segment: dict offset mismatch")
	}
	out := make([]byte, 0, 1024)
	out = append(out, segmentWireMagic...)
	out = append(out, segmentWireVersion)
	out = binary.LittleEndian.AppendUint64(out, uint64(seg.NDocs))
	out = binary.LittleEndian.AppendUint64(out, seg.Tokens)

	nDict := len(seg.Dict.Hashes)
	out = binary.LittleEndian.AppendUint32(out, uint32(nDict))
	for i, h := range seg.Dict.Hashes {
		start, end := seg.Dict.Offsets[i], seg.Dict.Offsets[i+1]
		if end < start || int(end) > len(seg.Dict.Arena) {
			return nil, fmt.Errorf("tin segment: bad dict span")
		}
		spell := seg.Dict.Arena[start:end]
		out = binary.LittleEndian.AppendUint64(out, h)
		out = binary.LittleEndian.AppendUint32(out, uint32(len(spell)))
		out = append(out, spell...)
	}

	out = appendLensSection(out, seg.LenIDs, seg.LenVals)

	out = binary.LittleEndian.AppendUint32(out, uint32(len(seg.Lists)))
	for _, entry := range seg.Lists {
		w, err := entry.Postings.marshal()
		if err != nil {
			return nil, err
		}
		out = binary.LittleEndian.AppendUint64(out, entry.Term)
		out = binary.LittleEndian.AppendUint32(out, uint32(len(w)))
		out = append(out, w...)
	}
	return out, nil
}

// Lens section layout (gaps and lengths uvarint): count u32, checked
// against the header count by the caller, then mode u8 (0 = contiguous
// ids, 1 = gapped) | base u64 |
// gaps (mode 1 only, N-1 uvarints, each >= 1) | lengths (N uvarints).
// Build ordinals and durable generations are contiguous, so the common
// case stores ~2-3 bytes per document instead of 12; sparse heaps fall
// back to delta gaps, which stay compact while ids cluster.
func appendLensSection(out []byte, ids []DocID, lens []uint32) []byte {
	out = binary.LittleEndian.AppendUint32(out, uint32(len(ids)))
	if len(ids) == 0 {
		return out
	}
	contig := true
	for i, id := range ids {
		if uint64(id) != uint64(ids[0])+uint64(i) {
			contig = false
			break
		}
	}
	if contig {
		out = append(out, 0)
	} else {
		out = append(out, 1)
	}
	out = binary.LittleEndian.AppendUint64(out, uint64(ids[0]))
	prev := uint64(ids[0])
	for _, id := range ids[1:] {
		if !contig {
			out = binary.AppendUvarint(out, uint64(id)-prev)
		}
		prev = uint64(id)
	}
	for _, length := range lens {
		out = binary.AppendUvarint(out, uint64(length))
	}
	return out
}

// readLensSection decodes count lengths directly into sorted flat slices,
// failing closed on truncation, bad modes, zero gaps, wraparound duplicate
// ids, or count mismatch.
func (r *sealReader) readLensSection(count int) ([]DocID, []uint32, error) {
	if count == 0 {
		return nil, nil, nil
	}
	mode := r.byte()
	if r.err != nil || mode > 1 {
		return nil, nil, fmt.Errorf("tin segment: bad lens mode")
	}
	base := r.u64()
	if r.err != nil {
		return nil, nil, r.err
	}
	ids := make([]DocID, count)
	ids[0] = DocID(base)
	prev := base
	for i := 1; i < count; i++ {
		if mode == 0 {
			next := prev + 1
			if next <= prev {
				return nil, nil, fmt.Errorf("tin segment: lens id overflow")
			}
			prev = next
		} else {
			gap, n := binary.Uvarint(r.b)
			if n <= 0 {
				return nil, nil, fmt.Errorf("tin segment: bad lens gap")
			}
			r.b = r.b[n:]
			if gap == 0 {
				return nil, nil, fmt.Errorf("tin segment: zero lens gap")
			}
			next := prev + gap
			if next <= prev {
				return nil, nil, fmt.Errorf("tin segment: duplicate lens ids")
			}
			prev = next
		}
		ids[i] = DocID(prev)
	}
	lens := make([]uint32, count)
	for i := range lens {
		v, n := binary.Uvarint(r.b)
		if n <= 0 || v > 0xffffffff {
			return nil, nil, fmt.Errorf("tin segment: bad lens length")
		}
		r.b = r.b[n:]
		lens[i] = uint32(v)
	}
	return ids, lens, nil
}

// UnmarshalSegment decodes a shipped segment, failing closed before any
// make the remaining bytes cannot back.
func UnmarshalSegment(b []byte) (*Segment, error) {
	r := &sealReader{b: b}
	if string(r.bytes(4)) != segmentWireMagic {
		return nil, fmt.Errorf("tin segment: bad magic")
	}
	if r.byte() != segmentWireVersion {
		return nil, fmt.Errorf("tin segment: bad version")
	}
	seg := &Segment{}
	seg.NDocs = int(r.u64())
	seg.Tokens = r.u64()
	if r.err != nil {
		return nil, r.err
	}
	// Every document costs at least one lens byte (its uvarint length),
	// so a count above the remaining bytes is impossible. A tighter
	// per-doc floor would false-reject tightly packed small-doc shards,
	// whose whole wire runs near five bytes per document.
	if seg.NDocs < 0 || seg.NDocs > len(r.b) {
		return nil, fmt.Errorf("tin segment: bad doc count %d", seg.NDocs)
	}
	n := int(r.u32())
	if r.err != nil || n < 0 || n > len(r.b)/13 {
		return nil, fmt.Errorf("tin segment: bad dict length %d", n)
	}
	dictHashes := make([]uint64, n)
	dictOffsets := make([]uint32, n+1)
	dictArena := make([]byte, 0, min(len(r.b), n*8))
	for i := range n {
		h := r.u64()
		sn := int(r.u32())
		if r.err != nil || sn < 0 || sn > len(r.b) {
			return nil, fmt.Errorf("tin segment: bad spelling length %d", sn)
		}
		spell := r.bytes(sn)
		if r.err != nil {
			return nil, r.err
		}
		if i > 0 && h <= dictHashes[i-1] {
			return nil, fmt.Errorf("tin segment: unsorted or duplicate dict hash")
		}
		dictHashes[i] = h
		dictArena = append(dictArena, spell...)
		dictOffsets[i+1] = uint32(len(dictArena))
	}
	seg.Dict = CompactDict{
		Hashes:  dictHashes,
		Offsets: dictOffsets,
		Arena:   dictArena,
	}
	n = int(r.u32())
	if r.err != nil || n != seg.NDocs {
		return nil, fmt.Errorf("tin segment: %d lengths for %d docs", n, seg.NDocs)
	}
	ids, lens, err := r.readLensSection(n)
	if err != nil {
		return nil, err
	}
	seg.LenIDs = ids
	seg.LenVals = lens
	n = int(r.u32())
	if r.err != nil || n < 0 || n > len(r.b)/13 {
		return nil, fmt.Errorf("tin segment: bad list count %d", n)
	}
	lists := make([]SegmentList, n)
	for i := range n {
		term := r.u64()
		ln := int(r.u32())
		if r.err != nil || ln < 0 || ln > len(r.b) {
			return nil, fmt.Errorf("tin segment: bad list length %d", ln)
		}
		w := r.bytes(ln)
		if r.err != nil {
			return nil, r.err
		}
		if i > 0 && term <= lists[i-1].Term {
			return nil, fmt.Errorf("tin segment: unsorted or duplicate list term")
		}
		s, err := UnmarshalSealed(w)
		if err != nil {
			return nil, err
		}
		lists[i] = SegmentList{Term: term, Postings: s}
	}
	seg.Lists = lists
	return seg, nil
}
