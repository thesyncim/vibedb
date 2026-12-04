package tin

import (
	"fmt"
	"io"
	"math"
	"slices"
)

// WriteLayeredStream writes l's live view — base minus dead, plus delta —
// as one "tinF" stream to w without materializing either layer: terms merge
// by hash, and each term's postings merge by DocID from the base's decoded
// blocks and the delta's lists, so the writer holds one term's postings,
// the live length table, and the term directory, never the index. Block
// headers are recomputed from the merged rows.
//
// remap maps every live DocID to its DocID in the new stream (nil keeps
// them). It must be strictly increasing over the live DocIDs — a dense rank
// reclaims the ordinals dead documents and holes left — so every merged
// run stays ascending and the merge still streams. The written stream is
// the stream a fresh build over the live documents (under the remapped
// DocIDs) writes: the same postings, positions, lengths, statistics, and
// the vocabulary of exactly the live terms.
func WriteLayeredStream(l *Layered, remap func(DocID) DocID, w io.Writer) (int64, error) {
	if l == nil || l.base == nil {
		return 0, fmt.Errorf("tin stream: nil layered view")
	}
	base := l.base
	if !base.hasPositions && base.nDocs > 0 {
		return 0, errNoPositions
	}
	if remap == nil {
		remap = func(id DocID) DocID { return id }
	}
	dead := l.liveDead()
	delta := l.delta

	// Live length table, merged ascending by old DocID, then remapped.
	var deltaIDs []DocID
	if delta != nil {
		deltaIDs = make([]DocID, 0, len(delta.docs))
		for id := range delta.docs {
			deltaIDs = append(deltaIDs, id)
		}
		slices.Sort(deltaIDs)
	}
	nLive, _ := l.corpus()
	docIDs := make([]DocID, 0, nLive)
	docLens := make([]uint32, 0, nLive)
	var tokens uint64
	minDocLen := uint32(math.MaxUint32)
	emitDoc := func(id DocID, length uint32) error {
		nid := remap(id)
		if n := len(docIDs); n > 0 && nid <= docIDs[n-1] {
			return fmt.Errorf("tin stream: remap is not increasing at %d", id)
		}
		docIDs = append(docIDs, nid)
		docLens = append(docLens, length)
		tokens += uint64(length)
		minDocLen = min(minDocLen, length)
		return nil
	}
	di := 0
	for i, length := range base.lenVals {
		id := base.docAt(i)
		for di < len(deltaIDs) && deltaIDs[di] < id {
			if err := emitDoc(deltaIDs[di], delta.docs[deltaIDs[di]].length); err != nil {
				return 0, err
			}
			di++
		}
		if dead.Has(id) {
			continue
		}
		if err := emitDoc(id, length); err != nil {
			return 0, err
		}
	}
	for ; di < len(deltaIDs); di++ {
		if err := emitDoc(deltaIDs[di], delta.docs[deltaIDs[di]].length); err != nil {
			return 0, err
		}
	}
	if minDocLen == math.MaxUint32 {
		minDocLen = 0
	}
	denseDocIDs := len(docIDs) > 0 && docIDs[0] == 0 && docIDs[len(docIDs)-1] == DocID(len(docIDs)-1)
	lenCursor := 0
	newLen := func(nid DocID) uint32 {
		if denseDocIDs {
			if int(nid) < len(docLens) {
				return docLens[nid]
			}
			return 0
		}
		if lenCursor < len(docIDs) && docIDs[lenCursor] <= nid {
			for lenCursor < len(docIDs) && docIDs[lenCursor] < nid {
				lenCursor++
			}
			if lenCursor < len(docIDs) && docIDs[lenCursor] == nid {
				return docLens[lenCursor]
			}
		}
		if i, ok := slices.BinarySearch(docIDs, nid); ok {
			lenCursor = i
			return docLens[i]
		}
		return 0
	}

	// Terms in hash order: the base directory and the delta's posted terms.
	var deltaTerms []uint64
	if delta != nil {
		deltaTerms = make([]uint64, 0, len(delta.postIdx))
		for h, idx := range delta.postIdx {
			if delta.postHdrs[idx].docCount() > 0 {
				deltaTerms = append(deltaTerms, h)
			}
		}
		slices.Sort(deltaTerms)
	}
	rs := &SealedReadScratch{}
	src := sealedSource{sr: base, rs: rs, dead: dead}
	sw := &streamWriter{w: w, buf: make([]byte, 0, streamWriteChunk)}
	enc := &streamTermEncoder{}
	var entries []streamTermEntry
	var bSpans, dSpans []spanHit
	var ids []DocID
	var off, pos []uint32
	bi, ti := 0, 0
	for bi < len(base.terms) || ti < len(deltaTerms) {
		var h uint64
		inBase, inDelta := false, false
		switch {
		case ti == len(deltaTerms) || (bi < len(base.terms) && base.terms[bi].hash < deltaTerms[ti]):
			h, inBase = base.terms[bi].hash, true
		case bi == len(base.terms) || deltaTerms[ti] < base.terms[bi].hash:
			h, inDelta = deltaTerms[ti], true
		default:
			h, inBase, inDelta = deltaTerms[ti], true, true
		}
		if inBase {
			bi++
		}
		if inDelta {
			ti++
		}
		bSpans, dSpans = bSpans[:0], dSpans[:0]
		if inBase {
			bSpans = src.appendTermSpans(&rs.qs, h, bSpans)
			if src.err != nil {
				return sw.n, src.err
			}
		}
		if inDelta {
			dSpans = delta.appendTermSpans(&rs.qs, h, dSpans)
		}
		bSpans = mergeSpansTail(bSpans, 0, dSpans)
		if len(bSpans) == 0 {
			// Every posting of the term is dead: a fresh build never saw it.
			continue
		}
		ids, off, pos = ids[:0], append(off[:0], 0), pos[:0]
		for _, sp := range bSpans {
			nid := remap(sp.doc)
			if n := len(ids); n == 0 || ids[n-1] != nid {
				if n > 0 {
					off = append(off, uint32(len(pos)))
				}
				ids = append(ids, nid)
			}
			pos = append(pos, sp.start)
		}
		off = append(off, uint32(len(pos)))
		if uint64(len(entries)) >= math.MaxUint32 {
			return sw.n, fmt.Errorf("tin stream: terms exceed the directory")
		}
		lenCursor = 0
		if err := enc.encodeOpen(ids, off, pos, newLen); err != nil {
			return sw.n, err
		}
		entries = append(entries, enc.writeTerm(sw, h, len(ids)))
		if sw.err != nil {
			return sw.n, sw.err
		}
	}

	// The vocabulary is exactly the written terms, already hash ordered.
	dictHashes := make([]uint64, len(entries))
	for i, e := range entries {
		dictHashes[i] = e.hash
	}
	spelling := func(h uint64) []byte {
		if delta != nil {
			if sp, ok := delta.dict[h]; ok {
				return delta.spellArena[sp.off : sp.off+sp.length]
			}
		}
		return base.dict.Lookup(h)
	}
	return writeStreamTail(sw, w, entries, docIDs, docLens, dictHashes, spelling, minDocLen, uint64(len(docIDs)), tokens)
}
