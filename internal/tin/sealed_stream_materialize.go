package tin

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

// MaterializeIndex reconstructs a full sealed in-memory *Index (including
// postings, positions, dictionary, and docMeta.terms for Remove/Add) from sr's
// backing io.ReaderAt. Queries never need it (Match, Score, and
// RefreshScoreStats stream every operator); callers hydrate only to mutate
// (incremental builds) or on explicit request.
func (sr *SealedReader) MaterializeIndex() (*Index, error) {
	if !sr.hasPositions {
		return nil, fmt.Errorf("tin stream: cannot materialize index without positional streams")
	}
	ix := NewIndex()
	ix.nDocs = int(sr.nDocs)
	ix.tokens = sr.tokens
	ix.minDocLen = sr.minDocLen

	// Populate docs and docLens.
	nDocs := len(sr.lenVals)
	ix.docs = make(map[DocID]docMeta, nDocs)
	docTerms := make(map[DocID][]uint64, nDocs)
	for i, length := range sr.lenVals {
		var id DocID
		if sr.lenContig {
			id = DocID(sr.lenBase + uint64(i))
		} else {
			id = DocID(sr.lenIDs[i])
		}
		ix.noteDocLength(id, length)
		ix.docs[id] = docMeta{length: length}
	}

	// Populate dict and sorted spellIdx backed by flat spellArena.
	nDict := len(sr.dict.Hashes)
	ix.dict = make(map[uint64]spellSpan, nDict)
	ix.spellIdx = make([]spellEntry, nDict)
	ix.spellArena = make([]byte, len(sr.dict.Arena))
	copy(ix.spellArena, sr.dict.Arena)
	for i, h := range sr.dict.Hashes {
		off := sr.dict.Offsets[i]
		length := sr.dict.Offsets[i+1] - off
		ix.dict[h] = spellSpan{off: off, length: length}
		ix.spellIdx[i] = spellEntry{off: off, length: length, hash: h}
		if int(length) > ix.maxSpell {
			ix.maxSpell = int(length)
		}
	}
	slices.SortFunc(ix.spellIdx, func(a, b spellEntry) int {
		return bytes.Compare(
			ix.spellArena[a.off:a.off+a.length],
			ix.spellArena[b.off:b.off+b.length],
		)
	})

	// Reconstruct sealed postings directly from blocks.
	sc, pooled := borrowScratch(nil)
	defer releaseScratch(sc, pooled)

	ix.postIdx = make(map[uint64]uint32, len(sr.termHashes))
	ix.postHdrs = make([]postings, 0, len(sr.termHashes))
	var decIDs [sealedBlockRows]DocID
	var decCnts [sealedBlockRows]uint32
	for ti := range sr.termHashes {
		entry := sr.termEntryAt(ti)
		if entry.isInlineHapax() {
			doc := entry.inlineDocID()
			pos := entry.inlinePos()
			s := &sealedPostings{
				n:     1,
				occ:   1,
				first: []uint64{uint64(doc)},
				blk: []sealedBlock{{
					rows:      1,
					idW:       0,
					cntW:      0,
					baseW:     packWidth(pos),
					posW:      1,
					maxTF:     1,
					minDocLen: sr.docLength(doc),
				}},
				bases: []uint32{pos},
			}
			docTerms[doc] = append(docTerms[doc], entry.hash)
			ix.putPostingsLocked(entry.hash, postings{sealed: s})
			continue
		}
		var err error
		sc.hdrBytes, sc.blkHdrs, _, err = sr.readBlockHeaders(entry, sc.hdrBytes, sc.blkHdrs)
		if err != nil {
			return nil, err
		}
		nb := len(sc.blkHdrs)
		s := &sealedPostings{
			n:     entry.docFreq,
			first: make([]uint64, nb),
			blk:   make([]sealedBlock, nb),
		}
		payBase := entry.termMetaOff + uint64(entry.nBlocks)*streamBlkHdrSize
		var totalRows uint64
		for b := range sc.blkHdrs {
			bl := &sc.blkHdrs[b]
			rows := int(bl.rows)
			if _, err := sr.readAndUnpackBlock(payBase, bl, sc, decIDs[:], decCnts[:]); err != nil {
				return nil, err
			}
			totalRows += uint64(rows)
			if bl.baseW == 0 || bl.baseW > 32 {
				return nil, fmt.Errorf("tin stream: materialize invalid base bit-width %d", bl.baseW)
			}
			needBaseWords := (rows*int(bl.baseW) + 31) / 32
			if int(bl.basesWords) < needBaseWords {
				return nil, fmt.Errorf("tin stream: materialize truncated base words (%d < %d)", bl.basesWords, needBaseWords)
			}
			if bl.posW > 32 {
				return nil, fmt.Errorf("tin stream: materialize invalid pos bit-width %d", bl.posW)
			}
			// Read full block payload [ids | cnts | bases | pos] words.
			totalWords := uint64(bl.idsWords) + uint64(bl.cntsWords) + uint64(bl.basesWords) + uint64(bl.posWords)
			nBytesU64 := totalWords * 4
			if payBase > sr.postEnd ||
				uint64(bl.payloadRelOff) > sr.postEnd-payBase ||
				nBytesU64 > sr.postEnd-payBase-uint64(bl.payloadRelOff) ||
				nBytesU64 > uint64(math.MaxInt) {
				return nil, fmt.Errorf("tin stream: materialize block payload out of bounds")
			}
			nBytes := int(nBytesU64)
			sc.rawBytes = extendN(sc.rawBytes[:0], nBytes)
			if nBytes > 0 {
				if err := readAtFull(sr.r, sc.rawBytes, int64(payBase)+int64(bl.payloadRelOff)); err != nil {
					return nil, err
				}
			}
			idCntBytes := (int(bl.idsWords) + int(bl.cntsWords)) * 4
			if idCntBytes > 0 {
				if gotCRC := crc32c.Checksum(sc.rawBytes[:idCntBytes]); gotCRC != bl.payloadCRC {
					return nil, fmt.Errorf("tin stream: materialize payload crc mismatch (got %#08x, want %#08x)", gotCRC, bl.payloadCRC)
				}
			}
			s.first[b] = bl.firstDocID
			sb := &s.blk[b]
			sb.rows = uint32(rows)
			sb.idW = bl.idW
			sb.cntW = bl.cntW
			sb.baseW = bl.baseW
			sb.posW = bl.posW
			if sb.posW == 0 {
				sb.posW = 1
			}
			sb.maxTF = bl.maxTF
			sb.minDocLen = bl.minDocLen

			off := 0
			sb.idOff = uint32(len(s.ids))
			for i := 0; i < int(bl.idsWords); i++ {
				s.ids = append(s.ids, binary.LittleEndian.Uint32(sc.rawBytes[off:off+4]))
				off += 4
			}
			sb.cntOff = uint32(len(s.cnts))
			for i := 0; i < int(bl.cntsWords); i++ {
				s.cnts = append(s.cnts, binary.LittleEndian.Uint32(sc.rawBytes[off:off+4]))
				off += 4
			}
			sb.baseOff = uint32(len(s.bases))
			for i := 0; i < int(bl.basesWords); i++ {
				s.bases = append(s.bases, binary.LittleEndian.Uint32(sc.rawBytes[off:off+4]))
				off += 4
			}
			sb.posOff = uint32(len(s.pos))
			posWords := int(bl.posWords)
			for i := 0; i < posWords; i++ {
				s.pos = append(s.pos, binary.LittleEndian.Uint32(sc.rawBytes[off:off+4]))
				off += 4
			}

			var posBits uint64
			for i := 0; i < rows; i++ {
				if i%sealedCkptEvery == 0 {
					sb.posCkpt[i/sealedCkptEvery] = uint16(min(posBits, 0xFFFF))
				}
				c := decCnts[i]
				if c > 1 && bl.posW == 0 {
					return nil, fmt.Errorf("tin stream: materialize posW=0 with tf=%d > 1", c)
				}
				s.occ += uint64(c)
				posBits += uint64(c-1) * uint64(sb.posW)
				id := decIDs[i]
				docTerms[id] = append(docTerms[id], entry.hash)
			}
			if posBits > uint64(bl.posWords)*32 {
				return nil, fmt.Errorf("tin stream: materialize positional gaps truncated")
			}
		}
		if totalRows != uint64(entry.docFreq) {
			return nil, fmt.Errorf("tin stream: materialize docFreq mismatch (%d != %d)", totalRows, entry.docFreq)
		}
		ix.putPostingsLocked(entry.hash, postings{sealed: s})
	}

	totalDocTerms := 0
	for _, terms := range docTerms {
		totalDocTerms += len(terms)
	}
	ix.docTerms = make([]uint64, 0, totalDocTerms)
	for id, terms := range docTerms {
		// Only the length table defines documents: a posting row whose
		// document it lacks stays a posting (scored at length 0) and never
		// becomes a document for `*`, phrases, or filters, exactly as the
		// reader evaluates it.
		meta, ok := ix.docs[id]
		if !ok {
			continue
		}
		meta.termOff = uint32(len(ix.docTerms))
		meta.termLen = uint32(len(terms))
		ix.docTerms = append(ix.docTerms, terms...)
		ix.docs[id] = meta
	}
	ix.sorted = true
	return ix, nil
}
