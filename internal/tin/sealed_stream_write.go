package tin

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

// streamWriter stages small section writes into one bounded chunk, folding
// every byte into the running file CRC32C before it reaches w.
type streamWriter struct {
	w   io.Writer
	buf []byte
	n   int64
	crc uint32
	err error
}

func (sw *streamWriter) flush() {
	if sw.err != nil || len(sw.buf) == 0 {
		sw.buf = sw.buf[:0]
		return
	}
	sw.crc = crc32c.Update(sw.crc, sw.buf)
	_, sw.err = sw.w.Write(sw.buf)
	sw.buf = sw.buf[:0]
}

// reserve flushes when fewer than n staging bytes remain.
func (sw *streamWriter) reserve(n int) {
	if len(sw.buf)+n > cap(sw.buf) {
		sw.flush()
	}
}

func (sw *streamWriter) write(p []byte) {
	if len(p) > cap(sw.buf)-len(sw.buf) {
		sw.flush()
		if len(p) > cap(sw.buf) {
			if sw.err == nil {
				sw.crc = crc32c.Update(sw.crc, p)
				_, sw.err = sw.w.Write(p)
			}
			sw.n += int64(len(p))
			return
		}
	}
	sw.buf = append(sw.buf, p...)
	sw.n += int64(len(p))
}

func (sw *streamWriter) u8(v byte) {
	sw.reserve(1)
	sw.buf = append(sw.buf, v)
	sw.n++
}

func (sw *streamWriter) u32(v uint32) {
	sw.reserve(4)
	sw.buf = binary.LittleEndian.AppendUint32(sw.buf, v)
	sw.n += 4
}

func (sw *streamWriter) u64(v uint64) {
	sw.reserve(8)
	sw.buf = binary.LittleEndian.AppendUint64(sw.buf, v)
	sw.n += 8
}

// WriteSealedStream serializes ix into the space-optimized streaming .tinF
// format with d-1/tf-1 bit-packing, positional streams, per-block payloadCRC,
// and a file-wide CRC32C in the footer. Sections are written in file order in
// one pass: beyond the sorted term and document lists, the writer holds one
// term's encoded blocks, the term directory, and a fixed staging chunk, never
// the postings of more than one term.
func WriteSealedStream(ix *Index, w io.Writer) (int64, error) {
	if ix == nil {
		return 0, fmt.Errorf("tin stream: nil index")
	}
	ix.rlockSorted()
	defer ix.mu.RUnlock()

	// Collect sorted posting hashes.
	termHashes := make([]uint64, 0, ix.postIdx.Len())
	for gi := range ix.postIdx.groups {
		gr := &ix.postIdx.groups[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			if ix.postHdrs[gr.vals[slot]].docCount() > 0 {
				termHashes = append(termHashes, gr.keys[slot])
			}
		}
	}
	slices.Sort(termHashes)
	if uint64(len(termHashes)) > math.MaxUint32 {
		return 0, fmt.Errorf("tin stream: %d terms exceed the directory", len(termHashes))
	}

	swBufLease, swBuf := acquireTinStreamBuf()
	defer swBufLease.release()
	sw := &streamWriter{w: w, buf: swBuf[:0]}
	entries := make([]streamTermEntry, len(termHashes))
	enc := &streamTermEncoder{}
	var deltas [sealedBlockRows]uint32
	var decIDs [sealedBlockRows]DocID

	for ti, h := range termHashes {
		p := ix.postingsOf(h)
		n := p.docCount()
		if p.sealed == nil {
			if n == 1 && len(p.pos) == 1 && uint64(p.ids[0]) <= math.MaxUint32 {
				entries[ti] = makeInlineHapaxEntry(h, p.ids[0], p.pos[0])
				continue
			}
			if err := enc.encodeOpen(p.ids, p.off, p.pos, ix.docLength); err != nil {
				return sw.n, err
			}
		} else {
			s := p.sealed
			if s.n == 1 && s.occ == 1 && s.first[0] <= math.MaxUint32 {
				bl := &s.blk[0]
				baseR := packReaderAt(s.bases, bl.baseOff)
				pos := baseR.next(bl.baseW)
				entries[ti] = makeInlineHapaxEntry(h, DocID(s.first[0]), pos)
				continue
			}
			nb := (n + sealedBlockRows - 1) / sealedBlockRows
			hdrs := extendN(enc.hdrs[:0], nb)
			payload := enc.payload[:0]
			for b := range s.blk {
				bl := &s.blk[b]
				rows := int(bl.rows)
				idWordsLen := 0
				if bl.idW > 0 && rows > 1 {
					idWordsLen = ((rows-1)*int(bl.idW) + 31) / 32
				}
				cntWordsLen := 0
				if bl.cntW > 0 {
					cntWordsLen = (rows*int(bl.cntW) + 31) / 32
				}
				baseWordsLen := (rows*int(bl.baseW) + 31) / 32
				var posEnd uint32
				if b+1 < len(s.blk) {
					posEnd = s.blk[b+1].posOff
				} else {
					posEnd = uint32(len(s.pos))
				}
				posWordsLen := int(posEnd - bl.posOff)
				posW := bl.posW
				if posWordsLen == 0 {
					posW = 0
				}

				minDL := bl.minDocLen
				if minDL == 0 {
					// Compute exact per-block minDocLen when sealed without lens.
					if bl.idW == 0 {
						fillContigDocIDs(DocID(s.first[b]), decIDs[:rows])
					} else {
						if rows > 1 {
							unpackBlock(s.ids, bl.idOff, bl.idW, rows-1, deltas[:rows-1])
						}
						prefixSumDocIDsPlus1(DocID(s.first[b]), deltas[:rows-1], decIDs[:rows])
					}
					minDL = math.MaxUint32
					for i := 0; i < rows; i++ {
						if dl := ix.docLength(decIDs[i]); dl < minDL {
							minDL = dl
						}
					}
					if minDL == math.MaxUint32 {
						minDL = 0
					}
				}

				payRelOff := uint32(len(payload))
				idCntStart := len(payload)
				for _, v := range s.ids[bl.idOff : bl.idOff+uint32(idWordsLen)] {
					payload = binary.LittleEndian.AppendUint32(payload, v)
				}
				for _, v := range s.cnts[bl.cntOff : bl.cntOff+uint32(cntWordsLen)] {
					payload = binary.LittleEndian.AppendUint32(payload, v)
				}
				var payCRC uint32
				if len(payload) > idCntStart {
					payCRC = crc32c.Checksum(payload[idCntStart:])
				}
				for _, v := range s.bases[bl.baseOff : bl.baseOff+uint32(baseWordsLen)] {
					payload = binary.LittleEndian.AppendUint32(payload, v)
				}
				for _, v := range s.pos[bl.posOff:posEnd] {
					payload = binary.LittleEndian.AppendUint32(payload, v)
				}

				hdrs[b] = streamBlockHeader{
					firstDocID:    s.first[b],
					rows:          uint8(rows),
					idW:           bl.idW,
					cntW:          bl.cntW,
					baseW:         bl.baseW,
					posW:          posW,
					flags:         streamBlkFlagHasPos,
					idsWords:      uint16(idWordsLen),
					cntsWords:     uint16(cntWordsLen),
					basesWords:    uint16(baseWordsLen),
					maxTF:         bl.maxTF,
					minDocLen:     minDL,
					payloadRelOff: payRelOff,
					posWords:      uint32(posWordsLen),
					payloadCRC:    payCRC,
				}
			}
			enc.hdrs, enc.payload = hdrs, payload
		}
		entries[ti] = enc.writeTerm(sw, h, n)
		if sw.err != nil {
			return sw.n, sw.err
		}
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
	// Only posted spellings: Remove keeps a removed term's spelling, but
	// a fresh index over the same documents would not hold it.
	dictHashes := make([]uint64, 0, ix.dict.Len())
	for gi := range ix.dict.groups {
		gr := &ix.dict.groups[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			h := gr.keys[slot]
			if ix.posted(h) {
				dictHashes = append(dictHashes, h)
			}
		}
	}
	slices.Sort(dictHashes)
	return sw.writeTail(w, entries, docIDs, docLens, dictHashes, func(h uint64) []byte {
		sp, _ := ix.dict.Get(h)
		return ix.spellArena[sp.off : sp.off+sp.length]
	}, ix.minDocLen, uint64(ix.nDocs), ix.tokens)
}

// streamTermEncoder stages one term's encoded blocks: headers and the packed
// payload, plus the per-block packing lanes. A writer reuses one across
// terms, so it holds a single term's blocks at a time.
type streamTermEncoder struct {
	deltas      [sealedBlockRows]uint32
	freqsM1     [sealedBlockRows]uint32
	baseVals    [sealedBlockRows]uint32
	packedIDs   []uint32
	packedCnts  []uint32
	packedBases []uint32
	packedPos   []uint32
	gapsBuf     []uint32
	hdrs        []streamBlockHeader
	payload     []byte
	hdrBuf      [streamBlkHdrSize]byte
}

// encodeOpen encodes one open posting run — ids ascending, entry i's
// positions pos[off[i]:off[i+1]] ascending — into 128-row blocks with
// exact (maxTF, minDocLen) headers, docLength giving each id's length.
func (e *streamTermEncoder) encodeOpen(ids []DocID, off, pos []uint32, docLength func(DocID) uint32) error {
	n := len(ids)
	nb := (n + sealedBlockRows - 1) / sealedBlockRows
	e.hdrs = extendN(e.hdrs[:0], nb)
	e.payload = e.payload[:0]
	for b := 0; b < nb; b++ {
		start := b * sealedBlockRows
		end := start + sealedBlockRows
		if end > n {
			end = n
		}
		rows := end - start
		idW, cntW := uint8(0), uint8(0)
		baseW, posW := uint8(1), uint8(0)
		maxTF := uint32(0)
		minDL := uint32(math.MaxUint32)
		e.gapsBuf = e.gapsBuf[:0]

		for i := 0; i < rows; i++ {
			g := start + i
			c := off[g+1] - off[g]
			if c > maxTF {
				maxTF = c
			}
			cm1 := c - 1
			e.freqsM1[i] = cm1
			if w := packWidthOf(cm1); w > cntW {
				cntW = w
			}
			if dl := docLength(ids[g]); dl < minDL {
				minDL = dl
			}
			e.baseVals[i] = pos[off[g]]
			if w := packWidth(e.baseVals[i]); w > baseW {
				baseW = w
			}
			if i > 0 {
				d := uint64(ids[g]) - uint64(ids[g-1])
				if d >= 1<<32 {
					return fmt.Errorf("tin stream: docID gap %d exceeds 32 bits", d)
				}
				dm1 := uint32(d - 1)
				e.deltas[i-1] = dm1
				if w := packWidthOf(dm1); w > idW {
					idW = w
				}
			}
			base := off[g]
			for k := base + 1; k < base+c; k++ {
				gap := pos[k] - pos[k-1]
				e.gapsBuf = append(e.gapsBuf, gap)
				if w := packWidth(gap); w > posW {
					posW = w
				}
			}
		}
		if minDL == math.MaxUint32 {
			minDL = 0
		}

		e.packedIDs = e.packedIDs[:0]
		if idW > 0 {
			e.packedIDs = packAppend(e.deltas[:rows-1], idW, e.packedIDs)
		}
		e.packedCnts = e.packedCnts[:0]
		if cntW > 0 {
			e.packedCnts = packAppend(e.freqsM1[:rows], cntW, e.packedCnts)
		}
		e.packedBases = packAppend(e.baseVals[:rows], baseW, e.packedBases[:0])
		e.packedPos = e.packedPos[:0]
		if posW > 0 && len(e.gapsBuf) > 0 {
			e.packedPos = packAppend(e.gapsBuf, posW, e.packedPos)
		}

		payload := e.payload
		payRelOff := uint32(len(payload))
		idCntStart := len(payload)
		for _, v := range e.packedIDs {
			payload = binary.LittleEndian.AppendUint32(payload, v)
		}
		for _, v := range e.packedCnts {
			payload = binary.LittleEndian.AppendUint32(payload, v)
		}
		var payCRC uint32
		if len(payload) > idCntStart {
			payCRC = crc32c.Checksum(payload[idCntStart:])
		}
		for _, v := range e.packedBases {
			payload = binary.LittleEndian.AppendUint32(payload, v)
		}
		for _, v := range e.packedPos {
			payload = binary.LittleEndian.AppendUint32(payload, v)
		}
		e.payload = payload

		e.hdrs[b] = streamBlockHeader{
			firstDocID:    uint64(ids[start]),
			rows:          uint8(rows),
			idW:           idW,
			cntW:          cntW,
			baseW:         baseW,
			posW:          posW,
			flags:         streamBlkFlagHasPos,
			idsWords:      uint16(len(e.packedIDs)),
			cntsWords:     uint16(len(e.packedCnts)),
			basesWords:    uint16(len(e.packedBases)),
			maxTF:         maxTF,
			minDocLen:     minDL,
			payloadRelOff: payRelOff,
			posWords:      uint32(len(e.packedPos)),
			payloadCRC:    payCRC,
		}
	}
	return nil
}

// writeTerm writes the staged blocks of term h (n documents) at the
// writer's offset and returns its directory entry.
func (e *streamTermEncoder) writeTerm(sw *streamWriter, h uint64, n int) streamTermEntry {
	entry := streamTermEntry{
		hash:        h,
		termMetaOff: uint64(sw.n),
		docFreq:     uint32(n),
		nBlocks:     uint32(len(e.hdrs)),
	}
	hdrBuf := e.hdrBuf[:]
	for i := range e.hdrs {
		bh := &e.hdrs[i]
		binary.LittleEndian.PutUint64(hdrBuf[0:8], bh.firstDocID)
		hdrBuf[8], hdrBuf[9], hdrBuf[10] = bh.rows, bh.idW, bh.cntW
		hdrBuf[11], hdrBuf[12], hdrBuf[13] = bh.baseW, bh.posW, bh.flags
		binary.LittleEndian.PutUint16(hdrBuf[14:16], bh.idsWords)
		binary.LittleEndian.PutUint16(hdrBuf[16:18], bh.cntsWords)
		binary.LittleEndian.PutUint16(hdrBuf[18:20], bh.basesWords)
		binary.LittleEndian.PutUint32(hdrBuf[20:24], bh.maxTF)
		binary.LittleEndian.PutUint32(hdrBuf[24:28], bh.minDocLen)
		binary.LittleEndian.PutUint32(hdrBuf[28:32], bh.payloadRelOff)
		binary.LittleEndian.PutUint32(hdrBuf[32:36], bh.posWords)
		binary.LittleEndian.PutUint32(hdrBuf[36:40], bh.payloadCRC)
		sw.write(hdrBuf)
	}
	sw.write(e.payload)
	return entry
}

// writeTail writes the term directory, the doc-length table (docIDs
// ascending with their lengths), the dictionary (dictHashes ascending,
// spelling resolving each), and the footer with its file CRC, returning the
// stream's total size.
func (sw *streamWriter) writeTail(
	w io.Writer,
	entries []streamTermEntry,
	docIDs []DocID,
	docLens []uint32,
	dictHashes []uint64,
	spelling func(h uint64) []byte,
	minDocLen uint32,
	nDocs, tokens uint64,
) (int64, error) {
	dirOff := uint64(sw.n)
	for _, e := range entries {
		sw.u64(e.hash)
		sw.u64(e.termMetaOff)
		sw.u32(e.docFreq)
		sw.u32(e.nBlocks)
	}

	// Doc-length section.
	docLenOff := uint64(sw.n)
	contig := true
	if len(docIDs) > 0 {
		base := uint64(docIDs[0])
		for i, id := range docIDs {
			if uint64(id) != base+uint64(i) {
				contig = false
				break
			}
		}
	}
	sw.u32(uint32(len(docIDs)))
	if contig {
		sw.u8(0)
		if len(docIDs) > 0 {
			sw.u64(uint64(docIDs[0]))
		} else {
			sw.u64(0)
		}
	} else {
		sw.u8(1)
		for _, id := range docIDs {
			sw.u64(uint64(id))
		}
	}
	for _, length := range docLens {
		sw.u32(length)
	}

	// Flat CompactDict section (sorted by hash).
	dictOff := uint64(sw.n)
	sw.u32(uint32(len(dictHashes)))
	for _, h := range dictHashes {
		sw.u64(h)
	}
	arenaOff := uint32(0)
	sw.u32(0)
	for _, h := range dictHashes {
		arenaOff += uint32(len(spelling(h)))
		sw.u32(arenaOff)
	}
	for _, h := range dictHashes {
		sw.write(spelling(h))
	}

	fileFlags := uint32(streamFileFlagHasPositions)
	for i := range entries {
		if entries[i].isInlineHapax() {
			fileFlags |= streamFileFlagInlineHapax
			break
		}
	}

	var ft [streamFooterSize]byte
	copy(ft[0:4], streamMagic)
	binary.LittleEndian.PutUint32(ft[4:8], streamVersion)
	binary.LittleEndian.PutUint32(ft[8:12], fileFlags)
	binary.LittleEndian.PutUint32(ft[12:16], minDocLen)
	binary.LittleEndian.PutUint64(ft[16:24], nDocs)
	binary.LittleEndian.PutUint64(ft[24:32], tokens)
	binary.LittleEndian.PutUint32(ft[32:36], uint32(len(entries)))
	binary.LittleEndian.PutUint64(ft[36:44], dirOff)
	binary.LittleEndian.PutUint64(ft[44:52], docLenOff)
	binary.LittleEndian.PutUint64(ft[52:60], dictOff)
	sw.write(ft[:streamFooterSize-streamCRCSize])
	sw.flush()
	if sw.err != nil {
		return sw.n, sw.err
	}
	binary.LittleEndian.PutUint32(ft[streamFooterSize-streamCRCSize:], sw.crc)
	if _, err := w.Write(ft[streamFooterSize-streamCRCSize:]); err != nil {
		return sw.n, err
	}
	return sw.n + streamCRCSize, nil
}
