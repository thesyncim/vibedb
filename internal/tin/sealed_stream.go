package tin

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"regexp"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/internal/filterset"
)

// Streaming on-disk sealed index format ("tinF") and io.ReaderAt reader.
//
// Unlike Index (which holds all posting lists in RAM), SealedReader maps a
// serialized .tinF file via io.ReaderAt and loads ONLY the fixed footer,
// pointer-free term directory, and compact doc-length table into RAM.
// Posting blocks stay on disk/backing storage and are read on demand per
// block; Block-Max WAND checks each block's exact (maxTF, minDocLen) upper
// bound BEFORE issuing ReadAt, skipping threshold-cold blocks with zero I/O
// and zero decoding.
//
// Format highlights:
//   - Hardware-accelerated CRC32C (Castagnoli) full-file integrity checksum
//     verified on OpenSealedAt (streaming with a 32 KiB pooled buffer, 0
//     retained posting heap) PLUS per-block payloadCRC verified on ReadAt.
//   - d-1 docID delta coding (idW == 0 fast-path for contiguous runs, 0 bytes)
//     and tf-1 frequency coding (cntW == 0 fast-path for tf == 1 blocks, 0
//     bytes), matching postings_sealed.go.
//   - Positional streams (bases + pos deltas) stored after ids+cnts per block,
//     so non-positional queries read only ids+cnts while phrase queries and
//     MaterializeIndex() decode positions on demand from io.ReaderAt.
//   - Concurrent read safety with 0 allocs/op via pooled SealedReadScratch.
//   - O(1)/O(log V) TermStats, GlobalStats, ParseTINQL, TopKAnd, TopKPhrase,
//     Score, and MaterializeIndex.
//
// File layout (little-endian), written front to back in one pass so a writer
// never holds more than one term's encoded blocks plus the term directory:
//
//	Per-term block headers + packed payloads (from offset 0, terms by hash):
//	  blockHeaders[nBlocks] (40 bytes each):
//	    firstDocID u64 | rows u8 | idW u8 | cntW u8 | baseW u8 | posW u8 | flags u8 |
//	    idsWords u16 | cntsWords u16 | basesWords u16 |
//	    maxTF u32 | minDocLen u32 | payloadRelOff u32 | posWords u32 | payloadCRC u32
//	  packed block payloads: [ids | cnts | bases | pos] (little-endian uint32 words)
//	Term directory (at dirOff, nTerms * 24 bytes, sorted by hash):
//	  hash u64 | termMetaOff u64 | docFreq u32 | nBlocks u32
//	  When nBlocks == streamTermInlineHapax (bit 31 set, docFreq == 1, and
//	  footer flags carry streamFileFlagInlineHapax), the term is a single-doc,
//	  single-occurrence hapax whose (docID, pos) fits in u32+u32: 0 bytes are
//	  written in the posting section and termMetaOff packs
//	  uint64(docID) | (uint64(pos) << 32).
//	Doc-length table (at docLenOff):
//	  count u32 | mode u8 (0=contiguous u64 base + []uint32, 1=sorted []u64 ids + []uint32 lens)
//	CompactDict (at dictOff):
//	  nDict u32 | hashes[nDict] u64 | offsets[nDict+1] u32 | arenaBytes
//	Footer (64 bytes at size-64):
//	  magic "tinF" (4) | version u32 (=1) | flags u32 | minDocLen u32
//	  nDocs u64 | tokens u64 | nTerms u32
//	  dirOff u64 | docLenOff u64 | dictOff u64
//	  fileCRC32C u32 (Castagnoli CRC32C over [0 : size-4])
//
// The sections tile [0, size-64) exactly, in that order; a reader rejects any
// gap, overlap, or trailing byte. The directory follows the postings so a
// writer never buffers a term's blocks beyond the one it is encoding.
const (
	streamMagic       = "tinF"
	streamVersion     = 1
	streamFooterSize  = 64
	streamTermDirSize = 24
	streamBlkHdrSize  = 40
	streamCRCSize     = 4

	streamFileFlagHasPositions = 1 << 0
	streamFileFlagInlineHapax  = 1 << 1
	streamFileFlagsKnown       = streamFileFlagHasPositions | streamFileFlagInlineHapax

	streamBlkFlagHasPos = 1 << 0

	// streamTermInlineHapax is stored in streamTermEntry.nBlocks (exact bit 31)
	// for df==1, occ==1 terms whose (docID, pos) fit in u32+u32.
	streamTermInlineHapax = uint32(1) << 31

	// streamWriteChunk bounds the writer's staging between CRC updates and
	// writes of the directory, doc-length, and dictionary sections.
	streamWriteChunk = 32 << 10
)

var (
	streamCRCTable = crc32.MakeTable(crc32.Castagnoli)

	sealedReadScratchPool = sync.Pool{
		New: func() any { return &SealedReadScratch{} },
	}

	streamCRCBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, 32*1024)
			return &b
		},
	}
)

// CompactDict is a pointer-free, GC-invisible term dictionary backed by three
// flat value slices: sorted hashes, byte offsets, and a single byte arena.
type CompactDict struct {
	Hashes  []uint64
	Offsets []uint32
	Arena   []byte
}

// Len returns the number of terms in the dictionary.
func (d *CompactDict) Len() int { return len(d.Hashes) }

// Lookup returns the folded spelling bytes for hash, or nil if absent.
func (d *CompactDict) Lookup(hash uint64) []byte {
	lo, hi := 0, len(d.Hashes)
	for lo < hi {
		m := lo + (hi-lo)/2
		if d.Hashes[m] < hash {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo < len(d.Hashes) && d.Hashes[lo] == hash {
		return d.Arena[d.Offsets[lo]:d.Offsets[lo+1]]
	}
	return nil
}

// RAMBytes returns the approximate heap footprint of the dictionary.
func (d *CompactDict) RAMBytes() uint64 {
	return uint64(len(d.Hashes))*8 + uint64(len(d.Offsets))*4 + uint64(len(d.Arena))
}

// StreamStats records block-level I/O and pruning statistics for a streaming
// query over SealedReader.
type StreamStats struct {
	BlocksTotal   int
	BlocksRead    int
	BlocksSkipped int
	BytesRead     int64
}

type streamTermMeta struct {
	termMetaOff uint64
	docFreq     uint32
	nBlocks     uint32
}

type streamTermEntry struct {
	hash        uint64
	termMetaOff uint64
	docFreq     uint32
	nBlocks     uint32
}

func makeInlineHapaxEntry(hash uint64, doc DocID, pos uint32) streamTermEntry {
	return streamTermEntry{
		hash:        hash,
		termMetaOff: uint64(uint32(doc)) | (uint64(pos) << 32),
		docFreq:     1,
		nBlocks:     streamTermInlineHapax,
	}
}

func (e streamTermEntry) isInlineHapax() bool {
	return e.nBlocks == streamTermInlineHapax
}

func (e streamTermEntry) inlineDocID() DocID {
	return DocID(uint32(e.termMetaOff))
}

func (e streamTermEntry) inlinePos() uint32 {
	return uint32(e.termMetaOff >> 32)
}

type streamBlockHeader struct {
	firstDocID    uint64
	rows          uint8
	idW           uint8
	cntW          uint8
	baseW         uint8
	posW          uint8
	flags         uint8
	idsWords      uint16
	cntsWords     uint16
	basesWords    uint16
	maxTF         uint32
	minDocLen     uint32
	payloadRelOff uint32
	posWords      uint32
	payloadCRC    uint32
}

// SealedReadScratch holds reusable, pointer-free staging buffers for
// zero-allocation streaming queries against a SealedReader.
type SealedReadScratch struct {
	hdrBytes []byte
	blkHdrs  []streamBlockHeader
	rawBytes []byte
	words    []uint32
	deltas   [sealedBlockRows]uint32
	cnts     [sealedBlockRows]uint32
	ids      [sealedBlockRows]DocID
	tf       []float64
	dl       []float64
	sc       []float64
	heap     []Scored
	// Pointer-free flat multi-term WAND / AND staging.
	wandHdrs []streamBlockHeader
	wandCurs []streamWandCursor
	andKids  []Query
	kidDF    []int
	// Phrase staging shared by TopKPhrase and the generic phrase leaf: one
	// positional cache per distinct alternative, plus candidate, slot,
	// and position lanes.
	posCaches  []streamPosTermCache
	phHashes   []uint64
	phIndex    map[uint64]int32
	phAlt      []int32
	phAltOff   []int32
	phCands    []DocID
	phSlotDocs []DocID
	phMatched  []DocID
	phLists    [][]uint32
	phSlots    []uint32
	phStage    []uint32
	// spanCache decodes one term's positional blocks for span leaves.
	spanCache streamPosTermCache
	// qs is the generic evaluators' staging and src the per-query source
	// view binding this scratch to a reader (sealed_source.go).
	qs  queryScratch
	src sealedSource
	// lay stages a layered query (layered.go): its source views and the
	// delta layer's runs before they merge with the base layer's.
	lay layeredScratch
}

type streamWandCursor struct {
	kidIdx   int
	hdrStart int
	hdrLen   int
	idfV     float64
	boost    float64
	avg      float64
	blk      int
	wrow     int
	nRows    int
	loaded   int // block index currently unpacked into ids/cnts, or -1
	doc      DocID
	ub       float64
	blkEnd   DocID
	ids      [sealedBlockRows]DocID
	cnts     [sealedBlockRows]uint32
	payBase  uint64
}

// OpenSealedOptions configures OpenSealedAtWithOptions.
type OpenSealedOptions struct {
	// SkipFileCRC skips the full-file CRC32C scan during open. Only set this
	// when the caller has already verified the exact bytes (for example,
	// immediately after writing a fresh .tinF stream whose footer CRC was
	// computed during the write pass). Structural footer, directory,
	// doc-length, and dictionary validation and per-block payloadCRC
	// verification on every ReadAt always remain active.
	SkipFileCRC bool
}

// SealedReader queries a serialized streaming .tinF index directly via
// io.ReaderAt without loading posting lists into RAM. All query methods are
// safe for concurrent use by multiple goroutines.
type SealedReader struct {
	r                io.ReaderAt
	size             int64
	postEnd          uint64 // term directory offset: bounds every block read
	nDocs            uint64
	tokens           uint64
	minDocLen        uint32
	hasPositions     bool
	dictSharedHashes bool // true when dict.Hashes aliases termHashes
	termHashes       []uint64
	termMeta         []streamTermMeta
	dict             CompactDict

	// Compact pointer-free doc-length table.
	lenContig bool
	lenBase   uint64
	lenIDs    []uint64 // nil when lenContig == true
	lenVals   []uint32
}

func borrowScratch(scratch *SealedReadScratch) (*SealedReadScratch, bool) {
	if scratch != nil {
		return scratch, false
	}
	return sealedReadScratchPool.Get().(*SealedReadScratch), true
}

func releaseScratch(scratch *SealedReadScratch, pooled bool) {
	if pooled && scratch != nil {
		sealedReadScratchPool.Put(scratch)
	}
}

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
	sw.crc = crc32.Update(sw.crc, streamCRCTable, sw.buf)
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
				sw.crc = crc32.Update(sw.crc, streamCRCTable, p)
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
	termHashes := make([]uint64, 0, len(ix.postIdx))
	for h, idx := range ix.postIdx {
		if ix.postHdrs[idx].docCount() > 0 {
			termHashes = append(termHashes, h)
		}
	}
	slices.Sort(termHashes)
	if uint64(len(termHashes)) > math.MaxUint32 {
		return 0, fmt.Errorf("tin stream: %d terms exceed the directory", len(termHashes))
	}

	sw := &streamWriter{w: w, buf: make([]byte, 0, streamWriteChunk)}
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
					payCRC = crc32.Checksum(payload[idCntStart:], streamCRCTable)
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

	docIDs := make([]DocID, 0, len(ix.docs))
	for id := range ix.docs {
		docIDs = append(docIDs, id)
	}
	slices.Sort(docIDs)
	docLens := make([]uint32, len(docIDs))
	for i, id := range docIDs {
		docLens[i] = ix.docs[id].length
	}
	// Only posted spellings: Remove keeps a removed term's spelling, but
	// a fresh index over the same documents would not hold it.
	dictHashes := make([]uint64, 0, len(ix.dict))
	for h := range ix.dict {
		if ix.posted(h) {
			dictHashes = append(dictHashes, h)
		}
	}
	slices.Sort(dictHashes)
	return writeStreamTail(sw, w, entries, docIDs, docLens, dictHashes, func(h uint64) []byte {
		sp := ix.dict[h]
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
			payCRC = crc32.Checksum(payload[idCntStart:], streamCRCTable)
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

// writeStreamTail writes the term directory, the doc-length table (docIDs
// ascending with their lengths), the dictionary (dictHashes ascending,
// spelling resolving each), and the footer with its file CRC, returning the
// stream's total size.
func writeStreamTail(
	sw *streamWriter,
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

func verifyStreamFileCRC(r io.ReaderAt, size int64) error {
	payloadLen := size - streamCRCSize
	var wantBuf [streamCRCSize]byte
	if _, err := r.ReadAt(wantBuf[:], payloadLen); err != nil {
		return fmt.Errorf("tin stream: read crc: %w", err)
	}
	wantCRC := binary.LittleEndian.Uint32(wantBuf[:])

	bufPtr := streamCRCBufPool.Get().(*[]byte)
	buf := *bufPtr
	defer streamCRCBufPool.Put(bufPtr)

	var gotCRC uint32
	var off int64
	for off < payloadLen {
		chunk := payloadLen - off
		if chunk > int64(len(buf)) {
			chunk = int64(len(buf))
		}
		n, err := r.ReadAt(buf[:chunk], off)
		if n > 0 {
			gotCRC = crc32.Update(gotCRC, streamCRCTable, buf[:n])
			off += int64(n)
		}
		if err != nil && err != io.EOF {
			return fmt.Errorf("tin stream: read for crc: %w", err)
		}
		if n == 0 {
			return fmt.Errorf("tin stream: short read during crc verification")
		}
	}
	if gotCRC != wantCRC {
		return fmt.Errorf("tin stream: crc32c mismatch (got %#08x, want %#08x)", gotCRC, wantCRC)
	}
	return nil
}

func readAtFull(r io.ReaderAt, dst []byte, off int64) error {
	for len(dst) > 0 {
		n, err := r.ReadAt(dst, off)
		dst = dst[n:]
		off += int64(n)
		if len(dst) == 0 {
			return nil
		}
		if err != nil {
			if err == io.EOF {
				return io.ErrUnexpectedEOF
			}
			return err
		}
		if n == 0 {
			return io.ErrUnexpectedEOF
		}
	}
	return nil
}

// streamSectionReader streams contiguous metadata sections [off, end) through
// a single pooled 32 KiB buffer, avoiding large transient heap allocations
// (dirBuf, dlBuf, dictBuf) during OpenSealedAt.
type streamSectionReader struct {
	r    io.ReaderAt
	off  int64
	end  int64
	buf  []byte
	pos  int
	fill int
}

func (s *streamSectionReader) refill(need int) error {
	rem := s.fill - s.pos
	if rem > 0 {
		copy(s.buf, s.buf[s.pos:s.fill])
	}
	s.pos = 0
	s.fill = rem
	for s.fill < need {
		avail := s.end - s.off
		if avail <= 0 {
			return io.ErrUnexpectedEOF
		}
		want := len(s.buf) - s.fill
		if int64(want) > avail {
			want = int(avail)
		}
		n, err := s.r.ReadAt(s.buf[s.fill:s.fill+want], s.off)
		s.fill += n
		s.off += int64(n)
		if s.fill >= need {
			return nil
		}
		if err != nil {
			if err == io.EOF {
				return io.ErrUnexpectedEOF
			}
			return err
		}
		if n == 0 {
			return io.ErrUnexpectedEOF
		}
	}
	return nil
}

func (s *streamSectionReader) u8() (byte, error) {
	if s.fill-s.pos < 1 {
		if err := s.refill(1); err != nil {
			return 0, err
		}
	}
	v := s.buf[s.pos]
	s.pos++
	return v, nil
}

func (s *streamSectionReader) u32() (uint32, error) {
	if s.fill-s.pos < 4 {
		if err := s.refill(4); err != nil {
			return 0, err
		}
	}
	v := binary.LittleEndian.Uint32(s.buf[s.pos : s.pos+4])
	s.pos += 4
	return v, nil
}

func (s *streamSectionReader) u64() (uint64, error) {
	if s.fill-s.pos < 8 {
		if err := s.refill(8); err != nil {
			return 0, err
		}
	}
	v := binary.LittleEndian.Uint64(s.buf[s.pos : s.pos+8])
	s.pos += 8
	return v, nil
}

func (s *streamSectionReader) readBytes(dst []byte) error {
	if len(dst) == 0 {
		return nil
	}
	if rem := s.fill - s.pos; rem > 0 {
		n := copy(dst, s.buf[s.pos:s.fill])
		s.pos += n
		dst = dst[n:]
		if len(dst) == 0 {
			return nil
		}
	}
	if int64(len(dst)) > s.end-s.off {
		return io.ErrUnexpectedEOF
	}
	if err := readAtFull(s.r, dst, s.off); err != nil {
		return err
	}
	s.off += int64(len(dst))
	return nil
}

// OpenSealedAt opens a streaming .tinF index backed by r, verifying its
// CRC32C integrity checksum while retaining ONLY the footer fields, term
// directory, doc-length table, and CompactDict in RAM (0 posting bytes
// retained in heap). The footer is read first; its section offsets must tile
// the file exactly, so a corrupt offset fails closed before any section read.
func OpenSealedAt(r io.ReaderAt, size int64) (*SealedReader, error) {
	return OpenSealedAtWithOptions(r, size, OpenSealedOptions{})
}

// OpenSealedAtWithOptions opens a streaming .tinF index backed by r with
// explicit options. With a zero OpenSealedOptions it is identical to OpenSealedAt.
func OpenSealedAtWithOptions(r io.ReaderAt, size int64, opts OpenSealedOptions) (*SealedReader, error) {
	if r == nil || size < streamFooterSize {
		return nil, fmt.Errorf("tin stream: truncated file")
	}
	if !opts.SkipFileCRC {
		if err := verifyStreamFileCRC(r, size); err != nil {
			return nil, err
		}
	}
	footerOff := uint64(size - streamFooterSize)

	var ft [streamFooterSize]byte
	if err := readAtFull(r, ft[:], int64(footerOff)); err != nil {
		return nil, fmt.Errorf("tin stream: read footer: %w", err)
	}
	if string(ft[0:4]) != streamMagic {
		return nil, fmt.Errorf("tin stream: bad magic")
	}
	if ver := binary.LittleEndian.Uint32(ft[4:8]); ver != streamVersion {
		return nil, fmt.Errorf("tin stream: unsupported version %d", ver)
	}
	fileFlags := binary.LittleEndian.Uint32(ft[8:12])
	if fileFlags&^streamFileFlagsKnown != 0 {
		return nil, fmt.Errorf("tin stream: unsupported file flags %#x", fileFlags)
	}
	minDocLen := binary.LittleEndian.Uint32(ft[12:16])
	nDocs := binary.LittleEndian.Uint64(ft[16:24])
	tokens := binary.LittleEndian.Uint64(ft[24:32])
	nTerms := binary.LittleEndian.Uint32(ft[32:36])
	dirOff := binary.LittleEndian.Uint64(ft[36:44])
	docLenOff := binary.LittleEndian.Uint64(ft[44:52])
	dictOff := binary.LittleEndian.Uint64(ft[52:60])

	if dirOff > docLenOff || docLenOff > dictOff || dictOff > footerOff {
		return nil, fmt.Errorf("tin stream: corrupt section offsets")
	}
	dirSize := uint64(nTerms) * streamTermDirSize
	if dirSize != docLenOff-dirOff || dirSize > uint64(math.MaxInt) {
		return nil, fmt.Errorf("tin stream: corrupt term directory")
	}
	docLenSize := dictOff - docLenOff
	dictSize := footerOff - dictOff
	if docLenSize > uint64(math.MaxInt) || dictSize > uint64(math.MaxInt) {
		return nil, fmt.Errorf("tin stream: section exceeds addressable memory")
	}
	if docLenSize < 5 {
		return nil, fmt.Errorf("tin stream: truncated doc-length table")
	}
	if dictSize < 4 {
		return nil, fmt.Errorf("tin stream: truncated dict")
	}

	sr := &SealedReader{
		r:            r,
		size:         size,
		postEnd:      dirOff,
		nDocs:        nDocs,
		tokens:       tokens,
		minDocLen:    minDocLen,
		hasPositions: fileFlags&streamFileFlagHasPositions != 0,
		termHashes:   make([]uint64, nTerms),
		termMeta:     make([]streamTermMeta, nTerms),
	}

	bufPtr := streamCRCBufPool.Get().(*[]byte)
	defer streamCRCBufPool.Put(bufPtr)
	sec := streamSectionReader{
		r:   r,
		off: int64(dirOff),
		end: int64(footerOff),
		buf: *bufPtr,
	}

	// Read term directory in SoA layout; every out-of-line term's block headers
	// lie in the posting region before dirOff, while inline hapax terms carry
	// (docID, pos) directly inside termMetaOff with 0 posting-section bytes.
	allowInline := fileFlags&streamFileFlagInlineHapax != 0
	termHashes := sr.termHashes
	termMeta := sr.termMeta
	for i := uint32(0); i < nTerms; {
		if sec.fill-sec.pos < streamTermDirSize {
			if err := sec.refill(streamTermDirSize); err != nil {
				return nil, fmt.Errorf("tin stream: read term dir: %w", err)
			}
		}
		avail := uint32((sec.fill - sec.pos) / streamTermDirSize)
		if rem := nTerms - i; avail > rem {
			avail = rem
		}
		b := sec.buf[sec.pos : sec.pos+int(avail)*streamTermDirSize]
		sec.pos += int(avail) * streamTermDirSize
		for k := uint32(0); k < avail; k++ {
			o := int(k) * streamTermDirSize
			h := binary.LittleEndian.Uint64(b[o : o+8])
			metaOff := binary.LittleEndian.Uint64(b[o+8 : o+16])
			df := binary.LittleEndian.Uint32(b[o+16 : o+20])
			nb := binary.LittleEndian.Uint32(b[o+20 : o+24])
			if i > 0 && h <= termHashes[i-1] {
				return nil, fmt.Errorf("tin stream: unsorted term directory at entry %d", i)
			}
			if nb == streamTermInlineHapax {
				if !allowInline {
					return nil, fmt.Errorf("tin stream: inline hapax entry %d without feature flag", i)
				}
				if df != 1 {
					return nil, fmt.Errorf("tin stream: inline hapax entry %d has docFreq %d", i, df)
				}
			} else {
				if nb&streamTermInlineHapax != 0 {
					return nil, fmt.Errorf("tin stream: corrupt term entry %d flags", i)
				}
				hdrBytes := uint64(nb) * streamBlkHdrSize
				if metaOff > dirOff || hdrBytes > dirOff-metaOff || hdrBytes > uint64(math.MaxInt) {
					return nil, fmt.Errorf("tin stream: corrupt term entry %d bounds", i)
				}
			}
			termHashes[i] = h
			termMeta[i] = streamTermMeta{
				termMetaOff: metaOff,
				docFreq:     df,
				nBlocks:     nb,
			}
			i++
		}
	}

	// Read doc-length table.
	dlCount, err := sec.u32()
	if err != nil {
		return nil, fmt.Errorf("tin stream: read doc lengths: %w", err)
	}
	mode, err := sec.u8()
	if err != nil {
		return nil, fmt.Errorf("tin stream: read doc lengths: %w", err)
	}
	if mode == 0 {
		if docLenSize != 13+uint64(dlCount)*4 {
			return nil, fmt.Errorf("tin stream: truncated contiguous doc lengths")
		}
		sr.lenContig = true
		sr.lenBase, err = sec.u64()
		if err != nil {
			return nil, fmt.Errorf("tin stream: read doc lengths: %w", err)
		}
		lenVals := make([]uint32, dlCount)
		for i := uint32(0); i < dlCount; {
			if sec.fill-sec.pos < 4 {
				if err := sec.refill(4); err != nil {
					return nil, fmt.Errorf("tin stream: read doc lengths: %w", err)
				}
			}
			avail := uint32((sec.fill - sec.pos) / 4)
			if rem := dlCount - i; avail > rem {
				avail = rem
			}
			b := sec.buf[sec.pos : sec.pos+int(avail)*4]
			sec.pos += int(avail) * 4
			for k := uint32(0); k < avail; k++ {
				lenVals[i] = binary.LittleEndian.Uint32(b[k*4 : k*4+4])
				i++
			}
		}
		sr.lenVals = lenVals
	} else if mode == 1 {
		if docLenSize != 5+uint64(dlCount)*12 {
			return nil, fmt.Errorf("tin stream: truncated sparse doc lengths")
		}
		sr.lenContig = false
		lenIDs := make([]uint64, dlCount)
		lenVals := make([]uint32, dlCount)
		for i := uint32(0); i < dlCount; {
			if sec.fill-sec.pos < 8 {
				if err := sec.refill(8); err != nil {
					return nil, fmt.Errorf("tin stream: read doc lengths: %w", err)
				}
			}
			avail := uint32((sec.fill - sec.pos) / 8)
			if rem := dlCount - i; avail > rem {
				avail = rem
			}
			b := sec.buf[sec.pos : sec.pos+int(avail)*8]
			sec.pos += int(avail) * 8
			for k := uint32(0); k < avail; k++ {
				id := binary.LittleEndian.Uint64(b[k*8 : k*8+8])
				if i > 0 && id <= lenIDs[i-1] {
					return nil, fmt.Errorf("tin stream: unsorted sparse doc-length IDs at %d", i)
				}
				lenIDs[i] = id
				i++
			}
		}
		for i := uint32(0); i < dlCount; {
			if sec.fill-sec.pos < 4 {
				if err := sec.refill(4); err != nil {
					return nil, fmt.Errorf("tin stream: read doc lengths: %w", err)
				}
			}
			avail := uint32((sec.fill - sec.pos) / 4)
			if rem := dlCount - i; avail > rem {
				avail = rem
			}
			b := sec.buf[sec.pos : sec.pos+int(avail)*4]
			sec.pos += int(avail) * 4
			for k := uint32(0); k < avail; k++ {
				lenVals[i] = binary.LittleEndian.Uint32(b[k*4 : k*4+4])
				i++
			}
		}
		sr.lenIDs = lenIDs
		sr.lenVals = lenVals
	} else {
		return nil, fmt.Errorf("tin stream: bad doc-length mode %d", mode)
	}

	// Validate inline hapax entries against the doc-length table.
	if allowInline {
		hasPos := sr.hasPositions
		if sr.lenContig {
			lenBase := sr.lenBase
			lenVals := sr.lenVals
			nVals := uint64(len(lenVals))
			for i := range termMeta {
				m := &termMeta[i]
				if m.nBlocks != streamTermInlineHapax {
					continue
				}
				docU := uint64(uint32(m.termMetaOff))
				if docU < lenBase || docU-lenBase >= nVals {
					return nil, fmt.Errorf("tin stream: inline hapax entry %d references unknown doc %d", i, docU)
				}
				if hasPos {
					pos := uint32(m.termMetaOff >> 32)
					if docLen := lenVals[docU-lenBase]; pos >= docLen {
						return nil, fmt.Errorf("tin stream: inline hapax entry %d pos %d >= docLen %d", i, pos, docLen)
					}
				}
			}
		} else {
			for i := range termMeta {
				m := &termMeta[i]
				if m.nBlocks != streamTermInlineHapax {
					continue
				}
				doc := DocID(uint32(m.termMetaOff))
				docLen, ok := sr.docLen(doc)
				if !ok {
					return nil, fmt.Errorf("tin stream: inline hapax entry %d references unknown doc %d", i, doc)
				}
				if hasPos {
					pos := uint32(m.termMetaOff >> 32)
					if pos >= docLen {
						return nil, fmt.Errorf("tin stream: inline hapax entry %d pos %d >= docLen %d", i, pos, docLen)
					}
				}
			}
		}
	}

	// Read pointer-free CompactDict directly without a full-section dictBuf
	// copy, sharing sr.termHashes when the dictionary hashes match identically
	// (the 100% common case for every writer).
	nDict, err := sec.u32()
	if err != nil {
		return nil, fmt.Errorf("tin stream: read dict: %w", err)
	}
	need := 4 + uint64(nDict)*8 + (uint64(nDict)+1)*4
	if need > dictSize {
		return nil, fmt.Errorf("tin stream: corrupt dict header")
	}
	if nDict == nTerms {
		shared := true
		for i := uint32(0); i < nDict; {
			if sec.fill-sec.pos < 8 {
				if err := sec.refill(8); err != nil {
					return nil, fmt.Errorf("tin stream: read dict: %w", err)
				}
			}
			avail := uint32((sec.fill - sec.pos) / 8)
			if rem := nDict - i; avail > rem {
				avail = rem
			}
			b := sec.buf[sec.pos : sec.pos+int(avail)*8]
			sec.pos += int(avail) * 8
			for k := uint32(0); k < avail; k++ {
				h := binary.LittleEndian.Uint64(b[k*8 : k*8+8])
				if shared {
					if h != termHashes[i] {
						if i > 0 && h <= termHashes[i-1] {
							return nil, fmt.Errorf("tin stream: unsorted dict hashes at %d", i)
						}
						shared = false
						sr.dict.Hashes = make([]uint64, nDict)
						copy(sr.dict.Hashes[:i], termHashes[:i])
						sr.dict.Hashes[i] = h
					}
				} else {
					if i > 0 && h <= sr.dict.Hashes[i-1] {
						return nil, fmt.Errorf("tin stream: unsorted dict hashes at %d", i)
					}
					sr.dict.Hashes[i] = h
				}
				i++
			}
		}
		if shared {
			sr.dict.Hashes = termHashes
			sr.dictSharedHashes = true
		}
	} else {
		dictHashes := make([]uint64, nDict)
		for i := uint32(0); i < nDict; {
			if sec.fill-sec.pos < 8 {
				if err := sec.refill(8); err != nil {
					return nil, fmt.Errorf("tin stream: read dict: %w", err)
				}
			}
			avail := uint32((sec.fill - sec.pos) / 8)
			if rem := nDict - i; avail > rem {
				avail = rem
			}
			b := sec.buf[sec.pos : sec.pos+int(avail)*8]
			sec.pos += int(avail) * 8
			for k := uint32(0); k < avail; k++ {
				h := binary.LittleEndian.Uint64(b[k*8 : k*8+8])
				if i > 0 && h <= dictHashes[i-1] {
					return nil, fmt.Errorf("tin stream: unsorted dict hashes at %d", i)
				}
				dictHashes[i] = h
				i++
			}
		}
		sr.dict.Hashes = dictHashes
	}
	nOff := uint64(nDict) + 1
	dictOffsets := make([]uint32, nOff)
	for i := uint64(0); i < nOff; {
		if sec.fill-sec.pos < 4 {
			if err := sec.refill(4); err != nil {
				return nil, fmt.Errorf("tin stream: read dict: %w", err)
			}
		}
		avail := uint64((sec.fill - sec.pos) / 4)
		if rem := nOff - i; avail > rem {
			avail = rem
		}
		b := sec.buf[sec.pos : sec.pos+int(avail)*4]
		sec.pos += int(avail) * 4
		for k := uint64(0); k < avail; k++ {
			v := binary.LittleEndian.Uint32(b[k*4 : k*4+4])
			if i > 0 && v < dictOffsets[i-1] {
				return nil, fmt.Errorf("tin stream: non-monotonic dict offsets")
			}
			dictOffsets[i] = v
			i++
		}
	}
	sr.dict.Offsets = dictOffsets
	arenaLen := dictSize - need
	if sr.dict.Offsets[0] != 0 || uint64(sr.dict.Offsets[nDict]) != arenaLen {
		return nil, fmt.Errorf("tin stream: corrupt dict offsets")
	}
	sr.dict.Arena = make([]byte, arenaLen)
	if err := sec.readBytes(sr.dict.Arena); err != nil {
		return nil, fmt.Errorf("tin stream: read dict arena: %w", err)
	}

	return sr, nil
}

// Docs returns the indexed document count.
func (sr *SealedReader) Docs() uint64 { return sr.nDocs }

// Tokens returns the total indexed token count.
func (sr *SealedReader) Tokens() uint64 { return sr.tokens }

// HasPositions reports whether the backing .tinF stream includes positional
// streams (bases + pos) for phrase evaluation and full index materialization.
func (sr *SealedReader) HasPositions() bool { return sr.hasPositions }

// GlobalStats returns (docCount, totalTokens) in O(1) directly from the
// resident header without touching postings.
func (sr *SealedReader) GlobalStats() (docCount uint64, totalTokens uint64) {
	return sr.nDocs, sr.tokens
}

// TermStats returns the document frequency for term and whether it exists in
// O(log V) directly from the resident term directory without reading postings.
func (sr *SealedReader) TermStats(term uint64) (df uint64, ok bool) {
	if e, found := sr.findTerm(term); found {
		return uint64(e.docFreq), true
	}
	return 0, false
}

// CollectShardStatsFromSealed populates dst with corpus and per-term DF stats
// directly from sr's resident metadata (zero posting I/O).
func CollectShardStatsFromSealed(shardID uint32, sr *SealedReader, terms []uint64, dst *ShardStats) {
	dst.Reset(shardID)
	if sr == nil {
		return
	}
	dst.DocCount = sr.nDocs
	dst.TotalDocLen = sr.tokens
	dst.TermDFs = extendN(dst.TermDFs[:0], len(terms))
	for i, t := range terms {
		df, _ := sr.TermStats(t)
		dst.TermDFs[i] = TermDF{Term: t, DF: df}
	}
}

// AvgDocLen returns the average document length.
func (sr *SealedReader) AvgDocLen() float64 {
	if sr.nDocs == 0 {
		return 0
	}
	return float64(sr.tokens) / float64(sr.nDocs)
}

// Dict returns the pointer-free CompactDict.
func (sr *SealedReader) Dict() *CompactDict { return &sr.dict }

// RAMBytes reports the exact resident memory footprint of SealedReader
// (term directory + doc lengths + compact dictionary; 0 posting bytes!).
func (sr *SealedReader) RAMBytes() uint64 {
	const streamTermMetaMemSize = 16
	n := uint64(len(sr.termHashes))*8 +
		uint64(len(sr.termMeta))*streamTermMetaMemSize +
		uint64(len(sr.lenIDs))*8 +
		uint64(len(sr.lenVals))*4 +
		uint64(len(sr.dict.Offsets))*4 +
		uint64(len(sr.dict.Arena))
	if !sr.dictSharedHashes {
		n += uint64(len(sr.dict.Hashes)) * 8
	}
	return n
}

// FileSize returns the total serialized .tinF size in bytes.
func (sr *SealedReader) FileSize() int64 { return sr.size }

// DocFreq returns the document frequency for term, or 0 if absent.
func (sr *SealedReader) DocFreq(term uint64) uint32 {
	if e, ok := sr.findTerm(term); ok {
		return e.docFreq
	}
	return 0
}

// ParseTINQL compiles a TINQL query string against sr's resident CompactDict,
// supporting exact terms, prefixes, wildcards, fuzzy, ranges, MATCHES,
// boolean operators, and phrases without loading postings into RAM.
func (sr *SealedReader) ParseTINQL(input string) (Query, error) {
	return parseTINQLWithDict(sr, input)
}

// ParseNaturalQuery builds a BM25 OR query from free-text input using the
// standard TIN tokenizer, matching Index.ParseNaturalQuery under AnalyzerDefault.
func (sr *SealedReader) ParseNaturalQuery(text string) Query {
	return parseNaturalDefault(text)
}

func parseNaturalDefault(text string) Query {
	var kids []Query
	scanString(text, func(h uint64, _ uint32) {
		kids = append(kids, Query{Op: OpTerm, Term: h})
	})
	switch len(kids) {
	case 0:
		return Query{Op: OpOr}
	case 1:
		return kids[0]
	default:
		return Query{Op: OpOr, Kids: kids}
	}
}

func (sr *SealedReader) dictLookup(term uint64) (string, bool) {
	if sr.dictSharedHashes {
		i, ok := sr.findTermIndex(term)
		if !ok || sr.termMeta[i].docFreq == 0 {
			return "", false
		}
		return string(sr.dict.Arena[sr.dict.Offsets[i]:sr.dict.Offsets[i+1]]), true
	}
	b := sr.dict.Lookup(term)
	if b == nil || !sr.posted(term) {
		return "", false
	}
	return string(b), true
}

func (sr *SealedReader) dictPostedAt(i int, hash uint64) bool {
	if sr.dictSharedHashes {
		return sr.termMeta[i].docFreq > 0
	}
	return sr.posted(hash)
}

func (sr *SealedReader) posted(hash uint64) bool {
	e, ok := sr.findTerm(hash)
	return ok && e.docFreq > 0
}

func (sr *SealedReader) expandWildcard(folded string) ([]uint64, error) {
	re, err := globToRegexp(folded)
	if err != nil {
		return nil, err
	}
	return sr.expandRegexp(re)
}

func (sr *SealedReader) expandRegexp(re *regexp.Regexp) ([]uint64, error) {
	type matched struct {
		idx  uint32
		hash uint64
	}
	var hitsBuf [16]matched
	hits := hitsBuf[:0]
	for i, h := range sr.dict.Hashes {
		sp := sr.dict.Arena[sr.dict.Offsets[i]:sr.dict.Offsets[i+1]]
		if re.Match(sp) && sr.dictPostedAt(i, h) {
			if len(hits) >= MaxPatternExpansionTerms {
				return nil, ErrPatternExpansionLimit
			}
			hits = append(hits, matched{idx: uint32(i), hash: h})
		}
	}
	slices.SortFunc(hits, func(a, b matched) int {
		sa := sr.dict.Arena[sr.dict.Offsets[a.idx]:sr.dict.Offsets[a.idx+1]]
		sb := sr.dict.Arena[sr.dict.Offsets[b.idx]:sr.dict.Offsets[b.idx+1]]
		return bytes.Compare(sa, sb)
	})
	out := make([]uint64, len(hits))
	for i, m := range hits {
		out[i] = m.hash
	}
	return out, nil
}

func (sr *SealedReader) expandFuzzy(spell string, prefix, dist int) []uint64 {
	if prefix > len(spell) {
		prefix = len(spell)
	}
	var dpBuf [128]int
	var prev, cur []int
	need := len(spell) + 1
	if need*2 <= len(dpBuf) {
		prev = dpBuf[:need]
		cur = dpBuf[need : need*2]
	} else {
		prev = make([]int, need)
		cur = make([]int, need)
	}
	type matched struct {
		idx  uint32
		hash uint64
	}
	var hitsBuf [16]matched
	hits := hitsBuf[:0]
	spellPrefix := spell[:prefix]
	for i, h := range sr.dict.Hashes {
		sp := sr.dict.Arena[sr.dict.Offsets[i]:sr.dict.Offsets[i+1]]
		if len(sp) < prefix || !equalBytesString(sp[:prefix], spellPrefix) {
			continue
		}
		if d := len(sp) - len(spell); d < -dist || d > dist {
			continue
		}
		if levenshteinBoundedBytes(spell, sp, dist, prev, cur) <= dist && sr.dictPostedAt(i, h) {
			hits = append(hits, matched{idx: uint32(i), hash: h})
		}
	}
	slices.SortFunc(hits, func(a, b matched) int {
		sa := sr.dict.Arena[sr.dict.Offsets[a.idx]:sr.dict.Offsets[a.idx+1]]
		sb := sr.dict.Arena[sr.dict.Offsets[b.idx]:sr.dict.Offsets[b.idx+1]]
		return bytes.Compare(sa, sb)
	})
	out := make([]uint64, len(hits))
	for i, m := range hits {
		out[i] = m.hash
	}
	return out
}

func (sr *SealedReader) expandRange(lo, hi *string) []uint64 {
	type matched struct {
		idx  uint32
		hash uint64
	}
	var hitsBuf [16]matched
	hits := hitsBuf[:0]
	for i, h := range sr.dict.Hashes {
		sp := sr.dict.Arena[sr.dict.Offsets[i]:sr.dict.Offsets[i+1]]
		if lo != nil && compareBytesString(sp, *lo) < 0 {
			continue
		}
		if hi != nil && compareBytesString(sp, *hi) > 0 {
			continue
		}
		if sr.dictPostedAt(i, h) {
			hits = append(hits, matched{idx: uint32(i), hash: h})
		}
	}
	slices.SortFunc(hits, func(a, b matched) int {
		sa := sr.dict.Arena[sr.dict.Offsets[a.idx]:sr.dict.Offsets[a.idx+1]]
		sb := sr.dict.Arena[sr.dict.Offsets[b.idx]:sr.dict.Offsets[b.idx+1]]
		return bytes.Compare(sa, sb)
	})
	out := make([]uint64, len(hits))
	for i, m := range hits {
		out[i] = m.hash
	}
	return out
}

func (sr *SealedReader) findTermIndex(term uint64) (int, bool) {
	hashes := sr.termHashes
	lo, hi := 0, len(hashes)
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if hashes[m] < term {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo < len(hashes) && hashes[lo] == term {
		return lo, true
	}
	return -1, false
}

func (sr *SealedReader) termEntryAt(i int) streamTermEntry {
	m := sr.termMeta[i]
	return streamTermEntry{
		hash:        sr.termHashes[i],
		termMetaOff: m.termMetaOff,
		docFreq:     m.docFreq,
		nBlocks:     m.nBlocks,
	}
}

func (sr *SealedReader) findTerm(term uint64) (streamTermEntry, bool) {
	if i, ok := sr.findTermIndex(term); ok {
		return sr.termEntryAt(i), true
	}
	return streamTermEntry{}, false
}

func (sr *SealedReader) docLength(id DocID) uint32 {
	length, _ := sr.docLen(id)
	return length
}

func (sr *SealedReader) readBlockHeaders(entry streamTermEntry, rawBuf []byte, dst []streamBlockHeader) ([]byte, []streamBlockHeader, int64, error) {
	if entry.isInlineHapax() {
		return rawBuf, dst[:0], 0, nil
	}
	nb := int(entry.nBlocks)
	hdrBytesLen := nb * streamBlkHdrSize
	rawBuf = extendN(rawBuf[:0], hdrBytesLen)
	if _, err := sr.r.ReadAt(rawBuf, int64(entry.termMetaOff)); err != nil {
		return rawBuf, dst, 0, err
	}
	dst = extendN(dst[:0], nb)
	for i := 0; i < nb; i++ {
		o := i * streamBlkHdrSize
		b := rawBuf[o : o+streamBlkHdrSize]
		dst[i] = streamBlockHeader{
			firstDocID:    binary.LittleEndian.Uint64(b[0:8]),
			rows:          b[8],
			idW:           b[9],
			cntW:          b[10],
			baseW:         b[11],
			posW:          b[12],
			flags:         b[13],
			idsWords:      binary.LittleEndian.Uint16(b[14:16]),
			cntsWords:     binary.LittleEndian.Uint16(b[16:18]),
			basesWords:    binary.LittleEndian.Uint16(b[18:20]),
			maxTF:         binary.LittleEndian.Uint32(b[20:24]),
			minDocLen:     binary.LittleEndian.Uint32(b[24:28]),
			payloadRelOff: binary.LittleEndian.Uint32(b[28:32]),
			posWords:      binary.LittleEndian.Uint32(b[32:36]),
			payloadCRC:    binary.LittleEndian.Uint32(b[36:40]),
		}
	}
	return rawBuf, dst, int64(hdrBytesLen), nil
}

func (sr *SealedReader) readAndUnpackBlock(
	payBase uint64,
	bl *streamBlockHeader,
	scratch *SealedReadScratch,
	idsDst []DocID,
	cntsDst []uint32,
) (int64, error) {
	rows := int(bl.rows)
	if rows <= 0 || rows > sealedBlockRows {
		return 0, fmt.Errorf("tin stream: invalid block rows %d", rows)
	}
	if bl.idW > 32 {
		return 0, fmt.Errorf("tin stream: invalid id bit-width %d", bl.idW)
	}
	if bl.idW == 0 {
		if bl.idsWords != 0 {
			return 0, fmt.Errorf("tin stream: non-zero id words (%d) for idW=0", bl.idsWords)
		}
	} else {
		needIDWords := ((rows-1)*int(bl.idW) + 31) / 32
		if int(bl.idsWords) < needIDWords {
			return 0, fmt.Errorf("tin stream: truncated id words (%d < %d)", bl.idsWords, needIDWords)
		}
	}
	if bl.cntW > 32 {
		return 0, fmt.Errorf("tin stream: invalid count bit-width %d", bl.cntW)
	}
	if bl.cntW == 0 {
		if bl.cntsWords != 0 {
			return 0, fmt.Errorf("tin stream: non-zero count words (%d) for cntW=0", bl.cntsWords)
		}
	} else {
		needCntWords := (rows*int(bl.cntW) + 31) / 32
		if int(bl.cntsWords) < needCntWords {
			return 0, fmt.Errorf("tin stream: truncated count words (%d < %d)", bl.cntsWords, needCntWords)
		}
	}

	nWords := int(bl.idsWords) + int(bl.cntsWords)
	nBytes := nWords * 4
	if payBase > sr.postEnd || uint64(bl.payloadRelOff) > sr.postEnd-payBase || uint64(nBytes) > sr.postEnd-payBase-uint64(bl.payloadRelOff) {
		return 0, fmt.Errorf("tin stream: block payload out of bounds")
	}
	if nBytes > 0 {
		scratch.rawBytes = extendN(scratch.rawBytes[:0], nBytes)
		off := int64(payBase) + int64(bl.payloadRelOff)
		if _, err := sr.r.ReadAt(scratch.rawBytes, off); err != nil {
			return 0, err
		}
		if gotCRC := crc32.Checksum(scratch.rawBytes, streamCRCTable); gotCRC != bl.payloadCRC {
			return 0, fmt.Errorf("tin stream: block payload crc mismatch (got %#08x, want %#08x)", gotCRC, bl.payloadCRC)
		}
		scratch.words = extendN(scratch.words[:0], nWords)
		for i := 0; i < nWords; i++ {
			o := i * 4
			scratch.words[i] = binary.LittleEndian.Uint32(scratch.rawBytes[o : o+4])
		}
	} else if bl.payloadCRC != 0 {
		return 0, fmt.Errorf("tin stream: non-zero payload crc %#08x for empty id+cnt payload", bl.payloadCRC)
	}

	if bl.idW == 0 {
		fillContigDocIDs(DocID(bl.firstDocID), idsDst[:rows])
	} else {
		if rows > 1 {
			unpackBlock(scratch.words[:bl.idsWords], 0, bl.idW, rows-1, scratch.deltas[:rows-1])
		}
		prefixSumDocIDsPlus1(DocID(bl.firstDocID), scratch.deltas[:rows-1], idsDst[:rows])
	}
	if bl.cntW == 0 {
		for i := 0; i < rows; i++ {
			cntsDst[i] = 1
		}
	} else {
		unpackBlockPlus1(scratch.words[bl.idsWords:nWords], 0, bl.cntW, rows, cntsDst[:rows])
	}
	return int64(nBytes), nil
}

// TopKTerm executes a streaming Block-Max WAND single-term Top-K query directly
// against io.ReaderAt. Blocks whose exact (maxTF, minDocLen) BM25 upper bound
// cannot beat the current Top-K threshold are skipped without issuing ReadAt.
// Warm calls with a reused (or pooled nil) scratch allocate 0 B/op, 0 allocs/op.
func (sr *SealedReader) TopKTerm(
	term uint64,
	boost float64,
	topK int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	var stats StreamStats
	if sr.nDocs == 0 {
		return out, stats, nil
	}
	entry, ok := sr.findTerm(term)
	if !ok || entry.docFreq == 0 {
		return out, stats, nil
	}
	return sr.TopKTermWithStats(term, idf(int(sr.nDocs), int(entry.docFreq)), sr.AvgDocLen(), boost, topK, scratch, out)
}

// AppendLiveDocIDs appends all document IDs in sr's doc-length table in
// ascending order to dst.
func (sr *SealedReader) AppendLiveDocIDs(dst []DocID) []DocID {
	if sr == nil {
		return dst
	}
	for i := range sr.lenVals {
		dst = append(dst, sr.docAt(i))
	}
	return dst
}

// TopKTermWithStats executes a streaming Block-Max WAND single-term Top-K query
// using caller-supplied global (idfV, avg) statistics (e.g., for distributed
// cluster-wide BM25 scoring directly over on-disk sealed shards).
// When topK <= 0, all matching documents are returned in rank order.
func (sr *SealedReader) TopKTermWithStats(
	term uint64,
	idfV, avg, boost float64,
	topK int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	sc, pooled := borrowScratch(scratch)
	defer releaseScratch(sc, pooled)
	return sr.topKTermStats(term, idfV, avg, boost, topK, nil, nil, nil, sc, out)
}

// topKTermStats is TopKTermWithStats over the reader's live documents:
// dead (nil for a plain reader) drops tombstoned rows and (fs, res) (nil fs for
// unfiltered queries) drops non-matching ordinals before any BM25 scoring or
// heap push, so filtered/dead documents never raise the threshold that prunes
// live blocks. In identity mode (res == nil), blocks whose entire DocID span
// contains zero fs survivors are skipped before ReadAt.
func (sr *SealedReader) topKTermStats(
	term uint64,
	idfV, avg, boost float64,
	topK int,
	dead *Tombstones,
	fs *filterset.FilterSet,
	res OrdinalResolver,
	sc *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	var stats StreamStats
	if sr.nDocs == 0 || (fs != nil && fs.Popcount() == 0) {
		return out, stats, nil
	}
	entry, ok := sr.findTerm(term)
	if !ok || entry.docFreq == 0 {
		return out, stats, nil
	}
	if entry.isInlineHapax() {
		doc := entry.inlineDocID()
		if dead.Has(doc) || !filterAllowsDoc(fs, res, doc) {
			return out, stats, nil
		}
		dl := float64(sr.docLength(doc))
		return append(out, Scored{Doc: doc, Score: bm25One(idfV, avg, boost, 1, dl)}), stats, nil
	}
	var err error
	var hdrRead int64
	sc.hdrBytes, sc.blkHdrs, hdrRead, err = sr.readBlockHeaders(entry, sc.hdrBytes, sc.blkHdrs)
	if err != nil {
		return out, stats, err
	}
	stats.BlocksTotal = len(sc.blkHdrs)
	stats.BytesRead += hdrRead

	payBase := entry.termMetaOff + uint64(entry.nBlocks)*streamBlkHdrSize
	bounded := topK > 0
	skip := bounded && boost >= 0
	h := sc.heap[:0]
	tf := sc.tf[:0]
	dl := sc.dl[:0]
	scores := sc.sc[:0]

	for b := range sc.blkHdrs {
		bl := &sc.blkHdrs[b]
		if fs != nil && res == nil {
			maxOrd := uint64(fs.MaxOrd())
			if bl.firstDocID >= maxOrd {
				stats.BlocksSkipped += len(sc.blkHdrs) - b
				break
			}
			hi := maxOrd
			if b+1 < len(sc.blkHdrs) && sc.blkHdrs[b+1].firstDocID < hi {
				hi = sc.blkHdrs[b+1].firstDocID
			}
			if !fs.AnyInRange(uint32(bl.firstDocID), uint32(hi)) {
				stats.BlocksSkipped++
				continue
			}
		}
		minLen := bl.minDocLen
		if minLen == 0 {
			minLen = sr.minDocLen
		}
		if skip && len(h) == topK &&
			blockSkippable(idfV, avg, boost, float64(bl.maxTF), minLen, h[0].Score) {
			stats.BlocksSkipped++
			continue
		}
		nRead, err := sr.readAndUnpackBlock(payBase, bl, sc, sc.ids[:], sc.cnts[:])
		if err != nil {
			return out, stats, err
		}
		stats.BlocksRead++
		stats.BytesRead += nRead

		rows := compactLiveFiltered(dead, fs, res, sc.ids[:], sc.cnts[:], int(bl.rows))
		if rows == 0 {
			continue
		}
		tf = extendN(tf[:0], rows)
		dl = extendN(dl[:0], rows)
		u32ToF64(sc.cnts[:rows], tf)
		for k := 0; k < rows; k++ {
			dl[k] = float64(sr.docLength(sc.ids[k]))
		}
		scores = bm25Scores(idfV, avg, boost, tf, dl, scores[:0])
		if bounded {
			for k := 0; k < rows; k++ {
				c := Scored{Doc: sc.ids[k], Score: scores[k]}
				if len(h) < topK || worseScored(h[0], c) {
					h = heapPush(h, topK, c)
				}
			}
		} else {
			for k := 0; k < rows; k++ {
				h = append(h, Scored{Doc: sc.ids[k], Score: scores[k]})
			}
		}
	}
	sc.tf, sc.dl, sc.sc = tf[:0], dl[:0], scores[:0]
	sc.heap = h[:0]
	sortScored(h)
	return append(out, h...), stats, nil
}

// TopKOrWAND executes a multi-term streaming Block-Max WAND OR Top-K query
// directly against io.ReaderAt. Only block headers are read upfront; posting
// block payloads are fetched lazily via ReadAt only when a block survives
// Block-Max WAND upper-bound pruning. Warm calls with a reused (or pooled nil)
// scratch allocate 0 B/op, 0 allocs/op.
func (sr *SealedReader) TopKOrWAND(
	kids []Query,
	outerBoost float64,
	topK int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	return sr.TopKOrWANDWithStats(kids, outerBoost, topK, int(sr.nDocs), sr.AvgDocLen(), func(term uint64) int {
		return int(sr.DocFreq(term))
	}, scratch, out)
}

// TopKOrWANDWithStats executes a multi-term streaming Block-Max WAND OR Top-K
// query over io.ReaderAt using caller-supplied global corpus statistics.
// When topK <= 0, all matching documents are returned in rank order.
func (sr *SealedReader) TopKOrWANDWithStats(
	kids []Query,
	outerBoost float64,
	topK int,
	nDocs int,
	avg float64,
	df func(term uint64) int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	sc, pooled := borrowScratch(scratch)
	defer releaseScratch(sc, pooled)
	return sr.topKOrWAND(kids, outerBoost, topK, nDocs, avg, sc.fillKidDF(kids, df), nil, nil, nil, sc, out)
}

// fillKidDF stages one document frequency per kid, in kid order, so the
// kernels take plain values: a layered caller resolves its live
// frequencies (with I/O and error latching) before the kernel runs.
func (sc *SealedReadScratch) fillKidDF(kids []Query, df func(term uint64) int) []int {
	dfs := sc.kidDF[:0]
	for _, k := range kids {
		dfs = append(dfs, df(k.Term))
	}
	sc.kidDF = dfs
	return dfs
}

// topKOrWAND is TopKOrWANDWithStats over the reader's live documents, with
// dfs[i] kid i's document frequency. A dead pivot (dead nil for a plain
// reader) advances its cursors without scoring, before any heap push: a
// dead document never raises the threshold. Block bounds stay sound for
// the reason topKTermStats gives.
func (sr *SealedReader) topKOrWAND(
	kids []Query,
	outerBoost float64,
	topK int,
	nDocs int,
	avg float64,
	dfs []int,
	dead *Tombstones,
	fs *filterset.FilterSet,
	res OrdinalResolver,
	sc *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	var stats StreamStats
	if sr.nDocs == 0 || nDocs == 0 || len(kids) == 0 || !allTerms(kids) || (fs != nil && fs.Popcount() == 0) {
		return out, stats, nil
	}
	wandHdrs := sc.wandHdrs[:0]
	curs := sc.wandCurs[:0]
	bounded := topK > 0
	negBoost := !bounded || outerBoost < 0
	for ki, k := range kids {
		entry, ok := sr.findTerm(k.Term)
		if !ok || entry.docFreq == 0 || entry.nBlocks == 0 {
			continue
		}
		if k.boostOf() < 0 {
			negBoost = true
		}
		if entry.isInlineHapax() {
			doc := entry.inlineDocID()
			c := streamWandCursor{
				kidIdx: ki,
				hdrLen: 1,
				idfV:   idf(nDocs, dfs[ki]),
				boost:  k.boostOf(),
				avg:    avg,
				blk:    0,
				wrow:   0,
				nRows:  1,
				loaded: 0,
				doc:    doc,
				blkEnd: wandExhausted,
			}
			c.ids[0] = doc
			c.cnts[0] = 1
			if negBoost {
				c.ub = math.Inf(1)
			} else {
				minLen := sr.docLength(doc)
				if minLen == 0 {
					minLen = sr.minDocLen
				}
				c.ub = blockBound(c.idfV, c.avg, c.boost, 1, minLen)
			}
			curs = append(curs, c)
			continue
		}
		var hdrRead int64
		var err error
		sc.hdrBytes, sc.blkHdrs, hdrRead, err = sr.readBlockHeaders(entry, sc.hdrBytes, sc.blkHdrs)
		if err != nil {
			return out, stats, err
		}
		stats.BlocksTotal += len(sc.blkHdrs)
		stats.BytesRead += hdrRead

		start := len(wandHdrs)
		wandHdrs = append(wandHdrs, sc.blkHdrs...)
		payBase := entry.termMetaOff + uint64(entry.nBlocks)*streamBlkHdrSize
		c := streamWandCursor{
			kidIdx:   ki,
			hdrStart: start,
			hdrLen:   len(sc.blkHdrs),
			idfV:     idf(nDocs, dfs[ki]),
			boost:    k.boostOf(),
			avg:      avg,
			blk:      0,
			wrow:     0,
			loaded:   -1,
			payBase:  payBase,
		}
		sr.streamWandSetBlock(&c, wandHdrs, negBoost)
		curs = append(curs, c)
	}
	sc.wandHdrs = wandHdrs
	if len(curs) == 0 {
		sc.wandCurs = curs[:0]
		return out, stats, nil
	}

	h := sc.heap[:0]
	for {
		for i := 1; i < len(curs); i++ {
			for j := i; j > 0 && (curs[j].doc < curs[j-1].doc || (curs[j].doc == curs[j-1].doc && curs[j].kidIdx < curs[j-1].kidIdx)); j-- {
				curs[j], curs[j-1] = curs[j-1], curs[j]
			}
		}
		if curs[0].doc == wandExhausted {
			break
		}
		var pivot DocID
		pivotIdx := 0
		if !bounded || len(h) < topK || negBoost {
			pivot = curs[0].doc
		} else {
			thresh := h[0].Score
			limit := thresh
			if outerBoost != 0 {
				limit = thresh / outerBoost
			}
			bar := limit * (1 - 1e-9)
			cum := 0.0
			pivot = wandExhausted
			for i := range curs {
				if curs[i].doc == wandExhausted {
					break
				}
				cum += curs[i].ub
				if cum > bar {
					pivot = curs[i].doc
					pivotIdx = i
					break
				}
			}
			if pivot == wandExhausted {
				minEnd := wandExhausted
				for i := range curs {
					if curs[i].doc == wandExhausted {
						break
					}
					if curs[i].blkEnd < minEnd {
						minEnd = curs[i].blkEnd
					}
				}
				if minEnd == wandExhausted {
					break
				}
				target := minEnd + 1
				for i := range curs {
					if curs[i].doc >= target {
						break
					}
					if err := sr.streamWandAdvance(&curs[i], wandHdrs, target, negBoost, sc, &stats); err != nil {
						return out, stats, err
					}
				}
				continue
			}
		}

		if curs[0].doc == pivot {
			if fs != nil && res == nil && !fs.HasUint64(uint64(pivot)) {
				if uint64(pivot) >= uint64(fs.MaxOrd()) {
					break
				}
				nextSet, ok := fs.NextSet(uint32(pivot) + 1)
				if !ok {
					break
				}
				target := DocID(nextSet)
				for j := range curs {
					if curs[j].doc >= target {
						break
					}
					if err := sr.streamWandAdvance(&curs[j], wandHdrs, target, negBoost, sc, &stats); err != nil {
						return out, stats, err
					}
				}
				continue
			}
			i := 0
			for i < len(curs) && curs[i].doc == pivot {
				i++
			}
			if !dead.Has(pivot) && filterAllowsDoc(fs, res, pivot) {
				dl := float64(sr.docLength(pivot))
				sum := 0.0
				for j := 0; j < i; j++ {
					if err := sr.streamWandEnsureLoaded(&curs[j], wandHdrs, sc, &stats); err != nil {
						return out, stats, err
					}
					sum += bm25One(curs[j].idfV, avg, curs[j].boost, float64(curs[j].cnts[curs[j].wrow]), dl)
				}
				c := Scored{Doc: pivot, Score: sum * outerBoost}
				if bounded {
					if len(h) < topK || worseScored(h[0], c) {
						h = heapPush(h, topK, c)
					}
				} else {
					h = append(h, c)
				}
			}
			for j := 0; j < i; j++ {
				if err := sr.streamWandAdvance(&curs[j], wandHdrs, pivot+1, negBoost, sc, &stats); err != nil {
					return out, stats, err
				}
			}
		} else {
			target := pivot
			for i := 0; i < pivotIdx; i++ {
				if curs[i].blkEnd < target {
					target = curs[i].blkEnd + 1
				}
			}
			for i := range curs {
				if curs[i].doc >= target {
					break
				}
				if err := sr.streamWandAdvance(&curs[i], wandHdrs, target, negBoost, sc, &stats); err != nil {
					return out, stats, err
				}
			}
		}
	}

	stats.BlocksSkipped = stats.BlocksTotal - stats.BlocksRead
	sc.wandCurs = curs[:0]
	sc.wandHdrs = wandHdrs[:0]
	sc.heap = h[:0]
	sortScored(h)
	return append(out, h...), stats, nil
}

// TopKAnd executes a multi-term streaming AND Top-K query directly against
// io.ReaderAt using shortest-first block-skipping leapfrog intersection.
// Non-overlapping blocks are skipped via block-header binary search without
// issuing ReadAt. When topK <= 0, all matching documents are returned.
func (sr *SealedReader) TopKAnd(
	kids []Query,
	outerBoost float64,
	topK int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	return sr.TopKAndWithStats(kids, outerBoost, topK, int(sr.nDocs), sr.AvgDocLen(), func(term uint64) int {
		return int(sr.DocFreq(term))
	}, scratch, out)
}

// TopKAndWithStats executes a multi-term streaming AND Top-K query over
// io.ReaderAt using caller-supplied global corpus statistics.
func (sr *SealedReader) TopKAndWithStats(
	kids []Query,
	outerBoost float64,
	topK int,
	nDocs int,
	avg float64,
	df func(term uint64) int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	sc, pooled := borrowScratch(scratch)
	defer releaseScratch(sc, pooled)
	return sr.topKAnd(kids, outerBoost, topK, nDocs, avg, sc.fillKidDF(kids, df), nil, nil, nil, sc, out)
}

// topKAnd is TopKAndWithStats over the reader's live documents, with
// dfs[i] kid i's document frequency. A dead or filtered-out intersection
// document advances cursors without scoring, before any heap push.
func (sr *SealedReader) topKAnd(
	kids []Query,
	outerBoost float64,
	topK int,
	nDocs int,
	avg float64,
	dfs []int,
	dead *Tombstones,
	fs *filterset.FilterSet,
	res OrdinalResolver,
	sc *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	var stats StreamStats
	if sr.nDocs == 0 || nDocs == 0 || len(kids) == 0 || !allTerms(kids) || (fs != nil && fs.Popcount() == 0) {
		return out, stats, nil
	}
	// Reorder shortest-first by df (matching scoreAndTopKCore); the
	// reorder drives the leapfrog only, never the summation order.
	short := 0
	for i := range kids {
		if dfs[i] < dfs[short] {
			short = i
		}
	}
	ordered := kids
	if short != 0 {
		ordered = append(sc.andKids[:0], kids...)
		ordered[0], ordered[short] = ordered[short], ordered[0]
		sc.andKids = ordered
	}

	wandHdrs := sc.wandHdrs[:0]
	curs := sc.wandCurs[:0]
	for ki, k := range ordered {
		entry, ok := sr.findTerm(k.Term)
		if !ok || entry.docFreq == 0 || entry.nBlocks == 0 {
			sc.wandCurs = curs[:0]
			sc.wandHdrs = wandHdrs[:0]
			return out, stats, nil
		}
		if entry.isInlineHapax() {
			doc := entry.inlineDocID()
			c := streamWandCursor{
				kidIdx: ki,
				hdrLen: 1,
				idfV:   idf(nDocs, dfs[swappedLane(ki, short)]),
				boost:  k.boostOf(),
				avg:    avg,
				blk:    0,
				wrow:   0,
				nRows:  1,
				loaded: 0,
				doc:    doc,
				ub:     math.Inf(1),
				blkEnd: wandExhausted,
			}
			c.ids[0] = doc
			c.cnts[0] = 1
			curs = append(curs, c)
			continue
		}
		var hdrRead int64
		var err error
		sc.hdrBytes, sc.blkHdrs, hdrRead, err = sr.readBlockHeaders(entry, sc.hdrBytes, sc.blkHdrs)
		if err != nil {
			return out, stats, err
		}
		stats.BlocksTotal += len(sc.blkHdrs)
		stats.BytesRead += hdrRead

		start := len(wandHdrs)
		wandHdrs = append(wandHdrs, sc.blkHdrs...)
		payBase := entry.termMetaOff + uint64(entry.nBlocks)*streamBlkHdrSize
		c := streamWandCursor{
			kidIdx:   ki,
			hdrStart: start,
			hdrLen:   len(sc.blkHdrs),
			idfV:     idf(nDocs, dfs[swappedLane(ki, short)]),
			boost:    k.boostOf(),
			avg:      avg,
			blk:      0,
			wrow:     0,
			loaded:   -1,
			payBase:  payBase,
		}
		sr.streamWandSetBlock(&c, wandHdrs, true)
		curs = append(curs, c)
	}
	sc.wandHdrs = wandHdrs

	bounded := topK > 0
	h := sc.heap[:0]
	for {
		maxDoc := curs[0].doc
		allEqual := true
		for i := 1; i < len(curs); i++ {
			if curs[i].doc != maxDoc {
				allEqual = false
				if curs[i].doc > maxDoc {
					maxDoc = curs[i].doc
				}
			}
		}
		if maxDoc == wandExhausted {
			break
		}
		if fs != nil && res == nil {
			if uint64(maxDoc) >= uint64(fs.MaxOrd()) {
				goto done
			}
			if !fs.Has(uint32(maxDoc)) {
				nextSet, ok := fs.NextSet(uint32(maxDoc))
				if !ok {
					goto done
				}
				target := DocID(nextSet)
				for i := range curs {
					if curs[i].doc < target {
						if err := sr.streamWandAdvance(&curs[i], wandHdrs, target, true, sc, &stats); err != nil {
							return out, stats, err
						}
						if curs[i].doc == wandExhausted {
							goto done
						}
					}
				}
				continue
			}
		}
		if allEqual {
			if !dead.Has(maxDoc) && filterAllowsDoc(fs, res, maxDoc) {
				dl := float64(sr.docLength(maxDoc))
				sum := 0.0
				// Fold in query-kid order (cursor short holds kid 0
				// and cursor 0 kid short): the canonical sum,
				// identical to the in-memory AND cores and the
				// streaming pipeline.
				for ki := range curs {
					c := &curs[swappedLane(ki, short)]
					if err := sr.streamWandEnsureLoaded(c, wandHdrs, sc, &stats); err != nil {
						return out, stats, err
					}
					sum += bm25One(c.idfV, avg, c.boost, float64(c.cnts[c.wrow]), dl)
				}
				c := Scored{Doc: maxDoc, Score: sum * outerBoost}
				if bounded {
					if len(h) < topK || worseScored(h[0], c) {
						h = heapPush(h, topK, c)
					}
				} else {
					h = append(h, c)
				}
			}
			nextTarget := maxDoc + 1
			for i := range curs {
				if err := sr.streamWandAdvance(&curs[i], wandHdrs, nextTarget, true, sc, &stats); err != nil {
					return out, stats, err
				}
			}
		} else {
			for i := range curs {
				if curs[i].doc < maxDoc {
					if err := sr.streamWandAdvance(&curs[i], wandHdrs, maxDoc, true, sc, &stats); err != nil {
						return out, stats, err
					}
					if curs[i].doc == wandExhausted {
						goto done
					}
				}
			}
		}
	}
done:
	stats.BlocksSkipped = stats.BlocksTotal - stats.BlocksRead
	sc.wandCurs = curs[:0]
	sc.wandHdrs = wandHdrs[:0]
	sc.heap = h[:0]
	sortScored(h)
	return append(out, h...), stats, nil
}

type streamPosTermCache struct {
	entry   streamTermEntry
	hdrs    []streamBlockHeader
	payBase uint64
	blk     int
	ids     [sealedBlockRows]DocID
	cnts    [sealedBlockRows]uint32
	nRows   int
	bases   []uint32
	pos     []uint32
	posBlk  int
}

func (tc *streamPosTermCache) hasPostings() bool {
	return tc.entry.isInlineHapax() || len(tc.hdrs) > 0
}

func (sr *SealedReader) ensurePosBlockLoaded(
	tc *streamPosTermCache,
	b int,
	sc *SealedReadScratch,
	stats *StreamStats,
) error {
	if tc.blk != b {
		bl := &tc.hdrs[b]
		nRead, err := sr.readAndUnpackBlock(tc.payBase, bl, sc, tc.ids[:], tc.cnts[:])
		if err != nil {
			return err
		}
		tc.nRows = int(bl.rows)
		tc.blk = b
		stats.BlocksRead++
		stats.BytesRead += nRead
	}
	if tc.posBlk == b {
		return nil
	}
	bl := &tc.hdrs[b]
	rows := int(bl.rows)
	if bl.baseW == 0 || bl.baseW > 32 {
		return fmt.Errorf("tin stream: invalid base bit-width %d", bl.baseW)
	}
	needBaseWords := (rows*int(bl.baseW) + 31) / 32
	if int(bl.basesWords) < needBaseWords {
		return fmt.Errorf("tin stream: truncated base words (%d < %d)", bl.basesWords, needBaseWords)
	}
	if bl.posW > 32 {
		return fmt.Errorf("tin stream: invalid pos bit-width %d", bl.posW)
	}
	totalWords := uint64(bl.basesWords) + uint64(bl.posWords)
	nBytesU64 := totalWords * 4
	idCntBytes := (uint64(bl.idsWords) + uint64(bl.cntsWords)) * 4
	if tc.payBase > sr.postEnd ||
		uint64(bl.payloadRelOff) > sr.postEnd-tc.payBase ||
		idCntBytes > sr.postEnd-tc.payBase-uint64(bl.payloadRelOff) {
		return fmt.Errorf("tin stream: positional block offset out of bounds")
	}
	posOff := tc.payBase + uint64(bl.payloadRelOff) + idCntBytes
	if nBytesU64 > sr.postEnd-posOff || nBytesU64 > uint64(math.MaxInt) {
		return fmt.Errorf("tin stream: positional block out of bounds")
	}
	nBytes := int(nBytesU64)
	if nBytes > 0 {
		sc.rawBytes = extendN(sc.rawBytes[:0], nBytes)
		if _, err := sr.r.ReadAt(sc.rawBytes, int64(posOff)); err != nil {
			return err
		}
		stats.BytesRead += int64(nBytes)
		tc.bases = extendN(tc.bases[:0], int(bl.basesWords))
		for i := 0; i < int(bl.basesWords); i++ {
			o := i * 4
			tc.bases[i] = binary.LittleEndian.Uint32(sc.rawBytes[o : o+4])
		}
		posWords := int(bl.posWords)
		tc.pos = extendN(tc.pos[:0], posWords)
		baseByteOff := int(bl.basesWords) * 4
		for i := 0; i < posWords; i++ {
			o := baseByteOff + i*4
			tc.pos[i] = binary.LittleEndian.Uint32(sc.rawBytes[o : o+4])
		}
	} else {
		tc.bases = tc.bases[:0]
		tc.pos = tc.pos[:0]
	}
	tc.posBlk = b
	return nil
}

func (sr *SealedReader) appendTermDocPositions(
	tc *streamPosTermCache,
	doc DocID,
	sc *SealedReadScratch,
	stats *StreamStats,
	dst []uint32,
) ([]uint32, error) {
	if tc.entry.isInlineHapax() {
		if doc == tc.entry.inlineDocID() {
			dst = append(dst, tc.entry.inlinePos())
		}
		return dst, nil
	}
	if len(tc.hdrs) == 0 {
		return dst, nil
	}
	lo, hi := 0, len(tc.hdrs)
	for lo < hi {
		m := lo + (hi-lo)/2
		if DocID(tc.hdrs[m].firstDocID) <= doc {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo == 0 {
		return dst, nil
	}
	b := lo - 1
	if tc.blk != b {
		bl := &tc.hdrs[b]
		nRead, err := sr.readAndUnpackBlock(tc.payBase, bl, sc, tc.ids[:], tc.cnts[:])
		if err != nil {
			return dst, err
		}
		tc.nRows = int(bl.rows)
		tc.blk = b
		stats.BlocksRead++
		stats.BytesRead += nRead
	}
	// Binary search inside block ids.
	rlo, rhi := 0, tc.nRows
	for rlo < rhi {
		m := rlo + (rhi-rlo)/2
		if tc.ids[m] < doc {
			rlo = m + 1
		} else {
			rhi = m
		}
	}
	if rlo >= tc.nRows || tc.ids[rlo] != doc {
		return dst, nil
	}
	if err := sr.ensurePosBlockLoaded(tc, b, sc, stats); err != nil {
		return dst, err
	}
	bl := &tc.hdrs[b]
	baseR := packReaderSeek(tc.bases, 0, uint32(rlo)*uint32(bl.baseW))
	cur := baseR.next(bl.baseW)
	dst = append(dst, cur)
	c := tc.cnts[rlo]
	if c > 1 {
		if bl.posW == 0 {
			return dst, fmt.Errorf("tin stream: posW=0 with tf=%d > 1", c)
		}
		var posBit uint64
		for k := 0; k < rlo; k++ {
			posBit += uint64(tc.cnts[k]-1) * uint64(bl.posW)
		}
		needBits := posBit + uint64(c-1)*uint64(bl.posW)
		if posBit > math.MaxUint32 || needBits > uint64(len(tc.pos))*32 {
			return dst, fmt.Errorf("tin stream: positional gaps truncated")
		}
		posR := packReaderSeek(tc.pos, 0, uint32(posBit))
		for t := uint32(1); t < c; t++ {
			cur += posR.next(bl.posW)
			dst = append(dst, cur)
		}
	}
	return dst, nil
}

func (sr *SealedReader) collectTermDocIDs(
	tc *streamPosTermCache,
	sc *SealedReadScratch,
	stats *StreamStats,
	dst []DocID,
) ([]DocID, error) {
	if tc.entry.isInlineHapax() {
		return append(dst, tc.entry.inlineDocID()), nil
	}
	for b := range tc.hdrs {
		bl := &tc.hdrs[b]
		nRead, err := sr.readAndUnpackBlock(tc.payBase, bl, sc, sc.ids[:], sc.cnts[:])
		if err != nil {
			return dst, err
		}
		stats.BlocksRead++
		stats.BytesRead += nRead
		dst = append(dst, sc.ids[:bl.rows]...)
	}
	return dst, nil
}

// TopKPhrase executes a streaming phrase query with slop and per-slot
// alternatives directly against io.ReaderAt. Only candidate documents that
// satisfy all constrained slots load positional blocks from disk.
// When topK <= 0, all matching documents are returned in rank order.
func (sr *SealedReader) TopKPhrase(
	ph []PhrasePos,
	slop int,
	boost float64,
	topK int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	var stats StreamStats
	if len(ph) == 0 || sr.nDocs == 0 {
		return out, stats, nil
	}
	if !sr.hasPositions {
		return out, stats, errNoPositions
	}
	sc, pooled := borrowScratch(scratch)
	defer releaseScratch(sc, pooled)
	matched, tf, dl, err := sr.phraseCollect(ph, slop, nil, sc, &stats)
	if err != nil {
		return out, stats, err
	}
	return sr.phraseTopK(sc, matched, tf, dl, idf(int(sr.nDocs), len(matched)), sr.AvgDocLen(), boost, topK, out), stats, nil
}

// phraseCollect gathers a phrase's matching live documents (dead nil for a
// plain reader) with their occurrence counts and lengths into sc.phMatched,
// sc.tf, and sc.dl, which the returned slices alias. Scoring is the
// caller's: a layered phrase needs both layers' match counts before its
// idf exists.
func (sr *SealedReader) phraseCollect(
	ph []PhrasePos,
	slop int,
	dead *Tombstones,
	sc *SealedReadScratch,
	stats *StreamStats,
) ([]DocID, []float64, []float64, error) {
	anchor := -1
	for i, slot := range ph {
		if slot.Any {
			continue
		}
		if len(slot.Alts) == 0 {
			return nil, nil, nil, nil
		}
		if anchor == -1 {
			anchor = i
		}
	}
	if anchor == -1 {
		// All-Any phrase: every window of len(ph) words in every document.
		nLen := uint32(len(ph))
		matched := sc.phMatched[:0]
		tf := sc.tf[:0]
		dl := sc.dl[:0]
		for i, length := range sr.lenVals {
			if length >= nLen && length > 0 {
				id := sr.docAt(i)
				if dead.Has(id) {
					continue
				}
				matched = append(matched, id)
				tf = append(tf, float64(length-nLen+1))
				dl = append(dl, float64(length))
			}
		}
		sc.phMatched, sc.tf, sc.dl = matched[:0], tf[:0], dl[:0]
		return matched, tf, dl, nil
	}

	// One positional cache per distinct alternative, sized before use.
	if err := sr.openPhraseCaches(sc, ph, stats); err != nil {
		return nil, nil, nil, err
	}
	for t, slot := range ph {
		if slot.Any {
			continue
		}
		anyLive := false
		for _, ci := range sc.slotCaches(t) {
			if sc.posCaches[ci].hasPostings() {
				anyLive = true
				break
			}
		}
		if !anyLive {
			return nil, nil, nil, nil
		}
	}

	// Collect candidate docs by intersecting all constrained slots' doc sets.
	cands := sc.phCands[:0]
	firstSlot := true
	for t, slot := range ph {
		if slot.Any {
			continue
		}
		slotDocs := sc.phSlotDocs[:0]
		for _, ci := range sc.slotCaches(t) {
			tc := &sc.posCaches[ci]
			if !tc.hasPostings() {
				continue
			}
			var err error
			slotDocs, err = sr.collectTermDocIDs(tc, sc, stats, slotDocs)
			if err != nil {
				return nil, nil, nil, err
			}
		}
		if len(slot.Alts) > 1 && len(slotDocs) > 1 {
			slices.Sort(slotDocs)
			slotDocs = slices.Compact(slotDocs)
		}
		if firstSlot {
			cands = append(cands, slotDocs...)
			firstSlot = false
		} else {
			cands = intersectInto(cands, slotDocs, cands[:0])
		}
		sc.phSlotDocs = slotDocs[:0]
		if len(cands) == 0 {
			sc.phCands = cands
			return nil, nil, nil, nil
		}
	}

	// Verify positional chains on candidate documents only.
	slotsBuf := extendN(sc.phSlots[:0], len(ph))
	posStage := sc.phStage[:0]
	matched := sc.phMatched[:0]
	tf := sc.tf[:0]
	dl := sc.dl[:0]
	lists := extendN(sc.phLists[:0], len(ph))

	for _, doc := range cands {
		docLen := sr.docLength(doc)
		if docLen == 0 || dead.Has(doc) {
			continue
		}
		stage := posStage[:0]
		complete := true
		for t, slot := range ph {
			if slot.Any {
				lists[t] = nil
				continue
			}
			start := len(stage)
			for _, ci := range sc.slotCaches(t) {
				tc := &sc.posCaches[ci]
				if !tc.hasPostings() {
					continue
				}
				var err error
				stage, err = sr.appendTermDocPositions(tc, doc, sc, stats, stage)
				if err != nil {
					return nil, nil, nil, err
				}
			}
			tail := stage[start:]
			if len(slot.Alts) > 1 && len(tail) > 1 {
				slices.Sort(tail)
				tail = slices.Compact(tail)
				stage = stage[:start+len(tail)]
			}
			lists[t] = tail
			if len(tail) == 0 {
				complete = false
				break
			}
		}
		posStage = stage
		if !complete {
			continue
		}
		hits := 0
		for _, a := range lists[anchor] {
			if _, _, ok := chainFrom(ph, lists, docLen, anchor, a, slop, slotsBuf); ok {
				hits++
			}
		}
		if hits > 0 {
			matched = append(matched, doc)
			tf = append(tf, float64(hits))
			dl = append(dl, float64(docLen))
		}
	}
	clear(lists)
	sc.phCands, sc.phSlots, sc.phStage, sc.phLists = cands[:0], slotsBuf[:0], posStage[:0], lists[:0]
	sc.phMatched, sc.tf, sc.dl = matched[:0], tf[:0], dl[:0]
	return matched, tf, dl, nil
}

// phraseTopK scores a phrase's matched documents from their occurrence
// counts under (idfV, avg) and appends the ranked top-K.
func (sr *SealedReader) phraseTopK(sc *SealedReadScratch, matched []DocID, tf, dl []float64, idfV, avg, boost float64, topK int, out []Scored) []Scored {
	return sr.phraseTopKFiltered(sc, matched, tf, dl, idfV, avg, boost, topK, nil, nil, out)
}

func (sr *SealedReader) phraseTopKFiltered(sc *SealedReadScratch, matched []DocID, tf, dl []float64, idfV, avg, boost float64, topK int, fs *filterset.FilterSet, res OrdinalResolver, out []Scored) []Scored {
	if len(matched) == 0 || (fs != nil && fs.Popcount() == 0) {
		sc.tf, sc.dl = tf[:0], dl[:0]
		return out
	}
	if fs != nil {
		w := 0
		for i, d := range matched {
			if filterAllowsDoc(fs, res, d) {
				matched[w] = d
				tf[w] = tf[i]
				dl[w] = dl[i]
				w++
			}
		}
		matched, tf, dl = matched[:w], tf[:w], dl[:w]
		if w == 0 {
			sc.tf, sc.dl = tf[:0], dl[:0]
			return out
		}
	}
	scores := bm25Scores(idfV, avg, boost, tf, dl, sc.sc[:0])
	h := sc.heap[:0]
	for i, d := range matched {
		h = append(h, Scored{Doc: d, Score: scores[i]})
	}
	sortScored(h)
	if topK > 0 && len(h) > topK {
		h = h[:topK]
	}
	sc.tf, sc.dl, sc.sc, sc.heap = tf[:0], dl[:0], scores[:0], h[:0]
	return append(out, h...)
}

// Score executes a parsed TINQL Query directly against io.ReaderAt, for
// every operator, with the bits and top-K Index.Score returns over the
// same postings. Single terms, all-term ORs (Block-Max WAND), all-term
// ANDs, and phrases run their dedicated streams; every other shape runs
// the shared evaluator over the stream (sealed_source.go). A positional
// shape against a stream without positional sections, or a corrupt block,
// returns the error.
func (sr *SealedReader) Score(
	q Query,
	topK int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	return sr.ScoreFilteredWithResolver(q, topK, nil, nil, scratch, out)
}

// ScoreFiltered executes q directly against io.ReaderAt restricted to ordinals
// set in fs (nil means unfiltered), pruning non-matching ordinals before BM25
// scoring and heap insertion with 0 B/op, 0 allocs/op on warm scratch.
func (sr *SealedReader) ScoreFiltered(
	q Query,
	topK int,
	fs *filterset.FilterSet,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	return sr.ScoreFilteredWithResolver(q, topK, fs, nil, scratch, out)
}

// ScoreFilteredWithResolver executes q against io.ReaderAt restricted to
// documents permitted by (fs, res). When res == nil, uint64(DocID) is tested
// directly as the FilterSet ordinal (identity mode).
func (sr *SealedReader) ScoreFilteredWithResolver(
	q Query,
	topK int,
	fs *filterset.FilterSet,
	res OrdinalResolver,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	if fs != nil && fs.Popcount() == 0 {
		return out, StreamStats{}, nil
	}
	switch q.Op {
	case OpTerm:
		if sr.nDocs == 0 {
			return out, StreamStats{}, nil
		}
		entry, ok := sr.findTerm(q.Term)
		if !ok || entry.docFreq == 0 {
			return out, StreamStats{}, nil
		}
		sc, pooled := borrowScratch(scratch)
		defer releaseScratch(sc, pooled)
		return sr.topKTermStats(q.Term, idf(int(sr.nDocs), int(entry.docFreq)), sr.AvgDocLen(), q.boostOf(), topK, nil, fs, res, sc, out)
	case OpOr:
		if len(q.Kids) > 0 && allTerms(q.Kids) {
			sc, pooled := borrowScratch(scratch)
			defer releaseScratch(sc, pooled)
			dfs := sc.kidDF[:0]
			for _, k := range q.Kids {
				dfs = append(dfs, int(sr.DocFreq(k.Term)))
			}
			sc.kidDF = dfs
			return sr.topKOrWAND(q.Kids, q.boostOf(), topK, int(sr.nDocs), sr.AvgDocLen(), dfs, nil, fs, res, sc, out)
		}
	case OpAnd:
		if len(q.Kids) > 0 && allTerms(q.Kids) {
			sc, pooled := borrowScratch(scratch)
			defer releaseScratch(sc, pooled)
			dfs := sc.kidDF[:0]
			for _, k := range q.Kids {
				dfs = append(dfs, int(sr.DocFreq(k.Term)))
			}
			sc.kidDF = dfs
			return sr.topKAnd(q.Kids, q.boostOf(), topK, int(sr.nDocs), sr.AvgDocLen(), dfs, nil, fs, res, sc, out)
		}
	case OpPhrase:
		var stats StreamStats
		if sr.nDocs == 0 || len(q.Phrase) == 0 {
			return out, stats, nil
		}
		if !sr.hasPositions {
			return out, stats, errNoPositions
		}
		sc, pooled := borrowScratch(scratch)
		defer releaseScratch(sc, pooled)
		matched, tf, dl, err := sr.phraseCollect(q.Phrase, q.Slop, nil, sc, &stats)
		if err != nil {
			return out, stats, err
		}
		return sr.phraseTopKFiltered(sc, matched, tf, dl, idf(int(sr.nDocs), len(matched)), sr.AvgDocLen(), q.boostOf(), topK, fs, res, out), stats, nil
	}
	return sr.scoreGenericFiltered(q, topK, fs, res, scratch, out)
}

// ScoreFilteredInto scores q restricted to (fs, res) using scratch and
// appending hits to out with 0 allocs/op on warm calls.
func (sr *SealedReader) ScoreFilteredInto(
	q Query,
	topK int,
	fs *filterset.FilterSet,
	res OrdinalResolver,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, error) {
	scored, _, err := sr.ScoreFilteredWithResolver(q, topK, fs, res, scratch, out)
	return scored, err
}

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
				if _, err := sr.r.ReadAt(sc.rawBytes, int64(payBase)+int64(bl.payloadRelOff)); err != nil {
					return nil, err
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

func (sr *SealedReader) streamWandSetBlock(c *streamWandCursor, allHdrs []streamBlockHeader, negBoost bool) {
	if c.blk >= c.hdrLen {
		c.doc = wandExhausted
		c.ub = 0
		c.blkEnd = wandExhausted
		return
	}
	hdrs := allHdrs[c.hdrStart : c.hdrStart+c.hdrLen]
	bl := &hdrs[c.blk]
	c.doc = DocID(bl.firstDocID)
	c.wrow = 0
	if negBoost {
		c.ub = math.Inf(1)
	} else {
		minLen := bl.minDocLen
		if minLen == 0 {
			minLen = sr.minDocLen
		}
		c.ub = blockBound(c.idfV, c.avg, c.boost, float64(bl.maxTF), minLen)
	}
	if c.blk+1 < c.hdrLen {
		c.blkEnd = DocID(hdrs[c.blk+1].firstDocID) - 1
	} else {
		c.blkEnd = wandExhausted
	}
}

func (sr *SealedReader) streamWandEnsureLoaded(
	c *streamWandCursor,
	allHdrs []streamBlockHeader,
	scratch *SealedReadScratch,
	stats *StreamStats,
) error {
	if c.loaded == c.blk {
		return nil
	}
	bl := &allHdrs[c.hdrStart+c.blk]
	nRead, err := sr.readAndUnpackBlock(c.payBase, bl, scratch, c.ids[:], c.cnts[:])
	if err != nil {
		return err
	}
	c.nRows = int(bl.rows)
	c.loaded = c.blk
	stats.BlocksRead++
	stats.BytesRead += nRead
	return nil
}

func (sr *SealedReader) streamWandAdvance(
	c *streamWandCursor,
	allHdrs []streamBlockHeader,
	target DocID,
	negBoost bool,
	scratch *SealedReadScratch,
	stats *StreamStats,
) error {
	// Binary-search forward across block headers without reading skipped blocks.
	if c.blk+1 < c.hdrLen {
		hdrs := allHdrs[c.hdrStart : c.hdrStart+c.hdrLen]
		if DocID(hdrs[c.blk+1].firstDocID) <= target {
			lo, hi := c.blk+1, c.hdrLen
			for lo < hi {
				m := lo + (hi-lo)/2
				if DocID(hdrs[m].firstDocID) <= target {
					lo = m + 1
				} else {
					hi = m
				}
			}
			c.blk = lo - 1
			sr.streamWandSetBlock(c, allHdrs, negBoost)
			if c.doc >= target {
				return nil
			}
		}
	}
	// Need to seek inside c.blk.
	if err := sr.streamWandEnsureLoaded(c, allHdrs, scratch, stats); err != nil {
		return err
	}
	lo, hi := c.wrow, c.nRows
	for lo < hi {
		m := lo + (hi-lo)/2
		if c.ids[m] < target {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo < c.nRows {
		c.wrow = lo
		c.doc = c.ids[lo]
		return nil
	}
	c.blk++
	sr.streamWandSetBlock(c, allHdrs, negBoost)
	return nil
}
