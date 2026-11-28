package tin

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"slices"
)

// Streaming on-disk sealed index format ("tinF" v1) and io.ReaderAt reader.
//
// Unlike Index (which holds all posting lists in RAM), SealedReader maps a
// serialized .tinF file via io.ReaderAt and loads ONLY the fixed header,
// pointer-free term directory, and compact doc-length table into RAM.
// Posting blocks stay on disk/backing storage and are read on demand per
// block; Block-Max WAND checks each block's exact (maxTF, minDocLen) upper
// bound BEFORE issuing ReadAt, skipping threshold-cold blocks with zero I/O
// and zero decoding.
//
// Space optimizations over in-memory open/sealed postings:
//   - Constant-TF blocks (maxTF == 1, >85% of real-world blocks) omit the
//     counts stream completely (0 bytes on disk, 0 bit-unpacking on read).
//   - Flat pointer-free CompactDict (sorted hashes + uint32 offsets + byte
//     arena): O(1) GC scan time regardless of vocabulary size.
//   - Exact per-block (maxTF, minDocLen) headers tighten Block-Max WAND
//     skipping vs the power-of-2 (1<<cntW)-1 / global-minDocLen bound.
//   - Reusable SealedReadScratch makes warm streaming Top-K queries
//     allocation-free (0 B/op, 0 allocs/op).
//
// File layout (little-endian):
//
//	Header (48 bytes):
//	  magic "tinF" (4) | version u32 (=1)
//	  nDocs u64 | tokens u64 | minDocLen u32 | nTerms u32
//	  dictOff u64 | docLenOff u64
//	Term directory (at offset 48, nTerms * 24 bytes, sorted by hash):
//	  hash u64 | termMetaOff u64 | docFreq u32 | nBlocks u32
//	Per-term block headers + packed payloads:
//	  blockHeaders[nBlocks] (32 bytes each):
//	    firstDocID u64 | rows u8 | idW u8 | cntW u8 | flags u8 |
//	    maxTF u32 | minDocLen u32 | payloadRelOff u32 | idsWords u16 | cntsWords u16 | pad u32
//	  packed block payloads (ids []uint32, and cnts []uint32 only when maxTF > 1)
//	Doc-length table (at docLenOff):
//	  count u32 | mode u8 (0=contiguous u64 base + []uint32, 1=sorted []u64 ids + []uint32 lens)
//	CompactDict (at dictOff):
//	  nDict u32 | hashes[nDict] u64 | offsets[nDict+1] u32 | arenaBytes
const (
	streamMagic       = "tinF"
	streamVersion     = 1
	streamHeaderSize  = 48
	streamTermDirSize = 24
	streamBlkHdrSize  = 32

	streamFlagConstTF1 = 1 << 0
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

type streamTermEntry struct {
	hash        uint64
	termMetaOff uint64
	docFreq     uint32
	nBlocks     uint32
}

type streamBlockHeader struct {
	firstDocID    uint64
	rows          uint8
	idW           uint8
	cntW          uint8
	flags         uint8
	maxTF         uint32
	minDocLen     uint32
	payloadRelOff uint32
	idsWords      uint16
	cntsWords     uint16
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
	// Pointer-free flat multi-term WAND staging.
	wandHdrs []streamBlockHeader
	wandCurs []streamWandCursor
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

// SealedReader queries a serialized streaming .tinF index directly via
// io.ReaderAt without loading posting lists into RAM.
type SealedReader struct {
	r         io.ReaderAt
	size      int64
	docLenOff uint64
	nDocs     uint64
	tokens    uint64
	minDocLen uint32
	terms     []streamTermEntry
	dict      CompactDict

	// Compact pointer-free doc-length table.
	lenContig bool
	lenBase   uint64
	lenIDs    []uint64 // nil when lenContig == true
	lenVals   []uint32
}

// WriteSealedStream serializes ix into the space-optimized streaming .tinF
// format. Posting lists are written as 128-row bit-packed delta blocks with
// exact (maxTF, minDocLen) headers; constant-TF=1 blocks omit their counts
// stream completely.
func WriteSealedStream(ix *Index, w io.Writer) (int64, error) {
	if ix == nil {
		return 0, fmt.Errorf("tin stream: nil index")
	}
	ix.rlockSorted()
	defer ix.mu.RUnlock()

	// Collect sorted posting hashes.
	termHashes := make([]uint64, 0, len(ix.post))
	for h, p := range ix.post {
		if p != nil && p.docCount() > 0 {
			termHashes = append(termHashes, h)
		}
	}
	slices.Sort(termHashes)

	// Build each term's encoded block headers + packed payloads into a buffer.
	entries := make([]streamTermEntry, len(termHashes))
	dataOff := uint64(streamHeaderSize + len(termHashes)*streamTermDirSize)
	termBlobs := make([][]byte, len(termHashes))

	var deltas [sealedBlockRows]uint32
	var freqs [sealedBlockRows]uint32
	var packedIDs []uint32
	var packedCnts []uint32
	var openIDs []DocID
	var openFreqs []uint32

	for ti, h := range termHashes {
		p := ix.post[h]
		// Materialize (ids, freqs) cleanly for either open or sealed layout.
		n := p.docCount()
		openIDs = extendN(openIDs[:0], n)
		openFreqs = extendN(openFreqs[:0], n)
		if p.sealed == nil {
			copy(openIDs, p.ids)
			for i := 0; i < n; i++ {
				openFreqs[i] = p.off[i+1] - p.off[i]
			}
		} else {
			s := p.sealed
			pos := 0
			for b := range s.blk {
				bl := &s.blk[b]
				rows := int(bl.rows)
				if bl.idW == 0 {
					fillContigDocIDs(DocID(s.first[b]), openIDs[pos:pos+rows])
				} else {
					if rows > 1 {
						unpackBlock(s.ids, bl.idOff, bl.idW, rows-1, deltas[:rows-1])
					}
					prefixSumDocIDsPlus1(DocID(s.first[b]), deltas[:rows-1], openIDs[pos:pos+rows])
				}
				unpackBlockPlus1(s.cnts, bl.cntOff, bl.cntW, rows, openFreqs[pos:pos+rows])
				pos += rows
			}
		}

		nb := (n + sealedBlockRows - 1) / sealedBlockRows
		hdrs := make([]streamBlockHeader, nb)
		var payload []byte

		for b := 0; b < nb; b++ {
			start := b * sealedBlockRows
			end := start + sealedBlockRows
			if end > n {
				end = n
			}
			rows := end - start
			idW := uint8(1)
			cntW := uint8(1)
			maxTF := uint32(0)
			minDL := uint32(math.MaxUint32)

			for i := 0; i < rows; i++ {
				g := start + i
				f := openFreqs[g]
				freqs[i] = f
				if f > maxTF {
					maxTF = f
				}
				if w := packWidth(f); w > cntW {
					cntW = w
				}
				if dl := ix.docLength(openIDs[g]); dl < minDL {
					minDL = dl
				}
				if i > 0 {
					d := uint64(openIDs[g]) - uint64(openIDs[g-1])
					if d >= 1<<32 {
						return 0, fmt.Errorf("tin stream: docID gap %d exceeds 32 bits", d)
					}
					deltas[i-1] = uint32(d)
					if w := packWidth(uint32(d)); w > idW {
						idW = w
					}
				}
			}
			if minDL == math.MaxUint32 {
				minDL = 0
			}
			flags := uint8(0)
			if maxTF == 1 {
				flags |= streamFlagConstTF1
			}
			packedIDs = packAppend(deltas[:rows-1], idW, packedIDs[:0])
			if flags&streamFlagConstTF1 != 0 {
				packedCnts = packedCnts[:0]
			} else {
				packedCnts = packAppend(freqs[:rows], cntW, packedCnts[:0])
			}

			hdrs[b] = streamBlockHeader{
				firstDocID:    uint64(openIDs[start]),
				rows:          uint8(rows),
				idW:           idW,
				cntW:          cntW,
				flags:         flags,
				maxTF:         maxTF,
				minDocLen:     minDL,
				payloadRelOff: uint32(len(payload)),
				idsWords:      uint16(len(packedIDs)),
				cntsWords:     uint16(len(packedCnts)),
			}
			for _, v := range packedIDs {
				payload = binary.LittleEndian.AppendUint32(payload, v)
			}
			for _, v := range packedCnts {
				payload = binary.LittleEndian.AppendUint32(payload, v)
			}
		}

		blob := make([]byte, 0, nb*streamBlkHdrSize+len(payload))
		for i := range hdrs {
			h := &hdrs[i]
			blob = binary.LittleEndian.AppendUint64(blob, h.firstDocID)
			blob = append(blob, h.rows, h.idW, h.cntW, h.flags)
			blob = binary.LittleEndian.AppendUint32(blob, h.maxTF)
			blob = binary.LittleEndian.AppendUint32(blob, h.minDocLen)
			blob = binary.LittleEndian.AppendUint32(blob, h.payloadRelOff)
			blob = binary.LittleEndian.AppendUint16(blob, h.idsWords)
			blob = binary.LittleEndian.AppendUint16(blob, h.cntsWords)
			blob = binary.LittleEndian.AppendUint32(blob, 0) // pad to 32B
		}
		blob = append(blob, payload...)
		entries[ti] = streamTermEntry{
			hash:        h,
			termMetaOff: dataOff,
			docFreq:     uint32(n),
			nBlocks:     uint32(nb),
		}
		dataOff += uint64(len(blob))
		termBlobs[ti] = blob
	}

	// Build doc-length section.
	docLenOff := dataOff
	docIDs := make([]DocID, 0, len(ix.docs))
	for id := range ix.docs {
		docIDs = append(docIDs, id)
	}
	slices.Sort(docIDs)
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
	var docLenBuf []byte
	docLenBuf = binary.LittleEndian.AppendUint32(docLenBuf, uint32(len(docIDs)))
	if contig {
		docLenBuf = append(docLenBuf, 0)
		if len(docIDs) > 0 {
			docLenBuf = binary.LittleEndian.AppendUint64(docLenBuf, uint64(docIDs[0]))
		} else {
			docLenBuf = binary.LittleEndian.AppendUint64(docLenBuf, 0)
		}
		for _, id := range docIDs {
			docLenBuf = binary.LittleEndian.AppendUint32(docLenBuf, ix.docs[id].length)
		}
	} else {
		docLenBuf = append(docLenBuf, 1)
		for _, id := range docIDs {
			docLenBuf = binary.LittleEndian.AppendUint64(docLenBuf, uint64(id))
		}
		for _, id := range docIDs {
			docLenBuf = binary.LittleEndian.AppendUint32(docLenBuf, ix.docs[id].length)
		}
	}
	dictOff := docLenOff + uint64(len(docLenBuf))

	// Build flat CompactDict section (sorted by hash).
	dictHashes := make([]uint64, 0, len(ix.dict))
	for h := range ix.dict {
		dictHashes = append(dictHashes, h)
	}
	slices.Sort(dictHashes)
	var dictBuf []byte
	dictBuf = binary.LittleEndian.AppendUint32(dictBuf, uint32(len(dictHashes)))
	for _, h := range dictHashes {
		dictBuf = binary.LittleEndian.AppendUint64(dictBuf, h)
	}
	arenaOff := uint32(0)
	dictBuf = binary.LittleEndian.AppendUint32(dictBuf, 0)
	for _, h := range dictHashes {
		arenaOff += uint32(len(ix.dict[h]))
		dictBuf = binary.LittleEndian.AppendUint32(dictBuf, arenaOff)
	}
	for _, h := range dictHashes {
		dictBuf = append(dictBuf, ix.dict[h]...)
	}

	// Emit header + term directory + term blobs + doc lengths + dictionary.
	var hdr [streamHeaderSize]byte
	copy(hdr[0:4], streamMagic)
	binary.LittleEndian.PutUint32(hdr[4:8], streamVersion)
	binary.LittleEndian.PutUint64(hdr[8:16], uint64(ix.nDocs))
	binary.LittleEndian.PutUint64(hdr[16:24], ix.tokens)
	binary.LittleEndian.PutUint32(hdr[24:28], ix.minDocLen)
	binary.LittleEndian.PutUint32(hdr[28:32], uint32(len(entries)))
	binary.LittleEndian.PutUint64(hdr[32:40], dictOff)
	binary.LittleEndian.PutUint64(hdr[40:48], docLenOff)

	var written int64
	writeAll := func(p []byte) error {
		n, err := w.Write(p)
		written += int64(n)
		return err
	}
	if err := writeAll(hdr[:]); err != nil {
		return written, err
	}
	dirBuf := make([]byte, 0, len(entries)*streamTermDirSize)
	for _, e := range entries {
		dirBuf = binary.LittleEndian.AppendUint64(dirBuf, e.hash)
		dirBuf = binary.LittleEndian.AppendUint64(dirBuf, e.termMetaOff)
		dirBuf = binary.LittleEndian.AppendUint32(dirBuf, e.docFreq)
		dirBuf = binary.LittleEndian.AppendUint32(dirBuf, e.nBlocks)
	}
	if err := writeAll(dirBuf); err != nil {
		return written, err
	}
	for _, blob := range termBlobs {
		if err := writeAll(blob); err != nil {
			return written, err
		}
	}
	if err := writeAll(docLenBuf); err != nil {
		return written, err
	}
	if err := writeAll(dictBuf); err != nil {
		return written, err
	}
	return written, nil
}

// OpenSealedAt opens a streaming .tinF index backed by r without reading any
// posting blocks into RAM.
func OpenSealedAt(r io.ReaderAt, size int64) (*SealedReader, error) {
	if r == nil || size < streamHeaderSize {
		return nil, fmt.Errorf("tin stream: truncated file")
	}
	var hdr [streamHeaderSize]byte
	if _, err := r.ReadAt(hdr[:], 0); err != nil {
		return nil, fmt.Errorf("tin stream: read header: %w", err)
	}
	if string(hdr[0:4]) != streamMagic {
		return nil, fmt.Errorf("tin stream: bad magic")
	}
	if ver := binary.LittleEndian.Uint32(hdr[4:8]); ver != streamVersion {
		return nil, fmt.Errorf("tin stream: unsupported version %d", ver)
	}
	nDocs := binary.LittleEndian.Uint64(hdr[8:16])
	tokens := binary.LittleEndian.Uint64(hdr[16:24])
	minDocLen := binary.LittleEndian.Uint32(hdr[24:28])
	nTerms := binary.LittleEndian.Uint32(hdr[28:32])
	dictOff := binary.LittleEndian.Uint64(hdr[32:40])
	docLenOff := binary.LittleEndian.Uint64(hdr[40:48])

	if docLenOff > uint64(size) || dictOff > uint64(size) || dictOff < docLenOff {
		return nil, fmt.Errorf("tin stream: corrupt section offsets")
	}
	dirSize := uint64(nTerms) * streamTermDirSize
	if streamHeaderSize+dirSize > docLenOff || dirSize > uint64(math.MaxInt) {
		return nil, fmt.Errorf("tin stream: corrupt term directory")
	}
	if dictOff-docLenOff > uint64(math.MaxInt) || uint64(size)-dictOff > uint64(math.MaxInt) {
		return nil, fmt.Errorf("tin stream: section exceeds addressable memory")
	}

	sr := &SealedReader{
		r:         r,
		size:      size,
		docLenOff: docLenOff,
		nDocs:     nDocs,
		tokens:    tokens,
		minDocLen: minDocLen,
		terms:     make([]streamTermEntry, nTerms),
	}

	// Read term directory.
	minDataOff := streamHeaderSize + dirSize
	if dirSize > 0 {
		dirBuf := make([]byte, dirSize)
		if _, err := r.ReadAt(dirBuf, streamHeaderSize); err != nil {
			return nil, fmt.Errorf("tin stream: read term dir: %w", err)
		}
		for i := uint32(0); i < nTerms; i++ {
			off := i * streamTermDirSize
			e := streamTermEntry{
				hash:        binary.LittleEndian.Uint64(dirBuf[off : off+8]),
				termMetaOff: binary.LittleEndian.Uint64(dirBuf[off+8 : off+16]),
				docFreq:     binary.LittleEndian.Uint32(dirBuf[off+16 : off+20]),
				nBlocks:     binary.LittleEndian.Uint32(dirBuf[off+20 : off+24]),
			}
			hdrBytes := uint64(e.nBlocks) * streamBlkHdrSize
			if e.termMetaOff < minDataOff || e.termMetaOff > docLenOff || hdrBytes > docLenOff-e.termMetaOff || hdrBytes > uint64(math.MaxInt) {
				return nil, fmt.Errorf("tin stream: corrupt term entry %d bounds", i)
			}
			sr.terms[i] = e
		}
	}

	// Read doc-length table.
	docLenSize := dictOff - docLenOff
	if docLenSize < 5 {
		return nil, fmt.Errorf("tin stream: truncated doc-length table")
	}
	dlBuf := make([]byte, docLenSize)
	if _, err := r.ReadAt(dlBuf, int64(docLenOff)); err != nil {
		return nil, fmt.Errorf("tin stream: read doc lengths: %w", err)
	}
	dlCount := binary.LittleEndian.Uint32(dlBuf[0:4])
	mode := dlBuf[4]
	if mode == 0 {
		if uint64(len(dlBuf)) < 13+uint64(dlCount)*4 {
			return nil, fmt.Errorf("tin stream: truncated contiguous doc lengths")
		}
		sr.lenContig = true
		sr.lenBase = binary.LittleEndian.Uint64(dlBuf[5:13])
		sr.lenVals = make([]uint32, dlCount)
		for i := uint32(0); i < dlCount; i++ {
			off := 13 + i*4
			sr.lenVals[i] = binary.LittleEndian.Uint32(dlBuf[off : off+4])
		}
	} else if mode == 1 {
		if uint64(len(dlBuf)) < 5+uint64(dlCount)*12 {
			return nil, fmt.Errorf("tin stream: truncated sparse doc lengths")
		}
		sr.lenContig = false
		sr.lenIDs = make([]uint64, dlCount)
		sr.lenVals = make([]uint32, dlCount)
		off := uint64(5)
		for i := uint32(0); i < dlCount; i++ {
			sr.lenIDs[i] = binary.LittleEndian.Uint64(dlBuf[off : off+8])
			off += 8
		}
		for i := uint32(0); i < dlCount; i++ {
			sr.lenVals[i] = binary.LittleEndian.Uint32(dlBuf[off : off+4])
			off += 4
		}
	} else {
		return nil, fmt.Errorf("tin stream: bad doc-length mode %d", mode)
	}

	// Read pointer-free CompactDict.
	dictSize := uint64(size) - dictOff
	if dictSize < 4 {
		return nil, fmt.Errorf("tin stream: truncated dict")
	}
	dictBuf := make([]byte, dictSize)
	if _, err := r.ReadAt(dictBuf, int64(dictOff)); err != nil {
		return nil, fmt.Errorf("tin stream: read dict: %w", err)
	}
	nDict := binary.LittleEndian.Uint32(dictBuf[0:4])
	need := 4 + uint64(nDict)*8 + uint64(nDict+1)*4
	if need > dictSize {
		return nil, fmt.Errorf("tin stream: corrupt dict header")
	}
	sr.dict.Hashes = make([]uint64, nDict)
	sr.dict.Offsets = make([]uint32, nDict+1)
	off := uint64(4)
	for i := uint32(0); i < nDict; i++ {
		sr.dict.Hashes[i] = binary.LittleEndian.Uint64(dictBuf[off : off+8])
		off += 8
	}
	for i := uint32(0); i <= nDict; i++ {
		sr.dict.Offsets[i] = binary.LittleEndian.Uint32(dictBuf[off : off+4])
		if i > 0 && sr.dict.Offsets[i] < sr.dict.Offsets[i-1] {
			return nil, fmt.Errorf("tin stream: non-monotonic dict offsets")
		}
		off += 4
	}
	arenaLen := dictSize - off
	if uint64(sr.dict.Offsets[nDict]) > arenaLen {
		return nil, fmt.Errorf("tin stream: corrupt dict offsets")
	}
	sr.dict.Arena = make([]byte, arenaLen)
	copy(sr.dict.Arena, dictBuf[off:])

	return sr, nil
}

// Docs returns the indexed document count.
func (sr *SealedReader) Docs() uint64 { return sr.nDocs }

// Tokens returns the total indexed token count.
func (sr *SealedReader) Tokens() uint64 { return sr.tokens }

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
	return uint64(len(sr.terms))*streamTermDirSize +
		uint64(len(sr.lenIDs))*8 +
		uint64(len(sr.lenVals))*4 +
		sr.dict.RAMBytes()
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

func (sr *SealedReader) findTerm(term uint64) (streamTermEntry, bool) {
	lo, hi := 0, len(sr.terms)
	for lo < hi {
		m := lo + (hi-lo)/2
		if sr.terms[m].hash < term {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo < len(sr.terms) && sr.terms[lo].hash == term {
		return sr.terms[lo], true
	}
	return streamTermEntry{}, false
}

func (sr *SealedReader) docLength(id DocID) uint32 {
	u := uint64(id)
	if sr.lenContig {
		if u >= sr.lenBase {
			d := u - sr.lenBase
			if d < uint64(len(sr.lenVals)) {
				return sr.lenVals[d]
			}
		}
		return 0
	}
	lo, hi := 0, len(sr.lenIDs)
	for lo < hi {
		m := lo + (hi-lo)/2
		if sr.lenIDs[m] < u {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo < len(sr.lenIDs) && sr.lenIDs[lo] == u {
		return sr.lenVals[lo]
	}
	return 0
}

func (sr *SealedReader) readBlockHeaders(entry streamTermEntry, rawBuf []byte, dst []streamBlockHeader) ([]byte, []streamBlockHeader, int64, error) {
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
			flags:         b[11],
			maxTF:         binary.LittleEndian.Uint32(b[12:16]),
			minDocLen:     binary.LittleEndian.Uint32(b[16:20]),
			payloadRelOff: binary.LittleEndian.Uint32(b[20:24]),
			idsWords:      binary.LittleEndian.Uint16(b[24:26]),
			cntsWords:     binary.LittleEndian.Uint16(b[26:28]),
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
	if bl.idW == 0 || bl.idW > 32 {
		return 0, fmt.Errorf("tin stream: invalid id bit-width %d", bl.idW)
	}
	needIDWords := ((rows - 1) * int(bl.idW) + 31) / 32
	if int(bl.idsWords) < needIDWords {
		return 0, fmt.Errorf("tin stream: truncated id words (%d < %d)", bl.idsWords, needIDWords)
	}
	constTF1 := bl.flags&streamFlagConstTF1 != 0
	if !constTF1 {
		if bl.cntW == 0 || bl.cntW > 32 {
			return 0, fmt.Errorf("tin stream: invalid count bit-width %d", bl.cntW)
		}
		needCntWords := (rows*int(bl.cntW) + 31) / 32
		if int(bl.cntsWords) < needCntWords {
			return 0, fmt.Errorf("tin stream: truncated count words (%d < %d)", bl.cntsWords, needCntWords)
		}
	}
	nWords := int(bl.idsWords) + int(bl.cntsWords)
	nBytes := nWords * 4
	if payBase > sr.docLenOff || uint64(bl.payloadRelOff) > sr.docLenOff-payBase || uint64(nBytes) > sr.docLenOff-payBase-uint64(bl.payloadRelOff) {
		return 0, fmt.Errorf("tin stream: block payload out of bounds")
	}
	if nBytes > 0 {
		scratch.rawBytes = extendN(scratch.rawBytes[:0], nBytes)
		off := int64(payBase) + int64(bl.payloadRelOff)
		if _, err := sr.r.ReadAt(scratch.rawBytes, off); err != nil {
			return 0, err
		}
		scratch.words = extendN(scratch.words[:0], nWords)
		for i := 0; i < nWords; i++ {
			o := i * 4
			scratch.words[i] = binary.LittleEndian.Uint32(scratch.rawBytes[o : o+4])
		}
	}
	if rows > 1 {
		unpackBlock(scratch.words[:bl.idsWords], 0, bl.idW, rows-1, scratch.deltas[:rows-1])
	}
	prefixSumDocIDs(DocID(bl.firstDocID), scratch.deltas[:rows-1], idsDst[:rows])
	if constTF1 {
		for i := 0; i < rows; i++ {
			cntsDst[i] = 1
		}
	} else {
		unpackBlock(scratch.words[bl.idsWords:nWords], 0, bl.cntW, rows, cntsDst[:rows])
	}
	return int64(nBytes), nil
}

// TopKTerm executes a streaming Block-Max WAND single-term Top-K query directly
// against io.ReaderAt. Blocks whose exact (maxTF, minDocLen) BM25 upper bound
// cannot beat the current Top-K threshold are skipped without issuing ReadAt.
// Warm calls with a reused scratch allocate 0 B/op, 0 allocs/op.
func (sr *SealedReader) TopKTerm(
	term uint64,
	boost float64,
	topK int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	var stats StreamStats
	if topK <= 0 || sr.nDocs == 0 {
		return out, stats, nil
	}
	entry, ok := sr.findTerm(term)
	if !ok || entry.docFreq == 0 {
		return out, stats, nil
	}
	return sr.TopKTermWithStats(term, idf(int(sr.nDocs), int(entry.docFreq)), sr.AvgDocLen(), boost, topK, scratch, out)
}

// TopKTermWithStats executes a streaming Block-Max WAND single-term Top-K query
// using caller-supplied global (idfV, avg) statistics (e.g., for distributed
// cluster-wide BM25 scoring directly over on-disk sealed shards).
func (sr *SealedReader) TopKTermWithStats(
	term uint64,
	idfV, avg, boost float64,
	topK int,
	scratch *SealedReadScratch,
	out []Scored,
) ([]Scored, StreamStats, error) {
	var stats StreamStats
	if topK <= 0 || sr.nDocs == 0 {
		return out, stats, nil
	}
	entry, ok := sr.findTerm(term)
	if !ok || entry.docFreq == 0 {
		return out, stats, nil
	}
	if scratch == nil {
		scratch = &SealedReadScratch{}
	}
	var err error
	var hdrRead int64
	scratch.hdrBytes, scratch.blkHdrs, hdrRead, err = sr.readBlockHeaders(entry, scratch.hdrBytes, scratch.blkHdrs)
	if err != nil {
		return out, stats, err
	}
	stats.BlocksTotal = len(scratch.blkHdrs)
	stats.BytesRead += hdrRead

	payBase := entry.termMetaOff + uint64(entry.nBlocks)*streamBlkHdrSize
	skip := boost >= 0
	h := scratch.heap[:0]
	tf := scratch.tf[:0]
	dl := scratch.dl[:0]
	sc := scratch.sc[:0]

	for b := range scratch.blkHdrs {
		bl := &scratch.blkHdrs[b]
		if skip && len(h) == topK &&
			blockSkippable(idfV, avg, boost, float64(bl.maxTF), bl.minDocLen, h[0].Score) {
			stats.BlocksSkipped++
			continue
		}
		nRead, err := sr.readAndUnpackBlock(payBase, bl, scratch, scratch.ids[:], scratch.cnts[:])
		if err != nil {
			return out, stats, err
		}
		stats.BlocksRead++
		stats.BytesRead += nRead

		rows := int(bl.rows)
		tf = extendN(tf[:0], rows)
		dl = extendN(dl[:0], rows)
		u32ToF64(scratch.cnts[:rows], tf)
		for k := 0; k < rows; k++ {
			dl[k] = float64(sr.docLength(scratch.ids[k]))
		}
		sc = bm25Scores(idfV, avg, boost, tf, dl, sc[:0])
		for k := 0; k < rows; k++ {
			c := Scored{Doc: scratch.ids[k], Score: sc[k]}
			if len(h) < topK || worseScored(h[0], c) {
				h = heapPush(h, topK, c)
			}
		}
	}
	scratch.tf, scratch.dl, scratch.sc = tf[:0], dl[:0], sc[:0]
	scratch.heap = h[:0]
	sortScored(h)
	return append(out, h...), stats, nil
}

// TopKOrWAND executes a multi-term streaming Block-Max WAND OR Top-K query
// directly against io.ReaderAt. Only block headers are read upfront; posting
// block payloads are fetched lazily via ReadAt only when a block survives
// Block-Max WAND upper-bound pruning. Warm calls with a reused scratch
// allocate 0 B/op, 0 allocs/op.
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
	var stats StreamStats
	if topK <= 0 || sr.nDocs == 0 || nDocs == 0 || len(kids) == 0 || !allTerms(kids) {
		return out, stats, nil
	}
	if scratch == nil {
		scratch = &SealedReadScratch{}
	}

	wandHdrs := scratch.wandHdrs[:0]
	curs := scratch.wandCurs[:0]
	negBoost := outerBoost < 0
	for ki, k := range kids {
		entry, ok := sr.findTerm(k.Term)
		if !ok || entry.docFreq == 0 || entry.nBlocks == 0 {
			continue
		}
		if k.boostOf() < 0 {
			negBoost = true
		}
		var hdrRead int64
		var err error
		scratch.hdrBytes, scratch.blkHdrs, hdrRead, err = sr.readBlockHeaders(entry, scratch.hdrBytes, scratch.blkHdrs)
		if err != nil {
			return out, stats, err
		}
		stats.BlocksTotal += len(scratch.blkHdrs)
		stats.BytesRead += hdrRead

		start := len(wandHdrs)
		wandHdrs = append(wandHdrs, scratch.blkHdrs...)
		payBase := entry.termMetaOff + uint64(entry.nBlocks)*streamBlkHdrSize
		c := streamWandCursor{
			kidIdx:   ki,
			hdrStart: start,
			hdrLen:   len(scratch.blkHdrs),
			idfV:     idf(nDocs, df(k.Term)),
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
	scratch.wandHdrs = wandHdrs
	if len(curs) == 0 {
		scratch.wandCurs = curs[:0]
		return out, stats, nil
	}

	h := scratch.heap[:0]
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
		if len(h) < topK || negBoost {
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
					if err := sr.streamWandAdvance(&curs[i], wandHdrs, target, negBoost, scratch, &stats); err != nil {
						return out, stats, err
					}
				}
				continue
			}
		}

		if curs[0].doc == pivot {
			dl := float64(sr.docLength(pivot))
			sum := 0.0
			i := 0
			for i < len(curs) && curs[i].doc == pivot {
				if err := sr.streamWandEnsureLoaded(&curs[i], wandHdrs, scratch, &stats); err != nil {
					return out, stats, err
				}
				sum += bm25One(curs[i].idfV, avg, curs[i].boost, float64(curs[i].cnts[curs[i].wrow]), dl)
				i++
			}
			c := Scored{Doc: pivot, Score: sum * outerBoost}
			if len(h) < topK || worseScored(h[0], c) {
				h = heapPush(h, topK, c)
			}
			for j := 0; j < i; j++ {
				if err := sr.streamWandAdvance(&curs[j], wandHdrs, pivot+1, negBoost, scratch, &stats); err != nil {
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
				if err := sr.streamWandAdvance(&curs[i], wandHdrs, target, negBoost, scratch, &stats); err != nil {
					return out, stats, err
				}
			}
		}
	}

	stats.BlocksSkipped = stats.BlocksTotal - stats.BlocksRead
	scratch.wandCurs = curs[:0]
	scratch.wandHdrs = wandHdrs[:0]
	scratch.heap = h[:0]
	sortScored(h)
	return append(out, h...), stats, nil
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
		c.ub = blockBound(c.idfV, c.avg, c.boost, float64(bl.maxTF), bl.minDocLen)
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
	hdrs := allHdrs[c.hdrStart : c.hdrStart+c.hdrLen]
	// Binary-search forward across block headers without reading skipped blocks.
	if c.blk+1 < c.hdrLen && DocID(hdrs[c.blk+1].firstDocID) <= target {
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
