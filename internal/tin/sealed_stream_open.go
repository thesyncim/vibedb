package tin

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

func verifyStreamFileCRC(r io.ReaderAt, size int64, buf []byte) error {
	payloadLen := size - streamCRCSize
	if err := readAtFull(r, buf[:streamCRCSize], payloadLen); err != nil {
		return fmt.Errorf("tin stream: read crc: %w", err)
	}
	wantCRC := binary.LittleEndian.Uint32(buf[:streamCRCSize])

	var gotCRC uint32
	var off int64
	for off < payloadLen {
		chunk := payloadLen - off
		if chunk > int64(len(buf)) {
			chunk = int64(len(buf))
		}
		n, err := r.ReadAt(buf[:chunk], off)
		if n > 0 {
			gotCRC = crc32c.Update(gotCRC, buf[:n])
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
	bufLease, secBuf := acquireTinStreamBuf()
	defer bufLease.release()
	if !opts.SkipFileCRC {
		if err := verifyStreamFileCRC(r, size, secBuf); err != nil {
			return nil, err
		}
	}
	footerOff := uint64(size - streamFooterSize)

	ft := secBuf[:streamFooterSize]
	if err := readAtFull(r, ft, int64(footerOff)); err != nil {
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

	// Peek nDict (4 bytes at dictOff) so lenVals and dictOffsets share one
	// contiguous []uint32 backing slab (saves one heap allocation per open).
	// Wait until sec.u32() validates the same value when reading the dict section.
	if err := readAtFull(r, ft[:4], int64(dictOff)); err != nil {
		return nil, fmt.Errorf("tin stream: read dict header: %w", err)
	}
	peekDict := binary.LittleEndian.Uint32(ft[:4])
	peekDictNeed := 4 + uint64(peekDict)*8 + (uint64(peekDict)+1)*4
	if peekDictNeed > dictSize {
		return nil, fmt.Errorf("tin stream: corrupt dict header")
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

	sec := streamSectionReader{
		r:   r,
		off: int64(dirOff),
		end: int64(footerOff),
		buf: secBuf,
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
	var dictOffsets []uint32
	if mode == 0 {
		if docLenSize != 13+uint64(dlCount)*4 {
			return nil, fmt.Errorf("tin stream: truncated contiguous doc lengths")
		}
		sr.lenContig = true
		sr.lenBase, err = sec.u64()
		if err != nil {
			return nil, fmt.Errorf("tin stream: read doc lengths: %w", err)
		}
		if dlCount > 0 && sr.lenBase > math.MaxUint64-uint64(dlCount-1) {
			return nil, fmt.Errorf("tin stream: contiguous doc-length base overflows uint64")
		}
		nOff := uint64(peekDict) + 1
		u32Slab := make([]uint32, uint64(dlCount)+nOff)
		lenVals := u32Slab[:dlCount:dlCount]
		dictOffsets = u32Slab[dlCount : uint64(dlCount)+nOff : uint64(dlCount)+nOff]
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
		nOff := uint64(peekDict) + 1
		u32Slab := make([]uint32, uint64(dlCount)+nOff)
		lenVals := u32Slab[:dlCount:dlCount]
		dictOffsets = u32Slab[dlCount : uint64(dlCount)+nOff : uint64(dlCount)+nOff]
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
	if nDict != peekDict {
		return nil, fmt.Errorf("tin stream: dict header changed during read")
	}
	need := peekDictNeed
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
