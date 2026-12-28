package columnbatch

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/memlife"
)

// dictEntry stores a unique dictionary entry's Arena ref along with inline
// head/tail byte words for zero-pointer, memequal-free matching of <=16B cells.
type dictEntry struct {
	ref  uint64 // packed (off<<24)|len into col.Arena (0 for empty/NULL)
	head uint64 // first 8 bytes (or all bytes when len < 8)
	tail uint64 // last 8 bytes (when len >= 8)
}

// StripeEncoder owns reusable scratch buffers, an LZ4 block compressor, and
// zero-allocation dictionary tables for encoding canonical VCSB stripes.
// A StripeEncoder is not safe for concurrent use by multiple goroutines.
type StripeEncoder struct {
	rawScratch   []byte
	lz4Scratch   []byte
	lz4Comp      *lz4.Compressor
	dictGen      uint16
	dictEntries  []dictEntry // unique entries (zero Go pointers)
	dictU64      []uint64    // unique 64-bit scalar values for EncDict
	dictIndices  []uint32    // per-row dictionary codes
	dodScratch   []byte
	alpScratch   []byte
	alpMantissas []int64
	alpExcIdx    []uint32
	alpExcBits   []uint64
	dhTable      []uint64 // single shared open-addressed table: [gen:16 | hashTag:32 | dictIdx:16]
	dhOrder      []uint32
	dhRemap      []uint32
	dhScratch    []byte
	tplScratch   []byte
	rleScratch   []byte
	fsst         *fsstEncoderScratch
	tpl          *tplEncoderScratch
}

var stripeEncoderPool = memlife.NewPool(nil, (*StripeEncoder).resetForPool)

func (e *StripeEncoder) resetForPool() bool {
	e.ResetScratch()
	return true
}

// ResetScratch bounds encoder-owned scratch by bytes per buffer. The
// fixed-size dictionary hash table keeps its generation across uses.
func (e *StripeEncoder) ResetScratch() {
	const limit = stripeEncoderPoolMaxCap
	e.rawScratch = memlife.ReuseBytes(e.rawScratch, limit)
	e.lz4Scratch = memlife.ReuseBytes(e.lz4Scratch, limit)
	e.dodScratch = memlife.ReuseBytes(e.dodScratch, limit)
	e.alpScratch = memlife.ReuseBytes(e.alpScratch, limit)
	e.dhScratch = memlife.ReuseBytes(e.dhScratch, limit)
	e.tplScratch = memlife.ReuseBytes(e.tplScratch, limit)
	e.rleScratch = memlife.ReuseBytes(e.rleScratch, limit)
	e.dictEntries = memlife.ReuseCap(e.dictEntries, limit/24)
	e.dictU64 = memlife.ReuseCap(e.dictU64, limit/8)
	e.dictIndices = memlife.ReuseCap(e.dictIndices, limit/4)
	e.alpMantissas = memlife.ReuseCap(e.alpMantissas, limit/8)
	e.alpExcIdx = memlife.ReuseCap(e.alpExcIdx, limit/4)
	e.alpExcBits = memlife.ReuseCap(e.alpExcBits, limit/8)
	e.dhOrder = memlife.ReuseCap(e.dhOrder, limit/4)
	e.dhRemap = memlife.ReuseCap(e.dhRemap, limit/4)

	if cap(e.dhTable) > dictBuildTableSize {
		e.dhTable = nil
	}
	if e.fsst != nil {
		e.fsst.resetScratch()
	}
	if e.tpl != nil {
		e.tpl.resetScratch()
	}
}

func (s *fsstEncoderScratch) resetScratch() {
	const limit = stripeEncoderPoolMaxCap
	s.sample = memlife.ReuseBytes(s.sample, limit)
	s.outBuf = memlife.ReuseBytes(s.outBuf, limit)
	s.stream = memlife.ReuseBytes(s.stream, limit)
	s.sampleOf = memlife.ReuseCap(s.sampleOf, limit/4)
	s.offsets = memlife.ReuseCap(s.offsets, limit/4)
	s.cands = memlife.ReuseCap(s.cands, limit/16)
	s.blooms = memlife.ReuseCap(s.blooms, limit/32)
	s.foldBits = memlife.ReuseCap(s.foldBits, limit/8)
}

func (s *tplEncoderScratch) resetScratch() {
	const limit = stripeEncoderPoolMaxCap
	s.sampleBacking = memlife.ReuseBytes(s.sampleBacking, limit)
	s.buf = memlife.ReuseBytes(s.buf, limit)
	s.tplIDs = memlife.ReuseCap(s.tplIDs, limit/4)
	for i := range s.tplRowLists {
		s.tplRowLists[i] = memlife.ReuseCap(s.tplRowLists[i], limit/8)
	}
	s.residualList = memlife.ReuseCap(s.residualList, limit/8)
	s.iCol = Column{} // aliases slotI64
	s.slotI64 = memlife.ReuseCap(s.slotI64, limit/8)
	s.slotCol.resetTemplateBytes()
	s.resCol.resetTemplateBytes()
	s.subEnc.ResetScratch()
}

func (c *Column) resetTemplateBytes() {
	*c = Column{Arena: memlife.ReuseBytes(c.Arena, stripeEncoderPoolMaxCap), Refs: memlife.ReuseCap(c.Refs, stripeEncoderPoolMaxCap/8)}
}

func (e *StripeEncoder) resizeRawScratch(n int) []byte {
	if cap(e.rawScratch) >= n {
		e.rawScratch = e.rawScratch[:n]
	} else {
		e.rawScratch = make([]byte, n)
	}
	return e.rawScratch
}

func (e *StripeEncoder) resizeDictIndices(rows int) []uint32 {
	if cap(e.dictIndices) >= rows {
		e.dictIndices = e.dictIndices[:rows]
	} else {
		e.dictIndices = make([]uint32, rows)
	}
	return e.dictIndices
}

// EncodeBatch encodes b into the canonical binary stripe format, appending to dst
// and returning the extended slice. Callers may pass dst[:0] to reuse buffers.
func EncodeBatch(dst []byte, b *Batch) ([]byte, error) {
	enc := stripeEncoderPool.Get()
	out, err := enc.EncodeBatch(dst, b)
	stripeEncoderPool.Put(enc)
	return out, err
}

// EncodeBatch encodes b into the canonical binary stripe format using e's
// reusable scratch buffers, appending to dst and returning the extended slice.
// Warm reuse with dst[:0] achieves 0 allocs/op.
func (e *StripeEncoder) EncodeBatch(dst []byte, b *Batch) ([]byte, error) {
	if b == nil {
		return nil, ErrInvalidBatch
	}
	return e.encodeBatchCols(dst, b.Cols, b.Rows, MaxBatchRows)
}

// EncodeWideStripe encodes a WideBatch (up to MaxWideStripeRows = 65536 rows)
// into a unified VCSB stripe (StripeVersion = 1, flags = 0). Standard Batch
// decoders enforce rows <= MaxBatchRows and fail closed with ErrBoundsExceeded.
func EncodeWideStripe(dst []byte, wb *WideBatch) ([]byte, error) {
	enc := stripeEncoderPool.Get()
	out, err := enc.EncodeWideStripe(dst, wb)
	stripeEncoderPool.Put(enc)
	return out, err
}

// EncodeWideStripe encodes wb using e's reusable scratch buffers.
func (e *StripeEncoder) EncodeWideStripe(dst []byte, wb *WideBatch) ([]byte, error) {
	if wb == nil {
		return nil, ErrInvalidBatch
	}
	return e.encodeBatchCols(dst, wb.Cols, wb.Rows, MaxWideStripeRows)
}

func (e *StripeEncoder) encodeBatchCols(dst []byte, cols []Column, rows, maxRows int) ([]byte, error) {
	if rows < 0 || rows > maxRows {
		return nil, fmt.Errorf("%w: rows=%d", ErrInvalidBatch, rows)
	}
	if len(cols) > MaxBatchCols {
		return nil, fmt.Errorf("%w: cols=%d", ErrInvalidBatch, len(cols))
	}
	nw := NullWords(rows)
	for i := range cols {
		col := &cols[i]
		if !col.Type.Valid() {
			return nil, fmt.Errorf("%w: col %d type=%v", ErrInvalidColumn, i, col.Type)
		}
		if col.Rows != rows {
			return nil, fmt.Errorf("%w: col %d rows=%d want %d", ErrInvalidColumn, i, col.Rows, rows)
		}
		if len(col.Name) > stripeMaxColName {
			return nil, fmt.Errorf("%w: col %d name too long", ErrInvalidColumn, i)
		}
		if col.hasNulls && len(col.Nulls) < nw {
			return nil, fmt.Errorf("%w: col %d nulls len=%d want >=%d", ErrInvalidColumn, i, len(col.Nulls), nw)
		}
	}

	var hdr [stripeHeaderSize]byte
	copy(hdr[0:4], StripeMagic[:])
	hdr[4] = StripeVersion
	hdr[5] = 0 // flags
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(len(cols)))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(rows))
	start := len(dst)
	dst = append(dst, hdr[:]...)

	for i := range cols {
		var err error
		dst, err = e.encodeColumn(dst, &cols[i], rows)
		if err != nil {
			return nil, err
		}
	}

	crc := computeStripeCRC(dst[start:])
	binary.LittleEndian.PutUint32(dst[start+12:start+16], crc)
	return dst, nil
}

func (e *StripeEncoder) encodeColumn(dst []byte, col *Column, rows int) ([]byte, error) {
	nullCount := col.NullCount()
	var colFlags uint8
	if rows == 0 || nullCount == 0 {
		colFlags = colFlagAllValid
	} else if nullCount == rows {
		colFlags = colFlagAllNull
	}

	// Reserve space for column header; we'll patch encoding and payloadLen after writing payload.
	nameLen := len(col.Name)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(nameLen))
	dst = append(dst, col.Name...)
	encPos := len(dst) + 1
	dst = append(dst, uint8(col.Type), 0 /*encoding*/, colFlags, byte(col.Scale))
	lenPos := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, 0 /*payloadLen*/)

	payloadStart := len(dst)

	// Write null bitset only if neither allValid nor allNull.
	if colFlags == 0 {
		nw := NullWords(rows)
		for w := 0; w < nw; w++ {
			word := col.Nulls[w]
			if w == nw-1 && (rows&63) != 0 {
				word &= (uint64(1) << uint(rows&63)) - 1
			}
			dst = binary.LittleEndian.AppendUint64(dst, word)
		}
	}

	if rows == 0 || colFlags == colFlagAllNull {
		payloadLen := len(dst) - payloadStart
		if uint64(payloadLen) > math.MaxUint32 {
			return nil, ErrBoundsExceeded
		}
		dst[encPos] = uint8(EncAllNull)
		binary.LittleEndian.PutUint32(dst[lenPos:lenPos+4], uint32(payloadLen))
		return dst, nil
	}

	var enc Encoding
	var err error
	dst, enc, err = e.encodeColumnData(dst, col, rows)
	if err != nil {
		return nil, err
	}

	payloadLen := len(dst) - payloadStart
	if uint64(payloadLen) > math.MaxUint32 {
		return nil, ErrBoundsExceeded
	}
	dst[encPos] = uint8(enc)
	binary.LittleEndian.PutUint32(dst[lenPos:lenPos+4], uint32(payloadLen))
	return dst, nil
}

func (e *StripeEncoder) encodeColumnData(dst []byte, col *Column, rows int) ([]byte, Encoding, error) {
	switch col.Type {
	case TypeInt64, TypeDecimal:
		return e.encodeInt64Column(dst, col, rows)
	case TypeFloat64:
		return e.encodeFloat64Column(dst, col, rows)
	case TypeBool:
		return col.encodeBool(dst, rows)
	case TypeBytes:
		return e.encodeBytesColumn(dst, col, rows)
	case TypeDynamic:
		return e.encodeDynamicColumn(dst, col, rows)
	default:
		return nil, 0, ErrInvalidColumn
	}
}

func (e *StripeEncoder) encodeBytesColumn(dst []byte, col *Column, rows int) ([]byte, Encoding, error) {
	return e.encodeBytesColumnWithTemplate(dst, col, rows, true)
}

func (e *StripeEncoder) encodeBytesColumnWithTemplate(dst []byte, col *Column, rows int, allowTemplate bool) ([]byte, Encoding, error) {
	if len(col.Refs) < rows {
		return nil, 0, ErrInvalidColumn
	}
	refs := col.Refs[:rows]
	arena := col.Arena
	arenaLenU64 := uint64(len(arena))
	hasNulls := col.hasNulls
	nulls := col.Nulls

	// 1. Check EncConst & validate arena bounds + compute exact raw size.
	firstSet := false
	var firstSlice []byte
	allSame := true
	var totalBytes uint64
	contiguous := !hasNulls
	for i := 0; i < rows; i++ {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			continue
		}
		ref := refs[i]
		uOff := ref >> refOffBits
		uLen := ref & refLenMask
		if uOff > arenaLenU64 || uLen > arenaLenU64-uOff {
			return nil, 0, ErrBoundsExceeded
		}
		if contiguous && uOff != totalBytes {
			contiguous = false
		}
		totalBytes += uLen
		if totalBytes > stripeMaxArenaSize {
			return nil, 0, ErrBoundsExceeded
		}
		s := arena[int(uOff):int(uOff+uLen)]
		if !firstSet {
			firstSlice = s
			firstSet = true
		} else if allSame && !bytes.Equal(s, firstSlice) {
			allSame = false
		}
	}
	if allSame && firstSet {
		if uint64(len(firstSlice)) > MaxCellLen || uint64(len(firstSlice)) > stripeMaxArenaSize {
			return nil, 0, ErrBoundsExceeded
		}
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(firstSlice)))
		dst = append(dst, firstSlice...)
		return dst, EncConst, nil
	}

	rawNeed := 4 + rows*4 + int(totalBytes)
	bestEnc := EncRaw
	bestSize := rawNeed

	// 2. Try EncDict (sorted, canonical-hash-anchored, up to 8192 entries)
	//    and EncRLE over its sorted dictionary codes when dictCount <= maxDictEntries.
	//    Dictionary encodings enable zero-decompress join/filter/group-by and preserve
	//    HasDict() == true, so when a low-cardinality column compresses smaller than
	//    raw via dictionary (or dict+RLE), prefer it over non-queryable LZ4.
	if rows >= 4 {
		enc, ok, err := e.tryEncodeDictBytes(col, rows, bestSize)
		if err != nil {
			return nil, 0, err
		}
		if ok {
			dictCount := int(binary.LittleEndian.Uint32(enc[0:4]))
			dictArenaLen := int(binary.LittleEndian.Uint32(enc[4:8]))
			if dictCount <= maxDictEntries && len(e.dictIndices) == rows {
				indices := e.dictIndices
				runs := 1
				prevCode := indices[0]
				for _, c := range indices[1:] {
					if c != prevCode {
						runs++
						prevCode = c
					}
				}
				rleEst := 8 + dictCount*4 + dictArenaLen + 4 + runs*4
				if rleEst < len(enc) {
					lenOff := 8 + dictCount*8
					arenaOff := lenOff + dictCount*4
					if cap(e.rleScratch) < rleEst {
						e.rleScratch = make([]byte, rleEst)
					} else {
						e.rleScratch = e.rleScratch[:rleEst]
					}
					rlePayload := e.rleScratch
					binary.LittleEndian.PutUint32(rlePayload[0:4], uint32(dictCount))
					binary.LittleEndian.PutUint32(rlePayload[4:8], uint32(dictArenaLen))
					copy(rlePayload[8:8+dictCount*4], enc[lenOff:lenOff+dictCount*4])
					copy(rlePayload[8+dictCount*4:8+dictCount*4+dictArenaLen], enc[arenaOff:arenaOff+dictArenaLen])
					rPos := 8 + dictCount*4 + dictArenaLen
					binary.LittleEndian.PutUint32(rlePayload[rPos:rPos+4], uint32(runs))
					rPos += 4
					runCode := uint16(indices[0])
					runLen := uint16(1)
					for _, c := range indices[1:] {
						if uint16(c) == runCode {
							runLen++
						} else {
							binary.LittleEndian.PutUint16(rlePayload[rPos:rPos+2], runLen)
							binary.LittleEndian.PutUint16(rlePayload[rPos+2:rPos+4], runCode)
							rPos += 4
							runCode = uint16(c)
							runLen = 1
						}
					}
					binary.LittleEndian.PutUint16(rlePayload[rPos:rPos+2], runLen)
					binary.LittleEndian.PutUint16(rlePayload[rPos+2:rPos+4], runCode)
					dst = append(dst, rlePayload...)
					return dst, EncRLE, nil
				}
			}
			dst = append(dst, enc...)
			return dst, EncDict, nil
		}
	}

	// 3. Try EncTemplate (only at top level; never recursively inside slots/residual).
	var tplPayload []byte
	if allowTemplate && bestSize > 128 {
		enc, ok, err := e.tryEncodeTemplate(col, rows, bestSize)
		if err != nil {
			return nil, 0, err
		}
		if ok {
			tplPayload = enc
			bestSize = len(enc)
			bestEnc = EncTemplate
		}
	}

	// 4. Try EncFSST (pure-Go symbol table compression).
	var fsstPayload []byte
	if bestSize > 64 {
		if enc, ok := e.tryEncodeFSST(col, rows, bestSize); ok {
			fsstPayload = enc
			bestSize = len(enc)
			bestEnc = EncFSST
		}
	}

	// 5. Try EncLZ4 over raw bytes (only when we might beat bestSize).
	buildRaw := func() []byte {
		rawScratch := e.resizeRawScratch(rawNeed)
		binary.LittleEndian.PutUint32(rawScratch[0:4], uint32(totalBytes))
		lenOff := 4
		dataOff := 4 + rows*4
		if contiguous {
			lenBuf := rawScratch[4:dataOff]
			if len(lenBuf) >= 4 {
				_ = lenBuf[rows*4-1]
			}
			for i, ref := range refs {
				binary.LittleEndian.PutUint32(lenBuf[i*4:i*4+4], uint32(ref&refLenMask))
			}
			copy(rawScratch[dataOff:dataOff+int(totalBytes)], arena[:int(totalBytes)])
		} else {
			for i := 0; i < rows; i++ {
				if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
					binary.LittleEndian.PutUint32(rawScratch[lenOff:lenOff+4], 0)
					lenOff += 4
				} else {
					ref := refs[i]
					off := int(ref >> refOffBits)
					length := int(ref & refLenMask)
					binary.LittleEndian.PutUint32(rawScratch[lenOff:lenOff+4], uint32(length))
					lenOff += 4
					copy(rawScratch[dataOff:dataOff+length], arena[off:off+length])
					dataOff += length
				}
			}
		}
		return rawScratch
	}

	var lz4Candidate []byte
	rawBuilt := false
	if rawNeed >= 32 {
		rawScratch := buildRaw()
		rawBuilt = true
		if len(rawScratch) <= stripeMaxArenaSize {
			bound := lz4.CompressBlockBound(len(rawScratch))
			if cap(e.lz4Scratch) < bound {
				e.lz4Scratch = make([]byte, bound)
			} else {
				e.lz4Scratch = e.lz4Scratch[:bound]
			}
			if e.lz4Comp == nil {
				e.lz4Comp = &lz4.Compressor{}
			}
			n, err := e.lz4Comp.CompressBlock(rawScratch, e.lz4Scratch)
			if err == nil && n > 0 && n+4 < bestSize && n+4 < len(rawScratch) {
				lz4Candidate = e.lz4Scratch[:n]
				bestEnc = EncLZ4
			}
		}
	}

	switch bestEnc {
	case EncTemplate:
		dst = append(dst, tplPayload...)
		return dst, EncTemplate, nil
	case EncFSST:
		dst = append(dst, fsstPayload...)
		return dst, EncFSST, nil
	case EncLZ4:
		dst = binary.LittleEndian.AppendUint32(dst, uint32(rawNeed))
		dst = append(dst, lz4Candidate...)
		return dst, EncLZ4, nil
	default:
		if !rawBuilt {
			buildRaw()
		}
		dst = append(dst, e.rawScratch[:rawNeed]...)
		return dst, EncRaw, nil
	}
}

func (e *StripeEncoder) encodeDynamicColumn(dst []byte, col *Column, rows int) ([]byte, Encoding, error) {
	if len(col.Kinds) < rows || len(col.Words) < rows {
		return nil, 0, ErrInvalidColumn
	}
	kinds := col.Kinds[:rows]
	words := col.Words[:rows]
	arena := col.Arena
	arenaLenU64 := uint64(len(arena))
	hasNulls := col.hasNulls
	nulls := col.Nulls

	// Compact arena bytes so only live rows' bytes are written, enforcing bounds.
	var totalArena uint64
	for i := 0; i < rows; i++ {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			continue
		}
		k := DynamicKind(kinds[i])
		if !k.Valid() || k == DynNull {
			return nil, 0, ErrInvalidColumn
		}
		if k == DynBytes || k == DynJSON {
			w := words[i]
			uOff := w >> refOffBits
			uLen := w & refLenMask
			if uOff > arenaLenU64 || uLen > arenaLenU64-uOff {
				return nil, 0, ErrBoundsExceeded
			}
			totalArena += uLen
			if totalArena > stripeMaxArenaSize {
				return nil, 0, ErrBoundsExceeded
			}
		}
	}
	rawNeed := 4 + rows + rows*8 + int(totalArena)
	rawScratch := e.resizeRawScratch(rawNeed)
	binary.LittleEndian.PutUint32(rawScratch[0:4], uint32(totalArena))
	kindBase := 4
	wordBase := 4 + rows
	dataOff := 4 + rows + rows*8
	curOff := 0
	for i := 0; i < rows; i++ {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			rawScratch[kindBase+i] = uint8(DynNull)
			binary.LittleEndian.PutUint64(rawScratch[wordBase+i*8:wordBase+i*8+8], 0)
			continue
		}
		k := DynamicKind(kinds[i])
		rawScratch[kindBase+i] = uint8(k)
		if k == DynBytes || k == DynJSON {
			w := words[i]
			off := int(w >> refOffBits)
			length := int(w & refLenMask)
			binary.LittleEndian.PutUint64(rawScratch[wordBase+i*8:wordBase+i*8+8], PackRef(curOff, length))
			copy(rawScratch[dataOff:dataOff+length], arena[off:off+length])
			curOff += length
			dataOff += length
		} else {
			binary.LittleEndian.PutUint64(rawScratch[wordBase+i*8:wordBase+i*8+8], words[i])
		}
	}

	if out, ok := e.tryLZ4(dst, rawScratch); ok {
		return out, EncLZ4, nil
	}
	dst = append(dst, rawScratch...)
	return dst, EncRaw, nil
}

func (e *StripeEncoder) tryLZ4(dst, raw []byte) ([]byte, bool) {
	if len(raw) < 32 || len(raw) > stripeMaxArenaSize {
		return dst, false
	}
	bound := lz4.CompressBlockBound(len(raw))
	if cap(e.lz4Scratch) < bound {
		e.lz4Scratch = make([]byte, bound)
	} else {
		e.lz4Scratch = e.lz4Scratch[:bound]
	}
	if e.lz4Comp == nil {
		e.lz4Comp = &lz4.Compressor{}
	}
	n, err := e.lz4Comp.CompressBlock(raw, e.lz4Scratch)
	if err != nil || n == 0 || n+4 >= len(raw) {
		return dst, false
	}
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(raw)))
	dst = append(dst, e.lz4Scratch[:n]...)
	return dst, true
}

func extendUninit(dst []byte, n int) ([]byte, []byte) {
	start := len(dst)
	if cap(dst)-start >= n {
		dst = dst[:start+n]
		return dst, dst[start:]
	}
	next := make([]byte, start+n, max(cap(dst)*2, start+n))
	copy(next, dst)
	return next, next[start:]
}
