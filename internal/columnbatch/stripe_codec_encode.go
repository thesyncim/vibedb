package columnbatch

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"sync"

	"github.com/pierrec/lz4/v4"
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

var stripeEncoderPool = sync.Pool{
	New: func() any {
		return &StripeEncoder{}
	},
}

func putStripeEncoder(e *StripeEncoder) {
	e.ResetScratch()
	stripeEncoderPool.Put(e)
}

// ResetScratch releases oversized buffers before reusing a stripe encoder.
func (e *StripeEncoder) ResetScratch() {
	if cap(e.rawScratch) > stripeEncoderPoolMaxCap {
		e.rawScratch = nil
	} else {
		e.rawScratch = e.rawScratch[:0]
	}
	if cap(e.lz4Scratch) > stripeEncoderPoolMaxCap {
		e.lz4Scratch = nil
	} else {
		e.lz4Scratch = e.lz4Scratch[:0]
	}
	e.dictEntries = e.dictEntries[:0]
	e.dictU64 = e.dictU64[:0]
	e.dictIndices = e.dictIndices[:0]
	if cap(e.dodScratch) > stripeEncoderPoolMaxCap {
		e.dodScratch = nil
	} else {
		e.dodScratch = e.dodScratch[:0]
	}
	if cap(e.alpScratch) > stripeEncoderPoolMaxCap {
		e.alpScratch = nil
	} else {
		e.alpScratch = e.alpScratch[:0]
	}
	if cap(e.alpMantissas)*8 > stripeEncoderPoolMaxCap {
		e.alpMantissas = nil
	} else {
		e.alpMantissas = e.alpMantissas[:0]
	}
	e.alpExcIdx = e.alpExcIdx[:0]
	e.alpExcBits = e.alpExcBits[:0]
	e.dhOrder = e.dhOrder[:0]
	e.dhRemap = e.dhRemap[:0]
	if cap(e.dhScratch) > stripeEncoderPoolMaxCap {
		e.dhScratch = nil
	} else {
		e.dhScratch = e.dhScratch[:0]
	}
	if cap(e.tplScratch) > stripeEncoderPoolMaxCap {
		e.tplScratch = nil
	} else {
		e.tplScratch = e.tplScratch[:0]
	}
	if cap(e.rleScratch) > stripeEncoderPoolMaxCap {
		e.rleScratch = nil
	} else {
		e.rleScratch = e.rleScratch[:0]
	}
	if e.fsst != nil {
		if cap(e.fsst.outBuf) > stripeEncoderPoolMaxCap {
			e.fsst.outBuf = nil
		}
		if cap(e.fsst.stream) > stripeEncoderPoolMaxCap {
			e.fsst.stream = nil
		}
		if cap(e.fsst.offsets)*4 > stripeEncoderPoolMaxCap {
			e.fsst.offsets = nil
		}
	}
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
	enc := stripeEncoderPool.Get().(*StripeEncoder)
	out, err := enc.EncodeBatch(dst, b)
	putStripeEncoder(enc)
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
	enc := stripeEncoderPool.Get().(*StripeEncoder)
	out, err := enc.EncodeWideStripe(dst, wb)
	putStripeEncoder(enc)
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
		return encodeBoolColumn(dst, col, rows)
	case TypeBytes:
		return e.encodeBytesColumn(dst, col, rows)
	case TypeDynamic:
		return e.encodeDynamicColumn(dst, col, rows)
	default:
		return nil, 0, ErrInvalidColumn
	}
}

func (e *StripeEncoder) buildU64Dict(col *Column, rows int) (dictCount int, bw int, dictBytes int, ok bool) {
	e.resetDictTable()
	table := (*[dictBuildTableSize]uint64)(e.dhTable)
	gen := uint64(e.dictGen)
	genPrefix := gen << 48
	dictU64 := e.dictU64[:0]
	indices := e.resizeDictIndices(rows)
	_ = indices[rows-1]
	hasNulls := col.hasNulls
	nulls := col.Nulls
	f64Vals := col.F64[:rows]

	const hashMul uint64 = 0x9e3779b97f4a7c15
	for i := 0; i < rows; i++ {
		var u uint64
		if !hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
			u = math.Float64bits(f64Vals[i])
		} else if len(dictU64) > 0 {
			// Carry code 0 for NULL slots so NULLs never inflate dictionary cardinality.
			indices[i] = 0
			continue
		}
		h := (u ^ (u >> 30)) * hashMul
		h ^= h >> 33
		genTag := genPrefix | (uint64(uint32(h>>32)) << 16)
		pos := int(h) & dictBuildTableMask
		var idx uint32
		for {
			slot := table[pos]
			if slot>>48 != gen {
				if len(dictU64) >= maxScalarDictEntries {
					e.dictU64 = dictU64[:0]
					return 0, 0, 0, false
				}
				idx = uint32(len(dictU64))
				table[pos] = genTag | uint64(idx)
				dictU64 = append(dictU64, u)
				break
			}
			if slot&^uint64(0xffff) == genTag {
				candIdx := uint32(slot & 0xffff)
				if dictU64[candIdx] == u {
					idx = candIdx
					break
				}
			}
			pos = (pos + 1) & dictBuildTableMask
		}
		indices[i] = idx
	}
	e.dictU64 = dictU64
	dictCount = len(dictU64)
	if dictCount == 0 {
		return 0, 0, 0, false
	}
	bw = bits.Len32(uint32(dictCount - 1))
	dictBytes = 3 + dictCount*8 + packedByteLen(rows, bw)
	return dictCount, bw, dictBytes, true
}

func (e *StripeEncoder) appendU64Dict(dst []byte, dictCount, bw int) []byte {
	dst = binary.LittleEndian.AppendUint16(dst, uint16(dictCount))
	dst = append(dst, uint8(bw))
	for _, u := range e.dictU64[:dictCount] {
		dst = binary.LittleEndian.AppendUint64(dst, u)
	}
	return packUint32(dst, e.dictIndices, bw)
}

func (e *StripeEncoder) encodeInt64Column(dst []byte, col *Column, rows int) ([]byte, Encoding, error) {
	if len(col.I64) < rows {
		return nil, 0, ErrInvalidColumn
	}
	vals := col.I64[:rows]
	hasNulls := col.hasNulls

	var firstVal, v0, minV, maxV, deltaMin, deltaMax int64
	runs := 1
	deltaBW := 64
	deltaBytes := math.MaxInt

	if !hasNulls {
		v0 = vals[0]
		firstVal = v0
		if rows == 1 {
			dst = binary.LittleEndian.AppendUint64(dst, uint64(v0))
			return dst, EncConst, nil
		}
		minV, maxV, deltaMin, deltaMax, runs = analyzeInt64StatsDense(vals)
		if minV == maxV {
			dst = binary.LittleEndian.AppendUint64(dst, uint64(v0))
			return dst, EncConst, nil
		}
		deltaSpan := uint64(deltaMax) - uint64(deltaMin)
		deltaBW = bits.Len64(deltaSpan)
		deltaBytes = 2 + 8 + 8 + packedByteLen(rows-1, deltaBW)
	} else {
		nulls := col.Nulls
		// Find first non-null value so leading NULLs carry it forward instead of dummy 0s.
		firstSet := false
		for i := 0; i < rows; i++ {
			if (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
				firstVal = vals[i]
				firstSet = true
				break
			}
		}
		if !firstSet {
			dst = binary.LittleEndian.AppendUint64(dst, 0)
			return dst, EncConst, nil
		}
		v0 = vals[0]
		if (nulls[0] & 1) != 0 {
			v0 = firstVal
		}
		if rows == 1 {
			dst = binary.LittleEndian.AppendUint64(dst, uint64(v0))
			return dst, EncConst, nil
		}
		v1 := vals[1]
		if (nulls[0]>>1)&1 != 0 {
			v1 = v0
		}
		minV, maxV = v0, v0
		if v1 < minV {
			minV = v1
		} else if v1 > maxV {
			maxV = v1
		}
		d0 := int64(uint64(v1) - uint64(v0))
		deltaMin, deltaMax = d0, d0
		if v1 != v0 {
			runs = 2
		}
		prev := v1
		for i := 2; i < rows; i++ {
			v := vals[i]
			if (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
				v = prev
			}
			if v < minV {
				minV = v
			} else if v > maxV {
				maxV = v
			}
			d := int64(uint64(v) - uint64(prev))
			if d < deltaMin {
				deltaMin = d
			} else if d > deltaMax {
				deltaMax = d
			}
			if v != prev {
				runs++
				prev = v
			}
		}
		if minV == maxV {
			dst = binary.LittleEndian.AppendUint64(dst, uint64(firstVal))
			return dst, EncConst, nil
		}
		deltaSpan := uint64(deltaMax) - uint64(deltaMin)
		deltaBW = bits.Len64(deltaSpan)
		deltaBytes = 2 + 8 + 8 + packedByteLen(rows-1, deltaBW)
	}

	forSpan := uint64(maxV) - uint64(minV)
	forBW := bits.Len64(forSpan)
	forBytes := 2 + 8 + packedByteLen(rows, forBW)
	rleBytes := 4 + runs*10
	rawBytes := rows * 8

	bestSize := rawBytes
	bestEnc := EncRaw
	useDelta := false
	if forBytes < bestSize {
		bestSize = forBytes
		bestEnc = EncDeltaFOR
		useDelta = false
	}
	if deltaBytes < bestSize {
		bestSize = deltaBytes
		bestEnc = EncDeltaFOR
		useDelta = true
	}
	if rleBytes < bestSize {
		bestSize = rleBytes
		bestEnc = EncRLE
	}
	// Try 64-row mini-block Delta-of-Delta (EncDoD) and pick when strictly smaller.
	var dodEncoded []byte
	if enc, ok := e.tryEncodeDoD(col, rows, bestSize); ok {
		bestSize = len(enc)
		bestEnc = EncDoD
		dodEncoded = enc
	}
	// Try sorted canonical-hash-anchored dictionary (EncDict, up to 8192 entries).
	var dictEncoded []byte
	if rows >= 8 && bestSize > rows*2 {
		if enc, ok := e.tryEncodeDictInt64(col, rows, bestSize); ok {
			bestSize = len(enc)
			bestEnc = EncDict
			dictEncoded = enc
		}
	}

	switch bestEnc {
	case EncDoD:
		dst = append(dst, dodEncoded...)
		return dst, EncDoD, nil

	case EncDict:
		dst = append(dst, dictEncoded...)
		return dst, EncDict, nil

	case EncDeltaFOR:
		if useDelta {
			dst = append(dst, 1 /*DeltaFOR*/, uint8(deltaBW))
			dst = binary.LittleEndian.AppendUint64(dst, uint64(v0))
			dst = binary.LittleEndian.AppendUint64(dst, uint64(deltaMin))
			dst = packDeltaInt64(dst, col, vals, firstVal, deltaMin, deltaBW)
		} else {
			dst = append(dst, 0 /*FOR*/, uint8(forBW))
			dst = binary.LittleEndian.AppendUint64(dst, uint64(minV))
			dst = packFORInt64(dst, col, vals, firstVal, minV, forBW)
		}
		return dst, EncDeltaFOR, nil

	case EncRLE:
		nulls := col.Nulls
		dst = binary.LittleEndian.AppendUint32(dst, uint32(runs))
		runVal := v0
		runLen := uint16(1)
		for i := 1; i < rows; i++ {
			v := vals[i]
			if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
				v = runVal
			}
			if v == runVal {
				runLen++
			} else {
				dst = binary.LittleEndian.AppendUint16(dst, runLen)
				dst = binary.LittleEndian.AppendUint64(dst, uint64(runVal))
				runVal = v
				runLen = 1
			}
		}
		dst = binary.LittleEndian.AppendUint16(dst, runLen)
		dst = binary.LittleEndian.AppendUint64(dst, uint64(runVal))
		return dst, EncRLE, nil

	default:
		// Try LZ4 over raw if raw is selected.
		rawScratch := e.resizeRawScratch(rows * 8)
		for i, v := range vals {
			binary.LittleEndian.PutUint64(rawScratch[i*8:i*8+8], uint64(v))
		}
		if out, ok := e.tryLZ4(dst, rawScratch); ok {
			return out, EncLZ4, nil
		}
		dst = append(dst, rawScratch...)
		return dst, EncRaw, nil
	}
}

func (e *StripeEncoder) encodeFloat64Column(dst []byte, col *Column, rows int) ([]byte, Encoding, error) {
	if len(col.F64) < rows {
		return nil, 0, ErrInvalidColumn
	}
	vals := col.F64[:rows]
	hasNulls := col.hasNulls
	nulls := col.Nulls

	// Single pass: check EncConst (bitwise exact), null-aware RLE runs, and
	// common trailing zero bytes (for lossless compact IEEE 754 storage).
	firstSet := false
	var firstBits uint64
	if !hasNulls {
		firstBits = math.Float64bits(vals[0])
		firstSet = true
	} else {
		for i := 0; i < rows; i++ {
			if (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
				firstBits = math.Float64bits(vals[i])
				firstSet = true
				break
			}
		}
	}
	if !firstSet {
		dst = binary.LittleEndian.AppendUint64(dst, 0)
		return dst, EncConst, nil
	}
	if rows == 1 {
		dst = binary.LittleEndian.AppendUint64(dst, firstBits)
		return dst, EncConst, nil
	}

	b0 := math.Float64bits(vals[0])
	if hasNulls && (nulls[0]&1) != 0 {
		b0 = firstBits
	}
	orBits := b0
	prevBits := b0
	runs := 1
	allSame := true
	if !hasNulls {
		for _, v := range vals[1:] {
			b := math.Float64bits(v)
			orBits |= b
			if b != prevBits {
				allSame = false
				runs++
				prevBits = b
			}
		}
	} else {
		for i := 1; i < rows; i++ {
			b := math.Float64bits(vals[i])
			if (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
				b = prevBits
			}
			orBits |= b
			if b != prevBits {
				allSame = false
				runs++
				prevBits = b
			}
		}
	}
	if allSame {
		dst = binary.LittleEndian.AppendUint64(dst, firstBits)
		return dst, EncConst, nil
	}

	rawBytes := rows * 8
	bestSize := rawBytes
	bestEnc := EncRaw

	tzBytes := bits.TrailingZeros64(orBits) >> 3
	if tzBytes > 7 {
		tzBytes = 7
	}
	if tzBytes >= 1 {
		compactBytes := 1 + rows*(8-tzBytes)
		if compactBytes < bestSize {
			bestSize = compactBytes
			bestEnc = EncDeltaFOR
		}
	}
	rleBytes := 4 + runs*10
	if rleBytes < bestSize {
		bestSize = rleBytes
		bestEnc = EncRLE
	}
	dictCount, dictBW := 0, 0
	if rows >= 8 && bestSize > rows*2 {
		if dc, dbw, dBytes, ok := e.buildU64Dict(col, rows); ok && dBytes < bestSize {
			bestSize = dBytes
			bestEnc = EncDict
			dictCount = dc
			dictBW = dbw
		}
	}
	var alpEncoded []byte
	if enc, ok := e.tryEncodeALP(col, rows, bestSize); ok {
		bestSize = len(enc)
		bestEnc = EncALP
		alpEncoded = enc
	}

	switch bestEnc {
	case EncALP:
		dst = append(dst, alpEncoded...)
		return dst, EncALP, nil

	case EncDict:
		dst = e.appendU64Dict(dst, dictCount, dictBW)
		return dst, EncDict, nil

	case EncRLE:
		dst = binary.LittleEndian.AppendUint32(dst, uint32(runs))
		runBits := b0
		runLen := uint16(1)
		for i := 1; i < rows; i++ {
			b := math.Float64bits(vals[i])
			if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
				b = runBits
			}
			if b == runBits {
				runLen++
			} else {
				dst = binary.LittleEndian.AppendUint16(dst, runLen)
				dst = binary.LittleEndian.AppendUint64(dst, runBits)
				runBits = b
				runLen = 1
			}
		}
		dst = binary.LittleEndian.AppendUint16(dst, runLen)
		dst = binary.LittleEndian.AppendUint64(dst, runBits)
		return dst, EncRLE, nil

	case EncDeltaFOR:
		keep := 8 - tzBytes
		shift := uint(tzBytes * 8)
		dst = append(dst, uint8(tzBytes))
		var out []byte
		dst, out = extendUninit(dst, rows*keep)
		if keep == 4 && !hasNulls {
			_ = out[rows*4-1]
			for i, v := range vals {
				binary.LittleEndian.PutUint32(out[i*4:i*4+4], uint32(math.Float64bits(v)>>32))
			}
			return dst, EncDeltaFOR, nil
		}
		pos := 0
		for i, v := range vals {
			var u uint64
			if !hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
				u = math.Float64bits(v) >> shift
			}
			for k := 0; k < keep; k++ {
				out[pos+k] = byte(u >> uint(k*8))
			}
			pos += keep
		}
		return dst, EncDeltaFOR, nil

	default:
		rawScratch := e.resizeRawScratch(rows * 8)
		for i, v := range vals {
			binary.LittleEndian.PutUint64(rawScratch[i*8:i*8+8], math.Float64bits(v))
		}
		if out, ok := e.tryLZ4(dst, rawScratch); ok {
			return out, EncLZ4, nil
		}
		dst = append(dst, rawScratch...)
		return dst, EncRaw, nil
	}
}

func encodeBoolColumn(dst []byte, col *Column, rows int) ([]byte, Encoding, error) {
	nw := NullWords(rows)
	if len(col.Bools) < nw {
		return nil, 0, ErrInvalidColumn
	}
	// Word-at-a-time EncConst check across valid bits.
	var anyTrue, anyFalse bool
	hasNulls := col.hasNulls
	nulls := col.Nulls
	for w := 0; w < nw; w++ {
		validMask := ^uint64(0)
		if w == nw-1 && (rows&63) != 0 {
			validMask = (uint64(1) << uint(rows&63)) - 1
		}
		if hasNulls {
			validMask &^= nulls[w]
		}
		if validMask == 0 {
			continue
		}
		bw := col.Bools[w]
		if bw&validMask != 0 {
			anyTrue = true
		}
		if (^bw)&validMask != 0 {
			anyFalse = true
		}
		if anyTrue && anyFalse {
			break
		}
	}
	if anyTrue != anyFalse {
		var b byte
		if anyTrue {
			b = 1
		}
		dst = append(dst, b)
		return dst, EncConst, nil
	}

	// Count boolean runs using word-level XOR transitions when !hasNulls and rows >= 64.
	if !hasNulls && nw >= 2 {
		firstBit := col.Bools[0] & 1
		prevBit := firstBit
		runs := 1
		for w := 0; w < nw; w++ {
			word := col.Bools[w]
			shifted := (word << 1) | prevBit
			diff := word ^ shifted
			if w == nw-1 && (rows&63) != 0 {
				diff &= (uint64(1) << uint(rows&63)) - 1
			}
			runs += bits.OnesCount64(diff)
			prevBit = word >> 63
		}
		if 5+runs*2 < nw*8 {
			dst = append(dst, byte(firstBit))
			dst = binary.LittleEndian.AppendUint32(dst, uint32(runs))
			curBit := firstBit
			runLen := uint16(0)
			for i := 0; i < rows; i++ {
				b := (col.Bools[i>>6] >> (uint(i) & 63)) & 1
				if b == curBit {
					runLen++
				} else {
					dst = binary.LittleEndian.AppendUint16(dst, runLen)
					curBit = b
					runLen = 1
				}
			}
			dst = binary.LittleEndian.AppendUint16(dst, runLen)
			return dst, EncRLE, nil
		}
	}

	for w := 0; w < nw; w++ {
		word := col.Bools[w]
		if w == nw-1 && (rows&63) != 0 {
			word &= (uint64(1) << uint(rows&63)) - 1
		}
		dst = binary.LittleEndian.AppendUint64(dst, word)
	}
	return dst, EncRaw, nil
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
				bestSize = n + 4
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
