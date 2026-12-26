package columnbatch

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"math/bits"
	"sync"

	"github.com/pierrec/lz4/v4"
)

// Columnar stripe format constants.
const (
	StripeVersion uint8 = 1

	stripeHeaderSize        = 16
	stripeMaxColName        = 256
	stripeMaxArenaSize      = 64 << 20 // 64 MiB fail-closed cap per column
	maxDictEntries          = 2048
	dictHashTableSize       = 4096 // power of 2, load factor <= 0.5 for maxDictEntries
	dictHashTableMask       = dictHashTableSize - 1
	stripeEncoderPoolMaxCap = 1 << 20 // 1 MiB scratch cap retained in sync.Pool

	colFlagAllValid uint8 = 1 << 0
	colFlagAllNull  uint8 = 1 << 1
	colFlagKnown    uint8 = colFlagAllValid | colFlagAllNull

	stripeFlagWide uint8 = 1 << 0
)

var (
	StripeMagic = [4]byte{'V', 'C', 'S', 'B'}
	crc32cTable = crc32c.Table
)

// Encoding identifies the physical encoding of a column stripe.
type Encoding uint8

const (
	EncRaw Encoding = iota + 1
	EncDeltaFOR
	EncDict
	EncRLE
	EncConst
	EncAllNull
	EncLZ4
	EncDoD
	EncALP
	EncDictHash
	EncFSST
	EncTemplate
)

func (e Encoding) valid() bool {
	return e >= EncRaw && e <= EncTemplate
}

// String returns a human-readable encoding name.
func (e Encoding) String() string {
	switch e {
	case EncRaw:
		return "raw"
	case EncDeltaFOR:
		return "delta_for"
	case EncDict:
		return "dict"
	case EncRLE:
		return "rle"
	case EncConst:
		return "const"
	case EncAllNull:
		return "all_null"
	case EncLZ4:
		return "lz4"
	case EncDoD:
		return "dod"
	case EncALP:
		return "alp"
	case EncDictHash:
		return "dict_hash"
	case EncFSST:
		return "fsst"
	case EncTemplate:
		return "template"
	default:
		return fmt.Sprintf("Encoding(%d)", uint8(e))
	}
}

// Codec sentinel errors.
var (
	ErrCorruptStream   = errors.New("columnbatch: corrupt stripe stream")
	ErrBadMagic        = errors.New("columnbatch: invalid stripe magic")
	ErrBadVersion      = errors.New("columnbatch: unsupported stripe version")
	ErrBadFlags        = errors.New("columnbatch: unsupported stripe flags")
	ErrBadCRC          = errors.New("columnbatch: stripe CRC32C mismatch")
	ErrInvalidBatch    = errors.New("columnbatch: invalid batch")
	ErrInvalidColumn   = errors.New("columnbatch: invalid column metadata")
	ErrInvalidEncoding = errors.New("columnbatch: invalid column encoding")
	ErrBoundsExceeded  = errors.New("columnbatch: stripe bounds exceeded")
)

func computeStripeCRC(buf []byte) uint32 {
	h := crc32.Update(0, crc32cTable, buf[:12])
	return crc32.Update(h, crc32cTable, buf[stripeHeaderSize:])
}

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
	dictTable    []uint64 // open-addressed slots: [gen:16 | hashTag:32 | dictIdx:16]
	dictGen      uint16
	dictEntries  []dictEntry // unique entries (zero Go pointers)
	dictU64      []uint64    // unique 64-bit scalar values for Int64/Float64 EncDict
	dictIndices  []uint32    // per-row dictionary codes
	dodScratch   []byte
	alpScratch   []byte
	alpMantissas []int64
	alpExcIdx    []uint32
	alpExcBits   []uint64
	dhTable      []uint64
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

func (e *StripeEncoder) resetDictTable() {
	if len(e.dictTable) != dictHashTableSize {
		e.dictTable = make([]uint64, dictHashTableSize)
		e.dictGen = 1
		return
	}
	e.dictGen++
	if e.dictGen == 0 {
		clear(e.dictTable)
		e.dictGen = 1
	}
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
	if b.Rows < 0 || b.Rows > MaxBatchRows {
		return nil, fmt.Errorf("%w: rows=%d", ErrInvalidBatch, b.Rows)
	}
	if len(b.Cols) > MaxBatchCols {
		return nil, fmt.Errorf("%w: cols=%d", ErrInvalidBatch, len(b.Cols))
	}
	nw := NullWords(b.Rows)
	for i := range b.Cols {
		col := &b.Cols[i]
		if !col.Type.Valid() {
			return nil, fmt.Errorf("%w: col %d type=%v", ErrInvalidColumn, i, col.Type)
		}
		if col.Rows != b.Rows {
			return nil, fmt.Errorf("%w: col %d rows=%d want %d", ErrInvalidColumn, i, col.Rows, b.Rows)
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
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(len(b.Cols)))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(b.Rows))
	start := len(dst)
	dst = append(dst, hdr[:]...)

	for i := range b.Cols {
		var err error
		dst, err = e.encodeColumn(dst, &b.Cols[i], b.Rows)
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

const maxScalarDictEntries = 256

func (e *StripeEncoder) buildU64Dict(col *Column, rows int, isFloat bool) (dictCount int, bw int, dictBytes int, ok bool) {
	e.resetDictTable()
	table := (*[dictHashTableSize]uint64)(e.dictTable)
	gen := uint64(e.dictGen)
	genPrefix := gen << 48
	dictU64 := e.dictU64[:0]
	indices := e.resizeDictIndices(rows)
	_ = indices[rows-1]
	hasNulls := col.hasNulls
	nulls := col.Nulls
	var i64Vals []int64
	var f64Vals []float64
	if isFloat {
		f64Vals = col.F64[:rows]
	} else {
		i64Vals = col.I64[:rows]
	}

	const hashMul uint64 = 0x9e3779b97f4a7c15
	for i := 0; i < rows; i++ {
		var u uint64
		if !hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
			if isFloat {
				u = math.Float64bits(f64Vals[i])
			} else {
				u = uint64(i64Vals[i])
			}
		} else if len(dictU64) > 0 {
			// Carry code 0 for NULL slots so NULLs never inflate dictionary cardinality.
			indices[i] = 0
			continue
		}
		h := (u ^ (u >> 30)) * hashMul
		h ^= h >> 33
		genTag := genPrefix | (uint64(uint32(h>>32)) << 16)
		pos := int(h) & dictHashTableMask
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
			pos = (pos + 1) & dictHashTableMask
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
	// Try dictionary encoding for wide-span low-cardinality int64 columns
	// (e.g. scattered 64-bit IDs, epoch timestamps, or sparse decimal tiers).
	dictCount, dictBW := 0, 0
	if rows >= 8 && bestSize > rows*2 {
		if dc, dbw, dBytes, ok := e.buildU64Dict(col, rows, false); ok && dBytes < bestSize {
			bestSize = dBytes
			bestEnc = EncDict
			dictCount = dc
			dictBW = dbw
		}
	}
	// Try 64-row mini-block Delta-of-Delta (EncDoD) and pick when strictly smaller.
	var dodEncoded []byte
	if enc, ok := e.tryEncodeDoD(col, rows, bestSize); ok {
		bestSize = len(enc)
		bestEnc = EncDoD
		dodEncoded = enc
	}
	// Try sorted canonical-hash-anchored dictionary (EncDictHash, up to 8192 entries).
	var dhEncoded []byte
	if rows >= 8 && bestSize > rows*2 {
		if enc, ok := e.tryEncodeDictHashInt64(col, rows, bestSize); ok {
			bestSize = len(enc)
			bestEnc = EncDictHash
			dhEncoded = enc
		}
	}

	switch bestEnc {
	case EncDoD:
		dst = append(dst, dodEncoded...)
		return dst, EncDoD, nil

	case EncDictHash:
		dst = append(dst, dhEncoded...)
		return dst, EncDictHash, nil

	case EncDict:
		dst = e.appendU64Dict(dst, dictCount, dictBW)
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
		if dc, dbw, dBytes, ok := e.buildU64Dict(col, rows, true); ok && dBytes < bestSize {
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

// dictKeyShort extracts inline head/tail words covering every byte for len <= 16
// and computes a fast ephemeral 64-bit hash for dictionary encoding.
// Kept compact so the >=8B fast path inlines directly into encodeBytesColumn.
func dictKeyShort(s []byte) (head, tail, h uint64) {
	const (
		p1 uint64 = 0x9e3779b185ebca87
		p3 uint64 = 0x165667b19e3779f9
	)
	n := len(s)
	if n >= 8 {
		head = binary.LittleEndian.Uint64(s[0:8])
		tail = binary.LittleEndian.Uint64(s[n-8 : n])
		h = (head ^ bits.RotateLeft64(tail, 31) ^ uint64(n)*p3) * p1
		return head, tail, h ^ (h >> 33)
	}
	return dictKeyTiny(s)
}

func dictKeyTiny(s []byte) (head, tail, h uint64) {
	const (
		p1 uint64 = 0x9e3779b185ebca87
		p2 uint64 = 0xc2b2ae3d27d4eb4f
		p3 uint64 = 0x165667b19e3779f9
	)
	n := len(s)
	if n == 0 {
		return 0, 0, p3
	}
	if n >= 4 {
		head = uint64(binary.LittleEndian.Uint32(s[0:4])) | (uint64(binary.LittleEndian.Uint32(s[n-4:n])) << 32)
	} else {
		head = uint64(s[0]) | (uint64(s[n>>1]) << 8) | (uint64(s[n-1]) << 16)
	}
	h = (head ^ uint64(n)*p2) * p1
	return head, 0, h ^ (h >> 33)
}

func dictHashBytesTail(s []byte, h uint64) uint64 {
	const (
		p1 uint64 = 0x9e3779b185ebca87
		p2 uint64 = 0xc2b2ae3d27d4eb4f
	)
	n := len(s)
	step := 8
	if n > 128 {
		step = n >> 3
	}
	for i := 8; i+8 <= n-8; i += step {
		h = bits.RotateLeft64(h^binary.LittleEndian.Uint64(s[i:i+8])*p2, 31) * p1
	}
	return h ^ (h >> 33)
}

func (e *StripeEncoder) dictProbeHasRepeat(
	col *Column,
	refs []uint64,
	arena []byte,
	arenaLenU64 uint64,
	entries []dictEntry,
	rows, start int,
) bool {
	const maxProbes = 32
	rem := rows - start
	step := rem / maxProbes
	if step < 1 {
		step = 1
	} else if step > 1 {
		step |= 1 // keep odd to avoid lockstep with power-of-two periods
	}
	table := (*[dictHashTableSize]uint64)(e.dictTable)
	gen := uint64(e.dictGen)
	genPrefix := gen << 48
	hasNulls := col.hasNulls
	nulls := col.Nulls
	var prevSlice []byte
	hasPrev := false

	for p := start; p < rows; p += step {
		var s []byte
		if !hasNulls || (nulls[p>>6]>>(uint(p)&63))&1 == 0 {
			rawRef := refs[p]
			uOff := rawRef >> refOffBits
			uLen := rawRef & refLenMask
			if uOff > arenaLenU64 || uLen > arenaLenU64-uOff {
				return false
			}
			if uLen > 0 {
				s = arena[int(uOff):int(uOff+uLen)]
			}
		}
		if hasPrev && bytes.Equal(s, prevSlice) {
			return true
		}
		prevSlice = s
		hasPrev = true

		head, tail, h := dictKeyShort(s)
		if len(s) > 16 {
			h = dictHashBytesTail(s, h)
		}
		genTag := genPrefix | (uint64(uint32(h>>32)) << 16)
		pos := int(h) & dictHashTableMask
		for {
			slot := table[pos]
			if slot>>48 != gen {
				break
			}
			if slot&^uint64(0xffff) == genTag {
				cand := entries[slot&0xffff]
				candLen := int(cand.ref & refLenMask)
				if candLen == len(s) && cand.head == head && cand.tail == tail {
					if candLen <= 16 {
						return true
					}
					candOff := int(cand.ref >> refOffBits)
					if bytes.Equal(arena[candOff+8:candOff+candLen-8], s[8:candLen-8]) {
						return true
					}
				}
			}
			pos = (pos + 1) & dictHashTableMask
		}
	}
	return false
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

	// 2. Try EncDictHash (sorted, canonical-hash-anchored, up to 8192 entries)
	//    and EncRLE over its sorted dictionary codes when dictCount <= maxDictEntries.
	//    Dictionary encodings enable zero-decompress join/filter/group-by and preserve
	//    HasDict() == true, so when a low-cardinality column compresses smaller than
	//    raw via dictionary (or dict+RLE), prefer it over non-queryable LZ4.
	if rows >= 4 {
		enc, ok, err := e.tryEncodeDictHashBytes(col, rows, bestSize)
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
			return dst, EncDictHash, nil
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

// packedByteLen returns the exact byte length to pack count values of bitWidth bits.
func packedByteLen(count, bitWidth int) int {
	if count == 0 || bitWidth == 0 {
		return 0
	}
	return (count*bitWidth + 7) >> 3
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

func packFORInt64(dst []byte, col *Column, vals []int64, firstVal, base int64, bw int) []byte {
	n := len(vals)
	if bw == 0 || n == 0 {
		return dst
	}
	hasNulls := col.hasNulls
	prev := firstVal
	if bw == 64 {
		for i, v := range vals {
			if hasNulls && col.IsNull(i) {
				v = prev
			} else {
				prev = v
			}
			dst = binary.LittleEndian.AppendUint64(dst, uint64(v)-uint64(base))
		}
		return dst
	}
	need := packedByteLen(n, bw)
	var out []byte
	dst, out = extendUninit(dst, need)
	baseU := uint64(base)
	if !hasNulls {
		switch bw {
		case 1:
			fullBytes := n >> 3
			for bi := 0; bi < fullBytes; bi++ {
				w := vals[bi<<3 : (bi<<3)+8 : (bi<<3)+8]
				out[bi] = byte(((uint64(w[0]) - baseU) & 1) | (((uint64(w[1]) - baseU) & 1) << 1) |
					(((uint64(w[2]) - baseU) & 1) << 2) | (((uint64(w[3]) - baseU) & 1) << 3) |
					(((uint64(w[4]) - baseU) & 1) << 4) | (((uint64(w[5]) - baseU) & 1) << 5) |
					(((uint64(w[6]) - baseU) & 1) << 6) | (((uint64(w[7]) - baseU) & 1) << 7))
			}
			if rem := n & 7; rem != 0 {
				var b byte
				baseIdx := fullBytes << 3
				for k := 0; k < rem; k++ {
					b |= byte(((uint64(vals[baseIdx+k]) - baseU) & 1) << uint(k))
				}
				out[fullBytes] = b
			}
			return dst
		case 2:
			fullBytes := n >> 2
			for bi := 0; bi < fullBytes; bi++ {
				w := vals[bi<<2 : (bi<<2)+4 : (bi<<2)+4]
				out[bi] = byte(((uint64(w[0]) - baseU) & 3) | (((uint64(w[1]) - baseU) & 3) << 2) |
					(((uint64(w[2]) - baseU) & 3) << 4) | (((uint64(w[3]) - baseU) & 3) << 6))
			}
			if rem := n & 3; rem != 0 {
				var b byte
				baseIdx := fullBytes << 2
				for k := 0; k < rem; k++ {
					b |= byte(((uint64(vals[baseIdx+k]) - baseU) & 3) << uint(k*2))
				}
				out[fullBytes] = b
			}
			return dst
		case 4:
			fullBytes := n >> 1
			for bi := 0; bi < fullBytes; bi++ {
				j := bi << 1
				out[bi] = byte(((uint64(vals[j]) - baseU) & 0x0f) | (((uint64(vals[j+1]) - baseU) & 0x0f) << 4))
			}
			if n&1 != 0 {
				out[fullBytes] = byte((uint64(vals[n-1]) - baseU) & 0x0f)
			}
			return dst
		case 8:
			_ = out[n-1]
			for i, v := range vals {
				out[i] = byte(uint64(v) - baseU)
			}
			return dst
		case 16:
			_ = out[n*2-1]
			for i, v := range vals {
				binary.LittleEndian.PutUint16(out[i*2:i*2+2], uint16(uint64(v)-baseU))
			}
			return dst
		case 32:
			_ = out[n*4-1]
			for i, v := range vals {
				binary.LittleEndian.PutUint32(out[i*4:i*4+4], uint32(uint64(v)-baseU))
			}
			return dst
		}
		var acc uint64
		var accBits uint
		pos := 0
		ubw := uint(bw)
		for _, v := range vals {
			u := uint64(v) - baseU
			acc |= u << accBits
			accBits += ubw
			if accBits >= 64 {
				binary.LittleEndian.PutUint64(out[pos:pos+8], acc)
				pos += 8
				accBits -= 64
				if accBits > 0 {
					acc = u >> (ubw - accBits)
				} else {
					acc = 0
				}
			}
		}
		for accBits >= 8 {
			out[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
		if accBits > 0 {
			out[pos] = byte(acc)
		}
		return dst
	}
	var acc uint64
	var accBits uint
	pos := 0
	ubw := uint(bw)
	nulls := col.Nulls
	for i, v := range vals {
		if (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			v = prev
		} else {
			prev = v
		}
		u := uint64(v) - baseU
		acc |= u << accBits
		accBits += ubw
		if accBits >= 64 {
			binary.LittleEndian.PutUint64(out[pos:pos+8], acc)
			pos += 8
			accBits -= 64
			if accBits > 0 {
				acc = u >> (ubw - accBits)
			} else {
				acc = 0
			}
		}
	}
	for accBits >= 8 {
		out[pos] = byte(acc)
		pos++
		acc >>= 8
		accBits -= 8
	}
	if accBits > 0 {
		out[pos] = byte(acc)
	}
	return dst
}

func packDeltaInt64(dst []byte, col *Column, vals []int64, firstVal, minDelta int64, bw int) []byte {
	if bw == 0 || len(vals) <= 1 {
		return dst
	}
	hasNulls := col.hasNulls
	prev := vals[0]
	if hasNulls && col.IsNull(0) {
		prev = firstVal
	}
	if bw == 64 {
		for i := 1; i < len(vals); i++ {
			v := vals[i]
			if hasNulls && col.IsNull(i) {
				v = prev
			}
			d := uint64(v) - uint64(prev)
			prev = v
			dst = binary.LittleEndian.AppendUint64(dst, d-uint64(minDelta))
		}
		return dst
	}
	tail := vals[1:]
	m := len(tail)
	need := packedByteLen(m, bw)
	var out []byte
	dst, out = extendUninit(dst, need)
	minU := uint64(minDelta)
	if !hasNulls {
		prevU := uint64(vals[0])
		switch bw {
		case 8:
			_ = out[m-1]
			for i, v := range tail {
				cur := uint64(v)
				out[i] = byte(cur - prevU - minU)
				prevU = cur
			}
			return dst
		case 16:
			_ = out[m*2-1]
			for i, v := range tail {
				cur := uint64(v)
				binary.LittleEndian.PutUint16(out[i*2:i*2+2], uint16(cur-prevU-minU))
				prevU = cur
			}
			return dst
		case 32:
			_ = out[m*4-1]
			for i, v := range tail {
				cur := uint64(v)
				binary.LittleEndian.PutUint32(out[i*4:i*4+4], uint32(cur-prevU-minU))
				prevU = cur
			}
			return dst
		}
		var acc uint64
		var accBits uint
		pos := 0
		ubw := uint(bw)
		for _, v := range tail {
			cur := uint64(v)
			u := cur - prevU - minU
			prevU = cur
			acc |= u << accBits
			accBits += ubw
			if accBits >= 64 {
				binary.LittleEndian.PutUint64(out[pos:pos+8], acc)
				pos += 8
				accBits -= 64
				if accBits > 0 {
					acc = u >> (ubw - accBits)
				} else {
					acc = 0
				}
			}
		}
		for accBits >= 8 {
			out[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
		if accBits > 0 {
			out[pos] = byte(acc)
		}
		return dst
	}
	var acc uint64
	var accBits uint
	pos := 0
	ubw := uint(bw)
	nulls := col.Nulls
	for i := 1; i < len(vals); i++ {
		v := vals[i]
		if (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			v = prev
		}
		d := uint64(v) - uint64(prev)
		prev = v
		u := d - minU
		acc |= u << accBits
		accBits += ubw
		if accBits >= 64 {
			binary.LittleEndian.PutUint64(out[pos:pos+8], acc)
			pos += 8
			accBits -= 64
			if accBits > 0 {
				acc = u >> (ubw - accBits)
			} else {
				acc = 0
			}
		}
	}
	for accBits >= 8 {
		out[pos] = byte(acc)
		pos++
		acc >>= 8
		accBits -= 8
	}
	if accBits > 0 {
		out[pos] = byte(acc)
	}
	return dst
}

func packUint32(dst []byte, vals []uint32, bw int) []byte {
	n := len(vals)
	if bw == 0 || n == 0 {
		return dst
	}
	need := packedByteLen(n, bw)
	var out []byte
	dst, out = extendUninit(dst, need)
	switch bw {
	case 1:
		fullBytes := n >> 3
		for bi := 0; bi < fullBytes; bi++ {
			v := vals[bi<<3 : (bi<<3)+8]
			out[bi] = byte((v[0] & 1) | ((v[1] & 1) << 1) | ((v[2] & 1) << 2) | ((v[3] & 1) << 3) |
				((v[4] & 1) << 4) | ((v[5] & 1) << 5) | ((v[6] & 1) << 6) | ((v[7] & 1) << 7))
		}
		if rem := n & 7; rem != 0 {
			var b byte
			base := fullBytes << 3
			for k := 0; k < rem; k++ {
				b |= byte((vals[base+k] & 1) << uint(k))
			}
			out[fullBytes] = b
		}
		return dst
	case 2:
		fullBytes := n >> 2
		for bi := 0; bi < fullBytes; bi++ {
			v := vals[bi<<2 : (bi<<2)+4]
			out[bi] = byte((v[0] & 3) | ((v[1] & 3) << 2) | ((v[2] & 3) << 4) | ((v[3] & 3) << 6))
		}
		if rem := n & 3; rem != 0 {
			var b byte
			base := fullBytes << 2
			for k := 0; k < rem; k++ {
				b |= byte((vals[base+k] & 3) << uint(k*2))
			}
			out[fullBytes] = b
		}
		return dst
	case 4:
		fullBytes := n >> 1
		for bi := 0; bi < fullBytes; bi++ {
			j := bi << 1
			out[bi] = byte((vals[j] & 0x0f) | ((vals[j+1] & 0x0f) << 4))
		}
		if n&1 != 0 {
			out[fullBytes] = byte(vals[n-1] & 0x0f)
		}
		return dst
	case 8:
		_ = out[n-1]
		for i, v := range vals {
			out[i] = byte(v)
		}
		return dst
	case 16:
		_ = out[n*2-1]
		for i, v := range vals {
			binary.LittleEndian.PutUint16(out[i*2:i*2+2], uint16(v))
		}
		return dst
	}
	var acc uint64
	var accBits uint
	pos := 0
	ubw := uint(bw)
	for _, v := range vals {
		u := uint64(v)
		acc |= u << accBits
		accBits += ubw
		if accBits >= 64 {
			binary.LittleEndian.PutUint64(out[pos:pos+8], acc)
			pos += 8
			accBits -= 64
			if accBits > 0 {
				acc = u >> (ubw - accBits)
			} else {
				acc = 0
			}
		}
	}
	for accBits >= 8 {
		out[pos] = byte(acc)
		pos++
		acc >>= 8
		accBits -= 8
	}
	if accBits > 0 {
		out[pos] = byte(acc)
	}
	return dst
}

// DecodeBatchInto decodes a binary stripe into dst, reusing all backing
// buffers in dst to achieve 0 B/op, 0 allocs/op on warm decode.
// All bounds, 32-bit integer safety, and CRC32C checks are fail-closed.
type stripeColSpan struct {
	nameStart    int
	nameEnd      int
	colType      ColType
	enc          Encoding
	colFlags     uint8
	scale        int8
	payloadStart int
	payloadEnd   int
}

// EncodeWideStripe encodes a WideBatch (up to MaxWideStripeRows = 65536 rows)
// into a VCSB stripe using StripeVersion = 1. When rows > MaxBatchRows, header
// flag stripeFlagWide is set so standard MaxBatchRows decoders fail closed.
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
	if wb.Rows < 0 || wb.Rows > MaxWideStripeRows {
		return nil, fmt.Errorf("%w: rows=%d", ErrInvalidBatch, wb.Rows)
	}
	if len(wb.Cols) > MaxBatchCols {
		return nil, fmt.Errorf("%w: cols=%d", ErrInvalidBatch, len(wb.Cols))
	}
	nw := NullWords(wb.Rows)
	for i := range wb.Cols {
		col := &wb.Cols[i]
		if !col.Type.Valid() {
			return nil, fmt.Errorf("%w: col %d type=%v", ErrInvalidColumn, i, col.Type)
		}
		if col.Rows != wb.Rows {
			return nil, fmt.Errorf("%w: col %d rows=%d want %d", ErrInvalidColumn, i, col.Rows, wb.Rows)
		}
		if len(col.Name) > stripeMaxColName {
			return nil, fmt.Errorf("%w: col %d name too long", ErrInvalidColumn, i)
		}
		if col.hasNulls && len(col.Nulls) < nw {
			return nil, fmt.Errorf("%w: col %d nulls len=%d want >=%d", ErrInvalidColumn, i, len(col.Nulls), nw)
		}
	}

	var flags uint8
	if wb.Rows > MaxBatchRows {
		flags = stripeFlagWide
	}
	var hdr [stripeHeaderSize]byte
	copy(hdr[0:4], StripeMagic[:])
	hdr[4] = StripeVersion
	hdr[5] = flags
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(len(wb.Cols)))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(wb.Rows))
	start := len(dst)
	dst = append(dst, hdr[:]...)

	for i := range wb.Cols {
		var err error
		dst, err = e.encodeColumn(dst, &wb.Cols[i], wb.Rows)
		if err != nil {
			return nil, err
		}
	}

	crc := computeStripeCRC(dst[start:])
	binary.LittleEndian.PutUint32(dst[start+12:start+16], crc)
	return dst, nil
}

// ValidateWideStripe validates either a standard VCSB stripe (flags == 0, <= MaxBatchRows)
// or a wide VCSB stripe (flags == stripeFlagWide, <= MaxWideStripeRows).
func ValidateWideStripe(src []byte) (numCols, numRows int, err error) {
	return validateStripeHeaderAndCols(src, true)
}

func validateStripeHeaderAndCols(src []byte, allowWide bool) (numCols, numRows int, err error) {
	if len(src) < stripeHeaderSize {
		return 0, 0, ErrCorruptStream
	}
	if src[0] != StripeMagic[0] || src[1] != StripeMagic[1] || src[2] != StripeMagic[2] || src[3] != StripeMagic[3] {
		return 0, 0, ErrBadMagic
	}
	if src[4] != StripeVersion {
		return 0, 0, ErrBadVersion
	}
	flags := src[5]
	if allowWide {
		if flags != 0 && flags != stripeFlagWide {
			return 0, 0, ErrBadFlags
		}
	} else if flags != 0 {
		return 0, 0, ErrBadFlags
	}
	colsU16 := binary.LittleEndian.Uint16(src[6:8])
	rowsU32 := binary.LittleEndian.Uint32(src[8:12])
	wantCRC := binary.LittleEndian.Uint32(src[12:16])

	maxRows := uint32(MaxBatchRows)
	if allowWide && flags == stripeFlagWide {
		maxRows = MaxWideStripeRows
	}
	if int(colsU16) > MaxBatchCols || rowsU32 > maxRows {
		return 0, 0, ErrBoundsExceeded
	}
	if gotCRC := computeStripeCRC(src); gotCRC != wantCRC {
		return 0, 0, ErrBadCRC
	}

	numCols = int(colsU16)
	numRows = int(rowsU32)
	pos := stripeHeaderSize
	for i := 0; i < numCols; i++ {
		if pos+2 > len(src) {
			return 0, 0, ErrCorruptStream
		}
		nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
		pos += 2
		if nameLen > stripeMaxColName || pos+nameLen+8 > len(src) {
			return 0, 0, ErrCorruptStream
		}
		pos += nameLen

		colType := ColType(src[pos])
		enc := Encoding(src[pos+1])
		colFlags := src[pos+2]
		payloadLenU32 := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
		pos += 8

		if !colType.Valid() {
			return 0, 0, ErrInvalidColumn
		}
		if !enc.valid() {
			return 0, 0, ErrInvalidEncoding
		}
		if colFlags&^colFlagKnown != 0 || colFlags == colFlagKnown {
			return 0, 0, ErrBadFlags
		}
		remaining := uint64(len(src) - pos)
		if uint64(payloadLenU32) > remaining {
			return 0, 0, ErrCorruptStream
		}
		pos += int(payloadLenU32)
	}
	if pos != len(src) {
		return 0, 0, ErrCorruptStream
	}
	return numCols, numRows, nil
}

// DecodeWideStripeChunkInto decodes rows [rowStart, rowStart+rowCount) for the
// requested columns (nil for all) from a standard or wide VCSB stripe into dst.
// rowCount must be <= MaxBatchRows so dst remains a standard cache-resident Batch.
func DecodeWideStripeChunkInto(dst *Batch, src []byte, rowStart, rowCount int, cols []int) error {
	if dst == nil {
		return ErrInvalidBatch
	}
	if rowStart < 0 || rowCount < 0 || rowCount > MaxBatchRows {
		return ErrBoundsExceeded
	}
	numCols, numRows, err := validateStripeHeaderAndCols(src, true)
	if err != nil {
		return err
	}
	if rowStart+rowCount > numRows {
		return ErrBoundsExceeded
	}
	if cols == nil {
		// Decode requested range for all columns.
		cols = make([]int, numCols)
		for i := range cols {
			cols[i] = i
		}
	}
	for _, idx := range cols {
		if idx < 0 || idx >= numCols {
			return ErrBoundsExceeded
		}
	}
	if numRows <= MaxBatchRows && rowStart == 0 && rowCount == numRows {
		return DecodeBatchProjectedTrustedCRCInto(dst, src, cols)
	}

	var stackSpans [64]stripeColSpan
	var spans []stripeColSpan
	if numCols <= len(stackSpans) {
		spans = stackSpans[:numCols]
	} else {
		spans = make([]stripeColSpan, numCols)
	}
	pos := stripeHeaderSize
	for i := 0; i < numCols; i++ {
		nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
		nameStart := pos + 2
		nameEnd := nameStart + nameLen
		colType := ColType(src[nameEnd])
		enc := Encoding(src[nameEnd+1])
		colFlags := src[nameEnd+2]
		scale := int8(src[nameEnd+3])
		payloadLen := int(binary.LittleEndian.Uint32(src[nameEnd+4 : nameEnd+8]))
		payloadStart := nameEnd + 8
		payloadEnd := payloadStart + payloadLen
		spans[i] = stripeColSpan{
			nameStart: nameStart, nameEnd: nameEnd,
			colType: colType, enc: enc, colFlags: colFlags, scale: scale,
			payloadStart: payloadStart, payloadEnd: payloadEnd,
		}
		pos = payloadEnd
	}

	outCols := len(cols)
	dst.Rows = rowCount
	dst.ClearSel()
	if cap(dst.Cols) >= outCols {
		dst.Cols = dst.Cols[:outCols]
	} else {
		dst.Cols = make([]Column, outCols)
	}
	var fullBatch Batch
	var fullCol Column
	for outIdx, srcIdx := range cols {
		sp := &spans[srcIdx]
		col := &dst.Cols[outIdx]
		nameBytes := src[sp.nameStart:sp.nameEnd]
		if col.Name != string(nameBytes) {
			col.Name = string(nameBytes)
		}
		col.Type = sp.colType
		col.Scale = sp.scale
		col.Reset()
		if rowCount == 0 {
			continue
		}
		fullCol.Type = sp.colType
		fullCol.Scale = sp.scale
		fullCol.Rows = numRows
		fullCol.Reset()
		if err := decodeColumn(&fullBatch, &fullCol, sp.enc, sp.colFlags, numRows, src[sp.payloadStart:sp.payloadEnd]); err != nil {
			dst.Reset()
			return err
		}
		fullCol.Rows = numRows
		if err := col.copyRange(&fullCol, rowStart, rowStart+rowCount); err != nil {
			dst.Reset()
			return err
		}
		col.Rows = rowCount
		col.RefreshNullState()
	}
	return nil
}

// ValidateStripe validates a canonical VCSB stripe header, CRC32C checksum,
// and every column header/length bound without allocating a Batch.
func ValidateStripe(src []byte) (numCols, numRows int, err error) {
	if len(src) < stripeHeaderSize {
		return 0, 0, ErrCorruptStream
	}
	if src[0] != StripeMagic[0] || src[1] != StripeMagic[1] || src[2] != StripeMagic[2] || src[3] != StripeMagic[3] {
		return 0, 0, ErrBadMagic
	}
	if src[4] != StripeVersion {
		return 0, 0, ErrBadVersion
	}
	if src[5] != 0 {
		return 0, 0, ErrBadFlags
	}
	colsU16 := binary.LittleEndian.Uint16(src[6:8])
	rowsU32 := binary.LittleEndian.Uint32(src[8:12])
	wantCRC := binary.LittleEndian.Uint32(src[12:16])

	if int(colsU16) > MaxBatchCols || rowsU32 > MaxBatchRows {
		return 0, 0, ErrBoundsExceeded
	}
	if gotCRC := computeStripeCRC(src); gotCRC != wantCRC {
		return 0, 0, ErrBadCRC
	}

	numCols = int(colsU16)
	numRows = int(rowsU32)
	pos := stripeHeaderSize
	for i := 0; i < numCols; i++ {
		if pos+2 > len(src) {
			return 0, 0, ErrCorruptStream
		}
		nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
		pos += 2
		if nameLen > stripeMaxColName || pos+nameLen+8 > len(src) {
			return 0, 0, ErrCorruptStream
		}
		pos += nameLen

		colType := ColType(src[pos])
		enc := Encoding(src[pos+1])
		colFlags := src[pos+2]
		payloadLenU32 := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
		pos += 8

		if !colType.Valid() {
			return 0, 0, ErrInvalidColumn
		}
		if !enc.valid() {
			return 0, 0, ErrInvalidEncoding
		}
		if colFlags&^colFlagKnown != 0 || colFlags == colFlagKnown {
			return 0, 0, ErrBadFlags
		}
		remaining := uint64(len(src) - pos)
		if uint64(payloadLenU32) > remaining {
			return 0, 0, ErrCorruptStream
		}
		pos += int(payloadLenU32)
	}
	if pos != len(src) {
		return 0, 0, ErrCorruptStream
	}
	return numCols, numRows, nil
}

// DecodeBatchProjectedInto decodes only the requested 0-based column indices
// from a canonical VCSB stripe into dst, skipping unreferenced columns
// completely. When cols is nil, all columns are decoded (equivalent to
// DecodeBatchInto). When cols is a non-nil empty slice, 0 columns are decoded
// and dst.Rows is populated (useful for COUNT(*)).
//
// Warm reuse of dst performs 0 allocations for schemas with <= 64 columns.
func DecodeBatchProjectedInto(dst *Batch, src []byte, cols []int) error {
	if cols == nil {
		return DecodeBatchInto(dst, src)
	}
	return decodeBatchProjected(dst, src, cols, false)
}

// DecodeBatchProjectedTrustedCRCInto is like DecodeBatchProjectedInto for
// callers whose enclosing storage page (e.g., storeio.PagePrimaryLeaf) has
// already verified a full-page CRC32C checksum and admitted the stripe.
func DecodeBatchProjectedTrustedCRCInto(dst *Batch, src []byte, cols []int) error {
	return decodeBatchProjected(dst, src, cols, true)
}

func decodeBatchProjected(dst *Batch, src []byte, cols []int, skipCRC bool) error {
	if dst == nil {
		return ErrInvalidBatch
	}
	if len(src) < stripeHeaderSize {
		return ErrCorruptStream
	}
	if src[0] != StripeMagic[0] || src[1] != StripeMagic[1] || src[2] != StripeMagic[2] || src[3] != StripeMagic[3] {
		return ErrBadMagic
	}
	if src[4] != StripeVersion {
		return ErrBadVersion
	}
	if src[5] != 0 {
		return ErrBadFlags
	}
	colsU16 := binary.LittleEndian.Uint16(src[6:8])
	rowsU32 := binary.LittleEndian.Uint32(src[8:12])
	wantCRC := binary.LittleEndian.Uint32(src[12:16])

	if int(colsU16) > MaxBatchCols || rowsU32 > MaxBatchRows {
		return ErrBoundsExceeded
	}
	if !skipCRC {
		if gotCRC := computeStripeCRC(src); gotCRC != wantCRC {
			return ErrBadCRC
		}
	}

	numCols := int(colsU16)
	rows := int(rowsU32)

	// Fast path: decode all columns in a single pass when cols == nil.
	if cols == nil {
		dst.Rows = rows
		dst.ClearSel()
		if cap(dst.Cols) >= numCols {
			dst.Cols = dst.Cols[:numCols]
		} else {
			old := dst.Cols
			dst.Cols = make([]Column, numCols)
			copy(dst.Cols, old)
		}
		pos := stripeHeaderSize
		for i := 0; i < numCols; i++ {
			if pos+2 > len(src) {
				dst.Reset()
				return ErrCorruptStream
			}
			nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
			pos += 2
			if nameLen > stripeMaxColName || pos+nameLen+8 > len(src) {
				dst.Reset()
				return ErrCorruptStream
			}
			nameBytes := src[pos : pos+nameLen]
			pos += nameLen

			colType := ColType(src[pos])
			enc := Encoding(src[pos+1])
			colFlags := src[pos+2]
			scale := int8(src[pos+3])
			payloadLenU32 := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
			pos += 8

			if !colType.Valid() {
				dst.Reset()
				return ErrInvalidColumn
			}
			if colFlags&^colFlagKnown != 0 || colFlags == colFlagKnown {
				dst.Reset()
				return ErrBadFlags
			}
			remaining := uint64(len(src) - pos)
			if uint64(payloadLenU32) > remaining {
				dst.Reset()
				return ErrCorruptStream
			}
			payload := src[pos : pos+int(payloadLenU32)]
			pos += int(payloadLenU32)

			col := &dst.Cols[i]
			if col.Name != string(nameBytes) {
				col.Name = string(nameBytes)
			}
			col.Type = colType
			col.Scale = scale
			col.Rows = rows
			if err := decodeColumn(dst, col, enc, colFlags, rows, payload); err != nil {
				dst.Reset()
				return err
			}
		}
		if pos != len(src) {
			dst.Reset()
			return ErrCorruptStream
		}
		return nil
	}

	// Validate requested column indices before touching dst.
	for _, idx := range cols {
		if idx < 0 || idx >= numCols {
			return ErrBoundsExceeded
		}
	}

	// Index column spans on the stack for <= 64 columns (0 heap allocs).
	var stackSpans [64]stripeColSpan
	var spans []stripeColSpan
	if numCols <= len(stackSpans) {
		spans = stackSpans[:numCols]
	} else {
		spans = make([]stripeColSpan, numCols)
	}

	pos := stripeHeaderSize
	for i := 0; i < numCols; i++ {
		if pos+2 > len(src) {
			return ErrCorruptStream
		}
		nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
		pos += 2
		if nameLen > stripeMaxColName || pos+nameLen+8 > len(src) {
			return ErrCorruptStream
		}
		nameStart := pos
		nameEnd := pos + nameLen
		pos = nameEnd

		colType := ColType(src[pos])
		enc := Encoding(src[pos+1])
		colFlags := src[pos+2]
		scale := int8(src[pos+3])
		payloadLenU32 := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
		pos += 8

		if !colType.Valid() {
			return ErrInvalidColumn
		}
		if !enc.valid() {
			return ErrInvalidEncoding
		}
		if colFlags&^colFlagKnown != 0 || colFlags == colFlagKnown {
			return ErrBadFlags
		}
		remaining := uint64(len(src) - pos)
		if uint64(payloadLenU32) > remaining {
			return ErrCorruptStream
		}
		payloadStart := pos
		payloadEnd := pos + int(payloadLenU32)
		pos = payloadEnd

		spans[i] = stripeColSpan{
			nameStart:    nameStart,
			nameEnd:      nameEnd,
			colType:      colType,
			enc:          enc,
			colFlags:     colFlags,
			scale:        scale,
			payloadStart: payloadStart,
			payloadEnd:   payloadEnd,
		}
	}
	if pos != len(src) {
		return ErrCorruptStream
	}

	outCols := len(cols)
	dst.Rows = rows
	dst.ClearSel()
	if cap(dst.Cols) >= outCols {
		dst.Cols = dst.Cols[:outCols]
	} else {
		old := dst.Cols
		dst.Cols = make([]Column, outCols)
		copy(dst.Cols, old)
	}

	for outIdx, srcIdx := range cols {
		sp := &spans[srcIdx]
		col := &dst.Cols[outIdx]
		nameBytes := src[sp.nameStart:sp.nameEnd]
		if col.Name != string(nameBytes) {
			col.Name = string(nameBytes)
		}
		col.Type = sp.colType
		col.Scale = sp.scale
		col.Rows = rows
		if err := decodeColumn(dst, col, sp.enc, sp.colFlags, rows, src[sp.payloadStart:sp.payloadEnd]); err != nil {
			dst.Reset()
			return err
		}
	}
	return nil
}

// MatchesStripeSchema reports whether the encoded VCSB stripe in src has the
// exact same column count, column types, and decimal scales as b, without
// decoding any column payload (0 allocs/op).
func MatchesStripeSchema(src []byte, b *Batch) bool {
	if b == nil || len(src) < stripeHeaderSize {
		return false
	}
	if src[0] != StripeMagic[0] || src[1] != StripeMagic[1] || src[2] != StripeMagic[2] || src[3] != StripeMagic[3] {
		return false
	}
	if src[4] != StripeVersion || src[5] != 0 {
		return false
	}
	numCols := int(binary.LittleEndian.Uint16(src[6:8]))
	if numCols != len(b.Cols) {
		return false
	}
	pos := stripeHeaderSize
	for i := 0; i < numCols; i++ {
		if pos+2 > len(src) {
			return false
		}
		nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
		pos += 2
		if nameLen > stripeMaxColName || pos+nameLen+8 > len(src) {
			return false
		}
		pos += nameLen
		colType := ColType(src[pos])
		scale := int8(src[pos+3])
		payloadLen := uint64(binary.LittleEndian.Uint32(src[pos+4 : pos+8]))
		pos += 8
		if colType != b.Cols[i].Type || scale != b.Cols[i].Scale {
			return false
		}
		if payloadLen > uint64(len(src)-pos) {
			return false
		}
		pos += int(payloadLen)
	}
	return pos == len(src)
}

func DecodeBatchInto(dst *Batch, src []byte) error {
	if dst == nil {
		return ErrInvalidBatch
	}
	if len(src) < stripeHeaderSize {
		return ErrCorruptStream
	}
	if src[0] != StripeMagic[0] || src[1] != StripeMagic[1] || src[2] != StripeMagic[2] || src[3] != StripeMagic[3] {
		return ErrBadMagic
	}
	if src[4] != StripeVersion {
		return ErrBadVersion
	}
	if src[5] != 0 {
		return ErrBadFlags
	}
	colsU16 := binary.LittleEndian.Uint16(src[6:8])
	rowsU32 := binary.LittleEndian.Uint32(src[8:12])
	wantCRC := binary.LittleEndian.Uint32(src[12:16])

	if int(colsU16) > MaxBatchCols || rowsU32 > MaxBatchRows {
		return ErrBoundsExceeded
	}
	if gotCRC := computeStripeCRC(src); gotCRC != wantCRC {
		return ErrBadCRC
	}

	numCols := int(colsU16)
	rows := int(rowsU32)

	dst.Rows = rows
	dst.ClearSel()
	if cap(dst.Cols) >= numCols {
		dst.Cols = dst.Cols[:numCols]
	} else {
		old := dst.Cols
		dst.Cols = make([]Column, numCols)
		copy(dst.Cols, old)
	}

	pos := stripeHeaderSize
	for i := 0; i < numCols; i++ {
		if pos+2 > len(src) {
			dst.Reset()
			return ErrCorruptStream
		}
		nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
		pos += 2
		if nameLen > stripeMaxColName || pos+nameLen+8 > len(src) {
			dst.Reset()
			return ErrCorruptStream
		}
		nameBytes := src[pos : pos+nameLen]
		pos += nameLen

		colType := ColType(src[pos])
		enc := Encoding(src[pos+1])
		colFlags := src[pos+2]
		scale := int8(src[pos+3])
		payloadLenU32 := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
		pos += 8

		if !colType.Valid() {
			dst.Reset()
			return ErrInvalidColumn
		}
		if colFlags&^colFlagKnown != 0 {
			dst.Reset()
			return ErrBadFlags
		}
		if colFlags == colFlagKnown {
			dst.Reset()
			return ErrBadFlags
		}
		// 32-bit safe bounds check: compare against remaining bytes as uint64.
		remaining := uint64(len(src) - pos)
		if uint64(payloadLenU32) > remaining {
			dst.Reset()
			return ErrCorruptStream
		}
		payload := src[pos : pos+int(payloadLenU32)]
		pos += int(payloadLenU32)

		col := &dst.Cols[i]
		// Zero-alloc name comparison when warm-decoding with the same schema.
		if col.Name != string(nameBytes) {
			col.Name = string(nameBytes)
		}
		col.Type = colType
		col.Scale = scale
		col.Rows = rows

		if err := decodeColumn(dst, col, enc, colFlags, rows, payload); err != nil {
			dst.Reset()
			return err
		}
	}

	if pos != len(src) {
		dst.Reset()
		return ErrCorruptStream
	}
	return nil
}

func decodeColumn(batch *Batch, col *Column, enc Encoding, colFlags uint8, rows int, payload []byte) error {
	col.resizeNulls(rows)
	col.hasNulls = false

	data := payload
	if rows > 0 {
		switch colFlags {
		case colFlagAllValid:
			// Nulls already zeroed by resizeNulls.
		case colFlagAllNull:
			nw := NullWords(rows)
			for w := 0; w < nw; w++ {
				col.Nulls[w] = ^uint64(0)
			}
			if rem := rows & 63; rem != 0 {
				col.Nulls[nw-1] = (uint64(1) << uint(rem)) - 1
			}
			col.hasNulls = true
		case 0:
			nw := NullWords(rows)
			nullBytes := nw * 8
			if len(data) < nullBytes {
				return ErrCorruptStream
			}
			for w := 0; w < nw; w++ {
				word := binary.LittleEndian.Uint64(data[w*8 : w*8+8])
				if w == nw-1 && (rows&63) != 0 {
					mask := (uint64(1) << uint(rows&63)) - 1
					if word&^mask != 0 {
						return ErrCorruptStream
					}
				}
				col.Nulls[w] = word
				if word != 0 {
					col.hasNulls = true
				}
			}
			data = data[nullBytes:]
		}
	}

	if enc == EncAllNull {
		if len(data) != 0 {
			return ErrCorruptStream
		}
		if rows > 0 && colFlags != colFlagAllNull {
			return ErrInvalidEncoding
		}
		allocateZeroColumnPayload(col, rows)
		return nil
	}

	if rows == 0 {
		if len(data) != 0 {
			return ErrCorruptStream
		}
		allocateZeroColumnPayload(col, 0)
		return nil
	}

	if enc == EncLZ4 {
		if len(data) < 4 {
			return ErrCorruptStream
		}
		rawLenU32 := binary.LittleEndian.Uint32(data[:4])
		if rawLenU32 == 0 || uint64(rawLenU32) > stripeMaxArenaSize {
			return ErrBoundsExceeded
		}
		rawLen := int(rawLenU32)
		if cap(batch.scratch) < rawLen {
			batch.scratch = make([]byte, rawLen)
		} else {
			batch.scratch = batch.scratch[:rawLen]
		}
		n, err := lz4.UncompressBlock(data[4:], batch.scratch)
		if err != nil || n != rawLen {
			return ErrCorruptStream
		}
		return decodeRawColumn(col, rows, batch.scratch[:n])
	}

	switch col.Type {
	case TypeInt64, TypeDecimal:
		return decodeInt64Column(batch, col, enc, rows, data)
	case TypeFloat64:
		return decodeFloat64Column(batch, col, enc, rows, data)
	case TypeBool:
		return decodeBoolColumn(col, enc, rows, data)
	case TypeBytes:
		return decodeBytesColumn(batch, col, enc, rows, data)
	case TypeDynamic:
		if enc != EncRaw {
			return ErrInvalidEncoding
		}
		return decodeRawDynamicColumn(col, rows, data)
	default:
		return ErrInvalidColumn
	}
}

func allocateZeroColumnPayload(col *Column, rows int) {
	switch col.Type {
	case TypeInt64, TypeDecimal:
		col.resizeI64(rows)
		clear(col.I64)
	case TypeFloat64:
		col.resizeF64(rows)
		clear(col.F64)
	case TypeBool:
		col.resizeBools(rows)
	case TypeBytes:
		col.resizeRefs(rows)
		clear(col.Refs)
		col.Arena = col.Arena[:0]
		col.DictRefs = col.DictRefs[:0]
		col.DictCodes = col.DictCodes[:0]
	case TypeDynamic:
		col.resizeDynamic(rows)
		clear(col.Kinds)
		clear(col.Words)
		col.Arena = col.Arena[:0]
	}
}

func decodeRawColumn(col *Column, rows int, data []byte) error {
	switch col.Type {
	case TypeInt64, TypeDecimal:
		return decodeInt64Column(nil, col, EncRaw, rows, data)
	case TypeFloat64:
		return decodeFloat64Column(nil, col, EncRaw, rows, data)
	case TypeBool:
		return decodeBoolColumn(col, EncRaw, rows, data)
	case TypeBytes:
		return decodeRawBytesColumn(col, rows, data)
	case TypeDynamic:
		return decodeRawDynamicColumn(col, rows, data)
	default:
		return ErrInvalidColumn
	}
}

func decodeInt64Column(batch *Batch, col *Column, enc Encoding, rows int, data []byte) error {
	col.resizeI64(rows)
	dst := col.I64
	switch enc {
	case EncRaw:
		if len(data) != rows*8 {
			return ErrCorruptStream
		}
		for i := 0; i < rows; i++ {
			dst[i] = int64(binary.LittleEndian.Uint64(data[i*8 : i*8+8]))
		}
		return nil

	case EncConst:
		if len(data) != 8 {
			return ErrCorruptStream
		}
		v := int64(binary.LittleEndian.Uint64(data))
		for i := 0; i < rows; i++ {
			dst[i] = v
		}
		return nil

	case EncDict:
		if len(data) < 3 {
			return ErrCorruptStream
		}
		dictCount := int(binary.LittleEndian.Uint16(data[0:2]))
		bw := int(data[2])
		if dictCount == 0 || dictCount > maxScalarDictEntries || dictCount > rows || bw > 8 {
			return ErrCorruptStream
		}
		valsEnd := 3 + dictCount*8
		packedLen := packedByteLen(rows, bw)
		if len(data) != valsEnd+packedLen {
			return ErrCorruptStream
		}
		var dictVals [maxScalarDictEntries]int64
		for d := 0; d < dictCount; d++ {
			dictVals[d] = int64(binary.LittleEndian.Uint64(data[3+d*8 : 3+d*8+8]))
		}
		codes := batch.resizeDictIndices(rows)
		unpackUint32(codes, data[valsEnd:], bw)
		if uint32(1)<<uint(bw) > uint32(dictCount) {
			if maxUint32Slice(codes) >= uint32(dictCount) {
				return ErrCorruptStream
			}
		}
		i := 0
		for ; i+4 <= rows; i += 4 {
			cw := codes[i : i+4 : i+4]
			dw := dst[i : i+4 : i+4]
			dw[0] = dictVals[cw[0]]
			dw[1] = dictVals[cw[1]]
			dw[2] = dictVals[cw[2]]
			dw[3] = dictVals[cw[3]]
		}
		for ; i < rows; i++ {
			dst[i] = dictVals[codes[i]]
		}
		return nil

	case EncRLE:
		if len(data) < 4 {
			return ErrCorruptStream
		}
		runsU32 := binary.LittleEndian.Uint32(data[:4])
		if runsU32 == 0 || runsU32 > uint32(rows) {
			return ErrCorruptStream
		}
		runs := int(runsU32)
		if len(data) != 4+runs*10 {
			return ErrCorruptStream
		}
		row := 0
		off := 4
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(data[off : off+2]))
			val := int64(binary.LittleEndian.Uint64(data[off+2 : off+10]))
			off += 10
			if runLen == 0 || row+runLen > rows {
				return ErrCorruptStream
			}
			for k := 0; k < runLen; k++ {
				dst[row+k] = val
			}
			row += runLen
		}
		if row != rows {
			return ErrCorruptStream
		}
		return nil

	case EncDeltaFOR:
		if len(data) < 10 {
			return ErrCorruptStream
		}
		mode := data[0]
		bw := int(data[1])
		if bw > 64 {
			return ErrCorruptStream
		}
		base := int64(binary.LittleEndian.Uint64(data[2:10]))
		switch mode {
		case 0: // FOR
			packed := data[10:]
			if len(packed) != packedByteLen(rows, bw) {
				return ErrCorruptStream
			}
			unpackFORInt64(dst, packed, base, bw)
			return nil
		case 1: // DeltaFOR
			if len(data) < 18 {
				return ErrCorruptStream
			}
			minDelta := int64(binary.LittleEndian.Uint64(data[10:18]))
			packed := data[18:]
			if len(packed) != packedByteLen(rows-1, bw) {
				return ErrCorruptStream
			}
			unpackDeltaInt64(dst, packed, base, minDelta, bw)
			return nil
		default:
			return ErrCorruptStream
		}

	case EncDoD:
		return decodeDoDColumn(col, rows, data)

	case EncDictHash:
		return decodeDictHashInt64Column(batch, col, rows, data)

	default:
		return ErrInvalidEncoding
	}
}

func unpackFORInt64(dst []int64, packed []byte, base int64, bw int) {
	n := len(dst)
	if n == 0 {
		return
	}
	baseU := uint64(base)
	switch bw {
	case 0:
		for i := range dst {
			dst[i] = base
		}
		return
	case 1:
		fullBytes := n >> 3
		if fullBytes > 0 {
			_ = packed[fullBytes-1]
			for bi := 0; bi < fullBytes; bi++ {
				b := uint64(packed[bi])
				j := bi << 3
				d := dst[j : j+8 : j+8]
				d[0] = int64(baseU + (b & 1))
				d[1] = int64(baseU + ((b >> 1) & 1))
				d[2] = int64(baseU + ((b >> 2) & 1))
				d[3] = int64(baseU + ((b >> 3) & 1))
				d[4] = int64(baseU + ((b >> 4) & 1))
				d[5] = int64(baseU + ((b >> 5) & 1))
				d[6] = int64(baseU + ((b >> 6) & 1))
				d[7] = int64(baseU + ((b >> 7) & 1))
			}
		}
		if rem := n & 7; rem != 0 {
			b := uint64(packed[fullBytes])
			j := fullBytes << 3
			for k := 0; k < rem; k++ {
				dst[j+k] = int64(baseU + ((b >> uint(k)) & 1))
			}
		}
		return
	case 2:
		fullBytes := n >> 2
		if fullBytes > 0 {
			_ = packed[fullBytes-1]
			for bi := 0; bi < fullBytes; bi++ {
				b := uint64(packed[bi])
				j := bi << 2
				d := dst[j : j+4 : j+4]
				d[0] = int64(baseU + (b & 3))
				d[1] = int64(baseU + ((b >> 2) & 3))
				d[2] = int64(baseU + ((b >> 4) & 3))
				d[3] = int64(baseU + ((b >> 6) & 3))
			}
		}
		if rem := n & 3; rem != 0 {
			b := uint64(packed[fullBytes])
			j := fullBytes << 2
			for k := 0; k < rem; k++ {
				dst[j+k] = int64(baseU + ((b >> uint(k*2)) & 3))
			}
		}
		return
	case 4:
		unpackFORInt64BW4(dst, packed, baseU)
		return
	case 8:
		unpackFORInt64BW8(dst, packed, baseU)
		return
	case 10:
		unpackFORInt64BW10(dst, packed, baseU)
		return
	case 12:
		unpackFORInt64BW12(dst, packed, baseU)
		return
	case 16:
		unpackFORInt64BW16(dst, packed, baseU)
		return
	case 32:
		unpackFORInt64BW32(dst, packed, baseU)
		return
	case 64:
		_ = packed[n*8-1]
		for i := range dst {
			u := binary.LittleEndian.Uint64(packed[i*8 : i*8+8])
			dst[i] = int64(baseU + u)
		}
		return
	}
	i := unpackFORInt64Shuffled(dst, packed, baseU, bw)
	unpackFORInt64General(dst[i:], packed[i/8*bw:], base, bw)
}

func unpackFORInt64General(dst []int64, packed []byte, base int64, bw int) {
	n := len(dst)
	if n == 0 {
		return
	}
	if bw == 0 {
		for i := range dst {
			dst[i] = base
		}
		return
	}
	baseU := uint64(base)
	if bw == 64 {
		for i := range dst {
			u := binary.LittleEndian.Uint64(packed[i*8 : i*8+8])
			dst[i] = int64(baseU + u)
		}
		return
	}
	ubw := uint(bw)
	mask := (uint64(1) << ubw) - 1
	i := 0
	bitPos := 0
	if bw <= 56 && len(packed) >= 8 {
		bitLimit := (len(packed) - 7) << 3
		bw2 := bw * 2
		bw3 := bw * 3
		bw4 := bw * 4
		for ; i+4 <= n && bitPos+bw3 < bitLimit; i += 4 {
			bp0 := bitPos
			bp1 := bitPos + bw
			bp2 := bitPos + bw2
			bp3 := bitPos + bw3
			bitPos += bw4
			u0 := (binary.LittleEndian.Uint64(packed[bp0>>3:]) >> uint(bp0&7)) & mask
			u1 := (binary.LittleEndian.Uint64(packed[bp1>>3:]) >> uint(bp1&7)) & mask
			u2 := (binary.LittleEndian.Uint64(packed[bp2>>3:]) >> uint(bp2&7)) & mask
			u3 := (binary.LittleEndian.Uint64(packed[bp3>>3:]) >> uint(bp3&7)) & mask
			d := dst[i : i+4 : i+4]
			d[0] = int64(baseU + u0)
			d[1] = int64(baseU + u1)
			d[2] = int64(baseU + u2)
			d[3] = int64(baseU + u3)
		}
		for ; i < n && bitPos < bitLimit; i++ {
			u := (binary.LittleEndian.Uint64(packed[bitPos>>3:]) >> uint(bitPos&7)) & mask
			dst[i] = int64(baseU + u)
			bitPos += bw
		}
		if i == n {
			return
		}
	}
	pos := bitPos >> 3
	var acc uint64
	var accBits uint
	if bitOff := uint(bitPos & 7); bitOff != 0 {
		acc = uint64(packed[pos]) >> bitOff
		accBits = 8 - bitOff
		pos++
	}
	for ; i < n; i++ {
		for accBits+8 <= 64 && accBits < ubw {
			acc |= uint64(packed[pos]) << accBits
			pos++
			accBits += 8
		}
		var u uint64
		if accBits >= ubw {
			u = acc & mask
			acc >>= ubw
			accBits -= ubw
		} else {
			need := ubw - accBits
			b := uint64(packed[pos])
			pos++
			u = (acc | (b << accBits)) & mask
			acc = b >> need
			accBits = 8 - need
		}
		dst[i] = int64(baseU + u)
	}
}

func unpackDeltaInt64(dst []int64, packed []byte, first, minDelta int64, bw int) {
	if len(dst) == 0 {
		return
	}
	dst[0] = first
	if len(dst) <= 1 {
		return
	}
	out := dst[1:]
	m := len(out)
	prev := uint64(first)
	step := uint64(minDelta)
	switch bw {
	case 0:
		for i := range out {
			prev += step
			out[i] = int64(prev)
		}
		return
	case 1:
		fullBytes := m >> 3
		if fullBytes > 0 {
			_ = packed[fullBytes-1]
			for bi := 0; bi < fullBytes; bi++ {
				b := uint64(packed[bi])
				j := bi << 3
				d := out[j : j+8 : j+8]
				prev += step + (b & 1)
				d[0] = int64(prev)
				prev += step + ((b >> 1) & 1)
				d[1] = int64(prev)
				prev += step + ((b >> 2) & 1)
				d[2] = int64(prev)
				prev += step + ((b >> 3) & 1)
				d[3] = int64(prev)
				prev += step + ((b >> 4) & 1)
				d[4] = int64(prev)
				prev += step + ((b >> 5) & 1)
				d[5] = int64(prev)
				prev += step + ((b >> 6) & 1)
				d[6] = int64(prev)
				prev += step + ((b >> 7) & 1)
				d[7] = int64(prev)
			}
		}
		if rem := m & 7; rem != 0 {
			b := uint64(packed[fullBytes])
			j := fullBytes << 3
			for k := 0; k < rem; k++ {
				prev += step + ((b >> uint(k)) & 1)
				out[j+k] = int64(prev)
			}
		}
		return
	case 2:
		fullBytes := m >> 2
		if fullBytes > 0 {
			_ = packed[fullBytes-1]
			for bi := 0; bi < fullBytes; bi++ {
				b := uint64(packed[bi])
				j := bi << 2
				d := out[j : j+4 : j+4]
				prev += step + (b & 3)
				d[0] = int64(prev)
				prev += step + ((b >> 2) & 3)
				d[1] = int64(prev)
				prev += step + ((b >> 4) & 3)
				d[2] = int64(prev)
				prev += step + ((b >> 6) & 3)
				d[3] = int64(prev)
			}
		}
		if rem := m & 3; rem != 0 {
			b := uint64(packed[fullBytes])
			j := fullBytes << 2
			for k := 0; k < rem; k++ {
				prev += step + ((b >> uint(k*2)) & 3)
				out[j+k] = int64(prev)
			}
		}
		return
	case 4:
		fullBytes := m >> 1
		if fullBytes > 0 {
			_ = packed[fullBytes-1]
			for bi := 0; bi < fullBytes; bi++ {
				b := uint64(packed[bi])
				j := bi << 1
				d := out[j : j+2 : j+2]
				prev += step + (b & 0x0f)
				d[0] = int64(prev)
				prev += step + (b >> 4)
				d[1] = int64(prev)
			}
		}
		if m&1 != 0 {
			prev += step + uint64(packed[fullBytes]&0x0f)
			out[m-1] = int64(prev)
		}
		return
	case 8:
		_ = out[m-1]
		p := packed[:m]
		i := 0
		for ; i+4 <= m; i += 4 {
			pw := p[i : i+4 : i+4]
			s0 := step + uint64(pw[0])
			s1 := step + uint64(pw[1])
			s2 := step + uint64(pw[2])
			s3 := step + uint64(pw[3])
			p01 := s0 + s1
			p23 := s2 + s3
			d0 := prev + s0
			d1 := prev + p01
			d2 := d1 + s2
			d3 := prev + (p01 + p23)
			dw := out[i : i+4 : i+4]
			dw[0] = int64(d0)
			dw[1] = int64(d1)
			dw[2] = int64(d2)
			dw[3] = int64(d3)
			prev = d3
		}
		for ; i < m; i++ {
			prev += step + uint64(p[i])
			out[i] = int64(prev)
		}
		return
	case 16:
		_ = packed[m*2-1]
		i := 0
		for ; i+4 <= m; i += 4 {
			pw := packed[i*2 : i*2+8 : i*2+8]
			s0 := step + uint64(binary.LittleEndian.Uint16(pw[0:2]))
			s1 := step + uint64(binary.LittleEndian.Uint16(pw[2:4]))
			s2 := step + uint64(binary.LittleEndian.Uint16(pw[4:6]))
			s3 := step + uint64(binary.LittleEndian.Uint16(pw[6:8]))
			p01 := s0 + s1
			p23 := s2 + s3
			d0 := prev + s0
			d1 := prev + p01
			d2 := d1 + s2
			d3 := prev + (p01 + p23)
			dw := out[i : i+4 : i+4]
			dw[0] = int64(d0)
			dw[1] = int64(d1)
			dw[2] = int64(d2)
			dw[3] = int64(d3)
			prev = d3
		}
		for ; i < m; i++ {
			prev += step + uint64(binary.LittleEndian.Uint16(packed[i*2:i*2+2]))
			out[i] = int64(prev)
		}
		return
	case 32:
		_ = packed[m*4-1]
		i := 0
		for ; i+4 <= m; i += 4 {
			pw := packed[i*4 : i*4+16 : i*4+16]
			s0 := step + uint64(binary.LittleEndian.Uint32(pw[0:4]))
			s1 := step + uint64(binary.LittleEndian.Uint32(pw[4:8]))
			s2 := step + uint64(binary.LittleEndian.Uint32(pw[8:12]))
			s3 := step + uint64(binary.LittleEndian.Uint32(pw[12:16]))
			p01 := s0 + s1
			p23 := s2 + s3
			d0 := prev + s0
			d1 := prev + p01
			d2 := d1 + s2
			d3 := prev + (p01 + p23)
			dw := out[i : i+4 : i+4]
			dw[0] = int64(d0)
			dw[1] = int64(d1)
			dw[2] = int64(d2)
			dw[3] = int64(d3)
			prev = d3
		}
		for ; i < m; i++ {
			prev += step + uint64(binary.LittleEndian.Uint32(packed[i*4:i*4+4]))
			out[i] = int64(prev)
		}
		return
	case 64:
		_ = packed[m*8-1]
		for i := range out {
			prev += step + binary.LittleEndian.Uint64(packed[i*8:i*8+8])
			out[i] = int64(prev)
		}
		return
	}
	unpackDeltaInt64General(dst, packed, first, minDelta, bw)
}

func unpackDeltaInt64General(dst []int64, packed []byte, first, minDelta int64, bw int) {
	if len(dst) == 0 {
		return
	}
	dst[0] = first
	if len(dst) <= 1 {
		return
	}
	out := dst[1:]
	m := len(out)
	prev := uint64(first)
	step := uint64(minDelta)
	if bw == 0 {
		for i := range out {
			prev += step
			out[i] = int64(prev)
		}
		return
	}
	if bw == 64 {
		for i := range out {
			u := binary.LittleEndian.Uint64(packed[i*8 : i*8+8])
			prev += step + u
			out[i] = int64(prev)
		}
		return
	}
	ubw := uint(bw)
	mask := (uint64(1) << ubw) - 1
	i := 0
	bitPos := 0
	if bw <= 56 && len(packed) >= 8 {
		bitLimit := (len(packed) - 7) << 3
		bw2 := bw * 2
		bw3 := bw * 3
		bw4 := bw * 4
		for ; i+4 <= m && bitPos+bw3 < bitLimit; i += 4 {
			bp0 := bitPos
			bp1 := bitPos + bw
			bp2 := bitPos + bw2
			bp3 := bitPos + bw3
			bitPos += bw4
			s0 := step + ((binary.LittleEndian.Uint64(packed[bp0>>3:]) >> uint(bp0&7)) & mask)
			s1 := step + ((binary.LittleEndian.Uint64(packed[bp1>>3:]) >> uint(bp1&7)) & mask)
			s2 := step + ((binary.LittleEndian.Uint64(packed[bp2>>3:]) >> uint(bp2&7)) & mask)
			s3 := step + ((binary.LittleEndian.Uint64(packed[bp3>>3:]) >> uint(bp3&7)) & mask)
			p01 := s0 + s1
			p23 := s2 + s3
			d0 := prev + s0
			d1 := prev + p01
			d2 := d1 + s2
			d3 := prev + (p01 + p23)
			dw := out[i : i+4 : i+4]
			dw[0] = int64(d0)
			dw[1] = int64(d1)
			dw[2] = int64(d2)
			dw[3] = int64(d3)
			prev = d3
		}
		for ; i < m && bitPos < bitLimit; i++ {
			u := (binary.LittleEndian.Uint64(packed[bitPos>>3:]) >> uint(bitPos&7)) & mask
			prev += step + u
			out[i] = int64(prev)
			bitPos += bw
		}
		if i == m {
			return
		}
	}
	pos := bitPos >> 3
	var acc uint64
	var accBits uint
	if bitOff := uint(bitPos & 7); bitOff != 0 {
		acc = uint64(packed[pos]) >> bitOff
		accBits = 8 - bitOff
		pos++
	}
	for ; i < m; i++ {
		for accBits+8 <= 64 && accBits < ubw {
			acc |= uint64(packed[pos]) << accBits
			pos++
			accBits += 8
		}
		var u uint64
		if accBits >= ubw {
			u = acc & mask
			acc >>= ubw
			accBits -= ubw
		} else {
			need := ubw - accBits
			b := uint64(packed[pos])
			pos++
			u = (acc | (b << accBits)) & mask
			acc = b >> need
			accBits = 8 - need
		}
		prev += step + u
		out[i] = int64(prev)
	}
}

func unpackUint32(dst []uint32, packed []byte, bw int) {
	n := len(dst)
	if n == 0 {
		return
	}
	switch bw {
	case 0:
		clear(dst)
		return
	case 1:
		fullBytes := n >> 3
		if fullBytes > 0 {
			_ = packed[fullBytes-1]
			for bi := 0; bi < fullBytes; bi++ {
				b := uint32(packed[bi])
				j := bi << 3
				d := dst[j : j+8 : j+8]
				d[0] = b & 1
				d[1] = (b >> 1) & 1
				d[2] = (b >> 2) & 1
				d[3] = (b >> 3) & 1
				d[4] = (b >> 4) & 1
				d[5] = (b >> 5) & 1
				d[6] = (b >> 6) & 1
				d[7] = (b >> 7) & 1
			}
		}
		if rem := n & 7; rem != 0 {
			b := uint32(packed[fullBytes])
			j := fullBytes << 3
			for k := 0; k < rem; k++ {
				dst[j+k] = (b >> uint(k)) & 1
			}
		}
		return
	case 2:
		fullBytes := n >> 2
		if fullBytes > 0 {
			_ = packed[fullBytes-1]
			for bi := 0; bi < fullBytes; bi++ {
				b := uint32(packed[bi])
				j := bi << 2
				d := dst[j : j+4 : j+4]
				d[0] = b & 3
				d[1] = (b >> 2) & 3
				d[2] = (b >> 4) & 3
				d[3] = (b >> 6) & 3
			}
		}
		if rem := n & 3; rem != 0 {
			b := uint32(packed[fullBytes])
			j := fullBytes << 2
			for k := 0; k < rem; k++ {
				dst[j+k] = (b >> uint(k*2)) & 3
			}
		}
		return
	case 4:
		unpackUint32BW4(dst, packed)
		return
	case 8:
		unpackUint32BW8(dst, packed)
		return
	case 16:
		unpackUint32BW16(dst, packed)
		return
	}
	unpackUint32General(dst, packed, bw)
}

func unpackUint32General(dst []uint32, packed []byte, bw int) {
	n := len(dst)
	if n == 0 {
		return
	}
	if bw == 0 {
		clear(dst)
		return
	}
	ubw := uint(bw)
	mask := (uint64(1) << ubw) - 1
	i := 0
	bitPos := 0
	if bw <= 32 && len(packed) >= 8 {
		bitLimit := (len(packed) - 7) << 3
		bw2 := bw * 2
		bw3 := bw * 3
		bw4 := bw * 4
		for ; i+4 <= n && bitPos+bw3 < bitLimit; i += 4 {
			bp0 := bitPos
			bp1 := bitPos + bw
			bp2 := bitPos + bw2
			bp3 := bitPos + bw3
			bitPos += bw4
			d := dst[i : i+4 : i+4]
			d[0] = uint32((binary.LittleEndian.Uint64(packed[bp0>>3:]) >> uint(bp0&7)) & mask)
			d[1] = uint32((binary.LittleEndian.Uint64(packed[bp1>>3:]) >> uint(bp1&7)) & mask)
			d[2] = uint32((binary.LittleEndian.Uint64(packed[bp2>>3:]) >> uint(bp2&7)) & mask)
			d[3] = uint32((binary.LittleEndian.Uint64(packed[bp3>>3:]) >> uint(bp3&7)) & mask)
		}
		for ; i < n && bitPos < bitLimit; i++ {
			dst[i] = uint32((binary.LittleEndian.Uint64(packed[bitPos>>3:]) >> uint(bitPos&7)) & mask)
			bitPos += bw
		}
		if i == n {
			return
		}
	}
	pos := bitPos >> 3
	var acc uint64
	var accBits uint
	if bitOff := uint(bitPos & 7); bitOff != 0 {
		acc = uint64(packed[pos]) >> bitOff
		accBits = 8 - bitOff
		pos++
	}
	for ; i < n; i++ {
		for accBits < ubw {
			acc |= uint64(packed[pos]) << accBits
			pos++
			accBits += 8
		}
		dst[i] = uint32(acc & mask)
		acc >>= ubw
		accBits -= ubw
	}
}

func decodeFloat64Column(batch *Batch, col *Column, enc Encoding, rows int, data []byte) error {
	col.resizeF64(rows)
	dst := col.F64
	switch enc {
	case EncRaw:
		if len(data) != rows*8 {
			return ErrCorruptStream
		}
		for i := 0; i < rows; i++ {
			dst[i] = math.Float64frombits(binary.LittleEndian.Uint64(data[i*8 : i*8+8]))
		}
		return nil

	case EncConst:
		if len(data) != 8 {
			return ErrCorruptStream
		}
		v := math.Float64frombits(binary.LittleEndian.Uint64(data))
		for i := 0; i < rows; i++ {
			dst[i] = v
		}
		return nil

	case EncDict:
		if len(data) < 3 {
			return ErrCorruptStream
		}
		dictCount := int(binary.LittleEndian.Uint16(data[0:2]))
		bw := int(data[2])
		if dictCount == 0 || dictCount > maxScalarDictEntries || dictCount > rows || bw > 8 {
			return ErrCorruptStream
		}
		valsEnd := 3 + dictCount*8
		packedLen := packedByteLen(rows, bw)
		if len(data) != valsEnd+packedLen {
			return ErrCorruptStream
		}
		var dictVals [maxScalarDictEntries]float64
		for d := 0; d < dictCount; d++ {
			dictVals[d] = math.Float64frombits(binary.LittleEndian.Uint64(data[3+d*8 : 3+d*8+8]))
		}
		codes := batch.resizeDictIndices(rows)
		unpackUint32(codes, data[valsEnd:], bw)
		if uint32(1)<<uint(bw) > uint32(dictCount) {
			if maxUint32Slice(codes) >= uint32(dictCount) {
				return ErrCorruptStream
			}
		}
		i := 0
		for ; i+4 <= rows; i += 4 {
			cw := codes[i : i+4 : i+4]
			dw := dst[i : i+4 : i+4]
			dw[0] = dictVals[cw[0]]
			dw[1] = dictVals[cw[1]]
			dw[2] = dictVals[cw[2]]
			dw[3] = dictVals[cw[3]]
		}
		for ; i < rows; i++ {
			dst[i] = dictVals[codes[i]]
		}
		return nil

	case EncDeltaFOR:
		if len(data) < 1 {
			return ErrCorruptStream
		}
		tzBytes := int(data[0])
		if tzBytes < 1 || tzBytes > 7 {
			return ErrCorruptStream
		}
		keep := 8 - tzBytes
		if len(data) != 1+rows*keep {
			return ErrCorruptStream
		}
		p := data[1:]
		if keep == 4 {
			_ = dst[rows-1]
			_ = p[rows*4-1]
			for i := 0; i < rows; i++ {
				dst[i] = math.Float64frombits(uint64(binary.LittleEndian.Uint32(p[i*4:i*4+4])) << 32)
			}
			return nil
		}
		shift := uint(tzBytes * 8)
		pos := 0
		for i := 0; i < rows; i++ {
			var u uint64
			for k := 0; k < keep; k++ {
				u |= uint64(p[pos+k]) << uint(k*8)
			}
			pos += keep
			dst[i] = math.Float64frombits(u << shift)
		}
		return nil

	case EncRLE:
		if len(data) < 4 {
			return ErrCorruptStream
		}
		runsU32 := binary.LittleEndian.Uint32(data[:4])
		if runsU32 == 0 || runsU32 > uint32(rows) {
			return ErrCorruptStream
		}
		runs := int(runsU32)
		if len(data) != 4+runs*10 {
			return ErrCorruptStream
		}
		row := 0
		off := 4
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(data[off : off+2]))
			val := math.Float64frombits(binary.LittleEndian.Uint64(data[off+2 : off+10]))
			off += 10
			if runLen == 0 || row+runLen > rows {
				return ErrCorruptStream
			}
			for k := 0; k < runLen; k++ {
				dst[row+k] = val
			}
			row += runLen
		}
		if row != rows {
			return ErrCorruptStream
		}
		return nil

	case EncALP:
		return decodeALPColumn(batch, col, rows, data)

	default:
		return ErrInvalidEncoding
	}
}

func decodeBoolColumn(col *Column, enc Encoding, rows int, data []byte) error {
	col.resizeBools(rows)
	nw := NullWords(rows)
	switch enc {
	case EncRaw:
		if len(data) != nw*8 {
			return ErrCorruptStream
		}
		for w := 0; w < nw; w++ {
			word := binary.LittleEndian.Uint64(data[w*8 : w*8+8])
			if w == nw-1 && (rows&63) != 0 {
				mask := (uint64(1) << uint(rows&63)) - 1
				if word&^mask != 0 {
					return ErrCorruptStream
				}
			}
			col.Bools[w] = word
		}
		return nil

	case EncConst:
		if len(data) != 1 || (data[0] != 0 && data[0] != 1) {
			return ErrCorruptStream
		}
		if data[0] == 1 {
			for w := 0; w < nw; w++ {
				col.Bools[w] = ^uint64(0)
			}
			if rem := rows & 63; rem != 0 {
				col.Bools[nw-1] = (uint64(1) << uint(rem)) - 1
			}
		}
		return nil

	case EncRLE:
		if len(data) < 5 || (data[0] != 0 && data[0] != 1) {
			return ErrCorruptStream
		}
		runsU32 := binary.LittleEndian.Uint32(data[1:5])
		if runsU32 == 0 || runsU32 > uint32(rows) {
			return ErrCorruptStream
		}
		runs := int(runsU32)
		if len(data) != 5+runs*2 {
			return ErrCorruptStream
		}
		bit := data[0]
		row := 0
		off := 5
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(data[off : off+2]))
			off += 2
			if runLen == 0 || row+runLen > rows {
				return ErrCorruptStream
			}
			if bit == 1 {
				end := row + runLen
				for pos := row; pos < end; {
					w := pos >> 6
					lo := uint(pos & 63)
					remInWord := 64 - int(lo)
					take := end - pos
					if take > remInWord {
						take = remInWord
					}
					if take == 64 {
						col.Bools[w] = ^uint64(0)
					} else {
						col.Bools[w] |= ((uint64(1) << uint(take)) - 1) << lo
					}
					pos += take
				}
			}
			row += runLen
			bit ^= 1
		}
		if row != rows {
			return ErrCorruptStream
		}
		return nil

	default:
		return ErrInvalidEncoding
	}
}

func decodeBytesColumn(batch *Batch, col *Column, enc Encoding, rows int, data []byte) error {
	switch enc {
	case EncRaw:
		col.DictRefs = col.DictRefs[:0]
		col.DictCodes = col.DictCodes[:0]
		return decodeRawBytesColumn(col, rows, data)

	case EncConst:
		if len(data) < 4 {
			return ErrCorruptStream
		}
		nU32 := binary.LittleEndian.Uint32(data[:4])
		if nU32 > MaxCellLen || uint64(nU32) != uint64(len(data)-4) {
			return ErrCorruptStream
		}
		n := int(nU32)
		col.resizeArena(n)
		copy(col.Arena, data[4:])
		col.resizeRefs(rows)
		ref := PackRef(0, n)
		for i := 0; i < rows; i++ {
			col.Refs[i] = ref
		}
		col.resizeDictRefs(1)
		col.DictRefs[0] = ref
		col.resizeDictCodes(rows)
		clear(col.DictCodes)
		return nil

	case EncRLE:
		col.DictRefs = col.DictRefs[:0]
		col.DictCodes = col.DictCodes[:0]
		if len(data) < 8 {
			return ErrCorruptStream
		}
		dictCountU32 := binary.LittleEndian.Uint32(data[0:4])
		dictArenaLenU32 := binary.LittleEndian.Uint32(data[4:8])
		if dictCountU32 == 0 || dictCountU32 > uint32(rows) || dictCountU32 > maxDictEntries || uint64(dictArenaLenU32) > stripeMaxArenaSize {
			return ErrCorruptStream
		}
		dictCount := int(dictCountU32)
		dictArenaLen := int(dictArenaLenU32)
		lensBytes := uint64(dictCount) * 4
		headerAndArena := uint64(8) + lensBytes + uint64(dictArenaLen) + 4
		if headerAndArena > uint64(len(data)) {
			return ErrCorruptStream
		}
		col.resizeDictRefs(dictCount)
		off := 8
		arenaOff := 0
		for d := 0; d < dictCount; d++ {
			lU32 := binary.LittleEndian.Uint32(data[off : off+4])
			off += 4
			if lU32 > MaxCellLen || uint64(arenaOff)+uint64(lU32) > uint64(dictArenaLen) {
				col.DictRefs = col.DictRefs[:0]
				return ErrCorruptStream
			}
			col.DictRefs[d] = PackRef(arenaOff, int(lU32))
			arenaOff += int(lU32)
		}
		if arenaOff != dictArenaLen {
			col.DictRefs = col.DictRefs[:0]
			return ErrCorruptStream
		}
		col.resizeArena(dictArenaLen)
		copy(col.Arena, data[off:off+dictArenaLen])
		off += dictArenaLen

		runsU32 := binary.LittleEndian.Uint32(data[off : off+4])
		off += 4
		if runsU32 == 0 || runsU32 > uint32(rows) {
			col.DictRefs = col.DictRefs[:0]
			return ErrCorruptStream
		}
		runs := int(runsU32)
		if uint64(len(data)-off) != uint64(runs)*4 {
			col.DictRefs = col.DictRefs[:0]
			return ErrCorruptStream
		}
		col.resizeDictCodes(rows)
		col.resizeRefs(rows)
		dictRefs := col.DictRefs
		dictCodes := col.DictCodes
		refs := col.Refs
		row := 0
		for r := 0; r < runs; r++ {
			runLen := int(binary.LittleEndian.Uint16(data[off : off+2]))
			code := uint32(binary.LittleEndian.Uint16(data[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > rows || code >= dictCountU32 {
				col.DictRefs = col.DictRefs[:0]
				col.DictCodes = col.DictCodes[:0]
				return ErrCorruptStream
			}
			ref := dictRefs[code]
			end := row + runLen
			for k := row; k < end; k++ {
				dictCodes[k] = code
				refs[k] = ref
			}
			row = end
		}
		if row != rows {
			col.DictRefs = col.DictRefs[:0]
			col.DictCodes = col.DictCodes[:0]
			return ErrCorruptStream
		}
		return nil

	case EncDict:
		col.DictRefs = col.DictRefs[:0]
		col.DictCodes = col.DictCodes[:0]
		if len(data) < 8 {
			return ErrCorruptStream
		}
		dictCountU32 := binary.LittleEndian.Uint32(data[0:4])
		dictArenaLenU32 := binary.LittleEndian.Uint32(data[4:8])
		if dictCountU32 == 0 || dictCountU32 > uint32(rows) || uint64(dictArenaLenU32) > stripeMaxArenaSize {
			return ErrCorruptStream
		}
		dictCount := int(dictCountU32)
		dictArenaLen := int(dictArenaLenU32)
		lensBytes := uint64(dictCount) * 4
		headerAndArena := uint64(8) + lensBytes + uint64(dictArenaLen) + 1
		if headerAndArena > uint64(len(data)) {
			return ErrCorruptStream
		}
		col.resizeDictRefs(dictCount)
		off := 8
		arenaOff := 0
		for d := 0; d < dictCount; d++ {
			lU32 := binary.LittleEndian.Uint32(data[off : off+4])
			off += 4
			if lU32 > MaxCellLen || uint64(arenaOff)+uint64(lU32) > uint64(dictArenaLen) {
				col.DictRefs = col.DictRefs[:0]
				return ErrCorruptStream
			}
			col.DictRefs[d] = PackRef(arenaOff, int(lU32))
			arenaOff += int(lU32)
		}
		if arenaOff != dictArenaLen {
			col.DictRefs = col.DictRefs[:0]
			return ErrCorruptStream
		}
		col.resizeArena(dictArenaLen)
		copy(col.Arena, data[off:off+dictArenaLen])
		off += dictArenaLen

		bw := int(data[off])
		off++
		if bw > 16 {
			col.DictRefs = col.DictRefs[:0]
			return ErrCorruptStream
		}
		packed := data[off:]
		if len(packed) != packedByteLen(rows, bw) {
			col.DictRefs = col.DictRefs[:0]
			return ErrCorruptStream
		}

		col.resizeDictCodes(rows)
		unpackUint32(col.DictCodes, packed, bw)

		if uint32(1)<<uint(bw) > dictCountU32 {
			if maxUint32Slice(col.DictCodes) >= dictCountU32 {
				col.DictRefs = col.DictRefs[:0]
				col.DictCodes = col.DictCodes[:0]
				return ErrCorruptStream
			}
		}

		col.resizeRefs(rows)
		dictRefs := col.DictRefs
		dictCodes := col.DictCodes
		refs := col.Refs
		i := 0
		for ; i+4 <= rows; i += 4 {
			cw := dictCodes[i : i+4 : i+4]
			rw := refs[i : i+4 : i+4]
			rw[0] = dictRefs[cw[0]]
			rw[1] = dictRefs[cw[1]]
			rw[2] = dictRefs[cw[2]]
			rw[3] = dictRefs[cw[3]]
		}
		for ; i < rows; i++ {
			refs[i] = dictRefs[dictCodes[i]]
		}
		return nil

	case EncDictHash:
		return decodeDictHashBytesColumn(batch, col, rows, data)

	case EncFSST:
		return decodeFSSTColumn(col, rows, data)

	case EncTemplate:
		return decodeTemplateColumn(batch, col, rows, data)

	default:
		return ErrInvalidEncoding
	}
}

func decodeRawBytesColumn(col *Column, rows int, data []byte) error {
	col.DictRefs = col.DictRefs[:0]
	col.DictCodes = col.DictCodes[:0]
	if len(data) < 4 {
		return ErrCorruptStream
	}
	arenaLenU32 := binary.LittleEndian.Uint32(data[:4])
	if uint64(arenaLenU32) > stripeMaxArenaSize {
		return ErrBoundsExceeded
	}
	arenaLen := int(arenaLenU32)
	metaBytes := uint64(4) + uint64(rows)*4
	if metaBytes+uint64(arenaLen) != uint64(len(data)) {
		return ErrCorruptStream
	}

	col.resizeRefs(rows)
	off := 4
	arenaOff := 0
	for i := 0; i < rows; i++ {
		lU32 := binary.LittleEndian.Uint32(data[off : off+4])
		off += 4
		if lU32 > MaxCellLen || uint64(arenaOff)+uint64(lU32) > uint64(arenaLen) {
			return ErrCorruptStream
		}
		col.Refs[i] = PackRef(arenaOff, int(lU32))
		arenaOff += int(lU32)
	}
	if arenaOff != arenaLen {
		return ErrCorruptStream
	}
	col.resizeArena(arenaLen)
	copy(col.Arena, data[off:off+arenaLen])
	return nil
}

func decodeRawDynamicColumn(col *Column, rows int, data []byte) error {
	if len(data) < 4 {
		return ErrCorruptStream
	}
	arenaLenU32 := binary.LittleEndian.Uint32(data[:4])
	if uint64(arenaLenU32) > stripeMaxArenaSize {
		return ErrBoundsExceeded
	}
	arenaLen := int(arenaLenU32)
	expected := uint64(4) + uint64(rows) + uint64(rows)*8 + uint64(arenaLen)
	if expected != uint64(len(data)) {
		return ErrCorruptStream
	}

	col.resizeDynamic(rows)
	off := 4
	copy(col.Kinds, data[off:off+rows])
	off += rows

	for i := 0; i < rows; i++ {
		k := DynamicKind(col.Kinds[i])
		if !k.Valid() {
			return ErrCorruptStream
		}
		w := binary.LittleEndian.Uint64(data[off : off+8])
		off += 8
		if col.IsNull(i) {
			col.Kinds[i] = uint8(DynNull)
			col.Words[i] = 0
			continue
		}
		if k == DynNull {
			return ErrCorruptStream
		}
		if k == DynBytes || k == DynJSON {
			cellOff := w >> refOffBits
			cellLen := w & refLenMask
			if cellLen > MaxCellLen || cellOff > uint64(arenaLen) || cellOff+cellLen > uint64(arenaLen) {
				return ErrCorruptStream
			}
		}
		col.Words[i] = w
	}
	col.resizeArena(arenaLen)
	copy(col.Arena, data[off:off+arenaLen])
	return nil
}
