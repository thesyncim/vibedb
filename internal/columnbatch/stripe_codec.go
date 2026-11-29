package columnbatch

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/bits"

	"github.com/pierrec/lz4/v4"
)

// Columnar stripe format constants.
const (
	StripeVersion uint8 = 1

	stripeHeaderSize   = 16
	stripeMaxColName   = 256
	stripeMaxArenaSize = 64 << 20 // 64 MiB fail-closed cap per column

	colFlagAllValid uint8 = 1 << 0
	colFlagAllNull  uint8 = 1 << 1
	colFlagKnown    uint8 = colFlagAllValid | colFlagAllNull
)

var (
	StripeMagic = [4]byte{'V', 'C', 'S', 'B'}
	crc32cTable = crc32.MakeTable(crc32.Castagnoli)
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
)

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

// EncodeBatch encodes b into the canonical binary stripe format, appending to dst
// and returning the extended slice. Callers may pass dst[:0] to reuse buffers.
func EncodeBatch(dst []byte, b *Batch) ([]byte, error) {
	if b == nil {
		return nil, ErrInvalidBatch
	}
	if b.Rows < 0 || b.Rows > MaxBatchRows {
		return nil, fmt.Errorf("%w: rows=%d", ErrInvalidBatch, b.Rows)
	}
	if len(b.Cols) > MaxBatchCols {
		return nil, fmt.Errorf("%w: cols=%d", ErrInvalidBatch, len(b.Cols))
	}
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
	}

	start := len(dst)
	dst = append(dst, make([]byte, stripeHeaderSize)...)
	copy(dst[start:start+4], StripeMagic[:])
	dst[start+4] = StripeVersion
	dst[start+5] = 0 // flags
	binary.LittleEndian.PutUint16(dst[start+6:start+8], uint16(len(b.Cols)))
	binary.LittleEndian.PutUint32(dst[start+8:start+12], uint32(b.Rows))

	var rawScratch []byte
	var lz4Scratch []byte

	for i := range b.Cols {
		var err error
		dst, rawScratch, lz4Scratch, err = encodeColumn(dst, &b.Cols[i], b.Rows, rawScratch, lz4Scratch)
		if err != nil {
			return nil, err
		}
	}

	crc := computeStripeCRC(dst[start:])
	binary.LittleEndian.PutUint32(dst[start+12:start+16], crc)
	return dst, nil
}

func encodeColumn(dst []byte, col *Column, rows int, rawScratch, lz4Scratch []byte) ([]byte, []byte, []byte, error) {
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
		dst[encPos] = uint8(EncAllNull)
		binary.LittleEndian.PutUint32(dst[lenPos:lenPos+4], uint32(len(dst)-payloadStart))
		return dst, rawScratch, lz4Scratch, nil
	}

	var enc Encoding
	var err error
	dst, enc, rawScratch, lz4Scratch, err = encodeColumnData(dst, col, rows, rawScratch, lz4Scratch)
	if err != nil {
		return nil, rawScratch, lz4Scratch, err
	}

	dst[encPos] = uint8(enc)
	binary.LittleEndian.PutUint32(dst[lenPos:lenPos+4], uint32(len(dst)-payloadStart))
	return dst, rawScratch, lz4Scratch, nil
}

func encodeColumnData(dst []byte, col *Column, rows int, rawScratch, lz4Scratch []byte) ([]byte, Encoding, []byte, []byte, error) {
	switch col.Type {
	case TypeInt64, TypeDecimal:
		return encodeInt64Column(dst, col, rows, rawScratch, lz4Scratch)
	case TypeFloat64:
		return encodeFloat64Column(dst, col, rows, rawScratch, lz4Scratch)
	case TypeBool:
		return encodeBoolColumn(dst, col, rows)
	case TypeBytes:
		return encodeBytesColumn(dst, col, rows, rawScratch, lz4Scratch)
	case TypeDynamic:
		return encodeDynamicColumn(dst, col, rows, rawScratch, lz4Scratch)
	default:
		return nil, 0, rawScratch, lz4Scratch, ErrInvalidColumn
	}
}

func encodeInt64Column(dst []byte, col *Column, rows int, rawScratch, lz4Scratch []byte) ([]byte, Encoding, []byte, []byte, error) {
	vals := col.I64[:rows]

	// 1. Check EncConst (all non-null values identical).
	firstSet := false
	var firstVal int64
	allSame := true
	for i := 0; i < rows; i++ {
		if col.IsNull(i) {
			continue
		}
		if !firstSet {
			firstVal = vals[i]
			firstSet = true
		} else if vals[i] != firstVal {
			allSame = false
			break
		}
	}
	if allSame && firstSet {
		dst = binary.LittleEndian.AppendUint64(dst, uint64(firstVal))
		return dst, EncConst, rawScratch, lz4Scratch, nil
	}

	// 2. Evaluate DeltaFOR vs FOR vs RLE vs Raw.
	// When the column has NULLs, carry forward the previous non-null value (or
	// firstVal for leading NULLs) so dummy 0s in NULL slots do not inflate
	// FOR/DeltaFOR bit-widths.
	hasNulls := col.hasNulls
	effectiveAt := func(i int, prev int64) int64 {
		if hasNulls && col.IsNull(i) {
			return prev
		}
		return vals[i]
	}

	// Compute FOR bit-width.
	v0 := effectiveAt(0, firstVal)
	minV, maxV := v0, v0
	prev := v0
	for i := 1; i < rows; i++ {
		v := effectiveAt(i, prev)
		prev = v
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
	}
	forSpan := uint64(maxV) - uint64(minV)
	forBW := bits.Len64(forSpan)
	forBytes := 2 + 8 + packedByteLen(rows, forBW)

	// Compute DeltaFOR bit-width.
	var deltaMin, deltaMax int64
	deltaBW := 64
	deltaBytes := math.MaxInt
	if rows >= 2 {
		v1 := effectiveAt(1, v0)
		d0 := int64(uint64(v1) - uint64(v0))
		deltaMin, deltaMax = d0, d0
		prev = v1
		for i := 2; i < rows; i++ {
			v := effectiveAt(i, prev)
			d := int64(uint64(v) - uint64(prev))
			prev = v
			if d < deltaMin {
				deltaMin = d
			}
			if d > deltaMax {
				deltaMax = d
			}
		}
		deltaSpan := uint64(deltaMax) - uint64(deltaMin)
		deltaBW = bits.Len64(deltaSpan)
		deltaBytes = 2 + 8 + 8 + packedByteLen(rows-1, deltaBW)
	}

	// Compute RLE size.
	runs := 1
	prev = v0
	for i := 1; i < rows; i++ {
		v := effectiveAt(i, prev)
		if v != prev {
			runs++
			prev = v
		}
	}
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

	switch bestEnc {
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
		return dst, EncDeltaFOR, rawScratch, lz4Scratch, nil

	case EncRLE:
		dst = binary.LittleEndian.AppendUint32(dst, uint32(runs))
		runVal := v0
		runLen := uint16(1)
		for i := 1; i < rows; i++ {
			v := effectiveAt(i, runVal)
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
		return dst, EncRLE, rawScratch, lz4Scratch, nil

	default:
		// Try LZ4 over raw if raw is selected.
		rawScratch = encodeRawInt64(rawScratch[:0], vals)
		if out, lz4Out, ok := tryLZ4(dst, rawScratch, lz4Scratch); ok {
			return out, EncLZ4, rawScratch, lz4Out, nil
		}
		dst = append(dst, rawScratch...)
		return dst, EncRaw, rawScratch, lz4Scratch, nil
	}
}

func encodeFloat64Column(dst []byte, col *Column, rows int, rawScratch, lz4Scratch []byte) ([]byte, Encoding, []byte, []byte, error) {
	vals := col.F64[:rows]

	// 1. Check EncConst (bitwise equal so NaN/-0.0 preserve exact bits).
	firstSet := false
	var firstBits uint64
	allSame := true
	for i := 0; i < rows; i++ {
		if col.IsNull(i) {
			continue
		}
		b := math.Float64bits(vals[i])
		if !firstSet {
			firstBits = b
			firstSet = true
		} else if b != firstBits {
			allSame = false
			break
		}
	}
	if allSame && firstSet {
		dst = binary.LittleEndian.AppendUint64(dst, firstBits)
		return dst, EncConst, rawScratch, lz4Scratch, nil
	}

	// 2. Check RLE.
	runs := 1
	prevBits := math.Float64bits(vals[0])
	for i := 1; i < rows; i++ {
		b := math.Float64bits(vals[i])
		if b != prevBits {
			runs++
			prevBits = b
		}
	}
	if 4+runs*10 < rows*8 {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(runs))
		runBits := math.Float64bits(vals[0])
		runLen := uint16(1)
		for i := 1; i < rows; i++ {
			b := math.Float64bits(vals[i])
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
		return dst, EncRLE, rawScratch, lz4Scratch, nil
	}

	rawScratch = rawScratch[:0]
	for _, v := range vals {
		rawScratch = binary.LittleEndian.AppendUint64(rawScratch, math.Float64bits(v))
	}
	if out, lz4Out, ok := tryLZ4(dst, rawScratch, lz4Scratch); ok {
		return out, EncLZ4, rawScratch, lz4Out, nil
	}
	dst = append(dst, rawScratch...)
	return dst, EncRaw, rawScratch, lz4Scratch, nil
}

func encodeBoolColumn(dst []byte, col *Column, rows int) ([]byte, Encoding, []byte, []byte, error) {
	// Check EncConst.
	firstSet := false
	var firstVal bool
	allSame := true
	for i := 0; i < rows; i++ {
		if col.IsNull(i) {
			continue
		}
		v := col.Bool(i)
		if !firstSet {
			firstVal = v
			firstSet = true
		} else if v != firstVal {
			allSame = false
			break
		}
	}
	if allSame && firstSet {
		var b byte
		if firstVal {
			b = 1
		}
		dst = append(dst, b)
		return dst, EncConst, nil, nil, nil
	}

	nw := NullWords(rows)
	for w := 0; w < nw; w++ {
		word := col.Bools[w]
		if w == nw-1 && (rows&63) != 0 {
			word &= (uint64(1) << uint(rows&63)) - 1
		}
		dst = binary.LittleEndian.AppendUint64(dst, word)
	}
	return dst, EncRaw, nil, nil, nil
}

func encodeBytesColumn(dst []byte, col *Column, rows int, rawScratch, lz4Scratch []byte) ([]byte, Encoding, []byte, []byte, error) {
	refs := col.Refs[:rows]
	arena := col.Arena

	// 1. Check EncConst.
	firstSet := false
	var firstSlice []byte
	allSame := true
	for i := 0; i < rows; i++ {
		if col.IsNull(i) {
			continue
		}
		off, length := UnpackRef(refs[i])
		s := arena[off : off+length]
		if !firstSet {
			firstSlice = s
			firstSet = true
		} else if !bytes.Equal(s, firstSlice) {
			allSame = false
			break
		}
	}
	if allSame && firstSet {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(firstSlice)))
		dst = append(dst, firstSlice...)
		return dst, EncConst, rawScratch, lz4Scratch, nil
	}

	// 2. Try Dictionary encoding for low-cardinality columns.
	const maxDictEntries = 2048
	dictLimit := rows / 2
	if dictLimit > maxDictEntries {
		dictLimit = maxDictEntries
	}
	if dictLimit >= 1 && rows >= 4 {
		dictMap := make(map[string]uint32, min(dictLimit, 64))
		dictEntries := make([][]byte, 0, min(dictLimit, 64))
		indices := make([]uint32, rows)
		dictArenaLen := 0
		dictOK := true

		for i := 0; i < rows; i++ {
			var s []byte
			if !col.IsNull(i) {
				off, length := UnpackRef(refs[i])
				s = arena[off : off+length]
			}
			idx, ok := dictMap[string(s)]
			if !ok {
				if len(dictEntries) >= dictLimit {
					dictOK = false
					break
				}
				idx = uint32(len(dictEntries))
				dictMap[string(s)] = idx
				dictEntries = append(dictEntries, s)
				dictArenaLen += len(s)
			}
			indices[i] = idx
		}

		if dictOK && len(dictEntries) > 0 {
			bw := bits.Len32(uint32(len(dictEntries) - 1))
			dictEst := 8 + len(dictEntries)*4 + dictArenaLen + 1 + packedByteLen(rows, bw)
			rawEst := 4 + rows*4 + len(arena)
			if dictEst < rawEst {
				dst = binary.LittleEndian.AppendUint32(dst, uint32(len(dictEntries)))
				dst = binary.LittleEndian.AppendUint32(dst, uint32(dictArenaLen))
				for _, e := range dictEntries {
					dst = binary.LittleEndian.AppendUint32(dst, uint32(len(e)))
				}
				for _, e := range dictEntries {
					dst = append(dst, e...)
				}
				dst = append(dst, uint8(bw))
				dst = packUint32(dst, indices, bw)
				return dst, EncDict, rawScratch, lz4Scratch, nil
			}
		}
	}

	// 3. Build Raw payload and try LZ4.
	rawScratch = rawScratch[:0]
	totalBytes := 0
	for i := 0; i < rows; i++ {
		if !col.IsNull(i) {
			_, length := UnpackRef(refs[i])
			totalBytes += length
		}
	}
	rawScratch = binary.LittleEndian.AppendUint32(rawScratch, uint32(totalBytes))
	for i := 0; i < rows; i++ {
		if col.IsNull(i) {
			rawScratch = binary.LittleEndian.AppendUint32(rawScratch, 0)
		} else {
			_, length := UnpackRef(refs[i])
			rawScratch = binary.LittleEndian.AppendUint32(rawScratch, uint32(length))
		}
	}
	for i := 0; i < rows; i++ {
		if !col.IsNull(i) {
			off, length := UnpackRef(refs[i])
			rawScratch = append(rawScratch, arena[off:off+length]...)
		}
	}

	if out, lz4Out, ok := tryLZ4(dst, rawScratch, lz4Scratch); ok {
		return out, EncLZ4, rawScratch, lz4Out, nil
	}
	dst = append(dst, rawScratch...)
	return dst, EncRaw, rawScratch, lz4Scratch, nil
}

func encodeDynamicColumn(dst []byte, col *Column, rows int, rawScratch, lz4Scratch []byte) ([]byte, Encoding, []byte, []byte, error) {
	kinds := col.Kinds[:rows]
	words := col.Words[:rows]
	arena := col.Arena

	// Compact arena bytes so only live rows' bytes are written.
	rawScratch = rawScratch[:0]
	totalArena := 0
	for i := 0; i < rows; i++ {
		k := DynamicKind(kinds[i])
		if !col.IsNull(i) && (k == DynBytes || k == DynJSON) {
			_, length := UnpackRef(words[i])
			totalArena += length
		}
	}
	rawScratch = binary.LittleEndian.AppendUint32(rawScratch, uint32(totalArena))
	for i := 0; i < rows; i++ {
		if col.IsNull(i) {
			rawScratch = append(rawScratch, uint8(DynNull))
		} else {
			rawScratch = append(rawScratch, kinds[i])
		}
	}
	curOff := 0
	for i := 0; i < rows; i++ {
		k := DynamicKind(kinds[i])
		if col.IsNull(i) || k == DynNull {
			rawScratch = binary.LittleEndian.AppendUint64(rawScratch, 0)
		} else if k == DynBytes || k == DynJSON {
			_, length := UnpackRef(words[i])
			rawScratch = binary.LittleEndian.AppendUint64(rawScratch, PackRef(curOff, length))
			curOff += length
		} else {
			rawScratch = binary.LittleEndian.AppendUint64(rawScratch, words[i])
		}
	}
	for i := 0; i < rows; i++ {
		k := DynamicKind(kinds[i])
		if !col.IsNull(i) && (k == DynBytes || k == DynJSON) {
			off, length := UnpackRef(words[i])
			rawScratch = append(rawScratch, arena[off:off+length]...)
		}
	}

	if out, lz4Out, ok := tryLZ4(dst, rawScratch, lz4Scratch); ok {
		return out, EncLZ4, rawScratch, lz4Out, nil
	}
	dst = append(dst, rawScratch...)
	return dst, EncRaw, rawScratch, lz4Scratch, nil
}

func encodeRawInt64(dst []byte, vals []int64) []byte {
	for _, v := range vals {
		dst = binary.LittleEndian.AppendUint64(dst, uint64(v))
	}
	return dst
}

func tryLZ4(dst, raw, lz4Scratch []byte) ([]byte, []byte, bool) {
	if len(raw) < 32 {
		return dst, lz4Scratch, false
	}
	bound := lz4.CompressBlockBound(len(raw))
	if cap(lz4Scratch) < bound {
		lz4Scratch = make([]byte, bound)
	} else {
		lz4Scratch = lz4Scratch[:bound]
	}
	n, err := lz4.CompressBlock(raw, lz4Scratch, nil)
	if err != nil || n == 0 || n+4 >= len(raw) {
		return dst, lz4Scratch, false
	}
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(raw)))
	dst = append(dst, lz4Scratch[:n]...)
	return dst, lz4Scratch, true
}

// packedByteLen returns the exact byte length to pack count values of bitWidth bits.
func packedByteLen(count, bitWidth int) int {
	if count == 0 || bitWidth == 0 {
		return 0
	}
	return (count*bitWidth + 7) >> 3
}

func extendZero(dst []byte, n int) ([]byte, []byte) {
	start := len(dst)
	if cap(dst)-start >= n {
		dst = dst[:start+n]
		clear(dst[start:])
		return dst, dst[start:]
	}
	next := make([]byte, start+n, max(cap(dst)*2, start+n))
	copy(next, dst)
	return next, next[start:]
}

func packFORInt64(dst []byte, col *Column, vals []int64, firstVal, base int64, bw int) []byte {
	if bw == 0 || len(vals) == 0 {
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
	need := packedByteLen(len(vals), bw)
	var out []byte
	dst, out = extendZero(dst, need)
	var acc uint64
	var accBits uint
	pos := 0
	ubw := uint(bw)
	for i, v := range vals {
		if hasNulls && col.IsNull(i) {
			v = prev
		} else {
			prev = v
		}
		u := uint64(v) - uint64(base)
		if accBits+ubw <= 64 {
			acc |= u << accBits
			accBits += ubw
		} else {
			acc |= u << accBits
			for k := 0; k < 8; k++ {
				out[pos] = byte(acc)
				pos++
				acc >>= 8
			}
			shift := 64 - accBits
			acc = u >> shift
			accBits = ubw - shift
		}
		for accBits >= 8 {
			out[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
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
	need := packedByteLen(len(vals)-1, bw)
	var out []byte
	dst, out = extendZero(dst, need)
	var acc uint64
	var accBits uint
	pos := 0
	ubw := uint(bw)
	for i := 1; i < len(vals); i++ {
		v := vals[i]
		if hasNulls && col.IsNull(i) {
			v = prev
		}
		d := uint64(v) - uint64(prev)
		prev = v
		u := d - uint64(minDelta)
		if accBits+ubw <= 64 {
			acc |= u << accBits
			accBits += ubw
		} else {
			acc |= u << accBits
			for k := 0; k < 8; k++ {
				out[pos] = byte(acc)
				pos++
				acc >>= 8
			}
			shift := 64 - accBits
			acc = u >> shift
			accBits = ubw - shift
		}
		for accBits >= 8 {
			out[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
	}
	if accBits > 0 {
		out[pos] = byte(acc)
	}
	return dst
}

func packUint32(dst []byte, vals []uint32, bw int) []byte {
	if bw == 0 || len(vals) == 0 {
		return dst
	}
	need := packedByteLen(len(vals), bw)
	var out []byte
	dst, out = extendZero(dst, need)
	var acc uint64
	var accBits uint
	pos := 0
	for _, v := range vals {
		acc |= uint64(v) << accBits
		accBits += uint(bw)
		for accBits >= 8 {
			out[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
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
		if enc < EncRaw || enc > EncLZ4 {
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
		dst.HasSel = false
		dst.Sel = dst.Sel[:0]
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
	dst.HasSel = false
	dst.Sel = dst.Sel[:0]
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
	dst.HasSel = false
	dst.Sel = dst.Sel[:0]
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
		return decodeInt64Column(col, enc, rows, data)
	case TypeFloat64:
		return decodeFloat64Column(col, enc, rows, data)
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
		return decodeInt64Column(col, EncRaw, rows, data)
	case TypeFloat64:
		return decodeFloat64Column(col, EncRaw, rows, data)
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

func decodeInt64Column(col *Column, enc Encoding, rows int, data []byte) error {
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

	default:
		return ErrInvalidEncoding
	}
}

func unpackFORInt64(dst []int64, packed []byte, base int64, bw int) {
	if bw == 0 {
		for i := range dst {
			dst[i] = base
		}
		return
	}
	if bw == 64 {
		for i := range dst {
			u := binary.LittleEndian.Uint64(packed[i*8 : i*8+8])
			dst[i] = int64(uint64(base) + u)
		}
		return
	}
	ubw := uint(bw)
	mask := (uint64(1) << ubw) - 1
	var acc uint64
	var accBits uint
	pos := 0
	for i := range dst {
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
		dst[i] = int64(uint64(base) + u)
	}
}

func unpackDeltaInt64(dst []int64, packed []byte, first, minDelta int64, bw int) {
	dst[0] = first
	if len(dst) <= 1 {
		return
	}
	prev := uint64(first)
	if bw == 0 {
		step := uint64(minDelta)
		for i := 1; i < len(dst); i++ {
			prev += step
			dst[i] = int64(prev)
		}
		return
	}
	if bw == 64 {
		for i := 1; i < len(dst); i++ {
			u := binary.LittleEndian.Uint64(packed[(i-1)*8 : i*8])
			prev += uint64(minDelta) + u
			dst[i] = int64(prev)
		}
		return
	}
	ubw := uint(bw)
	mask := (uint64(1) << ubw) - 1
	var acc uint64
	var accBits uint
	pos := 0
	for i := 1; i < len(dst); i++ {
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
		prev += uint64(minDelta) + u
		dst[i] = int64(prev)
	}
}

func unpackUint32(dst []uint32, packed []byte, bw int) {
	if bw == 0 {
		clear(dst)
		return
	}
	mask := (uint64(1) << uint(bw)) - 1
	var acc uint64
	var accBits uint
	pos := 0
	for i := range dst {
		for accBits < uint(bw) {
			acc |= uint64(packed[pos]) << accBits
			pos++
			accBits += 8
		}
		dst[i] = uint32(acc & mask)
		acc >>= uint(bw)
		accBits -= uint(bw)
	}
}

func decodeFloat64Column(col *Column, enc Encoding, rows int, data []byte) error {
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

		col.resizeRefs(rows)
		for i, idx := range col.DictCodes {
			if idx >= dictCountU32 {
				col.DictRefs = col.DictRefs[:0]
				col.DictCodes = col.DictCodes[:0]
				return ErrCorruptStream
			}
			col.Refs[i] = col.DictRefs[idx]
		}
		return nil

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
