package columnbatch

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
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
	rawScratch  []byte
	lz4Scratch  []byte
	lz4Comp     *lz4.Compressor
	dictTable   []uint64    // open-addressed slots: [gen:16 | hashTag:32 | dictIdx:16]
	dictGen     uint16
	dictEntries []dictEntry // unique entries (zero Go pointers)
	dictIndices []uint32    // per-row dictionary codes
}

var stripeEncoderPool = sync.Pool{
	New: func() any {
		return &StripeEncoder{}
	},
}

func putStripeEncoder(e *StripeEncoder) {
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
	e.dictIndices = e.dictIndices[:0]
	stripeEncoderPool.Put(e)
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
		v1 := vals[1]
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
		for _, v := range vals[2:] {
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
		return dst, EncConst, nil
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
		return dst, EncRLE, nil
	}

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

func encodeBoolColumn(dst []byte, col *Column, rows int) ([]byte, Encoding, error) {
	nw := NullWords(rows)
	if len(col.Bools) < nw {
		return nil, 0, ErrInvalidColumn
	}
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
		return dst, EncConst, nil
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
				s = arena[int(uOff) : int(uOff+uLen)]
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
	if len(col.Refs) < rows {
		return nil, 0, ErrInvalidColumn
	}
	refs := col.Refs[:rows]
	arena := col.Arena
	arenaLenU64 := uint64(len(arena))
	hasNulls := col.hasNulls
	nulls := col.Nulls

	// 1. Check EncConst.
	firstSet := false
	var firstSlice []byte
	allSame := true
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
		s := arena[int(uOff) : int(uOff+uLen)]
		if !firstSet {
			firstSlice = s
			firstSet = true
		} else if !bytes.Equal(s, firstSlice) {
			allSame = false
			break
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

	// 2. Try Dictionary encoding for low-cardinality columns using zero-alloc
	// open-addressed hash table keyed by Arena refs + inline head/tail words.
	dictLimit := rows / 2
	if dictLimit > maxDictEntries {
		dictLimit = maxDictEntries
	}
	if dictLimit >= 1 && rows >= 4 {
		e.resetDictTable()
		table := (*[dictHashTableSize]uint64)(e.dictTable)
		gen := uint64(e.dictGen)
		genPrefix := gen << 48
		entries := e.dictEntries[:0]
		indices := e.resizeDictIndices(rows)
		_ = indices[rows-1]
		var dictArenaLen uint64
		dictOK := true

		for i, rawRef := range refs {
			var s []byte
			var ref uint64
			if !hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
				uOff := rawRef >> refOffBits
				uLen := rawRef & refLenMask
				if uOff > arenaLenU64 || uLen > arenaLenU64-uOff {
					e.dictEntries = entries[:0]
					return nil, 0, ErrBoundsExceeded
				}
				if uLen > 0 {
					s = arena[int(uOff) : int(uOff+uLen)]
					ref = rawRef
				}
			}

			var head, tail, h uint64
			if n := len(s); n >= 8 {
				head = binary.LittleEndian.Uint64(s[0:8])
				tail = binary.LittleEndian.Uint64(s[n-8 : n])
				h = (head ^ bits.RotateLeft64(tail, 31) ^ uint64(n)*0x165667b19e3779f9) * 0x9e3779b185ebca87
				h ^= h >> 33
				if n > 16 {
					h = dictHashBytesTail(s, h)
				}
			} else {
				head, tail, h = dictKeyTiny(s)
			}
			genTag := genPrefix | (uint64(uint32(h>>32)) << 16)
			pos := int(h) & dictHashTableMask
			var idx uint32
			for {
				slot := table[pos]
				if slot>>48 != gen {
					if len(entries) >= dictLimit {
						dictOK = false
						break
					}
					idx = uint32(len(entries))
					dictArenaLen += uint64(len(s))
					if dictArenaLen > stripeMaxArenaSize {
						e.dictEntries = entries[:0]
						return nil, 0, ErrBoundsExceeded
					}
					table[pos] = genTag | uint64(idx)
					entries = append(entries, dictEntry{ref: ref, head: head, tail: tail})
					break
				}
				if slot&^uint64(0xffff) == genTag {
					candIdx := uint32(slot & 0xffff)
					cand := entries[candIdx]
					candLen := int(cand.ref & refLenMask)
					if candLen == len(s) && cand.head == head && cand.tail == tail {
						if candLen <= 16 {
							idx = candIdx
							break
						}
						candOff := int(cand.ref >> refOffBits)
						if bytes.Equal(arena[candOff+8:candOff+candLen-8], s[8:candLen-8]) {
							idx = candIdx
							break
						}
					}
				}
				pos = (pos + 1) & dictHashTableMask
			}
			if !dictOK {
				break
			}
			indices[i] = idx

			if i == 127 && rows >= 256 && len(entries) >= 120 {
				if !e.dictProbeHasRepeat(col, refs, arena, arenaLenU64, entries, rows, 128) {
					dictOK = false
					break
				}
			}
		}
		e.dictEntries = entries

		if dictOK && len(entries) > 0 {
			bw := bits.Len32(uint32(len(entries) - 1))
			dictEst := uint64(8) + uint64(len(entries))*4 + dictArenaLen + 1 + uint64(packedByteLen(rows, bw))
			rawEst := uint64(4) + uint64(rows)*4 + arenaLenU64
			if dictEst < rawEst {
				dst = binary.LittleEndian.AppendUint32(dst, uint32(len(entries)))
				dst = binary.LittleEndian.AppendUint32(dst, uint32(dictArenaLen))
				for _, entry := range entries {
					dst = binary.LittleEndian.AppendUint32(dst, uint32(entry.ref&refLenMask))
				}
				for _, entry := range entries {
					uLen := entry.ref & refLenMask
					if uLen > 0 {
						off := int(entry.ref >> refOffBits)
						dst = append(dst, arena[off:off+int(uLen)]...)
					}
				}
				dst = append(dst, uint8(bw))
				dst = packUint32(dst, indices, bw)
				return dst, EncDict, nil
			}
		}
	}

	// 3. Build Raw payload (enforcing stripeMaxArenaSize and arena ref bounds) and try LZ4.
	var totalBytes uint64
	for i := 0; i < rows; i++ {
		if !hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
			ref := refs[i]
			uOff := ref >> refOffBits
			uLen := ref & refLenMask
			if uOff > arenaLenU64 || uLen > arenaLenU64-uOff {
				return nil, 0, ErrBoundsExceeded
			}
			totalBytes += uLen
			if totalBytes > stripeMaxArenaSize {
				return nil, 0, ErrBoundsExceeded
			}
		}
	}
	rawNeed := 4 + rows*4 + int(totalBytes)
	rawScratch := e.resizeRawScratch(rawNeed)
	binary.LittleEndian.PutUint32(rawScratch[0:4], uint32(totalBytes))
	lenOff := 4
	dataOff := 4 + rows*4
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

	if out, ok := e.tryLZ4(dst, rawScratch); ok {
		return out, EncLZ4, nil
	}
	dst = append(dst, rawScratch...)
	return dst, EncRaw, nil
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
	if !hasNulls {
		baseU := uint64(base)
		switch bw {
		case 8:
			_ = out[len(vals)-1]
			for i, v := range vals {
				out[i] = byte(uint64(v) - baseU)
			}
			return dst
		case 16:
			_ = out[len(vals)*2-1]
			for i, v := range vals {
				binary.LittleEndian.PutUint16(out[i*2:i*2+2], uint16(uint64(v)-baseU))
			}
			return dst
		case 32:
			_ = out[len(vals)*4-1]
			for i, v := range vals {
				binary.LittleEndian.PutUint32(out[i*4:i*4+4], uint32(uint64(v)-baseU))
			}
			return dst
		}
	}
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
	if !hasNulls {
		minU := uint64(minDelta)
		prevU := uint64(vals[0])
		tail := vals[1:]
		switch bw {
		case 8:
			_ = out[len(tail)-1]
			for i, v := range tail {
				cur := uint64(v)
				out[i] = byte(cur - prevU - minU)
				prevU = cur
			}
			return dst
		case 16:
			_ = out[len(tail)*2-1]
			for i, v := range tail {
				cur := uint64(v)
				binary.LittleEndian.PutUint16(out[i*2:i*2+2], uint16(cur-prevU-minU))
				prevU = cur
			}
			return dst
		case 32:
			_ = out[len(tail)*4-1]
			for i, v := range tail {
				cur := uint64(v)
				binary.LittleEndian.PutUint32(out[i*4:i*4+4], uint32(cur-prevU-minU))
				prevU = cur
			}
			return dst
		}
	}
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
	n := len(vals)
	if bw == 0 || n == 0 {
		return dst
	}
	need := packedByteLen(n, bw)
	var out []byte
	dst, out = extendZero(dst, need)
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
		fullBytes := n >> 1
		if fullBytes > 0 {
			_ = packed[fullBytes-1]
			for bi := 0; bi < fullBytes; bi++ {
				b := uint64(packed[bi])
				j := bi << 1
				d := dst[j : j+2 : j+2]
				d[0] = int64(baseU + (b & 0x0f))
				d[1] = int64(baseU + (b >> 4))
			}
		}
		if n&1 != 0 {
			dst[n-1] = int64(baseU + uint64(packed[fullBytes]&0x0f))
		}
		return
	case 8:
		_ = dst[n-1]
		for i, b := range packed[:n] {
			dst[i] = int64(baseU + uint64(b))
		}
		return
	case 16:
		_ = packed[n*2-1]
		for i := range dst {
			dst[i] = int64(baseU + uint64(binary.LittleEndian.Uint16(packed[i*2:i*2+2])))
		}
		return
	case 32:
		_ = packed[n*4-1]
		for i := range dst {
			dst[i] = int64(baseU + uint64(binary.LittleEndian.Uint32(packed[i*4:i*4+4])))
		}
		return
	case 64:
		_ = packed[n*8-1]
		for i := range dst {
			u := binary.LittleEndian.Uint64(packed[i*8 : i*8+8])
			dst[i] = int64(baseU + u)
		}
		return
	}
	unpackFORInt64General(dst, packed, base, bw)
}

func unpackFORInt64General(dst []int64, packed []byte, base int64, bw int) {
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
		for i, b := range packed[:m] {
			prev += step + uint64(b)
			out[i] = int64(prev)
		}
		return
	case 16:
		_ = packed[m*2-1]
		for i := range out {
			prev += step + uint64(binary.LittleEndian.Uint16(packed[i*2:i*2+2]))
			out[i] = int64(prev)
		}
		return
	case 32:
		_ = packed[m*4-1]
		for i := range out {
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
		fullBytes := n >> 1
		if fullBytes > 0 {
			_ = packed[fullBytes-1]
			for bi := 0; bi < fullBytes; bi++ {
				b := uint32(packed[bi])
				j := bi << 1
				d := dst[j : j+2 : j+2]
				d[0] = b & 0x0f
				d[1] = b >> 4
			}
		}
		if n&1 != 0 {
			dst[n-1] = uint32(packed[fullBytes] & 0x0f)
		}
		return
	case 8:
		_ = dst[n-1]
		p := packed[:n]
		i := 0
		for ; i+4 <= n; i += 4 {
			d := dst[i : i+4 : i+4]
			s := p[i : i+4 : i+4]
			d[0] = uint32(s[0])
			d[1] = uint32(s[1])
			d[2] = uint32(s[2])
			d[3] = uint32(s[3])
		}
		for ; i < n; i++ {
			dst[i] = uint32(p[i])
		}
		return
	case 16:
		_ = packed[n*2-1]
		i := 0
		for ; i+4 <= n; i += 4 {
			d := dst[i : i+4 : i+4]
			s := packed[i*2 : i*2+8 : i*2+8]
			d[0] = uint32(binary.LittleEndian.Uint16(s[0:2]))
			d[1] = uint32(binary.LittleEndian.Uint16(s[2:4]))
			d[2] = uint32(binary.LittleEndian.Uint16(s[4:6]))
			d[3] = uint32(binary.LittleEndian.Uint16(s[6:8]))
		}
		for ; i < n; i++ {
			dst[i] = uint32(binary.LittleEndian.Uint16(packed[i*2 : i*2+2]))
		}
		return
	}
	unpackUint32General(dst, packed, bw)
}

func unpackUint32General(dst []uint32, packed []byte, bw int) {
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
