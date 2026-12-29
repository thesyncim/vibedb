package pgwire

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"slices"
)

// BlitKind selects the columnar binary encoding emitted into PostgreSQL
// binary DataRow messages (formatCode=1).
type BlitKind uint8

const (
	BlitInt32 BlitKind = iota + 1
	BlitInt64
	BlitFloat64
	BlitUUID
	BlitText
)

// BlitColumn describes one contiguous column stripe to serialize directly into
// PostgreSQL binary DataRow messages without intermediate query.Cell boxing or
// strconv formatting.
//
// Nulls, when non-nil, is an LSB-first bitmap with at least (nRows+7)/8 bytes
// where bit (r&7) of Nulls[r>>3] marks row r as SQL NULL (-1 length prefix).
//
// For BlitInt32, BlitInt64, and BlitFloat64, callers may populate either the
// typed slice (Int32, Int64, Float64) or packed little-endian Raw bytes.
// For BlitUUID, UUIDData must contain 16*nRows raw RFC 4122 bytes.
// For BlitText, TextData holds concatenated UTF-8 bytes and TextOffsets holds
// nRows+1 non-decreasing offsets into TextData.
type BlitColumn struct {
	Kind        BlitKind
	Nulls       []byte
	Int32       []int32
	Int64       []int64
	Float64     []float64
	Raw         []byte
	UUIDData    []byte
	TextData    []byte
	TextOffsets []uint32
}

var (
	errBlitInvalidKind    = errors.New("pgwire: invalid blit column kind")
	errBlitShortColumn    = errors.New("pgwire: blit column shorter than row count")
	errBlitShortNulls     = errors.New("pgwire: blit null bitmap shorter than row count")
	errBlitInvalidOffsets = errors.New("pgwire: blit text offsets invalid or out of range")
)

func (c *BlitColumn) validate(nRows int) error {
	if c.Nulls != nil && len(c.Nulls) < (nRows+7)>>3 {
		return errBlitShortNulls
	}
	switch c.Kind {
	case BlitInt32, BlitInt64, BlitFloat64:
		stride := 8
		n := len(c.Int64)
		if c.Kind == BlitInt32 {
			stride, n = 4, len(c.Int32)
		} else if c.Kind == BlitFloat64 {
			n = len(c.Float64)
		}
		if c.Raw != nil {
			if len(c.Raw) < nRows*stride {
				return errBlitShortColumn
			}
			return nil
		}
		if n < nRows {
			return errBlitShortColumn
		}
	case BlitUUID:
		if len(c.UUIDData) < nRows*16 {
			return errBlitShortColumn
		}
	case BlitText:
		if len(c.TextOffsets) < nRows+1 {
			return errBlitShortColumn
		}
		prev := c.TextOffsets[0]
		if uint64(prev) > uint64(len(c.TextData)) {
			return errBlitInvalidOffsets
		}
		if nRows > 0 {
			for r := 1; r <= nRows; r++ {
				cur := c.TextOffsets[r]
				if cur < prev || uint64(cur) > uint64(len(c.TextData)) {
					return errBlitInvalidOffsets
				}
				prev = cur
			}
		}
	default:
		return errBlitInvalidKind
	}
	return nil
}

func (c *BlitColumn) fixedWidth() (int, bool) {
	switch c.Kind {
	case BlitInt32:
		return 8, true
	case BlitInt64, BlitFloat64:
		return 12, true
	case BlitUUID:
		return 20, true
	default:
		return 0, false
	}
}

func (c *BlitColumn) hasNulls() bool {
	return len(c.Nulls) != 0
}

func isNullAt(nulls []byte, row int) bool {
	return len(nulls) != 0 && (nulls[row>>3]>>(uint(row)&7))&1 != 0
}

func blitPutU32Field(out []byte, pos int, v uint32) {
	binary.BigEndian.PutUint64(out[pos:pos+8], (uint64(4)<<32)|uint64(v))
}

func blitPutInt64(out []byte, pos int, bits uint64) {
	d := out[pos : pos+12]
	binary.BigEndian.PutUint32(d[0:4], 8)
	binary.BigEndian.PutUint64(d[4:12], bits)
}

func blitPutUUID(out []byte, pos int, src []byte) {
	d := out[pos : pos+20]
	binary.BigEndian.PutUint32(d[0:4], 16)
	binary.LittleEndian.PutUint64(d[4:12], binary.LittleEndian.Uint64(src[0:8]))
	binary.LittleEndian.PutUint64(d[12:20], binary.LittleEndian.Uint64(src[8:16]))
}

func blitWriteFixedColumn(out []byte, col *BlitColumn, nRows, colOff, rowStride int) int {
	pos := colOff
	switch col.Kind {
	case BlitInt32:
		if col.Raw != nil {
			src := col.Raw
			_ = src[nRows*4-1]
			for r := range nRows {
				blitPutU32Field(out, pos, binary.LittleEndian.Uint32(src[r*4:r*4+4]))
				pos += rowStride
			}
		} else {
			vals := col.Int32
			_ = vals[nRows-1]
			for r := range nRows {
				blitPutU32Field(out, pos, uint32(vals[r]))
				pos += rowStride
			}
		}
		return colOff + 8
	case BlitInt64, BlitFloat64:
		if col.Raw != nil {
			src := col.Raw
			_ = src[nRows*8-1]
			for r := range nRows {
				blitPutInt64(out, pos, binary.LittleEndian.Uint64(src[r*8:r*8+8]))
				pos += rowStride
			}
		} else if col.Kind == BlitInt64 {
			vals := col.Int64
			_ = vals[nRows-1]
			for r := range nRows {
				blitPutInt64(out, pos, uint64(vals[r]))
				pos += rowStride
			}
		} else {
			vals := col.Float64
			_ = vals[nRows-1]
			for r := range nRows {
				blitPutInt64(out, pos, math.Float64bits(vals[r]))
				pos += rowStride
			}
		}
		return colOff + 12
	default: // BlitUUID
		src := col.UUIDData
		_ = src[nRows*16-1]
		for r := range nRows {
			blitPutUUID(out, pos, src[r*16:r*16+16])
			pos += rowStride
		}
		return colOff + 20
	}
}

// BlitBinaryDataRowsInto appends nRows PostgreSQL binary DataRow messages
// (formatCode=1) built directly from columnar stripes without strconv or
// intermediate query.Cell boxing.
//
// It allocates 0 B/op warm when dst has sufficient capacity.
func BlitBinaryDataRowsInto(dst []byte, cols []BlitColumn, nRows int) ([]byte, error) {
	if nRows < 0 {
		return dst, errBlitShortColumn
	}
	width := len(cols)
	if width > maxResultColumns {
		return dst, newError(sqlstateProgramLimitExceeded,
			"a result has too many columns for the PostgreSQL protocol boundary")
	}
	if nRows == 0 {
		return dst, nil
	}

	allFixed := true
	anyNulls := false
	fixedPayload := 0
	for i := range cols {
		if err := cols[i].validate(nRows); err != nil {
			return dst, err
		}
		if cols[i].hasNulls() {
			anyNulls = true
		}
		if fw, ok := cols[i].fixedWidth(); ok {
			fixedPayload += fw
		} else {
			allFixed = false
		}
	}

	if allFixed && !anyNulls {
		bodyLen := 2 + fixedPayload
		if bodyLen > maxDataRowBytes-4 {
			return dst, rowTooLarge()
		}
		rowStride := 7 + fixedPayload
		msgLen := uint32(rowStride - 1)
		total := nRows * rowStride
		start := len(dst)
		dst = slices.Grow(dst, total)
		dst = dst[:start+total]
		out := dst[start : start+total]

		// Dedicated single-column fast path for packed LE stripes.
		if width == 1 && cols[0].Raw != nil && cols[0].Kind != BlitUUID {
			blitSingleLERows(out, cols[0].Raw, nRows, msgLen, cols[0].Kind != BlitInt32)
			return dst, nil
		}

		// Fixed-width zero-NULL multi-column hot path: write row headers first,
		// then blast each column stripe straight into its fixed offset.
		_ = out[total-1]
		w16 := uint16(width)
		for r := range nRows {
			off := r * rowStride
			out[off] = msgDataRow
			binary.BigEndian.PutUint32(out[off+1:off+5], msgLen)
			binary.BigEndian.PutUint16(out[off+5:off+7], w16)
		}
		colOff := 7
		for c := range cols {
			colOff = blitWriteFixedColumn(out, &cols[c], nRows, colOff, rowStride)
		}
		return dst, nil
	}

	// Precompute exact byte size and validate maxDataRowBytes.
	// Fixed columns use popcount for NULL bitmaps so they never need a per-row
	// loop; BlitText columns track max field length in a single pass and only
	// fall back to per-row overflow checks when the sum of maxima exceeds
	// maxDataRowBytes.
	total := nRows * 7
	maxRowBytes := 7
	maxTextSum := 0
	for c := range cols {
		col := &cols[c]
		if fw, ok := col.fixedWidth(); ok {
			maxRowBytes += fw
			if !col.hasNulls() {
				total += nRows * fw
			} else {
				nulls := countBlitNulls(col.Nulls, nRows)
				total += (nRows-nulls)*fw + nulls*4
			}
		} else {
			colMax := 0
			offs := col.TextOffsets
			hasNulls := col.hasNulls()
			for r := range nRows {
				if hasNulls && isNullAt(col.Nulls, r) {
					total += 4
					continue
				}
				n := int(offs[r+1] - offs[r])
				if n > colMax {
					colMax = n
				}
				total += 4 + n
			}
			if colMax > maxDataRowBytes-4 {
				return dst, rowTooLarge()
			}
			maxTextSum += 4 + colMax
		}
	}
	if maxRowBytes+maxTextSum-1 > maxDataRowBytes {
		for r := range nRows {
			rowBytes := 7
			for c := range cols {
				col := &cols[c]
				if isNullAt(col.Nulls, r) {
					rowBytes += 4
					continue
				}
				if fw, ok := col.fixedWidth(); ok {
					rowBytes += fw
				} else {
					n := int(col.TextOffsets[r+1] - col.TextOffsets[r])
					if n > maxDataRowBytes-rowBytes-4 {
						return dst, rowTooLarge()
					}
					rowBytes += 4 + n
				}
				if rowBytes-1 > maxDataRowBytes {
					return dst, rowTooLarge()
				}
			}
		}
	}

	start := len(dst)
	dst = slices.Grow(dst, total)
	dst = dst[:start+total]
	out := dst[start : start+total]

	off := 0
	for r := range nRows {
		rowStart := off
		out[off] = msgDataRow
		binary.BigEndian.PutUint16(out[off+5:off+7], uint16(width))
		pos := off + 7
		for c := range cols {
			col := &cols[c]
			if isNullAt(col.Nulls, r) {
				binary.BigEndian.PutUint32(out[pos:pos+4], 0xffffffff)
				pos += 4
				continue
			}
			switch col.Kind {
			case BlitInt32:
				if col.Raw != nil {
					blitPutU32Field(out, pos, binary.LittleEndian.Uint32(col.Raw[r*4:r*4+4]))
				} else {
					blitPutU32Field(out, pos, uint32(col.Int32[r]))
				}
				pos += 8
			case BlitInt64, BlitFloat64:
				if col.Raw != nil {
					blitPutInt64(out, pos, binary.LittleEndian.Uint64(col.Raw[r*8:r*8+8]))
				} else if col.Kind == BlitInt64 {
					blitPutInt64(out, pos, uint64(col.Int64[r]))
				} else {
					blitPutInt64(out, pos, math.Float64bits(col.Float64[r]))
				}
				pos += 12
			case BlitUUID:
				blitPutUUID(out, pos, col.UUIDData[r*16:r*16+16])
				pos += 20
			case BlitText:
				lo, hi := col.TextOffsets[r], col.TextOffsets[r+1]
				n := int(hi - lo)
				binary.BigEndian.PutUint32(out[pos:pos+4], uint32(n))
				pos += 4
				if n > 0 {
					copy(out[pos:pos+n], col.TextData[lo:hi])
					pos += n
				}
			}
		}
		binary.BigEndian.PutUint32(out[rowStart+1:rowStart+5], uint32(pos-rowStart-1))
		off = pos
	}
	return dst, nil
}

func countBlitNulls(nulls []byte, nRows int) int {
	if nRows <= 0 || len(nulls) == 0 {
		return 0
	}
	full := nRows >> 3
	n := 0
	for i := range full {
		n += bits.OnesCount8(nulls[i])
	}
	if rem := uint(nRows & 7); rem != 0 {
		n += bits.OnesCount8(nulls[full] & byte((1<<rem)-1))
	}
	return n
}

// blitSingleLERows writes nRows single-column int32 (15 B/row) or
// int64/float64 (19 B/row) PostgreSQL binary DataRow frames.
func blitSingleLERows(out, src []byte, nRows int, msgLen uint32, is64 bool) {
	if nRows <= 0 {
		return
	}
	hdr0 := (uint64(msgDataRow) << 56) | (uint64(msgLen) << 24) | (uint64(1) << 8)
	if is64 {
		const rowStride = 19
		_ = out[nRows*rowStride-1]
		_ = src[nRows*8-1]
		for r := range nRows {
			row := out[r*rowStride : r*rowStride+rowStride]
			binary.BigEndian.PutUint64(row[0:8], hdr0)
			row[8], row[9], row[10] = 0, 0, 8
			binary.BigEndian.PutUint64(row[11:19], binary.LittleEndian.Uint64(src[r*8:r*8+8]))
		}
		return
	}
	const rowStride = 15
	_ = out[nRows*rowStride-1]
	_ = src[nRows*4-1]
	for r := range nRows {
		row := out[r*rowStride : r*rowStride+rowStride]
		binary.BigEndian.PutUint64(row[0:8], hdr0)
		row[8], row[9], row[10] = 0, 0, 4
		binary.BigEndian.PutUint32(row[11:15], binary.LittleEndian.Uint32(src[r*4:r*4+4]))
	}
}

func blitSwapInt32Tail(dst, src []byte, start, count int) {
	for i := start; i < count; i++ {
		binary.BigEndian.PutUint32(dst[i*4:i*4+4], binary.LittleEndian.Uint32(src[i*4:i*4+4]))
	}
}

func blitSwapInt64Tail(dst, src []byte, start, count int) {
	for i := start; i < count; i++ {
		binary.BigEndian.PutUint64(dst[i*8:i*8+8], binary.LittleEndian.Uint64(src[i*8:i*8+8]))
	}
}

func blitFrameInt32Tail(dst, src []byte, start, count int) {
	for i := start; i < count; i++ {
		blitPutU32Field(dst, i*8, binary.LittleEndian.Uint32(src[i*4:i*4+4]))
	}
}

func blitFrameInt64Tail(dst, src []byte, start, count int) {
	for i := start; i < count; i++ {
		blitPutInt64(dst, i*12, binary.LittleEndian.Uint64(src[i*8:i*8+8]))
	}
}

func blitApply(dst, src []byte, count, srcWidth, dstWidth int, fn func(dst, src []byte, count int)) ([]byte, error) {
	if count < 0 || len(src) < count*srcWidth {
		return dst, errBlitShortColumn
	}
	n := count * dstWidth
	start := len(dst)
	dst = slices.Grow(dst, n)[:start+n]
	fn(dst[start:start+n], src[:count*srcWidth], count)
	return dst, nil
}

// BlitSwapInt32LEToBEInto byte-swaps count packed little-endian int32 values
// into dst in big-endian wire order using NEON/AVX2 SIMD when available.
func BlitSwapInt32LEToBEInto(dst, src []byte, count int) ([]byte, error) {
	return blitApply(dst, src, count, 4, 4, blitSwapInt32LEToBE)
}

// BlitSwapInt64LEToBEInto byte-swaps count packed little-endian int64/float64
// values into dst in big-endian wire order using NEON/AVX2 SIMD when available.
func BlitSwapInt64LEToBEInto(dst, src []byte, count int) ([]byte, error) {
	return blitApply(dst, src, count, 8, 8, blitSwapInt64LEToBE)
}

// BlitFrameInt32LEInto frames count packed little-endian int32 values into
// contiguous 8-byte PostgreSQL binary field tuples ([0,0,0,4, be32(v)]).
func BlitFrameInt32LEInto(dst, src []byte, count int) ([]byte, error) {
	return blitApply(dst, src, count, 4, 8, blitFrameInt32LEToFields)
}

// BlitFrameInt64LEInto frames count packed little-endian int64/float64 values
// into contiguous 12-byte PostgreSQL binary field tuples ([0,0,0,8, be64(v)]).
func BlitFrameInt64LEInto(dst, src []byte, count int) ([]byte, error) {
	return blitApply(dst, src, count, 8, 12, blitFrameInt64LEToFields)
}
