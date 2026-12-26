package pgwire

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/pginput"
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
	case BlitInt32:
		if c.Raw != nil {
			if len(c.Raw) < nRows*4 {
				return errBlitShortColumn
			}
			return nil
		}
		if len(c.Int32) < nRows {
			return errBlitShortColumn
		}
	case BlitInt64:
		if c.Raw != nil {
			if len(c.Raw) < nRows*8 {
				return errBlitShortColumn
			}
			return nil
		}
		if len(c.Int64) < nRows {
			return errBlitShortColumn
		}
	case BlitFloat64:
		if c.Raw != nil {
			if len(c.Raw) < nRows*8 {
				return errBlitShortColumn
			}
			return nil
		}
		if len(c.Float64) < nRows {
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

		// Dedicated single-column SIMD framed fast path for packed LE stripes.
		if width == 1 && cols[0].Raw != nil {
			switch cols[0].Kind {
			case BlitInt32:
				blitSingleInt32LERows(out, cols[0].Raw, nRows, msgLen)
				return dst, nil
			case BlitInt64, BlitFloat64:
				blitSingleInt64LERows(out, cols[0].Raw, nRows, msgLen)
				return dst, nil
			}
		}

		// Fixed-width zero-NULL multi-column hot path: hoist all per-column
		// kind/raw branches out of the row loop by writing row headers first
		// and then blasting each column stripe straight into its fixed offset.
		for r := range nRows {
			off := r * rowStride
			out[off] = msgDataRow
			binary.BigEndian.PutUint32(out[off+1:off+5], msgLen)
			binary.BigEndian.PutUint16(out[off+5:off+7], uint16(width))
		}
		colOff := 7
		for c := range cols {
			col := &cols[c]
			switch col.Kind {
			case BlitInt32:
				if col.Raw != nil {
					src := col.Raw
					for r := range nRows {
						pos := r*rowStride + colOff
						d := out[pos : pos+8]
						s := src[r*4 : r*4+4]
						d[0], d[1], d[2], d[3] = 0, 0, 0, 4
						d[4], d[5], d[6], d[7] = s[3], s[2], s[1], s[0]
					}
				} else {
					vals := col.Int32
					for r := range nRows {
						pos := r*rowStride + colOff
						d := out[pos : pos+8]
						d[0], d[1], d[2], d[3] = 0, 0, 0, 4
						binary.BigEndian.PutUint32(d[4:8], uint32(vals[r]))
					}
				}
				colOff += 8
			case BlitInt64:
				if col.Raw != nil {
					src := col.Raw
					for r := range nRows {
						pos := r*rowStride + colOff
						d := out[pos : pos+12]
						d[0], d[1], d[2], d[3] = 0, 0, 0, 8
						binary.BigEndian.PutUint64(d[4:12], binary.LittleEndian.Uint64(src[r*8:r*8+8]))
					}
				} else {
					vals := col.Int64
					for r := range nRows {
						pos := r*rowStride + colOff
						d := out[pos : pos+12]
						d[0], d[1], d[2], d[3] = 0, 0, 0, 8
						binary.BigEndian.PutUint64(d[4:12], uint64(vals[r]))
					}
				}
				colOff += 12
			case BlitFloat64:
				if col.Raw != nil {
					src := col.Raw
					for r := range nRows {
						pos := r*rowStride + colOff
						d := out[pos : pos+12]
						d[0], d[1], d[2], d[3] = 0, 0, 0, 8
						binary.BigEndian.PutUint64(d[4:12], binary.LittleEndian.Uint64(src[r*8:r*8+8]))
					}
				} else {
					vals := col.Float64
					for r := range nRows {
						pos := r*rowStride + colOff
						d := out[pos : pos+12]
						d[0], d[1], d[2], d[3] = 0, 0, 0, 8
						binary.BigEndian.PutUint64(d[4:12], math.Float64bits(vals[r]))
					}
				}
				colOff += 12
			case BlitUUID:
				src := col.UUIDData
				for r := range nRows {
					pos := r*rowStride + colOff
					d := out[pos : pos+20]
					d[0], d[1], d[2], d[3] = 0, 0, 0, 16
					copy(d[4:20], src[r*16:r*16+16])
				}
				colOff += 20
			}
		}
		return dst, nil
	}

	// Precompute exact byte size and validate maxDataRowBytes in one pass.
	total := 0
	for r := range nRows {
		rowBytes := 7
		for c := range cols {
			col := &cols[c]
			if isNullAt(col.Nulls, r) {
				rowBytes += 4
				continue
			}
			switch col.Kind {
			case BlitInt32:
				rowBytes += 8
			case BlitInt64, BlitFloat64:
				rowBytes += 12
			case BlitUUID:
				rowBytes += 20
			case BlitText:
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
		total += rowBytes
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
				out[pos], out[pos+1], out[pos+2], out[pos+3] = 0xff, 0xff, 0xff, 0xff
				pos += 4
				continue
			}
			switch col.Kind {
			case BlitInt32:
				out[pos], out[pos+1], out[pos+2], out[pos+3] = 0, 0, 0, 4
				if col.Raw != nil {
					src := col.Raw[r*4:]
					out[pos+4], out[pos+5], out[pos+6], out[pos+7] = src[3], src[2], src[1], src[0]
				} else {
					binary.BigEndian.PutUint32(out[pos+4:pos+8], uint32(col.Int32[r]))
				}
				pos += 8
			case BlitInt64:
				out[pos], out[pos+1], out[pos+2], out[pos+3] = 0, 0, 0, 8
				if col.Raw != nil {
					src := col.Raw[r*8:]
					out[pos+4], out[pos+5], out[pos+6], out[pos+7] = src[7], src[6], src[5], src[4]
					out[pos+8], out[pos+9], out[pos+10], out[pos+11] = src[3], src[2], src[1], src[0]
				} else {
					binary.BigEndian.PutUint64(out[pos+4:pos+12], uint64(col.Int64[r]))
				}
				pos += 12
			case BlitFloat64:
				out[pos], out[pos+1], out[pos+2], out[pos+3] = 0, 0, 0, 8
				if col.Raw != nil {
					src := col.Raw[r*8:]
					out[pos+4], out[pos+5], out[pos+6], out[pos+7] = src[7], src[6], src[5], src[4]
					out[pos+8], out[pos+9], out[pos+10], out[pos+11] = src[3], src[2], src[1], src[0]
				} else {
					binary.BigEndian.PutUint64(out[pos+4:pos+12], math.Float64bits(col.Float64[r]))
				}
				pos += 12
			case BlitUUID:
				out[pos], out[pos+1], out[pos+2], out[pos+3] = 0, 0, 0, 16
				copy(out[pos+4:pos+20], col.UUIDData[r*16:r*16+16])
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

// blitSingleInt32LERows writes nRows single-column int32 DataRow frames
// (15 bytes/row: 'D', be32(14), be16(1), be32(4), be32(val)).
func blitSingleInt32LERows(out, src []byte, nRows int, msgLen uint32) {
	const rowStride = 15
	for r := range nRows {
		row := out[r*rowStride : r*rowStride+rowStride]
		row[0] = msgDataRow
		binary.BigEndian.PutUint32(row[1:5], msgLen)
		row[5], row[6] = 0, 1
		row[7], row[8], row[9], row[10] = 0, 0, 0, 4
		s := src[r*4:]
		row[11], row[12], row[13], row[14] = s[3], s[2], s[1], s[0]
	}
}

// blitSingleInt64LERows writes nRows single-column int64/float64 DataRow frames
// (19 bytes/row: 'D', be32(18), be16(1), be32(8), be64(val)).
func blitSingleInt64LERows(out, src []byte, nRows int, msgLen uint32) {
	const rowStride = 19
	for r := range nRows {
		row := out[r*rowStride : r*rowStride+rowStride]
		row[0] = msgDataRow
		binary.BigEndian.PutUint32(row[1:5], msgLen)
		row[5], row[6] = 0, 1
		row[7], row[8], row[9], row[10] = 0, 0, 0, 8
		s := src[r*8:]
		row[11], row[12], row[13], row[14] = s[7], s[6], s[5], s[4]
		row[15], row[16], row[17], row[18] = s[3], s[2], s[1], s[0]
	}
}

// BlitSwapInt32LEToBEInto byte-swaps count packed little-endian int32 values
// into dst in big-endian wire order using NEON/AVX2 SIMD when available.
func BlitSwapInt32LEToBEInto(dst, src []byte, count int) ([]byte, error) {
	if count < 0 || len(src) < count*4 {
		return dst, errBlitShortColumn
	}
	n := count * 4
	start := len(dst)
	dst = slices.Grow(dst, n)
	dst = dst[:start+n]
	blitSwapInt32LEToBE(dst[start:start+n], src[:n], count)
	return dst, nil
}

// BlitSwapInt64LEToBEInto byte-swaps count packed little-endian int64/float64
// values into dst in big-endian wire order using NEON/AVX2 SIMD when available.
func BlitSwapInt64LEToBEInto(dst, src []byte, count int) ([]byte, error) {
	if count < 0 || len(src) < count*8 {
		return dst, errBlitShortColumn
	}
	n := count * 8
	start := len(dst)
	dst = slices.Grow(dst, n)
	dst = dst[:start+n]
	blitSwapInt64LEToBE(dst[start:start+n], src[:n], count)
	return dst, nil
}

// BlitFrameInt32LEInto frames count packed little-endian int32 values into
// contiguous 8-byte PostgreSQL binary field tuples ([0,0,0,4, be32(v)]).
func BlitFrameInt32LEInto(dst, src []byte, count int) ([]byte, error) {
	if count < 0 || len(src) < count*4 {
		return dst, errBlitShortColumn
	}
	n := count * 8
	start := len(dst)
	dst = slices.Grow(dst, n)
	dst = dst[:start+n]
	blitFrameInt32LEToFields(dst[start:start+n], src[:count*4], count)
	return dst, nil
}

// BlitFrameInt64LEInto frames count packed little-endian int64/float64 values
// into contiguous 12-byte PostgreSQL binary field tuples ([0,0,0,8, be64(v)]).
func BlitFrameInt64LEInto(dst, src []byte, count int) ([]byte, error) {
	if count < 0 || len(src) < count*8 {
		return dst, errBlitShortColumn
	}
	n := count * 12
	start := len(dst)
	dst = slices.Grow(dst, n)
	dst = dst[:start+n]
	blitFrameInt64LEToFields(dst[start:start+n], src[:count*8], count)
	return dst, nil
}

// appendTextDataRowsRef encodes cols as PostgreSQL text DataRow messages
// (formatCode=0) using strconv/hex for direct benchmark comparison against
// BlitBinaryDataRowsInto.
func appendTextDataRowsRef(dst []byte, cols []BlitColumn, nRows int) ([]byte, error) {
	width := len(cols)
	var uuidHex [36]byte
	uuidHex[8], uuidHex[13], uuidHex[18], uuidHex[23] = '-', '-', '-', '-'
	for r := range nRows {
		start := len(dst)
		dst = append(dst, msgDataRow, 0, 0, 0, 0, byte(width>>8), byte(width))
		for c := range cols {
			col := &cols[c]
			if isNullAt(col.Nulls, r) {
				dst = append(dst, 0xff, 0xff, 0xff, 0xff)
				continue
			}
			at := len(dst)
			dst = append(dst, 0, 0, 0, 0)
			switch col.Kind {
			case BlitInt32:
				var v int32
				if col.Raw != nil {
					v = int32(binary.LittleEndian.Uint32(col.Raw[r*4:]))
				} else {
					v = col.Int32[r]
				}
				dst = strconv.AppendInt(dst, int64(v), 10)
			case BlitInt64:
				var v int64
				if col.Raw != nil {
					v = int64(binary.LittleEndian.Uint64(col.Raw[r*8:]))
				} else {
					v = col.Int64[r]
				}
				dst = strconv.AppendInt(dst, v, 10)
			case BlitFloat64:
				var v float64
				if col.Raw != nil {
					v = math.Float64frombits(binary.LittleEndian.Uint64(col.Raw[r*8:]))
				} else {
					v = col.Float64[r]
				}
				dst = pginput.AppendFloat8(dst, v)
			case BlitUUID:
				u := col.UUIDData[r*16 : r*16+16]
				hex.Encode(uuidHex[0:8], u[0:4])
				hex.Encode(uuidHex[9:13], u[4:6])
				hex.Encode(uuidHex[14:18], u[6:8])
				hex.Encode(uuidHex[19:23], u[8:10])
				hex.Encode(uuidHex[24:36], u[10:16])
				dst = append(dst, uuidHex[:]...)
			case BlitText:
				lo, hi := col.TextOffsets[r], col.TextOffsets[r+1]
				dst = append(dst, col.TextData[lo:hi]...)
			}
			binary.BigEndian.PutUint32(dst[at:at+4], uint32(len(dst)-at-4))
		}
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
	}
	return dst, nil
}
