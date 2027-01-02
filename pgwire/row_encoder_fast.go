package pgwire

import (
	"encoding/binary"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibekit/pgv3enc"
)

// tryAppendAllInt8Rows emits a contiguous run of all-opInt8 or all-opInt8Binary
// rows directly into dst with a single upfront capacity check and zero per-row
// appendRow call overhead. On any NULL, non-int64 cell, or limit boundary it
// stops cleanly at the last completed row so the caller's general loop handles
// the remainder identically.
func (e *rowEncoder) tryAppendAllInt8Rows(dst []byte, from, to, limit int) ([]byte, int, bool) {
	cols := e.cols
	width := len(cols)
	op0 := cols[0].op
	if op0 != opInt8 && op0 != opInt8Binary {
		return dst, from, false
	}
	for i := 1; i < width; i++ {
		if cols[i].op != op0 {
			return dst, from, false
		}
	}
	if op0 == opInt8Binary {
		return e.tryAppendAllInt8BinaryRows(dst, from, to, limit)
	}
	count := to - from
	wHi, wLo := byte(width>>8), byte(width)

	// Text format (opInt8): max 24 bytes per column ([4B len]["-9223372036854775808"]).
	maxRowBytes := 7 + width*24
	if maxRowBytes > limit {
		return dst, from, false
	}
	needCap := min(len(dst)+count*maxRowBytes, limit)
	if cap(dst) < needCap {
		dst = growRowBuf(dst, needCap, limit)
	}
	buf := dst[:cap(dst)]
	pos := len(dst)
	rowLimit := min(limit, cap(buf))
	var largest int
	var i int
	for i = 0; i < count; i++ {
		if pos+maxRowBytes > rowLimit && pos != 0 {
			break
		}
		row := from + i
		start := pos
		buf[pos] = msgDataRow
		buf[pos+5] = wHi
		buf[pos+6] = wLo
		pos += 7
		ok := true
		for ci := range width {
			cell := &cols[ci].cells[row]
			if query.CellKind(cell) == query.TypeNull {
				ok = false
				break
			}
			v, valid := query.CellInt64(cell)
			if !valid {
				ok = false
				break
			}
			pos = pgv3enc.WriteInt64TextAt(buf, pos, v)
		}
		if !ok {
			e.largest = max(e.largest, largest)
			if i == 0 {
				return dst, from, false
			}
			return buf[:start], from + i, true
		}
		rowLen := pos - start
		binary.BigEndian.PutUint32(buf[start+1:start+5], uint32(rowLen-1))
		if rowLen > largest {
			largest = rowLen
		}
	}
	e.largest = max(e.largest, largest)
	return buf[:pos], from + i, true
}

// tryAppendAllInt8BinaryRows emits a contiguous run of all-opInt8Binary rows
// without the per-column op switch of tryAppendFixedWidthBinaryRows.
func (e *rowEncoder) tryAppendAllInt8BinaryRows(dst []byte, from, to, limit int) ([]byte, int, bool) {
	cols := e.cols
	width := len(cols)
	rowBytes := 7 + width*12
	if rowBytes > limit && len(dst) != 0 {
		return dst, from, true
	}
	avail := limit - len(dst)
	if avail < rowBytes {
		return dst, from, false
	}
	fit := min(to-from, avail/rowBytes)
	need := len(dst) + fit*rowBytes
	if cap(dst) < need {
		dst = growRowBuf(dst, need, limit)
	}
	buf := dst[:need]
	pos := len(dst)
	msgLen := uint32(rowBytes - 1)
	wHi, wLo := byte(width>>8), byte(width)
	var i int
	for i = 0; i < fit; i++ {
		row := from + i
		rowBuf := buf[pos : pos+rowBytes : pos+rowBytes]
		rowBuf[0] = msgDataRow
		binary.BigEndian.PutUint32(rowBuf[1:5], msgLen)
		rowBuf[5] = wHi
		rowBuf[6] = wLo
		off := 7
		ok := true
		for ci := range width {
			cell := &cols[ci].cells[row]
			if query.CellKind(cell) == query.TypeNull {
				ok = false
				break
			}
			v, valid := query.CellInt64(cell)
			if !valid {
				ok = false
				break
			}
			binary.BigEndian.PutUint32(rowBuf[off:off+4], 8)
			binary.BigEndian.PutUint64(rowBuf[off+4:off+12], uint64(v))
			off += 12
		}
		if !ok {
			if i == 0 {
				return dst, from, false
			}
			e.largest = max(e.largest, rowBytes)
			return buf[:pos], from + i, true
		}
		pos += rowBytes
	}
	e.largest = max(e.largest, rowBytes)
	return buf[:pos], from + i, true
}

// tryAppendFixedWidthBinaryRows emits a contiguous run of rows where every
// column is fixed-width binary (int8/int4/int2/float8/bool) with a single
// upfront capacity reservation and tight cursor loop. On any NULL, non-matching
// cell, or range violation it stops cleanly at the last completed row.
func (e *rowEncoder) tryAppendFixedWidthBinaryRows(dst []byte, from, to, limit int) ([]byte, int, bool) {
	cols := e.cols
	width := len(cols)
	rowBytes := 7
	for i := range width {
		switch cols[i].op {
		case opInt8Binary, opFloat8Binary:
			rowBytes += 12
		case opInt4Binary:
			rowBytes += 8
		case opInt2Binary:
			rowBytes += 6
		case opBoolBinary:
			rowBytes += 5
		default:
			return dst, from, false
		}
	}
	if rowBytes > limit && len(dst) != 0 {
		return dst, from, true
	}
	avail := limit - len(dst)
	if avail < rowBytes {
		return dst, from, false
	}
	fit := to - from
	if fit > avail/rowBytes {
		fit = avail / rowBytes
	}
	need := len(dst) + fit*rowBytes
	if cap(dst) < need {
		dst = growRowBuf(dst, need, limit)
	}
	buf := dst[:need]
	pos := len(dst)
	msgLen := uint32(rowBytes - 1)
	wHi, wLo := byte(width>>8), byte(width)
	var i int
	for i = 0; i < fit; i++ {
		row := from + i
		start := pos
		rowBuf := buf[pos : pos+rowBytes : pos+rowBytes]
		rowBuf[0] = msgDataRow
		binary.BigEndian.PutUint32(rowBuf[1:5], msgLen)
		rowBuf[5] = wHi
		rowBuf[6] = wLo
		off := 7
		ok := true
		for ci := range width {
			col := &cols[ci]
			cell := &col.cells[row]
			if query.CellKind(cell) == query.TypeNull {
				ok = false
				break
			}
			switch col.op {
			case opInt8Binary:
				v, valid := query.CellInt64(cell)
				if !valid {
					ok = false
					break
				}
				binary.BigEndian.PutUint32(rowBuf[off:off+4], 8)
				binary.BigEndian.PutUint64(rowBuf[off+4:off+12], uint64(v))
				off += 12
			case opInt4Binary:
				v, valid := query.CellInt64(cell)
				if !valid || v != int64(int32(v)) {
					ok = false
					break
				}
				binary.BigEndian.PutUint32(rowBuf[off:off+4], 4)
				binary.BigEndian.PutUint32(rowBuf[off+4:off+8], uint32(int32(v)))
				off += 8
			case opInt2Binary:
				v, valid := query.CellInt64(cell)
				if !valid || v != int64(int16(v)) {
					ok = false
					break
				}
				binary.BigEndian.PutUint32(rowBuf[off:off+4], 2)
				binary.BigEndian.PutUint16(rowBuf[off+4:off+6], uint16(int16(v)))
				off += 6
			case opFloat8Binary:
				v, valid := query.CellFloat64(cell)
				if !valid {
					ok = false
					break
				}
				binary.BigEndian.PutUint32(rowBuf[off:off+4], 8)
				binary.BigEndian.PutUint64(rowBuf[off+4:off+12], math.Float64bits(v))
				off += 12
			case opBoolBinary:
				v, valid := query.CellBool(cell)
				if !valid {
					ok = false
					break
				}
				binary.BigEndian.PutUint32(rowBuf[off:off+4], 1)
				if v {
					rowBuf[off+4] = 1
				} else {
					rowBuf[off+4] = 0
				}
				off += 5
			}
			if !ok {
				break
			}
		}
		if !ok {
			if i == 0 {
				return dst, from, false
			}
			e.largest = max(e.largest, rowBytes)
			return buf[:start], from + i, true
		}
		pos += rowBytes
	}
	e.largest = max(e.largest, rowBytes)
	return buf[:pos], from + i, true
}

// parseCanonicalUUIDBytes decodes an RFC 4122 UUID directly into dst (16 bytes).
func parseCanonicalUUIDBytes(text []byte, dst *[16]byte) bool {
	return pgv3enc.ParseCanonicalUUIDBytes(text, dst)
}

// appendUUIDBinaryField appends the 4-byte length prefix (16) and decoded
// RFC 4122 UUID bytes directly into dst without a temporary buffer copy.
func appendUUIDBinaryField(dst, text []byte) ([]byte, error) {
	at := len(dst)
	dst = slices.Grow(dst, 20)[:at+20]
	dst[at], dst[at+1], dst[at+2], dst[at+3] = 0, 0, 0, 16
	if !parseCanonicalUUIDBytes(text, (*[16]byte)(dst[at+4:at+20])) {
		return dst[:at], cellNotBinary()
	}
	return dst, nil
}

// appendIntField appends v's length word and decimal digits, writing the
// digits where they stay.
func appendIntField(dst []byte, v int64) []byte {
	return pgv3enc.AppendIntField(dst, v)
}
