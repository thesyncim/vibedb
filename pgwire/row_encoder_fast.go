package pgwire

import (
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/fastconv"
	"github.com/thesyncim/vibedb/query"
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
	count := to - from
	wHi, wLo := byte(width>>8), byte(width)

	if op0 == opInt8Binary {
		rowBytes := 7 + width*12
		if rowBytes > limit && len(dst) != 0 {
			return dst, from, true
		}
		avail := limit - len(dst)
		if avail < rowBytes {
			return dst, from, false
		}
		fit := count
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
		var i int
		for i = 0; i < fit; i++ {
			row := from + i
			start := pos
			buf[pos] = msgDataRow
			binary.BigEndian.PutUint32(buf[pos+1:pos+5], msgLen)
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
				buf[pos] = 0
				buf[pos+1] = 0
				buf[pos+2] = 0
				buf[pos+3] = 8
				binary.BigEndian.PutUint64(buf[pos+4:pos+12], uint64(v))
				pos += 12
			}
			if !ok {
				if i == 0 {
					return dst, from, false
				}
				return buf[:start], from + i, true
			}
		}
		e.largest = max(e.largest, rowBytes)
		return buf[:pos], from + i, true
	}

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
			pos = writeInt64TextAt(buf, pos, v)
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
		buf[pos] = msgDataRow
		binary.BigEndian.PutUint32(buf[pos+1:pos+5], msgLen)
		buf[pos+5] = wHi
		buf[pos+6] = wLo
		pos += 7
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
				binary.BigEndian.PutUint32(buf[pos:pos+4], 8)
				binary.BigEndian.PutUint64(buf[pos+4:pos+12], uint64(v))
				pos += 12
			case opInt4Binary:
				v, valid := query.CellInt64(cell)
				if !valid || v != int64(int32(v)) {
					ok = false
					break
				}
				binary.BigEndian.PutUint32(buf[pos:pos+4], 4)
				binary.BigEndian.PutUint32(buf[pos+4:pos+8], uint32(int32(v)))
				pos += 8
			case opInt2Binary:
				v, valid := query.CellInt64(cell)
				if !valid || v != int64(int16(v)) {
					ok = false
					break
				}
				binary.BigEndian.PutUint32(buf[pos:pos+4], 2)
				binary.BigEndian.PutUint16(buf[pos+4:pos+6], uint16(int16(v)))
				pos += 6
			case opFloat8Binary:
				v, valid := query.CellFloat64(cell)
				if !valid {
					ok = false
					break
				}
				binary.BigEndian.PutUint32(buf[pos:pos+4], 8)
				binary.BigEndian.PutUint64(buf[pos+4:pos+12], math.Float64bits(v))
				pos += 12
			case opBoolBinary:
				v, valid := query.CellBool(cell)
				if !valid {
					ok = false
					break
				}
				binary.BigEndian.PutUint32(buf[pos:pos+4], 1)
				if v {
					buf[pos+4] = 1
				} else {
					buf[pos+4] = 0
				}
				pos += 5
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
	}
	e.largest = max(e.largest, rowBytes)
	return buf[:pos], from + i, true
}

func writeInt64TextAt(buf []byte, pos int, v int64) int {
	out := buf[pos:]
	if uint64(v) < 10000 {
		if v < 10 {
			out[0], out[1], out[2], out[3], out[4] = 0, 0, 0, 1, byte('0'+v)
			return pos + 5
		}
		if v < 100 {
			r := v * 2
			out[0], out[1], out[2], out[3] = 0, 0, 0, 2
			out[4], out[5] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
			return pos + 6
		}
		q := v / 100
		r := (v - q*100) * 2
		if q < 10 {
			out[0], out[1], out[2], out[3] = 0, 0, 0, 3
			out[4], out[5], out[6] = byte('0'+q), fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
			return pos + 7
		}
		p := q * 2
		out[0], out[1], out[2], out[3] = 0, 0, 0, 4
		out[4], out[5], out[6], out[7] = fastconv.DigitPairs[p], fastconv.DigitPairs[p+1], fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
		return pos + 8
	}
	return writeInt64TextSlowAt(buf, pos, v)
}

func writeInt64TextSlowAt(buf []byte, pos int, v int64) int {
	u, sign := uint64(v), 0
	if v < 0 {
		u, sign = -u, 1
	}
	// 1233/4096 approximates log10(2); the table settles the last digit.
	n := bits.Len64(u|1) * 1233 >> 12
	if u >= pow10[n] {
		n++
	}
	n = max(n, 1) + sign
	out := buf[pos : pos+4+n]
	out[0], out[1], out[2], out[3] = 0, 0, 0, byte(n)
	digits := out[4:]
	if sign != 0 {
		digits[0] = '-'
	}
	i := len(digits)
	for u >= 100 {
		q := u / 100
		r := (u - q*100) * 2
		u = q
		i -= 2
		digits[i], digits[i+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
	}
	if u >= 10 {
		digits[i-2], digits[i-1] = fastconv.DigitPairs[u*2], fastconv.DigitPairs[u*2+1]
	} else {
		digits[i-1] = byte('0' + u)
	}
	return pos + 4 + n
}

// appendBlitBatch encodes nRows of already-columnar binary stripes directly
// into PostgreSQL binary DataRow messages via BlitBinaryDataRowsInto (zero
// intermediate cell boxing or staging copies).
func (e *rowEncoder) appendBlitBatch(dst []byte, cols []BlitColumn, nRows int) ([]byte, error) {
	return BlitBinaryDataRowsInto(dst, cols, nRows)
}

var uuidHexLUT = func() (lut [256]byte) {
	for i := range lut {
		lut[i] = 0xff
	}
	for c := byte('0'); c <= '9'; c++ {
		lut[c] = c - '0'
	}
	for c := byte('a'); c <= 'f'; c++ {
		lut[c] = c - 'a' + 10
	}
	for c := byte('A'); c <= 'F'; c++ {
		lut[c] = c - 'A' + 10
	}
	return lut
}()

// parseCanonicalUUIDBytes decodes a standard 36-byte hyphenated RFC 4122 UUID
// directly into dst (16 bytes) using uuidHexLUT without intermediate copying or
// hex.Decode overhead. Falls back to parseUUIDBytes for non-canonical spellings.
func parseCanonicalUUIDBytes(text []byte, dst []byte) bool {
	if len(text) == 36 && text[8] == '-' && text[13] == '-' && text[18] == '-' && text[23] == '-' {
		_ = dst[15]
		var invalid byte
		hi, lo := uuidHexLUT[text[0]], uuidHexLUT[text[1]]
		dst[0] = (hi << 4) | lo
		invalid |= hi | lo
		hi, lo = uuidHexLUT[text[2]], uuidHexLUT[text[3]]
		dst[1] = (hi << 4) | lo
		invalid |= hi | lo
		hi, lo = uuidHexLUT[text[4]], uuidHexLUT[text[5]]
		dst[2] = (hi << 4) | lo
		invalid |= hi | lo
		hi, lo = uuidHexLUT[text[6]], uuidHexLUT[text[7]]
		dst[3] = (hi << 4) | lo
		invalid |= hi | lo
		hi, lo = uuidHexLUT[text[9]], uuidHexLUT[text[10]]
		dst[4] = (hi << 4) | lo
		invalid |= hi | lo
		hi, lo = uuidHexLUT[text[11]], uuidHexLUT[text[12]]
		dst[5] = (hi << 4) | lo
		invalid |= hi | lo
		hi, lo = uuidHexLUT[text[14]], uuidHexLUT[text[15]]
		dst[6] = (hi << 4) | lo
		invalid |= hi | lo
		hi, lo = uuidHexLUT[text[16]], uuidHexLUT[text[17]]
		dst[7] = (hi << 4) | lo
		invalid |= hi | lo
		hi, lo = uuidHexLUT[text[19]], uuidHexLUT[text[20]]
		dst[8] = (hi << 4) | lo
		invalid |= hi | lo
		hi, lo = uuidHexLUT[text[21]], uuidHexLUT[text[22]]
		dst[9] = (hi << 4) | lo
		invalid |= hi | lo
		hi, lo = uuidHexLUT[text[24]], uuidHexLUT[text[25]]
		dst[10] = (hi << 4) | lo
		invalid |= hi | lo
		hi, lo = uuidHexLUT[text[26]], uuidHexLUT[text[27]]
		dst[11] = (hi << 4) | lo
		invalid |= hi | lo
		hi, lo = uuidHexLUT[text[28]], uuidHexLUT[text[29]]
		dst[12] = (hi << 4) | lo
		invalid |= hi | lo
		hi, lo = uuidHexLUT[text[30]], uuidHexLUT[text[31]]
		dst[13] = (hi << 4) | lo
		invalid |= hi | lo
		hi, lo = uuidHexLUT[text[32]], uuidHexLUT[text[33]]
		dst[14] = (hi << 4) | lo
		invalid |= hi | lo
		hi, lo = uuidHexLUT[text[34]], uuidHexLUT[text[35]]
		dst[15] = (hi << 4) | lo
		invalid |= hi | lo
		return invalid < 16
	}
	var value [16]byte
	if !parseUUIDBytes(text, &value) {
		return false
	}
	copy(dst, value[:])
	return true
}

var pow10 = [20]uint64{
	1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19,
}

// appendIntField appends v's length word and decimal digits, writing the
// digits where they stay. dst has room for them.
func appendIntField(dst []byte, v int64) []byte {
	at := len(dst)
	end := writeInt64TextAt(dst[:cap(dst)], at, v)
	return dst[:end]
}
