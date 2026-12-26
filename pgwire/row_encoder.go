package pgwire

import (
	"encoding/binary"
	"encoding/hex"
	"github.com/thesyncim/vibedb/internal/fastconv"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/pgv3enc"
	"github.com/thesyncim/vibedb/query"
)

// DataRow encoding. A result is read as runs of consecutive rows, each column
// a slice of cells the executor owns. Every value is copied once, from there
// into the connection's send buffer.

// A wireOp says how a column's cells become bytes. It is the column's type and
// format resolved once per execution, so a cell costs one branch.
type wireOp uint8

const (
	opUnknown wireOp = iota
	opString         // a string cell's text, the same bytes in both formats
	opJSON
	opJSONBBinary
	opInt2
	opInt2Binary
	opInt4
	opInt4Binary
	opInt8
	opInt8Binary
	opFloat8
	opFloat8Binary
	opBool
	opBoolBinary
	opNumeric
	opNumericBinary
	opBytea
	opByteaBinary
	opTimestamp
	opTimestampTZ
	// The rest parse a string cell, which can fail.
	opTimestampBinary
	opTimestampTZBinary
	opDateBinary
	opTimeBinary
	opTimeTZBinary
	opIntervalBinary
	opUUIDBinary
	opArray // of either format
)

func wireOpFor(oid int32, format int16) wireOp {
	text, bin := opUnknown, opUnknown
	switch oid {
	case oidText, oidVarchar, oidName, oidBPChar:
		text, bin = opString, opString
	case oidJSON:
		text, bin = opJSON, opJSON // json_send emits the text
	case oidJSONB:
		text, bin = opJSON, opJSONBBinary
	case oidInt2:
		text, bin = opInt2, opInt2Binary
	case oidInt4:
		text, bin = opInt4, opInt4Binary
	case oidInt8:
		text, bin = opInt8, opInt8Binary
	case oidFloat8:
		text, bin = opFloat8, opFloat8Binary
	case oidBool:
		text, bin = opBool, opBoolBinary
	case oidNumeric:
		text, bin = opNumeric, opNumericBinary
	case oidBytea:
		text, bin = opBytea, opByteaBinary
	case oidTimestamp:
		text, bin = opTimestamp, opTimestampBinary
	case oidTimestamptz:
		text, bin = opTimestampTZ, opTimestampTZBinary
	case oidDate:
		text, bin = opString, opDateBinary
	case oidTime:
		text, bin = opString, opTimeBinary
	case oidTimetz:
		text, bin = opString, opTimeTZBinary
	case oidInterval:
		text, bin = opString, opIntervalBinary
	case oidUUID:
		text, bin = opString, opUUIDBinary
	}
	if format == formatBinary {
		return bin
	}
	return text
}

func rowTooLarge() error {
	return newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
}

func rowWidthMismatch() error {
	return newError(sqlstateInternalError,
		"the executor returned a row whose width does not match its result schema")
}

func cellTypeMismatch() error {
	return newError(sqlstateInternalError, "a result value does not have its column's declared type")
}

func cellNotBinary() error {
	return newError(sqlstateInvalidTextRepresentation, "invalid value for binary wire format")
}

// A rowEncoder encodes one result's rows. Its columns' operations and the
// current run of rows are reused by the next result.
type rowEncoder struct {
	cols    []encodedColumn
	ahead   []encodedColumn
	largest int  // the largest DataRow of this execution so far
	last    bool // no run follows the loaded one

	cw      *ColwireDataRowWriter
	schema  []column
	formats []int16
	cwDec   *colwire.Decoder
	cwFrom  int
}

type encodedColumn struct {
	op    wireOp
	cells []query.Cell
	array *arrayEncoder // for opArray
}

// wireOps holds wireOpFor's answers for the types with an oid below its size,
// which is all but arrays and extensions.
var wireOps = func() (ops [2][oidJSONB + 1]wireOp) {
	for oid := range ops[formatText] {
		ops[formatText][oid] = wireOpFor(int32(oid), formatText)
		ops[formatBinary][oid] = wireOpFor(int32(oid), formatBinary)
	}
	return ops
}()

func (e *rowEncoder) reset(cols []column, formats []int16) {
	e.schema = cols
	e.formats = formats
	e.cwDec = nil
	e.cwFrom = 0
	e.cols = slices.Grow(e.cols[:0], len(cols))[:len(cols)]
	for i := range cols {
		oid, format := cols[i].typ.oid, formatFor(formats, i)&1
		op := opUnknown
		if uint32(oid) < uint32(len(wireOps[0])) {
			op = wireOps[format][oid]
		}
		if op == opUnknown {
			if array := newArrayEncoder(oid, format); array != nil {
				op, e.cols[i].array = opArray, array
			}
		}
		e.cols[i].op = op
	}
	e.largest, e.last = 0, false
}

func (e *rowEncoder) beginColwire(dec *colwire.Decoder, skip int) error {
	if e.cw == nil {
		e.cw = new(ColwireDataRowWriter)
	}
	if err := e.cw.beginBatch(dec, e.schema, e.formats); err != nil {
		return err
	}
	if skip > 0 {
		var scratch [256]byte
		if err := e.cw.skipTo(skip, scratch[:0]); err != nil {
			return err
		}
	}
	e.cwDec = dec
	return nil
}

// release drops the borrowed run, so an idle session retains no result.
func (e *rowEncoder) release() {
	for i := range e.cols {
		e.cols[i].cells = nil
	}
	e.schema = nil
	e.formats = nil
	e.cwDec = nil
	e.cwFrom = 0
	if e.cw != nil {
		e.cw.Release()
	}
}

// load points the columns at the n rows rows last advanced over.
func (e *rowEncoder) load(rows *query.Cursor, n int) error {
	if rows.Width() < len(e.cols) {
		return rowWidthMismatch()
	}
	for i := range e.cols {
		e.cols[i].cells = rows.RunCells(i, n)
	}
	return nil
}

// appendRows appends the DataRow of each row in [from, to) of the run and
// returns the first row it did not append. It stops where another row as large
// as the largest so far would take dst past limit, but always appends a row to
// an empty dst. On an error dst ends with the last whole row.
func (e *rowEncoder) appendRows(dst []byte, from, to, limit int) ([]byte, int, error) {
	if e.cwDec != nil {
		dst, next, err := e.cw.appendPlannedRange(dst, e.cwFrom+from, e.cwFrom+to, limit, &e.largest)
		return dst, next - e.cwFrom, err
	}
	if width := len(e.cols); width > 0 && width <= 8 && to-from >= 2 {
		if fastDst, next, handled := e.tryAppendAllInt8Rows(dst, from, to, limit); handled {
			return fastDst, next, nil
		}
		if fastDst, next, handled := e.tryAppendFixedWidthBinaryRows(dst, from, to, limit); handled {
			return fastDst, next, nil
		}
	}
	for row := from; row < to; row++ {
		start := len(dst)
		next := start + e.largest + encodeSlack
		if next > limit && start != 0 {
			return dst, row, nil
		}
		if next > cap(dst) && cap(dst) < limit {
			// Grow in few steps and stop at limit, so that the connection can
			// keep the buffer for the next result.
			grown := make([]byte, start, min(limit, max(1024, 4*cap(dst), next)))
			copy(grown, dst)
			dst = grown
		}
		var err error
		if dst, err = e.appendRow(dst, row); err != nil {
			return dst[:start], row, err
		}
		e.largest = max(e.largest, len(dst)-start)
	}
	return dst, to, nil
}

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
			grown := make([]byte, len(dst), min(limit, max(1024, 4*cap(dst), need)))
			copy(grown, dst)
			dst = grown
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
	needCap := len(dst) + count*maxRowBytes
	if needCap > limit {
		needCap = limit
	}
	if cap(dst) < needCap {
		grown := make([]byte, len(dst), min(limit, max(1024, 4*cap(dst), needCap)))
		copy(grown, dst)
		dst = grown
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
		if pos+maxRowBytes > cap(buf) {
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
		grown := make([]byte, len(dst), min(limit, max(1024, 4*cap(dst), need)))
		copy(grown, dst)
		dst = grown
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
	if uint64(v) < 100 {
		if v < 10 {
			binary.BigEndian.PutUint32(buf[pos:pos+4], 1)
			buf[pos+4] = byte('0' + v)
			return pos + 5
		}
		r := v * 2
		binary.BigEndian.PutUint32(buf[pos:pos+4], 2)
		buf[pos+4] = fastconv.DigitPairs[r]
		buf[pos+5] = fastconv.DigitPairs[r+1]
		return pos + 6
	}
	u, sign := uint64(v), 0
	if v < 0 {
		u, sign = -u, 1
	}
	n := bits.Len64(u|1) * 1233 >> 12
	if u >= pow10[n] {
		n++
	}
	n = max(n, 1) + sign
	binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(n))
	out := buf[pos+4 : pos+4+n]
	if sign != 0 {
		out[0] = '-'
	}
	i := len(out)
	for u >= 100 {
		q := u / 100
		r := (u - q*100) * 2
		u = q
		i -= 2
		out[i], out[i+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
	}
	if u >= 10 {
		out[i-2], out[i-1] = fastconv.DigitPairs[u*2], fastconv.DigitPairs[u*2+1]
	} else {
		out[i-1] = byte('0' + u)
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

// encodeSlack is the room appendRow keeps free for a fixed-width value.
const encodeSlack = 32

// verify returns the error that encoding rows [from, to) of the run and every
// row of rest would end in, so that a result is refused before its first row
// leaves. scratch may be overwritten past its length.
func (e *rowEncoder) verify(from, to int, rest query.Cursor, scratch []byte) error {
	if e.cwDec != nil {
		return e.cw.verifyPlannedRange(e.cwFrom+from, e.cwFrom+to)
	}
	scratch = scratch[len(scratch):]
	check := rowEncoder{cols: append(e.ahead[:0], e.cols...)}
	e.ahead = check.cols
	defer func() {
		for i := range check.cols {
			check.cols[i].cells = nil
		}
	}()
	for {
		if from < to && !check.admits(from, to) {
			for row := from; row < to; row++ {
				var err error
				if scratch, err = check.appendRow(scratch[:0], row); err != nil {
					return err
				}
			}
		}
		n, err := rest.NextRun(math.MaxInt, nil)
		if n == 0 || err != nil {
			return err
		}
		if err := check.load(&rest, n); err != nil {
			return err
		}
		from, to = 0, n
	}
}

func (e *rowEncoder) verifyRange(from, to int, scratch []byte) error {
	scratch = scratch[len(scratch):]
	if from < to && !e.admits(from, to) {
		for row := from; row < to; row++ {
			var err error
			if scratch, err = e.appendRow(scratch[:0], row); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *rowEncoder) appendRow(dst []byte, row int) ([]byte, error) {
	width := len(e.cols)
	// Values may end here at most, leaving a length word for each column
	// after them.
	dst, start := pgv3enc.BeginDataRow(dst, uint16(width))
	end := start + 5 + maxDataRowBytes - 4*width
	for i := range e.cols {
		col := &e.cols[i]
		cell := &col.cells[row]
		kind := query.CellKind(cell)
		if kind == query.TypeNull {
			dst = pgv3enc.AppendNull(dst)
			end += 4
			continue
		}
		end += 4
		// A fixed-width value or number takes at most encodeSlack bytes with
		// its length word.
		if cap(dst)-len(dst) < encodeSlack {
			dst = slices.Grow(dst, encodeSlack)
		}
		switch col.op {
		case opString:
			text, ok := query.CellText(cell)
			if !ok {
				return dst, cellTypeMismatch()
			}
			if len(dst)+4+len(text) > end {
				return dst, rowTooLarge()
			}
			dst = appendField(dst, text)

		case opInt8:
			v, ok := query.CellInt64(cell)
			if !ok {
				return dst, cellTypeMismatch()
			}
			dst = appendIntField(dst, v)

		case opInt4, opInt2:
			v, ok := query.CellInt64(cell)
			if !ok || v != int64(int32(v)) || col.op == opInt2 && v != int64(int16(v)) {
				if v, ok = spelledInt(cell, col.op == opInt2); !ok {
					return dst, cellTypeMismatch()
				}
			}
			dst = appendIntField(dst, v)

		case opInt8Binary:
			v, ok := query.CellInt64(cell)
			if !ok {
				return dst, cellTypeMismatch()
			}
			dst = appendFixed8(dst, uint64(v))

		case opInt4Binary:
			v, ok := query.CellInt64(cell)
			if !ok || v != int64(int32(v)) {
				if v, ok = spelledInt(cell, false); !ok {
					return dst, cellTypeMismatch()
				}
			}
			dst = pgv3enc.AppendInt32Bin(dst, int32(v))

		case opInt2Binary:
			v, ok := query.CellInt64(cell)
			if !ok || v != int64(int16(v)) {
				if v, ok = spelledInt(cell, true); !ok {
					return dst, cellTypeMismatch()
				}
			}
			dst = pgv3enc.AppendInt16Bin(dst, int16(v))

		case opJSON, opJSONBBinary, opNumeric:
			payload := query.CellPayload(cell)
			if len(payload) != 0 && kind != query.TypeNumber && col.op != opNumeric {
				if len(dst)+5+len(payload) > end && (col.op == opJSONBBinary || len(dst)+4+len(payload) > end) {
					return dst, rowTooLarge()
				}
				if col.op == opJSON {
					dst = appendField(dst, payload)
				} else {
					dst = append(append(appendUint32(dst, uint32(1+len(payload))), 1), payload...)
				}
				break
			}
			var err error
			if dst, err = appendJSONField(dst, cell, col.op, end); err != nil {
				return dst, err
			}

		case opBool, opBoolBinary:
			v, ok := query.CellBool(cell)
			if !ok {
				return dst, cellTypeMismatch()
			}
			if col.op == opBool {
				dst = pgv3enc.AppendBoolText(dst, v)
			} else {
				dst = pgv3enc.AppendBoolBin(dst, v)
			}

		case opFloat8:
			if v, ok := query.CellInt64(cell); ok {
				dst = appendIntField(dst, v)
				break
			}
			v, ok := query.CellFloat64(cell)
			if !ok {
				return dst, cellTypeMismatch()
			}
			dst = pgv3enc.AppendFloat64Text(dst, v)

		case opFloat8Binary:
			v, ok := query.CellFloat64(cell)
			if !ok {
				return dst, cellTypeMismatch()
			}
			dst = pgv3enc.AppendFloat64Bin(dst, v)

		case opNumericBinary:
			neg, digits, scale, ok := plainNumber(cell)
			if ok {
				dst = appendNumericField(dst, neg, digits, scale)
				break
			}
			var scratch [64]byte
			spec, err := parsePGNumericSpec(numericSpelling(cell, scratch[:0]))
			if err != nil {
				return dst, cellNotBinary()
			}
			if len(dst)+4+spec.wireLen > end {
				return dst, rowTooLarge()
			}
			dst = appendPGNumericBinarySpec(appendUint32(dst, uint32(spec.wireLen)), spec)

		case opArray:
			var err error
			if dst, err = col.array.appendArray(dst, cell, end); err != nil {
				return dst, err
			}

		case opUUIDBinary:
			text, ok := query.CellText(cell)
			if !ok {
				return dst, cellTypeMismatch()
			}
			at := len(dst)
			dst = dst[:at+20]
			dst[at], dst[at+1], dst[at+2], dst[at+3] = 0, 0, 0, 16
			if !parseCanonicalUUIDBytes(text, dst[at+4:at+20]) {
				return dst[:at], cellNotBinary()
			}

		default:
			text, ok := query.CellText(cell)
			if !ok {
				return dst, cellTypeMismatch()
			}
			var err error
			if dst, err = appendParsedField(dst, text, col.op, end); err != nil {
				return dst, err
			}
		}
	}
	if len(dst) > end {
		return dst, rowTooLarge()
	}
	return pgv3enc.FinishDataRow(dst, start), nil
}

// admits reports whether rows [from, to) of the run are certain to encode. A
// false answer means only that encoding them has to tell.
func (e *rowEncoder) admits(from, to int) bool {
	size := 2 + 4*len(e.cols)
	for i := range e.cols {
		col := &e.cols[i]
		cells := col.cells[from:to]
		widest := 40 // no number or fixed-width value is longer
		switch col.op {
		case opString, opTimestamp, opTimestampTZ, opBytea, opByteaBinary:
			for j := range cells {
				text, ok := query.CellText(&cells[j])
				if !ok && query.CellKind(&cells[j]) != query.TypeNull {
					return false
				}
				widest = max(widest, 2+2*len(text))
			}
		case opJSON, opJSONBBinary, opNumeric:
			for j := range cells {
				cell := &cells[j]
				payload := query.CellPayload(cell)
				number := query.CellKind(cell) == query.TypeNumber
				if text, ok := query.CellText(cell); ok {
					if payload == nil && col.op != opNumeric {
						return false // escaping it may lengthen it
					}
					if col.op == opNumeric {
						payload, number = text, true
					}
				} else if kind := query.CellKind(cell); payload == nil && !number &&
					kind != query.TypeBool && kind != query.TypeNull {
					return false
				}
				if payload != nil && len(payload) == 0 && col.op != opNumeric || number && hasExponent(payload) {
					return false
				}
				widest = max(widest, 1+len(payload))
			}
		case opInt8, opInt8Binary:
			for j := range cells {
				if _, ok := query.CellInt64(&cells[j]); !ok && query.CellKind(&cells[j]) != query.TypeNull {
					return false
				}
			}
		case opInt4, opInt4Binary, opInt2, opInt2Binary:
			short := col.op == opInt2 || col.op == opInt2Binary
			for j := range cells {
				v, ok := query.CellInt64(&cells[j])
				if (!ok || v != int64(int32(v)) || short && v != int64(int16(v))) &&
					query.CellKind(&cells[j]) != query.TypeNull {
					return false
				}
			}
		case opFloat8, opFloat8Binary:
			for j := range cells {
				if _, ok := query.CellInt64(&cells[j]); ok {
					continue
				}
				if _, ok := query.CellFloat64(&cells[j]); !ok && query.CellKind(&cells[j]) != query.TypeNull {
					return false
				}
			}
		case opBool, opBoolBinary:
			for j := range cells {
				if _, ok := query.CellBool(&cells[j]); !ok && query.CellKind(&cells[j]) != query.TypeNull {
					return false
				}
			}
		case opNumericBinary:
			for j := range cells {
				if _, _, _, ok := plainNumber(&cells[j]); !ok && query.CellKind(&cells[j]) != query.TypeNull {
					return false
				}
			}
		case opTimestampBinary, opTimestampTZBinary, opDateBinary, opUUIDBinary:
			for j := range cells {
				text, ok := query.CellText(&cells[j])
				switch {
				case !ok:
					ok = query.CellKind(&cells[j]) == query.TypeNull
				case col.op == opUUIDBinary:
					var tmp [16]byte
					ok = parseCanonicalUUIDBytes(text, tmp[:])
				case col.op == opDateBinary && len(text) == 10:
					_, _, _, ok = parseISODateStrict(text)
				default:
					_, _, ok = isoTimestamp(text)
				}
				if !ok {
					return false
				}
			}
		default:
			return false
		}
		if size += widest; size > maxDataRowBytes {
			return false
		}
	}
	return true
}

func appendField(dst, value []byte) []byte {
	return pgv3enc.AppendBytes(dst, value)
}

func appendFixed8(dst []byte, v uint64) []byte {
	return pgv3enc.AppendInt64Bin(dst, int64(v))
}

var pow10 = [20]uint64{
	1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19,
}

// appendIntField appends v's length word and decimal digits, writing the
// digits where they stay. dst has room for them.
func appendIntField(dst []byte, v int64) []byte {
	if uint64(v) < 100 {
		if v < 10 {
			return append(dst, 0, 0, 0, 1, byte('0'+v))
		}
		r := v * 2
		return append(dst, 0, 0, 0, 2, fastconv.DigitPairs[r], fastconv.DigitPairs[r+1])
	}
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
	at := len(dst)
	dst = dst[:at+4+n]
	out := dst[at:]
	out[0], out[1], out[2], out[3] = 0, 0, 0, byte(n)
	out = out[4:]
	if sign != 0 {
		out[0] = '-'
	}
	i := len(out)
	for u >= 100 {
		q := u / 100
		r := (u - q*100) * 2
		u = q
		i -= 2
		out[i], out[i+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
	}
	if u >= 10 {
		out[i-2], out[i-1] = fastconv.DigitPairs[u*2], fastconv.DigitPairs[u*2+1]
	} else {
		out[i-1] = byte('0' + u)
	}
	return dst
}

// spelledInt reads a computed integer that carries its digits only. It refuses
// one outside int4, or int2 if short.
func spelledInt(cell *query.Cell, short bool) (int64, bool) {
	if _, native := query.CellInt64(cell); native || query.CellKind(cell) != query.TypeNumber {
		return 0, false
	}
	v, err := parseASCIIInt64(query.CellPayload(cell))
	return v, err == nil && v == int64(int32(v)) && (!short || v == int64(int16(v)))
}

func hasExponent(number []byte) bool {
	for _, c := range number {
		if c|0x20 == 'e' {
			return true
		}
	}
	return false
}

// isZero reports whether no digit before number's exponent is other than zero.
func isZero(number []byte) bool {
	for _, c := range number {
		if c|0x20 == 'e' {
			break
		}
		if c >= '1' && c <= '9' {
			return false
		}
	}
	return true
}

// numericSpelling returns a numeric value's digits. An exact number may be
// stored as a string.
func numericSpelling(cell *query.Cell, scratch []byte) []byte {
	if text, ok := query.CellText(cell); ok {
		return text
	}
	if payload := query.CellPayload(cell); len(payload) != 0 {
		return payload
	}
	return cell.AppendJSON(scratch)
}

// appendJSONField appends a value that has to be spelled: a number, whose
// internal exponent clients never see, or a computed value without source
// bytes.
func appendJSONField(dst []byte, cell *query.Cell, op wireOp, end int) ([]byte, error) {
	value := query.CellPayload(cell)
	var scratch [64]byte
	if op == opNumeric {
		value = numericSpelling(cell, scratch[:0])
		if len(value) > 1 && value[0] == '-' && value[1] == '0' && isZero(value) {
			value = value[1:] // numeric has no negative zero
		}
	} else if value == nil {
		if op == opJSON {
			switch query.CellKind(cell) {
			case query.TypeNumber:
				if v, ok := query.CellInt64(cell); ok {
					return appendIntField(dst, v), nil
				}
			case query.TypeBool:
				if v, ok := query.CellBool(cell); ok {
					if v {
						return append(dst, 0, 0, 0, 4, 't', 'r', 'u', 'e'), nil
					}
					return append(dst, 0, 0, 0, 5, 'f', 'a', 'l', 's', 'e'), nil
				}
			}
		}
		value = cell.AppendJSON(scratch[:0])
	}
	if len(value) == 0 && op != opNumeric {
		return dst, cellTypeMismatch()
	}
	size, positional := len(value), false
	if (op == opNumeric || query.CellKind(cell) == query.TypeNumber) && hasExponent(value) {
		size, positional = query.PositionalNumberLen(value), true
	}
	if op == opJSONBBinary {
		size++
	}
	if size > end-len(dst)-4 {
		return dst, rowTooLarge()
	}
	dst = appendUint32(dst, uint32(size))
	if op == opJSONBBinary {
		dst = append(dst, 1) // jsonb's binary version
	}
	if positional {
		return query.AppendPositionalNumber(dst, value), nil
	}
	return append(dst, value...), nil
}

// appendParsedField appends a value the engine stores as a string and the
// column's type spells differently.
func appendParsedField(dst, text []byte, op wireOp, end int) ([]byte, error) {
	switch op {
	case opTimestamp, opTimestampTZ:
		at := len(dst)
		dst, ok := appendTimestampText(append(dst, 0, 0, 0, 0), text, op == opTimestampTZ)
		if !ok {
			if len(dst)+len(text) > end {
				return dst, rowTooLarge()
			}
			dst = append(dst, text...)
		}
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst, nil

	case opTimestampBinary, opTimestampTZBinary:
		if at, fraction, ok := isoTimestamp(text); ok {
			return appendFixed8(dst, uint64(at.micros(fraction))), nil
		}
		us, ok := parsePGTimestampMicros(text, op == opTimestampTZBinary)
		if isPGInfinity(text) {
			us, ok = math.MaxInt64, true
			if text[0] == '-' {
				us = math.MinInt64
			}
		}
		if !ok {
			return dst, cellNotBinary()
		}
		return appendFixed8(dst, uint64(us)), nil

	case opDateBinary:
		days, ok := parsePGDateDays(text)
		if isPGInfinity(text) {
			days, ok = math.MaxInt32, true
			if text[0] == '-' {
				days = math.MinInt32
			}
		}
		if !ok {
			return dst, cellNotBinary()
		}
		return appendUint32(append(dst, 0, 0, 0, 4), uint32(days)), nil

	case opTimeBinary:
		us, ok := parsePGTimeText(trimASCIIBytes(text))
		if !ok {
			return dst, cellNotBinary()
		}
		return appendFixed8(dst, uint64(us)), nil

	case opTimeTZBinary:
		value, err := timeTZBinary(text)
		return append(append(dst, 0, 0, 0, 12), value[:]...), err

	case opIntervalBinary:
		value, err := intervalBinary(text)
		return append(append(dst, 0, 0, 0, 16), value[:]...), err

	case opUUIDBinary:
		var value [16]byte
		if !parseCanonicalUUIDBytes(text, value[:]) {
			return dst, cellNotBinary()
		}
		return append(append(dst, 0, 0, 0, 16), value[:]...), nil

	case opBytea, opByteaBinary:
		return appendByteaField(dst, text, op == opByteaBinary, end)
	}
	return dst, newError(sqlstateInternalError, "unhandled result column type")
}

func appendByteaField(dst, text []byte, bin bool, end int) ([]byte, error) {
	encoded := isHexBytea(text)
	size := len(text)
	switch {
	case encoded && bin:
		size = hex.DecodedLen(len(text) - 2)
	case !encoded && !bin:
		size = 2 + hex.EncodedLen(len(text))
	}
	if size > end-len(dst)-4 {
		return dst, rowTooLarge()
	}
	dst = appendUint32(dst, uint32(size))
	if encoded != bin {
		return append(dst, text...), nil
	}
	if bin {
		dst, _ = hex.AppendDecode(dst, text[2:])
		return dst, nil
	}
	return hex.AppendEncode(append(dst, '\\', 'x'), text), nil
}

// appendTimestampText appends timestamp_out's or, at UTC, timestamptz_out's
// spelling. It returns false for a value that is not a finite timestamp, which
// is sent as it is stored.
func appendTimestampText(dst, text []byte, withTZ bool) ([]byte, bool) {
	// The usual stored form differs from the sent one in the separator, the
	// fraction's trailing zeros and the zone only.
	if _, fraction, ok := isoTimestamp(text); ok {
		n := len(fraction)
		for n > 1 && fraction[n-1] == '0' {
			n--
		}
		if n == 1 {
			n = 0 // the point
		}
		at := len(dst)
		dst = append(append(dst, text[:19]...), fraction[:n]...)
		dst[at+10] = ' '
		if withTZ {
			dst = append(dst, "+00"...)
		}
		return dst, true
	}
	y, m, d, h, mi, se, micros, offset, ok := parsePGTimestampText(trimASCIIBytes(text))
	if !ok {
		return dst, false
	}
	if withTZ && offset != 0 {
		sec := daysFromCivil(y, m, d)*86400 + int64(h)*3600 + int64(mi)*60 + int64(se) - int64(offset)
		days := sec / 86400
		if sec %= 86400; sec < 0 {
			sec += 86400
			days--
		}
		if y, m, d = civilFromDays(days); y < 0 || y > 9999 {
			return dst, false
		}
		h, mi, se = int(sec/3600), int(sec%3600/60), int(sec%60)
	}
	dst = append(appendISODate(dst, y, m, d), ' ')
	dst = appendISOTime(dst, h, mi, se, micros)
	if withTZ {
		dst = append(dst, "+00"...)
	}
	return dst, true
}

// An isoTime holds the numbers of YYYY-MM-DD HH:MM:SS.
type isoTime struct{ century, year, month, day, hour, minute, second uint }

// isoTimestamp reads a UTC timestamp in the form the engine stores: a date and
// a time of day with a space or a T between them, then a fraction with its
// point, or none, and a Z or nothing. It refuses the last days of a month,
// which need the calendar, and every other form.
func isoTimestamp(text []byte) (at isoTime, fraction []byte, ok bool) {
	if len(text) < 19 || text[4] != '-' || text[7] != '-' || text[10] != ' ' && text[10] != 'T' ||
		text[13] != ':' || text[16] != ':' {
		return at, nil, false
	}
	at.century, at.year = twoDigits(text[0], text[1]), twoDigits(text[2], text[3])
	at.month, at.day = twoDigits(text[5], text[6]), twoDigits(text[8], text[9])
	at.hour, at.minute, at.second = twoDigits(text[11], text[12]), twoDigits(text[14], text[15]), twoDigits(text[17], text[18])
	if at.century > 99 || at.year > 99 || at.month-1 > 11 || at.day-1 > 27 ||
		at.hour > 23 || at.minute > 59 || at.second > 59 {
		return at, nil, false
	}
	fraction = text[19:]
	if n := len(fraction); n != 0 && fraction[n-1] == 'Z' {
		fraction = fraction[:n-1]
	}
	if len(fraction) == 0 {
		return at, nil, true
	}
	if len(fraction) < 2 || len(fraction) > 7 || fraction[0] != '.' {
		return at, nil, false
	}
	for _, c := range fraction[1:] {
		if c-'0' > 9 {
			return at, nil, false
		}
	}
	return at, fraction, true
}

// micros returns the microseconds from 2000-01-01 to at and its fraction.
func (at isoTime) micros(fraction []byte) int64 {
	us := 0
	if len(fraction) != 0 {
		for _, c := range fraction[1:] {
			us = us*10 + int(c-'0')
		}
		us *= int(pow10[7-len(fraction)])
	}
	days := daysFromCivil(int(at.century*100+at.year), int(at.month), int(at.day)) - pgEpochDays
	return (days*86400+int64(at.hour*3600+at.minute*60+at.second))*1e6 + int64(us)
}

// twoDigits returns the number a and b spell, or more than 99.
func twoDigits(a, b byte) uint {
	x, y := uint(a)-'0', uint(b)-'0'
	if x > 9 || y > 9 {
		return 1 << 20
	}
	return x*10 + y
}

// plainNumber reads a number of at most 16 digits without an exponent, or any
// native integer: digits / 10^scale.
func plainNumber(cell *query.Cell) (neg bool, digits uint64, scale int, ok bool) {
	number, ok := query.CellText(cell)
	if !ok {
		if query.CellKind(cell) != query.TypeNumber {
			return false, 0, 0, false
		}
		number = query.CellPayload(cell)
		if v, native := query.CellInt64(cell); native && len(number) == 0 {
			if v < 0 {
				return true, -uint64(v), 0, true
			}
			return false, uint64(v), 0, true
		}
	}
	if len(number) != 0 && number[0] == '-' {
		neg, number = true, number[1:]
	}
	if len(number) == 0 || len(number) > 17 {
		return false, 0, 0, false
	}
	point := -1
	for i, c := range number {
		if c-'0' <= 9 {
			digits = digits*10 + uint64(c-'0')
		} else if c == '.' && point < 0 {
			point = i
		} else {
			return false, 0, 0, false
		}
	}
	if point >= 0 {
		scale = len(number) - 1 - point
	}
	if count := len(number); count == 17 && point < 0 || count == 1 && point == 0 {
		return false, 0, 0, false
	}
	return neg, digits, scale, true
}

// appendNumericField appends numeric_send's form of digits / 10^scale: base
// 10000 digits aligned to the decimal point, without leading or trailing
// zeros. digits is at most 10^16 unless scale is 0.
func appendNumericField(dst []byte, neg bool, digits uint64, scale int) []byte {
	pad := -scale & 3
	digits *= pow10[pad]
	var groups [5]uint16 // least significant first
	n := 0
	for digits != 0 {
		groups[n] = uint16(digits % 10000)
		digits /= 10000
		n++
	}
	low := 0
	for low < n && groups[low] == 0 {
		low++
	}
	weight, sign := n-(scale+pad)/4-1, uint16(0)
	if n == 0 {
		weight = 0
	} else if neg {
		sign = pgNumericNeg
	}
	dst = append(dst, 0, 0, 0, byte(8+2*(n-low)), 0, byte(n-low),
		byte(weight>>8), byte(weight), byte(sign>>8), byte(sign), byte(scale>>8), byte(scale))
	for i := n - 1; i >= low; i-- {
		dst = append(dst, byte(groups[i]>>8), byte(groups[i]))
	}
	return dst
}
