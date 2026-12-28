package pgwire

import (
	"math"
	"slices"
	"unicode/utf8"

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
	opBPChar         // blank-padded CHAR(n) text format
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
	op          wireOp
	bpcharWidth int32
	cells       []query.Cell
	array       *arrayEncoder // for opArray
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
		} else if op == opString && oid == oidBPChar && format == formatText && cols[i].bpcharWidth > 0 {
			op = opBPChar
		}
		e.cols[i].op = op
		e.cols[i].bpcharWidth = cols[i].bpcharWidth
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
			dst = growRowBuf(dst, next, limit)
		}
		var err error
		if dst, err = e.appendRow(dst, row); err != nil {
			return dst[:start], row, err
		}
		e.largest = max(e.largest, len(dst)-start)
	}
	return dst, to, nil
}

// growRowBuf grows dst in few steps capped at limit so a connection keeps one
// reusable output buffer across results.
func growRowBuf(dst []byte, need, limit int) []byte {
	grown := make([]byte, len(dst), min(limit, max(1024, 4*cap(dst), need)))
	copy(grown, dst)
	return grown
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

		case opBPChar:
			text, ok := query.CellText(cell)
			if !ok {
				return dst, cellTypeMismatch()
			}
			var err error
			if dst, err = appendBPCharField(dst, text, col.bpcharWidth, end); err != nil {
				return dst, err
			}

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

func appendBPCharField(dst, text []byte, width int32, end int) ([]byte, error) {
	pad := int(width) - utf8.RuneCount(text)
	if pad <= 0 {
		if len(dst)+4+len(text) > end {
			return dst, rowTooLarge()
		}
		return appendField(dst, text), nil
	}
	if len(dst)+4+len(text)+pad > end {
		return dst, rowTooLarge()
	}
	dst = appendUint32(dst, uint32(len(text)+pad))
	dst = append(dst, text...)
	for range pad {
		dst = append(dst, ' ')
	}
	return dst, nil
}

func appendFixed8(dst []byte, v uint64) []byte {
	return pgv3enc.AppendInt64Bin(dst, int64(v))
}
