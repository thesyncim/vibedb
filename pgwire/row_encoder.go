package pgwire

import (
	"errors"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibekit/pgv3enc"
)

// DataRow encoding. A result is read as runs of consecutive rows, each column
// a slice of cells the executor owns. Every value is copied once, from there
// into the connection's send buffer.

// A wireOp says how a column's cells become bytes. It is the column's type and
// format resolved once per execution, so a cell costs one branch.
type wireOp = pgv3enc.WireOp

const (
	opUnknown           = pgv3enc.OpUnknown
	opString            = pgv3enc.OpString
	opBPChar            = pgv3enc.OpBPChar
	opJSON              = pgv3enc.OpJSON
	opJSONBBinary       = pgv3enc.OpJSONBBinary
	opInt2              = pgv3enc.OpInt2
	opInt2Binary        = pgv3enc.OpInt2Binary
	opInt4              = pgv3enc.OpInt4
	opInt4Binary        = pgv3enc.OpInt4Binary
	opInt8              = pgv3enc.OpInt8
	opInt8Binary        = pgv3enc.OpInt8Binary
	opFloat8            = pgv3enc.OpFloat8
	opFloat8Binary      = pgv3enc.OpFloat8Binary
	opBool              = pgv3enc.OpBool
	opBoolBinary        = pgv3enc.OpBoolBinary
	opNumeric           = pgv3enc.OpNumeric
	opNumericBinary     = pgv3enc.OpNumericBinary
	opBytea             = pgv3enc.OpBytea
	opByteaBinary       = pgv3enc.OpByteaBinary
	opTimestamp         = pgv3enc.OpTimestamp
	opTimestampTZ       = pgv3enc.OpTimestampTZ
	opTimestampBinary   = pgv3enc.OpTimestampBinary
	opTimestampTZBinary = pgv3enc.OpTimestampTZBinary
	opDateBinary        = pgv3enc.OpDateBinary
	opTimeBinary        = pgv3enc.OpTimeBinary
	opTimeTZBinary      = pgv3enc.OpTimeTZBinary
	opIntervalBinary    = pgv3enc.OpIntervalBinary
	opUUIDBinary        = pgv3enc.OpUUIDBinary
	opArray             = pgv3enc.OpArray
)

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
	array   arrayEncoder
	cols    []encodedColumn
	ahead   []encodedColumn
	largest int  // the largest DataRow of this execution so far
	last    bool // no run follows the loaded one

	direct     DirectBatchWriter
	directFrom int
	schema     []column
	directCols []DirectColumn
	formats    []int16
}

type encodedColumn struct {
	op          wireOp
	bpcharWidth int32
	cells       []query.Cell
	array       arrayOp // for opArray
}

func (e *rowEncoder) setColOp(i int, oid, bpcharWidth int32, format int16) {
	op := pgv3enc.FastWireOp(oid, format)
	if op == opUnknown {
		if array := arrayOpFor(oid, format); array.element != 0 {
			op, e.cols[i].array = opArray, array
		}
	} else if op == opString && oid == oidBPChar && format == formatText && bpcharWidth > 0 {
		op = opBPChar
	}
	e.cols[i].op = op
	e.cols[i].bpcharWidth = bpcharWidth
}

func (e *rowEncoder) reset(cols []column, formats []int16) {
	e.schema = cols
	e.formats = formats
	e.direct = nil
	e.directFrom = 0
	e.cols = slices.Grow(e.cols[:0], len(cols))[:len(cols)]
	for i := range cols {
		e.setColOp(i, cols[i].typ.oid, cols[i].bpcharWidth, formatFor(formats, i)&1)
	}
	e.largest, e.last = 0, false
}

func (e *rowEncoder) fillDirectCols() []DirectColumn {
	e.directCols = slices.Grow(e.directCols[:0], len(e.schema))[:len(e.schema)]
	for i := range e.schema {
		e.directCols[i] = DirectColumn{
			OID:         e.schema[i].typ.oid,
			BPCharWidth: e.schema[i].bpcharWidth,
		}
	}
	return e.directCols
}

func (e *rowEncoder) resetDirect(cols []DirectColumn, formats []int16) {
	e.schema = nil
	e.formats = formats
	e.direct = nil
	e.directFrom = 0
	e.cols = slices.Grow(e.cols[:0], len(cols))[:len(cols)]
	for i := range cols {
		e.setColOp(i, cols[i].OID, cols[i].BPCharWidth, formatFor(formats, i)&1)
	}
	e.largest, e.last = 0, false
}

// release drops the borrowed run, so an idle session retains no result.
func (e *rowEncoder) release() {
	e.array.release()
	for i := range e.cols {
		e.cols[i].cells = nil
	}
	e.schema = nil
	e.formats = nil
	e.directFrom = 0
	if e.direct != nil {
		e.direct.Release()
		e.direct = nil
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
	if e.direct != nil {
		var next int
		var err error
		dst, next, e.largest, err = e.direct.AppendRange(dst, e.directFrom+from, e.directFrom+to, limit, e.largest)
		return dst, next - e.directFrom, err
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
const encodeSlack = pgv3enc.EncodeSlack

// verify returns the error that encoding rows [from, to) of the run and every
// row of rest would end in, so that a result is refused before its first row
// leaves. scratch may be overwritten past its length.
func (e *rowEncoder) verify(from, to int, rest query.Cursor, scratch []byte) error {
	if e.direct != nil {
		return e.direct.VerifyRange(e.directFrom+from, e.directFrom+to)
	}
	scratch = scratch[len(scratch):]
	check := rowEncoder{cols: append(e.ahead[:0], e.cols...), array: e.array}
	e.ahead = check.cols
	defer func() {
		e.array = check.array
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
				dst = pgv3enc.AppendNumericField(dst, neg, digits, scale)
				break
			}
			var scratch [64]byte
			var err error
			dst, err = mapNumericBinaryError(pgv3enc.AppendNumericBinaryField(dst, numericSpelling(cell, scratch[:0]), end))
			if err != nil {
				return dst, err
			}

		case opArray:
			var err error
			e.array.arrayOp = col.array
			if dst, err = e.array.appendArray(dst, cell, end); err != nil {
				return dst, err
			}

		case opUUIDBinary:
			text, ok := query.CellText(cell)
			if !ok {
				return dst, cellTypeMismatch()
			}
			var err error
			if dst, err = appendUUIDBinaryField(dst, text); err != nil {
				return dst, err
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
				if payload != nil && len(payload) == 0 && col.op != opNumeric || number && pgv3enc.HasExponent(payload) {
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
					ok = parseCanonicalUUIDBytes(text, &tmp)
				case col.op == opDateBinary && len(text) == 10:
					_, _, _, ok = pgv3enc.ParseISODateStrict(text)
				default:
					_, _, ok = pgv3enc.ParseISOTimestamp(text)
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

func mapNumericBinaryError(dst []byte, err error) ([]byte, error) {
	if err == nil {
		return dst, nil
	}
	if errors.Is(err, pgv3enc.ErrRowTooLarge) {
		return dst, rowTooLarge()
	}
	return dst, cellNotBinary()
}

func appendBPCharField(dst, text []byte, width int32, end int) ([]byte, error) {
	out, err := pgv3enc.AppendBPCharField(dst, text, width, end)
	if err != nil {
		return out, rowTooLarge()
	}
	return out, nil
}

func appendFixed8(dst []byte, v uint64) []byte {
	return pgv3enc.AppendInt64Bin(dst, int64(v))
}

// WireOp identifies a resolved column type + format operation for direct
// PostgreSQL v3 DataRow encoders outside package pgwire.
type WireOp = wireOp

const (
	OpUnknown           WireOp = opUnknown
	OpString            WireOp = opString
	OpBPChar            WireOp = opBPChar
	OpJSON              WireOp = opJSON
	OpJSONBBinary       WireOp = opJSONBBinary
	OpInt2              WireOp = opInt2
	OpInt2Binary        WireOp = opInt2Binary
	OpInt4              WireOp = opInt4
	OpInt4Binary        WireOp = opInt4Binary
	OpInt8              WireOp = opInt8
	OpInt8Binary        WireOp = opInt8Binary
	OpFloat8            WireOp = opFloat8
	OpFloat8Binary      WireOp = opFloat8Binary
	OpBool              WireOp = opBool
	OpBoolBinary        WireOp = opBoolBinary
	OpNumeric           WireOp = opNumeric
	OpNumericBinary     WireOp = opNumericBinary
	OpBytea             WireOp = opBytea
	OpByteaBinary       WireOp = opByteaBinary
	OpTimestamp         WireOp = opTimestamp
	OpTimestampTZ       WireOp = opTimestampTZ
	OpTimestampBinary   WireOp = opTimestampBinary
	OpTimestampTZBinary WireOp = opTimestampTZBinary
	OpDateBinary        WireOp = opDateBinary
	OpTimeBinary        WireOp = opTimeBinary
	OpTimeTZBinary      WireOp = opTimeTZBinary
	OpIntervalBinary    WireOp = opIntervalBinary
	OpUUIDBinary        WireOp = opUUIDBinary
	OpArray             WireOp = opArray

	MaxDataRowBytes  = pgv3enc.MaxDataRowBytes
	MaxResultColumns = pgv3enc.MaxResultColumns
	MsgDataRow       = pgv3enc.MsgDataRow
	EncodeSlack      = pgv3enc.EncodeSlack
	PGEpochUnix      = pgv3enc.PGEpochUnix
	PGEpochDays      = pgv3enc.PGEpochDays
	FormatText       = pgv3enc.FormatText
	FormatBinary     = pgv3enc.FormatBinary
)

// CellRowEncoder exposes pgwire's rowEncoder for rare fallback paths in direct
// wire-frame encoders (for example escaped strings or exponent numerics) so
// PostgreSQL v3 wire parity stays single-sourced. The caller owns the
// encoder and its reusable scratch. Formats and cells are borrowed through
// Release. Call Release before resetting the encoder for the next result.
type CellRowEncoder struct {
	enc rowEncoder
}

func (e *CellRowEncoder) Reset(cols []DirectColumn, formats []int16) {
	e.enc.resetDirect(cols, formats)
}

func (e *CellRowEncoder) SetColumn(i int, cells []query.Cell) {
	e.enc.cols[i].cells = cells
}

func (e *CellRowEncoder) AppendRange(dst []byte, from, to, limit, largest int) ([]byte, int, int, error) {
	e.enc.largest = largest
	dst, next, err := e.enc.appendRows(dst, from, to, limit)
	return dst, next, e.enc.largest, err
}

func (e *CellRowEncoder) AppendRow(dst []byte, row int) ([]byte, error) {
	return e.enc.appendRow(dst, row)
}

func (e *CellRowEncoder) VerifyRange(from, to int, scratch []byte) error {
	return e.enc.verifyRange(from, to, scratch)
}

func (e *CellRowEncoder) Release() {
	e.enc.release()
}

func FastWireOp(oid int32, format int16) WireOp {
	return pgv3enc.FastWireOp(oid, format)
}

func WireOpFor(oid int32, format int16) WireOp  { return pgv3enc.WireOpFor(oid, format) }
func FormatFor(codes []int16, index int) int16  { return pgv3enc.FormatFor(codes, index) }
func AppendField(dst, value []byte) []byte      { return pgv3enc.AppendBytes(dst, value) }
func AppendFixed8(dst []byte, v uint64) []byte  { return pgv3enc.AppendFixed8(dst, v) }
func AppendUint32(dst []byte, v uint32) []byte  { return pgv3enc.AppendUint32(dst, v) }
func AppendIntField(dst []byte, v int64) []byte { return pgv3enc.AppendIntField(dst, v) }
func AppendNumericField(dst []byte, neg bool, d uint64, s int) []byte {
	return pgv3enc.AppendNumericField(dst, neg, d, s)
}
func AppendAlignedBase10000(dst []byte, u uint64, fracGroups int, sign, dscale uint16) []byte {
	return pgv3enc.AppendAlignedBase10000(dst, u, fracGroups, sign, dscale)
}
func AppendParsedField(dst, text []byte, op WireOp, end int) ([]byte, error) {
	return appendParsedField(dst, text, op, end)
}
func AppendPGNumericBinary(dst, raw []byte, end int) ([]byte, error) {
	return mapNumericBinaryError(pgv3enc.AppendNumericBinaryField(dst, raw, end))
}
func AppendPGNumericBinaryUnchecked(dst, raw []byte) []byte {
	return pgv3enc.AppendNumericBinaryUnchecked(dst, raw)
}
func AppendISODate(dst []byte, y, m, d int) []byte { return pgv3enc.AppendISODate(dst, y, m, d) }
func AppendISOTime(dst []byte, h, m, s, us int) []byte {
	return pgv3enc.AppendISOTime(dst, h, m, s, us)
}
func CivilFromDays(z int64) (y, m, d int)     { return pgv3enc.CivilFromDays(z) }
func ParseASCIIInt64(b []byte) (int64, error) { return pgv3enc.ParseASCIIInt64(b) }
func HasExponent(b []byte) bool               { return pgv3enc.HasExponent(b) }
func IsZeroNumber(b []byte) bool              { return pgv3enc.IsZeroNumber(b) }
func Pow10(n int) uint64                      { return pgv3enc.Pow10(n) }
func RowTooLarge() error                      { return rowTooLarge() }
func RowWidthMismatch() error                 { return rowWidthMismatch() }
func CellTypeMismatch() error                 { return cellTypeMismatch() }
func CellNotBinary() error                    { return cellNotBinary() }
func NewInternalError(msg string) error       { return newError(sqlstateInternalError, msg) }
