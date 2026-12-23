package pgwire

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// PostgreSQL COPY FORMAT BINARY framing constants.
// Layout:
//
//	11-byte signature: "PGCOPY\n\377\r\n\000"
//	uint32 flags:      0 (no OIDs; any non-zero bit rejected fail-closed)
//	uint32 extLen:     0 (non-zero extension area rejected fail-closed)
//	repeated tuples:   int16 fieldCount, then fieldCount * (int32 len, [len]byte)
//	                   with len == -1 encoding NULL
//	trailer:           int16 -1
const (
	copyBinarySignature = "PGCOPY\n\xff\r\n\x00"
	copyBinaryHeaderLen = 11 + 4 + 4
	copyBinaryJSONBVer  = 1
)

type copyBinaryKind uint8

const (
	copyBinText copyBinaryKind = iota
	copyBinInt2
	copyBinInt4
	copyBinInt8
	copyBinFloat4
	copyBinFloat8
	copyBinFloatAny // SQLType omitted in table metadata: accept 4B float32 or 8B float64 on import
	copyBinBool
	copyBinBytea
	copyBinUUID
	copyBinDate
	copyBinTimestamp
	copyBinTimestamptz
	copyBinJSON
	copyBinJSONB
)

func resolveCopyBinaryKind(col sqldriver.ColumnInfo) copyBinaryKind {
	rawSQL := strings.ToUpper(strings.TrimSpace(col.SQLType))
	if rawSQL == "" {
		switch sqldriver.ColumnSQLType(col) {
		case sqlast.SQLTypeInt2:
			return copyBinInt2
		case sqlast.SQLTypeInt4:
			return copyBinInt4
		case sqlast.SQLTypeInt8:
			return copyBinInt8
		case sqlast.SQLTypeFloat4:
			return copyBinFloat4
		case sqlast.SQLTypeFloat8:
			return copyBinFloat8
		case sqlast.SQLTypeBool:
			return copyBinBool
		case sqlast.SQLTypeBytea:
			return copyBinBytea
		case sqlast.SQLTypeUUID:
			return copyBinUUID
		case sqlast.SQLTypeDate:
			return copyBinDate
		case sqlast.SQLTypeTimestamp:
			return copyBinTimestamp
		case sqlast.SQLTypeTimestampTZ:
			return copyBinTimestamptz
		case sqlast.SQLTypeJSON:
			return copyBinJSON
		case sqlast.SQLTypeJSONB:
			return copyBinJSONB
		}
	}
	switch rawSQL {
	case "SMALLINT", "INT2", "SMALLSERIAL", "SERIAL2":
		return copyBinInt2
	case "INTEGER", "INT", "INT4", "SERIAL", "SERIAL4":
		return copyBinInt4
	case "BIGINT", "INT8", "BIGSERIAL", "SERIAL8":
		return copyBinInt8
	case "REAL", "FLOAT4":
		return copyBinFloat4
	case "DOUBLE PRECISION", "DOUBLE", "FLOAT", "FLOAT8":
		return copyBinFloat8
	case "BOOLEAN", "BOOL":
		return copyBinBool
	case "BYTEA":
		return copyBinBytea
	case "UUID":
		return copyBinUUID
	case "DATE":
		return copyBinDate
	case "TIMESTAMP", "TIMESTAMP WITHOUT TIME ZONE":
		return copyBinTimestamp
	case "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE":
		return copyBinTimestamptz
	case "JSON":
		return copyBinJSON
	case "JSONB":
		return copyBinJSONB
	}
	switch col.Types &^ sqlast.TypeNull {
	case sqlast.TypeInteger:
		return copyBinInt8
	case sqlast.TypeNumber, sqlast.TypeInteger | sqlast.TypeNumber:
		return copyBinFloatAny
	case sqlast.TypeBool:
		return copyBinBool
	case sqlast.TypeObject, sqlast.TypeArray, sqlast.TypeObject | sqlast.TypeArray:
		return copyBinJSONB
	default:
		return copyBinText
	}
}

func appendCopyBinaryHeader(dst []byte) []byte {
	dst = append(dst, copyBinarySignature...)
	dst = append(dst, 0, 0, 0, 0, 0, 0, 0, 0) // flags=0, extLen=0
	return dst
}

func appendCopyBinaryTrailer(dst []byte) []byte {
	return append(dst, 0xff, 0xff) // int16(-1)
}

type copyBinaryDecoder struct {
	headerDone bool
	eofTrailer bool
	pending    []byte
	fields     []copyField
}

func (d *copyBinaryDecoder) reset(numCols int) {
	d.headerDone = false
	d.eofTrailer = false
	d.pending = d.pending[:0]
	if cap(d.fields) < numCols {
		d.fields = make([]copyField, numCols)
	} else {
		d.fields = d.fields[:numCols]
	}
}

// feed decodes complete binary COPY tuples from chunk, invoking onRow for each
// tuple with zero-copy field slices pointing into chunk (or d.pending when a
// tuple spans CopyData frames). Validates header, flags, extension length,
// column count, field lengths, and trailing bytes fail-closed.
func (d *copyBinaryDecoder) feed(chunk []byte, numCols int, onRow func(fields []copyField) error) error {
	if len(chunk) == 0 {
		return nil
	}
	if d.eofTrailer {
		return newError(sqlstateCopyDataException, "COPY binary data found after end-of-data trailer")
	}

	var buf []byte
	usingPending := len(d.pending) > 0
	if usingPending {
		d.pending = append(d.pending, chunk...)
		buf = d.pending
	} else {
		buf = chunk
	}

	off := 0
	if !d.headerDone {
		if len(buf)-off < copyBinaryHeaderLen {
			if !usingPending {
				d.pending = append(d.pending[:0], buf[off:]...)
			}
			return nil
		}
		if string(buf[off:off+11]) != copyBinarySignature {
			return newError(sqlstateCopyDataException, "COPY file signature not recognized")
		}
		flags := binary.BigEndian.Uint32(buf[off+11 : off+15])
		if flags != 0 {
			return newError(sqlstateFeatureNotSupported,
				fmt.Sprintf("unsupported COPY binary flags 0x%x", flags))
		}
		extLen := binary.BigEndian.Uint32(buf[off+15 : off+19])
		if extLen != 0 {
			return newError(sqlstateFeatureNotSupported,
				fmt.Sprintf("unsupported COPY binary header extension length %d", extLen))
		}
		off += copyBinaryHeaderLen
		d.headerDone = true
	}

	fields := d.fields[:numCols]
	for len(buf)-off >= 2 {
		tupleStart := off
		fieldCount := int(int16(binary.BigEndian.Uint16(buf[off : off+2])))
		off += 2
		if fieldCount == -1 {
			d.eofTrailer = true
			d.pending = d.pending[:0]
			if off != len(buf) {
				return newError(sqlstateCopyDataException, "COPY binary data found after end-of-data trailer")
			}
			return nil
		}
		if fieldCount != numCols {
			return newError(sqlstateCopyDataException,
				fmt.Sprintf("row field count is %d, expected %d", fieldCount, numCols))
		}
		complete := true
		for i := range numCols {
			if len(buf)-off < 4 {
				off = tupleStart
				complete = false
				break
			}
			flen := int(int32(binary.BigEndian.Uint32(buf[off : off+4])))
			off += 4
			if flen == -1 {
				fields[i] = copyField{isNull: true}
				continue
			}
			if flen < -1 {
				return newError(sqlstateCopyDataException,
					fmt.Sprintf("invalid COPY binary field length %d", flen))
			}
			if len(buf)-off < flen {
				off = tupleStart
				complete = false
				break
			}
			fields[i] = copyField{data: buf[off : off+flen]}
			off += flen
		}
		if !complete {
			break
		}
		if err := onRow(fields); err != nil {
			return err
		}
	}

	if usingPending {
		if off == len(d.pending) {
			d.pending = d.pending[:0]
		} else if off > 0 {
			rem := copy(d.pending, d.pending[off:])
			d.pending = d.pending[:rem]
		}
	} else if off < len(chunk) {
		d.pending = append(d.pending[:0], chunk[off:]...)
	}
	return nil
}

func (d *copyBinaryDecoder) finish() error {
	if !d.headerDone {
		return newError(sqlstateCopyDataException, "unexpected EOF in COPY binary header")
	}
	if !d.eofTrailer {
		return newError(sqlstateCopyDataException, "unexpected EOF in COPY binary data (missing end-of-data trailer)")
	}
	if len(d.pending) != 0 {
		return newError(sqlstateCopyDataException, "truncated tuple in COPY binary data")
	}
	return nil
}

// convertCopyBinaryFieldSlot decodes one non-null PG binary COPY field into
// slot (appending any retained decoded text bytes into arena).
func convertCopyBinaryFieldSlot(raw []byte, kind copyBinaryKind, slot *copyValueSlot, arena *[]byte) (any, error) {
	switch kind {
	case copyBinInt2:
		if len(raw) != 2 {
			return nil, newError(sqlstateCopyDataException,
				fmt.Sprintf("incorrect binary data format for smallint: got %d bytes, want 2", len(raw)))
		}
		slot.i64 = int64(int16(binary.BigEndian.Uint16(raw)))
		return &slot.i64, nil
	case copyBinInt4:
		if len(raw) != 4 {
			return nil, newError(sqlstateCopyDataException,
				fmt.Sprintf("incorrect binary data format for integer: got %d bytes, want 4", len(raw)))
		}
		slot.i64 = int64(int32(binary.BigEndian.Uint32(raw)))
		return &slot.i64, nil
	case copyBinInt8:
		if len(raw) != 8 {
			return nil, newError(sqlstateCopyDataException,
				fmt.Sprintf("incorrect binary data format for bigint: got %d bytes, want 8", len(raw)))
		}
		slot.i64 = int64(binary.BigEndian.Uint64(raw))
		return &slot.i64, nil
	case copyBinFloat4:
		if len(raw) != 4 {
			return nil, newError(sqlstateCopyDataException,
				fmt.Sprintf("incorrect binary data format for real: got %d bytes, want 4", len(raw)))
		}
		v := float64(math.Float32frombits(binary.BigEndian.Uint32(raw)))
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, newError(sqlstateNumericValueOutOfRange, "non-finite real value is not supported")
		}
		slot.f64 = v
		return &slot.f64, nil
	case copyBinFloat8:
		if len(raw) != 8 {
			return nil, newError(sqlstateCopyDataException,
				fmt.Sprintf("incorrect binary data format for double precision: got %d bytes, want 8", len(raw)))
		}
		v := math.Float64frombits(binary.BigEndian.Uint64(raw))
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, newError(sqlstateNumericValueOutOfRange, "non-finite double precision value is not supported")
		}
		slot.f64 = v
		return &slot.f64, nil
	case copyBinFloatAny:
		var v float64
		switch len(raw) {
		case 4:
			v = float64(math.Float32frombits(binary.BigEndian.Uint32(raw)))
		case 8:
			v = math.Float64frombits(binary.BigEndian.Uint64(raw))
		default:
			return nil, newError(sqlstateCopyDataException,
				fmt.Sprintf("incorrect binary data format for float: got %d bytes, want 4 or 8", len(raw)))
		}
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, newError(sqlstateNumericValueOutOfRange, "non-finite float value is not supported")
		}
		slot.f64 = v
		return &slot.f64, nil
	case copyBinBool:
		if len(raw) != 1 || raw[0] > 1 {
			return nil, newError(sqlstateCopyDataException, "incorrect binary data format for boolean")
		}
		slot.boolean = raw[0] != 0
		return &slot.boolean, nil
	case copyBinBytea:
		var bs boundValueSlot
		if _, err := bindBinaryBytea(raw, &bs, arena); err != nil {
			return nil, err
		}
		slot.str = bs.text
		return &slot.str, nil
	case copyBinUUID:
		var bs boundValueSlot
		if _, err := bindBinaryUUID(raw, &bs, arena); err != nil {
			return nil, err
		}
		slot.str = bs.text
		return &slot.str, nil
	case copyBinDate:
		var bs boundValueSlot
		if _, err := bindBinaryDate(raw, &bs, arena); err != nil {
			return nil, err
		}
		slot.str = bs.text
		return &slot.str, nil
	case copyBinTimestamp:
		var bs boundValueSlot
		if _, err := bindBinaryTimestamp(raw, false, &bs, arena); err != nil {
			return nil, err
		}
		slot.str = bs.text
		return &slot.str, nil
	case copyBinTimestamptz:
		var bs boundValueSlot
		if _, err := bindBinaryTimestamp(raw, true, &bs, arena); err != nil {
			return nil, err
		}
		slot.str = bs.text
		return &slot.str, nil
	case copyBinJSON:
		if vibejson.Validate(raw) != nil {
			return nil, newError(sqlstateInvalidTextRepresentation, "invalid input syntax for type json")
		}
		start := len(*arena)
		*arena = append(*arena, raw...)
		return vibejson.RawValue{Src: (*arena)[start:len(*arena):len(*arena)]}, nil
	case copyBinJSONB:
		if len(raw) < 1 || raw[0] != copyBinaryJSONBVer {
			return nil, newError(sqlstateCopyDataException, "unsupported jsonb version number in COPY binary data")
		}
		payload := raw[1:]
		if vibejson.Validate(payload) != nil {
			return nil, newError(sqlstateInvalidTextRepresentation, "invalid input syntax for type jsonb")
		}
		start := len(*arena)
		*arena = append(*arena, payload...)
		return vibejson.RawValue{Src: (*arena)[start:len(*arena):len(*arena)]}, nil
	default:
		if len(raw) == 0 {
			slot.str = ""
			return &slot.str, nil
		}
		start := len(*arena)
		*arena = append(*arena, raw...)
		slot.str = byteview.String((*arena)[start:len(*arena):len(*arena)])
		return &slot.str, nil
	}
}

func appendCopyBinaryCell(dst, scratch []byte, cell query.Cell, kind copyBinaryKind) ([]byte, []byte, error) {
	if cell.IsNull() {
		return append(dst, 0xff, 0xff, 0xff, 0xff), scratch, nil
	}
	switch kind {
	case copyBinInt2:
		v, ok := copyCellInt64(cell)
		if !ok {
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "cannot encode non-integer cell as binary smallint")
		}
		var b [6]byte
		binary.BigEndian.PutUint32(b[0:4], 2)
		binary.BigEndian.PutUint16(b[4:6], uint16(int16(v)))
		return append(dst, b[:]...), scratch, nil
	case copyBinInt4:
		v, ok := copyCellInt64(cell)
		if !ok {
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "cannot encode non-integer cell as binary integer")
		}
		var b [8]byte
		binary.BigEndian.PutUint32(b[0:4], 4)
		binary.BigEndian.PutUint32(b[4:8], uint32(int32(v)))
		return append(dst, b[:]...), scratch, nil
	case copyBinInt8:
		v, ok := copyCellInt64(cell)
		if !ok {
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "cannot encode non-integer cell as binary bigint")
		}
		var b [12]byte
		binary.BigEndian.PutUint32(b[0:4], 8)
		binary.BigEndian.PutUint64(b[4:12], uint64(v))
		return append(dst, b[:]...), scratch, nil
	case copyBinFloat4:
		v, ok := copyCellFloat64(cell)
		if !ok {
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "cannot encode non-numeric cell as binary real")
		}
		var b [8]byte
		binary.BigEndian.PutUint32(b[0:4], 4)
		binary.BigEndian.PutUint32(b[4:8], math.Float32bits(float32(v)))
		return append(dst, b[:]...), scratch, nil
	case copyBinFloat8, copyBinFloatAny:
		v, ok := copyCellFloat64(cell)
		if !ok {
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "cannot encode non-numeric cell as binary double precision")
		}
		var b [12]byte
		binary.BigEndian.PutUint32(b[0:4], 8)
		binary.BigEndian.PutUint64(b[4:12], math.Float64bits(v))
		return append(dst, b[:]...), scratch, nil
	case copyBinBool:
		b, ok := cell.Bool()
		if !ok {
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "cannot encode non-boolean cell as binary bool")
		}
		if b {
			return append(dst, 0, 0, 0, 1, 1), scratch, nil
		}
		return append(dst, 0, 0, 0, 1, 0), scratch, nil
	case copyBinBytea:
		raw, ok := cell.TextBytes()
		if !ok {
			raw = cell.Payload()
		}
		if isHexBytea(raw) {
			n := hex.DecodedLen(len(raw) - 2)
			dst = appendUint32(dst, uint32(n))
			dst, _ = hex.AppendDecode(dst, raw[2:])
			return dst, scratch, nil
		}
		dst = appendUint32(dst, uint32(len(raw)))
		return append(dst, raw...), scratch, nil
	case copyBinUUID:
		raw, ok := cell.TextBytes()
		if !ok {
			raw = cell.Payload()
		}
		var u [16]byte
		if !parsePGUUIDText(raw, &u) {
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "invalid uuid value for COPY binary output")
		}
		var b [20]byte
		binary.BigEndian.PutUint32(b[0:4], 16)
		copy(b[4:20], u[:])
		return append(dst, b[:]...), scratch, nil
	case copyBinDate:
		raw, ok := cell.TextBytes()
		if !ok {
			raw = cell.Payload()
		}
		y, m, d, okD := parseISODateStrict(trimASCIIBytes(raw))
		if !okD {
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "invalid date value for COPY binary output")
		}
		days := daysFromCivil(y, m, d) - pgEpochDays
		var b [8]byte
		binary.BigEndian.PutUint32(b[0:4], 4)
		binary.BigEndian.PutUint32(b[4:8], uint32(int32(days)))
		return append(dst, b[:]...), scratch, nil
	case copyBinTimestamp, copyBinTimestamptz:
		raw, ok := cell.TextBytes()
		if !ok {
			raw = cell.Payload()
		}
		var us int64
		if at, frac, okISO := isoTimestamp(raw); okISO {
			us = at.micros(frac)
		} else {
			y, m, d, h, mi, se, micros, offset, okPG := parsePGTimestampText(trimASCIIBytes(raw))
			if !okPG {
				return dst, scratch, newError(sqlstateInvalidTextRepresentation, "invalid timestamp value for COPY binary output")
			}
			sec := daysFromCivil(y, m, d)*86400 + int64(h)*3600 + int64(mi)*60 + int64(se) - int64(offset)
			us = (sec-pgEpochDays*86400)*1_000_000 + int64(micros)
		}
		var b [12]byte
		binary.BigEndian.PutUint32(b[0:4], 8)
		binary.BigEndian.PutUint64(b[4:12], uint64(us))
		return append(dst, b[:]...), scratch, nil
	case copyBinJSON:
		raw := cell.Payload()
		if raw == nil {
			scratch = cell.AppendJSON(scratch[:0])
			raw = scratch
		}
		dst = appendUint32(dst, uint32(len(raw)))
		return append(dst, raw...), scratch, nil
	case copyBinJSONB:
		raw := cell.Payload()
		if raw == nil {
			scratch = cell.AppendJSON(scratch[:0])
			raw = scratch
		}
		dst = appendUint32(dst, uint32(len(raw)+1))
		dst = append(dst, copyBinaryJSONBVer)
		return append(dst, raw...), scratch, nil
	default:
		var val []byte
		switch cell.Type() {
		case query.TypeString:
			val, _ = cell.TextBytes()
		case query.TypeBool:
			if b, _ := cell.Bool(); b {
				val = copyTrueBytes
			} else {
				val = copyFalseBytes
			}
		case query.TypeNumber:
			if iv, ok := cell.Int64(); ok {
				scratch = strconv.AppendInt(scratch[:0], iv, 10)
				val = scratch
			} else if raw := cell.Payload(); raw != nil {
				val = raw
			} else {
				scratch = cell.AppendJSON(scratch[:0])
				val = scratch
			}
		default:
			if raw := cell.Payload(); raw != nil {
				val = raw
			} else {
				scratch = cell.AppendJSON(scratch[:0])
				val = scratch
			}
		}
		dst = appendUint32(dst, uint32(len(val)))
		return append(dst, val...), scratch, nil
	}
}

func copyCellInt64(cell query.Cell) (int64, bool) {
	if v, ok := cell.Int64(); ok {
		return v, true
	}
	if raw := cell.Payload(); len(raw) > 0 {
		return parseCopyInt64Fast(raw)
	}
	return 0, false
}

func copyCellFloat64(cell query.Cell) (float64, bool) {
	if v, ok := cell.Float64(); ok {
		return v, true
	}
	if v, ok := cell.Int64(); ok {
		return float64(v), true
	}
	if raw := cell.Payload(); len(raw) > 0 {
		v, err := strconv.ParseFloat(byteview.String(raw), 64)
		return v, err == nil
	}
	return 0, false
}

// parseCopyInt64Fast parses clean signed base-10 ASCII integers without
// allocations or function-call overhead, returning false on overflow or
// non-canonical input so callers can fall back to pginput.Integer.
func parseCopyInt64Fast(raw []byte) (int64, bool) {
	n := len(raw)
	if n == 0 || n > 20 {
		return 0, false
	}
	neg := false
	i := 0
	if raw[0] == '-' {
		neg = true
		i = 1
	} else if raw[0] == '+' {
		i = 1
	}
	if i == n {
		return 0, false
	}
	var u uint64
	for ; i < n; i++ {
		d := raw[i] - '0'
		if d > 9 {
			return 0, false
		}
		if u > (math.MaxInt64+1)/10 {
			return 0, false
		}
		u = u*10 + uint64(d)
	}
	if neg {
		if u > math.MaxInt64+1 {
			return 0, false
		}
		if u == math.MaxInt64+1 {
			return math.MinInt64, true
		}
		return -int64(u), true
	}
	if u > math.MaxInt64 {
		return 0, false
	}
	return int64(u), true
}
