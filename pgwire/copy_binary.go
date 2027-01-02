package pgwire

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"github.com/thesyncim/vibekit/pgv3enc"
	"math"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/pgcopy"
)

// PostgreSQL COPY FORMAT BINARY framing constants.
const (
	copyBinarySignature = pgcopy.BinarySignature
	copyBinaryJSONBVer  = 1
)

type copyBinaryKind = pgcopy.BinaryKind

const (
	copyBinText        = pgcopy.BinText
	copyBinInt2        = pgcopy.BinInt2
	copyBinInt4        = pgcopy.BinInt4
	copyBinInt8        = pgcopy.BinInt8
	copyBinFloat4      = pgcopy.BinFloat4
	copyBinFloat8      = pgcopy.BinFloat8
	copyBinFloatAny    = pgcopy.BinFloatAny
	copyBinBool        = pgcopy.BinBool
	copyBinBytea       = pgcopy.BinBytea
	copyBinUUID        = pgcopy.BinUUID
	copyBinDate        = pgcopy.BinDate
	copyBinTimestamp   = pgcopy.BinTimestamp
	copyBinTimestamptz = pgcopy.BinTimestamptz
	copyBinJSON        = pgcopy.BinJSON
	copyBinJSONB       = pgcopy.BinJSONB
)

func copySQLTypeBaseUpperBytes(col sqldriver.ColumnInfo, buf *[32]byte) []byte {
	rawSQL := strings.TrimSpace(col.SQLType)
	if rawSQL == "" {
		rawSQL = sqldriver.ColumnSQLType(col).String()
	}
	if i := strings.IndexByte(rawSQL, '('); i >= 0 {
		rawSQL = strings.TrimSpace(rawSQL[:i])
	}
	return appendASCIIUpper(buf[:0], rawSQL)
}

func copySQLTypeBaseUpper(col sqldriver.ColumnInfo, buf *[32]byte) string {
	return string(copySQLTypeBaseUpperBytes(col, buf))
}

func isCopyExactDecimalType(col sqldriver.ColumnInfo) bool {
	var buf [32]byte
	switch byteview.String(copySQLTypeBaseUpperBytes(col, &buf)) {
	case "NUMERIC", "DECIMAL", "MONEY":
		return true
	default:
		return false
	}
}

func isCopyTimeType(col sqldriver.ColumnInfo) bool {
	var buf [32]byte
	switch byteview.String(copySQLTypeBaseUpperBytes(col, &buf)) {
	case "TIME", "TIME WITHOUT TIME ZONE", "TIMETZ", "TIME WITH TIME ZONE":
		return true
	default:
		return false
	}
}

func copyBinaryKindForOID(oid int32) copyBinaryKind {
	switch oid {
	case oidInt2:
		return copyBinInt2
	case oidInt4:
		return copyBinInt4
	case oidInt8:
		return copyBinInt8
	case oidFloat4:
		return copyBinFloat4
	case oidFloat8, oidNumeric:
		return copyBinFloatAny
	case oidBool:
		return copyBinBool
	case oidBytea:
		return copyBinBytea
	case oidUUID:
		return copyBinUUID
	case oidDate:
		return copyBinDate
	case oidTimestamp:
		return copyBinTimestamp
	case oidTimestamptz:
		return copyBinTimestamptz
	case oidJSON:
		return copyBinJSON
	case oidJSONB:
		return copyBinJSONB
	default:
		return copyBinText
	}
}

func resolveCopyBinaryKind(col sqldriver.ColumnInfo) copyBinaryKind {
	rawSQL := strings.TrimSpace(col.SQLType)
	if rawSQL == "" {
		rawSQL = sqldriver.ColumnSQLType(col).String()
	}
	var buf [32]byte
	switch byteview.String(appendASCIIUpper(buf[:0], rawSQL)) {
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
	return pgcopy.AppendBinaryHeader(dst)
}

func appendCopyBinaryTrailer(dst []byte) []byte {
	return pgcopy.AppendBinaryTrailer(dst)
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
func consumeCopyBinaryHeader(buf []byte, usingPending bool, pending *[]byte, headerDone *bool) (off int, ready bool, err error) {
	off, ready, err = pgcopy.ConsumeBinaryHeader(buf, usingPending, pending, headerDone)
	if err != nil {
		return 0, false, mapPGProtoError(err)
	}
	return off, ready, nil
}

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

	off, ready, err := consumeCopyBinaryHeader(buf, usingPending, &d.pending, &d.headerDone)
	if err != nil || !ready {
		return err
	}

	fields := d.fields[:numCols]
	bufLen := len(buf)
	for bufLen-off >= 2 {
		tupleStart := off
		fieldCount := int(int16(binary.BigEndian.Uint16(buf[off : off+2])))
		off += 2
		if fieldCount == -1 {
			d.eofTrailer = true
			d.pending = d.pending[:0]
			if off != bufLen {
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
			if bufLen-off < 4 {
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
			if bufLen-off < flen {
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

	compactPending(&d.pending, usingPending, chunk, off)
	return nil
}

func parseCopyBinaryTrailer(buf []byte, headerDone, eofTrailer bool) error {
	if err := pgcopy.ParseBinaryTrailer(buf, headerDone, eofTrailer); err != nil {
		return mapPGProtoError(err)
	}
	return nil
}

func (d *copyBinaryDecoder) finish() error {
	return parseCopyBinaryTrailer(d.pending, d.headerDone, d.eofTrailer)
}

func decodeCopyBinaryInt(raw []byte, kind copyBinaryKind) (int64, error) {
	v, err := pgcopy.DecodeBinaryInt(raw, kind)
	if err != nil {
		return 0, mapPGProtoError(err)
	}
	return v, nil
}

func decodeCopyBinaryFloat(raw []byte, kind copyBinaryKind) (float64, error) {
	v, err := pgcopy.DecodeBinaryFloat(raw, kind)
	if err != nil {
		return 0, mapPGProtoError(err)
	}
	return v, nil
}

func decodeCopyBinaryBool(raw []byte) (bool, error) {
	b, err := pgcopy.DecodeBinaryBool(raw)
	if err != nil {
		return false, mapPGProtoError(err)
	}
	return b, nil
}

// appendCopyBinaryBytes decodes one non-null byte/text-represented binary COPY
// field into dst, returning the appended slice and whether the payload is JSON.
func appendCopyBinaryBytes(dst, raw []byte, kind copyBinaryKind, tsCache *pgTimestampCache) ([]byte, bool, error) {
	out, isJSON, err := pgcopy.AppendBinaryBytes(dst, raw, kind, tsCache, vibejson.Valid)
	if err != nil {
		return out, false, mapPGProtoError(err)
	}
	return out, isJSON, nil
}

// convertCopyBinaryFieldSlot decodes one non-null PG binary COPY field into
// slot (appending any retained decoded text bytes into arena).
func convertCopyBinaryFieldSlot(raw []byte, kind copyBinaryKind, slot *copyValueSlot, arena *[]byte) (any, error) {
	switch kind {
	case copyBinInt2, copyBinInt4, copyBinInt8:
		v, err := decodeCopyBinaryInt(raw, kind)
		if err != nil {
			return nil, err
		}
		slot.i64 = v
		return &slot.i64, nil
	case copyBinFloat4, copyBinFloat8, copyBinFloatAny:
		v, err := decodeCopyBinaryFloat(raw, kind)
		if err != nil {
			return nil, err
		}
		slot.f64 = v
		return &slot.f64, nil
	case copyBinBool:
		b, err := decodeCopyBinaryBool(raw)
		if err != nil {
			return nil, err
		}
		slot.boolean = b
		return &slot.boolean, nil
	}
	start := len(*arena)
	decoded, isJSON, err := appendCopyBinaryBytes(*arena, raw, kind, nil)
	if err != nil {
		return nil, err
	}
	*arena = decoded
	slice := decoded[start:len(decoded):len(decoded)]
	if isJSON {
		return vibejson.RawValue{Src: slice}, nil
	}
	if len(slice) == 0 {
		slot.str = ""
	} else {
		slot.str = byteview.String(slice)
	}
	return &slot.str, nil
}

func copyCellRawBytes(cell query.Cell) []byte {
	if raw, ok := cell.TextBytes(); ok {
		return raw
	}
	return cell.Payload()
}

func appendCopyBinaryCell(dst, scratch []byte, cell query.Cell, kind copyBinaryKind) ([]byte, []byte, error) {
	if cell.IsNull() {
		return append(dst, 0xff, 0xff, 0xff, 0xff), scratch, nil
	}
	switch kind {
	case copyBinInt2, copyBinInt4, copyBinInt8:
		v, ok := copyCellInt64(cell)
		if !ok {
			name := "bigint"
			if kind == copyBinInt2 {
				name = "smallint"
			} else if kind == copyBinInt4 {
				name = "integer"
			}
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "cannot encode non-integer cell as binary "+name)
		}
		switch kind {
		case copyBinInt2:
			if v < math.MinInt16 || v > math.MaxInt16 {
				return dst, scratch, newError(sqlstateNumericValueOutOfRange, "smallint out of range")
			}
			return pgv3enc.AppendInt16Bin(dst, int16(v)), scratch, nil
		case copyBinInt4:
			if v < math.MinInt32 || v > math.MaxInt32 {
				return dst, scratch, newError(sqlstateNumericValueOutOfRange, "integer out of range")
			}
			return pgv3enc.AppendInt32Bin(dst, int32(v)), scratch, nil
		default:
			return pgv3enc.AppendInt64Bin(dst, v), scratch, nil
		}
	case copyBinFloat4, copyBinFloat8, copyBinFloatAny:
		v, ok := copyCellFloat64(cell)
		if !ok {
			name := "double precision"
			if kind == copyBinFloat4 {
				name = "real"
			}
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "cannot encode non-numeric cell as binary "+name)
		}
		if kind == copyBinFloat4 {
			return binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(dst, 4), math.Float32bits(float32(v))), scratch, nil
		}
		return pgv3enc.AppendFloat64Bin(dst, v), scratch, nil
	case copyBinBool:
		b, ok := cell.Bool()
		if !ok {
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "cannot encode non-boolean cell as binary bool")
		}
		return pgv3enc.AppendBoolBin(dst, b), scratch, nil
	case copyBinBytea:
		raw := copyCellRawBytes(cell)
		if pgv3enc.IsHexBytea(raw) {
			n := hex.DecodedLen(len(raw) - 2)
			dst = appendUint32(dst, uint32(n))
			dst, _ = hex.AppendDecode(dst, raw[2:])
			return dst, scratch, nil
		}
		dst = appendUint32(dst, uint32(len(raw)))
		return append(dst, raw...), scratch, nil
	case copyBinUUID:
		raw := copyCellRawBytes(cell)
		if out, err := appendUUIDBinaryField(dst, raw); err == nil {
			return out, scratch, nil
		}
		var u [16]byte
		if !parsePGUUIDText(raw, &u) {
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "invalid uuid value for COPY binary output")
		}
		dst = appendUint32(dst, 16)
		return append(dst, u[:]...), scratch, nil
	case copyBinDate:
		y, m, d, okD := pgv3enc.ParseISODateStrict(pgv3enc.TrimASCIIBytes(copyCellRawBytes(cell)))
		if !okD {
			return dst, scratch, newError(sqlstateInvalidTextRepresentation, "invalid date value for COPY binary output")
		}
		days := pgv3enc.DaysFromCivil(y, m, d) - pgEpochDays
		dst = binary.BigEndian.AppendUint32(dst, 4)
		return binary.BigEndian.AppendUint32(dst, uint32(int32(days))), scratch, nil
	case copyBinTimestamp, copyBinTimestamptz:
		raw := copyCellRawBytes(cell)
		var us int64
		if at, frac, okISO := pgv3enc.ParseISOTimestamp(raw); okISO {
			us = at.Micros(frac)
		} else {
			y, m, d, h, mi, se, micros, offset, okPG := pgv3enc.ParsePGTimestampText(pgv3enc.TrimASCIIBytes(raw))
			if !okPG {
				return dst, scratch, newError(sqlstateInvalidTextRepresentation, "invalid timestamp value for COPY binary output")
			}
			sec := pgv3enc.DaysFromCivil(y, m, d)*86400 + int64(h)*3600 + int64(mi)*60 + int64(se) - int64(offset)
			us = (sec-pgEpochDays*86400)*1_000_000 + int64(micros)
		}
		dst = binary.BigEndian.AppendUint32(dst, 8)
		return binary.BigEndian.AppendUint64(dst, uint64(us)), scratch, nil
	case copyBinJSON, copyBinJSONB:
		raw := cell.Payload()
		if raw == nil {
			scratch = cell.AppendJSON(scratch[:0])
			raw = scratch
		}
		if kind == copyBinJSONB {
			dst = appendUint32(dst, uint32(len(raw)+1))
			dst = append(dst, copyBinaryJSONBVer)
		} else {
			dst = appendUint32(dst, uint32(len(raw)))
		}
		return append(dst, raw...), scratch, nil
	default:
		val, nextScratch := copyCellTextBytes(cell, copyBinText, scratch)
		scratch = nextScratch
		dst = appendUint32(dst, uint32(len(val)))
		return append(dst, val...), scratch, nil
	}
}

func copyCellInt64(cell query.Cell) (int64, bool) {
	if v, ok := cell.Int64(); ok {
		return v, true
	}
	if raw := cell.Payload(); len(raw) > 0 {
		return parseInt64SWAR(raw)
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
		return parseFloat64Fast(raw)
	}
	return 0, false
}
