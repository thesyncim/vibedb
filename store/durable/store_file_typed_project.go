package durable

import (
	"encoding/binary"
	"encoding/hex"
	"math"

	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// projectStoredRow reads the members keys of a stored row, binary or JSON, into
// dst. It declines a value that has no kind of its own, such as a number with a
// fraction, unless text is there to hold it.
func projectStoredRow(row []byte, typed *TypedTupleSchema, keys []string, dst []PointFieldValue, text *[]byte) bool {
	if IsTypedTuple(row) {
		return typed.ProjectRow(row, keys, dst, 1, text)
	}
	return storeio.ProjectRow(row, keys, dst, text != nil)
}

// ProjectRow implements [storeio.TypedRowProjector].
func (s *TypedTupleSchema) ProjectRow(
	row []byte, keys []string, dst []PointFieldValue, stride int, text *[]byte,
) bool {
	if validateTypedTupleHeader(s, row) != nil {
		return false
	}
	fixed := row[s.fixedStart:s.varOffStart]
	offsets := row[s.varOffStart:s.varDataOff]
	data := row[s.varDataOff:]
	for k, name := range keys {
		cell := &dst[k*stride]
		*cell = PointFieldValue{}
		i := s.ColumnIndex(name)
		if i < 0 {
			continue
		}
		if row[typedTupleHeaderBytes+i>>3]&(1<<(i&7)) != 0 {
			cell.Kind = storeio.CompactPointNull
			continue
		}
		c := &s.cols[i]
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			cell.Kind = storeio.CompactPointInt64
			cell.IntVal = int64(binary.LittleEndian.Uint64(fixed[c.offset:]))
		case TypedColBool:
			if fixed[c.offset] > 1 {
				return false
			}
			cell.Kind, cell.BoolVal = storeio.CompactPointBool, fixed[c.offset] == 1
		case TypedColFloat64:
			f := math.Float64frombits(binary.LittleEndian.Uint64(fixed[c.offset:]))
			// Documents, and so leaves, spell smaller whole numbers as integers.
			if n := int64(f); math.Abs(f) < 1e15 && float64(n) == f && (n != 0 || !math.Signbit(f)) {
				cell.Kind, cell.IntVal = storeio.CompactPointInt64, n
				continue
			}
			if text == nil || math.IsNaN(f) || math.IsInf(f, 0) {
				return false
			}
			start := len(*text)
			*text = pginput.AppendFloat8(*text, f)
			cell.Kind, cell.Raw = storeio.CompactPointRaw, (*text)[start:]
		case TypedColText:
			var from uint32
			if c.offset > 0 {
				from = binary.LittleEndian.Uint32(offsets[(c.offset-1)*4:])
			}
			to := binary.LittleEndian.Uint32(offsets[c.offset*4:])
			if from > to || uint64(to) > uint64(len(data)) {
				return false
			}
			value := data[from:to:to]
			if plainJSONText(value) {
				cell.Kind, cell.Text = storeio.CompactPointString, value
				continue
			}
			if text == nil {
				return false
			}
			start := len(*text)
			*text = appendJSONQuotedBytes(*text, value)
			cell.Kind, cell.Raw = storeio.CompactPointRaw, (*text)[start:]
		case TypedColUUID:
			if text == nil {
				return false
			}
			id, start := fixed[c.offset:c.offset+16], len(*text)
			for part, end := 0, 0; part < len(uuidParts); part++ {
				if part > 0 {
					*text = append(*text, '-')
				}
				from := end
				end += uuidParts[part]
				*text = hex.AppendEncode(*text, id[from:end])
			}
			cell.Kind, cell.Text = storeio.CompactPointString, (*text)[start:]
		default:
			return false
		}
	}
	return true
}

// uuidParts are the lengths in bytes of what a UUID has between dashes.
var uuidParts = [...]int{4, 2, 2, 2, 6}

// plainJSONText reports whether text reads the same inside a JSON string.
func plainJSONText(text []byte) bool {
	for _, c := range text {
		if c < 0x20 || c == '"' || c == '\\' {
			return false
		}
	}
	return true
}
