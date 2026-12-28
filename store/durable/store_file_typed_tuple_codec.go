package durable

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/store"
)

// EncodeTypedTupleInto appends a canonical VRT1 binary tuple encoding of vals
// into dst using schema. Warm calls perform zero heap allocations.
func EncodeTypedTupleInto(dst []byte, schema *TypedTupleSchema, vals []TypedValue) ([]byte, error) {
	if schema == nil || len(vals) != len(schema.cols) {
		return nil, fmt.Errorf("%w: value count mismatch", ErrTypedTupleSchema)
	}
	if schema.decodeOnly {
		return nil, fmt.Errorf("%w: layout is decode-only", ErrTypedTupleSchema)
	}
	varBytes := 0
	for i := range schema.cols {
		c := schema.cols[i]
		v := vals[i]
		if v.Null {
			continue
		}
		if v.Kind != c.kind {
			return nil, fmt.Errorf("%w: column %d got kind %d want %d", ErrTypedTupleType, i, v.Kind, c.kind)
		}
		if c.kind == TypedColText {
			if uint64(len(v.Text)) > math.MaxUint32-uint64(varBytes) {
				return nil, fmt.Errorf("%w: text payload overflow", ErrTypedTupleCorrupt)
			}
			varBytes += len(v.Text)
		}
	}
	total := schema.varDataOff + varBytes
	start := len(dst)
	dst = slices.Grow(dst, total)[:start+total]
	buf := dst[start : start+total]

	buf[0] = typedTupleMagic[0]
	buf[1] = typedTupleMagic[1]
	buf[2] = typedTupleMagic[2]
	buf[3] = typedTupleMagic[3]
	buf[4] = typedTupleVersion
	buf[5] = 0
	binary.LittleEndian.PutUint16(buf[6:8], uint16(len(schema.cols)))

	bitmap := buf[typedTupleHeaderBytes:schema.fixedStart]
	clear(bitmap)
	fixed := buf[schema.fixedStart:schema.varOffStart]
	clear(fixed)
	varOff := buf[schema.varOffStart:schema.varDataOff]
	varData := buf[schema.varDataOff:]

	cursor := uint32(0)
	for i := range schema.cols {
		c := schema.cols[i]
		v := vals[i]
		if v.Null {
			bitmap[i>>3] |= 1 << (uint(i) & 7)
			if c.kind == TypedColText {
				binary.LittleEndian.PutUint32(varOff[int(c.offset)*4:], cursor)
			}
			continue
		}
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			binary.LittleEndian.PutUint64(fixed[c.offset:], uint64(v.Int64))
		case TypedColFloat64:
			binary.LittleEndian.PutUint64(fixed[c.offset:], math.Float64bits(v.Float))
		case TypedColBool:
			if v.Bool {
				fixed[c.offset] = 1
			}
		case TypedColUUID:
			copy(fixed[c.offset:c.offset+16], v.UUID[:])
		case TypedColText:
			copy(varData[cursor:], v.Text)
			cursor += uint32(len(v.Text))
			binary.LittleEndian.PutUint32(varOff[int(c.offset)*4:], cursor)
		}
	}
	return dst, nil
}

func (s *TypedTupleSchema) validateHeader(src []byte) error {
	if s == nil {
		return ErrTypedTupleSchema
	}
	if len(src) < s.varDataOff {
		return fmt.Errorf("%w: truncated tuple (%d < %d)", ErrTypedTupleCorrupt, len(src), s.varDataOff)
	}
	if src[0] != typedTupleMagic[0] || src[1] != typedTupleMagic[1] ||
		src[2] != typedTupleMagic[2] || src[3] != typedTupleMagic[3] {
		return fmt.Errorf("%w: bad magic", ErrTypedTupleCorrupt)
	}
	if src[4] != typedTupleVersion {
		return fmt.Errorf("%w: unsupported version %d", ErrTypedTupleCorrupt, src[4])
	}
	if src[5] != 0 {
		return fmt.Errorf("%w: non-zero reserved flags %#x", ErrTypedTupleCorrupt, src[5])
	}
	if int(binary.LittleEndian.Uint16(src[6:8])) != len(s.cols) {
		return fmt.Errorf("%w: column count mismatch", ErrTypedTupleCorrupt)
	}
	if rem := len(s.cols) & 7; rem != 0 {
		lastByte := src[typedTupleHeaderBytes+s.bitmapBytes-1]
		if (lastByte >> rem) != 0 {
			return fmt.Errorf("%w: non-zero unused NULL bitmap bits", ErrTypedTupleCorrupt)
		}
	}
	return nil
}

// notNullViolation reports the first NOT NULL column that bitmap marks NULL.
func (s *TypedTupleSchema) notNullViolation(bitmap []byte) error {
	for i, required := range s.notNull {
		if hit := required & bitmap[i]; hit != 0 {
			col := i<<3 + bits.TrailingZeros8(hit)
			return &store.SchemaViolationError{
				Path:     "/" + s.names[col],
				Expected: typedColumnSchemaType(s.cols[col].kind),
				Missing:  true,
			}
		}
	}
	return nil
}

func typedColumnSchemaType(kind TypedColumnKind) store.SchemaType {
	switch kind {
	case TypedColInt64, TypedColTimestamp:
		return store.SchemaInteger
	case TypedColFloat64:
		return store.SchemaNumber
	case TypedColBool:
		return store.SchemaBool
	default:
		return store.SchemaString
	}
}

// ValidateTuple performs full canonical fail-closed validation on src,
// including the schema's NOT NULL columns.
func (s *TypedTupleSchema) ValidateTuple(src []byte) error {
	if err := s.validateHeader(src); err != nil {
		return err
	}
	bitmap := src[typedTupleHeaderBytes:s.fixedStart]
	if err := s.notNullViolation(bitmap); err != nil {
		return err
	}
	fixed := src[s.fixedStart:s.varOffStart]
	varOff := src[s.varOffStart:s.varDataOff]
	varLen := uint32(len(src) - s.varDataOff)

	var prev uint32
	for i := range s.cols {
		c := s.cols[i]
		isNull := (bitmap[i>>3] & (1 << (uint(i) & 7))) != 0
		if c.kind == TypedColText {
			end := binary.LittleEndian.Uint32(varOff[int(c.offset)*4:])
			if end < prev || end > varLen {
				return fmt.Errorf("%w: invalid text offset at col %d", ErrTypedTupleCorrupt, i)
			}
			if isNull && end != prev {
				return fmt.Errorf("%w: non-empty NULL text at col %d", ErrTypedTupleCorrupt, i)
			}
			prev = end
			continue
		}
		slot := fixed[c.offset : c.offset+c.size]
		if isNull {
			for _, b := range slot {
				if b != 0 {
					return fmt.Errorf("%w: non-zero NULL fixed slot at col %d", ErrTypedTupleCorrupt, i)
				}
			}
			continue
		}
		if c.kind == TypedColBool && slot[0] > 1 {
			return fmt.Errorf("%w: invalid bool byte %d at col %d", ErrTypedTupleCorrupt, slot[0], i)
		}
	}
	if prev != varLen {
		return fmt.Errorf("%w: trailing payload bytes (%d != %d)", ErrTypedTupleCorrupt, varLen, prev)
	}
	return nil
}

// DecodeTypedTupleInto validates and decodes all columns of src into dst.
// Text slices borrow src directly. Warm calls perform zero heap allocations.
func DecodeTypedTupleInto(dst []TypedValue, schema *TypedTupleSchema, src []byte) ([]TypedValue, error) {
	if err := schema.validateHeader(src); err != nil {
		return nil, err
	}
	n := len(schema.cols)
	if cap(dst) < n {
		dst = make([]TypedValue, n)
	} else {
		dst = dst[:n]
	}
	bitmap := src[typedTupleHeaderBytes:schema.fixedStart]
	fixed := src[schema.fixedStart:schema.varOffStart]
	varOff := src[schema.varOffStart:schema.varDataOff]
	varData := src[schema.varDataOff:]
	varLen := uint32(len(varData))

	var prev uint32
	for i := range schema.cols {
		c := schema.cols[i]
		isNull := (bitmap[i>>3] & (1 << (uint(i) & 7))) != 0
		if c.kind == TypedColText {
			end := binary.LittleEndian.Uint32(varOff[int(c.offset)*4:])
			if end < prev || end > varLen {
				return nil, fmt.Errorf("%w: invalid text offset at col %d", ErrTypedTupleCorrupt, i)
			}
			if isNull {
				if end != prev {
					return nil, fmt.Errorf("%w: non-empty NULL text at col %d", ErrTypedTupleCorrupt, i)
				}
				dst[i] = TypedValue{Kind: TypedColText, Null: true}
			} else {
				dst[i] = TypedValue{Kind: TypedColText, Text: varData[prev:end]}
			}
			prev = end
			continue
		}
		slot := fixed[c.offset : c.offset+c.size]
		if isNull {
			for _, b := range slot {
				if b != 0 {
					return nil, fmt.Errorf("%w: non-zero NULL fixed slot at col %d", ErrTypedTupleCorrupt, i)
				}
			}
			dst[i] = TypedValue{Kind: c.kind, Null: true}
			continue
		}
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			dst[i] = TypedValue{Kind: c.kind, Int64: int64(binary.LittleEndian.Uint64(slot))}
		case TypedColFloat64:
			dst[i] = TypedValue{Kind: c.kind, Float: math.Float64frombits(binary.LittleEndian.Uint64(slot))}
		case TypedColBool:
			if slot[0] > 1 {
				return nil, fmt.Errorf("%w: invalid bool byte %d at col %d", ErrTypedTupleCorrupt, slot[0], i)
			}
			dst[i] = TypedValue{Kind: TypedColBool, Bool: slot[0] == 1}
		case TypedColUUID:
			var id [16]byte
			copy(id[:], slot)
			dst[i] = TypedValue{Kind: TypedColUUID, UUID: id}
		}
	}
	if prev != varLen {
		return nil, fmt.Errorf("%w: trailing payload bytes (%d != %d)", ErrTypedTupleCorrupt, varLen, prev)
	}
	return dst, nil
}

// ReadTypedInt64 projects one int64 (or timestamp) column in O(1) without
// decoding any other column.
func ReadTypedInt64(schema *TypedTupleSchema, src []byte, col int) (int64, bool, error) {
	if err := schema.validateHeader(src); err != nil {
		return 0, false, err
	}
	if col < 0 || col >= len(schema.cols) {
		return 0, false, ErrTypedTupleSchema
	}
	c := schema.cols[col]
	if c.kind != TypedColInt64 && c.kind != TypedColTimestamp {
		return 0, false, ErrTypedTupleType
	}
	if (src[typedTupleHeaderBytes+(col>>3)] & (1 << (uint(col) & 7))) != 0 {
		return 0, true, nil
	}
	off := schema.fixedStart + int(c.offset)
	return int64(binary.LittleEndian.Uint64(src[off:])), false, nil
}

// ReadTypedFloat64 projects one float64 column in O(1).
func ReadTypedFloat64(schema *TypedTupleSchema, src []byte, col int) (float64, bool, error) {
	if err := schema.validateHeader(src); err != nil {
		return 0, false, err
	}
	if col < 0 || col >= len(schema.cols) {
		return 0, false, ErrTypedTupleSchema
	}
	c := schema.cols[col]
	if c.kind != TypedColFloat64 {
		return 0, false, ErrTypedTupleType
	}
	if (src[typedTupleHeaderBytes+(col>>3)] & (1 << (uint(col) & 7))) != 0 {
		return 0, true, nil
	}
	off := schema.fixedStart + int(c.offset)
	return math.Float64frombits(binary.LittleEndian.Uint64(src[off:])), false, nil
}

// ReadTypedBool projects one bool column in O(1).
func ReadTypedBool(schema *TypedTupleSchema, src []byte, col int) (bool, bool, error) {
	if err := schema.validateHeader(src); err != nil {
		return false, false, err
	}
	if col < 0 || col >= len(schema.cols) {
		return false, false, ErrTypedTupleSchema
	}
	c := schema.cols[col]
	if c.kind != TypedColBool {
		return false, false, ErrTypedTupleType
	}
	if (src[typedTupleHeaderBytes+(col>>3)] & (1 << (uint(col) & 7))) != 0 {
		return false, true, nil
	}
	b := src[schema.fixedStart+int(c.offset)]
	if b > 1 {
		return false, false, fmt.Errorf("%w: invalid bool byte %d", ErrTypedTupleCorrupt, b)
	}
	return b == 1, false, nil
}

// ReadTypedUUID projects one 16-byte UUID column in O(1).
func ReadTypedUUID(schema *TypedTupleSchema, src []byte, col int) ([16]byte, bool, error) {
	if err := schema.validateHeader(src); err != nil {
		return [16]byte{}, false, err
	}
	if col < 0 || col >= len(schema.cols) {
		return [16]byte{}, false, ErrTypedTupleSchema
	}
	c := schema.cols[col]
	if c.kind != TypedColUUID {
		return [16]byte{}, false, ErrTypedTupleType
	}
	if (src[typedTupleHeaderBytes+(col>>3)] & (1 << (uint(col) & 7))) != 0 {
		return [16]byte{}, true, nil
	}
	var id [16]byte
	off := schema.fixedStart + int(c.offset)
	copy(id[:], src[off:off+16])
	return id, false, nil
}

// ReadTypedText projects one variable-length text column in O(1), returning a
// borrowed slice into src with zero copying.
func ReadTypedText(schema *TypedTupleSchema, src []byte, col int) ([]byte, bool, error) {
	if err := schema.validateHeader(src); err != nil {
		return nil, false, err
	}
	if col < 0 || col >= len(schema.cols) {
		return nil, false, ErrTypedTupleSchema
	}
	c := schema.cols[col]
	if c.kind != TypedColText {
		return nil, false, ErrTypedTupleType
	}
	if (src[typedTupleHeaderBytes+(col>>3)] & (1 << (uint(col) & 7))) != 0 {
		return nil, true, nil
	}
	varIdx := int(c.offset)
	varOff := src[schema.varOffStart:schema.varDataOff]
	var prev uint32
	if varIdx > 0 {
		prev = binary.LittleEndian.Uint32(varOff[(varIdx-1)*4:])
	}
	end := binary.LittleEndian.Uint32(varOff[varIdx*4:])
	varLen := uint32(len(src) - schema.varDataOff)
	if end < prev || end > varLen {
		return nil, false, fmt.Errorf("%w: invalid text offset at col %d", ErrTypedTupleCorrupt, col)
	}
	return src[schema.varDataOff+int(prev) : schema.varDataOff+int(end)], false, nil
}
