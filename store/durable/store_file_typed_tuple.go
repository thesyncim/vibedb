package durable

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	typedTupleMagic       = "VRT1"
	typedTupleVersion     = 1
	typedTupleHeaderBytes = 8
	// MaxTypedTupleColumns caps columns per compiled VRT1 schema.
	MaxTypedTupleColumns = 1024
)

var (
	// ErrTypedTupleCorrupt reports malformed, truncated, or non-canonical VRT1 bytes.
	ErrTypedTupleCorrupt = errors.New("vibedb: corrupt VRT1 typed tuple")
	// ErrTypedTupleSchema reports an invalid or mismatched VRT1 schema.
	ErrTypedTupleSchema = errors.New("vibedb: invalid VRT1 typed tuple schema")
	// ErrTypedTupleType reports a column type mismatch during VRT1 encode or read.
	ErrTypedTupleType = errors.New("vibedb: VRT1 typed tuple column type mismatch")
)

// TypedColumnKind names a fixed-schema VRT1 column type.
type TypedColumnKind uint8

const (
	TypedColInvalid TypedColumnKind = iota
	TypedColInt64
	TypedColFloat64
	TypedColBool
	TypedColText
	TypedColTimestamp // int64 Unix nanoseconds
	TypedColUUID      // 16 raw bytes
)

// TypedColumnSpec describes one column in a VRT1 schema.
type TypedColumnSpec struct {
	Name string
	Kind TypedColumnKind
}

type typedColumnLayout struct {
	kind   TypedColumnKind
	offset uint32 // byte offset within fixed section (fixed kinds) or var-offset index (text)
	size   uint32 // fixed byte width; 0 for text
}

// TypedTupleSchema is the compiled, immutable, pointer-free (except the
// optional column name table) layout descriptor for VRT1 tuples.
type TypedTupleSchema struct {
	cols        []typedColumnLayout
	names       []string
	bitmapBytes int
	fixedStart  int
	fixedBytes  int
	varCount    int
	varOffStart int
	varDataOff  int
	stripe      *storeio.VRT1Schema
}

// TypedValue carries one column value for zero-JSON VRT1 encode/decode.
// Text borrows the caller's or source tuple's slice without copying.
type TypedValue struct {
	Int64 int64 // also holds Timestamp (UnixNano)
	Float float64
	UUID  [16]byte
	Text  []byte
	Kind  TypedColumnKind
	Bool  bool
	Null  bool
}

func typedFixedWidth(kind TypedColumnKind) (uint32, bool) {
	switch kind {
	case TypedColInt64, TypedColFloat64, TypedColTimestamp:
		return 8, true
	case TypedColBool:
		return 1, true
	case TypedColUUID:
		return 16, true
	case TypedColText:
		return 0, true
	default:
		return 0, false
	}
}

// CompileTypedTupleSchema precomputes fixed section offsets and variable-length
// directory indices once per table schema so encode, decode, and O(1)
// single-column projection run with zero allocations and zero JSON parsing.
func CompileTypedTupleSchema(specs []TypedColumnSpec) (*TypedTupleSchema, error) {
	if len(specs) == 0 || len(specs) > MaxTypedTupleColumns {
		return nil, fmt.Errorf("%w: column count %d out of [1,%d]", ErrTypedTupleSchema, len(specs), MaxTypedTupleColumns)
	}
	cols := make([]typedColumnLayout, len(specs))
	names := make([]string, len(specs))
	stripeSpecs := make([]storeio.VRT1ColumnSpec, len(specs))
	var fixedBytes uint32
	varCount := 0
	for i, spec := range specs {
		width, ok := typedFixedWidth(spec.Kind)
		if !ok {
			return nil, fmt.Errorf("%w: column %d has invalid kind %d", ErrTypedTupleSchema, i, spec.Kind)
		}
		names[i] = spec.Name
		stripeSpecs[i] = storeio.VRT1ColumnSpec{Name: spec.Name, Kind: storeio.VRT1ColumnKind(spec.Kind)}
		if spec.Kind == TypedColText {
			cols[i] = typedColumnLayout{kind: spec.Kind, offset: uint32(varCount)}
			varCount++
			continue
		}
		cols[i] = typedColumnLayout{kind: spec.Kind, offset: fixedBytes, size: width}
		fixedBytes += width
	}
	stripeSchema, err := storeio.CompileVRT1Schema(stripeSpecs)
	if err != nil {
		return nil, err
	}
	bitmapBytes := (len(specs) + 7) / 8
	fixedStart := typedTupleHeaderBytes + bitmapBytes
	varOffStart := fixedStart + int(fixedBytes)
	varDataOff := varOffStart + varCount*4
	return &TypedTupleSchema{
		cols:        cols,
		names:       names,
		bitmapBytes: bitmapBytes,
		fixedStart:  fixedStart,
		fixedBytes:  int(fixedBytes),
		varCount:    varCount,
		varOffStart: varOffStart,
		varDataOff:  varDataOff,
		stripe:      stripeSchema,
	}, nil
}

// ColumnCount returns the number of columns in the compiled schema.
func (s *TypedTupleSchema) ColumnCount() int {
	if s == nil {
		return 0
	}
	return len(s.cols)
}

// ColumnKind returns the kind of column col.
func (s *TypedTupleSchema) ColumnKind(col int) (TypedColumnKind, error) {
	if s == nil || col < 0 || col >= len(s.cols) {
		return TypedColInvalid, ErrTypedTupleSchema
	}
	return s.cols[col].kind, nil
}

// EncodeTypedTupleInto appends a canonical VRT1 binary tuple encoding of vals
// into dst using schema. Warm calls perform zero heap allocations.
func EncodeTypedTupleInto(dst []byte, schema *TypedTupleSchema, vals []TypedValue) ([]byte, error) {
	if schema == nil || len(vals) != len(schema.cols) {
		return nil, fmt.Errorf("%w: value count mismatch", ErrTypedTupleSchema)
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
	if need := start + total; need > cap(dst) {
		grown := make([]byte, start, need)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:start+total]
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

func validateTypedTupleHeader(schema *TypedTupleSchema, src []byte) error {
	if schema == nil {
		return ErrTypedTupleSchema
	}
	if len(src) < schema.varDataOff {
		return fmt.Errorf("%w: truncated tuple (%d < %d)", ErrTypedTupleCorrupt, len(src), schema.varDataOff)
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
	if int(binary.LittleEndian.Uint16(src[6:8])) != len(schema.cols) {
		return fmt.Errorf("%w: column count mismatch", ErrTypedTupleCorrupt)
	}
	if rem := len(schema.cols) & 7; rem != 0 {
		lastByte := src[typedTupleHeaderBytes+schema.bitmapBytes-1]
		if (lastByte >> rem) != 0 {
			return fmt.Errorf("%w: non-zero unused NULL bitmap bits", ErrTypedTupleCorrupt)
		}
	}
	return nil
}

// ValidateTypedTuple performs full canonical fail-closed validation on src.
func ValidateTypedTuple(schema *TypedTupleSchema, src []byte) error {
	if err := validateTypedTupleHeader(schema, src); err != nil {
		return err
	}
	bitmap := src[typedTupleHeaderBytes:schema.fixedStart]
	fixed := src[schema.fixedStart:schema.varOffStart]
	varOff := src[schema.varOffStart:schema.varDataOff]
	varLen := uint32(len(src) - schema.varDataOff)

	var prev uint32
	for i := range schema.cols {
		c := schema.cols[i]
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
	if err := validateTypedTupleHeader(schema, src); err != nil {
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
	if err := validateTypedTupleHeader(schema, src); err != nil {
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
	if err := validateTypedTupleHeader(schema, src); err != nil {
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
	if err := validateTypedTupleHeader(schema, src); err != nil {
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
	if err := validateTypedTupleHeader(schema, src); err != nil {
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
	if err := validateTypedTupleHeader(schema, src); err != nil {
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

// StripeSchema returns the compiled internal/storeio VRS1 schema backing s.
func (s *TypedTupleSchema) StripeSchema() *storeio.VRT1Schema {
	if s == nil {
		return nil
	}
	return s.stripe
}

// TypedTupleStripeScratch owns reusable column-transpose and codec buffers so
// bridging a batch of VRT1 tuples into a compressed VRS1 columnar stripe
// allocates zero bytes warm.
type TypedTupleStripeScratch struct {
	inputs []storeio.VRT1ColumnInput
	nulls  [][]byte
	ints   [][]int64
	floats [][]float64
	bools  [][]bool
	texts  [][][]byte
	uuids  [][][16]byte
	stripe storeio.VRT1StripeScratch
}

func (sc *TypedTupleStripeScratch) ensure(schema *TypedTupleSchema, rows int) {
	ncols := len(schema.cols)
	if cap(sc.inputs) < ncols {
		sc.inputs = make([]storeio.VRT1ColumnInput, ncols)
		sc.nulls = make([][]byte, ncols)
		sc.ints = make([][]int64, ncols)
		sc.floats = make([][]float64, ncols)
		sc.bools = make([][]bool, ncols)
		sc.texts = make([][][]byte, ncols)
		sc.uuids = make([][][16]byte, ncols)
	} else {
		sc.inputs = sc.inputs[:ncols]
		sc.nulls = sc.nulls[:ncols]
		sc.ints = sc.ints[:ncols]
		sc.floats = sc.floats[:ncols]
		sc.bools = sc.bools[:ncols]
		sc.texts = sc.texts[:ncols]
		sc.uuids = sc.uuids[:ncols]
	}
	nb := (rows + 7) / 8
	for i, c := range schema.cols {
		if cap(sc.nulls[i]) < nb {
			sc.nulls[i] = make([]byte, nb)
		} else {
			sc.nulls[i] = sc.nulls[i][:nb]
			clear(sc.nulls[i])
		}
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			if cap(sc.ints[i]) < rows {
				sc.ints[i] = make([]int64, rows)
			} else {
				sc.ints[i] = sc.ints[i][:rows]
			}
			sc.inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColumnKind(c.kind), Nulls: sc.nulls[i], Ints: sc.ints[i]}
		case TypedColFloat64:
			if cap(sc.floats[i]) < rows {
				sc.floats[i] = make([]float64, rows)
			} else {
				sc.floats[i] = sc.floats[i][:rows]
			}
			sc.inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColFloat64, Nulls: sc.nulls[i], Floats: sc.floats[i]}
		case TypedColBool:
			if cap(sc.bools[i]) < rows {
				sc.bools[i] = make([]bool, rows)
			} else {
				sc.bools[i] = sc.bools[i][:rows]
			}
			sc.inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColBool, Nulls: sc.nulls[i], Bools: sc.bools[i]}
		case TypedColText:
			if cap(sc.texts[i]) < rows {
				sc.texts[i] = make([][]byte, rows)
			} else {
				sc.texts[i] = sc.texts[i][:rows]
			}
			sc.inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColText, Nulls: sc.nulls[i], Texts: sc.texts[i]}
		case TypedColUUID:
			if cap(sc.uuids[i]) < rows {
				sc.uuids[i] = make([][16]byte, rows)
			} else {
				sc.uuids[i] = sc.uuids[i][:rows]
			}
			sc.inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColUUID, Nulls: sc.nulls[i], UUIDs: sc.uuids[i]}
		}
	}
}

// EncodeTypedTuplesToStripeInto transposes a batch of canonical VRT1 tuples
// directly into a CRC32C-verified, columnar-compressed storeio VRS1 stripe with
// zero JSON formatting or parsing and zero warm allocations.
func EncodeTypedTuplesToStripeInto(
	dst []byte,
	schema *TypedTupleSchema,
	tuples [][]byte,
	scratch *TypedTupleStripeScratch,
) ([]byte, error) {
	if schema == nil || schema.stripe == nil {
		return nil, ErrTypedTupleSchema
	}
	if scratch == nil {
		scratch = &TypedTupleStripeScratch{}
	}
	rows := len(tuples)
	scratch.ensure(schema, rows)
	for r, src := range tuples {
		if err := validateTypedTupleHeader(schema, src); err != nil {
			return nil, err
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
			if isNull {
				scratch.nulls[i][r>>3] |= 1 << (uint(r) & 7)
			}
			if c.kind == TypedColText {
				end := binary.LittleEndian.Uint32(varOff[int(c.offset)*4:])
				if end < prev || end > varLen {
					return nil, fmt.Errorf("%w: invalid text offset at row %d col %d", ErrTypedTupleCorrupt, r, i)
				}
				if isNull {
					if end != prev {
						return nil, fmt.Errorf("%w: non-empty NULL text at row %d col %d", ErrTypedTupleCorrupt, r, i)
					}
					scratch.texts[i][r] = nil
				} else {
					scratch.texts[i][r] = varData[prev:end]
				}
				prev = end
				continue
			}
			slot := fixed[c.offset : c.offset+c.size]
			if isNull {
				for _, b := range slot {
					if b != 0 {
						return nil, fmt.Errorf("%w: non-zero NULL fixed slot at row %d col %d", ErrTypedTupleCorrupt, r, i)
					}
				}
				continue
			}
			switch c.kind {
			case TypedColInt64, TypedColTimestamp:
				scratch.ints[i][r] = int64(binary.LittleEndian.Uint64(slot))
			case TypedColFloat64:
				scratch.floats[i][r] = math.Float64frombits(binary.LittleEndian.Uint64(slot))
			case TypedColBool:
				if slot[0] > 1 {
					return nil, fmt.Errorf("%w: invalid bool byte %d at row %d col %d", ErrTypedTupleCorrupt, slot[0], r, i)
				}
				scratch.bools[i][r] = slot[0] == 1
			case TypedColUUID:
				copy(scratch.uuids[i][r][:], slot)
			}
		}
		if prev != varLen {
			return nil, fmt.Errorf("%w: trailing payload bytes at row %d", ErrTypedTupleCorrupt, r)
		}
	}
	return storeio.EncodeCompactVRT1StripeInto(dst, schema.stripe, rows, scratch.inputs, &scratch.stripe)
}

// OpenTypedTupleStripe validates and opens a VRS1 stripe against schema.
func OpenTypedTupleStripe(src []byte, schema *TypedTupleSchema) (storeio.CompactVRT1Stripe, error) {
	if schema == nil || schema.stripe == nil {
		return storeio.CompactVRT1Stripe{}, ErrTypedTupleSchema
	}
	return storeio.OpenCompactVRT1Stripe(src, schema.stripe)
}
