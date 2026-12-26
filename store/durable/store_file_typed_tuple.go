package durable

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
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
	// NotNull makes ValidateTypedTuple reject a tuple that holds NULL here.
	NotNull bool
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
	jsonOrder   []int
	jsonKeyData []byte
	jsonKeyOffs []uint32
	notNull     []byte // same layout as the tuple NULL bitmap
	bitmapBytes int
	fixedStart  int
	fixedBytes  int
	varCount    int
	varOffStart int
	varDataOff  int
	stripe      *storeio.VRT1Schema
	decodeOnly  bool // derived from a table schema; see typedTupleSchemaFromCatalog
}

func (s *TypedTupleSchema) appendJSONKeyToken(dst []byte, col int) []byte {
	start := s.jsonKeyOffs[col]
	end := s.jsonKeyOffs[col+1]
	return append(dst, s.jsonKeyData[start:end]...)
}

// SetTypedTupleSchema attaches an immutable compiled VRT1 schema to c so
// VRT1-aware read, write, delta-patch, and VRS1-transpose paths operate
// directly on binary tuples while AppendRaw converts transparently to JSON.
// Passing nil detaches any previously registered schema.
//
// Until the first call the table uses the layout its persisted table schema
// implies, so a table opened without its SQL catalog, or one replaying its
// journal, still reads its binary rows. That layout never encodes new ones.
func (c *Table) SetTypedTupleSchema(schema *TypedTupleSchema) {
	if c == nil {
		return
	}
	c.typedTuples.Store(schema)
}

// TypedTupleSchema returns the compiled VRT1 schema attached to c, or nil.
func (c *Table) TypedTupleSchema() *TypedTupleSchema {
	if c == nil {
		return nil
	}
	return c.typedTuples.Load()
}

// ColumnIndex returns the zero-based column index matching name, or -1 if absent.
func (s *TypedTupleSchema) ColumnIndex(name string) int {
	if s == nil || len(name) == 0 {
		return -1
	}
	for i, n := range s.names {
		if n == name {
			return i
		}
	}
	return -1
}

// ColumnIndexBytes returns the zero-based column index matching name without
// allocating a string conversion.
func (s *TypedTupleSchema) ColumnIndexBytes(name []byte) int {
	if s == nil || len(name) == 0 {
		return -1
	}
	for i, n := range s.names {
		if len(n) == len(name) && n == string(name) {
			return i
		}
	}
	return -1
}

// pathColumn returns the column a JSON pointer names, or -1 if it names none.
// Every column is a top-level scalar with an unescaped name.
func (s *TypedTupleSchema) pathColumn(path string) int {
	name, ok := strings.CutPrefix(path, "/")
	if !ok {
		return -1
	}
	return s.ColumnIndex(name)
}

// IsTypedTuple reports whether b begins with the canonical 4-byte VRT1 magic
// ("VRT1", 0x56 0x52 0x54 0x31), unambiguously distinct from canonical JSON '{' (0x7B).
func IsTypedTuple(b []byte) bool {
	return len(b) >= 4 &&
		b[0] == typedTupleMagic[0] &&
		b[1] == typedTupleMagic[1] &&
		b[2] == typedTupleMagic[2] &&
		b[3] == typedTupleMagic[3]
}

// ReadTypedTupleInt64 projects one non-null int64/timestamp column in O(1) with
// zero allocations. ok is false for invalid header, wrong kind, or out-of-range col.
func ReadTypedTupleInt64(b []byte, schema *TypedTupleSchema, colIdx int) (val int64, isNull bool, ok bool) {
	if schema == nil || colIdx < 0 || colIdx >= len(schema.cols) {
		return 0, false, false
	}
	if len(b) < schema.varDataOff || !IsTypedTuple(b) ||
		b[4] != typedTupleVersion || b[5] != 0 ||
		int(binary.LittleEndian.Uint16(b[6:8])) != len(schema.cols) {
		return 0, false, false
	}
	c := schema.cols[colIdx]
	if c.kind != TypedColInt64 && c.kind != TypedColTimestamp {
		return 0, false, false
	}
	if (b[typedTupleHeaderBytes+(colIdx>>3)] & (1 << (uint(colIdx) & 7))) != 0 {
		return 0, true, true
	}
	off := schema.fixedStart + int(c.offset)
	return int64(binary.LittleEndian.Uint64(b[off:])), false, true
}

// PatchTypedTupleInt64InPlace overwrites a non-null int64/timestamp column at
// its precomputed fixed offset in dst without shifting bytes or allocating.
// Returns patched=false with nil error when the target column is NULL.
func PatchTypedTupleInt64InPlace(dst []byte, schema *TypedTupleSchema, colIdx int, newVal int64) (bool, error) {
	if err := validateTypedTupleHeader(schema, dst); err != nil {
		return false, err
	}
	if colIdx < 0 || colIdx >= len(schema.cols) {
		return false, ErrTypedTupleSchema
	}
	c := schema.cols[colIdx]
	if c.kind != TypedColInt64 && c.kind != TypedColTimestamp {
		return false, ErrTypedTupleType
	}
	if (dst[typedTupleHeaderBytes+(colIdx>>3)] & (1 << (uint(colIdx) & 7))) != 0 {
		return false, nil
	}
	off := schema.fixedStart + int(c.offset)
	binary.LittleEndian.PutUint64(dst[off:], uint64(newVal))
	return true, nil
}

// AppendVRT1AsCanonicalJSON serializes a validated VRT1 binary tuple into
// canonical alphabetical-key JSON in dst. Warm calls allocate zero bytes.
func AppendVRT1AsCanonicalJSON(dst []byte, schema *TypedTupleSchema, src []byte) ([]byte, error) {
	if err := validateTypedTupleHeader(schema, src); err != nil {
		return dst, err
	}
	bitmap := src[typedTupleHeaderBytes:schema.fixedStart]
	fixed := src[schema.fixedStart:schema.varOffStart]
	varOff := src[schema.varOffStart:schema.varDataOff]
	varData := src[schema.varDataOff:]
	varLen := uint32(len(varData))

	dst = append(dst, '{')
	for pos, i := range schema.jsonOrder {
		if pos > 0 {
			dst = append(dst, ',')
		}
		dst = schema.appendJSONKeyToken(dst, i)
		c := schema.cols[i]
		isNull := (bitmap[i>>3] & (1 << (uint(i) & 7))) != 0
		if isNull {
			dst = append(dst, "null"...)
			continue
		}
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			dst = strconv.AppendInt(dst, int64(binary.LittleEndian.Uint64(fixed[c.offset:])), 10)
		case TypedColFloat64:
			f := math.Float64frombits(binary.LittleEndian.Uint64(fixed[c.offset:]))
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return dst, fmt.Errorf("%w: non-finite float64 at col %d", ErrTypedTupleCorrupt, i)
			}
			dst = pginput.AppendFloat8(dst, f)
		case TypedColBool:
			b := fixed[c.offset]
			if b > 1 {
				return dst, fmt.Errorf("%w: invalid bool byte %d at col %d", ErrTypedTupleCorrupt, b, i)
			}
			if b == 1 {
				dst = append(dst, "true"...)
			} else {
				dst = append(dst, "false"...)
			}
		case TypedColUUID:
			var hexBuf [36]byte
			slot := fixed[c.offset : c.offset+16]
			hex.Encode(hexBuf[0:8], slot[0:4])
			hexBuf[8] = '-'
			hex.Encode(hexBuf[9:13], slot[4:6])
			hexBuf[13] = '-'
			hex.Encode(hexBuf[14:18], slot[6:8])
			hexBuf[18] = '-'
			hex.Encode(hexBuf[19:23], slot[8:10])
			hexBuf[23] = '-'
			hex.Encode(hexBuf[24:36], slot[10:16])
			dst = append(dst, '"')
			dst = append(dst, hexBuf[:]...)
			dst = append(dst, '"')
		case TypedColText:
			varIdx := int(c.offset)
			var prev uint32
			if varIdx > 0 {
				prev = binary.LittleEndian.Uint32(varOff[(varIdx-1)*4:])
			}
			end := binary.LittleEndian.Uint32(varOff[varIdx*4:])
			if end < prev || end > varLen {
				return dst, fmt.Errorf("%w: invalid text offset at col %d", ErrTypedTupleCorrupt, i)
			}
			dst = appendJSONQuotedBytes(dst, varData[prev:end])
		default:
			return dst, fmt.Errorf("%w: unsupported kind %d", ErrTypedTupleType, c.kind)
		}
	}
	dst = append(dst, '}')
	return dst, nil
}

// AppendRowDocument appends one stored row to dst as a JSON document. row must
// not alias the spare capacity of dst.
func AppendRowDocument(dst []byte, schema *TypedTupleSchema, row []byte) ([]byte, error) {
	if IsTypedTuple(row) {
		return AppendVRT1AsCanonicalJSON(dst, schema, row)
	}
	return append(dst, row...), nil
}

// appendTypedDocument renders binary rows for the table's leaves, which store
// every row as columns of its document.
func (c *Table) appendTypedDocument(dst, row []byte) ([]byte, error) {
	return AppendVRT1AsCanonicalJSON(dst, c.TypedTupleSchema(), row)
}

// decodeRowTail rewrites the binary row at buf[start:] as its JSON form. The
// JSON is written after the row and moved down over it, so buf is the only
// memory the decode needs.
func decodeRowTail(buf []byte, start int, schema *TypedTupleSchema) ([]byte, error) {
	end := len(buf)
	if !IsTypedTuple(buf[start:]) {
		return buf, nil
	}
	out, err := AppendVRT1AsCanonicalJSON(buf, schema, buf[start:end])
	if err != nil {
		return buf[:start], err
	}
	return out[:start+copy(out[start:], out[end:])], nil
}

func appendJSONQuotedBytes(dst, s []byte) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b >= 0x20 && b != '"' && b != '\\' {
			continue
		}
		if i > start {
			dst = append(dst, s[start:i]...)
		}
		switch b {
		case '"':
			dst = append(dst, '\\', '"')
		case '\\':
			dst = append(dst, '\\', '\\')
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			const hexDigits = "0123456789abcdef"
			dst = append(dst, '\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0x0f])
		}
		start = i + 1
	}
	if start < len(s) {
		dst = append(dst, s[start:]...)
	}
	return append(dst, '"')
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
	notNull := make([]byte, bitmapBytes)
	jsonOrder := make([]int, len(specs))
	jsonKeyOffs := make([]uint32, len(specs)+1)
	jsonKeyData := make([]byte, 0, len(specs)*16)
	for i, spec := range specs {
		jsonOrder[i] = i
		if spec.NotNull {
			notNull[i>>3] |= 1 << (uint(i) & 7)
		}
		jsonKeyOffs[i] = uint32(len(jsonKeyData))
		jsonKeyData = append(appendJSONQuotedBytes(jsonKeyData, []byte(spec.Name)), ':')
	}
	jsonKeyOffs[len(specs)] = uint32(len(jsonKeyData))
	slices.SortFunc(jsonOrder, func(a, b int) int {
		return strings.Compare(names[a], names[b])
	})
	return &TypedTupleSchema{
		cols:        cols,
		names:       names,
		jsonOrder:   jsonOrder,
		jsonKeyData: jsonKeyData,
		jsonKeyOffs: jsonKeyOffs,
		notNull:     notNull,
		bitmapBytes: bitmapBytes,
		fixedStart:  fixedStart,
		fixedBytes:  int(fixedBytes),
		varCount:    varCount,
		varOffStart: varOffStart,
		varDataOff:  varDataOff,
		stripe:      stripeSchema,
	}, nil
}

// RowSchema returns the layout of the binary rows of a table that has schema,
// for code that receives the rows without their file. The layout only decodes.
// It returns nil when such a table has no binary rows.
func RowSchema(schema *store.Schema) *TypedTupleSchema {
	if schema == nil {
		return nil
	}
	layout, _ := typedTupleSchemaFromCatalog(pageCatalogSchema(schema.Definition()))
	return layout
}

// typedTupleSchemaFromCatalog rebuilds the row layout of a file's binary rows
// from its persisted table schema, for readers that hold only the file. The
// catalog keeps fields in the canonical order the rows were encoded in. A
// table whose numbers must stay exact never stores binary rows, so a number
// column of one that does is a float. The table schema alone cannot tell the
// two apart, so the result refuses to encode. ok is false when no binary layout
// exists.
func typedTupleSchemaFromCatalog(schema *storeio.PageCatalogSchema) (*TypedTupleSchema, bool) {
	if schema == nil {
		return nil, false
	}
	specs := make([]TypedColumnSpec, len(schema.Fields))
	for i, field := range schema.Fields {
		name, top := strings.CutPrefix(field.Path, "/")
		if !top || name == "" || strings.ContainsAny(name, "/~") {
			return nil, false
		}
		specs[i] = TypedColumnSpec{Name: name, NotNull: field.Required}
		switch store.SchemaType(field.Types) &^ store.SchemaNull {
		case store.SchemaInteger:
			specs[i].Kind = TypedColInt64
		case store.SchemaNumber, store.SchemaNumber | store.SchemaInteger:
			specs[i].Kind = TypedColFloat64
		case store.SchemaBool:
			specs[i].Kind = TypedColBool
		case store.SchemaString:
			specs[i].Kind = TypedColText
		default:
			return nil, false
		}
	}
	compiled, err := CompileTypedTupleSchema(specs)
	if err != nil {
		return nil, false
	}
	compiled.decodeOnly = true
	return compiled, true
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

// ValidateTypedTuple performs full canonical fail-closed validation on src,
// including the schema's NOT NULL columns.
func ValidateTypedTuple(schema *TypedTupleSchema, src []byte) error {
	if err := validateTypedTupleHeader(schema, src); err != nil {
		return err
	}
	bitmap := src[typedTupleHeaderBytes:schema.fixedStart]
	if err := schema.notNullViolation(bitmap); err != nil {
		return err
	}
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
	inputs     []storeio.VRT1ColumnInput
	nullArena  []byte
	nullStride int
	ints       [][]int64
	floats     [][]float64
	bools      [][]bool
	texts      [][][]byte
	uuids      [][][16]byte
	stripe     storeio.VRT1StripeScratch
}

func (sc *TypedTupleStripeScratch) ensure(schema *TypedTupleSchema, rows int) {
	ncols := len(schema.cols)
	if cap(sc.inputs) < ncols {
		sc.inputs = make([]storeio.VRT1ColumnInput, ncols)
		sc.ints = make([][]int64, ncols)
		sc.floats = make([][]float64, ncols)
		sc.bools = make([][]bool, ncols)
		sc.texts = make([][][]byte, ncols)
		sc.uuids = make([][][16]byte, ncols)
	} else {
		sc.inputs = sc.inputs[:ncols]
		sc.ints = sc.ints[:ncols]
		sc.floats = sc.floats[:ncols]
		sc.bools = sc.bools[:ncols]
		sc.texts = sc.texts[:ncols]
		sc.uuids = sc.uuids[:ncols]
	}
	nb := (rows + 7) / 8
	needNull := ncols * nb
	if cap(sc.nullArena) < needNull {
		sc.nullArena = make([]byte, needNull)
	} else {
		sc.nullArena = sc.nullArena[:needNull]
		clear(sc.nullArena)
	}
	sc.nullStride = nb
	for i, c := range schema.cols {
		nulls := sc.nullArena[i*nb : (i+1)*nb : (i+1)*nb]
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			if cap(sc.ints[i]) < rows {
				sc.ints[i] = make([]int64, rows)
			} else {
				sc.ints[i] = sc.ints[i][:rows]
			}
			sc.inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColumnKind(c.kind), Nulls: nulls, Ints: sc.ints[i]}
		case TypedColFloat64:
			if cap(sc.floats[i]) < rows {
				sc.floats[i] = make([]float64, rows)
			} else {
				sc.floats[i] = sc.floats[i][:rows]
			}
			sc.inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColFloat64, Nulls: nulls, Floats: sc.floats[i]}
		case TypedColBool:
			if cap(sc.bools[i]) < rows {
				sc.bools[i] = make([]bool, rows)
			} else {
				sc.bools[i] = sc.bools[i][:rows]
			}
			sc.inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColBool, Nulls: nulls, Bools: sc.bools[i]}
		case TypedColText:
			if cap(sc.texts[i]) < rows {
				sc.texts[i] = make([][]byte, rows)
			} else {
				sc.texts[i] = sc.texts[i][:rows]
			}
			sc.inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColText, Nulls: nulls, Texts: sc.texts[i]}
		case TypedColUUID:
			if cap(sc.uuids[i]) < rows {
				sc.uuids[i] = make([][16]byte, rows)
			} else {
				sc.uuids[i] = sc.uuids[i][:rows]
			}
			sc.inputs[i] = storeio.VRT1ColumnInput{Kind: storeio.VRT1ColUUID, Nulls: nulls, UUIDs: sc.uuids[i]}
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
				scIdx := i*scratch.nullStride + (r >> 3)
				scratch.nullArena[scIdx] |= 1 << (uint(r) & 7)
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

// appendVRT1ExactTerm builds a canonical exact secondary index key directly
// from a VRT1 binary tuple without parsing or formatting a full JSON document.
var (
	vrtNullJSON  = []byte("null")
	vrtTrueJSON  = []byte("true")
	vrtFalseJSON = []byte("false")
)

func appendVRT1ExactTerm(
	dst []byte,
	components []storeio.IndexTermComponent,
	exact *store.ExactIndex,
	schema *TypedTupleSchema,
	vrt []byte,
) ([]byte, bool, error) {
	return appendVRT1ExactTermWithMode(dst, components, exact, schema, vrt, false)
}

// appendVRT1ExactTermWithMode extracts an exact-index term directly from a
// validated VRT1 binary tuple without JSON round-tripping. When fullArity is
// true (UNIQUE constraint enforcement), any missing or NULL component exempts
// the row and returns present=false.
func appendVRT1ExactTermWithMode(
	dst []byte,
	_ []storeio.IndexTermComponent,
	exact *store.ExactIndex,
	schema *TypedTupleSchema,
	vrt []byte,
	fullArity bool,
) ([]byte, bool, error) {
	if err := validateTypedTupleHeader(schema, vrt); err != nil {
		return dst, false, err
	}
	// Keep components local so scratch does not escape through the caller's slice.
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	var scratch [512]byte
	used := 0
	n := 0
	bitmap := vrt[typedTupleHeaderBytes:schema.fixedStart]
	fixed := vrt[schema.fixedStart:schema.varOffStart]
	varOff := vrt[schema.varOffStart:schema.varDataOff]
	varData := vrt[schema.varDataOff:]
	varLen := uint32(len(varData))

	for i := 0; i < int(exact.N); i++ {
		path := exact.Paths[i].String()
		if len(path) < 2 || path[0] != '/' {
			if fullArity {
				return dst, false, nil
			}
			break
		}
		colName := path[1:]
		if strings.IndexByte(colName, '/') >= 0 || strings.IndexByte(colName, '~') >= 0 {
			if fullArity {
				return dst, false, nil
			}
			break
		}
		colIdx := schema.ColumnIndex(colName)
		if colIdx < 0 {
			if fullArity {
				return dst, false, nil
			}
			break
		}
		c := schema.cols[colIdx]
		if (bitmap[colIdx>>3] & (1 << (uint(colIdx) & 7))) != 0 {
			if fullArity {
				return dst, false, nil
			}
			components[i] = storeio.IndexTermComponent{
				Kind:      storeio.IndexTermNull,
				Direction: storeio.IndexTermAscending,
				JSON:      vrtNullJSON,
			}
			n = i + 1
			continue
		}
		start := used
		var kind storeio.IndexTermKind
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			val := int64(binary.LittleEndian.Uint64(fixed[c.offset:]))
			out := strconv.AppendInt(scratch[start:start], val, 10)
			if len(out) > len(scratch)-start {
				out = strconv.AppendInt(nil, val, 10)
				components[i] = storeio.IndexTermComponent{Kind: storeio.IndexTermNumber, Direction: storeio.IndexTermAscending, JSON: out}
			} else {
				used += len(out)
				components[i] = storeio.IndexTermComponent{Kind: storeio.IndexTermNumber, Direction: storeio.IndexTermAscending, JSON: scratch[start:used]}
			}
			n = i + 1
			continue
		case TypedColFloat64:
			f := math.Float64frombits(binary.LittleEndian.Uint64(fixed[c.offset:]))
			if math.IsNaN(f) || math.IsInf(f, 0) {
				break
			}
			out := strconv.AppendFloat(scratch[start:start], f, 'g', -1, 64)
			if len(out) > len(scratch)-start {
				out = strconv.AppendFloat(nil, f, 'g', -1, 64)
				components[i] = storeio.IndexTermComponent{Kind: storeio.IndexTermNumber, Direction: storeio.IndexTermAscending, JSON: out}
			} else {
				used += len(out)
				components[i] = storeio.IndexTermComponent{Kind: storeio.IndexTermNumber, Direction: storeio.IndexTermAscending, JSON: scratch[start:used]}
			}
			n = i + 1
			continue
		case TypedColBool:
			b := fixed[c.offset]
			if b > 1 {
				return dst, false, fmt.Errorf("%w: invalid bool byte %d at col %d", ErrTypedTupleCorrupt, b, colIdx)
			}
			if b == 1 {
				components[i] = storeio.IndexTermComponent{Kind: storeio.IndexTermBool, Direction: storeio.IndexTermAscending, JSON: vrtTrueJSON}
			} else {
				components[i] = storeio.IndexTermComponent{Kind: storeio.IndexTermBool, Direction: storeio.IndexTermAscending, JSON: vrtFalseJSON}
			}
			n = i + 1
			continue
		case TypedColUUID:
			var hexBuf [38]byte
			slot := fixed[c.offset : c.offset+16]
			hexBuf[0] = '"'
			hex.Encode(hexBuf[1:9], slot[0:4])
			hexBuf[9] = '-'
			hex.Encode(hexBuf[10:14], slot[4:6])
			hexBuf[14] = '-'
			hex.Encode(hexBuf[15:19], slot[6:8])
			hexBuf[19] = '-'
			hex.Encode(hexBuf[20:24], slot[8:10])
			hexBuf[24] = '-'
			hex.Encode(hexBuf[25:37], slot[10:16])
			hexBuf[37] = '"'
			var js []byte
			if len(scratch)-start >= len(hexBuf) {
				copy(scratch[start:], hexBuf[:])
				used += len(hexBuf)
				js = scratch[start:used]
			} else {
				js = append([]byte(nil), hexBuf[:]...)
			}
			components[i] = storeio.IndexTermComponent{Kind: storeio.IndexTermString, Direction: storeio.IndexTermAscending, JSON: js}
			n = i + 1
			continue
		case TypedColText:
			varIdx := int(c.offset)
			var prev uint32
			if varIdx > 0 {
				prev = binary.LittleEndian.Uint32(varOff[(varIdx-1)*4:])
			}
			end := binary.LittleEndian.Uint32(varOff[varIdx*4:])
			if end < prev || end > varLen {
				return dst, false, fmt.Errorf("%w: invalid text offset at col %d", ErrTypedTupleCorrupt, colIdx)
			}
			raw := varData[prev:end]
			kind = storeio.IndexTermString
			out := appendJSONQuotedBytes(scratch[start:start], raw)
			if len(out) <= len(scratch)-start {
				used += len(out)
				components[i] = storeio.IndexTermComponent{Kind: kind, Direction: storeio.IndexTermAscending, JSON: scratch[start:used]}
			} else {
				out = appendJSONQuotedBytes(nil, raw)
				components[i] = storeio.IndexTermComponent{Kind: kind, Direction: storeio.IndexTermAscending, JSON: out}
			}
			n = i + 1
			continue
		default:
			return dst, false, ErrTypedTupleType
		}
	}
	if n == 0 || (fullArity && n != int(exact.N)) {
		return dst, false, nil
	}
	key, ok := storeio.AppendIndexTermKey(dst, components[:n])
	if !ok {
		return dst, false, fmt.Errorf("%w: exact term exceeds ordered-primary bound", ErrPrimaryCutoverUnsupported)
	}
	return key, true, nil
}
