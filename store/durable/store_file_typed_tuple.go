package durable

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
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
	// NotNull makes ValidateTuple reject a tuple that holds NULL here.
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
	if err := schema.validateHeader(dst); err != nil {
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
	if err := schema.validateHeader(src); err != nil {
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
