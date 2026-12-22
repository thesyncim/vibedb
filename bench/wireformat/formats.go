package wireformat

import (
	"bytes"
	"io"
	"time"

	"github.com/ClickHouse/ch-go/compress"
	"github.com/ClickHouse/ch-go/proto"
	"github.com/apache/arrow/go/v15/arrow"
	"github.com/apache/arrow/go/v15/arrow/array"
	"github.com/apache/arrow/go/v15/arrow/decimal128"
	"github.com/apache/arrow/go/v15/arrow/ipc"
	"github.com/apache/arrow/go/v15/arrow/memory"
)

// ---------------------------------------------------------------- Arrow IPC

func arrowType(kind string) arrow.DataType {
	switch kind {
	case "int":
		return arrow.PrimitiveTypes.Int64
	case "decimal2":
		return &arrow.Decimal128Type{Precision: 18, Scale: 2}
	case "timestamp":
		return arrow.FixedWidthTypes.Timestamp_s
	case "bool":
		return arrow.FixedWidthTypes.Boolean
	case "lowtext":
		return &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int16, ValueType: arrow.BinaryTypes.String}
	default:
		return arrow.BinaryTypes.String
	}
}

// ArrowSchema is the shape's Arrow schema.
func ArrowSchema(cols []Column) *arrow.Schema {
	fields := make([]arrow.Field, len(cols))
	for i, c := range cols {
		fields[i] = arrow.Field{Name: "c" + string(rune('a'+i)), Type: arrowType(c.Kind), Nullable: true}
	}
	return arrow.NewSchema(fields, nil)
}

// ArrowEncoder writes one record batch per call as a complete IPC stream
// (schema, dictionaries, batch). It reuses its builders.
type ArrowEncoder struct {
	mem     memory.Allocator
	schema  *arrow.Schema
	builder *array.RecordBuilder
	opts    []ipc.Option
	out     bytes.Buffer
	stream  *ipc.Writer
}

// NewArrowEncoder returns an encoder; codec is "", "lz4", or "zstd".
func NewArrowEncoder(cols []Column, codec string) *ArrowEncoder {
	mem := memory.NewGoAllocator()
	schema := ArrowSchema(cols)
	opts := []ipc.Option{ipc.WithSchema(schema), ipc.WithAllocator(mem), ipc.WithDictionaryDeltas(true)}
	switch codec {
	case "lz4":
		opts = append(opts, ipc.WithLZ4())
	case "zstd":
		opts = append(opts, ipc.WithZstd())
	}
	return &ArrowEncoder{mem: mem, schema: schema, builder: array.NewRecordBuilder(mem, schema), opts: opts}
}

// Encode returns the IPC stream bytes for cols, valid until the next call.
func (e *ArrowEncoder) Encode(cols []Column) []byte {
	e.out.Reset()
	e.Append(cols)
	return e.Finish()
}

// Append writes cols as the next record batch of the stream. A dictionary is
// sent once and extended by deltas.
func (e *ArrowEncoder) Append(cols []Column) {
	if e.stream == nil {
		e.stream = ipc.NewWriter(&e.out, e.opts...)
	}
	for i, c := range cols {
		fb := e.builder.Field(i)
		for r, ok := range c.Valid {
			if !ok {
				fb.AppendNull()
				continue
			}
			switch b := fb.(type) {
			case *array.Int64Builder:
				b.Append(c.Ints[r])
			case *array.Decimal128Builder:
				b.Append(decimal128.FromI64(c.Ints[r]))
			case *array.TimestampBuilder:
				b.Append(arrow.Timestamp(c.Ints[r]))
			case *array.BooleanBuilder:
				b.Append(c.Bools[r])
			case *array.BinaryDictionaryBuilder:
				_ = b.AppendString(c.Strs[r])
			case *array.StringBuilder:
				b.Append(c.Strs[r])
			}
		}
	}
	rec := e.builder.NewRecord()
	defer rec.Release()
	if err := e.stream.Write(rec); err != nil {
		panic(err)
	}
}

// Finish closes the stream and returns its bytes.
func (e *ArrowEncoder) Finish() []byte {
	if err := e.stream.Close(); err != nil {
		panic(err)
	}
	e.stream = nil
	return e.out.Bytes()
}

// ArrowDecode reads the stream and touches every value: integers summed,
// string bytes counted. It returns the checksum so the work is not elided.
func ArrowDecode(mem memory.Allocator, src []byte) int64 {
	r, err := ipc.NewReader(bytes.NewReader(src), ipc.WithAllocator(mem))
	if err != nil {
		panic(err)
	}
	defer r.Release()
	var sum int64
	for r.Next() {
		rec := r.Record()
		for _, col := range rec.Columns() {
			sum += touchArrow(col)
		}
	}
	if err := r.Err(); err != nil && err != io.EOF {
		panic(err)
	}
	return sum
}

func touchArrow(col arrow.Array) int64 {
	var sum int64
	switch a := col.(type) {
	case *array.Int64:
		for i, v := range a.Int64Values() {
			if a.IsValid(i) {
				sum += v
			}
		}
	case *array.Decimal128:
		for i := 0; i < a.Len(); i++ {
			if a.IsValid(i) {
				sum += int64(a.Value(i).LowBits())
			}
		}
	case *array.Timestamp:
		for i, v := range a.TimestampValues() {
			if a.IsValid(i) {
				sum += int64(v)
			}
		}
	case *array.Boolean:
		for i := 0; i < a.Len(); i++ {
			if a.IsValid(i) && a.Value(i) {
				sum++
			}
		}
	case *array.String:
		for i := 0; i < a.Len(); i++ {
			if a.IsValid(i) {
				sum += int64(len(a.Value(i)))
			}
		}
	case *array.Dictionary:
		dict := a.Dictionary().(*array.String)
		for i := 0; i < a.Len(); i++ {
			if a.IsValid(i) {
				sum += int64(len(dict.Value(a.GetValueIndex(i))))
			}
		}
	}
	return sum
}

// --------------------------------------------------------- ClickHouse Native

// CHEncoder builds ClickHouse Native columns and compresses the block with
// the ClickHouse block codec (LZ4 or ZSTD, checksummed frames), as a server
// sends a data block.
type CHEncoder struct {
	cols []proto.Column
	buf  proto.Buffer
	w    *compress.Writer
}

func hasNull(c Column) bool {
	for _, ok := range c.Valid {
		if !ok {
			return true
		}
	}
	return false
}

// chColumn picks the column a ClickHouse schema would declare: Nullable
// only when the data has a NULL, LowCardinality for few distinct strings.
func chColumn(c Column) proto.Column {
	nullable := hasNull(c)
	switch c.Kind {
	case "int":
		if nullable {
			return proto.NewColNullable[int64](new(proto.ColInt64))
		}
		return new(proto.ColInt64)
	case "decimal2":
		if nullable {
			return proto.NewColNullable[proto.Decimal64](new(proto.ColDecimal64))
		}
		return new(proto.ColDecimal64)
	case "timestamp":
		if nullable {
			return proto.NewColNullable[time.Time](new(proto.ColDateTime))
		}
		return new(proto.ColDateTime)
	case "bool":
		if nullable {
			return proto.NewColNullable[bool](new(proto.ColBool))
		}
		return new(proto.ColBool)
	case "lowtext":
		if nullable {
			panic("nullable lowtext")
		}
		return proto.NewLowCardinality[string](new(proto.ColStr))
	default:
		if nullable {
			return proto.NewColNullable[string](new(proto.ColStr))
		}
		return new(proto.ColStr)
	}
}

// NewCHEncoder returns an encoder; method is compress.LZ4 or compress.ZSTD.
func NewCHEncoder(cols []Column, method compress.Method) *CHEncoder {
	e := &CHEncoder{w: compress.NewWriter(compress.LevelZero, method)}
	for _, c := range cols {
		e.cols = append(e.cols, chColumn(c))
	}
	return e
}

// Encode returns the compressed block, valid until the next call.
func (e *CHEncoder) Encode(cols []Column) []byte {
	e.buf.Reset()
	for i, c := range cols {
		col := e.cols[i]
		col.(proto.Resettable).Reset()
		appendCH(col, c)
		if p, ok := col.(proto.Preparable); ok {
			if err := p.Prepare(); err != nil {
				panic(err)
			}
		}
		if st, ok := col.(proto.StateEncoder); ok {
			st.EncodeState(&e.buf)
		}
		col.EncodeColumn(&e.buf)
	}
	if err := e.w.Compress(e.buf.Buf); err != nil {
		panic(err)
	}
	return e.w.Data
}

func appendCH(col proto.Column, c Column) {
	switch x := col.(type) {
	case *proto.ColInt64:
		x.AppendArr(c.Ints)
	case *proto.ColNullable[int64]:
		for r, ok := range c.Valid {
			x.Append(proto.Nullable[int64]{Value: c.Ints[r], Set: ok})
		}
	case *proto.ColDecimal64:
		for _, v := range c.Ints {
			x.Append(proto.Decimal64(v))
		}
	case *proto.ColNullable[proto.Decimal64]:
		for r, ok := range c.Valid {
			x.Append(proto.Nullable[proto.Decimal64]{Value: proto.Decimal64(c.Ints[r]), Set: ok})
		}
	case *proto.ColDateTime:
		for _, v := range c.Ints {
			x.AppendRaw(proto.DateTime(v))
		}
	case *proto.ColNullable[time.Time]:
		for r, ok := range c.Valid {
			x.Append(proto.Nullable[time.Time]{Value: time.Unix(c.Ints[r], 0), Set: ok})
		}
	case *proto.ColBool:
		x.AppendArr(c.Bools)
	case *proto.ColNullable[bool]:
		for r, ok := range c.Valid {
			x.Append(proto.Nullable[bool]{Value: c.Bools[r], Set: ok})
		}
	case *proto.ColStr:
		for _, v := range c.Strs {
			x.Append(v)
		}
	case *proto.ColNullable[string]:
		for r, ok := range c.Valid {
			v := ""
			if ok {
				v = c.Strs[r]
			}
			x.Append(proto.Nullable[string]{Value: v, Set: ok})
		}
	case *proto.ColLowCardinality[string]:
		for _, v := range c.Strs {
			x.Append(v)
		}
	default:
		panic("unsupported ClickHouse column")
	}
}

// CHDecoder decompresses and decodes blocks into reusable columns.
type CHDecoder struct {
	cols []proto.Column
	src  bytes.Reader
	r    *proto.Reader
}

// NewCHDecoder returns a decoder for the shape's columns.
func NewCHDecoder(cols []Column) *CHDecoder {
	d := &CHDecoder{}
	for _, c := range cols {
		d.cols = append(d.cols, chColumn(c))
	}
	d.r = proto.NewReader(compress.NewReader(&d.src))
	return d
}

// Decode reads one block of rows rows and touches every value.
func (d *CHDecoder) Decode(src []byte, rows int) int64 {
	d.src.Reset(src)
	d.r = proto.NewReader(compress.NewReader(&d.src))
	var sum int64
	for _, col := range d.cols {
		col.Reset()
		if st, ok := col.(proto.StateDecoder); ok {
			if err := st.DecodeState(d.r); err != nil {
				panic(err)
			}
		}
		if err := col.DecodeColumn(d.r, rows); err != nil {
			panic(err)
		}
		sum += touchCH(col, rows)
	}
	return sum
}

func touchCH(col proto.Column, rows int) int64 {
	var sum int64
	switch x := col.(type) {
	case *proto.ColInt64:
		for _, v := range *x {
			sum += v
		}
	case *proto.ColNullable[int64]:
		for i := 0; i < rows; i++ {
			if v := x.Row(i); v.Set {
				sum += v.Value
			}
		}
	case *proto.ColDecimal64:
		for _, v := range *x {
			sum += int64(v)
		}
	case *proto.ColNullable[proto.Decimal64]:
		for i := 0; i < rows; i++ {
			if v := x.Row(i); v.Set {
				sum += int64(v.Value)
			}
		}
	case *proto.ColDateTime:
		for _, v := range x.Data {
			sum += int64(v)
		}
	case *proto.ColNullable[time.Time]:
		for i := 0; i < rows; i++ {
			if v := x.Row(i); v.Set {
				sum += v.Value.Unix()
			}
		}
	case *proto.ColBool:
		for _, v := range *x {
			if v {
				sum++
			}
		}
	case *proto.ColNullable[bool]:
		for i := 0; i < rows; i++ {
			if v := x.Row(i); v.Set && v.Value {
				sum++
			}
		}
	case *proto.ColStr:
		for i := 0; i < rows; i++ {
			sum += int64(len(x.RowBytes(i)))
		}
	case *proto.ColNullable[string]:
		for i := 0; i < rows; i++ {
			if v := x.Row(i); v.Set {
				sum += int64(len(v.Value))
			}
		}
	case *proto.ColLowCardinality[string]:
		for i := 0; i < rows; i++ {
			sum += int64(len(x.Row(i)))
		}
	}
	return sum
}
