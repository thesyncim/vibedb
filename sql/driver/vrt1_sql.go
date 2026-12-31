package driver

import (
	"errors"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/orderedkey"
	"github.com/thesyncim/vibemem/memlife"
	"github.com/thesyncim/vibemem/scratchlease"
)

// compileSQLTypedTupleSchema derives a VRT1 TypedTupleSchema for an eligible
// fixed-schema non-columnar SQL table. Tables with JSON/JSONB, OBJECT/ARRAY,
// NUMERIC/DECIMAL/MONEY, nested paths, or mixed union types cleanly return
// (nil, false) and remain on the JSON storage path.
const typedTupleRequiredCaps = TableCapHasSchema | TableCapNotMatView | TableCapPopulated

func (meta *tableMeta) compileTypedColumnSchema(strictFloat bool) (schema *durable.TypedTupleSchema, pkCol int, names []string, ok bool) {
	if meta == nil || !meta.tableCaps().Has(typedTupleRequiredCaps) ||
		len(meta.PrimaryKeys) > 1 || meta.Schema == nil || len(meta.Schema.Fields) > durable.MaxTypedTupleColumns {
		return nil, -1, nil, false
	}
	specs := make([]durable.TypedColumnSpec, 0, len(meta.Schema.Fields))
	names = make([]string, 0, len(meta.Schema.Fields))
	pkCol = -1
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		name := strings.TrimPrefix(f.Path, "/")
		if name == "" || strings.Contains(name, "/") || strings.Contains(name, "~") || f.ExactNumeric {
			return nil, -1, nil, false
		}
		var fold foldBuffer
		sqlTypeUpper := fold.upper(strings.TrimSpace(f.SQLType))
		if sqlTypeUpper == "JSON" || sqlTypeUpper == "JSONB" {
			return nil, -1, nil, false
		}
		mask := store.SchemaType(f.Types) &^ store.SchemaNull
		var kind durable.TypedColumnKind
		switch mask {
		case store.SchemaInteger:
			kind = durable.TypedColInt64
		case store.SchemaNumber, store.SchemaNumber | store.SchemaInteger:
			if strictFloat {
				switch sqlTypeUpper {
				case "FLOAT", "FLOAT4", "FLOAT8", "REAL", "DOUBLE", "DOUBLE PRECISION":
				default:
					// Bare SQL NUMBER holds arbitrary/exact >2^53 integers; stay on JSON.
					return nil, -1, nil, false
				}
			}
			kind = durable.TypedColFloat64
		case store.SchemaBool:
			kind = durable.TypedColBool
		case store.SchemaString:
			kind = durable.TypedColText
		default:
			if sqlTypeUpper == "TSVECTOR" {
				kind = durable.TypedColText
			} else {
				return nil, -1, nil, false
			}
		}
		if meta.PrimaryKey != "" && f.Path == meta.PrimaryKey && kind == durable.TypedColInt64 {
			pkCol = i
		}
		specs = append(specs, durable.TypedColumnSpec{Name: name, Kind: kind, NotNull: f.Required})
		names = append(names, name)
	}
	compiled, err := durable.CompileTypedTupleSchema(specs)
	if err != nil {
		return nil, -1, nil, false
	}
	return compiled, pkCol, names, true
}

func (meta *tableMeta) compileSQLTypedTupleSchema() (*durable.TypedTupleSchema, bool) {
	schema, _, _, ok := meta.compileTypedColumnSchema(true)
	return schema, ok
}

// attachSQLTypedTupleSchema compiles and attaches an immutable VRT1 schema to
// t.collection when t is an eligible fixed-schema table.
func (t *table) attachSQLTypedTupleSchema() *durable.TypedTupleSchema {
	if t == nil || t.collection == nil || t.isColumnar() {
		return nil
	}
	schema, ok := t.meta.compileSQLTypedTupleSchema()
	if !ok {
		schema = nil // also drops the layout the table derived on its own
	}
	t.collection.SetTypedTupleSchema(schema)
	return schema
}

// typedRowEncoder turns JSON rows into binary rows. It keeps its buffers, so a
// warm encoder does not allocate.
type typedRowEncoder struct {
	entries []vibejson.IndexEntry
	vals    []durable.TypedValue
	text    []byte // unescaped strings of the current row
	rows    []byte
	seeds   []typedSeed
	row     [128]byte // first small tuple, borrowed through the synchronous Put
}

// typedSeed locates one encoded row in typedRowEncoder.rows.
type typedSeed struct {
	key        []byte
	start, end int
}

// At most eight encoders survive between statements. Each owner releases
// after the last synchronous put, on success or error.
var typedRowEncoders scratchlease.Pool[typedRowEncoder]

func acquireTypedRowEncoder() *typedRowEncoder {
	if e := typedRowEncoders.Get(); e != nil {
		return e
	}
	return &typedRowEncoder{entries: make([]vibejson.IndexEntry, jsonIndexPoolDefaultCap)}
}

func (e *typedRowEncoder) release() {
	// Values borrow text and seeds borrow keys. Clear the full high-water
	// ranges because a failed row may have shortened either slice.
	e.vals = memlife.ResetSlice(e.vals[:cap(e.vals)], 1024)
	e.seeds = memlife.ResetSlice(e.seeds[:cap(e.seeds)], maxRetainedInsertSeeds)
	e.rows = memlife.ReuseBytes(e.rows, maxRetainedFlatInsertBuf)
	e.text = memlife.ReuseBytes(e.text, maxRetainedFlatInsertBuf)
	if cap(e.entries) <= jsonIndexPoolMaxCap {
		typedRowEncoders.Put(e)
	}
}

// append encodes the flat JSON row doc after dst. ok is false when a value does
// not fit its column exactly, and the caller then stores doc as it is. dst must
// not hold doc.
func (e *typedRowEncoder) append(dst []byte, schema *durable.TypedTupleSchema, doc []byte) ([]byte, bool) {
	if schema == nil || len(doc) == 0 {
		return dst, false
	}
	if durable.IsTypedTuple(doc) {
		return append(dst, doc...), true
	}
	index, err := vibejson.BuildIndex(doc, e.entries)
	if errors.Is(err, jsondoc.ErrIndexFull) {
		need, sizeErr := vibejson.RequiredIndexEntries(doc)
		if sizeErr != nil {
			return dst, false
		}
		e.entries = make([]vibejson.IndexEntry, need)
		index, err = vibejson.BuildIndex(doc, e.entries)
	}
	if err != nil {
		return dst, false
	}
	root := index.Root()
	if root.Kind() != jsondoc.Object {
		return dst, false
	}
	ncols := schema.ColumnCount()
	// Values borrow text only until EncodeTypedTupleInto returns. Small
	// rows need no pooled value slots, even on a newly acquired encoder.
	var local [4]durable.TypedValue
	vals := local[:]
	if ncols > len(local) {
		e.vals = slices.Grow(e.vals[:0], ncols)[:ncols]
		vals = e.vals
	}
	vals = vals[:ncols]
	e.text = e.text[:0]
	for ci := range ncols {
		kind, kerr := schema.ColumnKind(ci)
		if kerr != nil {
			return dst, false
		}
		vals[ci] = durable.TypedValue{Kind: kind, Null: true}
	}
	it, isObj := root.ObjectIter()
	if !isObj {
		return dst, false
	}
	for {
		keyNode, node, ok := it.Next()
		if !ok {
			break
		}
		var idx int
		if kb, clean := keyNode.StringBytes(); clean {
			idx = schema.ColumnIndexBytes(kb)
		} else {
			start := len(e.text)
			var uok bool
			if e.text, uok = keyNode.AppendText(e.text); !uok {
				return dst, false
			}
			idx = schema.ColumnIndexBytes(e.text[start:])
		}
		if idx < 0 {
			return dst, false
		}
		if node.Kind() == jsondoc.Null {
			vals[idx].Null = true
			continue
		}
		switch vals[idx].Kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			if node.Kind() != jsondoc.Number {
				return dst, false
			}
			v, vok := node.Int64()
			if !vok {
				return dst, false
			}
			vals[idx].Int64 = v
			vals[idx].Null = false
		case durable.TypedColFloat64:
			if node.Kind() != jsondoc.Number {
				return dst, false
			}
			f, fok := node.Float64()
			if !fok {
				return dst, false
			}
			vals[idx].Float = f
			vals[idx].Null = false
		case durable.TypedColBool:
			if node.Kind() != jsondoc.Bool {
				return dst, false
			}
			b, bok := node.Bool()
			if !bok {
				return dst, false
			}
			vals[idx].Bool = b
			vals[idx].Null = false
		case durable.TypedColText:
			if node.Kind() != jsondoc.String {
				return dst, false
			}
			if raw, clean := node.StringBytes(); clean {
				vals[idx].Text = raw
			} else {
				// A later append may move e.text. This slice keeps the old one.
				start := len(e.text)
				var uok bool
				if e.text, uok = node.AppendText(e.text); !uok {
					return dst, false
				}
				vals[idx].Text = e.text[start:]
			}
			vals[idx].Null = false
		default:
			return dst, false
		}
	}
	out, err := durable.EncodeTypedTupleInto(dst, schema, vals)
	if err != nil {
		return dst, false
	}
	return out, true
}

// encodeSeeds encodes every seed, or reports false if one has no binary form.
// A single Put uses the original seed key and all of e.rows. Only a batch
// needs a separate directory, e.seeds, to address its individual tuples.
func (e *typedRowEncoder) encodeSeeds(schema *durable.TypedTupleSchema, seeds []seedDocument) bool {
	e.rows, e.seeds = e.rows[:0], e.seeds[:0]
	if len(seeds) == 1 {
		if cap(e.rows) == 0 {
			e.rows = e.row[:0]
		}
		var ok bool
		e.rows, ok = e.append(e.rows, schema, seeds[0].document)
		return ok
	}
	for i := range seeds {
		start := len(e.rows)
		var ok bool
		if e.rows, ok = e.append(e.rows, schema, seeds[i].document); !ok {
			return false
		}
		e.seeds = append(e.seeds, typedSeed{
			key: byteview.Bytes(seeds[i].key), start: start, end: len(e.rows),
		})
	}
	return true
}

// bindVRT1 caches schema column indices and kinds directly on plan so
// repeated single-row and batch inserts skip ColumnIndex string lookups.
func (plan *simpleInsertDirectPlan) bindVRT1(schema *durable.TypedTupleSchema, spec *simpleInsertSpec, primaryKey string) bool {
	if schema == nil || spec == nil || primaryKey == "" || primaryKey[0] != '/' {
		return false
	}
	ncols := schema.ColumnCount()
	if ncols <= 0 || ncols > simpleInsertMaxCols {
		return false
	}
	for ci := range ncols {
		kind, err := schema.ColumnKind(ci)
		if err != nil {
			return false
		}
		plan.vrtColKinds[ci] = kind
	}
	pkName := primaryKey[1:]
	pkIdx := -1
	for si := range spec.nCols {
		colIdx := schema.ColumnIndex(spec.cols[si])
		if colIdx < 0 {
			return false
		}
		plan.vrtColIdx[si] = colIdx
		if spec.cols[si] == pkName {
			pkIdx = si
		}
	}
	if pkIdx < 0 {
		return false
	}
	genIdx := -1
	if plan.hasGen {
		genIdx = schema.ColumnIndex(plan.genColName)
		if genIdx < 0 || plan.vrtColKinds[genIdx] != durable.TypedColText {
			return false
		}
	}
	plan.vrtColCount = ncols
	plan.vrtPKSpecIdx = pkIdx
	plan.vrtGenColIdx = genIdx
	plan.vrtSchema = schema
	return true
}

// encodeSimpleInsertVRT1 encodes a single-row simple INSERT literal directly
// into a pure VRT1 binary tuple and ordered primary key with zero JSON
// construction and zero heap allocations when warm.
func encodeSimpleInsertVRT1(
	docDst, keyDst []byte,
	schema *durable.TypedTupleSchema,
	spec *simpleInsertSpec,
	plan *simpleInsertDirectPlan,
	tsvFmt []byte,
	primaryKey string,
) (doc []byte, key []byte, ok bool) {
	if schema == nil || spec == nil || plan == nil {
		return nil, nil, false
	}
	if plan.vrtSchema != schema {
		if !plan.bindVRT1(schema, spec, primaryKey) {
			return nil, nil, false
		}
	}
	ncols := plan.vrtColCount
	var vals [simpleInsertMaxCols]durable.TypedValue
	for ci := range ncols {
		vals[ci] = durable.TypedValue{Kind: plan.vrtColKinds[ci], Null: true}
	}
	pkSpecIdx := plan.vrtPKSpecIdx
	for si := range spec.nCols {
		colIdx := plan.vrtColIdx[si]
		lit := &spec.values[si]
		if lit.kind == simpleInsertLitInt {
			if vals[colIdx].Kind != durable.TypedColInt64 && vals[colIdx].Kind != durable.TypedColTimestamp {
				return nil, nil, false
			}
			vals[colIdx].Int64 = lit.i64
			vals[colIdx].Null = false
			if si == pkSpecIdx {
				keyDst = orderedkey.AppendInt64Ascending(keyDst[:0], lit.i64)
			}
		} else {
			if vals[colIdx].Kind != durable.TypedColText {
				return nil, nil, false
			}
			vals[colIdx].Text = byteview.Bytes(lit.text)
			vals[colIdx].Null = false
			if si == pkSpecIdx {
				keyDst, _ = orderedkey.AppendString(keyDst[:0], byteview.Bytes(lit.text), orderedkey.Ascending)
			}
		}
	}
	if plan.hasGen {
		genIdx := plan.vrtGenColIdx
		vals[genIdx].Text = tsvFmt
		vals[genIdx].Null = false
	}
	enc, err := durable.EncodeTypedTupleInto(docDst[:0], schema, vals[:ncols])
	if err != nil {
		return nil, nil, false
	}
	return enc, keyDst, true
}
