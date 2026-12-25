package driver

import (
	"errors"
	"strings"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// compileSQLTypedTupleSchema derives a VRT1 TypedTupleSchema for an eligible
// fixed-schema non-columnar SQL table. Tables with JSON/JSONB, OBJECT/ARRAY,
// NUMERIC/DECIMAL/MONEY, nested paths, or mixed union types cleanly return
// (nil, false) and remain on the JSON storage path.
func compileSQLTypedTupleSchema(meta *tableMeta) (*durable.TypedTupleSchema, bool) {
	if meta == nil || !meta.tableCaps().Has(TableCapVRS1Eligible) {
		return nil, false
	}
	specs := make([]durable.TypedColumnSpec, 0, len(meta.Schema.Fields))
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		name := strings.TrimPrefix(f.Path, "/")
		if name == "" || strings.Contains(name, "/") || strings.Contains(name, "~") {
			return nil, false
		}
		if f.ExactNumeric {
			return nil, false
		}
		sqlTypeUpper := strings.ToUpper(strings.TrimSpace(f.SQLType))
		if sqlTypeUpper == "JSON" || sqlTypeUpper == "JSONB" {
			return nil, false
		}
		mask := store.SchemaType(f.Types) &^ store.SchemaNull
		var kind durable.TypedColumnKind
		switch mask {
		case store.SchemaInteger:
			kind = durable.TypedColInt64
		case store.SchemaNumber, store.SchemaNumber | store.SchemaInteger:
			switch sqlTypeUpper {
			case "FLOAT", "FLOAT4", "FLOAT8", "REAL", "DOUBLE", "DOUBLE PRECISION":
				kind = durable.TypedColFloat64
			default:
				// Bare SQL NUMBER holds arbitrary/exact >2^53 integers; stay on JSON.
				return nil, false
			}
		case store.SchemaBool:
			kind = durable.TypedColBool
		case store.SchemaString:
			kind = durable.TypedColText
		default:
			if sqlTypeUpper == "TSVECTOR" {
				kind = durable.TypedColText
			} else {
				return nil, false
			}
		}
		specs = append(specs, durable.TypedColumnSpec{Name: name, Kind: kind, NotNull: f.Required})
	}
	compiled, err := durable.CompileTypedTupleSchema(specs)
	if err != nil {
		return nil, false
	}
	return compiled, true
}

// attachSQLTypedTupleSchema compiles and attaches an immutable VRT1 schema to
// t.collection when t is an eligible fixed-schema table.
func attachSQLTypedTupleSchema(t *table) *durable.TypedTupleSchema {
	if t == nil || t.collection == nil || t.isColumnar() {
		return nil
	}
	schema, ok := compileSQLTypedTupleSchema(t.meta)
	if !ok {
		return nil
	}
	t.collection.SetTypedTupleSchema(schema)
	return schema
}

// decodeVRT1IfNeeded converts raw VRT1 binary tuple bytes into canonical JSON
// into dst when a generic JSON-expecting boundary encounters a VRT1 row.
// Returns raw unchanged with zero overhead for ordinary JSON rows.
func decodeVRT1IfNeeded(dst []byte, schema *durable.TypedTupleSchema, raw []byte) ([]byte, error) {
	if schema == nil || !durable.IsTypedTuple(raw) {
		return raw, nil
	}
	return durable.AppendVRT1AsCanonicalJSON(dst[:0], schema, raw)
}

// encodeJSONDocToVRT1 converts a canonical flat JSON row document into a pure
// VRT1 binary tuple using schema. Returns (nil, false) on any non-matching
// value so callers fail closed cleanly.
func encodeJSONDocToVRT1(dst []byte, schema *durable.TypedTupleSchema, doc []byte) ([]byte, bool) {
	if schema == nil || len(doc) == 0 || durable.IsTypedTuple(doc) {
		return doc, durable.IsTypedTuple(doc)
	}
	var parsedIdx [32]vibejson.IndexEntry
	jidx, err := vibejson.BuildIndex(doc, parsedIdx[:])
	var root vibejson.Node
	if errors.Is(err, jsondoc.ErrIndexFull) {
		parsed, parseErr := vibejson.ParseOptions(doc, vibejson.Options{ZeroCopy: true})
		if parseErr != nil {
			return nil, false
		}
		root = parsed.Node()
	} else if err != nil {
		return nil, false
	} else {
		root = jidx.Root()
	}
	if root.Kind() != jsondoc.Object {
		return nil, false
	}
	ncols := schema.ColumnCount()
	var stackVals [32]durable.TypedValue
	var vals []durable.TypedValue
	if ncols <= len(stackVals) {
		vals = stackVals[:ncols]
	} else {
		vals = make([]durable.TypedValue, ncols)
	}
	var unescBuf []byte
	for ci := range ncols {
		kind, kerr := schema.ColumnKind(ci)
		if kerr != nil {
			return nil, false
		}
		vals[ci] = durable.TypedValue{Kind: kind, Null: true}
	}
	it, isObj := root.ObjectIter()
	if !isObj {
		return nil, false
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
			var uok bool
			unescBuf, uok = keyNode.AppendText(unescBuf[:0])
			if !uok {
				return nil, false
			}
			idx = schema.ColumnIndexBytes(unescBuf)
		}
		if idx < 0 {
			return nil, false
		}
		if node.Kind() == jsondoc.Null {
			vals[idx].Null = true
			continue
		}
		switch vals[idx].Kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			if node.Kind() != jsondoc.Number {
				return nil, false
			}
			v, vok := node.Int64()
			if !vok {
				return nil, false
			}
			vals[idx].Int64 = v
			vals[idx].Null = false
		case durable.TypedColFloat64:
			if node.Kind() != jsondoc.Number {
				return nil, false
			}
			f, fok := node.Float64()
			if !fok {
				return nil, false
			}
			vals[idx].Float = f
			vals[idx].Null = false
		case durable.TypedColBool:
			if node.Kind() != jsondoc.Bool {
				return nil, false
			}
			b, bok := node.Bool()
			if !bok {
				return nil, false
			}
			vals[idx].Bool = b
			vals[idx].Null = false
		case durable.TypedColText:
			if node.Kind() != jsondoc.String {
				return nil, false
			}
			if raw, clean := node.StringBytes(); clean {
				vals[idx].Text = raw
			} else {
				var uok bool
				unescBuf, uok = node.AppendText(unescBuf[:0])
				if !uok {
					return nil, false
				}
				vals[idx].Text = append([]byte(nil), unescBuf...)
			}
			vals[idx].Null = false
		default:
			return nil, false
		}
	}
	out, err := durable.EncodeTypedTupleInto(dst[:0], schema, vals)
	if err != nil {
		return nil, false
	}
	return out, true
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
	if schema == nil || spec == nil || plan == nil || primaryKey == "" || primaryKey[0] != '/' {
		return nil, nil, false
	}
	ncols := schema.ColumnCount()
	if ncols <= 0 || ncols > simpleInsertMaxCols {
		return nil, nil, false
	}
	var vals [simpleInsertMaxCols]durable.TypedValue
	for ci := range ncols {
		kind, err := schema.ColumnKind(ci)
		if err != nil {
			return nil, nil, false
		}
		vals[ci] = durable.TypedValue{Kind: kind, Null: true}
	}
	pkName := primaryKey[1:]
	hasPK := false
	for si := range spec.nCols {
		colIdx := schema.ColumnIndex(spec.cols[si])
		if colIdx < 0 {
			return nil, nil, false
		}
		lit := &spec.values[si]
		if lit.kind == simpleInsertLitInt {
			if vals[colIdx].Kind != durable.TypedColInt64 && vals[colIdx].Kind != durable.TypedColTimestamp {
				return nil, nil, false
			}
			vals[colIdx].Int64 = lit.i64
			vals[colIdx].Null = false
			if spec.cols[si] == pkName {
				keyDst = orderedkey.AppendInt64Ascending(keyDst[:0], lit.i64)
				hasPK = true
			}
		} else {
			if vals[colIdx].Kind != durable.TypedColText {
				return nil, nil, false
			}
			vals[colIdx].Text = byteview.Bytes(lit.text)
			vals[colIdx].Null = false
			if spec.cols[si] == pkName {
				keyDst, _ = orderedkey.AppendString(keyDst[:0], byteview.Bytes(lit.text), orderedkey.Ascending)
				hasPK = true
			}
		}
	}
	if !hasPK {
		return nil, nil, false
	}
	if plan.hasGen {
		genIdx := schema.ColumnIndex(plan.genColName)
		if genIdx < 0 || vals[genIdx].Kind != durable.TypedColText {
			return nil, nil, false
		}
		vals[genIdx].Text = tsvFmt
		vals[genIdx].Null = false
	}
	enc, err := durable.EncodeTypedTupleInto(docDst[:0], schema, vals[:ncols])
	if err != nil {
		return nil, nil, false
	}
	return enc, keyDst, true
}
