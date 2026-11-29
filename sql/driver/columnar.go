package driver

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// buildColumnarLayout derives the deterministic physical "VCSB" column specs
// and query.ColumnarSchema from a table's declared schema metadata.
func buildColumnarLayout(meta *tableMeta) ([]columnbatch.ColSpec, *query.ColumnarSchema, error) {
	if meta == nil || !meta.Columnar {
		return nil, nil, nil
	}
	if meta.Schema == nil || len(meta.Schema.Fields) == 0 {
		return nil, nil, errors.New("vibedb: USING columnar requires a table with declared typed columns")
	}
	specs := make([]columnbatch.ColSpec, 0, len(meta.Schema.Fields))
	names := make([]string, 0, len(meta.Schema.Fields))
	for _, field := range meta.Schema.Fields {
		name, ok := columnarFieldName(field.Path)
		if !ok {
			return nil, nil, fmt.Errorf(
				"vibedb: USING columnar requires top-level columns, got %q", field.Path,
			)
		}
		colType := columnarTypeForMask(store.SchemaType(field.Types))
		if field.ExactNumeric && (store.SchemaType(field.Types)&store.SchemaNumber) != 0 {
			// NUMERIC / DECIMAL / MONEY columns carry arbitrary-precision decimal
			// semantics; storing them as float64 would silently round values beyond
			// 53 bits of significand and strip trailing decimal scale.
			colType = columnbatch.TypeDynamic
		}
		specs = append(specs, columnbatch.ColSpec{
			Name: name,
			Type: colType,
		})
		names = append(names, name)
	}
	return specs, &query.ColumnarSchema{Columns: names}, nil
}

func columnarFieldName(path string) (string, bool) {
	name := strings.TrimPrefix(path, "/")
	if name == "" || strings.Contains(name, "/") || strings.Contains(name, "~") {
		return "", false
	}
	return name, true
}

func columnarTypeForMask(mask store.SchemaType) columnbatch.ColType {
	nonNull := mask &^ store.SchemaNull
	switch nonNull {
	case store.SchemaInteger:
		return columnbatch.TypeInt64
	case store.SchemaNumber, store.SchemaNumber | store.SchemaInteger:
		return columnbatch.TypeFloat64
	case store.SchemaBool:
		return columnbatch.TypeBool
	case store.SchemaString:
		return columnbatch.TypeBytes
	default:
		// JSON, JSONB, OBJECT, ARRAY, or union types use TypeDynamic (byte arena).
		return columnbatch.TypeDynamic
	}
}

func (t *table) initColumnarLayout() error {
	if t == nil || t.meta == nil || !t.meta.Columnar {
		return nil
	}
	specs, schema, err := buildColumnarLayout(t.meta)
	if err != nil {
		return err
	}
	t.columnarCols = specs
	t.columnarSchema = schema
	return nil
}

func (t *table) isColumnar() bool {
	return t != nil && t.meta != nil && t.meta.Columnar
}

func putSeedsAtomicForTable(t *table, seeds []seedDocument) error {
	if t.isColumnar() {
		return putColumnarSeeds(t, t.collection, seeds)
	}
	return putSeedsAtomic(t.collection, seeds)
}

func deleteKeysAtomicForTable(t *table, keys []string) (int, error) {
	if len(keys) == 0 {
		return 0, nil
	}
	if t.isColumnar() {
		keyBytes := make([][]byte, len(keys))
		for i, k := range keys {
			keyBytes[i] = byteview.Bytes(k)
		}
		return t.collection.DeleteColumnarKeys(keyBytes)
	}
	if len(keys) == 1 {
		deleted, err := t.collection.Delete(byteview.Bytes(keys[0]))
		if err != nil {
			return 0, err
		}
		if deleted {
			return 1, nil
		}
		return 0, nil
	}
	err := t.collection.Update(func(batch *durable.WriteBatch) error {
		for _, key := range keys {
			if err := batch.Delete(byteview.Bytes(key)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return len(keys), nil
}

func rangeTableSnapshotRaw(
	t *table,
	snapshot *durable.Snapshot,
	maxKeyBytes int,
	fn func(key, doc []byte) error,
) error {
	if !t.isColumnar() {
		return snapshot.RangeRaw(fn)
	}
	return scanColumnarSnapshotDocs(snapshot, func(doc []byte) error {
		key, err := tableDocumentKey(t, doc, maxKeyBytes)
		if err != nil {
			return err
		}
		return fn(byteview.Bytes(key), doc)
	})
}

func snapshotAppendRawForTable(t *table, snapshot *durable.Snapshot, dst []byte, key []byte) ([]byte, bool, error) {
	if t.isColumnar() {
		return getColumnarRowJSONFromSnapshot(dst, snapshot, key)
	}
	return snapshot.AppendRaw(dst, key)
}

func collectionContainsKeyForTable(t *table, key []byte) (bool, error) {
	if t.isColumnar() {
		return hasColumnarKeyInCollection(t.collection, key)
	}
	return t.collection.ContainsKey(key)
}

func snapshotContainsKeyForTable(t *table, snapshot *durable.Snapshot, key []byte) (bool, error) {
	if t.isColumnar() {
		return hasColumnarKeyInSnapshot(snapshot, key)
	}
	return snapshot.ContainsKey(key)
}

// putColumnarSeeds writes a slice of seedDocuments into collection using
// PutColumnarBatch in bounded chunks.
func putColumnarSeeds(t *table, collection *durable.Collection, seeds []seedDocument) error {
	if len(seeds) == 0 {
		return nil
	}
	keys := make([][]byte, len(seeds))
	docs := make([][]byte, len(seeds))
	for i := range seeds {
		keys[i] = byteview.Bytes(seeds[i].key)
		docs[i] = seeds[i].document
	}
	return putColumnarDocsToCollection(t, collection, keys, docs)
}

// putColumnarDocs encodes validated JSON documents into typed "VCSB" columnar
// batches and writes them to t.collection via PutColumnarBatch in bounded
// chunks of at most columnbatch.MaxBatchRows.
func putColumnarDocs(t *table, keys [][]byte, docs [][]byte) error {
	return putColumnarDocsToCollection(t, t.collection, keys, docs)
}

func putColumnarDocsToCollection(t *table, collection *durable.Collection, keys [][]byte, docs [][]byte) error {
	if len(keys) != len(docs) {
		return fmt.Errorf("vibedb: columnar put keys=%d docs=%d mismatch", len(keys), len(docs))
	}
	if len(keys) == 0 {
		return nil
	}
	if len(t.columnarCols) == 0 {
		if err := t.initColumnarLayout(); err != nil {
			return err
		}
	}

	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)

	var textBuf []byte

	for start := 0; start < len(docs); start += columnbatch.MaxBatchRows {
		end := start + columnbatch.MaxBatchRows
		if end > len(docs) {
			end = len(docs)
		}
		n := end - start
		batch.ResetSchema(t.columnarCols...)

		for i := start; i < end; i++ {
			idx, poolBuf, err := buildPooledJSONIndex(docs[i])
			if err != nil {
				return fmt.Errorf("vibedb: parse columnar row: %w", err)
			}
			root := idx.Root()
			if root.Kind() != document.Object {
				releasePooledJSONIndex(poolBuf)
				return errors.New("vibedb: columnar row must be a JSON object")
			}
			for ci, spec := range t.columnarCols {
				node, ok := root.Get(spec.Name)
				if !ok {
					appendNullToColumn(&batch.Cols[ci])
					continue
				}
				textBuf, err = appendNodeToColumn(&batch.Cols[ci], node, textBuf[:0])
				if err != nil {
					releasePooledJSONIndex(poolBuf)
					return err
				}
			}
			releasePooledJSONIndex(poolBuf)
		}
		batch.Rows = n
		if err := collection.PutColumnarBatch(keys[start:end], batch); err != nil {
			return err
		}
	}
	return nil
}

func appendNullToColumn(col *columnbatch.Column) {
	if col.Type == columnbatch.TypeDynamic {
		col.AppendDynamicNull()
		return
	}
	col.AppendNull()
}

func appendNodeToColumn(col *columnbatch.Column, node vibejson.Node, textBuf []byte) ([]byte, error) {
	if node.Kind() == document.Null {
		appendNullToColumn(col)
		return textBuf, nil
	}
	switch col.Type {
	case columnbatch.TypeInt64:
		if node.Kind() != document.Number {
			return textBuf, fmt.Errorf("vibedb: columnar int64 column %q got non-number", col.Name)
		}
		v, ok := node.Int64()
		if !ok {
			return textBuf, fmt.Errorf("vibedb: columnar int64 column %q value out of int64 range", col.Name)
		}
		col.AppendInt64(v)
	case columnbatch.TypeFloat64:
		if node.Kind() != document.Number {
			return textBuf, fmt.Errorf("vibedb: columnar float64 column %q got non-number", col.Name)
		}
		f, ok := node.Float64()
		if !ok {
			return textBuf, fmt.Errorf("vibedb: columnar float64 column %q value out of float64 range", col.Name)
		}
		col.AppendFloat64(f)
	case columnbatch.TypeBool:
		if node.Kind() != document.Bool {
			return textBuf, fmt.Errorf("vibedb: columnar bool column %q got non-bool", col.Name)
		}
		b, ok := node.Bool()
		if !ok {
			return textBuf, fmt.Errorf("vibedb: columnar bool column %q invalid bool", col.Name)
		}
		col.AppendBool(b)
	case columnbatch.TypeBytes:
		if node.Kind() != document.String {
			return textBuf, fmt.Errorf("vibedb: columnar string column %q got non-string", col.Name)
		}
		if raw, clean := node.StringBytes(); clean {
			col.AppendBytes(raw)
			return textBuf, nil
		}
		var ok bool
		textBuf, ok = node.AppendText(textBuf[:0])
		if !ok {
			return textBuf, fmt.Errorf("vibedb: columnar string column %q decode failed", col.Name)
		}
		col.AppendBytes(textBuf)
	case columnbatch.TypeDynamic:
		col.AppendDynamicJSON(node.Raw().Src)
	default:
		return textBuf, fmt.Errorf("vibedb: unsupported columnar type %v", col.Type)
	}
	return textBuf, nil
}

// getColumnarRowJSONFromCollection performs a point lookup on a "VCSB"
// collection and appends the matched row encoded as a compact JSON object to dst.
func getColumnarRowJSONFromCollection(dst []byte, col *durable.Collection, key []byte) ([]byte, bool, error) {
	if col == nil {
		return dst, false, nil
	}
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	found, err := col.GetColumnarInto(key, nil, batch)
	if err != nil {
		return dst, false, err
	}
	if !found || batch.Rows == 0 {
		return dst, false, nil
	}
	return appendColumnarBatchRowJSON(dst, batch, 0), true, nil
}

// getColumnarRowJSONFromSnapshot performs a snapshot-isolated point lookup on
// a "VCSB" snapshot and appends the matched row encoded as JSON to dst.
func getColumnarRowJSONFromSnapshot(dst []byte, snap *durable.Snapshot, key []byte) ([]byte, bool, error) {
	if snap == nil {
		return dst, false, nil
	}
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	found, err := snap.GetColumnarInto(key, nil, batch)
	if err != nil {
		return dst, false, err
	}
	if !found || batch.Rows == 0 {
		return dst, false, nil
	}
	return appendColumnarBatchRowJSON(dst, batch, 0), true, nil
}

// hasColumnarKeyInCollection checks whether key exists in a "VCSB" collection
// without decoding any column payload (0 columns projected!).
func hasColumnarKeyInCollection(col *durable.Collection, key []byte) (bool, error) {
	if col == nil {
		return false, nil
	}
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	return col.GetColumnarInto(key, []int{}, batch)
}

// hasColumnarKeyInSnapshot checks whether key exists in a "VCSB" snapshot
// without decoding any column payload.
func hasColumnarKeyInSnapshot(snap *durable.Snapshot, key []byte) (bool, error) {
	if snap == nil {
		return false, nil
	}
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	return snap.GetColumnarInto(key, []int{}, batch)
}

// scanColumnarSnapshotDocs streams every row of a "VCSB" snapshot as compact
// JSON bytes (used for UPDATE/DELETE matching, UNIQUE checks, and dirty overlays).
func scanColumnarSnapshotDocs(snap *durable.Snapshot, fn func(doc []byte) error) error {
	if snap == nil || snap.Len() == 0 {
		return nil
	}
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	var rowBuf []byte
	return snap.ScanColumnarInto(nil, batch, func(b *columnbatch.Batch) error {
		for row := 0; row < b.Rows; row++ {
			rowBuf = appendColumnarBatchRowJSON(rowBuf[:0], b, row)
			if err := fn(rowBuf); err != nil {
				return err
			}
		}
		return nil
	})
}

// materializeColumnarOverlayInto populates seg with the merged view of a "VCSB"
// snapshot and uncommitted transaction writes in state.
func materializeColumnarOverlayInto(seg *store.Segment, state *txTable) error {
	seg.Reset()
	if state.snapshot != nil && state.snapshot.Len() > 0 {
		err := scanColumnarSnapshotDocs(state.snapshot, func(doc []byte) error {
			key, keyErr := tableDocumentKey(state.incarnation, doc, state.limits.MaxKeyBytes)
			if keyErr != nil {
				return keyErr
			}
			val, present, shadowed := state.Lookup(byteview.Bytes(key))
			if shadowed {
				if !present {
					return nil
				}
				_, err := seg.Append(val)
				return err
			}
			_, err := seg.Append(doc)
			return err
		})
		if err != nil {
			return err
		}
	}
	return state.RangeInserts(func(doc []byte) error {
		_, err := seg.Append(doc)
		return err
	})
}

func commitColumnarTxTable(table *table, state *txTable) error {
	var putKeys [][]byte
	var putDocs [][]byte
	var delKeys [][]byte
	for _, key := range state.order {
		mutation, ok := state.pending[key]
		if !ok {
			continue
		}
		if mutation.remove {
			if !mutation.existed {
				continue
			}
			delKeys = append(delKeys, byteview.Bytes(key))
		} else {
			putKeys = append(putKeys, byteview.Bytes(key))
			putDocs = append(putDocs, mutation.document)
		}
	}
	if len(delKeys) > 0 {
		if _, err := table.collection.DeleteColumnarKeys(delKeys); err != nil {
			return err
		}
	}
	if len(putKeys) > 0 {
		if err := putColumnarDocs(table, putKeys, putDocs); err != nil {
			return err
		}
	}
	return nil
}

// appendColumnarBatchRowJSON encodes one row of a columnbatch.Batch as compact
// JSON without using encoding/json.
func appendColumnarBatchRowJSON(dst []byte, b *columnbatch.Batch, row int) []byte {
	dst = append(dst, '{')
	for ci := range b.Cols {
		col := &b.Cols[ci]
		if ci > 0 {
			dst = append(dst, ',')
		}
		dst = appendColumnarJSONString(dst, byteview.Bytes(col.Name))
		dst = append(dst, ':')
		if col.IsNull(row) {
			dst = append(dst, "null"...)
			continue
		}
		switch col.Type {
		case columnbatch.TypeInt64:
			dst = strconv.AppendInt(dst, col.I64[row], 10)
		case columnbatch.TypeFloat64:
			f := col.F64[row]
			if math.IsNaN(f) || math.IsInf(f, 0) {
				dst = append(dst, "null"...)
			} else {
				dst = appendColumnarFloat64JSON(dst, f)
			}
		case columnbatch.TypeBool:
			if col.Bool(row) {
				dst = append(dst, "true"...)
			} else {
				dst = append(dst, "false"...)
			}
		case columnbatch.TypeDecimal:
			dst = appendColumnarScaledInt64(dst, col.I64[row], int(col.Scale))
		case columnbatch.TypeBytes:
			dst = appendColumnarJSONString(dst, col.Bytes(row))
		case columnbatch.TypeDynamic:
			kind := columnbatch.DynamicKind(col.Kinds[row])
			word := col.Words[row]
			switch kind {
			case columnbatch.DynNull:
				dst = append(dst, "null"...)
			case columnbatch.DynBool:
				if word != 0 {
					dst = append(dst, "true"...)
				} else {
					dst = append(dst, "false"...)
				}
			case columnbatch.DynInt64:
				dst = strconv.AppendInt(dst, int64(word), 10)
			case columnbatch.DynFloat64:
				f := math.Float64frombits(word)
				if math.IsNaN(f) || math.IsInf(f, 0) {
					dst = append(dst, "null"...)
				} else {
					dst = strconv.AppendFloat(dst, f, 'g', -1, 64)
				}
			case columnbatch.DynBytes:
				off, length := columnbatch.UnpackRef(word)
				dst = appendColumnarJSONString(dst, col.Arena[off:off+length])
			case columnbatch.DynJSON:
				off, length := columnbatch.UnpackRef(word)
				raw := col.Arena[off : off+length]
				if len(raw) == 0 {
					dst = append(dst, "null"...)
				} else {
					dst = append(dst, raw...)
				}
			default:
				dst = append(dst, "null"...)
			}
		default:
			dst = append(dst, "null"...)
		}
	}
	dst = append(dst, '}')
	return dst
}

func appendColumnarFloat64JSON(dst []byte, f float64) []byte {
	start := len(dst)
	dst = strconv.AppendFloat(dst, f, 'g', -1, 64)
	for i := start; i < len(dst); i++ {
		if dst[i] == '.' || dst[i] == 'e' || dst[i] == 'E' {
			return dst
		}
	}
	return append(dst, '.', '0')
}

func appendColumnarScaledInt64(dst []byte, v int64, scale int) []byte {
	if scale <= 0 {
		return strconv.AppendInt(dst, v, 10)
	}
	if v < 0 {
		dst = append(dst, '-')
		v = -v
	}
	var digits [24]byte
	s := strconv.AppendUint(digits[:0], uint64(v), 10)
	if len(s) <= scale {
		dst = append(dst, '0', '.')
		for i := 0; i < scale-len(s); i++ {
			dst = append(dst, '0')
		}
		return append(dst, s...)
	}
	split := len(s) - scale
	dst = append(dst, s[:split]...)
	dst = append(dst, '.')
	return append(dst, s[split:]...)
}

func appendColumnarJSONString(dst []byte, raw []byte) []byte {
	dst = append(dst, '"')
	for _, c := range raw {
		switch c {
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
			if c < 0x20 {
				const hex = "0123456789abcdef"
				dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xf])
			} else {
				dst = append(dst, c)
			}
		}
	}
	dst = append(dst, '"')
	return dst
}
