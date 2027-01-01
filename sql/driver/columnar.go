package driver

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/orderedkey"
	"github.com/thesyncim/vibemem/memlife"
	"slices"
)

const (
	// columnarMaxInsertRows is the maximum number of rows accepted in a single
	// multi-row INSERT ... VALUES statement against a USING columnar table.
	// Columnar writes commit directly to COW VCLF leaves rather than the
	// 64-document VCS1 recovery journal.
	columnarMaxInsertRows  = 65536
	columnarMaxInsertBytes = 64 << 20
)

// buildColumnarLayout derives the deterministic physical "VCLF" column specs
// and query.ColumnarSchema from a table's declared schema metadata.
func (meta *tableMeta) buildColumnarLayout() ([]columnbatch.ColSpec, *query.ColumnarSchema, error) {
	if meta == nil || !meta.Columnar {
		return nil, nil, nil
	}
	if meta.Schema == nil || len(meta.Schema.Fields) == 0 {
		return nil, nil, errors.New("vibedb: USING columnar requires a table with declared typed columns")
	}
	specs := make([]columnbatch.ColSpec, 0, len(meta.Schema.Fields))
	names := make([]string, 0, len(meta.Schema.Fields))
	types := make([]columnbatch.ColType, 0, len(meta.Schema.Fields))
	var sidecars []query.ColumnarSidecarKind
	for i, field := range meta.Schema.Fields {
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
		if colType == columnbatch.TypeBytes {
			var sk query.ColumnarSidecarKind
			switch kind, _ := classifyTypedSQLType(field.SQLType); kind {
			case typedDate:
				sk = query.ColumnarSidecarDate
			case typedTimestamp, typedTimestampTZ:
				sk = query.ColumnarSidecarTimestamp
			case typedUUID:
				sk = query.ColumnarSidecarUUID
			}
			if sk != query.ColumnarSidecarNone {
				if sidecars == nil {
					sidecars = make([]query.ColumnarSidecarKind, len(meta.Schema.Fields))
				}
				sidecars[i] = sk
			}
		}
		specs = append(specs, columnbatch.ColSpec{
			Name: name,
			Type: colType,
		})
		names = append(names, name)
		types = append(types, colType)
	}
	return specs, &query.ColumnarSchema{Columns: names, Types: types, Sidecars: sidecars}, nil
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
	specs, schema, err := t.meta.buildColumnarLayout()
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

func (t *table) putSeedsAtomic(seeds []seedDocument) error {
	if t.isColumnar() {
		return t.putColumnarSeeds(t.collection, seeds)
	}
	return putSeedsAtomic(t.collection, seeds)
}

func (t *table) deleteKeysAtomic(keys []string) (int, error) {
	if len(keys) == 0 {
		return 0, nil
	}
	if t.isColumnar() {
		keyBytes := make([][]byte, len(keys))
		for i, k := range keys {
			keyBytes[i] = byteview.Bytes(k)
		}
		return t.deleteColumnarRows(keyBytes)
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

func (t *table) forEachSnapshotRaw(fn func(key, doc []byte) error) error {
	if t == nil || t.collection == nil {
		return nil
	}
	limits, err := t.mutationLimits()
	if err != nil {
		return err
	}
	snap, err := t.collection.Snapshot()
	if err != nil {
		return err
	}
	defer snap.Close()
	return t.rangeSnapshotRaw(snap, limits.MaxKeyBytes, fn)
}

func (t *table) rangeSnapshotRaw(
	snapshot *durable.Snapshot,
	maxKeyBytes int,
	fn func(key, doc []byte) error,
) error {
	if !t.isColumnar() {
		vrtSchema := snapshot.TypedTupleSchema()
		if vrtSchema == nil {
			return snapshot.RangeRaw(fn)
		}
		var jsonBuf []byte
		return snapshot.RangeRaw(func(key, doc []byte) error {
			if durable.IsTypedTuple(doc) {
				var err error
				jsonBuf, err = durable.AppendVRT1AsCanonicalJSON(jsonBuf[:0], vrtSchema, doc)
				if err != nil {
					return err
				}
				return fn(key, jsonBuf)
			}
			return fn(key, doc)
		})
	}
	if snapshot == nil || snapshot.Len() == 0 {
		return nil
	}
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	var keys durable.ColumnarKeys
	defer keys.Reset()
	buf := columnarJournalBuffers.Get()
	defer columnarJournalBuffers.Put(buf)
	rowBuf := buf[:0]
	err := snapshot.ScanColumnarKeysInto(nil, batch, &keys, func(b *columnbatch.Batch) error {
		for row := range b.Rows {
			rowBuf = appendColumnarBatchRowJSON(rowBuf[:0], b, row)
			if err := fn(keys.Keys[row], rowBuf); err != nil {
				return err
			}
		}
		return nil
	})
	if errors.Is(err, durable.ErrColumnarLeafMismatch) {
		return snapshot.RangeDocuments(fn)
	}
	return err
}

func (t *table) snapshotAppendRaw(snapshot *durable.Snapshot, dst []byte, key []byte) ([]byte, bool, error) {
	if t.isColumnar() {
		return getColumnarRowJSONFromSnapshot(dst, snapshot, key)
	}
	return snapshot.AppendDocument(dst, key)
}

func (t *table) collectionContainsKey(key []byte) (bool, error) {
	if t.isColumnar() {
		return hasColumnarKeyInTable(t.collection, key)
	}
	return t.collection.ContainsKey(key)
}

func (t *table) snapshotContainsKey(snapshot *durable.Snapshot, key []byte) (bool, error) {
	if t.isColumnar() {
		return hasColumnarKeyInSnapshot(snapshot, key)
	}
	return snapshot.ContainsKey(key)
}

// putColumnarSeeds writes a slice of seedDocuments into table using
// PutColumnarBatch in bounded chunks.
func (t *table) putColumnarSeeds(collection *durable.Table, seeds []seedDocument) error {
	if len(seeds) == 0 {
		return nil
	}
	keys := make([][]byte, len(seeds))
	docs := make([][]byte, len(seeds))
	for i := range seeds {
		keys[i] = byteview.Bytes(seeds[i].key)
		docs[i] = seeds[i].document
	}
	return t.putColumnarDocsToStore(collection, keys, docs)
}

// putColumnarDocs encodes validated JSON documents into typed "VCLF" columnar
// batches and writes them to t.table via PutColumnarBatch in bounded
// chunks of at most columnbatch.MaxBatchRows.
func (t *table) putColumnarDocs(keys [][]byte, docs [][]byte) error {
	return t.putColumnarDocsToStore(t.collection, keys, docs)
}

func (t *table) putColumnarDocsToStore(collection *durable.Table, keys [][]byte, docs [][]byte) error {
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

	numBatches := (len(docs) + columnbatch.MaxBatchRows - 1) / columnbatch.MaxBatchRows
	var batchesArr [1]*columnbatch.Batch
	batches := batchesArr[:0]
	if numBatches > len(batchesArr) {
		batches = make([]*columnbatch.Batch, 0, numBatches)
	}
	defer func() {
		for _, b := range batches {
			columnbatch.PutBatch(b)
		}
	}()

	var textBuf []byte
	for start := 0; start < len(docs); start += columnbatch.MaxBatchRows {
		end := start + columnbatch.MaxBatchRows
		if end > len(docs) {
			end = len(docs)
		}
		batch := columnbatch.GetBatch()
		batches = append(batches, batch)
		batch.ResetSchema(t.columnarCols...)

		for i := start; i < end; i++ {
			idx, poolBuf, err := buildPooledJSONIndex(docs[i])
			if err != nil {
				return fmt.Errorf("vibedb: parse columnar row: %w", err)
			}
			if t.schema != nil {
				if err := t.schema.ValidateIndex(idx); err != nil {
					releasePooledJSONIndex(poolBuf)
					return err
				}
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
		batch.Rows = end - start
	}
	return t.writeColumnarRows(collection, keys, batches)
}

type rawBinaryKeys [][]byte

func (k rawBinaryKeys) Len() int             { return len(k) }
func (k rawBinaryKeys) Key(index int) []byte { return k[index] }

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
			if len(raw) > columnbatch.MaxCellLen {
				return textBuf, fmt.Errorf(
					"vibedb: columnar string column %q value of %d bytes exceeds the %d-byte cell limit: %w",
					col.Name, len(raw), columnbatch.MaxCellLen, durable.ErrDocumentTooLarge,
				)
			}
			col.AppendBytes(raw)
			return textBuf, nil
		}
		var ok bool
		textBuf, ok = node.AppendText(textBuf[:0])
		if !ok {
			return textBuf, fmt.Errorf("vibedb: columnar string column %q decode failed", col.Name)
		}
		if len(textBuf) > columnbatch.MaxCellLen {
			return textBuf, fmt.Errorf(
				"vibedb: columnar string column %q value of %d bytes exceeds the %d-byte cell limit: %w",
				col.Name, len(textBuf), columnbatch.MaxCellLen, durable.ErrDocumentTooLarge,
			)
		}
		col.AppendBytes(textBuf)
	case columnbatch.TypeDynamic:
		raw := node.Raw().Src
		if len(raw) > columnbatch.MaxCellLen {
			return textBuf, fmt.Errorf(
				"vibedb: columnar dynamic column %q value of %d bytes exceeds the %d-byte cell limit: %w",
				col.Name, len(raw), columnbatch.MaxCellLen, durable.ErrDocumentTooLarge,
			)
		}
		col.AppendDynamicJSON(raw)
	default:
		return textBuf, fmt.Errorf("vibedb: unsupported columnar type %v", col.Type)
	}
	return textBuf, nil
}

// columnarPointPlan is the shared projection-aware point lookup primitive for
// embedded SQL (stmt_point.go) and PostgreSQL wire execution
// (direct_read_columnar.go / direct_read_columnar_scan.go). It fetches ONLY
// the required columns into a reusable 1-row batch (0 allocs/op warm) with no
// JSON reconstruction and no full-table cache rebuild.
type columnarPointPlan struct {
	schema    *query.ColumnarSchema
	whereKey  string
	wherePos  int // index inside fetchCols (-1 when WHERE column is not requested)
	fetchCols []int
	projPos   []int
	projTypes []columnbatch.ColType
	allInt8   bool
	batch     columnbatch.Batch
}

func (p *columnarPointPlan) bind(schema *query.ColumnarSchema, whereKey string, projKeys []string) bool {
	if schema == nil || len(schema.Columns) == 0 || len(projKeys) == 0 {
		return false
	}
	if p.schema == schema && p.whereKey == whereKey && len(p.projPos) == len(projKeys) {
		return true
	}
	whereIdx := -1
	if whereKey != "" {
		whereIdx = schema.IndexOf(whereKey)
		if whereIdx < 0 || whereIdx >= len(schema.Types) || !isDirectColumnarTypeSupported(schema.Types[whereIdx]) {
			return false
		}
	}
	var stackFetch [33]int
	var fetch []int
	if len(projKeys)+1 <= len(stackFetch) {
		fetch = stackFetch[:0]
	} else {
		fetch = make([]int, 0, len(projKeys)+1)
	}
	if whereIdx >= 0 {
		fetch = append(fetch, whereIdx)
	}
	projPhys := make([]int, len(projKeys))
	projTypes := make([]columnbatch.ColType, len(projKeys))
	allInt8 := true
	for i, name := range projKeys {
		idx := schema.IndexOf(name)
		if idx < 0 || idx >= len(schema.Types) || !isDirectColumnarTypeSupported(schema.Types[idx]) {
			return false
		}
		projPhys[i] = idx
		projTypes[i] = schema.Types[idx]
		if projTypes[i] != columnbatch.TypeInt64 {
			allInt8 = false
		}
		if !slices.Contains(fetch, idx) {
			fetch = append(fetch, idx)
		}
	}
	slices.Sort(fetch)
	fetchCols := make([]int, len(fetch))
	copy(fetchCols, fetch)
	projPos := make([]int, len(projPhys))
	for i, idx := range projPhys {
		projPos[i] = slices.Index(fetchCols, idx)
	}
	wherePos := -1
	if whereIdx >= 0 {
		wherePos = slices.Index(fetchCols, whereIdx)
	}
	p.schema = schema
	p.whereKey = whereKey
	p.wherePos = wherePos
	p.fetchCols = fetchCols
	p.projPos = projPos
	p.projTypes = projTypes
	p.allInt8 = allInt8
	return true
}

func (p *columnarPointPlan) lookup(col *durable.Table, key []byte) (durable.PointStatus, error) {
	if col == nil {
		return durable.PointAbsent, nil
	}
	return col.GetColumnarStatusInto(key, p.fetchCols, &p.batch)
}

func (p *columnarPointPlan) lookupSnapshot(snap *durable.Snapshot, key []byte) (durable.PointStatus, error) {
	if snap == nil {
		return durable.PointAbsent, nil
	}
	found, err := snap.GetColumnarInto(key, p.fetchCols, &p.batch)
	if errors.Is(err, durable.ErrColumnarLeafMismatch) {
		return durable.PointUnsupported, nil
	}
	if err != nil {
		return durable.PointError, err
	}
	if !found || p.batch.Rows == 0 {
		return durable.PointAbsent, nil
	}
	return durable.PointHit, nil
}

func appendOrderedPrimaryScalarKey(dst []byte, pkType columnbatch.ColType, arg any, maxKeyBytes int) ([]byte, bool, bool) {
	start := len(dst)
	switch pkType {
	case columnbatch.TypeInt64:
		var v int64
		switch x := arg.(type) {
		case int64:
			v = x
		case *int64:
			if x == nil {
				return dst, false, true
			}
			v = *x
		case int:
			v = int64(x)
		case *int:
			if x == nil {
				return dst, false, true
			}
			v = int64(*x)
		case int32:
			v = int64(x)
		case *int32:
			if x == nil {
				return dst, false, true
			}
			v = int64(*x)
		default:
			return dst, false, false
		}
		out := orderedkey.AppendInt64Ascending(dst, v)
		if len(out)-start > maxKeyBytes {
			return dst, false, false
		}
		return out, true, true
	case columnbatch.TypeBytes:
		var s []byte
		switch x := arg.(type) {
		case string:
			s = byteview.Bytes(x)
		case *string:
			if x == nil {
				return dst, false, true
			}
			s = byteview.Bytes(*x)
		case []byte:
			if x == nil {
				return dst, false, true
			}
			s = x
		default:
			return dst, false, false
		}
		if len(s)+2 > maxKeyBytes {
			return dst, false, false
		}
		out, ok := orderedkey.AppendString(dst, s, orderedkey.Ascending)
		if !ok || len(out)-start > maxKeyBytes {
			return dst, false, false
		}
		return out, true, true
	case columnbatch.TypeBool:
		var b bool
		switch x := arg.(type) {
		case bool:
			b = x
		case *bool:
			if x == nil {
				return dst, false, true
			}
			b = *x
		default:
			return dst, false, false
		}
		if maxKeyBytes < 1 {
			return dst, false, false
		}
		out, ok := orderedkey.AppendBool(dst, b, orderedkey.Ascending)
		if !ok || len(out)-start > maxKeyBytes {
			return dst, false, false
		}
		return out, true, true
	default:
		return dst, false, false
	}
}

// getColumnarRowJSONFromTable performs a point lookup on a "VCLF"
// table and appends the matched row encoded as a compact JSON object to dst.
func getColumnarRowJSONFromTable(dst []byte, col *durable.Table, key []byte) ([]byte, bool, error) {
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
// a "VCLF" snapshot and appends the matched row encoded as JSON to dst.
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

// hasColumnarKeyInTable checks whether key exists in a "VCLF" table
// without decoding any column payload (0 columns projected!).
func hasColumnarKeyInTable(col *durable.Table, key []byte) (bool, error) {
	if col == nil {
		return false, nil
	}
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	return col.GetColumnarInto(key, []int{}, batch)
}

// hasColumnarKeyInSnapshot checks whether key exists in a "VCLF" snapshot
// without decoding any column payload.
func hasColumnarKeyInSnapshot(snap *durable.Snapshot, key []byte) (bool, error) {
	if snap == nil {
		return false, nil
	}
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	return snap.GetColumnarInto(key, []int{}, batch)
}

// scanColumnarSnapshotDocs streams every row of a "VCLF" snapshot as compact
// JSON bytes (used for UPDATE/DELETE matching, UNIQUE checks, and dirty overlays).
func scanColumnarSnapshotDocs(snap *durable.Snapshot, fn func(doc []byte) error) error {
	if snap == nil || snap.Len() == 0 {
		return nil
	}
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	buf := columnarJournalBuffers.Get()
	defer columnarJournalBuffers.Put(buf)
	rowBuf := buf[:0]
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

// materializeColumnarOverlayInto populates seg with the merged view of a "VCLF"
// snapshot and uncommitted transaction writes in state.
func materializeColumnarOverlayInto(seg *store.Segment, state *txTable) error {
	seg.Reset()
	if state.snapshot != nil && state.snapshot.Len() > 0 {
		err := scanColumnarSnapshotDocs(state.snapshot, func(doc []byte) error {
			key, keyErr := state.incarnation.documentKey(doc, state.limits.MaxKeyBytes)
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

func (table *table) commitColumnarTx(state *txTable) error {
	var putKeys [][]byte
	var putDocs [][]byte
	var delKeys [][]byte
	for wi := range state.writes.count() {
		key, mutation := state.writes.at(wi)
		if mutation.Remove {
			if !mutation.Existed {
				continue
			}
			delKeys = append(delKeys, byteview.Bytes(key))
		} else {
			putKeys = append(putKeys, byteview.Bytes(key))
			putDocs = append(putDocs, mutation.Document())
		}
	}
	// A delete and a put must share one durable publication point.
	if len(delKeys) > 0 && len(putKeys) > 0 {
		return state.applyWrites(table.collection)
	}
	if len(delKeys) > 0 {
		if _, err := table.deleteColumnarRows(delKeys); err != nil {
			return err
		}
	}
	if len(putKeys) > 0 {
		if err := table.putColumnarDocs(putKeys, putDocs); err != nil {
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
				dst = pginput.AppendFloat8(dst, f)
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
					dst = pginput.AppendFloat8(dst, f)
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

// Keep only the small encoding buffer. Oversized rows grow a temporary
// slice that is discarded after the synchronous batch copy.
var columnarJournalBuffers = memlife.NewPool[[512]byte](nil, nil)

// A physical cursor needs replayable redo. While one is active use the
// existing journaled primary batch path, preserving columnar leaves. A
// statement larger than one batch retains the original COW publication.
func (t *table) writeColumnarRows(dst *durable.Table, keys [][]byte, batches []*columnbatch.Batch) error {
	if dst == t.collection && t.columnarCursors.Load() != 0 && len(keys) <= dst.MaxBatchDocuments() {
		buf := columnarJournalBuffers.Get()
		doc := buf[:0]
		bi, row := 0, 0
		err := durable.PutBatch(dst, keys, func(key []byte) ([]byte, []byte) {
			for row == batches[bi].Rows {
				bi++
				row = 0
			}
			doc = appendColumnarBatchRowJSON(doc[:0], batches[bi], row)
			row++
			return key, doc
		})
		columnarJournalBuffers.Put(buf)
		if !errors.Is(err, durable.ErrBatchTooLarge) && !errors.Is(err, durable.ErrDocumentTooLarge) {
			return err
		}
	}
	return dst.PutColumnarBatches(keys, batches)
}

// Callers have selected existing, distinct keys under the SQL write gate.
func (t *table) deleteColumnarRows(keys [][]byte) (int, error) {
	if t.columnarCursors.Load() != 0 && len(keys) <= t.collection.MaxBatchDocuments() {
		err := t.collection.Update(func(w *durable.WriteBatch) error {
			for _, k := range keys {
				if err := w.Delete(k); err != nil {
					return err
				}
			}
			return nil
		})
		if err == nil {
			return len(keys), nil
		}
		if !errors.Is(err, durable.ErrBatchTooLarge) {
			return 0, err
		}
	}
	return t.collection.DeleteColumnarKeys(keys)
}

// An escaped row can be larger than its typed representation. Keep the
// native path available if the journal cannot represent it before commit.
var errColumnarStageEncoding = errors.New("columnar row exceeds journal encoding limit")

// stageColumnarInsertLocked runs after the direct VALUES path has checked
// types, key uniqueness and constraints. Fence one decision before writing
// any chunk. Recovery replays the same final row images, including a prefix
// already present in the journal when a process stopped.
func (d *database) stageColumnarInsertLocked(ctx context.Context, name string, t *table, keys [][]byte, batches []*columnbatch.Batch) error {
	path := d.stagedCommitPath()
	err := d.writeStage(path, 32<<10, func(w *stagedWriter) error {
		w.table(name, t.meta.Storage)
		var doc []byte
		var builder storeio.ColumnarPrimaryLeafBuilder
		one := columnbatch.GetBatch()
		defer columnbatch.PutBatch(one)
		i := 0
		for _, b := range batches {
			for r := range b.Rows {
				if err := ctx.Err(); err != nil {
					return err
				}
				doc = appendColumnarBatchRowJSON(doc[:0], b, r)
				if len(doc) > t.collection.MaxDocumentBytes() {
					return errColumnarStageEncoding
				}
				// Even a fully split batch must be replayable after the
				// decision. Verify the single-row physical leaf bound.
				if err := b.SliceRowsInto(one, r, r+1); err != nil {
					return err
				}
				payload, err := storeio.BuildColumnarPrimaryLeafPayload(keys[i:i+1], one, &builder)
				if err != nil {
					return err
				}
				if storeio.ColumnarPrimaryLeafExtentClass(len(payload)) > storeio.CommonPrimaryLeafMaxExtentBytes {
					return durable.ErrDocumentTooLarge
				}
				w.put(0, keys[i], doc)
				if w.err != nil {
					return w.err
				}
				i++
			}
		}
		return ctx.Err()
	})
	if err == errColumnarStageEncoding {
		return t.collection.PutColumnarBatches(keys, batches)
	}
	if err != nil {
		return err
	}
	if err := d.applyStagedCommitLocked(path); err != nil {
		return d.failStagedCommit(err)
	}
	if err := d.removeStagedCommitLocked(path); err != nil {
		return d.failStagedCommit(err)
	}
	return nil
}
