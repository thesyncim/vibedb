package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	// columnarMaxInsertRows is the maximum number of rows accepted in a single
	// multi-row INSERT ... VALUES statement against a USING columnar table.
	// Columnar writes commit directly to COW VCSB leaves rather than the
	// 64-document VCS1 recovery journal.
	columnarMaxInsertRows  = 65536
	columnarMaxInsertBytes = 64 << 20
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
		return deleteColumnarRows(t, keyBytes)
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
	raw, found, err := snapshot.AppendRaw(dst, key)
	if err != nil || !found {
		return raw, found, err
	}
	vrtSchema := snapshot.TypedTupleSchema()
	if vrtSchema != nil && durable.IsTypedTuple(raw) {
		var jsonBuf []byte
		jsonBuf, err = durable.AppendVRT1AsCanonicalJSON(jsonBuf[:0], vrtSchema, raw)
		if err != nil {
			return dst[:0], false, err
		}
		return append(dst[:0], jsonBuf...), true, nil
	}
	return raw, true, nil
}

func collectionContainsKeyForTable(t *table, key []byte) (bool, error) {
	if t.isColumnar() {
		return hasColumnarKeyInTable(t.collection, key)
	}
	return t.collection.ContainsKey(key)
}

func snapshotContainsKeyForTable(t *table, snapshot *durable.Snapshot, key []byte) (bool, error) {
	if t.isColumnar() {
		return hasColumnarKeyInSnapshot(snapshot, key)
	}
	return snapshot.ContainsKey(key)
}

// putColumnarSeeds writes a slice of seedDocuments into table using
// PutColumnarBatch in bounded chunks.
func putColumnarSeeds(t *table, collection *durable.Table, seeds []seedDocument) error {
	if len(seeds) == 0 {
		return nil
	}
	keys := make([][]byte, len(seeds))
	docs := make([][]byte, len(seeds))
	for i := range seeds {
		keys[i] = byteview.Bytes(seeds[i].key)
		docs[i] = seeds[i].document
	}
	return putColumnarDocsToTable(t, collection, keys, docs)
}

// putColumnarDocs encodes validated JSON documents into typed "VCSB" columnar
// batches and writes them to t.table via PutColumnarBatch in bounded
// chunks of at most columnbatch.MaxBatchRows.
func putColumnarDocs(t *table, keys [][]byte, docs [][]byte) error {
	return putColumnarDocsToTable(t, t.collection, keys, docs)
}

func putColumnarDocsToTable(t *table, collection *durable.Table, keys [][]byte, docs [][]byte) error {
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
	batches := make([]*columnbatch.Batch, 0, numBatches)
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
	return writeColumnarRows(t, collection, keys, batches)
}

type rawBinaryKeys [][]byte

func (k rawBinaryKeys) Len() int             { return len(k) }
func (k rawBinaryKeys) Key(index int) []byte { return k[index] }

// tryInsertColumnarValuesDirect executes a multi-row INSERT ... VALUES directly
// into typed columnbatch.Batches and PutColumnarBatches without JSON
// serialization or vibejson round-tripping. Returns (res, true, err) if
// handled, or (nil, false, nil) to fall back to the general JSON INSERT path.
func (c *conn) tryInsertColumnarValuesDirect(
	ctx context.Context,
	tree *sqlast.InsertStmt,
	args []any,
	t *table,
	limits durable.Options,
) (sqldriver.Result, bool, error) {
	if !t.isColumnar() || tree == nil || tree.Source != nil || tree.HasConflictAction() ||
		len(tree.Columns) == 0 || len(tree.Rows) == 0 ||
		len(t.primaries) > 1 || len(t.meta.Indexes) > 0 ||
		len(t.meta.Checks)+len(t.meta.Triggers) > 0 || len(t.meta.ForeignKeys) > 0 ||
		c.db.replicatedApplyTable != nil || c.db.replicatedChildStageClaim != nil ||
		c.clusterBinding(tree.Table) != nil ||
		c.tx != nil {
		return nil, false, nil
	}
	if len(t.columnarCols) == 0 {
		if err := t.initColumnarLayout(); err != nil {
			return nil, false, nil
		}
	}
	fields := t.meta.Schema.Fields
	if len(fields) != len(t.columnarCols) {
		return nil, false, nil
	}
	for i := range fields {
		if fields[i].GeneratedExpr != "" || fields[i].Identity != "" ||
			t.columnarCols[i].Type == columnbatch.TypeDynamic {
			return nil, false, nil
		}
	}

	// Map each physical column to its index in tree.Columns (-1 if omitted).
	physToInsert := make([]int, len(t.columnarCols))
	for i := range physToInsert {
		physToInsert[i] = -1
	}
	pkPhysIdx := -1
	pkName, okPK := columnarFieldName(t.meta.PrimaryKey)
	if !okPK {
		return nil, false, nil
	}
	for ic, colPath := range tree.Columns {
		if colPath == nil || len(colPath.Segments) != 1 || colPath.Segments[0].IsIndex {
			return nil, false, nil
		}
		name := colPath.Segments[0].Key
		phys := -1
		for pi, spec := range t.columnarCols {
			if spec.Name == name {
				phys = pi
				break
			}
		}
		if phys < 0 || physToInsert[phys] >= 0 {
			return nil, false, nil
		}
		physToInsert[phys] = ic
	}
	for pi, spec := range t.columnarCols {
		if spec.Name == pkName {
			pkPhysIdx = pi
		}
		if physToInsert[pi] < 0 {
			// Omitted column: must have no default and be nullable, and cannot be PK.
			if fields[pi].DefaultSQL != "" || fields[pi].Required ||
				(store.SchemaType(fields[pi].Types)&store.SchemaNull) == 0 ||
				pi == pkPhysIdx {
				return nil, false, nil
			}
		}
	}
	if pkPhysIdx < 0 || physToInsert[pkPhysIdx] < 0 {
		return nil, false, nil
	}

	numRows := len(tree.Rows)
	numBatches := (numRows + columnbatch.MaxBatchRows - 1) / columnbatch.MaxBatchRows
	batches := make([]*columnbatch.Batch, 0, numBatches)
	defer func() {
		for _, b := range batches {
			columnbatch.PutBatch(b)
		}
	}()

	type keySpan struct{ start, end int }
	keySpans := make([]keySpan, numRows)
	keyArena := make([]byte, 0, numRows*12)
	strictlyAscending := true
	var seen map[string]struct{}
	var numBuf [64]byte
	cancellable := contextCanCancel(ctx)
	maxInsertBytes := limits.MaxBatchBytes
	if columnarMaxInsertBytes > maxInsertBytes {
		maxInsertBytes = columnarMaxInsertBytes
	}
	baseRowOverhead := 2 + len(t.columnarCols)*16
	for _, spec := range t.columnarCols {
		baseRowOverhead += len(spec.Name) + 4
	}
	batchBytes := 0

	var curBatch *columnbatch.Batch
	for rowIdx := 0; rowIdx < numRows; rowIdx++ {
		if cancellable && (rowIdx&1023) == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return nil, true, err
			}
		}
		row := &tree.Rows[rowIdx]
		if len(row.Exprs) > 0 || len(row.Values) != len(tree.Columns) {
			return nil, false, nil
		}
		if curBatch == nil || curBatch.Rows == columnbatch.MaxBatchRows {
			curBatch = columnbatch.GetBatch()
			curBatch.ResetSchema(t.columnarCols...)
			batches = append(batches, curBatch)
		}

		var (
			pkI64  int64
			pkF64  float64
			pkBool bool
			pkStr  string
		)
		rowBytes := baseRowOverhead
		for pi, spec := range t.columnarCols {
			ic := physToInsert[pi]
			if ic < 0 {
				curBatch.Cols[pi].AppendNull()
				continue
			}
			op := row.Values[ic]
			if op.Kind == sqlast.OperandDefault {
				return nil, false, nil
			}
			nullable := (store.SchemaType(fields[pi].Types)&store.SchemaNull) != 0 && pi != pkPhysIdx
			isNull, iv, fv, bv, sv, ok := evalColumnarInsertOperand(op, args, spec.Type)
			if !ok {
				return nil, false, nil
			}
			if isNull {
				if !nullable {
					return nil, false, nil
				}
				curBatch.Cols[pi].AppendNull()
				continue
			}
			switch spec.Type {
			case columnbatch.TypeInt64:
				curBatch.Cols[pi].AppendInt64(iv)
				if pi == pkPhysIdx {
					pkI64 = iv
				}
			case columnbatch.TypeFloat64:
				curBatch.Cols[pi].AppendFloat64(fv)
				if pi == pkPhysIdx {
					pkF64 = fv
				}
			case columnbatch.TypeBool:
				curBatch.Cols[pi].AppendBool(bv)
				if pi == pkPhysIdx {
					pkBool = bv
				}
			case columnbatch.TypeBytes:
				if len(sv) > columnbatch.MaxCellLen {
					return nil, true, fmt.Errorf(
						"vibedb: columnar column %q value of %d bytes exceeds the %d-byte cell limit: %w",
						spec.Name, len(sv), columnbatch.MaxCellLen, durable.ErrDocumentTooLarge,
					)
				}
				rowBytes += len(sv)
				curBatch.Cols[pi].AppendBytes(byteview.Bytes(sv))
				if pi == pkPhysIdx {
					pkStr = sv
				}
			default:
				return nil, false, nil
			}
		}
		if limits.MaxDocumentBytes > 0 && rowBytes > limits.MaxDocumentBytes {
			// Fall back to exact JSON sizing/validation so MaxDocumentBytes errors match.
			return nil, false, nil
		}
		curBatch.Rows++

		// Encode primary key into keyArena using orderedkey.
		kStart := len(keyArena)
		switch t.columnarCols[pkPhysIdx].Type {
		case columnbatch.TypeInt64:
			nb := strconv.AppendInt(numBuf[:0], pkI64, 10)
			size, ok := orderedkey.NumberEncodedSize(nb)
			if !ok {
				return nil, false, nil
			}
			if size > limits.MaxKeyBytes {
				return nil, true, durable.ErrKeyTooLarge
			}
			keyArena, _ = orderedkey.AppendNumber(keyArena, nb, orderedkey.Ascending)
		case columnbatch.TypeFloat64:
			nb := strconv.AppendFloat(numBuf[:0], pkF64, 'g', -1, 64)
			size, ok := orderedkey.NumberEncodedSize(nb)
			if !ok {
				return nil, false, nil
			}
			if size > limits.MaxKeyBytes {
				return nil, true, durable.ErrKeyTooLarge
			}
			keyArena, _ = orderedkey.AppendNumber(keyArena, nb, orderedkey.Ascending)
		case columnbatch.TypeBool:
			if limits.MaxKeyBytes < 1 {
				return nil, true, durable.ErrKeyTooLarge
			}
			keyArena, _ = orderedkey.AppendBool(keyArena, pkBool, orderedkey.Ascending)
		case columnbatch.TypeBytes:
			pkBytes := byteview.Bytes(pkStr)
			if len(pkBytes)+2 > limits.MaxKeyBytes {
				return nil, true, durable.ErrKeyTooLarge
			}
			keyArena, _ = orderedkey.AppendString(keyArena, pkBytes, orderedkey.Ascending)
			if len(keyArena)-kStart > limits.MaxKeyBytes {
				return nil, true, durable.ErrKeyTooLarge
			}
		default:
			return nil, false, nil
		}
		kEnd := len(keyArena)
		keyLen := kEnd - kStart
		if keyLen > maxInsertBytes-batchBytes || rowBytes > maxInsertBytes-batchBytes-keyLen {
			return nil, true, fmt.Errorf(
				"vibedb: INSERT exceeds the %d-byte durable batch limit: %w",
				maxInsertBytes, durable.ErrBatchTooLarge,
			)
		}
		batchBytes += keyLen + rowBytes
		keySpans[rowIdx] = keySpan{start: kStart, end: kEnd}

		// Intra-batch duplicate PK check: O(1) zero-alloc when sorted ascending.
		if rowIdx > 0 {
			curKey := keyArena[kStart:kEnd]
			if strictlyAscending {
				prevSpan := keySpans[rowIdx-1]
				prevKey := keyArena[prevSpan.start:prevSpan.end]
				cmp := bytes.Compare(prevKey, curKey)
				if cmp == 0 {
					return nil, true, fmt.Errorf(
						"%w: %q appears twice in one VALUES batch",
						ErrDuplicatePrimaryKey, string(curKey),
					)
				}
				if cmp > 0 {
					strictlyAscending = false
					seen = make(map[string]struct{}, numRows)
					for prev := 0; prev < rowIdx; prev++ {
						ps := keySpans[prev]
						seen[string(keyArena[ps.start:ps.end])] = struct{}{}
					}
					if _, dup := seen[byteview.String(curKey)]; dup {
						return nil, true, fmt.Errorf(
							"%w: %q appears twice in one VALUES batch",
							ErrDuplicatePrimaryKey, string(curKey),
						)
					}
					seen[string(curKey)] = struct{}{}
				}
			} else {
				if _, dup := seen[byteview.String(curKey)]; dup {
					return nil, true, fmt.Errorf(
						"%w: %q appears twice in one VALUES batch",
						ErrDuplicatePrimaryKey, string(curKey),
					)
				}
				seen[string(curKey)] = struct{}{}
			}
		}
	}

	keys := make([][]byte, numRows)
	for i, sp := range keySpans {
		keys[i] = keyArena[sp.start:sp.end:sp.end]
	}

	if err := contextCheckpoint(ctx); err != nil {
		return nil, true, err
	}
	if t.collection == nil {
		_, err := c.db.materializeColumnarBatchesLocked(tree.Table, keys, batches)
		if t.collection != nil {
			if !t.conflicts.recordWriteIfNoActive() {
				t.conflicts.recordBinary(rawBinaryKeys(keys))
			}
		}
		if err != nil {
			return nil, true, err
		}
		return result{affected: int64(numRows)}, true, nil
	}
	dupKey, found, err := t.collection.ContainsAnyColumnarKey(keys)
	if err != nil {
		return nil, true, err
	}
	if found {
		return nil, true, fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(dupKey))
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, true, err
	}
	beforeGeneration := t.collection.Generation()
	if t.columnarCursors.Load() != 0 && numRows > limits.MaxBatchDocuments {
		err = c.db.stageColumnarInsertLocked(ctx, tree.Table, t, keys, batches)
	} else {
		err = writeColumnarRows(t, t.collection, keys, batches)
	}
	if collectionMutationPublished(t.collection, beforeGeneration, err) {
		if !t.conflicts.recordWriteIfNoActive() {
			t.conflicts.recordBinary(rawBinaryKeys(keys))
		}
	}
	if err != nil {
		return nil, true, err
	}
	return result{affected: int64(numRows)}, true, nil
}

func evalColumnarInsertOperand(
	op sqlast.Operand,
	args []any,
	colType columnbatch.ColType,
) (isNull bool, iv int64, fv float64, bv bool, sv string, ok bool) {
	switch op.Kind {
	case sqlast.OperandNull:
		return true, 0, 0, false, "", true
	case sqlast.OperandNumber:
		switch colType {
		case columnbatch.TypeInt64:
			v, err := strconv.ParseInt(op.Text, 10, 64)
			if err != nil {
				return false, 0, 0, false, "", false
			}
			return false, v, 0, false, "", true
		case columnbatch.TypeFloat64:
			f, err := strconv.ParseFloat(op.Text, 64)
			if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
				return false, 0, 0, false, "", false
			}
			return false, 0, f, false, "", true
		default:
			return false, 0, 0, false, "", false
		}
	case sqlast.OperandString:
		if colType != columnbatch.TypeBytes {
			return false, 0, 0, false, "", false
		}
		if !utf8.ValidString(op.Text) {
			return false, 0, 0, false, "", false
		}
		return false, 0, 0, false, op.Text, true
	case sqlast.OperandBool:
		if colType != columnbatch.TypeBool {
			return false, 0, 0, false, "", false
		}
		return false, 0, 0, op.Bool, "", true
	case sqlast.OperandParam:
		if op.Ordinal >= len(args) {
			return false, 0, 0, false, "", false
		}
		arg := args[op.Ordinal]
		if arg == nil {
			return true, 0, 0, false, "", true
		}
		switch colType {
		case columnbatch.TypeInt64:
			switch v := arg.(type) {
			case int:
				return false, int64(v), 0, false, "", true
			case int64:
				return false, v, 0, false, "", true
			case int32:
				return false, int64(v), 0, false, "", true
			case int16:
				return false, int64(v), 0, false, "", true
			case int8:
				return false, int64(v), 0, false, "", true
			case uint32:
				return false, int64(v), 0, false, "", true
			case uint16:
				return false, int64(v), 0, false, "", true
			case uint8:
				return false, int64(v), 0, false, "", true
			default:
				return false, 0, 0, false, "", false
			}
		case columnbatch.TypeFloat64:
			switch v := arg.(type) {
			case float64:
				if math.IsNaN(v) || math.IsInf(v, 0) {
					return false, 0, 0, false, "", false
				}
				return false, 0, v, false, "", true
			case float32:
				f := float64(v)
				if math.IsNaN(f) || math.IsInf(f, 0) {
					return false, 0, 0, false, "", false
				}
				return false, 0, f, false, "", true
			case int:
				return false, 0, float64(v), false, "", true
			case int64:
				return false, 0, float64(v), false, "", true
			case int32:
				return false, 0, float64(v), false, "", true
			default:
				return false, 0, 0, false, "", false
			}
		case columnbatch.TypeBool:
			b, isBool := arg.(bool)
			if !isBool {
				return false, 0, 0, false, "", false
			}
			return false, 0, 0, b, "", true
		case columnbatch.TypeBytes:
			switch v := arg.(type) {
			case string:
				if !utf8.ValidString(v) {
					return false, 0, 0, false, "", false
				}
				return false, 0, 0, false, v, true
			case []byte:
				if !utf8.Valid(v) {
					return false, 0, 0, false, "", false
				}
				return false, 0, 0, false, string(v), true
			default:
				return false, 0, 0, false, "", false
			}
		default:
			return false, 0, 0, false, "", false
		}
	default:
		return false, 0, 0, false, "", false
	}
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

// getColumnarRowJSONFromTable performs a point lookup on a "VCSB"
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

// hasColumnarKeyInTable checks whether key exists in a "VCSB" table
// without decoding any column payload (0 columns projected!).
func hasColumnarKeyInTable(col *durable.Table, key []byte) (bool, error) {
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
	buf := columnarJournalBuffers.Get().(*[512]byte)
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
	for wi := range state.writes.count() {
		key, mutation := state.writes.at(wi)
		if mutation.remove {
			if !mutation.existed {
				continue
			}
			delKeys = append(delKeys, byteview.Bytes(key))
		} else {
			putKeys = append(putKeys, byteview.Bytes(key))
			putDocs = append(putDocs, mutation.document())
		}
	}
	// A delete and a put must share one durable publication point.
	if len(delKeys) > 0 && len(putKeys) > 0 {
		return state.applyWrites(table.collection)
	}
	if len(delKeys) > 0 {
		if _, err := deleteColumnarRows(table, delKeys); err != nil {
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

// Keep only the small encoding buffer. Oversized rows grow a temporary
// slice that is discarded after the synchronous batch copy.
var columnarJournalBuffers = sync.Pool{New: func() any { return new([512]byte) }}

// A physical cursor needs replayable redo. While one is active use the
// existing journaled primary batch path, preserving columnar leaves. A
// statement larger than one batch retains the original COW publication.
func writeColumnarRows(t *table, dst *durable.Table, keys [][]byte, batches []*columnbatch.Batch) error {
	if dst == t.collection && t.columnarCursors.Load() != 0 && len(keys) <= dst.MaxBatchDocuments() {
		buf := columnarJournalBuffers.Get().(*[512]byte)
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
func deleteColumnarRows(t *table, keys [][]byte) (int, error) {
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
	err := writeStage(d, path, 32<<10, func(w *stagedWriter) error {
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
