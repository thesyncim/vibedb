package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"math"
	"strconv"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/pginput"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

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
	var physArr [32]int
	var physToInsert []int
	if len(t.columnarCols) <= len(physArr) {
		physToInsert = physArr[:len(t.columnarCols)]
	} else {
		physToInsert = make([]int, len(t.columnarCols))
	}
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

	type keySpan struct{ start, end int }
	var keySpansArr [64]keySpan
	var keySpans []keySpan
	if numRows <= len(keySpansArr) {
		keySpans = keySpansArr[:numRows]
	} else {
		keySpans = make([]keySpan, numRows)
	}
	keyArena := make([]byte, 0, numRows*12)
	strictlyAscending := true
	var seen *bytemap.Set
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
			nb := pginput.AppendFloat8(numBuf[:0], pkF64)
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
					seen = bytemap.NewSet(numRows)
					for prev := 0; prev < rowIdx; prev++ {
						ps := keySpans[prev]
						seen.Add(keyArena[ps.start:ps.end])
					}
					if !seen.Add(curKey) {
						return nil, true, fmt.Errorf(
							"%w: %q appears twice in one VALUES batch",
							ErrDuplicatePrimaryKey, string(curKey),
						)
					}
				}
			} else {
				if !seen.Add(curKey) {
					return nil, true, fmt.Errorf(
						"%w: %q appears twice in one VALUES batch",
						ErrDuplicatePrimaryKey, string(curKey),
					)
				}
			}
		}
	}

	var keysArr [64][]byte
	var keys [][]byte
	if numRows <= len(keysArr) {
		keys = keysArr[:numRows]
	} else {
		keys = make([][]byte, numRows)
	}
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
		err = t.writeColumnarRows(t.collection, keys, batches)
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
