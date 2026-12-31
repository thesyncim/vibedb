package driver

import (
	"fmt"
	"math"
	"strconv"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/orderedkey"
)

func (w *wideColumnarCopyWriter) encodeBatchRowLogicalKey(dst []byte, cols []columnbatch.Column, row int) ([]byte, error) {
	if len(w.pkPhysIdxs) > 1 {
		var tmp [compositePKMaxCols]columnbatch.Column
		for k, pi := range w.pkPhysIdxs {
			tmp[k] = cols[pi]
		}
		enc, ok := encodeCompositeKeyFromBatchRow(dst, tmp[:len(w.pkPhysIdxs)], row, w.pkColKinds, w.limits.MaxKeyBytes)
		if !ok {
			return dst, fmt.Errorf("vibedb: invalid composite primary key in columnar COPY")
		}
		return enc, nil
	}
	col := &cols[w.pkPhysIdx]
	switch w.pkType {
	case columnbatch.TypeInt64:
		return appendOrderedCopyPKNumber(dst, strconv.AppendInt(w.numBuf[:0], col.I64[row], 10), w.limits.MaxKeyBytes)
	case columnbatch.TypeFloat64:
		f := col.F64[row]
		if f == 0 {
			f = 0
		}
		var pkNumBytes []byte
		if w.pkPhysIdx < len(w.colTyped) && w.colTyped[w.pkPhysIdx].kind == typedFloat4 {
			pkNumBytes = pginput.AppendFloat4(w.numBuf[:0], float32(f))
		} else {
			pkNumBytes = pginput.AppendFloat8(w.numBuf[:0], f)
		}
		return appendOrderedCopyPKNumber(dst, pkNumBytes, w.limits.MaxKeyBytes)
	case columnbatch.TypeBool:
		if w.limits.MaxKeyBytes < 1 {
			return dst, durable.ErrKeyTooLarge
		}
		out, _ := orderedkey.AppendBool(dst, col.Bool(row), orderedkey.Ascending)
		return out, nil
	case columnbatch.TypeBytes:
		return appendOrderedCopyPKBytes(dst, col.Bytes(row), w.limits.MaxKeyBytes)
	default:
		return dst, fmt.Errorf("vibedb: unsupported primary key type")
	}
}

func (w *wideColumnarCopyWriter) convertPendingBlocksToBatchesLocked(pb *widePartitionBuf) error {
	if len(pb.pendingBlocks) == 0 {
		return nil
	}
	var scratch columnbatch.CompressedOpScratch
	var ends [columnbatch.MaxBatchRows]int
	for bi := range pb.pendingBlocks {
		blk := &pb.pendingBlocks[bi]
		stripe := blk.Stripe()
		total := blk.Rows()
		for off := 0; off < total; off += columnbatch.MaxBatchRows {
			cr := min(columnbatch.MaxBatchRows, total-off)
			b := columnbatch.GetBatch()
			b.ResetSchema(w.specs...)
			if err := columnbatch.DecodeWideStripeChunkWithScratchInto(b, stripe, off, cr, nil, &scratch); err != nil {
				columnbatch.PutBatch(b)
				return err
			}
			// A batch owns one logical key arena. Form clipped views only
			// after growth to avoid retaining old backing arrays.
			var keyBuf []byte
			for r := range cr {
				var err error
				keyBuf, err = w.encodeBatchRowLogicalKey(keyBuf, b.Cols, r)
				if err != nil {
					columnbatch.PutBatch(b)
					return err
				}
				ends[r] = len(keyBuf)
			}
			start := 0
			for _, end := range ends[:cr] {
				key := keyBuf[start:end:end]
				pb.pendingBatchKeys = append(pb.pendingBatchKeys, key)
				if pb.seenKeys != nil {
					pb.seenKeys.Add(key)
				}
				start = end
			}
			pb.pendingBatches = append(pb.pendingBatches, b)
		}
	}
	pb.releaseBlocks()
	pb.needsSeal = true
	return nil
}

func (w *wideColumnarCopyWriter) stageMergeBatch(pb *widePartitionBuf) {
	// Move this key arena to the staged batches. Subsequent input must
	// grow a fresh arena while the transaction still owns these views.
	keyArena := pb.keyArena
	pb.keyArena = nil
	if pb.seenKeys == nil {
		pb.seenKeys = bytemap.NewSet(len(pb.keySpans))
	}
	for _, sp := range pb.keySpans {
		key := keyArena[sp.start:sp.end:sp.end]
		pb.pendingBatchKeys = append(pb.pendingBatchKeys, key)
		pb.seenKeys.Add(key)
	}
	for start := 0; start < pb.wb.Rows; start += columnbatch.MaxBatchRows {
		end := min(start+columnbatch.MaxBatchRows, pb.wb.Rows)
		b := columnbatch.GetBatch()
		b.ResetSchema(w.specs...)
		for ci := range w.specs {
			srcCol := &pb.wb.Cols[ci]
			dstCol := &b.Cols[ci]
			for row := start; row < end; row++ {
				if srcCol.IsNull(row) {
					appendNullToColumn(dstCol)
					continue
				}
				switch srcCol.Type {
				case columnbatch.TypeInt64:
					dstCol.AppendInt64(srcCol.I64[row])
				case columnbatch.TypeFloat64:
					dstCol.AppendFloat64(srcCol.F64[row])
				case columnbatch.TypeBool:
					dstCol.AppendBool(srcCol.Bool(row))
				case columnbatch.TypeBytes:
					dstCol.AppendBytes(srcCol.Bytes(row))
				case columnbatch.TypeDynamic:
					switch srcCol.DynamicKindAt(row) {
					case columnbatch.DynNull:
						dstCol.AppendDynamicNull()
					case columnbatch.DynJSON:
						dstCol.AppendDynamicJSON(srcCol.DynamicBytes(row))
					case columnbatch.DynBytes:
						dstCol.AppendDynamicBytes(srcCol.DynamicBytes(row))
					case columnbatch.DynBool:
						dstCol.AppendDynamicBool(srcCol.DynamicBool(row))
					case columnbatch.DynInt64:
						dstCol.AppendDynamicInt64(srcCol.DynamicInt64(row))
					case columnbatch.DynFloat64:
						dstCol.AppendDynamicFloat64(srcCol.DynamicFloat64(row))
					}
				}
			}
		}
		b.Rows = end - start
		pb.pendingBatches = append(pb.pendingBatches, b)
	}
	pb.needsSeal = true
	pb.flushCount++
}

func (w *wideColumnarCopyWriter) checkExistingBatchesPKDup(tbl *table, pb *widePartitionBuf) error {
	if tbl == nil || tbl.collection == nil || len(pb.pendingBatches) == 0 {
		return nil
	}
	var snap durable.Snapshot
	if err := tbl.collection.SnapshotInto(&snap); err != nil {
		return err
	}
	defer snap.Close()
	if snap.Len() == 0 {
		return nil
	}
	if len(w.pkPhysIdxs) > 1 {
		dupSet := bytemap.NewSet(max(len(pb.pendingBatchKeys), 16))
		for _, k := range pb.pendingBatchKeys {
			dupSet.Add(k)
		}
		decodeB := columnbatch.GetBatch()
		defer columnbatch.PutBatch(decodeB)
		var (
			rawSc     durable.ColumnarRawScanScratch
			stripeBuf []byte
			keyBuf    []byte
			dupFound  bool
			dupDesc   string
		)
		scanErr := snap.ScanColumnarRawStripesInto(&rawSc, func(v *durable.ColumnarRawBlockView) error {
			stripe, merr := v.MaterializeStripeInto(stripeBuf)
			if merr != nil {
				return merr
			}
			if v.HasStripeOverflow() {
				stripeBuf = stripe
			}
			var dup bool
			var derr error
			keyBuf, dupDesc, dup, derr = w.findCompositeDupInStripe(stripe, v.Rows(), dupSet, decodeB, keyBuf)
			if dup {
				dupFound = true
				return ErrDuplicatePrimaryKey
			}
			return derr
		})
		if dupFound {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, dupDesc)
		}
		return scanErr
	}
	ds := widePKDupSet{pkType: w.pkType}
	switch w.pkType {
	case columnbatch.TypeInt64:
		ds.i64Set = newUint64Set(len(pb.pendingBatchKeys))
	case columnbatch.TypeFloat64:
		ds.f64Set = newUint64Set(len(pb.pendingBatchKeys))
	case columnbatch.TypeBytes:
		ds.strSet = bytemap.NewSet(len(pb.pendingBatchKeys))
	case columnbatch.TypeBool:
	default:
		dupKey, found, derr := tbl.collection.ContainsAnyColumnarKey(pb.pendingBatchKeys)
		if derr != nil {
			return derr
		}
		if found {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(dupKey))
		}
		return nil
	}
	for _, b := range pb.pendingBatches {
		col := &b.Cols[w.pkPhysIdx]
		for r := range b.Rows {
			if col.IsNull(r) {
				continue
			}
			ds.hasMinMax = true
			switch w.pkType {
			case columnbatch.TypeInt64:
				ds.i64Set.add(uint64(col.I64[r]))
			case columnbatch.TypeFloat64:
				v := col.F64[r]
				if v == 0 {
					v = 0
				}
				ds.f64Set.add(math.Float64bits(v))
			case columnbatch.TypeBool:
				if col.Bool(r) {
					ds.wantTrue = true
				} else {
					ds.wantFalse = true
				}
			case columnbatch.TypeBytes:
				ds.strSet.Add(col.Bytes(r))
			}
		}
	}
	if !ds.hasMinMax {
		return nil
	}
	decodeB := columnbatch.GetBatch()
	defer columnbatch.PutBatch(decodeB)
	var (
		rawSc     durable.ColumnarRawScanScratch
		stripeBuf []byte
		pkCols    = []int{w.pkPhysIdx}
		dupFound  bool
		dupDesc   string
	)
	scanErr := snap.ScanColumnarRawStripesInto(&rawSc, func(v *durable.ColumnarRawBlockView) error {
		stripe, merr := v.MaterializeStripeInto(stripeBuf)
		if merr != nil {
			return merr
		}
		if v.HasStripeOverflow() {
			stripeBuf = stripe
		}
		desc, dup, derr := ds.findDupInStripe(stripe, v.Rows(), pkCols, decodeB)
		if dup {
			dupFound, dupDesc = true, desc
			return ErrDuplicatePrimaryKey
		}
		return derr
	})
	if dupFound {
		return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, dupDesc)
	}
	return scanErr
}

// stagePartitionLocked joins any earlier ordered jobs before switching to
// a merge. All input stays private until every partition passes validation.
func (w *wideColumnarCopyWriter) stagePartitionLocked(pb *widePartitionBuf) error {
	if err := w.waitPartitionPrep(pb); err != nil {
		return err
	}
	if pb.wb.Rows > 0 {
		tbl, err := w.ensurePartitionTableLocked(pb)
		if err != nil {
			return err
		}
		if !pb.hadExisting && tbl.collection != nil && !tbl.collection.IsEmpty() {
			pb.hadExisting = true
		}
		if err := w.preflightWideDupLocked(tbl, pb); err != nil {
			return err
		}
	}
	if err := w.convertPendingBlocksToBatchesLocked(pb); err != nil {
		return err
	}
	if pb.wb.Rows > 0 {
		w.stageMergeBatch(pb)
		pb.resetBatchKeepPrev()
	}
	return nil
}

// flushAllLocked commits all staged wide partition buffers on tx.Commit.
// Caller holds db.mu.Lock().
func (w *wideColumnarCopyWriter) flushAllLocked(db *database) error {
	if w.discarded || w.flushed {
		return nil
	}
	w.db = db

	// Re-check hadExisting under db.mu in case a concurrent writer populated
	// an initially empty partition while this COPY was streaming.
	for _, pb := range w.bufs {
		if !pb.hadExisting {
			if tbl := db.tables.get(pb.tableName); tbl != nil && tbl.collection != nil && !tbl.collection.IsEmpty() {
				pb.hadExisting = true
			}
		}
	}

	// Check cross-block duplicates before publishing any partition.
	for _, pb := range w.bufs {
		if pb.wb.Rows == 0 {
			continue
		}
		if err := w.preflightWideDupLocked(db.tables.get(pb.tableName), pb); err != nil {
			return err
		}
	}

	// Reserve outputs in dispatch order and wait for every worker before
	// reading any of the prepared blocks or staging a merge.
	for _, pb := range w.bufs {
		tbl, err := w.ensurePartitionTableLocked(pb)
		if err != nil {
			return err
		}
		pb.table = tbl
		if pb.wb.Rows > 0 && !pb.hadExisting && !pb.needsSeal && (len(w.clusterByCols) > 0 || pb.strictlyAsc) {
			if err := w.enqueuePartitionBatchLocked(tbl, pb, false); err != nil {
				return err
			}
		}
	}
	if err := w.waitAllPrep(); err != nil {
		return err
	}
	for _, pb := range w.bufs {
		if pb.hadExisting || pb.needsSeal || pb.wb.Rows > 0 {
			if err := w.stagePartitionLocked(pb); err != nil {
				return err
			}
			if err := w.checkExistingBatchesPKDup(pb.table, pb); err != nil {
				return err
			}
		}
	}

	// Resolve every table under db.mu before sending any publication.
	// Each worker has exclusive access to one partition's commit result.
	for _, pb := range w.bufs {
		if len(pb.pendingBlocks) == 0 {
			continue
		}
		tbl := db.tables.get(pb.tableName)
		if tbl == nil || tbl.collection == nil {
			return fmt.Errorf("%w: %q", ErrTableNotFound, pb.tableName)
		}
		if !tbl.collection.IsEmpty() {
			return ErrTransactionConflict
		}
		pb.table = tbl
	}
	for _, pb := range w.bufs {
		if len(pb.pendingBlocks) > 0 {
			w.jobCh <- wideCopyTask{commit: pb}
		}
	}
	// Join all publishers before inspecting errors or recycling any arena.
	w.stopPool()

	var firstCommitErr error
	for _, pb := range w.bufs {
		if len(pb.pendingBlocks) == 0 {
			continue
		}
		if pb.commitErr != nil {
			if firstCommitErr == nil {
				firstCommitErr = pb.commitErr
			}
			continue
		}
		recordCommittedPartitionLocked(pb.table, pb)
	}
	if firstCommitErr != nil {
		return firstCommitErr
	}

	// Merge existing or unordered partitions and reseal their wide leaves.
	for _, pb := range w.bufs {
		if len(pb.pendingBatches) == 0 {
			continue
		}
		tbl := db.tables.get(pb.tableName)
		if tbl == nil || tbl.collection == nil {
			return fmt.Errorf("%w: %q", ErrTableNotFound, pb.tableName)
		}
		if err := tbl.collection.PutColumnarBatches(pb.pendingBatchKeys, pb.pendingBatches); err != nil {
			return err
		}
		if !tbl.conflicts.recordWriteIfNoActive() {
			tbl.conflicts.recordBinary(rawBinaryKeys(pb.pendingBatchKeys))
		}
		for _, b := range pb.pendingBatches {
			columnbatch.PutBatch(b)
		}
		pb.pendingBatches = nil
		pb.pendingBatchKeys = nil
		if pb.needsSeal {
			if _, err := tbl.collection.SealWideColumnar(w.clusterByCols, w.skipTextCols); err != nil {
				return err
			}
			pb.needsSeal = false
		}
	}

	w.flushed = true
	w.discard()
	return nil
}

func (w *wideColumnarCopyWriter) discard() {
	if w.discarded {
		return
	}
	w.discarded = true
	w.stopPool()
	for _, pb := range w.bufs {
		pb.resetBatch()
		for _, b := range pb.pendingBatches {
			columnbatch.PutBatch(b)
		}
		pb.pendingBatches = nil
		pb.pendingBatchKeys = nil
		pb.seenKeys = nil
		pb.releaseBlocks()
		pb.pendingConflictArena = nil
		pb.pendingConflictSpans = nil
	}
	w.bufIndex.Reset()
	w.bufs = nil
}
