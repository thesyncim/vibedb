package driver

import (
	"bytes"
	"fmt"
	"math"
	"strconv"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/orderedkey"
)

func (w *wideColumnarCopyWriter) hasPendingPrep(pb *widePartitionBuf) bool {
	w.resMu.Lock()
	has := pb.inFlight > 0 || len(pb.readyPrep) > 0
	w.resMu.Unlock()
	return has
}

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
	var keyBuf []byte
	for bi := range pb.pendingBlocks {
		blk := &pb.pendingBlocks[bi]
		stripe := blk.Stripe()
		total := blk.Rows()
		for off := 0; off < total; off += columnbatch.MaxBatchRows {
			cr := min(columnbatch.MaxBatchRows, total-off)
			b := columnbatch.GetBatch()
			b.ResetSchema(w.specs...)
			if err := columnbatch.DecodeWideStripeChunkInto(b, stripe, off, cr, nil); err != nil {
				columnbatch.PutBatch(b)
				return err
			}
			for r := range cr {
				var err error
				keyBuf, err = w.encodeBatchRowLogicalKey(keyBuf[:0], b.Cols, r)
				if err != nil {
					columnbatch.PutBatch(b)
					return err
				}
				pb.pendingBatchKeys = append(pb.pendingBatchKeys, bytes.Clone(keyBuf))
			}
			pb.pendingBatches = append(pb.pendingBatches, b)
		}
	}
	pb.pendingBlocks = nil
	pb.pendingBytes = 0
	pb.needsSeal = true
	return nil
}

func (w *wideColumnarCopyWriter) stageWideBatchAsLegacy(pb *widePartitionBuf, keys [][]byte) {
	keyArena := bytes.Clone(pb.keyArena)
	for _, sp := range pb.keySpans {
		pb.pendingBatchKeys = append(pb.pendingBatchKeys, keyArena[sp.start:sp.end:sp.end])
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
	if pb.seenKeys == nil {
		pb.seenKeys = bytemap.NewSet(len(keys))
	}
	for _, k := range keys {
		pb.seenKeys.Add(k)
	}
	pb.needsSeal = true
	pb.flushCount++
}

func (w *wideColumnarCopyWriter) checkExistingBatchesPKDup(tbl *table, pb *widePartitionBuf) error {
	if tbl == nil || tbl.collection == nil || len(pb.pendingBatches) == 0 {
		return nil
	}
	snap, err := tbl.collection.Snapshot()
	if err != nil {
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

// flushPartitionLocked stages pb's accumulated WideBatch in memory without
// mutating tbl.collection so validation failures and ROLLBACK remain atomic.
// Caller holds w.db.mu.Lock().
func (w *wideColumnarCopyWriter) flushPartitionLocked(pb *widePartitionBuf, finalSeal bool) error {
	if pb.wb.Rows == 0 {
		if finalSeal && w.hasPendingPrep(pb) {
			if err := w.waitPartitionPrep(pb); err != nil {
				return err
			}
		}
		if finalSeal && pb.hadExisting && len(pb.pendingBlocks) > 0 {
			return w.convertPendingBlocksToBatchesLocked(pb)
		}
		return nil
	}
	keys := pb.buildKeys()
	tbl, err := w.ensurePartitionTableLocked(pb)
	if err != nil {
		return err
	}
	if !pb.hadExisting && !pb.flushedToDisk && tbl.collection != nil && !tbl.collection.IsEmpty() {
		pb.hadExisting = true
	}
	if err := w.preflightWideDupLocked(tbl, pb, true); err != nil {
		return err
	}

	// Direct-to-wide fast path for empty partitions (both single-block AND
	// multi-block >65,536 rows!): encode each <=65,536-row buffer ONCE into a
	// sealed wide "VCSB" block and hold it in memory until flushAllLocked.
	if !pb.hadExisting && !pb.needsSeal && (len(w.clusterByCols) > 0 || pb.strictlyAsc) {
		blockBase := uint64(1) + pb.rowsFlushed
		prepared, err := durable.PrepareColumnarWideBlock(
			keys, &pb.wb, w.clusterByCols, w.skipTextCols, blockBase, &pb.wideBuilder,
		)
		if err != nil {
			return err
		}
		pb.rowsFlushed += uint64(prepared.Rows())
		pb.pendingBlocks = append(pb.pendingBlocks, prepared)
		pb.pendingBytes += prepared.ApproxBytes()
		pb.flushCount++

		if !tbl.conflicts.recordWriteIfNoActive() {
			for _, k := range keys {
				pb.appendPendingConflictKey(k)
			}
		}

		// Preserve prevKey across mid-stream flushes while strictly ascending so
		// monotonic PK streams never allocate a seenKeys hash map.
		if !finalSeal && pb.strictlyAsc {
			pb.resetBatchKeepPrev()
		} else {
			pb.resetBatch()
		}
		return nil
	}

	// Wait for any previously dispatched async wide blocks and fold them into
	// pendingBatches so row visibility, ordering, and atomicity remain exact.
	if w.hasPendingPrep(pb) {
		if err := w.waitPartitionPrep(pb); err != nil {
			return err
		}
	}
	if len(pb.pendingBlocks) > 0 {
		if err := w.convertPendingBlocksToBatchesLocked(pb); err != nil {
			return err
		}
	}
	w.stageWideBatchAsLegacy(pb, keys)
	pb.resetBatch()
	return nil
}

// flushAllLocked commits all staged wide partition buffers on tx.Commit.
// Caller holds db.mu.Lock().
func (w *wideColumnarCopyWriter) flushAllLocked(db *database) error {
	if w.discarded || w.flushed {
		return nil
	}
	w.db = db

	// 1. Re-check hadExisting under db.mu in case a concurrent writer populated
	// an initially empty partition while this COPY was streaming.
	for _, pb := range w.bufs {
		if !pb.hadExisting && !pb.flushedToDisk {
			if tbl := db.tables.get(pb.tableName); tbl != nil && tbl.collection != nil && !tbl.collection.IsEmpty() {
				pb.hadExisting = true
			}
		}
	}

	// 2. Wait for any in-flight async PrepareColumnarWideBlock jobs for
	// partitions that need cross-block duplicate checking, then preflight
	// duplicate checks across all buffered partitions before publishing anything.
	for _, pb := range w.bufs {
		if pb.wb.Rows == 0 {
			continue
		}
		if err := w.preflightWideDupLocked(db.tables.get(pb.tableName), pb, true); err != nil {
			return err
		}
	}

	// 3. Materialize any unmaterialized partition durable.Tables under db.mu
	// and dispatch all empty-partition tail buffers concurrently to the bounded
	// worker pool for parallel clusterSort + EncodeWideStripe + VTT1 prep.
	var legacyBufs []*widePartitionBuf
	for _, pb := range w.bufs {
		hasWork := pb.wb.Rows > 0 || len(pb.pendingBlocks) > 0 || len(pb.pendingBatches) > 0 || w.hasPendingPrep(pb)
		var tbl *table
		if hasWork {
			var err error
			if tbl, err = w.ensurePartitionTableLocked(pb); err != nil {
				return err
			}
		} else if db.tables.get(pb.tableName) == nil {
			return fmt.Errorf("%w: %q", ErrTableNotFound, pb.tableName)
		}
		if pb.hadExisting || pb.needsSeal || len(pb.pendingBatches) > 0 || (pb.wb.Rows > 0 && len(w.clusterByCols) == 0 && !pb.strictlyAsc) {
			legacyBufs = append(legacyBufs, pb)
			continue
		}
		if pb.wb.Rows > 0 {
			if err := w.enqueuePartitionBatchLocked(tbl, pb, false); err != nil {
				return err
			}
		}
	}

	// 4. Wait for ALL async PrepareColumnarWideBlock jobs to complete and gather
	// every partition's pre-encoded blocks in deterministic block order.
	if err := w.waitAllPrep(); err != nil {
		return err
	}

	// 5. Stage all legacy (non-empty existing or out-of-order unclustered)
	// partitions into pendingBatches and validate duplicates before publishing.
	for _, pb := range legacyBufs {
		if err := w.flushPartitionLocked(pb, true); err != nil {
			return err
		}
		if len(pb.pendingBatches) > 0 {
			if err := w.checkExistingBatchesPKDup(db.tables.get(pb.tableName), pb); err != nil {
				return err
			}
		}
	}

	// 6. Commit & fsync all ready independent .vjc partitions in parallel.
	// Catalog and conflict recording stay strictly serialized under db.mu.
	type wideCommitTask struct {
		pb         *widePartitionBuf
		tbl        *table
		appendMode bool
		blocks     []durable.PreparedWideBlock
		err        error
	}
	var tasks []wideCommitTask
	for _, pb := range w.bufs {
		if len(pb.pendingBlocks) == 0 {
			continue
		}
		tbl := db.tables.get(pb.tableName)
		if tbl == nil || tbl.collection == nil {
			return fmt.Errorf("%w: %q", ErrTableNotFound, pb.tableName)
		}
		if !pb.hadExisting && !pb.flushedToDisk && !tbl.collection.IsEmpty() {
			return ErrTransactionConflict
		}
		tasks = append(tasks, wideCommitTask{
			pb:         pb,
			tbl:        tbl,
			appendMode: pb.flushedToDisk,
			blocks:     pb.pendingBlocks,
		})
	}

	if len(tasks) == 1 {
		tk := &tasks[0]
		tk.err = putOrAppendWideBlocks(tk.tbl, tk.appendMode, tk.blocks)
	} else if len(tasks) > 1 {
		nWorkers := min(w.poolWorkers, len(tasks))
		if nWorkers < 1 {
			nWorkers = 1
		}
		taskCh := make(chan int, len(tasks))
		for i := range tasks {
			taskCh <- i
		}
		close(taskCh)
		var wg sync.WaitGroup
		for range nWorkers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for idx := range taskCh {
					tk := &tasks[idx]
					tk.err = putOrAppendWideBlocks(tk.tbl, tk.appendMode, tk.blocks)
				}
			}()
		}
		wg.Wait()
	}

	// Check errors and finalize conflict tracking serially under db.mu.
	var firstCommitErr error
	for i := range tasks {
		tk := &tasks[i]
		if tk.err != nil {
			if firstCommitErr == nil {
				firstCommitErr = tk.err
			}
			continue
		}
		recordCommittedPartitionLocked(tk.tbl, tk.pb)
	}
	if firstCommitErr != nil {
		return firstCommitErr
	}

	// 7. Commit all legacy partitions via PutColumnarBatches + SealWideColumnar.
	for _, pb := range legacyBufs {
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
		pb.pendingBlocks = nil
		pb.pendingBytes = 0
		pb.pendingConflictArena = nil
		pb.pendingConflictSpans = nil
		pb.readyPrep = nil
		pb.wideBuilder.Reset()
	}
	w.bufIndex.Reset()
	w.bufs = nil
}
