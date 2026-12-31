package driver

import (
	"fmt"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/bytemap"
)

// flushPartitionLocked writes pb's accumulated WideBatch to pb.table.
// Caller holds w.db.mu.Lock().
func (w *wideColumnarCopyWriter) flushPartitionLocked(pb *widePartitionBuf, finalSeal bool) error {
	if pb.wb.Rows == 0 {
		if finalSeal {
			if err := w.commitPartitionPendingLocked(pb); err != nil {
				return err
			}
			if pb.needsSeal && pb.table != nil && pb.table.collection != nil {
				if _, err := pb.table.collection.SealWideColumnar(w.clusterByCols, w.skipTextCols); err != nil {
					return err
				}
				pb.needsSeal = false
			}
		}
		return nil
	}
	tbl, err := w.ensurePartitionTableLocked(pb)
	if err != nil {
		return err
	}
	if pb.hadExisting || pb.flushedToDisk {
		if err := w.checkExistingPKDup(tbl, pb); err != nil {
			return err
		}
	}
	if pb.wideNeedDupChk && len(pb.pendingBlocks) > 0 {
		if err := w.checkPendingBlocksPKDup(pb); err != nil {
			return err
		}
	}

	// Direct-to-wide fast path for empty partitions (both single-block AND
	// multi-block >65,536 rows!): encode each <=65,536-row buffer ONCE into a
	// sealed wide "VCLF" block with monotonically increasing physical keys —
	// zero tiny 4,096-row leaves, zero re-read, zero re-encode, and ONE COW
	// root swap + fsync per partition on commit (or per 64 MiB RAM cap).
	if !pb.hadExisting && !pb.needsSeal && (len(w.clusterByCols) > 0 || pb.strictlyAsc) {
		var keys [][]byte
		if len(w.clusterByCols) == 0 {
			keys = pb.buildKeys()
		}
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

		if finalSeal || pb.pendingBytes >= widePendingFlushBytes {
			if err := w.commitPartitionPendingLocked(pb); err != nil {
				return err
			}
			if len(pb.keySpans) > 0 && !tbl.conflicts.recordWriteIfNoActive() {
				tbl.conflicts.recordBinary(rawBinaryKeys(pb.buildKeys()))
			}
		} else if !tbl.conflicts.recordWriteIfNoActive() {
			pb.appendPendingConflictSpans()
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

	// If this partition previously dispatched ascending wide blocks and is now
	// falling back to B-tree merge (e.g. out-of-order PKs on an unclustered
	// table), commit those pending blocks first so row visibility and ordering
	// remain exact.
	if pb.inFlight > 0 || len(pb.readyPrep) > 0 {
		if err := w.waitPartitionPrep(pb); err != nil {
			return err
		}
	}
	if len(pb.pendingBlocks) > 0 {
		if err := w.commitPartitionPendingLocked(pb); err != nil {
			return err
		}
	}

	// Non-empty existing partition: append via PutColumnarBatches (preserves
	// all existing rows) and seal into clustered wide "VCLF" blocks on final EOF.
	numBatches := (pb.wb.Rows + columnbatch.MaxBatchRows - 1) / columnbatch.MaxBatchRows
	batches := make([]*columnbatch.Batch, 0, numBatches)
	defer func() {
		for _, b := range batches {
			columnbatch.PutBatch(b)
		}
	}()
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
		batches = append(batches, b)
	}
	keys := pb.buildKeys()
	if err := tbl.collection.PutColumnarBatches(keys, batches); err != nil {
		return err
	}
	if !tbl.conflicts.recordWriteIfNoActive() {
		tbl.conflicts.recordBinary(rawBinaryKeys(keys))
	}
	pb.needsSeal = true
	pb.flushCount++
	if !finalSeal && pb.seenKeys == nil {
		pb.seenKeys = bytemap.NewSet(len(keys))
		for _, k := range keys {
			pb.seenKeys.Add(k)
		}
	}
	pb.resetBatch()

	if finalSeal && pb.needsSeal {
		if _, err := tbl.collection.SealWideColumnar(w.clusterByCols, w.skipTextCols); err != nil {
			return err
		}
		pb.needsSeal = false
	}
	return nil
}

// flushAllLocked commits all remaining wide partition buffers on tx.Commit.
// Caller holds db.mu.Lock().
func (w *wideColumnarCopyWriter) flushAllLocked(db *database) error {
	if w.discarded || w.flushed {
		return nil
	}
	w.db = db

	// 1. Wait for any in-flight async PrepareColumnarWideBlock jobs for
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

	// 2. Materialize any unmaterialized partition durable.Tables under db.mu
	// and dispatch all empty-partition tail buffers concurrently to the bounded
	// worker pool for parallel clusterSort + EncodeWideStripe + VTT1 prep!
	var syncBufs []*widePartitionBuf
	for _, pb := range w.bufs {
		hasWork := pb.wb.Rows > 0 || len(pb.pendingBlocks) > 0 || pb.inFlight > 0 || len(pb.readyPrep) > 0
		var tbl *table
		if hasWork {
			var err error
			if tbl, err = w.ensurePartitionTableLocked(pb); err != nil {
				return err
			}
		} else if db.tables.get(pb.tableName) == nil {
			return fmt.Errorf("%w: %q", ErrTableNotFound, pb.tableName)
		}
		if pb.wb.Rows == 0 {
			continue
		}
		if !pb.hadExisting && !pb.needsSeal && (len(w.clusterByCols) > 0 || pb.strictlyAsc) {
			if err := w.enqueuePartitionBatchLocked(tbl, pb, false); err != nil {
				return err
			}
		} else {
			syncBufs = append(syncBufs, pb)
		}
	}

	// 3. Flush existing, unordered or resealed partitions synchronously.
	for _, pb := range syncBufs {
		if err := w.flushPartitionLocked(pb, true); err != nil {
			return err
		}
	}

	// 4. Wait for ALL async PrepareColumnarWideBlock jobs to complete and gather
	// every partition's pre-encoded blocks in deterministic block order.
	if err := w.waitAllPrep(); err != nil {
		return err
	}

	// 5. Commit & fsync all ready independent .vjc partitions in parallel!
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
