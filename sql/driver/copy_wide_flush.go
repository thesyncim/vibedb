package driver

import (
	"fmt"
	"sync"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

// flushPartitionLocked writes pb's accumulated WideBatch to pb.table.
// Caller holds w.db.mu.Lock().
func (w *wideColumnarCopyWriter) flushPartitionLocked(pb *widePartitionBuf, finalSeal bool) error {
	if pb.wb.Rows == 0 {
		if finalSeal {
			if len(pb.pendingBlocks) > 0 {
				tbl := w.db.tables.get(pb.tableName)
				if tbl == nil {
					return fmt.Errorf("%w: %q", ErrTableNotFound, pb.tableName)
				}
				if tbl.collection == nil {
					if _, err := w.db.materializeLocked(pb.tableName, nil); err != nil {
						return err
					}
					tbl = w.db.tables.get(pb.tableName)
					pb.table = tbl
				}
				var err error
				if pb.flushedToDisk {
					err = tbl.collection.AppendColumnarWideBlocks(pb.pendingBlocks)
				} else {
					err = tbl.collection.PutColumnarWideBlocks(pb.pendingBlocks)
				}
				if err != nil {
					return err
				}
				if !tbl.conflicts.recordWriteIfNoActive() && len(pb.pendingConflictSpans) > 0 {
					tbl.conflicts.recordBinary(pb)
				}
				pb.resetPendingConflictKeys()
				pb.pendingBlocks = nil
				pb.pendingBytes = 0
				pb.flushedToDisk = true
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
	keys := pb.buildKeys()
	tbl := w.db.tables.get(pb.tableName)
	if tbl == nil {
		return fmt.Errorf("%w: %q", ErrTableNotFound, pb.tableName)
	}
	if tbl.collection == nil {
		if _, err := w.db.materializeLocked(pb.tableName, nil); err != nil {
			return err
		}
		tbl = w.db.tables.get(pb.tableName)
		pb.table = tbl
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
	// sealed wide "VCSB" block with monotonically increasing physical keys —
	// zero tiny 4,096-row leaves, zero re-read, zero re-encode, and ONE COW
	// root swap + fsync per partition on commit (or per 64 MiB RAM cap).
	if !pb.hadExisting && !pb.needsSeal {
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

		commitNow := finalSeal || pb.pendingBytes >= widePendingFlushBytes
		if commitNow {
			if pb.flushedToDisk {
				err = tbl.collection.AppendColumnarWideBlocks(pb.pendingBlocks)
			} else {
				err = tbl.collection.PutColumnarWideBlocks(pb.pendingBlocks)
			}
			if err != nil {
				return err
			}
			if !tbl.conflicts.recordWriteIfNoActive() {
				if len(pb.pendingConflictSpans) > 0 {
					tbl.conflicts.recordBinary(pb)
				}
				tbl.conflicts.recordBinary(rawBinaryKeys(keys))
			}
			pb.resetPendingConflictKeys()
			pb.pendingBlocks = nil
			pb.pendingBytes = 0
			pb.flushedToDisk = true
		} else if !tbl.conflicts.recordWriteIfNoActive() {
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

	// Non-empty existing partition: append via PutColumnarBatches (preserves
	// all existing rows) and seal into clustered wide "VCSB" blocks on final EOF.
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
					dstCol.AppendNull()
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
				}
			}
		}
		b.Rows = end - start
		batches = append(batches, b)
	}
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
		if pb.hadExisting || pb.flushedToDisk {
			tbl := db.tables.get(pb.tableName)
			if tbl != nil && tbl.collection != nil {
				if err := w.checkExistingPKDup(tbl, pb); err != nil {
					return err
				}
			}
		}
		if pb.wideNeedDupChk {
			if err := w.waitPartitionPrep(pb); err != nil {
				return err
			}
			if len(pb.pendingBlocks) > 0 {
				if err := w.checkPendingBlocksPKDup(pb); err != nil {
					return err
				}
			}
		}
	}

	// 2. Materialize any unmaterialized partition durable.Tables under db.mu
	// and dispatch all empty-partition tail buffers concurrently to the bounded
	// worker pool for parallel clusterSort + EncodeWideStripe + VTT1 prep!
	var legacyBufs []*widePartitionBuf
	for _, pb := range w.bufs {
		tbl := db.tables.get(pb.tableName)
		if tbl == nil {
			return fmt.Errorf("%w: %q", ErrTableNotFound, pb.tableName)
		}
		if (pb.wb.Rows > 0 || len(pb.pendingBlocks) > 0 || pb.inFlight > 0 || len(pb.readyPrep) > 0) && tbl.collection == nil {
			if _, err := db.materializeLocked(pb.tableName, nil); err != nil {
				return err
			}
			tbl = db.tables.get(pb.tableName)
			pb.table = tbl
		}
		if pb.wb.Rows == 0 {
			continue
		}
		if !pb.hadExisting && !pb.needsSeal {
			if !tbl.conflicts.recordWriteIfNoActive() {
				pb.appendPendingConflictSpans()
			}
			job := w.borrowJob(pb)
			pb.flushCount++
			pb.resetBatch()
			if err := w.enqueuePrep(job); err != nil {
				return err
			}
		} else {
			legacyBufs = append(legacyBufs, pb)
		}
	}

	// 3. Handle any legacy (non-empty existing) partitions synchronously.
	for _, pb := range legacyBufs {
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
		if tk.appendMode {
			tk.err = tk.tbl.collection.AppendColumnarWideBlocks(tk.blocks)
		} else {
			tk.err = tk.tbl.collection.PutColumnarWideBlocks(tk.blocks)
		}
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
					if tk.appendMode {
						tk.err = tk.tbl.collection.AppendColumnarWideBlocks(tk.blocks)
					} else {
						tk.err = tk.tbl.collection.PutColumnarWideBlocks(tk.blocks)
					}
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
		pb := tk.pb
		if !tk.tbl.conflicts.recordWriteIfNoActive() && len(pb.pendingConflictSpans) > 0 {
			tk.tbl.conflicts.recordBinary(pb)
		}
		pb.resetPendingConflictKeys()
		pb.pendingBlocks = nil
		pb.pendingBytes = 0
		pb.flushedToDisk = true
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
