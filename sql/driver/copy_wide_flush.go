package driver

import (
	"fmt"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibekit/bytemap"
)

// flushPartitionLocked merges existing or unordered partition rows.
// Caller holds w.db.mu.Lock().
func (w *wideColumnarCopyWriter) flushPartitionLocked(pb *widePartitionBuf, finalSeal bool) error {
	// A previously ordered input may switch to merge while earlier jobs
	// are still preparing blocks. Join them before checking pending keys.
	if err := w.waitPartitionPrep(pb); err != nil {
		return err
	}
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

	// Publish earlier ordered blocks before the merge.
	if len(pb.pendingBlocks) > 0 {
		if err := w.commitPartitionPendingLocked(pb); err != nil {
			return err
		}
	}

	// Non-empty existing partition: append via PutColumnarBatches (preserves
	// all existing rows) and seal into clustered wide "VCLF" blocks on final EOF.
	var slots [(storeio.ColumnarWideLeafMaxRows + columnbatch.MaxBatchRows - 1) / columnbatch.MaxBatchRows]*columnbatch.Batch
	batches := slots[:0]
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

	// Check cross-block duplicates before publishing buffered partitions.
	for _, pb := range w.bufs {
		if pb.wb.Rows == 0 {
			continue
		}
		if err := w.preflightWideDupLocked(db.tables.get(pb.tableName), pb, true); err != nil {
			return err
		}
	}

	// Dispatch ordered tails first. The dispatcher moves their input
	// batches into jobs, leaving only synchronous merges for the next pass.
	for _, pb := range w.bufs {
		if pb.wb.Rows == 0 && len(pb.pendingBlocks) == 0 {
			if db.tables.get(pb.tableName) == nil {
				return fmt.Errorf("%w: %q", ErrTableNotFound, pb.tableName)
			}
			continue
		}
		tbl, err := w.ensurePartitionTableLocked(pb)
		if err != nil {
			return err
		}
		if pb.wb.Rows > 0 && !pb.hadExisting && !pb.needsSeal && (len(w.clusterByCols) > 0 || pb.strictlyAsc) {
			if err := w.enqueuePartitionBatchLocked(tbl, pb, false); err != nil {
				return err
			}
		}
	}

	for _, pb := range w.bufs {
		if pb.wb.Rows > 0 || pb.needsSeal {
			if err := w.flushPartitionLocked(pb, true); err != nil {
				return err
			}
		}
	}
	if err := w.waitAllPrep(); err != nil {
		return err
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
	}
	w.bufIndex.Reset()
	w.bufs = nil
}
