package driver

import (
	"errors"
	"fmt"
	"math"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

func (w *wideColumnarCopyWriter) appendColRunToWide(dstCol *columnbatch.Column, cb *CopyColumnBatch, typ columnbatch.ColType, specName string, start, end int) error {
	if cb == nil {
		for r := start; r < end; r++ {
			dstCol.AppendWideNull()
		}
		return nil
	}
	hasNulls := cb.NullCount > 0
	switch typ {
	case columnbatch.TypeInt64:
		ints := cb.Ints
		if !hasNulls {
			for r := start; r < end; r++ {
				dstCol.AppendWideInt64(ints[r])
			}
		} else {
			for r := start; r < end; r++ {
				if cb.IsNull(r) {
					dstCol.AppendWideNull()
				} else {
					dstCol.AppendWideInt64(ints[r])
				}
			}
		}
	case columnbatch.TypeFloat64:
		if cb.Kind == CopyColumnInt64 {
			ints := cb.Ints
			for r := start; r < end; r++ {
				if hasNulls && cb.IsNull(r) {
					dstCol.AppendWideNull()
					continue
				}
				dstCol.AppendWideFloat64(float64(ints[r]))
			}
		} else {
			floats := cb.Floats
			if !hasNulls {
				for r := start; r < end; r++ {
					f := floats[r]
					if math.IsNaN(f) || math.IsInf(f, 0) {
						return fmt.Errorf("vibedb: non-finite float in column %q", specName)
					}
					dstCol.AppendWideFloat64(f)
				}
			} else {
				for r := start; r < end; r++ {
					if cb.IsNull(r) {
						dstCol.AppendWideNull()
						continue
					}
					f := floats[r]
					if math.IsNaN(f) || math.IsInf(f, 0) {
						return fmt.Errorf("vibedb: non-finite float in column %q", specName)
					}
					dstCol.AppendWideFloat64(f)
				}
			}
		}
	case columnbatch.TypeBool:
		bools := cb.Bools
		if !hasNulls {
			for r := start; r < end; r++ {
				dstCol.AppendWideBool(bools[r])
			}
		} else {
			for r := start; r < end; r++ {
				if cb.IsNull(r) {
					dstCol.AppendWideNull()
				} else {
					dstCol.AppendWideBool(bools[r])
				}
			}
		}
	case columnbatch.TypeBytes:
		data := cb.Data
		offs := cb.Offsets
		if !hasNulls {
			for r := start; r < end; r++ {
				raw := data[offs[r]:offs[r+1]]
				if len(raw) > columnbatch.MaxCellLen {
					return fmt.Errorf("vibedb: columnar column %q value of %d bytes exceeds the %d-byte cell limit: %w",
						specName, len(raw), columnbatch.MaxCellLen, durable.ErrDocumentTooLarge)
				}
				if !utf8.Valid(raw) {
					return fmt.Errorf("vibedb: invalid UTF-8 in column %q", specName)
				}
				dstCol.AppendWideBytes(raw)
			}
		} else {
			for r := start; r < end; r++ {
				if cb.IsNull(r) {
					dstCol.AppendWideNull()
					continue
				}
				raw := data[offs[r]:offs[r+1]]
				if len(raw) > columnbatch.MaxCellLen {
					return fmt.Errorf("vibedb: columnar column %q value of %d bytes exceeds the %d-byte cell limit: %w",
						specName, len(raw), columnbatch.MaxCellLen, durable.ErrDocumentTooLarge)
				}
				if !utf8.Valid(raw) {
					return fmt.Errorf("vibedb: invalid UTF-8 in column %q", specName)
				}
				dstCol.AppendWideBytes(raw)
			}
		}
	}
	return nil
}

func (w *wideColumnarCopyWriter) appendRunToPartitionLocked(pb *widePartitionBuf, cols []CopyColumnBatch, start, end int) error {
	for start < end {
		space := storeio.ColumnarWideLeafMaxRows - pb.wb.Rows
		chunkEnd := min(end, start+space)

		// 1. Encode PKs and check/record ordering + uniqueness in a tight loop.
		for r := start; r < chunkEnd; r++ {
			kStart, kEnd, err := w.encodePK(pb, cols, r)
			if err != nil {
				return err
			}
			if err := pb.checkAndRecordKey(kStart, kEnd); err != nil {
				return err
			}
		}

		// 2. Column-major append (type switch + null branch hoisted outside row loop!).
		for pi := range w.specs {
			inIdx := w.inputForPhys[pi]
			var cb *CopyColumnBatch
			if inIdx >= 0 {
				cb = &cols[inIdx]
			}
			if err := w.appendColRunToWide(&pb.wb.Cols[pi], cb, w.colTypes[pi], w.specs[pi].Name, start, chunkEnd); err != nil {
				return err
			}
		}

		n := chunkEnd - start
		pb.wb.Rows += n
		w.rowsTotal += int64(n)
		start = chunkEnd

		// 3. Flush full 65,536-row partition buffer (pipelined async on empty partitions!).
		if pb.wb.Rows == storeio.ColumnarWideLeafMaxRows {
			if err := w.dispatchOrFlushPartitionLocked(pb); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *wideColumnarCopyWriter) writeBatch(cols []CopyColumnBatch, rows int) error {
	if w.discarded || w.flushed || rows == 0 {
		return nil
	}
	if w.tx.done {
		return errors.New("vibedb: bulk COPY transaction state is no longer active")
	}
	if w.firstBatch {
		if err := w.validateBatchKinds(cols); err != nil {
			return err
		}
		w.firstBatch = false
	}

	// Fast NOT NULL check over each non-nullable input column before appending.
	for pi := range w.specs {
		inIdx := w.inputForPhys[pi]
		if inIdx < 0 || w.nullable[pi] {
			continue
		}
		cb := &cols[inIdx]
		if cb.NullCount > 0 {
			for r := 0; r < rows; r++ {
				if cb.IsNull(r) {
					return fmt.Errorf("null value in column %q of relation %q violates not-null constraint", w.specs[pi].Name, w.parentName)
				}
			}
		}
	}

	if err := contextCheckpoint(w.ctx); err != nil {
		return err
	}

	w.db.mu.Lock()
	defer w.db.mu.Unlock()

	if !w.isPartitioned {
		pb, err := w.getOrCreateBufLocked(w.parentName)
		if err != nil {
			return err
		}
		return w.appendRunToPartitionLocked(pb, cols, 0, rows)
	}

	// Fast path for numeric range-partitioned batches (e.g. chronological logs):
	// check whether the entire batch falls in a single partition bucket before
	// falling back to per-row routing.
	if w.partKeyType == columnbatch.TypeInt64 && w.pm != nil && w.pm.IntervalNS > 0 && cols[w.inputForPhys[w.partKeyPhysIdx]].NullCount == 0 {
		pkCB := &cols[w.inputForPhys[w.partKeyPhysIdx]]
		k0 := pkCB.Ints[0]
		if bStart, bEnd, ok := alignedBucket(k0, w.pm.IntervalNS); ok {
			same := true
			for r := 1; r < rows; r++ {
				kv := pkCB.Ints[r]
				if kv < bStart || kv >= bEnd {
					same = false
					break
				}
			}
			if same {
				childName, _, found := w.pm.findForKey(k0, "", true)
				if !found {
					if err := w.db.ensureAutoPartitionChildrenLocked(w.ctx, w.parentName, w.parentTable, []int64{bStart}); err != nil {
						return err
					}
					childName = autoChildTableName(w.parentName, bStart)
				}
				pb, err := w.getOrCreateBufLocked(childName)
				if err != nil {
					return err
				}
				return w.appendRunToPartitionLocked(pb, cols, 0, rows)
			}
		}
	}

	// General partitioned path: group contiguous runs targeting the same partition
	// so appends still run column-major.
	var (
		runStart  int
		runTarget string
	)
	for r := 0; r < rows; r++ {
		if (r & 1023) == 0 {
			if err := contextCheckpoint(w.ctx); err != nil {
				return err
			}
		}
		kNum, kStr, isNum, err := w.resolvePartitionKey(cols, r)
		if err != nil {
			return err
		}
		childName, _, found := w.pm.findForKey(kNum, kStr, isNum)
		if !found {
			if w.pm.IntervalNS <= 0 || !isNum {
				return fmt.Errorf("vibedb: no partition of relation %q found for row key %q", w.parentName, kStr)
			}
			bStart, _, ok := alignedBucket(kNum, w.pm.IntervalNS)
			if !ok {
				return fmt.Errorf("vibedb: partition bucket overflow for key %d", kNum)
			}
			if err := w.db.ensureAutoPartitionChildrenLocked(w.ctx, w.parentName, w.parentTable, []int64{bStart}); err != nil {
				return err
			}
			childName = autoChildTableName(w.parentName, bStart)
		}
		if r == 0 {
			runStart = 0
			runTarget = childName
			continue
		}
		if childName != runTarget {
			pb, err := w.getOrCreateBufLocked(runTarget)
			if err != nil {
				return err
			}
			if err := w.appendRunToPartitionLocked(pb, cols, runStart, r); err != nil {
				return err
			}
			runStart = r
			runTarget = childName
		}
	}
	pb, err := w.getOrCreateBufLocked(runTarget)
	if err != nil {
		return err
	}
	return w.appendRunToPartitionLocked(pb, cols, runStart, rows)
}

func (w *wideColumnarCopyWriter) dispatchOrFlushPartitionLocked(pb *widePartitionBuf) error {
	// Non-empty existing partitions (or tables needing legacy re-seal) use the
	// synchronous path directly.
	if pb.hadExisting || pb.needsSeal {
		return w.flushPartitionLocked(pb, false)
	}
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
	// If there were already-flushed blocks on disk or cross-block duplicate
	// checking is active, wait for prior async blocks for this partition and
	// validate duplicates before dispatching the next block.
	if pb.flushedToDisk {
		if err := w.checkExistingPKDup(tbl, pb); err != nil {
			return err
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
	// Drain any already-completed blocks to track pendingBytes accurately.
	if err := w.drainPartitionReadyLocked(pb); err != nil {
		return err
	}
	// Capture conflict keys in exact dispatch order before swapping pb's keyArena.
	if !tbl.conflicts.recordWriteIfNoActive() {
		pb.appendPendingConflictSpans()
	}

	// Swap populated WideBatch + keyArena into a pooled job and dispatch to the
	// bounded worker pool so CSV parsing continues concurrently!
	keepPrev := pb.strictlyAsc
	var savedPrev []byte
	if keepPrev {
		savedPrev = append(savedPrev, pb.prevKey...)
	}
	job := w.borrowJob(pb)
	pb.flushCount++
	pb.resetBatch()
	if keepPrev {
		pb.prevKey = append(pb.prevKey[:0], savedPrev...)
	}
	if err := w.enqueuePrep(job); err != nil {
		return err
	}

	// Keep per-partition buffered encoded blocks bounded under 64 MiB.
	if pb.pendingBytes >= widePendingFlushBytes {
		if err := w.waitPartitionPrep(pb); err != nil {
			return err
		}
		if err := w.commitPartitionPendingLocked(pb); err != nil {
			return err
		}
	}
	return nil
}

func (w *wideColumnarCopyWriter) commitPartitionPendingLocked(pb *widePartitionBuf) error {
	if len(pb.pendingBlocks) == 0 {
		return nil
	}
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
	return nil
}
