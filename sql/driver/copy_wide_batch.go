package driver

import (
	"errors"
	"fmt"
	"math"
	"unicode/utf8"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

func validateWideBytesCell(specName string, raw []byte) error {
	if len(raw) > columnbatch.MaxCellLen {
		return fmt.Errorf("vibedb: columnar column %q value of %d bytes exceeds the %d-byte cell limit: %w",
			specName, len(raw), columnbatch.MaxCellLen, durable.ErrDocumentTooLarge)
	}
	if !utf8.Valid(raw) {
		return fmt.Errorf("vibedb: invalid UTF-8 in column %q", specName)
	}
	return nil
}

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
			for r := start; r < end; r++ {
				if hasNulls && cb.IsNull(r) {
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
		data, offs := cb.Data, cb.Offsets
		for r := start; r < end; r++ {
			if hasNulls && cb.IsNull(r) {
				dstCol.AppendWideNull()
				continue
			}
			raw := data[offs[r]:offs[r+1]]
			if err := validateWideBytesCell(specName, raw); err != nil {
				return err
			}
			dstCol.AppendWideBytes(raw)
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
		if err := checkCopyColumnNotNull(&cols[inIdx], rows, w.specs[pi].Name, w.parentName); err != nil {
			return err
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
					var err error
					childName, err = w.createAutoPartitionLocked(bStart)
					if err != nil {
						return err
					}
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
			childName, err = w.createAutoPartitionLocked(bStart)
			if err != nil {
				return err
			}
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

func (w *wideColumnarCopyWriter) ensurePartitionTableLocked(pb *widePartitionBuf) (*table, error) {
	tbl := w.db.tables.get(pb.tableName)
	if tbl == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, pb.tableName)
	}
	if tbl.collection == nil {
		if _, err := w.db.materializeLocked(pb.tableName, nil); err != nil {
			return nil, err
		}
		tbl = w.db.tables.get(pb.tableName)
		pb.table = tbl
	}
	return tbl, nil
}

func (w *wideColumnarCopyWriter) preflightWideDupLocked(tbl *table, pb *widePartitionBuf, waitDisk bool) error {
	if tbl != nil && tbl.collection != nil && (pb.hadExisting || pb.flushedToDisk) && waitDisk {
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
	return nil
}

func (w *wideColumnarCopyWriter) dispatchOrFlushPartitionLocked(pb *widePartitionBuf) error {
	// Non-empty existing partitions (or tables needing legacy re-seal) use the
	// synchronous path directly.
	if pb.hadExisting || pb.needsSeal {
		return w.flushPartitionLocked(pb, false)
	}
	tbl, err := w.ensurePartitionTableLocked(pb)
	if err != nil {
		return err
	}
	if err := w.preflightWideDupLocked(tbl, pb, pb.flushedToDisk); err != nil {
		return err
	}
	// Drain any already-completed blocks to track pendingBytes accurately.
	if err := w.drainPartitionReadyLocked(pb); err != nil {
		return err
	}
	// Capture conflict keys in exact dispatch order before swapping pb's keyArena,
	// then swap populated WideBatch + keyArena into a pooled job so CSV parsing continues concurrently.
	if err := w.enqueuePartitionBatchLocked(tbl, pb, pb.strictlyAsc); err != nil {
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

func (w *wideColumnarCopyWriter) createAutoPartitionLocked(bStart int64) (string, error) {
	if err := w.db.ensureAutoPartitionChildrenLocked(w.ctx, w.parentName, w.parentTable, []int64{bStart}); err != nil {
		return "", err
	}
	return autoChildTableName(w.parentName, bStart), nil
}

func (w *wideColumnarCopyWriter) enqueuePartitionBatchLocked(tbl *table, pb *widePartitionBuf, keepPrev bool) error {
	if !tbl.conflicts.recordWriteIfNoActive() {
		pb.appendPendingConflictSpans()
	}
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
	return w.enqueuePrep(job)
}

func putOrAppendWideBlocks(tbl *table, appendMode bool, blocks []durable.PreparedWideBlock) error {
	if appendMode {
		return tbl.collection.AppendColumnarWideBlocks(blocks)
	}
	return tbl.collection.PutColumnarWideBlocks(blocks)
}

func recordCommittedPartitionLocked(tbl *table, pb *widePartitionBuf) {
	if !tbl.conflicts.recordWriteIfNoActive() && len(pb.pendingConflictSpans) > 0 {
		tbl.conflicts.recordBinary(pb)
	}
	pb.resetPendingConflictKeys()
	pb.pendingBlocks = nil
	pb.pendingBytes = 0
	pb.flushedToDisk = true
}

func (w *wideColumnarCopyWriter) commitPartitionPendingLocked(pb *widePartitionBuf) error {
	if len(pb.pendingBlocks) == 0 {
		return nil
	}
	tbl, err := w.ensurePartitionTableLocked(pb)
	if err != nil {
		return err
	}
	if err := putOrAppendWideBlocks(tbl, pb.flushedToDisk, pb.pendingBlocks); err != nil {
		return err
	}
	recordCommittedPartitionLocked(tbl, pb)
	return nil
}
