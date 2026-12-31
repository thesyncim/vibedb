package driver

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strconv"
	"unicode/utf8"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/textscan"
)

func isWideCopySpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\r' || b == '\n' || b == '\f' || b == '\v'
}

func skipWideArrayWSAndComma(inner []byte, i int) (int, bool) {
	for i < len(inner) && isWideCopySpace(inner[i]) {
		i++
	}
	if i < len(inner) {
		if inner[i] != ',' {
			return i, false
		}
		i++
		if i == len(inner) {
			return i, false
		}
	}
	return i, true
}

func parseWideBoolLiteral(raw []byte) (bool, bool) {
	switch len(raw) {
	case 1:
		if raw[0] == 't' || raw[0] == 'T' || raw[0] == '1' {
			return true, true
		}
		if raw[0] == 'f' || raw[0] == 'F' || raw[0] == '0' {
			return false, true
		}
	case 4:
		if (raw[0]|0x20) == 't' && (raw[1]|0x20) == 'r' && (raw[2]|0x20) == 'u' && (raw[3]|0x20) == 'e' {
			return true, true
		}
	case 5:
		if (raw[0]|0x20) == 'f' && (raw[1]|0x20) == 'a' && (raw[2]|0x20) == 'l' && (raw[3]|0x20) == 's' && (raw[4]|0x20) == 'e' {
			return false, true
		}
	}
	return false, false
}

func isPlainWideArrayInt(raw []byte) bool {
	if len(raw) == 0 {
		return false
	}
	i := 0
	if raw[0] == '-' {
		i = 1
	}
	if i >= len(raw) || raw[i] < '0' || raw[i] > '9' {
		return false
	}
	if raw[i] == '0' && i+1 < len(raw) {
		return false
	}
	for ; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return false
		}
	}
	return true
}

func appendWideArrayScalar(dst, rawElem []byte, elemKind arrayElemKind, boolArr, allowNull bool) ([]byte, bool) {
	if allowNull && len(rawElem) == 4 &&
		(rawElem[0]|0x20) == 'n' && (rawElem[1]|0x20) == 'u' &&
		(rawElem[2]|0x20) == 'l' && (rawElem[3]|0x20) == 'l' {
		return append(dst, "null"...), true
	}
	if elemKind == arrElemInt {
		v, perr := strconv.ParseInt(string(rawElem), 10, 64)
		if perr != nil {
			return dst, false
		}
		return strconv.AppendInt(dst, v, 10), true
	}
	if boolArr {
		b, ok := parseWideBoolLiteral(rawElem)
		if !ok {
			return dst, false
		}
		if b {
			return append(dst, "true"...), true
		}
		return append(dst, "false"...), true
	}
	if allowNull && elemKind == arrElemAuto {
		if isPlainWideArrayInt(rawElem) {
			if v, perr := strconv.ParseInt(string(rawElem), 10, 64); perr == nil {
				return strconv.AppendInt(dst, v, 10), true
			}
		}
		if len(rawElem) == 1 && (rawElem[0] == 't' || rawElem[0] == 'T' || rawElem[0] == 'f' || rawElem[0] == 'F') {
			if rawElem[0] == 't' || rawElem[0] == 'T' {
				return append(dst, "true"...), true
			}
			return append(dst, "false"...), true
		}
		if len(rawElem) == 4 && (rawElem[0]|0x20) == 't' && (rawElem[1]|0x20) == 'r' && (rawElem[2]|0x20) == 'u' && (rawElem[3]|0x20) == 'e' {
			return append(dst, "true"...), true
		}
		if len(rawElem) == 5 && (rawElem[0]|0x20) == 'f' && (rawElem[1]|0x20) == 'a' && (rawElem[2]|0x20) == 'l' && (rawElem[3]|0x20) == 's' && (rawElem[4]|0x20) == 'e' {
			return append(dst, "false"...), true
		}
	}
	dst = append(dst, '"')
	for j := range rawElem {
		dst = textscan.AppendJSONEscapedByte(dst, rawElem[j])
	}
	return append(dst, '"'), true
}

func appendWidePGArrayToJSON(dst, src []byte, elemKind arrayElemKind, boolArr bool) ([]byte, bool) {
	if len(src) < 2 || src[0] != '{' || src[len(src)-1] != '}' || !utf8.Valid(src) {
		return dst, false
	}
	start := len(dst)
	dst = append(dst, '[')
	inner := src[1 : len(src)-1]
	allSpace := true
	for _, b := range inner {
		if !isWideCopySpace(b) {
			allSpace = false
			break
		}
	}
	if allSpace {
		return append(dst, ']'), true
	}
	var unescBuf [64]byte
	first := true
	for i := 0; i < len(inner); {
		if !first {
			dst = append(dst, ',')
		}
		first = false
		for i < len(inner) && isWideCopySpace(inner[i]) {
			i++
		}
		if i >= len(inner) {
			return dst[:start], false
		}
		if inner[i] == '{' {
			depth := 0
			inQuote := false
			subStart := i
			for i < len(inner) {
				c := inner[i]
				if inQuote {
					if c == '\\' && i+1 < len(inner) {
						i += 2
						continue
					}
					if c == '"' {
						inQuote = false
					}
					i++
					continue
				}
				if c == '"' {
					inQuote = true
				} else if c == '{' {
					depth++
				} else if c == '}' {
					depth--
					if depth == 0 {
						i++
						break
					}
				}
				i++
			}
			if depth != 0 {
				return dst[:start], false
			}
			var ok bool
			dst, ok = appendWidePGArrayToJSON(dst, inner[subStart:i], elemKind, boolArr)
			if !ok {
				return dst[:start], false
			}
			i, ok = skipWideArrayWSAndComma(inner, i)
			if !ok {
				return dst[:start], false
			}
			continue
		}
		if inner[i] == '"' {
			i++
			unesc := unescBuf[:0]
			closed := false
			for i < len(inner) {
				c := inner[i]
				if c == '\\' {
					if i+1 >= len(inner) {
						return dst[:start], false
					}
					i++
					unesc = append(unesc, inner[i])
					i++
					continue
				}
				if c == '"' {
					if i+1 < len(inner) && inner[i+1] == '"' {
						unesc = append(unesc, '"')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				unesc = append(unesc, c)
				i++
			}
			if !closed {
				return dst[:start], false
			}
			var ok bool
			dst, ok = appendWideArrayScalar(dst, unesc, elemKind, boolArr, false)
			if !ok {
				return dst[:start], false
			}
			i, ok = skipWideArrayWSAndComma(inner, i)
			if !ok {
				return dst[:start], false
			}
			continue
		}
		unesc := unescBuf[:0]
		hadEscape := false
		lastNonSpace := 0
		for i < len(inner) && inner[i] != ',' {
			c := inner[i]
			if c == '\\' {
				if i+1 >= len(inner) {
					return dst[:start], false
				}
				hadEscape = true
				i++
				unesc = append(unesc, inner[i])
				lastNonSpace = len(unesc)
				i++
				continue
			}
			if c == '{' || c == '}' || c == '"' {
				return dst[:start], false
			}
			unesc = append(unesc, c)
			if !isWideCopySpace(c) {
				lastNonSpace = len(unesc)
			}
			i++
		}
		rawElem := unesc[:lastNonSpace]
		if i < len(inner) && inner[i] == ',' {
			i++
			if i == len(inner) {
				return dst[:start], false
			}
		}
		if len(rawElem) == 0 {
			return dst[:start], false
		}
		var ok bool
		dst, ok = appendWideArrayScalar(dst, rawElem, elemKind, boolArr, !hadEscape)
		if !ok {
			return dst[:start], false
		}
	}
	return append(dst, ']'), true
}

func appendWideDynamicJSON(dstCol *columnbatch.Column, raw []byte) {
	r := dstCol.Rows
	if r >= storeio.ColumnarWideLeafMaxRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	w := r >> 6
	for len(dstCol.Nulls) <= w {
		dstCol.Nulls = append(dstCol.Nulls, 0)
	}
	off := len(dstCol.Arena)
	dstCol.Arena = append(dstCol.Arena, raw...)
	dstCol.Kinds = append(dstCol.Kinds, uint8(columnbatch.DynJSON))
	dstCol.Words = append(dstCol.Words, columnbatch.PackRef(off, len(raw)))
	dstCol.Rows++
}

func (w *wideColumnarCopyWriter) appendWideDynamicRun(
	dstCol *columnbatch.Column,
	cb *CopyColumnBatch,
	ds wideDynSpec,
	specName string,
	start, end int,
) error {
	hasNulls := cb.NullCount > 0
	data, offs := cb.Data, cb.Offsets
	for r := start; r < end; r++ {
		if hasNulls && cb.IsNull(r) {
			dstCol.AppendWideNull()
			continue
		}
		trimmed := bytes.TrimSpace(data[offs[r]:offs[r+1]])
		var payload []byte
		switch ds.kind {
		case wideDynArray:
			if len(trimmed) >= 2 && trimmed[0] == '{' && trimmed[len(trimmed)-1] == '}' {
				var ok bool
				w.dynScratch, ok = appendWidePGArrayToJSON(w.dynScratch[:0], trimmed, ds.elemKind, ds.boolArr)
				if !ok {
					return fmt.Errorf("invalid input syntax for type array in column %q", specName)
				}
				payload = w.dynScratch
			} else if len(trimmed) > 0 && trimmed[0] == '[' && vibejson.Validate(trimmed) == nil {
				payload = trimmed
			} else {
				return fmt.Errorf("invalid input syntax for type array in column %q", specName)
			}
		case wideDynJSON, wideDynJSONB:
			if len(trimmed) == 0 || vibejson.Validate(trimmed) != nil {
				label := "json"
				if ds.kind == wideDynJSONB {
					label = "jsonb"
				}
				return fmt.Errorf("invalid input syntax for type %s in column %q", label, specName)
			}
			payload = trimmed
		default:
			return fmt.Errorf("vibedb: unsupported dynamic column %q", specName)
		}
		if len(payload) > columnbatch.MaxCellLen {
			return fmt.Errorf("vibedb: columnar column %q value of %d bytes exceeds the %d-byte cell limit: %w",
				specName, len(payload), columnbatch.MaxCellLen, durable.ErrDocumentTooLarge)
		}
		appendWideDynamicJSON(dstCol, payload)
	}
	return nil
}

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

func (w *wideColumnarCopyWriter) appendColRunToWide(dstCol *columnbatch.Column, cb *CopyColumnBatch, typ columnbatch.ColType, specName string, physIdx, start, end int) error {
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
		var typed typedColumn
		if physIdx < len(w.colTyped) {
			typed = w.colTyped[physIdx]
		}
		isFloat4 := typed.kind == typedFloat4
		if cb.Kind == CopyColumnInt64 {
			ints := cb.Ints
			for r := start; r < end; r++ {
				if hasNulls && cb.IsNull(r) {
					dstCol.AppendWideNull()
					continue
				}
				f := float64(ints[r])
				if isFloat4 {
					f32, ferr := normalizeFloat4Value(f, &typed)
					if ferr != nil {
						return ferr
					}
					f = float64(f32)
				}
				dstCol.AppendWideFloat64(f)
			}
		} else {
			floats := cb.Floats
			for r := start; r < end; r++ {
				if hasNulls && cb.IsNull(r) {
					dstCol.AppendWideNull()
					continue
				}
				f := floats[r]
				if isFloat4 {
					f32, ferr := normalizeFloat4Value(f, &typed)
					if ferr != nil {
						return ferr
					}
					f = float64(f32)
				} else {
					if math.IsNaN(f) || math.IsInf(f, 0) {
						return fmt.Errorf("vibedb: non-finite float in column %q", specName)
					}
					if f == 0 {
						f = 0
					}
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
		var typed typedColumn
		if physIdx < len(w.colTyped) {
			typed = w.colTyped[physIdx]
		}
		if typed.kind == typedNone {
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
		} else {
			for r := start; r < end; r++ {
				if hasNulls && cb.IsNull(r) {
					dstCol.AppendWideNull()
					continue
				}
				out, err := w.canonicalizeWideBytes(&typed, data[offs[r]:offs[r+1]])
				if err != nil {
					return err
				}
				if err := validateWideBytesCell(specName, out); err != nil {
					return err
				}
				dstCol.AppendWideBytes(out)
			}
		}
	case columnbatch.TypeDynamic:
		var ds wideDynSpec
		if physIdx < len(w.dynSpecs) {
			ds = w.dynSpecs[physIdx]
		}
		return w.appendWideDynamicRun(dstCol, cb, ds, specName, start, end)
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
			if err := w.appendColRunToWide(&pb.wb.Cols[pi], cb, w.colTypes[pi], w.specs[pi].Name, pi, start, chunkEnd); err != nil {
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
		return w.appendToPartitionLocked(w.parentName, cols, 0, rows)
	}

	// Fast path for numeric range-partitioned batches (e.g. chronological logs):
	// check whether the entire batch falls in a single partition bucket before
	// falling back to per-row routing.
	if w.partKeyType == columnbatch.TypeInt64 && w.pm != nil && w.pm.IntervalNS > 0 && cols[w.inputForPhys[w.partKeyPhysIdx]].NullCount == 0 {
		pkCB := &cols[w.inputForPhys[w.partKeyPhysIdx]]
		k0 := pkCB.Ints[0]
		if bStart, bEnd, ok := alignedBucket(k0, w.pm.IntervalNS); ok {
			same := true
			minK, maxK := k0, k0
			for r := 1; r < rows; r++ {
				kv := pkCB.Ints[r]
				if kv < bStart || kv >= bEnd {
					same = false
					break
				}
				if kv < minK {
					minK = kv
				} else if kv > maxK {
					maxK = kv
				}
			}
			if same {
				childName, isDefault, found := w.pm.findForKey(k0, "", true)
				if !found {
					var err error
					if childName, err = w.createAutoPartitionLocked(bStart); err != nil {
						return err
					}
					return w.appendToPartitionLocked(childName, cols, 0, rows)
				}
				if !isDefault {
					for i := range w.pm.Children {
						ch := &w.pm.Children[i]
						if ch.Name == childName {
							if childContainsKey(*ch, minK, "", true) && childContainsKey(*ch, maxK, "", true) {
								return w.appendToPartitionLocked(childName, cols, 0, rows)
							}
							break
						}
					}
				}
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
			if childName, err = w.createAutoPartitionLocked(bStart); err != nil {
				return err
			}
		}
		if r == 0 {
			runStart, runTarget = 0, childName
			continue
		}
		if childName != runTarget {
			if err := w.appendToPartitionLocked(runTarget, cols, runStart, r); err != nil {
				return err
			}
			runStart, runTarget = r, childName
		}
	}
	return w.appendToPartitionLocked(runTarget, cols, runStart, rows)
}

func (w *wideColumnarCopyWriter) appendToPartitionLocked(partName string, cols []CopyColumnBatch, start, end int) error {
	pb, err := w.getOrCreateBufLocked(partName)
	if err != nil {
		return err
	}
	return w.appendRunToPartitionLocked(pb, cols, start, end)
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
	// Non-empty existing partitions, tables needing legacy re-seal, or
	// out-of-order PK batches on unclustered tables (which must preserve
	// canonical PK ordering for point lookups) use flushPartitionLocked.
	if pb.hadExisting || pb.needsSeal || (len(w.clusterByCols) == 0 && !pb.strictlyAsc) {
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

	// Stage encoded blocks in memory until flushAllLocked so validation errors
	// or ROLLBACK never leave partial writes visible in tbl.collection.
	if pb.pendingBytes >= widePendingFlushBytes {
		if err := w.waitPartitionPrep(pb); err != nil {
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
	if !pb.hadExisting && !pb.flushedToDisk && tbl.collection != nil && !tbl.collection.IsEmpty() {
		pb.hadExisting = true
		return ErrTransactionConflict
	}
	if err := putOrAppendWideBlocks(tbl, pb.flushedToDisk, pb.pendingBlocks); err != nil {
		return err
	}
	recordCommittedPartitionLocked(tbl, pb)
	return nil
}
