package driver

import (
	"bytes"
	"fmt"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

func (pb *widePartitionBuf) Len() int { return len(pb.pendingConflictSpans) }

func (pb *widePartitionBuf) Key(index int) []byte {
	sp := pb.pendingConflictSpans[index]
	return pb.pendingConflictArena[sp.start:sp.end]
}

func (pb *widePartitionBuf) appendPendingConflictKey(key []byte) {
	start := uint32(len(pb.pendingConflictArena))
	pb.pendingConflictArena = append(pb.pendingConflictArena, key...)
	pb.pendingConflictSpans = append(pb.pendingConflictSpans, wideKeySpan{
		start: start,
		end:   uint32(len(pb.pendingConflictArena)),
	})
}

func (pb *widePartitionBuf) appendPendingConflictSpans() {
	base := uint32(len(pb.pendingConflictArena))
	pb.pendingConflictArena = append(pb.pendingConflictArena, pb.keyArena...)
	pb.pendingConflictSpans = slices.Grow(pb.pendingConflictSpans, len(pb.keySpans))
	for _, sp := range pb.keySpans {
		pb.pendingConflictSpans = append(pb.pendingConflictSpans, wideKeySpan{
			start: base + sp.start,
			end:   base + sp.end,
		})
	}
}

func (pb *widePartitionBuf) resetPendingConflictKeys() {
	pb.pendingConflictArena = pb.pendingConflictArena[:0]
	pb.pendingConflictSpans = pb.pendingConflictSpans[:0]
}

func (pb *widePartitionBuf) buildKeys() [][]byte {
	n := len(pb.keySpans)
	if cap(pb.keys) < n {
		pb.keys = make([][]byte, n)
	} else {
		pb.keys = pb.keys[:n]
	}
	for i, sp := range pb.keySpans {
		pb.keys[i] = pb.keyArena[sp.start:sp.end:sp.end]
	}
	return pb.keys
}

func (pb *widePartitionBuf) resetBatch() {
	pb.wb.Reset()
	pb.keySpans = pb.keySpans[:0]
	pb.keys = pb.keys[:0]
	pb.keyArena = pb.keyArena[:0]
	pb.prevKey = pb.prevKey[:0]
}

func (pb *widePartitionBuf) resetBatchKeepPrev() {
	pb.wb.Reset()
	pb.keySpans = pb.keySpans[:0]
	pb.keys = pb.keys[:0]
	pb.keyArena = pb.keyArena[:0]
}

// checkExistingPKDup verifies that no PK value in pb.wb.Cols[w.pkPhysIdx]
// already exists in tbl.collection (works for both legacy VCSB leaves AND wide
// VCSB blocks whose physical keyBlock was cluster-rekeyed).
func (w *wideColumnarCopyWriter) checkExistingPKDup(tbl *table, pb *widePartitionBuf) error {
	if tbl == nil || tbl.collection == nil || pb.wb.Rows == 0 {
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
	pkCol := &pb.wb.Cols[w.pkPhysIdx]
	var (
		hasMinMax bool
		minI64    int64
		maxI64    int64
		minF64    float64
		maxF64    float64
		minB      []byte
		maxB      []byte
		i64Set    map[int64]struct{}
		f64Set    map[float64]struct{}
		strSet    *bytemap.Set
		wantFalse bool
		wantTrue  bool
		rawSc     durable.ColumnarRawScanScratch
		stripeBuf []byte
		decodeB   = columnbatch.GetBatch()
	)
	defer columnbatch.PutBatch(decodeB)

	switch w.pkType {
	case columnbatch.TypeInt64:
		i64Set = make(map[int64]struct{}, pb.wb.Rows)
		for r := 0; r < pb.wb.Rows; r++ {
			if pkCol.IsNull(r) {
				continue
			}
			v := pkCol.I64[r]
			if !hasMinMax {
				minI64, maxI64, hasMinMax = v, v, true
			} else {
				if v < minI64 {
					minI64 = v
				}
				if v > maxI64 {
					maxI64 = v
				}
			}
			i64Set[v] = struct{}{}
		}
	case columnbatch.TypeFloat64:
		f64Set = make(map[float64]struct{}, pb.wb.Rows)
		for r := 0; r < pb.wb.Rows; r++ {
			if pkCol.IsNull(r) {
				continue
			}
			v := pkCol.F64[r]
			if v == 0 {
				v = 0
			}
			if !hasMinMax {
				minF64, maxF64, hasMinMax = v, v, true
			} else {
				if v < minF64 {
					minF64 = v
				}
				if v > maxF64 {
					maxF64 = v
				}
			}
			f64Set[v] = struct{}{}
		}
	case columnbatch.TypeBool:
		for r := 0; r < pb.wb.Rows; r++ {
			if pkCol.IsNull(r) {
				continue
			}
			if pkCol.Bool(r) {
				wantTrue = true
			} else {
				wantFalse = true
			}
			hasMinMax = true
		}
	case columnbatch.TypeBytes:
		strSet = bytemap.NewSet(pb.wb.Rows)
		for r := 0; r < pb.wb.Rows; r++ {
			if pkCol.IsNull(r) {
				continue
			}
			b := pkCol.Bytes(r)
			if !hasMinMax {
				minB, maxB, hasMinMax = b, b, true
			} else {
				if bytes.Compare(b, minB) < 0 {
					minB = b
				}
				if bytes.Compare(b, maxB) > 0 {
					maxB = b
				}
			}
			strSet.Add(b)
		}
	default:
		keys := pb.buildKeys()
		dupKey, found, derr := tbl.collection.ContainsAnyColumnarKey(keys)
		if derr != nil {
			return derr
		}
		if found {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(dupKey))
		}
		return nil
	}
	if !hasMinMax {
		return nil
	}
	pkCols := []int{w.pkPhysIdx}
	var dupFound bool
	var dupDesc string
	scanErr := snap.ScanColumnarRawStripesInto(&rawSc, func(v *durable.ColumnarRawBlockView) error {
		sm := v.SkipMeta()
		if sm.Valid() {
			if w.pkType == columnbatch.TypeInt64 && sm.CanSkipInt64Range(w.pkPhysIdx, minI64, maxI64, true, true) {
				return nil
			}
			if w.pkType == columnbatch.TypeFloat64 && sm.CanSkipFloat64Range(w.pkPhysIdx, minF64, maxF64, true, true) {
				return nil
			}
			if w.pkType == columnbatch.TypeBool {
				if (!wantFalse || sm.CanSkipBoolEq(w.pkPhysIdx, false)) && (!wantTrue || sm.CanSkipBoolEq(w.pkPhysIdx, true)) {
					return nil
				}
			}
			if w.pkType == columnbatch.TypeBytes && sm.CanSkipBytesRange(w.pkPhysIdx, minB, maxB, true, true) {
				return nil
			}
		}
		stripe, merr := v.MaterializeStripeInto(stripeBuf)
		if merr != nil {
			return merr
		}
		if v.HasStripeOverflow() {
			stripeBuf = stripe
		}
		for start := 0; start < v.Rows(); start += columnbatch.MaxBatchRows {
			cr := min(columnbatch.MaxBatchRows, v.Rows()-start)
			if derr := columnbatch.DecodeWideStripeChunkInto(decodeB, stripe, start, cr, pkCols); derr != nil {
				return derr
			}
			col := &decodeB.Cols[0]
			for r := 0; r < cr; r++ {
				if col.IsNull(r) {
					continue
				}
				switch w.pkType {
				case columnbatch.TypeInt64:
					val := col.I64[r]
					if _, dup := i64Set[val]; dup {
						dupFound = true
						dupDesc = strconv.FormatInt(val, 10)
						return ErrDuplicatePrimaryKey
					}
				case columnbatch.TypeFloat64:
					val := col.F64[r]
					if val == 0 {
						val = 0
					}
					if _, dup := f64Set[val]; dup {
						dupFound = true
						dupDesc = strconv.FormatFloat(val, 'g', -1, 64)
						return ErrDuplicatePrimaryKey
					}
				case columnbatch.TypeBool:
					b := col.Bool(r)
					if (b && wantTrue) || (!b && wantFalse) {
						dupFound = true
						dupDesc = strconv.FormatBool(b)
						return ErrDuplicatePrimaryKey
					}
				default:
					val := col.Bytes(r)
					if strSet.Has(val) {
						dupFound = true
						dupDesc = string(val)
						return ErrDuplicatePrimaryKey
					}
				}
			}
		}
		return nil
	})
	if dupFound {
		return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, dupDesc)
	}
	return scanErr
}

// checkPendingBlocksPKDup verifies that no PK value in pb.wb.Cols[w.pkPhysIdx]
// already exists in any in-memory pre-encoded block in pb.pendingBlocks.
func (w *wideColumnarCopyWriter) checkPendingBlocksPKDup(pb *widePartitionBuf) error {
	if len(pb.pendingBlocks) == 0 || pb.wb.Rows == 0 {
		return nil
	}
	pkCol := &pb.wb.Cols[w.pkPhysIdx]
	var (
		i64Set    map[int64]struct{}
		f64Set    map[float64]struct{}
		strSet    *bytemap.Set
		wantFalse bool
		wantTrue  bool
		decodeB   = columnbatch.GetBatch()
		pkCols    = []int{w.pkPhysIdx}
	)
	defer columnbatch.PutBatch(decodeB)

	switch w.pkType {
	case columnbatch.TypeInt64:
		i64Set = make(map[int64]struct{}, pb.wb.Rows)
		for r := 0; r < pb.wb.Rows; r++ {
			if !pkCol.IsNull(r) {
				i64Set[pkCol.I64[r]] = struct{}{}
			}
		}
	case columnbatch.TypeFloat64:
		f64Set = make(map[float64]struct{}, pb.wb.Rows)
		for r := 0; r < pb.wb.Rows; r++ {
			if !pkCol.IsNull(r) {
				v := pkCol.F64[r]
				if v == 0 {
					v = 0
				}
				f64Set[v] = struct{}{}
			}
		}
	case columnbatch.TypeBool:
		for r := 0; r < pb.wb.Rows; r++ {
			if !pkCol.IsNull(r) {
				if pkCol.Bool(r) {
					wantTrue = true
				} else {
					wantFalse = true
				}
			}
		}
		if !wantFalse && !wantTrue {
			return nil
		}
	case columnbatch.TypeBytes:
		strSet = bytemap.NewSet(pb.wb.Rows)
		for r := 0; r < pb.wb.Rows; r++ {
			if !pkCol.IsNull(r) {
				strSet.Add(pkCol.Bytes(r))
			}
		}
	default:
		return nil
	}
	for bi := range pb.pendingBlocks {
		blk := &pb.pendingBlocks[bi]
		stripe := blk.Stripe()
		rows := blk.Rows()
		for start := 0; start < rows; start += columnbatch.MaxBatchRows {
			cr := min(columnbatch.MaxBatchRows, rows-start)
			if err := columnbatch.DecodeWideStripeChunkInto(decodeB, stripe, start, cr, pkCols); err != nil {
				return err
			}
			col := &decodeB.Cols[0]
			for r := 0; r < cr; r++ {
				if col.IsNull(r) {
					continue
				}
				switch w.pkType {
				case columnbatch.TypeInt64:
					val := col.I64[r]
					if _, dup := i64Set[val]; dup {
						return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, strconv.FormatInt(val, 10))
					}
				case columnbatch.TypeFloat64:
					val := col.F64[r]
					if val == 0 {
						val = 0
					}
					if _, dup := f64Set[val]; dup {
						return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, strconv.FormatFloat(val, 'g', -1, 64))
					}
				case columnbatch.TypeBool:
					b := col.Bool(r)
					if (b && wantTrue) || (!b && wantFalse) {
						return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, strconv.FormatBool(b))
					}
				default:
					val := col.Bytes(r)
					if strSet.Has(val) {
						return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(val))
					}
				}
			}
		}
	}
	return nil
}
