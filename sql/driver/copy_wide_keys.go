package driver

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/orderedkey"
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

func buildKeySlices(dst [][]byte, arena []byte, spans []wideKeySpan) [][]byte {
	n := len(spans)
	if cap(dst) < n {
		dst = make([][]byte, n)
	} else {
		dst = dst[:n]
	}
	for i, sp := range spans {
		dst[i] = arena[sp.start:sp.end:sp.end]
	}
	return dst
}

func (pb *widePartitionBuf) buildKeys() [][]byte {
	pb.keys = buildKeySlices(pb.keys, pb.keyArena, pb.keySpans)
	return pb.keys
}

func (pb *widePartitionBuf) resetBatch() {
	pb.resetBatchKeepPrev()
	pb.prevKey = pb.prevKey[:0]
}

func (pb *widePartitionBuf) resetBatchKeepPrev() {
	pb.wb.Reset()
	pb.keySpans = pb.keySpans[:0]
	pb.keys = pb.keys[:0]
	pb.keyArena = pb.keyArena[:0]
}

// widePKDupSet summarizes a partition batch's primary keys for skip-meta
// pruning and duplicate probing across both on-disk and pending wide blocks.
type widePKDupSet struct {
	pkType    columnbatch.ColType
	hasMinMax bool
	minI64    int64
	maxI64    int64
	minF64    float64
	maxF64    float64
	minB      []byte
	maxB      []byte
	i64Set    uint64Set
	f64Set    uint64Set
	strSet    *bytemap.Set
	wantFalse bool
	wantTrue  bool
}

func buildWidePKDupSet(pkCol *columnbatch.Column, rows int, pkType columnbatch.ColType, trackBounds bool) (widePKDupSet, bool) {
	ds := widePKDupSet{pkType: pkType}
	switch pkType {
	case columnbatch.TypeInt64:
		ds.i64Set = newUint64Set(rows)
		for r := range rows {
			if pkCol.IsNull(r) {
				continue
			}
			v := pkCol.I64[r]
			if trackBounds {
				if !ds.hasMinMax {
					ds.minI64, ds.maxI64 = v, v
				} else {
					ds.minI64 = min(ds.minI64, v)
					ds.maxI64 = max(ds.maxI64, v)
				}
			}
			ds.hasMinMax = true
			ds.i64Set.add(uint64(v))
		}
	case columnbatch.TypeFloat64:
		ds.f64Set = newUint64Set(rows)
		for r := range rows {
			if pkCol.IsNull(r) {
				continue
			}
			v := pkCol.F64[r]
			if v == 0 {
				v = 0
			}
			if trackBounds {
				if !ds.hasMinMax {
					ds.minF64, ds.maxF64 = v, v
				} else {
					ds.minF64 = min(ds.minF64, v)
					ds.maxF64 = max(ds.maxF64, v)
				}
			}
			ds.hasMinMax = true
			ds.f64Set.add(math.Float64bits(v))
		}
	case columnbatch.TypeBool:
		for r := range rows {
			if pkCol.IsNull(r) {
				continue
			}
			if pkCol.Bool(r) {
				ds.wantTrue = true
			} else {
				ds.wantFalse = true
			}
			ds.hasMinMax = true
		}
	case columnbatch.TypeBytes:
		ds.strSet = bytemap.NewSet(rows)
		for r := range rows {
			if pkCol.IsNull(r) {
				continue
			}
			b := pkCol.Bytes(r)
			if trackBounds {
				if !ds.hasMinMax {
					ds.minB, ds.maxB = b, b
				} else if bytes.Compare(b, ds.minB) < 0 {
					ds.minB = b
				} else if bytes.Compare(b, ds.maxB) > 0 {
					ds.maxB = b
				}
			}
			ds.hasMinMax = true
			ds.strSet.Add(b)
		}
	default:
		return ds, false
	}
	return ds, true
}

func (ds *widePKDupSet) canSkip(sm storeio.WideBlockSkipView, pkPhysIdx int) bool {
	if !sm.Valid() {
		return false
	}
	switch ds.pkType {
	case columnbatch.TypeInt64:
		return sm.CanSkipInt64Range(pkPhysIdx, ds.minI64, ds.maxI64, true, true)
	case columnbatch.TypeFloat64:
		return sm.CanSkipFloat64Range(pkPhysIdx, ds.minF64, ds.maxF64, true, true)
	case columnbatch.TypeBool:
		return (!ds.wantFalse || sm.CanSkipBoolEq(pkPhysIdx, false)) && (!ds.wantTrue || sm.CanSkipBoolEq(pkPhysIdx, true))
	case columnbatch.TypeBytes:
		return sm.CanSkipBytesRange(pkPhysIdx, ds.minB, ds.maxB, true, true)
	default:
		return false
	}
}

func (ds *widePKDupSet) findDupInStripe(stripe []byte, rows int, pkCols []int, decodeB *columnbatch.Batch) (string, bool, error) {
	for start := 0; start < rows; start += columnbatch.MaxBatchRows {
		cr := min(columnbatch.MaxBatchRows, rows-start)
		if err := columnbatch.DecodeWideStripeChunkInto(decodeB, stripe, start, cr, pkCols); err != nil {
			return "", false, err
		}
		col := &decodeB.Cols[0]
		for r := range cr {
			if col.IsNull(r) {
				continue
			}
			switch ds.pkType {
			case columnbatch.TypeInt64:
				val := col.I64[r]
				if ds.i64Set.has(uint64(val)) {
					return strconv.FormatInt(val, 10), true, nil
				}
			case columnbatch.TypeFloat64:
				val := col.F64[r]
				if val == 0 {
					val = 0
				}
				if ds.f64Set.has(math.Float64bits(val)) {
					return strconv.FormatFloat(val, 'g', -1, 64), true, nil
				}
			case columnbatch.TypeBool:
				b := col.Bool(r)
				if (b && ds.wantTrue) || (!b && ds.wantFalse) {
					return strconv.FormatBool(b), true, nil
				}
			default:
				val := col.Bytes(r)
				if ds.strSet.Has(val) {
					return string(val), true, nil
				}
			}
		}
	}
	return "", false, nil
}

func encodeCompositeKeyFromBatchRow(
	dst []byte,
	cols []columnbatch.Column,
	row int,
	pkColKinds []pkColKind,
	maxKeyBytes int,
) ([]byte, bool) {
	start := len(dst)
	for k, kind := range pkColKinds {
		col := &cols[k]
		if col.IsNull(row) {
			return dst[:start], false
		}
		rem := maxKeyBytes - (len(dst) - start)
		switch kind {
		case pkKindInt64, pkKindInt4, pkKindInt2:
			var tmp [16]byte
			enc := orderedkey.AppendInt64Ascending(tmp[:0], col.I64[row])
			if len(enc) > rem {
				return dst[:start], false
			}
			dst = append(dst, enc...)
		case pkKindUUID:
			var ok bool
			dst, ok = appendCanonicalUUIDTextOrderedKey(dst, col.Bytes(row), rem)
			if !ok {
				return dst[:start], false
			}
		case pkKindText:
			raw := col.Bytes(row)
			if len(raw)+2 > rem {
				return dst[:start], false
			}
			var ok bool
			dst, ok = orderedkey.AppendString(dst, raw, orderedkey.Ascending)
			if !ok || len(dst)-start > maxKeyBytes {
				return dst[:start], false
			}
		case pkKindBool:
			if rem < 1 {
				return dst[:start], false
			}
			dst, _ = orderedkey.AppendBool(dst, col.Bool(row), orderedkey.Ascending)
		default:
			return dst[:start], false
		}
	}
	return dst, true
}

func buildCompositeKeyDupSet(pb *widePartitionBuf) *bytemap.Set {
	s := bytemap.NewSet(max(len(pb.keySpans), 16))
	for _, sp := range pb.keySpans {
		s.Add(pb.keyArena[sp.start:sp.end])
	}
	return s
}

func (w *wideColumnarCopyWriter) findCompositeDupInStripe(
	stripe []byte,
	rows int,
	dupSet *bytemap.Set,
	decodeB *columnbatch.Batch,
	keyBuf []byte,
) ([]byte, string, bool, error) {
	for start := 0; start < rows; start += columnbatch.MaxBatchRows {
		cr := min(columnbatch.MaxBatchRows, rows-start)
		if err := columnbatch.DecodeWideStripeChunkInto(decodeB, stripe, start, cr, w.pkPhysIdxs); err != nil {
			return keyBuf, "", false, err
		}
		for r := range cr {
			enc, ok := encodeCompositeKeyFromBatchRow(keyBuf[:0], decodeB.Cols, r, w.pkColKinds, w.limits.MaxKeyBytes)
			keyBuf = enc
			if !ok {
				continue
			}
			if dupSet.Has(enc) {
				return keyBuf, string(enc), true, nil
			}
		}
	}
	return keyBuf, "", false, nil
}

func (w *wideColumnarCopyWriter) checkExistingCompositePKDup(tbl *table, pb *widePartitionBuf) error {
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
	dupSet := buildCompositeKeyDupSet(pb)
	// Build leading-column min/max bounds for skip-meta pruning on wide blocks.
	leadDS, leadOK := buildWidePKDupSet(&pb.wb.Cols[w.pkPhysIdxs[0]], pb.wb.Rows, w.pkTypes[0], true)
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
		if leadOK && leadDS.hasMinMax && leadDS.canSkip(v.SkipMeta(), w.pkPhysIdxs[0]) {
			return nil
		}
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

func (w *wideColumnarCopyWriter) checkPendingCompositePKDup(pb *widePartitionBuf) error {
	if len(pb.pendingBlocks) == 0 || pb.wb.Rows == 0 {
		return nil
	}
	dupSet := buildCompositeKeyDupSet(pb)
	decodeB := columnbatch.GetBatch()
	defer columnbatch.PutBatch(decodeB)
	var keyBuf []byte
	for bi := range pb.pendingBlocks {
		blk := &pb.pendingBlocks[bi]
		var dup bool
		var desc string
		var err error
		keyBuf, desc, dup, err = w.findCompositeDupInStripe(blk.Stripe(), blk.Rows(), dupSet, decodeB, keyBuf)
		if err != nil {
			return err
		}
		if dup {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, desc)
		}
	}
	return nil
}

// checkExistingPKDup verifies that no PK value in pb.wb.Cols[w.pkPhysIdx]
// already exists in tbl.collection (works for both legacy VCSB leaves AND wide
// VCSB blocks whose physical keyBlock was cluster-rekeyed).
func (w *wideColumnarCopyWriter) checkExistingPKDup(tbl *table, pb *widePartitionBuf) error {
	if len(w.pkPhysIdxs) > 1 {
		return w.checkExistingCompositePKDup(tbl, pb)
	}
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
	ds, supported := buildWidePKDupSet(&pb.wb.Cols[w.pkPhysIdx], pb.wb.Rows, w.pkType, true)
	if !supported {
		dupKey, found, derr := tbl.collection.ContainsAnyColumnarKey(pb.buildKeys())
		if derr != nil {
			return derr
		}
		if found {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, string(dupKey))
		}
		return nil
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
		if ds.canSkip(v.SkipMeta(), w.pkPhysIdx) {
			return nil
		}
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

// checkPendingBlocksPKDup verifies that no PK value in pb.wb.Cols[w.pkPhysIdx]
// already exists in any in-memory pre-encoded block in pb.pendingBlocks.
func (w *wideColumnarCopyWriter) checkPendingBlocksPKDup(pb *widePartitionBuf) error {
	if len(w.pkPhysIdxs) > 1 {
		return w.checkPendingCompositePKDup(pb)
	}
	if len(pb.pendingBlocks) == 0 || pb.wb.Rows == 0 {
		return nil
	}
	ds, supported := buildWidePKDupSet(&pb.wb.Cols[w.pkPhysIdx], pb.wb.Rows, w.pkType, false)
	if !supported || !ds.hasMinMax {
		return nil
	}
	decodeB := columnbatch.GetBatch()
	defer columnbatch.PutBatch(decodeB)
	pkCols := []int{w.pkPhysIdx}
	for bi := range pb.pendingBlocks {
		blk := &pb.pendingBlocks[bi]
		desc, dup, err := ds.findDupInStripe(blk.Stripe(), blk.Rows(), pkCols, decodeB)
		if err != nil {
			return err
		}
		if dup {
			return fmt.Errorf("%w: %q", ErrDuplicatePrimaryKey, desc)
		}
	}
	return nil
}
