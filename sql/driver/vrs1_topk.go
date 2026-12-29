package driver

import (
	"bytes"
	"cmp"
	"slices"

	"github.com/thesyncim/vibedb/store/durable"
)

type vrs1TopKItem[T cmp.Ordered] struct {
	val T
	row int
}

type vrs1OrderEntry struct {
	row    int
	isNull bool
}

// topKWithDelta returns the first k rows in order from the base rows that
// still count and the overlay's rows, which are numbered from idx.RowCount.
func (r *vrs1Rows) topKWithDelta(
	idx *durable.TableVRS1Index, delta *durable.VRS1DeltaOverlay, plan vrs1QueryPlan,
	preds []vrs1BoundPred, activePreds int, orderCB *vrs1ColBuf, lo, hi, k int,
) []int {
	baseCount := idx.RowCount
	compare := func(a, b int) int {
		return vrs1CompareTaggedOrder(a, b, baseCount, orderCB, delta, plan.orderCol, plan.orderDesc, plan.orderNullsFirst)
	}
	// h is a heap with the last of the k best rows on top.
	h := r.rowList[:0]
	if cap(h) < k {
		h = make([]int, 0, k)
	}
	siftDown := func(i int) {
		for {
			m := 2*i + 1
			if m >= len(h) {
				return
			}
			if m+1 < len(h) && compare(h[m+1], h[m]) > 0 {
				m++
			}
			if compare(h[i], h[m]) >= 0 {
				return
			}
			h[i], h[m] = h[m], h[i]
			i = m
		}
	}
	offer := func(row int) {
		if len(h) < k {
			h = append(h, row)
			if len(h) == k {
				for i := k/2 - 1; i >= 0; i-- {
					siftDown(i)
				}
			}
			return
		}
		if compare(row, h[0]) < 0 {
			h[0] = row
			siftDown(0)
		}
	}
	// The overlay first: it is small, and it may already hold a good bound.
	for dr := range delta.RowCount {
		if delta.RowDead(dr) ||
			(lo != 0 || hi != baseCount) && !vrs1DeltaRowInPKRange(delta, dr, idx, preds) ||
			activePreds > 0 && !vrs1DeltaRowMatches(delta, preds, dr) {
			continue
		}
		offer(baseCount + dr)
	}
	ints := orderCB.ints
	isInt := !vrs1HasAnyNullByte(orderCB.nulls, baseCount) &&
		(plan.orderKind == durable.TypedColInt64 || plan.orderKind == durable.TypedColTimestamp)
	for row := lo; row < hi; row++ {
		if isInt && len(h) == k {
			// One comparison rules out nearly every row. The bound is the
			// worst row kept, wherever that row is.
			var worst int64
			if top := h[0]; top < baseCount {
				worst = ints[top]
			} else if delta.IsNull(plan.orderCol, top-baseCount) {
				if plan.orderNullsFirst {
					break // only NULLs can come first, and the base has none
				}
				isInt = false
				row--
				continue
			} else {
				worst = delta.Ints[plan.orderCol][top-baseCount]
			}
			if plan.orderDesc {
				for row < hi && ints[row] <= worst {
					row++
				}
			} else {
				for row < hi && ints[row] >= worst {
					row++
				}
			}
			if row == hi {
				break
			}
		}
		if delta.BaseDead(row) || activePreds > 0 && !r.rowMatches(preds, row) {
			continue
		}
		offer(row)
	}
	slices.SortFunc(h, compare)
	return h
}

func vrs1TopKNoNull[T cmp.Ordered](heap *[]vrs1TopKItem[T], rowList *[]int, vals []T, lo, hi, k int, desc bool) []int {
	h := (*heap)[:0]
	if cap(h) < k {
		h = make([]vrs1TopKItem[T], 0, k)
	}
	for row := lo; row < lo+k; row++ {
		h = append(h, vrs1TopKItem[T]{val: vals[row], row: row})
	}
	for i := k/2 - 1; i >= 0; i-- {
		vrs1SiftDown(h, i, desc)
	}
	thresh := h[0].val
	for row := lo + k; row < hi; row++ {
		v := vals[row]
		if (desc && v <= thresh) || (!desc && v >= thresh) {
			continue
		}
		h[0] = vrs1TopKItem[T]{val: v, row: row}
		vrs1SiftDown(h, 0, desc)
		thresh = h[0].val
	}
	slices.SortFunc(h, func(a, b vrs1TopKItem[T]) int {
		if c := cmp.Compare(a.val, b.val); c != 0 {
			if desc {
				return -c
			}
			return c
		}
		return cmp.Compare(a.row, b.row)
	})
	*heap = h
	rows := (*rowList)[:0]
	if cap(rows) < k {
		rows = make([]int, k)
	} else {
		rows = rows[:k]
	}
	for i := range k {
		rows[i] = h[i].row
	}
	*rowList = rows
	return rows
}

func vrs1TopKBetter[T cmp.Ordered](a, b vrs1TopKItem[T], minHeap bool) bool {
	if minHeap {
		return a.val < b.val || (a.val == b.val && a.row > b.row)
	}
	return a.val > b.val || (a.val == b.val && a.row > b.row)
}

func vrs1SiftDown[T cmp.Ordered](h []vrs1TopKItem[T], i int, minHeap bool) {
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		m := l
		if r := l + 1; r < n && vrs1TopKBetter(h[r], h[l], minHeap) {
			m = r
		}
		if vrs1TopKBetter(h[i], h[m], minHeap) {
			return
		}
		h[i], h[m] = h[m], h[i]
		i = m
	}
}

func (r *vrs1Rows) topKInt64NoNull(vals []int64, lo, hi, k int, desc bool) []int {
	return vrs1TopKNoNull(&r.heapI64, &r.rowList, vals, lo, hi, k, desc)
}

func (r *vrs1Rows) topKFloat64NoNull(vals []float64, lo, hi, k int, desc bool) []int {
	return vrs1TopKNoNull(&r.heapF64, &r.rowList, vals, lo, hi, k, desc)
}

func vrs1CompareOrderEntry(a, b vrs1OrderEntry, cb *vrs1ColBuf, desc, nullsFirst bool) int {
	if a.isNull || b.isNull {
		if a.isNull == b.isNull {
			return cmp.Compare(a.row, b.row)
		}
		return cmpNulls(a.isNull, b.isNull, nullsFirst)
	}
	var c int
	switch cb.kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		c = cmp.Compare(cb.ints[a.row], cb.ints[b.row])
	case durable.TypedColFloat64:
		c = cmp.Compare(cb.floats[a.row], cb.floats[b.row])
	case durable.TypedColBool:
		c = cmpBool(cb.bools[a.row], cb.bools[b.row])
	case durable.TypedColText:
		c = bytes.Compare(cb.tSpans[a.row], cb.tSpans[b.row])
	}
	if c != 0 {
		if desc {
			return -c
		}
		return c
	}
	return cmp.Compare(a.row, b.row)
}

func vrs1OrderHeapSiftDown(h []vrs1OrderEntry, i int, cb *vrs1ColBuf, desc, nullsFirst bool) {
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		worst := l
		if r := l + 1; r < n && vrs1CompareOrderEntry(h[r], h[l], cb, desc, nullsFirst) > 0 {
			worst = r
		}
		if vrs1CompareOrderEntry(h[i], h[worst], cb, desc, nullsFirst) >= 0 {
			return
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}

func (r *vrs1Rows) prepareSelectedOutput(idx *durable.TableVRS1Index, plan vrs1QueryPlan, rows []int) error {
	n := len(plan.projCols)
	if cap(r.cols) < n {
		r.cols = make([]vrs1ColBuf, n)
	} else {
		r.cols = r.cols[:n]
	}
	useLate := len(rows) > 0 && len(rows) <= vrs1LateMatLimitCap && len(rows)*4 < idx.RowCount
	if useLate {
		r.lateMat = true
		if cap(r.lateMask) < n {
			r.lateMask = make([]bool, n)
			r.lateInts = make([][]int64, n)
			r.lateTxts = make([][][]byte, n)
			r.lateBufs = make([][]byte, n)
			r.lateNuls = make([][]bool, n)
		} else {
			r.lateMask = r.lateMask[:n]
			r.lateInts = r.lateInts[:n]
			r.lateTxts = r.lateTxts[:n]
			r.lateBufs = r.lateBufs[:n]
			r.lateNuls = r.lateNuls[:n]
		}
		clear(r.lateMask)
	}
	for i, col := range plan.projCols {
		kind := plan.colKinds[i]
		// Reuse already-decoded column from filter/order stage when available.
		reused := -1
		for wi, wc := range r.workMap {
			if wc == col {
				reused = wi
				break
			}
		}
		if reused >= 0 {
			r.cols[i] = r.workCols[reused]
			if i < 64 {
				r.colBorrowedMask |= 1 << uint(i)
			} else {
				r.colOverflowBorrowed = true
			}
			continue
		}
		if i < 64 {
			r.colBorrowedMask &^= 1 << uint(i)
		}
		// Late-materialize untouched int64 / text columns for small LIMIT K.
		if useLate && (kind == durable.TypedColInt64 || kind == durable.TypedColTimestamp) {
			r.lateMask[i] = true
			vals := r.lateInts[i][:0]
			nuls := r.lateNuls[i][:0]
			for _, row := range rows {
				v, isNull, err := idx.ReadRowInt64(col, row)
				if err != nil {
					return err
				}
				vals = append(vals, v)
				nuls = append(nuls, isNull)
			}
			r.lateInts[i], r.lateNuls[i] = vals, nuls
			continue
		}
		if useLate && kind == durable.TypedColText {
			r.lateMask[i] = true
			buf := r.lateBufs[i][:0]
			offs := r.lateInts[i][:0]
			nuls := r.lateNuls[i][:0]
			for _, row := range rows {
				start := len(buf)
				next, isNull, err := idx.ReadRowText(buf, col, row, &r.scratch)
				if err != nil {
					return err
				}
				buf = next
				offs = append(offs, int64(start), int64(len(buf)))
				nuls = append(nuls, isNull)
			}
			spans := r.lateTxts[i][:0]
			for j := range rows {
				spans = append(spans, buf[offs[j*2]:offs[j*2+1]])
			}
			r.lateBufs[i], r.lateInts[i], r.lateTxts[i], r.lateNuls[i] = buf, offs, spans, nuls
			continue
		}
		if err := projectVRS1ColInto(&r.cols[i], idx, col, kind, &r.scratch, true); err != nil {
			return err
		}
	}
	return nil
}
