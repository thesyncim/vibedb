package driver

import (
	"bytes"
	"cmp"
	"slices"

	"github.com/thesyncim/vibedb/store/durable"
)

type vrs1TopKI64 struct {
	val int64
	row int
}

type vrs1TopKF64 struct {
	val float64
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

func (r *vrs1Rows) topKInt64NoNull(vals []int64, lo, hi, k int, desc bool) []int {
	h := r.heapI64[:0]
	if cap(h) < k {
		h = make([]vrs1TopKI64, 0, k)
	}
	if desc {
		// Min-heap of largest K values; h[0] is smallest accepted threshold.
		for row := lo; row < lo+k; row++ {
			h = append(h, vrs1TopKI64{val: vals[row], row: row})
		}
		for i := k/2 - 1; i >= 0; i-- {
			vrs1SiftDownI64Min(h, i)
		}
		thresh := h[0].val
		for row := lo + k; row < hi; row++ {
			v := vals[row]
			if v <= thresh {
				continue
			}
			h[0] = vrs1TopKI64{val: v, row: row}
			vrs1SiftDownI64Min(h, 0)
			thresh = h[0].val
		}
		slices.SortFunc(h, func(a, b vrs1TopKI64) int {
			if a.val != b.val {
				return cmp.Compare(b.val, a.val)
			}
			return cmp.Compare(a.row, b.row)
		})
	} else {
		// Max-heap of smallest K values; h[0] is largest accepted threshold.
		for row := lo; row < lo+k; row++ {
			h = append(h, vrs1TopKI64{val: vals[row], row: row})
		}
		for i := k/2 - 1; i >= 0; i-- {
			vrs1SiftDownI64Max(h, i)
		}
		thresh := h[0].val
		for row := lo + k; row < hi; row++ {
			v := vals[row]
			if v >= thresh {
				continue
			}
			h[0] = vrs1TopKI64{val: v, row: row}
			vrs1SiftDownI64Max(h, 0)
			thresh = h[0].val
		}
		slices.SortFunc(h, func(a, b vrs1TopKI64) int {
			if a.val != b.val {
				return cmp.Compare(a.val, b.val)
			}
			return cmp.Compare(a.row, b.row)
		})
	}
	r.heapI64 = h
	rows := r.rowList[:0]
	if cap(rows) < k {
		rows = make([]int, k)
	} else {
		rows = rows[:k]
	}
	for i := range k {
		rows[i] = h[i].row
	}
	return rows
}

func vrs1SiftDownI64Min(h []vrs1TopKI64, i int) {
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		m := l
		if r := l + 1; r < n && (h[r].val < h[l].val || (h[r].val == h[l].val && h[r].row > h[l].row)) {
			m = r
		}
		if h[i].val < h[m].val || (h[i].val == h[m].val && h[i].row > h[m].row) {
			return
		}
		h[i], h[m] = h[m], h[i]
		i = m
	}
}

func vrs1SiftDownI64Max(h []vrs1TopKI64, i int) {
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		m := l
		if r := l + 1; r < n && (h[r].val > h[l].val || (h[r].val == h[l].val && h[r].row > h[l].row)) {
			m = r
		}
		if h[i].val > h[m].val || (h[i].val == h[m].val && h[i].row > h[m].row) {
			return
		}
		h[i], h[m] = h[m], h[i]
		i = m
	}
}

func (r *vrs1Rows) topKFloat64NoNull(vals []float64, lo, hi, k int, desc bool) []int {
	h := r.heapF64[:0]
	if cap(h) < k {
		h = make([]vrs1TopKF64, 0, k)
	}
	if desc {
		for row := lo; row < lo+k; row++ {
			h = append(h, vrs1TopKF64{val: vals[row], row: row})
		}
		for i := k/2 - 1; i >= 0; i-- {
			vrs1SiftDownF64Min(h, i)
		}
		thresh := h[0].val
		for row := lo + k; row < hi; row++ {
			v := vals[row]
			if v <= thresh {
				continue
			}
			h[0] = vrs1TopKF64{val: v, row: row}
			vrs1SiftDownF64Min(h, 0)
			thresh = h[0].val
		}
		slices.SortFunc(h, func(a, b vrs1TopKF64) int {
			if c := cmp.Compare(b.val, a.val); c != 0 {
				return c
			}
			return cmp.Compare(a.row, b.row)
		})
	} else {
		for row := lo; row < lo+k; row++ {
			h = append(h, vrs1TopKF64{val: vals[row], row: row})
		}
		for i := k/2 - 1; i >= 0; i-- {
			vrs1SiftDownF64Max(h, i)
		}
		thresh := h[0].val
		for row := lo + k; row < hi; row++ {
			v := vals[row]
			if v >= thresh {
				continue
			}
			h[0] = vrs1TopKF64{val: v, row: row}
			vrs1SiftDownF64Max(h, 0)
			thresh = h[0].val
		}
		slices.SortFunc(h, func(a, b vrs1TopKF64) int {
			if c := cmp.Compare(a.val, b.val); c != 0 {
				return c
			}
			return cmp.Compare(a.row, b.row)
		})
	}
	r.heapF64 = h
	rows := r.rowList[:0]
	if cap(rows) < k {
		rows = make([]int, k)
	} else {
		rows = rows[:k]
	}
	for i := range k {
		rows[i] = h[i].row
	}
	return rows
}

func vrs1SiftDownF64Min(h []vrs1TopKF64, i int) {
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		m := l
		if r := l + 1; r < n && (h[r].val < h[l].val || (h[r].val == h[l].val && h[r].row > h[l].row)) {
			m = r
		}
		if h[i].val < h[m].val || (h[i].val == h[m].val && h[i].row > h[m].row) {
			return
		}
		h[i], h[m] = h[m], h[i]
		i = m
	}
}

func vrs1SiftDownF64Max(h []vrs1TopKF64, i int) {
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		m := l
		if r := l + 1; r < n && (h[r].val > h[l].val || (h[r].val == h[l].val && h[r].row > h[l].row)) {
			m = r
		}
		if h[i].val > h[m].val || (h[i].val == h[m].val && h[i].row > h[m].row) {
			return
		}
		h[i], h[m] = h[m], h[i]
		i = m
	}
}

func vrs1CompareOrderEntry(a, b vrs1OrderEntry, cb *vrs1ColBuf, desc, nullsFirst bool) int {
	if a.isNull || b.isNull {
		if a.isNull == b.isNull {
			return cmp.Compare(a.row, b.row)
		}
		if a.isNull == nullsFirst {
			return -1
		}
		return 1
	}
	var c int
	switch cb.kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		c = cmp.Compare(cb.ints[a.row], cb.ints[b.row])
	case durable.TypedColFloat64:
		c = cmp.Compare(cb.floats[a.row], cb.floats[b.row])
	case durable.TypedColBool:
		if cb.bools[a.row] != cb.bools[b.row] {
			if !cb.bools[a.row] {
				c = -1
			} else {
				c = 1
			}
		}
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
		cb := &r.cols[i]
		cb.kind = kind
		var err error
		switch kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			cb.ints, cb.nulls, err = idx.ProjectInt64ColumnInto(cb.ints[:0], cb.nulls[:0], col)
		case durable.TypedColFloat64:
			cb.floats, cb.nulls, err = idx.ProjectFloat64ColumnInto(cb.floats[:0], cb.nulls[:0], col, &r.scratch)
		case durable.TypedColBool:
			cb.bools, cb.nulls, err = idx.ProjectBoolColumnInto(cb.bools[:0], cb.nulls[:0], col)
		case durable.TypedColText:
			cb.tBytes, cb.tSpans, cb.nulls, err = idx.ProjectTextColumnInto(cb.tBytes[:0], cb.tSpans[:0], cb.nulls[:0], col, &r.scratch)
		default:
			return durable.ErrTableVRS1Schema
		}
		if err != nil {
			return err
		}
	}
	return nil
}
