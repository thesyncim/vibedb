package driver

import (
	"slices"

	"github.com/thesyncim/vibedb/store/durable"
)

func (r *vrs1Rows) finishRowListOutput(idx *durable.TableVRS1Index, delta *durable.VRS1DeltaOverlay, plan vrs1QueryPlan, rows []int) error {
	r.rowList = rows
	r.useRowList = true
	r.cur, r.end = 0, len(rows)
	if len(rows) == 0 {
		return nil
	}
	if delta != nil {
		return r.prepareTaggedRowOutput(idx, delta, plan, rows)
	}
	return r.prepareSelectedOutput(idx, plan, rows)
}

func (r *vrs1Rows) collectRows(idx *durable.TableVRS1Index, delta *durable.VRS1DeltaOverlay, preds []vrs1BoundPred, activePreds, lo, hi int, hasLimit bool, limit int64) []int {
	rows := r.rowList[:0]
	for row := lo; row < hi; row++ {
		if delta.BaseDead(row) {
			continue
		}
		if activePreds == 0 || r.rowMatches(preds, row) {
			rows = append(rows, row)
			if hasLimit && int64(len(rows)) >= limit {
				return rows
			}
		}
	}
	if delta != nil {
		for dr := range delta.RowCount {
			if delta.RowDead(dr) {
				continue
			}
			if (lo != 0 || hi != idx.RowCount) && !vrs1DeltaRowInPKRange(delta, dr, idx, preds) {
				continue
			}
			if activePreds > 0 && !vrs1DeltaRowMatches(delta, preds, dr) {
				continue
			}
			rows = append(rows, idx.RowCount+dr)
			if hasLimit && int64(len(rows)) >= limit {
				return rows
			}
		}
	}
	return rows
}

func (r *vrs1Rows) execExtended(vc *stmtVRS1Cache, idx *durable.TableVRS1Index, delta *durable.VRS1DeltaOverlay, plan vrs1QueryPlan, preds []vrs1BoundPred, alwaysNone bool, limit int64) error {
	r.workMap = r.workMap[:0]
	r.workCols = r.workCols[:0]

	if plan.shape == vrs1ShapeAgg {
		return r.execAgg(vc, idx, delta, plan, preds, alwaysNone, limit)
	}

	if alwaysNone || (plan.hasLimit && limit == 0) {
		r.cur, r.end = 0, 0
		return nil
	}

	lo, hi, err := narrowPKRange(idx, preds)
	if err != nil {
		return err
	}
	if lo >= hi && delta == nil {
		r.cur, r.end = 0, 0
		return nil
	}

	// Count remaining active (non-PK-consumed) predicates and load only their columns.
	activePreds := 0
	for i := range preds {
		if preds[i].skip {
			continue
		}
		activePreds++
		slot, err := r.loadCachedOrWorkCol(vc, idx, preds[i].col, preds[i].kind)
		if err != nil {
			return err
		}
		preds[i].bufIdx = slot
	}

	// Fast PK-ordered shortcut: rows inside VRS1 are already sorted ascending by pkCol.
	if delta == nil && plan.hasOrder && idx.PKCol >= 0 && plan.orderCol == idx.PKCol && activePreds == 0 {
		if plan.hasLimit && limit > 0 && limit <= vrs1LateMatLimitCap && int(limit)*4 < hi-lo {
			k := int(limit)
			rows := r.rowList[:0]
			if cap(rows) < k {
				rows = make([]int, k)
			} else {
				rows = rows[:k]
			}
			for i := range k {
				if plan.orderDesc {
					rows[i] = hi - 1 - i
				} else {
					rows[i] = lo + i
				}
			}
			return r.finishRowListOutput(idx, nil, plan, rows)
		}
		if plan.orderDesc {
			start := lo
			if plan.hasLimit && limit < int64(hi-lo) {
				start = hi - int(limit)
			}
			r.cur, r.end = start, hi
			r.reverseSeq = true
		} else {
			end := hi
			if plan.hasLimit && limit < int64(hi-lo) {
				end = lo + int(limit)
			}
			r.cur, r.end = lo, end
			r.reverseSeq = false
		}
		return r.prepareColumns(idx)
	}

	// FilterScan without ORDER BY.
	if !plan.hasOrder {
		if delta == nil && activePreds == 0 {
			end := hi
			if plan.hasLimit && limit < int64(hi-lo) {
				end = lo + int(limit)
			}
			r.cur, r.end = lo, end
			return r.prepareColumns(idx)
		}
		if delta == nil && !plan.hasLimit && activePreds > 0 {
			if jRows, handled, jErr := r.tryExecVRS1FilterJIT(vc, idx, delta, preds, lo, hi); jErr == nil && handled {
				return r.finishRowListOutput(idx, nil, plan, jRows)
			}
		}
		rows := r.collectRows(idx, delta, preds, activePreds, lo, hi, plan.hasLimit, limit)
		return r.finishRowListOutput(idx, delta, plan, rows)
	}

	return r.execOrderBy(vc, idx, delta, plan, preds, activePreds, lo, hi, limit)
}

func (r *vrs1Rows) execOrderBy(vc *stmtVRS1Cache, idx *durable.TableVRS1Index, delta *durable.VRS1DeltaOverlay, plan vrs1QueryPlan, preds []vrs1BoundPred, activePreds, lo, hi int, limit int64) error {
	// ORDER BY <col> [ASC|DESC] [NULLS FIRST|LAST] [LIMIT K].
	orderSlot, err := r.loadCachedOrWorkCol(vc, idx, plan.orderCol, plan.orderKind)
	if err != nil {
		return err
	}
	orderCB := &r.workCols[orderSlot]
	hasNulls := len(orderCB.nulls) != 0

	// Live DynamicTopKScanner over cached block zone maps.
	if delta == nil && activePreds == 0 && lo == 0 && hi == idx.RowCount && plan.hasLimit && limit > 0 && limit < int64(hi-lo) {
		if handled, tkErr := r.tryExecVRS1DynamicTopK(vc, idx, plan, lo, hi, int(limit)); tkErr != nil {
			return tkErr
		} else if handled {
			return nil
		}
	}

	// Ultra-fast non-null, no-filter Top-K path for int64 / float64.
	if delta == nil && activePreds == 0 && !hasNulls && plan.hasLimit && limit > 0 && limit < int64(hi-lo) {
		k := int(limit)
		if plan.orderKind == durable.TypedColInt64 || plan.orderKind == durable.TypedColTimestamp {
			return r.finishRowListOutput(idx, nil, plan, r.topKInt64NoNull(orderCB.ints, lo, hi, k, plan.orderDesc))
		}
		if plan.orderKind == durable.TypedColFloat64 {
			return r.finishRowListOutput(idx, nil, plan, r.topKFloat64NoNull(orderCB.floats, lo, hi, k, plan.orderDesc))
		}
	}

	if delta != nil {
		if plan.hasLimit && limit > 0 && limit < int64(hi-lo) {
			return r.finishRowListOutput(idx, delta, plan, r.topKWithDelta(idx, delta, plan, preds, activePreds, orderCB, lo, hi, int(limit)))
		}
		rows := r.collectRows(idx, delta, preds, activePreds, lo, hi, false, -1)
		baseCount := idx.RowCount
		orderColIdx := plan.orderCol
		slices.SortFunc(rows, func(a, b int) int {
			return vrs1CompareTaggedOrder(a, b, baseCount, orderCB, delta, orderColIdx, plan.orderDesc, plan.orderNullsFirst)
		})
		if plan.hasLimit && limit >= 0 && int64(len(rows)) > limit {
			rows = rows[:int(limit)]
		}
		return r.finishRowListOutput(idx, delta, plan, rows)
	}

	// General Top-K heap when LIMIT K is smaller than range, else full sort.
	if plan.hasLimit && limit > 0 && limit < int64(hi-lo) {
		k := int(limit)
		h := r.orderHeap[:0]
		if cap(h) < k {
			h = make([]vrs1OrderEntry, 0, k)
		}
		for row := lo; row < hi; row++ {
			if activePreds > 0 && !r.rowMatches(preds, row) {
				continue
			}
			isNull := hasNulls && orderCB.isNull(row)
			cand := vrs1OrderEntry{row: row, isNull: isNull}
			if len(h) < k {
				h = append(h, cand)
				if len(h) == k {
					for i := k/2 - 1; i >= 0; i-- {
						vrs1OrderHeapSiftDown(h, i, orderCB, plan.orderDesc, plan.orderNullsFirst)
					}
				}
				continue
			}
			// h[0] is the worst element among the current top-K.
			if vrs1CompareOrderEntry(cand, h[0], orderCB, plan.orderDesc, plan.orderNullsFirst) < 0 {
				h[0] = cand
				vrs1OrderHeapSiftDown(h, 0, orderCB, plan.orderDesc, plan.orderNullsFirst)
			}
		}
		r.orderHeap = h
		slices.SortFunc(h, func(a, b vrs1OrderEntry) int {
			return vrs1CompareOrderEntry(a, b, orderCB, plan.orderDesc, plan.orderNullsFirst)
		})
		rows := r.rowList[:0]
		if cap(rows) < len(h) {
			rows = make([]int, len(h))
		} else {
			rows = rows[:len(h)]
		}
		for i := range h {
			rows[i] = h[i].row
		}
		return r.finishRowListOutput(idx, nil, plan, rows)
	}

	// Full sort (no LIMIT or LIMIT >= range).
	rows := r.collectRows(idx, nil, preds, activePreds, lo, hi, false, -1)
	slices.SortFunc(rows, func(a, b int) int {
		aNull := hasNulls && orderCB.isNull(a)
		bNull := hasNulls && orderCB.isNull(b)
		return vrs1CompareOrderEntry(vrs1OrderEntry{row: a, isNull: aNull}, vrs1OrderEntry{row: b, isNull: bNull}, orderCB, plan.orderDesc, plan.orderNullsFirst)
	})
	if plan.hasLimit && int64(len(rows)) > limit {
		rows = rows[:int(limit)]
	}
	return r.finishRowListOutput(idx, nil, plan, rows)
}

func (r *vrs1Rows) preparePoint(idx *durable.TableVRS1Index) error {
	r.isPoint = true
	n := len(r.plan.projCols)
	if cap(r.pointTxt) < n {
		r.pointTxt = make([][]byte, n)
		r.pointInt = make([]int64, n)
		r.pointNul = make([]bool, n)
		r.pointFlt = make([]float64, n)
		r.pointBol = make([]bool, n)
	} else {
		r.pointTxt = r.pointTxt[:n]
		r.pointInt = r.pointInt[:n]
		r.pointNul = r.pointNul[:n]
		r.pointFlt = r.pointFlt[:n]
		r.pointBol = r.pointBol[:n]
	}
	row := r.cur
	if len(r.cachedCols) == n {
		r.pointFromCache = true
		for i := range r.cachedCols {
			cb := &r.cachedCols[i]
			if len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0 {
				r.pointNul[i] = true
				continue
			}
			r.pointNul[i] = false
			switch r.plan.colKinds[i] {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				r.pointInt[i] = cb.ints[row]
			case durable.TypedColFloat64:
				r.pointFlt[i] = cb.floats[row]
			case durable.TypedColBool:
				r.pointBol[i] = cb.bools[row]
			case durable.TypedColText:
				r.pointTxt[i] = cb.tSpans[row]
			default:
				return durable.ErrTableVRS1Schema
			}
		}
		return nil
	}
	if cap(r.cols) < n {
		r.cols = make([]vrs1ColBuf, n)
	} else {
		r.cols = r.cols[:n]
	}
	for i, col := range r.plan.projCols {
		kind := r.plan.colKinds[i]
		switch kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			v, isNull, err := idx.ReadRowInt64(col, row)
			if err != nil {
				return err
			}
			r.pointInt[i] = v
			r.pointNul[i] = isNull
		case durable.TypedColText:
			raw, isNull, err := idx.ReadRowText(r.pointTxt[i][:0], col, row, &r.scratch)
			if err != nil {
				return err
			}
			r.pointTxt[i] = raw
			r.pointNul[i] = isNull
		case durable.TypedColFloat64:
			cb := &r.cols[i]
			vals, nulls, err := idx.ProjectFloat64ColumnInto(cb.floats[:0], cb.nulls[:0], col, &r.scratch)
			if err != nil {
				return err
			}
			cb.floats, cb.nulls = vals, nulls
			r.pointNul[i] = len(nulls) != 0 && (nulls[row>>3]&(1<<(uint(row)&7))) != 0
			r.pointFlt[i] = vals[row]
		case durable.TypedColBool:
			cb := &r.cols[i]
			vals, nulls, err := idx.ProjectBoolColumnInto(cb.bools[:0], cb.nulls[:0], col)
			if err != nil {
				return err
			}
			cb.bools, cb.nulls = vals, nulls
			r.pointNul[i] = len(nulls) != 0 && (nulls[row>>3]&(1<<(uint(row)&7))) != 0
			r.pointBol[i] = vals[row]
		default:
			return durable.ErrTableVRS1Schema
		}
	}
	return nil
}

func (r *vrs1Rows) prepareColumns(idx *durable.TableVRS1Index) error {
	if len(r.cachedCols) == len(r.plan.projCols) {
		return nil
	}
	n := len(r.plan.projCols)
	if cap(r.cols) < n {
		r.cols = make([]vrs1ColBuf, n)
	} else {
		r.cols = r.cols[:n]
	}
	for i, col := range r.plan.projCols {
		if err := projectVRS1ColInto(&r.cols[i], idx, col, r.plan.colKinds[i], &r.scratch, true); err != nil {
			return err
		}
	}
	return nil
}
