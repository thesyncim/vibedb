package driver

import (
	"bytes"
	"cmp"
	"math"
	"slices"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

func vrs1DeltaRowMatches(delta *durable.VRS1DeltaOverlay, preds []vrs1BoundPred, dr int) bool {
	for i := range preds {
		bp := &preds[i]
		if bp.skip {
			continue
		}
		isNull := delta.IsNull(bp.col, dr)
		if bp.exprKind == sqlast.ExprIsNull {
			if bp.negated {
				if isNull {
					return false
				}
			} else {
				if !isNull {
					return false
				}
			}
			continue
		}
		if isNull {
			return false
		}
		if !bp.evalDeltaValue(delta, dr) {
			return false
		}
	}
	return true
}

func vrs1DeltaRowInPKRange(delta *durable.VRS1DeltaOverlay, dr int, idx *durable.TableVRS1Index, preds []vrs1BoundPred) bool {
	if idx.PKCol < 0 {
		return true
	}
	pk := delta.PKVals[dr]
	for i := range preds {
		bp := &preds[i]
		if bp.col != idx.PKCol || bp.negated {
			continue
		}
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				if pk != bp.i1 {
					return false
				}
			case sqlast.OpGe:
				if pk < bp.i1 {
					return false
				}
			case sqlast.OpGt:
				if pk <= bp.i1 {
					return false
				}
			case sqlast.OpLe:
				if pk > bp.i1 {
					return false
				}
			case sqlast.OpLt:
				if pk >= bp.i1 {
					return false
				}
			}
		case sqlast.ExprBetween:
			if pk < bp.i1 || pk > bp.i2 {
				return false
			}
		}
	}
	return true
}

func (bp *vrs1BoundPred) evalDeltaValue(delta *durable.VRS1DeltaOverlay, dr int) bool {
	switch bp.kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		return evalVRS1OrderedPred(bp, delta.Ints[bp.col][dr], bp.i1, bp.i2, bp.iList)
	case durable.TypedColFloat64:
		v := delta.Floats[bp.col][dr]
		if math.IsNaN(v) {
			return false
		}
		return evalVRS1OrderedPred(bp, v, bp.f1, bp.f2, bp.fList)
	case durable.TypedColBool:
		return evalVRS1BoolPred(bp, delta.Bools[bp.col][dr])
	case durable.TypedColText:
		return evalVRS1OrderedPred(bp, byteview.String(delta.Texts[bp.col][dr]), bp.s1, bp.s2, bp.sList)
	}
	return false
}

func (r *vrs1Rows) prepareRangeDelta(
	idx *durable.TableVRS1Index,
	delta *durable.VRS1DeltaOverlay,
	lo, hi int,
	loVal, hiVal int64,
	desc bool,
) error {
	type pkTagged struct {
		pk  int64
		tag int
	}
	items := make([]pkTagged, 0, (hi-lo)+delta.RowCount)
	for row := lo; row < hi; row++ {
		if delta.BaseDead(row) {
			continue
		}
		pk, _, err := idx.ReadRowInt64(idx.PKCol, row)
		if err != nil {
			return err
		}
		items = append(items, pkTagged{pk: pk, tag: row})
	}
	for dr, pk := range delta.PKVals {
		if pk >= loVal && pk <= hiVal && !delta.RowDead(dr) {
			items = append(items, pkTagged{pk: pk, tag: idx.RowCount + dr})
		}
	}
	if len(items) == 0 {
		r.cur, r.end = 0, 0
		return nil
	}
	slices.SortFunc(items, func(a, b pkTagged) int { return cmp.Compare(a.pk, b.pk) })
	if desc {
		slices.Reverse(items)
	}
	rows := r.rowList[:0]
	for _, it := range items {
		rows = append(rows, it.tag)
	}
	r.rowList = rows
	return r.prepareTaggedRowOutput(idx, delta, r.plan, rows)
}

func (r *vrs1Rows) prepareScanDelta(
	idx *durable.TableVRS1Index,
	delta *durable.VRS1DeltaOverlay,
	hasLimit bool,
	limit int64,
) error {
	if hasLimit && limit == 0 {
		r.cur, r.end = 0, 0
		return nil
	}
	rows := r.rowList[:0]
	for row := range idx.RowCount {
		if delta.BaseDead(row) {
			continue
		}
		rows = append(rows, row)
		if hasLimit && int64(len(rows)) >= limit {
			break
		}
	}
	if !hasLimit || int64(len(rows)) < limit {
		for dr := range delta.RowCount {
			if delta.RowDead(dr) {
				continue
			}
			rows = append(rows, idx.RowCount+dr)
			if hasLimit && int64(len(rows)) >= limit {
				break
			}
		}
	}
	r.rowList = rows
	if len(rows) == 0 {
		r.cur, r.end = 0, 0
		return nil
	}
	return r.prepareTaggedRowOutput(idx, delta, r.plan, rows)
}

func (r *vrs1Rows) prepareTaggedRowOutput(
	idx *durable.TableVRS1Index,
	delta *durable.VRS1DeltaOverlay,
	plan vrs1QueryPlan,
	tags []int,
) error {
	nRows := len(tags)
	nCols := len(plan.projCols)
	if cap(r.cols) < nCols {
		r.cols = make([]vrs1ColBuf, nCols)
	} else {
		r.cols = r.cols[:nCols]
	}
	fc := getOrBuildVRS1FactCache(idx)
	for i, col := range plan.projCols {
		src, err := fc.liveCol(delta, col, plan.colKinds[i])
		if err != nil {
			return err
		}
		dst := &r.cols[i]
		dst.kind = src.kind
		dst.nulls = dst.nulls[:0]
		if len(src.nulls) != 0 {
			for pos, tag := range tags {
				if src.isNull(tag) {
					if len(dst.nulls) == 0 {
						need := (nRows + 7) >> 3
						if cap(dst.nulls) < need {
							dst.nulls = make([]byte, need)
						} else {
							dst.nulls = dst.nulls[:need]
							clear(dst.nulls)
						}
					}
					dst.nulls[pos>>3] |= 1 << (uint(pos) & 7)
				}
			}
		}
		switch src.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			dst.ints = slices.Grow(dst.ints[:0], nRows)
			for _, tag := range tags {
				dst.ints = append(dst.ints, src.ints[tag])
			}
		case durable.TypedColFloat64:
			dst.floats = slices.Grow(dst.floats[:0], nRows)
			for _, tag := range tags {
				dst.floats = append(dst.floats, src.floats[tag])
			}
		case durable.TypedColBool:
			dst.bools = slices.Grow(dst.bools[:0], nRows)
			for _, tag := range tags {
				dst.bools = append(dst.bools, src.bools[tag])
			}
		case durable.TypedColText:
			dst.tSpans = slices.Grow(dst.tSpans[:0], nRows)
			for _, tag := range tags {
				dst.tSpans = append(dst.tSpans, src.tSpans[tag])
			}
			// The texts belong to the table's columns, so release drops them.
			if i < 64 {
				r.colBorrowedMask |= 1 << uint(i)
			} else {
				r.colOverflowBorrowed = true
			}
		}
	}
	r.useRowList = false
	r.reverseSeq = false
	r.lateMat = false
	r.cur = 0
	r.end = nRows
	return nil
}

func vrs1CompareTaggedOrder(
	a, b, baseCount int,
	orderCB *vrs1ColBuf,
	delta *durable.VRS1DeltaOverlay,
	orderCol int,
	desc, nullsFirst bool,
) int {
	aNull := a >= baseCount && delta.IsNull(orderCol, a-baseCount) || a < baseCount && orderCB.isNull(a)
	bNull := b >= baseCount && delta.IsNull(orderCol, b-baseCount) || b < baseCount && orderCB.isNull(b)
	if aNull || bNull {
		if aNull == bNull {
			return cmp.Compare(a, b)
		}
		return cmpNulls(aNull, bNull, nullsFirst)
	}
	var c int
	switch orderCB.kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		va, vb := orderCB.ints[0], orderCB.ints[0]
		if a >= baseCount {
			va = delta.Ints[orderCol][a-baseCount]
		} else {
			va = orderCB.ints[a]
		}
		if b >= baseCount {
			vb = delta.Ints[orderCol][b-baseCount]
		} else {
			vb = orderCB.ints[b]
		}
		c = cmp.Compare(va, vb)
	case durable.TypedColFloat64:
		var va, vb float64
		if a >= baseCount {
			va = delta.Floats[orderCol][a-baseCount]
		} else {
			va = orderCB.floats[a]
		}
		if b >= baseCount {
			vb = delta.Floats[orderCol][b-baseCount]
		} else {
			vb = orderCB.floats[b]
		}
		c = cmp.Compare(va, vb)
	case durable.TypedColBool:
		var va, vb bool
		if a >= baseCount {
			va = delta.Bools[orderCol][a-baseCount]
		} else {
			va = orderCB.bools[a]
		}
		if b >= baseCount {
			vb = delta.Bools[orderCol][b-baseCount]
		} else {
			vb = orderCB.bools[b]
		}
		c = cmpBool(va, vb)
	case durable.TypedColText:
		var va, vb []byte
		if a >= baseCount {
			va = delta.Texts[orderCol][a-baseCount]
		} else {
			va = orderCB.tSpans[a]
		}
		if b >= baseCount {
			vb = delta.Texts[orderCol][b-baseCount]
		} else {
			vb = orderCB.tSpans[b]
		}
		c = bytes.Compare(va, vb)
	}
	if c != 0 {
		if desc {
			return -c
		}
		return c
	}
	return cmp.Compare(a, b)
}

func (r *vrs1Rows) foldDeltaAggRows(
	idx *durable.TableVRS1Index,
	delta *durable.VRS1DeltaOverlay,
	plan vrs1QueryPlan,
	preds []vrs1BoundPred,
	activePreds int,
	lo, hi int,
) error {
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
		gi := 0
		if plan.hasGroupBy {
			var key vrs1GroupKey
			var rawGroupText []byte
			if delta.IsNull(plan.groupCol, dr) {
				key.isNull = true
			} else {
				switch plan.groupKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					key.i64 = delta.Ints[plan.groupCol][dr]
				case durable.TypedColFloat64:
					v := delta.Floats[plan.groupCol][dr]
					if math.IsNaN(v) {
						return durable.ErrTableVRS1Schema
					}
					if v == 0 {
						v = 0
					}
					key.f64 = v
				case durable.TypedColBool:
					key.bol = delta.Bools[plan.groupCol][dr]
				case durable.TypedColText:
					rawGroupText = delta.Texts[plan.groupCol][dr]
				}
			}
			gi = r.ensureGroup(key, plan.groupKind, rawGroupText)
		}
		base := gi * r.numAggOutputs
		for ai, ao := range plan.aggOutputs {
			if ao.agg == sqlast.AggNone {
				continue
			}
			acc := &r.groupAggs[base+ai]
			if ao.agg == sqlast.AggCount && ao.col < 0 {
				acc.count++
				continue
			}
			if delta.IsNull(ao.col, dr) {
				continue
			}
			var cb vrs1ColBuf
			cb.kind = ao.colKind
			switch ao.colKind {
			case durable.TypedColInt64, durable.TypedColTimestamp:
				cb.ints = delta.Ints[ao.col]
			case durable.TypedColFloat64:
				cb.floats = delta.Floats[ao.col]
			case durable.TypedColBool:
				cb.bools = delta.Bools[ao.col]
			case durable.TypedColText:
				cb.tSpans = delta.Texts[ao.col]
			}
			if !foldVRS1AggRow(acc, ao.agg, ao.colKind, &cb, dr, &r.groupTextArena) {
				return durable.ErrTableVRS1Schema
			}
		}
	}
	return nil
}
