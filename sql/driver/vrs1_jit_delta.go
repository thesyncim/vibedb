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
		v := delta.Ints[bp.col][dr]
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return v == bp.i1
			case sqlast.OpNe:
				return v != bp.i1
			case sqlast.OpLt:
				return v < bp.i1
			case sqlast.OpLe:
				return v <= bp.i1
			case sqlast.OpGt:
				return v > bp.i1
			case sqlast.OpGe:
				return v >= bp.i1
			}
		case sqlast.ExprBetween:
			in := v >= bp.i1 && v <= bp.i2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.iList {
				if v == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColFloat64:
		v := delta.Floats[bp.col][dr]
		if math.IsNaN(v) {
			return false
		}
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return v == bp.f1
			case sqlast.OpNe:
				return v != bp.f1
			case sqlast.OpLt:
				return v < bp.f1
			case sqlast.OpLe:
				return v <= bp.f1
			case sqlast.OpGt:
				return v > bp.f1
			case sqlast.OpGe:
				return v >= bp.f1
			}
		case sqlast.ExprBetween:
			in := v >= bp.f1 && v <= bp.f2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.fList {
				if v == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColBool:
		v := delta.Bools[bp.col][dr]
		switch bp.exprKind {
		case sqlast.ExprCompare:
			if bp.op == sqlast.OpEq {
				return v == bp.b1
			}
			return v != bp.b1
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.bList {
				if v == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColText:
		raw := byteview.String(delta.Texts[bp.col][dr])
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return raw == bp.s1
			case sqlast.OpNe:
				return raw != bp.s1
			case sqlast.OpLt:
				return raw < bp.s1
			case sqlast.OpLe:
				return raw <= bp.s1
			case sqlast.OpGt:
				return raw > bp.s1
			case sqlast.OpGe:
				return raw >= bp.s1
			}
		case sqlast.ExprBetween:
			in := raw >= bp.s1 && raw <= bp.s2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := false
			for _, x := range bp.sList {
				if raw == x {
					found = true
					break
				}
			}
			if bp.negated {
				return !found
			}
			return found
		}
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
	aNull := false
	if a >= baseCount {
		aNull = delta.IsNull(orderCol, a-baseCount)
	} else {
		aNull = len(orderCB.nulls) != 0 && (orderCB.nulls[a>>3]&(1<<(uint(a)&7))) != 0
	}
	bNull := false
	if b >= baseCount {
		bNull = delta.IsNull(orderCol, b-baseCount)
	} else {
		bNull = len(orderCB.nulls) != 0 && (orderCB.nulls[b>>3]&(1<<(uint(b)&7))) != 0
	}
	if aNull || bNull {
		if aNull == bNull {
			if a < b {
				return -1
			}
			if a > b {
				return 1
			}
			return 0
		}
		if aNull == nullsFirst {
			return -1
		}
		return 1
	}
	var c int
	switch orderCB.kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		var va, vb int64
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
		if va < vb {
			c = -1
		} else if va > vb {
			c = 1
		}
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
		if va < vb {
			c = -1
		} else if va > vb {
			c = 1
		}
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
		if va != vb {
			if !va {
				c = -1
			} else {
				c = 1
			}
		}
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
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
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
			acc.count++
			switch ao.agg {
			case sqlast.AggCount:
			case sqlast.AggSum, sqlast.AggAvg:
				if ao.colKind == durable.TypedColInt64 || ao.colKind == durable.TypedColTimestamp {
					next, ok := vrs1SafeAddI64(acc.sumI64, delta.Ints[ao.col][dr])
					if !ok {
						return durable.ErrTableVRS1Schema
					}
					acc.sumI64 = next
					acc.hasVal = true
				} else {
					acc.sumF64 += delta.Floats[ao.col][dr]
					acc.hasVal = true
				}
			case sqlast.AggMin:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					v := delta.Ints[ao.col][dr]
					if !acc.hasVal || v < acc.minI64 {
						acc.minI64 = v
						acc.hasVal = true
					}
				case durable.TypedColFloat64:
					v := delta.Floats[ao.col][dr]
					if !acc.hasVal || v < acc.minF64 {
						acc.minF64 = v
						acc.hasVal = true
					}
				case durable.TypedColBool:
					v := delta.Bools[ao.col][dr]
					if !acc.hasVal || (!v && acc.minBol) {
						acc.minBol = v
						acc.hasVal = true
					}
				case durable.TypedColText:
					raw := delta.Texts[ao.col][dr]
					if !acc.hasVal || bytes.Compare(raw, r.groupTextArena[acc.minOff:acc.minOff+acc.minLen]) < 0 {
						acc.minOff = uint32(len(r.groupTextArena))
						acc.minLen = uint32(len(raw))
						r.groupTextArena = append(r.groupTextArena, raw...)
						acc.hasVal = true
					}
				}
			case sqlast.AggMax:
				switch ao.colKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					v := delta.Ints[ao.col][dr]
					if !acc.hasVal || v > acc.maxI64 {
						acc.maxI64 = v
						acc.hasVal = true
					}
				case durable.TypedColFloat64:
					v := delta.Floats[ao.col][dr]
					if !acc.hasVal || v > acc.maxF64 {
						acc.maxF64 = v
						acc.hasVal = true
					}
				case durable.TypedColBool:
					v := delta.Bools[ao.col][dr]
					if !acc.hasVal || (v && !acc.maxBol) {
						acc.maxBol = v
						acc.hasVal = true
					}
				case durable.TypedColText:
					raw := delta.Texts[ao.col][dr]
					if !acc.hasVal || bytes.Compare(raw, r.groupTextArena[acc.maxOff:acc.maxOff+acc.maxLen]) > 0 {
						acc.maxOff = uint32(len(r.groupTextArena))
						acc.maxLen = uint32(len(raw))
						r.groupTextArena = append(r.groupTextArena, raw...)
						acc.hasVal = true
					}
				}
			}
		}
	}
	return nil
}
