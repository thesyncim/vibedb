package query

import (
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

// --- Compact Dense Direct-Indexed & Sparse Flat Open-Addressed GROUP BY ---

func applyOrderDir(cmp int, dir Direction) int {
	if dir.descending() {
		return -cmp
	}
	return cmp
}

func compareOrderedInt64(a, b int64, dir Direction) int {
	var cmp int
	switch {
	case a < b:
		cmp = -1
	case a > b:
		cmp = 1
	}
	return applyOrderDir(cmp, dir)
}

func compareOrderedFloat64(a, b float64, dir Direction) int {
	var cmp int
	switch {
	case a < b:
		cmp = -1
	case a > b:
		cmp = 1
	case math.IsNaN(a) && !math.IsNaN(b):
		cmp = 1
	case !math.IsNaN(a) && math.IsNaN(b):
		cmp = -1
	}
	return applyOrderDir(cmp, dir)
}

// compareOrderedRatioI64 compares sumA/cntA vs sumB/cntB (cntA>0, cntB>0) with
// exact 128-bit signed cross-multiplication.
func compareOrderedRatioI64(sumA, cntA, sumB, cntB int64, dir Direction) int {
	var cmp int
	switch {
	case sumA < 0 && sumB >= 0:
		cmp = -1
	case sumA >= 0 && sumB < 0:
		cmp = 1
	case sumA >= 0:
		hiA, loA := bits.Mul64(uint64(sumA), uint64(cntB))
		hiB, loB := bits.Mul64(uint64(sumB), uint64(cntA))
		switch {
		case hiA < hiB || (hiA == hiB && loA < loB):
			cmp = -1
		case hiA > hiB || (hiA == hiB && loA > loB):
			cmp = 1
		}
	default:
		hiA, loA := bits.Mul64(absUint64(sumA), uint64(cntB))
		hiB, loB := bits.Mul64(absUint64(sumB), uint64(cntA))
		switch {
		case hiA > hiB || (hiA == hiB && loA > loB):
			cmp = -1
		case hiA < hiB || (hiA == hiB && loA < loB):
			cmp = 1
		}
	}
	return applyOrderDir(cmp, dir)
}

func absUint64(v int64) uint64 {
	if v >= 0 {
		return uint64(v)
	}
	return uint64(-(v + 1)) + 1
}

func (r *Result) applyGroupPostHeaders(headers []string) {
	for ci := 0; ci < len(headers) && ci < len(r.Columns); ci++ {
		r.Columns[ci].Header = headers[ci]
	}
}

func (a *columnarAggState) compare(b *columnarAggState, dir Direction) (int, bool) {
	switch a.kind {
	case aggCount:
		return compareOrderedInt64(a.count, b.count, dir), true
	case aggSum:
		if a.count == 0 || b.count == 0 {
			return compareOrderedNulls(a.count == 0, b.count == 0, dir), true
		}
		if a.colType != b.colType || a.scale != b.scale {
			return 0, false
		}
		switch a.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			return compareOrderedInt64(a.sumI64, b.sumI64, dir), true
		case columnbatch.TypeFloat64:
			return compareOrderedFloat64(a.sumF64, b.sumF64, dir), true
		default:
			return 0, false
		}
	case aggAvg:
		if a.count == 0 || b.count == 0 {
			return compareOrderedNulls(a.count == 0, b.count == 0, dir), true
		}
		if a.colType != b.colType || a.scale != b.scale {
			return 0, false
		}
		switch a.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			return compareOrderedRatioI64(a.sumI64, a.count, b.sumI64, b.count, dir), true
		case columnbatch.TypeFloat64:
			return compareOrderedFloat64(a.sumF64/float64(a.count), b.sumF64/float64(b.count), dir), true
		default:
			return 0, false
		}
	case aggMin:
		if !a.hasExtreme || !b.hasExtreme {
			return compareOrderedNulls(!a.hasExtreme, !b.hasExtreme, dir), true
		}
		if a.colType != b.colType || a.scale != b.scale {
			return 0, false
		}
		switch a.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			return compareOrderedInt64(a.minI64, b.minI64, dir), true
		case columnbatch.TypeFloat64:
			return compareOrderedFloat64(a.minF64, b.minF64, dir), true
		default:
			return 0, false
		}
	case aggMax:
		if !a.hasExtreme || !b.hasExtreme {
			return compareOrderedNulls(!a.hasExtreme, !b.hasExtreme, dir), true
		}
		if a.colType != b.colType || a.scale != b.scale {
			return 0, false
		}
		switch a.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			return compareOrderedInt64(a.maxI64, b.maxI64, dir), true
		case columnbatch.TypeFloat64:
			return compareOrderedFloat64(a.maxF64, b.maxF64, dir), true
		default:
			return 0, false
		}
	default:
		return 0, false
	}
}

func (pa *columnarGroupTable) comparePostOrder(ea *columnarGroupEntry,
	pb *columnarGroupTable, eb *columnarGroupEntry,
	cols []planColumn,
	order []planGroupPostOrder,
) (int, bool) {
	for _, ord := range order {
		pc := cols[ord.colIdx]
		if pc.agg == aggNone && pc.slot >= 0 {
			ka := &pa.keys[ea.keyStart+pc.slot]
			kb := &pb.keys[eb.keyStart+pc.slot]
			if !ka.isNull && !kb.isNull && (ka.typ != kb.typ || ka.scale != kb.scale) {
				return 0, false
			}
			var c int
			if !ka.isNull && !kb.isNull && ka.typ == columnbatch.TypeBytes {
				c = applyOrderDir(pa.keyStrs[ea.keyStart+pc.slot].Compare(pb.keyStrs[eb.keyStart+pc.slot], pa.arena, pb.arena), ord.dir)
			} else {
				c = ka.compare(kb, pa.arena, pb.arena, ord.dir)
			}
			if c != 0 {
				return c, true
			}
		} else {
			c, ok := pa.aggs[ea.aggStart+ord.colIdx].compare(&pb.aggs[eb.aggStart+ord.colIdx], ord.dir)
			if !ok {
				return 0, false
			}
			if c != 0 {
				return c, true
			}
		}
	}
	return 0, true
}

func (p *plan) materializeGroupPartsPostOrder(
	e *Exec,
	sc *fileColumnarScratch,
	parts []columnarGroupTable,
) (bool, error) {
	if p.groupPostHasLimit && p.groupPostLimit == 0 {
		r := &e.Result
		if err := r.prepare(p, 0); err != nil {
			return true, err
		}
		r.applyGroupPostHeaders(p.groupPostHeaders)
		r.RowCount = 0
		e.Workspace.setColumnarGroupOrdered(p)
		return true, nil
	}

	totalGroups := 0
	for pi := range parts {
		totalGroups += len(parts[pi].entries)
	}
	if totalGroups == 0 {
		r := &e.Result
		if err := r.prepare(p, 0); err != nil {
			return true, err
		}
		r.applyGroupPostHeaders(p.groupPostHeaders)
		r.RowCount = 0
		e.Workspace.setColumnarGroupOrdered(p)
		return true, nil
	}

	// Verify homogeneous comparable types across all entries before sorting.
	cmpOK := true
	cmpRefs := func(a, b uint64) int {
		pa, eaIdx := &parts[int(a>>32)], int(uint32(a))
		pb, ebIdx := &parts[int(b>>32)], int(uint32(b))
		c, ok := pa.comparePostOrder(&pa.entries[eaIdx], pb, &pb.entries[ebIdx], p.columns, p.groupPostOrder)
		if !ok {
			cmpOK = false
			return 0
		}
		return c
	}

	order := sc.partOrder[:0]
	topK := -1
	if p.groupPostHasLimit && p.groupPostOffset <= columnarMaxTopNLimit && p.groupPostLimit <= columnarMaxTopNLimit-p.groupPostOffset {
		if k := p.groupPostOffset + p.groupPostLimit; k > 0 && k < totalGroups {
			topK = k
		}
	}

	if topK > 0 {
		if cap(order) < topK {
			order = make([]uint64, 0, topK)
		}
		for pi := range parts {
			pHigh := uint64(pi) << 32
			for ei := range parts[pi].entries {
				ref := pHigh | uint64(ei)
				if len(order) < topK {
					idx := len(order)
					order = append(order, ref)
					for idx > 0 {
						parent := (idx - 1) >> 1
						if cmpRefs(order[idx], order[parent]) > 0 {
							order[idx], order[parent] = order[parent], order[idx]
							idx = parent
						} else {
							break
						}
					}
				} else if cmpRefs(ref, order[0]) < 0 {
					order[0] = ref
					n := len(order)
					idx := 0
					for {
						left := (idx << 1) + 1
						if left >= n {
							break
						}
						worst := left
						if right := left + 1; right < n && cmpRefs(order[right], order[left]) > 0 {
							worst = right
						}
						if cmpRefs(order[worst], order[idx]) > 0 {
							order[idx], order[worst] = order[worst], order[idx]
							idx = worst
						} else {
							break
						}
					}
				}
				if !cmpOK {
					sc.partOrder = order
					return false, nil
				}
			}
		}
	} else {
		if cap(order) < totalGroups {
			order = make([]uint64, 0, totalGroups)
		}
		for pi := range parts {
			pHigh := uint64(pi) << 32
			for ei := range parts[pi].entries {
				order = append(order, pHigh|uint64(ei))
			}
		}
	}
	sc.partOrder = order

	if len(order) > 1 {
		slices.SortFunc(order, cmpRefs)
		if !cmpOK {
			return false, nil
		}
	}

	start := p.groupPostOffset
	if start > len(order) {
		start = len(order)
	}
	end := len(order)
	if p.groupPostHasLimit && p.groupPostLimit < end-start {
		end = start + p.groupPostLimit
	}
	outRows := end - start
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return true, err
	}
	r.applyGroupPostHeaders(p.groupPostHeaders)
	for rowOut := 0; rowOut < outRows; rowOut++ {
		ref := order[start+rowOut]
		pt := &parts[int(ref>>32)]
		entry := &pt.entries[int(uint32(ref))]
		for ci, pc := range p.columns {
			if pc.agg == aggNone && pc.slot >= 0 {
				idx := entry.keyStart + pc.slot
				r.Columns[ci].Cells[rowOut] = pt.keyCell(idx, r)
			} else {
				cell, err := pt.aggs[entry.aggStart+ci].finalizeCell(&e.Workspace, r)
				if err != nil {
					return true, err
				}
				r.Columns[ci].Cells[rowOut] = cell
			}
		}
	}
	r.RowCount = outRows
	e.Workspace.setColumnarGroupOrdered(p)
	return true, nil
}
