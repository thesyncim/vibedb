package query

import (
	"bytes"
	"cmp"
	"errors"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// --- Vectorized GROUP BY over "VCSB" ---

type columnarGroupKeyVal struct {
	isNull bool
	typ    columnbatch.ColType
	scale  int8
	i64    int64
	f64    float64
	bval   bool
	strOff int
	strLen int
}

type columnarGroupEntry struct {
	hash     uint64
	keyStart int
	aggStart int
}

type columnarGroupTable struct {
	buckets []int32 // 1-based index into entries, 0 = empty
	entries []columnarGroupEntry
	keys    []columnarGroupKeyVal
	aggs    []columnarAggState
	arena   []byte
}

func (g *columnarGroupTable) reset() {
	clear(g.buckets)
	g.entries = g.entries[:0]
	g.keys = g.keys[:0]
	g.aggs = g.aggs[:0]
	g.arena = g.arena[:0]
}

func (g *columnarGroupTable) release() {
	g.buckets = nil
	g.entries = nil
	g.keys = nil
	g.aggs = nil
	g.arena = nil
}

func (g *columnarGroupTable) ensureCapacity(minBuckets int) {
	if len(g.buckets) >= minBuckets {
		return
	}
	size := 64
	for size < minBuckets {
		size <<= 1
	}
	g.buckets = make([]int32, size)
	mask := uint64(size - 1)
	for i := range g.entries {
		slot := g.entries[i].hash & mask
		for g.buckets[slot] != 0 {
			slot = (slot + 1) & mask
		}
		g.buckets[slot] = int32(i + 1)
	}
}

func (g *columnarGroupTable) matchRow(entry *columnarGroupEntry, b *columnbatch.Batch, groupCols []int, valToBatch []int, row int) bool {
	for k, vc := range groupCols {
		kv := &g.keys[entry.keyStart+k]
		slot := valToBatch[vc]
		if slot < 0 {
			if !kv.isNull {
				return false
			}
			continue
		}
		col := &b.Cols[slot]
		if col.IsNull(row) {
			if !kv.isNull {
				return false
			}
			continue
		}
		if kv.isNull || kv.typ != col.Type {
			return false
		}
		switch col.Type {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			if kv.i64 != col.I64[row] {
				return false
			}
		case columnbatch.TypeFloat64:
			a, bVal := kv.f64, col.F64[row]
			if math.IsNaN(a) && math.IsNaN(bVal) {
				continue
			}
			if math.Float64bits(a) != math.Float64bits(bVal) && !(a == 0 && bVal == 0) {
				return false
			}
		case columnbatch.TypeBool:
			if kv.bval != col.Bool(row) {
				return false
			}
		case columnbatch.TypeBytes:
			if !bytes.Equal(g.arena[kv.strOff:kv.strOff+kv.strLen], col.Bytes(row)) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (g *columnarGroupTable) findOrInsert(
	hash uint64,
	b *columnbatch.Batch,
	groupCols []int,
	valToBatch []int,
	planCols []planColumn,
	row int,
) int {
	if len(g.buckets) == 0 {
		g.ensureCapacity(64)
	} else if (len(g.entries)+1)*2 > len(g.buckets) {
		g.ensureCapacity(len(g.buckets) * 2)
	}
	mask := uint64(len(g.buckets) - 1)
	slot := hash & mask
	for {
		idx := g.buckets[slot]
		if idx == 0 {
			break
		}
		e := &g.entries[idx-1]
		if e.hash == hash && g.matchRow(e, b, groupCols, valToBatch, row) {
			return int(idx - 1)
		}
		slot = (slot + 1) & mask
	}

	entryIdx := len(g.entries)
	keyStart := len(g.keys)
	for _, vc := range groupCols {
		colSlot := valToBatch[vc]
		if colSlot < 0 {
			g.keys = append(g.keys, columnarGroupKeyVal{isNull: true})
			continue
		}
		col := &b.Cols[colSlot]
		if col.IsNull(row) {
			g.keys = append(g.keys, columnarGroupKeyVal{isNull: true, typ: col.Type})
			continue
		}
		kv := columnarGroupKeyVal{typ: col.Type, scale: col.Scale}
		switch col.Type {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			kv.i64 = col.I64[row]
		case columnbatch.TypeFloat64:
			kv.f64 = col.F64[row]
		case columnbatch.TypeBool:
			kv.bval = col.Bool(row)
		case columnbatch.TypeBytes:
			raw := col.Bytes(row)
			kv.strOff = len(g.arena)
			kv.strLen = len(raw)
			g.arena = append(g.arena, raw...)
		}
		g.keys = append(g.keys, kv)
	}

	aggStart := len(g.aggs)
	for _, pc := range planCols {
		g.aggs = append(g.aggs, columnarAggState{kind: pc.agg})
	}
	g.entries = append(g.entries, columnarGroupEntry{
		hash:     hash,
		keyStart: keyStart,
		aggStart: aggStart,
	})
	g.buckets[slot] = int32(entryIdx + 1)
	return entryIdx
}

type columnarAggOpCode uint8

const (
	aggOpCountStar columnarAggOpCode = iota + 1
	aggOpCountCol
	aggOpSumI64
	aggOpSumF64
	aggOpMinMaxI64
	aggOpMinMaxF64
)

type columnarAggOp struct {
	code    columnarAggOpCode
	aggIdx  int
	colSlot int
	colType columnbatch.ColType
	scale   int8
}

func buildColumnarAggOps(dst []columnarAggOp, planCols []planColumn, valToBatch, numToBatch []int, b *columnbatch.Batch) ([]columnarAggOp, bool) {
	dst = dst[:0]
	for ci, pc := range planCols {
		if pc.agg == aggNone {
			continue
		}
		switch pc.agg {
		case aggCount:
			if pc.value < 0 {
				dst = append(dst, columnarAggOp{code: aggOpCountStar, aggIdx: ci, colSlot: -1})
			} else {
				slot := valToBatch[pc.value]
				if slot >= 0 {
					dst = append(dst, columnarAggOp{code: aggOpCountCol, aggIdx: ci, colSlot: slot})
				}
			}
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 {
				return dst, false
			}
			slot := numToBatch[pc.num]
			if slot < 0 {
				continue
			}
			col := &b.Cols[slot]
			switch col.Type {
			case columnbatch.TypeInt64, columnbatch.TypeDecimal:
				code := aggOpSumI64
				if pc.agg == aggMin || pc.agg == aggMax {
					code = aggOpMinMaxI64
				}
				dst = append(dst, columnarAggOp{code: code, aggIdx: ci, colSlot: slot, colType: col.Type, scale: col.Scale})
			case columnbatch.TypeFloat64:
				code := aggOpSumF64
				if pc.agg == aggMin || pc.agg == aggMax {
					code = aggOpMinMaxF64
				}
				dst = append(dst, columnarAggOp{code: code, aggIdx: ci, colSlot: slot, colType: col.Type})
			case columnbatch.TypeDynamic:
				return dst, false
			}
		}
	}
	return dst, true
}

func (g *columnarGroupTable) findOrInsertInt64(v int64, colType columnbatch.ColType, scale int8, planCols []planColumn) int {
	h := columnbatch.MixHash64(0, uint64(v))
	if len(g.buckets) == 0 {
		g.ensureCapacity(64)
	} else if (len(g.entries)+1)*2 > len(g.buckets) {
		g.ensureCapacity(len(g.buckets) * 2)
	}
	mask := uint64(len(g.buckets) - 1)
	slot := h & mask
	for {
		idx := g.buckets[slot]
		if idx == 0 {
			break
		}
		e := &g.entries[idx-1]
		if e.hash == h {
			kv := &g.keys[e.keyStart]
			if !kv.isNull && kv.i64 == v {
				return int(idx - 1)
			}
		}
		slot = (slot + 1) & mask
	}
	entryIdx := len(g.entries)
	keyStart := len(g.keys)
	g.keys = append(g.keys, columnarGroupKeyVal{typ: colType, scale: scale, i64: v})
	aggStart := len(g.aggs)
	for _, pc := range planCols {
		g.aggs = append(g.aggs, columnarAggState{kind: pc.agg})
	}
	g.entries = append(g.entries, columnarGroupEntry{
		hash:     h,
		keyStart: keyStart,
		aggStart: aggStart,
	})
	g.buckets[slot] = int32(entryIdx + 1)
	return entryIdx
}

func (g *columnarGroupTable) matchKeyVals(entry *columnarGroupEntry, srcKeys []columnarGroupKeyVal, srcArena []byte) bool {
	for k := range srcKeys {
		a := &g.keys[entry.keyStart+k]
		b := &srcKeys[k]
		if a.isNull != b.isNull {
			return false
		}
		if a.isNull {
			continue
		}
		if a.typ != b.typ {
			return false
		}
		switch a.typ {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			if a.i64 != b.i64 {
				return false
			}
		case columnbatch.TypeFloat64:
			if math.IsNaN(a.f64) && math.IsNaN(b.f64) {
				continue
			}
			if math.Float64bits(a.f64) != math.Float64bits(b.f64) && !(a.f64 == 0 && b.f64 == 0) {
				return false
			}
		case columnbatch.TypeBool:
			if a.bval != b.bval {
				return false
			}
		case columnbatch.TypeBytes:
			if !bytes.Equal(g.arena[a.strOff:a.strOff+a.strLen], srcArena[b.strOff:b.strOff+b.strLen]) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (g *columnarGroupTable) mergeEntry(src *columnarGroupTable, se *columnarGroupEntry, numGroupCols int, planCols []planColumn) bool {
	numAggs := len(planCols)
	srcKeys := src.keys[se.keyStart : se.keyStart+numGroupCols]
	if len(g.buckets) == 0 {
		g.ensureCapacity(64)
	} else if (len(g.entries)+1)*2 > len(g.buckets) {
		g.ensureCapacity(len(g.buckets) * 2)
	}
	mask := uint64(len(g.buckets) - 1)
	slot := se.hash & mask
	foundIdx := -1
	for {
		idx := g.buckets[slot]
		if idx == 0 {
			break
		}
		de := &g.entries[idx-1]
		if de.hash == se.hash && g.matchKeyVals(de, srcKeys, src.arena) {
			foundIdx = int(idx - 1)
			break
		}
		slot = (slot + 1) & mask
	}
	if foundIdx >= 0 {
		dstAggs := g.aggs[g.entries[foundIdx].aggStart:]
		srcAggs := src.aggs[se.aggStart:]
		for ci := 0; ci < numAggs; ci++ {
			if planCols[ci].agg == aggNone {
				continue
			}
			if !dstAggs[ci].merge(&srcAggs[ci]) {
				return false
			}
		}
		return true
	}
	entryIdx := len(g.entries)
	keyStart := len(g.keys)
	for k := range srcKeys {
		kv := srcKeys[k]
		if !kv.isNull && kv.typ == columnbatch.TypeBytes {
			raw := src.arena[kv.strOff : kv.strOff+kv.strLen]
			kv.strOff = len(g.arena)
			g.arena = append(g.arena, raw...)
		}
		g.keys = append(g.keys, kv)
	}
	aggStart := len(g.aggs)
	g.aggs = append(g.aggs, src.aggs[se.aggStart:se.aggStart+numAggs]...)
	g.entries = append(g.entries, columnarGroupEntry{
		hash:     se.hash,
		keyStart: keyStart,
		aggStart: aggStart,
	})
	g.buckets[slot] = int32(entryIdx + 1)
	return true
}

func (g *columnarGroupTable) mergeFrom(src *columnarGroupTable, numGroupCols int, planCols []planColumn) bool {
	for ei := range src.entries {
		if !g.mergeEntry(src, &src.entries[ei], numGroupCols, planCols) {
			return false
		}
	}
	return true
}

func applyColumnarAggOps(aggs []columnarAggState, ops []columnarAggOp, b *columnbatch.Batch, row int) bool {
	for i := range ops {
		op := &ops[i]
		st := &aggs[op.aggIdx]
		switch op.code {
		case aggOpCountStar:
			st.count++
		case aggOpCountCol:
			if !b.Cols[op.colSlot].IsNull(row) {
				st.count++
			}
		case aggOpSumI64:
			col := &b.Cols[op.colSlot]
			if col.IsNull(row) {
				continue
			}
			st.colType = op.colType
			st.scale = op.scale
			sum, ok := checkedAddInt64(st.sumI64, col.I64[row])
			if !ok {
				return false
			}
			st.sumI64 = sum
			st.count++
		case aggOpSumF64:
			col := &b.Cols[op.colSlot]
			if col.IsNull(row) {
				continue
			}
			v := col.F64[row]
			sum := st.sumF64 + v
			if math.IsInf(sum, 0) && !math.IsInf(st.sumF64, 0) && !math.IsInf(v, 0) {
				return false
			}
			st.colType = columnbatch.TypeFloat64
			st.sumF64 = sum
			st.count++
		case aggOpMinMaxI64:
			col := &b.Cols[op.colSlot]
			if col.IsNull(row) {
				continue
			}
			st.colType = op.colType
			st.scale = op.scale
			v := col.I64[row]
			if !st.hasExtreme {
				st.minI64 = v
				st.maxI64 = v
				st.hasExtreme = true
			} else {
				if v < st.minI64 {
					st.minI64 = v
				}
				if v > st.maxI64 {
					st.maxI64 = v
				}
			}
			st.count++
		case aggOpMinMaxF64:
			col := &b.Cols[op.colSlot]
			if col.IsNull(row) {
				continue
			}
			st.colType = columnbatch.TypeFloat64
			v := col.F64[row]
			if !st.hasExtreme {
				st.minF64 = v
				st.maxF64 = v
				st.hasExtreme = true
			} else {
				st.minF64 = float64MinPG(st.minF64, v)
				st.maxF64 = float64MaxPG(st.maxF64, v)
			}
			st.count++
		}
	}
	return true
}

func (g *columnarGroupTable) mergeFromPartition(
	src *columnarGroupTable,
	numGroupCols int,
	planCols []planColumn,
	part int,
	partShift uint,
) bool {
	for ei := range src.entries {
		se := &src.entries[ei]
		if int(se.hash>>partShift) != part {
			continue
		}
		if !g.mergeEntry(src, se, numGroupCols, planCols) {
			return false
		}
	}
	return true
}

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

func compareColumnarAggState(a, b *columnarAggState, dir Direction) (int, bool) {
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

func compareGroupPartPostOrder(
	pa *columnarGroupTable, ea *columnarGroupEntry,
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
			if c := compareColumnarKeyVal(ka, kb, pa.arena, pb.arena, ord.dir); c != 0 {
				return c, true
			}
		} else {
			c, ok := compareColumnarAggState(&pa.aggs[ea.aggStart+ord.colIdx], &pb.aggs[eb.aggStart+ord.colIdx], ord.dir)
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
		c, ok := compareGroupPartPostOrder(pa, &pa.entries[eaIdx], pb, &pb.entries[ebIdx], p.columns, p.groupPostOrder)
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
				kv := &pt.keys[entry.keyStart+pc.slot]
				r.Columns[ci].Cells[rowOut] = kv.cell(pt.arena, r)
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

func (p *plan) materializeGroupParts(
	e *Exec,
	sc *fileColumnarScratch,
	parts []columnarGroupTable,
) error {
	if len(p.groupPostOrder) > 0 {
		if handled, err := p.materializeGroupPartsPostOrder(e, sc, parts); err != nil {
			return err
		} else if handled {
			return nil
		}
	}
	totalGroups := 0
	for pi := range parts {
		totalGroups += len(parts[pi].entries)
	}
	outRows := totalGroups
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return err
	}
	if outRows == 0 {
		r.RowCount = 0
		return nil
	}

	if len(p.order) == 0 {
		rowOut := 0
		for pi := range parts {
			pt := &parts[pi]
			for ei := range pt.entries {
				if rowOut >= outRows {
					break
				}
				entry := &pt.entries[ei]
				for ci, pc := range p.columns {
					if pc.agg == aggNone && pc.slot >= 0 {
						kv := &pt.keys[entry.keyStart+pc.slot]
						r.Columns[ci].Cells[rowOut] = kv.cell(pt.arena, r)
					} else {
						cell, err := pt.aggs[entry.aggStart+ci].finalizeCell(&e.Workspace, r)
						if err != nil {
							return err
						}
						r.Columns[ci].Cells[rowOut] = cell
					}
				}
				rowOut++
			}
		}
		r.RowCount = rowOut
		return nil
	}

	order := sc.partOrder[:0]
	if cap(order) < totalGroups {
		order = make([]uint64, 0, totalGroups)
	}
	for pi := range parts {
		pHigh := uint64(pi) << 32
		for ei := range parts[pi].entries {
			order = append(order, pHigh|uint64(ei))
		}
	}
	sc.partOrder = order

	if len(order) > 1 {
		slices.SortFunc(order, func(a, b uint64) int {
			pa, eaIdx := &parts[int(a>>32)], int(uint32(a))
			pb, ebIdx := &parts[int(b>>32)], int(uint32(b))
			ea := &pa.entries[eaIdx]
			eb := &pb.entries[ebIdx]
			for _, o := range p.order {
				ka := &pa.keys[ea.keyStart+o.slot]
				kb := &pb.keys[eb.keyStart+o.slot]
				if c := compareColumnarKeyVal(ka, kb, pa.arena, pb.arena, o.dir); c != 0 {
					return c
				}
			}
			return 0
		})
	}

	for rowOut := 0; rowOut < outRows; rowOut++ {
		ref := order[rowOut]
		pt := &parts[int(ref>>32)]
		entry := &pt.entries[int(uint32(ref))]
		for ci, pc := range p.columns {
			if pc.agg == aggNone && pc.slot >= 0 {
				kv := &pt.keys[entry.keyStart+pc.slot]
				r.Columns[ci].Cells[rowOut] = kv.cell(pt.arena, r)
			} else {
				cell, err := pt.aggs[entry.aggStart+ci].finalizeCell(&e.Workspace, r)
				if err != nil {
					return err
				}
				r.Columns[ci].Cells[rowOut] = cell
			}
		}
	}
	r.RowCount = outRows
	return nil
}

func (p *plan) processColumnarGroupBatch(
	sc *fileColumnarScratch, b *columnbatch.Batch, groups *columnarGroupTable,
	where *compiledPredicate, pred *columnarPredScratch, sel []uint16,
	hashes *[]uint64, aggOps *[]columnarAggOp,
) error {
	sel, active, err := where.filterColumnar(b, sc.valToBatch, sel, pred)
	if err != nil || active == 0 {
		return err
	}
	ops, opsOK := buildColumnarAggOps(*aggOps, p.columns, sc.valToBatch, sc.numToBatch, b)
	*aggOps = ops
	if !opsOK {
		return errColumnarNeedFallback
	}
	if len(p.groupCols) == 1 {
		gSlot := sc.valToBatch[p.groupCols[0]]
		if gSlot >= 0 {
			gCol := &b.Cols[gSlot]
			if (gCol.Type == columnbatch.TypeInt64 || gCol.Type == columnbatch.TypeDecimal) && !gCol.HasNulls() {
				i64 := gCol.I64
				colType := gCol.Type
				scale := gCol.Scale
				for idx := 0; idx < active; idx++ {
					row := idx
					if sel != nil {
						row = int(sel[idx])
					}
					gIdx := groups.findOrInsertInt64(i64[row], colType, scale, p.columns)
					aggs := groups.aggs[groups.entries[gIdx].aggStart:]
					if !applyColumnarAggOps(aggs, ops, b, row) {
						return errColumnarNeedFallback
					}
				}
				return nil
			}
		}
	}
	h := *hashes
	if cap(h) < active {
		h = make([]uint64, active)
	} else {
		h = h[:active]
	}
	clear(h)
	for _, vc := range p.groupCols {
		slot := sc.valToBatch[vc]
		if slot < 0 {
			continue
		}
		col := &b.Cols[slot]
		if col.Type == columnbatch.TypeDynamic {
			return errColumnarNeedFallback
		}
		h = columnbatch.HashColumn64(col, sel, h)
	}
	*hashes = h
	for idx := 0; idx < active; idx++ {
		row := idx
		if sel != nil {
			row = int(sel[idx])
		}
		gIdx := groups.findOrInsert(h[idx], b, p.groupCols, sc.valToBatch, p.columns, row)
		aggs := groups.aggs[groups.entries[gIdx].aggStart:]
		if !applyColumnarAggOps(aggs, ops, b, row) {
			return errColumnarNeedFallback
		}
	}
	return nil
}

func (p *plan) materializeColumnarGroups(e *Exec, sc *fileColumnarScratch) (bool, error) {
	if len(p.groupPostOrder) > 0 {
		singlePart := [1]columnarGroupTable{sc.groups}
		if handled, err := p.materializeGroupPartsPostOrder(e, sc, singlePart[:]); err != nil {
			return true, err
		} else if handled {
			return true, nil
		}
	}

	numGroups := len(sc.groups.entries)
	if cap(sc.groupOrder) < numGroups {
		sc.groupOrder = make([]int, numGroups)
	} else {
		sc.groupOrder = sc.groupOrder[:numGroups]
	}
	for i := 0; i < numGroups; i++ {
		sc.groupOrder[i] = i
	}
	if len(p.order) > 0 && numGroups > 1 {
		cmpGroup := func(a, b int) int {
			ea := &sc.groups.entries[a]
			eb := &sc.groups.entries[b]
			for _, o := range p.order {
				ka := &sc.groups.keys[ea.keyStart+o.slot]
				kb := &sc.groups.keys[eb.keyStart+o.slot]
				if c := compareColumnarKeyVal(ka, kb, sc.groups.arena, sc.groups.arena, o.dir); c != 0 {
					return c
				}
			}
			return cmp.Compare(a, b)
		}
		if p.hasLimit && p.limit < numGroups {
			sc.groupOrder = topNFunc(sc.groupOrder, p.limit, cmpGroup)
		} else {
			slices.SortFunc(sc.groupOrder, cmpGroup)
		}
	}

	outRows := numGroups
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return true, err
	}
	for rowOut := 0; rowOut < outRows; rowOut++ {
		entry := &sc.groups.entries[sc.groupOrder[rowOut]]
		for ci, pc := range p.columns {
			if pc.agg == aggNone && pc.slot >= 0 {
				kv := &sc.groups.keys[entry.keyStart+pc.slot]
				r.Columns[ci].Cells[rowOut] = kv.cell(sc.groups.arena, r)
			} else {
				cell, err := sc.groups.aggs[entry.aggStart+ci].finalizeCell(&e.Workspace, r)
				if err != nil {
					return true, err
				}
				r.Columns[ci].Cells[rowOut] = cell
			}
		}
	}
	r.RowCount = outRows
	return true, nil
}

func (p *plan) mergeAndMaterializeColumnarGroups(
	e *Exec,
	sc *fileColumnarScratch,
	ws []fileColumnarWorker,
	workers int,
) (bool, error) {
	numGroupCols := len(p.groupCols)
	if workers == 1 {
		sc.groups, ws[0].groups = ws[0].groups, sc.groups
	} else {
		totalEntries := 0
		for w := 0; w < workers; w++ {
			totalEntries += len(ws[w].groups.entries)
		}
		if totalEntries >= columnarPartMergeMinRows {
			numParts := nextPow2AtMost(workers, 16)
			partShift := uint(64 - bits.TrailingZeros(uint(numParts)))
			parts := sc.ensureMergeParts(numParts)
			for pi := 0; pi < numParts; pi++ {
				parts[pi].reset()
			}
			wg := &sc.mergeWG
			oks := &sc.mergeOKs
			mergePart := func(pi int) bool {
				dst := &parts[pi]
				for w := 0; w < workers; w++ {
					if len(ws[w].groups.entries) == 0 {
						continue
					}
					if !dst.mergeFromPartition(&ws[w].groups, numGroupCols, p.columns, pi, partShift) {
						return false
					}
				}
				return true
			}
			for pi := 1; pi < numParts; pi++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					oks[idx] = mergePart(idx)
				}(pi)
			}
			oks[0] = mergePart(0)
			wg.Wait()
			for pi := 0; pi < numParts; pi++ {
				if !oks[pi] {
					return false, nil
				}
			}
			if err := p.materializeGroupParts(e, sc, parts); err != nil {
				return true, err
			}
			return true, nil
		}
		for w := 0; w < workers; w++ {
			if len(ws[w].groups.entries) == 0 {
				continue
			}
			if !sc.groups.mergeFrom(&ws[w].groups, numGroupCols, p.columns) {
				return false, nil
			}
		}
	}

	return p.materializeColumnarGroups(e, sc)
}

func (p *plan) runFileColumnarGroupedAgg(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	sc.groups.reset()

	var rowsScanned uint64
	var batches uint64
	var peakRows int
	workers := stats.Workers
	if workers < 1 || snapshot.Len() < columnarParallelMinRows {
		workers = 1
	}

	finishStats := func() {
		stats.Workers = workers
		stats.RowsScanned = rowsScanned
		stats.Batches = batches
		stats.PeakBatchRows = peakRows
		stats.ColumnarScan = true
		stats.ColumnarProjectedCols = len(projCols)
		e.Stats = stats
	}

	var scanErr error
	var ws []fileColumnarWorker
	if workers == 1 {
		scanErr = snapshot.ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
			if ok, err := e.Workspace.acceptColumnarBatch(b.Rows, &rowsScanned, &batches, &peakRows); !ok {
				return err
			}
			return p.processColumnarGroupBatch(sc, b, &sc.groups, p.where, &sc.pred, nil, &sc.hashes, &sc.aggOps)
		})
		if errors.Is(scanErr, errColumnarNeedFallback) {
			return false, nil
		}
		if scanErr != nil {
			return true, scanErr
		}
	} else {
		ws = sc.ensureWorkers(workers)
		for w := 0; w < workers; w++ {
			ws[w].groups.reset()
			ws[w].rowsScanned = 0
			ws[w].batches = 0
			ws[w].peakRows = 0
		}
		scanErr = snapshot.ScanColumnarParallel(workers, projCols, func(w int, b *columnbatch.Batch) error {
			ww := &ws[w]
			if ok, err := e.Workspace.acceptColumnarBatch(b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
				return err
			}
			return p.processColumnarGroupBatch(sc, b, &ww.groups, p.where, &ww.pred, nil, &ww.hashes, &ww.aggOps)
		})
		if errors.Is(scanErr, errColumnarNeedFallback) {
			return false, nil
		}
		if scanErr != nil {
			return true, scanErr
		}
		for w := 0; w < workers; w++ {
			ww := &ws[w]
			rowsScanned += ww.rowsScanned
			batches += ww.batches
			if ww.peakRows > peakRows {
				peakRows = ww.peakRows
			}
		}
		handled, err := p.mergeAndMaterializeColumnarGroups(e, sc, ws, workers)
		if !handled || err != nil {
			return handled, err
		}
		finishStats()
		return true, nil
	}
	handled, err := p.materializeColumnarGroups(e, sc)
	if !handled || err != nil {
		return handled, err
	}
	finishStats()
	return true, nil
}

func (kv *columnarGroupKeyVal) cell(arena []byte, r *Result) Cell {
	if kv.isNull {
		return nullCell()
	}
	switch kv.typ {
	case columnbatch.TypeInt64:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(kv.i64)}
	case columnbatch.TypeFloat64:
		return Cell{kind: TypeNumber, word: math.Float64bits(kv.f64)}
	case columnbatch.TypeBool:
		if kv.bval {
			return Cell{kind: TypeBool, flag: cellTrue, raw: trueBytes}
		}
		return Cell{kind: TypeBool, raw: falseBytes}
	case columnbatch.TypeDecimal:
		return columnarDecimalCell(kv.i64, kv.scale, r)
	case columnbatch.TypeBytes:
		copied := r.fileData.appendBytes(arena[kv.strOff : kv.strOff+kv.strLen])
		return Cell{kind: TypeString, text: byteview.String(copied)}
	default:
		return nullCell()
	}
}
