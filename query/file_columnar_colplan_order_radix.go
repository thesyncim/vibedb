package query

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibejson/x/byteview"
)

func colPlanCommonPrefixLen(a, b []byte, from int) int {
	n := min(len(a), len(b))
	i := from
	for i+8 <= n {
		wa := binary.LittleEndian.Uint64(a[i:])
		wb := binary.LittleEndian.Uint64(b[i:])
		if diff := wa ^ wb; diff != 0 {
			return i + bits.TrailingZeros64(diff)/8
		}
		i += 8
	}
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

func (cp *colPlanScratch) orderColAt(packed uint32, slot int) (*colPlanCol, int) {
	w, local := unpackColPlanRow(packed)
	return &cp.orderWk[w].cols[slot], local
}

func (cp *colPlanScratch) orderBytesAt(packed uint32, slot int) []byte {
	w, local := unpackColPlanRow(packed)
	return cp.orderWk[w].cols[slot].bytesAt(local)
}

func (cp *colPlanScratch) comparePackedOrderRows(rowA, rowB uint32, orderCols []int, orderDirs []Direction, startKey int) int {
	wA, lA := unpackColPlanRow(rowA)
	wB, lB := unpackColPlanRow(rowB)
	colsA := cp.orderWk[wA].cols
	colsB := cp.orderWk[wB].cols
	for i := startKey; i < len(orderCols); i++ {
		slot := orderCols[i]
		if slot < 0 {
			continue
		}
		aNull := colsA[slot].isNull(lA)
		bNull := colsB[slot].isNull(lB)
		if aNull || bNull {
			if c := compareOrderedNulls(aNull, bNull, orderDirs[i]); c != 0 {
				return c
			}
			continue
		}
		var d int
		switch colsA[slot].typ {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			d = cmp.Compare(colsA[slot].i64[lA], colsB[slot].i64[lB])
		case columnbatch.TypeFloat64:
			d = cmpFloat64PG(colsA[slot].f64[lA], colsB[slot].f64[lB])
		case columnbatch.TypeBool:
			d = cmpBool(colsA[slot].boolAt(lA), colsB[slot].boolAt(lB))
		case columnbatch.TypeBytes:
			d = bytes.Compare(colsA[slot].bytesAt(lA), colsB[slot].bytesAt(lB))
		}
		if c := applyOrderDir(d, orderDirs[i]); c != 0 {
			return c
		}
	}
	return cmp.Compare(rowA, rowB)
}

func (cp *colPlanScratch) sortSmallPacked(items []colPlanKeyedRow, orderCols []int, orderDirs []Direction, startKey int) {
	if len(items) <= 1 {
		return
	}
	slices.SortFunc(items, func(a, b colPlanKeyedRow) int {
		return cp.comparePackedOrderRows(a.row, b.row, orderCols, orderDirs, startKey)
	})
}

func (cp *colPlanScratch) loadTextWordKeys(items []colPlanKeyedRow, slot, lcp int, descMask uint64) (nextLcp int, orDiff uint64, hasShort bool) {
	lo, hi := 0, len(items)
	ref := cp.orderBytesAt(items[lo].row, slot)
	cand := colPlanCommonPrefixLen(ref, cp.orderBytesAt(items[hi-1].row, slot), lcp)
	if cand > lcp {
		mid := lo + (hi-lo)/2
		cand = colPlanCommonPrefixLen(ref[:cand], cp.orderBytesAt(items[mid].row, slot), lcp)
		for i := lo + 1; i < hi && cand > lcp; i++ {
			cand = colPlanCommonPrefixLen(ref[:cand], cp.orderBytesAt(items[i].row, slot), lcp)
		}
		lcp = cand
	}
	firstWord := colLoadBE64(ref, lcp) ^ descMask
	items[lo].key = firstWord
	hasShort = len(ref) <= lcp+8
	for i := lo + 1; i < hi; i++ {
		t := cp.orderBytesAt(items[i].row, slot)
		w := colLoadBE64(t, lcp) ^ descMask
		items[i].key = w
		orDiff |= w ^ firstWord
		if len(t) <= lcp+8 {
			hasShort = true
		}
	}
	return lcp, orDiff, hasShort
}

func (cp *colPlanScratch) sortTextRunPacked(
	items, spare []colPlanKeyedRow,
	slot int,
	orderCols []int,
	orderDirs []Direction,
	initLcp int,
	initStep uint8,
	initDiff uint64,
	keep int,
	stackBuf []colPlanTextTask,
) []colPlanTextTask {
	desc := orderDirs[0].descending()
	var descMask uint64
	if desc {
		descMask = ^uint64(0)
	}
	var counts [256]int32
	var offsets [256]int32
	var subTasks [256]colPlanTextTask
	stack := stackBuf[:0]
	stack = append(stack, colPlanTextTask{lo: 0, hi: len(items), lcp: initLcp, step: initStep, diff: initDiff})

	for len(stack) > 0 {
		task := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		lo, hi, lcp, step, diff := task.lo, task.hi, task.lcp, task.step, task.diff
		if lo >= keep || hi-lo <= 1 {
			continue
		}
		if hi-lo < colPlanTextRadixMin {
			cp.sortSmallPacked(items[lo:hi], orderCols, orderDirs, 0)
			continue
		}
		if step == 8 {
			var orDiff uint64
			var hasShort bool
			lcp, orDiff, hasShort = cp.loadTextWordKeys(items[lo:hi], slot, lcp, descMask)
			if orDiff == 0 {
				if !hasShort {
					stack = append(stack, colPlanTextTask{lo: lo, hi: hi, lcp: lcp + 8, step: 8})
					continue
				}
				stack = cp.splitTextWordTiePacked(items, spare, slot, lo, hi, lcp, desc, keep, orderCols, orderDirs, stack)
				continue
			}
			step = uint8(bits.LeadingZeros64(orDiff) / 8)
			diff = orDiff
		}

		shift := uint(7-step) * 8
		clear(counts[:])
		for i := lo; i < hi; i++ {
			counts[(items[i].key>>shift)&0xff]++
		}
		var at int32
		for b, c := range counts {
			offsets[b] = at
			at += c
		}
		for i := lo; i < hi; i++ {
			b := (items[i].key >> shift) & 0xff
			spare[lo+int(offsets[b])] = items[i]
			offsets[b]++
		}
		subLo := lo
		nextStep := step + 1
		for nextStep < 8 && (diff>>(uint(7-nextStep)*8))&0xff == 0 {
			nextStep++
		}
		nt := 0
		for b := 0; b < 256 && subLo < keep; b++ {
			c := int(counts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			copy(items[subLo:subHi], spare[subLo:subHi])
			if c > 1 {
				if nextStep < 8 {
					subTasks[nt] = colPlanTextTask{lo: subLo, hi: subHi, lcp: lcp, step: nextStep, diff: diff}
					nt++
				} else {
					stack = cp.splitTextWordTiePacked(items, spare, slot, subLo, subHi, lcp, desc, keep, orderCols, orderDirs, stack)
				}
			}
			subLo = subHi
		}
		for i := nt - 1; i >= 0; i-- {
			stack = append(stack, subTasks[i])
		}
	}
	return stack[:0]
}

func (cp *colPlanScratch) splitTextWordTiePacked(
	items, spare []colPlanKeyedRow,
	slot, lo, hi, lcp int,
	desc bool,
	keep int,
	orderCols []int,
	orderDirs []Direction,
	stack []colPlanTextTask,
) []colPlanTextTask {
	var counts [10]int32
	var offsets [10]int32
	for i := lo; i < hi; i++ {
		rem := len(cp.orderBytesAt(items[i].row, slot)) - lcp
		if rem > 8 {
			rem = 9
		} else if rem < 0 {
			rem = 0
		}
		counts[rem]++
	}
	if counts[9] == int32(hi-lo) {
		return append(stack, colPlanTextTask{lo: lo, hi: hi, lcp: lcp + 8, step: 8})
	}
	var at int32
	start, end, step := 0, 10, 1
	if desc {
		start, end, step = 9, -1, -1
	}
	for b := start; b != end; b += step {
		offsets[b] = at
		at += counts[b]
	}
	for i := lo; i < hi; i++ {
		rem := len(cp.orderBytesAt(items[i].row, slot)) - lcp
		if rem > 8 {
			rem = 9
		} else if rem < 0 {
			rem = 0
		}
		spare[lo+int(offsets[rem])] = items[i]
		offsets[rem]++
	}
	subLo := lo
	for b := start; b != end && subLo < keep; b += step {
		c := int(counts[b])
		if c == 0 {
			continue
		}
		subHi := subLo + c
		copy(items[subLo:subHi], spare[subLo:subHi])
		if b == 9 {
			stack = append(stack, colPlanTextTask{lo: subLo, hi: subHi, lcp: lcp + 8, step: 8})
		} else {
			cp.sortSmallPacked(items[subLo:subHi], orderCols, orderDirs, 1)
		}
		subLo = subHi
	}
	return stack
}

func colPlanOrderCountNullsFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	ow := &cp.orderWk[wIdx]
	if ow.rows == 0 || !ow.cols[st.primCol].hasNulls {
		ow.nullCount = 0
		return
	}
	col := &ow.cols[st.primCol]
	nc := 0
	for r := range ow.rows {
		if col.isNull(r) {
			nc++
		}
	}
	ow.nullCount = nc
}

func colPlanOrderScatterInitialFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	ow := &cp.orderWk[wIdx]
	if ow.rows == 0 {
		return
	}
	col := &ow.cols[st.primCol]
	nAt := int(st.nullOffsets[wIdx])
	wAt := int(st.workOffsets[wIdx])
	items := cp.items
	if !col.hasNulls {
		for r := range ow.rows {
			items[wAt] = colPlanKeyedRow{row: packColPlanRow(wIdx, r)}
			wAt++
		}
		return
	}
	for r := range ow.rows {
		packed := packColPlanRow(wIdx, r)
		if col.isNull(r) {
			items[nAt] = colPlanKeyedRow{row: packed}
			nAt++
		} else {
			items[wAt] = colPlanKeyedRow{row: packed}
			wAt++
		}
	}
}

func colPlanOrderLoadInt64KeysFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	lo, hi := st.workLo, st.workHi
	n := hi - lo
	chunk := (n + st.workers - 1) / st.workers
	a := lo + wIdx*chunk
	b := min(hi, a+chunk)
	if a >= b {
		return
	}
	items := cp.items
	slot := st.primCol
	descMask := st.primDescMask
	const signFlip = uint64(1) << 63
	for i := a; i < b; i++ {
		w, lr := unpackColPlanRow(items[i].row)
		items[i].key = (uint64(cp.orderWk[w].cols[slot].i64[lr]) ^ signFlip) ^ descMask
	}
}

func colPlanOrderSplitVerifyLcpFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	lo, hi := st.splitLo, st.splitHi
	n := hi - lo
	chunk := (n + st.workers - 1) / st.workers
	a := lo + wIdx*chunk
	b := min(hi, a+chunk)
	if a >= b {
		return
	}
	ref := st.splitRef
	origLcp := st.splitOrigLcp
	cand := st.splitLcp
	slot := st.primCol
	items := cp.items
	for i := a; i < b && cand > origLcp; i++ {
		cand = colPlanCommonPrefixLen(ref[:cand], cp.orderBytesAt(items[i].row, slot), origLcp)
	}
	if cand < st.splitLcp {
		for {
			cur := int(st.splitVerifiedLcp.Load())
			if cand >= cur || st.splitVerifiedLcp.CompareAndSwap(int32(cur), int32(cand)) {
				break
			}
		}
	}
}

func colPlanOrderSplitLoadFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	lo, hi := st.splitLo, st.splitHi
	n := hi - lo
	chunk := (n + st.workers - 1) / st.workers
	a := lo + wIdx*chunk
	b := min(hi, a+chunk)
	if a >= b {
		return
	}
	items := cp.items
	slot := st.primCol
	lcp := st.splitLcp
	descMask := st.primDescMask
	first := colLoadBE64(cp.orderBytesAt(items[lo].row, slot), lcp) ^ descMask
	var localDiff uint64
	for i := a; i < b; i++ {
		w := colLoadBE64(cp.orderBytesAt(items[i].row, slot), lcp) ^ descMask
		items[i].key = w
		localDiff |= w ^ first
	}
	if localDiff != 0 {
		for {
			cur := st.splitDiff.Load()
			next := cur | localDiff
			if next == cur || st.splitDiff.CompareAndSwap(cur, next) {
				break
			}
		}
	}
}

func colPlanOrderSplitHistFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	lo, hi := st.splitLo, st.splitHi
	n := hi - lo
	chunk := (n + st.workers - 1) / st.workers
	a := lo + wIdx*chunk
	b := min(hi, a+chunk)
	hist := &cp.orderWk[wIdx].hists
	clear(hist[:])
	if a >= b {
		return
	}
	items := cp.items
	shift := st.splitShift
	for i := a; i < b; i++ {
		hist[(items[i].key>>shift)&0xff]++
	}
}

func colPlanOrderSplitScatterFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	lo, hi := st.splitLo, st.splitHi
	n := hi - lo
	chunk := (n + st.workers - 1) / st.workers
	a := lo + wIdx*chunk
	b := min(hi, a+chunk)
	if a >= b {
		return
	}
	items := cp.items
	spare := cp.spare
	shift := st.splitShift
	var offs [256]int32
	for bv := range 256 {
		o := st.splitOffsets[bv]
		for w := range wIdx {
			o += cp.orderWk[w].hists[bv]
		}
		offs[bv] = o
	}
	for i := a; i < b; i++ {
		item := items[i]
		bv := (item.key >> shift) & 0xff
		spare[lo+int(offs[bv])] = item
		offs[bv]++
	}
}

func colPlanOrderCopyBackFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	lo, hi := st.splitLo, st.splitHi
	n := hi - lo
	chunk := (n + st.workers - 1) / st.workers
	a := lo + wIdx*chunk
	b := min(hi, a+chunk)
	if a < b {
		copy(cp.items[a:b], cp.spare[a:b])
	}
}

func colPlanOrderSortTasksFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	tasks := st.tasks
	ow := &cp.orderWk[wIdx]
	stack := ow.txtStack[:0]
	for {
		ti := int(st.nextTask.Add(1) - 1)
		if ti >= len(tasks) {
			break
		}
		t := tasks[ti]
		if t.hi-t.lo <= 1 {
			continue
		}
		stack = cp.sortTextRunPacked(
			cp.items[t.lo:t.hi], cp.spare[t.lo:t.hi],
			st.primCol, st.orderCols, st.orderDirs,
			t.lcp, t.step, t.diff, t.hi-t.lo, stack,
		)
	}
	ow.txtStack = stack[:0]
}

func colPlanOrderMeasureBytesFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	outRows := st.outRows
	chunk := (outRows + st.workers - 1) / st.workers
	lo := wIdx * chunk
	hi := min(outRows, lo+chunk)
	ow := &cp.orderWk[wIdx]
	totals := ow.byteTotals[:len(st.outByteCols)]
	clear(totals)
	if lo >= hi {
		return
	}
	items := cp.items
	for bi, ci := range st.outByteCols {
		slot := st.projSlots[ci]
		var sum int
		for outIdx := lo; outIdx < hi; outIdx++ {
			w, lr := unpackColPlanRow(items[outIdx].row)
			col := &cp.orderWk[w].cols[slot]
			if !col.isNull(lr) {
				sum += int(col.byteLen[lr])
			}
		}
		totals[bi] = sum
	}
}

func colPlanOrderEmitFn(cp *colPlanScratch, wIdx int) {
	st := &cp.orderState
	outRows := st.outRows
	chunk := (outRows + st.workers - 1) / st.workers
	lo := wIdx * chunk
	hi := min(outRows, lo+chunk)
	if lo >= hi {
		return
	}
	items := cp.items
	r := st.result
	ow := &cp.orderWk[wIdx]
	byteIdx := 0
	for ci := range r.Columns {
		slot := st.projSlots[ci]
		cells := r.Columns[ci].Cells
		if slot < 0 {
			for outIdx := lo; outIdx < hi; outIdx++ {
				cells[outIdx] = nullCell()
			}
			continue
		}
		typ := cp.orderWk[0].cols[slot].typ
		if typ == columnbatch.TypeBytes {
			dst := st.outByteDst[byteIdx]
			at := ow.byteOffsets[byteIdx]
			byteIdx++
			for outIdx := lo; outIdx < hi; outIdx++ {
				w, lr := unpackColPlanRow(items[outIdx].row)
				col := &cp.orderWk[w].cols[slot]
				if col.isNull(lr) {
					cells[outIdx] = nullCell()
					continue
				}
				raw := col.bytesAt(lr)
				end := at + len(raw)
				copy(dst[at:end], raw)
				cells[outIdx] = Cell{kind: TypeString, text: byteview.String(dst[at:end:end])}
				at = end
			}
			continue
		}
		for outIdx := lo; outIdx < hi; outIdx++ {
			w, lr := unpackColPlanRow(items[outIdx].row)
			col := &cp.orderWk[w].cols[slot]
			if col.isNull(lr) {
				cells[outIdx] = nullCell()
				continue
			}
			switch typ {
			case columnbatch.TypeInt64:
				cells[outIdx] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(col.i64[lr])}
			case columnbatch.TypeFloat64:
				cells[outIdx] = Cell{kind: TypeNumber, word: math.Float64bits(col.f64[lr])}
			case columnbatch.TypeBool:
				cells[outIdx] = columnarBoolCell(col.boolAt(lr))
			}
		}
	}
}
