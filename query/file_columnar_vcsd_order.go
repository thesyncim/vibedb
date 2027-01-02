package query

import (
	"cmp"
	"math"
	"math/bits"
	"slices"
	"sync/atomic"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

// 16-core verified-LCP MSD radix ORDER BY bytes.

const (
	vcsdSplitBits    = 11
	vcsdSplitBuckets = 1 << vcsdSplitBits
)

type colPlanVCSDOrderState struct {
	colsBuf     [vcsdOrderMaxCols]*vcsdCachedCol
	cols        []*vcsdCachedCol
	primCol     *vcsdCachedCol
	orderCols   []int
	orderDirs   []Direction
	projSlots   []int
	workers     int
	nRows       int
	outRows     int
	primDir     Direction
	primDesc    bool
	primDescMsk uint64

	nullCounts     [colPlanMaxParts]int
	nullOffsets    [colPlanMaxParts]int32
	workOffsets    [colPlanMaxParts]int32
	hists          [colPlanMaxParts][vcsdSplitBuckets]int32
	workerOffs     [colPlanMaxParts][vcsdSplitBuckets]int32
	splitCounts    [vcsdSplitBuckets]int32
	splitSrc       []colPlanKeyedRow
	splitDst       []colPlanKeyedRow
	splitLo        int
	splitHi        int
	splitOrigL     int
	splitLcp       int
	splitShift     uint
	splitMask      uint64
	splitBuckets   int
	splitRef       []byte
	splitRefBuf    [exprjit.StringView16MaxInline]byte
	splitFirstWord uint64
	splitVerLcp    atomic.Int32
	splitDiff      atomic.Uint64
	splitHasShort  atomic.Bool
	tasks          []colPlanOrderTask
	nextTask       atomic.Int32

	emitRes    *Result
	emitCols   []planColumn
	emitInlCnt [colPlanMaxParts]int
	emitInlOff [colPlanMaxParts]int
	emitDstInl []byte
	emitHasInl bool
	emitNext   atomic.Int32
}

func (st *colPlanVCSDOrderState) clearRefs() {
	st.cols, st.primCol = nil, nil
	st.orderCols, st.orderDirs, st.projSlots = nil, nil, nil
	st.splitSrc, st.splitDst, st.splitRef = nil, nil, nil
	st.emitRes, st.emitCols, st.emitDstInl = nil, nil, nil
}

func (st *colPlanVCSDOrderState) compareRows(rowA, rowB uint32, startKey int) int {
	a, b := int(rowA), int(rowB)
	for i := startKey; i < len(st.orderCols); i++ {
		slot := st.orderCols[i]
		if slot < 0 {
			continue
		}
		if c := vcsdCompareCachedCol(st.cols[slot], a, b, st.orderDirs[i]); c != 0 {
			return c
		}
	}
	return cmp.Compare(rowA, rowB)
}

func vcsdSplitBounds(st *colPlanVCSDOrderState, wIdx int) (start, end int) {
	n := st.splitHi - st.splitLo
	chunk := (n + st.workers - 1) / st.workers
	start = st.splitLo + wIdx*chunk
	return start, min(start+chunk, st.splitHi)
}

func vcsdSortSmall(st *colPlanVCSDOrderState, items []colPlanKeyedRow, startKey int) {
	if len(items) <= 1 {
		return
	}
	slices.SortFunc(items, func(a, b colPlanKeyedRow) int {
		return st.compareRows(a.row, b.row, startKey)
	})
}

func vcsdSortSmallKeyed(st *colPlanVCSDOrderState, items []colPlanKeyedRow, descMask uint64, noShort bool) {
	if len(items) <= 1 {
		return
	}
	if noShort {
		slices.SortFunc(items, func(a, b colPlanKeyedRow) int {
			if a.key != b.key {
				if a.key < b.key {
					return -1
				}
				return 1
			}
			return st.compareRows(a.row, b.row, 0)
		})
		return
	}
	slices.SortFunc(items, func(a, b colPlanKeyedRow) int {
		if a.key != b.key {
			// Only trust key order when the first differing byte is non-zero
			// after un-XORing descMask (preserves embedded-NUL vs short-string order).
			shift := uint(7-bits.LeadingZeros64(a.key^b.key)/8) * 8
			ba := byte(((a.key ^ descMask) >> shift) & 0xff)
			bb := byte(((b.key ^ descMask) >> shift) & 0xff)
			if ba != 0 && bb != 0 {
				if a.key < b.key {
					return -1
				}
				return 1
			}
		}
		return st.compareRows(a.row, b.row, 0)
	})
}

func vcsdOrderCountNullsFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdOrder
	start, end := vcsdChunkBounds(st.nRows, st.workers, wIdx)
	nulls := st.primCol.nulls
	nc := 0
	for r := start; r < end; r++ {
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			nc++
		}
	}
	st.nullCounts[wIdx] = nc
}

func vcsdOrderScatterInitFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdOrder
	start, end := vcsdChunkBounds(st.nRows, st.workers, wIdx)
	if start >= end {
		return
	}
	items := cp.items
	nAt, wAt := int(st.nullOffsets[wIdx]), int(st.workOffsets[wIdx])
	c := st.primCol
	if !c.hasNulls {
		for r := start; r < end; r++ {
			items[wAt] = colPlanKeyedRow{row: uint32(r)}
			wAt++
		}
		return
	}
	nulls := c.nulls
	for r := start; r < end; r++ {
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			items[nAt] = colPlanKeyedRow{row: uint32(r)}
			nAt++
		} else {
			items[wAt] = colPlanKeyedRow{row: uint32(r)}
			wAt++
		}
	}
}

func vcsdOrderSplitVerifyLcpFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdOrder
	start, end := vcsdSplitBounds(st, wIdx)
	origLcp, cand := st.splitOrigL, int(st.splitVerLcp.Load())
	if start >= end || cand <= origLcp {
		return
	}
	ref, views, arena, items := st.splitRef, st.primCol.strViews, st.primCol.strArena, st.splitSrc
	descMask, firstWord, shortLim := st.primDescMsk, st.splitFirstWord, st.splitLcp+8
	var orDiff uint64
	hasShort := false
	var buf [exprjit.StringView16MaxInline]byte
	for i := start; i < end && cand > origLcp; i++ {
		b := vcsdViewBytes(views[items[i].row], arena, &buf)
		if l := colPlanCommonPrefixLen(ref[:cand], b, origLcp); l < cand {
			cand = l
			continue
		}
		if cand == st.splitLcp {
			w := colLoadBE64(b, cand) ^ descMask
			items[i].key = w
			orDiff |= w ^ firstWord
			if len(b) <= shortLim {
				hasShort = true
			}
		}
	}
	if cand == st.splitLcp {
		if orDiff != 0 {
			st.splitDiff.Or(orDiff)
		}
		if hasShort {
			st.splitHasShort.Store(true)
		}
	}
	for {
		cur := int(st.splitVerLcp.Load())
		if cand >= cur || st.splitVerLcp.CompareAndSwap(int32(cur), int32(cand)) {
			break
		}
	}
}

func vcsdOrderSplitLoadFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdOrder
	start, end := vcsdSplitBounds(st, wIdx)
	if start >= end {
		return
	}
	lcp, descMask := st.splitLcp, st.primDescMsk
	views, arena, items := st.primCol.strViews, st.primCol.strArena, st.splitSrc
	var buf [exprjit.StringView16MaxInline]byte
	first := colLoadBE64(vcsdViewBytes(views[items[st.splitLo].row], arena, &buf), lcp) ^ descMask
	var orDiff uint64
	hasShort, shortLim := false, lcp+8
	for i := start; i < end; i++ {
		b := vcsdViewBytes(views[items[i].row], arena, &buf)
		w := colLoadBE64(b, lcp) ^ descMask
		items[i].key = w
		orDiff |= w ^ first
		if len(b) <= shortLim {
			hasShort = true
		}
	}
	if orDiff != 0 {
		st.splitDiff.Or(orDiff)
	}
	if hasShort {
		st.splitHasShort.Store(true)
	}
}

func vcsdOrderSplitHistFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdOrder
	hist := &st.hists[wIdx]
	clear(hist[:st.splitBuckets])
	start, end := vcsdSplitBounds(st, wIdx)
	shift, mask, items := st.splitShift, st.splitMask, st.splitSrc
	for i := start; i < end; i++ {
		hist[(items[i].key>>shift)&mask]++
	}
}

func vcsdOrderSplitScatterFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdOrder
	start, end := vcsdSplitBounds(st, wIdx)
	if start >= end {
		return
	}
	offs := &st.workerOffs[wIdx]
	shift, mask, lo, src, dst := st.splitShift, st.splitMask, st.splitLo, st.splitSrc, st.splitDst
	for i := start; i < end; i++ {
		it := src[i]
		b := (it.key >> shift) & mask
		dst[lo+int(offs[b])] = it
		offs[b]++
	}
}

func vcsdTextRunFindLCPAndLoad(
	views []exprjit.StringView16, arena []byte, src []colPlanKeyedRow,
	lo, hi, lcp int, descMask uint64,
	buf, refCopy *[exprjit.StringView16MaxInline]byte,
) (newLcp int, orDiff uint64, hasShort bool) {
	ref := vcsdViewBytes(views[src[lo].row], arena, buf)
	if views[src[lo].row].Len <= exprjit.StringView16MaxInline {
		copy(refCopy[:], ref)
		ref = refCopy[:len(ref)]
	}
	cand := colPlanCommonPrefixLen(ref, vcsdViewBytes(views[src[hi-1].row], arena, buf), lcp)
	if cand > lcp {
		cand = colPlanCommonPrefixLen(ref[:cand], vcsdViewBytes(views[src[lo+(hi-lo)/2].row], arena, buf), lcp)
	}
	origCand := cand
	firstWord := colLoadBE64(ref, origCand) ^ descMask
	src[lo].key = firstWord
	shortLim := origCand + 8
	hasShort = len(ref) <= shortLim
	for i := lo + 1; i < hi; i++ {
		t := vcsdViewBytes(views[src[i].row], arena, buf)
		if cand > lcp {
			if l := colPlanCommonPrefixLen(ref[:cand], t, lcp); l < cand {
				cand = l
				continue
			}
		}
		if cand == origCand {
			w := colLoadBE64(t, origCand) ^ descMask
			src[i].key = w
			orDiff |= w ^ firstWord
			if len(t) <= shortLim {
				hasShort = true
			}
		}
	}
	if cand == origCand {
		return origCand, orDiff, hasShort
	}
	lcp = cand
	firstWord = colLoadBE64(ref, lcp) ^ descMask
	src[lo].key = firstWord
	orDiff, shortLim = 0, lcp+8
	hasShort = len(ref) <= shortLim
	for i := lo + 1; i < hi; i++ {
		t := vcsdViewBytes(views[src[i].row], arena, buf)
		w := colLoadBE64(t, lcp) ^ descMask
		src[i].key = w
		orDiff |= w ^ firstWord
		if len(t) <= shortLim {
			hasShort = true
		}
	}
	return lcp, orDiff, hasShort
}

func vcsdSortTextRun(st *colPlanVCSDOrderState, finalOut, spare []colPlanKeyedRow, stack []colPlanTextTask, initTask colPlanTextTask) []colPlanTextTask {
	views, arena := st.primCol.strViews, st.primCol.strArena
	desc, descMask := st.primDesc, st.primDescMsk
	var counts, offsets [256]int32
	var buf, refCopy [exprjit.StringView16MaxInline]byte
	var subTasks [256]colPlanTextTask

	stack = append(stack[:0], initTask)
	for len(stack) > 0 {
		task := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		lo, hi, lcp, step, diff, inSpare, noShort := task.lo, task.hi, task.lcp, task.step, task.diff, task.inSpare, task.noShort
		src, dst := finalOut, spare
		if inSpare {
			src, dst = spare, finalOut
		}
		if hi-lo <= 1 {
			if hi-lo == 1 && inSpare {
				finalOut[lo] = spare[lo]
			}
			continue
		}
		if hi-lo < colPlanTextRadixMin {
			if inSpare {
				copy(finalOut[lo:hi], spare[lo:hi])
			}
			if step < 8 {
				vcsdSortSmallKeyed(st, finalOut[lo:hi], descMask, noShort)
			} else {
				vcsdSortSmall(st, finalOut[lo:hi], 0)
			}
			continue
		}
		if step == 8 {
			var orDiff uint64
			var hasShort bool
			lcp, orDiff, hasShort = vcsdTextRunFindLCPAndLoad(views, arena, src, lo, hi, lcp, descMask, &buf, &refCopy)
			noShort = !hasShort
			if orDiff == 0 {
				if !hasShort {
					stack = append(stack, colPlanTextTask{lo: lo, hi: hi, lcp: lcp + 8, step: 8, inSpare: inSpare})
				} else {
					stack = vcsdSplitWordTie(st, finalOut, spare, views, lo, hi, lcp, desc, inSpare, stack)
				}
				continue
			}
			step, diff = uint8(bits.LeadingZeros64(orDiff)/8), orDiff
		}
		shift := uint(7-step) * 8
		minB, maxB := 255, 0
		for i := lo; i < hi; i++ {
			b := int((src[i].key >> shift) & 0xff)
			if counts[b] == 0 {
				minB, maxB = min(minB, b), max(maxB, b)
			}
			counts[b]++
		}
		nonEmpty := 0
		var at int32
		for b := minB; b <= maxB; b++ {
			c := counts[b]
			if c != 0 {
				nonEmpty++
			}
			offsets[b] = at
			at += c
		}
		nextStep := step + 1
		for nextStep < 8 && (diff>>(uint(7-nextStep)*8))&0xff == 0 {
			nextStep++
		}
		if nonEmpty <= 1 {
			clear(counts[minB : maxB+1])
			if nextStep < 8 {
				stack = append(stack, colPlanTextTask{lo: lo, hi: hi, lcp: lcp, step: nextStep, diff: diff, inSpare: inSpare, noShort: noShort})
			} else {
				stack = vcsdSplitWordTie(st, finalOut, spare, views, lo, hi, lcp, desc, inSpare, stack)
			}
			continue
		}
		for i := lo; i < hi; i++ {
			b := (src[i].key >> shift) & 0xff
			dst[lo+int(offsets[b])] = src[i]
			offsets[b]++
		}
		childInSpare, subLo, nt := !inSpare, lo, 0
		for b := minB; b <= maxB; b++ {
			c := int(counts[b])
			counts[b] = 0
			if c == 0 {
				continue
			}
			subHi := subLo + c
			if c == 1 {
				if childInSpare {
					finalOut[subLo] = spare[subLo]
				}
			} else if nextStep < 8 {
				subTasks[nt] = colPlanTextTask{lo: subLo, hi: subHi, lcp: lcp, step: nextStep, diff: diff, inSpare: childInSpare, noShort: noShort}
				nt++
			} else {
				stack = vcsdSplitWordTie(st, finalOut, spare, views, subLo, subHi, lcp, desc, childInSpare, stack)
			}
			subLo = subHi
		}
		for i := nt - 1; i >= 0; i-- {
			stack = append(stack, subTasks[i])
		}
	}
	return stack
}

func vcsdSplitWordTie(
	st *colPlanVCSDOrderState, finalOut, spare []colPlanKeyedRow,
	views []exprjit.StringView16, lo, hi, lcp int, desc, inSpare bool, stack []colPlanTextTask,
) []colPlanTextTask {
	src, dst := finalOut, spare
	if inSpare {
		src, dst = spare, finalOut
	}
	var counts, offsets [10]int32
	for i := lo; i < hi; i++ {
		rem := min(max(int(views[src[i].row].Len)-lcp, 0), 9)
		counts[rem]++
	}
	if counts[9] == int32(hi-lo) {
		return append(stack, colPlanTextTask{lo: lo, hi: hi, lcp: lcp + 8, step: 8, inSpare: inSpare})
	}
	var at int32
	for k := range 10 {
		b := k
		if desc {
			b = 9 - k
		}
		offsets[b] = at
		at += counts[b]
	}
	for i := lo; i < hi; i++ {
		rem := min(max(int(views[src[i].row].Len)-lcp, 0), 9)
		dst[lo+int(offsets[rem])] = src[i]
		offsets[rem]++
	}
	childInSpare, subLo := !inSpare, lo
	for k := range 10 {
		b := k
		if desc {
			b = 9 - k
		}
		c := int(counts[b])
		if c == 0 {
			continue
		}
		subHi := subLo + c
		if b == 9 {
			stack = append(stack, colPlanTextTask{lo: subLo, hi: subHi, lcp: lcp + 8, step: 8, inSpare: childInSpare})
		} else {
			if childInSpare {
				copy(finalOut[subLo:subHi], spare[subLo:subHi])
			}
			vcsdSortSmall(st, finalOut[subLo:subHi], 1)
		}
		subLo = subHi
	}
	return stack
}

func vcsdOrderSortTasksFn(cp *colPlanScratch, _ int) {
	st := &cp.vcsdOrder
	var stackBuf [64]colPlanTextTask
	stack := stackBuf[:0]
	for {
		ti := int(st.nextTask.Add(1)) - 1
		if ti >= len(st.tasks) {
			break
		}
		t := st.tasks[ti]
		stack = vcsdSortTextRun(st, cp.items, cp.spare, stack, colPlanTextTask{
			lo: t.lo, hi: t.hi, lcp: t.lcp, step: t.step, diff: t.diff, inSpare: t.inSpare, noShort: t.noShort,
		})
	}
}

func (cp *colPlanScratch) vcsdSplitOrderTask(t colPlanOrderTask) (lcp, firstDiffBit, width int, diff uint64, hasShort, ok bool) {
	st := &cp.vcsdOrder
	lo, hi := t.lo, t.hi
	lcp, diff = t.lcp, t.diff
	src, dst := cp.items, cp.spare
	if t.inSpare {
		src, dst = cp.spare, cp.items
	}
	st.splitSrc, st.splitDst = src, dst
	if t.step == 8 {
		views, arena := st.primCol.strViews, st.primCol.strArena
		var tmpBuf [exprjit.StringView16MaxInline]byte
		ref := vcsdViewBytes(views[src[lo].row], arena, &st.splitRefBuf)
		cand := len(ref)
		stride := max(1, (hi-lo)/64)
		for i := lo + stride; i < hi && cand > lcp; i += stride {
			cand = colPlanCommonPrefixLen(ref[:cand], vcsdViewBytes(views[src[i].row], arena, &tmpBuf), lcp)
		}
		needLoad := true
		if cand > lcp {
			st.splitLo, st.splitHi, st.splitOrigL, st.splitLcp = lo, hi, lcp, cand
			st.splitRef = ref[:cand]
			st.splitFirstWord = colLoadBE64(ref, cand) ^ st.primDescMsk
			st.splitVerLcp.Store(int32(cand))
			st.splitDiff.Store(0)
			st.splitHasShort.Store(false)
			cp.runParallel(st.workers, vcsdOrderSplitVerifyLcpFn)
			lcp = int(st.splitVerLcp.Load())
			st.splitRef = nil
			needLoad = lcp != cand
		}
		if needLoad {
			st.splitLo, st.splitHi, st.splitLcp = lo, hi, lcp
			st.splitDiff.Store(0)
			st.splitHasShort.Store(false)
			cp.runParallel(st.workers, vcsdOrderSplitLoadFn)
		}
		diff = st.splitDiff.Load()
		hasShort = st.splitHasShort.Load()
		if diff == 0 {
			return lcp, 0, 0, 0, hasShort, false
		}
	} else {
		hasShort = true
	}
	firstDiffBit = bits.LeadingZeros64(diff)
	width = min(vcsdSplitBits, 64-firstDiffBit)
	nBuckets := 1 << uint(width)
	st.splitLo, st.splitHi, st.splitLcp = lo, hi, lcp
	st.splitShift = uint(64 - firstDiffBit - width)
	st.splitMask = uint64(nBuckets - 1)
	st.splitBuckets = nBuckets
	cp.runParallel(st.workers, vcsdOrderSplitHistFn)
	return lcp, firstDiffBit, width, diff, hasShort, true
}

func (cp *colPlanScratch) vcsdRunParallelOrderSplits(workLo, workHi, nonNulls, workers int) {
	st := &cp.vcsdOrder
	tasks := append(st.tasks[:0], colPlanOrderTask{lo: workLo, hi: workHi, lcp: 0, step: 8})
	splitThresh := max(4096, nonNulls/(workers*2))
	maxTasks := min(256, max(64, workers*4))
	for len(tasks) < maxTasks {
		best, bestLen := -1, splitThresh
		for i := range tasks {
			if n := tasks[i].hi - tasks[i].lo; n > bestLen {
				bestLen, best = n, i
			}
		}
		if best < 0 {
			break
		}
		t := tasks[best]
		tasks = append(tasks[:best], tasks[best+1:]...)
		lcp, firstDiffBit, width, diff, hasShort, okSplit := cp.vcsdSplitOrderTask(t)
		if !okSplit {
			tasks = append(tasks, colPlanOrderTask{lo: t.lo, hi: t.hi, lcp: lcp, step: 8, inSpare: t.inSpare})
			break
		}
		nBuckets := 1 << uint(width)
		clear(st.splitCounts[:nBuckets])
		nonEmpty := 0
		var at int32
		for b := range nBuckets {
			var sum int32
			for w := range workers {
				sum += st.hists[w][b]
			}
			st.splitCounts[b] = sum
			if sum == 0 {
				continue
			}
			nonEmpty++
			cur := at
			for w := range workers {
				st.workerOffs[w][b] = cur
				cur += st.hists[w][b]
			}
			at = cur
		}
		consumedBits := firstDiffBit + width
		var remMask uint64
		if consumedBits < 64 {
			remMask = (^uint64(0)) >> uint(consumedBits)
		}
		nextDiff := diff & remMask
		nextStep := uint8(consumedBits / 8)
		for nextStep < 8 && (nextDiff>>(uint(7-nextStep)*8))&0xff == 0 {
			nextStep++
		}
		childLcp := lcp
		if !hasShort {
			if consumedBits >= 64 {
				childLcp = lcp + 8
			} else {
				childLcp = lcp + int(nextStep)
			}
		}
		if nonEmpty <= 1 {
			if nextStep < 8 && nextDiff != 0 {
				tasks = append(tasks, colPlanOrderTask{lo: t.lo, hi: t.hi, lcp: lcp, step: nextStep, diff: nextDiff, inSpare: t.inSpare, noShort: !hasShort})
			} else {
				tasks = append(tasks, colPlanOrderTask{lo: t.lo, hi: t.hi, lcp: childLcp, step: 8, inSpare: t.inSpare})
			}
			continue
		}
		cp.runParallel(workers, vcsdOrderSplitScatterFn)
		childInSpare, subLo := !t.inSpare, t.lo
		for b := range nBuckets {
			c := int(st.splitCounts[b])
			if c == 0 {
				continue
			}
			subHi := subLo + c
			if c == 1 {
				if childInSpare {
					cp.items[subLo] = cp.spare[subLo]
				}
			} else if c > splitThresh {
				tasks = append(tasks, colPlanOrderTask{lo: subLo, hi: subHi, lcp: childLcp, step: 8, inSpare: childInSpare})
			} else if nextStep < 8 && nextDiff != 0 {
				tasks = append(tasks, colPlanOrderTask{lo: subLo, hi: subHi, lcp: lcp, step: nextStep, diff: nextDiff, inSpare: childInSpare, noShort: !hasShort})
			} else {
				tasks = append(tasks, colPlanOrderTask{lo: subLo, hi: subHi, lcp: childLcp, step: 8, inSpare: childInSpare})
			}
			subLo = subHi
		}
	}
	slices.SortFunc(tasks, func(a, b colPlanOrderTask) int {
		return cmp.Compare(b.hi-b.lo, a.hi-a.lo)
	})
	st.tasks = tasks
	st.nextTask.Store(0)
	cp.runParallel(workers, vcsdOrderSortTasksFn)
}

func vcsdOrderCountInlineFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdOrder
	chunk := (st.outRows + st.workers - 1) / st.workers
	start, end := wIdx*chunk, min(wIdx*chunk+chunk, st.outRows)
	if start >= end {
		st.emitInlCnt[wIdx] = 0
		return
	}
	items, total := cp.items, 0
	for ci := range st.emitCols {
		slot := st.projSlots[ci]
		if slot < 0 || st.cols[slot].colType != columnbatch.TypeBytes {
			continue
		}
		c := st.cols[slot]
		for i := start; i < end; i++ {
			row := int(items[i].row)
			if c.hasNulls && (c.nulls[row>>6]&(uint64(1)<<uint(row&63))) != 0 {
				continue
			}
			if l := c.strViews[row].Len; l <= exprjit.StringView16MaxInline {
				total += int(l)
			}
		}
	}
	st.emitInlCnt[wIdx] = total
}

func vcsdOrderEmitRange(st *colPlanVCSDOrderState, items []colPlanKeyedRow, start, end, inlAt int) {
	r, dstInl := st.emitRes, st.emitDstInl
	var inlineBuf [exprjit.StringView16MaxInline]byte
	for ci := range st.emitCols {
		slot := st.projSlots[ci]
		cells := r.Columns[ci].Cells
		if slot < 0 {
			for i := start; i < end; i++ {
				cells[i] = nullCell()
			}
			continue
		}
		c := st.cols[slot]
		hasNulls, nulls := c.hasNulls, c.nulls
		switch c.colType {
		case columnbatch.TypeInt64:
			vals := c.vals
			for i := start; i < end; i++ {
				row := int(items[i].row)
				if hasNulls && (nulls[row>>6]&(uint64(1)<<uint(row&63))) != 0 {
					cells[i] = nullCell()
				} else {
					cells[i] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(vals[row])}
				}
			}
		case columnbatch.TypeFloat64:
			vals := c.f64
			for i := start; i < end; i++ {
				row := int(items[i].row)
				if hasNulls && (nulls[row>>6]&(uint64(1)<<uint(row&63))) != 0 {
					cells[i] = nullCell()
				} else {
					cells[i] = Cell{kind: TypeNumber, word: math.Float64bits(vals[row])}
				}
			}
		case columnbatch.TypeBool:
			vals := c.vals
			for i := start; i < end; i++ {
				row := int(items[i].row)
				if hasNulls && (nulls[row>>6]&(uint64(1)<<uint(row&63))) != 0 {
					cells[i] = nullCell()
				} else {
					cells[i] = columnarBoolCell(vals[row] != 0)
				}
			}
		case columnbatch.TypeBytes:
			views, arena := c.strViews, c.strArena
			for i := start; i < end; i++ {
				row := int(items[i].row)
				if hasNulls && (nulls[row>>6]&(uint64(1)<<uint(row&63))) != 0 {
					cells[i] = nullCell()
					continue
				}
				cells[i], inlAt = vcsdCopyEmitBytesCell(views[row], arena, dstInl, inlAt, &inlineBuf)
			}
		}
	}
}

func vcsdOrderEmitFn(cp *colPlanScratch, wIdx int) {
	st := &cp.vcsdOrder
	items := cp.items
	if !st.emitHasInl && st.workers > 1 {
		for {
			start := int(st.emitNext.Add(vcsdTextAggChunkRows) - vcsdTextAggChunkRows)
			if start >= st.outRows {
				break
			}
			vcsdOrderEmitRange(st, items, start, min(start+vcsdTextAggChunkRows, st.outRows), 0)
		}
		return
	}
	chunk := (st.outRows + st.workers - 1) / st.workers
	start, end := wIdx*chunk, min(wIdx*chunk+chunk, st.outRows)
	if start < end {
		vcsdOrderEmitRange(st, items, start, end, st.emitInlOff[wIdx])
	}
}

func vcsdOrderValidateCols(p *plan, cached []*vcsdCachedCol, orderCols, projSlots []int, n int) (primCol *vcsdCachedCol, hasBytes, hasInline, ok bool) {
	primCol = cached[orderCols[0]]
	if primCol.colType != columnbatch.TypeBytes || len(primCol.strViews) != n {
		return nil, false, false, false
	}
	for _, slot := range orderCols {
		if slot >= 0 && cached[slot].colType == columnbatch.TypeFloat64 && cached[slot].hasNaN {
			return nil, false, false, false
		}
	}
	for ci := range p.columns {
		slot := projSlots[ci]
		if slot < 0 {
			continue
		}
		t := cached[slot].colType
		if t == columnbatch.TypeDecimal {
			return nil, false, false, false
		}
		if t == columnbatch.TypeBytes {
			hasBytes = true
			if cached[slot].hasInline {
				hasInline = true
			}
		}
	}
	return primCol, hasBytes, hasInline, true
}

func vcsdOrderEmitResult(cp *colPlanScratch, st *colPlanVCSDOrderState, r *Result, p *plan, cached []*vcsdCachedCol, projSlots []int, workers, outRows int, hasBytes, hasInline bool) {
	if outRows <= 0 {
		r.RowCount = 0
		return
	}
	st.outRows, st.emitRes, st.emitCols = outRows, r, p.columns
	totalInline := 0
	if hasBytes {
		for ci := range p.columns {
			if slot := projSlots[ci]; slot >= 0 && cached[slot].colType == columnbatch.TypeBytes {
				r.pinVCSDCol(cached[slot])
			}
		}
		if hasInline {
			cp.runParallel(workers, vcsdOrderCountInlineFn)
			for w := range workers {
				st.emitInlOff[w] = totalInline
				totalInline += st.emitInlCnt[w]
			}
		}
	}
	if totalInline > 0 {
		r.fileData.resetExact(totalInline)
		st.emitDstInl = r.fileData.alloc(totalInline)
	} else {
		st.emitDstInl = nil
	}
	st.emitHasInl = hasInline
	st.emitNext.Store(0)
	cp.runParallel(workers, vcsdOrderEmitFn)
	r.RowCount = outRows
}

func (p *plan) tryRunColumnarFullOrderVCSD(
	e *Exec, snaps []*durable.Snapshot, projCols []int,
	preds []CompressedPredicate, hasUnhandled bool, sc *fileColumnarScratch, stats ExecStats,
) (bool, error) {
	if len(snaps) != 1 || len(preds) != 0 || hasUnhandled || len(p.order) == 0 ||
		len(projCols) == 0 || len(projCols) > vcsdOrderMaxCols || snaps[0] == nil {
		return false, nil
	}
	snap := snaps[0]
	rows := snap.Len()
	if rows < vcsdColPlanMinRow || rows > vcsdStrViewCacheMaxRows {
		return false, nil
	}
	orderCols, projSlots := p.fillTopNSlots(sc)
	if len(orderCols) == 0 || orderCols[0] < 0 || orderCols[0] >= len(projCols) {
		return false, nil
	}
	if p.hasLimit && p.limit <= 0 {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
		e.finishFileColumnarStats(stats, 1, len(projCols), 0, 0, 0)
		return true, nil
	}

	cp := &sc.colPlan
	st := &cp.vcsdOrder
	cached := st.colsBuf[:len(projCols)]
	batches, peakRows, hit := lookupVCSDStrColsN(snap, projCols, cached)
	if !hit {
		clear(cached)
		return false, nil
	}
	defer func() {
		releaseVCSDCols(cached)
		clear(cached)
	}()

	n := int(rows)
	primCol, hasBytes, hasInline, ok := vcsdOrderValidateCols(p, cached, orderCols, projSlots, n)
	if !ok {
		return false, nil
	}
	orderDirs := cp.orderState.orderDirBuf[:0]
	if len(p.order) <= len(cp.orderState.orderDirBuf) {
		orderDirs = cp.orderState.orderDirBuf[:len(p.order)]
	} else {
		orderDirs = make([]Direction, len(p.order))
	}
	for i := range p.order {
		orderDirs[i] = p.order[i].dir
	}

	workers := vcsdParWorkerCount(n, stats.Workers)
	cp.items = vcsdEnsureSlice(cp.items, n, false)
	cp.spare = vcsdEnsureSlice(cp.spare, n, false)
	st.cols, st.primCol = cached, primCol
	st.orderCols, st.orderDirs, st.projSlots = orderCols, orderDirs, projSlots
	st.workers, st.nRows = workers, n
	st.primDir, st.primDesc, st.primDescMsk = orderDirs[0], orderDirs[0].descending(), 0
	if st.primDesc {
		st.primDescMsk = ^uint64(0)
	}
	defer st.clearRefs()

	totalNulls := 0
	if primCol.hasNulls {
		cp.runParallel(workers, vcsdOrderCountNullsFn)
		for w := range workers {
			totalNulls += st.nullCounts[w]
		}
	} else {
		clear(st.nullCounts[:workers])
	}
	nonNulls := n - totalNulls
	nullLo, nullHi, workLo, workHi := 0, 0, 0, nonNulls
	if totalNulls > 0 {
		if st.primDir.nullsFirst() {
			nullLo, nullHi, workLo, workHi = 0, totalNulls, totalNulls, n
		} else {
			workLo, workHi, nullLo, nullHi = 0, nonNulls, nonNulls, n
		}
	}
	nAt, wAt := int32(nullLo), int32(workLo)
	for w := range workers {
		start, end := vcsdChunkBounds(n, workers, w)
		cnt, nc := max(0, end-start), st.nullCounts[w]
		st.nullOffsets[w], st.workOffsets[w] = nAt, wAt
		nAt += int32(nc)
		wAt += int32(cnt - nc)
	}
	cp.runParallel(workers, vcsdOrderScatterInitFn)
	if nullHi > nullLo && len(st.orderCols) > 1 {
		vcsdSortSmall(st, cp.items[nullLo:nullHi], 1)
	}
	if workHi-workLo > 1 {
		if workers == 1 {
			var stackBuf [64]colPlanTextTask
			vcsdSortTextRun(st, cp.items, cp.spare, stackBuf[:0], colPlanTextTask{lo: workLo, hi: workHi, lcp: 0, step: 8})
		} else {
			cp.vcsdRunParallelOrderSplits(workLo, workHi, nonNulls, workers)
		}
	}

	outRows := n
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return true, err
	}
	vcsdOrderEmitResult(cp, st, r, p, cached, projSlots, workers, outRows, hasBytes, hasInline)
	stats.ProjectedRows = uint64(outRows)
	e.finishFileColumnarStats(stats, workers, len(projCols), uint64(n), batches, peakRows)
	return true, nil
}
