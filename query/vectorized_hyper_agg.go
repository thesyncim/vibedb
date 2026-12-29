package query

import (
	"math/bits"
	"sync/atomic"
)

// HyperAggGroup is a compact, 100% pointer-free (noscan) 40-byte aggregate
// state holding exact COUNT, SUM, MIN, and MAX for one distinct int64 key.
type HyperAggGroup struct {
	Key   int64
	Sum   int64
	Min   int64
	Max   int64
	Count uint64
}

type hyperAggSpan = hyperPartSpan

type hyperAggTable struct {
	hyperDir
	groups []HyperAggGroup
	limit  int
}

func (t *hyperAggTable) reset(distinctEst int) {
	totalSlots := t.resetGroups(hyperNextGroupCount(distinctEst))
	t.limit = max((totalSlots*hyperMaxLoadNum)/hyperMaxLoadDen, 1)
	if cap(t.groups) < distinctEst {
		t.groups = make([]HyperAggGroup, 0, distinctEst)
	} else {
		t.groups = t.groups[:0]
	}
}

func (t *hyperAggTable) grow(seed uint64) {
	totalSlots := t.resetGroups(max(len(t.ctrls)*2, 1))
	t.limit = (totalSlots * hyperMaxLoadNum) / hyperMaxLoadDen
	for i := range t.groups {
		h := hyperHashInt64(t.groups[i].Key, seed)
		tag, g := uint8((h>>32)&0x7f), h&t.groupMask
		for {
			if emp := t.ctrls[g] & hyperCtrlEmpty; emp != 0 {
				t.placeEmpty(g, emp, tag, uint32(i+1))
				break
			}
			g = (g + 1) & t.groupMask
		}
	}
}

func (t *hyperAggTable) aggregate(keys, vals []int64, seed uint64, distinctHint int) {
	n := len(keys)
	if n == 0 {
		return
	}
	vals = vals[:n]
	est := n
	if distinctHint > 0 && distinctHint < est {
		est = distinctHint
	}
	t.reset(max(est, 16))
	ctrls, slots, groups, gMask := t.ctrls, t.slots, t.groups, t.groupMask
	_ = ctrls[gMask]
	_ = slots[int(gMask)*hyperGroupWidth+hyperGroupWidth-1]
	for i, k := range keys {
		v := vals[i]
		h := hyperHashInt64(k, seed)
		tag, g := uint8((h>>32)&0x7f), h&gMask
		for {
			cw := ctrls[g]
			m := hyperMatchTag8(cw, tag)
			slotBase := int(g * hyperGroupWidth)
			for m != 0 {
				lane := bits.TrailingZeros64(m) >> 3
				m &= m - 1
				grp := &groups[slots[slotBase+lane]-1]
				if grp.Key == k {
					grp.Count++
					grp.Sum += v
					grp.Min, grp.Max = min(grp.Min, v), max(grp.Max, v)
					goto nextRow
				}
			}
			if emp := cw & hyperCtrlEmpty; emp != 0 {
				if len(groups) >= t.limit {
					t.groups = groups
					t.grow(seed)
					ctrls, slots, groups, gMask = t.ctrls, t.slots, t.groups, t.groupMask
					_ = ctrls[gMask]
					_ = slots[int(gMask)*hyperGroupWidth+hyperGroupWidth-1]
					g = h & gMask
					continue
				}
				groups = append(groups, HyperAggGroup{Key: k, Sum: v, Min: v, Max: v, Count: 1})
				t.placeEmpty(g, emp, tag, uint32(len(groups)))
				goto nextRow
			}
			g = (g + 1) & gMask
		}
	nextRow:
	}
	t.groups = groups
}

type hyperAggWorker struct {
	tbl    hyperAggTable
	groups []HyperAggGroup
	entry  func()
}

// HyperAggArena owns reusable, 100% pointer-free slabs for zero-alloc HyperExecAgg.
type HyperAggArena struct {
	hyperArenaState
	Groups    []HyperAggGroup
	radix     hyperRadixBuf
	workers   []hyperAggWorker
	nextPart  atomic.Int32
	directTbl hyperAggTable
	runKeys   []int64
	runVals   []int64
}

func (a *HyperAggArena) runAggWorker(w, parts int, seed uint64, yield *CooperativeYield) {
	wk, estHint := &a.workers[w], 0
	for {
		p := int(a.nextPart.Add(1) - 1)
		if p >= parts {
			return
		}
		lo, hi := a.radix.offsets[p], a.radix.offsets[p+1]
		if lo == hi {
			a.partSpans[p] = hyperAggSpan{}
			continue
		}
		if yield != nil {
			yield.Check()
		}
		wk.tbl.aggregate(a.radix.keys[lo:hi], a.radix.auxI64[lo:hi], seed, estHint)
		if got := len(wk.tbl.groups); got > 0 {
			estHint = max(estHint, got+got>>2)
		}
		start := len(wk.groups)
		wk.groups = append(wk.groups, wk.tbl.groups...)
		a.partSpans[p] = hyperAggSpan{worker: int32(w), start: int32(start), count: int32(len(wk.tbl.groups))}
	}
}

func hyperAggWorkerEntry(a *HyperAggArena, w int) {
	a.radix.histRange(a.runKeys, w, a.runWorkers, a.runParts, a.runShift, a.runSeed)
	a.phaseSync.doneCh <- struct{}{}
	<-a.phaseSync.goCh[w-1]
	a.radix.scatterAggRange(a.runKeys, a.runVals, w, a.runWorkers, a.runShift, a.runSeed)
	a.phaseSync.doneCh <- struct{}{}
	<-a.phaseSync.goCh[w-1]
	a.runAggWorker(w, a.runParts, a.runSeed, a.runYield)
	a.phaseSync.doneCh <- struct{}{}
}

// HyperExecAgg executes high-cardinality GROUP BY (COUNT, SUM, MIN, MAX) on
// parallel (keys, vals) int64 columns.
func HyperExecAgg(arena *HyperAggArena, keys, vals []int64, cfg HyperConfig) ([]HyperAggGroup, error) {
	if arena == nil {
		arena = &HyperAggArena{}
	}
	if len(keys) != len(vals) {
		return nil, ErrHyperInputMismatch
	}
	arena.Groups = arena.Groups[:0]
	n := len(keys)
	if n == 0 {
		arena.LastRadixBits, arena.LastWorkers = 0, 1
		return arena.Groups, nil
	}
	threshold, radixBits, workers, seed := cfg.normalize(n)
	if n <= threshold || radixBits == 0 {
		arena.LastRadixBits, arena.LastWorkers = 0, 1
		if cfg.Yield != nil {
			cfg.Yield.Check()
		}
		arena.directTbl.aggregate(keys, vals, seed, 0)
		arena.Groups = arena.directTbl.groups
		return arena.Groups, nil
	}
	arena.runPartitioned(keys, vals, radixBits, workers, seed, cfg.Yield)
	return arena.Groups, nil
}

func (a *HyperAggArena) runPartitioned(keys, vals []int64, radixBits, workers int, seed uint64, yield *CooperativeYield) {
	parts, shift := 1<<radixBits, uint(64-radixBits)
	workers = max(min(workers, parts, len(keys)), 1)
	a.LastRadixBits, a.LastWorkers = radixBits, workers
	a.radix.prepareAgg(len(keys), workers)
	if workers == 1 {
		a.radix.histRange(keys, 0, 1, parts, shift, seed)
		if yield != nil {
			yield.Check()
		}
		a.radix.prefixSum(1, parts)
		a.radix.scatterAggRange(keys, vals, 0, 1, shift, seed)
		estHint, out, tbl := 0, a.Groups[:0], &a.directTbl
		for p := range parts {
			lo, hi := a.radix.offsets[p], a.radix.offsets[p+1]
			if lo == hi {
				continue
			}
			if yield != nil {
				yield.Check()
			}
			tbl.aggregate(a.radix.keys[lo:hi], a.radix.auxI64[lo:hi], seed, estHint)
			if got := len(tbl.groups); got > 0 {
				estHint = max(estHint, got+got>>2)
				out = append(out, tbl.groups...)
			}
		}
		a.Groups = out
		return
	}
	a.workers = hyperEnsureWorkers(a.workers, workers, func(ws []hyperAggWorker, i int) {
		if ws[i].entry == nil {
			ws[i].entry = func() { hyperAggWorkerEntry(a, i) }
		}
	})
	for w := range workers {
		a.workers[w].groups = a.workers[w].groups[:0]
	}
	a.runKeys, a.runVals = keys, vals
	a.setRun(parts, workers, shift, seed, yield)
	for w := 1; w < workers; w++ {
		go a.workers[w].entry()
	}
	a.phaseSync.runWave(workers-1, yield,
		func() { a.radix.histRange(keys, 0, workers, parts, shift, seed) },
		func() { a.radix.prefixSum(workers, parts) },
		func() { a.radix.scatterAggRange(keys, vals, 0, workers, shift, seed) },
		func() { a.nextPart.Store(0) },
		func() { a.runAggWorker(0, parts, seed, yield) },
	)
	a.runKeys, a.runVals, a.runYield = nil, nil, nil
	if yield != nil {
		yield.Check()
	}
	a.Groups = hyperGrowSlice(a.Groups, hyperTotalSpans(&a.partSpans, parts))
	pos := 0
	for p := range parts {
		if sp := a.partSpans[p]; sp.count > 0 {
			pos += copy(a.Groups[pos:], a.workers[sp.worker].groups[sp.start:sp.start+sp.count])
		}
	}
}
