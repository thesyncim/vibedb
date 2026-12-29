package query

import (
	"math"
	"math/bits"
	"sync/atomic"
)

type hyperJoinSpan = hyperPartSpan

// hyperJoinEntry packs key, rowID, and duplicate chain link into a 16-byte noscan record.
type hyperJoinEntry struct {
	key   int64
	rowID uint32
	next  uint32 // 1-based next duplicate entry, 0 == end
}

type hyperJoinTable struct {
	hyperDir
	hasDup  bool
	entries []hyperJoinEntry
}

func (t *hyperJoinTable) build(buildKeys []int64, buildRowIDs []uint32, seed uint64) {
	n := len(buildKeys)
	t.resetGroups(hyperNextGroupCount(n))
	t.hasDup = false
	t.entries = hyperGrowSlice(t.entries, n)
	if n == 0 {
		return
	}
	ctrls, slots, gMask, entries := t.ctrls, t.slots, t.groupMask, t.entries
	_ = ctrls[gMask]
	_ = slots[int(gMask)*hyperGroupWidth+hyperGroupWidth-1]
	if buildRowIDs != nil {
		_ = buildRowIDs[n-1]
	}
	hasDup := false
	for i := n - 1; i >= 0; i-- {
		k, rid := buildKeys[i], uint32(i)
		if buildRowIDs != nil {
			rid = buildRowIDs[i]
		}
		h := hyperHashInt64(k, seed)
		tag, g := uint8((h>>32)&0x7f), h&gMask
		for {
			cw := ctrls[g]
			m := hyperMatchTag8(cw, tag)
			slotBase := int(g * hyperGroupWidth)
			for m != 0 {
				lane := bits.TrailingZeros64(m) >> 3
				m &= m - 1
				sIdx := slotBase + lane
				if head := slots[sIdx]; entries[head-1].key == k {
					entries[i] = hyperJoinEntry{key: k, rowID: rid, next: head}
					slots[sIdx], hasDup = uint32(i+1), true
					goto inserted
				}
			}
			if emp := cw & hyperCtrlEmpty; emp != 0 {
				entries[i] = hyperJoinEntry{key: k, rowID: rid}
				t.placeEmpty(g, emp, tag, uint32(i+1))
				goto inserted
			}
			g = (g + 1) & gMask
		}
	inserted:
	}
	t.hasDup = hasDup
}

func (t *hyperJoinTable) lookup(k int64, seed uint64) (hyperJoinEntry, bool) {
	h := hyperHashInt64(k, seed)
	tag, g := uint8((h>>32)&0x7f), h&t.groupMask
	for {
		cw := t.ctrls[g]
		m := hyperMatchTag8(cw, tag)
		slotBase := int(g * hyperGroupWidth)
		for m != 0 {
			lane := bits.TrailingZeros64(m) >> 3
			m &= m - 1
			if ent := t.entries[t.slots[slotBase+lane]-1]; ent.key == k {
				return ent, true
			}
		}
		if cw&hyperCtrlEmpty != 0 {
			return hyperJoinEntry{}, false
		}
		g = (g + 1) & t.groupMask
	}
}

func hyperGrowOutPair(leftOut, rightOut []uint32, need int) ([]uint32, []uint32) {
	grow := func(s []uint32) []uint32 {
		if cap(s) >= need {
			return s
		}
		next := make([]uint32, len(s), max(cap(s)*2, need))
		copy(next, s)
		return next
	}
	return grow(leftOut), grow(rightOut)
}

func (t *hyperJoinTable) probeBatch(probeKeys []int64, probeRowIDs []uint32, seed uint64, leftOut, rightOut []uint32) ([]uint32, []uint32) {
	n := len(probeKeys)
	if n == 0 || len(t.entries) == 0 {
		return leftOut, rightOut
	}
	if !t.hasDup {
		outN := len(leftOut)
		for base := 0; base < n; base += hyperProbeBatchSize {
			end := min(base+hyperProbeBatchSize, n)
			chunk, need := probeKeys[base:end], outN+(end-base)
			if cap(leftOut) < need || cap(rightOut) < need {
				leftOut, rightOut = hyperGrowOutPair(leftOut[:outN], rightOut[:outN], need)
			}
			leftOut, rightOut = leftOut[:need], rightOut[:need]
			var srcR []uint32
			if probeRowIDs != nil {
				srcR = probeRowIDs[base:end]
			}
			for i, k := range chunk {
				if ent, ok := t.lookup(k, seed); ok {
					leftOut[outN] = ent.rowID
					if srcR == nil {
						rightOut[outN] = uint32(base + i)
					} else {
						rightOut[outN] = srcR[i]
					}
					outN++
				}
			}
		}
		return leftOut[:outN], rightOut[:outN]
	}
	for i, k := range probeKeys {
		rRow := uint32(i)
		if probeRowIDs != nil {
			rRow = probeRowIDs[i]
		}
		if ent, ok := t.lookup(k, seed); ok {
			for {
				leftOut, rightOut = append(leftOut, ent.rowID), append(rightOut, rRow)
				if ent.next == 0 {
					break
				}
				ent = t.entries[ent.next-1]
			}
		}
	}
	return leftOut, rightOut
}

type hyperJoinWorker struct {
	tbl      hyperJoinTable
	leftOut  []uint32
	rightOut []uint32
	entry    func()
}

// HyperJoinResult carries late-materialized matching (leftRowID, rightRowID) pairs.
type HyperJoinResult struct {
	Left  []uint32
	Right []uint32
}

// HyperJoinArena owns reusable, 100% pointer-free slabs for zero-alloc HyperExecJoin.
type HyperJoinArena struct {
	hyperArenaState
	LeftOut      []uint32
	RightOut     []uint32
	leftRadix    hyperRadixBuf
	rightRadix   hyperRadixBuf
	workers      []hyperJoinWorker
	nextPart     atomic.Int32
	directTbl    hyperJoinTable
	runLeftKeys  []int64
	runLeftIDs   []uint32
	runRightKeys []int64
	runRightIDs  []uint32
}

func (a *HyperJoinArena) runJoinWorker(w, parts int, seed uint64, yield *CooperativeYield) {
	wk := &a.workers[w]
	for {
		p := int(a.nextPart.Add(1) - 1)
		if p >= parts {
			return
		}
		lLo, lHi := a.leftRadix.offsets[p], a.leftRadix.offsets[p+1]
		rLo, rHi := a.rightRadix.offsets[p], a.rightRadix.offsets[p+1]
		if lLo == lHi || rLo == rHi {
			a.partSpans[p] = hyperJoinSpan{}
			continue
		}
		if yield != nil {
			yield.Check()
		}
		wk.tbl.build(a.leftRadix.keys[lLo:lHi], a.leftRadix.auxU32[lLo:lHi], seed)
		start := len(wk.leftOut)
		wk.leftOut, wk.rightOut = wk.tbl.probeBatch(a.rightRadix.keys[rLo:rHi], a.rightRadix.auxU32[rLo:rHi], seed, wk.leftOut, wk.rightOut)
		a.partSpans[p] = hyperJoinSpan{worker: int32(w), start: int32(start), count: int32(len(wk.leftOut) - start)}
	}
}

func hyperJoinWorkerEntry(a *HyperJoinArena, w int) {
	a.leftRadix.histRange(a.runLeftKeys, w, a.runWorkers, a.runParts, a.runShift, a.runSeed)
	a.rightRadix.histRange(a.runRightKeys, w, a.runWorkers, a.runParts, a.runShift, a.runSeed)
	a.phaseSync.doneCh <- struct{}{}
	<-a.phaseSync.goCh[w-1]
	a.leftRadix.scatterJoinRange(a.runLeftKeys, a.runLeftIDs, w, a.runWorkers, a.runShift, a.runSeed)
	a.rightRadix.scatterJoinRange(a.runRightKeys, a.runRightIDs, w, a.runWorkers, a.runShift, a.runSeed)
	a.phaseSync.doneCh <- struct{}{}
	<-a.phaseSync.goCh[w-1]
	a.runJoinWorker(w, a.runParts, a.runSeed, a.runYield)
	a.phaseSync.doneCh <- struct{}{}
}

// HyperExecJoin executes an inner equi-join on int64 keys returning
// late-materialized (leftRowID, rightRowID) pairs in deterministic order.
func HyperExecJoin(arena *HyperJoinArena, leftKeys []int64, leftRowIDs []uint32, rightKeys []int64, rightRowIDs []uint32, cfg HyperConfig) (HyperJoinResult, error) {
	if arena == nil {
		arena = &HyperJoinArena{}
	}
	if (leftRowIDs != nil && len(leftRowIDs) != len(leftKeys)) || (rightRowIDs != nil && len(rightRowIDs) != len(rightKeys)) {
		return HyperJoinResult{}, ErrHyperInputMismatch
	}
	if uint64(len(leftKeys)) > math.MaxUint32 || uint64(len(rightKeys)) > math.MaxUint32 {
		return HyperJoinResult{}, ErrHyperRowIDOverflow
	}
	arena.LeftOut, arena.RightOut = arena.LeftOut[:0], arena.RightOut[:0]
	if len(leftKeys) == 0 || len(rightKeys) == 0 {
		arena.LastRadixBits, arena.LastWorkers = 0, 1
		return HyperJoinResult{Left: arena.LeftOut, Right: arena.RightOut}, nil
	}
	maxRows := max(len(leftKeys), len(rightKeys))
	threshold, radixBits, workers, seed := cfg.normalize(maxRows)
	if maxRows <= threshold || radixBits == 0 {
		arena.LastRadixBits, arena.LastWorkers = 0, 1
		if cfg.Yield != nil {
			cfg.Yield.Check()
		}
		arena.directTbl.build(leftKeys, leftRowIDs, seed)
		arena.LeftOut, arena.RightOut = arena.directTbl.probeBatch(rightKeys, rightRowIDs, seed, arena.LeftOut, arena.RightOut)
		return HyperJoinResult{Left: arena.LeftOut, Right: arena.RightOut}, nil
	}
	arena.runPartitioned(leftKeys, leftRowIDs, rightKeys, rightRowIDs, radixBits, workers, seed, cfg.Yield)
	return HyperJoinResult{Left: arena.LeftOut, Right: arena.RightOut}, nil
}

func (a *HyperJoinArena) runPartitioned(leftKeys []int64, leftRowIDs []uint32, rightKeys []int64, rightRowIDs []uint32, radixBits, workers int, seed uint64, yield *CooperativeYield) {
	parts, shift := 1<<radixBits, uint(64-radixBits)
	workers = max(min(workers, parts), 1)
	a.LastRadixBits, a.LastWorkers = radixBits, workers
	a.leftRadix.prepareJoin(len(leftKeys), workers)
	a.rightRadix.prepareJoin(len(rightKeys), workers)
	if workers == 1 {
		a.leftRadix.histRange(leftKeys, 0, 1, parts, shift, seed)
		a.rightRadix.histRange(rightKeys, 0, 1, parts, shift, seed)
		if yield != nil {
			yield.Check()
		}
		a.leftRadix.prefixSum(1, parts)
		a.rightRadix.prefixSum(1, parts)
		a.leftRadix.scatterJoinRange(leftKeys, leftRowIDs, 0, 1, shift, seed)
		a.rightRadix.scatterJoinRange(rightKeys, rightRowIDs, 0, 1, shift, seed)
		leftOut, rightOut, tbl := a.LeftOut[:0], a.RightOut[:0], &a.directTbl
		for p := range parts {
			lLo, lHi := a.leftRadix.offsets[p], a.leftRadix.offsets[p+1]
			rLo, rHi := a.rightRadix.offsets[p], a.rightRadix.offsets[p+1]
			if lLo == lHi || rLo == rHi {
				continue
			}
			if yield != nil {
				yield.Check()
			}
			tbl.build(a.leftRadix.keys[lLo:lHi], a.leftRadix.auxU32[lLo:lHi], seed)
			leftOut, rightOut = tbl.probeBatch(a.rightRadix.keys[rLo:rHi], a.rightRadix.auxU32[rLo:rHi], seed, leftOut, rightOut)
		}
		a.LeftOut, a.RightOut = leftOut, rightOut
		return
	}
	a.workers = hyperEnsureWorkers(a.workers, workers, func(ws []hyperJoinWorker, i int) {
		if ws[i].entry == nil {
			ws[i].entry = func() { hyperJoinWorkerEntry(a, i) }
		}
	})
	for w := range workers {
		a.workers[w].leftOut, a.workers[w].rightOut = a.workers[w].leftOut[:0], a.workers[w].rightOut[:0]
	}
	a.runLeftKeys, a.runLeftIDs, a.runRightKeys, a.runRightIDs = leftKeys, leftRowIDs, rightKeys, rightRowIDs
	a.setRun(parts, workers, shift, seed, yield)
	for w := 1; w < workers; w++ {
		go a.workers[w].entry()
	}
	a.phaseSync.runWave(workers-1, yield,
		func() {
			a.leftRadix.histRange(leftKeys, 0, workers, parts, shift, seed)
			a.rightRadix.histRange(rightKeys, 0, workers, parts, shift, seed)
		},
		func() {
			a.leftRadix.prefixSum(workers, parts)
			a.rightRadix.prefixSum(workers, parts)
		},
		func() {
			a.leftRadix.scatterJoinRange(leftKeys, leftRowIDs, 0, workers, shift, seed)
			a.rightRadix.scatterJoinRange(rightKeys, rightRowIDs, 0, workers, shift, seed)
		},
		func() { a.nextPart.Store(0) },
		func() { a.runJoinWorker(0, parts, seed, yield) },
	)
	a.runLeftKeys, a.runLeftIDs, a.runRightKeys, a.runRightIDs, a.runYield = nil, nil, nil, nil, nil
	if yield != nil {
		yield.Check()
	}
	total := hyperTotalSpans(&a.partSpans, parts)
	if total == 0 {
		return
	}
	a.LeftOut, a.RightOut = hyperGrowSlice(a.LeftOut, total), hyperGrowSlice(a.RightOut, total)
	pos := 0
	for p := range parts {
		if sp := a.partSpans[p]; sp.count > 0 {
			wk := &a.workers[sp.worker]
			copy(a.LeftOut[pos:], wk.leftOut[sp.start:sp.start+sp.count])
			pos += copy(a.RightOut[pos:], wk.rightOut[sp.start:sp.start+sp.count])
		}
	}
}
