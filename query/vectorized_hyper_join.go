package query

import (
	"math"
	"math/bits"
	"sync/atomic"
)

// ============================================================================
// Join Engine (8-way SWAR directory + duplicate chains + late-mat []uint32)
// ============================================================================

// hyperJoinSpan records the output slice of one partition inside its owning
// worker's local late-materialized output buffers.
type hyperJoinSpan struct {
	worker int32
	start  int32
	count  int32
}

// hyperJoinEntry packs key, rowID, and duplicate chain link into a single
// 16-byte pointer-free (noscan) record so probe verification hits 1 cache line.
type hyperJoinEntry struct {
	key   int64
	rowID uint32
	next  uint32 // 1-based next duplicate entry, 0 == end
}

// hyperJoinTable is a worker-private, 100% pointer-free (noscan) 8-way SWAR
// hash multimap storing unique build keys in the directory and duplicate rowIDs
// linked via 1-based chains (`0` == end).
type hyperJoinTable struct {
	ctrls     []uint64 // len == numGroups (8 tags/word, 0x80 == empty)
	slots     []uint32 // len == numGroups * 8 (1-based head entry index, 0 == empty)
	groupMask uint64
	hasDup    bool

	// Packed 100% noscan entry array (index = entryID-1).
	entries []hyperJoinEntry
}

func (t *hyperJoinTable) build(buildKeys []int64, buildRowIDs []uint32, seed uint64) {
	n := len(buildKeys)
	numGroups := hyperNextGroupCount(n)
	totalSlots := numGroups * hyperGroupWidth

	t.ctrls = hyperGrowSlice(t.ctrls, numGroups)
	for i := range t.ctrls {
		t.ctrls[i] = hyperCtrlEmpty
	}
	t.slots = hyperGrowSlice(t.slots, totalSlots)
	clear(t.slots)
	t.groupMask = uint64(numGroups - 1)
	t.hasDup = false

	t.entries = hyperGrowSlice(t.entries, n)
	if n == 0 {
		return
	}

	ctrls := t.ctrls
	slots := t.slots
	gMask := t.groupMask
	entries := t.entries
	_ = ctrls[gMask]
	_ = slots[int(gMask)*hyperGroupWidth+hyperGroupWidth-1]
	if buildRowIDs != nil {
		_ = buildRowIDs[n-1]
	}

	// Insert back-to-front so duplicate chains read forward in ascending input order.
	hasDup := false
	for i := n - 1; i >= 0; i-- {
		k := buildKeys[i]
		rid := uint32(i)
		if buildRowIDs != nil {
			rid = buildRowIDs[i]
		}
		h := hyperHashInt64(k, seed)
		tag := uint8((h >> 32) & 0x7f)
		g := h & gMask

		for {
			cw := ctrls[g]
			// 1) Check existing slots matching tag for duplicate-key coalescing.
			m := hyperMatchTag8(cw, tag)
			slotBase := int(g * hyperGroupWidth)
			for m != 0 {
				lane := bits.TrailingZeros64(m) >> 3
				m &= m - 1
				sIdx := slotBase + lane
				head := slots[sIdx]
				if entries[head-1].key == k {
					// Coalesce duplicate key onto existing chain head.
					entries[i] = hyperJoinEntry{key: k, rowID: rid, next: head}
					slots[sIdx] = uint32(i + 1)
					hasDup = true
					goto inserted
				}
			}
			// 2) No match in this group; insert into first empty lane if present.
			if emp := cw & hyperCtrlEmpty; emp != 0 {
				lane := bits.TrailingZeros64(emp) >> 3
				shift := uint(lane * 8)
				ctrls[g] = (cw &^ (uint64(0xff) << shift)) | (uint64(tag) << shift)
				slots[slotBase+lane] = uint32(i + 1)
				entries[i] = hyperJoinEntry{key: k, rowID: rid}
				goto inserted
			}
			g = (g + 1) & gMask
		}
	inserted:
	}
	t.hasDup = hasDup
}

func hyperGrowOutPair(leftOut, rightOut []uint32, need int) ([]uint32, []uint32) {
	if cap(leftOut) < need {
		newCap := max(cap(leftOut)*2, need)
		nextL := make([]uint32, len(leftOut), newCap)
		copy(nextL, leftOut)
		leftOut = nextL
	}
	if cap(rightOut) < need {
		newCap := max(cap(rightOut)*2, need)
		nextR := make([]uint32, len(rightOut), newCap)
		copy(nextR, rightOut)
		rightOut = nextR
	}
	return leftOut, rightOut
}

// probeBatch appends late-materialized matching (leftRowID, rightRowID) pairs
// using register-resident hashing + 8-way SWAR tag filtering. Zero heap
// allocations warm.
func (t *hyperJoinTable) probeBatch(
	probeKeys []int64,
	probeRowIDs []uint32,
	seed uint64,
	leftOut []uint32,
	rightOut []uint32,
) ([]uint32, []uint32) {
	n := len(probeKeys)
	if n == 0 || len(t.entries) == 0 {
		return leftOut, rightOut
	}
	ctrls := t.ctrls
	slots := t.slots
	gMask := t.groupMask
	entries := t.entries
	_ = ctrls[gMask]
	_ = slots[int(gMask)*hyperGroupWidth+hyperGroupWidth-1]

	if !t.hasDup {
		// Unique build keys emit at most 1 match per probe row: reserve per
		// 64-row chunk and store directly without per-match append checks.
		outN := len(leftOut)
		for base := 0; base < n; base += hyperProbeBatchSize {
			end := base + hyperProbeBatchSize
			if end > n {
				end = n
			}
			chunk := probeKeys[base:end]
			need := outN + len(chunk)
			if cap(leftOut) < need || cap(rightOut) < need {
				leftOut, rightOut = hyperGrowOutPair(leftOut[:outN], rightOut[:outN], need)
			}
			leftOut = leftOut[:need]
			rightOut = rightOut[:need]
			if probeRowIDs == nil {
				for i, k := range chunk {
					h := hyperHashInt64(k, seed)
					tag := uint8((h >> 32) & 0x7f)
					g := h & gMask
					for {
						cw := ctrls[g]
						m := hyperMatchTag8(cw, tag)
						slotBase := int(g * hyperGroupWidth)
						for m != 0 {
							lane := bits.TrailingZeros64(m) >> 3
							m &= m - 1
							ent := entries[slots[slotBase+lane]-1]
							if ent.key == k {
								leftOut[outN] = ent.rowID
								rightOut[outN] = uint32(base + i)
								outN++
								goto doneUniqueNil
							}
						}
						if cw&hyperCtrlEmpty != 0 {
							break
						}
						g = (g + 1) & gMask
					}
				doneUniqueNil:
				}
			} else {
				srcR := probeRowIDs[base:end]
				for i, k := range chunk {
					h := hyperHashInt64(k, seed)
					tag := uint8((h >> 32) & 0x7f)
					g := h & gMask
					for {
						cw := ctrls[g]
						m := hyperMatchTag8(cw, tag)
						slotBase := int(g * hyperGroupWidth)
						for m != 0 {
							lane := bits.TrailingZeros64(m) >> 3
							m &= m - 1
							ent := entries[slots[slotBase+lane]-1]
							if ent.key == k {
								leftOut[outN] = ent.rowID
								rightOut[outN] = srcR[i]
								outN++
								goto doneUniqueIDs
							}
						}
						if cw&hyperCtrlEmpty != 0 {
							break
						}
						g = (g + 1) & gMask
					}
				doneUniqueIDs:
				}
			}
		}
		return leftOut[:outN], rightOut[:outN]
	}

	if probeRowIDs != nil {
		_ = probeRowIDs[n-1]
	}
	for i, k := range probeKeys {
		rRow := uint32(i)
		if probeRowIDs != nil {
			rRow = probeRowIDs[i]
		}
		h := hyperHashInt64(k, seed)
		tag := uint8((h >> 32) & 0x7f)
		g := h & gMask
		for {
			cw := ctrls[g]
			m := hyperMatchTag8(cw, tag)
			slotBase := int(g * hyperGroupWidth)
			for m != 0 {
				lane := bits.TrailingZeros64(m) >> 3
				m &= m - 1
				head := slots[slotBase+lane]
				ent := entries[head-1]
				if ent.key == k {
					for {
						leftOut = append(leftOut, ent.rowID)
						rightOut = append(rightOut, rRow)
						if ent.next == 0 {
							break
						}
						ent = entries[ent.next-1]
					}
					goto doneDupProbe
				}
			}
			if cw&hyperCtrlEmpty != 0 {
				break
			}
			g = (g + 1) & gMask
		}
	doneDupProbe:
	}
	return leftOut, rightOut
}

// hyperJoinWorker holds reusable per-worker state for morsel-parallel join.
type hyperJoinWorker struct {
	tbl      hyperJoinTable
	leftOut  []uint32
	rightOut []uint32
	entry    func()
}

// HyperJoinResult carries late-materialized matching (leftRowID, rightRowID)
// pairs aliasing HyperJoinArena's flat noscan buffers.
type HyperJoinResult struct {
	Left  []uint32
	Right []uint32
}

// HyperJoinArena owns all reusable, 100% pointer-free (noscan) slabs for
// repeated zero-allocation HyperExecJoin executions. Not safe for concurrent
// calls on the same arena instance.
type HyperJoinArena struct {
	// Late-materialized output buffers.
	LeftOut  []uint32
	RightOut []uint32

	// Radix partitioning buffers (used only when cardinality > RadixThreshold).
	leftRadix  hyperRadixBuf
	rightRadix hyperRadixBuf

	// Per-worker private tables and local output buffers.
	workers   []hyperJoinWorker
	partSpans [hyperMaxPartitions]hyperJoinSpan
	nextPart  atomic.Int32
	// Single-thread / direct path table.
	directTbl hyperJoinTable
	phaseSync hyperPhaseSync

	// Transient run inputs shared across the single worker wave (read-only after launch).
	runLeftKeys  []int64
	runLeftIDs   []uint32
	runRightKeys []int64
	runRightIDs  []uint32
	runParts     int
	runWorkers   int
	runShift     uint
	runSeed      uint64
	runYield     *CooperativeYield

	// Telemetry from the last execution.
	LastRadixBits int
	LastWorkers   int
}

func (a *HyperJoinArena) ensureWorkers(w int) {
	if cap(a.workers) < w {
		next := make([]hyperJoinWorker, w)
		copy(next, a.workers)
		a.workers = next
	} else {
		a.workers = a.workers[:w]
	}
	for i := 1; i < w; i++ {
		if a.workers[i].entry == nil {
			idx := i
			a.workers[i].entry = func() { hyperJoinWorkerEntry(a, idx) }
		}
	}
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
		wk.leftOut, wk.rightOut = wk.tbl.probeBatch(
			a.rightRadix.keys[rLo:rHi],
			a.rightRadix.auxU32[rLo:rHi],
			seed,
			wk.leftOut,
			wk.rightOut,
		)
		a.partSpans[p] = hyperJoinSpan{
			worker: int32(w),
			start:  int32(start),
			count:  int32(len(wk.leftOut) - start),
		}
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
// late-materialized (leftRowID, rightRowID) []uint32 pairs in deterministic
// order with 0 B/op, 0 allocs/op warm.
//
// Pass nil for leftRowIDs/rightRowIDs to use implicit 0..len-1 row IDs.
func HyperExecJoin(
	arena *HyperJoinArena,
	leftKeys []int64,
	leftRowIDs []uint32,
	rightKeys []int64,
	rightRowIDs []uint32,
	cfg HyperConfig,
) (HyperJoinResult, error) {
	if arena == nil {
		arena = &HyperJoinArena{}
	}
	if leftRowIDs != nil && len(leftRowIDs) != len(leftKeys) {
		return HyperJoinResult{}, ErrHyperInputMismatch
	}
	if rightRowIDs != nil && len(rightRowIDs) != len(rightKeys) {
		return HyperJoinResult{}, ErrHyperInputMismatch
	}
	if uint64(len(leftKeys)) > math.MaxUint32 || uint64(len(rightKeys)) > math.MaxUint32 {
		return HyperJoinResult{}, ErrHyperRowIDOverflow
	}
	arena.LeftOut = arena.LeftOut[:0]
	arena.RightOut = arena.RightOut[:0]
	if len(leftKeys) == 0 || len(rightKeys) == 0 {
		arena.LastRadixBits = 0
		arena.LastWorkers = 1
		return HyperJoinResult{Left: arena.LeftOut, Right: arena.RightOut}, nil
	}

	maxRows := max(len(leftKeys), len(rightKeys))
	threshold, radixBits, workers, seed := cfg.normalize(maxRows)

	// Fast L1/L2 direct path (zero radix scatter overhead).
	if maxRows <= threshold || radixBits == 0 {
		arena.LastRadixBits = 0
		arena.LastWorkers = 1
		if cfg.Yield != nil {
			cfg.Yield.Check()
		}
		arena.directTbl.build(leftKeys, leftRowIDs, seed)
		arena.LeftOut, arena.RightOut = arena.directTbl.probeBatch(
			rightKeys, rightRowIDs, seed, arena.LeftOut, arena.RightOut,
		)
		return HyperJoinResult{Left: arena.LeftOut, Right: arena.RightOut}, nil
	}

	arena.runPartitioned(leftKeys, leftRowIDs, rightKeys, rightRowIDs, radixBits, workers, seed, cfg.Yield)
	return HyperJoinResult{Left: arena.LeftOut, Right: arena.RightOut}, nil
}

func (arena *HyperJoinArena) runPartitioned(
	leftKeys []int64, leftRowIDs []uint32,
	rightKeys []int64, rightRowIDs []uint32,
	radixBits, workers int, seed uint64, yield *CooperativeYield,
) {
	// Cache-conscious radix-partitioned morsel-parallel path.
	parts := 1 << radixBits
	shift := uint(64 - radixBits)
	if workers > parts {
		workers = parts
	}
	if workers < 1 {
		workers = 1
	}
	arena.LastRadixBits = radixBits
	arena.LastWorkers = workers

	arena.leftRadix.prepareJoin(len(leftKeys), workers)
	arena.rightRadix.prepareJoin(len(rightKeys), workers)

	if workers == 1 {
		arena.leftRadix.histRange(leftKeys, 0, 1, parts, shift, seed)
		arena.rightRadix.histRange(rightKeys, 0, 1, parts, shift, seed)
		if yield != nil {
			yield.Check()
		}
		arena.leftRadix.prefixSum(1, parts)
		arena.rightRadix.prefixSum(1, parts)
		arena.leftRadix.scatterJoinRange(leftKeys, leftRowIDs, 0, 1, shift, seed)
		arena.rightRadix.scatterJoinRange(rightKeys, rightRowIDs, 0, 1, shift, seed)
		if yield != nil {
			yield.Check()
		}
		// Single-worker path writes matching pairs straight into arena outputs.
		leftOut := arena.LeftOut[:0]
		rightOut := arena.RightOut[:0]
		tbl := &arena.directTbl
		for p := range parts {
			lLo, lHi := arena.leftRadix.offsets[p], arena.leftRadix.offsets[p+1]
			rLo, rHi := arena.rightRadix.offsets[p], arena.rightRadix.offsets[p+1]
			if lLo == lHi || rLo == rHi {
				continue
			}
			if yield != nil {
				yield.Check()
			}
			tbl.build(arena.leftRadix.keys[lLo:lHi], arena.leftRadix.auxU32[lLo:lHi], seed)
			leftOut, rightOut = tbl.probeBatch(
				arena.rightRadix.keys[rLo:rHi],
				arena.rightRadix.auxU32[rLo:rHi],
				seed,
				leftOut,
				rightOut,
			)
		}
		arena.LeftOut = leftOut
		arena.RightOut = rightOut
		return
	}

	sub := workers - 1
	arena.ensureWorkers(workers)
	for w := range workers {
		arena.workers[w].leftOut = arena.workers[w].leftOut[:0]
		arena.workers[w].rightOut = arena.workers[w].rightOut[:0]
	}
	arena.phaseSync.ensure(sub)
	arena.runLeftKeys = leftKeys
	arena.runLeftIDs = leftRowIDs
	arena.runRightKeys = rightKeys
	arena.runRightIDs = rightRowIDs
	arena.runParts = parts
	arena.runWorkers = workers
	arena.runShift = shift
	arena.runSeed = seed
	arena.runYield = yield

	for w := 1; w < workers; w++ {
		go arena.workers[w].entry()
	}
	arena.leftRadix.histRange(leftKeys, 0, workers, parts, shift, seed)
	arena.rightRadix.histRange(rightKeys, 0, workers, parts, shift, seed)
	arena.phaseSync.await(sub)

	if yield != nil {
		yield.Check()
	}
	arena.leftRadix.prefixSum(workers, parts)
	arena.rightRadix.prefixSum(workers, parts)
	arena.phaseSync.release(sub)

	arena.leftRadix.scatterJoinRange(leftKeys, leftRowIDs, 0, workers, shift, seed)
	arena.rightRadix.scatterJoinRange(rightKeys, rightRowIDs, 0, workers, shift, seed)
	arena.phaseSync.await(sub)

	if yield != nil {
		yield.Check()
	}
	arena.nextPart.Store(0)
	arena.phaseSync.release(sub)

	arena.runJoinWorker(0, parts, seed, yield)
	arena.phaseSync.await(sub)
	arena.runLeftKeys = nil
	arena.runLeftIDs = nil
	arena.runRightKeys = nil
	arena.runRightIDs = nil
	arena.runYield = nil
	if yield != nil {
		yield.Check()
	}

	// Deterministic O(total) merge in ascending partition order (0 allocs warm).
	total := 0
	for p := range parts {
		total += int(arena.partSpans[p].count)
	}
	if total == 0 {
		return
	}
	arena.LeftOut = hyperGrowSlice(arena.LeftOut, total)
	arena.RightOut = hyperGrowSlice(arena.RightOut, total)
	pos := 0
	for p := range parts {
		sp := arena.partSpans[p]
		if sp.count == 0 {
			continue
		}
		wk := &arena.workers[sp.worker]
		s, e := int(sp.start), int(sp.start+sp.count)
		copy(arena.LeftOut[pos:], wk.leftOut[s:e])
		copy(arena.RightOut[pos:], wk.rightOut[s:e])
		pos += int(sp.count)
	}
}
