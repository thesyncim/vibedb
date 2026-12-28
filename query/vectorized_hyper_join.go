package query

import (
	"math"
	"math/bits"
	"sync"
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

// hyperJoinTable is a worker-private, 100% pointer-free (noscan) 8-way SWAR
// hash multimap storing unique build keys in the directory and duplicate rowIDs
// linked via 1-based chains (`0` == end).
type hyperJoinTable struct {
	ctrls     []uint64 // len == numGroups (8 tags/word, 0x80 == empty)
	slots     []uint32 // len == numGroups * 8 (1-based head entry index, 0 == empty)
	groupMask uint64

	// Parallel 100% noscan entry arrays (index = entryID-1).
	keys   []int64
	rowIDs []uint32
	next   []uint32 // 1-based next duplicate entry, 0 == end

	// Batch probe scratch (zero allocs warm).
	batchHashes [hyperProbeBatchSize]uint64
	batchTags   [hyperProbeBatchSize]uint8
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

	t.keys = hyperGrowSlice(t.keys, n)
	t.rowIDs = hyperGrowSlice(t.rowIDs, n)
	t.next = hyperGrowSlice(t.next, n)

	ctrls := t.ctrls
	slots := t.slots
	gMask := t.groupMask
	entKeys := t.keys
	entRows := t.rowIDs
	entNext := t.next

	// Insert back-to-front so duplicate chains read forward in ascending input order.
	for i := n - 1; i >= 0; i-- {
		k := buildKeys[i]
		rid := uint32(i)
		if buildRowIDs != nil {
			rid = buildRowIDs[i]
		}
		entKeys[i] = k
		entRows[i] = rid

		h := hyperHashInt64(k, seed)
		tag := uint8((h >> 32) & 0x7f)
		g := h & gMask

		for {
			cw := ctrls[g]
			// 1) Check existing slots matching tag for duplicate-key coalescing.
			m := hyperMatchTag8(cw, tag)
			for m != 0 {
				lane := bits.TrailingZeros64(m) >> 3
				m &= m - 1
				sIdx := int(g*hyperGroupWidth) + lane
				head := slots[sIdx]
				if entKeys[head-1] == k {
					// Coalesce duplicate key onto existing chain head.
					entNext[i] = head
					slots[sIdx] = uint32(i + 1)
					goto inserted
				}
			}
			// 2) No match in this group; insert into first empty lane if present.
			if emp := cw & hyperCtrlEmpty; emp != 0 {
				lane := bits.TrailingZeros64(emp) >> 3
				shift := uint(lane * 8)
				ctrls[g] = (cw &^ (uint64(0xff) << shift)) | (uint64(tag) << shift)
				slots[int(g*hyperGroupWidth)+lane] = uint32(i + 1)
				entNext[i] = 0
				goto inserted
			}
			g = (g + 1) & gMask
		}
	inserted:
	}
}

// probeBatch appends late-materialized matching (leftRowID, rightRowID) pairs
// using batched hashing + 8-way SWAR tag filtering. Zero heap allocations warm.
func (t *hyperJoinTable) probeBatch(
	probeKeys []int64,
	probeRowIDs []uint32,
	seed uint64,
	leftOut []uint32,
	rightOut []uint32,
) ([]uint32, []uint32) {
	n := len(probeKeys)
	if n == 0 || len(t.keys) == 0 {
		return leftOut, rightOut
	}
	ctrls := t.ctrls
	slots := t.slots
	gMask := t.groupMask
	entKeys := t.keys
	entRows := t.rowIDs
	entNext := t.next
	hashes := &t.batchHashes
	tags := &t.batchTags

	for base := 0; base < n; base += hyperProbeBatchSize {
		end := base + hyperProbeBatchSize
		if end > n {
			end = n
		}
		chunk := probeKeys[base:end]
		for i, k := range chunk {
			h := hyperHashInt64(k, seed)
			hashes[i] = h
			tags[i] = uint8((h >> 32) & 0x7f)
		}
		for i, k := range chunk {
			rRow := uint32(base + i)
			if probeRowIDs != nil {
				rRow = probeRowIDs[base+i]
			}
			tag := tags[i]
			g := hashes[i] & gMask
			for {
				cw := ctrls[g]
				m := hyperMatchTag8(cw, tag)
				for m != 0 {
					lane := bits.TrailingZeros64(m) >> 3
					m &= m - 1
					head := slots[int(g*hyperGroupWidth)+lane]
					if entKeys[head-1] == k {
						for e := head; e != 0; e = entNext[e-1] {
							leftOut = append(leftOut, entRows[e-1])
							rightOut = append(rightOut, rRow)
						}
						goto doneProbe
					}
				}
				if cw&hyperCtrlEmpty != 0 {
					break
				}
				g = (g + 1) & gMask
			}
		doneProbe:
		}
	}
	return leftOut, rightOut
}

// hyperJoinWorker holds reusable per-worker state for morsel-parallel join.
type hyperJoinWorker struct {
	tbl      hyperJoinTable
	leftOut  []uint32
	rightOut []uint32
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

func (a *HyperJoinArena) runJoinParallel(parts, workers int, seed uint64, yield *CooperativeYield) {
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(w int) {
			defer wg.Done()
			a.runJoinWorker(w, parts, seed, yield)
		}(w)
	}
	wg.Wait()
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
	if workers > parts {
		workers = parts
	}
	arena.LastRadixBits = radixBits
	arena.LastWorkers = workers

	arena.leftRadix.partitionJoin(leftKeys, leftRowIDs, radixBits, workers, seed, yield)
	if yield != nil {
		yield.Check()
	}
	arena.rightRadix.partitionJoin(rightKeys, rightRowIDs, radixBits, workers, seed, yield)
	if yield != nil {
		yield.Check()
	}

	arena.ensureWorkers(workers)
	for w := range workers {
		arena.workers[w].leftOut = arena.workers[w].leftOut[:0]
		arena.workers[w].rightOut = arena.workers[w].rightOut[:0]
	}

	arena.nextPart.Store(0)
	if workers == 1 {
		arena.runJoinWorker(0, parts, seed, yield)
	} else {
		arena.runJoinParallel(parts, workers, seed, yield)
	}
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
