package query

import (
	"math/bits"
	"sync"
	"sync/atomic"
)

// ============================================================================
// High-Cardinality GROUP BY Engine (SUM / COUNT / MIN / MAX)
// ============================================================================

// HyperAggGroup is a compact, 100% pointer-free (noscan) 40-byte aggregate
// state holding exact COUNT, SUM, MIN, and MAX for one distinct int64 key.
type HyperAggGroup struct {
	Key   int64
	Sum   int64
	Min   int64
	Max   int64
	Count uint64
}

// hyperAggTable is a worker-private, 100% pointer-free (noscan) 8-way SWAR
// open-addressed aggregation table. Keeping Key/Sum/Min/Max/Count inline in
// one 40-byte record turns every group update into a single cache-line hit.
type hyperAggTable struct {
	ctrls     []uint64 // len == numGroups (8 tags/word, 0x80 == empty)
	slots     []uint32 // len == numGroups * 8 (1-based group index, 0 == empty)
	groupMask uint64
	groups    []HyperAggGroup
	limit     int // max groups before resize (75% load)
}

func (t *hyperAggTable) reset(distinctEst int) {
	numGroups := hyperNextGroupCount(distinctEst)
	totalSlots := numGroups * hyperGroupWidth
	t.ctrls = hyperGrowSlice(t.ctrls, numGroups)
	for i := range t.ctrls {
		t.ctrls[i] = hyperCtrlEmpty
	}
	t.slots = hyperGrowSlice(t.slots, totalSlots)
	clear(t.slots)
	t.groupMask = uint64(numGroups - 1)
	t.limit = (totalSlots * hyperMaxLoadNum) / hyperMaxLoadDen
	if t.limit < 1 {
		t.limit = 1
	}
	if cap(t.groups) < distinctEst {
		t.groups = make([]HyperAggGroup, 0, distinctEst)
	} else {
		t.groups = t.groups[:0]
	}
}

func (t *hyperAggTable) grow(seed uint64) {
	newGroups := len(t.ctrls) * 2
	if newGroups < 1 {
		newGroups = 1
	}
	totalSlots := newGroups * hyperGroupWidth
	t.ctrls = hyperGrowSlice(t.ctrls, newGroups)
	for i := range t.ctrls {
		t.ctrls[i] = hyperCtrlEmpty
	}
	t.slots = hyperGrowSlice(t.slots, totalSlots)
	clear(t.slots)
	t.groupMask = uint64(newGroups - 1)
	t.limit = (totalSlots * hyperMaxLoadNum) / hyperMaxLoadDen

	ctrls := t.ctrls
	slots := t.slots
	gMask := t.groupMask
	groups := t.groups
	for i := range groups {
		h := hyperHashInt64(groups[i].Key, seed)
		tag := uint8((h >> 32) & 0x7f)
		g := h & gMask
		for {
			cw := ctrls[g]
			if emp := cw & hyperCtrlEmpty; emp != 0 {
				lane := bits.TrailingZeros64(emp) >> 3
				shift := uint(lane * 8)
				ctrls[g] = (cw &^ (uint64(0xff) << shift)) | (uint64(tag) << shift)
				slots[int(g*hyperGroupWidth)+lane] = uint32(i + 1)
				break
			}
			g = (g + 1) & gMask
		}
	}
}

// aggregate accumulates (keys, vals) into t with 0 B/op, 0 allocs/op warm.
func (t *hyperAggTable) aggregate(keys []int64, vals []int64, seed uint64, distinctHint int) {
	n := len(keys)
	if n == 0 {
		return
	}
	vals = vals[:n]
	// Estimate initial table size from caller hint (capped at n) when known,
	// falling back to n so unique workloads avoid extra rehashes.
	est := n
	if distinctHint > 0 && distinctHint < est {
		est = distinctHint
	}
	if est < 16 {
		est = 16
	}
	t.reset(est)

	ctrls := t.ctrls
	slots := t.slots
	groups := t.groups
	gMask := t.groupMask

	for i, k := range keys {
		v := vals[i]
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
				idx := slots[slotBase+lane]
				grp := &groups[idx-1]
				if grp.Key == k {
					grp.Count++
					grp.Sum += v
					grp.Min = min(grp.Min, v)
					grp.Max = max(grp.Max, v)
					goto nextRow
				}
			}
			if emp := cw & hyperCtrlEmpty; emp != 0 {
				if len(groups) >= t.limit {
					t.groups = groups
					t.grow(seed)
					ctrls = t.ctrls
					slots = t.slots
					groups = t.groups
					gMask = t.groupMask
					g = h & gMask
					continue
				}
				lane := bits.TrailingZeros64(emp) >> 3
				shift := uint(lane * 8)
				ctrls[g] = (cw &^ (uint64(0xff) << shift)) | (uint64(tag) << shift)
				newIdx := len(groups)
				groups = append(groups, HyperAggGroup{
					Key:   k,
					Sum:   v,
					Min:   v,
					Max:   v,
					Count: 1,
				})
				slots[slotBase+lane] = uint32(newIdx + 1)
				goto nextRow
			}
			g = (g + 1) & gMask
		}
	nextRow:
	}
	t.groups = groups
}

type hyperAggSpan struct {
	worker int32
	start  int32
	count  int32
}

type hyperAggWorker struct {
	tbl    hyperAggTable
	groups []HyperAggGroup
}

// HyperAggArena owns all reusable, 100% pointer-free (noscan) slabs for
// repeated zero-allocation HyperExecAgg executions. Not safe for concurrent
// calls on the same arena instance.
type HyperAggArena struct {
	// Finalized exact groups (one entry per distinct key).
	Groups []HyperAggGroup

	radix     hyperRadixBuf
	workers   []hyperAggWorker
	partSpans [hyperMaxPartitions]hyperAggSpan
	nextPart  atomic.Int32
	directTbl hyperAggTable

	LastRadixBits int
	LastWorkers   int
}

func (a *HyperAggArena) ensureWorkers(w int) {
	if cap(a.workers) < w {
		next := make([]hyperAggWorker, w)
		copy(next, a.workers)
		a.workers = next
	} else {
		a.workers = a.workers[:w]
	}
}

func (a *HyperAggArena) runAggWorker(w, parts int, seed uint64, yield *CooperativeYield) {
	wk := &a.workers[w]
	estHint := 0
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
			estHint = got + got>>2
		}
		start := len(wk.groups)
		wk.groups = append(wk.groups, wk.tbl.groups...)
		a.partSpans[p] = hyperAggSpan{
			worker: int32(w),
			start:  int32(start),
			count:  int32(len(wk.tbl.groups)),
		}
	}
}

func (a *HyperAggArena) runAggParallel(parts, workers int, seed uint64, yield *CooperativeYield) {
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(w int) {
			defer wg.Done()
			a.runAggWorker(w, parts, seed, yield)
		}(w)
	}
	wg.Wait()
}

// HyperExecAgg executes high-cardinality GROUP BY (COUNT, SUM, MIN, MAX) on
// parallel (keys, vals) int64 columns using L1/L2 8-way SWAR aggregation and
// automatic cache-conscious radix partitioning. Zero unsafe, 0 B/op and
// 0 allocs/op warm.
func HyperExecAgg(
	arena *HyperAggArena,
	keys []int64,
	vals []int64,
	cfg HyperConfig,
) ([]HyperAggGroup, error) {
	if arena == nil {
		arena = &HyperAggArena{}
	}
	if len(keys) != len(vals) {
		return nil, ErrHyperInputMismatch
	}
	arena.Groups = arena.Groups[:0]
	n := len(keys)
	if n == 0 {
		arena.LastRadixBits = 0
		arena.LastWorkers = 1
		return arena.Groups, nil
	}

	threshold, radixBits, workers, seed := cfg.normalize(n)

	// Fast L1/L2 direct path (zero radix scatter overhead).
	if n <= threshold || radixBits == 0 {
		arena.LastRadixBits = 0
		arena.LastWorkers = 1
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

func (arena *HyperAggArena) runPartitioned(keys, vals []int64, radixBits, workers int, seed uint64, yield *CooperativeYield) {
	// Cache-conscious radix-partitioned morsel-parallel path.
	// Every occurrence of a key lands in the exact same partition p, so each
	// worker produces FINAL exact groups with zero global merge hash table.
	parts := 1 << radixBits
	if workers > parts {
		workers = parts
	}
	arena.LastRadixBits = radixBits
	arena.LastWorkers = workers

	arena.radix.partitionAgg(keys, vals, radixBits, workers, seed, yield)
	if yield != nil {
		yield.Check()
	}
	arena.ensureWorkers(workers)
	for w := range workers {
		arena.workers[w].groups = arena.workers[w].groups[:0]
	}

	arena.nextPart.Store(0)
	if workers == 1 {
		arena.runAggWorker(0, parts, seed, yield)
	} else {
		arena.runAggParallel(parts, workers, seed, yield)
	}
	if yield != nil {
		yield.Check()
	}

	// Deterministic O(groups) concatenation in ascending partition order (zero rehash).
	total := 0
	for p := range parts {
		total += int(arena.partSpans[p].count)
	}
	arena.Groups = hyperGrowSlice(arena.Groups, total)
	pos := 0
	for p := range parts {
		sp := arena.partSpans[p]
		if sp.count == 0 {
			continue
		}
		wk := &arena.workers[sp.worker]
		s, e := int(sp.start), int(sp.start+sp.count)
		copy(arena.Groups[pos:], wk.groups[s:e])
		pos += int(sp.count)
	}
}
