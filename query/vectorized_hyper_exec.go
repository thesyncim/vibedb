package query

import (
	"errors"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/cores"
)

// HyperExec implements an L1/L2-resident, radix-partitioned, morsel-parallel
// vectorized hash join and high-cardinality GROUP BY engine in pure Go (zero
// unsafe, 100% pointer-free noscan flat slabs, 0 B/op and 0 allocs/op warm).
//
// Hash directory design:
//   - Packed 8-slot control word (`uint64`): empty = 0x80, occupied = 7-bit tag
//     in [0x00..0x7f]. A single borrow-free SWAR sequence checks all 8 lanes in
//     parallel (zero multiply, zero unsafe).
//   - Independent 3-way hash bit split (fast Wyhash-style bits.Mul64 mix):
//     partition = h >> (64 - radixBits)   (top bits)
//     group     = h & groupMask           (lowest bits)
//     tag       = (h >> 32) & 0x7f        (middle bits)
//   - Directory stores 1-based entry indices (`0` == empty), so resetting a
//     table is a single `clear(slots)` + `0x80` fill of `ctrls`.
const (
	hyperGroupWidth = 8
	hyperCtrlEmpty  = uint64(0x8080808080808080)
	hyperSWAROnes   = uint64(0x0101010101010101)
	hyperSWARLows   = uint64(0x7f7f7f7f7f7f7f7f)
	hyperMaxLoadNum = 3 // 3/4 = 75% max load (6/8 slots per group)
	hyperMaxLoadDen = 4

	hyperDefaultSeed           = uint64(0xa0761d6478bd642f)
	hyperHashK1                = uint64(0xe7037ed1a0b428db)
	hyperDefaultRadixThreshold = 32_768
	hyperMaxRadixBits          = 8 // up to 256 partitions
	hyperMaxPartitions         = 1 << hyperMaxRadixBits
	hyperProbeBatchSize        = 64
)

// ErrHyperInputMismatch is returned when parallel input slices have different lengths.
var ErrHyperInputMismatch = errors.New("query: hyper exec input slice length mismatch")

// ErrHyperRowIDOverflow is returned when an input exceeds uint32 row addressing.
var ErrHyperRowIDOverflow = errors.New("query: hyper exec input exceeds uint32 row ID range")

// HyperConfig controls automatic radix partitioning and morsel parallelism.
type HyperConfig struct {
	// RadixThreshold is the row count above which HyperExec enables cache-conscious
	// radix partitioning (0 defaults to hyperDefaultRadixThreshold = 32,768).
	RadixThreshold int
	// RadixBits overrides partition count as 1<<RadixBits (0 = auto-select
	// based on input size: 64 for <=256k, 128 for <=2M, 256 for >2M).
	RadixBits int
	// Workers sets the parallel morsel worker count (0 defaults to
	// min(runtime.GOMAXPROCS(0), 8); 1 forces single-threaded execution).
	Workers int
	// Seed optionally overrides the hash seed (0 defaults to hyperDefaultSeed).
	Seed uint64
}

func (c HyperConfig) normalize(totalRows int) (threshold, radixBits, workers int, seed uint64) {
	threshold = c.RadixThreshold
	if threshold <= 0 {
		threshold = hyperDefaultRadixThreshold
	}
	seed = c.Seed
	if seed == 0 {
		seed = hyperDefaultSeed
	}
	radixBits = c.RadixBits
	if radixBits < 0 {
		radixBits = 0
	}
	if radixBits > hyperMaxRadixBits {
		radixBits = hyperMaxRadixBits
	}
	if radixBits == 0 && totalRows > threshold {
		switch {
		case totalRows <= 262_144:
			radixBits = 6 // 64 partitions (<=4k keys/part, L1/L2 resident)
		case totalRows <= 2_097_152:
			radixBits = 7 // 128 partitions
		default:
			radixBits = 8 // 256 partitions
		}
	}
	workers = c.Workers
	if workers <= 0 {
		workers = cores.Count()
		if workers > 8 {
			workers = 8
		}
		if workers < 1 {
			workers = 1
		}
	}
	return threshold, radixBits, workers, seed
}

// hyperHashInt64 mixes a 64-bit integer key with a single bits.Mul64 (128-bit
// fold). Independent bit ranges feed radix partition, bucket group, and SWAR tag.
func hyperHashInt64(k int64, seed uint64) uint64 {
	hi, lo := bits.Mul64(uint64(k)^seed, hyperHashK1)
	return hi ^ lo
}

// hyperMatchTag8 matches byte tag (in [0x00..0x7f]) across all 8 lanes of ctrl
// using borrow-free SWAR (zero multiply, zero unsafe). Bit (8*lane + 7) of the
// returned mask is 1 iff lane == tag.
func hyperMatchTag8(ctrl uint64, tag uint8) uint64 {
	x := ctrl ^ (hyperSWAROnes * uint64(tag))
	return ^(((x & hyperSWARLows) + hyperSWARLows) | x) & hyperCtrlEmpty
}

// hyperNextGroupCount returns the smallest power-of-two number of 8-slot groups
// keeping load factor <= 75% (6/8 slots per group) for distinctEst entries.
func hyperNextGroupCount(distinctEst int) int {
	if distinctEst < 1 {
		distinctEst = 1
	}
	// Compute ceil(distinctEst * 4 / 3) then ceil(/ 8), avoiding overflow.
	needSlots := (uint64(distinctEst)*hyperMaxLoadDen + hyperMaxLoadNum - 1) / hyperMaxLoadNum
	needGroups := (needSlots + hyperGroupWidth - 1) / hyperGroupWidth
	groups := 1
	for uint64(groups) < needGroups {
		groups <<= 1
	}
	return groups
}

func hyperGrowSlice[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	return s[:n]
}

// hyperRadixBuf holds flat, 100% noscan buffers for 2-pass cache-conscious
// radix partitioning of parallel (key, aux) uint64/uint32 streams.
type hyperRadixBuf struct {
	keys   []int64
	auxU32 []uint32
	auxI64 []int64

	// offsets[p]..offsets[p+1] bounds partition p inside keys/aux*.
	offsets    [hyperMaxPartitions + 1]int
	workerHist [][hyperMaxPartitions]int
	workerCur  [][hyperMaxPartitions]int
}

func (rb *hyperRadixBuf) ensureWorkers(w int) {
	if cap(rb.workerHist) < w {
		rb.workerHist = make([][hyperMaxPartitions]int, w)
	} else {
		rb.workerHist = rb.workerHist[:w]
	}
	if cap(rb.workerCur) < w {
		rb.workerCur = make([][hyperMaxPartitions]int, w)
	} else {
		rb.workerCur = rb.workerCur[:w]
	}
}

// partitionJoin scatters (keys, rowIDs) into P = 1<<radixBits contiguous
// noscan partitions using morsel-parallel counting + disjoint scatter (zero
// atomics, zero locks, deterministic intra-partition order, 0 B/0 warm).
func (rb *hyperRadixBuf) partitionJoin(
	keys []int64,
	rowIDs []uint32,
	radixBits int,
	workers int,
	seed uint64,
) {
	n := len(keys)
	parts := 1 << radixBits
	shift := uint(64 - radixBits)
	rb.keys = hyperGrowSlice(rb.keys, n)
	rb.auxU32 = hyperGrowSlice(rb.auxU32, n)
	if n == 0 {
		clear(rb.offsets[:parts+1])
		return
	}
	if workers > n {
		workers = n
	}
	if workers < 1 {
		workers = 1
	}
	rb.ensureWorkers(workers)

	// Pass 1: per-worker histograms (zero shared writes).
	if workers == 1 {
		h := &rb.workerHist[0]
		clear(h[:parts])
		for _, k := range keys {
			h[hyperHashInt64(k, seed)>>shift]++
		}
	} else {
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := range workers {
			lo := (w * n) / workers
			hi := ((w + 1) * n) / workers
			go func(w, lo, hi int) {
				defer wg.Done()
				h := &rb.workerHist[w]
				clear(h[:parts])
				for i := lo; i < hi; i++ {
					h[hyperHashInt64(keys[i], seed)>>shift]++
				}
			}(w, lo, hi)
		}
		wg.Wait()
	}

	// Prefix sum into global offsets and strictly disjoint per-worker cursors.
	off := 0
	for p := range parts {
		rb.offsets[p] = off
		for w := range workers {
			rb.workerCur[w][p] = off
			off += rb.workerHist[w][p]
		}
	}
	rb.offsets[parts] = off

	// Pass 2: strictly disjoint scatter (zero atomics, zero locks).
	dstK := rb.keys
	dstR := rb.auxU32
	if workers == 1 {
		cur := &rb.workerCur[0]
		if rowIDs == nil {
			for i, k := range keys {
				p := hyperHashInt64(k, seed) >> shift
				idx := cur[p]
				cur[p] = idx + 1
				dstK[idx] = k
				dstR[idx] = uint32(i)
			}
		} else {
			for i, k := range keys {
				p := hyperHashInt64(k, seed) >> shift
				idx := cur[p]
				cur[p] = idx + 1
				dstK[idx] = k
				dstR[idx] = rowIDs[i]
			}
		}
		return
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		lo := (w * n) / workers
		hi := ((w + 1) * n) / workers
		go func(w, lo, hi int) {
			defer wg.Done()
			cur := &rb.workerCur[w]
			if rowIDs == nil {
				for i := lo; i < hi; i++ {
					k := keys[i]
					p := hyperHashInt64(k, seed) >> shift
					idx := cur[p]
					cur[p] = idx + 1
					dstK[idx] = k
					dstR[idx] = uint32(i)
				}
			} else {
				for i := lo; i < hi; i++ {
					k := keys[i]
					p := hyperHashInt64(k, seed) >> shift
					idx := cur[p]
					cur[p] = idx + 1
					dstK[idx] = k
					dstR[idx] = rowIDs[i]
				}
			}
		}(w, lo, hi)
	}
	wg.Wait()
}

// partitionAgg scatters (keys, vals) into P = 1<<radixBits contiguous noscan
// partitions using morsel-parallel counting + disjoint scatter (0 B/0 warm).
func (rb *hyperRadixBuf) partitionAgg(
	keys []int64,
	vals []int64,
	radixBits int,
	workers int,
	seed uint64,
) {
	n := len(keys)
	parts := 1 << radixBits
	shift := uint(64 - radixBits)
	rb.keys = hyperGrowSlice(rb.keys, n)
	rb.auxI64 = hyperGrowSlice(rb.auxI64, n)
	if n == 0 {
		clear(rb.offsets[:parts+1])
		return
	}
	if workers > n {
		workers = n
	}
	if workers < 1 {
		workers = 1
	}
	rb.ensureWorkers(workers)

	if workers == 1 {
		h := &rb.workerHist[0]
		clear(h[:parts])
		for _, k := range keys {
			h[hyperHashInt64(k, seed)>>shift]++
		}
	} else {
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := range workers {
			lo := (w * n) / workers
			hi := ((w + 1) * n) / workers
			go func(w, lo, hi int) {
				defer wg.Done()
				h := &rb.workerHist[w]
				clear(h[:parts])
				for i := lo; i < hi; i++ {
					h[hyperHashInt64(keys[i], seed)>>shift]++
				}
			}(w, lo, hi)
		}
		wg.Wait()
	}

	off := 0
	for p := range parts {
		rb.offsets[p] = off
		for w := range workers {
			rb.workerCur[w][p] = off
			off += rb.workerHist[w][p]
		}
	}
	rb.offsets[parts] = off

	dstK := rb.keys
	dstV := rb.auxI64
	if workers == 1 {
		cur := &rb.workerCur[0]
		for i, k := range keys {
			p := hyperHashInt64(k, seed) >> shift
			idx := cur[p]
			cur[p] = idx + 1
			dstK[idx] = k
			dstV[idx] = vals[i]
		}
		return
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		lo := (w * n) / workers
		hi := ((w + 1) * n) / workers
		go func(w, lo, hi int) {
			defer wg.Done()
			cur := &rb.workerCur[w]
			for i := lo; i < hi; i++ {
				k := keys[i]
				p := hyperHashInt64(k, seed) >> shift
				idx := cur[p]
				cur[p] = idx + 1
				dstK[idx] = k
				dstV[idx] = vals[i]
			}
		}(w, lo, hi)
	}
	wg.Wait()
}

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

func (a *HyperJoinArena) runJoinWorker(w, parts int, seed uint64) {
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

func (a *HyperJoinArena) runJoinParallel(parts, workers int, seed uint64) {
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(w int) {
			defer wg.Done()
			a.runJoinWorker(w, parts, seed)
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

	maxRows := len(leftKeys)
	if len(rightKeys) > maxRows {
		maxRows = len(rightKeys)
	}
	threshold, radixBits, workers, seed := cfg.normalize(maxRows)

	// Fast L1/L2 direct path (zero radix scatter overhead).
	if maxRows <= threshold || radixBits == 0 {
		arena.LastRadixBits = 0
		arena.LastWorkers = 1
		arena.directTbl.build(leftKeys, leftRowIDs, seed)
		arena.LeftOut, arena.RightOut = arena.directTbl.probeBatch(
			rightKeys, rightRowIDs, seed, arena.LeftOut, arena.RightOut,
		)
		return HyperJoinResult{Left: arena.LeftOut, Right: arena.RightOut}, nil
	}

	// Cache-conscious radix-partitioned morsel-parallel path.
	parts := 1 << radixBits
	if workers > parts {
		workers = parts
	}
	arena.LastRadixBits = radixBits
	arena.LastWorkers = workers

	arena.leftRadix.partitionJoin(leftKeys, leftRowIDs, radixBits, workers, seed)
	arena.rightRadix.partitionJoin(rightKeys, rightRowIDs, radixBits, workers, seed)

	arena.ensureWorkers(workers)
	for w := range workers {
		arena.workers[w].leftOut = arena.workers[w].leftOut[:0]
		arena.workers[w].rightOut = arena.workers[w].rightOut[:0]
	}

	arena.nextPart.Store(0)
	if workers == 1 {
		arena.runJoinWorker(0, parts, seed)
	} else {
		arena.runJoinParallel(parts, workers, seed)
	}

	// Deterministic O(total) merge in ascending partition order (0 allocs warm).
	total := 0
	for p := range parts {
		total += int(arena.partSpans[p].count)
	}
	if total == 0 {
		return HyperJoinResult{Left: arena.LeftOut, Right: arena.RightOut}, nil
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
	return HyperJoinResult{Left: arena.LeftOut, Right: arena.RightOut}, nil
}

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
func (t *hyperAggTable) aggregate(keys []int64, vals []int64, seed uint64) {
	n := len(keys)
	if n == 0 {
		return
	}
	// Estimate initial table size conservatively; Zipf/heavy-dup workloads stay
	// tiny and never trigger grow, while unique workloads avoid extra rehashes.
	est := n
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
					if v < grp.Min {
						grp.Min = v
					}
					if v > grp.Max {
						grp.Max = v
					}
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

func (a *HyperAggArena) runAggWorker(w, parts int, seed uint64) {
	wk := &a.workers[w]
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
		wk.tbl.aggregate(a.radix.keys[lo:hi], a.radix.auxI64[lo:hi], seed)
		start := len(wk.groups)
		wk.groups = append(wk.groups, wk.tbl.groups...)
		a.partSpans[p] = hyperAggSpan{
			worker: int32(w),
			start:  int32(start),
			count:  int32(len(wk.tbl.groups)),
		}
	}
}

func (a *HyperAggArena) runAggParallel(parts, workers int, seed uint64) {
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(w int) {
			defer wg.Done()
			a.runAggWorker(w, parts, seed)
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
		arena.directTbl.aggregate(keys, vals, seed)
		arena.Groups = arena.directTbl.groups
		return arena.Groups, nil
	}

	// Cache-conscious radix-partitioned morsel-parallel path.
	// Every occurrence of a key lands in the exact same partition p, so each
	// worker produces FINAL exact groups with zero global merge hash table.
	parts := 1 << radixBits
	if workers > parts {
		workers = parts
	}
	arena.LastRadixBits = radixBits
	arena.LastWorkers = workers

	arena.radix.partitionAgg(keys, vals, radixBits, workers, seed)
	arena.ensureWorkers(workers)
	for w := range workers {
		arena.workers[w].groups = arena.workers[w].groups[:0]
	}

	arena.nextPart.Store(0)
	if workers == 1 {
		arena.runAggWorker(0, parts, seed)
	} else {
		arena.runAggParallel(parts, workers, seed)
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
	return arena.Groups, nil
}
