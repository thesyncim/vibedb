package query

import (
	"errors"
	"math/bits"
	"sync"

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
	// Yield optionally checks for waiting higher-priority requests between
	// radix partitions and morsels. Nil disables yielding with zero overhead.
	// CooperativeYield is safe for concurrent use by parallel workers.
	Yield *CooperativeYield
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
	yield *CooperativeYield,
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
			h[(hyperHashInt64(k, seed)>>shift)&(hyperMaxPartitions-1)]++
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
	if yield != nil {
		yield.Check()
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
	yield *CooperativeYield,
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
			h[(hyperHashInt64(k, seed)>>shift)&(hyperMaxPartitions-1)]++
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

	if yield != nil {
		yield.Check()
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
		srcV := vals[:n]
		cur := &rb.workerCur[0]
		for i, k := range keys {
			p := (hyperHashInt64(k, seed) >> shift) & (hyperMaxPartitions - 1)
			idx := cur[p]
			cur[p] = idx + 1
			dstK[idx] = k
			dstV[idx] = srcV[i]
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
