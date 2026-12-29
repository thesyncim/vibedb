package query

import (
	"errors"
	"math/bits"

	"github.com/thesyncim/vibekit/cores"
)

// HyperExec implements an L1/L2-resident, radix-partitioned, morsel-parallel
// vectorized hash join and high-cardinality GROUP BY engine in pure Go (zero
// unsafe, 100% pointer-free noscan flat slabs, 0 B/op and 0 allocs/op warm).
const (
	hyperGroupWidth            = 8
	hyperCtrlEmpty             = uint64(0x8080808080808080)
	hyperSWAROnes              = uint64(0x0101010101010101)
	hyperSWARLows              = uint64(0x7f7f7f7f7f7f7f7f)
	hyperMaxLoadNum            = 3 // 3/4 = 75% max load (6/8 slots per group)
	hyperMaxLoadDen            = 4
	hyperDefaultSeed           = uint64(0xa0761d6478bd642f)
	hyperHashK1                = uint64(0xe7037ed1a0b428db)
	hyperDefaultRadixThreshold = 32_768
	hyperMaxRadixBits          = 8 // up to 256 partitions
	hyperMaxPartitions         = 1 << hyperMaxRadixBits
	hyperProbeBatchSize        = 64
)

var (
	ErrHyperInputMismatch = errors.New("query: hyper exec input slice length mismatch")
	ErrHyperRowIDOverflow = errors.New("query: hyper exec input exceeds uint32 row ID range")
)

// HyperConfig controls automatic radix partitioning and morsel parallelism.
type HyperConfig struct {
	RadixThreshold int
	RadixBits      int
	Workers        int
	Seed           uint64
	Yield          *CooperativeYield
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
	radixBits = min(max(c.RadixBits, 0), hyperMaxRadixBits)
	if radixBits == 0 && totalRows > threshold {
		switch {
		case totalRows <= 262_144:
			radixBits = 6
		case totalRows <= 2_097_152:
			radixBits = 7
		default:
			radixBits = 8
		}
	}
	workers = c.Workers
	if workers <= 0 {
		workers = min(max(cores.Count(), 1), 8)
	}
	return threshold, radixBits, workers, seed
}

func hyperHashInt64(k int64, seed uint64) uint64 {
	hi, lo := bits.Mul64(uint64(k)^seed, hyperHashK1)
	return hi ^ lo
}

func hyperMatchTag8(ctrl uint64, tag uint8) uint64 {
	x := ctrl ^ (hyperSWAROnes * uint64(tag))
	return ^(((x & hyperSWARLows) + hyperSWARLows) | x) & hyperCtrlEmpty
}

func hyperNextGroupCount(distinctEst int) int {
	needSlots := (uint64(max(distinctEst, 1))*hyperMaxLoadDen + hyperMaxLoadNum - 1) / hyperMaxLoadNum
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

func hyperEnsureWorkers[W any](workers []W, w int, initEntry func([]W, int)) []W {
	if cap(workers) < w {
		next := make([]W, w)
		copy(next, workers)
		workers = next
	} else {
		workers = workers[:w]
	}
	for i := 1; i < w; i++ {
		initEntry(workers, i)
	}
	return workers
}

type hyperPartSpan struct {
	worker int32
	start  int32
	count  int32
}

func hyperTotalSpans(spans *[hyperMaxPartitions]hyperPartSpan, parts int) int {
	total := 0
	for p := range parts {
		total += int(spans[p].count)
	}
	return total
}

// hyperArenaState holds the shared run metadata embedded by HyperAggArena and HyperJoinArena.
type hyperArenaState struct {
	partSpans     [hyperMaxPartitions]hyperPartSpan
	phaseSync     hyperPhaseSync
	runParts      int
	runWorkers    int
	runShift      uint
	runSeed       uint64
	runYield      *CooperativeYield
	LastRadixBits int
	LastWorkers   int
}

func (st *hyperArenaState) setRun(parts, workers int, shift uint, seed uint64, yield *CooperativeYield) {
	st.runParts, st.runWorkers, st.runShift, st.runSeed, st.runYield = parts, workers, shift, seed, yield
}

// hyperDir is the shared 8-way SWAR open-addressed hash directory.
type hyperDir struct {
	ctrls     []uint64
	slots     []uint32
	groupMask uint64
}

func (d *hyperDir) resetGroups(numGroups int) int {
	totalSlots := numGroups * hyperGroupWidth
	d.ctrls = hyperGrowSlice(d.ctrls, numGroups)
	for i := range d.ctrls {
		d.ctrls[i] = hyperCtrlEmpty
	}
	d.slots = hyperGrowSlice(d.slots, totalSlots)
	clear(d.slots)
	d.groupMask = uint64(numGroups - 1)
	return totalSlots
}

func (d *hyperDir) placeEmpty(g uint64, emp uint64, tag uint8, idx uint32) {
	lane := bits.TrailingZeros64(emp) >> 3
	shift := uint(lane * 8)
	d.ctrls[g] = (d.ctrls[g] &^ (uint64(0xff) << shift)) | (uint64(tag) << shift)
	d.slots[int(g*hyperGroupWidth)+lane] = idx
}

type hyperPhaseSync struct {
	goCh   []chan struct{}
	doneCh chan struct{}
}

func (s *hyperPhaseSync) ensure(subWorkers int) {
	if subWorkers <= 0 {
		return
	}
	if len(s.goCh) < subWorkers {
		next := make([]chan struct{}, subWorkers)
		copy(next, s.goCh)
		for i := len(s.goCh); i < subWorkers; i++ {
			next[i] = make(chan struct{}, 1)
		}
		s.goCh = next
	}
	if cap(s.doneCh) < subWorkers {
		s.doneCh = make(chan struct{}, subWorkers)
	}
}

func (s *hyperPhaseSync) release(sub int) {
	for i := range sub {
		s.goCh[i] <- struct{}{}
	}
}

func (s *hyperPhaseSync) await(sub int) {
	for range sub {
		<-s.doneCh
	}
}

func (s *hyperPhaseSync) runWave(sub int, yield *CooperativeYield, hist, prefix, scatter, prepRun, work func()) {
	s.ensure(sub)
	hist()
	s.await(sub)
	if yield != nil {
		yield.Check()
	}
	prefix()
	s.release(sub)
	scatter()
	s.await(sub)
	if yield != nil {
		yield.Check()
	}
	prepRun()
	s.release(sub)
	work()
	s.await(sub)
}

type hyperRadixBuf struct {
	keys       []int64
	auxU32     []uint32
	auxI64     []int64
	offsets    [hyperMaxPartitions + 1]int
	workerHist [][hyperMaxPartitions]int
	workerCur  [][hyperMaxPartitions]int
}

func (rb *hyperRadixBuf) ensureWorkers(w int) {
	rb.workerHist = hyperGrowSlice(rb.workerHist, w)
	rb.workerCur = hyperGrowSlice(rb.workerCur, w)
}

func (rb *hyperRadixBuf) prepareJoin(n, workers int) {
	rb.keys, rb.auxU32 = hyperGrowSlice(rb.keys, n), hyperGrowSlice(rb.auxU32, n)
	rb.ensureWorkers(workers)
}

func (rb *hyperRadixBuf) prepareAgg(n, workers int) {
	rb.keys, rb.auxI64 = hyperGrowSlice(rb.keys, n), hyperGrowSlice(rb.auxI64, n)
	rb.ensureWorkers(workers)
}

func (rb *hyperRadixBuf) histRange(keys []int64, w, workers, parts int, shift uint, seed uint64) {
	h := &rb.workerHist[w]
	clear(h[:parts])
	n := len(keys)
	for _, k := range keys[(w*n)/workers : ((w+1)*n)/workers] {
		h[(hyperHashInt64(k, seed)>>shift)&(hyperMaxPartitions-1)]++
	}
}

func (rb *hyperRadixBuf) prefixSum(workers, parts int) {
	off := 0
	for p := range parts {
		rb.offsets[p] = off
		for w := range workers {
			rb.workerCur[w][p] = off
			off += rb.workerHist[w][p]
		}
	}
	rb.offsets[parts] = off
}

func hyperScatterRange[T uint32 | int64](rb *hyperRadixBuf, keys []int64, src, dst []T, w, workers int, shift uint, seed uint64) {
	n := len(keys)
	lo, hi := (w*n)/workers, ((w+1)*n)/workers
	if lo >= hi {
		return
	}
	cur, dstK := &rb.workerCur[w], rb.keys
	if src == nil {
		for i := lo; i < hi; i++ {
			k := keys[i]
			p := (hyperHashInt64(k, seed) >> shift) & (hyperMaxPartitions - 1)
			idx := cur[p]
			cur[p] = idx + 1
			dstK[idx], dst[idx] = k, T(i)
		}
		return
	}
	src = src[:hi]
	for i := lo; i < hi; i++ {
		k := keys[i]
		p := (hyperHashInt64(k, seed) >> shift) & (hyperMaxPartitions - 1)
		idx := cur[p]
		cur[p] = idx + 1
		dstK[idx], dst[idx] = k, src[i]
	}
}

func (rb *hyperRadixBuf) scatterJoinRange(keys []int64, rowIDs []uint32, w, workers int, shift uint, seed uint64) {
	hyperScatterRange(rb, keys, rowIDs, rb.auxU32, w, workers, shift, seed)
}

func (rb *hyperRadixBuf) scatterAggRange(keys []int64, vals []int64, w, workers int, shift uint, seed uint64) {
	hyperScatterRange(rb, keys, vals, rb.auxI64, w, workers, shift, seed)
}
