package durable

import (
	"bytes"
	"cmp"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/cores"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// LateMatParallelMinRows gates morsel-driven intra-query parallelism so
	// small and medium tables pay zero goroutine overhead and keep 0 B/0 allocs.
	LateMatParallelMinRows uint64 = 65536
	// Each compact .vjc leaf holds up to ~4,096 rows, so 1 leaf per morsel
	// yields 32 morsels at 131k rows and 64 at 262k for balanced work-stealing.
	lateMatMorselLeaves    = 1
	lateMatMaxParallelRows = 16
)

// addInt64Checked computes a + b returning (0, false) on signed int64 overflow.
func addInt64Checked(a, b int64) (int64, bool) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, false
	}
	return a + b, true
}

func mergeLeafAggAcc(dst, src *storeio.LeafAggAcc, op storeio.LeafAggOp) bool {
	switch op {
	case storeio.LeafAggCountStar, storeio.LeafAggCount:
		dst.Count += src.Count
		return true
	case storeio.LeafAggSumInt:
		if !src.HasValue {
			return true
		}
		if !dst.HasValue {
			dst.HasValue = true
			dst.IntVal = src.IntVal
			dst.Scale = src.Scale
			return true
		}
		sum, ok := addInt64Checked(dst.IntVal, src.IntVal)
		if !ok {
			return false
		}
		dst.IntVal = sum
		return true
	case storeio.LeafAggSumDecimal:
		if !src.HasValue {
			return true
		}
		if !dst.HasValue {
			dst.HasValue = true
			dst.IntVal = src.IntVal
			dst.Scale = src.Scale
			return true
		}
		if dst.Scale != src.Scale {
			return false
		}
		sum, ok := addInt64Checked(dst.IntVal, src.IntVal)
		if !ok {
			return false
		}
		dst.IntVal = sum
		return true
	case storeio.LeafAggMinInt, storeio.LeafAggMinDecimal:
		if !src.HasValue {
			return true
		}
		if !dst.HasValue {
			*dst = *src
			return true
		}
		if op == storeio.LeafAggMinDecimal && dst.Scale != src.Scale {
			return false
		}
		if src.IntVal < dst.IntVal {
			dst.IntVal = src.IntVal
		}
		return true
	case storeio.LeafAggMaxInt, storeio.LeafAggMaxDecimal:
		if !src.HasValue {
			return true
		}
		if !dst.HasValue {
			*dst = *src
			return true
		}
		if op == storeio.LeafAggMaxDecimal && dst.Scale != src.Scale {
			return false
		}
		if src.IntVal > dst.IntVal {
			dst.IntVal = src.IntVal
		}
		return true
	default:
		return false
	}
}

func (s *Snapshot) resolveLateMatWorkers(requested int) int {
	if requested == 1 {
		return 1
	}
	if requested <= 0 {
		if s.Len() < LateMatParallelMinRows {
			return 1
		}
		requested = cores.Count()
	}
	if requested > lateMatMaxParallelRows {
		requested = lateMatMaxParallelRows
	}
	if requested < 1 {
		return 1
	}
	return requested
}

// lateMatAggWorker holds pooled per-worker scratch for parallel ExecuteLateMatAgg.
type lateMatAggWorker struct {
	cur         storeio.PrimaryGraphCursor
	lm          storeio.LateMatScratch
	fallback    []byte
	acc         [32]storeio.LeafAggAcc
	res         DurableLateMatResult
	unsupported bool
	err         error
}

func (w *lateMatAggWorker) reset() {
	clear(w.acc[:])
	w.res = DurableLateMatResult{}
	w.unsupported = false
	w.err = nil
}

// lateMatGBWorker holds pooled per-worker scratch (including the multi-MB
// storeio.GroupByScratch) for parallel ExecuteLateMatGroupBy so repeated
// parallel queries allocate ~0 B for worker state.
type lateMatGBWorker struct {
	cur         storeio.PrimaryGraphCursor
	gb          storeio.GroupByScratch
	fallback    []byte
	rows        []storeio.LeafGroupRow
	res         DurableLateMatResult
	unsupported bool
	err         error
}

func (w *lateMatGBWorker) reset(aggCount int) {
	w.gb.Reset(aggCount)
	w.rows = nil
	w.res = DurableLateMatResult{}
	w.unsupported = false
	w.err = nil
}

type lateMatFenceScratch struct {
	fences [][]byte
	buf    []byte
	tmp    []byte
	starts []int
	ends   []int
}

type lateMatMergeSlots struct {
	intSlots []int32
	strSlots []int32
}

var (
	lateMatAggWorkerPool = memlife.NewPool[lateMatAggWorker](nil, func(w *lateMatAggWorker) bool {
		w.cur = storeio.PrimaryGraphCursor{}
		w.lm = storeio.LateMatScratch{}
		w.fallback = memlife.ReuseBytes(w.fallback, storeio.CommonPrimaryLeafMaxExtentBytes)
		w.reset()
		return true
	})
	lateMatGBWorkerPool = memlife.NewPool[lateMatGBWorker](nil, func(w *lateMatGBWorker) bool {
		w.cur = storeio.PrimaryGraphCursor{}
		w.gb.LateMat = storeio.LateMatScratch{}
		w.fallback = memlife.ReuseBytes(w.fallback, storeio.CommonPrimaryLeafMaxExtentBytes)
		w.rows = nil
		w.err = nil
		return true
	})
	lateMatFencePool = memlife.NewPool[lateMatFenceScratch](nil, func(fs *lateMatFenceScratch) bool {
		const maxFences = 16 << 10
		fs.fences = memlife.ResetSlice(fs.fences, maxFences)
		fs.buf = memlife.ReuseBytes(fs.buf, 1<<20)
		fs.tmp = memlife.ReuseBytes(fs.tmp, storeio.CommonPrimaryLeafMaxKeyBytes)
		fs.starts = memlife.ReuseCap(fs.starts, maxFences)
		fs.ends = memlife.ReuseCap(fs.ends, maxFences)
		return true
	})
	lateMatMergeSlotPool = memlife.NewPool[lateMatMergeSlots](nil, func(ms *lateMatMergeSlots) bool {
		const maxSlots = 4 * storeio.MaxLateMatGroupCardinality
		return cap(ms.intSlots) <= maxSlots && cap(ms.strSlots) <= maxSlots
	})
)

// planLateMatMorsels partitions the snapshot's immutable primary leaf graph
// into disjoint half-open fence intervals [lo, hi) using SkipLeaves (anchor
// fences only, zero leaf payload reads).
func (s *Snapshot) planLateMatMorsels(leafBounds storeio.CommonPrimaryLeafBounds, fs *lateMatFenceScratch) ([][]byte, error) {
	var cur storeio.PrimaryGraphCursor
	root := &s.state.root
	if err := storeio.InitPrimaryGraphCursor(
		&cur, s.collection.cache, root.PrimaryRoot, s.catalogBounds(), leafBounds, nil, nil,
	); err != nil {
		return nil, err
	}
	defer cur.Close()

	fs.fences = fs.fences[:0]
	fs.buf = fs.buf[:0]
	fs.tmp = fs.tmp[:0]
	fs.starts = fs.starts[:0]
	fs.ends = fs.ends[:0]
	for {
		var ok bool
		var err error
		fs.tmp, ok, err = cur.SkipLeaves(lateMatMorselLeaves, fs.tmp)
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		off := len(fs.buf)
		fs.buf = append(fs.buf, fs.tmp...)
		fs.starts = append(fs.starts, off)
		fs.ends = append(fs.ends, len(fs.buf))
	}
	if cap(fs.fences) < len(fs.starts) {
		fs.fences = make([][]byte, len(fs.starts))
	} else {
		fs.fences = fs.fences[:len(fs.starts)]
	}
	for i := range fs.starts {
		fs.fences[i] = fs.buf[fs.starts[i]:fs.ends[i]]
	}
	return fs.fences, nil
}

// ExecuteLateMatAggWorkers evaluates ExecuteLateMatAgg using morsel-driven
// intra-query parallelism across up to maxWorkers goroutines (0 = auto based
// on LateMatParallelMinRows and GOMAXPROCS, 1 = strict serial zero-alloc path).
func (s *Snapshot) ExecuteLateMatAggWorkers(
	query *storeio.LeafQuery,
	specs []storeio.LeafAggSpec,
	acc []storeio.LeafAggAcc,
	sc *DurableLateMatScratch,
	maxWorkers int,
) (DurableLateMatResult, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return DurableLateMatResult{}, ErrClosed
	}
	if s.live != nil {
		return DurableLateMatResult{}, nil
	}
	if sc == nil || len(specs) != len(acc) || len(specs) > 32 {
		return DurableLateMatResult{Handled: false}, nil
	}
	if s.collection.isColumnar() || s.collection.overlay().hasPending() {
		return DurableLateMatResult{Handled: false}, nil
	}
	workers := s.resolveLateMatWorkers(maxWorkers)
	if workers <= 1 {
		return s.executeLateMatAggSerial(query, specs, acc, sc)
	}
	if query != nil && (len(query.Preds) > 32 || len(query.OrPreds) > 32) {
		return DurableLateMatResult{Handled: false}, nil
	}

	root := &s.state.root
	var preds, orPreds []storeio.LeafPredicate
	if query != nil {
		preds = query.Preds
		orPreds = query.OrPreds
	}
	if matchAbsentKeyCache(root.StoreID, root.PrimaryRoot, preds, &sc.absentStore, &sc.absentRoot, &sc.absentCount, &sc.absentLen, &sc.absentKeys) {
		return DurableLateMatResult{Handled: true}, nil
	}
	leafBounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           s.state.fileEnd,
		NextLogicalID:     root.NextLogicalID,
		AllocationQuantum: root.PageSize,
	}
	fs := lateMatFencePool.Get()
	defer lateMatFencePool.Put(fs)
	fences, err := s.planLateMatMorsels(leafBounds, fs)
	if err != nil {
		return DurableLateMatResult{Handled: false}, err
	}
	nMorsels := len(fences) + 1
	if nMorsels < 2 {
		return s.executeLateMatAggSerial(query, specs, acc, sc)
	}
	if workers > nMorsels {
		workers = nMorsels
	}

	var statesBuf [lateMatMaxParallelRows]*lateMatAggWorker
	states := statesBuf[:workers]
	for wi := range workers {
		w := lateMatAggWorkerPool.Get()
		states[wi] = w
	}
	defer func() {
		for wi := range workers {
			lateMatAggWorkerPool.Put(states[wi])
			states[wi] = nil
		}
	}()
	var nextMorsel atomic.Uint64
	var aborted atomic.Bool
	catBounds := s.catalogBounds()
	tableDict := sc.TableDict

	var wg sync.WaitGroup
	runWorker := func(wi int) {
		st := states[wi]
		localAcc := st.acc[:len(specs)]

		for !aborted.Load() {
			mi := int(nextMorsel.Add(1) - 1)
			if mi >= nMorsels {
				break
			}
			var lo, hi []byte
			if mi > 0 {
				lo = fences[mi-1]
			}
			if mi < len(fences) {
				hi = fences[mi]
			}
			if err := storeio.InitPrimaryGraphCursor(
				&st.cur, s.collection.cache, root.PrimaryRoot, catBounds, leafBounds, lo, hi,
			); err != nil {
				st.err = err
				aborted.Store(true)
				return
			}
			st.cur.AdoptSpliceScratch(st.fallback)
			for !aborted.Load() {
				_, view, ok := st.cur.CurrentUnifiedLeaf()
				if !ok {
					break
				}
				if len(lo) > 0 || len(hi) > 0 {
					start, end, rok := st.cur.CurrentUnifiedLeafRange()
					if !rok || start >= end {
						break
					}
					if start != 0 || end != view.Len() {
						st.unsupported = true
						aborted.Store(true)
						break
					}
				}
				if tableDict != nil {
					view = view.WithTableDict(tableDict)
				}
				m, supported, err := view.ExecuteLateMatAgg(query, specs, localAcc, &st.lm)
				if err != nil {
					st.err = err
					aborted.Store(true)
					break
				}
				if !supported {
					st.unsupported = true
					aborted.Store(true)
					break
				}
				st.res.Leaves++
				st.res.Matched += m
				if st.lm.SkippedByTemplate {
					st.res.SkippedLeaves++
				}
				if st.lm.ShortCircuited {
					st.res.ShortCircuitLeaves++
				}
				if err := st.cur.NextLeaf(); err != nil {
					st.err = err
					aborted.Store(true)
					break
				}
			}
			st.fallback = st.cur.ReleaseSpliceScratch()
			st.cur.Close()
			st.cur = storeio.PrimaryGraphCursor{}
		}
	}

	wg.Add(workers - 1)
	for wi := 1; wi < workers; wi++ {
		go func(idx int) {
			defer wg.Done()
			runWorker(idx)
		}(wi)
	}
	runWorker(0)
	wg.Wait()

	var saved [32]storeio.LeafAggAcc
	copy(saved[:len(acc)], acc)
	var total DurableLateMatResult
	for wi := range workers {
		st := states[wi]
		if st.err != nil {
			copy(acc, saved[:len(acc)])
			return DurableLateMatResult{Handled: false}, st.err
		}
		if st.unsupported {
			copy(acc, saved[:len(acc)])
			return DurableLateMatResult{Handled: false}, nil
		}
		total.Leaves += st.res.Leaves
		total.Matched += st.res.Matched
		total.SkippedLeaves += st.res.SkippedLeaves
		total.ShortCircuitLeaves += st.res.ShortCircuitLeaves
		for si := range specs {
			if !mergeLeafAggAcc(&acc[si], &st.acc[si], specs[si].Op) {
				copy(acc, saved[:len(acc)])
				return DurableLateMatResult{Handled: false}, nil
			}
		}
	}
	if total.Leaves > 0 && total.SkippedLeaves == total.Leaves {
		recordAbsentKeyCache(preds, orPreds, &sc.absentCount, &sc.absentLen, &sc.absentKeys)
	}
	total.Handled = true
	return total, nil
}

// ExecuteLateMatGroupByWorkers evaluates ExecuteLateMatGroupBy using
// morsel-driven intra-query parallelism across up to maxWorkers goroutines
// (0 = auto based on LateMatParallelMinRows and GOMAXPROCS, 1 = strict serial
// zero-alloc path).
func (s *Snapshot) ExecuteLateMatGroupByWorkers(
	query *storeio.LeafQuery,
	group storeio.LeafGroupKey,
	specs []storeio.LeafAggSpec,
	gs *DurableGroupByScratch,
	maxWorkers int,
) ([]storeio.LeafGroupRow, DurableLateMatResult, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return nil, DurableLateMatResult{}, ErrClosed
	}
	if s.live != nil {
		return nil, DurableLateMatResult{}, nil
	}
	if gs == nil || len(specs) > storeio.MaxLateMatGroupAggs {
		return nil, DurableLateMatResult{Handled: false}, nil
	}
	if s.collection.isColumnar() || s.collection.overlay().hasPending() {
		return nil, DurableLateMatResult{Handled: false}, nil
	}
	workers := s.resolveLateMatWorkers(maxWorkers)
	if workers <= 1 {
		return s.executeLateMatGroupBySerial(query, group, specs, gs)
	}
	if query != nil && (len(query.Preds) > 32 || len(query.OrPreds) > 32) {
		return nil, DurableLateMatResult{Handled: false}, nil
	}

	root := &s.state.root
	var preds, orPreds []storeio.LeafPredicate
	if query != nil {
		preds = query.Preds
		orPreds = query.OrPreds
	}
	if matchAbsentKeyCache(root.StoreID, root.PrimaryRoot, preds, &gs.absentStore, &gs.absentRoot, &gs.absentCount, &gs.absentLen, &gs.absentKeys) {
		return nil, DurableLateMatResult{Handled: true}, nil
	}
	leafBounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           s.state.fileEnd,
		NextLogicalID:     root.NextLogicalID,
		AllocationQuantum: root.PageSize,
	}
	fs := lateMatFencePool.Get()
	defer lateMatFencePool.Put(fs)
	fences, err := s.planLateMatMorsels(leafBounds, fs)
	if err != nil {
		return nil, DurableLateMatResult{Handled: false}, err
	}
	nMorsels := len(fences) + 1
	if nMorsels < 2 {
		return s.executeLateMatGroupBySerial(query, group, specs, gs)
	}
	if workers > nMorsels {
		workers = nMorsels
	}

	var statesBuf [lateMatMaxParallelRows]*lateMatGBWorker
	states := statesBuf[:workers]
	for wi := range workers {
		w := lateMatGBWorkerPool.Get()
		w.reset(len(specs))
		states[wi] = w
	}
	defer func() {
		for wi := range workers {
			lateMatGBWorkerPool.Put(states[wi])
			states[wi] = nil
		}
	}()
	var nextMorsel atomic.Uint64
	var aborted atomic.Bool
	catBounds := s.catalogBounds()
	tableDict := gs.TableDict

	var wg sync.WaitGroup
	runWorker := func(wi int) {
		st := states[wi]

		for !aborted.Load() {
			mi := int(nextMorsel.Add(1) - 1)
			if mi >= nMorsels {
				break
			}
			var lo, hi []byte
			if mi > 0 {
				lo = fences[mi-1]
			}
			if mi < len(fences) {
				hi = fences[mi]
			}
			if err := storeio.InitPrimaryGraphCursor(
				&st.cur, s.collection.cache, root.PrimaryRoot, catBounds, leafBounds, lo, hi,
			); err != nil {
				st.err = err
				aborted.Store(true)
				return
			}
			st.cur.AdoptSpliceScratch(st.fallback)
			for !aborted.Load() {
				_, view, ok := st.cur.CurrentUnifiedLeaf()
				if !ok {
					break
				}
				if len(lo) > 0 || len(hi) > 0 {
					start, end, rok := st.cur.CurrentUnifiedLeafRange()
					if !rok || start >= end {
						break
					}
					if start != 0 || end != view.Len() {
						st.unsupported = true
						aborted.Store(true)
						break
					}
				}
				if tableDict != nil {
					view = view.WithTableDict(tableDict)
				}
				m, supported, err := view.ExecuteLateMatGroupBy(query, group, specs, &st.gb)
				if err != nil {
					st.err = err
					aborted.Store(true)
					break
				}
				if !supported {
					st.unsupported = true
					aborted.Store(true)
					break
				}
				st.res.Leaves++
				st.res.Matched += m
				if st.gb.LateMat.SkippedByTemplate {
					st.res.SkippedLeaves++
				}
				if st.gb.LateMat.ShortCircuited {
					st.res.ShortCircuitLeaves++
				}
				if err := st.cur.NextLeaf(); err != nil {
					st.err = err
					aborted.Store(true)
					break
				}
			}
			st.fallback = st.cur.ReleaseSpliceScratch()
			st.cur.Close()
			st.cur = storeio.PrimaryGraphCursor{}
		}
		if !aborted.Load() {
			st.rows = st.gb.Finalize()
		}
	}

	wg.Add(workers - 1)
	for wi := 1; wi < workers; wi++ {
		go func(idx int) {
			defer wg.Done()
			runWorker(idx)
		}(wi)
	}
	runWorker(0)
	wg.Wait()

	var total DurableLateMatResult
	totalKeyBytes := 0
	totalEst := 0
	maxWorkerRows := 0
	for wi := range workers {
		st := states[wi]
		if st.err != nil {
			return nil, DurableLateMatResult{Handled: false}, st.err
		}
		if st.unsupported {
			return nil, DurableLateMatResult{Handled: false}, nil
		}
		total.Leaves += st.res.Leaves
		total.Matched += st.res.Matched
		total.SkippedLeaves += st.res.SkippedLeaves
		total.ShortCircuitLeaves += st.res.ShortCircuitLeaves
		totalEst += len(st.rows)
		if len(st.rows) > maxWorkerRows {
			maxWorkerRows = len(st.rows)
		}
		for i := range st.rows {
			if !st.rows[i].IsNull && !st.rows[i].IsIntKey {
				totalKeyBytes += len(st.rows[i].KeyRaw)
			}
		}
	}

	// Pointer-free open-addressed hash table (noscan, zero Go maps) for merging
	// small per-worker group summaries into gs's reusable output buffers.
	initCap := min(max(maxWorkerRows, 16), 4096)
	if cap(gs.merged) < initCap {
		gs.merged = make([]storeio.LeafGroupRow, 0, initCap)
	} else {
		gs.merged = gs.merged[:0]
	}
	merged := gs.merged
	if cap(gs.keySlab) < totalKeyBytes {
		gs.keySlab = make([]byte, 0, totalKeyBytes)
	} else {
		gs.keySlab = gs.keySlab[:0]
	}
	keySlab := gs.keySlab
	nullIdx := -1
	ms := lateMatMergeSlotPool.Get()
	defer lateMatMergeSlotPool.Put(ms)
	slotCap := 16
	for slotCap < totalEst*2 {
		slotCap <<= 1
	}
	if cap(ms.intSlots) < slotCap {
		ms.intSlots = make([]int32, slotCap)
		ms.strSlots = make([]int32, slotCap)
	} else {
		ms.intSlots = ms.intSlots[:slotCap]
		ms.strSlots = ms.strSlots[:slotCap]
		clear(ms.intSlots)
		clear(ms.strSlots)
	}
	intSlots := ms.intSlots
	strSlots := ms.strSlots
	defer func() {
		ms.intSlots = intSlots
		ms.strSlots = strSlots
	}()
	mask := uint64(slotCap - 1)
	hashU64 := func(x uint64) uint64 {
		x ^= x >> 30
		x *= 0xbf58476d1ce4e5b9
		x ^= x >> 27
		x *= 0x94d049bb133111eb
		return x ^ (x >> 31)
	}
	hashBytes := func(b []byte) uint64 {
		const (
			offset64 = 14695981039346656037
			prime64  = 1099511628211
		)
		h := uint64(offset64)
		for _, c := range b {
			h ^= uint64(c)
			h *= prime64
		}
		return h
	}
	growSlots := func() {
		slotCap <<= 1
		mask = uint64(slotCap - 1)
		intSlots = make([]int32, slotCap)
		strSlots = make([]int32, slotCap)
		for i := range merged {
			mr := &merged[i]
			if mr.IsNull {
				continue
			}
			if mr.IsIntKey {
				p := hashU64(uint64(mr.KeyInt)) & mask
				for intSlots[p] != 0 {
					p = (p + 1) & mask
				}
				intSlots[p] = int32(i + 1)
			} else {
				p := hashBytes(mr.KeyRaw) & mask
				for strSlots[p] != 0 {
					p = (p + 1) & mask
				}
				strSlots[p] = int32(i + 1)
			}
		}
	}

	for wi := range workers {
		rows := states[wi].rows
		for i := range rows {
			r := &rows[i]
			idx := -1
			var slotPos uint64
			switch {
			case r.IsNull:
				idx = nullIdx
			case r.IsIntKey:
				slotPos = hashU64(uint64(r.KeyInt)) & mask
				for intSlots[slotPos] != 0 {
					cand := int(intSlots[slotPos] - 1)
					if merged[cand].KeyInt == r.KeyInt {
						idx = cand
						break
					}
					slotPos = (slotPos + 1) & mask
				}
			default:
				slotPos = hashBytes(r.KeyRaw) & mask
				for strSlots[slotPos] != 0 {
					cand := int(strSlots[slotPos] - 1)
					if bytes.Equal(merged[cand].KeyRaw, r.KeyRaw) {
						idx = cand
						break
					}
					slotPos = (slotPos + 1) & mask
				}
			}
			if idx < 0 {
				if len(merged)*2 >= slotCap {
					growSlots()
					if r.IsIntKey {
						slotPos = hashU64(uint64(r.KeyInt)) & mask
						for intSlots[slotPos] != 0 {
							slotPos = (slotPos + 1) & mask
						}
					} else if !r.IsNull {
						slotPos = hashBytes(r.KeyRaw) & mask
						for strSlots[slotPos] != 0 {
							slotPos = (slotPos + 1) & mask
						}
					}
				}
				cp := *r
				newIdx := len(merged)
				if !r.IsNull && !r.IsIntKey {
					off := len(keySlab)
					keySlab = append(keySlab, r.KeyRaw...)
					cp.KeyRaw = keySlab[off:len(keySlab)]
					cp.KeyOff = int32(off)
					cp.KeyLen = int32(len(r.KeyRaw))
					strSlots[slotPos] = int32(newIdx + 1)
				} else if r.IsNull {
					nullIdx = newIdx
				} else {
					intSlots[slotPos] = int32(newIdx + 1)
				}
				merged = append(merged, cp)
				continue
			}
			dst := &merged[idx]
			dst.Matched += r.Matched
			for si := range specs {
				if !mergeLeafAggAcc(&dst.Aggs[si], &r.Aggs[si], specs[si].Op) {
					return nil, DurableLateMatResult{Handled: false}, nil
				}
			}
		}
	}
	slices.SortFunc(merged, func(a, b storeio.LeafGroupRow) int {
		switch {
		case a.IsNull && b.IsNull:
			return 0
		case a.IsNull:
			return 1
		case b.IsNull:
			return -1
		case a.IsIntKey && b.IsIntKey:
			return cmp.Compare(a.KeyInt, b.KeyInt)
		case a.IsIntKey:
			return -1
		case b.IsIntKey:
			return 1
		default:
			return bytes.Compare(a.KeyRaw, b.KeyRaw)
		}
	})
	gs.merged = merged
	gs.keySlab = keySlab
	if total.Leaves > 0 && total.SkippedLeaves == total.Leaves {
		recordAbsentKeyCache(preds, orPreds, &gs.absentCount, &gs.absentLen, &gs.absentKeys)
	}
	total.Handled = true
	return merged, total, nil
}
