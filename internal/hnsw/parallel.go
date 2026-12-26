package hnsw

import (
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/cores"
)

// A parallel build links nodes on a single goroutine until the graph holds
// max(parallelSerialSeed, parallelSeedPerWorker*workers) nodes. Each
// concurrent insertion cannot see the up to workers-1 nodes being linked at
// the same time; seeding bounds that blind fraction to 1/parallelSeedPerWorker
// of the graph, which keeps recall of tiny or worker-heavy builds at the
// serial level (measured: without it, 35 workers on 1,500 nodes lost ~0.02
// recall@10). On large builds the seed is a negligible serial prefix.
const (
	parallelSerialSeed    = 128
	parallelSeedPerWorker = 16
)

// lockStripes is the number of neighbor-list lock stripes (power of two).
// Node u is guarded by stripe u & (lockStripes-1). Workers never hold two
// stripe locks at once, so striping cannot deadlock. Readers take the stripe
// read lock; writers (own list, back-links) take the write lock.
const lockStripes = 1 << 14

// paddedMutex keeps each stripe lock on its own cache line. Searches read
// neighbor lists under RLock, so the upper-layer hubs every insertion
// descends through are not serialized among readers (measured on 42k real
// 1024-dim rows: with a plain Mutex, workers spent ~14% of the link phase
// blocked in neighbor-list reads).
type paddedMutex struct {
	sync.RWMutex
	_ [40]byte
}

// ParallelBuilder bulk-inserts vectors into an Index using several goroutines.
//
// The resulting index has exactly the same in-memory layout rules, on-disk
// format, docID/tombstone semantics and level assignment (levels are drawn
// serially from the seeded PRNG in input order, so the persisted PRNG state
// matches a serial build) as one built with InsertBatch. With one worker the
// graph is identical to the serial build; with more workers the graph depends
// on scheduling, with recall equivalent to the serial build.
//
// Concurrency contract: each InsertBatch call holds the index write lock for
// its whole duration, so concurrent Search/Insert/Delete callers block until
// the batch is linked rather than observing a partially built graph. A
// ParallelBuilder itself must not be used from multiple goroutines at once.
// A builder keeps per-worker scratch (including a visited table sized to the
// index) alive between batches; drop it when the bulk load is finished.
type ParallelBuilder struct {
	idx     *Index
	workers int
	scratch []*insertScratch
	stripes []paddedMutex
	order   []uint32
	epMu    sync.Mutex // guards idx.entryPoint / idx.maxLevel while workers run
}

// NewParallelBuilder returns a builder that inserts with up to workers
// goroutines. workers <= 0 selects runtime.GOMAXPROCS(0).
func (idx *Index) NewParallelBuilder(workers int) *ParallelBuilder {
	if workers <= 0 {
		workers = cores.Count()
	}
	return &ParallelBuilder{idx: idx, workers: workers}
}

// InsertBatchParallel inserts docIDs/vectors with up to workers goroutines
// (workers <= 0 selects runtime.GOMAXPROCS(0)). Semantics match InsertBatch:
// an existing docID (or a docID repeated within the batch) is tombstoned and
// replaced by the later vector. See ParallelBuilder for the concurrency contract.
func (idx *Index) InsertBatchParallel(docIDs []uint64, vectors [][]float32, workers int) error {
	return idx.NewParallelBuilder(workers).InsertBatch(docIDs, vectors)
}

// InsertBatch inserts one batch. All vectors are validated, and all capacity
// limits checked, before the index is mutated; on error the index is unchanged.
func (b *ParallelBuilder) InsertBatch(docIDs []uint64, vectors [][]float32) error {
	idx := b.idx
	if len(docIDs) != len(vectors) {
		return fmt.Errorf("%w: docIDs length %d != vectors length %d", ErrInvalidConfig, len(docIDs), len(vectors))
	}
	for _, v := range vectors {
		if err := validateVector(v, idx.dim); err != nil {
			return err
		}
	}
	n := len(docIDs)
	if n == 0 {
		return nil
	}

	idx.mu.Lock()
	defer idx.mu.Unlock()

	first := idx.store.count
	if err := idx.prepareParallelBatchLocked(docIDs, n); err != nil {
		return err
	}

	workers := b.workers
	if workers > n {
		workers = n
	}
	b.ensureScratch(workers)

	// Phase 1: normalize/quantize every vector into its preallocated slot.
	parallelFor(workers, n, func(w, i int) {
		s := b.scratch[w]
		prepared := vectors[i]
		if idx.cfg.Metric == MetricCosine {
			normalizeL2Into(prepared, s.normBuf)
			prepared = s.normBuf
		}
		idx.store.writePreparedAt(uint32(first+i), prepared, s.sq8Buf, s.sq4Buf)
	})

	// Phase 2: link. Seed a small graph serially, then fan out.
	seedTarget := max(parallelSerialSeed, parallelSeedPerWorker*workers)
	seed := 0
	if first < seedTarget {
		seed = min(seedTarget-first, n)
	}
	for i := 0; i < seed; i++ {
		b.linkNode(b.scratch[0], uint32(first+i), vectors[i])
	}
	if rest := n - seed; rest > 0 {
		if workers > rest {
			workers = rest
		}
		if workers == 1 {
			for i := seed; i < n; i++ {
				b.linkNode(b.scratch[0], uint32(first+i), vectors[i])
			}
			return nil
		}
		// Link in a pseudo-random order (seeded from the index PRNG state, so
		// reproducible for a given seed and input). Nodes linked concurrently
		// cannot see each other; in input order they are adjacent, and
		// adjacent input rows are often near-duplicates (a table scan of
		// related rows), so exactly their mutual links would be lost. A
		// random order makes concurrent nodes unrelated and gives the
		// insertion-order robustness of a shuffled serial build. NodeIDs,
		// levels and docIDs are unchanged; only the linking order differs.
		order := b.linkOrder(rest, idx.rngState)
		parallelFor(workers, rest, func(w, j int) {
			i := seed + int(order[j])
			b.linkNode(b.scratch[w], uint32(first+i), vectors[i])
		})
	}
	return nil
}

// prepareParallelBatchLocked performs every mutation that must be serial and
// may fail: capacity checks, level assignment (in input order, so the PRNG
// stream matches the serial build), graph node allocation, docID mapping and
// tombstoning, and growing the vector slabs to their final length. Nothing
// reallocates after this returns.
func (idx *Index) prepareParallelBatchLocked(docIDs []uint64, n int) error {
	first := idx.store.count
	if int64(first)+int64(n) > math.MaxInt32 || (int64(first)+int64(n))*int64(idx.dim) > math.MaxInt {
		return ErrIndexFull
	}
	total := first + n
	if int64(len(idx.l0Neighbors))+int64(n)*int64(idx.maxM0) > math.MaxInt {
		return ErrIndexFull
	}

	levels := make([]uint8, n)
	rng := idx.rngState
	var upperSlots int64
	for i := range levels {
		lv := idx.randomLevelLocked()
		levels[i] = uint8(lv)
		upperSlots += int64(lv)
	}
	if int64(len(idx.upperCounts))+upperSlots > math.MaxUint32 ||
		int64(len(idx.upperNeighbors))+upperSlots*int64(idx.maxM) > math.MaxInt {
		idx.rngState = rng
		return ErrIndexFull
	}

	// Grow by at least 25% when capacity runs out so repeated batches stay
	// amortized O(n) without doubling multi-GB slabs. A capacity reserved up
	// front (Config.InitialCapacity) makes this a no-op.
	reserveN := total
	if cap(idx.docIDs) < total {
		if c := first + first/4; c > reserveN && c <= math.MaxInt32 && int64(c)*int64(idx.dim) <= math.MaxInt {
			reserveN = c
		}
	}
	if err := idx.store.reserve(reserveN); err != nil {
		idx.rngState = rng
		return err
	}
	if err := idx.reserveGraph(reserveN); err != nil {
		idx.rngState = rng
		return err
	}

	for i, docID := range docIDs {
		nodeID := uint32(first + i)
		if err := idx.allocGraphNodeLocked(nodeID, docID, int(levels[i])); err != nil {
			// Unreachable after the checks above; fail loudly rather than
			// leave a half-built batch behind.
			panic(fmt.Sprintf("hnsw: parallel allocation failed after capacity check: %v", err))
		}
		if oldNode, exists := idx.idToNode.set(docID, nodeID); exists {
			idx.setDeletedLocked(oldNode)
		}
	}
	idx.store.growTo(total)
	return nil
}

// linkOrder returns a Fisher-Yates permutation of [0, n) drawn from a
// splitmix64 stream seeded with seed, reusing the builder's buffer.
func (b *ParallelBuilder) linkOrder(n int, seed uint64) []uint32 {
	order := b.order[:0]
	for i := 0; i < n; i++ {
		order = append(order, uint32(i))
	}
	state := seed
	for i := n - 1; i > 0; i-- {
		state += 0x9e3779b97f4a7c15
		z := state
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		j := int(z % uint64(i+1))
		order[i], order[j] = order[j], order[i]
	}
	b.order = order
	return order
}

func (b *ParallelBuilder) ensureScratch(workers int) {
	idx := b.idx
	for len(b.scratch) < workers {
		s := newInsertScratch(idx.dim, idx.cfg.Quantization, 64)
		s.nbBuf = make([]uint32, 0, idx.maxM0)
		b.scratch = append(b.scratch, &s)
	}
	if b.stripes == nil {
		b.stripes = make([]paddedMutex, lockStripes)
	}
}

// parallelFor runs fn(worker, i) for i in [0, n) on workers goroutines that
// claim indices in increasing order.
func parallelFor(workers, n int, fn func(w, i int)) {
	if workers <= 1 {
		for i := 0; i < n; i++ {
			fn(0, i)
		}
		return
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(w int) {
			defer wg.Done()
			for {
				i := int(next.Add(1) - 1)
				if i >= n {
					return
				}
				fn(w, i)
			}
		}(w)
	}
	wg.Wait()
}

func (b *ParallelBuilder) lock(u uint32) *paddedMutex {
	return &b.stripes[u&(lockStripes-1)]
}

// linkNode inserts the already stored node nodeID into the graph.
//
// It first runs the full descent and per-layer candidate selection without
// writing anything, then links bottom-up (own list, then back-links) from
// layer 0. A node is therefore reachable at layer L only after its lists at
// layers <= L are complete, and its own list at every layer is still blank
// when written: nobody can link to it at a layer before it links itself there.
//
// The entry point is read under epMu. A node that raises the maximum level
// keeps epMu for its whole insertion (as in hnswlib), so other workers wait
// for the new entry point; that happens O(log n) times per build.
func (b *ParallelBuilder) linkNode(s *insertScratch, nodeID uint32, vec []float32) {
	idx := b.idx
	level := int(idx.nodeLevels[nodeID])

	b.epMu.Lock()
	ep := idx.entryPoint
	currMaxLevel := int(idx.maxLevel)
	holdEP := level > currMaxLevel
	if !holdEP {
		b.epMu.Unlock()
	}
	if ep < 0 {
		idx.entryPoint = int32(nodeID)
		idx.maxLevel = int32(level)
		b.epMu.Unlock()
		return
	}

	var q searchQuery
	q.dimF = idx.store.dimF
	if idx.store.keepF32 {
		q.f32 = idx.store.vecF32(nodeID)
	} else if idx.cfg.Metric == MetricCosine {
		normalizeL2Into(vec, s.normBuf)
		q.f32 = s.normBuf
	} else {
		q.f32 = vec
	}
	if idx.store.quant == QuantSQ8 {
		q.sq8 = idx.store.vecSQ8(nodeID)
		q.meta = idx.store.meta[nodeID]
		q.dimOa = q.dimF * q.meta.offset
	} else if idx.store.quant == QuantSQ4 && idx.cfg.Metric != MetricL2 {
		scale, sumQ, scaledSumQ8, ok := quantizeQuerySymI8Split(q.f32, s.sq4Even, s.sq4Odd)
		q.sumQ = sumQ
		if ok {
			q.sq4Even = s.sq4Even
			q.sq4Odd = s.sq4Odd
			q.sq4QScale = scale
			q.sq4QSum = scaledSumQ8
			q.sq4UseI8 = true
		}
	}

	currObj := uint32(ep)
	currDist := idx.store.distQuery(&q, currObj)
	for lc := currMaxLevel; lc > level; lc-- {
		currObj, currDist = b.greedyDescentLayer(s, &q, currObj, currDist, lc)
	}

	topConnect := level
	if currMaxLevel < topConnect {
		topConnect = currMaxLevel
	}
	for len(s.levelSel) <= topConnect {
		s.levelSel = append(s.levelSel, make([]candidate, 0, idx.maxM0))
	}

	efC := idx.cfg.EfConstruction
	for lc := topConnect; lc >= 0; lc-- {
		b.searchLayer(s, &q, currObj, currDist, efC, lc)
		work := append(s.workBuf[:0], s.results.items...)
		s.workBuf = work
		selected := idx.selectNeighborsHeuristicWith(s, work, idx.layerMaxDegree(lc))
		s.levelSel[lc] = append(s.levelSel[lc][:0], selected...)
		if len(work) > 0 {
			currObj = work[0].id
			currDist = work[0].dist
		}
	}

	for lc := 0; lc <= topConnect; lc++ {
		links := s.levelSel[lc]
		mu := b.lock(nodeID)
		mu.Lock()
		idx.setNeighborsLocked(nodeID, lc, links)
		mu.Unlock()

		layerCap := idx.layerMaxDegree(lc)
		for _, sel := range links {
			nb := sel.id
			if nb == nodeID {
				continue
			}
			b.addBackLink(s, nb, nodeID, sel.dist, lc, layerCap)
		}
	}

	if holdEP {
		idx.entryPoint = int32(nodeID)
		idx.maxLevel = int32(level)
		b.epMu.Unlock()
	}
}

// backLinkAttempts bounds how often addBackLink retries an optimistic prune
// whose snapshot went stale before it falls back to pruning under the lock.
const backLinkAttempts = 3

// addBackLink adds the link from->to at layer lc. A full list needs the
// diversity prune (one distance per existing neighbor plus the pairwise
// heuristic), which dominates build CPU; doing it under from's stripe lock
// made popular hub nodes a serialization point (measured on 42k real 1024-dim
// rows: ~14% of worker time blocked on stripe locks). The prune therefore runs
// on a snapshot of the list outside the lock, and the result is written only
// if the list is unchanged; otherwise it retries, and after backLinkAttempts
// it prunes under the lock. Without concurrent writers the snapshot is always
// current, so the outcome is exactly addLinkWith's.
func (b *ParallelBuilder) addBackLink(s *insertScratch, from, to uint32, dist float32, lc, layerCap int) {
	idx := b.idx
	mu := b.lock(from)
	for attempt := 0; ; attempt++ {
		mu.Lock()
		nbrs := idx.neighborsAt(from, lc)
		if attempt == backLinkAttempts-1 || len(nbrs) < layerCap || slices.Contains(nbrs, to) {
			idx.addLinkWith(s, from, to, dist, lc, layerCap)
			mu.Unlock()
			return
		}
		snap := append(s.nbBuf[:0], nbrs...)
		s.nbBuf = snap
		mu.Unlock()

		work := append(s.workBuf[:0], candidate{id: to, dist: dist})
		for _, existing := range snap {
			work = append(work, candidate{id: existing, dist: idx.store.distNodes(from, existing)})
		}
		s.workBuf = work
		selected := idx.selectNeighborsHeuristicWith(s, work, layerCap)

		mu.Lock()
		if slices.Equal(idx.neighborsAt(from, lc), snap) {
			idx.setNeighborsLocked(from, lc, selected)
			mu.Unlock()
			return
		}
		mu.Unlock()
	}
}

// copyNeighbors copies u's neighbor ids at layer lc into s.nbBuf under u's
// stripe read lock and returns them.
func (b *ParallelBuilder) copyNeighbors(s *insertScratch, u uint32, lc int) []uint32 {
	mu := b.lock(u)
	mu.RLock()
	s.nbBuf = append(s.nbBuf[:0], b.idx.neighborsAt(u, lc)...)
	mu.RUnlock()
	return s.nbBuf
}

func (b *ParallelBuilder) greedyDescentLayer(s *insertScratch, q *searchQuery, currObj uint32, currDist float32, lc int) (uint32, float32) {
	idx := b.idx
	for {
		changed := false
		for _, nb := range b.copyNeighbors(s, currObj, lc) {
			d := idx.store.distQuery(q, nb)
			if d < currDist {
				currDist = d
				currObj = nb
				changed = true
			}
		}
		if !changed {
			return currObj, currDist
		}
	}
}

// searchLayer is searchLayerInsertLocked with per-worker scratch and
// neighbor lists read under their stripe locks. Results land in s.results.
func (b *ParallelBuilder) searchLayer(s *insertScratch, q *searchQuery, ep uint32, epDist float32, ef, lc int) {
	idx := b.idx
	gen := s.nextVisitGen(idx.store.count)
	visited := s.visited
	cands := &s.candidates
	res := &s.results

	cands.reset()
	res.reset()
	visited[ep] = gen
	cands.push(ep, epDist)
	res.push(ep, epDist)

	for cands.len() > 0 {
		c := cands.pop()
		if res.len() >= ef && c.dist > res.topDist() {
			break
		}
		for _, nb := range b.copyNeighbors(s, c.id, lc) {
			if visited[nb] == gen {
				continue
			}
			visited[nb] = gen
			d := idx.store.distQuery(q, nb)
			if res.len() < ef {
				cands.push(nb, d)
				res.push(nb, d)
			} else if d < res.topDist() {
				cands.push(nb, d)
				res.replaceTop(nb, d)
			}
		}
	}
}
