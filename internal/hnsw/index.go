package hnsw

import (
	"fmt"
	"math"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

// Index is a concurrent-safe, zero-alloc-search, SIMD-accelerated HNSW vector index.
//
// All vector data and graph adjacency lists live in pointer-free contiguous slabs
// so the Go garbage collector incurs zero per-node scan overhead.
type Index struct {
	mu sync.RWMutex
	searchGraph

	mL float64 // 1 / ln(M)

	// Document ID mapping.
	docIDs   []uint64      // dense nodeID -> external docID
	idToNode idxutil.IDMap // live docID -> dense nodeID

	// Deterministic PRNG state for level generation (protected by mu.Lock).
	rngState uint64

	// Single-writer insert scratch (protected by mu.Lock).
	ins insertScratch
}

// searchGraph owns the slabs and scratch pool common to both representations.
// Callers hold the mutable index lock or a sealed reader pin for the entire
// operation. External IDs stay in the owning index's native ordinal table.
type searchGraph struct {
	cfg Config

	dim   int
	maxM  int // max links per upper layer (cfg.M)
	maxM0 int // max links on layer 0 (2 * cfg.M)

	store vectorStore

	// Flat pointer-free graph representation:
	// Layer 0: node u's neighbors are l0Neighbors[u*maxM0 : u*maxM0 + l0Count[u]].
	l0Neighbors []uint32
	l0Count     []uint16

	// Upper layers (level >= 1):
	// nodeLevels[u] is node u's top layer (0..maxAllowedLevel).
	// If nodeLevels[u] >= 1, layer l (1..nodeLevels[u]) occupies slot = upperOffset[u] + (l-1),
	// with neighbors at upperNeighbors[slot*maxM : slot*maxM + upperCounts[slot]].
	nodeLevels     []uint8
	upperOffset    []uint32
	upperNeighbors []uint32
	upperCounts    []uint16

	// Entry point state (-1 when index has no nodes).
	entryPoint int32
	maxLevel   int32

	deleted      []uint64 // tombstone bitset (1 bit per nodeID)
	deletedCount int

	// Zero-alloc concurrent search scratch:
	// 1-slot atomic fast path (immune to runtime.GC) + sync.Pool overflow for concurrent readers.
	fastScratch atomic.Pointer[SearchScratch]
	scratchPool sync.Pool
}

// New creates a new empty HNSW index with the given Config.
func New(cfg Config) (*Index, error) {
	norm, err := cfg.normalize()
	if err != nil {
		return nil, err
	}
	store, err := newVectorStore(norm.Dim, norm.Metric, norm.Quantization, norm.KeepFloat32, norm.InitialCapacity)
	if err != nil {
		return nil, err
	}
	maxM0Val := norm.M * 2
	idx := &Index{
		searchGraph: searchGraph{
			cfg:        norm,
			dim:        norm.Dim,
			maxM:       norm.M,
			maxM0:      maxM0Val,
			store:      store,
			entryPoint: -1,
			maxLevel:   -1,
		},
		mL:       1.0 / math.Log(float64(norm.M)),
		rngState: norm.Seed,
		ins:      newInsertScratch(norm.Dim, norm.Quantization, norm.InitialCapacity),
	}
	idx.idToNode.Init(norm.InitialCapacity)
	if norm.InitialCapacity > 0 {
		if err := idx.reserveGraph(norm.InitialCapacity); err != nil {
			return nil, err
		}
	}
	return idx, nil
}

func (idx *Index) reserveGraph(capNodes int) error {
	if capNodes <= 0 {
		return nil
	}
	l0Total := int64(capNodes) * int64(idx.maxM0)
	if l0Total > math.MaxInt {
		return fmt.Errorf("%w: layer-0 slab size %d overflows int", ErrIndexFull, l0Total)
	}
	if cap(idx.l0Neighbors) < int(l0Total) {
		next := make([]uint32, len(idx.l0Neighbors), int(l0Total))
		copy(next, idx.l0Neighbors)
		idx.l0Neighbors = next
	}
	if cap(idx.l0Count) < capNodes {
		next := make([]uint16, len(idx.l0Count), capNodes)
		copy(next, idx.l0Count)
		idx.l0Count = next
	}
	if cap(idx.nodeLevels) < capNodes {
		next := make([]uint8, len(idx.nodeLevels), capNodes)
		copy(next, idx.nodeLevels)
		idx.nodeLevels = next
	}
	if cap(idx.upperOffset) < capNodes {
		next := make([]uint32, len(idx.upperOffset), capNodes)
		copy(next, idx.upperOffset)
		idx.upperOffset = next
	}
	if cap(idx.docIDs) < capNodes {
		next := make([]uint64, len(idx.docIDs), capNodes)
		copy(next, idx.docIDs)
		idx.docIDs = next
	}
	words := int((uint64(capNodes) + 63) / 64)
	if cap(idx.deleted) < words {
		next := make([]uint64, len(idx.deleted), words)
		copy(next, idx.deleted)
		idx.deleted = next
	}
	// ~1/(M-1) expected upper slots per node.
	estUpperSlots := capNodes/idx.maxM + 16
	if cap(idx.upperCounts) < estUpperSlots {
		next := make([]uint16, len(idx.upperCounts), estUpperSlots)
		copy(next, idx.upperCounts)
		idx.upperCounts = next
	}
	upperTotal := int64(estUpperSlots) * int64(idx.maxM)
	if upperTotal <= math.MaxInt && cap(idx.upperNeighbors) < int(upperTotal) {
		next := make([]uint32, len(idx.upperNeighbors), int(upperTotal))
		copy(next, idx.upperNeighbors)
		idx.upperNeighbors = next
	}
	return nil
}

// Config returns a copy of the normalized index configuration.
func (idx *Index) Config() Config {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.cfg
}

// Len returns the number of live (non-deleted) vectors currently indexed.
func (idx *Index) Len() int {
	idx.mu.RLock()
	n := idx.store.count - idx.deletedCount
	idx.mu.RUnlock()
	return n
}

// TotalNodes returns the total allocated nodes including tombstoned nodes.
func (idx *Index) TotalNodes() int {
	idx.mu.RLock()
	n := idx.store.count
	idx.mu.RUnlock()
	return n
}

// Contains reports whether docID is currently live in the index.
func (idx *Index) Contains(docID uint64) bool {
	idx.mu.RLock()
	_, ok := idx.idToNode.Get(docID)
	idx.mu.RUnlock()
	return ok
}

// Delete soft-deletes docID by setting its tombstone bit.
// Returns true if docID was live and deleted, false otherwise.
func (idx *Index) Delete(docID uint64) bool {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	nodeID, ok := idx.idToNode.Delete(docID)
	if !ok {
		return false
	}
	idx.setDeletedLocked(nodeID)
	return true
}

func (idx *Index) setDeletedLocked(nodeID uint32) {
	word := int(nodeID >> 6)
	mask := uint64(1) << (nodeID & 63)
	if idx.deleted[word]&mask == 0 {
		idx.deleted[word] |= mask
		idx.deletedCount++
	}
}

// Stats returns a snapshot of index counts and memory accounting.
func (idx *Index) Stats() Stats {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	vecBytes := idx.store.vectorBytes()
	graphBytes := int64(len(idx.l0Neighbors))*4 +
		int64(len(idx.l0Count))*2 +
		int64(len(idx.nodeLevels)) +
		int64(len(idx.upperOffset))*4 +
		int64(len(idx.upperNeighbors))*4 +
		int64(len(idx.upperCounts))*2
	metaBytes := int64(len(idx.docIDs))*8 +
		int64(len(idx.deleted))*8 +
		idx.idToNode.Bytes()

	return Stats{
		Dim:            idx.dim,
		Metric:         idx.cfg.Metric,
		Quantization:   idx.cfg.Quantization,
		KeepFloat32:    idx.cfg.KeepFloat32,
		M:              idx.maxM,
		MaxM0:          idx.maxM0,
		EfConstruction: idx.cfg.EfConstruction,
		EfSearch:       idx.cfg.EfSearch,
		RerankFactor:   idx.cfg.RerankFactor,
		TotalNodes:     idx.store.count,
		LiveNodes:      idx.store.count - idx.deletedCount,
		DeletedNodes:   idx.deletedCount,
		MaxLevel:       int(idx.maxLevel),
		VectorBytes:    vecBytes,
		GraphBytes:     graphBytes,
		MetadataBytes:  metaBytes,
		EstimatedRAM:   vecBytes + graphBytes + metaBytes,
	}
}

// Insert adds or updates a vector identified by docID.
// If docID already exists in the index, the previous version is tombstoned and
// replaced atomically by the new vector.
func (idx *Index) Insert(docID uint64, vec []float32) error {
	if err := validateVector(vec, idx.dim); err != nil {
		return err
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return idx.insertLocked(docID, vec)
}

// InsertBatch inserts a batch of vectors under a single lock acquisition.
// All vectors are validated before mutating the index.
func (idx *Index) InsertBatch(docIDs []uint64, vectors [][]float32) error {
	if len(docIDs) != len(vectors) {
		return fmt.Errorf("%w: docIDs length %d != vectors length %d", ErrInvalidConfig, len(docIDs), len(vectors))
	}
	for _, v := range vectors {
		if err := validateVector(v, idx.dim); err != nil {
			return err
		}
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	need := idx.store.count + len(docIDs)
	if err := idx.store.reserve(need); err != nil {
		return err
	}
	if err := idx.reserveGraph(need); err != nil {
		return err
	}
	for i, id := range docIDs {
		if err := idx.insertLocked(id, vectors[i]); err != nil {
			return err
		}
	}
	return nil
}

func (idx *Index) insertLocked(docID uint64, vec []float32) error {
	prepared := vec
	if idx.cfg.Metric == MetricCosine {
		normalizeL2Into(vec, idx.ins.normBuf)
		prepared = idx.ins.normBuf
	}

	nodeID, err := idx.store.appendPrepared(prepared, idx.ins.sq8Buf, idx.ins.sq4Buf)
	if err != nil {
		return err
	}

	level := idx.randomLevelLocked()
	if err := idx.allocGraphNodeLocked(nodeID, docID, level); err != nil {
		// Roll back store count cleanly on overflow.
		idx.store.count--
		if idx.store.keepF32 {
			idx.store.f32 = idx.store.f32[:idx.store.count*idx.dim]
		}
		if idx.store.quant == QuantSQ8 {
			idx.store.sq8 = idx.store.sq8[:idx.store.count*idx.dim]
			idx.store.meta = idx.store.meta[:idx.store.count]
		}
		if idx.store.quant == QuantSQ4 {
			idx.store.sq4 = idx.store.sq4[:idx.store.count*idx.store.sq4Stride]
			idx.store.sq4Meta = idx.store.sq4Meta[:idx.store.count]
		}
		return err
	}

	// If docID already existed, tombstone the previous node now that allocation succeeded.
	if oldNode, exists := idx.idToNode.Set(docID, nodeID); exists {
		idx.setDeletedLocked(oldNode)
	}

	// First node becomes entry point.
	if idx.entryPoint < 0 {
		idx.entryPoint = int32(nodeID)
		idx.maxLevel = int32(level)
		return nil
	}

	// Build searchQuery directly referencing the newly stored node data.
	var q searchQuery
	q.dimF = idx.store.dimF
	if idx.store.keepF32 {
		q.f32 = idx.store.vecF32(nodeID)
	} else {
		q.f32 = prepared
	}
	if idx.store.quant == QuantSQ8 {
		q.sq8 = idx.store.vecSQ8(nodeID)
		q.meta = idx.store.meta[nodeID]
		q.dimOa = q.dimF * q.meta.offset
	} else if idx.store.quant == QuantSQ4 && idx.cfg.Metric != MetricL2 {
		scale, sumQ, scaledSumQ8, ok := quantizeQuerySymI8Split(q.f32, idx.ins.sq4Even, idx.ins.sq4Odd)
		q.sumQ = sumQ
		if ok {
			q.sq4Even = idx.ins.sq4Even
			q.sq4Odd = idx.ins.sq4Odd
			q.sq4QScale = scale
			q.sq4QSum = scaledSumQ8
			q.sq4UseI8 = true
		}
	}

	currObj := uint32(idx.entryPoint)
	currDist := idx.store.distQuery(&q, currObj)
	currMaxLevel := int(idx.maxLevel)

	// Phase 1: Greedy descent from maxLevel down to level+1.
	for lc := currMaxLevel; lc > level; lc-- {
		currObj, currDist = idx.greedyDescentLayer(&q, currObj, currDist, lc)
	}

	// Phase 2: Search and bidirectionally link from min(level, currMaxLevel) down to 0.
	topConnect := level
	if currMaxLevel < topConnect {
		topConnect = currMaxLevel
	}

	efC := idx.cfg.EfConstruction
	for lc := topConnect; lc >= 0; lc-- {
		idx.searchLayerInsertLocked(&q, currObj, currDist, efC, lc)

		// Copy candidates out of max-heap into workBuf for heuristic pruning.
		work := idx.ins.workBuf[:0]
		work = append(work, idx.ins.results.items...)
		idx.ins.workBuf = work

		selectLimit := idx.maxM
		if lc == 0 {
			selectLimit = idx.maxM0
		}
		selected := idx.selectNeighborsHeuristicLocked(work, selectLimit)

		// Capture next lower-layer entry seed and copy selected links into
		// dedicated linkBuf before addLinkLocked reuses workBuf/selected.
		nextObj, nextDist := currObj, currDist
		if len(work) > 0 {
			nextObj = work[0].id
			nextDist = work[0].dist
		}
		links := append(idx.ins.linkBuf[:0], selected...)
		idx.ins.linkBuf = links

		// Write nodeID's own neighbor list at layer lc.
		idx.setNeighborsLocked(nodeID, lc, links)

		// Add bidirectional back-links from each selected neighbor to nodeID.
		layerCap := idx.layerMaxDegree(lc)
		for _, sel := range links {
			nb := sel.id
			if nb == nodeID {
				continue
			}
			idx.addLinkLocked(nb, nodeID, sel.dist, lc, layerCap)
		}

		currObj = nextObj
		currDist = nextDist
	}

	if level > currMaxLevel {
		idx.entryPoint = int32(nodeID)
		idx.maxLevel = int32(level)
	}
	return nil
}

func (idx *Index) allocGraphNodeLocked(nodeID uint32, docID uint64, level int) error {
	if int64(len(idx.l0Neighbors))+int64(idx.maxM0) > math.MaxInt {
		return ErrIndexFull
	}
	if level > 0 {
		if int64(len(idx.upperCounts))+int64(level) > math.MaxUint32 {
			return ErrIndexFull
		}
		if int64(len(idx.upperNeighbors))+int64(level)*int64(idx.maxM) > math.MaxInt {
			return ErrIndexFull
		}
	}

	idx.docIDs = append(idx.docIDs, docID)
	idx.nodeLevels = append(idx.nodeLevels, uint8(level))
	idx.l0Count = append(idx.l0Count, 0)

	// Grow l0Neighbors by maxM0 zero entries.
	oldLen := len(idx.l0Neighbors)
	needLen := oldLen + idx.maxM0
	if cap(idx.l0Neighbors) < needLen {
		newCap := cap(idx.l0Neighbors) * 2
		if newCap < needLen {
			newCap = needLen
		}
		if newCap < 64*idx.maxM0 {
			newCap = 64 * idx.maxM0
		}
		next := make([]uint32, needLen, newCap)
		copy(next, idx.l0Neighbors)
		idx.l0Neighbors = next
	} else {
		idx.l0Neighbors = idx.l0Neighbors[:needLen]
		clear(idx.l0Neighbors[oldLen:needLen])
	}

	// Ensure tombstone bitset covers nodeID.
	needWords := int(nodeID>>6) + 1
	for len(idx.deleted) < needWords {
		idx.deleted = append(idx.deleted, 0)
	}

	if level > 0 {
		slotStart := uint32(len(idx.upperCounts))
		idx.upperOffset = append(idx.upperOffset, slotStart)
		for i := 0; i < level; i++ {
			idx.upperCounts = append(idx.upperCounts, 0)
		}
		oldU := len(idx.upperNeighbors)
		needU := oldU + level*idx.maxM
		if cap(idx.upperNeighbors) < needU {
			newCap := cap(idx.upperNeighbors) * 2
			if newCap < needU {
				newCap = needU
			}
			next := make([]uint32, needU, newCap)
			copy(next, idx.upperNeighbors)
			idx.upperNeighbors = next
		} else {
			idx.upperNeighbors = idx.upperNeighbors[:needU]
			clear(idx.upperNeighbors[oldU:needU])
		}
	} else {
		idx.upperOffset = append(idx.upperOffset, 0)
	}
	return nil
}

func (idx *Index) layerMaxDegree(lc int) int {
	if lc == 0 {
		return idx.maxM0
	}
	return idx.maxM
}

func (idx *Index) neighborsAt(nodeID uint32, lc int) []uint32 {
	if lc == 0 {
		base := int(nodeID) * idx.maxM0
		deg := int(idx.l0Count[nodeID])
		return idx.l0Neighbors[base : base+deg]
	}
	slot := int(idx.upperOffset[nodeID]) + (lc - 1)
	base := slot * idx.maxM
	deg := int(idx.upperCounts[slot])
	return idx.upperNeighbors[base : base+deg]
}

func (idx *Index) setNeighborsLocked(nodeID uint32, lc int, selected []candidate) {
	if lc == 0 {
		base := int(nodeID) * idx.maxM0
		n := len(selected)
		if n > idx.maxM0 {
			n = idx.maxM0
		}
		dst := idx.l0Neighbors[base : base+n]
		for i := 0; i < n; i++ {
			dst[i] = selected[i].id
		}
		idx.l0Count[nodeID] = uint16(n)
		return
	}
	slot := int(idx.upperOffset[nodeID]) + (lc - 1)
	base := slot * idx.maxM
	n := len(selected)
	if n > idx.maxM {
		n = idx.maxM
	}
	dst := idx.upperNeighbors[base : base+n]
	for i := 0; i < n; i++ {
		dst[i] = selected[i].id
	}
	idx.upperCounts[slot] = uint16(n)
}

func (idx *Index) addLinkLocked(from, to uint32, dist float32, lc, layerCap int) {
	idx.addLinkWith(&idx.ins, from, to, dist, lc, layerCap)
}

// addLinkWith adds the directed link from->to at layer lc using scratch s for
// diversity pruning when from's list is full. The caller must exclusively own
// from's neighbor lists (idx.mu write lock, or from's stripe lock during a
// parallel build).
func (idx *Index) addLinkWith(s *insertScratch, from, to uint32, dist float32, lc, layerCap int) {
	if lc == 0 {
		base := int(from) * idx.maxM0
		deg := int(idx.l0Count[from])
		nbrs := idx.l0Neighbors[base : base+deg]
		for _, existing := range nbrs {
			if existing == to {
				return
			}
		}
		if deg < layerCap {
			idx.l0Neighbors[base+deg] = to
			idx.l0Count[from] = uint16(deg + 1)
			return
		}
		// Neighbor list full: prune with diversity heuristic.
		work := s.workBuf[:0]
		work = append(work, candidate{id: to, dist: dist})
		for _, existing := range nbrs {
			work = append(work, candidate{id: existing, dist: idx.store.distNodes(from, existing)})
		}
		s.workBuf = work
		selected := idx.selectNeighborsHeuristicWith(s, work, layerCap)
		idx.setNeighborsLocked(from, 0, selected)
		return
	}

	slot := int(idx.upperOffset[from]) + (lc - 1)
	base := slot * idx.maxM
	deg := int(idx.upperCounts[slot])
	nbrs := idx.upperNeighbors[base : base+deg]
	for _, existing := range nbrs {
		if existing == to {
			return
		}
	}
	if deg < layerCap {
		idx.upperNeighbors[base+deg] = to
		idx.upperCounts[slot] = uint16(deg + 1)
		return
	}
	work := s.workBuf[:0]
	work = append(work, candidate{id: to, dist: dist})
	for _, existing := range nbrs {
		work = append(work, candidate{id: existing, dist: idx.store.distNodes(from, existing)})
	}
	s.workBuf = work
	selected := idx.selectNeighborsHeuristicWith(s, work, layerCap)
	idx.setNeighborsLocked(from, lc, selected)
}

// selectNeighborsHeuristicLocked implements Malkov & Yashunin (2018) Algorithm 4
// with keepPrunedConnections=true for superior recall on clustered embeddings.
// Mutates work in place (sorting ascending by distance) and returns a slice
// backed by idx.ins.selected.
func (idx *Index) selectNeighborsHeuristicLocked(work []candidate, maxConn int) []candidate {
	return idx.selectNeighborsHeuristicWith(&idx.ins, work, maxConn)
}

// selectNeighborsHeuristicWith is selectNeighborsHeuristicLocked with explicit
// scratch; the returned slice is backed by s.selected. It reads only immutable
// vector data, so parallel builders call it with per-worker scratch.
func (idx *Index) selectNeighborsHeuristicWith(s *insertScratch, work []candidate, maxConn int) []candidate {
	sortCandidates(work)
	if len(work) <= maxConn {
		sel := s.selected[:0]
		sel = append(sel, work...)
		s.selected = sel
		return sel
	}
	sel := s.selected[:0]
	disc := s.discarded[:0]

	for _, e := range work {
		if len(sel) >= maxConn {
			break
		}
		good := true
		for _, r := range sel {
			if idx.store.distNodes(e.id, r.id) < e.dist {
				good = false
				break
			}
		}
		if good {
			sel = append(sel, e)
		} else {
			disc = append(disc, e)
		}
	}

	// Keep closest pruned connections if diversity filtering left unused slots.
	for _, d := range disc {
		if len(sel) >= maxConn {
			break
		}
		sel = append(sel, d)
	}
	s.selected = sel
	s.discarded = disc
	return sel
}

// randomLevelLocked generates an exponentially decaying HNSW level using a
// deterministic splitmix64 PRNG (zero allocations).
func (idx *Index) randomLevelLocked() int {
	idx.rngState += 0x9e3779b97f4a7c15
	z := idxutil.SplitMix64(idx.rngState)
	// Map to uniform float64 in (0, 1] so math.Log is never -Inf.
	u := (float64(z>>11) + 1.0) / float64(uint64(1)<<53)
	level := int(math.Floor(-math.Log(u) * idx.mL))
	if level < 0 {
		return 0
	}
	if level > maxAllowedLevel {
		return maxAllowedLevel
	}
	return level
}

// searchLayerInsertLocked performs efConstruction search at layer lc using
// idx.ins scratch buffers (no tombstone filtering: deleted nodes remain routing hubs).
func (idx *Index) searchLayerInsertLocked(q *searchQuery, ep uint32, epDist float32, ef, lc int) {
	ins := &idx.ins
	gen := ins.nextVisitGen(idx.store.count)
	visited := ins.visited
	cands := &ins.candidates
	res := &ins.results

	cands.reset()
	res.reset()
	visited[ep] = gen
	cands.push(ep, epDist)
	res.push(ep, epDist)

	if lc == 0 {
		l0Neighbors := idx.l0Neighbors
		l0Count := idx.l0Count
		maxM0 := idx.maxM0
		for cands.len() > 0 {
			c := cands.pop()
			if res.len() >= ef && c.dist > res.topDist() {
				break
			}
			base := int(c.id) * maxM0
			end := base + int(l0Count[c.id])
			for _, nb := range l0Neighbors[base:end] {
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
		return
	}

	upperOffset := idx.upperOffset
	upperNeighbors := idx.upperNeighbors
	upperCounts := idx.upperCounts
	maxM := idx.maxM
	lcMinus1 := lc - 1

	for cands.len() > 0 {
		c := cands.pop()
		if res.len() >= ef && c.dist > res.topDist() {
			break
		}
		slot := int(upperOffset[c.id]) + lcMinus1
		base := slot * maxM
		end := base + int(upperCounts[slot])
		for _, nb := range upperNeighbors[base:end] {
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
