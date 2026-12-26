package hnsw

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
)

// RoutingMode selects how docIDs are partitioned across shards in a DistributedIndex.
type RoutingMode uint8

const (
	// RoutingConsistentHash maps docIDs uniformly across shards via Jump Consistent
	// Hashing over splitmix64(docID), achieving O(log N) lookup with 0 allocations
	// and minimal key movement when shard counts change.
	RoutingConsistentHash RoutingMode = iota
	// RoutingRange partitions docIDs across shards using strictly ascending
	// upper-exclusive split boundaries (DistributedConfig.RangeBounds).
	RoutingRange
)

// String returns the canonical name of the routing mode.
func (r RoutingMode) String() string {
	switch r {
	case RoutingConsistentHash:
		return "consistent_hash"
	case RoutingRange:
		return "range"
	default:
		return fmt.Sprintf("RoutingMode(%d)", uint8(r))
	}
}

// Sentinel errors returned by DistributedIndex operations.
var (
	ErrNoShards      = errors.New("hnsw: distributed index requires at least one shard")
	ErrAllShardsFail = errors.New("hnsw: all shards failed during distributed search")
	ErrReadOnlyShard = errors.New("hnsw: target shard does not implement ShardMutator")
)

// ShardSearcher is the minimal read interface implemented by a local or remote
// HNSW shard participating in a DistributedIndex scatter-gather search.
type ShardSearcher interface {
	// ShardID returns the stable identifier of this shard.
	ShardID() uint32
	// SearchShardInto finds up to k approximate nearest neighbors to query matching
	// filter (or all live vectors when filter == nil), appending results sorted
	// ascending by (Distance, ID) into dst[:0].
	// Local implementations reuse scratch (when non-nil) for 0 B/op, 0 allocs/op.
	SearchShardInto(ctx context.Context, query []float32, k, ef int, filter func(docID uint64) bool, scratch *SearchScratch, dst []SearchResult) ([]SearchResult, error)
}

// ShardMutator is an optional interface implemented by writable shards (such as
// LocalShardAdapter) enabling routed Insert, Update, Delete, and Len.
type ShardMutator interface {
	Insert(docID uint64, vec []float32) error
	Delete(docID uint64) bool
	Len() int
}

// ShardExactScorer is an optional interface implemented by shards supporting
// 2-phase distributed exact F32 reranking: Phase 1 gathers cheap quantized
// (SQ4/SQ8) candidates and Phase 2 scores exact float32 distances only for the
// winning global candidates owned by this shard.
type ShardExactScorer interface {
	// SearchCoarseInto performs Phase-1 quantized search without local F32 rerank.
	SearchCoarseInto(ctx context.Context, query []float32, k, ef int, filter func(docID uint64) bool, scratch *SearchScratch, dst []SearchResult) ([]SearchResult, error)
	// ScoreExactBatch computes exact distances for docIDs into outDists and records
	// whether each docID is live in outFound. Runs with 0 allocs/op when warmed.
	ScoreExactBatch(ctx context.Context, query []float32, docIDs []uint64, scratch *SearchScratch, outDists []float32, outFound []bool) error
}

// LocalShardAdapter wraps an in-process *Index to satisfy ShardSearcher,
// ShardMutator, and ShardExactScorer with 0 B/op, 0 allocs/op on warm searches.
type LocalShardAdapter struct {
	id  uint32
	idx *Index
}

// NewLocalShardAdapter wraps idx with the given shardID.
func NewLocalShardAdapter(shardID uint32, idx *Index) *LocalShardAdapter {
	return &LocalShardAdapter{id: shardID, idx: idx}
}

// Index returns the underlying *Index.
func (a *LocalShardAdapter) Index() *Index {
	return a.idx
}

// ShardID returns the adapter's shard identifier.
func (a *LocalShardAdapter) ShardID() uint32 {
	return a.id
}

// Insert inserts or updates a vector on the underlying index.
func (a *LocalShardAdapter) Insert(docID uint64, vec []float32) error {
	return a.idx.Insert(docID, vec)
}

// Delete soft-deletes docID on the underlying index.
func (a *LocalShardAdapter) Delete(docID uint64) bool {
	return a.idx.Delete(docID)
}

// Len returns the number of live vectors stored on this shard.
func (a *LocalShardAdapter) Len() int {
	return a.idx.Len()
}

// SearchShardInto searches the wrapped local *Index reusing scratch with 0 allocs/op.
func (a *LocalShardAdapter) SearchShardInto(ctx context.Context, query []float32, k, ef int, filter func(docID uint64) bool, scratch *SearchScratch, dst []SearchResult) ([]SearchResult, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return dst[:0], err
		}
	}
	return a.idx.SearchFilteredWithScratch(query, k, ef, filter, scratch, dst)
}

// SearchCoarseInto performs Phase-1 quantized search without local F32 reranking.
func (a *LocalShardAdapter) SearchCoarseInto(ctx context.Context, query []float32, k, ef int, filter func(docID uint64) bool, scratch *SearchScratch, dst []SearchResult) ([]SearchResult, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return dst[:0], err
		}
	}
	return a.idx.SearchCoarseFilteredWithScratch(query, k, ef, filter, scratch, dst)
}

// ScoreExactBatch scores exact F32 (or asymmetric fallback) distances for docIDs.
func (a *LocalShardAdapter) ScoreExactBatch(ctx context.Context, query []float32, docIDs []uint64, scratch *SearchScratch, outDists []float32, outFound []bool) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return a.idx.ScoreExactBatchWithScratch(query, docIDs, scratch, outDists, outFound)
}

// ShardOverfetchK computes an adaptive per-shard fetch size k_shard so merging
// results across numShards shards matches global single-index Top-K recall even
// under heavily skewed shard distributions.
//
// Derivation: under 1.5x skew margin with Binomial tail union-bound across
// numShards shards (failure probability < 0.01),
//
//	mu = 1.5 * globalK / numShards
//	sigma = sqrt(mu * max(0.25, 1 - 1/numShards))
//	z = sqrt(2 * ln(100 * numShards))
//	k_shard = clamp(max(ceil(mu + z*sigma), min(globalK, 8)), 1, globalK)
//
// For small globalK (e.g. k=10, numShards=8 -> k_shard=8), this preserves near-100%
// recall even when 80% of the global top-10 cluster on a single hot shard; for larger
// globalK (e.g. k=100, numShards=8 -> k_shard=34), it cuts fan-in by ~66%.
func ShardOverfetchK(globalK, numShards int) int {
	if globalK <= 0 {
		return 0
	}
	if numShards <= 1 || globalK == 1 {
		return globalK
	}
	s := float64(numShards)
	mu := 1.5 * float64(globalK) / s
	pComp := 1.0 - 1.0/s
	if pComp < 0.25 {
		pComp = 0.25
	}
	sigma := math.Sqrt(mu * pComp)
	z := math.Sqrt(2.0 * math.Log(100.0*s))
	over := int(math.Ceil(mu + z*sigma))

	floorMin := 8
	if globalK < floorMin {
		floorMin = globalK
	}
	if over < floorMin {
		over = floorMin
	}
	if over > globalK {
		over = globalK
	}
	if over < 1 {
		return 1
	}
	return over
}

// DistributedConfig configures a DistributedIndex scatter-gather coordinator.
type DistributedConfig struct {
	// Routing selects consistent hashing (default) or range partitioning.
	Routing RoutingMode
	// RangeBounds specifies strictly ascending upper-exclusive docID split keys
	// of length len(shards)-1 when Routing == RoutingRange:
	//   shard 0:            docID < RangeBounds[0]
	//   shard i:            RangeBounds[i-1] <= docID < RangeBounds[i]
	//   shard len(shards)-1: docID >= RangeBounds[len(shards)-2]
	RangeBounds []uint64
	// ParallelWorkers controls scatter-gather execution concurrency:
	//   0 (default): sequential zero-alloc execution (no background goroutines)
	//   >0: pre-started reusable worker pool of min(ParallelWorkers, len(shards))
	//       goroutines (call Close() when done to stop workers cleanly).
	ParallelWorkers int
	// DefaultEfSearch is the default ef passed to shards when caller passes ef <= 0.
	// If 0, shards use their own configured EfSearch.
	DefaultEfSearch int
	// AllowPartialShards allows Search to succeed with PartialResult metadata when
	// one or more shards fail or time out, as long as at least one shard succeeds.
	AllowPartialShards bool
	// TwoPhaseRerank enables 2-phase distributed exact F32 reranking:
	// Phase 1 runs cheap quantized search across shards and merges top k*RerankFactor
	// global winners; Phase 2 scores exact F32 only on the owning shards for those winners.
	TwoPhaseRerank bool
	// RerankFactor multiplies global k to determine the Phase-1 global shortlist
	// size when TwoPhaseRerank is true (defaults to DefaultRerankFactor = 4).
	RerankFactor int
}

// ShardError records an individual shard error encountered during distributed search.
type ShardError struct {
	ShardID uint32
	Err     error
}

// PartialResult reports shard availability, cross-shard deduplication, and
// 2-phase rerank statistics from a distributed search.
type PartialResult struct {
	TotalShards      int
	SucceededShards  int
	FailedShards     int
	Partial          bool // true when 0 < FailedShards < TotalShards (or Phase-2 partial fallback)
	Deduplicated     int  // duplicate docIDs collapsed across overlapping shards
	RerankCandidates int  // global candidates scored in Phase-2 F32 rerank (0 if single-phase)
	Errors           []ShardError
}

type mergeEntry struct {
	shardIdx int
	elemIdx  int
	res      SearchResult
}

type mergeMinHeap struct {
	items []mergeEntry
}

func (h *mergeMinHeap) reset() {
	h.items = h.items[:0]
}

func (h *mergeMinHeap) len() int {
	return len(h.items)
}

func mergeEntryLess(a, b mergeEntry) bool {
	aNaN := a.res.Distance != a.res.Distance
	bNaN := b.res.Distance != b.res.Distance
	if aNaN || bNaN {
		if aNaN != bNaN {
			return !aNaN
		}
		if a.res.ID != b.res.ID {
			return a.res.ID < b.res.ID
		}
		return a.shardIdx < b.shardIdx
	}
	if a.res.Distance != b.res.Distance {
		return a.res.Distance < b.res.Distance
	}
	if a.res.ID != b.res.ID {
		return a.res.ID < b.res.ID
	}
	return a.shardIdx < b.shardIdx
}

func (h *mergeMinHeap) push(e mergeEntry) {
	h.items = append(h.items, e)
	i := len(h.items) - 1
	for i > 0 {
		parent := (i - 1) >> 1
		if !mergeEntryLess(h.items[i], h.items[parent]) {
			break
		}
		h.items[i], h.items[parent] = h.items[parent], h.items[i]
		i = parent
	}
}

func (h *mergeMinHeap) pop() mergeEntry {
	top := h.items[0]
	last := len(h.items) - 1
	h.items[0] = h.items[last]
	h.items = h.items[:last]
	if last > 0 {
		h.siftDown(0)
	}
	return top
}

func (h *mergeMinHeap) replaceTop(e mergeEntry) {
	h.items[0] = e
	h.siftDown(0)
}

func (h *mergeMinHeap) siftDown(i int) {
	n := len(h.items)
	for {
		left := (i << 1) + 1
		if left >= n {
			break
		}
		smallest := left
		if right := left + 1; right < n && mergeEntryLess(h.items[right], h.items[left]) {
			smallest = right
		}
		if !mergeEntryLess(h.items[smallest], h.items[i]) {
			break
		}
		h.items[i], h.items[smallest] = h.items[smallest], h.items[i]
		i = smallest
	}
}

type scatterTask struct {
	job      *scatterJob
	shardIdx int
}

type scatterJob struct {
	ctx         context.Context
	query       []float32
	filter      func(uint64) bool
	shards      []ShardSearcher
	exactScorer []ShardExactScorer
	shardK      int
	ef          int
	coarse      bool
	rerankPhase bool
	scratch     *DistributedScratch
	wg          sync.WaitGroup
}

// DistributedScratch holds caller-owned reusable per-shard SearchScratch buffers,
// per-shard result slices, K-way merge heap, generation-stamped cross-shard dedup
// table, and 2-phase F32 rerank buffers so warm DistributedIndex.SearchInto calls
// run with 0 B/op, 0 allocs/op.
// A DistributedScratch must not be shared concurrently across goroutines.
type DistributedScratch struct {
	shards       []SearchScratch
	shardResults [][]SearchResult
	shardErrs    []error

	mergeHeap mergeMinHeap

	dedupKeys  []uint64
	dedupGen   []uint32
	dedupStamp uint32

	phase1Winners []SearchResult
	phase1Shards  []int

	rerankDocIDs [][]uint64
	rerankPos    [][]int
	rerankDists  [][]float32
	rerankFound  [][]bool
	rerankErrs   []error

	out      []SearchResult
	errBuf   []ShardError
	lastMeta PartialResult

	job scatterJob
}

// NewDistributedScratch pre-allocates reusable scatter-gather scratch memory for
// numShards shards of the given vector dimensionality, quantization mode, expected
// nodes per shard, and maximum expected global k.
func NewDistributedScratch(numShards, dim int, quant Quantization, initNodesPerShard, maxK int) *DistributedScratch {
	if numShards < 1 {
		numShards = 1
	}
	if maxK < 16 {
		maxK = 16
	}
	s := &DistributedScratch{
		shards:        make([]SearchScratch, numShards),
		shardResults:  make([][]SearchResult, numShards),
		shardErrs:     make([]error, numShards),
		mergeHeap:     mergeMinHeap{items: make([]mergeEntry, 0, numShards)},
		phase1Winners: make([]SearchResult, 0, maxK*DefaultRerankFactor),
		phase1Shards:  make([]int, 0, maxK*DefaultRerankFactor),
		rerankDocIDs:  make([][]uint64, numShards),
		rerankPos:     make([][]int, numShards),
		rerankDists:   make([][]float32, numShards),
		rerankFound:   make([][]bool, numShards),
		rerankErrs:    make([]error, numShards),
		out:           make([]SearchResult, 0, maxK),
		errBuf:        make([]ShardError, 0, numShards),
	}
	perShardCap := ShardOverfetchK(maxK*DefaultRerankFactor, numShards)
	if perShardCap < maxK {
		perShardCap = maxK
	}
	for i := 0; i < numShards; i++ {
		s.shards[i] = *newSearchScratch(dim, quant, initNodesPerShard)
		s.shardResults[i] = make([]SearchResult, 0, perShardCap)
		s.rerankDocIDs[i] = make([]uint64, 0, perShardCap)
		s.rerankPos[i] = make([]int, 0, perShardCap)
		s.rerankDists[i] = make([]float32, 0, perShardCap)
		s.rerankFound[i] = make([]bool, 0, perShardCap)
	}
	s.ensureDedupCap(maxK * DefaultRerankFactor)
	return s
}

// NewDistributedScratchFor allocates a DistributedScratch sized for d and maxK,
// inspecting any local shards to pre-size per-shard visited tables and query buffers.
func NewDistributedScratchFor(d *DistributedIndex, maxK int) *DistributedScratch {
	numShards := len(d.shards)
	dim := 0
	var quant Quantization
	maxNodes := 64
	for _, sh := range d.shards {
		if la, ok := sh.(*LocalShardAdapter); ok && la.idx != nil {
			cfg := la.idx.Config()
			if cfg.Dim > dim {
				dim = cfg.Dim
			}
			quant = cfg.Quantization
			if n := la.idx.TotalNodes(); n > maxNodes {
				maxNodes = n
			}
		}
	}
	return NewDistributedScratch(numShards, dim, quant, maxNodes, maxK)
}

// LastMeta returns availability, deduplication, and rerank metadata from the most
// recent SearchInto call using this DistributedScratch.
func (s *DistributedScratch) LastMeta() PartialResult {
	return s.lastMeta
}

func (s *DistributedScratch) ensureShards(numShards int) {
	if len(s.shards) >= numShards {
		return
	}
	old := len(s.shards)
	shards := make([]SearchScratch, numShards)
	copy(shards, s.shards)
	s.shards = shards

	res := make([][]SearchResult, numShards)
	copy(res, s.shardResults)
	s.shardResults = res

	errs := make([]error, numShards)
	copy(errs, s.shardErrs)
	s.shardErrs = errs

	rIDs := make([][]uint64, numShards)
	copy(rIDs, s.rerankDocIDs)
	s.rerankDocIDs = rIDs

	rPos := make([][]int, numShards)
	copy(rPos, s.rerankPos)
	s.rerankPos = rPos

	rDists := make([][]float32, numShards)
	copy(rDists, s.rerankDists)
	s.rerankDists = rDists

	rFound := make([][]bool, numShards)
	copy(rFound, s.rerankFound)
	s.rerankFound = rFound

	rErrs := make([]error, numShards)
	copy(rErrs, s.rerankErrs)
	s.rerankErrs = rErrs

	for i := old; i < numShards; i++ {
		s.shards[i] = *newSearchScratch(0, QuantNone, 64)
	}
	if cap(s.mergeHeap.items) < numShards {
		s.mergeHeap.items = make([]mergeEntry, 0, numShards)
	}
	if cap(s.errBuf) < numShards {
		s.errBuf = make([]ShardError, 0, numShards)
	}
}

func (s *DistributedScratch) ensureDedupCap(limit int) {
	need := 64
	maxInt := int(^uint(0) >> 1)
	if limit > maxInt/4 {
		need = int(uint(1) << (62 - (uint(maxInt) >> 63) + (uint(maxInt) >> 63)))
	} else {
		target := limit * 4
		for need < target {
			need <<= 1
		}
	}
	if len(s.dedupKeys) < need {
		s.dedupKeys = make([]uint64, need)
		s.dedupGen = make([]uint32, need)
		s.dedupStamp = 0
	}
}

func (s *DistributedScratch) nextDedupStamp(limit int) uint32 {
	s.ensureDedupCap(limit)
	s.dedupStamp++
	if s.dedupStamp == 0 {
		clear(s.dedupGen)
		s.dedupStamp = 1
	}
	return s.dedupStamp
}

// dedupTryAdd returns true if docID was not yet seen under stamp, recording it in O(1).
func (s *DistributedScratch) dedupTryAdd(docID uint64, stamp uint32) bool {
	mask := uint64(len(s.dedupKeys) - 1)
	slot := splitmix64(docID) & mask
	keys := s.dedupKeys
	gen := s.dedupGen
	for {
		if gen[slot] != stamp {
			gen[slot] = stamp
			keys[slot] = docID
			return true
		}
		if keys[slot] == docID {
			return false
		}
		slot = (slot + 1) & mask
	}
}

// DistributedIndex coordinates routing, parallel or sequential zero-alloc
// scatter-gather search, cross-shard deduplication, degraded partial-shard
// availability, and optional 2-phase exact F32 reranking across multiple shards.
type DistributedIndex struct {
	cfg          DistributedConfig
	shards       []ShardSearcher
	mutators     []ShardMutator
	exactScorers []ShardExactScorer
	rangeBounds  []uint64

	// Pre-started reusable worker pool when cfg.ParallelWorkers > 0.
	poolMu   sync.RWMutex
	closed   bool
	taskCh   chan scatterTask
	workerWG sync.WaitGroup
}

// NewDistributedIndex constructs a multi-shard HNSW coordinator over shards.
func NewDistributedIndex(cfg DistributedConfig, shards []ShardSearcher) (*DistributedIndex, error) {
	if len(shards) == 0 {
		return nil, ErrNoShards
	}
	if cfg.Routing != RoutingConsistentHash && cfg.Routing != RoutingRange {
		return nil, fmt.Errorf("%w: unsupported routing mode %d", ErrInvalidConfig, cfg.Routing)
	}
	if cfg.ParallelWorkers < 0 {
		return nil, fmt.Errorf("%w: ParallelWorkers %d must be >= 0", ErrInvalidConfig, cfg.ParallelWorkers)
	}
	if cfg.DefaultEfSearch < 0 {
		return nil, fmt.Errorf("%w: DefaultEfSearch %d must be >= 0", ErrInvalidConfig, cfg.DefaultEfSearch)
	}
	if cfg.TwoPhaseRerank && cfg.RerankFactor <= 0 {
		cfg.RerankFactor = DefaultRerankFactor
	}

	var bounds []uint64
	if cfg.Routing == RoutingRange {
		if len(cfg.RangeBounds) != len(shards)-1 {
			return nil, fmt.Errorf("%w: RangeBounds len %d != len(shards)-1 (%d)", ErrInvalidConfig, len(cfg.RangeBounds), len(shards)-1)
		}
		bounds = make([]uint64, len(cfg.RangeBounds))
		copy(bounds, cfg.RangeBounds)
		for i := 1; i < len(bounds); i++ {
			if bounds[i] <= bounds[i-1] {
				return nil, fmt.Errorf("%w: RangeBounds must be strictly ascending at index %d", ErrInvalidConfig, i)
			}
		}
	}

	shardCopy := make([]ShardSearcher, len(shards))
	mutators := make([]ShardMutator, len(shards))
	scorers := make([]ShardExactScorer, len(shards))
	for i, sh := range shards {
		if sh == nil {
			return nil, fmt.Errorf("%w: nil shard at index %d", ErrInvalidConfig, i)
		}
		shardCopy[i] = sh
		if m, ok := sh.(ShardMutator); ok {
			mutators[i] = m
		}
		if es, ok := sh.(ShardExactScorer); ok {
			scorers[i] = es
		}
	}

	d := &DistributedIndex{
		cfg:          cfg,
		shards:       shardCopy,
		mutators:     mutators,
		exactScorers: scorers,
		rangeBounds:  bounds,
	}

	if cfg.ParallelWorkers > 0 && len(shards) > 1 {
		workers := cfg.ParallelWorkers
		if workers > len(shards) {
			workers = len(shards)
		}
		bufSize := len(shards) * 4
		if bufSize < 64 {
			bufSize = 64
		}
		d.taskCh = make(chan scatterTask, bufSize)
		for w := 0; w < workers; w++ {
			d.workerWG.Add(1)
			go d.workerLoop()
		}
	}

	return d, nil
}

// Close shuts down the pre-started worker pool (if any) and waits for all worker
// goroutines to exit cleanly. Safe to call multiple times or on sequential instances.
func (d *DistributedIndex) Close() error {
	d.poolMu.Lock()
	if d.closed || d.taskCh == nil {
		d.closed = true
		d.poolMu.Unlock()
		return nil
	}
	d.closed = true
	close(d.taskCh)
	d.poolMu.Unlock()

	d.workerWG.Wait()
	return nil
}

func (d *DistributedIndex) workerLoop() {
	defer d.workerWG.Done()
	for task := range d.taskCh {
		executeScatterTask(task.job, task.shardIdx)
	}
}

func executeScatterTask(job *scatterJob, shardIdx int) {
	defer job.wg.Done()
	sc := job.scratch
	if !job.rerankPhase {
		var res []SearchResult
		var err error
		if job.coarse && job.exactScorer[shardIdx] != nil {
			res, err = job.exactScorer[shardIdx].SearchCoarseInto(
				job.ctx, job.query, job.shardK, job.ef, job.filter,
				&sc.shards[shardIdx], sc.shardResults[shardIdx],
			)
		} else {
			res, err = job.shards[shardIdx].SearchShardInto(
				job.ctx, job.query, job.shardK, job.ef, job.filter,
				&sc.shards[shardIdx], sc.shardResults[shardIdx],
			)
		}
		sc.shardResults[shardIdx] = res
		sc.shardErrs[shardIdx] = err
		return
	}

	ids := sc.rerankDocIDs[shardIdx]
	if len(ids) == 0 {
		sc.rerankErrs[shardIdx] = nil
		return
	}
	scorer := job.exactScorer[shardIdx]
	if scorer == nil {
		sc.rerankErrs[shardIdx] = nil
		return
	}
	sc.rerankErrs[shardIdx] = scorer.ScoreExactBatch(
		job.ctx, job.query, ids, &sc.shards[shardIdx],
		sc.rerankDists[shardIdx][:len(ids)],
		sc.rerankFound[shardIdx][:len(ids)],
	)
}

// NumShards returns the number of shards registered with this coordinator.
func (d *DistributedIndex) NumShards() int {
	return len(d.shards)
}

// Shard returns the i-th registered ShardSearcher.
func (d *DistributedIndex) Shard(i int) ShardSearcher {
	return d.shards[i]
}

// RouteShard returns the target shard index in [0, NumShards()) for docID.
// Runs with 0 B/op, 0 allocs/op.
func (d *DistributedIndex) RouteShard(docID uint64) int {
	n := len(d.shards)
	if n <= 1 {
		return 0
	}
	if d.cfg.Routing == RoutingRange {
		// Binary search upper-exclusive bounds.
		lo, hi := 0, len(d.rangeBounds)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if docID < d.rangeBounds[mid] {
				hi = mid
			} else {
				lo = mid + 1
			}
		}
		return lo
	}
	return jumpConsistentHash(splitmix64(docID), n)
}

// Insert routes docID to its owning shard and inserts (or upserts) vec.
func (d *DistributedIndex) Insert(docID uint64, vec []float32) error {
	sIdx := d.RouteShard(docID)
	m := d.mutators[sIdx]
	if m == nil {
		return fmt.Errorf("%w: shard %d", ErrReadOnlyShard, d.shards[sIdx].ShardID())
	}
	return m.Insert(docID, vec)
}

// Update routes docID to its owning shard and atomically updates its vector.
func (d *DistributedIndex) Update(docID uint64, vec []float32) error {
	return d.Insert(docID, vec)
}

// Delete routes docID to its owning shard and soft-deletes it.
func (d *DistributedIndex) Delete(docID uint64) (bool, error) {
	sIdx := d.RouteShard(docID)
	m := d.mutators[sIdx]
	if m == nil {
		return false, fmt.Errorf("%w: shard %d", ErrReadOnlyShard, d.shards[sIdx].ShardID())
	}
	return m.Delete(docID), nil
}

// InsertBatch routes and inserts a batch of vectors across shards.
func (d *DistributedIndex) InsertBatch(docIDs []uint64, vectors [][]float32) error {
	if len(docIDs) != len(vectors) {
		return fmt.Errorf("%w: docIDs length %d != vectors length %d", ErrInvalidConfig, len(docIDs), len(vectors))
	}
	for i, id := range docIDs {
		if err := d.Insert(id, vectors[i]); err != nil {
			return err
		}
	}
	return nil
}

// Len returns the total number of live vectors across all writable shards.
func (d *DistributedIndex) Len() int {
	total := 0
	for _, m := range d.mutators {
		if m != nil {
			total += m.Len()
		}
	}
	return total
}

// Search executes a distributed scatter-gather search allocating temporary scratch
// and returning both the global Top-K results and shard availability metadata.
func (d *DistributedIndex) Search(ctx context.Context, query []float32, k int, filter func(docID uint64) bool) ([]SearchResult, PartialResult, error) {
	scratch := NewDistributedScratchFor(d, k)
	res, err := d.SearchWithEfInto(ctx, query, k, d.cfg.DefaultEfSearch, filter, scratch)
	if err != nil {
		return nil, scratch.LastMeta(), err
	}
	out := make([]SearchResult, len(res))
	copy(out, res)
	meta := scratch.LastMeta()
	if len(meta.Errors) > 0 {
		errsCopy := make([]ShardError, len(meta.Errors))
		copy(errsCopy, meta.Errors)
		meta.Errors = errsCopy
	}
	return out, meta, nil
}

// SearchInto executes a zero-alloc distributed scatter-gather search across all
// shards using the caller-owned DistributedScratch.
// The returned slice is backed by scratch and valid until the next SearchInto call
// on the same scratch. Availability/dedup metadata is accessible via scratch.LastMeta().
// On a warm scratch, runs with 0 B/op, 0 allocs/op in both sequential and parallel modes.
func (d *DistributedIndex) SearchInto(ctx context.Context, query []float32, k int, filter func(docID uint64) bool, scratch *DistributedScratch) ([]SearchResult, error) {
	return d.SearchWithEfInto(ctx, query, k, d.cfg.DefaultEfSearch, filter, scratch)
}

// SearchWithEfInto executes a zero-alloc distributed scatter-gather search with an
// explicit per-shard efSearch parameter.
func (d *DistributedIndex) SearchWithEfInto(ctx context.Context, query []float32, k, ef int, filter func(docID uint64) bool, scratch *DistributedScratch) ([]SearchResult, error) {
	if k < 1 {
		return nil, ErrInvalidK
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if scratch == nil {
		scratch = NewDistributedScratchFor(d, k)
	}

	numShards := len(d.shards)
	scratch.ensureShards(numShards)
	scratch.out = scratch.out[:0]
	scratch.errBuf = scratch.errBuf[:0]
	scratch.lastMeta = PartialResult{TotalShards: numShards}

	twoPhase := d.cfg.TwoPhaseRerank
	mergeLimit := k
	if twoPhase {
		if k > math.MaxInt/d.cfg.RerankFactor {
			mergeLimit = math.MaxInt
		} else {
			mergeLimit = k * d.cfg.RerankFactor
		}
	}

	shardK := ShardOverfetchK(mergeLimit, numShards)
	shardEf := ef
	if shardEf > 0 && shardEf < shardK {
		shardEf = shardK
	}

	// Ensure per-shard result slices have capacity >= shardK (0 allocs once warmed).
	for i := 0; i < numShards; i++ {
		if cap(scratch.shardResults[i]) < shardK {
			scratch.shardResults[i] = make([]SearchResult, 0, shardK)
		} else {
			scratch.shardResults[i] = scratch.shardResults[i][:0]
		}
		scratch.shardErrs[i] = nil
	}

	// Phase 1: Scatter across all shards (sequential fast path or zero-alloc worker pool).
	d.scatterPhase1(ctx, query, shardK, shardEf, filter, twoPhase, scratch)

	// Collect shard health / errors.
	succeeded := 0
	for i := 0; i < numShards; i++ {
		if err := scratch.shardErrs[i]; err != nil {
			if !d.cfg.AllowPartialShards {
				scratch.errBuf = append(scratch.errBuf, ShardError{ShardID: d.shards[i].ShardID(), Err: err})
				scratch.lastMeta = PartialResult{
					TotalShards:     numShards,
					SucceededShards: succeeded,
					FailedShards:    1,
					Errors:          scratch.errBuf,
				}
				return nil, fmt.Errorf("hnsw: shard %d search failed: %w", d.shards[i].ShardID(), err)
			}
			scratch.errBuf = append(scratch.errBuf, ShardError{ShardID: d.shards[i].ShardID(), Err: err})
			scratch.shardResults[i] = scratch.shardResults[i][:0]
			continue
		}
		succeeded++
	}
	failed := numShards - succeeded
	if succeeded == 0 {
		scratch.lastMeta = PartialResult{
			TotalShards:     numShards,
			SucceededShards: 0,
			FailedShards:    failed,
			Errors:          scratch.errBuf,
		}
		return nil, fmt.Errorf("%w (%d shards failed; first: shard %d: %v)", ErrAllShardsFail, failed, scratch.errBuf[0].ShardID, scratch.errBuf[0].Err)
	}

	// K-way min-heap merge + cross-shard deduplication (0 B/op, 0 allocs/op).
	heap := &scratch.mergeHeap
	heap.reset()
	for i := 0; i < numShards; i++ {
		if len(scratch.shardResults[i]) > 0 {
			heap.push(mergeEntry{
				shardIdx: i,
				elemIdx:  0,
				res:      scratch.shardResults[i][0],
			})
		}
	}

	stamp := scratch.nextDedupStamp(mergeLimit)
	dedupCount := 0

	if !twoPhase {
		if cap(scratch.out) < k {
			scratch.out = make([]SearchResult, 0, k)
		}
		out := scratch.out[:0]
		for heap.len() > 0 && len(out) < k {
			top := heap.items[0]
			nextIdx := top.elemIdx + 1
			sRes := scratch.shardResults[top.shardIdx]
			if nextIdx < len(sRes) {
				heap.replaceTop(mergeEntry{
					shardIdx: top.shardIdx,
					elemIdx:  nextIdx,
					res:      sRes[nextIdx],
				})
			} else {
				heap.pop()
			}

			if !scratch.dedupTryAdd(top.res.ID, stamp) {
				dedupCount++
				continue
			}
			out = append(out, top.res)
		}
		scratch.out = out
		scratch.lastMeta = PartialResult{
			TotalShards:     numShards,
			SucceededShards: succeeded,
			FailedShards:    failed,
			Partial:         failed > 0,
			Deduplicated:    dedupCount,
			Errors:          scratch.errBuf,
		}
		return scratch.out, nil
	}

	// 2-Phase Distributed F32 Rerank:
	// Collect up to mergeLimit unique global winners + owning shard index.
	if cap(scratch.phase1Winners) < mergeLimit {
		scratch.phase1Winners = make([]SearchResult, 0, mergeLimit)
	}
	if cap(scratch.phase1Shards) < mergeLimit {
		scratch.phase1Shards = make([]int, 0, mergeLimit)
	}
	winners := scratch.phase1Winners[:0]
	winnerShards := scratch.phase1Shards[:0]

	for heap.len() > 0 && len(winners) < mergeLimit {
		top := heap.items[0]
		nextIdx := top.elemIdx + 1
		sRes := scratch.shardResults[top.shardIdx]
		if nextIdx < len(sRes) {
			heap.replaceTop(mergeEntry{
				shardIdx: top.shardIdx,
				elemIdx:  nextIdx,
				res:      sRes[nextIdx],
			})
		} else {
			heap.pop()
		}

		if !scratch.dedupTryAdd(top.res.ID, stamp) {
			dedupCount++
			continue
		}
		winners = append(winners, top.res)
		winnerShards = append(winnerShards, top.shardIdx)
	}
	scratch.phase1Winners = winners
	scratch.phase1Shards = winnerShards

	if len(winners) == 0 {
		scratch.lastMeta = PartialResult{
			TotalShards:     numShards,
			SucceededShards: succeeded,
			FailedShards:    failed,
			Partial:         failed > 0,
			Deduplicated:    dedupCount,
			Errors:          scratch.errBuf,
		}
		return scratch.out, nil
	}

	// Group winning candidates by owning shard for selective Phase-2 exact F32 scoring.
	for i := 0; i < numShards; i++ {
		scratch.rerankDocIDs[i] = scratch.rerankDocIDs[i][:0]
		scratch.rerankPos[i] = scratch.rerankPos[i][:0]
		scratch.rerankErrs[i] = nil
	}
	rerankCount := 0
	for pos, w := range winners {
		sIdx := winnerShards[pos]
		if d.exactScorers[sIdx] == nil {
			continue
		}
		scratch.rerankDocIDs[sIdx] = append(scratch.rerankDocIDs[sIdx], w.ID)
		scratch.rerankPos[sIdx] = append(scratch.rerankPos[sIdx], pos)
		rerankCount++
	}
	for i := 0; i < numShards; i++ {
		m := len(scratch.rerankDocIDs[i])
		if m == 0 {
			continue
		}
		if cap(scratch.rerankDists[i]) < m {
			scratch.rerankDists[i] = make([]float32, m)
		} else {
			scratch.rerankDists[i] = scratch.rerankDists[i][:m]
		}
		if cap(scratch.rerankFound[i]) < m {
			scratch.rerankFound[i] = make([]bool, m)
		} else {
			scratch.rerankFound[i] = scratch.rerankFound[i][:m]
		}
	}

	// Phase 2: Score exact F32 only on shards that own winning candidates.
	d.scatterPhase2(ctx, query, scratch)

	// Reconcile exact distances (or fallback cleanly on partial-shard Phase-2 error).
	phase2Partial := false
	keepMask := scratch.rerankFound
	// Track deleted docs by marking Distance = +Inf then filtering out cleanly (0 allocs).
	for i := 0; i < numShards; i++ {
		ids := scratch.rerankDocIDs[i]
		if len(ids) == 0 {
			continue
		}
		if err := scratch.rerankErrs[i]; err != nil {
			if !d.cfg.AllowPartialShards {
				scratch.errBuf = append(scratch.errBuf, ShardError{ShardID: d.shards[i].ShardID(), Err: err})
				scratch.lastMeta = PartialResult{
					TotalShards:      numShards,
					SucceededShards:  succeeded,
					FailedShards:     failed + 1,
					Partial:          true,
					Deduplicated:     dedupCount,
					RerankCandidates: rerankCount,
					Errors:           scratch.errBuf,
				}
				return nil, fmt.Errorf("hnsw: shard %d phase-2 rerank failed: %w", d.shards[i].ShardID(), err)
			}
			// Degraded fallback: keep Phase-1 coarse scores for this shard and record error.
			scratch.errBuf = append(scratch.errBuf, ShardError{ShardID: d.shards[i].ShardID(), Err: err})
			phase2Partial = true
			continue
		}
		positions := scratch.rerankPos[i]
		dists := scratch.rerankDists[i]
		found := keepMask[i]
		for j, pos := range positions {
			if !found[j] {
				winners[pos].Distance = float32(math.Inf(1))
			} else {
				winners[pos].Distance = dists[j]
			}
		}
	}

	// Compact out any concurrently deleted docs whose Distance was marked +Inf.
	kept := 0
	for i := range winners {
		if !math.IsInf(float64(winners[i].Distance), 1) {
			winners[kept] = winners[i]
			kept++
		}
	}
	winners = winners[:kept]
	sortResults(winners)

	outN := len(winners)
	if outN > k {
		outN = k
	}
	if cap(scratch.out) < outN {
		scratch.out = make([]SearchResult, outN)
	} else {
		scratch.out = scratch.out[:outN]
	}
	copy(scratch.out, winners[:outN])

	scratch.lastMeta = PartialResult{
		TotalShards:      numShards,
		SucceededShards:  succeeded,
		FailedShards:     failed,
		Partial:          failed > 0 || phase2Partial,
		Deduplicated:     dedupCount,
		RerankCandidates: rerankCount,
		Errors:           scratch.errBuf,
	}
	return scratch.out, nil
}

func (d *DistributedIndex) scatterPhase1(ctx context.Context, query []float32, shardK, ef int, filter func(uint64) bool, coarse bool, scratch *DistributedScratch) {
	numShards := len(d.shards)
	if d.taskCh == nil || numShards <= 1 {
		for i := 0; i < numShards; i++ {
			if coarse && d.exactScorers[i] != nil {
				scratch.shardResults[i], scratch.shardErrs[i] = d.exactScorers[i].SearchCoarseInto(
					ctx, query, shardK, ef, filter, &scratch.shards[i], scratch.shardResults[i],
				)
			} else {
				scratch.shardResults[i], scratch.shardErrs[i] = d.shards[i].SearchShardInto(
					ctx, query, shardK, ef, filter, &scratch.shards[i], scratch.shardResults[i],
				)
			}
		}
		return
	}

	d.poolMu.RLock()
	if d.closed {
		d.poolMu.RUnlock()
		for i := 0; i < numShards; i++ {
			if coarse && d.exactScorers[i] != nil {
				scratch.shardResults[i], scratch.shardErrs[i] = d.exactScorers[i].SearchCoarseInto(
					ctx, query, shardK, ef, filter, &scratch.shards[i], scratch.shardResults[i],
				)
			} else {
				scratch.shardResults[i], scratch.shardErrs[i] = d.shards[i].SearchShardInto(
					ctx, query, shardK, ef, filter, &scratch.shards[i], scratch.shardResults[i],
				)
			}
		}
		return
	}

	job := &scratch.job
	job.ctx = ctx
	job.query = query
	job.filter = filter
	job.shards = d.shards
	job.exactScorer = d.exactScorers
	job.shardK = shardK
	job.ef = ef
	job.coarse = coarse
	job.rerankPhase = false
	job.scratch = scratch
	job.wg.Add(numShards)

	// Dispatch shards 0..numShards-2 to pre-started worker pool (non-blocking caller-helps
	// prevents deadlock under saturation) and execute the last shard inline on the caller.
	for i := 0; i < numShards-1; i++ {
		select {
		case d.taskCh <- scatterTask{job: job, shardIdx: i}:
		default:
			executeScatterTask(job, i)
		}
	}
	d.poolMu.RUnlock()

	executeScatterTask(job, numShards-1)
	job.wg.Wait()

	// Clear transient references so scratch does not retain GC roots.
	job.ctx = nil
	job.query = nil
	job.filter = nil
	job.shards = nil
	job.exactScorer = nil
}

func (d *DistributedIndex) scatterPhase2(ctx context.Context, query []float32, scratch *DistributedScratch) {
	numShards := len(d.shards)
	active := 0
	lastActive := -1
	for i := 0; i < numShards; i++ {
		if len(scratch.rerankDocIDs[i]) > 0 {
			active++
			lastActive = i
		}
	}
	if active == 0 {
		return
	}
	if d.taskCh == nil || active == 1 {
		for i := 0; i < numShards; i++ {
			ids := scratch.rerankDocIDs[i]
			if len(ids) == 0 || d.exactScorers[i] == nil {
				continue
			}
			scratch.rerankErrs[i] = d.exactScorers[i].ScoreExactBatch(
				ctx, query, ids, &scratch.shards[i],
				scratch.rerankDists[i][:len(ids)],
				scratch.rerankFound[i][:len(ids)],
			)
		}
		return
	}

	d.poolMu.RLock()
	if d.closed {
		d.poolMu.RUnlock()
		for i := 0; i < numShards; i++ {
			ids := scratch.rerankDocIDs[i]
			if len(ids) == 0 || d.exactScorers[i] == nil {
				continue
			}
			scratch.rerankErrs[i] = d.exactScorers[i].ScoreExactBatch(
				ctx, query, ids, &scratch.shards[i],
				scratch.rerankDists[i][:len(ids)],
				scratch.rerankFound[i][:len(ids)],
			)
		}
		return
	}

	job := &scratch.job
	job.ctx = ctx
	job.query = query
	job.filter = nil
	job.shards = d.shards
	job.exactScorer = d.exactScorers
	job.rerankPhase = true
	job.scratch = scratch
	job.wg.Add(active)

	for i := 0; i < numShards; i++ {
		if len(scratch.rerankDocIDs[i]) == 0 || i == lastActive {
			continue
		}
		select {
		case d.taskCh <- scatterTask{job: job, shardIdx: i}:
		default:
			executeScatterTask(job, i)
		}
	}
	d.poolMu.RUnlock()

	executeScatterTask(job, lastActive)
	job.wg.Wait()

	job.ctx = nil
	job.query = nil
	job.shards = nil
	job.exactScorer = nil
}

// splitmix64 mixes a uint64 key with full avalanche for consistent hashing and dedup.
func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// jumpConsistentHash maps key uniformly into [0, numBuckets) in O(ln(numBuckets))
// time with zero allocations (Lamping & Veach, 2014).
func jumpConsistentHash(key uint64, numBuckets int) int {
	if numBuckets <= 1 {
		return 0
	}
	var b int64 = -1
	var j int64
	for j < int64(numBuckets) {
		b = j
		key = key*2862933555777941757 + 1
		j = int64(float64(b+1) * (float64(int64(1)<<31) / float64((key>>33)+1)))
	}
	return int(b)
}
