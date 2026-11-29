package tin

import (
	"encoding/binary"
	"fmt"
	"slices"
	"sync"
)

// Distributed Full-Text Search & Global BM25 Coordinator + Shard Engine.
//
// Two-phase scatter-gather for exact cluster-wide BM25 ranking across N shards:
//
//  1. Stats gather: each shard reports its ShardStats (DocCount, TotalDocLen,
//     per-term DF for the query's terms). MergeGlobalStats combines them into
//     exact cluster-wide GlobalStats (DocCount, TotalDocLen, AvgDocLen, per-term
//     global DF and precomputed IDF). Both ShardStats and GlobalStats support
//     zero-alloc compact binary AppendEncode/Decode for RPC transport.
//  2. Parallel shard Top-K + merge: each shard runs SearchShardWithGlobalStats
//     using the exact global IDF and AvgDocLen, enabling full Block-Max WAND
//     pruning on every shard with exact cluster-wide BM25 scores.
//     DistributedTopKMerger k-way merges the N shard Top-K runs with
//     deterministic tie-breaking and zero heap allocations when warm.
//
// Because every shard scores under identical cluster-wide statistics, the
// merged Top-K matches a monolithic single-node index over the union of all
// shards bit-for-bit (exact scores and exact rankings).

const (
	shardStatsWireMagic   = "tinD"
	shardStatsWireVersion = 1
	globalStatsWireMagic  = "tinC"
	globalStatsWireVer    = 1
)

// TermDF holds one term's document frequency in a shard or cluster.
type TermDF struct {
	Term uint64
	DF   uint64
}

// ShardStats holds one shard's corpus statistics for a query's terms.
// TermDFs is sorted by Term ascending and pointer-free.
type ShardStats struct {
	ShardID     uint32
	DocCount    uint64
	TotalDocLen uint64
	TermDFs     []TermDF
}

// Reset clears the stats while retaining TermDFs capacity for zero-alloc reuse.
func (s *ShardStats) Reset(shardID uint32) {
	s.ShardID = shardID
	s.DocCount = 0
	s.TotalDocLen = 0
	s.TermDFs = s.TermDFs[:0]
}

// AppendEncode appends a compact little-endian binary encoding of s to dst.
// Zero allocations when dst has sufficient capacity.
func (s *ShardStats) AppendEncode(dst []byte) []byte {
	dst = append(dst, shardStatsWireMagic...)
	dst = append(dst, shardStatsWireVersion)
	dst = binary.LittleEndian.AppendUint32(dst, s.ShardID)
	dst = binary.LittleEndian.AppendUint64(dst, s.DocCount)
	dst = binary.LittleEndian.AppendUint64(dst, s.TotalDocLen)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(s.TermDFs)))
	for _, td := range s.TermDFs {
		dst = binary.LittleEndian.AppendUint64(dst, td.Term)
		dst = binary.LittleEndian.AppendUint64(dst, td.DF)
	}
	return dst
}

// Decode decodes a binary ShardStats payload produced by AppendEncode into s,
// reusing s.TermDFs capacity (zero allocations when warm).
func (s *ShardStats) Decode(src []byte) error {
	const hdrLen = 4 + 1 + 4 + 8 + 8 + 4
	if len(src) < hdrLen {
		return fmt.Errorf("tin distributed: truncated ShardStats")
	}
	if string(src[0:4]) != shardStatsWireMagic {
		return fmt.Errorf("tin distributed: bad ShardStats magic")
	}
	if src[4] != shardStatsWireVersion {
		return fmt.Errorf("tin distributed: bad ShardStats version %d", src[4])
	}
	s.ShardID = binary.LittleEndian.Uint32(src[5:9])
	s.DocCount = binary.LittleEndian.Uint64(src[9:17])
	s.TotalDocLen = binary.LittleEndian.Uint64(src[17:25])
	n := binary.LittleEndian.Uint32(src[25:29])
	rem := uint64(len(src) - hdrLen)
	if uint64(n)*16 != rem {
		return fmt.Errorf("tin distributed: ShardStats term count %d does not match %d trailing bytes", n, rem)
	}
	s.TermDFs = extendN(s.TermDFs[:0], int(n))
	off := hdrLen
	for i := 0; i < int(n); i++ {
		s.TermDFs[i] = TermDF{
			Term: binary.LittleEndian.Uint64(src[off : off+8]),
			DF:   binary.LittleEndian.Uint64(src[off+8 : off+16]),
		}
		off += 16
	}
	return nil
}

// GlobalTermStat holds cluster-wide document frequency and precomputed BM25 IDF
// for one term.
type GlobalTermStat struct {
	Term uint64
	DF   uint64
	IDF  float64
}

// GlobalStats holds merged cluster-wide corpus statistics across N shards.
// Terms is sorted by Term ascending and pointer-free.
type GlobalStats struct {
	DocCount    uint64
	TotalDocLen uint64
	AvgDocLen   float64
	Terms       []GlobalTermStat
}

// Reset clears g while retaining Terms capacity for zero-alloc reuse.
func (g *GlobalStats) Reset() {
	g.DocCount = 0
	g.TotalDocLen = 0
	g.AvgDocLen = 0
	g.Terms = g.Terms[:0]
}

// DF returns the cluster-wide document frequency for term, or 0 if absent.
func (g *GlobalStats) DF(term uint64) int {
	lo, hi := 0, len(g.Terms)
	for lo < hi {
		m := lo + (hi-lo)/2
		if g.Terms[m].Term < term {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo < len(g.Terms) && g.Terms[lo].Term == term {
		return int(g.Terms[lo].DF)
	}
	return 0
}

// IDF returns the precomputed cluster-wide BM25 IDF for term.
func (g *GlobalStats) IDF(term uint64) float64 {
	lo, hi := 0, len(g.Terms)
	for lo < hi {
		m := lo + (hi-lo)/2
		if g.Terms[m].Term < term {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo < len(g.Terms) && g.Terms[lo].Term == term {
		return g.Terms[lo].IDF
	}
	return idf(int(g.DocCount), 0)
}

// AppendEncode appends a compact little-endian binary encoding of g to dst.
// Zero allocations when dst has sufficient capacity.
func (g *GlobalStats) AppendEncode(dst []byte) []byte {
	dst = append(dst, globalStatsWireMagic...)
	dst = append(dst, globalStatsWireVer)
	dst = binary.LittleEndian.AppendUint64(dst, g.DocCount)
	dst = binary.LittleEndian.AppendUint64(dst, g.TotalDocLen)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(g.Terms)))
	for _, ts := range g.Terms {
		dst = binary.LittleEndian.AppendUint64(dst, ts.Term)
		dst = binary.LittleEndian.AppendUint64(dst, ts.DF)
	}
	return dst
}

// Decode decodes a binary GlobalStats payload produced by AppendEncode into g,
// recomputing AvgDocLen and per-term IDFs with zero heap allocations when warm.
func (g *GlobalStats) Decode(src []byte) error {
	const hdrLen = 4 + 1 + 8 + 8 + 4
	if len(src) < hdrLen {
		return fmt.Errorf("tin distributed: truncated GlobalStats")
	}
	if string(src[0:4]) != globalStatsWireMagic {
		return fmt.Errorf("tin distributed: bad GlobalStats magic")
	}
	if src[4] != globalStatsWireVer {
		return fmt.Errorf("tin distributed: bad GlobalStats version %d", src[4])
	}
	g.DocCount = binary.LittleEndian.Uint64(src[5:13])
	g.TotalDocLen = binary.LittleEndian.Uint64(src[13:21])
	if g.DocCount > 0 {
		g.AvgDocLen = float64(g.TotalDocLen) / float64(g.DocCount)
	} else {
		g.AvgDocLen = 0
	}
	n := binary.LittleEndian.Uint32(src[21:25])
	rem := uint64(len(src) - hdrLen)
	if uint64(n)*16 != rem {
		return fmt.Errorf("tin distributed: GlobalStats term count %d does not match %d trailing bytes", n, rem)
	}
	g.Terms = extendN(g.Terms[:0], int(n))
	off := hdrLen
	for i := 0; i < int(n); i++ {
		term := binary.LittleEndian.Uint64(src[off : off+8])
		df := binary.LittleEndian.Uint64(src[off+8 : off+16])
		g.Terms[i] = GlobalTermStat{
			Term: term,
			DF:   df,
			IDF:  idf(int(g.DocCount), int(df)),
		}
		off += 16
	}
	return nil
}

// extractQueryTerms appends the unique sorted term hashes of a distributed-
// eligible query (OpTerm, all-term OpAnd, or all-term OpOr) into dst.
// Zero allocations when dst has capacity.
func extractQueryTerms(q Query, dst []uint64) ([]uint64, bool) {
	dst = dst[:0]
	switch q.Op {
	case OpTerm:
		dst = append(dst, q.Term)
		return dst, true
	case OpAnd, OpOr:
		if len(q.Kids) == 0 || !allTerms(q.Kids) {
			return dst, false
		}
		for _, k := range q.Kids {
			dst = append(dst, k.Term)
		}
		// Insertion sort (query kids are small, zero alloc).
		for i := 1; i < len(dst); i++ {
			v := dst[i]
			j := i - 1
			for j >= 0 && dst[j] > v {
				dst[j+1] = dst[j]
				j--
			}
			dst[j+1] = v
		}
		// Deduplicate in place so duplicate query terms don't double-count DF.
		w := 0
		for i := 0; i < len(dst); i++ {
			if w == 0 || dst[i] != dst[w-1] {
				dst[w] = dst[i]
				w++
			}
		}
		return dst[:w], true
	default:
		return dst, false
	}
}

// CollectShardStats extracts shardID's document count, total token count, and
// per-term document frequencies for sorted unique terms into dst.
// Zero allocations when dst.TermDFs has capacity >= len(terms).
func CollectShardStats(shardID uint32, ix *Index, terms []uint64, dst *ShardStats) {
	dst.Reset(shardID)
	if ix == nil {
		dst.TermDFs = extendN(dst.TermDFs[:0], len(terms))
		for i, t := range terms {
			dst.TermDFs[i] = TermDF{Term: t, DF: 0}
		}
		return
	}
	ix.mu.RLock()
	dst.DocCount = uint64(ix.nDocs)
	dst.TotalDocLen = ix.tokens
	dst.TermDFs = extendN(dst.TermDFs[:0], len(terms))
	for i, t := range terms {
		var df uint64
		if p := ix.postingsOf(t); p != nil {
			df = uint64(p.docCount())
		}
		dst.TermDFs[i] = TermDF{Term: t, DF: df}
	}
	ix.mu.RUnlock()
}

// MergeGlobalStats merges N ShardStats into dst, computing exact cluster-wide
// DocCount, TotalDocLen, AvgDocLen, per-term DF, and BM25 IDF.
// Zero allocations when dst.Terms has sufficient capacity.
func MergeGlobalStats(shards []ShardStats, dst *GlobalStats) {
	dst.Reset()
	if len(shards) == 0 {
		return
	}
	// Fast path: all shards report identical strictly-sorted term lists (standard scatter).
	nTerms := len(shards[0].TermDFs)
	sameLayout := true
	for j := 1; j < nTerms; j++ {
		if shards[0].TermDFs[j].Term <= shards[0].TermDFs[j-1].Term {
			sameLayout = false
			break
		}
	}
	for i := 1; sameLayout && i < len(shards); i++ {
		if len(shards[i].TermDFs) != nTerms {
			sameLayout = false
			break
		}
		for j := 0; j < nTerms; j++ {
			if shards[i].TermDFs[j].Term != shards[0].TermDFs[j].Term {
				sameLayout = false
				break
			}
		}
		if !sameLayout {
			break
		}
	}

	if sameLayout {
		dst.Terms = extendN(dst.Terms[:0], nTerms)
		for j := 0; j < nTerms; j++ {
			dst.Terms[j] = GlobalTermStat{Term: shards[0].TermDFs[j].Term}
		}
		for i := range shards {
			dst.DocCount += shards[i].DocCount
			dst.TotalDocLen += shards[i].TotalDocLen
			for j := 0; j < nTerms; j++ {
				dst.Terms[j].DF += shards[i].TermDFs[j].DF
			}
		}
	} else {
		// General path: union arbitrary sorted/unsorted per-shard term lists.
		for i := range shards {
			dst.DocCount += shards[i].DocCount
			dst.TotalDocLen += shards[i].TotalDocLen
			for _, td := range shards[i].TermDFs {
				lo, hi := 0, len(dst.Terms)
				for lo < hi {
					m := lo + (hi-lo)/2
					if dst.Terms[m].Term < td.Term {
						lo = m + 1
					} else {
						hi = m
					}
				}
				if lo < len(dst.Terms) && dst.Terms[lo].Term == td.Term {
					dst.Terms[lo].DF += td.DF
				} else {
					dst.Terms = append(dst.Terms, GlobalTermStat{})
					copy(dst.Terms[lo+1:], dst.Terms[lo:])
					dst.Terms[lo] = GlobalTermStat{Term: td.Term, DF: td.DF}
				}
			}
		}
	}

	if dst.DocCount > 0 {
		dst.AvgDocLen = float64(dst.TotalDocLen) / float64(dst.DocCount)
		for i := range dst.Terms {
			dst.Terms[i].IDF = idf(int(dst.DocCount), int(dst.Terms[i].DF))
		}
	}
}

// SearchShardWithGlobalStats executes a shard-local Top-K query on ix using
// exact cluster-wide statistics from gs (global IDF and AvgDocLen), enabling
// full Block-Max WAND pruning on every shard with exact cluster-wide BM25
// scores. Supports OpTerm, all-term OpAnd, and all-term OpOr.
//
// Zero allocations when out has sufficient capacity and ix's internal scratch
// is warm.
func SearchShardWithGlobalStats(
	ix *Index,
	q Query,
	topK int,
	gs *GlobalStats,
	out []Scored,
) ([]Scored, bool) {
	if gs == nil {
		return out, false
	}
	if topK <= 0 {
		return out, true
	}
	if ix == nil || gs.DocCount == 0 {
		return out, true
	}
	ix.rlockSorted()
	defer ix.mu.RUnlock()
	if ix.nDocs == 0 {
		return out, true
	}
	sc := ix.getQueryScratch()
	defer ix.putQueryScratch(sc)
	nDocs := int(gs.DocCount)
	avg := gs.AvgDocLen

	switch q.Op {
	case OpTerm:
		return ix.scoreSingleTopKCore(sc, ix.postingsOf(q.Term), nDocs, avg, gs.DF(q.Term), q.boostOf(), topK, out)
	case OpAnd:
		kids := q.Kids
		if len(kids) == 0 || !allTerms(kids) {
			return out, false
		}
		base := len(out)
		res, ok := ix.scoreAndTopKCore(sc, kids, q.boostOf(), topK, out, nDocs, avg, gs.DF)
		if ok {
			return res, true
		}
		// Unselective AND on this shard: run full gateless AND under exact
		// global stats and truncate to topK so distributed search never fails.
		res, ok = ix.scoreAndFull(sc, kids, q.boostOf(), out[:base], nDocs, avg, gs.DF)
		if !ok {
			return out[:base], false
		}
		if len(res)-base > topK {
			res = res[:base+topK]
		}
		return res, true
	case OpOr:
		kids := q.Kids
		if len(kids) == 0 || !allTerms(kids) {
			return out, false
		}
		return ix.scoreOrWandTopKAlways(sc, kids, q.boostOf(), topK, out, nDocs, avg, gs.DF)
	default:
		return out, false
	}
}

// ShardHit is one merged Top-K result tagged with its originating shard.
type ShardHit struct {
	ShardID uint32
	Doc     DocID
	Score   float64
}

// ShardResult carries one shard's sorted Top-K hits for DistributedTopKMerger.
type ShardResult struct {
	ShardID uint32
	Hits    []Scored
}

type distMergeHead struct {
	shardID uint32
	hits    []Scored
}

// DistributedTopKMerger k-way merges Top-K results from N shards with zero
// heap allocations when reused across queries.
type DistributedTopKMerger struct {
	heap       []distMergeHead
	scoredHeap mergeHeap
}

// Merge merges N per-shard Top-K runs into out using deterministic ordering:
// (Score DESC, ShardID ASC, Doc ASC). topK <= 0 returns empty out.
// Zero allocations when m and out are warm.
func (m *DistributedTopKMerger) Merge(results []ShardResult, topK int, out []ShardHit) []ShardHit {
	out = out[:0]
	if topK <= 0 || len(results) == 0 {
		return out
	}
	h := m.heap[:0]
	for i := range results {
		if len(results[i].Hits) > 0 {
			h = append(h, distMergeHead{
				shardID: results[i].ShardID,
				hits:    results[i].Hits,
			})
		}
	}
	for i := len(h)/2 - 1; i >= 0; i-- {
		distHeapDown(h, i)
	}
	for len(h) > 0 && len(out) < topK {
		best := h[0]
		cur := best.hits[0]
		out = append(out, ShardHit{
			ShardID: best.shardID,
			Doc:     cur.Doc,
			Score:   cur.Score,
		})
		if len(best.hits) == 1 {
			last := len(h) - 1
			h[0] = h[last]
			h = h[:last]
			if last > 0 {
				distHeapDown(h, 0)
			}
		} else {
			best.hits = best.hits[1:]
			h[0] = best
			distHeapDown(h, 0)
		}
	}
	m.heap = h[:0]
	return out
}

func distHeadLess(a, b distMergeHead) bool {
	ha, hb := a.hits[0], b.hits[0]
	if ha.Score != hb.Score {
		return ha.Score > hb.Score
	}
	if a.shardID != b.shardID {
		return a.shardID < b.shardID
	}
	return ha.Doc < hb.Doc
}

func distHeapDown(h []distMergeHead, i int) {
	for {
		left := 2*i + 1
		if left >= len(h) {
			return
		}
		best := left
		if right := left + 1; right < len(h) && distHeadLess(h[right], h[left]) {
			best = right
		}
		if !distHeadLess(h[best], h[i]) {
			return
		}
		h[i], h[best] = h[best], h[i]
		i = best
	}
}

// MergeScored merges N per-shard Top-K runs into out using global single-node
// ordering (Score DESC, Doc ASC), deduplicating identical DocIDs.
// Zero allocations when m and out are warm.
func (m *DistributedTopKMerger) MergeScored(runs [][]Scored, topK int, out []Scored) []Scored {
	out = out[:0]
	if topK <= 0 || len(runs) == 0 {
		return out
	}
	h := m.scoredHeap[:0]
	for _, run := range runs {
		if len(run) > 0 {
			h = append(h, mergeHead{run: run})
		}
	}
	for i := len(h)/2 - 1; i >= 0; i-- {
		h.down(i)
	}
	var last DocID
	haveLast := false
	for len(h) > 0 && len(out) < topK {
		best := h[0]
		cur := best.run[0]
		if len(best.run) == 1 {
			h.pop()
		} else {
			best.run = best.run[1:]
			h[0] = best
			h.down(0)
		}
		if haveLast && cur.Doc == last {
			continue
		}
		last, haveLast = cur.Doc, true
		out = append(out, cur)
	}
	m.scoredHeap = h[:0]
	return out
}

// ShardFanoutExecutor executes two-phase distributed BM25 Top-K queries in
// parallel across N shards using a persistent worker pool and pre-allocated
// per-shard scratch buffers. Warm queries run with 0 B/op, 0 allocs/op.
type ShardFanoutExecutor struct {
	mu           sync.Mutex
	shards       []*Index
	shardIDs     []uint32
	shardStats   []ShardStats
	shardOut     [][]Scored
	shardResults []ShardResult
	oks          []bool
	terms        []uint64
	gs           GlobalStats
	merger       DistributedTopKMerger

	workers int
	work    []chan fanoutJob
	done    chan struct{}
	closed  bool
	wg      sync.WaitGroup
	jobWG   sync.WaitGroup
}

type fanoutJob struct {
	worker int
	of     int
	q      Query
	topK   int
}

// NewShardFanoutExecutor constructs a reusable parallel scatter-gather
// executor over shards with the given worker count (defaults to len(shards)).
// Call Close when done to stop the worker goroutines.
func NewShardFanoutExecutor(shards []*Index, workers int) *ShardFanoutExecutor {
	n := len(shards)
	if workers <= 0 {
		workers = n
	}
	if workers < 1 {
		workers = 1
	}
	if n > 0 && workers > n {
		workers = n
	}
	e := &ShardFanoutExecutor{
		shards:       slices.Clone(shards),
		shardIDs:     make([]uint32, n),
		shardStats:   make([]ShardStats, n),
		shardOut:     make([][]Scored, n),
		shardResults: make([]ShardResult, n),
		oks:          make([]bool, n),
		terms:        make([]uint64, 0, 16),
		workers:      workers,
		work:         make([]chan fanoutJob, workers),
		done:         make(chan struct{}),
	}
	for i := 0; i < n; i++ {
		e.shardIDs[i] = uint32(i)
	}
	for w := 0; w < workers; w++ {
		e.work[w] = make(chan fanoutJob, 1)
		e.wg.Add(1)
		go e.serve(w)
	}
	return e
}

func (e *ShardFanoutExecutor) serve(w int) {
	defer e.wg.Done()
	for {
		select {
		case <-e.done:
			return
		case job := <-e.work[w]:
			for i := job.worker; i < len(e.shards); i += job.of {
				s, ok := SearchShardWithGlobalStats(e.shards[i], job.q, job.topK, &e.gs, e.shardOut[i][:0])
				e.shardOut[i] = s
				e.shardResults[i] = ShardResult{ShardID: e.shardIDs[i], Hits: s}
				e.oks[i] = ok
			}
			e.jobWG.Done()
		}
	}
}

// Close stops all worker goroutines. Safe to call multiple times.
func (e *ShardFanoutExecutor) Close() {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	e.closed = true
	close(e.done)
	e.mu.Unlock()
	e.wg.Wait()
}

// Search executes q across all shards in parallel under exact global BM25
// statistics and merges the global Top-K into out ordered by (Score DESC, Doc ASC).
func (e *ShardFanoutExecutor) Search(q Query, topK int, out []Scored) ([]Scored, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.executeLocked(q, topK) {
		return out[:0], false
	}
	if topK <= 0 || len(e.shards) == 0 || e.gs.DocCount == 0 {
		return out[:0], true
	}
	return e.merger.MergeScored(e.shardOut, topK, out), true
}

// SearchHits executes q across all shards in parallel under exact global BM25
// statistics and merges the global Top-K into out ordered by
// (Score DESC, ShardID ASC, Doc ASC).
func (e *ShardFanoutExecutor) SearchHits(q Query, topK int, out []ShardHit) ([]ShardHit, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.executeLocked(q, topK) {
		return out[:0], false
	}
	if topK <= 0 || len(e.shards) == 0 || e.gs.DocCount == 0 {
		return out[:0], true
	}
	return e.merger.Merge(e.shardResults, topK, out), true
}

func (e *ShardFanoutExecutor) executeLocked(q Query, topK int) bool {
	if e.closed {
		return false
	}
	terms, ok := extractQueryTerms(q, e.terms[:0])
	if !ok {
		return false
	}
	e.terms = terms
	if topK <= 0 || len(e.shards) == 0 {
		return true
	}
	// Phase 1: Collect per-shard stats and merge exact global stats.
	for i, ix := range e.shards {
		CollectShardStats(e.shardIDs[i], ix, terms, &e.shardStats[i])
	}
	MergeGlobalStats(e.shardStats, &e.gs)
	if e.gs.DocCount == 0 {
		return true
	}
	// Phase 2: Parallel shard search with exact global IDF & AvgDocLen.
	if e.workers == 1 || len(e.shards) == 1 {
		for i, ix := range e.shards {
			s, ok := SearchShardWithGlobalStats(ix, q, topK, &e.gs, e.shardOut[i][:0])
			e.shardOut[i] = s
			e.shardResults[i] = ShardResult{ShardID: e.shardIDs[i], Hits: s}
			e.oks[i] = ok
		}
	} else {
		n := e.workers
		if len(e.shards) < n {
			n = len(e.shards)
		}
		e.jobWG.Add(n)
		job := fanoutJob{of: n, q: q, topK: topK}
		for w := 0; w < n; w++ {
			job.worker = w
			e.work[w] <- job
		}
		e.jobWG.Wait()
	}
	for _, ok := range e.oks {
		if !ok {
			return false
		}
	}
	return true
}
