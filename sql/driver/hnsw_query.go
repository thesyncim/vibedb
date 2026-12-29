//go:build !noext

package driver

import (
	"context"
	"slices"

	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

type rbqEntryScratch struct {
	ivf       hnsw.IVFRaBitQExScratch
	candIDs   []uint64
	candDists []float32
	candFound []bool
	hnsw      hnsw.SearchScratch
}

type vvr1EntryScratch struct {
	vvr       hnsw.VamanaRaBitQScratch
	vvrIDs    []uint32
	vvrDists  []float32
	candIDs   []uint64
	candDists []float32
	candFound []bool
	hnsw      hnsw.SearchScratch
}

func hnswRBQNProbe(kLists, ef, searchK int) int {
	if kLists <= 1 {
		return kLists
	}
	var nprobe int
	if ef > 0 {
		nprobe = ef / 2
		if nprobe < 4 {
			nprobe = 4
		}
	} else {
		nprobe = max(32, (kLists+3)/4)
	}
	if minForK := max(1, (searchK+7)/8); nprobe < minForK {
		nprobe = minForK
	}
	if nprobe > kLists {
		return kLists
	}
	return nprobe
}

func cmpHNSWSearchResult(a, b hnsw.SearchResult) int {
	if a.Distance < b.Distance {
		return -1
	}
	if a.Distance > b.Distance {
		return 1
	}
	if a.ID < b.ID {
		return -1
	}
	if a.ID > b.ID {
		return 1
	}
	return 0
}

// Both search engines keep pointer-free candidate and visited arrays.
// The visited array grows with the graph, independently of LIMIT.
const (
	maxPooledSearchCandidates = 64 << 10
	maxPooledSearchNodes      = 1 << 20
)

func (e *hnswIndexEntry) releaseRBQScratch(s *rbqEntryScratch) {
	if len(e.docIDToKey) <= maxPooledSearchNodes && max(cap(s.candIDs), cap(s.candDists), cap(s.candFound)) <= maxPooledSearchCandidates {
		e.rbqScratchPool.Put(s)
	}
}

func (e *hnswIndexEntry) releaseVVR1Scratch(s *vvr1EntryScratch) {
	if len(e.vvr1DocIDs) <= maxPooledSearchNodes && max(cap(s.candIDs), cap(s.candDists), cap(s.candFound), cap(s.vvrIDs), cap(s.vvrDists)) <= maxPooledSearchCandidates {
		e.vvr1Pool.Put(s)
	}
}

func (e *hnswIndexEntry) searchVVR1Into(query []float32, searchK, ef int, dst []hnsw.SearchResult) ([]hnsw.SearchResult, error) {
	s := e.vvr1Pool.Get()
	defer e.releaseVVR1Scratch(s)
	return e.searchVVR1WithScratch(query, searchK, ef, s, dst)
}

func (e *hnswIndexEntry) searchVVR1WithScratch(query []float32, searchK, ef int, s *vvr1EntryScratch, dst []hnsw.SearchResult) ([]hnsw.SearchResult, error) {
	vvr := e.vvr1
	docIDs := e.vvr1DocIDs
	if vvr == nil || len(docIDs) != vvr.Len() {
		return dst[:0], nil
	}
	if ef <= 0 {
		ef = e.meta.EfSearch
	}
	if !e.meta.KeepFloat32 || e.idx == nil {
		if ef < searchK {
			ef = searchK
		}
		var err error
		s.vvrIDs, s.vvrDists, err = vvr.SearchInto(query, searchK, ef, &s.vvr, s.vvrIDs[:0], s.vvrDists[:0])
		if err != nil {
			return dst[:0], err
		}
		n := len(s.vvrIDs)
		if cap(dst) < n {
			dst = make([]hnsw.SearchResult, n)
		} else {
			dst = dst[:n]
		}
		for i := range n {
			dst[i] = hnsw.SearchResult{ID: docIDs[s.vvrIDs[i]], Distance: s.vvrDists[i]}
		}
		return dst, nil
	}

	rerankK := max(searchK*4, 64)
	if vvr.Bits() == 2 {
		rerankK = max(searchK*8, 96)
	}
	if rerankK > vvr.Len() {
		rerankK = vvr.Len()
	}
	searchEf := max(ef, rerankK)
	var err error
	s.vvrIDs, s.vvrDists, err = vvr.SearchInto(query, rerankK, searchEf, &s.vvr, s.vvrIDs[:0], s.vvrDists[:0])
	if err != nil {
		return dst[:0], err
	}
	nc := len(s.vvrIDs)
	if nc == 0 {
		return dst[:0], nil
	}
	if cap(s.candIDs) < nc {
		s.candIDs = make([]uint64, nc)
	} else {
		s.candIDs = s.candIDs[:nc]
	}
	if cap(s.candDists) < nc {
		s.candDists = make([]float32, nc)
	} else {
		s.candDists = s.candDists[:nc]
	}
	if cap(s.candFound) < nc {
		s.candFound = make([]bool, nc)
	} else {
		s.candFound = s.candFound[:nc]
	}
	for i := range nc {
		s.candIDs[i] = docIDs[s.vvrIDs[i]]
	}
	if err := e.idx.ScoreExactBatchWithScratch(query, s.candIDs, &s.hnsw, s.candDists, s.candFound); err != nil {
		return dst[:0], err
	}
	if cap(dst) < nc {
		dst = make([]hnsw.SearchResult, nc)
	} else {
		dst = dst[:nc]
	}
	out := 0
	for i := range nc {
		if !s.candFound[i] {
			continue
		}
		dst[out] = hnsw.SearchResult{ID: s.candIDs[i], Distance: s.candDists[i]}
		out++
	}
	dst = dst[:out]
	slices.SortFunc(dst, cmpHNSWSearchResult)
	if len(dst) > searchK {
		dst = dst[:searchK]
	}
	return dst, nil
}

func (e *hnswIndexEntry) searchRBQExInto(query []float32, searchK, ef int, dst []hnsw.SearchResult) ([]hnsw.SearchResult, error) {
	s := e.rbqScratchPool.Get()
	defer e.releaseRBQScratch(s)
	return e.searchRBQExWithScratch(query, searchK, ef, s, dst)
}

func (e *hnswIndexEntry) searchRBQExWithScratch(query []float32, searchK, ef int, s *rbqEntryScratch, dst []hnsw.SearchResult) ([]hnsw.SearchResult, error) {
	rbq := e.rbqEx
	if rbq == nil {
		return dst[:0], nil
	}

	nprobe := hnswRBQNProbe(rbq.Lists(), ef, searchK)
	if !e.meta.KeepFloat32 || e.idx == nil {
		return rbq.SearchInto(query, nprobe, searchK, nil, &s.ivf, dst)
	}

	rerankK := max(searchK*4, 64)
	if rbq.Bits() == 2 {
		rerankK = max(searchK*8, 96)
	}
	if rerankK > rbq.Len() {
		rerankK = rbq.Len()
	}
	cands, err := rbq.SearchInto(query, nprobe, rerankK, nil, &s.ivf, dst)
	if err != nil {
		return cands[:0], err
	}
	nc := len(cands)
	if nc == 0 {
		return cands, nil
	}
	if cap(s.candIDs) < nc {
		s.candIDs = make([]uint64, nc)
	} else {
		s.candIDs = s.candIDs[:nc]
	}
	if cap(s.candDists) < nc {
		s.candDists = make([]float32, nc)
	} else {
		s.candDists = s.candDists[:nc]
	}
	if cap(s.candFound) < nc {
		s.candFound = make([]bool, nc)
	} else {
		s.candFound = s.candFound[:nc]
	}
	for i := range nc {
		s.candIDs[i] = cands[i].ID
	}
	if err := e.idx.ScoreExactBatchWithScratch(query, s.candIDs, &s.hnsw, s.candDists, s.candFound); err != nil {
		return cands[:0], err
	}
	out := 0
	for i := range nc {
		if !s.candFound[i] {
			continue
		}
		cands[out] = hnsw.SearchResult{ID: s.candIDs[i], Distance: s.candDists[i]}
		out++
	}
	cands = cands[:out]
	slices.SortFunc(cands, cmpHNSWSearchResult)
	if len(cands) > searchK {
		cands = cands[:searchK]
	}
	return cands, nil
}

// hnswFilterEval holds reusable per-connection state for zero-closure-alloc
// hybrid filtered HNSW search via SearchFilteredInto.
type hnswFilterEval struct {
	matchDoc   func(uint64) bool
	entry      *hnswIndexEntry
	table      *table
	snap       *durable.Snapshot
	fastPred   []hnswFastPredTerm
	filterStmt *query.Statement
	exec       query.Exec
	args       []any
	rawBuf     []byte
	rawSrc     query.ValidatedRawSource
	err        error
}

func (f *hnswFilterEval) matchKey(key string) bool {
	if key == "" {
		return false
	}
	raw, found, err := f.table.snapshotAppendRaw(f.snap, f.rawBuf[:0], byteview.Bytes(key))
	f.rawBuf = raw
	if err != nil {
		f.err = err
		return false
	}
	if !found {
		return false
	}
	if len(f.fastPred) > 0 {
		if matched, ok := evalHNSWFastPred(f.fastPred, raw, f.args); ok {
			return matched
		}
	}
	f.rawSrc.Bind(raw)
	cursor, err := f.filterStmt.RunInto(&f.exec, query.FromValidatedRaw(&f.rawSrc), f.args)
	if err != nil {
		f.err = err
		return false
	}
	return cursor.Next()
}

func (f *hnswFilterEval) match(docID uint64) bool {
	if f.err != nil || docID == 0 || docID >= uint64(len(f.entry.docIDToKey)) {
		return false
	}
	return f.matchKey(f.entry.docIDToKey[docID])
}

// hnswQuerySource attempts to push an ORDER BY <distance> LIMIT K query straight
// into an HNSW index (SearchInto or SearchFilteredInto).
//
// Caller holds db.mu.RLock() (or owns a clean tx snapshot).
// Returns (source, used, needVectorExt, err). When used is false, the caller falls
// back transparently to the regular full-scan path.
func (c *conn) hnswQuerySource(
	ctx context.Context,
	plan *hnswQueryPlan,
	t *table,
	snap *durable.Snapshot,
	args []any,
) (query.Source, bool, bool, error) {
	if plan == nil || c.db == nil || c.db.hnsw == nil || t == nil {
		return query.Source{}, false, false, nil
	}
	entry := c.db.hnsw.lookupForQuery(plan.tableName, plan.colPath, plan.metric)
	if entry == nil {
		return query.Source{}, false, false, nil
	}

	limit, ok := bindHNSWIntOperand(plan.constLimit, plan.limitOrdinal, args)
	if !ok {
		return query.Source{}, false, false, nil
	}
	offset, ok := bindHNSWIntOperand(plan.constOffset, plan.offsetOrdinal, args)
	if !ok {
		return query.Source{}, false, false, nil
	}
	if limit == 0 {
		return query.FromSnapshot(store.Snapshot{}), true, false, nil
	}
	searchK := limit + offset
	if searchK <= 0 || searchK > hnswMaxEfSearch {
		return query.Source{}, false, false, nil
	}

	var qvec []float32
	if plan.vecParamOrdinal >= 0 {
		if plan.vecParamOrdinal >= len(args) {
			return query.Source{}, false, false, nil
		}
		var parsed bool
		c.hnswQueryVec, parsed = parseHNSWQueryVectorParam(c.hnswQueryVec, args[plan.vecParamOrdinal])
		if !parsed {
			return query.Source{}, false, false, nil
		}
		qvec = c.hnswQueryVec
	} else {
		qvec = plan.constVec
	}

	entry.mu.RLock()
	idx := entry.idx
	if idx == nil || len(qvec) != entry.meta.Dim {
		entry.mu.RUnlock()
		return query.Source{}, false, false, nil
	}
	if t.collection == nil && snap == nil {
		entry.mu.RUnlock()
		return query.FromSnapshot(store.Snapshot{}), true, false, nil
	}

	var ownSnap bool
	if snap == nil {
		if err := t.collection.SnapshotInto(&c.hnswSnap); err != nil {
			entry.mu.RUnlock()
			return query.Source{}, false, false, err
		}
		snap = &c.hnswSnap
		ownSnap = true
	}
	if ownSnap {
		defer c.hnswSnap.Close()
	}

	indexedCount := idx.Len()
	totalRows := int(snap.Len())
	if plan.nullsFirst && indexedCount < totalRows {
		entry.mu.RUnlock()
		return query.Source{}, false, false, nil
	}
	ef := c.effectiveHNSWEfSearch()

	var results []hnsw.SearchResult
	var searchErr error
	if plan.filterStmt == nil && entry.vvr1 != nil && !entry.vvr1Dirty {
		results, searchErr = entry.searchVVR1Into(qvec, searchK, ef, c.hnswResults[:0])
	} else if plan.filterStmt == nil && entry.rbqEx != nil && !entry.rbqDirty {
		results, searchErr = entry.searchRBQExInto(qvec, searchK, ef, c.hnswResults[:0])
	} else if plan.filterStmt == nil {
		results, searchErr = idx.SearchInto(qvec, searchK, ef, c.hnswResults[:0])
	} else {
		// For filtered hybrid queries, expand ef slightly when caller left it default
		// so selective filters retain high recall while keeping sub-ms latency.
		if ef <= 0 {
			ef = entry.meta.EfSearch
			if minFiltered := max(searchK*4, 128); ef < minFiltered {
				ef = minFiltered
			}
			if indexedCount > 0 && ef > indexedCount {
				ef = indexedCount
			}
		}
		if c.hnswFilter == nil {
			c.hnswFilter = new(hnswFilterEval)
			c.hnswFilter.matchDoc = c.hnswFilter.match
		}
		f := c.hnswFilter
		f.entry = entry
		f.table = t
		f.snap = snap
		f.fastPred = plan.fastPred
		f.filterStmt = plan.filterStmt
		f.exec.Options = c.exec.Options
		f.exec.Options.Workers = 1
		if c.db.extensions == nil || !c.db.extensions.IsEnabled("vector") {
			f.exec.Options.Extensions = c.db.hnsw.vectorFallbackExt(c.db.extensions)
		}
		f.args = args
		f.err = nil
		results, searchErr = idx.SearchFilteredInto(qvec, searchK, ef, f.matchDoc, c.hnswResults[:0])
		filterErr := f.err
		// Clear borrowed pointers so idle connections never pin snapshots/args.
		f.entry = nil
		f.table = nil
		f.snap = nil
		f.fastPred = nil
		f.filterStmt = nil
		f.args = nil
		f.rawSrc.Bind(nil)
		f.exec.ClearBorrowedViews()
		f.exec.Options = query.ExecOptions{}
		f.rawBuf = memlife.ReuseBytes(f.rawBuf, 1<<20)
		f.err = nil
		if filterErr != nil {
			entry.mu.RUnlock()
			return query.Source{}, false, false, filterErr
		}
	}
	c.hnswResults = results
	if searchErr != nil {
		entry.mu.RUnlock()
		return query.Source{}, false, false, nil
	}
	// If the table contains unindexed NULL-vector rows and HNSW returned fewer
	// than searchK results, fall back so NULL-vector tail rows remain SQL-exact.
	if len(results) < searchK && indexedCount < totalRows {
		entry.mu.RUnlock()
		return query.Source{}, false, false, nil
	}

	c.pointDocs.Reset()
	document := c.pointRaw[:0]
	for i := range results {
		if i&31 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				c.pointRaw = document
				c.pointDocs.Reset()
				entry.mu.RUnlock()
				return query.Source{}, false, false, err
			}
		}
		docID := results[i].ID
		if docID == 0 || docID >= uint64(len(entry.docIDToKey)) {
			continue
		}
		key := entry.docIDToKey[docID]
		if key == "" {
			continue
		}
		var found bool
		var err error
		document, found, err = t.snapshotAppendRaw(snap, document[:0], byteview.Bytes(key))
		if err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			entry.mu.RUnlock()
			return query.Source{}, false, false, err
		}
		if !found {
			continue
		}
		if _, err := c.pointDocs.Append(document); err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			entry.mu.RUnlock()
			return query.Source{}, false, false, err
		}
	}
	c.pointRaw = document
	entry.mu.RUnlock()

	needVectorExt := c.db.extensions == nil || !c.db.extensions.IsEnabled("vector")
	return query.FromSegment(&c.pointDocs), true, needVectorExt, nil
}
