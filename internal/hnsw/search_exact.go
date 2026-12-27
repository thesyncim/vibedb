package hnsw

import "github.com/thesyncim/vibedb/internal/idxutil"

// scoreDocs and scoreOrdinals run with a read lock or pin held by the caller.
// The external-ID table already excludes tombstones. Ordinals require a live check.
func (idx *searchGraph) scoreDocs(query []float32, idMap *idxutil.IDMap, docIDs []uint64, scratch *SearchScratch, outDists []float32, outFound []bool) {
	s := scratch
	if idx.cfg.Metric == MetricCosine {
		if s == nil {
			s = idx.acquireScratch(0)
			defer idx.releaseScratch(s)
		} else {
			s.ensureQueryBuffers(idx.dim, idx.cfg.Quantization)
		}
	}
	qf, sumQ := idx.prepareExactQuery(query, s)
	for i, docID := range docIDs {
		ord, ok := idMap.Get(docID)
		if !ok {
			outFound[i] = false
			outDists[i] = 0
			continue
		}
		outFound[i] = true
		var raw float32
		if idx.store.keepF32 {
			raw = idx.store.distQueryF32(qf, ord)
		} else if idx.cfg.Quantization == QuantSQ4 {
			raw = idx.store.distQuerySQ4Asymmetric(qf, sumQ, ord)
		} else {
			raw = idx.store.distQuerySQ8Asymmetric(qf, sumQ, ord)
		}
		outDists[i] = idx.store.finalizeDistance(raw)
	}
}

func (idx *searchGraph) scoreOrdinals(query []float32, ordinals []uint32, scratch *SearchScratch, outDists []float32, outFound []bool) {
	s := scratch
	if idx.cfg.Metric == MetricCosine {
		if s == nil {
			s = idx.acquireScratch(0)
			defer idx.releaseScratch(s)
		} else {
			s.ensureQueryBuffers(idx.dim, idx.cfg.Quantization)
		}
	}
	qf, sumQ := idx.prepareExactQuery(query, s)
	idx.scoreExactOrdinals(qf, sumQ, ordinals, outDists, outFound)
}

func (idx *searchGraph) prepareExactQuery(query []float32, s *SearchScratch) (qf []float32, sumQ float32) {
	qf = query
	if idx.cfg.Metric == MetricCosine {
		normalizeL2Into(query, s.queryF32[:idx.dim])
		qf = s.queryF32[:idx.dim]
	}
	if !idx.store.keepF32 && idx.cfg.Metric != MetricL2 {
		var s64 float64
		for _, v := range qf {
			s64 += float64(v)
		}
		sumQ = float32(s64)
	}
	return qf, sumQ
}

func (idx *searchGraph) scoreExactOrdinals(
	qf []float32,
	sumQ float32,
	ordinals []uint32,
	outDists []float32,
	outFound []bool,
) {
	count := uint32(idx.store.count)
	hasDeleted := idx.deletedCount > 0
	deleted := idx.deleted
	for i, ord := range ordinals {
		if ord >= count || (hasDeleted && (deleted[ord>>6]&(uint64(1)<<(ord&63))) != 0) {
			outFound[i] = false
			outDists[i] = 0
			continue
		}
		outFound[i] = true
		var raw float32
		if idx.store.keepF32 {
			raw = idx.store.distQueryF32(qf, ord)
		} else if idx.cfg.Quantization == QuantSQ4 {
			raw = idx.store.distQuerySQ4Asymmetric(qf, sumQ, ord)
		} else {
			raw = idx.store.distQuerySQ8Asymmetric(qf, sumQ, ord)
		}
		outDists[i] = idx.store.finalizeDistance(raw)
	}
}
