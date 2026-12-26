package hnsw

import (
	"math"
	"math/bits"
)

const (
	// Default cutoff cap below which exact SIMD RaBitQ-ex bitmap scanning
	// outperforms graph traversal while evaluating every matching vector.
	defaultFilteredExactCap = 512
)

func (v *VamanaRaBitQ) chooseFilteredMode(allowedCount int, opts FilteredSearchOptions) FilteredSearchMode {
	switch opts.Mode {
	case FilteredModeACORN:
		return FilteredModeACORN
	case FilteredModeExactBitmap:
		return FilteredModeExactBitmap
	default:
		thresh := opts.ExactScanThreshold
		if thresh <= 0 {
			thresh = min(max(v.count/20, 64), defaultFilteredExactCap)
		}
		if allowedCount <= thresh {
			return FilteredModeExactBitmap
		}
		return FilteredModeACORN
	}
}

func (v *VamanaRaBitQ) exactBitsetScanInto(
	query []float32,
	bitset []uint64,
	k int,
	sc *FilteredVVRScratch,
	stats *FilteredSearchStats,
) error {
	if err := v.prepareQuery(&sc.vvr.rq, query); err != nil {
		return err
	}
	sc.ensureExactBuffers(k)

	// Reuse existing SIMD RaBitQ-ex bitset FastScan kernel directly when owned.
	if !v.zeroCopy && v.quant != nil {
		sc.exactIDs, sc.exactDists = v.quant.TopKBitsetInto(&sc.vvr.rq, bitset, k, sc.exactIDs, sc.exactDists)
		stats.CandidatesScored = stats.AllowedCount
		if cap(sc.vvr.beam) < len(sc.exactIDs) {
			sc.vvr.beam = make([]vvr1Cand, len(sc.exactIDs))
		} else {
			sc.vvr.beam = sc.vvr.beam[:len(sc.exactIDs)]
		}
		for i := range sc.exactIDs {
			sc.vvr.beam[i] = vvr1Cand{id: uint32(sc.exactIDs[i]), dist: sc.exactDists[i]}
		}
		return nil
	}

	// Zero-copy VVR1 view path: batch set bits in groups of 16 using v.scoreBatchInto.
	if cap(sc.zcIDs) < 64 {
		sc.zcIDs = make([]uint32, 0, 64)
		sc.zcDists = make([]float32, 0, 64)
	}
	if cap(sc.vvr.beam) < k {
		sc.vvr.beam = make([]vvr1Cand, 0, k)
	} else {
		sc.vvr.beam = sc.vvr.beam[:0]
	}
	beam := sc.vvr.beam
	batchIDs := sc.zcIDs[:0]
	batchDists := sc.zcDists
	flush := func() {
		if len(batchIDs) == 0 {
			return
		}
		batchDists = batchDists[:len(batchIDs)]
		v.scoreBatchInto(&sc.vvr.rq, batchIDs, batchDists)
		stats.CandidatesScored += len(batchIDs)
		for i, id := range batchIDs {
			d := batchDists[i]
			if d != d {
				continue
			}
			if len(beam) == k && d >= beam[k-1].dist {
				continue
			}
			pos := len(beam)
			for pos > 0 && d < beam[pos-1].dist {
				pos--
			}
			if len(beam) < k {
				beam = append(beam, vvr1Cand{})
			}
			copy(beam[pos+1:], beam[pos:])
			beam[pos] = vvr1Cand{id: id, dist: d}
		}
		batchIDs = batchIDs[:0]
	}

	count := v.count
	for wi, word := range bitset {
		for word != 0 {
			bit := bits.TrailingZeros64(word)
			word &= word - 1
			id := (wi << 6) + bit
			if id >= count {
				flush()
				sc.vvr.beam = beam
				sc.zcIDs = batchIDs
				sc.zcDists = batchDists
				return nil
			}
			batchIDs = append(batchIDs, uint32(id))
			if len(batchIDs) == cap(batchIDs) {
				flush()
			}
		}
	}
	flush()
	sc.vvr.beam = beam
	sc.zcIDs = batchIDs
	sc.zcDists = batchDists
	return nil
}

func (v *VamanaRaBitQ) finalizeFilteredOutputs(
	nOut int,
	sqrtL2 bool,
	cands []vvr1Cand,
	dstIDs []uint32,
	dstDists []float32,
) ([]uint32, []float32) {
	if cap(dstIDs) < nOut {
		dstIDs = make([]uint32, nOut)
	} else {
		dstIDs = dstIDs[:nOut]
	}
	if cap(dstDists) < nOut {
		dstDists = make([]float32, nOut)
	} else {
		dstDists = dstDists[:nOut]
	}
	for i := range nOut {
		dstIDs[i] = cands[i].id
		d := cands[i].dist
		if sqrtL2 && v.metric == MetricL2 {
			if d <= 0 {
				d = 0
			} else {
				d = float32(math.Sqrt(float64(d)))
			}
		}
		dstDists[i] = d
	}
	return dstIDs, dstDists
}

// SearchFilteredInto executes predicate-filtered k-NN search over a VamanaRaBitQ
// index using adaptive strategy selection (exact SIMD RaBitQ-ex bitmap scan for
// selective predicates, ACORN-inspired 2-hop graph expansion otherwise).
// Strictly zero heap allocations once sc, dstIDs, and dstDists are warmed.
func (v *VamanaRaBitQ) SearchFilteredInto(
	query []float32,
	bitset []uint64,
	k int,
	opts FilteredSearchOptions,
	sc *FilteredVVRScratch,
	dstIDs []uint32,
	dstDists []float32,
) ([]uint32, []float32, FilteredSearchStats, error) {
	var stats FilteredSearchStats
	if k <= 0 || v.count == 0 || len(bitset) == 0 {
		return dstIDs[:0], dstDists[:0], stats, nil
	}
	if len(query) != v.dim || sc == nil {
		return dstIDs[:0], dstDists[:0], stats, ErrVVR1Corrupt
	}
	allowed := CountBitset(bitset, v.count)
	stats.AllowedCount = allowed
	stats.Selectivity = float64(allowed) / float64(v.count)
	if allowed == 0 {
		return dstIDs[:0], dstDists[:0], stats, nil
	}
	if k > allowed {
		k = allowed
	}
	mode := v.chooseFilteredMode(allowed, opts)
	stats.ModeUsed = mode

	if mode == FilteredModeExactBitmap {
		if err := v.exactBitsetScanInto(query, bitset, k, sc, &stats); err != nil {
			return dstIDs[:0], dstDists[:0], stats, err
		}
	} else {
		ef := opts.Ef
		if ef <= 0 {
			ef = max(k*4, 64)
		}
		if ef < k {
			ef = k
		}
		if ef > allowed {
			ef = allowed
		}
		twoHopCap := opts.TwoHopGamma
		if twoHopCap <= 0 {
			twoHopCap = max(v.maxDegree*2, 64)
		}
		if err := v.acornBeamSearch(query, bitset, ef, twoHopCap, sc, &stats); err != nil {
			return dstIDs[:0], dstDists[:0], stats, err
		}
	}
	nOut := min(k, len(sc.vvr.beam))
	dstIDs, dstDists = v.finalizeFilteredOutputs(nOut, true, sc.vvr.beam, dstIDs, dstDists)
	return dstIDs, dstDists, stats, nil
}

// SearchFilteredRerankInto executes adaptive predicate-filtered RaBitQ-ex search
// and reranks the top min(opts.Rerank, beam) candidates using exact float32
// vectors (row-major len == v.Len() * v.Dim()). Zero heap allocations warm.
func (v *VamanaRaBitQ) SearchFilteredRerankInto(
	query []float32,
	exactVecs []float32,
	bitset []uint64,
	k int,
	opts FilteredSearchOptions,
	sc *FilteredVVRScratch,
	dstIDs []uint32,
	dstDists []float32,
) ([]uint32, []float32, FilteredSearchStats, error) {
	var stats FilteredSearchStats
	if k <= 0 || v.count == 0 || len(bitset) == 0 {
		return dstIDs[:0], dstDists[:0], stats, nil
	}
	if len(query) != v.dim || len(exactVecs) != v.count*v.dim || sc == nil {
		return dstIDs[:0], dstDists[:0], stats, ErrVVR1Corrupt
	}
	allowed := CountBitset(bitset, v.count)
	stats.AllowedCount = allowed
	stats.Selectivity = float64(allowed) / float64(v.count)
	if allowed == 0 {
		return dstIDs[:0], dstDists[:0], stats, nil
	}
	if k > allowed {
		k = allowed
	}
	rerank := opts.Rerank
	if rerank <= 0 {
		rerank = max(k*4, 32)
	}
	if rerank < k {
		rerank = k
	}
	if rerank > allowed {
		rerank = allowed
	}

	mode := v.chooseFilteredMode(allowed, opts)
	stats.ModeUsed = mode
	if mode == FilteredModeExactBitmap {
		if err := v.exactBitsetScanInto(query, bitset, rerank, sc, &stats); err != nil {
			return dstIDs[:0], dstDists[:0], stats, err
		}
	} else {
		ef := opts.Ef
		if ef <= 0 {
			ef = max(rerank*2, 64)
		}
		if ef < rerank {
			ef = rerank
		}
		if ef > allowed {
			ef = allowed
		}
		twoHopCap := opts.TwoHopGamma
		if twoHopCap <= 0 {
			twoHopCap = max(v.maxDegree*2, 64)
		}
		if err := v.acornBeamSearch(query, bitset, ef, twoHopCap, sc, &stats); err != nil {
			return dstIDs[:0], dstDists[:0], stats, err
		}
	}

	nCand := min(rerank, len(sc.vvr.beam))
	if cap(sc.rerankBuf) < nCand {
		sc.rerankBuf = make([]vvr1Cand, nCand)
	} else {
		sc.rerankBuf = sc.rerankBuf[:nCand]
	}
	dim := v.dim
	metric := v.metric
	for i := range nCand {
		id := sc.vvr.beam[i].id
		off := int(id) * dim
		d := vvr1ExactDist(metric, query, exactVecs[off:off+dim])
		sc.rerankBuf[i] = vvr1Cand{id: id, dist: d}
	}
	// Insertion sort reranked candidates ascending by exact distance.
	for i := 1; i < nCand; i++ {
		cur := sc.rerankBuf[i]
		j := i - 1
		for j >= 0 && sc.rerankBuf[j].dist > cur.dist {
			sc.rerankBuf[j+1] = sc.rerankBuf[j]
			j--
		}
		sc.rerankBuf[j+1] = cur
	}
	nOut := min(k, nCand)
	dstIDs, dstDists = v.finalizeFilteredOutputs(nOut, false, sc.rerankBuf, dstIDs, dstDists)
	return dstIDs, dstDists, stats, nil
}
