package gateway

import (
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/tin"
)

// bp128MergeScratch pools all per-query coordinator buffers for exact
// two-phase global-BM25 top-K search over per-shard pgfts.BP128Index instances.
type bp128MergeScratch struct {
	shardStats   []pgfts.BP128ShardStats
	pgftsScratch pgfts.BP128Scratch
	bmwScratch   pgfts.BP128BMWScratch
	terms        [][]byte
	termDFs      []uint64
	shardHits    []pgfts.BM25Hit
	scoredBuf    []tin.Scored
	shardResults []tin.ShardResult
	merger       tin.DistributedTopKMerger
	mergedHits   []tin.ShardHit
}

var bp128MergeScratchPool memlife.Pool[bp128MergeScratch]

func acquireBP128MergeScratch(shards int) *bp128MergeScratch {
	sc := bp128MergeScratchPool.Get()
	if cap(sc.shardStats) < shards {
		sc.shardStats = make([]pgfts.BP128ShardStats, shards)
	} else {
		sc.shardStats = sc.shardStats[:shards]
	}
	sc.terms = sc.terms[:0]
	sc.termDFs = sc.termDFs[:0]
	sc.shardHits = sc.shardHits[:0]
	sc.scoredBuf = sc.scoredBuf[:0]
	sc.shardResults = sc.shardResults[:0]
	sc.mergedHits = sc.mergedHits[:0]
	return sc
}

func (sc *bp128MergeScratch) release() {
	if cap(sc.shardStats) > maxPooledMergeShards || cap(sc.terms) > maxPooledFTSTerms ||
		cap(sc.shardHits) > maxPooledMergeRows || cap(sc.scoredBuf) > maxPooledMergeRows {
		return
	}
	for i := range sc.shardStats {
		stats := &sc.shardStats[i]
		stats.Terms = memlife.ResetSlice(stats.Terms[:cap(stats.Terms)], maxPooledFTSTerms)
		stats.TermDFs = memlife.ReuseCap(stats.TermDFs, maxPooledFTSTerms)
	}
	sc.terms = memlife.ResetSlice(sc.terms[:cap(sc.terms)], maxPooledFTSTerms)
	sc.termDFs = memlife.ReuseCap(sc.termDFs, maxPooledFTSTerms)
	sc.shardResults = memlife.ResetSlice(sc.shardResults, maxPooledMergeShards)
	sc.scoredBuf = sc.scoredBuf[:0]
	sc.shardHits = sc.shardHits[:0]
	sc.mergedHits = memlife.ReuseCap(sc.mergedHits, maxPooledMergeRows)
	bp128MergeScratchPool.Put(sc)
}

// SearchDistributedBP128TopKInto executes exact two-phase cluster-wide Okapi
// BM25 top-K search across per-shard pgfts.BP128Index instances:
//  1. Phase 1 gathers each shard's DocCount, TotalDocLen, and per-term DFs and
//     merges exact cluster-wide TotalDocs, AvgDocLen, and sorted global TermDFs.
//  2. Phase 2 executes SearchBM25GlobalInto against every non-empty shard using
//     the exact global IDF & AvgDocLen with Block-Max WAND pruning.
//  3. Phase 3 k-way merges shard runs via tin.DistributedTopKMerger with
//     deterministic tie-breaking (Score DESC, ShardID ASC, DocID ASC).
//
// Returns handled=false (fail-closed) when any shard index is nil or q is not
// eligible for exact BP128 evaluation (phrases, prefixes, or weights), letting
// the caller fall back to fanoutFTS / tin cleanly. Warm calls reusing dst and
// scratch execute with 0 B/op, 0 allocs/op.
func SearchDistributedBP128TopKInto(
	shards []*pgfts.BP128Index,
	q *pgfts.TSQuery,
	offset, limit int,
	dst []tin.ShardHit,
	sc *bp128MergeScratch,
) ([]tin.ShardHit, bool, error) {
	if len(shards) == 0 || !pgfts.SupportsExactBP128Query(q) {
		return dst[:0], false, nil
	}
	for _, ix := range shards {
		if ix == nil {
			return dst[:0], false, nil
		}
	}
	if limit <= 0 || offset < 0 {
		return dst[:0], true, nil
	}
	if sc == nil {
		sc = acquireBP128MergeScratch(len(shards))
		defer sc.release()
	}
	if cap(sc.shardStats) < len(shards) {
		sc.shardStats = make([]pgfts.BP128ShardStats, len(shards))
	} else {
		sc.shardStats = sc.shardStats[:len(shards)]
	}

	// Phase 1: gather and merge exact cluster-wide document count, length, and DFs.
	var totalDocs, totalDocLen uint64
	for i, ix := range shards {
		if !ix.ShardStatsInto(q, &sc.shardStats[i]) {
			return dst[:0], false, nil
		}
		totalDocs += sc.shardStats[i].DocCount
		totalDocLen += sc.shardStats[i].TotalDocLen
	}
	if totalDocs == 0 {
		return dst[:0], true, nil
	}
	sc.terms = append(sc.terms[:0], sc.shardStats[0].Terms...)
	nTerms := len(sc.terms)
	if cap(sc.termDFs) < nTerms {
		sc.termDFs = make([]uint64, nTerms)
	} else {
		sc.termDFs = sc.termDFs[:nTerms]
	}
	clear(sc.termDFs)
	for i := range shards {
		dfs := sc.shardStats[i].TermDFs
		for t := range nTerms {
			sc.termDFs[t] += dfs[t]
		}
	}
	global := pgfts.BP128GlobalParams{
		TotalDocs: totalDocs,
		AvgDocLen: float64(totalDocLen) / float64(totalDocs),
		Terms:     sc.terms,
		TermDFs:   sc.termDFs,
	}

	// Phase 2: per-shard exact global-BM25 top-(offset+limit) scoring.
	need := offset + limit
	if cap(sc.scoredBuf) < len(shards)*need {
		sc.scoredBuf = make([]tin.Scored, 0, len(shards)*need)
	} else {
		sc.scoredBuf = sc.scoredBuf[:0]
	}
	if cap(sc.shardResults) < len(shards) {
		sc.shardResults = make([]tin.ShardResult, 0, len(shards))
	} else {
		sc.shardResults = sc.shardResults[:0]
	}
	for s, ix := range shards {
		if sc.shardStats[s].DocCount == 0 {
			continue
		}
		hits, handled, err := ix.SearchBM25GlobalInto(q, need, &global, sc.shardHits[:0], &sc.pgftsScratch)
		sc.shardHits = hits
		if err != nil {
			return dst[:0], false, err
		}
		if !handled {
			return dst[:0], false, nil
		}
		if len(hits) == 0 {
			continue
		}
		start := len(sc.scoredBuf)
		for _, h := range hits {
			sc.scoredBuf = append(sc.scoredBuf, tin.Scored{
				Doc:   tin.DocID(h.DocID),
				Score: float64(h.Score),
			})
		}
		sc.shardResults = append(sc.shardResults, tin.ShardResult{
			ShardID: uint32(s),
			Hits:    sc.scoredBuf[start:len(sc.scoredBuf)],
		})
	}
	if len(sc.shardResults) == 0 {
		return dst[:0], true, nil
	}

	// Phase 3: deterministic k-way top-K merge via tin.DistributedTopKMerger.
	sc.mergedHits = sc.merger.Merge(sc.shardResults, need, sc.mergedHits[:0])
	if offset >= len(sc.mergedHits) {
		return dst[:0], true, nil
	}
	win := sc.mergedHits[offset:]
	if len(win) > limit {
		win = win[:limit]
	}
	if cap(dst) < len(win) {
		dst = make([]tin.ShardHit, len(win))
	} else {
		dst = dst[:len(win)]
	}
	copy(dst, win)
	return dst, true, nil
}

// SearchDistributedBP128BMWTopKInto executes exact two-phase top-K BM25 search
// over per-shard pgfts.BP128BMWIndex instances:
//   - When exactly one shard is non-empty, local and global BM25 statistics are
//     identical, so it executes SearchTSQueryBMWInto directly with Block-Max
//     WAND block skipping and skips the k-way merger.
//   - When multiple shards are non-empty, it computes exact cluster-wide IDF
//     and AvgDocLen and delegates to SearchBM25GlobalInto so scores and DocID
//     tie-breaks match exhaustive BP128 bit-for-bit.
//   - Any nil shard/index or ineligible query (phrase, prefix, weight) returns
//     handled=false so callers fall back cleanly.
//
// Warm calls reusing dst and scratch execute with 0 B/op, 0 allocs/op.
func SearchDistributedBP128BMWTopKInto(
	shards []*pgfts.BP128BMWIndex,
	q *pgfts.TSQuery,
	offset, limit int,
	dst []tin.ShardHit,
	sc *bp128MergeScratch,
) ([]tin.ShardHit, bool, error) {
	if len(shards) == 0 || !pgfts.SupportsExactBP128Query(q) {
		return dst[:0], false, nil
	}
	for _, m := range shards {
		if m == nil || m.Index() == nil {
			return dst[:0], false, nil
		}
	}
	if limit <= 0 || offset < 0 {
		return dst[:0], true, nil
	}
	if sc == nil {
		sc = acquireBP128MergeScratch(len(shards))
		defer sc.release()
	}
	if cap(sc.shardStats) < len(shards) {
		sc.shardStats = make([]pgfts.BP128ShardStats, len(shards))
	} else {
		sc.shardStats = sc.shardStats[:len(shards)]
	}

	var totalDocs, totalDocLen uint64
	nonEmpty := 0
	lastNonEmpty := -1
	for i, m := range shards {
		if !m.Index().ShardStatsInto(q, &sc.shardStats[i]) {
			return dst[:0], false, nil
		}
		if sc.shardStats[i].DocCount > 0 {
			totalDocs += sc.shardStats[i].DocCount
			totalDocLen += sc.shardStats[i].TotalDocLen
			nonEmpty++
			lastNonEmpty = i
		}
	}
	if totalDocs == 0 {
		return dst[:0], true, nil
	}
	need := offset + limit

	// Single non-empty shard: local == global exactly; run Block-Max WAND directly.
	if nonEmpty == 1 {
		m := shards[lastNonEmpty]
		hits, bmwOK, err := m.SearchTSQueryBMWInto(q, need, sc.shardHits[:0], &sc.bmwScratch)
		sc.shardHits = hits
		if err != nil {
			return dst[:0], false, err
		}
		if bmwOK {
			if offset >= len(hits) {
				return dst[:0], true, nil
			}
			win := hits[offset:]
			if len(win) > limit {
				win = win[:limit]
			}
			if cap(dst) < len(win) {
				dst = make([]tin.ShardHit, len(win))
			} else {
				dst = dst[:len(win)]
			}
			sid := uint32(lastNonEmpty)
			for i, h := range win {
				dst[i] = tin.ShardHit{
					ShardID: sid,
					Doc:     tin.DocID(h.DocID),
					Score:   float64(h.Score),
				}
			}
			return dst, true, nil
		}
	}

	// Multi-shard (or complex boolean shape): exact global-BM25 scoring + k-way merge.
	sc.terms = append(sc.terms[:0], sc.shardStats[0].Terms...)
	nTerms := len(sc.terms)
	if cap(sc.termDFs) < nTerms {
		sc.termDFs = make([]uint64, nTerms)
	} else {
		sc.termDFs = sc.termDFs[:nTerms]
	}
	clear(sc.termDFs)
	for i := range shards {
		dfs := sc.shardStats[i].TermDFs
		for t := range nTerms {
			sc.termDFs[t] += dfs[t]
		}
	}
	global := pgfts.BP128GlobalParams{
		TotalDocs: totalDocs,
		AvgDocLen: float64(totalDocLen) / float64(totalDocs),
		Terms:     sc.terms,
		TermDFs:   sc.termDFs,
	}
	if cap(sc.scoredBuf) < len(shards)*need {
		sc.scoredBuf = make([]tin.Scored, 0, len(shards)*need)
	} else {
		sc.scoredBuf = sc.scoredBuf[:0]
	}
	if cap(sc.shardResults) < len(shards) {
		sc.shardResults = make([]tin.ShardResult, 0, len(shards))
	} else {
		sc.shardResults = sc.shardResults[:0]
	}
	for s, m := range shards {
		if sc.shardStats[s].DocCount == 0 {
			continue
		}
		hits, handled, err := m.Index().SearchBM25GlobalInto(q, need, &global, sc.shardHits[:0], &sc.pgftsScratch)
		sc.shardHits = hits
		if err != nil {
			return dst[:0], false, err
		}
		if !handled {
			return dst[:0], false, nil
		}
		if len(hits) == 0 {
			continue
		}
		start := len(sc.scoredBuf)
		for _, h := range hits {
			sc.scoredBuf = append(sc.scoredBuf, tin.Scored{
				Doc:   tin.DocID(h.DocID),
				Score: float64(h.Score),
			})
		}
		sc.shardResults = append(sc.shardResults, tin.ShardResult{
			ShardID: uint32(s),
			Hits:    sc.scoredBuf[start:len(sc.scoredBuf)],
		})
	}
	if len(sc.shardResults) == 0 {
		return dst[:0], true, nil
	}
	sc.mergedHits = sc.merger.Merge(sc.shardResults, need, sc.mergedHits[:0])
	if offset >= len(sc.mergedHits) {
		return dst[:0], true, nil
	}
	win := sc.mergedHits[offset:]
	if len(win) > limit {
		win = win[:limit]
	}
	if cap(dst) < len(win) {
		dst = make([]tin.ShardHit, len(win))
	} else {
		dst = dst[:len(win)]
	}
	copy(dst, win)
	return dst, true, nil
}
