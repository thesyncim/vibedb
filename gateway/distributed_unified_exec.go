package gateway

import (
	"slices"

	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/pipe"
	"github.com/thesyncim/vibedb/internal/wire"
	"github.com/thesyncim/vibedb/query"
)

// UnifiedExecStats captures wire-compression and pruning telemetry returned by
// each distributed workload executed through UnifiedDistributedCoord.
type UnifiedExecStats struct {
	RawBytes      int64
	WireBytes     int64
	LeavesTotal   int
	LeavesPruned  int
	RowsRemaining int
	CoExec        pipe.CoExecStats
}

// WireReductionRatio returns RawBytes / WireBytes, or 0 when WireBytes == 0.
func (s UnifiedExecStats) WireReductionRatio() float64 {
	if s.WireBytes == 0 {
		return 0
	}
	return float64(s.RawBytes) / float64(s.WireBytes)
}

// UnifiedExecScratch holds caller-owned reusable working buffers for all five
// distributed execution lanes so warm calls perform 0 B/op, 0 allocs/op.
// Not safe for concurrent use by multiple goroutines.
type UnifiedExecScratch struct {
	radixSc      pipe.FastRadixScratch
	mergeSc      pipe.FastRadixScratch
	mergeKeys    []int64
	mergeVals    []int64
	mergedGroups []pipe.GroupAgg

	wireFrame   wire.Frame
	wireDec     wire.Frame
	wireBuf     []byte
	wireSc      wire.FrameScratch
	groupKeys   []int64
	groupCounts []int64
	groupSums   []int64
	groupMins   []int64
	groupMaxs   []int64

	hllShards []query.HLL16K
	hllMerged query.HLL16K
	hllWire   []byte
	hllTmp    query.HLL16K
	ddShards  []query.DDSketch
	ddMerged  query.DDSketch
	ddWire    []byte
	ddTmp     query.DDSketch

	coScratch pipe.CoExec64QScratch
	coMerged  [pipe.CoExecMaxQueries]pipe.CoExecScalarResult

	vecSc     hnsw.IVFHybridScratch
	vecLocal  []hnsw.HybridResult
	vecMerged []hnsw.HybridResult
	vecIDs    []int64
	vecScores []float64
}

// UnifiedDistributedCoord composes five landed execution engines across S
// shards with zero duplication and zero background goroutines:
//   - internal/pipe.ReduceInto (Yannakakis two-pass semi-join reduction)
//   - internal/pipe.FastRadixGroupSumInto (cache-resident SWAR GROUP BY)
//   - query.HLL16K + query.DDSketch (associative COUNT(DISTINCT) & quantiles)
//   - internal/pipe.CoExec64Q (multi-query scatter-gather batching)
//   - internal/hnsw.IVFHybrid + internal/wire (filtered vector Top-K over VWF1)
type UnifiedDistributedCoord struct {
	numShards int
}

// NewUnifiedDistributedCoord creates a coordinator over numShards shards.
func NewUnifiedDistributedCoord(numShards int) *UnifiedDistributedCoord {
	if numShards < 1 {
		numShards = 1
	}
	return &UnifiedDistributedCoord{numShards: numShards}
}

// ShardCount returns the configured shard count.
func (c *UnifiedDistributedCoord) ShardCount() int { return c.numShards }

// ExecSemiJoin runs Yannakakis two-pass exact semi-join reduction across all
// shard JoinTrees, aggregating leaf pruning and surviving row counts.
func (c *UnifiedDistributedCoord) ExecSemiJoin(
	trees []*pipe.JoinTree,
	scratches []pipe.ReduceScratch,
) (UnifiedExecStats, error) {
	var total UnifiedExecStats
	for i, tr := range trees {
		st, err := pipe.ReduceInto(tr, &scratches[i])
		if err != nil {
			return total, err
		}
		total.LeavesTotal += st.LeavesTotal
		total.LeavesPruned += st.LeavesPruned
		for _, rem := range st.RowsRemaining {
			total.RowsRemaining += rem
		}
	}
	return total, nil
}

// ExecRadixGroupSumInto runs shard-local FastRadixGroupSumInto across all
// shards, encodes each shard's partial aggregates into VWF1 (internal/wire),
// decodes them on the coordinator, and merges associatively (0 B/op warm).
func (c *UnifiedDistributedCoord) ExecRadixGroupSumInto(
	shardKeys [][]int64,
	shardVals [][]int64,
	sc *UnifiedExecScratch,
) ([]pipe.GroupAgg, UnifiedExecStats, error) {
	var st UnifiedExecStats
	sc.mergeKeys = sc.mergeKeys[:0]
	sc.mergeVals = sc.mergeVals[:0]
	sc.mergedGroups = sc.mergedGroups[:0]

	var totalRaw int64
	var totalWire int64
	// Use a reusable map-free associative merger over sorted (Key) partials.
	for s := range len(shardKeys) {
		totalRaw += int64(len(shardKeys[s])) * 16 // raw (int64 key, int64 val)
		partials := pipe.FastRadixGroupSumInto(shardKeys[s], shardVals[s], &sc.radixSc)
		n := len(partials)
		if n == 0 {
			continue
		}
		sc.groupKeys = growI64(sc.groupKeys, n)
		sc.groupCounts = growI64(sc.groupCounts, n)
		sc.groupSums = growI64(sc.groupSums, n)
		sc.groupMins = growI64(sc.groupMins, n)
		sc.groupMaxs = growI64(sc.groupMaxs, n)
		for i, g := range partials {
			sc.groupKeys[i] = g.Key
			sc.groupCounts[i] = g.Count
			sc.groupSums[i] = g.Sum
			sc.groupMins[i] = g.Min
			sc.groupMaxs[i] = g.Max
		}

		// Encode shard partials into VWF1 columnar frame.
		sc.wireFrame.Reset(5)
		sc.wireFrame.Rows = n
		sc.wireFrame.Cols = sc.wireFrame.Cols[:5]
		sc.wireFrame.Cols[0] = wire.Column{Kind: wire.ColInt64, Ints: sc.groupKeys[:n]}
		sc.wireFrame.Cols[1] = wire.Column{Kind: wire.ColInt64, Ints: sc.groupCounts[:n]}
		sc.wireFrame.Cols[2] = wire.Column{Kind: wire.ColInt64, Ints: sc.groupSums[:n]}
		sc.wireFrame.Cols[3] = wire.Column{Kind: wire.ColInt64, Ints: sc.groupMins[:n]}
		sc.wireFrame.Cols[4] = wire.Column{Kind: wire.ColInt64, Ints: sc.groupMaxs[:n]}

		var err error
		sc.wireBuf, err = wire.EncodeFrameInto(sc.wireBuf[:0], &sc.wireFrame, wire.EncodeOptions{}, &sc.wireSc)
		if err != nil {
			return nil, st, err
		}
		totalWire += int64(len(sc.wireBuf))

		if err := wire.DecodeFrameInto(&sc.wireDec, sc.wireBuf, 64<<20, &sc.wireSc); err != nil {
			return nil, st, err
		}
		dk := sc.wireDec.Cols[0].Ints
		dc := sc.wireDec.Cols[1].Ints
		ds := sc.wireDec.Cols[2].Ints
		dmn := sc.wireDec.Cols[3].Ints
		dmx := sc.wireDec.Cols[4].Ints
		for i := range sc.wireDec.Rows {
			sc.mergedGroups = append(sc.mergedGroups, pipe.GroupAgg{
				Key:   dk[i],
				Count: dc[i],
				Sum:   ds[i],
				Min:   dmn[i],
				Max:   dmx[i],
			})
		}
	}

	// Sort-merge partial GroupAggs by Key associatively (zero map, zero allocs).
	slices.SortFunc(sc.mergedGroups, func(a, b pipe.GroupAgg) int {
		if a.Key < b.Key {
			return -1
		}
		if a.Key > b.Key {
			return 1
		}
		return 0
	})
	out := sc.mergedGroups[:0]
	for _, g := range sc.mergedGroups {
		if len(out) > 0 && out[len(out)-1].Key == g.Key {
			cur := &out[len(out)-1]
			cur.Count += g.Count
			cur.Sum += g.Sum
			if g.Min < cur.Min {
				cur.Min = g.Min
			}
			if g.Max > cur.Max {
				cur.Max = g.Max
			}
			continue
		}
		out = append(out, g)
	}
	sc.mergedGroups = out
	st.RawBytes = totalRaw
	st.WireBytes = totalWire
	return sc.mergedGroups, st, nil
}

// ExecSketchesInto builds shard-local HLL16K and DDSketch summaries, exchanges
// their compact binary payloads across shards, merges them associatively on the
// coordinator, and returns (hllEstimate, quantileEstimate, stats).
func (c *UnifiedDistributedCoord) ExecSketchesInto(
	shardIDs [][]uint64,
	shardVals [][]float64,
	quantile float64,
	sc *UnifiedExecScratch,
) (uint64, float64, bool, UnifiedExecStats, error) {
	var st UnifiedExecStats
	nShards := len(shardIDs)
	if cap(sc.hllShards) < nShards {
		sc.hllShards = make([]query.HLL16K, nShards)
		sc.ddShards = make([]query.DDSketch, nShards)
	} else {
		sc.hllShards = sc.hllShards[:nShards]
		sc.ddShards = sc.ddShards[:nShards]
	}
	sc.hllMerged.Reset()
	sc.ddMerged.Reset()

	for s := range nShards {
		hll := &sc.hllShards[s]
		dd := &sc.ddShards[s]
		hll.Reset()
		dd.Reset()
		for _, id := range shardIDs[s] {
			hll.AddUint64(id)
			st.RawBytes += 8
		}
		for _, v := range shardVals[s] {
			dd.Add(v)
			st.RawBytes += 8
		}

		// Marshal + unmarshal shard sketches to exercise real wire exchange.
		sc.hllWire = hll.MarshalInto(sc.hllWire[:0])
		st.WireBytes += int64(len(sc.hllWire))
		if err := sc.hllTmp.UnmarshalFrom(sc.hllWire); err != nil {
			return 0, 0, false, st, err
		}
		sc.hllMerged.Merge(&sc.hllTmp)

		sc.ddWire = dd.MarshalInto(sc.ddWire[:0])
		st.WireBytes += int64(len(sc.ddWire))
		if err := sc.ddTmp.UnmarshalFrom(sc.ddWire); err != nil {
			return 0, 0, false, st, err
		}
		sc.ddMerged.Merge(&sc.ddTmp)
	}
	qVal, ok := sc.ddMerged.Quantile(quantile)
	return sc.hllMerged.Estimate(), qVal, ok, st, nil
}

// ExecCoExec64QInto executes a compiled CoExec64Q plan across all shards and
// associatively merges exact scalar aggregates for each query in the batch.
func (c *UnifiedDistributedCoord) ExecCoExec64QInto(
	plan *pipe.CoExec64Q,
	batches []*pipe.CoExecBatch,
	sc *UnifiedExecScratch,
) ([]pipe.CoExecScalarResult, UnifiedExecStats, error) {
	var st UnifiedExecStats
	nq := plan.NumQueries()
	clear(sc.coMerged[:nq])
	for _, b := range batches {
		cs, err := plan.Execute(b, &sc.coScratch)
		if err != nil {
			return nil, st, err
		}
		st.CoExec.BlocksTotal += cs.BlocksTotal
		st.CoExec.BlocksScanned += cs.BlocksScanned
		st.CoExec.BlocksSkipped += cs.BlocksSkipped
		st.CoExec.BytesRead += cs.BytesRead
		for qi := range nq {
			dst := &sc.coMerged[qi]
			src := sc.coScratch.Scalars[qi]
			dst.CountAll += src.CountAll
			dst.CountVal += src.CountVal
			dst.Sum += src.Sum
			if src.HasVal {
				if !dst.HasVal {
					dst.Min = src.Min
					dst.Max = src.Max
					dst.HasVal = true
				} else {
					if src.Min < dst.Min {
						dst.Min = src.Min
					}
					if src.Max > dst.Max {
						dst.Max = src.Max
					}
				}
			}
		}
	}
	return sc.coMerged[:nq], st, nil
}

// ExecFilteredVectorTopKInto runs filtered ANN search via IVFHybrid on each
// shard, exchanges only each shard's Top-K (ID, Score) through VWF1, and merges
// globally on the coordinator by descending Score (ascending ID on tie).
func (c *UnifiedDistributedCoord) ExecFilteredVectorTopKInto(
	shards []*hnsw.IVFHybrid,
	shardVecs [][]float32,
	shardFilters [][]uint64,
	qVec []float32,
	params hnsw.IVFHybridSearchParams,
	sc *UnifiedExecScratch,
) ([]hnsw.HybridResult, UnifiedExecStats, error) {
	var st UnifiedExecStats
	sc.vecMerged = sc.vecMerged[:0]

	for s, idx := range shards {
		st.RawBytes += int64(len(shardVecs[s]) * 4)
		var filter []uint64
		if s < len(shardFilters) {
			filter = shardFilters[s]
		}
		var err error
		sc.vecLocal, _, err = idx.SearchInto(qVec, params, filter, shardVecs[s], sc.vecLocal[:0], &sc.vecSc)
		if err != nil {
			return nil, st, err
		}
		n := len(sc.vecLocal)
		if n == 0 {
			continue
		}
		sc.vecIDs = growI64(sc.vecIDs, n)
		sc.vecScores = growF64(sc.vecScores, n)
		for i, r := range sc.vecLocal {
			sc.vecIDs[i] = int64(r.ID)
			sc.vecScores[i] = float64(r.Score)
		}

		// Exchange shard Top-K over VWF1 columnar frame.
		sc.wireFrame.Reset(2)
		sc.wireFrame.Rows = n
		sc.wireFrame.Cols = sc.wireFrame.Cols[:2]
		sc.wireFrame.Cols[0] = wire.Column{Kind: wire.ColInt64, Ints: sc.vecIDs[:n]}
		sc.wireFrame.Cols[1] = wire.Column{Kind: wire.ColFloat64, Floats: sc.vecScores[:n]}
		sc.wireBuf, err = wire.EncodeFrameInto(sc.wireBuf[:0], &sc.wireFrame, wire.EncodeOptions{}, &sc.wireSc)
		if err != nil {
			return nil, st, err
		}
		st.WireBytes += int64(len(sc.wireBuf))
		if err := wire.DecodeFrameInto(&sc.wireDec, sc.wireBuf, 16<<20, &sc.wireSc); err != nil {
			return nil, st, err
		}
		ids := sc.wireDec.Cols[0].Ints
		scores := sc.wireDec.Cols[1].Floats
		for i := range sc.wireDec.Rows {
			sc.vecMerged = append(sc.vecMerged, hnsw.HybridResult{
				ID:    uint32(ids[i]),
				Score: float32(scores[i]),
			})
		}
	}

	slices.SortFunc(sc.vecMerged, func(a, b hnsw.HybridResult) int {
		if a.Score > b.Score {
			return -1
		}
		if a.Score < b.Score {
			return 1
		}
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	if len(sc.vecMerged) > params.K {
		sc.vecMerged = sc.vecMerged[:params.K]
	}
	return sc.vecMerged, st, nil
}

func growI64(buf []int64, n int) []int64 {
	if cap(buf) < n {
		return make([]int64, n)
	}
	return buf[:n]
}

func growF64(buf []float64, n int) []float64 {
	if cap(buf) < n {
		return make([]float64, n)
	}
	return buf[:n]
}
