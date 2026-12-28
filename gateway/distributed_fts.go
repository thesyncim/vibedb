package gateway

import (
	"context"
	"fmt"
	"math"
	"sync"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const maxPooledFTSTerms = 256

type ftsMergeScratch struct {
	shardStats   []tin.ShardStats
	gs           tin.GlobalStats
	gsBuf        []byte
	merger       tin.DistributedTopKMerger
	shardResults []tin.ShardResult
	scoredBuf    []tin.Scored
	hits         []tin.ShardHit
}

var ftsMergeScratchPool = memlife.NewPool(func() *ftsMergeScratch { return &ftsMergeScratch{gsBuf: make([]byte, 0, 256)} }, nil)

func getFTSMergeScratch(shards int) *ftsMergeScratch {
	sc := ftsMergeScratchPool.Get()
	if cap(sc.shardStats) < shards {
		sc.shardStats = make([]tin.ShardStats, shards)
	} else {
		sc.shardStats = sc.shardStats[:shards]
	}
	for i := range sc.shardStats {
		sc.shardStats[i].Reset(uint32(i))
	}
	sc.gs.Reset()
	sc.gsBuf = sc.gsBuf[:0]
	sc.shardResults = sc.shardResults[:0]
	sc.scoredBuf = sc.scoredBuf[:0]
	sc.hits = sc.hits[:0]
	return sc
}

func (sc *ftsMergeScratch) release() {
	if cap(sc.shardStats) > maxPooledMergeShards {
		return
	}
	for i := range sc.shardStats {
		stats := &sc.shardStats[i]
		stats.TermDFs = memlife.ReuseCap(stats.TermDFs, maxPooledFTSTerms)
	}
	sc.gs.Terms = memlife.ReuseCap(sc.gs.Terms, maxPooledFTSTerms)
	sc.shardResults = memlife.ResetSlice(sc.shardResults, maxPooledMergeShards)
	sc.scoredBuf = memlife.ReuseCap(sc.scoredBuf, maxPooledMergeRows)
	sc.hits = memlife.ReuseCap(sc.hits, maxPooledMergeRows)
	sc.gsBuf = memlife.ReuseBytes(sc.gsBuf, 64<<10)
	ftsMergeScratchPool.Put(sc)
}

// fanoutFTS executes a two-phase exact global-BM25 distributed full-text query
// across all target shards:
//
//  1. Phase 1 (Stats Gather): scatter FTSStatsRequest in parallel across all
//     target shards, decode each shard's tin.ShardStats, and merge them into
//     exact cluster-wide tin.GlobalStats via tin.MergeGlobalStats.
//  2. Phase 2 (Global-BM25 Scored Search): scatter the rewritten shard SQL plus
//     encoded tin.GlobalStats in parallel across all target shards. Each shard
//     evaluates the WHERE ==> predicate via its tin index, scores matching rows
//     with exact global BM25 IDF & AvgDocLen, and prunes to Top-(Limit+Offset)
//     when ordered by SCORE() DESC.
//  3. Phase 3 (Deterministic Top-K Merge): k-way merge the N shard runs via
//     tin.DistributedTopKMerger (zero alloc when warm) or multi-key sort when
//     secondary ORDER BY keys are present.
//
// Partial-result policy is strictly fail-closed: any shard error cancels all
// sibling shards immediately and fails the whole operation.
func (e *Executor) fanoutFTS(ctx context.Context, pl *plan, p Profile) (*Result, error) {
	opctx, cancel := tightenTimeoutSignal(ctx, p.GlobalDeadline)
	defer cancel()

	nShards := len(pl.calls)
	workers := min(max(1, p.MaxConcurrency), nShards)

	scratch := getFTSMergeScratch(nShards)
	defer scratch.release()

	// --- Phase 1: Parallel ShardStats gather ---
	if err := e.fanoutFTSStats(opctx, cancel, pl, p, workers, scratch); err != nil {
		return nil, err
	}
	tin.MergeGlobalStats(scratch.shardStats[:nShards], &scratch.gs)
	if scratch.gs.DocCount == 0 {
		// All target shards have zero indexed documents for the match path.
		e.metrics.observeResult(0, 0)
		return &Result{Kind: shardservice.ResponseRows, Columns: pl.fts.outputCols}, nil
	}
	globalStatsBytes := scratch.gs.AppendEncode(scratch.gsBuf[:0])
	scratch.gsBuf = globalStatsBytes

	// --- Phase 2: Parallel Global-BM25 scored search (non-empty shards only) ---
	var shardTopK uint32
	if pl.fts.orderByScoreOnly && pl.hasLimit && pl.limit > 0 {
		need64 := uint64(pl.offset) + uint64(pl.limit)
		if need64 > uint64(math.MaxUint32) {
			need64 = uint64(math.MaxUint32)
		}
		shardTopK = uint32(need64)
	}

	results := make([]*shardservice.ShardResponse, nShards)
	var (
		mu         sync.Mutex
		firstErr   error
		totalRows  uint64
		totalBytes uint64
	)
	fail := func(err error) {
		mu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		mu.Unlock()
		cancel()
	}

	jobs := make(chan int)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for i := range jobs {
				select {
				case <-opctx.Done():
					return
				default:
				}

				base := pl.calls[i].req
				var params []shardservice.Param
				if pl.fts.shardParamCount > 0 && pl.fts.shardParamCount <= len(base.Params) {
					params = base.Params[:pl.fts.shardParamCount]
				}
				var paramTypes []sqldriver.ParamType
				if len(base.ParamTypes) > 0 && pl.fts.shardParamCount <= len(base.ParamTypes) {
					paramTypes = base.ParamTypes[:pl.fts.shardParamCount]
				}

				req := shardRequestPool.Get()
				*req = shardservice.ShardRequest{
					Authority:            base.Authority,
					SQL:                  pl.fts.shardSQL,
					Params:               params,
					ParamTypes:           paramTypes,
					Distribution:         base.Distribution,
					Shard:                base.Shard,
					AllocationGeneration: base.AllocationGeneration,
					RoutingVersion:       base.RoutingVersion,
					OwnershipEpoch:       base.OwnershipEpoch,
					ReadPolicy:           base.ReadPolicy,
					ReadCut:              base.ReadCut,
					ExecutionMode:        shardservice.ExecutionReadOnly,
					Deadline:             p.PerShardDeadline,
					MaxRows:              p.PerShardRows,
					MaxResultBytes:       p.PerShardBytes,
					BucketBits:           base.BucketBits,
					AccessScopes:         base.AccessScopes,
					ReadFenceID:          base.ReadFenceID,
					FTSGlobalScore: shardservice.FTSGlobalScoreRequest{
						Query:        pl.fts.query,
						GlobalStats:  globalStatsBytes,
						ScoreCols:    pl.fts.scoreCols,
						TextCol:      pl.fts.textCol,
						StripTextCol: pl.fts.stripTextCol,
						OrderByScore: pl.fts.orderByScore,
						ScoreAsc:     pl.fts.scoreAsc,
						TopK:         shardTopK,
					},
				}

				sctx, sc := tightenTimeout(opctx, p.PerShardDeadline)
				resp, err := e.client.Do(sctx, pl.calls[i].address, req)
				sc()
				shardRequestPool.Put(req)

				if err != nil {
					fail(err)
					return
				}
				results[i] = resp

				rows := uint64(resp.Rows.Len())
				b := responseBytes(resp)
				mu.Lock()
				totalRows += rows
				totalBytes += b
				over := checkAggregate(p, totalRows, totalBytes)
				mu.Unlock()
				if over != nil {
					fail(over)
					return
				}
			}
		})
	}
	go func() {
		defer close(jobs)
		for i := range pl.calls {
			if scratch.shardStats[i].DocCount == 0 {
				continue
			}
			select {
			case jobs <- i:
			case <-opctx.Done():
				return
			}
		}
	}()
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	if err := opctx.Err(); err != nil {
		return nil, err
	}

	// Compact non-nil responses (empty shards were skipped in Phase 2).
	active := results[:0]
	for _, r := range results {
		if r != nil {
			active = append(active, r)
		}
	}
	results = active

	// --- Phase 3: Deterministic Coordinator Merge ---
	columns, err := validateRowResults(results)
	if err != nil {
		return nil, err
	}

	if pl.hasLimit && pl.limit == 0 {
		if pl.fts.stripScoreCol {
			columns = stripGatewayColumnAt(columns, int(pl.fts.mergeScoreCol))
		}
		e.metrics.observeResult(totalRows, totalBytes)
		return &Result{Kind: shardservice.ResponseRows, Columns: columns}, nil
	}

	var rows colwire.Rows
	if pl.fts.orderByScoreOnly && !pl.fts.scoreAsc {
		rows, err = scratch.mergeTopK(results, int(pl.fts.mergeScoreCol), pl.offset, pl.limit, pl.hasLimit)
	} else {
		total := 0
		for _, resp := range results {
			total += resp.Rows.Len()
		}
		rows, err = finalizeGroupedRowsWindow(
			concatRows(results, 0, total), pl.order, pl.offset, pl.limit, pl.hasLimit, p.MaxAggregateBytes,
		)
	}
	if err != nil {
		return nil, err
	}
	if pl.fts.stripScoreCol {
		columns = stripGatewayColumnAt(columns, int(pl.fts.mergeScoreCol))
		if score := int(pl.fts.mergeScoreCol); score >= 0 && score < rows.Columns() {
			rows = rows.DropColumn(score)
		}
	}
	e.metrics.observeResult(totalRows, totalBytes)
	return &Result{Kind: shardservice.ResponseRows, Columns: columns, Rows: rows}, nil
}

func (e *Executor) fanoutFTSStats(
	opctx context.Context,
	cancel context.CancelFunc,
	pl *plan,
	p Profile,
	workers int,
	scratch *ftsMergeScratch,
) error {
	var (
		mu       sync.Mutex
		firstErr error
	)
	fail := func(err error) {
		mu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		mu.Unlock()
		cancel()
	}

	jobs := make(chan int)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for i := range jobs {
				select {
				case <-opctx.Done():
					return
				default:
				}

				base := pl.calls[i].req
				req := shardRequestPool.Get()
				*req = shardservice.ShardRequest{
					Authority:            base.Authority,
					Distribution:         base.Distribution,
					Shard:                base.Shard,
					AllocationGeneration: base.AllocationGeneration,
					RoutingVersion:       base.RoutingVersion,
					OwnershipEpoch:       base.OwnershipEpoch,
					ReadPolicy:           base.ReadPolicy,
					ReadCut:              base.ReadCut,
					ExecutionMode:        shardservice.ExecutionReadOnly,
					Deadline:             p.PerShardDeadline,
					MaxRows:              p.PerShardRows,
					MaxResultBytes:       p.PerShardBytes,
					BucketBits:           base.BucketBits,
					AccessScopes:         base.AccessScopes,
					ReadFenceID:          base.ReadFenceID,
					FTSStats: shardservice.FTSStatsRequest{
						Table:   pl.fts.table,
						Path:    pl.fts.matchPath,
						Query:   pl.fts.query,
						ShardID: uint32(i),
					},
				}

				sctx, sc := tightenTimeout(opctx, p.PerShardDeadline)
				resp, err := e.client.Do(sctx, pl.calls[i].address, req)
				sc()
				shardRequestPool.Put(req)

				if err != nil {
					fail(err)
					return
				}
				if resp == nil || resp.Kind != shardservice.ResponseRecords ||
					len(resp.Records) != 1 || len(resp.Records[0]) != 1 || resp.Records[0][0].Null {
					fail(ErrUnmergeableResult)
					return
				}
				if decErr := scratch.shardStats[i].Decode(resp.Records[0][0].Bytes); decErr != nil {
					fail(decErr)
					return
				}
			}
		})
	}
	go func() {
		defer close(jobs)
		for i := range pl.calls {
			select {
			case jobs <- i:
			case <-opctx.Done():
				return
			}
		}
	}()
	wg.Wait()

	if firstErr != nil {
		return firstErr
	}
	return opctx.Err()
}

// mergeTopK k-way merges already-sorted per-shard global-BM25 runs using
// tin.DistributedTopKMerger with deterministic tie-breaking
// (Score DESC, ShardID ASC, RowIndex ASC) and zero heap allocations in the
// merger hot path when scratch is warm.
func (scratch *ftsMergeScratch) mergeTopK(
	results []*shardservice.ShardResponse,
	scoreCol int,
	offset int,
	limit int,
	hasLimit bool,
) (colwire.Rows, error) {
	total := 0
	for _, resp := range results {
		total += resp.Rows.Len()
	}
	if total == 0 {
		return colwire.Rows{}, nil
	}

	if cap(scratch.scoredBuf) < total {
		scratch.scoredBuf = make([]tin.Scored, 0, total)
	} else {
		scratch.scoredBuf = scratch.scoredBuf[:0]
	}
	if cap(scratch.shardResults) < len(results) {
		scratch.shardResults = make([]tin.ShardResult, len(results))
	} else {
		scratch.shardResults = scratch.shardResults[:len(results)]
	}

	for s, resp := range results {
		start := len(scratch.scoredBuf)
		var scores []query.Cell
		if scoreCol >= 0 && scoreCol < resp.Rows.Columns() {
			scores = resp.Rows.Column(scoreCol)
		}
		for r := range resp.Rows.Len() {
			var sc float64
			if scores != nil && !scores[r].IsNull() {
				v, ok := scores[r].Float64()
				if !ok {
					return colwire.Rows{}, fmt.Errorf("%w: invalid FTS score cell", ErrUnmergeableResult)
				}
				sc = v
			}
			scratch.scoredBuf = append(scratch.scoredBuf, tin.Scored{
				Doc:   tin.DocID(r),
				Score: sc,
			})
		}
		scratch.shardResults[s] = tin.ShardResult{
			ShardID: uint32(s),
			Hits:    scratch.scoredBuf[start:len(scratch.scoredBuf)],
		}
	}

	need := total
	if hasLimit {
		if offset >= total {
			return colwire.Rows{}, nil
		}
		if limit < total-offset {
			need = offset + limit
		}
	}

	hits := scratch.merger.Merge(scratch.shardResults, need, scratch.hits[:0])
	scratch.hits = hits
	if offset >= len(hits) {
		return colwire.Rows{}, nil
	}
	hits = hits[offset:]
	if hasLimit && len(hits) > limit {
		hits = hits[:limit]
	}

	out := colwire.NewRows(results[0].Rows.Columns(), len(hits))
	for _, h := range hits {
		out.AppendRange(&results[h.ShardID].Rows, int(h.Doc), int(h.Doc)+1)
	}
	return out, nil
}

func stripGatewayColumnAt(cols []shardservice.Column, idx int) []shardservice.Column {
	if idx < 0 || idx >= len(cols) {
		return cols
	}
	out := make([]shardservice.Column, 0, len(cols)-1)
	out = append(out, cols[:idx]...)
	out = append(out, cols[idx+1:]...)
	return out
}
