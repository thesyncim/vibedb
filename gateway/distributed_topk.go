package gateway

import (
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/colwire"
	queryengine "github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibemem/memlife"
)

// DistributedTopKPlan holds the compile-once per-shard rewrite for an eligible
// multi-shard SELECT ... ORDER BY ... LIMIT K [OFFSET M]. Each shard runs with
// LIMIT K+M and no shard-local OFFSET so the coordinator merges at most
// shards*(K+M) pre-ordered rows instead of full shard scans.
type DistributedTopKPlan struct {
	limitOffset *preparedLimitOffsetPlan
	shardSQL    string
	order       []OrderKey
	hasOffset   bool
}

// PlanDistributedTopK checks whether stmt is eligible for multi-shard top-K
// pushdown (non-aggregate, non-grouped, non-distinct, non-window, with ORDER BY
// and LIMIT) and returns the prepared per-shard rewrite plan.
func PlanDistributedTopK(stmt *sqlast.SelectStmt, owner string) (*DistributedTopKPlan, bool) {
	if stmt == nil || stmt.Limit == nil || stmt.FetchWithTies() || len(stmt.OrderBy) == 0 ||
		stmt.Set != nil || stmt.With != nil || len(stmt.From) == 0 ||
		len(stmt.GroupBy) != 0 || len(stmt.GroupByScalarExprs()) != 0 ||
		stmt.Distinct || len(stmt.DistinctOnExprs()) != 0 ||
		stmt.Having != nil || len(stmt.Windows) != 0 || selectHasAggregate(stmt) {
		return nil, false
	}
	order, reason := planOrder(stmt, owner)
	if reason != "" || len(order) == 0 {
		return nil, false
	}
	if stmt.Offset != nil {
		lo, ok := planDistributedLimitOffset(stmt, owner)
		if !ok {
			return nil, false
		}
		return &DistributedTopKPlan{
			limitOffset: lo,
			shardSQL:    lo.shardSQL,
			order:       order,
			hasOffset:   true,
		}, true
	}
	var stack [512]byte
	out, err := sqlast.AppendSelect(stack[:0], stmt)
	if err != nil {
		return nil, false
	}
	return &DistributedTopKPlan{
		shardSQL:  string(out),
		order:     order,
		hasOffset: false,
	}, true
}

// OrderKeys returns the validated coordinator merge order keys.
func (p *DistributedTopKPlan) OrderKeys() []OrderKey {
	if p == nil {
		return nil
	}
	return p.order
}

// ResolveShardSQL produces the per-shard SQL and parameter slices for a
// multi-shard ORDER BY ... LIMIT K [OFFSET M] execution with LIMIT K+M and no
// shard-local OFFSET. Returns ok=false on overflow or per-shard row cap breach.
func (p *DistributedTopKPlan) ResolveShardSQL(
	q *Query,
	limit, offset int,
	perShardRows uint64,
) (string, []shardservice.Param, []sqldriver.ParamType, bool) {
	if p == nil || q == nil || limit < 0 || offset < 0 {
		return "", nil, nil, false
	}
	if p.hasOffset {
		return p.limitOffset.resolveShardRequest(q, limit, offset, perShardRows)
	}
	if limit > 0 {
		if int64(limit) > math.MaxInt64-int64(offset) {
			return "", nil, nil, false
		}
		need := int64(limit) + int64(offset)
		if perShardRows > 0 && uint64(need) > perShardRows {
			return "", nil, nil, false
		}
	}
	return p.shardSQL, q.Params, normalizeShardParamTypes(q.ParamTypes), true
}

// topKRun tracks the current position inside one pre-ordered shard result.
// Pure value struct (zero pointers / GC noscan).
type topKRun struct {
	row int32
	end int32
}

// topKPick records one selected (shard, row) output coordinate.
// Pure value struct (zero pointers / GC noscan).
type topKPick struct {
	shard int32
	row   int32
}

// DistributedTopKScratch holds reusable, pointer-free loser-tree state and
// caller-owned output column buffers so MergeDistributedTopKInto executes at
// 0 B/op, 0 allocs/op warm across repeated multi-shard top-K merges.
type DistributedTopKScratch struct {
	losers    []int32
	runs      []topKRun
	picks     []topKPick
	headVals  []int64
	shardCols [][][]queryengine.Cell
	outCols   [][]queryengine.Cell
	order     []OrderKey
	// Fast-path flag when len(order) == 1 (resolved once per merge).
	singleKey  bool
	singleCol  int
	singleDesc bool
}

const (
	maxPooledMergeShards  = 1024
	maxPooledMergeColumns = 256
	maxPooledMergeRows    = 64 << 10
)

var distributedTopKPool = memlife.NewPool(nil, (*DistributedTopKScratch).resetForPool)

func (sc *DistributedTopKScratch) resetForPool() bool {
	// The returned rows own all materialized cells. Keep only the outer
	// column slots so a later merge cannot overwrite a live result.
	sc.outCols = memlife.ResetSlice(sc.outCols[:cap(sc.outCols)], maxPooledMergeColumns)
	sc.Release()
	return true
}

// Release drops borrowed references to shard cell slices while keeping backing
// capacities for zero-alloc reuse.
func (sc *DistributedTopKScratch) Release() {
	if sc == nil {
		return
	}
	sc.shardCols = resetMergeColumns(sc.shardCols)
	sc.losers = memlife.ReuseCap(sc.losers, 2*maxPooledMergeShards)
	sc.runs = memlife.ReuseCap(sc.runs, maxPooledMergeShards)
	sc.headVals = memlife.ReuseCap(sc.headVals, maxPooledMergeShards)
	sc.picks = memlife.ReuseCap(sc.picks, maxPooledMergeRows)
	sc.order = nil
}

// topKLess reports whether shard a's current head strictly precedes shard b's
// current head under order, breaking ties deterministically by ascending shard
// index so output matches full-gather stable sort and query.ExchangeMerger.
func (sc *DistributedTopKScratch) topKLess(a, b int32) bool {
	if a < 0 {
		return false
	}
	if b < 0 {
		return true
	}
	ra := sc.runs[a].row
	rb := sc.runs[b].row
	if sc.singleKey {
		ca := &sc.shardCols[a][sc.singleCol][ra]
		cb := &sc.shardCols[b][sc.singleCol][rb]
		if va, okA := ca.Int64(); okA {
			if vb, okB := cb.Int64(); okB {
				if va != vb {
					if sc.singleDesc {
						return va > vb
					}
					return va < vb
				}
				return a < b
			}
		}
		if cmp := compareOrderedCells(ca, cb, sc.order[0]); cmp != 0 {
			return cmp < 0
		}
		return a < b
	}
	colsA := sc.shardCols[a]
	colsB := sc.shardCols[b]
	for i := range sc.order {
		k := sc.order[i]
		if cmp := compareOrderedCells(&colsA[k.Column][ra], &colsB[k.Column][rb], k); cmp != 0 {
			return cmp < 0
		}
	}
	return a < b
}

// MergeDistributedTopKInto merges pre-ordered shard responses using a
// pointer-free (noscan) Knuth k-way loser tree (1 comparison per level),
// skipping [0, offset) directly in the tree and materializing only rows
// [offset, offset+limit) into dst using sc's reusable column buffers.
//
// Warm calls reusing dst and sc perform 0 B/op, 0 allocs/op.
// Ties break deterministically by (shardIdx, rowIdx).
func MergeDistributedTopKInto(
	dst *colwire.Rows,
	results []*shardservice.ShardResponse,
	order []OrderKey,
	offset, limit int,
	hasLimit bool,
	sc *DistributedTopKScratch,
) ([]shardservice.Column, error) {
	if dst == nil {
		return nil, ErrUnmergeableResult
	}
	if len(results) == 0 {
		*dst = colwire.Rows{}
		return nil, nil
	}
	columns, err := validateRowResults(results)
	if err != nil {
		return nil, err
	}
	if offset < 0 || limit < 0 {
		return nil, ErrMergeAggregate
	}
	ncols := len(columns)
	for _, key := range order {
		if key.Column < 0 || key.Column >= ncols {
			return nil, ErrMergeColumn
		}
	}

	total := 0
	for _, resp := range results {
		n := resp.Rows.Len()
		if n > int(^uint(0)>>1)-total {
			return nil, ErrMergeSchema
		}
		total += n
	}
	from, to := rowWindow(total, offset, limit, hasLimit)
	if from == to {
		*dst = colwire.Rows{}
		return columns, nil
	}
	if len(order) == 0 {
		*dst = concatRows(results, from, to)
		return columns, nil
	}

	if sc == nil {
		sc = distributedTopKPool.Get()
		defer distributedTopKPool.Put(sc)
	}

	k := len(results)
	sc.runs = slices.Grow(sc.runs[:0], k)[:k]
	sc.shardCols = slices.Grow(sc.shardCols[:0], k)[:k]
	nonEmpty := 0
	onlyRun := -1
	for i, resp := range results {
		n := resp.Rows.Len()
		sc.runs[i] = topKRun{row: 0, end: int32(n)}
		if n == 0 {
			sc.shardCols[i] = sc.shardCols[i][:0]
			continue
		}
		sc.shardCols[i] = rowCols(&resp.Rows, ncols, sc.shardCols[i])
		nonEmpty++
		onlyRun = i
	}

	want := to - from
	if dst.Len() != want || dst.Columns() != ncols {
		*dst = colwire.Rows{}
	}
	// Single non-empty shard fast path: direct window slice copy (no tree).
	if nonEmpty == 1 {
		srcCols := sc.shardCols[onlyRun]
		for c := range ncols {
			dst.SetColumn(c, srcCols[c][from:to:to])
		}
		return columns, nil
	}

	sc.order = order
	sc.singleKey = len(order) == 1
	if sc.singleKey {
		sc.singleCol = order[0].Column
		sc.singleDesc = order[0].Desc
	}
	sc.picks = slices.Grow(sc.picks[:0], want)[:0]

	size := 1
	for size < k {
		size <<= 1
	}
	sc.losers = slices.Grow(sc.losers[:0], size)[:size]
	var winStack [64]int32
	var winners []int32
	if size*2 <= len(winStack) {
		winners = winStack[:size*2]
	} else {
		winners = make([]int32, size*2)
	}
	// Fast path: when len(order) == 1 and every non-empty run's sort column
	// has int64 heads, maintain a flat noscan headVals array so the loser-tree
	// replay compares raw int64 registers without triple slice indirection.
	allInt64 := sc.singleKey
	if allInt64 {
		sc.headVals = slices.Grow(sc.headVals[:0], k)[:k]
		for i := range k {
			if sc.runs[i].row < sc.runs[i].end {
				v, ok := sc.shardCols[i][sc.singleCol][0].Int64()
				if !ok {
					allInt64 = false
					break
				}
				sc.headVals[i] = v
			}
		}
	}

	if allInt64 {
		headLess := func(a, b int32) bool {
			if a < 0 {
				return false
			}
			if b < 0 {
				return true
			}
			va, vb := sc.headVals[a], sc.headVals[b]
			if va != vb {
				if sc.singleDesc {
					return va > vb
				}
				return va < vb
			}
			return a < b
		}
		for i := range size {
			if i < k && sc.runs[i].row < sc.runs[i].end {
				winners[size+i] = int32(i)
			} else {
				winners[size+i] = -1
			}
		}
		for node := size - 1; node >= 1; node-- {
			left := winners[node<<1]
			right := winners[(node<<1)|1]
			if headLess(left, right) {
				winners[node] = left
				sc.losers[node] = right
			} else {
				winners[node] = right
				sc.losers[node] = left
			}
		}
		sc.losers[0] = winners[1]

		singleCol := sc.singleCol
		for outIdx := range to {
			w := sc.losers[0]
			if w < 0 {
				break
			}
			row := sc.runs[w].row
			if outIdx >= from {
				sc.picks = append(sc.picks, topKPick{shard: w, row: row})
			}
			row++
			sc.runs[w].row = row
			var cur int32
			if row < sc.runs[w].end {
				v, ok := sc.shardCols[w][singleCol][row].Int64()
				if !ok {
					// Rare mixed-type cell mid-run: replay cleanly with generic comparator.
					sc.picks = sc.picks[:0]
					for i := range k {
						sc.runs[i].row = 0
					}
					goto genericTree
				}
				sc.headVals[w] = v
				cur = w
			} else {
				cur = -1
			}
			for node := (size + int(w)) >> 1; node > 0; node >>= 1 {
				if headLess(sc.losers[node], cur) {
					sc.losers[node], cur = cur, sc.losers[node]
				}
			}
			sc.losers[0] = cur
		}
		goto materialize
	}

genericTree:
	// Build power-of-2 Knuth k-way loser tree (TAOCP Vol. 3 §5.4.1):
	// losers[0] holds the overall winner; losers[1..size-1] hold the losing
	// run at each internal node. Bottom-up construction handles arbitrary k
	// (including non-power-of-2 and empty runs) with zero special cases.
	for i := range size {
		if i < k && sc.runs[i].row < sc.runs[i].end {
			winners[size+i] = int32(i)
		} else {
			winners[size+i] = -1
		}
	}
	for node := size - 1; node >= 1; node-- {
		left := winners[node<<1]
		right := winners[(node<<1)|1]
		if sc.topKLess(left, right) {
			winners[node] = left
			sc.losers[node] = right
		} else {
			winners[node] = right
			sc.losers[node] = left
		}
	}
	sc.losers[0] = winners[1]

	// Stream through [0, to), skipping [0, from) without materializing cells.
	// Replay strictly along the winner's leaf-to-root path (1 cmp per level).
	for outIdx := range to {
		w := sc.losers[0]
		if w < 0 {
			break
		}
		row := sc.runs[w].row
		if outIdx >= from {
			sc.picks = append(sc.picks, topKPick{shard: w, row: row})
		}
		row++
		sc.runs[w].row = row
		var cur int32
		if row < sc.runs[w].end {
			cur = w
		} else {
			cur = -1
		}
		for node := (size + int(w)) >> 1; node > 0; node >>= 1 {
			if sc.topKLess(sc.losers[node], cur) {
				sc.losers[node], cur = cur, sc.losers[node]
			}
		}
		sc.losers[0] = cur
	}

materialize:
	// Materialize selected rows column-by-column into reusable caller-owned slices.
	picked := len(sc.picks)
	sc.outCols = slices.Grow(sc.outCols[:0], ncols)[:ncols]
	for c := range ncols {
		col := slices.Grow(sc.outCols[c][:0], picked)[:picked]
		for i, pk := range sc.picks {
			col[i] = sc.shardCols[pk.shard][c][pk.row]
		}
		sc.outCols[c] = col
		dst.SetColumn(c, col[:len(col):len(col)])
	}
	return columns, nil
}
