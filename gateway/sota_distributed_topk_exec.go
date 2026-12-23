package gateway

import (
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// mergeDistributedTopKOwned routes multi-shard ORDER BY ... LIMIT K [OFFSET M]
// merges through #1493's pointer-free (noscan) Knuth k-way loser-tree merger
// while transferring ownership of the materialized column slices to the caller.
// All loser-tree, run, pick, headVals, and shardCols scratch arrays remain
// pooled across calls with zero cross-request aliasing.
func mergeDistributedTopKOwned(
	results []*shardservice.ShardResponse,
	order []OrderKey,
	offset, limit int,
	hasLimit bool,
) ([]shardservice.Column, colwire.Rows, error) {
	sc := acquireDistributedTopKScratch()
	var out colwire.Rows
	cols, err := MergeDistributedTopKInto(&out, results, order, offset, limit, hasLimit, sc)
	// Detach materialized output slices from pooled scratch so Result.Rows owns
	// them safely under concurrent execution while all tree state stays pooled.
	clear(sc.outCols)
	sc.outCols = sc.outCols[:0]
	releaseDistributedTopKScratch(sc)
	return cols, out, err
}

// applyDistributedTopKPushdown wires #1493's PlanDistributedTopK and
// ResolveShardSQL into multi-shard scatter-gather plans when a SELECT with
// ORDER BY ... LIMIT K [OFFSET M] did not already carry a prepared limitOffset
// rewrite. Single-shard, aggregate, grouped, DISTINCT, FTS, and coordinator
// plans are untouched.
func applyDistributedTopKPushdown(
	stmt *sqlast.SelectStmt,
	q *Query,
	pl *plan,
	p Profile,
) {
	if stmt == nil || q == nil || pl == nil || len(pl.calls) <= 1 {
		return
	}
	if len(pl.order) == 0 || !pl.hasLimit || pl.offset <= 0 ||
		len(pl.aggregates) != 0 || len(pl.groupKeys) != 0 ||
		pl.fts != nil || pl.apart || pl.repartition {
		return
	}
	topKPlan, ok := PlanDistributedTopK(stmt, "")
	if !ok {
		return
	}
	shardSQL, params, paramTypes, rOK := topKPlan.ResolveShardSQL(
		q, pl.limit, pl.offset, p.withDefaults().PerShardRows,
	)
	if !rOK {
		return
	}
	for i := range pl.calls {
		if pl.calls[i].req == nil {
			continue
		}
		if pl.calls[i].req.SQL == q.SQL {
			pl.calls[i].req.SQL = shardSQL
			pl.calls[i].req.Params = params
			pl.calls[i].req.ParamTypes = paramTypes
		}
	}
}
