# Distributed optimizer and statistics

[Documentation](README.md) / [Design](design/README.md) · [Stability](status.md)

A query that joins two tables can cost more to move than to compute.
Start with `EXPLAIN`. Look for how many shards contribute rows, which
columns travel over the network and where the final sort or aggregation runs.

## How the planner compares plans

The planner groups equivalent expressions in a memo. A group records
columns, keys, dependencies and statistics. The parent operator asks for
an order and a distribution. When a child cannot deliver them directly,
the planner includes the cost of a sort or an exchange.

For example, consider a table distributed by `tenant_id`.

```sql
SELECT tenant_id, COUNT(*) FROM events GROUP BY tenant_id;
```

Every row for one tenant lands on one shard. The shard can finish its
own count. Grouping by `event_type` instead can put the same group on
several shards. The planner can compute partial counts, move them and sum
them at the receiver. This is why a change to the grouping columns can
introduce a network exchange.

## Join order and data movement

DPhyp searches connected subsets of the join graph. It considers bushy
plans within the relation and pair budgets. Greedy Operator Ordering takes
over when the search exceeds those budgets. Outer and semi joins constrain
legal reorderings.

| Strategy | When it helps | Cost to inspect |
| --- | --- | --- |
| Colocated join | Both inputs already agree on placement | Local hash table size |
| Broadcast | One input is small | Bytes replicated to each worker |
| Repartition | Matching keys live on different shards | Bytes shuffled on each side |
| Index lookup | Few outer rows probe an indexed table | Number of probes |

## Diagnosing an unexpected choice

1. Check estimated row counts. Frequent values and correlated predicates
   can make independent column estimates misleading. Group statistics
   capture common tuples and joint distinct counts.
2. Check row width and memory. Pruning unused columns reduces transfer
   size. A sort or hash table that exceeds its memory budget can spill.
3. Check how early the query can discard rows. For an ordered page, a
   shard may need to return `LIMIT + OFFSET` rows before the final merge.
4. Check whether a cached plan applies. The gateway checks generation,
   target shards, budget and predicate information before reuse.

The executor still checks the predicates and [execution limits](reference/limits.md)
when estimates are wrong.

## Statistics collection and publication

- `store.Snapshot.Analyze` and `durable.Snapshot.Analyze` collect per-partition
  bottom-k row samples and KMV distinct sketches (`planner.AnalyzePartition`,
  `planner.AnalyzeDocuments`).
- `planner.MergePartitionStatistics` unions KMV sketches and merges priority
  samples across shards without double-counting NDVs; `TableStatistics.Groups`
  records joint NDV and tuple MCVs for correlated columns.
- `PartitionAnalysis.MarshalBinary` / `UnmarshalPartitionAnalysis` encode
  versioned, checksummed, size-bounded statistics fenced by shard, generation,
  and schema (`MatchesDefinition`).

## Verification

```sh
go test -race ./planner/...
go test -race ./gateway -run 'TestExecutorPlanCache|TestReviewSharedPlan|TestDistributed|TestDistributionKey|TestStatisticsBinding|TestE2ELocalGroups|TestHashReducer|TestGlobalIndexSelection|TestCoordinator|TestSnapshotStatistics'
go test -bench=. -benchmem ./planner/...
```

## Source map

- Cascades Memo, Properties & Search: [planner/types.go](../planner/types.go), [planner/memo.go](../planner/memo.go), [planner/rules.go](../planner/rules.go), [planner/optimizer.go](../planner/optimizer.go), [planner/colset.go](../planner/colset.go), [planner/fd.go](../planner/fd.go)
- Logical IR & Transformations: [planner/ir.go](../planner/ir.go), [planner/transforms.go](../planner/transforms.go)
- DPhyp, GOO & Join Ordering: [planner/dphyp.go](../planner/dphyp.go), [planner/join_order.go](../planner/join_order.go)
- Cost Model & Statistics: [planner/cost_model.go](../planner/cost_model.go), [planner/statistics.go](../planner/statistics.go), [planner/statistics_groups.go](../planner/statistics_groups.go)
- Gateway Optimizer, Coordinator Plan & Plan Cache: [gateway/optimizer.go](../gateway/optimizer.go), [gateway/coordinator_plan.go](../gateway/coordinator_plan.go), [gateway/plan_cache.go](../gateway/plan_cache.go)
- Distributed merge & SIMD Bloom: [internal/distributedagg/](../internal/distributedagg/), [query/join_bloom.go](../query/join_bloom.go)
