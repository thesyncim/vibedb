# Distributed query planning and cost model

[Documentation](README.md) / [Design](design/README.md)

A distributed query can return a single row and still scan every
shard; network cost depends primarily on how grouping, join, and
ordering keys align with the table's distribution key. This page
describes how the Cascades-style planner compares equivalent plans,
chooses join strategies, and publishes partition statistics.

## How the planner compares plans

When all `events` rows for a given `tenant_id` reside on the same
shard, these two aggregations have different data-movement
requirements:

```sql
SELECT tenant_id, COUNT(*) FROM events GROUP BY tenant_id;
SELECT event_type, COUNT(*) FROM events GROUP BY event_type;
```

The first query can compute complete per-group counts directly on each
shard. The second requires a final merge: for example, if two shards
count 12 and 7 rows for the same `event_type`, forwarding two partial
counts and summing them to 19 at the receiver avoids transferring all
19 base rows.

The planner tracks equivalent expressions in a memo organized into
groups, recording columns, keys, functional dependencies, and
statistics for each group. When a downstream operator requires a
specific sort order or distribution (such as ordering by timestamp or
partitioning by `event_type`), any alternative lacking that physical
property incurs the cost of sorting or shuffling rows.

## Join order and data movement

For joins between `events` and `tenants`, the planner compares
colocated, broadcast, repartition, and index-lookup strategies based
on placement and estimated cardinality:

| Strategy | Good candidate | Cost to inspect |
| --- | --- | --- |
| Colocated join | Matching keys already share a worker | Local hash table size |
| Broadcast | One input is small enough to copy | Input bytes times receiving workers |
| Repartition | Matching keys live on different shards | Bytes shuffled on each side |
| Index lookup | A selective filter leaves few rows to probe | Number of probes and matches per probe |

Join enumeration uses DPhyp to explore connected subgraphs of the join
graph, including bushy plans that join two intermediate results, while
respecting reordering restrictions for outer and semi joins. When the
relation or pair budget is exhausted, Greedy Operator Ordering (GOO)
selects a plan without exhaustive enumeration.

## Diagnosing an unexpected choice

1. Inspect `EXPLAIN` to verify the target shards and projected columns
   sent over the network. Dropping unused columns shrinks both wire
   traffic and intermediate hash tables.
2. Compare estimated cardinalities with observed row counts. Skewed
   distributions violate independence assumptions (for instance, when
   most rows belong to a single tenant); joint column statistics
   capture correlated values.
3. Check sort placement and memory usage, as sorts and hash tables may
   spill. A query with `LIMIT 10 OFFSET 1000` can force each shard to
   emit up to 1,010 candidates before the final merge.
4. Check the [gateway plan cache](../gateway/plan_cache.go), whose
   reuse depends on generation, shard targets, memory budget, and
   predicate parameters.

Cost estimates only guide plan selection; the executor still checks
every predicate and enforces [resource limits](reference/limits.md).

## Statistics collection and publication

`store.Snapshot.Analyze` and `durable.Snapshot.Analyze` summarize a
partition, while the planner's `AnalyzePartition` and `AnalyzeDocuments`
build a priority sample of rows together with a KMV sketch of the
smallest distinct-value hashes. Because summing distinct counts across
overlapping partitions would double-count shared values,
`planner.MergePartitionStatistics` unions the KMV sketches and merges
the priority samples. `TableStatistics.Groups` provides joint distinct
estimates and frequent tuples for correlated column sets.

`PartitionAnalysis.MarshalBinary` and `UnmarshalPartitionAnalysis`
serialize and decode a versioned, checksummed, size-bounded record.
Call `MatchesDefinition` to verify shard identity, generation, and
schema before consuming a published record.

## Verification

```sh
go test -race ./planner/...
go test -race ./gateway -run 'TestExecutorPlanCache|TestReviewSharedPlan|TestDistributed|TestDistributionKey|TestStatisticsBinding|TestE2ELocalGroups|TestHashReducer|TestGlobalIndexSelection|TestCoordinator|TestSnapshotStatistics'
go test -bench=. -benchmem ./planner/...
```

## Source map

- Cascades Memo, Properties & Search: [planner/types.go](../planner/types.go), [planner/memo.go](../planner/memo.go), [planner/rules.go](../planner/rules.go), [planner/optimizer.go](../planner/optimizer.go), [planner/colset.go](../planner/colset.go), [planner/fd.go](../planner/fd.go)
- Logical IR & Cascades Rules: [planner/ir.go](../planner/ir.go), [planner/rules.go](../planner/rules.go)
- DPhyp, GOO & Join Ordering: [planner/dphyp.go](../planner/dphyp.go), [planner/join_order.go](../planner/join_order.go)
- Cost Model & Statistics: [planner/cost_model.go](../planner/cost_model.go), [planner/statistics.go](../planner/statistics.go), [planner/statistics_groups.go](../planner/statistics_groups.go)
- Gateway Optimizer, Coordinator Plan & Plan Cache: [gateway/optimizer.go](../gateway/optimizer.go), [gateway/coordinator_plan.go](../gateway/coordinator_plan.go), [gateway/plan_cache.go](../gateway/plan_cache.go)
- Distributed merge & SIMD Bloom: [internal/distributedagg/](../internal/distributedagg/), [query/join_bloom.go](../query/join_bloom.go)
