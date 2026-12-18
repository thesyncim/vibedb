# Why a distributed query moves data

[Documentation](README.md) / [Design](design/README.md)

A count can return one row and still read every shard. To understand
where the network cost comes from, compare the grouping columns with
the key that distributes the table.

## How the planner compares plans

Assume all events for a tenant land on the same shard. Compare two
questions about those events.

```sql
SELECT tenant_id, COUNT(*) FROM events GROUP BY tenant_id;
SELECT event_type, COUNT(*) FROM events GROUP BY event_type;
```

For the first query, each shard can return complete counts. For the
second, imagine that two shards counted 12 and 7 logins. A receiver must
produce one row with 19 logins. Sending two partial counts can save the
cost of moving all 19 events.

The planner keeps equivalent ways to compute each result in a structure
called a memo. It records columns, keys, dependencies and statistics for
each group of alternatives. The next operator might require rows sorted
by time or distributed by event type. If an alternative cannot supply
that order or placement, its cost includes sorting or moving the rows.

## Join order and data movement

Joining events to tenants adds another choice. Should the workers move
events, copy tenant rows or look them up individually?

| Strategy | Good candidate | Cost to inspect |
| --- | --- | --- |
| Colocated join | Matching keys already share a worker | Local hash table size |
| Broadcast | One input is small enough to copy | Input bytes times receiving workers |
| Repartition | Matching keys live on different shards | Bytes shuffled on each side |
| Index lookup | A selective filter leaves few rows to probe | Number of probes and matches per probe |

The join search algorithm, DPhyp, enumerates connected parts of the
join graph. It can consider plans that join two intermediate results.
Outer and semi joins restrict which rearrangements are legal. If the
relation or pair budget runs out, Greedy Operator Ordering chooses a
plan without enumerating all alternatives.

## Diagnosing an unexpected choice

1. Inspect `EXPLAIN`. Check the target shards and columns that must
   travel. If a column is unused, removing it can reduce both network
   traffic and the size of an intermediate hash table.
2. Compare estimated rows with observations. If most logins come from
   one tenant, treating tenant and event type as independent can
   underestimate a join. Joint statistics capture common combinations.
3. Check sorting and memory. A sort or hash table may spill. A request
   for ten rows after skipping 1,000 can require each shard to supply
   up to 1,010 candidates for the final merge.
4. Check the [gateway plan cache](../gateway/plan_cache.go). Reuse
   depends on generation, shard targets, budget and predicate information.

Estimates guide plan choice. The executor still checks the predicates
and enforces [resource limits](reference/limits.md).

## Statistics collection and publication

`store.Snapshot.Analyze` and `durable.Snapshot.Analyze` summarize a
partition. The planner's `AnalyzePartition` and `AnalyzeDocuments`
keep a sample of the rows with the lowest priorities and a sketch of the
smallest distinct value hashes (KMV).

Suppose the same tenant appears in samples from several partitions.
Adding distinct counts would count that tenant repeatedly.
`planner.MergePartitionStatistics` unions the sketches and merges the
priority samples. `TableStatistics.Groups` supplies joint distinct
estimates and frequent tuples for correlated columns.

`PartitionAnalysis.MarshalBinary` and `UnmarshalPartitionAnalysis`
write and read a versioned, checksummed record with a size bound.
Use `MatchesDefinition` to check the shard, generation and schema
before using a published record.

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
