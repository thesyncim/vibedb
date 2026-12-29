# Distributed query planning and cost model

[Documentation](README.md) / [Design](design/README.md)

The cost of a distributed query depends primarily on how its grouping,
join, and ordering keys align with each table's distribution key. A
query that returns a single row can still scan every shard, and a
query over billions of rows can run on one. The gateway plans each
statement against a pinned catalog generation: it routes the statement
to shards, chooses an access path and an aggregation strategy by cost,
and falls back to materializing the source tables when no shard can
evaluate the statement on its own.

[Plan selection](#how-the-planner-compares-plans) · [Joins](#join-order-and-data-movement) · [Diagnosis](#diagnosing-an-unexpected-choice) · [Statistics](#statistics-collection-and-publication) · [Read paths](design/query-execution.md#two-cluster-read-paths)

## Planning stages

1. **Route.** Equality and `IN` predicates on the distribution key
   select the target shards. A range predicate on the key does not
   narrow the route, and contradictory equalities, including those
   carried across an inner join, select no shard.
2. **Prove locality.** The gateway checks whether each group and each
   join match is confined to one shard. If so, shards evaluate the
   statement and the gateway only concatenates or merges their output.
3. **Choose a physical plan.** For a single-table statement, the
   [gateway optimizer](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/optimizer.go) compares a routed scan
   with a global index lookup, and local reducers with a central one.
4. **Fall back to the coordinator.** A join, nested query, or set
   operation that no shard can evaluate alone runs in the shared SQL
   engine at the gateway over rows fetched from each source table.

Cost estimates only guide these choices. The executor still checks
every predicate and enforces [resource limits](reference/limits.md),
so a poor estimate affects speed rather than results.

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
property incurs the cost of an enforcer. The gateway model prices four
of them:

| Enforcer | Purpose |
| --- | --- |
| Gather | Bring shard output to the gateway in any order |
| Merge gather | Bring ordered shard output to the gateway while preserving the order |
| Repartition | Hash partial groups across the target shards so that each reducer owns complete groups |
| Sort or top-K | Order the output, keeping only `limit + offset` rows when a limit applies |

### Aggregation across shards

Shards return partial state for `COUNT`, `SUM`, `MIN`, and `MAX`, and
`AVG` is planned as `SUM` plus `COUNT`. Other aggregates have no
distributed combiner and are computed by the coordinator. The optimizer
considers two placements for the final merge of a grouped aggregate:

| Placement | Admitted when |
| --- | --- |
| Central, at the gateway | Estimated group state fits `MaxAggregateBytes` |
| Repartitioned across shards | More than one target, per-reducer state fits `MaxWorkerAggregateBytes`, and the exchange stays within 1,024 partitions and 1,024 columns |

Both limits default to 256 MiB in a
[profile](reference/limits.md#routing-and-gateway-profiles). A global
index lookup, or a route whose targets are only partly backed by Raft
groups, rules out the repartitioned form.

### Search limits

The [memo](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/memo.go) bounds every dimension of the search:

| Resource | Default |
| --- | ---: |
| Groups | 4,096 |
| Expressions | 32,768 |
| Rule applications | 131,072 |
| Plans, property states, and enforcer steps (each) | 65,536 |
| Search depth | 1,024 |
| Memo payload | 64 MiB |
| Search payload | 256 MiB |

Exceeding a limit returns `ErrSearchBudget`; the optimizer never
returns the best plan found so far in place of a complete search. An
objective that no plan can satisfy, such as a memory cap below every
alternative, returns `ErrNoPlan`.

## Join order and data movement

### Colocated joins

A join runs entirely on the shards when the statement equates every
column of the joined table's distribution key with the corresponding
column of a table already proven local. The
[proof](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/planner_validate.go) accepts inner and left joins
between tables that share a distribution and an affinity group; right,
full, and cross joins need another path unless the whole statement
routes to one shard. Defining related tables with a common distribution
key is therefore the most effective way to keep a join from moving
rows.

### Joins across shards

Other joins execute at the gateway through one of two operators:

| Path | Data movement | Memory |
| --- | --- | --- |
| [Coordinator](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/coordinator_query.go) | Each shard applies the pushed-down single-table filters and returns only the referenced columns; the gateway joins the materialized rows. | Bounded by the profile's row and byte limits |
| [Snapshot stream](reference/sql.md#hash-two-table-equi-joins) | The gateway pages through both inputs and joins them as they arrive, using a Grace hash join for a two-table equi-join. | Spills past half of `work_mem` |

The coordinator orders inner joins after it has fetched the sources, so
it plans with the actual row count of each table and uses `ANALYZE`
statistics only for column distributions. `planner.PlanInnerJoinOrder`
searches left-deep orders exhaustively for up to ten relations and
greedily beyond that.

### Join strategy estimates

`EXPLAIN` on a coordinator query also prints a plan that compares data
movement strategies from catalog statistics:

| Strategy | Good candidate | Cost to inspect |
| --- | --- | --- |
| Colocated join | Matching keys already share a worker | Local hash table size |
| Broadcast | One input is small enough to copy | Input bytes times receiving workers |
| Repartition | Matching keys live on different shards | Bytes shuffled on each side |
| Index lookup | A selective filter leaves few rows to probe | Number of probes and matches per probe |

These lines (`JoinPlan`, `DistJoin`, `TwoStagePartialAgg`,
`AlignedWindow`, and `RepartitionXCB2Window`) are estimates for
comparison. The gateway does not execute broadcast or repartition
joins, two-stage coordinator aggregates, or repartitioned windows; it
runs the coordinator path described above regardless of the strategy
shown.

The estimate uses DPhyp to explore connected subgraphs of the join
graph, including bushy plans that join two intermediate results, while
respecting reordering restrictions for outer and semi joins. Beyond 16
relations or 100,000 connected pairs, Greedy Operator Ordering (GOO)
selects a plan without exhaustive enumeration. A broadcast never copies
a side whose unmatched rows the join must preserve, and is capped at 16
MiB of build input.

The estimates combine these default weights from
[`CostConfig`](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/cost_model.go):

| Component | Default |
| --- | ---: |
| Row scan, hash probe, and index probe | 1.0, 1.0, and 3.5 per row |
| Hash build | 1.8 per row |
| Sequential and random page read | 1 and 4 per 8 KiB page |
| Network transfer | 0.04 per byte |
| Network round trip | 250 |
| Spilled I/O multiplier | 3.5 beyond 64 MiB of work memory |

## Diagnosing an unexpected choice

1. Inspect `EXPLAIN` to verify the target shards and projected columns
   sent over the network. Dropping unused columns shrinks both wire
   traffic and intermediate hash tables. A plan that begins with
   `CoordinatorQuery` fetches its sources to the gateway; look for a
   missing equality on the distribution key.
2. Compare estimated cardinalities with observed row counts. Skewed
   distributions violate independence assumptions (for instance, when
   most rows belong to a single tenant); joint column statistics
   capture correlated values.
3. Check sort placement and memory usage, as sorts and hash tables may
   spill. A query with `LIMIT 10 OFFSET 1000` can force each shard to
   emit up to 1,010 candidates before the final merge.
4. Check the [gateway plan cache](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/plan_cache.go), whose
   reuse depends on catalog generation, statistics epoch, route kind,
   shard targets, memory budget, and predicate parameters. The cache
   holds 1,024 plans in 256 four-way buckets, and a hit requires every
   one of those inputs to match.

## Statistics collection and publication

### Cluster `ANALYZE`

On a cluster, `ANALYZE` runs in the [gateway](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/analyze.go),
which queries at most eight shards at a time and merges their results:

| Step | Behavior |
| --- | --- |
| Row census | A shard with up to 8,192 rows is read completely; a larger one contributes a sample of up to 2,048 rows. |
| Distinct values | Each shard returns a KMV sketch of up to 4,096 hashes, and the gateway unions the sketches so that shared values are counted once. |
| Distribution | The merged result keeps up to 64 most-common values and 32 histogram buckets per column. |
| Column discovery | Without a column list, up to 128 columns are analyzed. |

The gateway publishes the result as a new statistics epoch, which
invalidates its cached physical plans. Persistence depends on the
gateway's catalog:

- With a [replicated catalog](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/catalog_objects_backend.go),
  each table's statistics are one catalog object. Other gateways adopt
  them with the next catalog refresh, and the most recent `ANALYZE` of
  a table replaces earlier results from any gateway. Statistics too
  large for one replicated catalog value return `54000`.
- Without one, the gateway writes a
  [local file](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/statistics_store.go) named after its session
  journal with the suffix `.stats`. The file begins with `VDBSTATS`,
  carries a SHA-256 checksum, and is replaced by writing, syncing, and
  renaming a temporary file and then syncing its directory.

### Local snapshots

`store.Snapshot.Analyze` and `durable.Snapshot.Analyze` summarize one
partition through the planner's `AnalyzeDocuments`, which builds a
priority sample of rows together with a KMV sketch of the smallest
distinct-value hashes. Because summing distinct counts across
overlapping partitions would double-count shared values,
`planner.MergePartitionStatistics` unions the KMV sketches and merges
the priority samples. `TableStatistics.Groups` provides joint distinct
estimates and frequent tuples for correlated sets of up to eight
columns.

`PartitionAnalysis.MarshalBinary` and `UnmarshalPartitionAnalysis`
convert an analysis to and from a versioned, checksummed record of at
most 16 MiB (`VDBSTAT1`). They serve callers of these Go packages;
cluster `ANALYZE` does not exchange this record. Call
`MatchesDefinition` to verify shard identity, generation, and schema
before consuming a decoded record.

## Verification

```sh
# In github.com/thesyncim/vibedb-ext:
go test -race ./planner/...
go test -race ./gateway -run 'TestExecutorPlanCache|TestReviewSharedPlan|TestDistributed|TestDistributionKey|TestStatisticsBinding|TestE2ELocalGroups|TestHashReducer|TestGlobalIndexSelection|TestCoordinator|TestSnapshotStatistics'
# In github.com/thesyncim/vibedb-ext:
go test -bench=. -benchmem ./planner/...
```

## Source map

| Area | Source |
| --- | --- |
| Memo, properties, and search | [types.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/types.go), [memo.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/memo.go), [optimizer.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/optimizer.go), [colset.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/colset.go), [fd.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/fd.go) |
| Logical IR and rules | [ir.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/ir.go), [rules.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/rules.go) |
| Join enumeration | [dphyp.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/dphyp.go), [join_hypergraph.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/join_hypergraph.go), [join_greedy.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/join_greedy.go), [join_order.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/join_order.go) |
| Cost and cardinality | [cost_model.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/cost_model.go), [join_cost.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/join_cost.go), [join_cardinality.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/join_cardinality.go), [statistics.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/statistics.go), [statistics_groups.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/statistics_groups.go) |
| Partition analysis | [analyze.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/analyze.go), [analyze_documents.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/analyze_documents.go), [analyze_wire.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/analyze_wire.go) |
| Gateway plan selection | [optimizer.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/optimizer.go), [optimizer_access.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/optimizer_access.go), [planner_validate.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/planner_validate.go), [plan_cache.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/plan_cache.go) |
| Coordinator execution and estimates | [coordinator_query.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/coordinator_query.go), [coordinator_plan.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/coordinator_plan.go), [optimizer_coordinator.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/optimizer_coordinator.go), [distributed_cbo.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/distributed_cbo.go) |
| Cluster statistics | [analyze.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/analyze.go), [analyze_shard.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/analyze_shard.go), [analyze_merge.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/analyze_merge.go), [catalog_objects_backend.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/catalog_objects_backend.go), [statistics_store.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/statistics_store.go) |
| Distributed merge and join filters | [distributedagg](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedagg), [exchange](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/exchange), [join_bloom.go](../query/join_bloom.go) |
