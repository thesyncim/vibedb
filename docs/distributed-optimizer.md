# Distributed optimizer and statistics

[Documentation](README.md) / [Design](design/README.md) · [Stability](status.md)

VibeDB's query planner (`planner/` and its gateway integration in `gateway/`)
implements a Cascades/Columbia-grade distributed cost-based optimizer paired
with Moerkotte & Neumann's **DPhyp** bushy join enumerator, **GOO** large-graph
fallback, correlated multi-column selectivity estimation, skew-aware MCV join
cardinality, and a hardware-grounded distributed cost model. Cost estimates
never weaken correctness: runtime budgets and exact predicates remain
authoritative. See [query execution](design/query-execution.md) for the
execution pipeline.

## Cascades/Columbia Memo, Properties, and Search

- **Arena-backed Memo & Compact BitSets (`planner/memo.go`, `planner/colset.go`, `planner/fd.go`):**
  - Integer-indexed `GroupID` / `ExprID` storage with hash-consing deduplication
    (`Intern` / `Add`) and hard deterministic payload-byte budgets.
  - Inline-optimized `ColSet` (zero heap allocations for <= 64 columns, seamless
    word-slice overflow for wide schemas) and 64-bit `RelMask` for hypergraph
    enumeration.
  - Group-level `LogicalProperties` tracking output columns, non-null
    constraints (`NotNullCols`), correlated outer references (`OuterRefs`),
    unique keys, functional dependencies (`FDSet`), column equivalence classes
    (`EquivClasses`), and per-column statistics (`GroupStats`).
- **Required & Delivered Physical Properties with Enforcers (`planner/types.go`, `planner/optimizer.go`, `planner/cost_model.go`):**
  - Distribution (`Any`, `Singleton`, `Random`, `Hash(cols, partitions)`,
    `Range(cols, partitions)`, `Replicated`) and local/global Ordering
    (`Column`, `Direction`, `NullsFirst`).
  - Functional-dependency and equivalence-class aware satisfaction
    (`SatisfiesWithLogical` / `PropertySatisfier`), eliminating redundant
    sorts and exchanges when FDs or column equalities prove an ordering or
    partitioning is already satisfied.
  - Automatic property enforcement (`OpGather`, `OpMergeGather`,
    `OpRepartition`, `OpBroadcast`, `OpSort`, `OpTopK`) and top-down
    **branch-and-bound cost upper-bound pruning** with memoized
    `(GroupID, RequiredProperties) -> Winner` (never poisoning the cache on
    pruned bounds).
- **Rule Engine & Full Logical Transformation Suite (`planner/rules.go`, `planner/ir.go`, `planner/transforms.go`):**
  - Distinct `ExplorePhase` vs `ImplementPhase` with per-`MExpr` rule-applied
    bitsets (preventing redundant re-firing) and `PromisingRule` priority/promise
    ordering.
  - **Predicate Pushdown & Equivalence-Class Derivation:** `AND` decomposition,
    transitive constant propagation (`a = b AND b = 5 => a = 5`), transitive
    cross-table join predicate derivation (`a = b AND b = c => a = c`),
    contradiction folding (`a = 1 AND a = 2 => Empty`), outer-to-inner join
    simplification (null-rejecting `WHERE` predicates above `LEFT`/`RIGHT`/`FULL`
    joins), pushdown through Joins (inner/left/semi/anti), Projections,
    Aggregates (grouping keys into `WHERE`), and Unions.
  - **Top-Down Column / Projection Pruning:** computes live `ColSet` from root
    and prunes unused columns from Scans, Projects, Aggregates, and UnionAll
    branches, shrinking `RowBytes` proportionally.
  - **Limit & Top-N Pushdown:** fuses `Limit(Sort(x)) -> TopN`, pushes `TopN`
    past `Gather` to shards (`Limit(MergeGather(TopN(shard)))`), and pushes
    `Limit` through `UnionAll`, `Broadcast`, and non-filtering `Project`.
  - **Aggregate Pushdown & Locality/FD Elimination:** eliminates redundant
    `DISTINCT` and grouping-only `GROUP BY` over unique keys/FDs; uses
    locality-aware single-phase aggregation (`OpSinglePhaseAggregate`) when
    input distribution covers grouping keys (`distKeys ⊆ groupKeys`); splits
    non-local decomposable aggregates into two-phase `PartialAggregate` +
    `Exchange` + `FinalAggregate`.
  - **Subquery Decorrelation / Unnesting:** rewrites `EXISTS` / `IN` ->
    `OpLogicalSemiJoin`, `NOT EXISTS` / non-null `NOT IN` -> `OpLogicalAntiJoin`,
    nullable `NOT IN` -> `OpLogicalMarkJoin` (preserving exact 3-valued SQL NULL
    semantics), and correlated `LATERAL` / scalar aggregate `Apply` -> grouped
    `LeftJoin` (Neumann & Kemper general unnesting).
  - **Redundant Operator Elimination:** constant folding, trivial filter/empty
    propagation, identity projection removal, FD/ordering-based redundant sort
    elimination, and primary-key self-join elimination.

## Join Enumeration: DPhyp + Bushy Plans + GOO Fallback

- **Moerkotte & Neumann DPhyp (`planner/dphyp.go`):**
  - Exact connected-subgraph-complement (`csg-cmp`) enumeration over a join
    hypergraph up to `DPhypMaxRelations` (default 16, guarded by
    `MaxCsgCmpPairs`), discovering arbitrary **bushy trees** and multi-table
    hyperedges without enumerating disconnected cross products.
  - **Outer / Semi / Anti-Join Reordering:** `BuildHypergraphFromTree`
    implements Moerkotte & Neumann's **CD-C conflict-rule algorithm** (TES +
    `ConflictRule{From, To}`) over mixed Inner, Left, Right, Full, Semi, and
    Anti joins so every enumerated join order is provably semantics-preserving.
  - **GOO Bushy Fallback (`planJoinTreeGOO`):** seamlessly switches to Fegaras's
    Greedy Operator Ordering above the DPhyp threshold (or dense clique budget),
    producing bushy plans for 30–100+ table queries in sub-millisecond time.
  - **Distributed Join Physical Strategy Selection:** every join step evaluates
    and costs **Colocated Hash Join** (zero shuffle when aligned on shard keys),
    **Broadcast Join** (replicate small side within `MaxBroadcastBytes`),
    **Shuffle / Repartition Hash Join** (repartition non-aligned side(s) on join
    keys), and **Index Nested-Loop / Lookup Join** (selective outer probing an
    indexed inner relation).

## Cost Model & Cardinality Estimation

- **Correlated Multi-Column Selectivity (`planner/cost_model.go`, `planner/statistics_groups.go`):**
  - `EstimateTableSelectivity` consumes the largest non-overlapping published
    `TableStatistics.Groups` (exact tuple MCVs + joint NDV), merges paired
    single-column range bounds (`>= lo AND < hi`), evaluates equi-depth
    histograms (`LessThanSelectivityEstimate`) and column heavy hitters, and
    combines independent/unmodeled factors via **exponential backoff**
    (`s1 * s2^(1/2) * s3^(1/4) ...`) to avoid cardinality collapse.
- **Skew-Aware Join Cardinality + PK-FK Bounds (`planner/statistics.go`, `planner/cost_model.go`):**
  - `ColumnStatistic.EquiJoinSelectivity` performs zero-allocation two-pointer
    MCV matching plus cross-tail and containment estimation.
  - `EstimateJoinCardinalityAdvanced` enforces functional-dependency / PK-FK
    unique-key bounds (capping probe output at `<= leftRows` when joining on a
    unique key) and exact cardinality rules for Inner, Left, Right, Full, Semi,
    and Anti joins.
- **Hardware-Grounded Distributed Cost Model (`planner/cost_model.go`):**
  - Captures CPU (operator row weights), IO (sequential/random pages + external
    hash/sort disk spill penalty above `WorkMemBytes`), Network (shuffled bytes,
    broadcast fan-out multiplier, and RPC round-trip startup), and peak Memory.

## Gateway Integration & Lock-Free Clock-LRU Plan Cache

- **4-Way Set-Associative Lock-Free Clock-LRU Plan Cache (`gateway/plan_cache.go`):**
  - Expanded capacity (`1024` entries across 256 × 4-way atomic buckets),
    completely eliminating O(N) `maps.Copy` on cold misses/evictions while
    maintaining zero-allocation lock-free reads on warm hits.
  - Supports caching aggregate and `GROUP BY` physical plans cleanly with
    generation, target-shard, memory-budget, and predicate-domain fencing.
- **Coordinator & Distributed Planning (`gateway/optimizer.go`, `gateway/coordinator_plan.go`):**
  - Coordinator planning detects cross-table equivalence-class contradictions
    (short-circuiting to 0 shards), pushes safe local non-key predicates to
    shards, computes live per-table columns, and runs DPhyp/GOO join planning
    to emit costed distributed join strategies in `EXPLAIN`.
  - Locality-preserving `GROUP BY` skips final re-aggregation when shard
    distribution covers grouping keys; Top-N pushdown bounds shard transfer to
    `(LIMIT + OFFSET)` rows per shard.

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
