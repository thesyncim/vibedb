# Query execution and access paths

[Documentation](../README.md) / [Design](README.md) / Query execution

Query execution separates logical compilation, snapshot-pinned access-path
selection, late materialization, and distributed fan-out. On a file catalog,
`EXPLAIN` returns a single row containing the planned JSON tree without
scanning table data. For a range filter with tie-breaking sort order on the
[scores table](../data-model.md):

```sql
EXPLAIN SELECT id FROM scores
WHERE score >= 40 ORDER BY score DESC, id LIMIT 10;
```

The file catalog returns the following JSON plan (reformatted for readability):

```json
{"version": 1, "plan": {
  "node": "scan", "table": "scores",
  "access_path": "full-scan", "scope": "source-aware",
  "filter_columns": ["score"], "late_columns": ["id"],
  "output": ["id"],
  "where": "comparison",
  "predicate": {"kind": "comparison", "path": "score", "operator": ">="},
  "order_by": ["score DESC", "id ASC"],
  "limit": 10}}
```

Because `score` determines qualification, it appears in `filter_columns`,
while `id` is deferred to `late_columns` until after filtering. The sort order
remains required: stopping at the first ten qualifying rows in storage order
would miss higher-scoring rows stored later.

<a id="did-the-index-help"></a>

### Measuring index usage with `EXPLAIN ANALYZE`

`EXPLAIN ANALYZE` executes the statement and attaches an `analyze` object to
the JSON plan. Adding a row and creating a secondary index on a file catalog
illustrates how the planned and runtime access paths diverge:

```sql
INSERT INTO scores (id, score) VALUES (2, 55);
EXPLAIN ANALYZE SELECT id FROM scores WHERE score = 55;
CREATE INDEX by_score ON scores(score);
EXPLAIN ANALYZE SELECT id FROM scores WHERE score = 55;
EXPLAIN ANALYZE SELECT id FROM scores WHERE id = 2;
```

The resulting `analyze` objects compare as follows:

| Field | No index | With `by_score` | `WHERE id = 2` |
| --- | --- | --- | --- |
| `access_path` (planned) | `full-scan` | `adaptive-exact-index-or-scan` | `primary-key-point-or-scan` |
| `actual_access_path` | `full-scan` | `exact-index` | `primary-key-point` |
| `rows_scanned` | 2 of 2 | 1 | 1 |
| `index_bounded` | `false` | `true` | `false` |
| `index_lookups` | 0 | 1 | 0 |
| `rows` (returned) | 1 | 1 | 1 |

`access_path` reflects the adaptive choice compiled into the plan, while
`actual_access_path` records the branch actually executed.

Memory sessions report less detail: plans carry `"scope": "logical"`, name the
planned path purely from predicate shape (`adaptive-posting-or-scan` for the
equality above regardless of whether an index exists), and report
`"actual_access_path": "temp-scan"` with zero scan and index counters. Evaluate
index selection against a file catalog instead.

On a cluster, `EXPLAIN` emits text from the gateway's distributed planner. On
a one-shard development cluster, the first query above prints:

```text
remote-query private=1 [singleton/1] score-cost={startup=1.000 cpu=1000.000 io=128000.000 net=0.000 memory=128000}
Route: Scatter, Shards: 1, Scatter: UnknownRoute
Fingerprint: 00000000000000000000000000000000
```

`EXPLAIN ANALYZE` appends one execution summary line; on an empty table this
reads `Actual Rows: 0, Shards Fanned: 1, Execution Time: 0.300 ms`.

## Execution pipeline

1. Compile the statement into an immutable plan and bind parameters for this
   invocation.
2. Pin the source view and select an access path from the indexes present in
   that generation.
3. Evaluate filter predicates on candidate rows, then decode the remaining
   columns required by output expressions and downstream operators.
4. Execute joins, grouping, windows, ordering, offset, and limit.
5. Consume and release the result. With the [Go query API](../api/query.md),
   assign each concurrent caller its own `Exec`, since the workspace owns the
   reusable result buffers and snapshot references.

For columnar scans, the [projection binder](../../query/columnar_projection.go)
maps field names to batch slots so duplicate references share one slot. Once a
query involves at least 16 fields and 16 references, it constructs a reusable
integer lookup table (4 KiB for a 512-column schema); schemas exceeding 65,535
columns fall back to linear lookup.

### Ordering by a computed value

For `ORDER BY lower(name), id LIMIT 20 OFFSET 5`, the
[scalar executor](../../query/sql_scalar_order.go) keeps up to 25 rows of sort
keys. The worst retained row sits at the root of a heap. A better row reuses
that slot, including storage for variable-length keys. Input order breaks
ties. Every qualifying row still evaluates each sort expression, so a later
expression can raise an error even when the first key rules out that row.

The bound applies to the ordering step. Earlier operators can still
materialize all input columns needed by the expressions. Unbounded sorts
and `FETCH … WITH TIES` use a stable full sort.

## Access paths

| Path | Work saved | Work that remains |
| --- | --- | --- |
| Primary key | A point lookup or key range avoids unrelated keys | Check remaining filters, ordering and row limits |
| Exact secondary index | Probe postings for a scalar or compound key | Recheck candidates against the row |
| Full-text index | Use the generation's `tin` postings, stored in a `.tin` sidecar on disk | Recheck matches. A single `==>` predicate ordered by `SCORE()` with a limit can use the ranked prefix directly. |
| Packed columns | Skip stripes via `WSK1`/`VTT1`, evaluate conjunctive `WHERE` (including same-column `OR` folded to `IN`) directly on compressed bytes, run direct/JIT scalar aggregates, fused 1- and 2-column dictionary or FOR/ALP `GROUP BY`, zero-pair weighted and semi/anti dictionary joins, and late-materialization Top-K before decoding surviving rows | Fall back to the general executor if an operator or encoding declines a stripe |
| Full scan | Avoid index setup when scanning is appropriate | Visit the source under the same budgets and cancellation checks |

A columnar access path appears as `columnar_scan` in the JSON plan.
The [VCSD directory](../formats/storage-leaves.md#14-typed-columnar-primary-leaves-vclf)
records each column's end offset and checksum. Scalar decoders and compressed
operators use those offsets. A projected overflow scan can read the directory
and selected spans without assembling an entire stripe.

For wide `VCSD` stripes, the compressed-domain executor keeps per-stripe
strategy selection adaptive (direct encoded, fused SIMD/JIT, or selective
decode) and reports execution counters in `EXPLAIN ANALYZE` under `compressed`
(`blocks_skipped_minmax`, `blocks_skipped_vtt1`, `dict_entries_evaluated`,
`fact_strings_expanded`, `join_pairs_emitted`, `full_columns_decoded`,
`numeric_values_unpacked`, `direct_encoded_agg_stripes`, `jit_hits`,
`jit_declines`, `output_groups`).

## Relational operators and `EXPLAIN`

`Query.Explain()` prints the logical plan as JSON, SQL `EXPLAIN` adds source
information when available, and `EXPLAIN ANALYZE` runs the query and records
measured counts; compare `rows_scanned` against `rows` (as in
[the table above](#did-the-index-help)) to verify index selectivity.

- Builder joins without an alias perform existence checks, and a builder query
  accepts at most one join that emits multiple matches per input row. SQL
  supports inner, left, right, full, and cross joins, `USING`, and a bounded
  set of `ON` expressions.
- Decimal aggregates carry a separate 16 MiB default budget for exact state,
  while `STRING_AGG`, `ARRAY_AGG`, JSON and boolean aggregates, `DISTINCT`,
  `FILTER`, and `DISTINCT ON` reuse execution storage (covered by
  [allocation tests](../../query/sql_agg_ext_test.go) for warmed queries).
- Ordered `DISTINCT ON` compacts adjacent equal keys in the materialized
  input. Monotone integer, boolean and text keys need constant extra space
  for deduplication. If key order reverses or a key needs semantic comparison,
  the [reducer](../../query/sql_distinct_runs.go) passes the compacted prefix
  and remaining input to the hash table. The input scan and sort still count
  toward execution budgets. The cursor borrows the caller's `Exec.Result`.
- Materializing CTEs consumes intermediate space; view expansion is capped at
  32 levels and 1,024 references, and recursive evaluation stops at 1 GiB of
  rows.

## Distributed execution

The gateway pins a catalog generation to locate shards. Equality filters on a
distribution key prune non-matching shards; when every group maps to a single
shard, that shard completes aggregation locally, and otherwise the gateway
merges partial states. Ordered pagination can retain only top candidates in a
bounded heap. See the [distributed optimizer](../distributed-optimizer.md) for
how placement shapes query cost.

### Two cluster read paths

Every cluster `SELECT` executes on one of two paths:

1. **Pushed-down plan.** Each shard evaluates the statement (or its partial
   aggregate) against a single data cut and sends one reply. The gateway
   combines replies via a k-way merge for `ORDER BY`, partial-state merging
   for grouping, or the [coordinator](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/coordinator_query.go) for
   joins and nested queries; replies outgrowing their tier continue as
   [shard cursors](#shard-cursors). Each RPC attempt is bounded by the
   statement's execution deadline plus transport timeout. Over `pgwire`, that
   deadline is the remaining `statement_timeout`; without one, a read has no
   deadline and streams as long as the client consumes rows.
2. **Snapshot stream.** A read-only transaction reads a single cut across all
   shards while the gateway streams rows through local operators:
   - table pages of 1,024 keys (starting from 32 for replayed join inputs);
   - spilling sorts and spilling groups;
   - a [Grace hash join](../reference/sql.md#hash-two-table-equi-joins) for
     two-table equi-joins, and page replay for other joins;
   - paged windows.

   Each scan page runs as a leader SQL read carrying the remaining
   `statement_timeout` (or no deadline), while the RF3 attempt timeout (5 s by
   default) covers only transport and admission around the read so a page
   making progress on a loaded shard is never cancelled at a fixed age and
   restarted. Reads still abort on connection failure, proof of a newer
   leadership term, or missed liveness probes: each leader-watch sweep probes
   the leader while a read is in flight, aborting and retrying via discovery
   after two consecutive misses so a stalled or partitioned leader keeping its
   term cannot hang an unbounded read forever. Because the stream holds only
   its current page and operator state, it has no row or byte cap; read-only
   transactions retain no read set.

Statements inside explicit transactions stream whenever their shape allows.
Autocommit statements try the pushed-down plan first to exploit shard indexes
and partial aggregation, escalating to the snapshot stream before emitting any
row to the client if the reply or result exceeds its fixed bound.

### Merging temporary files

File queries whose sort inputs exceed memory spill sorted runs. Intermediate
merges retain one current row per input run, validate each row, compare sort
keys, and copy the original encoded frame to the output before reusing the
input buffer; a lone trailing run advances directly to the next pass.

Grouped merges keep the current key alive while folding partial counts, sums,
and extrema across runs, releasing each consumed partial group's numeric
memory reservation immediately. Under a `LIMIT`, groups evicted from the
result heap never need their keys or values copied out of the input frame.

For ordered file queries, the executor counts rows while consuming source
batches. The final merge reserves result-column storage after applying the
limit and checking budgets, copying projected cells directly into those
columns before reusing the input frame while sort keys stay with the merge
readers; a completed merge rejects any row-count mismatch against the source.
Materialized results still require memory for all returned cells, and grouped
queries hold a temporary candidate set until the result owns its values,
clearing those references before return.

### Shard cursors

Local procedure cursors and replicated reads share the eligibility rules for
single-table scans, ordered scans, grouped aggregates, and windows (for
instance, projecting `n + 2` per page is streamable, whereas an aggregate
inside `CASE` requires the complete group first). Each reader also verifies
whether its snapshot stays pinned across pages; these rules apply within one
input and do not guarantee incremental cross-shard merging.

Large shard replies stream from a server-side cursor. A statement initially
runs on the standard executor (using shard indexes and cached plans) within
its reply tier without spilling. Replies that fit return whole; if the reply
outgrows its tier or an operator would spill, the shard reopens the statement
as a cursor at the same data cut and emits pages of roughly 1 MiB alongside a
cursor ID. The gateway fetches the next page only after consuming the previous
one so the shard never runs ahead of the client.

- **Resumable shapes.** Single-table scans with filters, projections, `LIMIT`,
  and `OFFSET` resume from the last primary key read; `ORDER BY` feeds a
  spilling sort, and simple groups feed spilling partial groups. Other shapes
  retain the single-reply path and its bound.
- **State.** A cursor holds its pinned data cut, operator state, and node
  memory reservation, releasing its read admission slot between pages and
  holding no goroutine.
- **Expiry.** Cursors expire after 30 seconds idle. Shards check expiry on each
  cursor request and share one timer across the registry so abandoned cursors
  reclaim memory even when traffic stops; the timer never expires a cursor
  currently serving a page.
- **Lost cursors.** Requests route to the exact replica and serving fence that
  opened the cursor. If that replica restarted, lost leadership, or expired the
  cursor, the step fails with `40001`, and because no rows have reached the
  client yet, the gateway restarts the statement at a fresh cut.
- **Release.** The gateway sends a close when the consumer finishes, the
  statement cancels, or a page fetch fails. A shard that identifies the cursor
  releases its query charge even when refusing under memory pressure (deferring
  release if a page is still active). Memory pressure returns `53200` and
  client cancellation returns `57014`. Close and error replies carry the same
  replica state as the pinned read, or report the source unavailable if the
  cursor is gone and the replica cannot confirm the original serving fence.
- **Streaming to the client.** When the client accepts batched rows, a scatter
  read that the gateway only concatenates or merges by `ORDER BY` returns a
  stream yielding 1,024 merged rows per batch and requesting each shard's next
  page only when its current page is exhausted. Single-shard reads switch to
  streaming once the first reply indicates additional pages, adding no overhead
  to point reads.

### Probe results

`TestClusterLargeQueryProbe` loads 120,000 rows into `big` and 50,000 into `dim`
on a three-node development cluster and runs each shape as an autocommit
statement over `pgwire`. Before and after introducing shard cursors and
streaming:

| Shape | Before | After |
| --- | --- | --- |
| `SELECT id, v FROM big` | `57014` after 5.9 s | 120,000 rows in 1.0 s |
| `... WHERE g >= 0` | `57014` after 5.5 s | 120,000 rows in 1.1 s |
| `... ORDER BY v` | `57014` after 6.4 s | 120,000 rows in 2.7 s |
| `... ORDER BY v LIMIT 10` | 10 rows in 634 ms | 10 rows in 238 ms |
| `SELECT g, count(*) ... GROUP BY g` | `57014` after 5.1 s | 50,000 rows in 2.5 s |
| `SELECT DISTINCT g FROM big` | `57014` after 5.0 s | 50,000 rows in 1.3 s |
| `GROUP BY g ORDER BY g` | `57014` after 5.4 s | `57014` after 5.2 s |
| Window, joins, `UNION`, `IN (SELECT ...)` | `54000` or `57014` | `54000` or `57014` |

Inside `BEGIN READ ONLY`, every shape previously failed with `57014` after 5 to
15 seconds because each snapshot page requested the next 1,024 primary keys
and partial-placement replicas scanned and sorted all local rows per page
while syncing each sort run to disk, exceeding the 5 s RF3 attempt timeout.
Those replicas now seek the primary-key span and skip unowned keys, and sort
runs are no longer synced. Nine of the thirteen shapes now complete in 6 to 27
seconds, while `GROUP BY g ORDER BY g`, both joins, and the `IN` subquery
still fail with `54000` because gateway operators exceed fixed workspace or
result bounds instead of spilling.

### Remaining gaps

The following gaps prevent cluster execution from being bounded purely by
memory, as measured by `TestClusterLargeQueryProbe` in
integration/pgclient:

- **Some merged results are still collected.** Aggregates, groups, `DISTINCT`,
  and full-text plans still collect the merged result under gateway row and
  byte caps, falling back to the snapshot stream (which ships whole documents
  and filters at the gateway) when exceeded.
- **Mid-stream failover is not resumed.** If a replica holding a cursor stops
  after rows have been sent to the client, the statement fails with `40001`.
- **Some shapes do not stream.** `DISTINCT`, set operations, subqueries, and
  CTEs run exclusively on the coordinator, copying every input relation into
  gateway memory.
- **No repartitioning between shards.** Joins and groups spanning multiple
  groups execute at the gateway; exchange mailboxes handle only grouped
  aggregates.
- **Read-write scans track individual keys.** The coordinator spills large read
  sets to disk. A [regression test](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/interactive_wide_test.go)
  verifies a conflict on key 65,537 against an in-memory participant; it does
  not qualify every RF3 SQL plan.

## Limitations

Local execution applies rule-based choices adapted to the storage source,
while the distributed gateway compares costs across equivalent plans. In both
modes, [resource limits](../reference/limits.md) apply independently per
category, so process memory must be monitored separately.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| `EXPLAIN` returns a source-aware plan without scanning rows. | `TestExplainReturnsSourceAwarePlanWithoutScanningRows` in [select_surface_test.go](../../sql/driver/select_surface_test.go) |
| `EXPLAIN` binds parameters and sees declared indexes. | `TestExplainBindsParametersAndSeesDeclaredIndexes` |
| `EXPLAIN ANALYZE` executes and reports measured work. | `TestExplainAnalyzeExecutesAndReportsMeasuredWork` |
| A compiled plan explains itself with no data source. | `TestExplainUsesCompiledPlanWithoutADataSource` in [explain_test.go](../../query/explain_test.go) |

## Source map

- Compilation & execution: [query/compiler.go](../../query/compiler.go), [execute.go](../../query/execute.go), [candidates.go](../../query/candidates.go)
- Operators: [query/join.go](../../query/join.go), [aggregate.go](../../query/aggregate.go), [sql_agg_ext.go](../../query/sql_agg_ext.go), [sql_distinct_on.go](../../query/sql_distinct_on.go), [window_statement.go](../../query/window_statement.go), [explain.go](../../query/explain.go)
- Full-text & optimizer: [query/match.go](../../query/match.go), [tin_topk.go](../../query/tin_topk.go), [vibedb-ext/planner/doc.go](https://github.com/thesyncim/vibedb-ext/blob/v0.6.0/planner/doc.go)
