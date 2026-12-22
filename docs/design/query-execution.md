# How a query finds its rows

[Documentation](../README.md) / [Design](README.md)

After creating the [scores table](../data-model.md), ask for the ten
highest scores of at least 40. Break ties by player ID so two pages of
results agree about the order.

```sql
EXPLAIN SELECT id FROM scores
WHERE score >= 40 ORDER BY score DESC, id LIMIT 10;
```

A file catalog answers with one row holding a JSON plan, reformatted
here:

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

The scan lists `score` in `filter_columns` and `id` in `late_columns`.
The engine needs the score to decide which rows qualify. It can defer
reading the ID. The order still matters. Stopping at the first ten
qualifying rows in storage order could miss the winner.

### Did the index help?

`EXPLAIN ANALYZE` runs the query and adds an `analyze` object to the same
plan. Add a second row to the scores table in a file catalog:

```sql
INSERT INTO scores (id, score) VALUES (2, 55);
EXPLAIN ANALYZE SELECT id FROM scores WHERE score = 55;
CREATE INDEX by_score ON scores(score);
EXPLAIN ANALYZE SELECT id FROM scores WHERE score = 55;
EXPLAIN ANALYZE SELECT id FROM scores WHERE id = 2;
```

These fields of the three `analyze` objects answer the question:

| Field | No index | With `by_score` | `WHERE id = 2` |
| --- | --- | --- | --- |
| `access_path` (planned) | `full-scan` | `adaptive-exact-index-or-scan` | `primary-key-point-or-scan` |
| `actual_access_path` | `full-scan` | `exact-index` | `primary-key-point` |
| `rows_scanned` | 2 of 2 | 1 | 1 |
| `index_bounded` | `false` | `true` | `false` |
| `index_lookups` | 0 | 1 | 0 |
| `rows` (returned) | 1 | 1 | 1 |

The planned path names a choice the engine makes at run time, and
`actual_access_path` says which side it took.

A memory session reports less. Its plans say `"scope": "logical"`,
the planned path is named from the shape of the predicate alone
(`adaptive-posting-or-scan` for the equality above, with or without the
index), and `analyze` reports `"actual_access_path": "temp-scan"` with
zero scan and index counters. Measure index questions on a file catalog.

A cluster answers in a different form, as text lines from the gateway's
distributed planner. The first statement on a one-shard development
cluster:

```text
remote-query private=1 [singleton/1] score-cost={startup=1.000 cpu=1000.000 io=128000.000 net=0.000 memory=128000}
Route: Scatter, Shards: 1, Scatter: UnknownRoute
Fingerprint: 00000000000000000000000000000000
```

`EXPLAIN ANALYZE` there appends one line. On an empty table it was
`Actual Rows: 0, Shards Fanned: 1, Execution Time: 0.300 ms`.

## Execution pipeline

1. Compile the statement into an immutable plan. Bind values for this run.
2. Pin the source view and choose an access path using the indexes
   available on that generation.
3. Check predicates against candidate rows. Read the remaining columns
   needed for output and other operators.
4. Apply the required joins, grouping, windows and ordering. Enforce
   the final offset and limit.
5. Consume the result and release it. With the [Go query API](../api/query.md),
   give each concurrent caller its own `Exec`. The workspace owns the
   lifetime of reusable result buffers and snapshot references.

For a columnar scan, the [projection binder](../../query/columnar_projection.go)
maps field names to batch slots. Two expressions reading the same column
share a slot. With at least 16 fields and 16 references, the binder builds
a reusable lookup table of integer positions. A 512-column schema uses
4 KiB for this table. Schemas above 65,535 columns use linear lookup.

## Access paths

| Path | Work saved | Work that remains |
| --- | --- | --- |
| Primary key | A point lookup or key range avoids unrelated keys | Check remaining filters, ordering and row limits |
| Exact secondary index | Probe postings for a scalar or compound key | Recheck candidates against the row |
| Full-text index | Use the generation's `tin` postings, stored in a `.tin` sidecar on disk | Recheck matches. A single `==>` predicate ordered by `SCORE()` with a limit can use the ranked prefix directly. |
| Packed columns | Count or find extrema directly on dictionary or frame-of-reference columns | Fall back to the general executor if a [packed kernel](../simd.md) cannot handle a leaf |
| Full scan | Avoid index setup when scanning is appropriate | Visit the source under the same budgets and cancellation checks |

## Relational operators and `EXPLAIN`

`Query.Explain()` shows the logical plan as JSON. SQL `EXPLAIN` can
include source information. `EXPLAIN ANALYZE` executes the query and
reports measured work. Compare `rows_scanned` with `rows`, as in
[the table above](#did-the-index-help), before deciding whether an index
helped.

- A builder join without an alias tests for existence. A builder query
  can have at most one join that produces multiple matches per input.
  SQL supports inner, left, right, full and cross joins, `USING` and a
  bounded set of `ON` expressions.
- Decimal aggregates have a separate 16 MiB default budget for exact
  state. `STRING_AGG`, `ARRAY_AGG`, JSON and boolean aggregates,
  `DISTINCT`, `FILTER` and `DISTINCT ON` reuse execution storage.
  [Allocation tests](../../query/sql_agg_ext_test.go) cover specific
  warmed queries.
- Materializing common table expressions consumes intermediate space.
  View expansion allows 32 levels and 1,024 references. Recursion stops
  at 1,000 iterations, 100,000 rows or 64 MiB.

## Distributed execution

The gateway pins a catalog version to locate shards. An equality filter
on a distribution key can eliminate entire shards. When every group
belongs to one shard, that shard can finish its groups. Otherwise the
gateway combines partial results. A bounded heap can retain the best
candidates for an ordered page. See the [distributed optimizer](../distributed-optimizer.md)
for how placement changes the cost of the same query.

### Two cluster read paths

A cluster `SELECT` runs on one of two paths.

1. **Pushed-down plan.** Each shard runs the statement, or its partial
   aggregate, against one data cut and replies once. The gateway merges
   the replies: a k-way merge for `ORDER BY`, a partial-state merge for
   groups, and the [coordinator](../../gateway/coordinator_query.go) for
   joins and nested statements. A reply that outgrows its tier continues
   as a [shard cursor](#shard-cursors). Each RPC attempt is
   bounded by the statement's execution deadline plus the transport
   timeout. Over `pgwire`, that deadline is what remains of
   `statement_timeout`. Without one, a read has no deadline and streams
   for as long as its client keeps reading.
2. **Snapshot stream.** A read-only transaction reads at one read cut
   across every shard, and the gateway pages rows through the local
   operators:
   - table pages of 1,024 keys, reached from 32 for replayed join inputs;
   - spilling sorts and spilling groups;
   - a [Grace hash join](../reference/sql.md#hash-two-table-equi-joins)
     for two-table equi-joins, and page replay for other joins;
   - paged windows.

   A transaction's scan page is a leader SQL read too. It carries the
   remaining `statement_timeout`, or no deadline, and the shard bounds
   its execution against that. The RF3 attempt timeout (5 s by default)
   covers only transport and admission around the read. A page that is
   still making progress on a loaded shard is therefore never cut at a
   fixed age and retried from the start. The read is still abandoned
   when its connection fails or when another member proves a newer
   leadership term. It is also abandoned when the leader stops
   answering liveness probes. While such a read is outstanding, each
   leader-watch sweep also probes the leader. After two consecutive
   missed probes, the read is aborted and retried through discovery. A
   stalled or partitioned leader that keeps its term therefore cannot
   hold a read with no `statement_timeout` forever.

   The stream retains only its current page and operator state, so its
   result has no row or byte cap. A read-only transaction keeps no read
   set.

Statements inside a transaction stream when their shape allows it. An
autocommit statement runs the pushed-down plan first, because that path
uses shard indexes and partial aggregation. If that plan's reply or
result exceeds its fixed bound, the statement continues on the stream
before any row reaches the client.

### Merging temporary files

When a file query sorts more rows than fit in memory, it writes sorted
runs. An intermediate merge keeps one current row per input. It validates
the row, compares its sort keys and copies the original encoded frame to
the output before reusing the input buffer. A run left alone at the end
of a merge pass goes straight to the next pass.

For grouped queries, the merge keeps the current key alive while it
combines partial counts, sums and extrema from other runs. It releases
the numeric memory reservation for each consumed partial group. A
`LIMIT` can also discard groups from the result heap. Only groups that
enter that heap need their keys and values copied out of the input.

For an ordered file query the executor counts rows as it consumes the
source batches. The final merge reserves space for the result columns
after applying the row limit and checking the budget. It copies projected
cells straight into those columns before reusing the input frame. Sort
keys stay with the merge readers. A complete merge rejects a row count
that differs from the source.

Materialized results still need memory for every returned cell. Grouped
queries also keep a temporary set of candidate groups until the result
owns its values. The executor clears those references before returning.

### Shard cursors

Local procedure cursors and replicated reads share the rules for choosing
a single-table scan, ordered scan, grouped aggregate or window. For example,
a scan can project `n + 2` on each page. An aggregate inside a `CASE`
condition needs the complete group before evaluating that condition.
Each reader also checks whether it can preserve its snapshot across pages.
These rules apply within one input and do not guarantee that the gateway
can combine results from several shards incrementally.

A shard serves a large reply in pages from one cursor. The statement
first runs on the ordinary executor, with shard indexes and cached plans,
within its reply tier and without spilling. A reply that fits returns
whole. If the result outgrows the tier, or a sort, group or join would
spill, the shard reopens the statement as a cursor on the same data cut.
The cursor replies with a page of about 1 MiB and an ID. The gateway asks for each next
page only after it has consumed the previous one, so the shard never
runs ahead of the client.

- **Resumable shapes.** A single-table scan with filters, projections,
  `LIMIT` and `OFFSET` resumes from the last primary key it read. An
  `ORDER BY` feeds a spilling sort, and simple groups feed spilling
  partial groups. Other shapes keep the one-reply path and its bound.
- **State.** A cursor holds its data cut, which pins the snapshot it
  reads, its operator state and a node memory reservation. Between pages
  it gives back its read admission slot. It holds no goroutine.
- **Expiry.** A cursor expires after 30 seconds idle. The shard checks
  expiry on each cursor request and shares one timer across the registry
  so abandoned cursors release their memory even if traffic stops. The
  timer never expires a cursor while it is serving a page.
- **Lost cursors.** A step reaches the replica and serving fence that
  opened its cursor. If that replica stopped, lost leadership or expired
  the cursor, the step fails with `40001`. The gateway has not yet
  released any of the statement's rows, so it restarts the statement on a
  new cut.
- **Release.** The gateway sends a close to the same replica when the
  consumer stops, the statement is canceled or a page request fails.
  A shard that can identify the cursor releases its query charge even
  when it refuses the request under memory pressure. If a page is still
  running, the shard releases the cursor when that page finishes. Memory
  pressure returns `53200` and client cancellation returns `57014`.
  Close and error replies carry the same replica state as the pinned
  read. If the cursor is gone and the replica cannot confirm the
  original serving fence, it reports the source as unavailable.
- **Streaming to the client.** When the client can take rows in batches,
  a scatter read that the gateway only concatenates or merges by
  `ORDER BY` returns a stream: each batch holds 1,024 merged rows, and a
  shard's next page is requested only when the merge has used up its
  current one. A single-shard read streams once its first reply shows
  more pages, so a point read pays nothing extra.

### Probe results

`TestClusterLargeQueryProbe` loads 120,000 rows into `big` and 50,000
into `dim` on a three-node development cluster, then runs each shape as
an autocommit statement over `pgwire`. Before shard cursors and
streaming, these were the results:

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

The shapes that still fail are listed below.

Inside `BEGIN READ ONLY`, every shape failed with `57014` after 5 to
15 s. Each snapshot page asks every shard for the next 1,024 primary keys
after the last one read. A replica that owns only part of the table's
placement scanned and sorted all its rows for every page and synced each
sort run to disk, so one page outgrew the 5 s RF3 attempt timeout. Such a
replica now seeks the primary-key span and drops the keys it does not own,
and sort runs are never synced. Nine of the thirteen shapes now complete
in 6 to 27 s. `GROUP BY g ORDER BY g`, both joins and the `IN` subquery
still fail with `54000`: the gateway's operators exceed a fixed workspace
or result bound instead of spilling.

### Remaining gaps

These gaps keep cluster execution from being bounded by memory alone.
Each was measured by `TestClusterLargeQueryProbe` in
[integration/pgclient](../../integration/pgclient/cluster_bigquery_probe_test.go).

- **Some merged results are still collected.** Aggregates, groups,
  `DISTINCT` and full-text plans still collect the merged result under
  the gateway's row and byte caps. A larger result falls back to the
  snapshot stream, which ships whole documents and filters at the
  gateway.
- **Mid-stream failover is not resumed.** If a replica that holds a
  cursor stops after rows have reached the client, the statement fails
  with `40001`.
- **Some shapes do not stream.** `DISTINCT`, set operations, subqueries
  and CTEs run only on the coordinator, which copies every input relation
  into gateway memory.
- **No repartitioning between shards.** Joins and groups across groups
  are evaluated at the gateway. The exchange mailboxes serve only grouped
  aggregates.
- **Read-write scans track individual keys.** The coordinator spills large
  read sets to disk. A [regression test](../../internal/distributedtxn/interactive_wide_test.go)
  checks a conflict on key 65,537. This test exercises the coordinator
  with an in-memory participant. It does not qualify every RF3 SQL plan.

## Limitations

Local execution uses rules and adapts to the source. The distributed
gateway also compares costs across equivalent plans. In either case,
[resource limits](../reference/limits.md) apply to individual kinds of
work. Monitor process memory separately.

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
- Full-text & optimizer: [query/match.go](../../query/match.go), [tin_topk.go](../../query/tin_topk.go), [planner/doc.go](../../planner/doc.go)
