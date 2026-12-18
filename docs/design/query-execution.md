# How a query finds its rows

[Documentation](../README.md) / [Design](README.md)

After creating the [scores table](../data-model.md), ask for the ten
highest scores of at least 40. Break ties by player ID so two pages of
results agree about the order.

```sql
EXPLAIN SELECT id FROM scores
WHERE score >= 40 ORDER BY score DESC, id LIMIT 10;
```

Look at the JSON plan. In the memory example, the logical scan lists
`score` in `filter_columns` and `id` in `late_columns`. The engine needs
the score to decide which rows qualify. It can defer reading the ID.
The order still matters. Stopping at the first ten qualifying rows in
storage order could miss the winner.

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
reports measured work. Compare the number of rows examined with the
number returned before deciding whether an index helped.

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

## Limitations

Local execution uses rules and adapts to the source. The distributed
gateway also compares costs across equivalent plans. In either case,
[resource limits](../reference/limits.md) apply to individual kinds of
work. Monitor process memory separately.

## Source map

- Compilation & execution: [query/compiler.go](../../query/compiler.go), [execute.go](../../query/execute.go), [candidates.go](../../query/candidates.go)
- Operators: [query/join.go](../../query/join.go), [aggregate.go](../../query/aggregate.go), [sql_agg_ext.go](../../query/sql_agg_ext.go), [sql_distinct_on.go](../../query/sql_distinct_on.go), [window_statement.go](../../query/window_statement.go), [explain.go](../../query/explain.go)
- Full-text & optimizer: [query/match.go](../../query/match.go), [tin_topk.go](../../query/tin_topk.go), [planner/doc.go](../../planner/doc.go)
