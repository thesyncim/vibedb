# Query a segment or snapshot from Go

[Documentation](../README.md) / [API guides](README.md) · [Stability](../status.md)

Use the `query` package when the application already holds the data to scan—whether a single in-memory segment or a coherent snapshot spanning all tables in a catalog. For table management, writes, and transactional control, use [a SQL session](sql.md) instead.

The fluent builder returns a columnar `Result`, whereas SQL execution returns a cursor that applies final projections and row limits. Both examples below filter rows where `active` is `true` and sum `score` grouped by `team`.

## Entry points

Compiled `query.Select` plans can be shared across goroutines. In contrast, a SQL statement returned by `query.PrepareStatement` serves one caller at a time and must be released when no longer needed.

## Builder example

Import `github.com/thesyncim/vibedb/query` and `github.com/thesyncim/vibedb/store`, and run the snippet below inside a function returning `error`. Because the third row has `active` set to `false`, the summed score for `red` is `11`.

```go
var docs store.Segment
for _, row := range []string{
	`{"team":"red","active":true,"score":4}`,
	`{"team":"red","active":true,"score":7}`,
	`{"team":"red","active":false,"score":30}`,
} {
	if _, err := docs.Append([]byte(row)); err != nil {
		return err
	}
}

q := query.Select(query.Path("team"), query.Sum("score")).
	Where(query.Cmp("active", query.Eq, true)).
	GroupBy("team").
	OrderBy("team", query.Asc).
	Limit(10)

res, err := q.Run(query.FromSegment(&docs))
if err != nil {
	return err
}
defer res.Release()
for i := 0; i < res.RowCount; i++ {
	team, _ := res.Columns[0].Cells[i].Text()
	fmt.Println(team, string(res.Columns[1].Cells[i].JSON()))
}
```

```text
red 11
```

Columns appear in the order passed to `Select`. When multiple output columns share a name, access them by ordinal position because `res.Column(name)` returns only the first match.

| To do this | Use |
| --- | --- |
| Read a nested field or the whole document | `user.name`, `/user/name` (RFC 6901), or the empty path for the root |
| Count rows or present non-null values | `Count()` or `Count("score")` |
| Calculate decimal aggregates | `Sum`, `Min` and `Max` are exact, and `Sum` keeps the largest input scale: 1.50 and 2.250 sum to `3.750`. `Avg` divides as PostgreSQL's numeric does, with at least 16 significant digits and half-away-from-zero rounding, so the average of 4, 7 and 30 is `13.6666666666666667` and the average of 1, 2 and 3 is `2.0000000000000000`. All four skip null and nonnumeric values. |
| Compare values | `Cmp` with `Eq`, `Ne`, `Lt`, `Le`, `Gt` or `Ge` |
| Test membership, text or containment | `In`, `Like`, `ILike`, `Contains` (SQL `@>`) or [`Match`](search.md) |
| Test presence | `Exists` is true for any stored value, including null. `IsNull` is true for null and for a missing path. |
| Combine tests | `And`, `Or`, `Not` |
| Shape rows | `Where`, `Join`, `GroupBy`, `OrderBy`, `Limit` |
| Compile and inspect a plan | `Prepare`, `Explain`, `AppendSchema` |

## SQL `SELECT` statements

The equivalent SQL statement runs against the same segment, binding `true` at execution time and scanning output ordered by total score:

```go
stmt, err := query.PrepareStatement(`
	SELECT team, SUM(score) AS total FROM events
	WHERE active = ? GROUP BY team ORDER BY total DESC LIMIT 10`)
if err != nil {
	return err
}
defer stmt.Release()

res, cur, err := stmt.Run(query.FromSegment(&docs), []any{true})
if err != nil {
	return err
}
defer res.Release()
for cur.Next() {
	team, _ := cur.Cell(0).Text()
	fmt.Println(team, string(cur.Cell(1).JSON()))
}
```

This prints `red 11` as well. Because a bare segment carries no table name, the identifier following `FROM` only needs to parse.

Always iterate through `cur`, even when fetching a single row, since the underlying result may include hidden columns for `HAVING` or rows skipped by `OFFSET`. For joins across multiple tables, supply a single coherent snapshot via `FromDatabase` or `FromFileDatabase`. See the [SQL reference](../reference/sql.md) for expressions, joins, subqueries, CTEs, set operations, and window functions.

## Sources and ownership

| Source | Constructor | Cell lifetime |
| --- | --- | --- |
| Heap segment / snapshot | `FromSegment`, `FromSnapshot` | Borrows source and `Exec.Workspace` |
| Durable snapshot / range / filter | `FromFile`, `FromFileRange`, `FromFileFiltered` | Copied into `Result` |
| Durable snapshot + staged writes | `FromFileOverlay` | Copied into `Result` |
| Coherent catalog cut | `FromDatabase`, `FromFileDatabase` | Caller closes durable cut |

Keep the input source alive until all result cells have been read. Cells expose typed accessors (`Bool`, `Int64`, `Float64`, `Text`, and `TextBytes`), and callers should check `IsNull` when field absence affects semantics. Borrowed byte slices must be treated as read-only.

Over staged writes, an unordered scan yields unchanged rows first followed by rows stored by the transaction; specify `ORDER BY` whenever output ordering matters. Use `JSON` to encode a single cell or `AppendJSON` to write into a caller-owned buffer.

For repeated executions, keep one `query.Exec` workspace per worker. In the loop below, `q` is the builder query defined above and `segments` is a slice of `*store.Segment`:

```go
var exec query.Exec
defer exec.Release()
for _, segment := range segments {
	if err := q.RunInto(&exec, query.FromSegment(segment)); err != nil {
		return err
	}
	fmt.Println(exec.Result.RowCount)
}
```

Consume or copy results inside the loop, because the next `RunInto` call invalidates the previous result even if execution fails. Warm runs over heap sources reuse all buffers when rows, groups, decoded text, and index work stay within prior capacities. Execution counters for the most recent run are exposed through `exec.Stats`.

## Value semantics

Builder predicates are two-valued (true or false), whereas SQL predicates are three-valued and can also evaluate to unknown. SQL `IS NULL` matches both JSON `null` and missing fields; `IS MISSING` matches only missing fields.

Ordered comparisons operate within a single JSON type, with `1`, `1.0`, and `1e0` comparing equal. Sorting and grouping follow the type order `null < bool < number < string < container`.

`Match(path, tinql)` requires an indexed source. Executing it against a bare segment or validated raw source returns `query: ==> full-text match is not supported over a bare segment; query an in-memory table snapshot`. When evaluating a full-text predicate against rows fetched by primary key, attach the table's durable snapshot via `source.WithFullTextSnapshot(snapshot)` so the query parses against that snapshot's `tin` index and rechecks each fetched row. If those rows include uncommitted transaction writes, call `exec.BindPointFullTextOverlay(overlay)` before the next execution so parsing incorporates the staged text as well; that binding lasts for a single run.

Supplying the wrong argument count returns `query: statement has 1 placeholder(s) and 0 argument(s) were bound`.

## Resource controls

Zero-valued `ExecOptions` leave memory limits disabled until configured explicitly:

| Resource | Default | Disable |
| --- | ---: | ---: |
| Materialized result | Unlimited | `ResultRows = -1`, `ResultBytes = -1` |
| Relation intermediates | Unlimited | `IntermediateBytes = -1` |
| Exact aggregate state | Unlimited (min 512 B) | — |
| Join-pair workspace | Unlimited | `JoinPairBytes = -1` |
| Durable spill files | 1 GiB | `SpillBytes = -1` |
| Durable batch / workers | 4,096 rows / `GOMAXPROCS` | Set `BatchRows` / `Workers` |
| Execution memory target | Durable reads spill past 64 MiB; heap work is unlimited (min 64 KiB) | — |

A durable read that fits within a single batch runs inline on the calling goroutine without spawning workers. Larger reads that project only a subset of document paths partition key ranges across workers, and unordered queries with `LIMIT` stop scanning each range once enough rows have been collected.

Exceeding a required budget returns an error such as `*ResultBudgetError`, in which case the partial result must be discarded. With `ResultRows = 2`, the three-row segment above fails with `query: result has 3 rows, exceeding the execution limit of 2: query: result exceeds execution budget`. Optional indexes that exceed their workspace budget may fall back to a scan. For cooperative cancellation, pass a reusable `*CancelFlag` in `ExecOptions.Cancel` and check for `ErrCanceled`.

## Boundaries and limitations

Builder joins support equality keys only. An unread join alias acts as an existence check, and only one join may multiply rows; use SQL for multiple multiplying joins, `HAVING`, `OFFSET`, window functions, or set operations.

View expansion is bounded at depth 32, 1,024 references, or 16 MiB of SQL. Recursive CTEs enforce a 1 GiB state limit to bound non-terminating queries.

## Source map

[Builder](../../query/query.go) · [SQL](../../query/sqlstmt.go) ·
[Execution](../../query/exec.go) · [Result budget](../../query/result_budget.go)
