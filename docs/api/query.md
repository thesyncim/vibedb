# Query a segment or snapshot from Go

[Documentation](../README.md) / [API guides](README.md) · [Stability](../status.md)

Use `query` when you already hold the data you want to read. A source
can be as small as a single segment or include every table visible at
one instant. For a database that opens tables, handles writes and
manages transactions for you, use [a SQL session](sql.md).

The builder returns columns. SQL gives you a cursor that applies
the final projection and row limits. Both examples add up scores
for active players.

## Entry points

Share `query.Select` plans after compilation. A SQL statement prepared
with `query.PrepareStatement` serves one caller at a time. Release it
when done.

## Builder example

Import `github.com/thesyncim/vibedb/query` and
`github.com/thesyncim/vibedb/store`. Run this inside a function that
returns an error. The third player is inactive, so the total is 11.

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

The two columns appear in the order passed to `Select`. If two columns
have the same name, use their positions. `res.Column(name)` returns
only the first match.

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

Use the same segment as the builder example. Bind `true` at execution
time and read the output in score order. This example has one team.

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

This prints `red 11` as well. A segment has no table name, so the name
after `FROM` only has to parse.

Iterate `cur` even if you only need one row. The underlying result
can include hidden columns for `HAVING` and rows skipped by `OFFSET`.
For a join, supply one snapshot covering all tables with
`FromDatabase` or `FromFileDatabase`. See the [SQL reference](../reference/sql.md)
for expressions, joins, subqueries, CTEs, set operations and windows.

## Sources and ownership

| Source | Constructor | Cell lifetime |
| --- | --- | --- |
| Heap segment / snapshot | `FromSegment`, `FromSnapshot` | Borrows source and `Exec.Workspace` |
| Durable snapshot / range / filter | `FromFile`, `FromFileRange`, `FromFileFiltered` | Copied into `Result` |
| Durable snapshot + staged writes | `FromFileOverlay` | Copied into `Result` |
| Coherent catalog cut | `FromDatabase`, `FromFileDatabase` | Caller closes durable cut |

Keep the source alive until you finish reading. A cell can expose a
`Bool`, `Int64`, `Float64`, `Text` or `TextBytes` value. Check `IsNull`
when absence affects the result. Treat borrowed bytes as read-only.

With staged writes, an unordered scan returns unchanged rows first, then the
rows the transaction stored. Use `ORDER BY` when order matters.
Use `JSON` to encode one value or `AppendJSON` with your own buffer.

For repeated reads keep one workspace per worker. Here `q` is the
builder query above and `segments` is a slice of `*store.Segment`.
Each segment produces its own totals.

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

Consume or copy the output inside the loop. The next `RunInto` invalidates
the previous result even if the new call fails. Warm reads over heap
sources can reuse all buffers when the rows, groups, decoded text and
index work fit the previous capacities. `exec.Stats` describes the last run.

## Value semantics

A builder condition is true or false. A SQL condition can also be
unknown. SQL `IS NULL` matches null and missing fields. `IS MISSING`
matches only missing fields.

Comparisons stay within one JSON type. The numbers `1`, `1.0` and `1e0`
compare equal. Sorting and grouping use the type order
`null < bool < number < string < container`.

`Match(path, tinql)` needs an indexed source. A bare segment or validated
raw source has no index catalog and returns `query: ==> full-text match
is not supported over a bare segment; query an in-memory table snapshot`.
To search rows fetched by primary key, pass the table's durable snapshot
with `source.WithFullTextSnapshot(snapshot)`: the search parses against
that snapshot's `tin` index and rechecks each fetched row. When those rows
include writes a transaction has not committed, also call
`exec.BindPointFullTextOverlay(overlay)` before the next run so the search
parses against the staged text too. The binding lasts one run.

A statement run with the wrong number of arguments returns `query:
statement has 1 placeholder(s) and 0 argument(s) were bound`.

## Resource controls

Start with zero-valued `ExecOptions`. The memory limits are off until you set them.

| Resource | Default | Disable |
| --- | ---: | ---: |
| Materialized result | Unlimited | `ResultRows = -1`, `ResultBytes = -1` |
| Relation intermediates | Unlimited | `IntermediateBytes = -1` |
| Exact aggregate state | Unlimited (min 512 B) | — |
| Join-pair workspace | Unlimited | `JoinPairBytes = -1` |
| Durable spill files | 1 GiB | `SpillBytes = -1` |
| Durable batch / workers | 4,096 rows / `GOMAXPROCS` | Set `BatchRows` / `Workers` |
| Execution memory target | Durable reads spill past 64 MiB; heap work is unlimited (min 64 KiB) | — |

A durable read that fits in one batch runs on the calling goroutine and starts
no workers. A larger one that needs only some paths of each document gives
every worker its own key ranges to read. With `LIMIT` and no `ORDER BY`, each
range is read only until it has enough rows.

A required operation that exceeds its budget returns an error such as
`*ResultBudgetError`. Discard the result. With `ResultRows = 2` the
three-row segment above returns `query: result has 3 rows, exceeding
the execution limit of 2: query: result exceeds execution budget`. An optional index that cannot
fit its workspace can fall back to a scan. For cooperative cancellation,
assign a reusable `*CancelFlag` to `ExecOptions.Cancel` and handle `ErrCanceled`.

## Boundaries and limitations

Builder joins compare equal keys. An unread alias tests whether a match
exists. Only one join can multiply the rows. Switch to SQL for multiple
such joins, `HAVING`, `OFFSET`, windows or set operations.

View expansion stops at depth 32, 1,024 references or 16 MiB of SQL.
Recursive CTEs stop at 1 GiB of state, so that endless recursion ends.

## Source map

[Builder](../../query/query.go) · [SQL](../../query/sqlstmt.go) ·
[Execution](../../query/exec.go) · [Result budget](../../query/result_budget.go)
