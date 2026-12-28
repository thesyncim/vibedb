# API guides

[VibeDB](../../README.md) / [Documentation](../README.md) / API guides

A native Go session serves one caller and one open result at a time.
Open the session in memory, on a local file or over an authenticated
connection. Pass [`vibedb.DB`](../../vibedb.go) to application code.
Use `database/sql` to share a pool across callers.

| Use case | Interface | Caller responsibilities |
| --- | --- | --- |
| Embedded Go | [Native sessions](sql.md#one-api-for-three-deployments) | Close the cursor before issuing the next request. Close the session when finished. |
| Remote Go | [Native TCP](native-tcp.md) · [Frame format](../reference/native-wire.md) | Authenticate the stream. Handle [lost replies](native-tcp.md#handle-a-lost-reply). |
| Connection pool or ORM | [`database/sql`](go-sql.md) · [Bun](go-sql.md#bun-orm) | Close rows promptly. Run every statement in a transaction on the same `*sql.Tx`. |
| `psql`, pgx, lib/pq or JDBC | [PostgreSQL v3](pgwire.md) | Check [SQL compatibility](../status.md#postgresql-compatibility). Keep session state on one connection. |
| Application-owned segment or snapshot | [Query builder or SQL](query.md) | Manage the [input snapshot and working memory](query.md#sources-and-ownership). |
| Storage layout, I/O or recovery | [Storage engines](../store.md) | Manage storage handles. See the [Internals Manual](../formats/README.md) for layouts. |

## Conditional update in Go

The [in-memory example](../../examples/booking/main.go) executes the same
[prepared update](../../README.md#1-sell-the-last-seat) twice. The statement
decrements `trains.seats` only when `seats > 0`. The first execution
returns the new value through `RETURNING`. The second matches no rows.

Run from the repository root with Go 1.27.

```sh
go run ./examples/booking
```

The [example test](../../examples/booking/main_test.go) checks this output.

```text
Train 7 has 1 seat left.
Ana books a seat: confirmed, 0 left
Sam books a seat: sold out
```

## Example programs

| Operation | Program | Guide |
| --- | --- | --- |
| Insert a row and read typed cells | [`embedded`](../../examples/embedded/main.go) | [Go sessions](sql.md) |
| Reopen a catalog after a write | [`restart`](../../examples/restart/main.go) | [File catalog](../getting-started.md) |
| Commit related writes atomically | [`transaction`](../../examples/transaction/main.go) | [Transactions](../transactions.md) |
| Scan rows through a pool | [`databasesql`](../../examples/databasesql/main.go) | [`database/sql`](go-sql.md) |
| Rank text matches | [`search`](../../examples/search/main.go) | [Text matching and `SCORE()`](search.md#search-from-sql) |
| Find nearest neighbors | [`vectors`](../../examples/vectors/main.go) | [Cosine distance and HNSW](vectors.md) |
| Query a graph after edge updates | [`rail`](../../examples/rail/main.go) | [Live table graphs](sql-graph.md#query-a-graph-over-tables) |
| Compare paths across snapshots | [`graph`](../../examples/graph/main.go) | [Sealed graphs in Go](sql-graph.md#query-a-sealed-graph) |
| Compute paths to search results | [`tour`](../../examples/tour/main.go) | [Weighted paths](sql-graph.md#find-the-fastest-route) · [Corpus snapshots](corpus.md) |

Run `go test ./examples/... -count=1` to [verify all example outputs](../../examples/README.md#expected-output).

A procedure can return [multiple result sets](result-sets.md) as separate
cursors. Use [jobs](jobs.md) to inspect or cancel work from another session.

## Moving between interfaces

- **Buffer lifetime.** Copy borrowed strings and bytes before advancing or
  closing a native cursor. Copy low-level query results before the next
  execution reuses their buffers.
- **Statement support.** Compare [embedded writes](../capabilities.md)
  with [cluster support](../distributed-feature-state.md).
  [Test the SQL](../compatibility/sql-workload.md) through the target driver.
- **Missing values.** SQL `NULL` can represent an absent field or JSON
  null. Use `IS MISSING` for absence and `query.Exists` for presence.
  See the [data model](../data-model.md).
- **Retries.** A write can commit before the client loses the reply.
  Check the [protocol](../reference/protocols.md) and its
  [retry rules](../design/exactly-once-writes.md) before enabling automatic retries.
