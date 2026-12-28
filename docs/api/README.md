# API guides

[VibeDB](../../README.md) / [Documentation](../README.md) / API guides

VibeDB exposes a small set of client interfaces tailored to different deployment and concurrency models. A native Go session ([`vibedb.DB`](../../vibedb.go)) serves a single caller with at most one open result at a time and works identically in memory, over a local file catalog, or across an authenticated TCP connection. Applications that share connections across goroutines use the `database/sql` driver, while external tools and non-Go clients connect through the PostgreSQL v3 wire protocol.

| Use case | Interface | Caller responsibilities |
| --- | --- | --- |
| Embedded Go | [Native sessions](sql.md#one-api-for-three-deployments) | Close the cursor before issuing the next request. Close the session when finished. |
| Remote Go | [Native TCP](native-tcp.md) · [Frame format](../reference/native-wire.md) | Authenticate the stream. Handle [lost replies](native-tcp.md#handle-a-lost-reply). |
| Connection pool or ORM | [`database/sql`](go-sql.md) · [Bun](go-sql.md#bun-orm) | Close rows promptly. Run every statement in a transaction on the same `*sql.Tx`. |
| `psql`, pgx, lib/pq or JDBC | [PostgreSQL v3](pgwire.md) | Check [SQL compatibility](../status.md#postgresql-compatibility). Keep session state on one connection. |
| Application-owned segment or snapshot | [Query builder or SQL](query.md) | Manage the [input snapshot and working memory](query.md#sources-and-ownership). |
| Storage layout, I/O or recovery | [Storage engines](../store.md) | Manage storage handles. See the [Internals Manual](../formats/README.md) for layouts. |

## Conditional update in Go

The [in-memory example](../../examples/booking/main.go) executes the same [prepared update](../../README.md#1-sell-the-last-seat) twice against a single row. Because the statement decrements `trains.seats` only when `seats > 0`, the first execution updates the row and returns the new count through `RETURNING`, whereas the second execution matches no rows.

Run the example from the repository root with Go 1.27:

```sh
go run ./examples/booking
```

The [example test](../../examples/booking/main_test.go) pins the following output:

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

For stored procedures that export multiple cursors, see [reading multiple result sets](result-sets.md). To inspect or cancel long-running operations from another session, see [jobs](jobs.md).

## Moving between interfaces

- **Buffer lifetime.** Native cursors borrow memory from the session, so callers must copy strings and byte slices before advancing or closing the cursor. Likewise, copy low-level `query` results before the next execution reuses their buffers.
- **Statement support.** Embedded and replicated deployments support different write forms; compare [embedded capabilities](../capabilities.md) with [distributed feature state](../distributed-feature-state.md), and [test the SQL workload](../compatibility/sql-workload.md) through the target driver.
- **Missing values.** SQL `NULL` matches both absent fields and explicit JSON `null`. Use `IS MISSING` in SQL or `query.Exists` in the query builder when presence must be distinguished from a stored `null`; see the [data model](../data-model.md).
- **Retries.** A write can commit on the server before a client loses the reply. Review the [protocol semantics](../reference/protocols.md) and [retry rules](../design/exactly-once-writes.md) before enabling automatic retries.
