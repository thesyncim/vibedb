# Choose an API

[VibeDB](../../README.md) / [Documentation](../README.md) / API guides

Who owns the session and its results? For a Go booking service, start
with [`vibedb.DB`](../../vibedb.go). Pass the session to your booking
code and choose where the data lives when you open it.

| Choose your path | Start here | What you manage |
| --- | --- | --- |
| Embed in Go | [Native sessions](sql.md#one-api-for-three-deployments) | Open memory or a file. Close each cursor before the next request. |
| Connect two Go processes | [Native TCP](native-tcp.md) · [Frame format](../reference/native-wire.md) | Provide an authenticated stream and handle [lost replies](native-tcp.md#handle-a-lost-reply). |
| Share a pool or use an ORM | [`database/sql`](go-sql.md) · [Bun](go-sql.md#bun-orm) | Close rows promptly. Use the same `*sql.Tx` for the whole booking. |
| Connect `psql`, pgx, lib/pq or JDBC | [PostgreSQL v3](pgwire.md) | Check [SQL compatibility](../status.md#postgresql-compatibility) and keep session state on one connection. |
| Read your own segment or snapshot | [Query builder or SQL](query.md) | Own the [input snapshot and working memory](query.md#sources-and-ownership). |
| Control layout, I/O or recovery | [Storage engines](../store.md) | Manage storage handles and check the [Internals Manual](../formats/README.md) for layouts. |

## Start from a program that runs

Can two passengers buy the last seat? From the repository root with
Go 1.27, run the [in-memory booking](../../examples/booking/main.go).

```sh
go run ./examples/booking
```

```text
Train 7 has 1 seat left.
Ana books a seat: confirmed, 0 left
Sam books a seat: sold out
```

The [prepared update](../../README.md#1-sell-the-last-seat) checks the
seat count and decrements it in one statement. The [test](../../examples/booking/main_test.go)
checks the printed result.

| Next task | Program | Guide |
| --- | --- | --- |
| Insert a row and read typed cells | [`embedded`](../../examples/embedded/main.go) | [Go sessions](sql.md) |
| Keep a sale across restarts | [`restart`](../../examples/restart/main.go) | [File catalog](../getting-started.md) |
| Rebook a ticket atomically | [`transaction`](../../examples/transaction/main.go) | [Transactions](../transactions.md) |
| Scan departures through a pool | [`databasesql`](../../examples/databasesql/main.go) | [`database/sql`](go-sql.md) |
| Rank station guides | [`search`](../../examples/search/main.go) | [Text matching and `SCORE()`](search.md#search-from-sql) |
| Find nearby vectors | [`vectors`](../../examples/vectors/main.go) | [Cosine distance and HNSW](vectors.md) |
| Follow changing edges | [`rail`](../../examples/rail/main.go) | [Live table graphs](sql-graph.md#query-a-graph-over-tables) |
| Compare timetables | [`graph`](../../examples/graph/main.go) | [Sealed graphs in Go](sql-graph.md#query-a-sealed-graph) |
| Route to search hits | [`tour`](../../examples/tour/main.go) | [Weighted paths](sql-graph.md#find-the-fastest-route) · [Corpus snapshots](corpus.md) |

Use [multiple result sets](result-sets.md) to read several cursors from
one procedure call. Use [jobs](jobs.md) to inspect or cancel work from
another session. [Check all example outputs](../../examples/README.md#expected-output)
with `go test ./examples/... -count=1`.

## Moving between interfaces

1. **Check ownership.** A native session serves one caller and one open
   result at a time. A pool manages connections. A low-level query can
   reuse its buffers on the next run, so copy anything you need to keep.
2. **Check statements.** Compare [embedded writes](../capabilities.md)
   with [cluster support](../distributed-feature-state.md). [Test your SQL](../compatibility/sql-workload.md)
   through the intended driver.
3. **Check values.** SQL `NULL` can represent an absent field or JSON
   null. Use `IS MISSING` for absence or `query.Exists` for presence.
   See the [data model](../data-model.md).
4. **Check retries.** A lost reply can follow a commit. Match the
   [protocol](../reference/protocols.md) to its [retry rules](../design/exactly-once-writes.md)
   before enabling automatic retries.
