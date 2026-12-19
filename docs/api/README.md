# Choose an API

[Documentation](../README.md) · [Compatibility](../status.md)

Start with [`vibedb.DB`](sql.md). Your code takes a session, prepares a
statement and reads rows through a cursor. The code that opens the session
decides where the data lives.

| I want to… | Start here |
| --- | --- |
| Write rows and reuse queries in Go | [Native sessions](sql.md#one-api-for-three-deployments) |
| Connect a Go service to another process | [Native TCP with TLS](native-tcp.md) · [Frame format](../reference/native-wire.md) |
| Use an existing connection pool or ORM | [database/sql](go-sql.md) · [Bun](go-sql.md#bun-orm) |
| Connect psql, pgx, lib/pq or JDBC | [PostgreSQL endpoint](pgwire.md) |
| Read several result sets from one procedure call | [Result sets in Go](result-sets.md) |
| Inspect or cancel ongoing work | [Jobs](jobs.md) |
| Find nearby vectors | [Cosine distance and HNSW](vectors.md) |
| Rank text by relevance | [Build a text index and use SCORE()](search.md#search-from-sql) |
| Find the fastest route, compare timetables, or follow edges that change with SQL writes | Graph queries: [from SQL](sql-graph.md#find-the-fastest-route) · [from Go](sql-graph.md#query-a-sealed-graph) · [over tables](sql-graph.md#query-a-graph-over-tables) |
| Combine search results and graph traversal in one snapshot | [Corpus and graph](corpus.md) |
| Run a read against my own segment or snapshot | [Go query builder and SQL SELECT](query.md) |
| Control storage layout, I/O or recovery | [Storage engines](../store.md) |

## Start from a program that runs

Each row pairs runnable [examples](../../examples/README.md) with the
guide that explains them. Run one from the repository root, for example
`go run ./examples/embedded`.

| Example | Guide |
| --- | --- |
| [`embedded`](../../examples/embedded/main.go), [`booking`](../../examples/booking/main.go) | [Native sessions](sql.md) |
| [`transaction`](../../examples/transaction/main.go) | [Transactions](../transactions.md) |
| [`databasesql`](../../examples/databasesql/main.go) | [database/sql](go-sql.md) |
| [`search`](../../examples/search/main.go) | [Full-text search](search.md) |
| [`vectors`](../../examples/vectors/main.go) | [Vector search](vectors.md) |
| [`rail`](../../examples/rail/main.go), [`graph`](../../examples/graph/main.go) | [Graph queries](sql-graph.md) |

`go test ./examples/... -count=1` compares every program's output with
its expected text.

## Moving between interfaces

A native session serves one caller and one open result at a time. Close
the result before the next request. A Go SQL pool manages connections for
you. A low-level query leaves the lifetime of the input snapshot and
working memory in your hands.

Check three things when moving an application to a new interface.

1. Does it run the [statements you use](../capabilities.md)? A PostgreSQL
   client can connect successfully and still use unsupported SQL.
2. Does it preserve the [values you need](../data-model.md)? SQL NULL can
   represent an absent field or JSON null. Use `IS MISSING` for absence
   or `query.Exists` for presence.
3. How will you handle a lost reply? Read the [protocol guide](../reference/protocols.md)
   and [write retry rules](../design/exactly-once-writes.md) before enabling retries.
