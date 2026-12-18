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
| Inspect or cancel ongoing work | [Jobs](jobs.md) |
| Find nearby vectors | [Cosine distance and HNSW](vectors.md) |
| Rank text by relevance | [Build a text index and use SCORE()](search.md#search-from-sql) |
| Find the fastest route and compare timetables | [SQL](sql-graph.md#find-the-fastest-route) · [Go](sql-graph.md#query-a-sealed-graph) |
| Follow edges that change with SQL writes | [Graph over tables](sql-graph.md#query-a-graph-over-tables) |
| Combine search results and graph traversal in one snapshot | [Corpus and graph](corpus.md) |
| Run a read against my own segment or snapshot | [Go query builder and SQL SELECT](query.md) |
| Control storage layout, I/O or recovery | [Storage engines](../store.md) |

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
