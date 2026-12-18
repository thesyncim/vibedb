# Examples

[Project overview](../README.md) · [Documentation](../docs/README.md)

Every example is one `main.go` you can read top to bottom. Run them from
the repository root with Go 1.27. They need no setup, finish in a second or
two once compiled and remove any files they create.

```sh
go run ./examples/tour
```

They share one small world: a city transit network, intercity trains and
the people who book them.

| Run | What it shows | Guide |
| --- | --- | --- |
| [`tour`](tour/main.go) | SQL, text search, vector similarity and graph routing over the same two tables, and a transaction that changes all of them | [Project overview](../README.md#try-it-in-a-minute) |
| [`booking`](booking/main.go) | A prepared statement that sells the last seat exactly once | [Go sessions](../docs/api/sql.md) |
| [`transaction`](transaction/main.go) | `vibedb.WithTx`: three rows change together or roll back | [Transactions](../docs/transactions.md) |
| [`restart`](restart/main.go) | A local file that remembers sales across three opens | [First database](../docs/getting-started.md) |
| [`search`](search/main.go) | A `tin` full-text index, `==>` and `SCORE()` | [Full-text search](../docs/api/search.md) |
| [`vectors`](vectors/main.go) | A `VECTOR` column, cosine distance and an HNSW index | [Vector search](../docs/api/vectors.md) |
| [`rail`](rail/main.go) | A graph over two tables that follows every `UPDATE` and `DELETE` | [Graph queries](../docs/api/sql-graph.md#query-a-graph-over-tables) |
| [`graph`](graph/main.go) | A sealed graph in Go: weighted paths, filters and a weekend timetable | [Sealed graphs](../docs/api/sql-graph.md#query-a-sealed-graph) |
| [`databasesql`](databasesql/main.go) | The standard `database/sql` pool, `Scan` and `sql.Tx` | [database/sql](../docs/api/go-sql.md) |
| [`embedded`](embedded/main.go) | The smallest program: one table, one row, typed reads | [Go sessions](../docs/api/sql.md) |

[`graph/airport.sql`](graph/airport.sql) is the weighted route example
as plain SQL. Run its statements in order on one session, or feed the
file to `psql` on a [local cluster](../docs/operations/local-cluster.md).

## Expected output

Each directory has a `main_test.go` that compares the program's output
with the text quoted in the documentation. Check all of them at once.

```sh
go test ./examples/... -count=1
```

A line of `ok` per example means the documentation still matches the
code. If you change what an example prints, update its test and every
page that quotes it.

## Where the data lives

| Example | Storage |
| --- | --- |
| `restart`, `vectors` | A file catalog in a temporary directory, removed on exit |
| `graph` | A sealed graph image held in memory |
| All others | An in-memory database, gone when the program ends |

To keep the data, pass your own path to `vibedb.Open` as the
[first database guide](../docs/getting-started.md) does.
