# Example programs

[VibeDB](../README.md) / [Documentation](../docs/README.md) / Examples

Run the Go programs from the repository root with Go 1.27.
Each program creates its own data. No external server is required.

```sh
go run ./examples/tour
```

The [multi-model example](tour/main.go) runs a join, BM25 ranking,
an exact vector scan and weighted graph traversals. Its
[expected output](../README.md#try-it-in-a-minute) includes the path
inside a transaction, after rollback and after commit.

## Sessions and transactions

| Command and source | Operation | Guide |
| --- | --- | --- |
| [`go run ./examples/embedded`](embedded/main.go) | Prepared insert and typed reads from a caller-owned cursor | [Go sessions](../docs/api/sql.md) |
| [`go run ./examples/booking`](booking/main.go) | Conditional `UPDATE ... RETURNING` with one matching row followed by zero matches | [Prepared statements](../docs/api/sql.md#prepare-a-statement) |
| [`go run ./examples/transaction`](transaction/main.go) | Rollback on a failed precondition and atomic commit across three rows | [Transactions](../docs/transactions.md) |
| [`go run ./examples/restart`](restart/main.go) | Persistent counter across three opens of a file catalog | [File catalog](../docs/getting-started.md) |
| [`go run ./examples/databasesql`](databasesql/main.go) | Pooled queries and rollback of an insert after a failed update | [`database/sql`](../docs/api/go-sql.md) |

## Search and graphs

| Command and source | Operation | Guide |
| --- | --- | --- |
| [`go run ./examples/tour`](tour/main.go) | Relational, text, vector and graph queries on two tables | [Expected output](../README.md#try-it-in-a-minute) |
| [`go run ./examples/search`](search/main.go) | `==>` matching and `SCORE()` ranking before and after an update | [Text indexes](../docs/api/search.md) |
| [`go run ./examples/vectors`](vectors/main.go) | Cosine distance, filtering and HNSW persistence | [Vector search](../docs/api/vectors.md) |
| [`go run ./examples/rail`](rail/main.go) | Prepared traversal after an edge update and a delete | [Live graphs](../docs/api/sql-graph.md#query-a-graph-over-tables) |
| [`go run ./examples/graph`](graph/main.go) | Weighted shortest paths and edge filters on a sealed image | [Sealed graphs](../docs/api/sql-graph.md#query-a-sealed-graph) |

### Replicated graph queries with psql

Use the [RF3 quickstart](../README.md#three-node-rf3-cluster) with a
fresh [local cluster](../docs/operations/local-cluster.md). Run
[`graph/airport.sql`](graph/airport.sql) in order on one connection with
autocommit enabled. The temporary graphs belong to that session.
After the first update, the filtered traversal returns SQL `NULL`.
By default, `psql` prints a blank line for this result.

## Expected output

Each `main_test.go` compares the program's output with a pinned
transcript. The [multi-model test](tour/main_test.go) includes results
for both transaction outcomes. Run all example tests from the repository
root.

```sh
go test ./examples/... -count=1
```

Each package must report `ok`. When output changes, update the test and
[every page that quotes it](../docs/STYLE.md#quote-example-output-exactly).

## Storage lifetime

| Programs | Storage |
| --- | --- |
| `restart`, `vectors` | Temporary file catalog removed on exit |
| `graph` | Sealed graph image in memory |
| Other Go examples | Private in-memory SQL session discarded at close |

Use the [persistent catalog example](../docs/getting-started.md) to
retain the files. Inspect a copy with the [Format 0 reader](../docs/format.md#inspect-the-tutorial-database)
and the [Internals Manual](../docs/formats/README.md).
