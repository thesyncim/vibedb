# Example programs

[VibeDB](../README.md) / [Documentation](../docs/README.md) / Examples

Run the Go examples below from the repository root with Go 1.27. Each
program creates its own data and requires no external server.

```sh
go run ./examples/tour
```

The [multi-model example](tour/main.go) executes a join, BM25 ranking,
an exact vector scan, and weighted graph traversals. Its
[expected output](../README.md#try-it-in-a-minute) shows the shortest
path inside a transaction, after `ROLLBACK`, and after `COMMIT`.

## Change a recommendation policy live

```sh
go run ./examples/extensions
```

[The example](extensions/main.go) combines vector similarity, time decay,
redaction and a typed SQL scoring rule. It keeps the query prepared,
replaces the rule and runs it again. The final query counts distinct
followers of two accounts while a new edge is pending.

```text
Discovery feed   80% similarity
  Atlas  0.850  a***@example.com
  Nova   0.680  n***@example.com
Breaking news    80% freshness
  Nova   0.920  n***@example.com
  Atlas  0.400  a***@example.com
Shared readers   1 committed  →  2 in transaction  →  1 after rollback
```

See [Extending SQL](../docs/api/sql.md#extending-sql) for registration,
execution limits and graph visibility.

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
| [`go run ./examples/tour`](tour/main.go) | Relational, text, vector, and graph queries on two tables | [Expected output](../README.md#try-it-in-a-minute) |
| [`go run ./examples/search`](search/main.go) | `==>` matching and `SCORE()` ranking before and after an update | [Text indexes](../docs/api/search.md) |
| [`go run ./examples/vectors`](vectors/main.go) | Cosine distance, filtering, and HNSW persistence | [Vector search](../docs/api/vectors.md) |
| [`go run ./examples/rail`](rail/main.go) | Prepared traversal after an edge update and a delete | [Live graphs](../docs/api/sql-graph.md#query-a-graph-over-tables) |
| [`go run ./examples/graph`](graph/main.go) | Weighted shortest paths and edge filters on a sealed image | [Sealed graphs](../docs/api/sql-graph.md#query-a-sealed-graph) |

### Replicated graph queries with psql

Use the [RF3 quickstart](../README.md#three-node-rf3-cluster) against a
fresh [local cluster](../docs/operations/local-cluster.md) and run
[`graph/airport.sql`](graph/airport.sql) in order on a single connection
with autocommit enabled. Because the temporary graphs belong to that
session, running the script in an interactive session lets you follow
up with additional queries. After the first update, the filtered
traversal returns SQL `NULL`, which `psql` prints as a blank line by
default.

## Expected output

Each package's `main_test.go` asserts that its program output matches a
pinned transcript (the [multi-model test](tour/main_test.go) checks
both transaction outcomes). Run all example tests from the repository
root:

```sh
go test ./examples/... -count=1
```

Every package must report `ok`. Whenever an example's output changes,
update the test together with
[every page that quotes it](../docs/STYLE.md#quote-example-output-exactly).

## Storage lifetime

| Programs | Storage |
| --- | --- |
| `restart`, `vectors` | Temporary file catalog removed on exit |
| `graph` | Sealed graph image in memory |
| Other Go examples | Private in-memory SQL session discarded at close |

To retain catalog files on disk, follow the
[persistent catalog example](../docs/getting-started.md). You can
inspect a closed copy with the
[Format 0 reader](../docs/format.md#inspect-the-tutorial-database) and
the [Internals Manual](../docs/formats/README.md).
