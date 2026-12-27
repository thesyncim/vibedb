# Examples

[VibeDB](../README.md) / [Documentation](../docs/README.md) / Examples

What changes when the metro closes for repairs? From the repository
root with Go 1.27, run the [tour](tour/main.go). It creates two tables
in memory and needs no server or input files.

```sh
go run ./examples/tour
```

Compare [the full output](../README.md#try-it-in-a-minute) with your run.
The route changes inside the transaction, returns to the original path
on rollback and changes again on commit. Search now finds the closed stop.

## Choose a program

Each command runs one `main.go`. Follow the command link to its source.

| Go sessions and bookings | What to check | Guide |
| --- | --- | --- |
| [`go run ./examples/embedded`](embedded/main.go) | Read one row as typed Go values in the smallest program. | [Go sessions](../docs/api/sql.md) |
| [`go run ./examples/booking`](booking/main.go) | Ana takes the last seat. Sam gets no row. | [Prepared statements](../docs/api/sql.md#prepare-a-statement) |
| [`go run ./examples/transaction`](transaction/main.go) | Ana keeps her old ticket until the new seat is available. | [Transactions](../docs/transactions.md) |
| [`go run ./examples/restart`](restart/main.go) | The seat count survives closing and reopening a file. | [First database](../docs/getting-started.md) |
| [`go run ./examples/databasesql`](databasesql/main.go) | The pool returns one booking after a failed sale rolls back. | [`database/sql`](../docs/api/go-sql.md) |

| Find a station or route | What to check | Guide |
| --- | --- | --- |
| [`go run ./examples/tour`](tour/main.go) | Join departures, rank text and vectors, then route to search hits. | [Tour and output](../README.md#try-it-in-a-minute) |
| [`go run ./examples/search`](search/main.go) | `==>` matches station guides. `SCORE()` changes when Market opens a lounge. | [Text indexes](../docs/api/search.md) |
| [`go run ./examples/vectors`](vectors/main.go) | Cosine distance ranks the same stops after reopening an HNSW index. | [Vector search](../docs/api/vectors.md) |
| [`go run ./examples/rail`](rail/main.go) | A live graph follows service updates and deletions. | [Graphs over tables](../docs/api/sql-graph.md#query-a-graph-over-tables) |
| [`go run ./examples/graph`](graph/main.go) | Compare weighted paths and weekend filters on a sealed image. | [Sealed graphs](../docs/api/sql-graph.md#query-a-sealed-graph) |

### Run the airport trip with psql

Use the [RF3 quickstart](../README.md#three-node-rf3-cluster) with
a fresh [local cluster](../docs/operations/local-cluster.md).
Run [`graph/airport.sql`](graph/airport.sql) in order on
one connection with autocommit. The temporary graph belongs to that
session. During repairs the metro-only trip returns SQL `NULL`, which
`psql` displays as a blank line by default.

## Expected output

Each Go program has a `main_test.go` that compares its output with
pinned text, as in the [tour test](tour/main_test.go). Check all programs
from the repository root.

```sh
go test ./examples/... -count=1
```

Look for `ok` for every package. If a program's output changes, update
its test and [every page that quotes it](../docs/STYLE.md#quote-example-output-exactly).

## Where the data lives

| Go programs | Storage |
| --- | --- |
| `restart`, `vectors` | Temporary file catalog, removed on exit |
| `graph` | Sealed graph image in memory |
| All other Go examples | In-memory SQL, discarded at close |

To keep the files, [open your own catalog](../docs/getting-started.md).
To inspect a copy, start with [Format 0](../docs/format.md#inspect-the-tutorial-database)
and the [Internals Manual](../docs/formats/README.md).
