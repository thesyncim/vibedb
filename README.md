# VibeDB

VibeDB is a Go database for embedded applications and replicated SQL
clusters. Run queries in memory, persist tables in a local catalog, or
connect to a cluster with a PostgreSQL client. The engine also supports
[full-text search](docs/api/search.md), [vectors](docs/reference/sql.md)
and [graph traversal](docs/api/corpus.md).

## Try it in memory

With Go 1.27 or later, save this as `main.go` in a new directory.

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/thesyncim/vibedb"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx := context.Background()
	db := vibedb.OpenMemory()
	defer db.Close()

	if _, err := db.Exec(ctx, "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL)"); err != nil {
		return err
	}
	if _, err := db.Exec(ctx, "INSERT INTO scores (id, score) VALUES (?, ?)", 1, 42); err != nil {
		return err
	}

	var rows vibedb.Cursor
	const lookup = "SELECT score FROM scores WHERE id = ?"
	if err := db.QueryInto(ctx, lookup, []any{1}, &rows); err != nil {
		return err
	}
	if rows.Next() {
		score, ok := rows.Cell(0).Int64()
		if !ok {
			rows.Close()
			return fmt.Errorf("expected an integer score")
		}
		fmt.Println(score)
	}
	return rows.Close()
}
```

```sh
go mod init example.com/scores
go get github.com/thesyncim/vibedb@main
go run .
```

The program prints `42`. Close the cursor before reusing it. This integer
lookup runs with **zero heap allocations after warmup** in both memory and
file sessions. Opening a database, compiling new SQL and inserting rows can
allocate. [Measure the Go APIs](docs/benchmarks/README.md#embedded-sql-allocations).

## Write rows and query graphs

For repeated inserts, name the columns once and pass Go values in that order.
The [embedded example](examples/embedded/main.go) creates a table with three
columns and prints `blue 42`.

```go
insert, err := db.PrepareInsert(ctx, "scores", "id", "score", "team")
if err != nil {
    return err
}
defer insert.Close()
_, err = insert.Exec(ctx, []any{1, 42, "blue"})
return err
```

[Bind a graph](docs/api/sql.md#graph-queries) to use the same SQL against
an in-process view or a set of remote graph shards.

```sql
SELECT graph_distance(0, 7), graph_reachable(7, 0);
```

[JSON columns](docs/data-model.md) are optional. Use them for nested fields
that vary between rows.

## Choose a Go API

| Use case | Entry point |
| --- | --- |
| Private in-memory session | `db := vibedb.OpenMemory()` |
| [Persistent session](docs/getting-started.md) | `db, err := vibedb.Open("app.vdb")` |
| Caller-owned cursor | `db.QueryInto(ctx, sql, args, &rows)` |
| New cursor per call | `rows, err := db.Query(ctx, sql, args...)` |
| Reuse several statements | `db.Prepare` then `QueryInto` or `Exec` |
| Transaction with automatic cleanup | `vibedb.WithTx(ctx, db, vibedb.TxOptions{}, fn)` |
| [Go database/sql adapter](docs/api/sql.md) | `driver.OpenPool("app.vdb")` or `driver.OpenMemory()` |
| Replicated SQL | [Start a three-node cluster](docs/operations/local-cluster.md) |

Use each session from one goroutine at a time. See [the SQL guide](docs/api/sql.md)
for memory-mode limits, connection pooling and transactions.

Upgrading from the earlier Go API? The root `Open` takes a SQL catalog
filename. For existing keyed document directories, use the
[`documents` package](docs/api/native.md). Open a table with `db.Table("users")`
or `tx.Table("users")`. The directory format is unchanged.

VibeDB is in development. Check [compatibility](docs/status.md) before upgrading.

[Documentation](docs/README.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

## License

VibeDB has no published project license. The `LICENSE-*` files cover
[third-party code](docs/provenance.md).
