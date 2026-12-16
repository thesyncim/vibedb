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

	get, err := db.Prepare(ctx, "SELECT score FROM scores WHERE id = ?")
	if err != nil {
		return err
	}
	defer get.Close()

	var rows vibedb.Cursor
	if err := get.QueryInto(ctx, []any{1}, &rows); err != nil {
		return err
	}
	if rows.Next() {
		score, _ := rows.Cell(0).Int64()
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

The program prints `42`. Keep the prepared statement and cursor for the next
lookup. Close the cursor before reusing it. The prepared integer lookup
runs with **zero heap allocations after warmup** in memory and on disk.
Creating the session, preparing SQL and storing new rows can allocate.

## Choose a Go API

| Use case | Entry point |
| --- | --- |
| Private in-memory session | `db := vibedb.OpenMemory()` |
| [Persistent session](docs/getting-started.md) | `db, err := vibedb.Open("app.vdb")` |
| One-off query | `rows, err := db.Query(ctx, sql, args...)` |
| Repeated execution | `db.Prepare` then `QueryInto` or `Exec` |
| Transaction with automatic cleanup | `vibedb.WithTx(ctx, db, vibedb.TxOptions{}, fn)` |
| [Go database/sql adapter](docs/api/sql.md) | `driver.OpenPool("app.vdb")` or `driver.OpenMemory()` |
| Replicated SQL | [Start a three-node cluster](docs/operations/local-cluster.md) |

Use each session from one goroutine at a time. See [the SQL guide](docs/api/sql.md)
for memory-mode limits, connection pooling and transactions.

**Migrating from the collection API?** Change the import to
[`github.com/thesyncim/vibedb/documents`](docs/api/native.md). Existing collection
directories keep their format. The root `Open` now takes a SQL catalog filename.

VibeDB is in development. Check [compatibility](docs/status.md) before upgrading.

[Documentation](docs/README.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

## License

VibeDB has no published project license. The `LICENSE-*` files cover
[third-party code](docs/provenance.md).
