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
	"fmt"
	"log"

	"github.com/thesyncim/vibedb"
)

func main() {
	db := vibedb.OpenMemory()
	defer db.Close()

	if _, err := db.Exec("CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL)"); err != nil {
		log.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO scores (id, score) VALUES (?, ?)", 1, 42); err != nil {
		log.Fatal(err)
	}

	var score int
	if err := db.QueryRow("SELECT score FROM scores WHERE id = ?", 1).Scan(&score); err != nil {
		log.Fatal(err)
	}
	fmt.Println(score)
}
```

```sh
go mod init example.com/scores
go get github.com/thesyncim/vibedb@main
go run .
```

The program prints `42`. Each call to `OpenMemory` creates a private database.
It uses one connection, so close rows before issuing another query.

## Reuse a cursor

For repeated primary-key reads, use a [session](docs/api/sql.md#embedded-sessions).
The prepared integer lookup in `BenchmarkMemoryCursor` runs with zero heap
allocations after warmup. The same holds for a duplicate key in
`BenchmarkMemoryConflict` with `ON CONFLICT DO NOTHING`. The
`database/sql` example above allocates rows
and argument storage on each call.

## Choose a Go API

| Use case | Entry point |
| --- | --- |
| In-memory tables, joins and transactions | `db := vibedb.OpenMemory()` |
| Persistent SQL catalog and connection pool | `db, err := vibedb.Open("app.vdb")` |
| Repeated queries with caller-owned cursor storage | `s := vibedb.NewMemorySession()` or `s, err := vibedb.OpenSession(ctx, "app.vdb")` |
| Commit or roll back a group of statements | `vibedb.WithTx(ctx, db, nil, fn)` |
| Replicated SQL with automatic leader election | [Start a three-node cluster](docs/operations/local-cluster.md) |

Both pool constructors return `*sql.DB`. For views, extensions and other
catalog-backed features, use a file. See [memory mode and sessions](docs/api/sql.md)
and [the persistence tutorial](docs/getting-started.md).

**Migrating from the collection API?** Change the import to
[`github.com/thesyncim/vibedb/documents`](docs/api/native.md). Existing collection
directories keep their format. The root `Open` now takes a SQL catalog filename.

VibeDB is in development. Check [compatibility](docs/status.md) before upgrading.

[Documentation](docs/README.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

## License

VibeDB has no published project license. The `LICENSE-*` files cover
[third-party code](docs/provenance.md).
