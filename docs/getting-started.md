# Get started with the embedded database

[Documentation](README.md) · [Stability](status.md)

Use two processes to check persistence. The first writes a user and exits.
The second reads the same key without calling `Put`.

## 1. Create a Go module

Use Go 1.27 or later in a writable directory. These commands resolve the
current main branch once. Keep `go.mod` and `go.sum` to reuse that revision.

```sh
mkdir vibedb-start && cd vibedb-start
go mod init example.com/vibedb-start
go get github.com/thesyncim/vibedb@main
```

## 2. Write `main.go`

```go
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"

	"github.com/thesyncim/vibedb"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() (err error) {
	seed := flag.Bool("seed", false, "write sample documents")
	flag.Parse()

	db, err := vibedb.Open("./data")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()

	users := db.Collection("users")
	if *seed {
		if _, err := users.Put("u1", []byte(`{"name":"Ada","active":true}`)); err != nil {
			return err
		}
	}

	doc, found, err := users.Get("u1")
	if err != nil {
		return err
	}
	fmt.Printf("found=%t document=%s\n", found, doc)
	return nil
}
```

## 3. Run and verify reopen

Run both commands from the same directory.

```sh
go run . -seed
go run .
```

Both runs should print the same line.

```text
found=true document={"active":true,"name":"Ada"}
```

The keys appear in alphabetical order because VibeDB stores
[canonical JSON](data-model.md#canonical-json). If the second run prints
`found=false`, check the working directory. The path `./data` is relative
to the process that opens it.

## Inspect the saved data

Run `ls data`. The file `c-7573657273.vjc` contains pages for `users`
(the name is hex encoded). Keep the recovery journal and other files
together when you [copy the database](operations/embedded-backup.md).

The example uses [durable writes](durability.md) and returns close errors.
For a long-running service, release transactions and query handles before
closing. If `db.CloseCompleted()` is false, finish releasing handles and
retry `Close`. A completed close can still report a persistence error.

## Next steps

- [Native API](api/native.md) — exact indexes, queries, transactions, lifecycle
- [Full-text search](api/search.md) — `tin` indexes and BM25 ranking
- [SQL API](api/sql.md) and [PostgreSQL wire](api/pgwire.md)
- [Local RF3 cluster](operations/local-cluster.md) — run a 3-node replicated cluster

## Source map

- [vibedb.go](../vibedb.go) · [internal/collectionname/collectionname.go](../internal/collectionname/collectionname.go)
- [vibedb_test.go](../vibedb_test.go) · [vibedb_lifecycle_internal_test.go](../vibedb_lifecycle_internal_test.go)
