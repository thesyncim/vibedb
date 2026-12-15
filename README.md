# VibeDB

VibeDB is a database written in Go. Embed it in an application to store JSON
documents or run SQL against tables. To share data between processes, run a
cluster and connect with a PostgreSQL client.

**Development status.** APIs and file formats can change. Keep a recoverable
copy of your data and pin the revision you use. Check [compatibility](docs/status.md)
before changing builds.

## Save a document

With Go 1.27 or later, save this as `main.go` in a new directory.

```go
package main

import (
	"errors"
	"fmt"
	"log"

	"github.com/thesyncim/vibedb"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() (err error) {
	db, err := vibedb.Open("./data")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()

	users := db.Collection("users")
	created, err := users.Put("u1", []byte(`{"name":"Ada","active":true}`))
	if err != nil {
		return err
	}
	doc, found, err := users.Get("u1")
	if err != nil {
		return err
	}
	fmt.Printf("created=%t found=%t %s\n", created, found, doc)
	return nil
}
```

```sh
go mod init example.com/users
go get github.com/thesyncim/vibedb@main
go run .
go run .
```

The first run creates the key. The second opens the same directory and
replaces its value. VibeDB sorts object keys when it writes JSON.

```text
created=true found=true {"active":true,"name":"Ada"}
created=false found=true {"active":true,"name":"Ada"}
```

The [embedded tutorial](docs/getting-started.md) shows how to verify the
saved value without writing it again.

## Choose a starting point

| I want to… | Start here |
| --- | --- |
| Index a field or update several documents together | [Native Go API](docs/api/native.md) |
| Define tables and use Go connection pools | [Embedded SQL](docs/api/sql.md) |
| Rank text matches in a collection | [Full-text search](docs/api/search.md) |
| Combine search results with graph traversal | [Corpus snapshots](docs/api/corpus.md) |
| Try replication with three local processes and `psql` | [Local cluster](docs/operations/local-cluster.md) |
| Check whether a client or query works | [PostgreSQL protocol](docs/api/pgwire.md) and [SQL dialect](docs/reference/sql.md) |

A native database directory and a SQL catalog have different layouts. Choose
one before importing data. The local cluster replicates each group three
ways (RF3), but all three processes still share one host.

[Documentation](docs/README.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

## License

VibeDB has no published project license. The `LICENSE-*` files cover
[third-party code](docs/provenance.md).
