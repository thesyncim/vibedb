# Open a persistent database

[Documentation](README.md) · [Embedded SQL](api/sql.md)

Use Go 1.27 or later. Run the program twice in the same directory to
verify that the second process can read the first process’s commit.

```sh
mkdir vibedb-start && cd vibedb-start
go mod init example.com/vibedb-start
go get github.com/thesyncim/vibedb@main
```

Save this as `main.go`.

```go
package main

import (
	"context"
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
	ctx := context.Background()
	db, err := vibedb.Open("app.vdb")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()

	if _, err = db.Exec(ctx, "CREATE TABLE IF NOT EXISTS counters (id TEXT PRIMARY KEY, n INTEGER NOT NULL)"); err != nil {
		return err
	}
	if _, err = db.Exec(ctx, "INSERT INTO counters (id, n) VALUES (?, ?) ON CONFLICT DO UPDATE SET n = counters.n + EXCLUDED.n", "runs", 1); err != nil {
		return err
	}
	var rows vibedb.Cursor
	if err = db.QueryInto(ctx, "SELECT n FROM counters WHERE id = ?", []any{"runs"}, &rows); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	if !rows.Next() {
		return errors.New("missing counter")
	}
	runs, ok := rows.Cell(0).Int64()
	if !ok {
		return errors.New("expected an integer counter")
	}
	fmt.Println(runs)
	return nil
}
```

Run `go run .` twice. Expect `1`, then `2`. The catalog path is relative to
the working directory. The session holds the writer lease. Close it before copying `app.vdb`, `app.vdb.lock`
and `app.vdb.tables/` together.

For a private database that disappears on close, see the
[in-memory example](../README.md#try-it-in-memory). To share a database
across processes, [start a local cluster](operations/local-cluster.md).
