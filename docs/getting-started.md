# Keep a reservation across restarts

[Documentation](README.md) · [Go sessions](api/sql.md) · [Run a cluster](operations/local-cluster.md)

Give train 7 two seats. Sell one each time the program starts. On the
third run, the database should remember both sales and refuse another.
You need Go 1.27 and a writable directory. There is no server to start.

## 1. Create a Go module

```sh
mkdir train-disk && cd train-disk
go mod init example.com/train-disk
go get github.com/thesyncim/vibedb@main
```

Keep `go.mod` and `go.sum` so you can build the same revision again.
The [storage format](format.md) can change during development.

## 2. Open a catalog and sell one seat

Save this program as `main.go`. The table and initial row are created
only if absent. In particular, `ON CONFLICT DO NOTHING` keeps the
remaining seat count when the program starts again.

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
	if err := sell(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func sell(ctx context.Context) (err error) {
	db, err := vibedb.Open("rail.vdb")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()

	const schema = "CREATE TABLE IF NOT EXISTS trains (id INTEGER PRIMARY KEY, seats INTEGER NOT NULL)"
	if _, err := db.Exec(ctx, schema); err != nil {
		return err
	}
	const seed = "INSERT INTO trains (id, seats) VALUES (?, ?) ON CONFLICT DO NOTHING"
	if _, err := db.Exec(ctx, seed, 7, 2); err != nil {
		return err
	}

	const reserve = `UPDATE trains SET seats = seats - 1
		WHERE id = ? AND seats > 0 RETURNING seats`
	var rows vibedb.Cursor
	if err := db.QueryInto(ctx, reserve, []any{7}, &rows); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	if !rows.Next() {
		fmt.Println("sold out")
		return nil
	}
	remaining, ok := rows.Cell(0).Int64()
	if !ok {
		return errors.New("expected an integer seat count")
	}
	fmt.Println("seats left:", remaining)
	return nil
}
```

## 3. Run three separate processes

Stay in the same directory. The working directory determines which
`rail.vdb` the program opens.

```sh
go run .
go run .
go run .
```

```text
seats left: 1
seats left: 0
sold out
```

The second sale returned a row containing zero. The third sale matched
no row, so `Next` returned false. Returning the new count in the update
also saves a separate read. In a real booking system, record the
reservation and decrement the seat count in [one transaction](transactions.md).
Give the reservation a unique ID so you can check its outcome after a
lost reply.

## 4. Find the files

`vibedb.Open` takes the catalog's writer lease. The program closes the
cursor first, then closes the session and releases the lease. After a
successful exit you can inspect the directory.

```sh
ls -ld rail.vdb*
```

The catalog is `rail.vdb`. Keep its `.lock` file, the `.tables/` directory
and the `.jobs` journal, when present, alongside it. [Inspect jobs](api/jobs.md)
through the session to see the schema changes.

| If you see… | Check this first |
| --- | --- |
| The first sale on every run | Look for a different working directory or a call to `OpenMemory`. |
| An error acquiring the lease | Check whether another process or session still owns the catalog. Leave the lock file in place. |
| An error on write or close | Preserve the files. [Reconcile the outcome](durability.md) before repeating the sale. |

For a closed database, [copy the whole set](operations/embedded-backup.md).
For a running database, [save a snapshot](design/local-promotion.md).
To try the example again without touching the old data, change the catalog
path to a fresh filename.

You can also [read both root headers](format.md#inspect-the-tutorial-database)
from a copy to see how VibeDB records checkpoint generations.

## Next steps

- [Prepare a statement once](../README.md#try-it-in-memory) for repeated bookings in one session.
- [Find a route](../README.md#add-and-change-graph-edges-with-sql) by connecting rows with foreign keys.
- [Connect through PostgreSQL](operations/local-cluster.md) and verify a row after a cluster restart.
