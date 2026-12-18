# Keep a reservation across restarts

[Documentation](README.md) · [Go sessions](api/sql.md) · [Run a cluster](operations/local-cluster.md)

Train 7 has two seats. You will write a program that sells one seat each
time it starts. On the third run the database should remember both sales
and refuse another. It takes about five minutes.

You need Go 1.27 and a writable directory. There is no server to start.

**In a hurry?** From a checkout of the repository,
`go run ./examples/restart` performs the same three sales in one process.
The [source](../examples/restart/main.go) is this tutorial's program in a loop.

## 1. Create a Go module

```sh
mkdir train-disk && cd train-disk
go mod init example.com/train-disk
go get github.com/thesyncim/vibedb@main
```

Keep `go.mod` and `go.sum` so you can build the same revision again.
The [storage format](format.md) can change during development, so a
database belongs with the revision that wrote it.

## 2. Open a catalog and sell one seat

Save this program as `main.go`.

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

Four things make it safe to run again and again.

| Line | Why it matters |
| --- | --- |
| `vibedb.Open("rail.vdb")` | Creates the catalog if absent and takes its writer lease. `db.Close()` releases it. |
| `CREATE TABLE IF NOT EXISTS` | The second run finds the table and changes nothing. |
| `ON CONFLICT DO NOTHING` | The second run keeps the seat count from the first. |
| `WHERE id = ? AND seats > 0 RETURNING seats` | The check and the sale are one statement. No row comes back when the train is full. |

## 3. Run it three times

Stay in the same directory. A relative path means the working directory
decides which `rail.vdb` the program opens.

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

Three separate processes shared nothing but the files. The second sale
returned a row containing zero. The third matched no row, so `Next`
returned false and nothing was written.

## 4. Look at the files

```sh
ls -d rail.vdb*
```

```text
rail.vdb
rail.vdb.jobs
rail.vdb.lock
rail.vdb.tables
```

| Path | Contents |
| --- | --- |
| `rail.vdb` | The SQL catalog: which tables exist and where their files are |
| `rail.vdb.tables/` | One `.vjc` file per table, each with a `.vjc.rjournal` redo journal |
| `rail.vdb.jobs` | The journal of [schema jobs](api/jobs.md), such as the `CREATE TABLE` above |
| `rail.vdb.lock` | Writer coordination. Leave it in place. |

**These paths are one database.** Copy, move and back them up together,
with the program stopped. [Back up a closed database](operations/embedded-backup.md)
or [save a snapshot of a running one](design/local-promotion.md).

Curious what is inside? [Read both root headers](format.md#inspect-the-tutorial-database)
from a copy to see how each table records its checkpoints.

## If something goes wrong

| You see | Cause and fix |
| --- | --- |
| `seats left: 1` on every run | Each run opened a different database. Check the working directory, and that the program calls `Open` and not `OpenMemory`. |
| `Store page file already has a writer` | Another process or session holds the lease on `rail.vdb`. Close it. Never delete the lock file to get past this. |
| `SQL catalog parent directory must already exist` | `Open` creates the catalog but not its directory. Create the directory first. |
| An error from a write or from `Close` | Keep the files as they are. The sale may or may not have committed, so [check before repeating it](durability.md#operator-rules). |

To start over, delete all four paths together or change the catalog
path to a fresh name.

## Make it a real booking

This program only counts seats. A booking system also records who holds
each one. Decrement the count and insert the reservation in
[one transaction](transactions.md), and give the reservation a unique ID
so you can look it up after a lost reply instead of selling twice.
`go run ./examples/transaction` shows several rows that commit or roll
back as a unit.

## Next steps

- [Prepare a statement once](../README.md#1-sell-the-last-seat) and reuse it for every booking in a session.
- [Search, rank and route](../README.md#take-the-tour) over the same tables.
- [Connect with `psql`](operations/local-cluster.md) and check that a row survives a cluster restart.
