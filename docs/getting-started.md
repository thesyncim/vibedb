# Keep a reservation across restarts

[VibeDB](../README.md) / [Documentation](README.md) / Getting started

Train 7 has two seats. Can a third customer buy one after the program
restarts? Use Go 1.27 and a writable directory. Both paths run inside
your Go process.

| Choose your path | Start here | What stays on disk |
| --- | --- | --- |
| Try three sales in one process | Run `go run ./examples/restart` from the repository root. [Compare the output](../README.md#3-keep-it-across-restarts). | The [example](../examples/restart/main.go) removes its temporary directory. |
| Run three separate processes | [Create a module](#1-create-a-go-module) in a fresh directory. | You keep the catalog and its companion files. |
| Already ran the program? | [Inspect the files](#4-look-at-the-files) or [diagnose a failure](#if-something-goes-wrong). | Keep the files together while investigating. |

## 1. Create a Go module

Start in a directory where `train-disk` does not yet exist.

```sh
mkdir train-disk && cd train-disk
go mod init example.com/train-disk
go get github.com/thesyncim/vibedb@main
```

Keep `go.mod` and `go.sum` to rebuild the revision you fetched. VibeDB
is [pre-release](status.md#build-and-data-compatibility). The storage
format can change between builds.

## 2. Open a catalog and sell one seat

Save this program as `main.go` in `train-disk`. It creates `rail.vdb` on
the first run. Each later run opens the same catalog.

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

## 3. Run it three times

Run one line at a time from `train-disk`. The program resolves `rail.vdb`
relative to the working directory. **If a write or close fails, stop and
[check the outcome](#if-something-goes-wrong) before another run.**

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

The second sale returns **one row containing zero**. The third returns
**no row**. With no seat available, `Next` returns false and the statement
changes nothing.

| Operation | Why it matters |
| --- | --- |
| `vibedb.Open("rail.vdb")` | Takes the writer lease. `db.Close()` releases it. |
| `CREATE TABLE IF NOT EXISTS` | Leaves the existing table in place. |
| `ON CONFLICT DO NOTHING` | Keeps the current count when train 7 already exists. |
| `WHERE id = ? AND seats > 0 RETURNING seats` | Checks availability and sells the seat in one statement. |
| `rows.Close()` | Releases the result before the session closes. The program reports close errors. |

## 4. Look at the files

After the program exits, list the files beside `main.go`.

```sh
ls -d rail.vdb*
```

```text
rail.vdb
rail.vdb.jobs
rail.vdb.lock
rail.vdb.tables
```

| Path | What to keep |
| --- | --- |
| `rail.vdb` | The SQL catalog maps tables to their files. |
| `rail.vdb.tables/` | Each table has a `.vjc` file and its `.vjc.rjournal` redo journal. |
| `rail.vdb.jobs` | The journal of [schema jobs](api/jobs.md), including table creation. |
| `rail.vdb.lock` | The writer coordination file. Leave it in place. |

**These paths form one database.** Stop the writer before copying or
moving them. [Back up the whole directory](operations/embedded-backup.md)
so you also catch any [additional recovery files](format.md#recovery-unit).
If the application must stay open, [save a live snapshot](design/live-snapshots.md#capture-a-live-session).

On a copy, [inspect both root headers](format.md#inspect-the-tutorial-database)
to find a checkpoint. The [Internals Manual](formats/README.md) explains
the [leaves](formats/storage-leaves.md) and [redo records](formats/wal-and-durability.md).

## If something goes wrong

| Symptom | What to do |
| --- | --- |
| `seats left: 1` every time | Check the working directory. Call `Open` with the same path each time. `OpenMemory` starts fresh. |
| `Store page file already has a writer` | Close the other process or session holding the lease. **Never delete the lock file to bypass it.** |
| `SQL catalog parent directory must already exist` | Create the directory first. `Open` creates only the catalog and its companions. |
| An error from a write or `Close` | Preserve the files. The sale may have committed. [Check the outcome](durability.md#operator-rules) before repeating it. |

To start over, choose a fresh catalog name. If you want to discard this
tutorial database, stop the writer first and remove all four paths together.

## Make it a real booking

A count alone cannot identify whose sale committed. Give each reservation
a unique ID and insert it in [the same transaction](transactions.md) as
the decrement. After a lost reply, look up that ID before selling again.

From the VibeDB repository root, run `go run ./examples/transaction` to
see [Ana keep her original ticket](../examples/transaction/main.go) when
the later train is full.

## Next steps

- [Prepare the sale once](../README.md#1-sell-the-last-seat) and [reuse the cursor](api/sql.md) for later bookings.
- [Search, rank and route](../README.md#take-the-tour) over the same tables.
- [Connect with `psql`](operations/local-cluster.md) and check a row after a cluster restart. To move existing bookings, [check the promotion requirements](design/local-promotion.md#check-before-you-move) first.
