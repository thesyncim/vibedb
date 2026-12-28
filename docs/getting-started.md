# Getting started with an embedded file catalog

[VibeDB](../README.md) / [Documentation](README.md) / Getting started

`vibedb.Open` creates or reopens a file catalog in the application
process. This example uses a conditional `UPDATE ... RETURNING` to
decrement a persistent counter. Each run opens the same catalog in a
new process.

Use Go 1.27 and a writable directory. For a single-process test, run
`go run ./examples/restart` from the repository root. The [example](../examples/restart/main.go)
removes its temporary directory on exit. [Expected output](../README.md#3-keep-it-across-restarts)

## 1. Create a Go module

Start in an empty directory.

```sh
mkdir train-disk && cd train-disk
go mod init example.com/train-disk
go get github.com/thesyncim/vibedb@main
```

Keep `go.mod` and `go.sum` to reproduce the selected revision.
VibeDB is [pre-release](status.md#build-and-data-compatibility).
The storage format can change between builds.

## 2. Open the catalog and update a row

Save the program as `main.go` in the module directory. The first run
creates `rail.vdb` and inserts a row with an initial count of two.
Later runs preserve the current value with `ON CONFLICT DO NOTHING`.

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

`vibedb.Open` acquires the catalog's writer lease. `QueryInto` writes
the result into a caller-owned `Cursor`. The deferred calls close the
cursor before the session and propagate errors from both operations.
Closing the session releases the lease.

## 3. Verify persistence across processes

Run each command separately from the module directory. The catalog
path is relative to the working directory. **Stop on any write or close
error.** [Resolve the outcome](#if-something-goes-wrong) before the next
invocation.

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

| Run | Matched rows | Result |
| --- | --- | --- |
| 1 | 1 | The update decrements the stored value from 2 to 1. |
| 2 | 1 | `RETURNING` produces one row containing 0. |
| 3 | 0 | The predicate fails. `Next()` returns false. The stored value remains 0. |

The predicate and decrement execute atomically. An empty result means
the statement changed no rows.

<a id="4-look-at-the-files"></a>

## 4. Inspect the catalog files

List the files beside `main.go` after the program exits.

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
| `rail.vdb` | SQL catalog mapping tables to storage files |
| `rail.vdb.tables/` | Table files (`.vjc`) and their redo journals (`.vjc.rjournal`) |
| `rail.vdb.jobs` | [Schema job journal](api/jobs.md), including table creation |
| `rail.vdb.lock` | Writer coordination file |

**Stop the writer before copying or moving the files.**
[Back up the entire directory](operations/embedded-backup.md) to include
any [additional recovery files](format.md#recovery-unit). For an open
database, [capture a live snapshot](design/live-snapshots.md#capture-a-live-session).

On a copy, [inspect the two root headers](format.md#inspect-the-tutorial-database)
to identify checkpoint generations. The [Internals Manual](formats/README.md)
specifies the [storage leaves](formats/storage-leaves.md) and
[redo records](formats/wal-and-durability.md).

<a id="if-something-goes-wrong"></a>

## Troubleshooting

| Symptom | Action |
| --- | --- |
| The first result repeats on every run | Verify the working directory and catalog path. `OpenMemory` creates a new database on each call. |
| `Store page file already has a writer` | Close the session or process holding the lease. **Never delete the lock file to bypass the lease.** |
| `SQL catalog parent directory must already exist` | Create the parent directory before calling `Open`. |
| A write or `Close` returns an error | Preserve the files. The write may have committed. [Check durable state](durability.md#operator-rules) before retrying. |

Use a fresh catalog name to reset the example. Stop the writer before
removing the example catalog and all its companion files.

## Retry safety

The counter alone cannot identify a committed request. For retryable
operations, insert a unique request ID in the [same transaction](transactions.md)
as the decrement. Look up that ID after a lost reply. Reuse it on retry
to prevent a duplicate update.

Run `go run ./examples/transaction` from the VibeDB repository root.
The [transaction example](../examples/transaction/main.go) rolls back
earlier writes when a conditional update matches no rows.

## Next steps

- [Prepare a conditional update](../README.md#1-sell-the-last-seat) and [reuse the cursor](api/sql.md).
- [Run search and graph queries](../README.md#take-the-tour) over relational tables.
- [Connect to RF3 with `psql`](operations/local-cluster.md) and verify persistence after restart.
- [Check promotion requirements](design/local-promotion.md#check-before-you-move) before migrating a local catalog.
