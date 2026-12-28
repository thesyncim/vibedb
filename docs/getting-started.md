# Getting started with an embedded file catalog

[VibeDB](../README.md) / [Documentation](README.md) / Getting started

`vibedb.Open` creates or reopens a file-backed catalog inside the
application process. The example below uses a conditional
`UPDATE ... RETURNING` statement to decrement a persistent counter
across separate process invocations against the same catalog.

Prerequisites are Go 1.27 and a writable directory. For a
single-process check without creating a module, run
`go run ./examples/restart` from the repository root; the
[example](../examples/restart/main.go) deletes its temporary directory
on exit. [Expected output](../README.md#3-keep-it-across-restarts)

## 1. Create a Go module

Start in an empty directory:

```sh
mkdir train-disk && cd train-disk
go mod init example.com/train-disk
go get github.com/thesyncim/vibedb@main
```

Keep `go.mod` and `go.sum` so you can reproduce the selected revision.
Because VibeDB is [pre-release](status.md#build-and-data-compatibility),
the on-disk format can change between builds.

## 2. Open the catalog and update a row

Save the following program as `main.go` in the module directory. The
first run creates `rail.vdb` and inserts one row into `trains` with an
initial `seats` value of `2`; subsequent runs leave the existing value
untouched via `ON CONFLICT DO NOTHING`.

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

`vibedb.Open` acquires the catalog's exclusive writer lease, and
`QueryInto` writes results into the caller-owned `Cursor`. The deferred
calls close the cursor before the session, joining any errors from both
operations, and closing the session releases the writer lease.

## 3. Verify persistence across processes

Run each invocation separately from the module directory; the catalog
path is resolved relative to the current working directory. **Stop on
any write or close error** and
[resolve the outcome](#if-something-goes-wrong) before invoking the
program again.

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
| 1 | 1 | Decrements the stored value from 2 to 1 and returns 1. |
| 2 | 1 | Decrements the stored value from 1 to 0 and returns 0. |
| 3 | 0 | Predicate fails; `Next()` returns false and the stored value remains 0. |

The predicate check and decrement execute atomically, so an empty
result confirms that the statement modified no rows.

Each statement here commits on its own. The storage engine makes the
change durable, normally by syncing the table's redo journal, before
`QueryInto` returns, so a count that the program prints survives a process
crash.
Surviving a power failure also requires a disk that
[honors sync requests](durability.md).

<a id="4-look-at-the-files"></a>

## 4. Inspect the catalog files

After the program exits, list the files created alongside `main.go`:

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
| `rail.vdb` | SQL catalog mapping table names to storage files |
| `rail.vdb.tables/` | Table files (`.vjc`) and their redo journals (`.vjc.rjournal`), plus the shared decision log (`txn.vtm`) for transactions that span tables |
| `rail.vdb.jobs` | [Schema job journal](api/jobs.md), including table creation records |
| `rail.vdb.lock` | Writer coordination lock file |

**Stop the writer before copying or moving these files**, and
[back up the entire directory](operations/embedded-backup.md) so any
[additional recovery files](format.md#recovery-unit) are included. While
a database is open, [capture a live snapshot](design/live-snapshots.md#capture-a-live-session)
instead.

On a closed copy, you can
[inspect the two root headers](format.md#inspect-the-tutorial-database)
to examine checkpoint generations. Byte layouts for
[storage leaves](formats/storage-leaves.md) and
[redo records](formats/wal-and-durability.md) are documented in the
[Internals Manual](formats/README.md).

<a id="if-something-goes-wrong"></a>

## Troubleshooting

| Symptom | Action |
| --- | --- |
| The first result repeats on every run | Verify the working directory and catalog path; `OpenMemory` creates a fresh database on every call. |
| `Store page file already has a writer` | Close the session or process holding the lease. **Never delete the lock file to bypass the lease.** |
| `SQL catalog parent directory must already exist` | Create the parent directory before calling `Open`. |
| A write or `Close` returns an error | Preserve the files, because the write may have committed, and [check durable state](durability.md#operator-rules) before retrying. |

To reset the example, stop the writer and remove the catalog together
with all of its companion files, or choose a fresh catalog path.

## Retry safety

A bare counter cannot distinguish whether a timed-out request already
committed. For retryable operations, insert a unique request ID inside
the [same transaction](transactions.md) as the decrement; after a lost
reply, look up that ID before deciding what to do, and reuse the same
ID on retry so the unique constraint prevents a duplicate update.

For an example of multi-row rollback on a failed precondition, run
`go run ./examples/transaction` from the repository root
([source](../examples/transaction/main.go)).

## Next steps

- [Prepare a conditional update](../README.md#1-sell-the-last-seat) and [reuse the cursor](api/sql.md).
- [Run search and graph queries](../README.md#take-the-tour) over relational tables.
- [Connect to RF3 with `psql`](operations/local-cluster.md) and verify persistence across restarts.
- [Check promotion requirements](design/local-promotion.md#check-before-you-move) before migrating a local catalog.
