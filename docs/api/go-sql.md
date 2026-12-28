# Go SQL driver and Bun

[Documentation](../README.md) / [API guides](README.md) · [Go sessions](sql.md)

Import `github.com/thesyncim/vibedb/sql/driver` to open a `*sql.DB` pool.

| Pool | Constructor | Connection policy |
| --- | --- | --- |
| File catalog | `driver.OpenPool(path)` | The pool acquires the writer lease on open. |
| Private memory catalog | `driver.OpenMemory()` | The pool allows one connection. The catalog survives idle connection eviction. |
| Memory catalog through `sql.Open` | `sql.Open("vibedb", ":memory:")` | Call `db.SetMaxOpenConns(1)` before concurrent use. |

Close rows promptly. Close the pool when finished. The standard library
allocates storage for rows and arguments.

## `database/sql` quick start

Run this program in a [Go module with VibeDB installed](../getting-started.md).
Use a fresh catalog path. The program inserts a counter, increments it
and prints `2`.

```go
package main

import (
	"database/sql"
	"errors"
	"fmt"
	"log"

	_ "github.com/thesyncim/vibedb/sql/driver"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() (err error) {
	db, err := sql.Open("vibedb", "counters.vdb")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	if _, err := db.Exec("CREATE TABLE counters (id STRING PRIMARY KEY, n INTEGER NOT NULL)"); err != nil {
		return err
	}
	if _, err := db.Exec("INSERT INTO counters (id, n) VALUES (?, ?)", "requests", 1); err != nil {
		return err
	}
	if _, err := db.Exec("UPDATE counters SET n = n + 1 WHERE id = ?", "requests"); err != nil {
		return err
	}
	var n int64
	if err := db.QueryRow("SELECT n FROM counters WHERE id = ?", "requests").Scan(&n); err != nil {
		return err
	}
	fmt.Println(n)
	return nil
}
```

- Send one statement per call. Bind values with `?` or numbered
  placeholders such as `$1`. Numbered placeholders can repeat.
  A statement cannot mix the two styles.
- Use `Query` or `QueryRow` for `RETURNING`. The driver rejects `LastInsertId`.
- Start transactions with `db.BeginTx` or `driver.WithTx`. The driver
  rejects `BEGIN` and `COMMIT` as statement text.
- For a [cold backup](../operations/embedded-backup.md), close the catalog
  and copy the entire catalog directory. Include `counters.vdb`,
  `counters.vdb.lock`, `counters.vdb.tables/` and any companion files
  such as `counters.vdb.jobs`.

### Transaction callbacks

Inside `driver.WithTx`, use the supplied `*sql.Tx` for every operation.
Leave `Commit` and `Rollback` to the helper. It commits when the callback
returns `nil` and rolls back on error or panic. Check `driver.WithTx`
for commit errors.

Run `go run ./examples/databasesql` from the repository root.
The [example](../../examples/databasesql/main.go) scans `trains` before
and after two transactions. Each transaction inserts into `bookings`
and conditionally updates `trains`. The second update affects zero rows.
The callback returns an error, so the second insert rolls back.

```text
Departures with free seats
  09:00  Lisbon  train 7   2 seats
  09:30  Braga   train 12  40 seats
Ana books 2 seats to Lisbon.
Sam asks for 1 seat to Lisbon: sold out.
Recorded: 1 booking, 2 seats
Departures with free seats
  09:30  Braga   train 12  40 seats
```

### When a call fails

Use `errors.Is` to match driver and standard library errors. Parse errors
start with `sql:` followed by the offending token's line, column and byte offset.

| Cause | `errors.Is` target | Message or action |
| --- | --- | --- |
| Duplicate primary key | `driver.ErrDuplicatePrimaryKey` | `vibedb: INSERT primary key already exists: ...` |
| Duplicate value in a unique column | `driver.ErrUniqueConstraint` | `vibedb: unique index constraint violation: index "p_uq_1" on table "p"` |
| Failed `CHECK` | `driver.ErrCheckViolation` | `vibedb: CHECK constraint violated: (n >= 0)` |
| Missing parent row | `driver.ErrForeignKeyViolation` | `vibedb: foreign key constraint violation: insert or update on table "c" violates foreign key constraint "c_p_fkey" referencing "p"` |
| Write conflict at commit | `driver.ErrTransactionConflict` | Rerun the whole transaction. See [commit and retry](../transactions.md#commit-and-retry). |
| No matching row in `QueryRow` | `sql.ErrNoRows` | `sql: no rows in result set` |
| `?` and `$1` in one statement | | `vibedb: a statement may use '?' placeholders or $n numbered parameters, not both` |
| Two statements in one call | | `sql: 1:33 (offset 32): only one statement may be parsed at a time` |
| Too few arguments | | `vibedb: statement expects 1 arguments, got 0` |
| `LastInsertId` | | `vibedb: LastInsertId is unavailable; primary keys come from JSON documents` |

## Bun ORM

Use Bun's PostgreSQL dialect with a `database/sql` pool. Bun owns the
pool. Close the Bun database when finished.

| Deployment | Configuration |
| --- | --- |
| Memory | `bun.NewDB(driver.OpenMemory(), pgdialect.New())` |
| File | Pass the pool from `driver.OpenPool(path)` to `bun.NewDB` with `pgdialect.New()`. |
| Cluster | Use the [pgdriver connector](pgwire.md#bun-connections). |

Run the [uptrace/bun example](../../integration/pgclient/cmd/bun-example/main.go)
from the repository root. It creates an in-memory table and inserts a row.
The subsequent read uses the ID returned by the insert.

```sh
cd integration/pgclient
go run ./cmd/bun-example
```

Bun formats `?` placeholders in model queries. For repeated parameterized
SQL, call `db.DB.PrepareContext(ctx, "SELECT title FROM books WHERE id = $1")`
on the underlying pool. Close the statement after its last use.

Bun writes a nil map to a `JSONB` field as the SQL string literal `'null'`.
VibeDB interprets this literal as JSON null in declared `JSON` and `JSONB`
columns. The value matches `IS NULL` and violates `NOT NULL`.
A `TEXT` column preserves the string `null`. Typed string parameters and
strings in whole documents also retain their string values.

The [integration tests](../../integration/pgclient/orm_bun_test.go) cover model
queries, transactions, upserts, prepared reads, joined relations and soft deletes.
Bun and `database/sql` both allocate per query. Run
`go test -run '^$' -bench BunLookup -benchmem` in `integration/pgclient`
to measure both paths.

## Reuse a native statement on a pooled connection

Check out an idle `*sql.Conn` from the VibeDB pool. Call
`driver.WithPrepared` to prepare one native statement for the batch.
Each write commits independently, even if a later call fails.
Use `driver.WithTx` for atomic batches.

**The callback holds the connection lock.** Calling methods on the
connection from the callback can deadlock. Use only the supplied
statement. Close each cursor before the next execution. Copy borrowed
values before advancing or closing the cursor. The driver closes the
statement and any open cursor when the callback returns. Never copy
or retain the statement or its cursors.

The following function deletes rows by integer primary key using native
argument and result types.

```go
func purge(ctx context.Context, db *sql.DB, ids []int64) error {
    c, err := db.Conn(ctx)
    if err != nil {
        return err
    }
    defer c.Close()
    return driver.WithPrepared(ctx, c, "DELETE FROM items WHERE id=?", func(p *driver.Prepared) error {
        var id int64
        args := []any{&id}
        for _, id = range ids {
            if _, err := p.Exec(ctx, args); err != nil {
                return err
            }
        }
        return nil
    })
}
```

## Typed runtime (`sql/driver`)

A [native session](sql.md#prepare-a-statement) uses the driver's `Session`,
`Prepared` and `Cursor` types. To manage several sessions directly, close
the pool and open the catalog with `driver.Open(path)`. Create each
session with `database.NewSession(ctx)`. Close all sessions before
closing the database.

Configure `SetResultLimits`, `SetIntermediateLimit` and `SetMemoryLimit`
while the session is idle with no open cursor. A positive memory limit
must be at least 64 KiB.

## Values and limits

| Interface | Values |
| --- | --- |
| `database/sql` inputs | `nil`, booleans, integers, finite `float64`, UTF-8 strings and byte slices, `query.Number` and numeric `vibejson.RawValue` |
| Additional typed runtime inputs | All integer widths, `float32`, pointers and document `RawValue` |
| `database/sql` results | `nil`, `bool`, exact `int64` or byte slices for decimals, strings and JSON |

| Embedded constraint | Limit |
| --- | --- |
| SQL text and placeholders | 16 MiB and 65,536 `?` placeholders, or numbered placeholders up to `$65535` |
| Parameters | 4 MiB each, 16 MiB total |
| Primary key and document | 256 bytes and 4 MiB respectively |
| File-backed writes | No row or table count limit per statement or transaction. Some [commit paths](../transactions.md#large-transactions) have smaller bounds. On Unix, pending rows spill to disk above about 64 MiB per table. Other platforms keep up to 1 GiB per table in memory. |
| Clause items | 1,024 |
| Default result and intermediate storage | Unlimited unless configured |

Network clients must also observe [transport limits](../reference/limits.md).

### Direct statement reuse

Outside a transaction, an embedded session can retain its last direct
`SELECT`. Identical SQL binds fresh arguments. A change to the text
requires parsing, validation and planning again. Simple reads can still
reuse compiler buffers. Use `Prepare` to alternate between multiple plans.

| Retained storage | Reuse threshold |
| --- | ---: |
| SQL text | 2,048 bytes |
| Expanded arguments | 16 KiB |
| Parser storage | 64 KiB |
| Compiler buffers | 64 KiB separately |

`AppendSchema` prevents direct statement reuse. A valid query can
exceed the reuse thresholds. See the [allocation measurements](../benchmarks/README.md#embedded-sql-allocations).
