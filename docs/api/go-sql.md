# Go SQL driver and Bun

[Documentation](../README.md) / [API guides](README.md) · [Go sessions](sql.md)

Import `github.com/thesyncim/vibedb/sql/driver` to open a `*sql.DB` connection pool backed by VibeDB.

| Pool | Constructor | Connection policy |
| --- | --- | --- |
| File catalog | `driver.OpenPool(path)` | The pool acquires the writer lease on open. |
| Private memory catalog | `driver.OpenMemory()` | The pool allows one connection. The catalog survives idle connection eviction. |
| Memory catalog through `sql.Open` | `sql.Open("vibedb", ":memory:")` | Call `db.SetMaxOpenConns(1)` before concurrent use. |

Close `sql.Rows` promptly and close the pool when the application exits. Because `database/sql` allocates storage for rows and arguments, use the [native session API](sql.md) when you want to avoid that overhead.

## `database/sql` quick start

Run the program below inside a [Go module with VibeDB installed](../getting-started.md), pointing `sql.Open` at a fresh catalog path. It creates a table, inserts a counter row, increments it, and prints `2`.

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

- Send one SQL statement per call. Bind parameters with `?` or numbered placeholders such as `$1` (which may repeat), but do not mix both styles in the same statement.
- Use `Query` or `QueryRow` for statements with `RETURNING`. The driver rejects `LastInsertId`.
- Start transactions with `db.BeginTx` or `driver.WithTx`. Sending `BEGIN` or `COMMIT` as SQL text is rejected.
- For a [cold backup](../operations/embedded-backup.md), close the catalog and copy its full directory, including `counters.vdb`, `counters.vdb.lock`, `counters.vdb.tables/`, and companion files such as `counters.vdb.jobs`.

### Transaction callbacks

Inside `driver.WithTx`, execute every statement against the supplied `*sql.Tx` and leave `Commit` and `Rollback` to the helper. `WithTx` commits when the callback returns `nil`, rolls back on error or panic, and returns any commit error to the caller.

Run `go run ./examples/databasesql` from the repository root. The [example](../../examples/databasesql/main.go) queries `trains` before and after two transactions that each insert into `bookings` and conditionally update `trains`. When the second update affects zero rows, the callback returns an error and its insert rolls back.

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

Use `errors.Is` to match driver and standard library sentinel errors. Parse errors begin with `sql:` followed by the offending token's line, column, and byte offset.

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

Pair Bun's PostgreSQL dialect (`pgdialect.New()`) with a VibeDB `database/sql` pool. Bun takes ownership of the pool, so closing the Bun database closes the underlying pool as well.

| Deployment | Configuration |
| --- | --- |
| Memory | `bun.NewDB(driver.OpenMemory(), pgdialect.New())` |
| File | Pass the pool from `driver.OpenPool(path)` to `bun.NewDB` with `pgdialect.New()`. |
| Cluster | Use the [pgdriver connector](pgwire.md#bun-connections). |

Run the [uptrace/bun example](../../integration/pgclient/cmd/bun-example/main.go) to create an in-memory table, insert a row, and read it back by the returned ID:

```sh
cd integration/pgclient
go run ./cmd/bun-example
```

Bun formats `?` placeholders when building model queries. For repeated parameterized SQL, call `db.DB.PrepareContext(ctx, "SELECT title FROM books WHERE id = $1")` on the underlying pool and close the prepared statement after its last use.

When serializing a nil map to a `JSONB` field, Bun emits the SQL string literal `'null'`. VibeDB interprets that literal as JSON `null` in declared `JSON` and `JSONB` columns, so it matches `IS NULL` and violates `NOT NULL`. A `TEXT` column keeps the literal string `null`, and typed string parameters or string values inside whole documents likewise retain their string type.

The [integration tests](../../integration/pgclient/orm_bun_test.go) cover model queries, transactions, upserts, prepared reads, joined relations, and soft deletes. Because both Bun and `database/sql` allocate per query, run `go test -run '^$' -bench BunLookup -benchmem` in `integration/pgclient` to measure both layers.

## Reuse a native statement on a pooled connection

To reuse a native statement in a tight loop, check out an idle `*sql.Conn` from the pool and pass it to `driver.WithPrepared`, which prepares one native statement for the duration of the callback. Each write commits independently even if a later call fails; use `driver.WithTx` when the batch must be atomic.

**The callback holds the connection lock.** Calling methods on the `*sql.Conn` from inside the callback can deadlock, so interact only with the supplied `*driver.Prepared` statement. Close each cursor before issuing the next execution, and copy borrowed values before advancing or closing the cursor. The driver closes both the statement and any open cursor when the callback returns; never copy or retain either handle beyond the callback.

The helper below deletes rows by integer primary key using native argument binding:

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

A [native session](sql.md#prepare-a-statement) wraps the driver's `Session`, `Prepared`, and `Cursor` types. To manage multiple sessions against the same file catalog without a `database/sql` pool, close any existing pool, open the catalog with `driver.Open(path)`, and create sessions with `database.NewSession(ctx)`. Close all sessions before closing the database.

Configure `SetResultLimits`, `SetIntermediateLimit`, and `SetMemoryLimit` only while the session is idle with no open cursor. Any positive memory limit must be at least 64 KiB.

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

Network clients are additionally subject to [transport limits](../reference/limits.md).

### Direct statement reuse

Outside a transaction, an embedded session retains its most recent direct `SELECT` plan so identical SQL text can bind fresh arguments without replanning. Changing the SQL text triggers parsing, validation, and planning again, although simple reads may still reuse compiler buffers. Use `Prepare` whenever a caller alternates between multiple statements.

| Retained storage | Reuse threshold |
| --- | ---: |
| SQL text | 2,048 bytes |
| Expanded arguments | 16 KiB |
| Parser storage | 64 KiB |
| Compiler buffers | 64 KiB separately |

Enabling `AppendSchema` disables direct statement reuse, and valid queries may exceed any of the reuse thresholds above. See the [allocation measurements](../benchmarks/README.md#embedded-sql-allocations) for benchmarks.
