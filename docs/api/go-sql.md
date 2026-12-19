# Use database/sql and Bun

[Documentation](../README.md) / [API guides](README.md) · [Go sessions](sql.md)

For a standard `*sql.DB`, import `github.com/thesyncim/vibedb/sql/driver`
and call `driver.OpenPool(path)` or `driver.OpenMemory()`. The memory pool
uses one connection and keeps its catalog across idle connection eviction.
Close rows promptly and use the supplied `*sql.Tx` inside `driver.WithTx`.
With `sql.Open("vibedb", ":memory:")`, set `db.SetMaxOpenConns(1)` before
concurrent use. The standard library allocates row and argument storage.

For a complete program, run `go run ./examples/databasesql` from the
repository root. [It](../../examples/databasesql/main.go) lists a
departures board, then books seats inside `driver.WithTx`.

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

Sam's transaction inserts a booking, finds no seat and returns an
error. `driver.WithTx` rolls it back, so one booking is recorded.

## `database/sql` quick start

Run this program in a [Go module with VibeDB installed](../getting-started.md).
Use a fresh catalog path. The program creates one counter and prints `2`.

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

- Send one statement per call. Bind values with `?` or with numbered
  placeholders such as `$1`, which can repeat. Do not mix the two
  styles in one statement.
- Use `Query` or `QueryRow` for `RETURNING`. The driver rejects `LastInsertId`.
- Start transactions with `db.BeginTx` or `driver.WithTx`. `BEGIN` and
  `COMMIT` are not accepted as statement text.
- For a [cold backup](../operations/embedded-backup.md), close the catalog
  and copy `counters.vdb`, `counters.vdb.lock`, `counters.vdb.tables/` and
  `counters.vdb.jobs` when present.

### When a call fails

Match constraint failures with `errors.Is`. The messages below are what
the driver returned for each case.

| Cause | `errors.Is` target | Message |
| --- | --- | --- |
| Duplicate primary key | `driver.ErrDuplicatePrimaryKey` | `vibedb: INSERT primary key already exists: ...` |
| Duplicate value in a unique column | `driver.ErrUniqueConstraint` | `vibedb: unique index constraint violation: index "p_uq_1" on table "p"` |
| Failed `CHECK` | `driver.ErrCheckViolation` | `vibedb: CHECK constraint violated: (n >= 0)` |
| Missing parent row | `driver.ErrForeignKeyViolation` | `vibedb: foreign key constraint violation: insert or update on table "c" violates foreign key constraint "c_p_fkey" referencing "p"` |
| Commit lost a write conflict | `driver.ErrTransactionConflict` | Rerun the whole transaction. See [commit and retry](../transactions.md#commit-and-retry). |
| No matching row in `QueryRow` | `sql.ErrNoRows` | `sql: no rows in result set` |
| `?` and `$1` in one statement | | `vibedb: a statement may use '?' placeholders or $n numbered parameters, not both` |
| Two statements in one call | | `sql: 1:33 (offset 32): only one statement may be parsed at a time` |
| Too few arguments | | `vibedb: statement expects 1 arguments, got 0` |
| `LastInsertId` | | `vibedb: LastInsertId is unavailable; primary keys come from JSON documents` |

A parse error starts with `sql:` and the line, column and byte offset of
the token that stopped the parser.

## Bun ORM

Run the [uptrace/bun example](../../integration/pgclient/cmd/bun-example/main.go)
from the repository root. It creates a table in memory, inserts a book and reads
it back by the ID returned by the insert.

```sh
cd integration/pgclient
go run ./cmd/bun-example
```

Use Bun's PostgreSQL dialect with a `database/sql` pool. Start with
`bun.NewDB(driver.OpenMemory(), pgdialect.New())`. For a file catalog, pass the
pool returned by `driver.OpenPool(path)`. For a cluster, use the
[pgdriver connector](pgwire.md#bun-connections). Close the Bun database when
finished. It owns the pool.

Bun formats `?` placeholders in model queries. For repeated parameterized SQL,
use `db.DB.PrepareContext(ctx, "SELECT title FROM books WHERE id = $1")` on the
underlying pool. Close the statement after its last use. The
[integration tests](../../integration/pgclient/orm_bun_test.go) cover model
queries, transactions, upserts, prepared reads, joined relations and soft deletes.

Bun writes a nil map to a `JSONB` field as the SQL string literal `'null'`.
VibeDB treats this as JSON null in declared `JSON` and `JSONB` columns.
It matches `IS NULL` and fails `NOT NULL`. A `TEXT` field keeps the string
`null`. A typed string parameter or a string in a whole document also keeps
its string value.

Bun and `database/sql` allocate per query. Run `go test -run '^$' -bench BunLookup -benchmem`
in `integration/pgclient` to measure both paths.

## Reuse a native statement on a pooled connection

For a hot loop in an existing `database/sql` application, check out an idle
VibeDB connection and call `driver.WithPrepared` once per batch. This example
deletes selected keys from a table with an integer primary key.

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

Preparation and cleanup have a one-time cost per batch. The loop uses the
native argument and result types. Keep all calls on the supplied statement
inside the callback. Calling the locked connection from there can deadlock.
The driver closes the statement and any open cursor on return. Copy borrowed
values that must survive the callback. Each write commits independently.
Use `driver.WithTx` for atomic batches.

## Typed runtime (`sql/driver`)

A [native session](sql.md#prepare-a-statement) already uses the
driver’s `Session`, `Prepared` and `Cursor` types. To manage several
sessions yourself, close the pool, call `driver.Open(path)` and use
`database.NewSession(ctx)`. Close sessions before the database.
Set `SetResultLimits`, `SetIntermediateLimit` and `SetMemoryLimit`
(minimum 64 KiB) while idle.

## Values and limits

The Go SQL adapter accepts `nil`, booleans, integers, finite `float64`,
UTF-8 strings and byte slices, `query.Number` and numeric
`vibejson.RawValue`. The typed runtime also accepts all integer widths,
`float32`, pointers and document `RawValue`. Adapter results are `nil`,
`bool`, exact `int64` values or byte slices for decimals, strings and JSON.

| Embedded constraint | Limit |
| --- | --- |
| SQL text and placeholders | 16 MiB and 65,536 `?` placeholders, or numbered placeholders up to `$65535` |
| Parameters | 4 MiB each, 16 MiB total |
| Primary key and document | 256 bytes and 4 MiB respectively |
| File-backed writes | No row or table count limit per statement or [transaction](../transactions.md#large-transactions). On Unix, a table's pending rows spill to a file past about 64 MiB. Elsewhere they stay in memory, up to 1 GiB per table. That page lists the commits that keep a smaller bound. |
| Clause items | 1,024 |
| Default result and intermediate storage | 100,000 rows, 64 MiB result, 64 MiB intermediates |

Apply the [transport limits](../reference/limits.md) as well when using
a network client.

Outside a transaction, an embedded session can retain its last direct
`SELECT`. Identical SQL binds fresh arguments. Changing the text requires
parsing, validation and planning again. Simple reads may still reuse
the compiler buffers. Use `Prepare` to alternate between multiple plans.

| What the session retains | Reuse threshold |
| --- | ---: |
| SQL text | 2,048 bytes |
| Expanded arguments | 16 KiB |
| Parser storage | 64 KiB |
| Compiler buffers | 64 KiB separately |

Calling `AppendSchema` also prevents direct statement reuse. A query
can exceed these thresholds and still be valid. See the [allocation measurements](../benchmarks/README.md#embedded-sql-allocations).
