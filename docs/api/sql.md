# SQL API

[Documentation](../README.md) / [API guides](README.md) · [Stability](../status.md)

Use `vibedb.Open("app.vdb")` for a file-backed SQL pool or
`vibedb.OpenMemory()` for a private in-memory pool. Both return a Go
`*sql.DB`. Opening a file acquires its writer lease immediately.

## Embedded sessions

For one caller, use `s := vibedb.NewMemorySession()` or
`s, err := vibedb.OpenSession(ctx, "app.vdb")`. Close the session when done.
Create the table and prepare the lookup on the same session. This example
assumes a function that takes a context and returns an error.

```go
s := vibedb.NewMemorySession()
defer s.Close()
if _, err := s.Exec(ctx, "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL)"); err != nil {
	return err
}
if _, err := s.Exec(ctx, "INSERT INTO scores (id, score) VALUES (?, ?)", 1, 42); err != nil {
	return err
}
p, err := s.Prepare(ctx, "SELECT score FROM scores WHERE id = ?")
if err != nil {
	return err
}
defer p.Close()

var cur vibedb.Cursor
args := []any{int64(1)}
if err := p.QueryInto(ctx, args, &cur); err != nil {
	return err
}
if cur.Next() {
	score, ok := cur.Cell(0).Int64()
	fmt.Println(score, ok)
}
return cur.Close()
```

Close the cursor before issuing another command. The session, statement
and cursor types are aliases of the [driver types](#typed-runtime-sqldriver).
The prepared in-memory point read can reuse all its storage. Preparing SQL,
inserting rows and materializing larger results may allocate.

## In-memory limits

Each memory pool or session owns a separate catalog. Tables survive idle
connection eviction until the pool closes. Keep the pool at one connection,
close rows promptly and use only the supplied `*sql.Tx` inside a
`vibedb.WithTx` callback. Returning an error rolls back the transaction.

Memory mode supports tables, joins, transactions and savepoints. Use a file
for persistent views, extensions, sequence DDL, specialized index methods
and data-changing CTEs. The root constructors also accept `:memory:`.
When using `sql.Open("vibedb", ":memory:")` directly, set
`db.SetMaxOpenConns(1)` before concurrent use.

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

- Send one statement per call. Bind values with `?`. The [wire adapter](pgwire.md)
  translates PostgreSQL placeholders such as `$1`.
- Use `Query` or `QueryRow` for `RETURNING`. The driver rejects `LastInsertId`.
- Close the catalog before copying `counters.vdb`, `counters.vdb.lock` and
  `counters.vdb.tables/` together.

## Whole documents, upserts, and null vs missing

`"$doc"` addresses the entire JSON document:

```sql
CREATE TABLE users (id STRING PRIMARY KEY, name STRING, visits INTEGER);
INSERT INTO users VALUES ('{"id":"u1","name":"Ada","visits":1}');

INSERT INTO users (id, name, visits) VALUES ('u1', 'Ada Lovelace', 1)
ON CONFLICT DO UPDATE SET visits = users.visits + EXCLUDED.visits, name = EXCLUDED.name;

UPDATE users SET "$doc" = '{"id":"u1","name":"Augusta","visits":3}' WHERE id = 'u1';
```

`IS NULL` matches both JSON `null` and absent paths; `IS MISSING` matches
absence only; `IS NOT NULL` matches present non-null values. Bare `col = NULL`
is rejected.

## Transactions and savepoints

| Isolation | Read cut | Commit validation |
| --- | --- | --- |
| Read Committed (`database/sql` default) | Coherent cut per statement | Write conflicts |
| Repeatable Read / Snapshot | Cut at `BEGIN` | Write conflicts (write skew possible) |
| Serializable | Cut at `BEGIN` | Write conflicts + exact/coarse read dependencies |

- Multi-table commits are crash-atomic via the catalog decision log. Conflicts
  are first-committer-wins (SQLSTATE `40001` via `pgwire`). Transactional DDL
  (`CREATE`/`ALTER`/`DROP TABLE`/`INDEX`/`VIEW`/`SEQUENCE`, `TRUNCATE`) stages
  in transaction shadow state with read-your-own-DDL visibility, savepoint
  rollback, and atomic commit (`READ ONLY` transactions reject DDL with `25006`).
- Up to 64 savepoints per transaction (`SAVEPOINT`, `RELEASE`, `ROLLBACK TO`).
- Close or exhaust `Rows` before the next operation on the same `*sql.Tx`. On
  an unknown commit outcome, close, reopen, and reconcile before retrying.

## Typed runtime (`sql/driver`)

Close the `database/sql` pool before opening `counters.vdb` again. Here
`vibedriver` names the `github.com/thesyncim/vibedb/sql/driver` import.

```go
database, err := vibedriver.Open(path)
if err != nil {
	return err
}
defer database.Close()
session, err := database.NewSession(ctx)
if err != nil {
	return err
}
defer session.Close()
prep, err := session.Prepare(ctx, `SELECT id, n FROM counters WHERE id = ?`)
if err != nil {
	return err
}
defer prep.Close()
cur, err := prep.Query(ctx, []any{"requests"})
if err != nil {
	return err
}
defer cur.Close()
if cur.Next() {
	v, _ := cur.Cell(1).Int64()
	fmt.Println(v)
}
```

- `Session` is single-consumer (one live cursor, one active transaction).
  Cursor cells borrow runtime storage until `cur.Close()`.
- Configure `Session.SetResultLimits`, `SetIntermediateLimit`, and
  `SetMemoryLimit` (min 64 KiB) while idle.

## Values and limits

- **Inputs:** `database/sql` accepts `nil`, `bool`, integers, finite `float64`,
  UTF-8 `string`/`[]byte`, `query.Number`, numeric `vibejson.RawValue`. Typed
  runtime adds all int widths, `float32`, pointers, and document `RawValue`.
- **Outputs:** `nil`, `bool`, `int64` (exact integral fit), or `[]byte` (exact
  decimal numbers, strings, JSON).
- **Bounds:** SQL text ≤ 16 MiB; ≤ 65,536 params (≤ 4 MiB each, ≤ 16 MiB
  total); PK ≤ 256 B; doc ≤ 4 MiB; Tx ≤ 64 docs/~16 MiB per table and ≤ 16
  tables / 256 docs / ~64 MiB total; clause items ≤ 1,024; defaults 100,000
  rows / 64 MiB result / 64 MiB intermediates.

## Extending SQL

Check the [extension registry](../../ext/registry.go) before using
`CREATE EXTENSION`. For stored functions, see the [SQL reference](../reference/sql.md)
and [TinyGo WebAssembly SDK](../../sdk/wasmext/README.md). For ranking,
start with the [search examples](search.md).

## Distributed RF3 differences

The embedded driver holds a single-process catalog lock and uses synchronous
durability. For multiple processes, use the [cluster endpoint](pgwire.md).
Check [statement restrictions](../reference/sql.md#update-delete-and-merge)
and [write recovery](../design/exactly-once-writes.md) before porting a
transaction. Test your migrations with the [workload checks](../compatibility/sql-workload.md).

## Source map

- Adapter & runtime: [sql/driver/driver.go](../../sql/driver/driver.go), [sql/driver/runtime.go](../../sql/driver/runtime.go), [sql/driver/catalog.go](../../sql/driver/catalog.go)
- Transactions, transactional DDL & writes: [sql/driver/tx.go](../../sql/driver/tx.go), [sql/driver/tx_ddl.go](../../sql/driver/tx_ddl.go), [sql/driver/savepoint.go](../../sql/driver/savepoint.go), [sql/driver/write.go](../../sql/driver/write.go)
- Extensions, UDFs & import: [ext/registry.go](../../ext/registry.go), [internal/sqlfunc/builtins.go](../../internal/sqlfunc/builtins.go), [internal/wasmext/runtime.go](../../internal/wasmext/runtime.go), [internal/pgdump/importer.go](../../internal/pgdump/importer.go)
- RF3 SQL execution: [gateway/replicated_sql_transaction.go](../../gateway/replicated_sql_transaction.go), [gateway/durable_sql_request_executor.go](../../gateway/durable_sql_request_executor.go)
