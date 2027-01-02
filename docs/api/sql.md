# Write and query rows from Go

[Documentation](../README.md) / [API guides](README.md) · [Compatibility](../status.md)

The [embedded example](../../examples/embedded/main.go) opens an in-memory database, creates a `scores` table, inserts one row with a prepared statement, and reads it back through a cursor. Run it from the repository root with `go run ./examples/embedded`:

```text
blue 42
```

The fragments throughout this guide operate on the same `scores` table, assuming an active `context.Context` named `ctx` and an open `vibedb.DB` handle named `db`.

[Go over TCP](native-tcp.md) · [database/sql and Bun](go-sql.md) ·
[Graph queries](sql-graph.md) · [Multiple result sets](result-sets.md)

## One API for three deployments

Choose the backing deployment when the application opens the session, pass the resulting `vibedb.DB` interface to application code, and close it during shutdown.

| Data location | Open | Lifetime |
| --- | --- | --- |
| Memory | `db := vibedb.OpenMemory()` | Private to this session |
| Local file | `db, err := vibedb.Open("scores.vdb")` | Reopen the catalog after closing the writer |
| Another process | `db, err := vibedb.OpenRemote(ctx, conn)` | One session per authenticated connection |

These three forms are referred to as a **memory session**, a **file session**, and a **remote session**; the on-disk directory opened by a file session is a **file catalog**.

Each session serves a single caller and at most one open result at a time, so close the current cursor before executing the next command. Rolling back a transaction closes any open result (including when a `WithTx` callback returns an error), while leaving prepared statements usable afterward. To close only a prepared statement's active result without closing the statement itself, call `stmt.CloseCursor()`.

### Prepare a statement

Use `Exec` for one-off commands, `PrepareInsert` for repeated inserts with a fixed column list, and `Prepare` for arbitrary repeated SQL. Embedded `sql/driver` sessions also support SQL-level `PREPARE` / `EXECUTE` / `DEALLOCATE [ALL]` and `DECLARE [SCROLL | NO SCROLL] CURSOR [WITH HOLD]` / `FETCH` / `MOVE` / `CLOSE [ALL]`; `DISCARD ALL` (via `DiscardTemp`) clears both session SQL prepares and open portals, while `COMMIT` preserves `WITH HOLD` cursors and `ROLLBACK` closes cursors opened inside the aborted transaction. Starting from a fresh table:

```sql
CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL, team STRING);
```

```go
func writeScores(ctx context.Context, db vibedb.DB, scores []int64) error {
	insert, err := db.PrepareInsert(ctx, "scores", "id", "score", "team")
	if err != nil {
		return err
	}
	defer insert.Close()

	var id, score int64
	args := []any{&id, &score, "blue"}
	for i, value := range scores {
		id, score = int64(i+1), value
		if _, err := insert.Exec(ctx, args); err != nil {
			return err
		}
	}
	return nil
}
```

Binding variable addresses once allows the loop to update integer values in place without rebuilding the argument slice. To apply the entire batch atomically, pass the transaction handle provided by `WithTx` to the same helper:

```go
return vibedb.WithTx(ctx, db, vibedb.TxOptions{}, func(tx vibedb.DB) error {
	return writeScores(ctx, tx, []int64{42, 17})
})
```

Invoking that call a second time with three scores fails on the first existing primary key: `WithTx` returns `vibedb: INSERT primary key already exists: ...` (followed by the encoded key), and the table retains its original two rows. Because `WithTx` preserves the concrete type of its session parameter, keep `db` typed as `vibedb.DB` when writing `func(tx vibedb.DB)`.

### Read a score

`Query` allocates and returns a new cursor, whereas `QueryInto` populates a caller-owned `vibedb.Cursor`. Given the two rows inserted above, calling `scoreFor` with `1` returns `42`:

```go
func scoreFor(ctx context.Context, db vibedb.DB, id int64) (int64, error) {
	var rows vibedb.Cursor
	const text = "SELECT score FROM scores WHERE id = ?"
	if err := db.QueryInto(ctx, text, []any{id}, &rows); err != nil {
		return 0, err
	}
	if !rows.Next() {
		if err := rows.Close(); err != nil {
			return 0, err
		}
		return 0, fmt.Errorf("no score for %d", id)
	}
	score, ok := rows.Cell(0).Int64()
	if err := rows.Close(); err != nil {
		return 0, err
	}
	if !ok {
		return 0, fmt.Errorf("expected integer score")
	}
	return score, nil
}
```

Copy borrowed strings and byte slices before advancing or closing the cursor; decoded integers remain valid after close. See the [benchmark comparisons](../benchmarks/README.md#sql-graph-distance-and-typed-inserts) for the allocation characteristics of each API.

### When a call fails

The following error messages are returned identically by memory and file sessions:

| Message | Cause |
| --- | --- |
| `vibedb: SQL session has an open cursor` | A command ran before the previous result was closed. |
| `vibedb: SQL session is closed` | The session was used after `Close`. |
| `sql: 1:1 (offset 0): expected SELECT` | `BEGIN` or `COMMIT` was sent as SQL text. Use `WithTx` or `Begin`. |
| `vibedb: statement expects 2 arguments, got 1` | The argument count does not match the placeholders. |
| `vibedb: INSERT primary key already exists: ...` | The key is taken. Match it with `errors.Is(err, driver.ErrDuplicatePrimaryKey)` from `sql/driver`. |
| `vibedb: table schema violation: required path "/score" is absent` | A `NOT NULL` column has no value. |
| `vibedb: lock SQL catalog ...: Store page file already has a writer` | Another session or process holds the file. One writer opens a catalog at a time. |

The [database/sql guide](go-sql.md#when-a-call-fails) documents the remaining constraint errors, which use the same sentinel values in both APIs.

## Transactions and savepoints

`WithTx` commits when its callback returns `nil` and rolls back on error or panic. When managing transactions manually via `Begin`, always finish with `Commit` or `Rollback`.

| Isolation | What each statement reads | What commit checks |
| --- | --- | --- |
| Read committed (Go SQL default) | A new coherent snapshot | Conflicting writes |
| Repeatable read or snapshot | The snapshot at begin | Conflicting writes. Write skew remains possible. |
| Serializable | The snapshot at begin | Conflicting writes and exact or coarse read dependencies |

Place a `SAVEPOINT` before optional work; `ROLLBACK TO` reverts subsequent changes (including staged schema changes), and `RELEASE` discards the savepoint. Each transaction supports up to 64 active savepoints.

On a serialization conflict (SQLSTATE `40001`), retry the entire transaction. If the outcome of a commit is uncertain, [determine what committed](../transactions.md#commit-and-retry) before retrying.

## Embedded sessions

A file session holds the catalog's writer lease exclusively. To share one file catalog across multiple callers in the same process, use a [`database/sql` pool](go-sql.md).

Opening a catalog that already has an active writer fails immediately. Following a process crash on Linux, table file locks can linger briefly after the catalog lease frees; once the new process acquires the catalog lease, it waits up to one second across all tables for those locks to clear. Pass a cancellable context to `OpenContext` to bound that wait. Recovery still requires acquiring every writer lease.

Outside a transaction, a session retains its last direct `SELECT` plan so identical SQL binds fresh arguments without replanning. Use `Prepare` if the caller alternates between multiple queries; see [reuse thresholds](go-sql.md#values-and-limits) for buffer limits.

For short `INSERT`, `UPDATE`, and `DELETE` calls, `Exec` reuses parser and statement storage. Simple `UPDATE` and `DELETE` predicates also reuse compiler buffers across distinct statements, recompiling each new predicate against its target table, column types, and arguments.

In autocommit mode, an in-memory session additionally caches the last simple primary-key `UPDATE` or `DELETE` plan when the SQL text matches and the catalog is unchanged, binding current arguments on each execution. Inside an explicit transaction the statement is prepared fresh, so use `Prepare` for repeated writes across transactions.

When an integer argument changes on every call, pass a pointer to a caller-owned variable to avoid boxing each value into an interface, modifying the variable only between calls:

```go
var balance int64
for _, next := range balances {
    balance = next
    if _, err := session.Exec(ctx,
        "UPDATE accounts SET balance = ? WHERE id = 1", &balance); err != nil {
        return err
    }
}
```

Each session retains at most one write workspace. SQL text exceeding 2 KiB bypasses reuse, and parsers whose measured storage exceeds 64 KiB are discarded; these thresholds govern caching only and do not restrict statement size.

## In-memory limits

Memory sessions support joins, views, sequences, transactions, and savepoints, but foreign keys must be declared inline in `CREATE TABLE`. Adding foreign keys later with `ALTER TABLE` or building HNSW indexes requires a file catalog. Memory sessions have no recovery log, replication, or role DDL.

## Native remote sessions

Pass an already-authenticated connection to `vibedb.OpenRemote`, because the native wire protocol supplies neither encryption nor authentication. Follow the [TLS client and server example](native-tcp.md), and if a write loses its reply, [reconcile the outcome before retrying](native-tcp.md#handle-a-lost-reply).

## Connection pooling

<a id="databasesql-quick-start"></a>
<a id="reuse-a-native-statement-on-a-pooled-connection"></a>
<a id="typed-runtime-sqldriver"></a>
<a id="values-and-limits"></a>
<a id="bun-orm"></a>

Use `driver.OpenPool(path)` for a file catalog or `driver.OpenMemory()` for a private memory pool. See the [`database/sql` guide](go-sql.md) for a full example and [Bun](go-sql.md#bun-orm) for PostgreSQL-dialect ORM usage. For tight loops, [reuse a native statement](go-sql.md#reuse-a-native-statement-on-a-pooled-connection) on a checked-out `*sql.Conn`.

## Reading multiple result sets

Execute `CALL` inside an explicit transaction, consume the procedure's output row, and call `NextResultSet` for each exported cursor. See the [result-sets guide](result-sets.md) for empty sets, inline TCP batching, and incremental `FETCH` reads.

## Graph queries

<a id="query-a-graph-over-tables"></a>
<a id="read-live-replicated-edges"></a>
<a id="export-a-graph-to-shards"></a>
<a id="query-a-sealed-graph"></a>

Use a [temporary property graph](sql-graph.md#query-a-graph-over-tables) for routes that reflect live SQL writes. On a [replicated cluster](sql-graph.md#read-live-replicated-edges), commit edits before running a traversal. When queries require a fixed generation, [export shards](sql-graph.md#export-a-graph-to-shards) or [bind a sealed image](sql-graph.md#query-a-sealed-graph).

## Whole documents, upserts, and null vs missing

Both memory and file sessions can resolve conflicts on a declared unique key from `VALUES` or a `SELECT` query. In memory, each insert statement scans the table once to index a secondary unique key, so prefer the primary key for frequent single-row upserts on large tables.

Use `INSERT … ON CONFLICT DO UPDATE` to modify specific fields or `UPDATE … SET "$doc" = ?` to replace the entire document. To distinguish [absent fields from JSON `null`](../data-model.md#missing-fields-and-nulls), use `IS MISSING`; `IS NULL` matches both.

## Inspect schema changes

Call `db.Tables(ctx)` to list tables, and use [jobs](jobs.md) to monitor progress, request cancellation, or verify whether a change was published.

## Extending SQL

Run [the extension demo](../../examples/extensions/main.go) with
`go run ./examples/extensions`. It changes the ranking of two stories by
replacing a typed expression while keeping the same prepared query. The
demo also queries shared followers before, during and after a rollback.

The [extension registry](https://github.com/thesyncim/vibedb-ext/blob/main/registry.go)
lists linked Go extensions. Register trusted Go kernels before opening the
database and enable them with `CREATE EXTENSION`. Linked code runs with
host privileges. Adding new Go implementations requires a rebuild.

For a batch kernel, treat input columns and their backing arrays as
read-only until the call returns. The executor can reuse a packed argument
across projections. Write results to the supplied output buffer and release
all references to the inputs before returning. A prepared statement resolves
the current kernel on each execution. Reusing the statement with another
`Exec` leaves the first result valid until its own `Exec` is reused or released.

`LANGUAGE plan` accepts a verified numeric expression or a named graph
operation. Generate numeric DDL with the
[typed builder](https://github.com/thesyncim/vibedb-ext/blob/main/docs/plans.md).
A graph operation can be declared directly.

```sql
CREATE FUNCTION shared_readers(BIGINT, BIGINT)
RETURNS BIGINT LANGUAGE plan STRICT AS 'in.count:social';

SELECT shared_readers(1, 2);
DROP FUNCTION shared_readers(BIGINT, BIGINT);
```

The example requires a [live property graph](sql-graph.md) named `social`
and an exact index on the edge destination for file-backed tables.
`in.count` counts shared incoming sources once per distinct ID.
`in.any` returns BOOLEAN. Live operations follow the same standalone
scalar SELECT, permissions, transaction snapshot and memory limits as
other live graph reads. The resolver looks up the graph at execution.

Plan functions are strict and live in the public schema. Their names
cannot shadow built-in scalar functions. A replacement must keep its
argument and result types. Integer calculations use wrapping 64-bit
arithmetic. Each database may hold up to 1,024 plans. File databases
restore the checksummed sources and bind to the current engine on open.
Memory databases keep them for the connector lifetime.

See the [SQL reference](../reference/sql.md) for other stored functions
and [full-text search](search.md) for ranking text.

## Distributed RF3 differences

Before deploying against a replicated cluster, review [statement restrictions](../reference/sql.md#update-delete-and-merge), [write recovery](../design/exactly-once-writes.md), and [workload compatibility checks](../compatibility/sql-workload.md). For in-process coordinator integration, see [gateway sessions](native-tcp.md#embed-the-gateway).

## Source map

[Native API](../../vibedb.go) · [Prepared statements](../../sql/driver/runtime.go) ·
[Transactions](../../sql/driver/tx.go) · [Writes](../../sql/driver/write_insert.go)
