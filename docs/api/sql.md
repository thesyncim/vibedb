# Write and query rows from Go

[Documentation](../README.md) / [API guides](README.md) · [Compatibility](../status.md)

Run `go run ./examples/embedded` from the repository root. The
[example](../../examples/embedded/main.go) creates a table, inserts a
score and reads it back. This page uses the same table.

```text
blue 42
```

The whole program is one `OpenMemory`, one `Exec` for the table, a
prepared insert and a cursor. The snippets below are parts of a program
like it. Each needs a `ctx` and an open `db`.

[Go over TCP](native-tcp.md) · [database/sql and Bun](go-sql.md) ·
[Graph queries](sql-graph.md) · [Multiple result sets](result-sets.md)

## One API for three deployments

Choose where to open a session when the application starts. Give the
rest of your code a `vibedb.DB`. Close it when the application finishes.

| Data location | Open | Lifetime |
| --- | --- | --- |
| Memory | `db := vibedb.OpenMemory()` | Private to this session |
| Local file | `db, err := vibedb.Open("scores.vdb")` | Reopen the catalog after closing the writer |
| Another process | `db, err := vibedb.OpenRemote(ctx, conn)` | One session per authenticated connection |

The documentation calls these a **memory session**, a **file session**
and a **remote session**. The data a file session opens is a **file
catalog**.

Each session serves one caller and one open result at a time.
Close the cursor before issuing another command. Rollback closes any open
result, including when a `WithTx` callback returns an error. You can reuse
the prepared statement after rollback. To close only its result, call
`stmt.CloseCursor()`.

### Prepare a statement

Use `Exec` for one command, `PrepareInsert` for a fixed set of columns
and `Prepare` for repeated SQL. Start with a fresh table.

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

Binding addresses once lets the loop change the integer values without
rebuilding the argument slice. To insert the whole batch or none of it,
pass the transaction session to the same helper.

```go
return vibedb.WithTx(ctx, db, vibedb.TxOptions{}, func(tx vibedb.DB) error {
	return writeScores(ctx, tx, []int64{42, 17})
})
```

Run the same call again with three scores and the first insert meets
an existing key. `WithTx` returns
`vibedb: INSERT primary key already exists: ...`, followed by the encoded
key, and the table still holds two rows. The callback takes the type of the session you pass, so keep
`db` in a variable of type `vibedb.DB` to write `func(tx vibedb.DB)`.

### Read a score

`Query` returns a new cursor. `QueryInto` fills one you supply. With
the two scores above, passing 1 to this function returns 42.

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

Copy borrowed strings and bytes before advancing or closing the result.
An integer survives cursor close. [Compare the costs of each API](../benchmarks/README.md#sql-graph-distance-and-typed-inserts).

### When a call fails

These are the messages a memory session and a file session returned.

| Message | Cause |
| --- | --- |
| `vibedb: SQL session has an open cursor` | A command ran before the previous result was closed. |
| `vibedb: SQL session is closed` | The session was used after `Close`. |
| `sql: 1:1 (offset 0): expected SELECT` | `BEGIN` or `COMMIT` was sent as SQL text. Use `WithTx` or `Begin`. |
| `vibedb: statement expects 2 arguments, got 1` | The argument count does not match the placeholders. |
| `vibedb: INSERT primary key already exists: ...` | The key is taken. Match it with `errors.Is(err, driver.ErrDuplicatePrimaryKey)` from `sql/driver`. |
| `vibedb: table schema violation: required path "/score" is absent` | A `NOT NULL` column has no value. |
| `vibedb: lock SQL catalog ...: Store page file already has a writer` | Another session or process holds the file. One writer opens a catalog at a time. |

The [database/sql guide](go-sql.md#when-a-call-fails) lists the other
constraint errors. They are the same values in both APIs.

## Transactions and savepoints

`WithTx` commits on success and rolls back if the callback returns
an error or panics. If you call `Begin` yourself, finish with `Commit`
or `Rollback`.

| Isolation | What each statement reads | What commit checks |
| --- | --- | --- |
| Read committed (Go SQL default) | A new coherent snapshot | Conflicting writes |
| Repeatable read or snapshot | The snapshot at begin | Conflicting writes. Write skew remains possible. |
| Serializable | The snapshot at begin | Conflicting writes and exact or coarse read dependencies |

Use `SAVEPOINT` before an optional change. `ROLLBACK TO` undoes later
work, including staged schema changes. `RELEASE` removes the savepoint.
A transaction can hold up to 64 savepoints.

Retry the whole transaction on a serialization conflict (SQLSTATE
`40001`). If the commit outcome is unknown, [check what committed](../transactions.md#commit-and-retry)
before retrying.

## Embedded sessions

A file session holds the writer lease. For several callers in the
same process, use a [Go SQL pool](go-sql.md).

Opening a catalog that already has a writer fails immediately. After a
crash, Linux can briefly retain table file locks after the catalog lease
becomes available. Once the new process owns the catalog it waits up to
one second across all tables for those locks to clear. `OpenContext`
lets you cancel that wait. Recovery still requires every writer lease.

Outside a transaction, a session can reuse its last direct `SELECT`.
Identical SQL binds fresh arguments. Use `Prepare` if you alternate
between queries. See [reuse thresholds](go-sql.md#values-and-limits).

For short `INSERT`, `UPDATE` and `DELETE` calls, `Exec` can reuse parser
and statement storage. Simple `UPDATE` and `DELETE` predicates can reuse
compiler buffers across different statements. Each new predicate is
compiled against its own table, column types and arguments.

An in-memory session can also reuse the last
simple primary-key `UPDATE` or `DELETE` plan in autocommit. The SQL text
must match and the catalog must be unchanged. The session binds the
current arguments on every call. In a transaction it prepares the
statement again. Use `Prepare` for repeated writes across transactions.

For a changing integer, pass a pointer to a variable you own. This
avoids boxing each new number into an interface. Change the variable
only between calls.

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

Each session keeps at most one write workspace. SQL over 2 KiB bypasses
reuse, and the session discards parsers whose measured storage exceeds
64 KiB. These thresholds do not limit statement size.

## In-memory limits

Memory sessions support joins, views, sequences, transactions and
savepoints. Declare foreign keys in `CREATE TABLE`. Use a file catalog
to add them later with `ALTER TABLE` or to build an HNSW index.
A memory session has no recovery log, replication or role DDL.

## Native remote sessions

Give `vibedb.OpenRemote` an authenticated connection. The native
protocol provides no encryption or authentication. Follow the
[TLS client and server example](native-tcp.md). If a write loses its
reply, [reconcile it before retrying](native-tcp.md#handle-a-lost-reply).

## Connection pooling

<a id="databasesql-quick-start"></a>
<a id="reuse-a-native-statement-on-a-pooled-connection"></a>
<a id="typed-runtime-sqldriver"></a>
<a id="values-and-limits"></a>
<a id="bun-orm"></a>

Use `driver.OpenPool(path)` for a file or `driver.OpenMemory()` for a
private memory pool. See [database/sql](go-sql.md) for a complete
program and [Bun](go-sql.md#bun-orm) for the PostgreSQL dialect.
For hot loops, [reuse a native statement](go-sql.md#reuse-a-native-statement-on-a-pooled-connection)
on a checked-out connection.

## Reading multiple result sets

Run `CALL` in an explicit transaction. Read the output row, then
call `NextResultSet` for each exported cursor. See the [report
example](result-sets.md) for empty sets and incremental fetches.

## Graph queries

<a id="query-a-graph-over-tables"></a>
<a id="read-live-replicated-edges"></a>
<a id="export-a-graph-to-shards"></a>
<a id="query-a-sealed-graph"></a>

Use a [temporary property graph](sql-graph.md#query-a-graph-over-tables)
for routes that change with SQL writes. On a [replicated cluster](sql-graph.md#read-live-replicated-edges),
commit edits before running a traversal. For a fixed generation,
[export shards](sql-graph.md#export-a-graph-to-shards) or
[bind a sealed image](sql-graph.md#query-a-sealed-graph).

## Whole documents, upserts, and null vs missing

From `VALUES` or a query, both memory and file sessions can resolve a
conflict on a declared unique key. In memory, each insert statement reads
the table's rows once to index a secondary unique key, so prefer the
primary key for frequent one-row upserts on a large table.

Use `INSERT … ON CONFLICT DO UPDATE` to change selected fields or
`UPDATE … SET "$doc" = ?` to replace the entire row. [Test for
absence](../data-model.md#missing-fields-and-nulls) with `IS MISSING`.
`IS NULL` also matches explicit JSON null.

## Inspect schema changes

`db.Tables(ctx)` lists tables. Use [jobs](jobs.md) to track progress,
request cancellation and check whether a change was published.

## Extending SQL

Check the [extension registry](../../ext/registry.go) before using
`CREATE EXTENSION`. For stored functions, see the [SQL reference](../reference/sql.md)
and [TinyGo WebAssembly SDK](../../sdk/wasmext/README.md). For ranking,
start with the [search examples](search.md).

## Distributed RF3 differences

Before moving to a cluster, check [statement restrictions](../reference/sql.md#update-delete-and-merge),
[write recovery](../design/exactly-once-writes.md) and [workload checks](../compatibility/sql-workload.md).
For in-process integration, see [gateway sessions](native-tcp.md#embed-the-gateway).

## Source map

[Native API](../../vibedb.go) · [Prepared statements](../../sql/driver/runtime.go) ·
[Transactions](../../sql/driver/tx.go) · [Writes](../../sql/driver/write_insert.go)
