# SQL API

[Documentation](../README.md) / [API guides](README.md) · [Stability](../status.md)

## One API for three deployments

Use `vibedb.DB` for application code that accepts a memory session, a local
file session or a native cluster session. All three expose `PrepareInsert`,
`Prepare`, `Exec`, `QueryInto`, `Query`, transactions, savepoints and table
metadata. Use `vibedb.WithTx` with a callback taking the same session type.

```go
func writeScore(ctx context.Context, db vibedb.DB, id, score int64) error {
    return vibedb.WithTx(ctx, db, vibedb.TxOptions{}, func(tx vibedb.DB) error {
        _, err := tx.Exec(ctx, "INSERT INTO scores (id, score) VALUES (?, ?)", id, score)
        return err
    })
}
```

Open an embedded session with `vibedb.OpenMemory()` or `vibedb.Open(path)`.
Inside a trusted coordinator, use `backend.OpenSession(ctx, identity)` on a
configured `*gateway.PostgreSQLBackend`. Authenticate the caller before
supplying a `pgwire.SessionIdentity`. The backend still authorizes each
session. Its executor handles replicated reads. Writes need a configured
write path, and explicit multi-shard writes need the distributed transaction
coordinator. The same session can serve a native Go client over a network.

The native gateway passes the materialized cursor by value without
serializing or copying rows. Each session allows one open result.
Use `QueryInto` with reusable arguments and a reusable cursor. Preparation,
storage, transport and result materialization have their own costs.
[Benchmark the shared API](../benchmarks/README.md#sql-graph-distance-and-typed-inserts).

## Native remote sessions

`vibedb.OpenRemote` and `vibedb.ServeRemote` speak the native protocol on
a dedicated connection. They do not use a PostgreSQL listener. For other
languages, use the [PostgreSQL endpoint](pgwire.md).

On the server, authenticate the peer, map its verified identity to a
session and hand ownership of both the session and the connection to
`ServeRemote`. One connection gets one session. For an embedded server you
can also pass a dedicated `*vibedb.Session`.

```go
func serve(ctx context.Context, conn net.Conn, backend *gateway.PostgreSQLBackend,
    identity pgwire.SessionIdentity) error {
    db, err := backend.OpenSession(ctx, identity)
    if err != nil {
        conn.Close()
        return err
    }
    return vibedb.ServeRemote(ctx, conn, db)
}
```

The example assumes the caller has already authenticated the connection.
The protocol does not authenticate or encrypt traffic. For TCP across hosts,
require verified client certificates on the TLS server and verify the server
name on the client. Never trust a client-supplied identity.

```go
func connect(ctx context.Context, address string, config *tls.Config) (vibedb.DB, error) {
    dialer := tls.Dialer{Config: config}
    conn, err := dialer.DialContext(ctx, "tcp", address)
    if err != nil {
        return nil, err
    }
    return vibedb.OpenRemote(ctx, conn)
}
```

Use one goroutine at a time. Close the cursor before issuing another
statement. `Prepare` and `PrepareInsert` keep plans on the server until
statement or session close. Each execution takes one round trip. Direct
`Exec` and `QueryInto` send the SQL in one round trip. Prepared handles
are connection-specific. Each session accepts up to 1,024 open statements
and 65,535 parameters per call.

The protocol materializes a result before returning the cursor. A frame
holds up to 16 MiB of payload and a result up to 1,048,576 cells. Use
bounded pages for larger results. Graph traversal runs on the server, so
a scalar distance result can refer to a graph much larger than the frame.
The client and server must use compatible native protocol versions.

Cancellation before dispatch leaves the session usable. In-flight
cancellation closes the connection. A server may finish an in-flight
operation before it observes disconnect. After `vibedb.ErrRemoteOutcomeUnknown`,
reconcile any write or commit before retrying. The client never reconnects
or retries a command automatically. Cancel the server context to close an
idle connection and stop the session.

## Embedded sessions

`vibedb.Open("app.vdb")` opens a file and acquires its writer lease.
`vibedb.OpenMemory()` creates a private database that disappears on close.
Both return a direct session. Use it from one goroutine at a time.

Use `s.QueryInto(ctx, text, args, &rows)` with a `vibedb.Cursor` as in the
[quick start](../../README.md#try-it-in-memory). Copy borrowed values before
closing the cursor. Check `rows.Close()` for execution errors.

Outside transactions a session can keep one direct SELECT of up to 2,048
bytes. Repeating the same text binds fresh arguments. A different SQL
text still goes through parsing, validation and planning. For simple reads
it can reuse the previous compiler buffers. The [allocation tests](../benchmarks/README.md#embedded-sql-allocations)
cover changing numeric predicates in memory and on disk.

The session skips reuse when expanded arguments exceed 16 KiB, when a
caller saves the schema with `AppendSchema`, or when the parser needs
more than 64 KiB of retained storage. Compiler buffers have a separate
64 KiB reuse budget. These limits govern reuse, not SQL validity or total
session memory. Use `s.Prepare` and `stmt.QueryInto` to keep multiple plans.
`s.Query` returns a new cursor on each call.

For a transaction, pass a callback to `vibedb.WithTx`. Returning an error
or panicking rolls back the transaction. The session remains open.

```go
return vibedb.WithTx(ctx, s, vibedb.TxOptions{}, func(tx *vibedb.Session) error {
	_, err := tx.Exec(ctx, "UPDATE scores SET score = score + 1 WHERE id = ?", 1)
	return err
})
```

## Reading multiple result sets

Run [the report procedure](../reference/sql.md#returning-multiple-result-sets)
inside an explicit transaction. Read the initial output row, then call
`NextResultSet` for each exported cursor. An empty set still returns
`true`. Advancing invalidates the previous set's borrowed rows and schema.
Read the column names again because each result can have a different shape.

```go
func readReport(ctx context.Context, db vibedb.DB, visit func(int, *vibedb.Cursor) error) error {
    if err := db.Begin(ctx, vibedb.TxOptions{}); err != nil {
        return err
    }
    defer db.Rollback(context.WithoutCancel(ctx))
    rows, err := db.Query(ctx, "CALL invoice_report('invoice_ids','invoice_amounts')")
    if err != nil {
        return err
    }
    defer rows.Close()
    for set := 0; ; set++ {
        for rows.Next() {
            if err := visit(set, rows); err != nil {
                return err
            }
        }
        more, err := rows.NextResultSet()
        if err != nil {
            return err
        }
        if !more {
            break
        }
    }
    if err := rows.Close(); err != nil {
        return err
    }
    return db.Commit(ctx)
}
```

A procedure finishes building its cursor snapshot at `OPEN`. Eligible
[local cursor queries](../reference/sql.md#cursors-records-and-output-parameters)
read their sources in pages. When both peers support it, the native TCP
server includes up to 8 KiB of complete, consecutive result sets in the
`CALL` reply. `NextResultSet` reads these locally. The next request tells
the server how many sets the client advanced through. Closing early leaves
the rest at their original positions. Starting with the first set that
doesn't fit, each subsequent set uses a separate `FETCH`. Spilled results
and explicit result quotas also use `FETCH`.

The Go SQL adapter provides `sql.Rows.NextResultSet()` and reports errors through
`rows.Err()`. Closing the result early leaves unfetched cursors available
until the transaction ends. For incremental reads within a single large
set, close the initial result and use `FETCH FORWARD 100 FROM invoice_ids`.

## Graph queries

### Query a graph over tables

The [rail example](../../examples/rail/main.go) writes rows with
`PrepareInsert`, changes a route with `UPDATE` and reuses a single prepared
query across edits. Run it with `go run ./examples/rail`.

```sql
CREATE TEMP PROPERTY GRAPH rail
    VERTEX TABLES (cities KEY (id))
    EDGE TABLES (services KEY (id)
        SOURCE KEY (origin) REFERENCES cities (id)
        DESTINATION KEY (destination) REFERENCES cities (id));

SELECT graph_distance('rail', 10, 30), graph_reachable('rail', 30, 10);
SELECT graph_node_count('rail');
DROP PROPERTY GRAPH rail;
```

Create the [tables and outgoing index](../../README.md#add-and-change-graph-edges)
first. Use one vertex table and one edge table, each with a scalar primary
key. Vertex IDs and both endpoints must be non-null integers in the range
0 through 4,294,967,295. Local IDs can have gaps. Both endpoints must have
foreign keys to the vertex key. Each service has its own identity, so
parallel edges are allowed.

Declare and drop the graph outside a transaction on the same session.
`DROP PROPERTY GRAPH` removes the name and leaves the rows and indexes
intact. A file keeps the tables and indexes across restarts. Recreate
the temporary binding on each new session. Persistent graph DDL, labels,
filters, composite vertex keys and multiple element tables are unsupported.

Use a literal graph name and a standalone scalar `SELECT` over one session
graph. Bind both vertex IDs as usual. In memory or on disk a prepared query
sees the statement snapshot, including the transaction's pending edits. A savepoint
rollback restores the old routes. Memory uses the outgoing foreign-key
lookup. File sessions require a single-column exact index on the source
and return an error if it disappears. No lookup builds an index.

Breadth-first search stores the IDs it has reached. The queue and lookup
table use 12 bytes per slot, with extra space during growth. File reads
also budget for the exact-index lookup and its output masks. A transaction
checks pending edges on each expansion.

Use `SetIntermediateLimit(bytes)` on a `vibedb.Session` or
`gateway.SQLSession` before a walk. Zero restores the 64 MiB default and
`-1` disables this limit. A positive `SetMemoryLimit` on an embedded session
can lower the traversal budget further. Exceeding the graph workspace
returns `driver.ErrGraphLimit`. An interrupted search never reports a
missing route. Use a context deadline to bound elapsed time.

### Read live replicated edges

Use the same declaration and prepared statement through a gateway with RF3
replicated SQL transport. The catalog must declare both tables, their keys
and foreign keys, and a ready local exact index on the edge source. The
session needs read access to both tables. Use strong autocommit reads.
With PostgreSQL's extended protocol, give each graph declaration, read
or drop its own Sync. You can reuse the named prepared statement across
Sync points. Commit a write before querying the changed route. Explicit
transactions, follower reads and historical reads cannot run a live walk.

The gateway routes the endpoint checks by city ID. It sends up to 64 source
IDs at a time to each edge shard because a service is placed by service ID.
Each owner reads its source index at a quorum-confirmed version and sends
back packed destination IDs. The gateway checks that the versions overlap
before returning a row. A concurrent commit can cause a serialization
conflict, even if it touched an unrelated route in the same group. Retry the
whole statement. A lost shard, a changed schema or a limit error cannot
produce an unreachable result.

The gateway budgets for shard routes, a reusable reply of up to 64 KiB
and the visited IDs. A busy origin can span many replies. Each continuation
starts at the first unread edge key and must see the same applied index.
The gateway keeps one page at a time. Each shard's index lookup must fit
its own work budget. A full-range vertex count uses table metadata. A split
range checks ownership as it scans the physical rows.

The [replicated test](../../gateway/live_graph_test.go) changes a route,
drops an edge, follows a continuation across TLS and exercises a concurrent
write and an unavailable owner.

### Export a graph to shards

For the distributed traversal format, number cities densely from zero and
also index the destination with `CREATE INDEX incoming ON services(destination)`.
Memory already indexes both foreign keys. Export each half-open ID range
in the same read-only repeatable-read transaction. Give all ranges a common
generation. This example exports the first 1,000 vertices of a larger graph.

```go
owned := graph.TraversalRange{Generation: 7, Start: 0, End: 1000}
shard, err := sqlgraph.NewFileShard(ctx, dir, db, "rail", owned)
if err != nil {
    return err
}
defer shard.Close()
return shard.ServeTraversal(stream)
```

Import `github.com/thesyncim/vibedb/graph/sqlgraph`. Choose a disk-backed
directory and an authenticated stream. The export writes a temporary mapping
with both directions, one adjacency row at a time. It preserves parallel
edges and supplies unweighted topology. The files live until the shard closes.
A range with a missing vertex fails. Each row uses the local traversal
workspace budget. Publish a complete set of routes for the new generation
only after every range succeeds. Later edits need another explicit export.

At the gateway, return `query.NamedGraph{Name: "rail", GraphReader: reader}`
from `GraphForSession` for authorized identities. Here `reader` comes from
`traversal.DistanceReader()`. Clients use the same named SQL functions.
The [gateway test](../../gateway/sql_session_test.go) runs a prepared native
query through three streams. Exported graphs keep their published generation
when the underlying SQL rows change.

### Query a sealed graph

The [builder example](../../examples/graph/main.go) adds cities, replaces
a route and reads both generations. Run it with `go run ./examples/graph`.

| Task | Current Go operation |
| --- | --- |
| Add a node | `id, err := builder.AddNode(graph.NodeMeta{})` |
| Connect two nodes | `builder.AddEdge(src, graph.Edge{Target: dst, Span: graph.InvalidSpanID})` |
| Start an edit on a sealed image | `edit, err := graph.NewDeltaBuilder(base, nextGeneration)` |
| Change node metadata | Read `base.NodeMeta(id)`, change the fields, then call `edit.AmendNode(id, meta)` |
| Replace a base edge | Check the result of `edit.TombstoneBaseEdgeMatching(src, old)`, then call `edit.AddEdge(src, replacement)` |
| Remove an added edge | `edit.RemoveAddedEdgeMatching(src, edge)` |
| Finish or abandon the edit | `edit.Build()` or `edit.Discard()` |
| Continue from an edited snapshot | `graph.DeriveDeltaBuilder(previous, nextGeneration)` |

Keep the IDs returned by `AddNode`. An edge points from `src` to `dst`.
`InvalidSpanID` means the edge has no provenance. Zero refers to the first
span. Matching compares all edge fields and removes one matching edge.
An overlay keeps the old snapshot readable. Building an overlay does not
rewrite the base file or replicate changes to other machines.

Use `reader := graph.NewDistanceReader(view)` for a local graph. For remote
shards, use `reader := traversal.DistanceReader()` on a
`*graph.DistributedTraversal`. Both read one immutable generation. The
session borrows the reader. Detach it with `db.BindGraph(nil)` or close
the session before closing the reader and its underlying view or streams.

```go
if err := db.BindGraph(reader); err != nil {
    return err
}
var rows vibedb.Cursor
if err := db.QueryInto(ctx, "SELECT graph_distance(?, ?)", []any{0, 7}, &rows); err != nil {
    return err
}
if rows.Next() && !rows.Cell(0).IsNull() {
    hops, _ := rows.Cell(0).Int64()
    fmt.Println(hops)
}
return rows.Close()
```

| Expression | Result |
| --- | --- |
| `graph_node_count()` | Number of nodes in the generation |
| `graph_distance(src, dst)` | Minimum outgoing hops, zero for an existing node to itself, NULL if absent or unreachable |
| `graph_reachable(src, dst)` | True when a directed path exists, false for absent nodes |

IDs are zero-based unsigned 32-bit ordinals. NULL inputs produce NULL.
Each call searches independently. Embedded queries can use columns as
arguments, for example `SELECT graph_distance(src, dst) FROM routes`.

The local reader walks adjacency directly. The distributed reader fetches
pages from the owning shards. To put the queue and visited bitmap on disk,
call `reader.UseFile(dir)` before the first traversal. Choose a disk-backed
directory with four bytes per node plus one bit per node rounded to 64 bits.
Leave additional RAM for page buffers and the OS page cache. A reader
serializes searches sharing its workspace. Use separate readers for parallelism.

For a checked-out Go SQL connection use `driver.BindGraph(conn, reader)`.
For PostgreSQL clients, configure `pgwire.Options.GraphForSession` on an
embedded server or `gateway.PostgreSQLBackend.GraphForSession` on the
cluster gateway. Return nil for identities without graph access. The gateway
supports standalone graph SELECTs. It does not distribute graph expressions
inside scans of replicated SQL tables. A reader installed through
`GraphForSession` keeps its own generation outside SQL transactions.
Use a [live session graph](#read-live-replicated-edges) to follow commits.

## In-memory limits

Memory sessions support tables, joins, ordinary and materialized views,
sequences, transactions and savepoints. Refresh a materialized view with
`REFRESH MATERIALIZED VIEW name` to see changes to its source tables.
A data-changing CTE can feed `RETURNING` rows into a query. If a later
mutation fails, the memory session rolls back the statement’s table changes.

Declare foreign keys in `CREATE TABLE`. Memory validates the referenced key,
rejects orphan writes and applies referential actions in the statement.
Primary-key references use direct probes. Alternate unique keys can require
a scan. Reverse lookups exist only on tables with foreign keys. Adding a
foreign key by `ALTER TABLE` requires a file catalog.

Memory mode also supports [full-text search](search.md#search-from-sql),
extension DDL such as `CREATE EXTENSION pg_trgm`, and catalog queries such
as `SELECT extname FROM pg_extension`. Sequence ownership records metadata.
Memory sessions have no role DDL, recovery log or replication. Use a file
for specialized indexes such as HNSW.

The memory session retains one scan snapshot for reuse across reads when
the input has at most 16 dependencies, 4,096 rows and 256 KiB of key and
row data. Mutations invalidate it. Result sizes have separate limits. Larger scans can use more working memory.

## Connection pooling

For a standard `*sql.DB`, import `github.com/thesyncim/vibedb/sql/driver`
and call `driver.OpenPool(path)` or `driver.OpenMemory()`. The memory pool
uses one connection and keeps its catalog across idle connection eviction.
Close rows promptly and use the supplied `*sql.Tx` inside `driver.WithTx`.
With `sql.Open("vibedb", ":memory:")`, set `db.SetMaxOpenConns(1)` before
concurrent use. The standard library allocates row and argument storage.

### Reuse a native statement on a pooled connection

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

## Bun ORM

Run the [uptrace/bun example](../../integration/pgclient/cmd/bun-example/main.go)
from the repository root. It creates a table in memory, inserts a book and reads
it back by the ID returned by the insert.

```sh
cd integration/pgclient
go run ./cmd/bun-example
```

Use Bun's PostgreSQL dialect with a `database/sql` pool. Start with
`bun.NewDB(driver.OpenMemory(), pgdialect.New())`. For a local file, pass the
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

## Whole documents, upserts, and null vs missing

`"$doc"` addresses the entire JSON document:

```sql
CREATE TABLE users (id STRING PRIMARY KEY, name STRING, visits INTEGER);
INSERT INTO users (id, name, visits) VALUES ('u1', 'Ada', 1);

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
var cur vibedriver.Cursor
if err := prep.QueryInto(ctx, []any{"requests"}, &cur); err != nil {
	return err
}
if cur.Next() {
	v, ok := cur.Cell(1).Int64()
	if !ok {
		cur.Close()
		return fmt.Errorf("expected integer counter")
	}
	fmt.Println(v)
}
return cur.Close()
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
durability. For multiple processes, use [native remote sessions](#native-remote-sessions) or the [PostgreSQL endpoint](pgwire.md).
Check [statement restrictions](../reference/sql.md#update-delete-and-merge)
and [write recovery](../design/exactly-once-writes.md) before porting a
transaction. Test your migrations with the [workload checks](../compatibility/sql-workload.md).

RF3 runs [row and statement triggers](../reference/sql.md#row-validation-triggers)
inside the interactive transaction. The gateway reuses separate storage
for explicit transactions and standalone statements on a connection. Go
embedders that drive the [gateway executor](../../gateway/distributed_tx_session.go)
directly can pass a zero-value `gateway.DistributedTxWorkspace` to
`BeginDistributedTxInto`. Keep one workspace per active transaction.
Reuse it only after commit or rollback finishes and all references to the
session and its transaction have been discarded. Use `BeginDistributedTx`
for a `gateway.DistributedTx` value. Code that named the previous
`*gateway.DistributedTxSession` return type must update that declaration.
Copies refer to the same transaction. Commit or roll back each transaction
before dropping its handle. A completed handle cannot access a later
transaction that reuses its storage. Exposing a raw transaction through
`Txn()` disables pooling for that handle. Release each query cursor to let
the gateway reuse its storage after the transaction ends.

## Source map

- Adapter & runtime: [sql/driver/driver.go](../../sql/driver/driver.go), [sql/driver/runtime.go](../../sql/driver/runtime.go), [sql/driver/catalog.go](../../sql/driver/catalog.go)
- Transactions, transactional DDL & writes: [sql/driver/tx.go](../../sql/driver/tx.go), [sql/driver/tx_ddl.go](../../sql/driver/tx_ddl.go), [sql/driver/savepoint.go](../../sql/driver/savepoint.go), [sql/driver/write.go](../../sql/driver/write.go)
- Extensions, UDFs & import: [ext/registry.go](../../ext/registry.go), [internal/sqlfunc/builtins.go](../../internal/sqlfunc/builtins.go), [internal/wasmext/runtime.go](../../internal/wasmext/runtime.go), [internal/pgdump/importer.go](../../internal/pgdump/importer.go)
- RF3 SQL execution: [gateway/replicated_sql_transaction.go](../../gateway/replicated_sql_transaction.go), [gateway/durable_sql_request_executor.go](../../gateway/durable_sql_request_executor.go)
