# VibeDB

VibeDB is a Go database for embedded applications and replicated SQL
clusters. Run queries in memory, persist tables in a local catalog, or
connect to a cluster with the same Go API or a PostgreSQL client. The engine also supports
[full-text search](docs/api/search.md), [vectors](docs/reference/sql.md)
and [graph traversal](docs/api/corpus.md).

## Try it in memory

With Go 1.27 or later, save this as `main.go` in a new directory.

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/thesyncim/vibedb"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx := context.Background()
	db := vibedb.OpenMemory()
	defer db.Close()

	if _, err := db.Exec(ctx, "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL)"); err != nil {
		return err
	}
	if _, err := db.Exec(ctx, "INSERT INTO scores (id, score) VALUES (?, ?)", 1, 42); err != nil {
		return err
	}

	var rows vibedb.Cursor
	const lookup = "SELECT score FROM scores WHERE id = ?"
	if err := db.QueryInto(ctx, lookup, []any{1}, &rows); err != nil {
		return err
	}
	if rows.Next() {
		score, ok := rows.Cell(0).Int64()
		if !ok {
			rows.Close()
			return fmt.Errorf("expected an integer score")
		}
		fmt.Println(score)
	}
	return rows.Close()
}
```

```sh
go mod init example.com/scores
go get github.com/thesyncim/vibedb@main
go run .
```

The program prints `42`. Close the cursor before reusing it. This integer
lookup runs with **zero heap allocations after warmup** in both memory and
file sessions. Opening a database, compiling new SQL and inserting rows can
allocate. [Measure the Go APIs](docs/benchmarks/README.md#embedded-sql-allocations).

## Prepare frequent queries

`QueryInto` can reuse the last eligible statement. If you alternate between
several queries, prepare each once per session and bind values on each call.
Close the cursor before the next query. Close the statements when you finish
with the session.

```go
lookup, err := db.Prepare(ctx, "SELECT score FROM scores WHERE id = ?")
if err != nil {
    return err
}
defer lookup.Close()

var rows vibedb.Cursor
args := make([]any, 1)
for _, id := range ids {
    args[0] = id
    if err := lookup.QueryInto(ctx, args, &rows); err != nil {
        return err
    }
    if rows.Next() {
        score, _ := rows.Cell(0).Int64()
        fmt.Println(score)
    }
    if err := rows.Close(); err != nil {
        return err
    }
}
return nil
```

## Write rows

For repeated inserts, name the columns once and pass Go values in that order.
The [embedded example](examples/embedded/main.go) creates a table with three
columns and prints `blue 42`.

```go
insert, err := db.PrepareInsert(ctx, "scores", "id", "score", "team")
if err != nil {
    return err
}
defer insert.Close()
_, err = insert.Exec(ctx, []any{1, 42, "blue"})
return err
```

[JSON columns](docs/data-model.md) are optional. Use them for nested fields
that vary between rows.

Use a [stored procedure](docs/reference/sql.md#procedures-and-anonymous-blocks)
to run several writes in one transaction. For example, with the two-column
`scores` table from the first example, the following call inserts three rows.

```sql
CREATE PROCEDURE seed_scores(lo INTEGER, hi INTEGER)
LANGUAGE plpgsql AS $$
BEGIN
  FOR k IN lo..hi LOOP
    INSERT INTO scores (id, score) VALUES (k, 0);
  END LOOP;
END;
$$;
CALL seed_scores(2, 4);
```

In memory, on disk and through RF3's PostgreSQL gateway, a failed insert
rolls back the call. A [row trigger](docs/reference/sql.md#row-validation-triggers)
can compare `OLD` and `NEW`, rewrite fields before storage or archive
a deleted row. Foreign-key cascades fire child triggers. Use
`FOR EACH STATEMENT` for one action even when a write matches no rows.
[Transition tables](docs/reference/sql.md#transition-tables) can join old
and new rows, keep unmatched rows with outer joins and filter grouped
summaries with `HAVING`. Trigger functions
can handle audit errors in a protected block. Procedures support
[dynamic SQL](docs/reference/sql.md#dynamic-sql-in-procedures) with bound parameters
and can capture results from queries and writes in local variables.
Use [cursors and records](docs/reference/sql.md#cursors-records-and-output-parameters)
to process rows and return a summary through `OUT` or `INOUT` parameters.
A procedure can also [return multiple result sets](docs/reference/sql.md#returning-multiple-result-sets)
through transaction-scoped cursors. Native and Go SQL clients can advance
with `NextResultSet`. Native TCP can return small result sets with the
`CALL` reply. Local cursors read eligible scans, multiway joins, aggregates
and windows in pages during `OPEN`. Large snapshots and grouped aggregates
can spill to temporary files. Distributed queries use the same grouped
aggregate reducer.
Use `FETCH FORWARD` to read a large result in batches.
RF3 commits the statement and its trigger effects atomically across groups.

## Add and change graph edges

A city is a row. A service connects two cities. Run the
[rail example](examples/rail/main.go) with `go run ./examples/rail` to see
one prepared distance query follow an insert, a reroute and a deletion.

```sql
CREATE TABLE cities (id INTEGER PRIMARY KEY, name STRING NOT NULL);
CREATE TABLE services (
    id INTEGER PRIMARY KEY,
    origin INTEGER NOT NULL REFERENCES cities(id),
    destination INTEGER NOT NULL REFERENCES cities(id)
);
CREATE INDEX outgoing ON services(origin);
CREATE TEMP PROPERTY GRAPH rail
    VERTEX TABLES (cities)
    EDGE TABLES (services SOURCE KEY (origin) REFERENCES cities
                          DESTINATION KEY (destination) REFERENCES cities);

INSERT INTO cities (id, name) VALUES (10, 'Porto'), (20, 'Coimbra'), (30, 'Lisbon');
INSERT INTO services (id, origin, destination) VALUES (1, 10, 20), (2, 20, 30);
SELECT graph_distance('rail', 10, 30);  -- 2
UPDATE services SET destination = 30 WHERE id = 1;
SELECT graph_distance('rail', 10, 30);  -- 1
DELETE FROM services WHERE id = 1;
SELECT graph_distance('rail', 10, 30);  -- NULL
```

The graph name lasts for the session. Memory, file and
[replicated sessions](docs/api/sql.md#read-live-replicated-edges) use the
same SQL, including over native TCP. On an RF3 cluster, run each graph
query in autocommit. The next execution sees committed edits through the
source index. No export or refresh is needed.

For repeated analysis of a fixed generation, [export indexed ranges](docs/api/sql.md#export-a-graph-to-shards).
The [builder example](examples/graph/main.go) shows how to edit a sealed
graph directly in Go.

## Switch between memory, disk and a cluster

Pass `vibedb.DB` to code that needs to run in all three modes. Choose the
session once when the application starts. The prepared statement, cursor
and transaction code stay the same.

| Where the application runs | Open a session |
| --- | --- |
| In memory | `db := vibedb.OpenMemory()` |
| Local file | `db, err := vibedb.Open("app.vdb")` |
| Remote Go client | `db, err := vibedb.OpenRemote(ctx, conn)` |
| Inside an authorized cluster coordinator | `db, err := backend.OpenSession(ctx, identity)` |

Use [live snapshots](docs/design/local-promotion.md) to back up an open
session, mirror changes over HTTPS or restore a local clone. Import
`github.com/thesyncim/vibedb/snapshot` and use an idle session.

```go
version, err := (snapshot.Source{DB: db}).Save(ctx, "/backups/app")
if err != nil {
    return err
}
return snapshot.Restore("/backups/app", version, "./clone")
```

To [keep a mirror in sync](docs/design/local-promotion.md#follow-a-durable-database),
open a cursor on a durable session or HTTPS publisher. Use the same
directory after a mirror restart. Save `cursor.Position().String()` to
restore a specific commit.

```go
source := snapshot.Source{URL: "https://backup.example", Token: token}
cursor, err := source.OpenCursor(ctx, "/mirror/app")
if err != nil {
    return err
}
defer cursor.Close()
return cursor.Follow(ctx, time.Second, nil)
```

A [planned handoff](docs/design/local-promotion.md#transfer-a-live-database-between-hosts)
moves write ownership to one prepared mirror after fencing the source.
To [bootstrap a new RF3 cluster from a live publisher](docs/design/local-promotion.md#bootstrap-rf3-from-a-live-publisher),
use `cluster promote --from` and a standby supervisor. The source can
serve writes while the three voters catch up from its journal. Cutover
permanently fences the source without waiting for sessions to close.
Pass `--serve` to form system quorum and prepare the SQL gateways
during catch-up. Reconnect clients after the user groups elect leaders
and SQL is ready. [Offline promotion](docs/design/local-promotion.md#promote-a-database)
remains available with `--db`. Both paths import local procedures, trigger functions
and their table bindings. Existing rows do not fire triggers during import.

For [native remote SQL](docs/api/sql.md#native-remote-sessions), pass an
authenticated connection to `OpenRemote`. The server runs `ServeRemote`
with a dedicated session. Prepare once and each subsequent execution
sends the statement ID and arguments in one round trip. PostgreSQL clients
can continue using the [PostgreSQL endpoint](docs/api/pgwire.md).

For a changing integer key, bind its address once to avoid allocating a
new interface value on each write.

```go
var id int64
args := []any{&id, 42, "blue"}
for id = 1; id <= 1000; id++ {
    if _, err := insert.Exec(ctx, args); err != nil {
        return err
    }
}
return nil
```

Storage grows as rows are added. [Benchmark the write paths](docs/benchmarks/README.md#sql-graph-distance-and-typed-inserts)
with both value and pointer arguments.

## Inspect and cancel jobs

Schema changes, materialized view refreshes, PostgreSQL `COPY FROM` imports
and gateway backups run in the calling request. Use `db.Jobs(ctx)` and
`db.CancelJob(ctx, id)` in memory, on disk, through a gateway or over
native TCP. An isolated memory database keeps its own history. On disk
the history survives reopening. Cluster gateways share it through the catalog.
If the coordinator stops renewing a job, a peer can [resume an unpublished
schema build](docs/api/pgwire.md#coordinator-failure) under the same job ID.

From another PostgreSQL connection with the same login, inspect progress
and cancel a job before it publishes changes.

```sql
SELECT id, kind, operation, table_name, state, progress FROM vibedb_jobs;
SELECT vibedb_cancel_job(12345);
```

Replace `12345` with the job ID. Wait for `cancelled` before retrying.
See [cancellation and recovery](docs/api/pgwire.md#cluster-schema-changes)
for the boundary each operation uses.

## Choose a Go API

| Use case | Entry point |
| --- | --- |
| Private in-memory session | `db := vibedb.OpenMemory()` |
| [Persistent session](docs/getting-started.md) | `db, err := vibedb.Open("app.vdb")` |
| Caller-owned cursor | `db.QueryInto(ctx, sql, args, &rows)` |
| New cursor per call | `rows, err := db.Query(ctx, sql, args...)` |
| Reuse several statements | `db.Prepare` then `QueryInto` or `Exec` |
| Transaction with automatic cleanup | `vibedb.WithTx(ctx, db, vibedb.TxOptions{}, fn)` |
| [Go database/sql adapter](docs/api/sql.md) | `driver.OpenPool("app.vdb")` or `driver.OpenMemory()` |
| [Bun ORM](docs/api/sql.md#bun-orm) | `bun.NewDB(driver.OpenMemory(), pgdialect.New())` or [connect over TCP](docs/api/pgwire.md#bun-connections) |
| Replicated SQL | [Start a three-node cluster](docs/operations/local-cluster.md) |

Use each session from one goroutine at a time. See [the SQL guide](docs/api/sql.md)
for memory-mode limits, connection pooling and transactions.

The keyed JSON API has been removed. SQL catalogs and old keyed directories
use different layouts. To migrate, export the rows with the revision that
wrote the directory and load them into a new SQL catalog. Keep the original
until you verify the keys, counts and values.

VibeDB is in development. Check [compatibility](docs/status.md) before upgrading.

[Documentation](docs/README.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

## License

VibeDB has no published project license. The `LICENSE-*` files cover
[third-party code](docs/provenance.md).
