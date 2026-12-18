# VibeDB

**Embed SQL in a Go application. Run the same queries on a replicated cluster.**

Use ordinary tables for transactions, [full-text search](docs/api/search.md),
[vector search](docs/api/vectors.md) and [graph traversal](docs/design/property-graphs.md).
Reroute a train with one SQL update. The next graph query sees the new
route without an export or a refresh.

[Get started](docs/getting-started.md) · [Go API](docs/api/sql.md) · [SQL](docs/reference/sql.md) · [Cluster setup](docs/operations/local-cluster.md) · [Limitations](docs/status.md) · [All docs](docs/README.md)

## Try it in memory

With Go 1.27, run the [booking example](examples/booking/main.go) from a checkout.

```sh
go run ./examples/booking
```

Ana and Sam try to book the last seat using the same prepared statement.

```go
reserve, err := db.Prepare(ctx, `UPDATE trains SET seats = seats - 1
    WHERE id = ? AND seats > 0 RETURNING seats`)
```

Ana gets the seat. Sam's update matches no row. The program prints
`Ana true` and `Sam false`. [Save the bookings on disk](docs/getting-started.md)
and check what survives a restart.

## Which route gets you to the airport first?

Run the [trip planner](examples/graph/main.go) with `go run ./examples/graph`.
The ferry is direct, but three metro stops take less than half the time.
On weekends, a replacement bus skips Market.

```text
Fewest legs: Harbor -> Airport
Ferry only: Harbor -> Airport (25 min)
Fastest: Harbor -> Market -> Central -> Airport (12 min)
Weekend: Harbor -> Central -> Airport (14 min)
Weekend, metro only: no route
Weekday again: Harbor -> Market -> Central -> Airport (12 min)
```

Try the [same trip in SQL](examples/graph/airport.sql). Stop IDs 1 through 4
stand for Harbor, Market, Central and Airport.

```sql
SELECT graph_path('airport', 1, 4, 'minutes') AS stops,
       graph_edges('airport', 1, 4, 'minutes') AS services,
       graph_cost('airport', 1, 4, 'minutes') AS minutes;
-- [1,2,3,4]   [10,20,30]   12

UPDATE legs SET destination = 3, mode = 'bus', minutes = 10 WHERE id = 10;
SELECT graph_path('airport', 1, 4, 'minutes');                   -- [1,3,4]
SELECT graph_path('airport', 1, 4, 'minutes', 'mode', 'metro');  -- NULL
```

[SQL routes](docs/api/sql-graph.md#find-the-fastest-route) follow table edits
in memory, on disk and through a replicated gateway. The
[Go example](docs/api/sql-graph.md#query-a-sealed-graph) keeps both timetables
open so readers can compare them.

## Add and change graph edges with SQL

Run `go run ./examples/rail`. The [rail example](examples/rail/main.go)
maps cities to vertices and services to edges. One prepared query follows
the route from Porto to Lisbon as the timetable changes.

```sql
SELECT graph_distance('rail', 10, 30);  -- 2 hops via Coimbra
UPDATE services SET destination = 30 WHERE id = 1;
SELECT graph_distance('rail', 10, 30);  -- 1 hop, now direct
DELETE FROM services WHERE id = 1;
SELECT graph_distance('rail', 10, 30);  -- NULL, no route
```

[See the schema and index](docs/api/sql-graph.md#query-a-graph-over-tables).
The graph name lasts for the session. Replicated graph reads use autocommit.

## Choose a deployment

| Where | Go entry point | What to know |
| --- | --- | --- |
| In memory | `vibedb.OpenMemory()` | Private to one session. Closing it discards the data. |
| Local file | `vibedb.Open("rail.vdb")` | One process holds the writer lease. [Back up the whole directory](docs/operations/embedded-backup.md). |
| Remote | `vibedb.OpenRemote(ctx, conn)` | Supply an [authenticated stream](docs/api/native-tcp.md) to an embedded or cluster session. |

Pass [`vibedb.DB`](vibedb.go) to application code. Use one caller per session.
For pooling, use [database/sql](docs/api/go-sql.md).
For `psql` and PostgreSQL drivers, use the [PostgreSQL endpoint](docs/api/pgwire.md).

[Promoting existing data](docs/design/local-promotion.md) copies a snapshot
and catches up on writes. Cutover disables writes on the original database. Clients reconnect
when the new cluster is ready.

## What fits in memory?

A 16,384-row scores table with consecutive integer keys and four repeated
team names retained **2.52 bytes of Go heap per row**. Text keys took 17.53.
A separate warm, single-row prepared lookup took **118 ns in memory** and
**1.55 µs on a local file**, with zero Go heap allocations in both cases.
[Reproduce the measurements](docs/benchmarks/README.md#reproduce-the-readme-numbers)
on your machine.

## Before you deploy

VibeDB is in development. [PostgreSQL support](docs/status.md#postgresql-compatibility)
is partial. [Batch sizes](docs/status.md#known-limitations) depend on the
deployment. Disk formats can change between builds.

Check [promotion requirements](docs/design/local-promotion.md#check-before-you-move)
before migrating. The rail example uses foreign keys, which currently
prevent direct promotion. To run it on a cluster, create the schema there.

[Native wire format](docs/reference/native-wire.md) · [Durable format](docs/format.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

## License

VibeDB has no published project license. The `LICENSE-*` files cover
[third-party code](docs/provenance.md).
