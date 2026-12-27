# VibeDB

**SQL, full-text search, vector similarity and graph routing in one Go database.**

Reroute a train and update its station guide in **one transaction**.
Joins, search results, vector distances and routes all come from the
same tables.

Embed the [Go library](go.mod) in your program and work in memory or on
disk with **no CGO or external services**. For distributed SQL, run a
cluster with **three replicas per Raft group**.

[Quickstarts](#quickstarts) · [Examples](#take-the-tour) · [Architecture](#architecture) · [Benchmarks](#benchmarks) · [Pre-release status](#before-you-depend-on-it) · [Documentation](docs/README.md) · [Internals Manual](docs/formats/README.md)

## Try it in a minute

Which stops have a lounge, and how fast can you get there from Harbor?
With Go 1.27, run the [tour](examples/tour/main.go) from the repository
root. It creates `stops` and `legs` in memory.

```sh
go run ./examples/tour
```

```text
SQL      Leaving Harbor: metro to Market (4 min), ferry to Airport (25 min)
Search   Guides that mention a lounge: Airport (0.71), Central (0.68)
Vectors  Closest to food by the sea: Harbor (0.07), Market (0.22)
Graph    Harbor to Airport: Harbor > Market > Central > Airport (12 min)
Together A lounge from Harbor: Airport in 12 min, Central in 8 min

Track repairs: reroute leg 10 as a bus to Central, in a transaction.
  Inside the transaction: Harbor > Central > Airport (14 min)
  After ROLLBACK:         Harbor > Market > Central > Airport (12 min)
  After COMMIT:           Harbor > Central > Airport (14 min)
  Search for closed:      Market
```

Airport ranks first for `lounge`, but Central is closer. When repairs
close Market, the tour runs these two statements inside an embedded
transaction on the tables it just loaded.

```sql
UPDATE legs SET destination = 3, mode = 'bus', minutes = 10 WHERE id = 10;
UPDATE stops SET guide = 'Closed for track repairs' WHERE id = 2;
```

The new route is visible inside the transaction. Rollback restores the
metro. The tour repeats both edits with [`vibedb.WithTx`](docs/transactions.md).
After commit, the bus route stays in place and Market matches `closed`.

[Read the program](examples/tour/main.go) · [Check the output](examples/tour/main_test.go) · [What a transaction sees](docs/transactions.md#which-graph-does-a-transaction-see)

## At a glance

| Capability | Task | How it works |
| --- | --- | --- |
| [SQL](docs/reference/sql.md) | Sell the last seat | Check availability and decrement the count in one `UPDATE … RETURNING`. |
| [Full-text search](docs/api/search.md) | Rank station guides | Match a `tin` index with `==>` and order by `SCORE()`. |
| [Vector similarity](docs/api/vectors.md) | Find stops like Harbor | Rank a `VECTOR` column by cosine distance. Memory scans are exact. A file catalog can use HNSW. |
| [Graph routing](docs/api/sql-graph.md) | Compare the metro with the ferry | Bind a graph to two tables. Count hops or weight each leg by minutes. |
| [Time-series and columnar storage](docs/format.md#read-a-columnar-leaf) | Analyze arrival times | [Partition by time range](sql/driver/partition_test.go) and scan [columnar tables](sql/driver/wide_e2e_test.go) in a file catalog. |
| [Deployment modes](#choose-a-deployment) | Run locally or share a timetable | Embed in memory or on disk, or connect to a three-replica (RF3) Raft cluster. |

## Quickstarts

Run each example from the repository root with Go 1.27. For the two
servers, use macOS or Linux, two terminals and `psql`.

### Embedded Go

The [restart example](examples/restart/main.go) calls `vibedb.Open`
three times in one process. It tries to sell a seat on each open, closes
the catalog and finally removes its temporary directory.

```sh
go run ./examples/restart
```

The third attempt prints `Run 3: sold out`. [Compare all three runs](#3-keep-it-across-restarts).

[Keep the database in your own Go module](docs/getting-started.md) · [Use a memory session](docs/api/sql.md)

### PostgreSQL wire protocol v3 server

**Use a trusted machine and keep both development listeners on loopback.**
They accept connections without a password or TLS. For an application,
[configure TLS and SCRAM](docs/api/pgwire.md#start-a-server).

In terminal 1, start the repository's [benchmark server](bench/pgcompare/cmd/vibesrv/main.go)
on a free port. It serves a fresh file catalog as `bench`.

```sh
dir=$(mktemp -d)
go run ./bench/pgcompare/cmd/vibesrv -addr 127.0.0.1:15432 -dir "$dir"
```

The server starts silently. In terminal 2, check the connection.

```sh
psql -X -At -v ON_ERROR_STOP=1 \
  'postgresql://postgres@127.0.0.1:15432/bench?sslmode=disable' -c 'SELECT 1'
```

```text
1
```

Press Ctrl-C in terminal 1 to stop the server. The catalog stays in
`$dir`. Check [SQL compatibility](docs/status.md#postgresql-compatibility)
before trying your workload.

<a id="8-run-it-on-three-replicas"></a>

### Three-node RF3 cluster

In terminal 1, build the supervisor and shard binary in the same
directory. Use a short root path for the Unix sockets. This development
listener has no password or TLS. Keep it on trusted loopback.

```sh
bin=$(mktemp -d)
go build -o "$bin/vibedb" ./cmd/vibedb
go build -o "$bin/vibedb-shard" ./cmd/vibedb-shard
root=$(mktemp -d /tmp/vdb.XXXXXX)
"$bin/vibedb" cluster dev --replicas 3 --physical-nodes 3 \
  --root "$root" --pg-listen 127.0.0.1:7432
```

Wait for `cluster ready`. That line shows the native port. In terminal 2,
use the **SQL port** to run [airport.sql](examples/graph/airport.sql)
once, in one session with autocommit.

```sh
psql -X -At -v ON_ERROR_STOP=1 \
  'postgresql://local@127.0.0.1:7432/vibedb?sslmode=disable' \
  -f examples/graph/airport.sql
```

<details>
<summary>Check the full transcript, including the missing metro route</summary>

```text
CREATE TABLE
CREATE TABLE
CREATE INDEX
CREATE PROPERTY GRAPH
INSERT 0 4
INSERT 0 4
[1,4]|25
[1,2,3,4]|12
UPDATE 1
[1,3,4]|14

UPDATE 1
[1,2,3,4]|12
CREATE PROPERTY GRAPH
[1,2,3,4]|[10,20,30]|12
```

The blank line is SQL `NULL`. No metro leaves Harbor during repairs.

</details>

The last row, `[1,2,3,4]|[10,20,30]|12`, lists stops, services and
minutes. Each write needed a majority of its Raft group. Press Ctrl-C
in terminal 1 to stop all three processes. They share one host and the
supervisor stops them all if one exits.

[Restart on the same root](docs/operations/local-cluster.md) · [Test node failure](docs/operations/node-failure.md#verify-restart-behavior-locally) · [Gateway process test](internal/gatewayruntime/pgwire_ddl_process_test.go)

## Architecture

```text
Go SQL (native or database/sql)         PostgreSQL clients
              |                                | PGWire v3
              +---------------+----------------+
                              v
                     Planner & executor ----> Sealed VGraph
                              |               (fixed snapshot)
               +--------------+---------------+
               v                              v
        Embedded session               SQL gateway (RF3)
         memory or file             3 voters per Raft group
               |                              |
               v                              v
     +---------------------------------------------------+
     |          Single transactional storage layer       |
     |  Tables     rows, columns, live graph edges       |
     |  Indexes    exact keys, TIN/FTS, HNSW             |
     |  On disk    redo journals, storage leaves         |
     |  Replicas   Raft WAL and durable tables           |
     +---------------------------------------------------+
```

A live route reads the vertex and edge tables directly. A
[sealed graph](docs/api/sql-graph.md#query-a-sealed-graph) keeps its
own snapshot. On a cluster, each Raft group orders its writes and
applies committed changes to durable tables on its replicas.

[Follow a statement](docs/architecture.md) · [Query execution](docs/design/query-execution.md) · [Storage and index formats](docs/formats/README.md)

## Take the tour

Each [example](examples/README.md) is a complete Go program with a test
that pins its output. Run it from the repository root.

| Run | What to look for |
| --- | --- |
| [`go run ./examples/embedded`](examples/embedded/main.go) | Read a typed value from a caller-owned cursor. |
| [`go run ./examples/booking`](examples/booking/main.go) | [Sell the last seat](#1-sell-the-last-seat) with a prepared statement. |
| [`go run ./examples/transaction`](examples/transaction/main.go) | Rebook Ana or keep her original ticket. |
| [`go run ./examples/restart`](examples/restart/main.go) | [Reopen a file](#embedded-go) and check the seat count. |
| [`go run ./examples/search`](examples/search/main.go) | Watch a new lounge change the search ranking. |
| [`go run ./examples/vectors`](examples/vectors/main.go) | Reopen an HNSW index and find the nearest stops. |
| [`go run ./examples/rail`](examples/rail/main.go) | Reroute a service, then withdraw it. |
| [`go run ./examples/graph`](examples/graph/main.go) | Compare weekday and weekend routes on a sealed graph. |
| [`go run ./examples/databasesql`](examples/databasesql/main.go) | Record a booking through `database/sql`. |

### 1. Sell the last seat

Ana and Sam want the last seat on train 7. In this excerpt from the
[booking program](examples/booking/main.go), `db` is a memory session
and `ctx` is a Go context. The program prepares the sale once.

```go
reserve, err := db.Prepare(ctx, `UPDATE trains SET seats = seats - 1
		WHERE id = ? AND seats > 0 RETURNING seats`)
```

The check and decrement happen together. When `seats` reaches zero,
the next attempt returns no row.

```text
$ go run ./examples/booking
Train 7 has 1 seat left.
Ana books a seat: confirmed, 0 left
Sam books a seat: sold out
```

[Prepare and reuse a statement](docs/api/sql.md#prepare-a-statement) · [Check a booking after a lost reply](docs/transactions.md#commit-and-retry)

<details>
<summary>More example transcripts</summary>

### 2. Change three rows or none

[Rebook Ana](examples/transaction/main.go) with [`vibedb.WithTx`](docs/transactions.md).
When the later train is full, rollback restores Ana's original seat.
After Sam cancels, both seat counts and Ana's ticket change together.

```text
$ go run ./examples/transaction
Start:          09:00 has 0 free (Ana). 10:00 has 0 free.
Rebook Ana: the 10:00 is full, rolled back
After rollback: 09:00 has 0 free (Ana). 10:00 has 0 free.
Sam cancels his 10:00 ticket
Rebook Ana: committed
End:            09:00 has 1 free. 10:00 has 0 free (Ana).
```

### 3. Keep it across restarts

[Reopen the same catalog](examples/restart/main.go) and [keep its files together](docs/operations/embedded-backup.md).

```text
$ go run ./examples/restart
Run 1: sold a seat, 1 left
Run 2: sold a seat, 0 left
Run 3: sold out
On disk: rail.vdb  rail.vdb.jobs  rail.vdb.lock  rail.vdb.tables/
```

### 4. Search text

[Update a station guide](examples/search/main.go) and [rank the matches](docs/api/search.md#search-from-sql) again.

```text
$ go run ./examples/search
lounge               -> Airport (0.71), Central (0.68)
cafes                -> Market (1.23)
market AND NOT ferry -> Market (0.71)
"luggage lockers"    -> Central (1.18)
ferr*                -> Harbor (1.18)
escalator            -> no match
Market opens a lounge with one UPDATE.
lounge               -> Airport (0.37), Market (0.35), Central (0.35)
```

### 5. Find similar rows

The [vector example](examples/vectors/main.go) uses [cosine distance](docs/api/vectors.md). Smaller values rank first.

```text
$ go run ./examples/vectors
Food by the sea:  Harbor (0.07), Market (0.22)
Not Harbor again: Market (0.22), Central (0.39)
After Pier opens: Pier (0.00), Harbor (0.07)
After a restart:  Pier (0.00), Harbor (0.07)
```

### 6. Route over tables

The [same prepared query](examples/rail/main.go) follows changes to the [live graph](docs/api/sql-graph.md#query-a-graph-over-tables).

```text
$ go run ./examples/rail
Porto to Lisbon via Coimbra: 2 hops
Service 1 now runs direct: 1 hop
Service 1 is withdrawn: no route
```

For a weighted trip, run [airport.sql](examples/graph/airport.sql) on a
fresh catalog in an interactive `psql` session with autocommit. Keep the
session open for this query. The [cluster quickstart](#three-node-rf3-cluster)
uses `psql -f`, which exits and drops the temporary graph.

```sql
SELECT graph_path('airport', 1, 4, 'minutes') AS stops,
       graph_edges('airport', 1, 4, 'minutes') AS services,
       graph_cost('airport', 1, 4, 'minutes') AS minutes;
-- [1,2,3,4]   [10,20,30]   12
```

### 7. Use database/sql

[Book through a pool](examples/databasesql/main.go) using [`Scan` and `sql.Tx`](docs/api/go-sql.md).

```text
$ go run ./examples/databasesql
Departures with free seats
  09:00  Lisbon  train 7   2 seats
  09:30  Braga   train 12  40 seats
Ana books 2 seats to Lisbon.
Sam asks for 1 seat to Lisbon: sold out.
Recorded: 1 booking, 2 seats
Departures with free seats
  09:30  Braga   train 12  40 seats
```

</details>

## Choose a deployment

| Where | Open it with | Ownership |
| --- | --- | --- |
| In memory | `vibedb.OpenMemory()` | Private to one session. Closing discards the data. |
| Local file | `vibedb.Open("rail.vdb")` | One process holds the writer lease. [Back up the directory](docs/operations/embedded-backup.md). |
| Another process | `vibedb.OpenRemote(ctx, conn)` | Supply an [authenticated connection](docs/api/native-tcp.md) to an embedded or cluster session. |
| Go connection pool | `driver.OpenPool("rail.vdb")` | [`database/sql`](docs/api/go-sql.md) manages connections inside the process. |
| PostgreSQL client | [`pgwire.NewServer`](docs/api/pgwire.md#start-a-server) or a cluster gateway | The server owns the file or routes requests to replicas. |

The first three return sessions that implement [`vibedb.DB`](vibedb.go).
A native session serves one caller and one open result at a time. Close
the cursor before the next request.

To [promote a file catalog](docs/design/local-promotion.md#check-before-you-move),
check the schema first. Views, sequences, roles, persistent graphs and
unique secondary indexes can block promotion. Match columnar declarations
with `USING columnar`. Online promotion copies a snapshot and catches up
on writes. **Cutover permanently stops source writes.** Clients must
reconnect. The three voters share a host by default.

<a id="what-fits-in-memory"></a>

## Benchmarks

[Reproduce these measurements](docs/benchmarks/README.md#reproduce-the-readme-numbers)
from revision `259a02d2d`, Go 1.27.0, Apple M4 Max (macOS arm64).

| Embedded workload | Recorded result |
| --- | --- |
| [Prepared integer lookup](vibedb_test.go) in a one-row table, including binding, reading and closing the cursor | 117.6 ns in memory and 1,548 ns in a file catalog with a warm cache. Both reported 0 B/op and 0 allocs/op. |
| [Load 16,384 rows](memory_layout_bench_test.go) in batches of 64 with four repeated team names | Median Go heap increase after GC was 2.52 bytes per row for consecutive integer keys, 6.53 for sparse integers and 17.53 for text. |

Consecutive keys can be implicit and repeated names share a dictionary.
Measure process RSS separately. See the [benchmark recipes](docs/benchmarks/README.md)
for larger scans, graph workloads and cluster tests.

## Before you depend on it

**VibeDB is pre-release.** There are no backward compatibility guarantees
yet. Disk and wire formats can change between builds. Pin a revision,
keep matching binaries with backups and test upgrades on a copy.

- **[PostgreSQL compatibility](docs/status.md#postgresql-compatibility) is partial.** Clients connect over protocol v3. [Test your SQL](docs/compatibility/sql-workload.md) through the intended driver.
- **Check the storage mode.** HNSW needs a file catalog. Enable `vector` with `CREATE EXTENSION vector` before using distance operators. On RF3 this persists across endpoints and restarts.
- **Live graphs** bind one vertex table and one edge table. `TEMP` bindings last for the session. Replicated graph reads require strong autocommit.
- **Check [known limitations](docs/status.md#known-limitations)** for large reads, batch sizes, promotion and recovery. The [embedded write matrix](docs/capabilities.md) and [distributed feature ledger](docs/distributed-feature-state.md) link to tests.

<a id="where-next"></a>

## Documentation map

**[Internals Manual](docs/formats/README.md)** · Look up byte layouts, checksums and the code that reads them. Match the writer's revision.

[1. Storage leaves](docs/formats/storage-leaves.md) · [2. WAL and durability](docs/formats/wal-and-durability.md) · [3. Indexes](docs/formats/indexes.md) · [4. Wire protocols](docs/formats/wire-protocols.md) · [5. Distributed exchange and replication](docs/formats/distributed-and-replication.md)

| Task | Start here |
| --- | --- |
| Build a booking service | [First database](docs/getting-started.md) · [Examples](examples/README.md) · [API guides](docs/api/README.md) |
| Design tables and writes | [Data model](docs/data-model.md) · [Transactions](docs/transactions.md) · [Durability](docs/durability.md) |
| Look up a detail | [Reference](docs/reference/README.md) · [SQL](docs/reference/sql.md) · [CLI](docs/reference/cli.md) · [Limits](docs/reference/limits.md) · [Format 0](docs/format.md) · [Native wire](docs/reference/native-wire.md) |
| Run a deployment | [Operations](docs/operations/README.md) · [Design](docs/design/README.md) · [Qualification](docs/qualification/README.md) |
| Work on VibeDB | [Contributing](CONTRIBUTING.md) · [Developer guide](docs/development/README.md) · [Security](SECURITY.md) |

[All documentation](docs/README.md) · [Status and limitations](docs/status.md)

## License

VibeDB has no published project license. The `LICENSE-*` files cover
[third-party code](docs/provenance.md).
