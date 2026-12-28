# VibeDB

VibeDB is a pure-Go multi-model database engine. It supports SQL,
full-text search, vector similarity and property graphs without CGO.
It runs as an embedded library, a PostgreSQL v3 wire server or a
distributed Multi-Raft cluster with three replicas per group (RF3).

**Pre-release.** Pin the build revision. Disk and wire formats can change
between builds. [Compatibility and limits](docs/status.md)

[Quickstarts](#quickstarts) · [Deployment](#choose-a-deployment) · [Examples](#take-the-tour) · [Architecture](#architecture) · [Benchmarks](#benchmarks) · [Documentation](docs/README.md) · [Internals Manual](docs/formats/README.md)

## Capabilities

| Component | Implementation |
| --- | --- |
| [SQL](docs/reference/sql.md) | PostgreSQL-compatible dialect with MVCC transactions, joins, CTEs, window functions, `UPDATE ... RETURNING`, `JSON` and `JSONB`. [Compatibility is partial](docs/status.md#postgresql-compatibility). |
| [Full-text search](docs/api/search.md) | Built-in `TIN` inverted indexes track table writes transactionally. `==>` matches documents. `SCORE()` ranks them with BM25. [`BP128` postings](docs/formats/indexes.md#351-pgb1-bp128bmwindex-and-bp1s-sidecar) support PostgreSQL text search. |
| [Vector similarity](docs/api/vectors.md) | Native `VECTOR` columns support exact scans and HNSW search. The [index implementations](docs/formats/indexes.md) also include Vamana + RaBitQ, sparse vectors and ColBERT. |
| [Property graphs](docs/api/sql-graph.md) | SQL traversals read live vertex and edge tables or a sealed `VGRAPH01` snapshot. Paths can use hop counts, edge weights and predicates. |
| [Storage](docs/formats/storage-leaves.md) | Hybrid row and columnar storage with `VCS1` document stripes, `VCSB` columnar leaves and `VRS1` fixed-schema stripes. [Time-range partitioning](sql/driver/partition_test.go) supports pruning. [Vectorized execution](docs/simd.md) uses SIMD for eligible scans, joins and ranking. |
| [Go API](docs/api/sql.md) | `Prepare` retains a plan for reuse. `QueryInto` fills a caller-owned `Cursor`. Warm prepared point reads can run with [zero allocations](#benchmarks). |
| [Wire protocols](docs/formats/wire-protocols.md) | `pgwire` supports PostgreSQL v3, SCRAM-SHA-256, TLS and `COPY`. The separate `VDB1` binary protocol requires `Trust` authentication with `RequireTLS` disabled. |
| [Durability](docs/durability.md) | Checksummed pages and redo journals protect file catalogs. RF3 commits writes by majority consensus. Crash recovery replays the Raft write-ahead log (WAL) from certified checkpoints. |

<a id="try-it-in-a-minute"></a>

## In-memory example

Run the [multi-model example](examples/tour/main.go) from the repository
root with Go 1.27. It creates two in-memory tables without a server.

```sh
go run ./examples/tour
```

The program runs a join, a ranked text search and an exact vector scan.
It computes weighted paths to the text matches. A transaction updates
an edge and an indexed text column. The live graph sees the pending
edge. Rollback restores the original path. A second transaction commits
both updates.

<details>
<summary>Expected output and SQL updates</summary>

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

The program executes these statements once before rollback and again
inside [`vibedb.WithTx`](docs/transactions.md).

```sql
UPDATE legs SET destination = 3, mode = 'bus', minutes = 10 WHERE id = 10;
UPDATE stops SET guide = 'Closed for track repairs' WHERE id = 2;
```

</details>

[Source](examples/tour/main.go) · [Output test](examples/tour/main_test.go) · [Graph visibility](docs/transactions.md#graph-visibility)

## Quickstarts

Run the commands from the repository root with Go 1.27.
The server examples require macOS or Linux, two terminals and `psql`.

### Embedded Go

The [embedded example](examples/embedded/main.go) opens a private memory
session. It inserts a row with `PrepareInsert` and reads typed cells
through `QueryInto`.

```sh
go run ./examples/embedded
```

```text
blue 42
```

The [file example](examples/restart/main.go) opens and closes the same
catalog three times. It removes its temporary directory on exit.

```sh
go run ./examples/restart
```

[Expected output](#3-keep-it-across-restarts) · [Persistent catalog in a Go module](docs/getting-started.md) · [Session API](docs/api/sql.md)

### PostgreSQL wire protocol v3 server

**Keep both development listeners on trusted loopback interfaces.**
They accept connections without a password or TLS. For application
deployments, [configure TLS and SCRAM](docs/api/pgwire.md#start-a-server).

In terminal 1, start the [benchmark server](bench/pgcompare/cmd/vibesrv/main.go)
on an unused port. It serves a new file catalog as `bench`.

```sh
dir=$(mktemp -d)
go run ./bench/pgcompare/cmd/vibesrv -addr 127.0.0.1:15432 -dir "$dir"
```

The server starts silently. In terminal 2, verify the SQL connection.

```sh
psql -X -At -v ON_ERROR_STOP=1 \
  'postgresql://postgres@127.0.0.1:15432/bench?sslmode=disable' -c 'SELECT 1'
```

```text
1
```

Press Ctrl-C in terminal 1 to stop the server. The catalog remains in
`$dir`. [PostgreSQL compatibility](docs/status.md#postgresql-compatibility)

<a id="8-run-it-on-three-replicas"></a>

### Three-node RF3 cluster

This development cluster runs three processes on one host. The supervisor
stops all three if one exits. Use the [node failure test](docs/operations/node-failure.md#verify-restart-behavior-locally)
to test quorum loss.

In terminal 1, build both binaries in the same directory. Use a short
root path for Unix sockets. Keep the unauthenticated SQL listener on
loopback.

```sh
bin=$(mktemp -d)
go build -o "$bin/vibedb" ./cmd/vibedb
go build -o "$bin/vibedb-shard" ./cmd/vibedb-shard
root=$(mktemp -d /tmp/vdb.XXXXXX)
"$bin/vibedb" cluster dev --replicas 3 --physical-nodes 3 \
  --root "$root" --pg-listen 127.0.0.1:7432
```

Wait for `cluster ready`. The address in that message is the native
endpoint. In terminal 2, connect to the SQL port specified by
`--pg-listen`. Run [the graph script](examples/graph/airport.sql) once
on a fresh catalog with autocommit enabled.

```sh
psql -X -At -v ON_ERROR_STOP=1 \
  'postgresql://local@127.0.0.1:7432/vibedb?sslmode=disable' \
  -f examples/graph/airport.sql
```

<details>
<summary>Expected psql output</summary>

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

The blank line represents SQL `NULL`. The edge predicate excludes every
path between the requested vertices after the update.

</details>

The final row, `[1,2,3,4]|[10,20,30]|12`, contains vertex IDs, edge IDs
and total cost. The temporary graphs expire when `psql` disconnects.
Press Ctrl-C in terminal 1 to stop the cluster.

[Restart on the same root](docs/operations/local-cluster.md) · [Gateway process test](internal/gatewayruntime/pgwire_ddl_process_test.go)

## Architecture

| Execution path | Read view | Commit boundary |
| --- | --- | --- |
| Embedded memory | Private session tables | In-memory publication |
| Embedded file | Pinned table generations | Synchronous redo or checkpoint. Multi-table writes share a commit decision. |
| RF3 gateway | Replicas selected by the read policy | Two of three voters per participating Raft group. The coordinator records the decision for cross-group writes. |

The SQL planner selects access paths for each statement. Live graph
queries use the underlying tables. A [sealed graph](docs/api/sql-graph.md#query-a-sealed-graph)
retains its own snapshot. In RF3, the gateway routes work to the groups
that own the relevant ranges and indexes.

[Architecture](docs/architecture.md) · [Query execution](docs/design/query-execution.md) · [Storage and index formats](docs/formats/README.md)

<a id="take-the-tour"></a>

## Example programs

Run each [example](examples/README.md) from the repository root.
Each program has a test that pins its output.

| Command | Operation |
| --- | --- |
| [`go run ./examples/embedded`](examples/embedded/main.go) | [Typed reads](#embedded-go) with a caller-owned cursor |
| [`go run ./examples/booking`](examples/booking/main.go) | [Conditional update](#1-sell-the-last-seat) with `RETURNING` |
| [`go run ./examples/transaction`](examples/transaction/main.go) | Atomic changes across three rows |
| [`go run ./examples/restart`](examples/restart/main.go) | File persistence across repeated opens |
| [`go run ./examples/search`](examples/search/main.go) | BM25 ranking before and after an update |
| [`go run ./examples/vectors`](examples/vectors/main.go) | Cosine distance and HNSW persistence |
| [`go run ./examples/rail`](examples/rail/main.go) | Live graph traversal after an update and a delete |
| [`go run ./examples/graph`](examples/graph/main.go) | Weighted paths and edge filters on a sealed graph |
| [`go run ./examples/databasesql`](examples/databasesql/main.go) | Transactions through a `database/sql` pool |

<a id="1-sell-the-last-seat"></a>

### 1. Conditional update

The [prepared statement](examples/booking/main.go) tests and decrements
a counter atomically. In this excerpt, `db` is a memory session and
`ctx` is a Go context.

```go
reserve, err := db.Prepare(ctx, `UPDATE trains SET seats = seats - 1
		WHERE id = ? AND seats > 0 RETURNING seats`)
```

The first execution returns one row containing zero. The second matches
no rows. The program closes the cursor before reusing it.

<details>
<summary>Expected output</summary>

```text
$ go run ./examples/booking
Train 7 has 1 seat left.
Ana books a seat: confirmed, 0 left
Sam books a seat: sold out
```

</details>

[Prepared statements](docs/api/sql.md#prepare-a-statement) · [Commit and retry](docs/transactions.md#commit-and-retry)

### 2. Multi-row transaction

The [transaction example](examples/transaction/main.go) uses
[`vibedb.WithTx`](docs/transactions.md). A failed precondition rolls
back earlier writes. The second attempt commits all three changes.

<details>
<summary>Expected output</summary>

```text
$ go run ./examples/transaction
Start:          09:00 has 0 free (Ana). 10:00 has 0 free.
Rebook Ana: the 10:00 is full, rolled back
After rollback: 09:00 has 0 free (Ana). 10:00 has 0 free.
Sam cancels his 10:00 ticket
Rebook Ana: committed
End:            09:00 has 1 free. 10:00 has 0 free (Ana).
```

</details>

<a id="3-keep-it-across-restarts"></a>

### 3. File persistence

The [restart example](examples/restart/main.go) verifies the counter
after each reopen. The catalog and its companion files form a
[single backup unit](docs/operations/embedded-backup.md).

<details>
<summary>Expected output</summary>

```text
$ go run ./examples/restart
Run 1: sold a seat, 1 left
Run 2: sold a seat, 0 left
Run 3: sold out
On disk: rail.vdb  rail.vdb.jobs  rail.vdb.lock  rail.vdb.tables/
```

</details>

### 4. Full-text search

The [search example](examples/search/main.go) repeats a
[ranked query](docs/api/search.md#search-from-sql) after an update.
A change in document frequency can alter scores for unchanged rows.

<details>
<summary>Expected output</summary>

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

</details>

### 5. Vector similarity

The [vector example](examples/vectors/main.go) orders rows by ascending
[cosine distance](docs/api/vectors.md). It repeats the query after
reopening the HNSW index.

<details>
<summary>Expected output</summary>

```text
$ go run ./examples/vectors
Food by the sea:  Harbor (0.07), Market (0.22)
Not Harbor again: Market (0.22), Central (0.39)
After Pier opens: Pier (0.00), Harbor (0.07)
After a restart:  Pier (0.00), Harbor (0.07)
```

</details>

### 6. Property graph traversal

The [prepared graph query](examples/rail/main.go) reads
[live edge rows](docs/api/sql-graph.md#query-a-graph-over-tables)
on each execution.

<details>
<summary>Expected output</summary>

```text
$ go run ./examples/rail
Porto to Lisbon via Coimbra: 2 hops
Service 1 now runs direct: 1 hop
Service 1 is withdrawn: no route
```

</details>

For a weighted traversal, run [airport.sql](examples/graph/airport.sql)
in an interactive `psql` session on a fresh catalog with autocommit.
Run this query in the same session. The [cluster quickstart](#three-node-rf3-cluster)
uses `psql -f`, which closes the session after the script.

```sql
SELECT graph_path('airport', 1, 4, 'minutes') AS stops,
       graph_edges('airport', 1, 4, 'minutes') AS services,
       graph_cost('airport', 1, 4, 'minutes') AS minutes;
-- [1,2,3,4]   [10,20,30]   12
```

### 7. Go connection pool

The [`database/sql` example](examples/databasesql/main.go) uses
[`Scan` and `sql.Tx`](docs/api/go-sql.md). A failed conditional update
rolls back the transaction.

<details>
<summary>Expected output</summary>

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

<a id="choose-a-deployment"></a>

## Deployment modes

| Mode | Entry point | Ownership |
| --- | --- | --- |
| In memory | `vibedb.OpenMemory()` | Closing the session discards its private tables. |
| Local file | `vibedb.Open("app.vdb")` | One process holds the writer lease. [Back up the directory](docs/operations/embedded-backup.md). |
| Remote session | `vibedb.OpenRemote(ctx, conn)` | The caller supplies an [authenticated connection](docs/api/native-tcp.md). |
| Go connection pool | `driver.OpenPool("app.vdb")` | [`database/sql`](docs/api/go-sql.md) manages connections inside the writer process. |
| PostgreSQL client | [`pgwire.NewServer`](docs/api/pgwire.md#start-a-server) or a cluster gateway | The server owns the catalog or routes requests to replicas. |

The first three entry points return sessions that implement
[`vibedb.DB`](vibedb.go). Use each session from one goroutine at a time.
Copy borrowed strings and bytes before advancing or closing the cursor.
Close the cursor before the next request.

[Online promotion](docs/design/local-promotion.md#check-before-you-move)
copies a snapshot and streams subsequent writes. **Cutover permanently
stops source writes.** Clients must reconnect. The default configuration
places all three voters on one host. Check [schema and placement
requirements](docs/status.md#promotion-and-recovery) before promotion.

<a id="what-fits-in-memory"></a>

## Benchmarks

[Recorded measurements](docs/benchmarks/README.md#reproduce-the-readme-numbers)
use revision `259a02d2d`, Go 1.27.0 and an Apple M4 Max running macOS arm64.

| Embedded workload | Result |
| --- | --- |
| [Prepared integer lookup](vibedb_test.go) in a one-row table, including binding, typed read and cursor close | 117.6 ns in memory and 1,548 ns in a file catalog with a warm cache. Both reported 0 B/op and 0 allocs/op. |
| [Load 16,384 rows](memory_layout_bench_test.go) in batches of 64 with four repeated team names | Median Go heap increase after GC was 2.52 bytes per row for consecutive integer keys, 6.53 for sparse integers and 17.53 for text. |

Consecutive keys can be implicit. Repeated names share a dictionary.
Measure process RSS separately. [Benchmark procedures](docs/performance.md)
cover workload selection and comparison.

<a id="before-you-depend-on-it"></a>

## Compatibility and limits

- **Builds.** VibeDB provides no backward compatibility guarantee.
  Keep matching binaries with backups. Test upgrades on a copy.
- **PostgreSQL.** Protocol v3 support covers a [subset of PostgreSQL](docs/status.md#postgresql-compatibility).
  [Test the workload](docs/compatibility/sql-workload.md) through the intended driver.
- **Vectors.** Enable distance operators with `CREATE EXTENSION vector`.
  RF3 persists the setting across endpoints and restarts. HNSW requires a file catalog.
- **Live graphs.** Each graph binds one vertex table and one edge table.
  `TEMP` bindings last for one session. RF3 traversals require strong autocommit.

[Known limitations](docs/status.md#known-limitations) · [Embedded write matrix](docs/capabilities.md) · [Distributed feature ledger](docs/distributed-feature-state.md)

<a id="where-next"></a>

## Documentation map

| Area | Guides |
| --- | --- |
| Applications | [Getting started](docs/getting-started.md) · [Examples](examples/README.md) · [API guides](docs/api/README.md) |
| Storage and consistency | [Data model](docs/data-model.md) · [Transactions](docs/transactions.md) · [Durability](docs/durability.md) |
| Reference | [SQL](docs/reference/sql.md) · [CLI](docs/reference/cli.md) · [Limits](docs/reference/limits.md) · [Format 0](docs/format.md) · [Native wire](docs/reference/native-wire.md) |
| Deployment | [Operations](docs/operations/README.md) · [Design](docs/design/README.md) · [Qualification](docs/qualification/README.md) |
| Development | [Contributing](CONTRIBUTING.md) · [Developer guide](docs/development/README.md) · [Security](SECURITY.md) |

The [Internals Manual](docs/formats/README.md) specifies byte layouts and
checksums for a particular revision. Match the decoder to the writer.

[1. Storage leaves](docs/formats/storage-leaves.md) · [2. WAL and durability](docs/formats/wal-and-durability.md) · [3. Indexes](docs/formats/indexes.md) · [4. Wire protocols](docs/formats/wire-protocols.md) · [5. Distributed exchange and replication](docs/formats/distributed-and-replication.md)

[All documentation](docs/README.md) · [Reference](docs/reference/README.md) · [Status and limitations](docs/status.md)

## License

VibeDB has no published project license. The `LICENSE-*` files cover
[third-party code](docs/provenance.md).
