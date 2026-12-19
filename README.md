# VibeDB

**SQL tables, full-text search, vector similarity and graph routing in one Go database.**

Import VibeDB as a package and it runs inside your program, in memory or
in a local file. One set of tables answers all four kinds of question,
and one transaction changes what all of them see. There is no second
system to sync and no export step. When one machine is not enough, a
cluster of three-replica Raft groups serves SQL to PostgreSQL clients.

[First database](docs/getting-started.md) · [Examples](examples/README.md) · [Go API](docs/api/sql.md) · [SQL reference](docs/reference/sql.md) · [Run a cluster](docs/operations/local-cluster.md) · [Limitations](docs/status.md) · [All docs](docs/README.md)

## Try it in a minute

You need Go 1.27 and a checkout of this repository. There is no server
to start and nothing to install.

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

Every line is a query against the same two tables, `stops` and `legs`.
A join lists departures. A text index ranks station guides. A vector
column ranks stops by similarity. A graph declared over the two tables
finds the fastest route. Then one transaction reroutes a leg, and the
route changes inside it, changes back on rollback and changes for good
on commit. [The program](examples/tour/main.go) reads top to bottom.

## Take the tour

Stops 1 to 7 are complete programs. Once compiled, each runs in a second
or two and prints exactly what is shown here, and a test pins its
output. Stop 8 starts a cluster.

### 1. Sell the last seat

Two people want the last seat on train 7. The check and the decrement are
one statement, so only one of them can win.

```go
reserve, err := db.Prepare(ctx, `UPDATE trains SET seats = seats - 1
    WHERE id = ? AND seats > 0 RETURNING seats`)
```

```text
$ go run ./examples/booking
Train 7 has 1 seat left.
Ana books a seat: confirmed, 0 left
Sam books a seat: sold out
```

[Source](examples/booking/main.go) · [Prepared statements and cursors](docs/api/sql.md)

### 2. Change three rows or none

Ana moves from the 09:00 to the 10:00. That frees a seat, takes a seat
and rewrites her ticket. The 10:00 is full, so the first attempt rolls
back and her old seat is still hers.

```go
err := vibedb.WithTx(ctx, db, opts, func(tx vibedb.DB) error {
    // Every statement here commits together, or none does.
})
```

```text
$ go run ./examples/transaction
Start:          09:00 has 0 free (Ana). 10:00 has 0 free.
Rebook Ana: the 10:00 is full, rolled back
After rollback: 09:00 has 0 free (Ana). 10:00 has 0 free.
Sam cancels his 10:00 ticket
Rebook Ana: committed
End:            09:00 has 1 free. 10:00 has 0 free (Ana).
```

[Source](examples/transaction/main.go) · [Transactions, retries and lost replies](docs/transactions.md)

### 3. Keep it across restarts

Swap `vibedb.OpenMemory()` for `vibedb.Open("rail.vdb")` and commits
survive the process. The example opens, sells and closes three times.

```text
$ go run ./examples/restart
Run 1: sold a seat, 1 left
Run 2: sold a seat, 0 left
Run 3: sold out
On disk: rail.vdb  rail.vdb.jobs  rail.vdb.lock  rail.vdb.tables/
```

[Source](examples/restart/main.go) · [Build it yourself in a new module](docs/getting-started.md) · [What survives a crash](docs/durability.md)

### 4. Search text

Index a text column, then match with `==>` and rank with `SCORE()`. The
index follows every write to the table.

```sql
CREATE INDEX stations_guide ON stations(guide) USING tin;
SELECT name, SCORE() FROM stations
WHERE guide ==> ? ORDER BY SCORE() DESC, id LIMIT 5;
```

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

[Source](examples/search/main.go) · [Query syntax and ranking](docs/api/search.md)

### 5. Find similar rows

Store embeddings in a `VECTOR` column and order by distance. An HNSW
index lives in a file catalog and survives a restart.

```sql
CREATE INDEX stations_vibe ON stations (vibe) USING hnsw
    WITH (metric = 'cosine', quantization = 'f32');
SELECT name, vibe <=> ? FROM stations ORDER BY vibe <=> ? LIMIT 2;
```

```text
$ go run ./examples/vectors
Food by the sea:  Harbor (0.07), Market (0.22)
Not Harbor again: Market (0.22), Central (0.39)
After Pier opens: Pier (0.00), Harbor (0.07)
After a restart:  Pier (0.00), Harbor (0.07)
```

[Source](examples/vectors/main.go) · [Vector search](docs/api/vectors.md)

### 6. Route over tables

Declare a graph over a vertex table and an edge table. It copies
nothing, so the next route query sees the rows you just changed.

```sql
CREATE TEMP PROPERTY GRAPH rail
    VERTEX TABLES (cities)
    EDGE TABLES (services SOURCE KEY (origin) REFERENCES cities
                          DESTINATION KEY (destination) REFERENCES cities);
SELECT graph_distance('rail', 10, 30);
```

```text
$ go run ./examples/rail
Porto to Lisbon via Coimbra: 2 hops
Service 1 now runs direct: 1 hop
Service 1 is withdrawn: no route
```

For weighted routes, [airport.sql](examples/graph/airport.sql) asks for
the fastest trip, the legs to board and the total time.

```sql
SELECT graph_path('airport', 1, 4, 'minutes') AS stops,
       graph_edges('airport', 1, 4, 'minutes') AS services,
       graph_cost('airport', 1, 4, 'minutes') AS minutes;
-- [1,2,3,4]   [10,20,30]   12
```

[Source](examples/rail/main.go) · [Graph queries from SQL](docs/api/sql-graph.md) · [A sealed graph in Go](examples/graph/main.go)

### 7. Use database/sql

The standard library works too, with a pool, `Scan` and `sql.Tx`.

```go
db := driver.OpenMemory() // an ordinary *sql.DB
```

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

[Source](examples/databasesql/main.go) · [database/sql and Bun](docs/api/go-sql.md)

### 8. Run it on three replicas

Start a local cluster of three nodes, then run the airport file with
`psql`. You need `psql` and a second terminal. The development listener
has no authentication, so keep it on loopback.

```sh
go build -o ./bin/vibedb ./cmd/vibedb
go build -o ./bin/vibedb-shard ./cmd/vibedb-shard
./bin/vibedb cluster dev --replicas 3 --physical-nodes 3 \
  --root "$(mktemp -d /tmp/vdb.XXXXXX)" --pg-listen 127.0.0.1:7432
```

Wait for the `cluster ready` line, then in the second terminal:

```sh
psql -X -At 'postgresql://local@127.0.0.1:7432/vibedb?sslmode=disable' \
  -f examples/graph/airport.sql
```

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

The empty line is the SQL NULL for a metro-only trip that no longer
exists. Each write was acknowledged by a majority of three replicas, and
each route was read through the gateway from the committed rows.

[Local cluster walk-through](docs/operations/local-cluster.md) · [PostgreSQL clients](docs/api/pgwire.md) · [How a statement reaches storage](docs/architecture.md)

## Choose a deployment

| Where | Open it with | What to know |
| --- | --- | --- |
| In memory | `vibedb.OpenMemory()` | Private to one session. Closing it discards the data. |
| Local file | `vibedb.Open("rail.vdb")` | One process holds the writer lease. [Back up the whole directory](docs/operations/embedded-backup.md). |
| Another process | `vibedb.OpenRemote(ctx, conn)` | You supply an [authenticated connection](docs/api/native-tcp.md) to an embedded or cluster session. |
| Connection pool | `driver.OpenPool("rail.vdb")` | A `*sql.DB` for [database/sql](docs/api/go-sql.md) and ORMs. |
| PostgreSQL clients | A cluster gateway or `pgwire.NewServer` | `psql`, pgx, JDBC and others use the [PostgreSQL endpoint](docs/api/pgwire.md). |

The first three return a session that implements [`vibedb.DB`](vibedb.go).
Write your application against that interface and choose where the data
lives when the program starts. A session serves one caller and one open
result at a time.

To move a local database to a cluster, [promote it](docs/design/local-promotion.md).
Promotion copies a snapshot and catches up on writes. Cutover disables
writes on the original, and clients reconnect to the new cluster.

## What fits in memory?

A 16,384-row scores table with consecutive integer keys and four repeated
team names retained **2.52 bytes of Go heap per row**. Text keys took 17.53.
A separate warm, single-row prepared lookup took **118 ns in memory** and
**1.55 µs on a local file**, with zero Go heap allocations in both cases.
[Reproduce the measurements](docs/benchmarks/README.md#reproduce-the-readme-numbers)
on your machine.

## Before you depend on it

VibeDB is in development and nothing is released. Read the
[limitations](docs/status.md) before you plan around it.

| Area | Today |
| --- | --- |
| Stability | Disk and wire formats can change between builds. Pin a revision and keep matching binaries with your backups. |
| PostgreSQL | Clients connect over protocol v3, but [SQL support is partial](docs/status.md#postgresql-compatibility). Test your own workload. |
| Sessions | One caller and one open result per native session. One process owns a local catalog. |
| Search and vectors | Shown here on embedded sessions. HNSW needs a file catalog. **Known defect:** on the local development cluster, `CREATE INDEX ... USING tin` fails, and a `VECTOR` column stores its values but every distance operator fails with `42883`. Use an embedded session for both. |
| Graphs | One vertex table and one edge table per graph. The name lasts for the session. Replicated graph reads use autocommit. |
| Batch sizes | [Limits](docs/status.md#known-limitations) depend on the deployment. |
| Promotion | Check the [requirements](docs/design/local-promotion.md#check-before-you-move) first. Views, sequences, roles, columnar tables and unique secondary indexes block it, and the three new replicas start on one host. |

The [embedded write matrix](docs/capabilities.md) and the
[distributed feature ledger](docs/distributed-feature-state.md) list what
is tested, case by case.

## Where next

- **Build something.** [Keep a reservation across restarts](docs/getting-started.md), then browse the [examples](examples/README.md).
- **Learn the model.** [Tables, JSON and indexes](docs/data-model.md) · [Transactions](docs/transactions.md) · [Durability](docs/durability.md) · [Architecture](docs/architecture.md)
- **Call it from Go or a PostgreSQL client.** [API guides](docs/api/README.md)
- **Look things up.** [Reference index](docs/reference/README.md) · [SQL](docs/reference/sql.md) · [Commands](docs/reference/cli.md) · [Limits](docs/reference/limits.md) · [Disk format](docs/format.md) · [Native wire format](docs/reference/native-wire.md)
- **Operate a cluster.** [Operations](docs/operations/README.md) · [Design notes](docs/design/README.md)
- **Check the evidence.** [Benchmarks and how to rerun them](docs/benchmarks/README.md) · [What the tests establish](docs/qualification/README.md)
- **Change VibeDB.** [Contributing](CONTRIBUTING.md) · [Developer guide](docs/development/README.md) · [Security](SECURITY.md)

## License

VibeDB has no published project license. The `LICENSE-*` files cover
[third-party code](docs/provenance.md).
