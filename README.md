# VibeDB

VibeDB is an embedded JSON document and SQL database for Go, built on its own
durable storage engine. It can also run as a replicated three-way (RF3) cluster
that clients reach through the PostgreSQL wire protocol.

VibeDB is pre-1.0 development software. APIs, SQL behavior, wire protocols, and
on-disk formats can change between commits.

## Status

- Most mature: the embedded engine. It provides JSON collections, exact
  indexes, full-text search, serializable transactions, and crash recovery.
  CI runs the unit, SQL, SIMD, and storage race suites on Linux amd64 and
  arm64 only; on macOS (`macos-latest`) it runs only the portable sealed-store
  tests. No CI job builds for macOS amd64.
- Development-grade: embedded SQL, the PostgreSQL wire frontend, and the RF3
  cluster. These include distributed transactions (with atomic shard-side SSI
  validation), follower reads, online splits and scaling, HLC-consistent live
  backup and restore, Raft log archiving and point-in-time restore, and a Kind
  qualification lane for Kubernetes (there is no reconciling operator). One
  three-process RF3 replica-replacement test also runs on macOS; process-level
  fault, scaling, split, and restore tests run on Linux only.
- Not supported: reopening data with a different build, rolling mixed-version
  upgrades, and full PostgreSQL compatibility.

For details, see [stability and compatibility](docs/status.md) and
[deployment readiness](docs/operations/production-readiness.md).

## Quick start

Embedded, from Go (requires Go 1.27+):

```go
package main

import (
	"fmt"
	"log"

	"github.com/thesyncim/vibedb"
)

func main() {
	db, err := vibedb.Open("./data")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	users := db.Collection("users")
	if _, err := users.Put("user:1", []byte(`{"name":"Ada","active":true}`)); err != nil {
		log.Fatal(err)
	}

	doc, found, err := users.Get("user:1")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(found, string(doc)) // true {"active":true,"name":"Ada"}
}
```

A local three-node cluster, queried with `psql`:

```sh
mkdir -p ./bin
go build -o ./bin/vibedb ./cmd/vibedb
go build -o ./bin/vibedb-shard ./cmd/vibedb-shard
./bin/vibedb cluster dev --replicas 3 --physical-nodes 3 \
  --root /tmp/vibedb-dev --pg-listen 127.0.0.1:7432

psql 'postgresql://local@127.0.0.1:7432/vibedb?sslmode=disable'
```

`cluster dev` is a development supervisor that runs every node on one host. The
full walkthroughs are the [embedded tutorial](docs/getting-started.md) and the
[local cluster guide](docs/operations/local-cluster.md).

## Features

Storage
- Durable, buffered, and in-memory durability profiles.
- Crash recovery from journals. Space is reclaimed on commit, not by a background compactor.
- Snapshot reads that never block writers.
- Optional columnar storage for SQL tables (`CREATE TABLE ... USING columnar`) for analytical scans.

Query and SQL
- Native Go API for collections, exact indexes, typed queries, and transactions.
- Full-text search with BM25 ranking.
- Embedded `database/sql` driver with tables, views, foreign keys, sequences, and savepoints.

PostgreSQL wire
- Works with `psql`, `pgx`, and `lib/pq` for the supported subset of SQL (CI runs all three). JDBC: manual probe only, not run in CI.
- TLS with SCRAM-SHA-256 authentication, text/binary typed parameters, real `RowDescription` table OIDs and attribute numbers, `COPY`, `LISTEN`/`NOTIFY` (including cross-gateway RF3 peer fanout), and embedded SQL roles and grants.

Cluster and replication
- Multi-Raft replication with three replicas per group. Writes are exactly-once per authenticated request identity: native `exec_batch` requests and the gateway's internal durable-request outbox. A PostgreSQL client has no replay identity of its own; after an unknown outcome (`40003`) it must reconcile, not retry.
- Multi-shard transactions (with HLC global MVCC and atomic shard-side SSI validation), follower reads, online splits, and online scaling.

Operations
- Prometheus metrics, health endpoints, slow-query logging, and `pg_stat_*` views.
- Backup and restore for embedded and cluster data, plus offline verification.
- Cluster CLI for certificates, joining nodes, rebalancing, and decommissioning.

## Limitations

- On-disk catalog compatibility uses an explicit `[MinReadableFormatVersion, CurrentFormatVersion]` window (`1.0..1.1` in `internal/clusterversion`) with monotonic forward migrations on open (legacy `1.0` catalogs reopen and migrate automatically; unknown future format versions fail closed). Full rolling mixed-build cluster upgrades and downgrades remain unqualified; back up before major upgrades.
- PostgreSQL compatibility is at the protocol level (v3 simple and extended query, TLS, SCRAM, text/binary typed parameter binding, real `RowDescription` `pg_class.oid`/`attnum`, COPY, LISTEN/NOTIFY), not full SQL parity. Plain column projections default to `json` (`OID 114`) for backward compatibility, or emit native PostgreSQL text and binary wire OIDs (`text`, `int8`, `float8`, `bool`, `date`, `time`, `timestamp`, `timestamptz`, `uuid`, `bytea`, `numeric`) across `SELECT *`, aliases, joins, and `RETURNING` when `SET vibedb.typed_results = on` is enabled. There are no extensions, procedural code, or transactional DDL. CI runs `pgx`, `lib/pq`, and `psql` against the embedded server and `pgx` against the cluster endpoint. The cluster endpoint supports `CREATE TABLE` with a single-column primary key, column types, `NOT NULL`, literal/expression `DEFAULT` (including `DEFAULT nextval(...)`), column and table `CHECK`, `GENERATED ALWAYS AS (...) STORED`, `SERIAL`/`BIGSERIAL`/`SMALLSERIAL` and `GENERATED ALWAYS/BY DEFAULT AS IDENTITY` (HLC-64 monotonic generator), single-column `UNIQUE` (lowered to colocated global unique indexes), single-column `FOREIGN KEY` (`RESTRICT`/`NO ACTION`/`CASCADE`/`SET NULL`), online single-column `CREATE UNIQUE INDEX` on populated tables (with SQL-standard multiple `NULL`s), full `ALTER TABLE` (`ADD`/`DROP COLUMN`, `RENAME TO`, `RENAME COLUMN`, `RENAME CONSTRAINT`, `SET`/`DROP NOT NULL`, `SET`/`DROP DEFAULT`, `ADD CHECK`, `DROP CONSTRAINT`, `ALTER COLUMN TYPE [USING ...]`), standalone distributed sequences (`CREATE`/`ALTER`/`DROP SEQUENCE`, `nextval`/`currval`/`lastval`/`setval`, `pg_sequences`), non-unique indexes, durable views (with transparent single-table view inlining), distributed materialized views (`CREATE`/`REFRESH [CONCURRENTLY]`/`DROP MATERIALIZED VIEW`, `pg_matviews`), distributed `ANALYZE`, cross-gateway `LISTEN`/`NOTIFY`, `MERGE INTO ... RETURNING`, `ON CONFLICT ... RETURNING`, `UPDATE ... FROM`, `DELETE ... USING`, transactional `EXPLAIN ANALYZE SELECT`, atomic shard-side SSI validation (`IsolationSerializable`), interactive transaction idle/lifetime reaping (`25P03`), queryable `pg_catalog.*` virtual tables, and streaming chunked `COPY FROM` via `SET vibedb.copy_chunk_rows = N` (default `0` stays strictly atomic at 64 rows). It still refuses multi-column `PRIMARY KEY`/`UNIQUE`/`FOREIGN KEY`, multi-column/partial/`INCLUDE` `CREATE UNIQUE INDEX`, `CREATE TABLE ... USING`, `ALTER TABLE ADD CONSTRAINT FOREIGN KEY`, `ALTER TABLE ADD COLUMN` with `NOT NULL`/defaults/constraints, `INSERT ... SELECT ... ON CONFLICT DO UPDATE`, `SELECT ... FOR UPDATE/SHARE`, and DDL inside a transaction block. See [PostgreSQL wire](docs/api/pgwire.md) and the [SQL reference](docs/reference/sql.md).
- Follower reads support both bounded-staleness `ReadStale` and timestamped historical snapshots via `SELECT ... AS OF SYSTEM TIME` (`'-5s'`, RFC3339, nanosecond timestamps, or `follower_read_timestamp()`) backed by per-group before-image windows (`AsOfReadCut`), propagating a single pinned gateway HLC read cut and `ReadAsOf` flag across multi-group joins (verified end-to-end on live 3-node RF3 process clusters); strict `AS OF` reads fail closed (`AsOfHistoryUnavailableError` / `ErrAsOfNotClosed`) rather than falling back to latest state when history is unavailable.
- With a finite memory bound (`-max-memory-bytes` or a cgroup limit, with `RefreshCgroupMemoryLimit()` for live container resizes), a node enforces all four shares of one memory plan (`SharePageCache`, `ShareQuery`, `ShareRaft`, `ShareConnections`): SQL read workspaces and `.tin` index builds/compactions reserve from `ShareQuery`; PostgreSQL sessions and retained prepared-statement/portal buffers reserve from `ShareConnections` (refusing excess with SQLSTATE `53200` while leaving `CancelRequest` unblocked); Raft groups reserve baseline state via recovery-safe `ReserveAtLeast` and inflight proposal payloads via `TryReserve` against `ShareRaft`; and SQL table page-cache arenas shrink to fit `SharePageCache` while evicting clean unpinned pages back to the OS (`MADV_DONTNEED`) under share pressure or watermark trips alongside cancelling the largest running SQL reads (holding at least 1 MiB). PostgreSQL clients see memory refusals/sheds as SQLSTATE `53200` and free-disk watermark refusals (checked at admission, before streaming `COPY FROM` chunks, and before online compaction) as SQLSTATE `53100`. Go runtime overhead remains covered by headroom, so the kernel OOM killer and `RLIMIT_NOFILE` remain the hard ceilings. Without a bound nothing is reserved or shed.

The full list is in [known limitations](docs/status.md#known-limitations) and
[defaults and limits](docs/reference/limits.md).

## Performance

The [performance guide](docs/performance.md) describes the benchmark harnesses
and how measurements should be compared. Methods for specific comparisons are
in [benchmark methods](docs/benchmarks/README.md). The
[competitive registry](bench/competitive/RESULTS.md) has no endorsed entries.

## Documentation

- [Documentation index](docs/README.md)
- [API guides](docs/api/README.md): native Go, search, typed queries, `database/sql`, and PostgreSQL wire
- [Architecture](docs/architecture.md) and [design guide](docs/design/README.md)
- [Operator guide](docs/operations/README.md)
- [Reference](docs/reference/README.md): SQL, CLI, protocols, and limits
- [Developer guide](docs/development/README.md)

## Build and test

You need Go 1.27 or newer. The `Makefile` sets `GOEXPERIMENT=simd`. For a
portable build without SIMD, pass `GOEXPERIMENT=nosimd`.

```sh
make build       # go build ./...
make test        # go test ./...
make vet         # go vet ./...
make bench       # a small set of microbenchmarks
make docs-check  # check Markdown links and structure
```

See [build and test](docs/development/build-and-test.md),
[Contributing](CONTRIBUTING.md), and [Security](SECURITY.md).

## License

No project license is published. The `LICENSE-*` files cover the
third-party code included in this repository; see
[source provenance](docs/provenance.md).
