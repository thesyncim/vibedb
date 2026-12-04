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
  cluster. These include distributed transactions, follower reads, online
  splits and scaling, backup and restore, Raft log archiving, and a Kind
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
- TLS with SCRAM-SHA-256 authentication, `COPY`, `LISTEN`/`NOTIFY`, and SQL roles and grants.

Cluster and replication
- Multi-Raft replication with three replicas per group. Writes are exactly-once per authenticated request identity: native `exec_batch` requests and the gateway's internal durable-request outbox. A PostgreSQL client has no replay identity of its own; after an unknown outcome (`40003`) it must reconcile, not retry.
- Multi-shard transactions, follower reads, online splits, and online scaling.

Operations
- Prometheus metrics, health endpoints, slow-query logging, and `pg_stat_*` views.
- Backup and restore for embedded and cluster data, plus offline verification.
- Cluster CLI for certificates, joining nodes, rebalancing, and decommissioning.

## Limitations

- Data is only guaranteed to reopen with the exact build that wrote it. Back it up before you change builds.
- PostgreSQL compatibility is at the protocol level (v3 simple and extended query, TLS, SCRAM, COPY, LISTEN/NOTIFY), not full SQL parity. Plain column projections default to `json` (`OID 114`) for backward compatibility, or emit native PostgreSQL column OIDs (`text`, `int8`, `float8`, `bool`) when `SET vibedb.typed_results = on` is enabled on a session; date, time, UUID, and bytea columns are serialized as strings. There are no extensions, procedural code, or transactional DDL. CI runs `pgx`, `lib/pq`, and `psql` against the embedded server and `pgx` against the cluster endpoint. The cluster endpoint's online DDL takes one single-column primary key, column types, `NOT NULL`, literal/expression `DEFAULT`, column and table `CHECK` constraints, `ADD COLUMN`, non-unique indexes, and durable views (single-column `CREATE UNIQUE INDEX` is supported at provisioning); it refuses sequences, foreign keys, and online `CREATE UNIQUE INDEX`, and has no `pg_catalog` tables beyond discovery shims. See [PostgreSQL wire](docs/api/pgwire.md) and the [SQL reference](docs/reference/sql.md).
- Follower reads support both bounded-staleness `ReadStale` and timestamped historical snapshots via `SELECT ... AS OF SYSTEM TIME` (`'-5s'`, RFC3339, nanosecond timestamps, or `follower_read_timestamp()`) backed by per-group before-image windows (`AsOfReadCut`), propagating a single pinned gateway HLC read cut and `ReadAsOf` flag across multi-group joins (verified end-to-end on live 3-node RF3 process clusters); strict `AS OF` reads fail closed (`AsOfHistoryUnavailableError` / `ErrAsOfNotClosed`) rather than falling back to latest state when history is unavailable.
- With a finite memory bound (`-max-memory-bytes` or a cgroup limit, with `RefreshCgroupMemoryLimit()` for live container resizes), a node reserves SQL read workspaces, `.tin` full-text index builds and compactions, and SQL table page-cache arenas (shrinking overlay-backed SQL tables down to their bounded overlay floor to fit `SharePageCache`) from one memory plan, refuses work that does not fit, and cancels the largest running SQL reads (holding at least 1 MiB) when sampled memory crosses the watermark; PostgreSQL clients see these and watermark refusals as SQLSTATE `53200` (`53100` for the free-disk watermark). Raft and connection buffers are reported against the plan, and Go runtime overhead remains covered by headroom, so the kernel OOM killer is still the last ceiling. Without a bound nothing is reserved or shed.
- Free-disk limits are admission control for new requests, not hard caps; the kernel and `RLIMIT_NOFILE` remain the ceilings.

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
