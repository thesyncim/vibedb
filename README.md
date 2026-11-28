# VibeDB

VibeDB is a pure-Go, GC-invisible, SIMD-accelerated SQL, JSON/JSONB, and
full-text search database with **zero background compactor**—delivering
predictable tail latency through automatic inline O(live) space
reclamation and power-safe `ftruncate` tail truncation. Embed it in-process via
native Go or `database/sql`, expose it over the PostgreSQL v3 wire protocol
(`pgwire`), or run the same storage engine as a horizontally scalable Multi-Raft
RF3 cluster.

[Get started](docs/getting-started.md) · [Docs](docs/README.md) ·
[APIs](docs/api/README.md) · [Design](docs/design/README.md) ·
[Operations](docs/operations/README.md) · [Reference](docs/reference/README.md) ·
[Benchmarks](docs/performance.md)

> **Status:** Pre-release development software. APIs, wire protocols, and disk
> formats may change between commits. Pin a revision and keep binaries and data
> on the same build; see [stability and compatibility](docs/status.md).

## Why VibeDB

### SQL and PostgreSQL compatibility

- **Rich SQL DDL & DML:** Sequences (`SERIAL`, `IDENTITY`, `nextval`), foreign
  keys with all five `ON DELETE`/`ON UPDATE` actions and `SAVEPOINT` atomicity,
  `GENERATED ALWAYS AS (...) STORED` columns, `MERGE INTO ... RETURNING`,
  `CREATE OR REPLACE VIEW`, materialized views, and `ANALYZE` with O(1)
  HyperLogLog cardinality statistics.
- **PostgreSQL v3 wire (`pgwire`):** `psql`, `pgx`, `lib/pq`, and JDBC support
  with TLS + SCRAM-SHA-256, `LISTEN`/`UNLISTEN`/`NOTIFY`/`pg_notify` pub/sub,
  `COPY FROM`/`COPY TO`, native zero-alloc binary/text `DataRow` streaming,
  `pg_stat_activity`, `pg_stat_statements`, and ORM/`psql` catalog introspection
  (`pg_sequences`, `pg_matviews`, `information_schema.*`).
- **Durable access control:** Persistent SQL roles and lock-free copy-on-write
  table-level RBAC (`CREATE`/`ALTER`/`DROP ROLE`, `GRANT`/`REVOKE`, `SET ROLE`).

### Storage, compression, and GC-invisibility

- **Typed columnar & compact extents:** `VCS1` finer leaf extents (`4–64 KiB`,
  **24.1%** disk/RAM savings) and `VCSB` typed columnar stripes
  ([`internal/columnbatch`](internal/columnbatch): **26.8×** smaller than JSON,
  **69 GB/s** SIMD `SumFloat64` / **39 GB/s** `SumInt64`, **0 Go pointers/cell**).
- **Zero-`encoding/json` JSON/JSONB:** Powered by `vibejson` across all library
  packages with canonical JSON encoding and zero standard-library `encoding/json`
  usage in library code.
- **Zero background compactor:** Automatic inline O(live) space
  reclamation (25% dead-space trigger) and power-safe `ftruncate` tail
  truncation eliminate compaction pauses; hot engine metadata lives in flat
  zero-pointer slabs (`journalDeltaDescs`, `primaryLiveTable`,
  `primaryExactEpoch`).
- **Hardware SIMD & compact keys:** Hardware SIMD CRC32C (**53.7 GB/s** on ARM64
  PMULL / AMD64 PCLMUL), base-100 packed order-preserving keys
  ([`internal/orderedkey`](internal/orderedkey) and
  [`distribution/tuple.go`](distribution/tuple.go)), and [`internal/tin`](internal/tin)
  full-text search (`RWMutex` concurrent readers, `d-1`/`tf-1` bitpacking, exact
  Block-Max WAND, **173×** faster cached distributed FTS stats).

### Horizontal scalability and durability

- **High-density Multi-Raft RF3:** Quiescent idle ranges (**50,800×** faster at
  1,024 idle groups), sharded `raftserve.Registry` (**5.51×** at 16 cores),
  per-peer sharded `rafttransport` (**1.79 GB/s**, 0 allocs), **20.3×** LZ4
  `NodeStore` WAL compression, **38.2×** single-pass LZ4 snapshots, and
  **43.8×** `"VBXB"` columnar LZ4 exchange blocks.
- **Elastic topology & distributed transactions:** Up to **4,096** groups/shards,
  parallel shard-disjoint hot-shard splits and rebalance, active-standby
  controller leases ([`internal/controllerlease`](internal/controllerlease)),
  exactly-once write recovery, and interactive multi-shard 2PC with HLC global
  MVCC ([`internal/hlc`](internal/hlc),
  [`internal/distributedtxn`](internal/distributedtxn); **7.73×** group-commit
  journal IOPS).
- **Cloud-native operations:** Continuous PITR
  ([`internal/pitr`](internal/pitr) `"VPIT"`: **1.55 GB/s** LZ4, **9.14×**
  compression, SHA-256 chain, zero-dep S3 SigV4), zero-dep OpenTelemetry
  OTLP/HTTP tracing ([`internal/tracing`](internal/tracing)), and a zero-dep
  Kubernetes reconciling operator ([`internal/k8soperator`](internal/k8soperator)).
- **Power-safe durability:** Domain-separated SHA-256 integrity envelopes
  (`.catalog`/`.sequences`), crash-ordered online compaction, torn-EOF tail
  recovery (`seglog` and `distributedtxn`), and ancestor directory `fsync`s.

### Verification and ground-truth oracles

- **SQLancer metamorphic & differential oracles** ([`internal/sqloracle`](internal/sqloracle)):
  TLP, NoREC, DQP, DML-interleaved index/FK/sequence/generated-column/`MERGE`
  oracles, and `pgwire` differential checking.
- **SQLLogicTest** ([`internal/sqllogictest`](internal/sqllogictest)): embedded
  ground-truth corpus and external 7M-query runner hook.
- **Live PostgreSQL 18.6 differential oracle** ([`integration/pgcompat`](integration/pgcompat/README.md)):
  grammar-guided `vibedb-pgdiff` oracle plus pinned PG 18.6 regression suite.
- **TPC-H, Chaos DST, and fuzzing:** 14-query TPC-H ground-truth suite
  ([`internal/tpch`](internal/tpch)), Multi-Raft Chaos DST
  ([`internal/raftsim`](internal/raftsim)), and **125** Go fuzz targets (see
  [testing strategy](docs/development/testing-strategy.md)).

## Quick start (embedded Go)

Requires Go 1.27+ (see [go.mod](go.mod)).

```go
package main

import (
	"errors"
	"fmt"
	"log"

	"github.com/thesyncim/vibedb"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() (err error) {
	db, err := vibedb.Open("./data")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()

	users := db.Collection("users")
	if _, err := users.Put("user:1", []byte(`{"name":"Ada","team":"compiler"}`)); err != nil {
		return err
	}

	doc, found, err := users.Get("user:1")
	if err != nil {
		return err
	}
	fmt.Printf("found=%t doc=%s\n", found, doc)
	return nil
}
```

The default `Durable` profile syncs each mutation's recovery record before
returning, canonicalizes stored JSON, and creates collections on first write.
See the [embedded tutorial](docs/getting-started.md) for reopen verification and
close semantics.

## Interfaces

| Interface | Use for | Guide |
| --- | --- | --- |
| Native Go (`vibedb`) | Embedded JSON collections, exact indexes, serializable transactions, zero-compactor inline reclamation | [Native API](docs/api/native.md) |
| Full-text search (`tin`) | Embedded & distributed BM25 TINQL search (`==>`, `SCORE()`), SIMD Block-Max WAND, `.tin` sidecars | [Search](docs/api/search.md) |
| Typed queries (`query`) | Reusable compiled plans, explicit snapshots, bounded workspaces | [Query API](docs/api/query.md) |
| `database/sql` | Embedded SQL tables, sequences, FKs, generated cols, views/matviews, `MERGE`, RBAC, Go connection pooling | [SQL API](docs/api/sql.md) |
| PostgreSQL wire (`pgwire`) | `psql`, `pgx`, `lib/pq`, JDBC; TLS + SCRAM, `LISTEN`/`NOTIFY`, `COPY`, binary `DataRow`, `pg_stat_*` | [pgwire](docs/api/pgwire.md) |
| RF3 cluster | Multi-Raft RF3 SQL, HLC global MVCC 2PC, distributed FTS, continuous PITR, online splits & scaling | [Local cluster](docs/operations/local-cluster.md) |

SQL uses the VibeDB dialect, not full PostgreSQL; check the
[SQL reference](docs/reference/sql.md) before porting queries.

## Architecture at a glance

```mermaid
flowchart LR
    Client["Go / SQL / pgwire"] --> Frontend["Gateway / Frontend<br/>catalog pin, planning, HLC, request ID"]
    Frontend --> Local["Execution lanes & RF3 Raft groups<br/>catalog, request ledger, data shards"]
    Local --> Log["Shared node log (LZ4 WAL, one sync / wave)"]
    Local --> Store["Durable collections<br/>VCS1/VCSB, inline reclaim, exact & tin indexes"]
    Local <--> Peers["Peer nodes (mTLS, sharded transport)"]
```

- **Embedded engine:** Readers pin immutable generations; mutations publish
  documents and exact indexes atomically; inline O(live) reclamation
  and `ftruncate` keep disk footprint tight without a background compactor;
  multi-collection transactions are serializable and crash-atomic.
- **Distributed cluster:** Every shard, the catalog, and the request ledger is
  an independent RF3 Raft group (up to 4,096 groups/shards with quiescent idle
  ranges) sharing a physical node's LZ4-compressed WAL and execution lanes.
  Durable request identities give exactly-once write recovery, interactive
  multi-shard transactions use HLC global MVCC with 2PC recovery, and
  active-standby controller leases drive parallel shard-disjoint splits,
  rebalance, and scale-out/scale-in without downtime.
- **Observability & operations:** Prometheus `/metrics`, `/healthz`, `/readyz`,
  zero-dep OpenTelemetry OTLP/HTTP tracing, `ResourceGuard` admission
  watermarks, slow-query observer, `pg_stat_activity`/`pg_stat_statements`,
  continuous `"VPIT"` PITR archiving, Kubernetes reconciling operator, and
  the `vibedb cluster` operator CLI (`init-operator`, `init-node`,
  `rotate-cert`, `policy`, `version --check-peers`, `join`, `rebalance`,
  `decommission`, `status`).

Read [Architecture](docs/architecture.md), the
[Design guide](docs/design/README.md), and
[Deployment readiness](docs/operations/production-readiness.md) for invariants,
failure models, and operator evidence levels.

## Key boundaries

- **No cross-build format stability yet:** Rolling mixed-build upgrades and
  cross-build restore are not qualified end-to-end (use
  `vibedb cluster version --check-peers` for pre-flight window checks).
- **Multi-group read cuts & follower reads:** Multi-group scatter-gather reads
  propagate a shared `hlc.ReadCut` snapshot (`internal/hlc`), interactive
  multi-shard transactions (`internal/distributedtxn`) provide HLC global MVCC
  with 2PC recovery, and live 3-node Raft RF3 clusters support automatic
  leader-to-follower closed-timestamp propagation (`internal/raftservice`,
  `181 ns/op, 0 allocs/op`, quiescent-safe) and zero-alloc `ReadStale` SQL
  follower reads (`shardservice` + `gateway`, `1,918 ns/op, 0 allocs/op`, with
  lagging-follower skip and leader fallback) alongside causal `ReadSession`
  reads.
- **Online splits:** Base-relation splits are Linux process-qualified
  (`dev-hot-split.yml`), and repeated descendant splits (retained and
  non-retained children) plus unique/non-unique global-index splits with atomic
  capture retirement and crash/reopen recovery are qualified across
  `internal/splitcontroller`, `internal/rangesplit`, `internal/replicatedstate`,
  and `sql/driver`; multi-process Linux launcher qualification for global-index
  and descendant splits is the remaining ops step.
- **Full-text search:** `tin` FTS streams on-disk postings via `io.ReaderAt`
  `SealedReader` `.tin` sidecars (~93.3% / 14.9× lower Go heap vs full-heap
  hydration, with lazy hydration on mutation); distributed `==>` and global
  BM25 `SCORE()` are development-grade.
- **PostgreSQL wire:** Covers selected client flows, not full PostgreSQL SQL,
  catalog, or extension compatibility.

See [stability and compatibility](docs/status.md),
[defaults and limits](docs/reference/limits.md), the generated
[embedded capability matrix](docs/capabilities.md), and the
[distributed feature ledger](docs/distributed-feature-state.md).

## Build and test

```sh
make build
make test
```

`make` enables `GOEXPERIMENT=simd`; pass `GOEXPERIMENT=nosimd` for portable
builds (see [SIMD](docs/simd.md)). Read [Contributing](CONTRIBUTING.md), the
[developer guide](docs/development/README.md), the
[repository map](docs/development/repository-map.md), and
[Security](SECURITY.md). No project license is published; third-party notices in
`LICENSE-*` apply to their incorporated work.
