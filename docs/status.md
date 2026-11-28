# Stability and compatibility

[Documentation](README.md) / Stability

VibeDB is unreleased development software. APIs, SQL behavior, wire protocols,
and on-disk formats can change between commits. Evaluate a pinned revision and
keep binaries, documentation, and data directories on the same build.

## Interface maturity

| Interface | Current scope | Primary boundary |
| --- | --- | --- |
| Native Go (`vibedb`) | JSON collections, exact indexes, `tin` full-text indexes, typed queries, serializable transactions, automatic inline O(live) space reclamation & tail truncation (zero background compactor) | API and disk format can change |
| Full-text search (`tin`) | TINQL `==>` and BM25 `SCORE()` in Go, SQL, `pgwire`, and RF3 distributed gateway (exact global BM25, SIMD AVX2/NEON, Block-Max WAND); SHA-256-checksummed `.tin` sidecars with `io.ReaderAt` `SealedReader` streaming | Read-only postings stream from `.tin` sidecars (~93.3% lower Go heap) with lazy hydration on mutation; transactions with staged writes reject `==>` |
| Typed queries (`query`) | Compiled plans over heap and durable stores with bounded workspaces | Source capabilities and result lifetimes differ |
| `database/sql` | Embedded VibeDB SQL, DDL (sequences, `SERIAL`/identity, foreign keys, `GENERATED ... STORED`, `CREATE OR REPLACE VIEW`, materialized views, `ANALYZE` HLL stats, durable roles/COW RBAC), `MERGE INTO ... RETURNING`, `COPY FROM`/`COPY TO`, transactions, savepoints | Bounded dialect; see [SQL reference](reference/sql.md) |
| PostgreSQL wire (`pgwire`) | Selected v3 flows, TLS + SCRAM, `LISTEN`/`UNLISTEN`/`NOTIFY`/`pg_notify`, `COPY FROM`/`COPY TO`, native binary/text `DataRow` streaming, ORM/`psql` catalog introspection (`pg_sequences`, `pg_matviews`, `information_schema.*`), `statement_timeout`, `idle_in_transaction_session_timeout`, `pg_stat_activity`, `pg_stat_statements`, `pg_cancel_backend`/`pg_terminate_backend` | Not full PostgreSQL SQL, catalog, extension, or ORM compatibility |
| RF3 cluster | Physical nodes with embedded gateways, independent Multi-Raft groups (up to 4,096 groups/shards, quiescent idle ranges), exactly-once writes, RF3 distributed DML (non-PK `UPDATE`/`DELETE`, `INSERT ... SELECT` with CAS fencing), distributed FTS, interactive multi-shard transactions with HLC global MVCC (`internal/hlc`, `internal/distributedtxn`), automatic closed-timestamp propagation and `ReadStale` follower reads (`internal/raftservice`, `shardservice`, `gateway`), continuous PITR WAL archiving (`internal/pitr` `"VPIT"`), zero-dep OTLP/HTTP tracing (`internal/tracing`), parallel shard-disjoint online splits/rebalance, online 3↔4 scaling, active-standby controller lease | Development-grade; Linux process qualifications; no rolling mixed-build upgrades |
| Kubernetes | Disposable Kind qualification helper (`cmd/vibedb-operator`) and zero-dep reconciling operator for `VibeDBCluster` (`internal/k8soperator`) | Kind lane validates static topology; reconciling operator lacks multi-zone production qualification |

Generated ledgers link features directly to code and tests:
[embedded capabilities](capabilities.md) and
[distributed feature state](distributed-feature-state.md). See
[deployment readiness](operations/production-readiness.md) for operator
evidence levels.

## Build and data compatibility

- Reopen data only with the exact commit that wrote it. Rolling mixed-build
  upgrades, downgrades, and cross-build restore are not yet qualified
  end-to-end (`internal/clusterversion` and `vibedb cluster version --check-peers`
  provide pre-flight version-window checks).
- Build identities require matching wire/disk grammar and symmetric capability
  agreement.
- Always take a restorable backup ([embedded](operations/embedded-backup.md) or
  [RF3](operations/backup-restore.md)) before changing builds; see
  [upgrades](operations/upgrades.md).

## Platform support

| Capability | Linux | macOS |
| --- | --- | --- |
| Embedded engine (all profiles) | Yes | Yes |
| RF3 create, serve, restart, replica replacement | Yes | Yes (`ci.yml` `portable-rf3`) |
| Quorum read-authority fast path | Default-on when clock qualifies | Unavailable (falls back to `ReadIndex`) |
| Process fault, scaling, split, and restore qualifications | Yes | Not run (process gates skip on Darwin) |

See [durability](durability.md) for per-platform sync barriers.

## Known limitations

- **JSON-only facade:** Root `vibedb` APIs require valid JSON documents;
  low-level opaque-value options are not uniform across facade write paths.
- **Full-text memory:** `.tin` sidecars enable zero-scan reopen and stream
  read-only postings via `io.ReaderAt` `SealedReader` (~93.3% / 14.9× lower Go
  heap vs full-heap hydration), hydrating lazily into RAM on mutation
  ([search](api/search.md#limitations)).
- **Online splits:** Base-relation splits are Linux process-qualified
  (`dev-hot-split.yml`), and repeated descendant splits (retained and
  non-retained children) plus unique/non-unique global-index splits with atomic
  capture retirement and crash/reopen recovery are qualified across
  `internal/splitcontroller`, `internal/rangesplit`, `internal/replicatedstate`,
  and `sql/driver`; multi-process Linux launcher qualification for global-index
  and descendant splits is the remaining ops step, and a split cannot relieve a
  single hot key ([topology changes](design/topology-changes.md#limitations)).
- **Cluster PKI & supervision:** `vibedb cluster init-operator`, `init-node`,
  `rotate-cert`, and `policy` bootstrap credentials from an existing CA, while
  external CA lifecycle and multi-host process supervision remain
  operator-provided.
- **Multi-group read cuts & follower reads:** Multi-group scatter-gather reads
  propagate a shared `hlc.ReadCut` snapshot (`internal/hlc`), interactive
  multi-shard transactions (`internal/distributedtxn`) provide HLC global MVCC
  with 2PC recovery, and live 3-node Raft RF3 clusters support automatic
  leader-to-follower closed-timestamp propagation (`internal/raftservice`) plus
  zero-alloc `ReadStale` SQL follower reads (`shardservice` + `gateway`, with
  lagging-follower skip and leader fallback; bounded-staleness follower reads
  are weaker than linearizable leader reads).
- **Resource bounds:** `internal/resourceguard` (`gateway.Options.ResourceGuard`)
  enforces process memory and disk admission watermarks; hard OS-level RSS and
  FD ceilings still require host/container limits. See
  [defaults and limits](reference/limits.md).

## Verification and compatibility

- **CI qualification:** See [qualification workflows](qualification/README.md)
  for every workflow's bounds, runner, and pass criteria. Note that
  `seamless-scale-in-out.yml` runs the `shared-runner` profile in CI, not the
  stricter `dedicated` hardware latency targets.
- **Ground-truth & differential verification:** SQLancer metamorphic and
  DML-interleaved oracles (`internal/sqloracle`), SQLLogicTest runner and
  embedded corpus (`internal/sqllogictest`), live PostgreSQL 18.6
  grammar-guided differential oracle (`integration/pgcompat` `vibedb-pgdiff`,
  tracking semantic differences rather than certifying upstream PG parity; see
  [`integration/pgcompat`](../integration/pgcompat/README.md)), 14-query TPC-H
  correctness and analytical suite (`internal/tpch`), and Multi-Raft Chaos DST
  fuzzer (`internal/raftsim`).
- **Benchmarks:** See [performance](performance.md) and
  [benchmark methods](benchmarks/README.md). The
  [competitive registry](../bench/competitive/RESULTS.md) has no endorsed
  entries.
- **License and security:** No project license is published; third-party
  `LICENSE-*` files apply to incorporated work ([provenance](provenance.md)).
  See [Security](../SECURITY.md) for reporting and trust boundaries.
