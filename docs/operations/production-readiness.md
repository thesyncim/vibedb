# Deployment readiness and topology

[Documentation](../README.md) / [Operations](README.md) / Deployment readiness

VibeDB is pre-release development software with no production support window.
The table names the CI evidence behind each operator workflow and what an
evaluation deployment must provide externally. A listed gate describes what
the workflow checks, not that its latest run passed.

## Workflow maturity

| Workflow | Status | CI evidence | Guide |
| --- | --- | --- | --- |
| Local RF3 start, SQL write, restart | Development | `ci.yml` (`portable-rf3`, Linux & macOS) | [Local cluster](local-cluster.md) |
| Process kills, partitions, exact replay | Linux process gate | `durable-rf3-external.yml`, `durable-rf3-multirelation.yml` | [Node failure](node-failure.md) |
| Online 3 → 4 → 3 node scaling | Linux process gate (`shared-runner` bounds) | `seamless-scale-in-out.yml` | [Scaling](scaling.md) |
| Automatic hot-shard split | Linux process gates for one split (PK-only base relation; base relation with local and remote unique global index) for repeated splits of the default table across a restart (child, retained root again, and two levels down), and for a split, child split, and restart of a table with local and global indexes | `dev-hot-split.yml`, `ci.yml` (`hot-shard-mutation`), `internal/splitcontroller`, `internal/rangesplit`, `internal/replicatedstate`, `sql/driver` | [Hot-shard splits](hot-shard-splits.md) |
| Live backup & fresh-identity restore | Linux process gate (restore serving and failover) + HLC-consistent live backup | `restore-rf3-external.yml`, `internal/clusterbackup`, `internal/clusterbackupservice`, `internal/gatewayruntime` (`vibedb cluster backup --consistent`, LZ4, parallel collect, streaming SHA-256 verify) | [Backup & restore](backup-restore.md) |
| Raft log archiving & point-in-time restore | Development | `internal/pitr` tests (`"VPIT"` LZ4, SHA-256 chain, gap records, chunked >64 MiB replay, batched `restored.vdb` commits, S3 SigV4 / filesystem stores), `cmd/vibedb` `cluster pitr` (`status`/`prune`/`export`/`restore`) & `cmd/vibedb-shard` archiver tests, `internal/raftmember` checkpoint-hold test; no end-to-end process test | [Backup & restore](backup-restore.md#raft-log-archiving-and-wal-export) |
| Interactive multi-shard 2PC, HLC global MVCC & RF3 follower reads | Development | `internal/hlc`, `internal/distributedtxn`, `internal/raftservice`, `shardservice`, `gateway`, `pgwire` tests (atomic shard-side SSI validation under `IsolationSerializable`, idle/lifetime transaction reaper `25P03`, `ReadFollower`/`ReadStale` with EWMA-band follower load balancing, `AS OF SYSTEM TIME`, replicated closed timestamps); `stale-read-rf3.yml` (`TestStaleReadRF3ProcessQualification`) runs bounded-staleness and follower reads through the shipped `vibedb cluster dev` binary over PostgreSQL wire, Linux | [Distributed transactions](../design/distributed-transactions.md) |
| Distributed FTS, DML & cluster SQL | Development | `gateway`, `shardservice`, `pgwire`, `internal/tin`, `internal/hnsw`, `internal/sparsevec`, `internal/colbert`, `internal/hybrid`, `internal/pgfts`, `internal/trgm`, `internal/rangeidx`, `internal/sqlfunc`, `internal/wasmext`, `internal/pgdump` tests (global BM25, SIMD vector/hybrid/PG-FTS/trigram/range engines, extensions & UDFs, `pg_dump` + `vibedb import`, CAS-fenced DML, distributed pessimistic row locks Op-18 `FOR UPDATE`/`SKIP LOCKED`/`NOWAIT`, transactional DDL, cluster-wide durable CAS RBAC, session temp tables, `MERGE INTO ... RETURNING`, `ON CONFLICT ... RETURNING`, `UPDATE ... FROM`, `DELETE ... USING`, transactional `EXPLAIN ANALYZE SELECT`, standalone sequences, transparent view inlining, materialized views, `ANALYZE`, cross-gateway `LISTEN`/`NOTIFY`) | [Search](../api/search.md) |
| Single schema generation rollout & online DDL | Development | Unit & process tests (`gateway`, `sql/driver`, `internal/gatewayruntime`: full RF3 `ALTER TABLE` parity, online single-column `CREATE UNIQUE INDEX`, and transactional DDL) | [Schema rollouts](schema-rollouts.md) |
| Kubernetes Kind topology & reconciling operator | Kind gate (static topology) + `VibeDBCluster` reconciling operator | `ci.yml` (`kubernetes-rf3`), `cmd/vibedb-operator reconcile`, `internal/kubeoperator` (`reconciler_test.go`, `operator_upgrade_e2e_test.go`), `cmd/vibedb-kube-qualify` (`reconcile_qualify_test.go`) | [Kubernetes](kubernetes.md) |
| Ground-truth & differential verification | Development / Nightly CI | `internal/sqloracle`, `internal/sqllogictest`, `internal/tpch` test harnesses (CI `unit (core)` shard), `integration/pgcompat` (`vibedb-pgdiff`), `internal/raftsim`, `internal/histcheck`, `internal/snapshotmodel` | [Testing strategy](../development/testing-strategy.md) |
| Embedded backup, verify, salvage, repack | Development | `cmd/vibedb-verify` tests | [Embedded backup](embedded-backup.md), [Verification](verification.md) |
| Rolling mixed-build upgrades | Development (E2E qualified within compatibility window) | `internal/clusterversion` (`qualification_test.go`), `internal/gatewayruntime` (`rolling_upgrade_e2e_test.go`, `upgrade_coordinator_test.go`), `internal/kubeoperator` (`operator_upgrade_e2e_test.go`); RF3 backups still require matching wire/disk grammar on restore | [Upgrades](upgrades.md) |

## Physical node topology

Each physical node runs one `vibedb-shard serve-node` process with one shared
node log (the manifest accepts up to 4,096 groups), replicas for its assigned
RF3 groups, and an embedded frontend. The largest group count a checked-in
process test serves is seven, in `TestGatewayDevRepeatedSplitsOnDefaultTable`
(catalog, request ledger, and a table root with four split children, one
`serve-rf3` process per replica rather than shared node logs).

- **Six mTLS endpoints per node:** Raft peer, RF3 native, snapshot transfer,
  replica control, gateway control, and frontend native client listener.
- **PostgreSQL wire & SQL RBAC:** Loopback Trust by default, or remote TLS +
  SCRAM-SHA-256 (`PGTLSConfig` + `PGUsers` and cluster-wide durable CAS RBAC:
  `CREATE`/`ALTER`/`DROP ROLE`, `GRANT`/`REVOKE`, `SET ROLE`, `pg_roles`, and
  `\du` across both embedded and RF3 cluster gateways).
- **Storage space reclamation & compression:** Durable files use transparent
  LZ4 overflow page compression and adaptive growable `.rjournal` recovery
  journals (`internal/storeio`), reclaiming space inline at commit and
  checkpoint and truncating the file tail, including safe WAL-backed tail
  `ftruncate` reclamation on RF3 shards (no background compactor thread).
- **Controller HA (opt-in):** a CAS-fenced active-standby controller lease
  (`internal/controllerlease`) runs only when `-controller-lease-dir` names a
  directory shared by every frontend; the flag defaults to empty and
  `vibedb cluster dev` never sets it. A standby takes over when its own wall
  clock passes the holder's recorded wall-clock expiry.
  Tests are in-process only (`internal/controllerlease`,
  `internal/gatewayruntime`); no process test fails over a lease.
- **PKI & policy tooling:** `vibedb cluster init-operator`, `init-node`,
  `rotate-cert`, and `policy (show|grant|revoke)` manage credentials and
  capabilities from an existing cluster CA; a `rotate-cert --reuse-key`
  renewal is applied to a running process with `SIGHUP`
  ([CLI](../reference/cli.md#pki-policy-and-version)).
- **Observability:** Prometheus `/metrics`, `/healthz`, `/readyz`,
  OpenTelemetry OTLP/HTTP distributed tracing (`--otel-endpoint`,
  `--otel-service-name`, `--otel-sample-ratio`; zero-alloc noop tracer when
  unset), `/debug/v1/stat_statements` and `/debug/v1/stat_activity` (with
  `?cluster=true` peer fan-out), slow-query logging, `pg_stat_*`, and
  `vibedb cluster doctor` ([observability](observability.md)).

## Operator responsibilities

1. **Multi-host placement & supervision:** Deploy across failure domains with
   your own process supervisor (`vibedb cluster dev` is single-host and stops
   all nodes on any child exit).
2. **External CA & secret storage:** Manage root CA lifecycle and distribute
   WAL/ACK keys securely.
3. **Exact-build rollouts:** Keep every process on the same commit.
4. **Off-host backups & alerting:** Copy server-local backups off-host; scrape
   `/metrics`. With a finite memory bound the node enforces all four shares of
   one memory plan (`SharePageCache`, `ShareQuery` including `.tin` full-text
   builds/compactions, `ShareRaft`, and `ShareConnections`), evicts clean
   unpinned page-cache pages (`MADV_DONTNEED`), and sheds the largest SQL reads
   above the watermark; Go runtime overhead (covered by headroom) and outbound
   connection pools are not reserved, and the kernel OOM killer and
   `RLIMIT_NOFILE` remain the hard ceilings
   ([defaults and limits](../reference/limits.md#process-memory-and-file-descriptors)).

## Source map

- [cmd/vibedb-shard/serve_node.go](../../cmd/vibedb-shard/serve_node.go) · [cmd/vibedb/cluster_dev_physical.go](../../cmd/vibedb/cluster_dev_physical.go) · [internal/serviceauthz/load.go](../../internal/serviceauthz/load.go)
- [internal/pitr/pitr.go](../../internal/pitr/pitr.go) · [internal/distributedtxn/interactive.go](../../internal/distributedtxn/interactive.go)
