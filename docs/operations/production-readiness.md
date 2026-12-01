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
| Live backup & fresh-identity restore | Linux process gate (restore serving and failover) | `restore-rf3-external.yml` | [Backup & restore](backup-restore.md) |
| Raft log archiving & WAL export (no point-in-time restore) | Development | `internal/pitr` tests (`"VPIT"` LZ4, SHA-256 chain, gap records, S3 SigV4 / filesystem stores), `cmd/vibedb-shard` archiver tests, `internal/raftmember` checkpoint-hold test; no process test | [Backup & restore](backup-restore.md#raft-log-archiving-and-wal-export) |
| Interactive transactions on the request ledger & RF3 follower reads | Development | `internal/distributedtxn`, `internal/raftservice` (two gateways and coordinator abandonment on real RF3 owners), `shardservice`, `gateway`, `pgwire` tests (`ReadFollower` and `ReadStale` reads, closed-timestamp propagation); `stale-read-rf3.yml` (`TestStaleReadRF3ProcessQualification`) runs bounded-staleness and follower reads through the shipped `vibedb cluster dev` binary over PostgreSQL wire, Linux; `TestPGXClusterEndpoint` (`ci.yml`) commits, rolls back and conflicts (`40001`) interactive transactions through `vibedb cluster dev`, with no fault injection | [Distributed transactions](../design/distributed-transactions.md) |
| Distributed FTS & RF3 distributed DML | Development | `gateway`, `shardservice`, `internal/tin` tests (global BM25, CAS-fenced DML) | [Search](../api/search.md) |
| Single schema generation rollout | Development | Unit & process tests | [Schema rollouts](schema-rollouts.md) |
| Kubernetes Kind topology | Kind gate (static topology); no reconciling operator exists | `ci.yml` (`kubernetes-rf3`) | [Kubernetes](kubernetes.md) |
| Ground-truth & differential verification | Development / Nightly CI | `internal/sqloracle`, `internal/sqllogictest`, `internal/tpch` test harnesses (CI `unit (core)` shard), `integration/pgcompat` (`vibedb-pgdiff`), `internal/raftsim`, `internal/histcheck`, `internal/snapshotmodel` | [Testing strategy](../development/testing-strategy.md) |
| Embedded backup, verify, salvage, repack | Development | `cmd/vibedb-verify` tests | [Embedded backup](embedded-backup.md), [Verification](verification.md) |
| Rolling mixed-build upgrades | Not supported | None; `cluster version --check-peers` checks version strings you type, not running nodes | [Upgrades](upgrades.md) |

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
  SCRAM-SHA-256 (`PGTLSConfig` + `PGUsers` with SQL-only capabilities), plus
  durable SQL roles and lock-free COW table-level RBAC (`CREATE`/`ALTER`/
  `DROP ROLE`, `GRANT`/`REVOKE`, `SET ROLE`).
- **Storage space reclamation:** Durable files reclaim space inline at commit
  and checkpoint and truncate the file tail (no background compactor thread).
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
  slow-query logging, and `pg_stat_*`. There is no distributed tracing
  ([observability](observability.md)).

## Operator responsibilities

1. **Multi-host placement & supervision:** Deploy across failure domains with
   your own process supervisor (`vibedb cluster dev` is single-host and stops
   all nodes on any child exit).
2. **External CA & secret storage:** Manage root CA lifecycle and distribute
   WAL/ACK keys securely.
3. **Exact-build rollouts:** Keep every process on the same commit.
4. **Off-host backups & alerting:** Copy server-local backups off-host; scrape
   `/metrics`. With a finite memory bound the node reserves statement and
   page-cache memory and sheds the largest statements above the watermark,
   but Raft and connection buffers, Go runtime overhead, and full-text builds
   are not reserved; the kernel OOM killer and `RLIMIT_NOFILE` remain the
   hard ceilings
   ([defaults and limits](../reference/limits.md#process-memory-and-file-descriptors)).

## Source map

- [cmd/vibedb-shard/serve_node.go](../../cmd/vibedb-shard/serve_node.go) · [cmd/vibedb/cluster_dev_physical.go](../../cmd/vibedb/cluster_dev_physical.go) · [internal/serviceauthz/load.go](../../internal/serviceauthz/load.go)
- [internal/pitr/pitr.go](../../internal/pitr/pitr.go) · [internal/distributedtxn/interactive.go](../../internal/distributedtxn/interactive.go)
