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
| Continuous PITR WAL archiving & replay | Development | `internal/pitr` tests (`"VPIT"` LZ4, SHA-256 chain, S3 SigV4 / filesystem stores) | [Backup & restore](backup-restore.md) |
| Interactive multi-shard 2PC, HLC global MVCC & RF3 follower reads | Development | `internal/hlc`, `internal/distributedtxn`, `internal/raftservice`, `shardservice`, `gateway`, `pgwire` tests (`ReadFollower` and `ReadStale` reads, closed-timestamp propagation); no process test runs a follower read through a shipped binary | [Distributed transactions](../design/distributed-transactions.md) |
| Distributed FTS & RF3 distributed DML | Development | `gateway`, `shardservice`, `internal/tin` tests (global BM25, CAS-fenced DML) | [Search](../api/search.md) |
| Single schema generation rollout | Development | Unit & process tests | [Schema rollouts](schema-rollouts.md) |
| Kubernetes Kind topology & reconciling operator | Kind gate (static topology) / Development (operator) | `ci.yml` (`kubernetes-rf3`), `internal/k8soperator` tests | [Kubernetes](kubernetes.md) |
| OpenTelemetry OTLP/HTTP tracing | Development | `internal/tracing` tests (no third-party dependency; `TestDisabledAndUnsampledZeroAllocs` asserts zero allocations when disabled or unsampled) | [Observability](observability.md) |
| Ground-truth & differential verification | Development / Nightly CI | `internal/sqloracle`, `internal/sqllogictest`, `integration/pgcompat` (`vibedb-pgdiff`), `internal/tpch`, `internal/raftsim` | [Testing strategy](../development/testing-strategy.md) |
| Embedded backup, verify, salvage, repack | Development | `cmd/vibedb-verify` tests | [Embedded backup](embedded-backup.md), [Verification](verification.md) |
| Rolling mixed-build upgrades | Not supported | Pre-flight version check only (`cluster version`) | [Upgrades](upgrades.md) |

## Physical node topology

Each physical node runs one `vibedb-shard serve-node` process with one shared
node log (up to 4,096 groups/shards; checked-in dev/CI manifests run smaller
topologies), replicas for its assigned RF3 groups, and an embedded frontend.

- **Six mTLS endpoints per node:** Raft peer, RF3 native, snapshot transfer,
  replica control, gateway control, and frontend native client listener.
- **PostgreSQL wire & SQL RBAC:** Loopback Trust by default, or remote TLS +
  SCRAM-SHA-256 (`PGTLSConfig` + `PGUsers` with SQL-only capabilities), plus
  durable SQL roles and lock-free COW table-level RBAC (`CREATE`/`ALTER`/
  `DROP ROLE`, `GRANT`/`REVOKE`, `SET ROLE`).
- **Storage space reclamation:** Durable files reclaim space inline at commit
  and checkpoint and truncate the file tail (no background compactor thread).
- **Controller HA:** CAS-fenced active-standby controller lease failover
  (`internal/controllerlease`) is wired into `gatewayruntime` and `serve-node`.
- **PKI & policy tooling:** `vibedb cluster init-operator`, `init-node`,
  `rotate-cert`, and `policy (show|grant|revoke)` manage credentials and
  capabilities from an existing cluster CA; a `rotate-cert --reuse-key`
  renewal is applied to a running process with `SIGHUP`
  ([CLI](../reference/cli.md#pki-policy-and-version)).
- **Observability & tracing:** Prometheus `/metrics`, `/healthz`, `/readyz`,
  slow-query logging, `pg_stat_*`, and OpenTelemetry OTLP/HTTP tracing
  with W3C `traceparent` (`internal/tracing`).

## Operator responsibilities

1. **Multi-host placement & supervision:** Deploy across failure domains with
   your own process supervisor (`vibedb cluster dev` is single-host and stops
   all nodes on any child exit).
2. **External CA & secret storage:** Manage root CA lifecycle and distribute
   WAL/ACK keys securely.
3. **Exact-build rollouts:** Keep every process on the same commit.
4. **Off-host backups & alerting:** Copy server-local backups off-host; scrape
   `/metrics`. `ResourceGuard` is admission control only; the kernel OOM
   killer and `RLIMIT_NOFILE` remain the hard ceilings
   ([defaults and limits](../reference/limits.md#process-memory-and-file-descriptors)).

## Source map

- [cmd/vibedb-shard/serve_node.go](../../cmd/vibedb-shard/serve_node.go) · [cmd/vibedb/cluster_dev_physical.go](../../cmd/vibedb/cluster_dev_physical.go) · [internal/serviceauthz/load.go](../../internal/serviceauthz/load.go)
- [internal/pitr/pitr.go](../../internal/pitr/pitr.go) · [internal/tracing/tracer.go](../../internal/tracing/tracer.go) · [internal/k8soperator/reconciler.go](../../internal/k8soperator/reconciler.go) · [internal/distributedtxn/interactive.go](../../internal/distributedtxn/interactive.go)
