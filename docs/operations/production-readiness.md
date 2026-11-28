# Deployment readiness and topology

[Documentation](../README.md) / [Operations](README.md) / Deployment readiness

VibeDB is pre-release development software with no production support window.
Use this table to see which operator workflows are CI-qualified and what an
evaluation deployment must provide externally.

## Workflow maturity

| Workflow | Status | CI evidence | Guide |
| --- | --- | --- | --- |
| Local RF3 start, SQL write, restart | Development | `ci.yml` (`portable-rf3`, Linux & macOS) | [Local cluster](local-cluster.md) |
| Process kills, partitions, exact replay | Qualified (Linux) | `durable-rf3-external.yml`, `durable-rf3-multirelation.yml` | [Node failure](node-failure.md) |
| Online 3 → 4 → 3 node scaling | Qualified (Linux) | `seamless-scale-in-out.yml` (`shared-runner`) | [Scaling](scaling.md) |
| Automatic hot-shard split | Qualified (Linux, base-relation launcher) / Unit-qualified (descendant & global-index) | `dev-hot-split.yml`, `internal/splitcontroller`, `internal/rangesplit`, `internal/replicatedstate`, `sql/driver` | [Hot-shard splits](hot-shard-splits.md) |
| Live backup & fresh-identity restore | Restore serving/failover qualified (Linux) | `restore-rf3-external.yml` | [Backup & restore](backup-restore.md) |
| Continuous PITR WAL archiving & replay | Development | `internal/pitr` tests (`"VPIT"` LZ4, SHA-256 chain, zero-dep S3 SigV4 / FS) | [Backup & restore](backup-restore.md) |
| Interactive multi-shard 2PC, HLC global MVCC & RF3 follower reads | Development | `internal/hlc`, `internal/distributedtxn`, `internal/raftservice`, `shardservice`, `gateway` tests (`ReadStale` follower reads & closed-timestamp propagation) | [Distributed transactions](../design/distributed-transactions.md) |
| Distributed FTS & RF3 distributed DML | Development | `gateway`, `shardservice`, `internal/tin` tests (global BM25, CAS-fenced DML) | [Search](../api/search.md) |
| Single schema generation rollout | Development | Unit & process tests | [Schema rollouts](schema-rollouts.md) |
| Kubernetes Kind topology & reconciling operator | Qualified (Kind) / Development (operator) | `ci.yml` (`kubernetes-rf3`), `internal/k8soperator` tests | [Kubernetes](kubernetes.md) |
| OpenTelemetry OTLP/HTTP tracing | Development | `internal/tracing` tests (zero-dep, zero-alloc when disabled) | [Observability](observability.md) |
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
- **Storage space reclamation:** Durable files perform automatic inline O(live)
  space reclamation and file tail truncation on commit (no background compactor
  thread, predictable tail latency).
- **Controller HA:** CAS-fenced active-standby controller lease failover
  (`internal/controllerlease`) is wired into `gatewayruntime` and `serve-node`.
- **PKI & policy tooling:** `vibedb cluster init-operator`, `init-node`,
  `rotate-cert`, and `policy (show|grant|revoke)` manage credentials and
  capabilities from an existing cluster CA.
- **Observability & tracing:** Prometheus `/metrics`, `/healthz`, `/readyz`,
  slow-query logging, `pg_stat_*`, and zero-dep OpenTelemetry OTLP/HTTP tracing
  with W3C `traceparent` (`internal/tracing`).

## Operator responsibilities

1. **Multi-host placement & supervision:** Deploy across failure domains with
   your own process supervisor (`vibedb cluster dev` is single-host and stops
   all nodes on any child exit).
2. **External CA & secret storage:** Manage root CA lifecycle and distribute
   WAL/ACK keys securely.
3. **Exact-build rollouts:** Keep every process on the same commit.
4. **Off-host backups & alerting:** Copy server-local backups off-host; scrape
   `/metrics` and set OS-level RSS/FD limits alongside `ResourceGuard`
   watermarks.

## Source map

- [cmd/vibedb-shard/serve_node.go](../../cmd/vibedb-shard/serve_node.go) · [cmd/vibedb/cluster_dev_physical.go](../../cmd/vibedb/cluster_dev_physical.go) · [internal/serviceauthz/load.go](../../internal/serviceauthz/load.go)
- [internal/pitr/pitr.go](../../internal/pitr/pitr.go) · [internal/tracing/tracer.go](../../internal/tracing/tracer.go) · [internal/k8soperator/reconciler.go](../../internal/k8soperator/reconciler.go) · [internal/distributedtxn/interactive.go](../../internal/distributedtxn/interactive.go)
