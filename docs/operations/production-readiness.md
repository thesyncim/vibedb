# Deployment readiness and topology

[Documentation](../README.md) / [Operations](README.md) / Deployment readiness

Before an evaluation, write down how much data you can lose, how long
recovery can take and which failures the deployment must tolerate.
VibeDB has no production support window. Use the checks below to design
a rehearsal on your own machines.

## Workflow maturity

| Scenario | Evidence to inspect | Rehearse locally |
| --- | --- | --- |
| Startup and reopen | `ci.yml` on Linux and macOS | [Restart after a SQL write](local-cluster.md) |
| Lost reply or leader | `durable-rf3-external.yml`, `durable-rf3-multirelation.yml` | [Reconcile writes](troubleshooting.md) and [restore quorum](node-failure.md) |
| Add and remove a node | `seamless-scale-in-out.yml` on shared Linux runners | [Scale under load](scaling.md) with your latency targets |
| Split a hot table | `dev-hot-split.yml` and `ci.yml` | [Check routing and indexes](hot-shard-splits.md) after restart |
| Recover a cluster | `restore-rf3-external.yml` | [Restore to clean storage](backup-restore.md) and verify application invariants |
| Replay an archive | `internal/pitr` and CLI tests | Verify the [group index and gaps](backup-restore.md#raft-log-archiving-and-wal-export) |
| Read from followers | `stale-read-rf3.yml` | Check [freshness](../design/reads-and-time.md) during a leader change |
| Change schema or binaries | Gateway and operator tests | Rehearse [DDL](schema-rollouts.md) and [upgrades](upgrades.md) separately |
| Deploy on Kubernetes | `ci.yml` Kind job | Check [placement and persistent storage](kubernetes.md) |

See [CI scope](../qualification/README.md) and the [distributed test ledger](../distributed-feature-state.md)
for test conditions. A workflow name alone says nothing about its latest run.

## Physical node topology

A physical node runs `vibedb-shard serve-node` with a frontend, local
replicas and shared persistence. Each group needs two of its three voters.
Distribute replicas across hosts so losing one host leaves a majority.
Count groups and traffic per node when [sizing capacity](capacity-planning.md).

- Separate Raft, native, snapshot, replica control, gateway control and
  client endpoints. Check the [protocol map](../reference/protocols.md).
- Keep trusted SQL listeners on loopback. For remote SQL configure TLS
  and SCRAM and test the roles your clients will use.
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

1. Supervise each process independently. The development launcher stops
   every child if one exits.
2. Protect CA material, WAL and acknowledgement keys. Test certificate
   rotation while clients are connected.
3. Save a verified backup off-host. Time a full restore and compare
   application records before switching traffic.
4. Monitor disk space, memory pressure, rejected requests and file
   descriptors against the [configured limits](../reference/limits.md).
5. Keep the previous binaries and a compatible backup until the new build
   passes the same checks.

## Source map

- [cmd/vibedb-shard/serve_node.go](../../cmd/vibedb-shard/serve_node.go) · [cmd/vibedb/cluster_dev_physical.go](../../cmd/vibedb/cluster_dev_physical.go) · [internal/serviceauthz/load.go](../../internal/serviceauthz/load.go)
- [internal/pitr/pitr.go](../../internal/pitr/pitr.go) · [internal/distributedtxn/interactive.go](../../internal/distributedtxn/interactive.go)
