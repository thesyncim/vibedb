# Deployment readiness and topology

[Documentation](../README.md) / [Operations](README.md) / Deployment readiness

Use this page as the checklist before a cluster carries data you cannot
lose. Each row of the table names the test evidence that exists and the
rehearsal that is still yours to run.

Write down the maximum data loss, longest acceptable outage and failures
your service must survive. Then rehearse each failure while clients are
writing. VibeDB has no production support window.

For each rehearsal, record the build, topology, workload, last acknowledged
write and time to the first successful read and write after recovery.
Compare the recovered data with the client record. A green readiness
probe alone cannot prove the application recovered.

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
| Change schema or binaries | Gateway and operator tests | Rehearse [DDL](../api/pgwire.md#cluster-schema-changes) and [upgrades](upgrades.md) separately |
| Deploy on Kubernetes | `ci.yml` Kind job | Check [placement and persistent storage](kubernetes.md) |

See [CI scope](../qualification/README.md) and the [distributed test ledger](../distributed-feature-state.md)
for test conditions. A workflow name alone says nothing about its latest run.

## Physical node topology

A physical node runs `vibedb-shard serve-node` with a frontend, local
replicas and shared persistence. Each group needs two of its three voters.
Distribute replicas across hosts so losing one host leaves a majority.
Count groups and traffic per node when [sizing capacity](capacity-planning.md).

### Isolate traffic

Separate Raft, native, snapshot, replica-control, gateway-control and
client endpoints. Use the [protocol map](../reference/protocols.md) to
choose listeners. Keep trusted SQL on loopback. Configure TLS and SCRAM
for remote SQL and test the actual application roles.

### Plan controller failover

Controller failover is opt-in. Set `-controller-lease-dir` to a directory
shared by every frontend to enable the active-standby lease. The default
is empty. The development launcher leaves it unset. The lease lasts
`-controller-lease-ttl`, 10 seconds by default, so allow at least that
long for a standby to take over. `vibedb_controller_lease_leader` is `1`
on the frontend that holds it.

The standby compares its wall clock with the recorded expiry before
taking over. Compare-and-swap protects ownership changes. Rehearse clock
skew and loss of the shared directory. Tests in `internal/controllerlease`
and `internal/gatewayruntime` exercise the lease in process. They do
not demonstrate failover between independent processes.

### Test credentials and monitoring

Use [the CLI](../reference/cli.md#pki-policy-and-version) with an existing
CA to provision operators and nodes, rotate certificates and inspect,
grant or revoke policy. Apply a `rotate-cert --reuse-key` renewal to
a running process with `SIGHUP`.

Follow the [monitoring guide](observability.md) to test probes, Prometheus,
SQL activity and statement statistics, slow-query logs, tracing and
`vibedb cluster doctor` before the first incident.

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
