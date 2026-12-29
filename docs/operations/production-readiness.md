# Deployment readiness and topology

[Documentation](../README.md) / [Operations](README.md) / Deployment readiness

Complete this checklist before putting data you cannot afford to lose on a cluster. The maturity table below links each operational workflow to the test evidence checked into this repository and the live rehearsal you still need to perform in your own environment.

Before running drills, document your recovery point objective (maximum acceptable data loss), recovery time objective (longest acceptable outage), and required fault tolerance, then rehearse each failure mode under active client writes. VibeDB carries no production support window.

During each rehearsal, record the build revision, cluster topology, workload profile, last acknowledged write, and elapsed time to the first successful read and write after recovery. Reconcile the recovered dataset against the client's record, because a passing readiness probe does not establish that application data is intact.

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

See [CI scope](../qualification/README.md) and the distributed test ledger for the exact conditions of each suite; a workflow name alone does not reflect its latest run status.

## Physical node topology

Each physical node runs `vibedb-shard serve-node`, combining a frontend, local replicas, and shared persistence in one process. Because every RF3 group requires two of its three voters to commit, distribute replicas across independent hosts so that losing any single host preserves a majority. Account for both group count and per-node traffic when [sizing capacity](capacity-planning.md).

### Isolate traffic

Separate the Raft, native, snapshot, replica-control, gateway-control, and client listeners using the [protocol map](../reference/protocols.md). Keep trusted unauthenticated SQL on loopback, enable TLS and SCRAM for remote SQL connections, and verify permissions with the actual application roles.

### Plan controller failover

Active-standby controller failover is opt-in and disabled by default (including under the development launcher). To enable it, pass a directory shared by every frontend via `-controller-lease-dir`. The lease duration defaults to 10 seconds (`-controller-lease-ttl`), so standbys can take at least that long to assume leadership; `vibedb_controller_lease_leader` reports `1` on the frontend holding the lease.

Before taking over, a standby compares its wall clock against the recorded lease expiry, with compare-and-swap guarding ownership transitions. Rehearse both clock skew and loss of the shared lease directory, as the existing tests in `internal/controllerlease` and `internal/gatewayruntime` exercise the lease in process rather than across independent processes.

### Test credentials and monitoring

Use [the CLI](../reference/cli.md#pki-policy-and-version) with an existing CA to provision operator and node identities, rotate certificates, and inspect, grant, or revoke authorization policies. Renewals created with `rotate-cert --reuse-key` can be loaded into a running process with `SIGHUP`.

Before the first incident, follow the [monitoring guide](observability.md) to verify health probes, Prometheus scrapes, SQL activity and statement statistics, slow-query logging, distributed tracing, and `vibedb cluster doctor`.

## Operator responsibilities

1. Supervise each `serve-node` process independently; the development launcher terminates every child process when one exits.
2. Protect CA keys, WAL keys, and acknowledgement keys, and rehearse certificate rotation while clients remain connected.
3. Store a verified backup off-host, time a full restore, and validate application invariants before redirecting client traffic.
4. Monitor disk space, memory pressure, admission rejections, and file descriptors against the [configured limits](../reference/limits.md).
5. Retain the previous binaries and a compatible backup until the replacement build passes the same verification checks.

## Source map

- [cmd/vibedb-shard/serve_node.go](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/serve_node.go) · cmd/vibedb/cluster_dev_physical.go · [internal/serviceauthz/load.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/serviceauthz/load.go)
- [internal/pitr/pitr.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/pitr/pitr.go) · [internal/distributedtxn/interactive.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/interactive.go)
