# Operator guide

[VibeDB](../../README.md) / [Documentation](../README.md) / Operations

**Check quorum for each affected group.** A three-replica Raft group
(RF3) needs two reachable voters to commit. Include the catalog and
request ledger in the quorum check. Preserve the original data
directories, logs, build IDs and request IDs.

| Symptom | Immediate action |
| --- | --- |
| Write timeout | A write can commit before the timeout. [Resolve the original attempt](troubleshooting.md#resolve-an-uncertain-write) before sending another write. |
| Unresponsive host | [Check quorum and disk health](node-failure.md) before changing membership. Never force a new majority. |
| Node rejects work | [Identify the admission limit](capacity-planning.md) before raising it. |
| Stalled replica move | [Identify the blocker](scaling.md#read-blockers) before restarting a node. |
| Suspected file corruption | Preserve the original. [Verify a closed copy](verification.md). |
| Unknown cause | [Run cluster diagnostics](troubleshooting.md) on every node. Inspect the `WARN` and `CRIT` lines. |

[First deployment](#plan-and-deploy) · [Monitoring and scaling](#operate-and-observe) · [Backup and repair](#protect-and-repair-data) · [Limitations](../status.md)

## Plan and deploy

| Deployment or change | Procedure | Requirements |
| --- | --- | --- |
| Embedded file | [Back up a closed catalog](embedded-backup.md) | Restore a copy with the writer's build. |
| Local RF3 trial | [Start, query and restart three processes](local-cluster.md) | Use trusted loopback only. The supervisor stops all nodes when one exits. |
| Multi-host cluster | [Place voters and plan failure drills](production-readiness.md) | [Size hosts, groups, disk and memory](capacity-planning.md). Check watermarks and [controller failover](production-readiness.md#plan-controller-failover). |
| Kubernetes trial | [Run a disposable Kind deployment](kubernetes.md) | Check DNS, persistent volumes and restart behavior. The test runs `serve-rf3` for each group replica. |
| Move a file to RF3 | [Check promotion requirements](../design/local-promotion.md#check-before-you-move) | Cutover permanently stops the original writer. Clients must reconnect. |
| Change builds | [Compare versions and formats](upgrades.md) | Rehearse on a copy before restarting or migrating data. |

## Operate and observe

| Task | Guide |
| --- | --- |
| Inspect Prometheus `/metrics`, `/healthz`, `/readyz`, `SIGUSR1` and slow queries | [Observability](observability.md) |
| Diagnose startup, SQL, quorum and control failures | [Troubleshooting](troubleshooting.md) · [Node loss and restart](node-failure.md) |
| Trace ownership, quorum and retries for a key | [Distributed request processing](distributed.md) |
| Add, rebalance or decommission physical nodes | [Scaling and decommission](scaling.md) |
| Configure automatic splits or pace moves | [Hot-shard splits](hot-shard-splits.md) · [Replica migration](migration.md) |
| Change a cluster schema | Run [DDL over SQL](../api/pgwire.md#cluster-schema-changes). The experimental [schema rollout command](schema-rollouts.md) installs one sealed catalog successor. |

## Protect and repair data

| Recovery task | Procedure | Requirements |
| --- | --- | --- |
| Back up a closed embedded catalog | [Close, copy and restore](embedded-backup.md) | Keep the entire directory together. |
| Back up an open session | [Save a live snapshot](../design/live-snapshots.md#capture-a-live-session) | Use an idle session. |
| Restore an RF3 cluster | [Cluster backup and restore](backup-restore.md) | Confirm `consistent=true`. Restore with the original build and fresh identities. |
| Replay one group | [Raft log archive](backup-restore.md#raft-log-archiving-and-wal-export) | Verify the final group index. Check for gaps. |
| Recover surviving rows or reclaim space | [Verification and repair](verification.md) | Work on copies of closed files. |

**Preserve cross-group atomicity.** The default cluster backup uses one
timestamp for all groups. With `--allow-partial-transactions`, a restore
can include only a subset of a transaction's writes across groups.

## Preserve recovery options

Keep journals, manifests and keys with their original owners. A successful
file check establishes neither replica membership nor readiness to serve
traffic.

Use [Format 0](../format.md#recovery-unit) to identify the files that
belong together. The [Internals Manual](../formats/README.md) describes
[journal recovery](../formats/wal-and-durability.md) and
[replicated state and Raft transport](../formats/distributed-and-replication.md).
