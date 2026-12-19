# Operator guide

[Documentation](../README.md) / Operations · [Stability](../status.md)

**During an incident**, first establish what can still commit. Count voters
for each affected group, including the catalog and request ledger. Preserve
the original data directories, logs, build IDs and request IDs.

| What happened? | First decision |
| --- | --- |
| A write timed out | [Determine whether it committed](troubleshooting.md#resolve-an-uncertain-write) before issuing another write. |
| A machine stopped responding | [Check quorum and disk health](node-failure.md) before changing membership. |
| A node refuses work | [Identify the admission limit](capacity-planning.md) before raising it. |
| A move stopped progressing | [Read the blocker](scaling.md#read-blockers) before restarting a node. |
| A file looks damaged | [Check a closed copy](verification.md) and preserve the original. |
| Nothing obvious, but something is wrong | [Run the doctor](troubleshooting.md) across every node and read its `WARN` and `CRIT` lines. |

For a first deployment, [run three local processes](local-cluster.md).
For a database embedded in an application, start with
[backup and restore](embedded-backup.md).

## Plan and deploy

| Task | Guide |
| --- | --- |
| Plan failure drills and place replicas | [Deployment readiness](production-readiness.md) |
| Size hosts, groups, disk, memory, and watermarks | [Capacity planning](capacity-planning.md) |
| Start, query, and restart a local 3-node RF3 cluster | [Local cluster](local-cluster.md) |
| Check two builds, restart onto a new one, or move data between builds | [Upgrades and compatibility](upgrades.md) |
| Test a disposable deployment on Kubernetes | [Kubernetes (Kind)](kubernetes.md) |

## Operate and observe

| Task | Guide |
| --- | --- |
| Scrape Prometheus `/metrics`, `/healthz`, `/readyz`, `SIGUSR1`, slow queries | [Observability](observability.md) |
| Diagnose startup, SQL, quorum, or control failures | [Troubleshooting](troubleshooting.md) |
| Add, rebalance, or decommission physical nodes | [Scaling and decommission](scaling.md) |
| Configure and observe automatic hot-shard splits | [Hot-shard splits](hot-shard-splits.md) |
| Tune and observe replica-move pacing | [Replica migration](migration.md) |
| Handle node restarts, loss, and quorum loss | [Node failure](node-failure.md) |
| Change a cluster's schema | Run the DDL over [SQL](../api/pgwire.md#cluster-schema-changes). To install one sealed catalog successor with the experimental command, see [schema rollouts](schema-rollouts.md) |
| Review RF3 ownership, quorum, and retry invariants | [Distributed internals](distributed.md) |

## Protect and repair data

| Task | Guide |
| --- | --- |
| Back up and restore a closed embedded database | [Embedded backup](embedded-backup.md) |
| Choose a backup mode, restore a cluster or replay a group | [RF3 backup and restore](backup-restore.md) |
| Check files, recover surviving rows or reclaim space | [Verification and repair](verification.md) |

## Preserve recovery options

Work from copies of closed files. Keep journals, manifests and keys with
their original owners. A successful file check cannot grant membership
to a replica or make a restored cluster ready for traffic.
