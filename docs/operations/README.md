# Operator guide

[Documentation](../README.md) / Operations · [Stability](../status.md)

For a local database, start with the [closed-copy procedure](embedded-backup.md).
For a cluster, record the build, topology and operation IDs before making a
change. Keep the same binaries across nodes except during a
[compatible upgrade](upgrades.md).

If an incident is in progress, check [quorum](node-failure.md) first.
For a lost write response, [reconcile the outcome](troubleshooting.md#resolve-an-uncertain-write)
before sending another request.

## Plan and deploy

| Task | Guide |
| --- | --- |
| Check workflow maturity & topology | [Deployment readiness](production-readiness.md) |
| Size hosts, groups, disk, memory, and watermarks | [Capacity planning](capacity-planning.md) |
| Start, query, and restart a local 3-node RF3 cluster | [Local cluster](local-cluster.md) |
| Change builds safely | [Upgrades and compatibility](upgrades.md) |
| Run the Kind Kubernetes qualification lane | [Kubernetes (Kind)](kubernetes.md) |

## Operate and observe

| Task | Guide |
| --- | --- |
| Scrape Prometheus `/metrics`, `/healthz`, `/readyz`, `SIGUSR1`, slow queries | [Observability](observability.md) |
| Diagnose startup, SQL, quorum, or control failures | [Troubleshooting](troubleshooting.md) |
| Add, rebalance, or decommission physical nodes | [Scaling and decommission](scaling.md) |
| Configure and observe automatic hot-shard splits | [Hot-shard splits](hot-shard-splits.md) |
| Tune and observe replica-move pacing | [Replica migration](migration.md) |
| Handle node restarts, loss, and quorum loss | [Node failure](node-failure.md) |
| Coordinate an RF3 schema generation rollout | [Schema rollouts](schema-rollouts.md) |
| Review RF3 ownership, quorum, and retry invariants | [Distributed internals](distributed.md) |

## Protect and repair data

| Task | Guide |
| --- | --- |
| Back up and restore a closed embedded database | [Embedded backup](embedded-backup.md) |
| Choose a backup mode, restore a cluster or replay a group | [RF3 backup and restore](backup-restore.md) |
| Offline verify, salvage, repack, or online compact | [Verification and repair](verification.md) |

## Preserve recovery options

Work from copies of closed files. Keep journals, manifests and keys with
their original owners. A successful file check cannot grant membership
to a replica or make a restored cluster ready for traffic.
