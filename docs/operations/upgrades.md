# Upgrades and compatibility

[Documentation](../README.md) / [Operations](README.md) / Upgrades

Treat the writer commit as part of the backup. Keep its binaries and a
[verified copy](backup-restore.md) until you have tested the replacement.
Opening a catalog can migrate files. Always try the new binary on a copy
before opening the original.

For a rolling upgrade, check all three boundaries. If you cannot establish
compatibility, use [logical migration](#moving-data-to-a-new-build).

| Boundary | What to check |
| --- | --- |
| Version window | Every participant accepts the intended active version. |
| Wire | The actual peer binaries accept each other's internal TLS build preface. |
| Disk | The candidate build can reopen a copy and read known records and indexes. |

## Build checks and pre-flight verification

Internal TLS streams exchange a 104-byte preface containing wire and disk
grammar digests and capability bits. Incompatible peers refuse the stream.
Even matching prefaces cannot prove that every application operation behaves
the same.

Run these commands for each build. Replace the example versions with your
own. `--check-peers` evaluates the values you supply locally.

```sh
vibedb cluster version --json
vibedb cluster version --check-peers 1.0,1.1 --active 1.0 --json
```

Prometheus exports `vibedb_cluster_binary_version_info` for the
individual process. No component negotiates a cluster-wide active version.

## Moving data to a new build

1. Build `vibedb`, `vibedb-shard`, `vibedb-gateway` and `vibedb-verify`
   together. Use explicit paths to avoid starting a stale binary from `PATH`.
2. Pause writes. Take an [embedded backup](embedded-backup.md), an
   [RF3 backup](backup-restore.md) or a complete stopped cluster copy.
   For a closed SQL catalog, include the job journal (for example
   `app.vdb.jobs`) if present. Keep the entire backup for the old build.
3. Export through the old application, for example with SQL `SELECT`.
   Save schema definitions alongside rows. Create a fresh root with the
   new build and load the export.
4. Compare row counts, known keys, indexed reads and application invariants.
   Route clients only after the checks pass. Once the new system takes
   writes, returning to the old backup would lose those changes.

## Source map

- [internal/buildgate/profile.go](../../internal/buildgate/profile.go) · [internal/clusterversion/](../../internal/clusterversion/) · [internal/gatewayruntime/rolling_upgrade_e2e_test.go](../../internal/gatewayruntime/rolling_upgrade_e2e_test.go) · [internal/kubeoperator/upgrade_control.go](../../internal/kubeoperator/upgrade_control.go) · [cmd/vibedb/cluster_version.go](../../cmd/vibedb/cluster_version.go)
