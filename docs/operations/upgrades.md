# Upgrades and compatibility

[Documentation](../README.md) / [Operations](README.md) / Upgrades

Keep the old binaries and a verified [backup](backup-restore.md). Test
reopening a copy before upgrading the only working installation. Catalog
migration can change files on open.

For a rolling change, check the version window, wire compatibility and
disk compatibility separately. If the builds cannot communicate, use
[logical migration](#moving-data-to-a-new-build). A backup that works with
the old binary can still fail the new binary’s grammar checks.

## Build checks and pre-flight verification

- **Wire preface (`internal/buildgate`):** Internal TLS streams exchange a
  104-byte build preface with wire/disk grammar digests and capability bits;
  mismatches fail closed. Treat the exact Git commit (not just the preface) as
  the compatibility unit.
- **Version window (`internal/clusterversion`):** Print this binary's protocol
  version window, and check it against version strings you supply.
  `--check-peers` does not contact any node: you type the peer versions.

  ```sh
  vibedb cluster version --json
  vibedb cluster version --check-peers 1.0,1.1 --active 1.0 --json
  ```

  Prometheus `/metrics` exports `vibedb_cluster_binary_version_info` (this
  binary's window). No component negotiates a cluster-wide active version, so
  none is exported.

## Moving data to a new build

1. Back up the existing state with the old build ([embedded](embedded-backup.md),
   [RF3](backup-restore.md), or stopped full cluster copy). The backup is a
   rollback point for the old build only.
2. Export logical data via your application (e.g. SQL `SELECT`), stand up a
   fresh cluster/root on the new build, and reload.
3. Build all binaries (`vibedb`, `vibedb-shard`, `vibedb-gateway`,
   `vibedb-verify`) into one directory so a stale `vibedb-shard` on `PATH` is
   never mixed with a newer launcher.

## Source map

- [internal/buildgate/profile.go](../../internal/buildgate/profile.go) · [internal/clusterversion/](../../internal/clusterversion/) · [internal/gatewayruntime/rolling_upgrade_e2e_test.go](../../internal/gatewayruntime/rolling_upgrade_e2e_test.go) · [internal/kubeoperator/upgrade_control.go](../../internal/kubeoperator/upgrade_control.go) · [cmd/vibedb/cluster_version.go](../../cmd/vibedb/cluster_version.go)
