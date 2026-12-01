# Upgrades and compatibility

[Documentation](../README.md) / [Operations](README.md) / Upgrades

VibeDB currently requires **one exact build per cluster**. Rolling mixed-build
upgrades, downgrades, and in-place format migration are not yet qualified
end-to-end. An RF3 backup restores only on a build with the same wire and disk
grammar identities; restore refuses any other backup before reading it.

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

- [internal/buildgate/profile.go](../../internal/buildgate/profile.go) · [internal/clusterversion/](../../internal/clusterversion/) · [cmd/vibedb/cluster_version.go](../../cmd/vibedb/cluster_version.go)
