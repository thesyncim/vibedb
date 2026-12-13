# Upgrades and compatibility

[Documentation](../README.md) / [Operations](README.md) / Upgrades

VibeDB defines an explicit compatibility window
(`[MinReadableFormatVersion, CurrentFormatVersion]`, `1.0..1.1` in
`internal/clusterversion`) with forward catalog migration on open and
fail-closed refusal of unknown future versions. Mixed-version rolling upgrade
coordination (leader drain, quorum-safe sequencing, feature-gate fencing,
mid-roll crash recovery, and Kubernetes `VibeDBCluster` operator rollouts) is
qualified in E2E suites (`internal/clusterversion/qualification_test.go`,
`internal/gatewayruntime/rolling_upgrade_e2e_test.go`,
`internal/kubeoperator/operator_upgrade_e2e_test.go`). Outside a compatible
wire/disk grammar window—and for RF3 backup restores, which require matching
wire and disk grammar identities—reopening or restoring fails closed. Always
take a verified backup before upgrading.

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
