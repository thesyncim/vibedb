# Upgrades and compatibility

[Documentation](../README.md) / [Operations](README.md) / Upgrades

Use this page before you replace a binary: to check that two builds can
run together, to restart a cluster onto a new build, or to move data when
they cannot.

Treat the writer commit as part of the backup. Keep its binaries and a
[verified copy](backup-restore.md) until you have tested the replacement.
Opening a catalog can migrate files. Always try the new binary on a copy
before opening the original. The catalog migration registry checks that
every required step exists before running the first one. A step can
still fail while converting data, so keep the original copy.

**What works today.** Nothing is released, so there is no supported
mixed-build path. Two processes connect only when their builds name
exactly the same wire grammar and disk grammar. A rolling restart is
therefore possible between builds with identical grammars. For any other
pair, use [logical migration](#moving-data-to-a-new-build).

| Boundary | What to check |
| --- | --- |
| Version window | Every participant accepts the intended active version. |
| Wire | The actual peer binaries accept each other's internal TLS build preface. |
| Disk | The candidate build can reopen a copy and read known records and indexes. |

## 1. Check the builds

Internal TLS streams exchange a 104-byte preface containing wire and disk
grammar digests and capability bits. Peers whose grammars differ, or that
lack a capability the other requires, refuse the stream. Even matching
prefaces cannot prove that every application operation behaves the same.

Print a build's version window:

```sh
vibedb cluster version
```

```text
current:       1.1
min_supported: 1.0
max_supported: 1.1
features:      base_rf3, tin_persisted_sidecar, gateway_latency_histograms, remote_scram_pgwire, global_index_split_prune, multi_column_unique, batched_copy, rolling_upgrade_v1
```

Check that window against other builds without contacting anything. Give
each peer as a window, `min..max`. A bare version such as `1.0` means the
window `1.0..1.0`, so two bare versions that differ never overlap.

```sh
vibedb cluster version --check-peers 1.0..1.1,1.0..1.1 --active 1.0
```

The last line is the answer, and the exit status is 0:

```text
compatible:    true (common window 1.0..1.1, min binary 1.1)
```

A window with nothing in common exits with status 1:

```text
compatible:    false (clusterversion: incompatible cluster version window: disjoint support window [2.0, 1.1])
```

Add `--json` for `compatible`, `negotiated_min`, `negotiated_max` and
`negotiated_min_binary` as fields.

## 2. Check the running cluster

Run the candidate build's `vibedb` against every node's metrics address.
With `--endpoints`, the command checks that this binary and the live nodes
can run at the active version. It also compares each live node's wire
and disk grammar IDs with this binary. Missing or different IDs give
exit status 1, even when version numbers agree.

Use `--json` to see `wire_grammar_digest` and `disk_grammar_digest` for the
candidate and each responding peer. If either differs, keep the old
build running and use [logical migration](#moving-data-to-a-new-build).
Additional `--check-peers` inputs supply version windows only. This check
cannot verify files on disk or replace a restore rehearsal.

```sh
vibedb cluster version \
  --endpoints http://127.0.0.1:9461,http://127.0.0.1:9462,http://127.0.0.1:9463
```

```text
active:        1.1
phase:         idle
peer:          http://127.0.0.1:9461 node=e675dc3705661fb593788c3a54871e09 window=1.0..1.1 binary=1.1 active=1.1 state=ready
peer:          http://127.0.0.1:9462 node=0394eb74a04c07c8fcde472caea119ba window=1.0..1.1 binary=1.1 active=1.1 state=ready
peer:          http://127.0.0.1:9463 node=b1c32ea9335b7cc799afbf7c41b5d43b window=1.0..1.1 binary=1.1 active=1.1 state=ready
compatible:    true (common window 1.0..1.1, min binary 1.1)
```

These lines follow the four shown in step 1. They come from a
[local cluster](local-cluster.md) started with three metrics addresses.
Prometheus exports the same facts per process as
`vibedb_cluster_binary_version_info` and `vibedb_cluster_active_version_info`.

## 3. Plan and record a rolling restart

Each gateway keeps an upgrade record with a phase: `idle`, `preparing`,
`rolling`, `verifying`, `finalized` or `aborted`. `vibedb cluster upgrade`
reads and advances it through the first endpoint you list, and the
[Kubernetes operator](kubernetes.md) drives the same record while it
replaces pods.

```sh
vibedb cluster upgrade status --endpoints "$ENDPOINTS"
vibedb cluster upgrade plan --endpoints "$ENDPOINTS" --target 1.1
```

```text
generation:     1
phase:          idle
active_version: 1.1
local_node:     e675dc3705661fb593788c3a54871e09 window=1.0..1.1 binary=1.1 state=ready
compatible:     true (common 1.0..1.1)
features:       base_rf3, batched_copy, gateway_latency_histograms, global_index_split_prune, multi_column_unique, remote_scram_pgwire, rolling_upgrade_v1, tin_persisted_sidecar
```

```text
safe:           true
active_version: 1.1
target_version: 1.1
common_window:  1.0..1.1
node_order:
already_target: 0394eb74a04c07c8fcde472caea119ba, b1c32ea9335b7cc799afbf7c41b5d43b, e675dc3705661fb593788c3a54871e09
steps:
```

`plan` changes nothing. On a cluster already at the target, as here, the
order and steps are empty. When nodes remain to be replaced, `node_order`
lists them with nodes that lead no Raft group first, and `steps` adds a
leader transfer before any node that leads one. The plan is refused when
quorum is degraded. If you rely on the gateway to supply Raft topology,
both `plan` and `prepare` stop when its configured lookup fails.

Give `prepare` a complete inventory. The record pins the node IDs it sees.
Every `advance` and `finalize` needs fresh reports from that same set.
Addresses can change. If a node is missing, restore connectivity and retry
with the full list. If membership changed, abort and prepare a new plan.
This check cannot discover a node omitted from the original inventory.

Verification and finalization also compare the reported wire and disk
grammar digests across peers. Each binary must be able to rejoin at the
target version. A common version window alone is insufficient.

To carry out the plan, record each stage as you reach it, and restart the
nodes yourself in the planned order between `advance` calls:

```sh
vibedb cluster upgrade prepare  --endpoints "$ENDPOINTS" --target 1.1 --started-by "$USER"
vibedb cluster upgrade advance  --endpoints "$ENDPOINTS" --phase rolling
vibedb cluster upgrade advance  --endpoints "$ENDPOINTS" --phase verifying
vibedb cluster upgrade finalize --endpoints "$ENDPOINTS"
```

Run `status` after each command, and stop if `compatible` is not `true`.
`vibedb cluster upgrade abort --endpoints "$ENDPOINTS" --reason "<text>"`
records an abandoned upgrade.

| Message | Cause |
| --- | --- |
| `cluster upgrade: --endpoints is required`, exit status 2 | No endpoint was given. |
| `cluster upgrade plan: --target is required`, exit status 2 | `plan` and `prepare` need `--target`. |
| `cluster upgrade plan: clusterversion: cannot skip intermediate cluster versions: 1.1 -> 9.9 (version_skip): HTTP 412`, exit status 1 | The target is more than one version ahead. A target below the active version is refused as a downgrade. |

Know two things about this record before you rely on it:

- It belongs to one gateway. It is stored in a file beside that gateway's
  catalog session journal, `<journal>.upgrade-state`, or in memory when
  the gateway has no journal, in which case a restart forgets it. The
  commands that change it go to the first endpoint only.
- It records progress. It does not make an incompatible pair of builds
  compatible: the grammar check in step 1 still decides whether two
  processes connect.

## Moving data to a new build

1. Build `vibedb`, `vibedb-shard`, `vibedb-gateway` and `vibedb-verify`
   together. Use explicit paths to avoid starting a stale binary from `PATH`.
2. Pause writes. Take an [embedded backup](embedded-backup.md), an
   [RF3 backup](backup-restore.md) or a complete stopped cluster copy.
   For a closed SQL catalog, copy its whole directory, including the job
   journal (for example `app.vdb.jobs`) if present. Keep the entire backup
   for the old build.
3. Export through the old application, for example with SQL `SELECT`.
   Save schema definitions alongside rows. Create a fresh root with the
   new build and load the export.
4. Compare row counts, known keys, indexed reads and application invariants.
   Route clients only after the checks pass. Once the new system takes
   writes, returning to the old backup would lose those changes.

## Tests that pin this behaviour

| Claim | Test |
| --- | --- |
| Every process and durable image must name the exact current grammar; there is no version ordering or mixed-build admission. | `TestUnreleasedRollingRestartBoundary` in [rolling_restart_test.go](../../internal/buildgate/rolling_restart_test.go) |
| A restart preserves the participant list. Missing nodes and conflicting grammar reports prevent finalization. | `TestUpgradeRosterSurvivesRestart` in [upgrade_state_test.go](../../internal/clusterversion/upgrade_state_test.go) |
| The version command reports windows and negotiates peers. | `TestClusterVersionCLI` in [cluster_version_test.go](../../cmd/vibedb/cluster_version_test.go) |
| The upgrade commands drive the record end to end. | `TestClusterUpgradeCLIEndToEnd` in [cluster_upgrade_test.go](../../cmd/vibedb/cluster_upgrade_test.go) |
| The record survives a crash mid-roll and can be aborted. | `TestRollingUpgradeMidRollCrashRecoveryAndAbort` in [rolling_upgrade_e2e_test.go](../../internal/gatewayruntime/rolling_upgrade_e2e_test.go) |

## Source map

- [internal/buildgate/profile.go](../../internal/buildgate/profile.go) · [internal/clusterversion/](../../internal/clusterversion/) · [internal/gatewayruntime/rolling_upgrade_e2e_test.go](../../internal/gatewayruntime/rolling_upgrade_e2e_test.go) · [internal/kubeoperator/upgrade_control.go](../../internal/kubeoperator/upgrade_control.go) · [cmd/vibedb/cluster_version.go](../../cmd/vibedb/cluster_version.go) · [cmd/vibedb/cluster_upgrade.go](../../cmd/vibedb/cluster_upgrade.go)
