# Upgrades and compatibility

[Documentation](../README.md) / [Operations](README.md) / Upgrades

Use this guide before replacing any binary to confirm whether two builds can interoperate, coordinate a rolling restart when they can, or migrate data logically when they cannot.

Treat the writer commit as part of every backup, retaining its binaries and a [verified copy](backup-restore.md) until the replacement build is validated. Because opening a catalog can migrate files in place, always test the candidate binary on a copy first; although the migration registry verifies that every required step exists before executing the first one, a conversion step can still fail mid-way.

**Current compatibility boundary.** Because VibeDB has no released version series yet, there is no supported mixed-build path: two processes connect only when their builds report identical wire and disk grammars. Rolling restarts are therefore limited to builds sharing identical grammars; for any other pair, use [logical migration](#moving-data-to-a-new-build).

| Boundary | What to check |
| --- | --- |
| Version window | Every participant accepts the intended active version. |
| Wire | The actual peer binaries accept each other's internal TLS build preface. |
| Disk | The candidate build can reopen a copy and read known records and indexes. |

## 1. Check the builds

Internal TLS streams open with a 104-byte preface carrying wire and disk grammar digests plus capability bits; peers whose grammars diverge or that lack a required capability refuse the connection. Even matching prefaces, however, do not guarantee that every application-level behavior is unchanged.

Print a build's version window with:

```sh
vibedb cluster version
```

```text
current:       1.1
min_supported: 1.0
max_supported: 1.1
features:      base_rf3, tin_persisted_sidecar, gateway_latency_histograms, remote_scram_pgwire, global_index_split_prune, multi_column_unique, batched_copy, rolling_upgrade_v1
```

Check compatibility against peer builds offline by specifying each peer's window as `min..max`. A bare version such as `1.0` represents the single-point window `1.0..1.0`, so two distinct bare versions never overlap.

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

Run the candidate build's `vibedb` binary against every node's metrics endpoint. With `--endpoints`, the command verifies that the candidate and all live nodes share the active version and compares each peer's wire and disk grammar IDs against the candidate; missing or mismatched IDs exit with status `1` even if version numbers match.

Pass `--json` to inspect `wire_grammar_digest` and `disk_grammar_digest` for both the candidate and each responding peer. If either digest differs, leave the existing build running and follow [logical migration](#moving-data-to-a-new-build). Any extra `--check-peers` inputs check version windows only; this command neither validates files on disk nor substitutes for a restore rehearsal.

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

The output above follows the four lines from step 1 and comes from a [local cluster](local-cluster.md) started with three metrics addresses. Prometheus exposes the same state per process via `vibedb_cluster_binary_version_info` and `vibedb_cluster_active_version_info`.

## 3. Plan and record a rolling restart

Each gateway maintains an upgrade record stepping through `idle`, `preparing`, `rolling`, `verifying`, `finalized`, or `aborted`. `vibedb cluster upgrade` reads and advances that record through the first listed endpoint, and the [Kubernetes operator](kubernetes.md) drives the same record while replacing pods.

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

`plan` is read-only. When every node is already on the target version (as above), `node_order` and `steps` are empty; when nodes still need replacement, `node_order` orders nodes leading no Raft groups ahead of leaders, and `steps` inserts a leader transfer before each leader node. Planning is refused while quorum is degraded, and when Raft topology comes from the gateway, both `plan` and `prepare` stop if the configured lookup fails.

Supply a complete node inventory to `prepare`: the record pins the observed node IDs, and every subsequent `advance` and `finalize` requires fresh reports from that exact set (addresses may change). If a node is unreachable, restore connectivity and retry with the full list; if cluster membership changed, abort and prepare a fresh plan. Note that this check cannot detect a node omitted from the original inventory.

Verification and finalization also compare reported wire and disk grammar digests across peers, requiring every binary to be able to rejoin at the target version rather than relying on a shared version window alone.

To carry out the plan, record each stage as you reach it, and restart the
nodes yourself in the planned order between `advance` calls:

```sh
vibedb cluster upgrade prepare  --endpoints "$ENDPOINTS" --target 1.1 --started-by "$USER"
vibedb cluster upgrade advance  --endpoints "$ENDPOINTS" --phase rolling
vibedb cluster upgrade advance  --endpoints "$ENDPOINTS" --phase verifying
vibedb cluster upgrade finalize --endpoints "$ENDPOINTS"
```

Run `status` after each transition and halt if `compatible` ceases to be `true`; `vibedb cluster upgrade abort --endpoints "$ENDPOINTS" --reason "<text>"` records an abandoned rollout.

| Message | Cause |
| --- | --- |
| `cluster upgrade: --endpoints is required`, exit status 2 | No endpoint was given. |
| `cluster upgrade plan: --target is required`, exit status 2 | `plan` and `prepare` need `--target`. |
| `cluster upgrade plan: clusterversion: cannot skip intermediate cluster versions: 1.1 -> 9.9 (version_skip): HTTP 412`, exit status 1 | The target is more than one version ahead. A target below the active version is refused as a downgrade. |

Keep two caveats in mind when relying on this record:

- **Per-gateway scope:** The record belongs solely to the first endpoint's gateway and is persisted at `<journal>.upgrade-state` beside its catalog session journal (or kept only in memory, and therefore lost on restart, when no journal is configured).
- **Bookkeeping only:** The record tracks operator progress rather than enforcing or relaxing compatibility; the grammar check in step 1 still determines whether two processes can connect.

## Moving data to a new build

1. Build `vibedb`, `vibedb-shard`, `vibedb-gateway`, and `vibedb-verify` from the same revision and invoke them via explicit paths to avoid picking up stale binaries from `PATH`.
2. Pause writes and capture an [embedded backup](embedded-backup.md), an [RF3 backup](backup-restore.md), or a complete stopped cluster copy. For a closed SQL catalog, copy the entire directory (including the job journal, such as `app.vdb.jobs`, if present) and retain it for the old build.
3. Export schema definitions and rows through the old build (for example via SQL `SELECT`), initialize a fresh cluster root with the new build, and load the exported dataset.
4. Verify row counts, known keys, indexed lookups, and application invariants before routing client traffic; once the new cluster accepts writes, rolling back to the old backup would discard them.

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
