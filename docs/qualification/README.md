# Check what CI verified

[Documentation](../README.md) · [Reproduce a job](../development/build-and-test.md) · [Inspect artifacts](../development/debugging.md)

A green package can contain skipped tests. Before using a run to justify
a rollout, find the exact commit and answer three questions.

1. Did the named test run the requested number of times without a skip?
2. Which hardware, profile and overrides set the pass criteria?
3. Did the test exercise the failure or load you care about? For example,
   adding a node during writes and splitting a shard during writes are
   [different tests](#client-load-during-topology-gates).

## Standalone workflows

Use the trigger column to decide whether you need a manual run. PR
means pull request and manual means `workflow_dispatch`. A path-filtered
workflow runs only when a change touches the paths listed under `on:` in
its file, so a pull request can be green without it having run.

Every workflow in this table runs on GitHub-hosted Ubuntu x86-64 runners.
`packed-simd.yml` and `packed-read-throughput.yml` also run on
`ubuntu-24.04-arm`. Schedules are in UTC: `nightly-fuzz.yml` at 04:17,
`postgresql-compatibility.yml` at 03:23, `clock-fault-matrix.yml` at 01:41,
`dev-hot-split.yml` at 02:29 and `rf3-soak.yml` on Sundays at
04:00.

| Workflow | Checks | Trigger | Gate / profile |
| --- | --- | --- | --- |
| [`seamless-scale-in-out.yml`](../../.github/workflows/seamless-scale-in-out.yml) | Online 3 → 4 → 3 physical-node scaling (≥3 cycles) under open-loop load with session continuity, restarts, and `safe_to_stop` | PR and `main` (path-filtered), manual | `VIBEDB_SEAMLESS_SCALE_E2E=1`, `shared-runner` |
| [`fused-node-rf3.yml`](../../.github/workflows/fused-node-rf3.yml) | Physical nodes hosting many RF3 groups (3 and 6 nodes), live enrollment, `SIGKILL`, reopen | PR and `main` (path-filtered), manual | `VIBEDB_FUSED_RF3_PROCESS_E2E=1` |
| [`durable-rf3-external.yml`](../../.github/workflows/durable-rf3-external.yml) | Gateway replacement, shard `SIGSTOP`/`SIGKILL`, lost terminal/ACK replay; multi-table read batches under partition (`count=3`) | PR, `main`, manual | `VIBEDB_DURABLE_RF3_PROCESS_E2E=1`, `VIBEDB_READ_BATCH_RF3_PROCESS_E2E=1` |
| [`node-memory.yml`](../../.github/workflows/node-memory.yml) | Start 50 tables under a memory limit. Under pressure, check large reads fail with `53200`, small reads continue and reservations return to zero. | PR, `main`, manual | `VIBEDB_NODE_MEMORY_PROCESS_E2E=1` |
| [`stale-read-rf3.yml`](../../.github/workflows/stale-read-rf3.yml) | Exercise follower and bounded-staleness reads with concurrent writes and a paused leader. Check freshness, replica use and recovery latency. | PR, `main`, manual | `VIBEDB_STALE_READ_RF3_PROCESS_E2E=1` |
| [`durable-rf3-multirelation.yml`](../../.github/workflows/durable-rf3-multirelation.yml) | Multi-table + global-index churn under leader kill and partition (`count=3`) | PR, `main`, manual | `VIBEDB_DURABLE_RF3_MULTIRELATION_E2E=1`, `VIBEDB_DURABLE_SQL_RF3_E2E=1` |
| [`restore-rf3-external.yml`](../../.github/workflows/restore-rf3-external.yml) | Fresh-identity restore, global index serving, inconsistent global-index and foreign-build refusal, leader `SIGKILL` failover (`count=3`) | PR, `main`, manual | `VIBEDB_RESTORE_RF3_PROCESS_E2E=1` |
| [`wal-retention.yml`](../../.github/workflows/wal-retention.yml) | Crash loop with bounded WAL growth (≤1 MiB), RSS, FD, and latency bounds (`count=3`) | PR, `main` | `VIBEDB_WAL_RETENTION_E2E=1` |
| [`clock-fault-matrix.yml`](../../.github/workflows/clock-fault-matrix.yml) | UTC step TLS rejection, recovery-lease stall recovery, alternating SQL routes, forced graph searches and two leader partitions on three Linux VMs with and without read authority, process suspend (`live_process_utc_step` not injected) | Nightly, PR (path-filtered), manual | `scripts/ci/clock-fault-matrix.sh`, `scripts/ci/graph-vm.sh` |
| [`dev-hot-split.yml`](../../.github/workflows/dev-hot-split.yml) | Zero-config and custom-table pressure-driven hot-shard splits + restart; repeated splits of the default table across a restart; an indexed table's split, child split, and restart (`count=3` each) | Nightly, PR (path-filtered), manual | `VIBEDB_DEV_HOT_SPLIT_COUNT=3`, `VIBEDB_DEV_HOT_SPLIT_CUSTOM_TABLE_E2E=1`, `VIBEDB_DEV_HOT_SPLIT_REPEATED=1`, `VIBEDB_DEV_HOT_SPLIT_INDEXED=1` |
| [`competitive-evidence.yml`](../../.github/workflows/competitive-evidence.yml) | Bounded matched-durability competitive + RF3 smoke run with receipt | PR, manual | `scripts/bench/run-ci-competitive-evidence.sh` |
| [`bench-gate.yml`](../../.github/workflows/bench-gate.yml) | Allocation gate (`allocs/op`, `B/op` vs base; time not gated) | PR | `go run ./bench/gate` |
| [`packed-simd.yml`](../../.github/workflows/packed-simd.yml) | SIMD parity, `checkptr` race, scalar fallback, AMD64 AVX2 extrema check | PR (path-filtered), manual | `VIBEDB_TEST_REQUIRE_AVX2=1` |
| [`packed-read-throughput.yml`](../../.github/workflows/packed-read-throughput.yml) | Observation-only ABBA packed scan/point benchmarks (no threshold) | PR (path-filtered) | none |
| [`postgresql-compatibility.yml`](../../.github/workflows/postgresql-compatibility.yml) | Compare PostgreSQL 18.6 regression output over `pgwire`. [Approved tests](../../integration/pgcompat/approved-tests.txt) including `delete` must match exactly. Inspect the remaining differences and the live `pgdiff` oracle separately. | Nightly, manual | `integration/pgcompat/run-postgres-regression.sh` |
| [`p01-apply-10m.yml`](../../.github/workflows/p01-apply-10m.yml) | Point update on 10M rows within page-read/split/alloc/growth bounds | Manual, or a PR labeled `p01-apply-10m` | `VIBEDB_APPLY_10M=1` |
| [`snapshot-promotion.yml`](../../.github/workflows/snapshot-promotion.yml) | Partition a Linux guest running a mirror, restore its link and verify writes after the publisher exits. | PR (path-filtered), `main`, manual | `scripts/ci/snapshot-vm.sh` |
| [`rf3-soak.yml`](../../.github/workflows/rf3-soak.yml) | Exercise multiple ranges with concurrent transactions, faults and backup checks. Record the seed and disk growth limit. | Weekly, manual | Workflow inputs |
| [`nightly-fuzz.yml`](../../.github/workflows/nightly-fuzz.yml) | Discover and divide fuzz targets across six runners. Keep failing inputs for replay. | Nightly, manual | `fuzztime` |
| [`docs.yml`](../../.github/workflows/docs.yml) | Markdown links, anchors, and structure | PR, `main` | `make docs-check` |

## Qualification jobs in `ci.yml`

The [main workflow](../../.github/workflows/ci.yml) also runs these checks.

| Job area | Evidence to find |
| --- | --- |
| Recovery and replica replacement | Durable RF3 recovery, 17 bounded metrics including failover within 30 s, replacement within 90 s and RSS up to 8 GiB. Check `pgx`, `lib/pq` and `psql` clients. |
| Shards and transport | Moves across 10 shard processes, `bench/rf3chaos`, mTLS certificate rotation, confused-deputy faults and exhaustive RF3 quorum cuts. |
| Repository contracts | Six restore publication interruptions repeated three times, generated contracts and deterministic Kubernetes rendering. |
| Kubernetes | Bootstrap a three-worker Kind cluster, perform a rolling restart and check readiness. |

macOS runs in one place: the `portable-rf3` job of `ci.yml`, on
`ubuntu-latest` and `macos-latest`. The unit, SQL, SIMD and storage race
jobs run on `ubuntu-latest` and `ubuntu-24.04-arm`. On a pull request the
unit and SQL jobs run on `ubuntu-latest` only. The `cross-compile`
job compiles packages and tests for `linux/386`, `windows/386`,
`windows/amd64` and `windows/arm64` without running them.

For portability, check **both Ubuntu and macOS**. Look for
`TestPostgreSQLDevOnlineCreateTableAndRestart` to confirm that a table
can be created, written, restarted and read. Check the portable and
sealed store tests in `internal/storeio`, `store/durable` and `sql/driver`.

`TestServeRF3ShippedCompositionThreeProcesses` runs three times. Three
`serve-rf3` processes elect a leader and answer authenticated probes.
A fourth joins as a learner, restarts and becomes a voter before a voter
leaves. Five additional tests cover ownership, admission and promotion
in `internal/multiraft`, `internal/raftservice` and `internal/rafttransport`.

## Client load during topology gates

| Test | Traffic during the change |
| --- | --- |
| `dev-hot-split.yml` | Serial point reads trigger admission. The client then polls the catalog and operation record. Seed writes and mutation checks occur outside the split. |
| `ci.yml` hot-shard mutation | The replica move starts after writes finish. A separate split sees four serial updates to one key, two before and two after killing the source leader and pausing a follower. |
| `seamless-scale-in-out.yml` | Join, rebalance and retirement move replicas. About 20% of offered operations are single-row autocommit inserts on a primary-key-only table. The remainder are point reads. |

These runs leave three scenarios open. They do not exercise a transaction
across groups during a split, concurrent writers on the splitting group,
or a second topology change on a distribution with a split in progress.

## Seamless-scale profiles

`TestSeamlessScaleInOutProcessQualification` uses
`VIBEDB_SEAMLESS_SCALE_PROFILE` to select the bounds below.

| Profile | Scaling latency (p50/p95/p99 vs base) | Post-scale | Throughput (during / after) | Max pause | Load |
| --- | --- | --- | --- | --- | --- |
| `dedicated` (default) | 1.05× / 1.10× / 1.15× + 100 µs | same | ≥99% / ≥99% | 100 ms (continuity check) | Auto capacity search |
| `shared-runner` (CI) | 20× + 250 ms | 3× | ≥50% / ≥90% | 5 s (no continuity check) | Fixed 400 req/s |

Both profiles enforce zero errors, zero misses, and intact data. CI only proves
`shared-runner`; `dedicated` targets require controlled hardware. Setting any
`VIBEDB_SCALE_*` override produces non-strict diagnostic evidence. See
[seamless scale method](../benchmarks/seamless-scale-in-out-method.md).
