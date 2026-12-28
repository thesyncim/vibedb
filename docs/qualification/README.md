# CI qualification and test coverage

[Documentation](../README.md) · [Reproduce a job](../development/build-and-test.md) · [Inspect artifacts](../development/debugging.md)

A passing package can include skipped tests. Before using a run as
rollout evidence, verify the commit and the following conditions.

1. The named test completed the required number of runs without skips.
2. The runner hardware, profile and overrides match the intended pass criteria.
3. The test applied the relevant load during the target failure or topology
   change. [Client traffic differs between node additions and shard splits](#client-load-during-topology-gates).

## Standalone workflows

PR denotes a pull request. Manual runs use `workflow_dispatch`.
A path-filtered trigger requires a change to a path listed under `on:`.
A pull request can pass without running every workflow.

All listed workflows run on GitHub-hosted Ubuntu x86-64 runners.
`packed-simd.yml` and `packed-read-throughput.yml` also run on
`ubuntu-24.04-arm`. Scheduled times are UTC.

| Workflow | Checks | Trigger | Gate / profile |
| --- | --- | --- | --- |
| [`seamless-scale-in-out.yml`](../../.github/workflows/seamless-scale-in-out.yml) | Online scaling from three physical nodes to four and back under open-loop load. At least three cycles cover session continuity, restarts and `safe_to_stop`. | PR and `main` (path-filtered), manual | `VIBEDB_SEAMLESS_SCALE_E2E=1`, `shared-runner` |
| [`fused-node-rf3.yml`](../../.github/workflows/fused-node-rf3.yml) | Multiple RF3 groups on three and six physical nodes. Tests cover live enrollment, `SIGKILL` and reopen. | PR and `main` (path-filtered), manual | `VIBEDB_FUSED_RF3_PROCESS_E2E=1` |
| [`durable-rf3-external.yml`](../../.github/workflows/durable-rf3-external.yml) | Gateway replacement, shard `SIGSTOP` and `SIGKILL`, replay after lost terminal or ACK replies, and multi-table read batches during a partition (`count=3`). | PR, `main`, manual | `VIBEDB_DURABLE_RF3_PROCESS_E2E=1`, `VIBEDB_READ_BATCH_RF3_PROCESS_E2E=1` |
| [`node-memory.yml`](../../.github/workflows/node-memory.yml) | Startup with 50 tables under a memory limit. Large reads must fail with `53200` under pressure. Small reads must continue. Reservations must return to zero. | PR, `main`, manual | `VIBEDB_NODE_MEMORY_PROCESS_E2E=1` |
| [`stale-read-rf3.yml`](../../.github/workflows/stale-read-rf3.yml) | Follower and bounded-staleness reads during concurrent writes and a leader pause. Checks cover freshness, replica use and recovery latency. | PR, `main`, manual | `VIBEDB_STALE_READ_RF3_PROCESS_E2E=1` |
| [`durable-rf3-multirelation.yml`](../../.github/workflows/durable-rf3-multirelation.yml) | Multi-table and global-index churn during leader termination and partition (`count=3`). | PR, `main`, manual | `VIBEDB_DURABLE_RF3_MULTIRELATION_E2E=1`, `VIBEDB_DURABLE_SQL_RF3_E2E=1` |
| [`restore-rf3-external.yml`](../../.github/workflows/restore-rf3-external.yml) | Restore with fresh identities, global index serving and leader `SIGKILL` failover (`count=3`). Restore must reject inconsistent global indexes and foreign builds. | PR, `main`, manual | `VIBEDB_RESTORE_RF3_PROCESS_E2E=1` |
| [`wal-retention.yml`](../../.github/workflows/wal-retention.yml) | Crash loop with WAL growth ≤1 MiB and bounds on RSS, file descriptors and latency (`count=3`). | PR, `main`, manual | `VIBEDB_WAL_RETENTION_E2E=1` |
| [`clock-fault-matrix.yml`](../../.github/workflows/clock-fault-matrix.yml) | TLS rejection after a UTC step, recovery from a lease stall, process suspension, alternating SQL routes, forced graph searches and two leader partitions. Three Linux VMs run with and without read authority. The workflow omits `live_process_utc_step` injection. | Nightly 01:41, PR (path-filtered), manual | `scripts/ci/clock-fault-matrix.sh`, `scripts/ci/graph-vm.sh` |
| [`dev-hot-split.yml`](../../.github/workflows/dev-hot-split.yml) | Pressure-driven splits and restart with default and custom tables. Repeated default-table splits span a restart. The indexed case splits the table and a child before restart. Each case uses `count=3`. | Nightly 02:29, PR (path-filtered), manual | `VIBEDB_DEV_HOT_SPLIT_COUNT=3`, `VIBEDB_DEV_HOT_SPLIT_CUSTOM_TABLE_E2E=1`, `VIBEDB_DEV_HOT_SPLIT_REPEATED=1`, `VIBEDB_DEV_HOT_SPLIT_INDEXED=1` |
| [`competitive-evidence.yml`](../../.github/workflows/competitive-evidence.yml) | Bounded competitive and RF3 smoke tests with matched durability and a receipt. | PR, manual | `scripts/bench/run-ci-competitive-evidence.sh` |
| [`bench-gate.yml`](../../.github/workflows/bench-gate.yml) | Compare `allocs/op` and `B/op` against the base revision. Timing has no pass threshold. | PR | `go run ./bench/gate` |
| [`packed-simd.yml`](../../.github/workflows/packed-simd.yml) | SIMD parity, `checkptr` and race checks, scalar fallback and AMD64 AVX2 extrema. | PR (path-filtered), manual | `VIBEDB_TEST_REQUIRE_AVX2=1` |
| [`packed-read-throughput.yml`](../../.github/workflows/packed-read-throughput.yml) | ABBA measurements of packed scans and point reads. No pass threshold. | PR (path-filtered) | none |
| [`postgresql-compatibility.yml`](../../.github/workflows/postgresql-compatibility.yml) | Compare PostgreSQL 18.6 regression output over `pgwire`. [Approved tests](../../integration/pgcompat/approved-tests.txt), including `delete`, must match exactly. Inspect other differences and the live `pgdiff` oracle separately. | Nightly 03:23, manual | `integration/pgcompat/run-postgres-regression.sh` |
| [`p01-apply-10m.yml`](../../.github/workflows/p01-apply-10m.yml) | Point update on a 10-million-row table with bounds on page reads, splits, allocations and growth. | Manual, or a PR labeled `p01-apply-10m` | `VIBEDB_APPLY_10M=1` |
| [`snapshot-promotion.yml`](../../.github/workflows/snapshot-promotion.yml) | Partition a Linux guest running a mirror. Restore connectivity and verify writes after the publisher exits. | PR (path-filtered), `main`, manual | `scripts/ci/snapshot-vm.sh` |
| [`rf3-soak.yml`](../../.github/workflows/rf3-soak.yml) | Concurrent transactions, faults and backup checks across multiple ranges. Record the seed and disk growth limit. | Sunday 04:00, manual | Workflow inputs |
| [`nightly-fuzz.yml`](../../.github/workflows/nightly-fuzz.yml) | Fuzz target discovery and distribution across six runners. Retain failing inputs for replay. | Nightly 04:17, manual | `fuzztime` |
| [`docs.yml`](../../.github/workflows/docs.yml) | Markdown links, anchors and structure. | PR, `main`, manual | `make docs-check` |

## Qualification jobs in `ci.yml`

The [main workflow](../../.github/workflows/ci.yml) includes process,
recovery, portability and deployment tests.

| Area | Coverage |
| --- | --- |
| Recovery and replica replacement | Durable RF3 recovery and 17 bounded metrics. Limits include 30 s for failover, 90 s for replacement and 8 GiB for RSS. Check `pgx`, `lib/pq` and `psql` clients. |
| Shards and transport | Moves across 10 shard processes, `bench/rf3chaos`, mTLS certificate rotation, confused-deputy faults and exhaustive RF3 quorum cuts. |
| Repository contracts | Six restore publication interruptions repeated three times, generated contracts and deterministic Kubernetes rendering. |
| Kubernetes | Three-worker Kind bootstrap, rolling restart and readiness checks. |

### Platform coverage

| Job | Platforms |
| --- | --- |
| `portable-rf3` | `ubuntu-latest` and `macos-latest`. This is the only macOS job. |
| Unit and SQL | `ubuntu-latest` on pull requests. Other runs also use `ubuntu-24.04-arm`. |
| SIMD and storage race | `ubuntu-latest` and `ubuntu-24.04-arm` |
| `cross-compile` | `linux/386`, `windows/386`, `windows/amd64` and `windows/arm64`. This job compiles packages and tests without running them. |

Check the `portable-rf3` results on **both Ubuntu and macOS**.

- `TestPostgreSQLDevOnlineCreateTableAndRestart` creates a table,
  writes rows, restarts the cluster and reads the rows back.
- Portable and sealed store tests cover `internal/storeio`,
  `store/durable` and `sql/driver`.
- `TestServeRF3ShippedCompositionThreeProcesses` runs three times.
  Three `serve-rf3` processes elect a leader and answer authenticated
  probes. A fourth joins as a learner and restarts. Promotion precedes
  removal of an existing voter.
- Five additional tests cover ownership, admission and promotion in
  `internal/multiraft`, `internal/raftservice` and `internal/rafttransport`.

## Client load during topology gates

| Test | Traffic during the change |
| --- | --- |
| `dev-hot-split.yml` | Serial point reads trigger admission. The client then polls the catalog and operation record. Seed writes and mutation checks occur outside the split. |
| `ci.yml` hot-shard mutation | The replica move starts after writes finish. A separate split includes four serial updates to one key. Two precede source leader termination and follower suspension. Two follow those faults. |
| `seamless-scale-in-out.yml` | Join, rebalance and retirement move replicas. About 20% of offered operations are single-row autocommit inserts on a primary-key-only table. The remainder are point reads. |

These tests leave three scenarios unverified.

- A transaction spanning groups during a split.
- Concurrent writers on the splitting group.
- A second topology change on a distribution with a split in progress.

## Seamless-scale profiles

`VIBEDB_SEAMLESS_SCALE_PROFILE` selects the bounds for
`TestSeamlessScaleInOutProcessQualification`. CI runs `shared-runner`.
The default `dedicated` profile requires controlled hardware.

Latency limits multiply each baseline percentile by the corresponding
factor and add the profile's allowance. Throughput minima are fractions
of baseline throughput.

| Bound | `dedicated` (default) | `shared-runner` (CI) |
| --- | --- | --- |
| Latency during steady scaling (p50 / p95 / p99) | 1.05× / 1.10× / 1.15× | 20× for each percentile |
| Latency after scaling (p50 / p95 / p99) | 1.05× / 1.10× / 1.15× | 3× for each percentile |
| Additive latency allowance | 100 µs | 250 ms |
| Minimum throughput during / after scaling | 99% / 99% | 50% / 90% |
| Maximum steady-state pause | 100 ms | 5 s |
| Completion gap continuity check | Enabled | Disabled |
| Offered load | Automatic capacity search | Fixed 400 req/s |

Both profiles require zero errors, timeouts and missed arrivals.
Acknowledged data must remain intact. Setting any `VIBEDB_SCALE_*`
override makes the run non-strict and diagnostic only. See the
[seamless scale method](../benchmarks/seamless-scale-in-out-method.md)
for recovery windows and evidence requirements.
