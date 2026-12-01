# Qualification workflows

[Documentation](../README.md) / Qualification

A **qualification** is a named CI workflow with fixed pass criteria: the named
test must exist, execute without skipping for the required repeat count, and
meet all stated bounds. Results apply only to the tested revision, runner, and
scenario. See [build and test](../development/build-and-test.md) and
[debugging](../development/debugging.md) to run gates locally.

## Standalone workflows

| Workflow | Checks | Trigger | Gate / profile |
| --- | --- | --- | --- |
| [`seamless-scale-in-out.yml`](../../.github/workflows/seamless-scale-in-out.yml) | Online 3 → 4 → 3 physical-node scaling (≥3 cycles) under open-loop load with session continuity, restarts, and `safe_to_stop` | PR, `main`, manual | `VIBEDB_SEAMLESS_SCALE_E2E=1`, `shared-runner` |
| [`fused-node-rf3.yml`](../../.github/workflows/fused-node-rf3.yml) | Physical nodes hosting many RF3 groups (3 and 6 nodes), live enrollment, `SIGKILL`, reopen | PR and `main` (path-filtered), manual | `VIBEDB_FUSED_RF3_PROCESS_E2E=1` |
| [`durable-rf3-external.yml`](../../.github/workflows/durable-rf3-external.yml) | Gateway replacement, shard `SIGSTOP`/`SIGKILL`, lost terminal/ACK replay; multi-table read batches under partition (`count=3`) | PR, `main`, manual | `VIBEDB_DURABLE_RF3_PROCESS_E2E=1`, `VIBEDB_READ_BATCH_RF3_PROCESS_E2E=1` |
| [`node-memory.yml`](../../.github/workflows/node-memory.yml) | `cluster dev` with 50 tables under a container memory limit: every node derives its plan from the cgroup, opens every collection (page-cache capacity granted past the share reported, not refused), and serves; the shed test first calibrates on the runner (each node's idle and loaded memory and the memory each written batch adds, with a bound nothing reaches), restarts the nodes on the same data with a bound derived from those measurements, then writes data one batch at a time under the same read load until a node trips, and large reads are shed with SQLSTATE `53200`, small reads are never shed, each shed reaches the client exactly once, sessions keep working, query charges return to zero, and every statement either succeeds or fails with `53200` (every SQLSTATE seen is counted) | PR, `main`, manual | `VIBEDB_NODE_MEMORY_PROCESS_E2E=1` |
| [`stale-read-rf3.yml`](../../.github/workflows/stale-read-rf3.yml) | `stale` and `follower` reads through `cluster dev` over PostgreSQL wire: freshness oracle, metric-proven follower serving, group-leader node `SIGSTOP`/`SIGCONT` under concurrent writes (reads that need no leader under 2 s, leader-barrier fallback exercised), exact final state (`count=3`) | PR, `main`, manual | `VIBEDB_STALE_READ_RF3_PROCESS_E2E=1` |
| [`durable-rf3-multirelation.yml`](../../.github/workflows/durable-rf3-multirelation.yml) | Multi-table + global-index churn under leader kill and partition (`count=3`) | PR, `main`, manual | `VIBEDB_DURABLE_RF3_MULTIRELATION_E2E=1`, `VIBEDB_DURABLE_SQL_RF3_E2E=1` |
| [`restore-rf3-external.yml`](../../.github/workflows/restore-rf3-external.yml) | Fresh-identity restore, global index serving, inconsistent global-index and foreign-build refusal, leader `SIGKILL` failover (`count=3`) | PR, `main`, manual | `VIBEDB_RESTORE_RF3_PROCESS_E2E=1` |
| [`wal-retention.yml`](../../.github/workflows/wal-retention.yml) | Crash loop with bounded WAL growth (≤1 MiB), RSS, FD, and latency bounds (`count=3`) | PR, `main` | `VIBEDB_WAL_RETENTION_E2E=1` |
| [`clock-fault-matrix.yml`](../../.github/workflows/clock-fault-matrix.yml) | UTC step TLS rejection, logical-pulse stall recovery, leader isolation retries, process suspend (`live_process_utc_step` not injected) | PR, manual | `scripts/ci/clock-fault-matrix.sh` |
| [`dev-hot-split.yml`](../../.github/workflows/dev-hot-split.yml) | Zero-config and custom-table pressure-driven hot-shard splits + restart; repeated splits of the default table across a restart; an indexed table's split, child split, and restart (`count=3` each) | PR, manual | `VIBEDB_DEV_HOT_SPLIT_COUNT=3`, `VIBEDB_DEV_HOT_SPLIT_CUSTOM_TABLE_E2E=1`, `VIBEDB_DEV_HOT_SPLIT_REPEATED=1`, `VIBEDB_DEV_HOT_SPLIT_INDEXED=1` |
| [`competitive-evidence.yml`](../../.github/workflows/competitive-evidence.yml) | Bounded matched-durability competitive + RF3 smoke run with receipt | PR, manual | `scripts/bench/run-ci-competitive-evidence.sh` |
| [`bench-gate.yml`](../../.github/workflows/bench-gate.yml) | Allocation gate (`allocs/op`, `B/op` vs base; time not gated) | PR | `go run ./bench/gate` |
| [`packed-simd.yml`](../../.github/workflows/packed-simd.yml) | SIMD parity, `checkptr` race, scalar fallback, AMD64 AVX2 extrema check | PR (packed), manual | `VIBEDB_TEST_REQUIRE_AVX2=1` |
| [`packed-read-throughput.yml`](../../.github/workflows/packed-read-throughput.yml) | Observation-only ABBA packed scan/point benchmarks (no threshold) | PR (packed) | none |
| [`postgresql-compatibility.yml`](../../.github/workflows/postgresql-compatibility.yml) | Pinned PostgreSQL 18.6 regression corpus via `pgwire`. It records mismatches but gates no SQL result: `approved-tests.txt` lists 0 tests, so only timeouts and client failures fail it | Nightly, manual | `integration/pgcompat/run-postgres-regression.sh` |
| [`p01-apply-10m.yml`](../../.github/workflows/p01-apply-10m.yml) | Point update on 10M rows within page-read/split/alloc/growth bounds | Manual, label | `VIBEDB_APPLY_10M=1` |
| [`docs.yml`](../../.github/workflows/docs.yml) | Markdown links, anchors, and structure | PR, `main` | `make docs-check` |

## Qualification jobs in `ci.yml`

- **Recovery, replica replacement & PG clients:** Durable SQL RF3 recovery,
  automatic replica replacement (17 bounded metrics: failover ≤30 s,
  replacement ≤90 s, RSS ≤8 GiB), plus `pgx`, `lib/pq`, and `psql`.
- **Hot-shard & transport:** Write-driven hot-shard moves across 10 shard
  processes, `bench/rf3chaos`, mTLS cert rotation & confused-deputy faults, and
  exhaustive RF3 quorum cuts.
- **Repository contracts:** Six restore-activation publication cuts (`count=3`),
  stale generated contract checks, and deterministic Kubernetes manifest render.
- **Portable RF3 (`ubuntu-latest` + `macos-latest`):** Create a table, write,
  restart, and read back (`TestPostgreSQLDevOnlineCreateTableAndRestart`);
  portable/sealed store tests in `internal/storeio`, `store/durable`, and
  `sql/driver`; `TestServeRF3ShippedCompositionThreeProcesses`
  (`-count=3`): three `serve-rf3` processes elect a leader and answer
  authenticated probes, then a fourth process is added as a learner,
  restarted, promoted, and a voter is removed; five named ownership,
  admission, and promotion tests in `internal/multiraft`,
  `internal/raftservice`, and `internal/rafttransport`. This job is the only
  CI job that runs on macOS.
- **Kubernetes RF3 (Kind):** Three-worker Kind cluster render, bootstrap,
  rolling restart, and readiness check.

## Client load during topology gates

What each topology gate runs while its split or move executes:

- **`dev-hot-split.yml`:** the pressure that admits each split is serial
  point reads on one connection; once the split is seen the test only polls
  the catalog and operation row, so the split runs without client traffic.
  Writes (seed inserts, per-shard updates, the indexed table's
  insert/update/delete checks) run only before admission or after the split
  completes.
- **`ci.yml` `hot-shard-mutation`:** the replica move runs after its writes
  finish, with no traffic. The explicitly admitted split runs under four
  serial single-row `UPDATE`s on one key, two before and two after a source
  leader kill and follower pause.
- **`seamless-scale-in-out.yml`:** node join, rebalance and decommission
  (replica moves, no splits) under open-loop load: about one in five jobs is
  an autocommit single-row `INSERT` on a PK-only table, the rest are point
  reads; no statement or transaction spans groups.

None of these gates runs multi-group transactions or concurrent writes
against a group while it splits, and none publishes a second topology
operation on a distribution while a split on it is open.

## Seamless-scale profiles

`TestSeamlessScaleInOutProcessQualification` selects bounds via
`VIBEDB_SEAMLESS_SCALE_PROFILE`:

| Profile | Scaling latency (p50/p95/p99 vs base) | Post-scale | Throughput (during / after) | Max pause | Load |
| --- | --- | --- | --- | --- | --- |
| `dedicated` (default) | 1.05× / 1.10× / 1.15× + 100 µs | same | ≥99% / ≥99% | 100 ms (continuity check) | Auto capacity search |
| `shared-runner` (CI) | 20× + 250 ms | 3× | ≥50% / ≥90% | 5 s (no continuity check) | Fixed 400 req/s |

Both profiles enforce zero errors, zero misses, and intact data. CI only proves
`shared-runner`; `dedicated` targets require controlled hardware. Setting any
`VIBEDB_SCALE_*` override produces non-strict diagnostic evidence. See
[seamless scale method](../benchmarks/seamless-scale-in-out-method.md).
