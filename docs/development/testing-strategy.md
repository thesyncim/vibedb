# Testing strategy

[Documentation](../README.md) / [Developer guide](README.md)

Choose the cheapest test layer that observes the contract you are changing, and
satisfy the [evidence table](../../CONTRIBUTING.md#match-evidence-to-the-change).

## Test layers

| Layer | Proves | Where |
| --- | --- | --- |
| Unit & table tests | Codec grammar, validation, planner, bounded queues | Every package |
| Differential & ground-truth oracles | SIMD vs portable, heap vs durable, Vitess golden vectors; SQLancer metamorphic & DML-interleaved oracles (TLP/NoREC/DQP + `pgwire` diff); SQLLogicTest runner & embedded corpus; live PostgreSQL 18.6 grammar-guided diff (`vibedb-pgdiff`); 14-query TPC-H ground-truth suite | `storeio`, `query`, `raftstore`, `x/vitessroute`, `integration/pgcompat`; test-only harnesses `internal/sqloracle`, `internal/sqllogictest`, `internal/tpch` (CI `unit (core)` shard) |
| Fuzz targets | Malformed-input rejection & valid round-trips (124 `Fuzz*` targets across 82 files) | `query`, `replicatedstate`, `storeio`, `sql` (run locally; seed corpora run in CI) |
| Crash-point & fault devices | Atomic recovery across every write/barrier/sync + reopen | `storeio` (`FaultDevice`, `FaultJournal`), `store/durable`, `clusterrestore` |
| Deterministic Raft & Chaos DST | Replayable Raft faults and Multi-Raft chaos fuzzing without wall time | `internal/raftsim` (`chaos.go`), `raftmodel`, `raftstore` |
| Seeded model differentials | One seeded schedule drives the real component and every read lane is compared with a plain map model after every step; a failure prints the seed and the first diverging step. The replicated state machine run covers normal-path commands through batched and single apply on JSON and unique global-index relations, fused single-group transactions with intent refusals and closed-timestamp checks, ownership and schema transitions, cuts held open across later steps, checkpoints, reopen, crash images with suffix replay, and crashes inside checkpoint and apply phases (`VIBEDB_MACHINE_MODEL_SEEDS`/`_STEPS`/`_SEED` run longer) | `replicatedstate` (`TestMachineBundleMatchesModelAcrossReadLanesAndRecovery`), `store/durable` (`TestCheckpointGroupPointReadsMatchModel`) |
| Multi-group transaction histories | Concurrent clients run single- and two-group SQL updates and reads through the durable runner on real RF3 owners while a seeded schedule loses gateways before their commit decision, after it, or before the terminal, moves leadership, or cuts a leader off for longer than every write's deadline, with the production recovery driver running throughout; unknown outcomes are resolved by re-executing the same request identity, in passes because a never-admitted write stays refused by another unknown write's intent until that write is settled (`TestRF3UnadmittedWriteWaitsForTheIntentHolder` is the two-write schedule with no driver), with the ledger, pin and intent state logged for any write a pass leaves unknown, and the history and every member's quiescent state are checked for lost acknowledged writes, visible failed writes, never-written values, stale reads and half-visible two-group writes (`VIBEDB_TXN_HISTORY_SEEDS`/`_SEED`/`_ROUNDS` run longer) | `raftservice` (`TestRF3MultiGroupTransactionHistory`) |
| Abandoned-write recovery | A two-group write is abandoned five ways: its gateway lost before the commit decision, after it, or after the fused terminal ledger entry commits; its commit decision stalled past the caller's deadline with both participants prepared; or its decision held until the execution-pin lease renews from the initial to the full term, then its gateway lost after the decision. Nobody re-executes it; the production recovery driver alone must settle it within the lease term its gateway last held (initial if it never renewed, full if it did) plus two pass intervals and one attempt, leave both rows agreeing, and let a later write its intent refused be admitted. A write lost after the fused terminal entry has already released its intents and closed its request, so that case checks the later write is never refused (`VIBEDB_RECOVERY_WAIT_RUNS` repeats each case and logs the median and worst wait; each case runs on its own cluster in parallel; `VIBEDB_RECOVERY_SHARED_CLUSTER=1` runs them one at a time on one cluster across rounds) | `raftservice` (`TestRF3RecoverySettlesAnAbandonedWriteAndAdmitsTheBlockedOne`) |
| History checking | Client histories judged for fractured reads, snapshot consistency at `T`, timestamp order, per-key linearizability, session and staleness bounds; a seeded reference model with one mutation per check ([design](../design/snapshot-history-checker.md)) | `internal/histcheck`, `internal/snapshotmodel` |
| `testing/synctest` bubbles | Virtual-time retries, backoffs, leases without `time.Sleep` | `raftservice`, `gatewayruntime`, `gateway`, `cmd/vibedb-shard` |
| Allocation & race / `checkptr` | Zero/bounded allocs (`testing.AllocsPerRun`, `bench/gate`); race-free & safe `unsafe` | Storage, distributed, LATERAL race lanes; `packed-simd` |
| External-process qualifications | Shipped binaries under `SIGKILL`/`SIGSTOP`/TCP proxies (`rf3PeerProxy`) with resource bounds | `internal/gatewayruntime`, `cmd/vibedb-shard` (Linux CI gates reject skips) |
| Kubernetes & PG clients | Kind rolling restarts; `pgx`/`lib/pq`/`psql` against the embedded server, `pgx` against the cluster endpoint (`vibedb cluster dev --pg-listen`); PG 18.6 corpus (0 approved tests, so it gates no result) | `deploy/kubernetes`, `integration/pgclient`, `integration/pgcompat` |

## Core testing rules

- **Crash points:** Any new disk write or barrier needs a `FaultDevice` /
  `FaultJournal` crash point and a full reopen assertion.
- **Ambiguous distributed outcomes:** Inject reply loss and leader partition,
  then assert that retrying the exact identity returns the original outcome and
  a fresh request is not treated as a retry.
- **No `time.Sleep` stabilization:** Wait on observable conditions with a
  deadline, or move timer logic into a `testing/synctest` bubble.
- **Fuzzing locally:** Run `GOEXPERIMENT=simd go test -run '^$' -fuzz '^FuzzName$' -fuzztime 60s ./pkg`
  for new decoders and commit any crash reproducer under `testdata/fuzz/`.
- **Qualifications fail closed:** CI verifies the test exists (`go test -list`),
  passes `count` times with zero skips, and meets all summary/TSV bounds.
  Overrides (e.g. `VIBEDB_SCALE_*`) drop the `Strict` flag so relaxed runs
  never pose as qualification passes ([qualification workflows](../qualification/README.md#standalone-workflows)).

## Source map

- [internal/storeio/device_fault.go](../../internal/storeio/device_fault.go) · [recovery_journal_fault.go](../../internal/storeio/recovery_journal_fault.go)
- [internal/raftsim/doc.go](../../internal/raftsim/doc.go) · [internal/gatewayruntime/rf3_peer_proxy_test.go](../../internal/gatewayruntime/rf3_peer_proxy_test.go)
