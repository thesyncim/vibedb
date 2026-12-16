# Testing strategy

[Documentation](../README.md) / [Developer guide](README.md)

Start with the smallest test that reproduces the failure. Add a second
check at the boundary where a caller observes it. For example, a journal
codec test can catch a corrupt length, but only reopening the database
shows which rows survived a crash.

## Test layers

| Change | Check | Starting point |
| --- | --- | --- |
| Parser or codec | Round trips, malformed input, fuzz seeds | `sql`, `internal/storeio` |
| Execution or indexing | Compare independent plans and reference answers | `internal/sqloracle`, `internal/sqllogictest`, `internal/tpch` |
| Persistence | Interrupt a write or sync, then reopen | `FaultDevice`, `FaultJournal`, `store/durable` |
| Timers and retries | Advance virtual time and wait for an observable condition | `testing/synctest` |
| Replication | Replay the same fault schedule | `internal/raftsim`, `internal/replicatedstate` |
| Transaction recovery | Lose the gateway before and after the decision | `internal/raftservice` |
| Client compatibility | Use the actual driver and inspect returned types | `integration/pgclient`, [PostgreSQL regression tests](../../integration/pgcompat/README.md) |
| Allocation or concurrency | Run allocation checks and the race detector | [Allocation gate](../../bench/gate/README.md) and [build guide](build-and-test.md) |
| Deployment | Run the built binaries under process faults | [Qualification workflows](../qualification/README.md) |

### PostgreSQL behavior

Use [PostgreSQL 18.6](../../integration/pgcompat/README.md) to settle dialect
differences. The live `UPDATE` tests compare returned rows, stored data,
command tags and SQLSTATEs for temporary and durable tables. The upstream
regression scripts also check client formatting. Inspect their individual
results because the runner only enforces exact matches for approved scripts.

### Check SELECT results against SQLite

[Small regression cases](../../internal/sqllogictest/testdata/sqlite_conditions.test)
run offline with `go test ./internal/sqllogictest`. For the larger suite, fetch
the five [SQLLogicTest SELECT files](https://github.com/gregrahn/sqllogictest/tree/c93ac416f05635ff5cc490009add936d9753d01d/test)
into a temporary directory. The [comparison test](../../bench/competitive/sqlitecheck/sqlite_test.go)
checks each file's SHA-256, verifies the expected answers with SQLite, then
runs the same queries against VibeDB in memory and on disk. It uses the
benchmark module's SQLite driver.

Run these commands from the repository root to check all 8,884 queries and
1,822 setup statements on each engine.

```sh
export VIBEDB_SQLITE_SELECT_DIR="$(mktemp -d)"
rev=c93ac416f05635ff5cc490009add936d9753d01d
curl -fsSL "https://raw.githubusercontent.com/gregrahn/sqllogictest/$rev/test/select[1-5].test" \
  -o "$VIBEDB_SQLITE_SELECT_DIR/select#1.test"
cd bench/competitive
go test ./sqlitecheck -count=1 -v -timeout 12m
```

All three engines receive the same setup statements, queries and expected
results. The runner reports skipped records and any mismatches as failures.
Start with setup failures, since a missing table or index may affect later
queries. To rerun a single file, add `-run '^TestSQLiteSelects$/^select4$'`.

### Reproduce a seeded failure

- For state-machine divergence, retain `VIBEDB_MACHINE_MODEL_SEED` and
  `VIBEDB_MACHINE_MODEL_STEPS`. Compare the first differing read with the
  reference map before examining later steps.
- For `TestRF3MultiGroupTransactionHistory`, record `VIBEDB_TXN_HISTORY_SEED`
  and `VIBEDB_TXN_HISTORY_ROUNDS`. Resolve unknown writes with their original
  identities, then compare the history with the final state of every member.
- For abandoned requests, run
  `TestRF3RecoverySettlesAnAbandonedWriteAndAdmitsTheBlockedOne`. Leave
  recovery to the driver. Check both the original rows and the next write
  that was blocked by the old intent.

The [history checker](../design/snapshot-history-checker.md) describes the
difference between checking a single key and detecting a fractured read.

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
