# Testing strategy

[Documentation](../README.md) / [Developer guide](README.md)

Test a change twice. First isolate the rule, then check what a caller
can observe. For example, a decoder test can reject a truncated journal
record. A recovery test must also reopen the database and verify the
last committed rows. Both checks matter if the writer changes record
boundaries.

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

For SQL semantics, compare with [PostgreSQL 18.6](../../integration/pgcompat/README.md).
A correct `UPDATE ... RETURNING` result is only part of the check. Compare
the affected count, SQLSTATE and stored rows after commit or rollback on
temporary and durable tables. For client formatting, inspect each upstream
regression diff. Only approved scripts require byte-for-byte output.

### Check SELECT results against SQLite

[Small regression cases](../../internal/sqllogictest/testdata/sqlite_conditions.test)
run offline with `GOEXPERIMENT=simd go test ./internal/sqllogictest`. For the larger suite, fetch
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
(cd bench/competitive && GOEXPERIMENT=simd go test ./sqlitecheck -count=1 -v -timeout 12m)
```

A skip or mismatch fails the run. Start with the first setup error,
since one missing index or table can affect many queries. To isolate
the fourth file, add `-run '^TestSQLiteSelects$/^select4$'` to the test
command. Delete the temporary corpus when done.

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

### Exercise each failure boundary

For each new disk write or barrier, inject a failure using `FaultDevice`
or `FaultJournal` and reopen the database. For replicated writes, lose
a reply and partition a leader. Retry with the original identity and
bytes. Verify the original outcome and check that a fresh ID starts a
separate operation.

### Make timing reproducible

Use a deadline and wait for an observable condition. A fixed
`time.Sleep` cannot establish that a commit reached disk. Use a
`testing/synctest` bubble to control timers.

### Fuzz decoders

Replace the package and target below with the decoder under test.
Keep every crash reproducer under `testdata/fuzz/` in its package.

```sh
GOEXPERIMENT=simd go test -run '^$' -fuzz '^FuzzName$' -fuzztime 60s ./pkg
```

### Read qualification evidence

CI lists the named test, checks the required number of successful
runs with zero skips, then verifies each summary or TSV limit.
Overrides such as `VIBEDB_SCALE_*` can clear the `Strict` flag. Describe
a relaxed run as an experiment. See [qualification workflows](../qualification/README.md#standalone-workflows).

## Source map

- [internal/storeio/device_fault.go](../../internal/storeio/device_fault.go) · [recovery_journal_fault.go](../../internal/storeio/recovery_journal_fault.go)
- [internal/raftsim/doc.go](../../internal/raftsim/doc.go) · [internal/gatewayruntime/rf3_peer_proxy_test.go](../../internal/gatewayruntime/rf3_peer_proxy_test.go)
