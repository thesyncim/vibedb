# Testing strategy

[Documentation](../README.md) / [Developer guide](README.md)

Changes in VibeDB are typically verified at two levels: a focused unit test
that isolates the rule under change, and an end-to-end check that verifies
what a caller observes across restarts, faults, or wire boundaries. A decoder
test can confirm that a truncated journal record is rejected, for instance,
while a companion recovery test reopens the database and checks that the last
committed rows survived intact. Both layers are needed whenever record
boundaries or write ordering change.

## Test layers

| Change area | Verification focus | Starting point |
| --- | --- | --- |
| Parser or codec | Round trips, malformed input, fuzz seeds | `sql`, `internal/storeio` |
| Execution or indexing | Independent plans and reference answers | `internal/sqloracle`, `internal/sqllogictest`, `internal/tpch` |
| Persistence | Interrupted writes or syncs followed by reopen | `FaultDevice`, `FaultJournal`, `store/durable` |
| Timers and retries | Virtual time advancement and observable conditions | `testing/synctest` |
| Replication | Deterministic replay of fault schedules | `internal/raftsim`, `internal/replicatedstate` |
| Transaction recovery | Gateway loss before and after commit decision | `internal/raftservice` |
| Client compatibility | Real drivers and returned column metadata | `integration/pgclient`, [PostgreSQL regression tests](../../integration/pgcompat/README.md) |
| Allocation or concurrency | Allocation counters and race detector | [Allocation gate](../../bench/gate/README.md) and [build guide](build-and-test.md) |
| Deployment | Built binaries under process-level faults | [Qualification workflows](../qualification/README.md) |

### PostgreSQL behavior

SQL semantics are validated against
[PostgreSQL 18.6](../../integration/pgcompat/README.md). Checking the
returned tuples of an `UPDATE ... RETURNING` statement is only part of the
contract; tests should also compare the affected row count, SQLSTATE, and
stored rows after commit or rollback on both temporary and durable tables.
For client formatting changes, inspect every upstream regression diff,
noting that only approved scripts require byte-for-byte parity.

### Check SELECT results against SQLite

A [small regression subset](../../bench/competitive/sqlitecheck/sqllogictest/testdata/sqlite_conditions.test)
runs offline with `cd bench/competitive && GOEXPERIMENT=simd go test ./sqlitecheck/sqllogictest`. For
broader coverage, fetch the five
[SQLLogicTest SELECT files](https://github.com/gregrahn/sqllogictest/tree/c93ac416f05635ff5cc490009add936d9753d01d/test)
into a temporary directory. The
[comparison test](../../bench/competitive/sqlitecheck/sqlite_test.go) verifies
each file's SHA-256 digest, checks the expected answers against SQLite using
the benchmark module's SQLite driver, and then executes the same queries
against VibeDB in memory and on disk.

Run the commands below from the repository root to execute all 8,884 queries
and 1,822 setup statements on each engine:

```sh
export VIBEDB_SQLITE_SELECT_DIR="$(mktemp -d)"
rev=c93ac416f05635ff5cc490009add936d9753d01d
curl -fsSL "https://raw.githubusercontent.com/gregrahn/sqllogictest/$rev/test/select[1-5].test" \
  -o "$VIBEDB_SQLITE_SELECT_DIR/select#1.test"
(cd bench/competitive && GOEXPERIMENT=simd go test ./sqlitecheck -count=1 -v -timeout 12m)
```

Any skip or mismatch fails the run. When investigating failures, begin with
the first setup error, because a single missing table or index can cascade
into many subsequent query mismatches. To run only the fourth file, append
`-run '^TestSQLiteSelects$/^select4$'` to the `go test` invocation. Delete
the temporary corpus directory once finished.

### Reproduce a seeded failure

- For state-machine divergence, retain both `VIBEDB_MACHINE_MODEL_SEED` and
  `VIBEDB_MACHINE_MODEL_STEPS`, and inspect the first differing read against
  the reference map before examining later operations.
- For `TestRF3MultiGroupTransactionHistory`, record `VIBEDB_TXN_HISTORY_SEED`
  and `VIBEDB_TXN_HISTORY_ROUNDS`. Resolve uncertain writes using their
  original identities, then compare the recorded history against the final
  state of every member.
- For abandoned requests, run
  `TestRF3RecoverySettlesAnAbandonedWriteAndAdmitsTheBlockedOne`, letting the
  driver perform recovery automatically, and verify both the original rows
  and the subsequent write that had been blocked by the prior intent.

The [history checker](../design/snapshot-history-checker.md) explains why
single-key checks are insufficient to detect fractured reads across keys.

## Core testing rules

### Exercise each failure boundary

Whenever a change introduces a disk write or durability barrier, inject a
fault with `FaultDevice` or `FaultJournal` and reopen the database. For
replicated writes, drop a reply and partition the leader, then retry with
the original request ID and canonical bytes to confirm that the original
outcome is returned and that a fresh ID executes as a separate operation.

### Make timing reproducible

Synchronize tests by waiting on an observable condition with a deadline; a
fixed `time.Sleep` cannot prove that a commit reached disk. Use a
`testing/synctest` bubble whenever a test controls timers or retry delays.

### Fuzz decoders

Substitute the target name and package below when fuzzing a decoder, and
commit any minimized crash reproducer under `testdata/fuzz/` in that
package:

```sh
GOEXPERIMENT=simd go test -run '^$' -fuzz '^FuzzName$' -fuzztime 60s ./pkg
```

### Read qualification evidence

CI confirms that each named test executed the required number of times with
zero skips and satisfied all summary and TSV bounds. Environment overrides
such as `VIBEDB_SCALE_*` can clear the `Strict` flag, so any relaxed run
should be treated and documented as an experiment rather than qualification
evidence. See [qualification workflows](../qualification/README.md#standalone-workflows)
for job definitions and profiles.

## Source map

- [internal/storeio/device_fault.go](../../pkg/storeio/device_fault.go) · [recovery_journal_fault.go](../../pkg/storeio/recovery_journal_fault.go)
- [internal/raftsim/doc.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftsim/doc.go) · [internal/gatewayruntime/rf3_peer_proxy_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/rf3_peer_proxy_test.go)
