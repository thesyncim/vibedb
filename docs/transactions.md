# Transactions

[Documentation](README.md) / [Design](design/README.md) · [Stability](status.md)

For embedded SQL use [`vibedb.WithTx`](api/sql.md#embedded-sessions).
Return an error from the callback to roll back. See [savepoints](api/sql.md#transactions-and-savepoints)
for partial rollback and [distributed transactions](design/distributed-transactions.md) for RF3.

## Keyed document transactions

In the [documents package](api/native.md), use `View` when two reads must agree, and `Update` when the second operation
depends on the first. For example, read a reservation and mark a seat taken
in the same update. Only send the confirmation after the commit succeeds.

| Outcome | What the application should do |
| --- | --- |
| Success | Act on the committed values. |
| `ErrTxConflict` | Repeat the whole transaction against fresh data with backoff. |
| `ErrCommitOutcomeUnknown` | Stop writing, reopen the complete database and check the reservation by key. |
| `ErrTxTooLarge` | Reduce the write set or review the [limits](#default-limits) before retrying. |

## Transaction APIs

| Need | API | Contract |
| --- | --- | --- |
| Read-write transaction | `db.Update(fn)` / `db.Begin()` | Serializable at commit; `Update` rolls back on error/panic, never auto-retries |
| Coherent read-only cut | `db.View(fn)` / `db.BeginReadOnly()` | Single database cut at begin; writes return `ErrTxReadOnly` |
| Heap multi-collection batch | `store.UpdateCollections` | Visibility-atomic to `store.Database.Snapshot`; no persistence |
| Durable multi-collection batch | `(*durable.Database).Update` | Conditional prepares + `txn.vtm` decision |

## Visibility and conflict detection

- `View` captures one coherent database cut at begin.
- `Update` snapshots each collection lazily on first touch plus staged writes
  (read-your-writes). Reads inside `Update` are **provisional** until commit
  succeeds (no opacity)—do not emit external side effects before `Commit`.
- At commit, VibeDB validates exact point reads, absent-key reads, `Put`/`Delete`
  existence assumptions (including ABA), coarse `Range`/`Run` phantom
  dependencies, and lazy-collection creation against every commit since begin.
- Per-transaction exact tracking covers up to 4,096 keys / 1 MiB before
  escalating to a coarse collection dependency; each collection keeps a 4,096-key
  recent-write ring. Conservative `ErrTxConflict` is a normal retry signal—retry
  the entire closure with backoff against a fresh transaction.

## Commit protocol and concurrency

- **Locking:** Commit locks all read/written collections in name order.
  Single-collection transactions commit in parallel across different collections;
  multi-collection transactions take a database-wide commit lock.
`Memory` publishes changes together in process. `Buffered` rejects writes
to multiple collections with `ErrTxUnsupportedLane`. `Durable` provides
logical failure-atomic publication. Preparing a collection can publish a
content-equivalent topology generation, so `Generation may advance` on
failure even though the documents did not change.

For a durable commit with K dirty collections, K ≥ 2, the decision record
links all the prepared writes.

```mermaid
sequenceDiagram
    participant Tx as Commit
    participant J as K participant journals
    participant D as txn.vtm decision log
    participant R as Readers
    Tx->>J: append conditional prepares & sync all K journals
    Tx->>D: append & sync commit decision (commit point)
    Tx->>R: publish all participants under snapshot gates
```

Uses `K+1` syncs. On reopen, a valid decision rolls all participants forward;
absence means presumed abort. An ambiguous decision sync returns
`ErrCommitOutcomeUnknown` and poisons writers—close and reopen the complete
database directory to resolve all-or-none before retrying.

## Default limits

| Scope | Resource | Default |
| --- | --- | ---: |
| Per dirty collection | Distinct keys / staged bytes | 64 / 16,793,600 B |
| Whole transaction | Dirty collections / keys / bytes | 16 / 256 / 67,174,400 B |
| Read tracking | Exact keys / bytes / collections | 4,096 / 1 MiB / 128 |

Exceeding a write limit returns `ErrTxTooLarge` and leaves the `Tx` usable.
Configure whole-transaction write limits via `AdvancedOptions.TxnLimits`.

## Limitations

- No savepoints, nested `Update`/`View` (`ErrTxNested`), or automatic retry in
  the native facade.
- Optimistic validation provides no opacity before commit; heavy churn or long
  transactions trigger conservative conflicts.
- Check [full-text index requirements](api/search.md) before using ranked search in a transaction.

## Source map

- Facade & clock: [vibedb_txn.go](../documents/vibedb_txn.go), [internal/txnclock/clock.go](../internal/txnclock/clock.go), [history.go](../internal/txnclock/history.go)
- Durable decision & recovery: [store/durable/store_database_txn.go](../store/durable/store_database_txn.go), [store_database_txn_recovery.go](../store/durable/store_database_txn_recovery.go)
- Tests: [vibedb_txn_serializable_test.go](../documents/vibedb_txn_serializable_test.go), [store/durable/store_database_txn_crash_test.go](../store/durable/store_database_txn_crash_test.go)
