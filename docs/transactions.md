# Transactions

[VibeDB](../README.md) / [Documentation](README.md) / Transactions

A transaction commits its writes atomically. Multi-version concurrency
control (MVCC) selects the row versions visible to each statement.
The isolation level determines which conflicts abort the transaction.
Durability depends on the [storage mode](#storage-guarantees).

[Commit and retry](#commit-and-retry) · [Savepoints](#savepoints) · [Graph visibility](#graph-visibility) · [Large file transactions](#large-transactions) · [Large RF3 transactions](#large-rf3-transactions)

## Transaction boundaries in Go

[`vibedb.WithTx`](../vibedb.go) calls `Begin` and invokes the callback
once. It calls `Commit` only if the callback returns `nil`. On exit it
attempts rollback if the session still has an active or failed
transaction. It joins any rollback error with the returned error.

Execute every statement on the callback's session. Close each cursor
before the next statement. Let `WithTx` manage the transaction boundary.
A successful callback alone does not establish that the transaction
committed.

Run `go run ./examples/transaction` from the repository root with Go 1.27.
The [in-memory example](../examples/transaction/main.go) covers rollback
on a failed precondition and commit across three rows.

### Atomic transfer

This Go fragment requires the `context`, `errors` and `vibedb` packages.
It uses `accounts(id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)`
with balances in whole cents. The debit checks the available balance in
the same statement that updates it. Each update must affect one row.

```go
func transfer(ctx context.Context, db vibedb.DB, from, to, amount int64) error {
    if amount <= 0 || from == to {
        return errors.New("invalid transfer")
    }
    opts := vibedb.TxOptions{Isolation: vibedb.IsolationSerializable}
    return vibedb.WithTx(ctx, db, opts, func(tx vibedb.DB) error {
        debit, err := tx.Exec(ctx,
            "UPDATE accounts SET balance = balance - ? WHERE id = ? AND balance >= ?",
            amount, from, amount)
        if err != nil {
            return err
        }
        if debit.RowsAffected != 1 {
            return errors.New("source missing or insufficient balance")
        }
        credit, err := tx.Exec(ctx,
            "UPDATE accounts SET balance = balance + ? WHERE id = ?", amount, to)
        if err != nil {
            return err
        }
        if credit.RowsAffected != 1 {
            return errors.New("destination missing")
        }
        return nil
    })
}
```

The following calls run in sequence. Account 1 starts with 100 cents.
Account 2 starts with 20 cents. Account 3 is absent.

| Call | Return value | Balances after the call |
| --- | --- | --- |
| `transfer(ctx, db, 1, 2, 30)` | `nil` | 70 and 50 |
| `transfer(ctx, db, 1, 3, 30)` | `destination missing` | 70 and 50 after rollback of the debit |
| `transfer(ctx, db, 1, 2, 500)` | `source missing or insufficient balance` | 70 and 50 |

## Isolation and conflicts

| Isolation level | Read view | Commit validation |
| --- | --- | --- |
| Read committed | Fresh snapshot per statement | Conflicting writes |
| Repeatable read | Snapshot at `BEGIN` | Conflicting writes. Write skew remains possible. |
| Serializable | Snapshot at `BEGIN` | Conflicting writes and read dependencies |

Check the [session's isolation support](api/sql.md#transactions-and-savepoints)
before selecting a level. The gateway uses a
[distributed coordinator](design/distributed-transactions.md) for
cross-shard transactions.

When two file transactions update the same version of a row, the first
commit succeeds. The conflicting commit returns
`driver.ErrTransactionConflict` without applying its writes. This
diagnostic comes from two `database/sql` transactions on one file.

```text
vibedb: transaction conflict: table "accounts" key "00\x81\x01\v\x00" changed after BEGIN
```

PostgreSQL clients receive SQLSTATE `40001` for a serialization conflict.
Retry the entire transaction with fresh reads and a bounded attempt count.
This fragment uses the arguments to `transfer` above and an `err` variable
of type `error`. Import `github.com/thesyncim/vibedb/sql/driver` for the
error value.

```go
for attempt := 0; attempt < 3; attempt++ {
    err = transfer(ctx, db, from, to, amount)
    if !errors.Is(err, driver.ErrTransactionConflict) {
        break
    }
}
return err
```

## Commit and retry

Use the return value of `WithTx` to determine the outcome. Keep
irreversible external actions outside the callback.

| Result | Application action |
| --- | --- |
| `nil` | Report success. |
| `driver.ErrTransactionConflict` | Retry the entire transaction within the attempt limit. |
| Callback rejects a precondition | Return the error. Correct the input or wait for the required state change. |
| Connection loss or uncertain outcome during commit | Reconcile the original operation before retrying. The write may already be durable. |

For a retryable transfer, insert a unique operation ID and the request
details in the same transaction as the balance changes. After a lost
reply, look up the ID and check the recorded details. Reuse the same ID
on retry so the unique key rejects a duplicate. The transfer fragment
omits this record. It is unsafe to repeat after an uncertain commit.

### Gateway failure

The lowest-numbered participant group stores the replicated decision
for an interactive cross-group transaction. The record has a five-second
lease by default. After [gateway loss](design/distributed-transactions.md#a-lost-gateway),
a request that encounters an unresolved intent can return `40001` while
the lease is valid.

After expiry, the next conflicting request completes the recorded
decision or aborts an undecided transaction. Recovery releases the
participants' intents. For coordinated `exec_batch` retries, preserve
the [request identity and canonical bytes](design/exactly-once-writes.md).

### Reclaim floor

Each group maintains a [reclaim floor](design/distributed-transactions.md#the-reclaim-floor)
to reject late commands for retired transactions. The retry procedure
depends on the operation.

| Operation | Internal retry |
| --- | --- |
| Interactive transaction | Advance the transaction record's begin time past the floor and reissue the refused step. The read timestamp is unchanged. |
| Single-group commit | Retry at a later commit timestamp. |
| PostgreSQL autocommit | Replan the statement under a new request identity after the confirmed abort. |

## Savepoints

A savepoint identifies a rollback position within an active transaction.
In this callback fragment, `tx` is the transaction session. `RollbackTo`
undoes the update and retains statements executed before the savepoint.

```go
if err := tx.Savepoint(ctx, "gift"); err != nil {
    return err
}
if _, err := tx.Exec(ctx, "UPDATE accounts SET balance = balance + 999 WHERE id = 2"); err != nil {
    return err
}
// Undo the update after the savepoint.
if err := tx.RollbackTo(ctx, "gift"); err != nil {
    return err
}
```

`ReleaseSavepoint` removes the marker and retains subsequent writes.
The outer transaction still controls commit. A transaction supports up
to 64 savepoints.

<a id="which-graph-does-a-transaction-see"></a>

## Graph visibility

| Graph source | Visible data |
| --- | --- |
| [Local tables](api/sql-graph.md#query-a-graph-over-tables) | The statement snapshot includes the transaction's pending edits. Rollback restores the previous edges. |
| [Replicated tables](api/sql-graph.md#read-live-replicated-edges) | Live traversals require strong autocommit reads of committed state. Explicit transactions cannot run a live traversal. |
| Exported shards or [sealed graphs](api/sql-graph.md#query-a-sealed-graph) | Readers retain the published generation until the application switches snapshots. |

Run `go run ./examples/tour` from the repository root to compare
[traversal results](../README.md#try-it-in-a-minute) before rollback,
after rollback and after commit.

## Large transactions

File-backed SQL has no general row or table count limit per transaction.
Eligible autocommit `INSERT`, `UPDATE` and `DELETE` statements that exceed
one batch rerun as implicit transactions before publication. This also
applies to `RETURNING`. The join in `UPDATE ... FROM` or `DELETE ... USING`
still uses the 64 MiB query workspace.

Commits with pending DDL, distributed targets, columnar tables or
replicated tables retain their single-step limits. Direct columnar
inserts with a journal cursor have a [separate path](#columnar-writes).
See [transaction size limits](reference/limits.md#transaction-size).

### Write-set spill

Pending rows start on the Go heap. On Unix, [eligible tables](../sql/driver/tx_statement.go)
spill when the estimated write set exceeds 64 MiB or a single durable
batch limit. Other platforms keep up to 1 GiB per eligible table in
memory.

All tables in the transaction share `app.vdb.txspill-<pid>-<n>` beside
the catalog. Each [spilled write set](../sql/driver/tx_spill.go) has
three structures.

| Structure | Contents |
| --- | --- |
| Data log | Key and document bytes. A rewrite that fits its previous slot updates it in place. |
| Entry array | One fixed-width entry per distinct key in first-write order |
| Hash index | Open-addressed slots containing key hashes and entry positions |

The writer uses `pwrite` and reads through a read-only mapping. It trims
resident pages as reads accumulate. Tables can reuse released index
regions. The driver clears recycled hash slots by discarding file blocks
where supported or by zeroing 64 KiB at a time.

`ROLLBACK TO SAVEPOINT` removes keys first written after the savepoint
and restores overwritten rows. DDL inside a savepoint after spill fails
with `ErrTransactionTooLarge`.

A spill I/O error invalidates the transaction. The failing statement
and subsequent statements return the error. `COMMIT` rolls back.
Transaction cleanup removes scratch files. The next open removes stale
spill files after a crash.

### Memory measurements

These historical measurements cover inserts of 200-byte rows into a
single table with only a primary key. The original measurements omit
the build revision and host configuration.

| Write set | Rows | Spill file | Go heap | Peak RSS before / after commit |
| --- | ---: | --- | --- | --- |
| Heap | 1 million | None | 354 MiB | 481 / 554 MiB |
| Spilled | 1 million | 381 MiB | 0.8 MiB | 66 / 105 MiB |
| Spilled | 4 million | 1533 MiB | 0.8 MiB | 78 / 109 MiB |

Sampled RSS during writes ranged from 35 to 40 MiB between 50,000 and
4 million rows. Constraint checks can consume additional memory.
Unique, exclusion and foreign-key checks can scan pending rows on each
statement. Uniqueness checks can build an in-memory image of those rows.

### Staged commit and recovery

A write set that fits the batch limits normally publishes in one step
per table. Larger eligible commits use `app.vdb.txstage` as redo.
`COMMIT` holds the catalog lock throughout application. New statements
wait. Open cursors retain their original snapshots.

| Format | Commit sequence |
| --- | --- |
| [0 · Record stream](../sql/driver/staged_commit.go) | Write final row images and a trailing commit record. Sync them together before modifying the tables. |
| [1 · Spill file](../sql/driver/tx_stage.go) | Append remaining in-memory rows and a footer. Sync the file. Write the commit record in the reserved first page. Sync again. Rename the file to `app.vdb.txstage`. Sync the directory. |

Before sealing a spill file, the driver estimates the disk space needed
for row and index growth, temporary sort runs and application order.
For an inline row it budgets twice the key and document bytes plus a
slot. Overflow values consume whole pages. The estimate accounts for
reclaimable regions where the filesystem supports deallocation.
Insufficient measured space returns an error wrapping `ENOSPC` before
any table changes.

Format 1 verifies each row with CRC-32C. A damaged entry stops recovery.
The driver records progress in alternating fence slots at approximately
1 GiB intervals and at table boundaries. A fence covers only durable
changes. After a fence becomes durable, the driver can release regions
that later operations no longer need.

| Crash point | Result on reopen |
| --- | --- |
| Before a valid format 0 commit record | Discard the incomplete stage. No table changes. |
| Before a format 1 spill file is renamed | Remove the stale spill file. No table changes. |
| During application of a committed stage | Finish applying the stage before serving requests. Format 1 resumes at the newest valid fence. |
| After application, before removal | Replay any remaining final row images. Reapplying them is idempotent. |

If applying a committed stage fails, `COMMIT` returns
`ErrCommitOutcomeUnknown`. Subsequent statements fail until the catalog
reopens. Preserve the [complete recovery unit](format.md#recovery-unit).
Reopen the catalog to finish the transaction. Reconcile the operation ID
before retrying.

[Record stream crash tests](../sql/driver/staged_commit_test.go) · [Spill stage crash tests](../sql/driver/tx_stage_test.go)

### Applying a staged write set

The driver selects a per-table application method. Both methods operate
on validated final row images.

- **Bounded batches.** The driver respects the table's row and byte
  limits. The default row limit is 64. If a batch exceeds the available
  reservation, the driver splits it. For a unique index, the first pass
  removes existing rows affected by the transaction. The second pass
  writes final rows. This permits exchanges of unique values.
- **Sorted ingest.** Format 1 can use [`Table.IngestSorted`](../store/durable/store_file_primary_ingest.go)
  for eligible tables with more than 256 entries. This path supports
  exact secondary and unique indexes. Columnar tables, checkpoint group
  members and tables with `TIN` indexes are ineligible.

Large format 1 writes use the stage as redo. Table checkpoints make
applied changes durable before the corresponding fence. This avoids
per-chunk journal syncs. Small, non-unique row batches can still use the
table journal. [`BenchmarkTxStageApply`](../sql/driver/tx_stage_test.go)
measures sealing and application.

Ascending keys already have the required order. For unordered input, the
[external sort](../sql/driver/tx_stage_order.go) processes runs of up to
1,048,576 records of 32 bytes each. A single merge produces an order
array of 8 bytes per row. The driver syncs that array with the stage.
Recovery resumes at the same sorted position.

Sorted ingest retains untouched leaves by reference. Appends beyond a
full leaf create new leaves. The writer merges affected leaves and
encodes each output leaf once. If a tablet exhausts its leaf identities,
trailing leaves move to sibling tablets without row re-encoding.
Exact indexes change in the same generation. Retired pages become
reusable only after a durable checkpoint releases them.

Unordered input can retain data regions until the last fence for that
table. Allow space for the stage, order array and table growth.
[Indexed ingest tests](../sql/driver/tx_stage_order_test.go) cover
unique-value exchanges and recovery at segment boundaries.

### Columnar writes

A durable transaction that changes a columnar table and another table
uses a shared commit decision. This includes autocommit foreign-key
cascades. Only tables receiving writes prepare batches. A distributed
participant also writes a transaction record. Deletes and puts in the
same columnar table share a batch.

For a parent delete or key update, `RESTRICT` and `NO ACTION` stop at
the first visible child. A child already deleted in the transaction
does not count. A cascade requires all matching children.

The planner may scan the entire columnar child table. For an integer
foreign-key component and an exact integer literal, the scan skips
null and unequal values before constructing documents. It checks the
complete key on each candidate. Memory grows with the retained matches.

A failure before the decision leaves all tables unchanged. A decision
sync error stops writes across the catalog. Reopen the catalog to
resolve the decision.

With an open local journal cursor, a direct autocommit columnar
`INSERT ... VALUES` larger than one journal batch uses a format 0 stage.
Each chunk passes through the table journal. Readers see the statement
only after the final chunk. After interrupted application, reopen the
catalog before resuming [promotion](design/online-promotion.md).

This path requires explicit columns, a single primary key and directly
encodable scalar values. It excludes `RETURNING`, conflict actions,
secondary indexes, checks, triggers and foreign keys.

### Large RF3 transactions

RF3 has no default per-shard transaction row limit. An interactive
transaction can involve more than 256 groups. The gateway indexes group
IDs after the first 16 and retains metadata per group. Operators can
[set admission limits](reference/limits.md#limits-you-can-set).
The replicated decision must fit one control command. The local
coordinator journal encodes up to 4,096 participants.

A group stages a large write set as [paged transaction targets](design/paged-transaction-targets.md).
Each page carries at most 256 distinct mutations per table and requires
one consensus round. The last page records the vote. Commit or abort
releases pages incrementally. After a crash, recovery resumes from
durable page counters.

An autocommit statement or default `COPY` that exceeds the single-request
limit reruns in an interactive transaction. Explicit [`COPY` chunking](api/pgwire.md#writes-on-the-cluster-endpoint)
commits chunks independently.

#### Workspace and spill limits

| Resource | Behavior |
| --- | --- |
| [Gateway workspace](../internal/distributedtxn/workspace_spill.go) | The gateway keeps up to 32,768 entries per structure and 16 MiB of keys and values on the heap. Each structure spills independently to a shared scratch file. |
| Savepoints | The gateway retains undo records for staged reads and writes only while a savepoint exists. |
| [Participant](../gateway/replicated_participant_stream.go) | Large groups stream pages from a separate file. Each group caches up to 65,536 written or locked key states. Older entries are evicted. Reads and scans add no cached key state. |
| [Idle buffers](../internal/distributedtxn/workspace_reuse.go) | On 64-bit systems, one idle set of large write buffers can retain up to 4.25 MiB per process. One shared directory can retain up to 1,536 group slots with at most one write buffer per slot. |

Concurrent writers can each use a workspace. Transaction completion
closes the scratch file and releases its disk space. A full scratch disk
returns `53100`. Some [statement scans](design/distributed-transactions.md#statement-scans-and-the-write-fence)
still materialize inputs in memory. A snapshot that requires unavailable
history from before a streamed commit must restart.

#### Idle timeout

The gateway's [default idle timeout](../internal/gatewayruntime/runtime_lifecycle.go)
is five minutes. There is no total lifetime limit. Only time without
an in-flight operation counts toward expiry. Statements, reads, scans,
lock calls and commits restart the idle interval on completion. A query
remains active until the caller releases its cursor. Row-lock renewal
alone does not reset the interval.

The coordinator [enforces expiry inline](../internal/distributedtxn/interactive_active.go).
The first operation that detects expiry aborts the transaction and
releases its locks and staged intents.

- The expired transaction's next statement fails with SQLSTATE `25P03`.
- A later `BEGIN` on the same gateway checks the slot assigned to the
  new transaction. Successive transaction IDs visit every slot.
- A conflicting transaction on the same gateway can detect expiry
  through a staged intent or a row lock.

Another gateway resolves abandoned work through the
[replicated transaction record](#gateway-failure).

#### Row-lock leases

A [row lock](../internal/distributedtxn/row_lock.go) acquired by
`SELECT ... FOR UPDATE` or `FOR SHARE` has a lease of 1.25 times the
idle timeout. With idle expiry disabled, the base interval is 30 seconds.
The lease still includes the additional quarter interval.

The transaction checks for renewal at statement completion and at the
start of reads, scans and lock calls. It renews when the remaining lease
can no longer cover a full base interval. No background timer renews
locks.

| Lock holder | Waiter behavior |
| --- | --- |
| Same gateway | Abort an idle-expired holder. For an active holder, wait for release or its idle deadline and recheck. |
| Other gateway with a transaction record | Wait for the record lease to expire. Resolve the decision and release the locks. |
| Lost gateway with locks but no writes | Acquire the lock after its lease expires. No transaction record exists. |

A waiter holding locks wakes in time to renew its own leases. Waits end
on release or a known deadline. A lease lapse or leader change can
invalidate a lock without immediate notification. Commit validates each
locked row's preimage by digest. A changed row causes `40001`. With idle
expiry disabled, an idle transaction can outlive its locks.

#### MVCC history

Each commit prunes cached history for the keys it wrote. Every 1,024th
operation on a group refreshes the cutoff from the oldest active read
timestamp. Groups tracking more than 4,096 keys also sweep all keys on
that operation. Expired transactions do not retain history.

## Storage guarantees

| Storage | Publication and recovery |
| --- | --- |
| Memory | Closing the database discards all writes. |
| File catalog | [Redo journals and a decision log](durability.md) protect local commits. Staged commits use the recovery file described above. |
| RF3 | [Raft majorities](design/replication.md) persist commands. A durable decision controls release of coordinated changes. |

The storage layer exposes batch publication through `store.UpdateTables`
and `durable.Database.Update`. The [capability matrix](capabilities.md)
lists supported index and durability combinations.

`Table.Update` publishes rows and exact indexes atomically. A preparatory
split can publish a different page layout without changing row contents.
`Generation` can therefore advance even when a batch fails.

[SQL isolation tests](../sql/driver/isolation_test.go) · [Storage crash tests](../store/durable/store_database_txn_crash_test.go) · [Gateway sessions](../gateway/sql_session.go)
