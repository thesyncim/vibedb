# Transactions

[VibeDB](../README.md) / [Documentation](README.md) / Transactions

Transactions commit their writes atomically under multi-version
concurrency control (MVCC), which determines the row versions visible
to each statement. The isolation level governs which conflicts abort
a transaction, while durability depends on the
[storage mode](#storage-guarantees). An embedded or file session
enforces both inside the process; on a cluster, the gateway
coordinates the transaction and each Raft group validates and persists
its own share of the writes.

[Isolation](#isolation-and-conflicts) · [Row locks](#row-locks) · [Commit order](#commit-order) · [Commit and retry](#commit-and-retry) · [Savepoints](#savepoints) · [Graph visibility](#graph-visibility) · [Large file transactions](#large-transactions) · [Large RF3 transactions](#large-rf3-transactions)

## Transaction boundaries in Go

[`vibedb.WithTx`](../vibedb.go) begins a transaction, invokes the
supplied callback once, and calls `Commit` only if the callback
returns `nil`. On return, it attempts to roll back any transaction
still active or failed and joins any rollback error with the returned
error.

Run every statement on the callback's session, close each cursor
before executing the next statement, and let `WithTx` control commit
and rollback; a `nil` return from the callback alone does not confirm
that `Commit` succeeded.

Run `go run ./examples/transaction` from the repository root with Go
1.27 for an [in-memory example](../examples/transaction/main.go)
showing rollback on a failed precondition and atomic commit across
three rows.

### Atomic transfer

This Go fragment requires `context`, `errors`, and `vibedb`, operating
on `accounts(id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)` with
balances in whole cents. The debit checks available funds inside the
same `UPDATE` that modifies the balance, and both updates require
exactly one affected row:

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

With account 1 starting at 100 cents, account 2 at 20 cents, and
account 3 absent, sequential calls produce:

| Call | Return value | Balances after the call |
| --- | --- | --- |
| `transfer(ctx, db, 1, 2, 30)` | `nil` | 70 and 50 |
| `transfer(ctx, db, 1, 3, 30)` | `destination missing` | 70 and 50 after rollback of the debit |
| `transfer(ctx, db, 1, 2, 500)` | `source missing or insufficient balance` | 70 and 50 |

## Isolation and conflicts

The same SQL level names select different mechanisms in an embedded
session and on a cluster. No level permits dirty reads, and
[`READ UNCOMMITTED` over `pgwire`](api/pgwire.md#choose-a-transaction-mode)
runs as read committed.

### Embedded and file sessions

| Isolation level | Read view | Commit validation |
| --- | --- | --- |
| Read committed (default) | Fresh snapshot per statement | Conflicting writes |
| Repeatable read | Snapshot at `BEGIN` | Conflicting writes (write skew remains possible) |
| Serializable | Snapshot at `BEGIN` | Conflicting writes and read dependencies |

Writers do not block one another. When two file transactions modify
the same version of a row, the first to commit succeeds and the
conflicting commit returns `driver.ErrTransactionConflict` without
applying its writes. The diagnostic below comes from two
`database/sql` transactions against the same file catalog:

```text
vibedb: transaction conflict: table "accounts" key "00\x81\x01\v\x00" changed after BEGIN
```

Each table keeps a [conflict clock](../internal/txnclock/clock.go) that
records which keys changed since its oldest open transaction began. A
table whose revision has not moved since `BEGIN` passes without a
per-key check. The clock has fixed bounds, and reaching one makes
validation conservative: it can reject a transaction that had no real
conflict but never admits one that did.

| Condition | Effect on validation |
| --- | --- |
| More than 4,096 changed keys retained for one table | Transactions older than the retained history conflict; later transactions keep exact per-key checks. |
| More than 4,096 keys or 1 MiB of serializable read keys in one table | The read dependency widens from individual keys to the whole table. |
| Table dropped or replaced after `BEGIN` | The transaction conflicts. |

### Cluster sessions

The gateway maps each SQL level onto the
[interactive coordinator](design/distributed-transactions.md), which
gives the whole transaction one read cut on the hybrid logical clock:

| Isolation level | Read view | Commit validation |
| --- | --- | --- |
| Read committed (default) | One read cut chosen at `BEGIN`, advanced only by a [locking read](#re-evaluation-after-a-wait) that meets a newer row | Conflicting writes, read keys, and scanned spans |
| Repeatable read | One read cut chosen at `BEGIN` | Conflicting writes (write skew remains possible) |
| Serializable | One read cut chosen at `BEGIN` | Conflicting writes, read keys, and scanned spans |

A read-committed transaction on a cluster therefore does not take a
fresh snapshot per statement. A second `SELECT` in the same block does
not see rows that others committed after `BEGIN`, and `COMMIT` can
return `40001` because a row the transaction only read has changed.
Applications that depend on per-statement snapshots must run those
reads as separate autocommit statements. A gateway without an
interactive coordinator accepts only read committed and serves each
statement as an independent quorum read.

When a read meets a version inside the clock's uncertainty interval,
the coordinator advances the cut in place if the transaction has no
earlier reads or writes, and otherwise fails the statement with
`40001`.

### Retry a conflict

PostgreSQL clients receive SQLSTATE `40001` for serialization
conflicts. Retry the entire transaction from scratch with fresh reads
and a bounded attempt count (this fragment reuses `transfer` and
`err` above, importing `github.com/thesyncim/vibedb/sql/driver`):

```go
for attempt := 0; attempt < 3; attempt++ {
    err = transfer(ctx, db, from, to, amount)
    if !errors.Is(err, driver.ErrTransactionConflict) {
        break
    }
}
return err
```

## Row locks

`SELECT ... FOR UPDATE` and its weaker forms lock the selected rows
until the transaction ends, or until the statement ends in autocommit.
[`vibekit/rowlock`](https://github.com/thesyncim/vibekit/blob/v0.3.1/rowlock/rowlock.go) defines the
conflict matrix used by the coordinator and by shard leaders, and the
[embedded driver](../sql/driver/row_lock.go) applies the same matrix to
its in-process lock table:

| Requested lock | Held `KEY SHARE` | Held `SHARE` | Held `NO KEY UPDATE` | Held `UPDATE` |
| --- | --- | --- | --- | --- |
| `FOR KEY SHARE` | Granted | Granted | Granted | Waits |
| `FOR SHARE` | Granted | Granted | Waits | Waits |
| `FOR NO KEY UPDATE` | Granted | Waits | Waits | Waits |
| `FOR UPDATE` | Waits | Waits | Waits | Waits |

A transaction never conflicts with its own locks, and a stronger
request upgrades a lock it already holds. `NOWAIT` returns `55P03` at
the first conflicting row, and `SKIP LOCKED` omits that row. A
read-only transaction may take the two share strengths but not the two
update strengths. On a cluster, `lock_timeout` bounds each wait and
also returns `55P03`; an embedded wait ends only on release or context
cancellation.

Plain `UPDATE` and `DELETE` statements do not acquire row locks in
either mode, and the two modes treat a row locked by another
transaction differently:

- An embedded session ignores the lock. A plain write to a row that
  another transaction selected `FOR UPDATE` proceeds, and the two
  conflict at commit only if both write the row. Embedded row locks
  therefore coordinate locking readers with one another, not readers
  with writers.
- On a cluster, the [shard leader](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/row_lock_write.go)
  delays the write until every other owner has released the row. Any
  held strength blocks a write, including `KEY SHARE`, and a write that
  outlasts the request timeout returns `55P03`.

### Where locks live

| Property | Embedded and file sessions | Cluster |
| --- | --- | --- |
| Owner of the lock table | The open database in the process | The Raft leader of each data group |
| Persistence | None | None; a new leader term starts with an empty table |
| Lifetime | Until commit, rollback, or `ROLLBACK TO` an earlier savepoint | The same, limited by a renewable [lease](#row-lock-leases) |
| Capacity | Process memory | 65,536 locks per group and 262,144 per server |

A leader change discards locks, so commit does not rely on them for
correctness. The gateway records a digest of every locked row, and each
group checks those digests before the transaction commits.

### Deadlocks

An embedded session has no deadlock detector. Two transactions that
lock the same rows in opposite orders with blocking locks wait until a
caller's context is cancelled, so acquire locks in a fixed key order
and pass a context with a deadline.

On a cluster, the [lock wait path](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/row_lock_wait.go)
applies two checks before a request blocks, and either one ends the
requester with `40P01`:

1. **Local cycle check.** The leader searches its wait-for graph and
   refuses a request that would close a cycle inside the group.
2. **Wait-Die.** No single leader can see a cycle that spans groups, so
   a requester that already holds locks is refused when any conflicting
   holder is older, comparing transaction timestamps and then owner
   IDs. An older requester waits for a younger holder.

A transaction that holds no locks cannot be part of a cycle and never
dies under the second rule. The gateway also acquires each statement's
locks in ascending group and key order, except under `SKIP LOCKED`,
which never waits. Retry the whole transaction after `40P01`.

### Re-evaluation after a wait

A row can change between the statement's snapshot and the moment its
lock is granted. At read committed, a locking `SELECT` follows
PostgreSQL's EvalPlanQual rule: it reads the row again under the lock,
evaluates the predicate against the latest committed version, and
releases the lock on a row that no longer qualifies.

| Session | Read committed | Repeatable read and serializable |
| --- | --- | --- |
| [Embedded](../sql/driver/row_lock_query.go) | Refreshes the statement snapshot while holding the locks and evaluates again; the statement fails after 64 attempts | `40001` if a selected row changed |
| [Cluster](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/distributed_tx_row_lock.go) | Reads the latest version of each locked key, advances the transaction's read cut, and evaluates again | `40001` if a selected row changed |

With `LIMIT`, a cluster statement locks further candidates to replace
rejected rows for at most eight rounds, so it can return fewer rows
than the limit when many candidates change at once. Plain `UPDATE` and
`DELETE` statements do not re-evaluate; a concurrent change surfaces as
`40001` at commit.

[Matrix tests](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/row_lock_strength_test.go) · [Deadlock tests](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/row_lock_manager_test.go) · [Snapshot race tests](../sql/driver/row_lock_toctou_test.go) · [PostgreSQL comparison](../integration/pgcompat/isolation/locking_test.go)

## Commit order

Visibility and durability are separate events. With the default
durability settings, every commit path orders them so that no reader
observes a row that a crash could still discard.

| Path | Commit point | Rows become visible |
| --- | --- | --- |
| Memory session | Publication in the process | At the same instant; nothing is durable |
| One table in a file catalog | Sync of that table's journal record or checkpoint | After the sync |
| Several tables in a file catalog | Sync of one decision in `txn.vtm` | After the decision, in all tables together |
| One Raft group | Majority persistence of one command | When the group applies the command |
| Several Raft groups | Majority persistence of the committed decision record | As each group releases its intents |

A file catalog follows the
[conditional prepare protocol](durability.md#cross-table-commit). On a
cluster, [`InteractiveTxn.Commit`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/interactive_commit.go)
returns immediately for a transaction without writes and otherwise
takes a commit timestamp above both the read cut and every conflicting
timestamp it has observed. A transaction whose writes all belong to one
group commits in a single command, provided that it carries no scan
fences or deferred row checks, that its serializable reads belong to
the same group, and that the write set fits the group's one-phase
limit. Any other transaction uses two phases:

```mermaid
sequenceDiagram
    participant S as Gateway session
    participant D as Anchor group
    participant A as Group A
    participant B as Group B
    S->>D: Pending decision with participant list
    D-->>S: Persisted by a majority
    par Stage and validate A
        S->>A: Write intents, validate reads and spans
        A-->>S: Vote
    and Stage and validate B
        S->>B: Write intents, validate reads and spans
        B-->>S: Vote
    end
    S->>D: Committed decision
    D-->>S: Persisted by a majority (commit point)
    par Release A
        S->>A: Publish rows, clear intents
    and Release B
        S->>B: Publish rows, clear intents
    end
```

The anchor is the lowest-numbered group that the transaction wrote. If
a group refuses only because a later read already used the proposed
timestamp, the coordinator raises the timestamp and stages again, up to
four times. After the commit point, a reader that meets an intent
settles it from the decision record instead of returning the old row.
Release ignores the caller's cancellation, and the next request that
meets an intent finishes an interrupted release.

Intent conflicts during commit follow a separate Wait-Die order on the
transaction ID: an older transaction waits for a bounded time for the
younger one's commit to finish, while a younger transaction aborts with
`40001` at once.

## Commit and retry

Inspect the return value of `WithTx` to determine the outcome, and
keep irreversible external actions outside the callback.

| Result | Application action |
| --- | --- |
| `nil` | Report success. |
| `driver.ErrTransactionConflict` | Retry the entire transaction within the attempt limit. |
| Callback rejects a precondition | Return the error; correct the input or wait for the required state change. |
| Connection loss or uncertain outcome during commit | Reconcile the original operation before retrying, since the write may already be durable. |

Over `pgwire`, the SQLSTATE identifies the outcome:

| SQLSTATE | Condition | Retry |
| --- | --- | --- |
| `40001` | Write conflict, failed read validation, or changed locked row | The whole transaction, with fresh reads |
| `40P01` | Row-lock deadlock or Wait-Die refusal on a cluster | The whole transaction |
| `55P03` | `NOWAIT` conflict, `lock_timeout`, or a write held back by a row lock | The whole transaction, or from a savepoint taken before the lock |
| `40003` | `ErrCommitOutcomeUnknown`: neither commit nor abort was confirmed | Only after reconciliation |
| `25P02` | An earlier statement in the block failed | Send `ROLLBACK`, then retry the transaction |
| `25P03` | The idle timeout aborted the transaction | The whole transaction |
| `25006` | Write or update-strength lock in a read-only transaction | Not until the transaction is read-write |
| `54000` | The write set or savepoint count exceeds a limit | Not without a smaller transaction |
| `53100` | The scratch disk is full | After freeing space |

On a cluster, `40003` means that the coordinator could neither record an
outcome nor read one back. It leaves the intents in place, and the next
request that meets one settles the transaction through its decision
record.

To make a transfer retryable, insert a unique operation ID and
request payload in the same transaction as the balance updates. After
a lost reply, look up that ID and verify the recorded details; reuse
the same ID on retry so the unique constraint rejects duplicates. The
`transfer` fragment above omits this record and is therefore unsafe to
repeat after an uncertain commit.

### Gateway failure

For an interactive cross-group transaction, the lowest-numbered
participant group stores the replicated decision under a default
five-second lease. After
[gateway loss](design/distributed-transactions.md#a-lost-gateway),
requests encountering an unresolved intent can receive `40001` while
that lease remains active.

Once the lease expires, the next conflicting request completes the
recorded decision or aborts an undecided transaction, releasing the
participants' intents. For coordinated `exec_batch` retries, resend the
[original request identity and canonical bytes](design/exactly-once-writes.md)
unchanged.

### Reclaim floor

Each group maintains a
[reclaim floor](design/distributed-transactions.md#the-reclaim-floor)
to reject late commands for retired transactions, with retry behavior
depending on the operation:

| Operation | Internal retry |
| --- | --- |
| Interactive transaction | Advance the transaction record's begin time past the floor and reissue the refused step while keeping the read timestamp unchanged. |
| Single-group commit | Retry at a later commit timestamp. |
| PostgreSQL autocommit | Replan the statement under a new request identity after the confirmed abort. |

## Savepoints

Savepoints mark a rollback position inside an active transaction. In
this fragment (where `tx` is the transaction session), `RollbackTo`
undoes the update while keeping statements executed before the
savepoint:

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

`ReleaseSavepoint` drops the marker while keeping subsequent writes;
the outer transaction still controls commit. A transaction may hold up
to 64 savepoints.

## Graph visibility

| Graph source | Visible data |
| --- | --- |
| [Local tables](api/sql-graph.md#query-a-graph-over-tables) | The statement snapshot includes the transaction's pending edits, and rollback restores the previous edges. |
| [Replicated tables](api/sql-graph.md#read-live-replicated-edges) | Live traversals require strong autocommit reads of committed state; explicit transactions cannot run live traversals. |
| Exported shards or [sealed graphs](api/sql-graph.md#query-a-sealed-graph) | Readers retain the published generation until the application switches snapshots. |

Run `go run ./examples/tour` from the repository root to observe
[traversal results](../README.md#try-it-in-a-minute) before rollback,
after rollback, and after commit.

## Large transactions

File-backed SQL imposes no general row or table count limit per
transaction. Eligible autocommit `INSERT`, `UPDATE`, and `DELETE`
statements exceeding one batch (including those with `RETURNING`)
rerun as implicit transactions before publication, though the join in
`UPDATE ... FROM` or `DELETE ... USING` still uses the 64 MiB query
workspace.

Commits involving pending DDL, distributed targets, columnar tables,
or replicated tables keep their single-step limits; direct columnar
inserts with a journal cursor follow a
[separate path](#columnar-writes). See
[transaction size limits](reference/limits.md#transaction-size).

### Write-set spill

Pending rows begin on the Go heap. On Unix,
[eligible tables](../sql/driver/tx_statement.go) spill to disk once
the estimated write set exceeds 64 MiB or a single durable batch
limit; other platforms keep up to 1 GiB per eligible table in memory.

Every table in the transaction shares `app.vdb.txspill-<pid>-<n>`
alongside the catalog, with each
[spilled write set](../sql/driver/tx_spill.go) containing three
structures:

| Structure | Contents |
| --- | --- |
| Data log | Key and document bytes; a rewrite fitting its previous slot updates in place |
| Entry array | One fixed-width entry per distinct key in first-write order |
| Hash index | Open-addressed slots containing key hashes and entry positions |

Writes use `pwrite` while reads go through a read-only mapping that
trims resident pages as reads accumulate. Tables can reuse released
index regions, and recycled hash slots are cleared by discarding file
blocks where supported or zeroing 64 KiB at a time.

`ROLLBACK TO SAVEPOINT` drops keys first written after the savepoint
and restores overwritten rows, while DDL inside a savepoint after
spill fails with `ErrTransactionTooLarge`. Any spill I/O error
invalidates the transaction: the failing statement and subsequent
statements return that error, `COMMIT` rolls back, and cleanup removes
scratch files (the next open removes stale spill files left by a
crash).

### Memory measurements

These historical measurements cover inserts of 200-byte rows into a
single table with only a primary key (the original record omits the
build revision and host configuration):

| Write set | Rows | Spill file | Go heap | Peak RSS before / after commit |
| --- | ---: | --- | --- | --- |
| Heap | 1 million | None | 354 MiB | 481 / 554 MiB |
| Spilled | 1 million | 381 MiB | 0.8 MiB | 66 / 105 MiB |
| Spilled | 4 million | 1533 MiB | 0.8 MiB | 78 / 109 MiB |

During writes, sampled RSS remained between 35 and 40 MiB from 50,000
to 4 million rows. Constraint checks can add memory overhead: unique,
exclusion, and foreign-key checks may scan pending rows on each
statement, and uniqueness checks can construct an in-memory image of
those rows.

### Staged commit and recovery

Write sets fitting within batch limits normally publish in a single
step per table, whereas larger eligible commits use `app.vdb.txstage`
as redo. `COMMIT` holds the catalog lock throughout application, so
new statements wait while open cursors keep reading their original
snapshots.

| Format | Commit sequence |
| --- | --- |
| [0 · Record stream](../sql/driver/staged_commit.go) | Write final row images and a trailing commit record, syncing them together before modifying any table. |
| [1 · Spill file](../sql/driver/tx_stage.go) | Append remaining in-memory rows and a footer, sync the file, write the commit record in the reserved first page, sync again, rename to `app.vdb.txstage`, and sync the directory. |

Before sealing a spill file, the driver estimates the disk space needed
for row and index growth, temporary sort runs, and application order:
inline rows budget twice their key and document bytes plus a slot,
overflow values consume whole pages, and reclaimable regions are
credited where the filesystem supports deallocation. Insufficient
measured space fails with an error wrapping `ENOSPC` before any table
is modified.

Format 1 validates each row with CRC-32C, halting recovery on any
corrupted entry. Progress is recorded in alternating fence slots
roughly every 1 GiB and at table boundaries; each fence covers only
durable changes, after which regions no longer needed can be released.

| Crash point | Result on reopen |
| --- | --- |
| Before a valid format 0 commit record | Discard the incomplete stage; no table changes. |
| Before a format 1 spill file is renamed | Remove the stale spill file; no table changes. |
| During application of a committed stage | Finish applying the stage before serving requests; format 1 resumes at the newest valid fence. |
| After application, before removal | Replay any remaining final row images (idempotent). |

If applying a committed stage fails, `COMMIT` returns
`ErrCommitOutcomeUnknown` and subsequent statements fail until the
catalog reopens. Preserve the
[complete recovery unit](format.md#recovery-unit), reopen the catalog
to finish applying the transaction, and reconcile the operation ID
before retrying.

[Record stream crash tests](../sql/driver/staged_commit_test.go) · [Spill stage crash tests](../sql/driver/tx_stage_test.go)

### Applying a staged write set

The driver chooses between two per-table application methods operating
on validated final row images:

- **Bounded batches.** The driver honors the table's row and byte
  limits (64 rows by default), splitting any batch that exceeds the
  available reservation. On unique indexes, a first pass removes
  existing rows touched by the transaction and a second pass inserts
  final rows, allowing unique-value exchanges.
- **Sorted ingest.** Format 1 can invoke
  [`Table.IngestSorted`](../store/durable/store_file_primary_ingest.go)
  on eligible tables with more than 256 entries, including exact
  secondary and unique indexes (columnar tables, checkpoint group
  members, and tables with `TIN` indexes are ineligible).

Large format 1 writes use the stage as redo, with table checkpoints
persisting applied changes before each fence to avoid per-chunk
journal syncs; small non-unique row batches can still go through the
table journal. [`BenchmarkTxStageApply`](../sql/driver/tx_stage_test.go)
measures sealing and application.

Ascending keys are already ordered; unordered input goes through an
[external sort](../sql/driver/tx_stage_order.go) in runs of up to
1,048,576 records of 32 bytes each, followed by a single merge that
emits an 8-byte-per-row order array synced alongside the stage so
recovery resumes at the same sorted position.

Sorted ingest keeps untouched leaves by reference, creates new leaves
for appends past a full leaf, and merges affected leaves while
encoding each output leaf once. If a tablet exhausts its leaf
identities, trailing leaves migrate to sibling tablets without
re-encoding rows. Exact indexes update in the same generation, and
retired pages become reusable only after a durable checkpoint releases
them. Because unordered input can retain data regions until the final
fence for that table, provision space for the stage, order array, and
table growth. [Indexed ingest tests](../sql/driver/tx_stage_order_test.go)
cover unique-value exchanges and recovery at segment boundaries.

### Columnar writes

Any durable transaction updating a columnar table alongside another
table uses a shared commit decision—including autocommit foreign-key
cascades—with only modified tables preparing batches and distributed
participants also writing a transaction record. Deletes and puts on
the same columnar table share one batch.

For a parent delete or key update, `RESTRICT` and `NO ACTION` stop at
the first visible child (ignoring children already deleted in the
transaction), whereas a cascade collects all matching children. The
planner may scan the entire columnar child table: for an integer
foreign-key component and an exact integer literal, the scan skips
null and unequal values before constructing documents and then checks
the complete key on each candidate, so memory grows with retained
matches.

A failure before the decision leaves all tables unchanged; a decision
sync error halts writes across the catalog until reopen resolves the
decision.

With an open local journal cursor, a direct autocommit columnar
`INSERT ... VALUES` exceeding one journal batch uses a format 0 stage
passing each chunk through the table journal, becoming visible to
readers only after the final chunk. After interrupted application,
reopen the catalog before resuming
[promotion](design/online-promotion.md). This path requires explicit
columns, a single primary key, and directly encodable scalar values,
and excludes `RETURNING`, conflict actions, secondary indexes,
checks, triggers, and foreign keys.

### Large RF3 transactions

RF3 imposes no default per-shard transaction row limit, and an
interactive transaction can span more than 256 groups (the gateway
indexes group IDs past the first 16 and retains per-group metadata).
Operators can
[set admission limits](reference/limits.md#limits-you-can-set). The
decision record lists every participant group and must fit in one
control command; its [codec](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/interactive_mvcc.go)
accepts at most 4,096 participants.

Groups stage large write sets as
[paged transaction targets](design/paged-transaction-targets.md),
each page carrying up to 256 distinct mutations per table and
requiring one consensus round; the last page records the vote, and
commit or abort frees pages incrementally. After a crash, recovery
resumes from durable page counters.

An autocommit statement or default `COPY` exceeding the single-request
limit reruns inside an interactive transaction, whereas explicit
[`COPY` chunking](api/pgwire.md#writes-on-the-cluster-endpoint)
commits each chunk independently.

#### Workspace and spill limits

| Resource | Behavior |
| --- | --- |
| [Gateway workspace](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/workspace_spill.go) | Keeps up to 32,768 entries per structure and 16 MiB of keys and values on the heap; each structure spills independently to a shared scratch file. |
| Savepoints | Retains undo records for staged reads and writes only while a savepoint exists. |
| [Participant](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_participant_stream.go) | Streams large groups from a separate file; each group caches up to 65,536 written or locked key states and evicts older entries. Reads and scans add no cached key state. |
| [Idle buffers](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/workspace_reuse.go) | On 64-bit systems, one idle set of large write buffers can retain up to 4.25 MiB per process, and one shared directory can retain up to 1,536 group slots with at most one write buffer per slot. |

Each concurrent writer can use its own workspace; completion closes
the scratch file and releases its disk space, while a full scratch
disk returns `53100`. Some
[statement scans](design/distributed-transactions.md#statement-scans-and-the-write-fence)
still materialize inputs in memory, and snapshots needing unavailable
history from before a streamed commit must restart.

#### Idle timeout

The gateway's
[default idle timeout](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/runtime_lifecycle.go)
is five minutes, with no total lifetime cap. Only time without an
in-flight operation counts toward expiry: statements, reads, scans,
lock calls, and commits reset the idle interval on completion, and
queries stay active until the caller releases the cursor (row-lock
renewal alone does not reset the interval).

The coordinator
[enforces expiry inline](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/interactive_active.go),
aborting an expired transaction and releasing its locks and staged
intents on the first operation that detects it:

- The expired transaction's next statement fails with SQLSTATE `25P03`.
- A later `BEGIN` on the same gateway inspects the slot assigned to
  the new transaction, so successive transaction IDs visit every slot.
- A conflicting transaction on the same gateway can detect expiry
  through a staged intent or row lock.

Other gateways resolve abandoned work via the
[replicated transaction record](#gateway-failure).

#### Row-lock leases

A [row lock](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/row_lock.go) acquired by
`SELECT ... FOR UPDATE` or `FOR SHARE` carries a lease equal to 1.25
times the idle timeout (or a 30-second base interval, still with the
extra quarter, when idle expiry is disabled). Renewal is checked on
statement completion and at the start of reads, scans, and lock calls,
renewing whenever the remaining lease cannot cover a full base
interval; no background timer renews locks.

| Lock holder | Waiter behavior |
| --- | --- |
| Same gateway | Abort an idle-expired holder; for an active holder, wait for release or its idle deadline and recheck. |
| Other gateway with a transaction record | Wait for the record lease to expire, resolve the decision, and release the locks. |
| Lost gateway with locks but no writes | Acquire the lock after its lease expires (no transaction record exists). |

Waiters holding locks wake in time to renew their own leases, and
waits terminate on release or a known deadline; however, a lease lapse
or leader change can invalidate a lock without immediate notification.
Commit verifies each locked row's preimage digest at every isolation
level, failing with `40001` if a row changed. When idle expiry is disabled, an idle
transaction can outlive its locks.

#### MVCC history

The gateway's [participant store](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_participant_store.go)
caches recent versions of the keys it has read or written in each
group. A commit prunes cached history for the keys it wrote. Every 1,024th
operation on a group refreshes the cutoff from the oldest active read
timestamp, and groups tracking more than 4,096 keys sweep all keys on
that operation; expired transactions do not retain history.

## Storage guarantees

| Storage | Publication and recovery |
| --- | --- |
| Memory | Closing the database discards all writes. |
| File catalog | [Redo journals and a decision log](durability.md) protect local commits; staged commits use the recovery file described above. |
| RF3 | [Raft majorities](design/replication.md) persist commands; a durable decision controls release of coordinated changes. |

Isolation governs visibility and holds in every storage mode, including
memory. Durability depends on the storage mode alone: raising the
isolation level does not protect a commit from power loss, and a
[relaxed storage mode](durability.md#low-level-storedurable-modes) can
show readers a consistent state before that state would survive a
crash.

The storage layer exposes batch publication through `store.UpdateTables`
and `durable.Database.Update`, and the
[capability matrix](capabilities.md) lists supported index and
durability combinations.

`Table.Update` provides logical failure-atomic publication for rows and
exact indexes, though a preparatory split can publish a
content-equivalent topology generation without altering row contents—so
`Generation` may advance even when a batch fails.

[SQL isolation tests](../sql/driver/isolation_test.go) · [Storage crash tests](../store/durable/store_database_txn_crash_test.go) · [Gateway sessions](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/sql_session.go)
