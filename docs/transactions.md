# Transactions

[Documentation](README.md) / [Design](design/README.md) · [Stability](status.md)

A transfer should either debit one account and credit the other, or leave
both balances alone. A transaction gives the two statements one commit
point. This page shows the helper that manages it, what happens when two
transactions collide and what to do when a reply goes missing.

For a program you can run right now, try `go run ./examples/transaction`
from the repository root. [It](../examples/transaction/main.go) rebooks a
passenger across three rows, rolls back when the train is full and
commits when a seat opens.

## Transfer a balance

Assume a table `accounts(id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)`
and amounts in whole cents. `vibedb.WithTx` begins the transaction and
passes a session to your callback. Run every statement on that session.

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

Start with 100 cents in account 1 and 20 in account 2.

| Call | Returns | Balances afterwards |
| --- | --- | --- |
| `transfer(ctx, db, 1, 2, 30)` | `nil` | 70 and 50 |
| `transfer(ctx, db, 1, 3, 30)` | `destination missing` | 70 and 50. The debit ran, then rolled back. |
| `transfer(ctx, db, 1, 2, 500)` | `source missing or insufficient balance` | 70 and 50 |

Two details carry the safety. The debit checks the balance in the same
statement that changes it, so no other writer can slip in between. And
the callback checks both row counts, so a missing account becomes an
error instead of money that vanishes.

[WithTx](../vibedb.go) calls `Begin`, invokes the callback once and calls
`Commit` only if it returns nil. On the way out it rolls back if the
session is still in a transaction or a failed transaction, and joins any
rollback error to the one it returns. Let the helper own these
boundaries. Close each cursor before the next statement on the session.

## When two transactions collide

The first transaction to commit wins. The other one fails at `COMMIT`
with `driver.ErrTransactionConflict`, and none of its changes apply.
With two `database/sql` transactions on one file updating the same
account, the second commit returned this error.

```text
vibedb: transaction conflict: table "accounts" key "00\x81\x01\v\x00" changed after BEGIN
```

A conflict is safe to retry because nothing was written. Rerun the whole
operation so it reads fresh values, and bound the number of attempts.

```go
for attempt := 0; attempt < 3; attempt++ {
    err = transfer(ctx, db, from, to, amount)
    if !errors.Is(err, driver.ErrTransactionConflict) {
        break
    }
}
return err
```

Import `github.com/thesyncim/vibedb/sql/driver` for the error value.
PostgreSQL clients see the same condition as SQLSTATE `40001`.

The isolation level decides what each statement reads and what commit
checks. Read committed takes a fresh snapshot per statement. Repeatable
read and serializable read the snapshot taken at `BEGIN`, and
serializable also checks what the transaction read. See the
[isolation table](api/sql.md#transactions-and-savepoints) and choose a
level your deployment supports. A transfer across shards goes through the
gateway's [distributed coordinator](design/distributed-transactions.md).

## Commit and retry

Treat the return from `WithTx` as the result of the operation. Every
statement in the callback can succeed and the commit can still fail.

| Result | Next step |
| --- | --- |
| Success | Send confirmations. Keep irreversible external actions outside the callback. |
| `driver.ErrTransactionConflict` | Nothing applied. Rerun the whole operation with fresh reads and a bounded retry count. |
| An error from your callback | Nothing applied. Return it. Repeating the same inputs cannot create the missing account. |
| Connection lost or unknown outcome during commit | The commit may have applied. Reconcile before retrying, or a second debit could succeed too. |

If the gateway running a cross-shard transaction is lost before its
commit finishes, the transaction does not hold its keys forever. Its
decision is kept in a replicated record, and it has a short lease (five
seconds by default). The next transaction that meets one of its keys
settles it after the lease expires: a decided commit is finished, and
anything else is aborted. Until then the second transaction may fail
with a conflict (`40001`), which the retry loop above covers. See
[a lost gateway](design/distributed-transactions.md#a-lost-gateway).

A transaction can also meet a group's reclaim floor. The group uses the
floor to refuse late commands from transactions it has already forgotten.
A transaction that is still live passes it whatever its age:
- An interactive transaction moves its begin past the floor and retries
  the refused step.
- A single-group commit retries at a later timestamp.
- An autocommit statement is re-planned under a new request.

None of these shows up as an error. See
[the reclaim floor](design/distributed-transactions.md#the-reclaim-floor).

The last row is the dangerous one. To make a transfer safe to retry,
store a unique transfer ID and its details in the same transaction. After
a lost reply, look up that ID. If it is there, the transfer committed. If
you retry, reuse the ID so its unique key rejects a duplicate. The short
example above omits this step.

## Undo part of a transaction

A savepoint marks a point you can return to without giving up the rest.

```go
if err := tx.Savepoint(ctx, "gift"); err != nil {
    return err
}
if _, err := tx.Exec(ctx, "UPDATE accounts SET balance = balance + 999 WHERE id = 2"); err != nil {
    return err
}
// Changed our mind about the gift. Earlier statements stay.
if err := tx.RollbackTo(ctx, "gift"); err != nil {
    return err
}
```

`ReleaseSavepoint` drops the marker and keeps the work. The outer commit
still decides whether anything becomes durable. A transaction can hold
up to 64 savepoints.

## Which graph does a transaction see?

A [session graph](api/sql-graph.md#query-a-graph-over-tables) over local tables
sees changes made inside that transaction. Roll back an edge update and
the old path returns. `go run ./examples/tour` prints the route inside
the transaction, after the rollback and after the commit. [Replicated graph reads](api/sql-graph.md#read-live-replicated-edges)
run as strong autocommit statements against committed routes. Readers of
an exported shard or sealed graph retain the published generation until
the application switches them.

## Large transactions

A file-backed transaction can change any number of rows in any number
of tables. So can an autocommit `INSERT`, `UPDATE` or `DELETE`, with or
without `RETURNING`: when it outgrows one batch it reruns as an implicit
transaction before anything is published, so it stays atomic. `UPDATE
... FROM` and `DELETE ... USING` still hold their join in the 64 MiB
query workspace.

Pending rows start in memory. Once a table's pending rows pass about
64 MiB, they move to `app.vdb.txspill-<pid>-<n>` beside the catalog and
stay there until the transaction ends. The file holds the rows, one
fixed-width entry per key in first-write order, and an open-addressing
hash index. Rows are written with `pwrite` and read through a read-only
mapping whose resident pages are released as reads accumulate, so a
transaction of any size runs in about the same memory as a small one:

| One table, 200-byte rows (1M unless noted) | Spill file | Heap | Peak RSS before / after commit |
| --- | --- | --- | --- |
| heap write set | none | 354 MiB | 481 / 554 MiB |
| spilled, 1M rows | 381 MiB | 0.8 MiB | 66 / 105 MiB |
| spilled, 4M rows | 1533 MiB | 0.8 MiB | 78 / 109 MiB |

Sampled while rows are written, resident memory stays between 35 and
40 MiB from 50k rows up to 4M rows. These measurements cover inserts into
a table keyed only by its primary key. Unique-index, exclusion and
foreign-key checks still scan every pending row of the table on each
statement, and the unique check builds an in-memory image of those
rows. A transaction that keeps writing a table with such constraints
therefore slows down and grows in memory as it goes. Disk-backed
constraint indexes are planned.

Tables in one transaction share the spill file. When an index grows,
another table can reuse the old space. The driver clears recycled hash
slots before use so lookups never follow another table's entries. It
discards the file blocks where supported and otherwise clears them in
64 KiB chunks.

A rewrite of a row that fits its previous slot is written in place. A
`ROLLBACK TO SAVEPOINT` drops the keys first written after the savepoint
and restores the rows it overwrote. If writing the spill file fails, for
example because the disk is full, the failing statement and every later
one return the error, `COMMIT` rolls the transaction back, and the file
is removed. The file is also removed by `COMMIT` and `ROLLBACK`, and any
left by a crash are removed the next time the database is opened.
Platforms without `mmap` keep pending rows in memory, up to 1 GiB per
table. DDL inside a savepoint after a table's pending rows have spilled
fails with `ErrTransactionTooLarge`.

Most commits publish in one atomic step per table. A larger commit
writes its final rows to `app.vdb.txstage` beside the catalog. A commit
record ends the file and becomes durable in the same sync. The rows are
then copied into the tables in durable chunks, and the staging file is
removed.

A transaction whose rows spilled never writes them a second time.
Instead, its spill file becomes the staging file. `COMMIT` copies any
in-memory tables of the transaction into the spill file and appends a
small footer that describes where every table's rows are. It syncs the
file, writes the commit record into the reserved first page, syncs again,
and then renames the file to `app.vdb.txstage` and syncs the directory.
The copy reads rows straight from the file. Every 1 GiB it records a
durable fence, and once a fence is durable it gives back the disk space
of the rows it covers. The staging file therefore usually shrinks while the
tables grow. Each row carries a CRC-32C, and a damaged row stops recovery
with an error instead of being applied.

Before the commit record is written, `COMMIT` checks free disk space. The
estimate is the space each new row takes in its table: twice its bytes
plus a slot for a row stored inline, or whole pages for a document over
the table's inline limit (3,964 bytes by default, what fits one 4 KiB page,
so a 4,000-byte document takes two pages unless it compresses into one). It subtracts the space the copy gives back as it
goes. If the space is not there, `COMMIT` returns an error wrapping
`ENOSPC` and the transaction rolls back, with nothing written to any
table.

The copy does not sync each chunk. The staging file is already the redo
for every row, so each table runs the copy in a redo-owned window of
`store/durable`: chunks write no recovery-journal records and issue no
journal syncs. Each table checkpoint still issues all of its barriers,
and the staging file records a fence only after a checkpoint has made the
chunks before it durable. A crash leaves each table at its newest
checkpoint, never at a mixture of states, and reopening replays from the
newest fence. On this development machine, under load, this makes the
copy 3.3 times faster than syncing every 64-row chunk (`BenchmarkTxStageApply`).

A table with no secondary index and no unique index is copied bottom-up
in key order instead of in 64-row chunks (`durable.Table.IngestSorted`).
Before the commit record is written, `COMMIT` gives each such table an
apply order. If every new key arrived above the previous one (a `COPY` or
an `INSERT` of increasing keys), first-write order is already key order.
Otherwise `COMMIT` sorts the rows inside the staging file: runs of up to
one million 32-byte records (key prefix, row position) are sorted in one
reused buffer, written to the file, and merged in one pass into an order
region of 8 bytes per row. The runs are released after the merge. The
order region is synced with the rest of the file, so fences count sorted
positions and recovery resumes in the same order.

The copy then walks the table and the sorted rows together:

- A leaf whose key range no row touches is kept as it is, by reference.
- Rows past the end of a full leaf become new leaves spliced in after it,
  each encoded once.
- A leaf that rows land inside is merged with them and re-encoded once,
  and its old pages and overflow chains are retired.
- A tablet that runs out of leaf identities moves its trailing leaves to
  new right-sibling tablets by copying their pages, without re-encoding.

Each step publishes one generation. Inside the copy's redo-owned window
these generations are not synced one by one: the table checkpoint before
each fence makes them durable together, and retired pages are reused only
after that checkpoint. The table is in final form when `COMMIT` returns.
No later compaction or vacuum is needed.

A sorted table gives back its staging space later than a chunked one.
When its keys arrived in ascending order, data regions are released as
the copy passes them, as above. When `COMMIT` sorted the rows, rows are
read from every data region until the table's last fence, so the staging
file stays at full size, plus 8 bytes per row of order, until that table
is copied. Peak disk use is then the staging file plus the table's growth,
and the free-space check counts it that way. A cross-table transaction
releases each finished table before copying the next.

Tables with secondary or unique indexes, columnar tables, and tables in a
checkpoint group still take the 64-row chunk path.

| Crash point | Result on reopen |
| --- | --- |
| Before the commit record is durable | The staging file is discarded. No table changes. |
| Before a spilled transaction's file is renamed | Open removes it as a stale spill file. No table changes, and the `COMMIT` never returned. |
| After the commit record, during the copy | Open finishes the copy before serving anything. A spilled transaction resumes from its newest fence. |
| After the copy, before the file is removed | Open copies the same final rows again, which changes nothing. |

`COMMIT` holds the catalog lock for the whole copy. New statements wait
and never see part of the transaction. Open cursors keep the snapshot
they started with. If the copy fails partway, `COMMIT` returns
`ErrCommitOutcomeUnknown` and every later statement fails until the
database is reopened. Reopening finishes the transaction.

A table with a unique index is copied in two passes. First every
existing row the transaction rewrites is removed, then the final rows
are written. This way a transaction that swaps unique values never
collides partway through. Commits with pending DDL, distributed targets,
columnar tables or replicated tables keep their single-step bounds.

A durable transaction that changes a columnar table and another table
uses a shared commit decision. This includes an autocommit foreign-key
cascade. For example, deleting a parent in a row table and its children
in a columnar table succeeds or fails together. Only tables receiving writes prepare
batches. A distributed participant also writes its transaction record.
An unrelated table needs no batch, but the decision log still protects
the whole catalog.

For a parent delete or key change, the local SQL planner checks the
action for that operation. With `RESTRICT` or `NO ACTION`, it stops the
child search at the first visible match. A child already deleted in the
transaction does not count. A cascade needs every matching child.

A cascade can still scan the entire columnar child table. When a foreign
key includes an integer column and the parent value is an exact integer
literal, the scan skips rows with a null or different value before building
a document. It checks the full key on each candidate. The plan retains
matching rows until it applies the cascade, so memory grows with the
number and size of matches.

A failure before the decision leaves both tables unchanged. If syncing
the decision fails, the outcome is unknown and writes stop across the catalog.
Reopen the database to recover the decision before retrying. A delete and a put in the same
columnar table also share one batch.

While a local journal cursor is open, a direct autocommit columnar
`INSERT ... VALUES` with more rows than one journal batch uses a format
0 staging file. Each chunk goes through the table journal. A reader
can see the complete statement only after the last chunk. If apply
stops early, reopen the database to finish the write before resuming
promotion. This path requires explicit columns, a single primary key
and directly encodable scalar values. It excludes `RETURNING`, conflict
actions, secondary indexes, checks, triggers and foreign keys.

### Large RF3 transactions

An interactive transaction can touch more than 256 groups. The gateway
indexes group IDs after the first 16 and retains metadata per group.
An operator can still set a smaller admission limit. The replicated
decision must fit one control command. The local coordinator journal
encodes up to 4,096 participants.

An RF3 transaction has no per-shard row limit. A Raft group whose share
of the write set does not fit one replicated command stages it as
[paged transaction targets](design/paged-transaction-targets.md): each
page is one bounded command, the last page votes, and commit or abort
releases the pages one by one, resuming from durable counters after a
crash. An autocommit statement or default `COPY` too large for the
one-request path reruns in its own interactive transaction. An
interactive transaction tracks each distinct read and write. The gateway
keeps the first 32,768 entries of each workspace structure and 16 MiB
of keys and values on the heap. Each spills independently to the same
scratch file. The gateway records undo for staged reads and writes only
while a savepoint exists. At transaction end it closes the scratch file
and releases its disk space. Across the process, one idle set of large
write buffers can retain up to 4.25 MiB on 64-bit machines. One shared directory can also retain up to
1,536 group slots with at most one write buffer per slot. Concurrent
writers can each use their own workspace.

A participant streams a large group's pages from a separate file
and caches the state of up to 65,536 written or locked keys per group, evicting older
ones. Reads and scans add no cached state. A snapshot older than a
streamed commit restarts instead of reading history the gateway did
not keep. Each page is one consensus round, so a large commit takes
time in proportion to its size. Expiry follows progress, not age: the
coordinator aborts a transaction only after it makes no progress for
the idle timeout (five minutes by default). Only time with nothing in
flight counts: a statement (DML, `MERGE`, or a query until its cursor
is released), a read, scan or lock call, and a commit all hold the
window open however long they run, even between transaction calls, and
each restarts it when it ends. Renewing row-lock leases keeps the locks
but does not restart the window. There is no total-lifetime limit.

A row lock (`SELECT ... FOR UPDATE` or `SHARE`) has a lease of the idle
timeout plus a quarter. With idle expiry off, the lease is 30 seconds
plus a quarter. No timer renews it. The transaction renews it inline
when a statement ends and when a read, scan or lock call starts, but
only once what is left no longer covers a full idle window. That is at
most one renewal per quarter window of activity, and none per
statement. A lock therefore outlives its holder's idle window.

The shard names the holder when it refuses a lock, so a waiter does not
wait out the lease of a holder that is gone:
- A holder on the same gateway that sat idle past its timeout is aborted
  by the waiter at once. A waiter already parked behind a live holder
  parks only until that holder's idle window would end, then checks it
  again.
- A holder on another gateway that also wrote rows has a transaction
  record. The waiter parks until the record's lease runs out, then
  settles the record as recovery would and releases the holder's locks.
- A holder that only locked rows and whose gateway is lost has no
  record. Its waiters take the lock once the lock lease runs out.

A waiter that already holds locks parks only until its own renewal
is due. It then renews and parks again, so its own locks never lapse
while it waits. None of these parks polls: each ends at a deadline the
waiter already knows, or as soon as the holder releases. A lock can still be lost: its lease lapses, or a new
leader drops the lock table. This is not reported at once. Commit checks
each locked row's preimage by digest, so a row that another transaction
changed meanwhile fails the commit with `40001`. With idle expiry off, a
transaction that holds locks and stays idle for longer than the lease
can therefore lose them to a waiter.

No background task enforces the timeout. The first operation that meets
an expired transaction aborts it inline, releasing its row locks and
any staged intents:
- the transaction's own next statement, which then fails with SQLSTATE
  `25P03`;
- a later `BEGIN` on the same gateway. Each one checks the slot its new
  transaction joins, and transaction IDs visit every slot in turn, so an
  abandoned transaction does not hold back garbage collection;
- another transaction on the same gateway that meets its intent or
  waits on its row lock.

Garbage collection of the gateway's cached MVCC history has no ticker
either. Every commit prunes the history of the keys it wrote. The cutoff
is the oldest read timestamp of an active transaction, refreshed on every
1,024th operation on the group. A group that tracks more than 4,096 keys
also sweeps all of them on that operation.

An expired transaction is not counted as active. An abandoned
transaction of another gateway is settled by the replicated record's
recovery instead.

See the staging formats ([records](../sql/driver/staged_commit.go),
[spill stage](../sql/driver/tx_stage.go)) and their crash tests
([records](../sql/driver/staged_commit_test.go),
[spill stage](../sql/driver/tx_stage_test.go)).

## Storage guarantees

In-memory writes disappear when their database closes. Local file commits
use [recovery journals and a decision log](durability.md). The storage
engine also exposes lower-level batch publication through `store.UpdateTables`
and `durable.Database.Update`. See the [capability matrix](capabilities.md)
for supported index and durability combinations.

At the storage layer, `Table.Update` provides logical failure-atomic publication
of rows and exact indexes. Preparing a split can publish a content-equivalent
topology generation before a later step fails. `Generation` may advance
even when the batch changes no rows.

See [SQL isolation tests](../sql/driver/isolation_test.go),
[storage crash tests](../store/durable/store_database_txn_crash_test.go)
and [gateway sessions](../gateway/sql_session.go).
