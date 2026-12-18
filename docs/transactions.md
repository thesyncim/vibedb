# Transactions

[Documentation](README.md) / [Design](design/README.md) · [Stability](status.md)

A transfer should either debit one account and credit the other, or leave
both balances alone. Use `vibedb.WithTx` to give both statements one
commit point. Run all work on the session passed to the callback. Close
each cursor before starting another operation on that session.

## Transfer a balance

Assume a table `accounts(id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)`
and amounts in whole cents. The debit checks the balance in the same
statement that changes it. Checking both row counts also protects against
a missing destination.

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

Try moving 30 cents from an account with 100 cents to one with 20.
After success the balances should be 70 and 50. Try again with a missing
destination. The second update affects zero rows, the callback returns
an error and the debit rolls back. The balances should still be 70 and 50.

[WithTx](../vibedb.go) calls `Begin`, invokes the callback once and calls
`Commit` only if it returns nil. On exit it attempts rollback if the
session is still in a transaction or failed transaction. A rollback error
joins the returned error. Let the helper manage these boundaries.

Choose an [isolation level](api/sql.md#transactions-and-savepoints) that
your deployment supports. A transfer across shards requires the gateway's
[distributed coordinator](design/distributed-transactions.md).

## Commit and retry

Treat the return from `WithTx` as the result of the operation. Successful
statements inside the callback can still be followed by a failed commit.

| Result | Next step |
| --- | --- |
| Success | Send confirmations. Keep irreversible external actions outside the callback. |
| Definite serialization conflict | Rerun the whole operation with fresh reads and a bounded retry count. |
| Business rule violation | Return the error to the caller. Repeating the same inputs cannot create the missing account. |
| Connection lost during commit | Reconcile before retrying. A second debit could succeed too. |

For a retriable transfer service, store a unique transfer ID and its
details in the same transaction. On reconnect, look up that ID and
compare the details. Preserve the ID on retry so the unique key guards
against duplicate application. The short example above omits this step.

Use `Savepoint`, `RollbackTo` and `ReleaseSavepoint` to undo part of a
transaction. The outer commit still determines durability.

## Which graph does a transaction see?

A [session graph](api/sql-graph.md#query-a-graph-over-tables) over local tables
sees changes made inside that transaction. Roll back an edge update and
the old path returns. [Replicated graph reads](api/sql-graph.md#read-live-replicated-edges)
run as strong autocommit statements against committed routes. Readers of
an exported shard or sealed graph retain the published generation until
the application switches them.

## Large transactions

A file-backed transaction can change any number of rows in any number
of tables. So can an autocommit `INSERT`, `UPDATE` or `DELETE`, with or
without `RETURNING`: when it outgrows one batch it reruns as an implicit
transaction before anything is published, so it stays atomic. `UPDATE
... FROM` and `DELETE ... USING` still hold their join in the 64 MiB
query workspace. Pending rows stay in memory until `COMMIT`, up to 1 GiB
per table.

Most commits publish in one atomic step per table. A larger commit
writes its final rows to `app.vdb.txstage` beside the catalog. A commit
record ends the file and becomes durable in the same sync. The rows are
then copied into the tables in durable chunks, and the staging file is
removed.

| Crash point | Result on reopen |
| --- | --- |
| Before the commit record is durable | The staging file is discarded. No table changes. |
| After the commit record, during the copy | Open finishes the copy before serving anything. |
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

See the [staging format](../sql/driver/staged_commit.go) and its
[crash tests](../sql/driver/staged_commit_test.go).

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
