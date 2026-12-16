# Transactions

[Documentation](README.md) / [Design](design/README.md) · [Stability](status.md)

Use one session for the entire transaction. Close each cursor before
starting another operation. Return an error from the callback to roll
back all changes.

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

Choose an [isolation level](api/sql.md#transactions-and-savepoints) supported
by the target deployment. A gateway needs a configured [distributed
transaction coordinator](design/distributed-transactions.md) for multi-shard
writes. In memory and on disk a [session graph](api/sql.md#query-a-graph-over-tables)
reads the transaction's versions of the vertex and edge tables. Rolling
back a route change restores the previous path. [Replicated graph reads](api/sql.md#read-live-replicated-edges)
use strong autocommit statements and see committed routes. A sealed graph or exported shard keeps
its published generation until the application switches readers.

## Commit and retry

- Wait for a successful commit before sending confirmations.
- On a serialization conflict, retry the complete operation against fresh
  state. Bound the number of retries.
- If the commit outcome is unknown, reconcile it using an application
  operation ID before submitting another write.
- Use `Savepoint`, `RollbackTo` and `ReleaseSavepoint` for partial rollback.
  A savepoint does not make earlier changes durable.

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
