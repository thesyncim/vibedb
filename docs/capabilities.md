# Which embedded writes commit together?

[Documentation](README.md) / [Compatibility](status.md) / Embedded writes

Suppose you debit one account and credit another. If the second write
fails, should the debit stand? Two separate storage calls can leave the
debit in place. To commit both changes together, choose the transaction
boundary before you issue the first write.

| Interface | How to group changes | Test cases |
| --- | --- | --- |
| Go application | Run both writes in [`vibedb.WithTx`](api/sql.md#one-api-for-three-deployments). | [SQL transaction rules](transactions.md) |
| Low-level storage | Use `Table.Update` for one table or `durable.Database.Update` for several. Check that the selected journal mode accepts the batch. | [Native storage](#native) |
| Go `database/sql` | Begin a transaction and use the same `sql.Tx` for every statement. | [Go SQL adapter](#databasesql) |
| Embedded PostgreSQL endpoint | Use `BEGIN` and `COMMIT` across messages. One simple-query message can also carry an implicit transaction. | [PostgreSQL wire protocol](#pgwire) |

For a replicated deployment, check the [distributed feature ledger](distributed-feature-state.md).
For read behavior, see [query execution](design/query-execution.md) and [search](api/search.md).

## Read the matrix

Each case links to the full settings and expected result. **Atomic** means
the changes commit together. Separate commits can succeed independently.
An error name means the operation must fail without changing logical content.

Native point calls publish independently. For a batch, check the selected
journal mode in its case. SQL uses a synchronous journal and power-safe
acknowledgement. See [durability](durability.md) for what survives a crash.

<!-- capability-matrix:start -->
### native

| Case | Keys | Operations | Result |
| --- | --- | --- | --- |
| [Point calls, unindexed](../internal/conformance/capability_matrix.go#L160) | one key | insert, update, delete | Atomic |
| [Point calls, indexed](../internal/conformance/capability_matrix.go#L167) | one key | insert, update, delete | Atomic |
| [Point calls, unindexed](../internal/conformance/capability_matrix.go#L174) | one key | mixed | Separate commits |
| [Point calls, indexed](../internal/conformance/capability_matrix.go#L181) | one key | mixed | Separate commits |
| [Point calls, unindexed](../internal/conformance/capability_matrix.go#L188) | multiple keys | insert, update, delete, mixed | Separate commits |
| [Point calls, indexed](../internal/conformance/capability_matrix.go#L195) | multiple keys | insert, update, delete, mixed | Separate commits |
| [Table.Update, unindexed](../internal/conformance/capability_matrix.go#L202) | one key, multiple keys | insert, update, delete, mixed | Atomic |
| [Table.Update, unindexed](../internal/conformance/capability_matrix.go#L209) | one key, multiple keys | insert, update, delete, mixed | `durable.ErrPrimaryBatchUnsupportedLane` |
| [Table.Update, indexed](../internal/conformance/capability_matrix.go#L216) | one key, multiple keys | insert, update, delete, mixed | Atomic |
| [Table.Update, indexed](../internal/conformance/capability_matrix.go#L223) | one key, multiple keys | insert, update, delete, mixed | `durable.ErrPrimaryBatchUnsupportedLane` |
| [Database.Update, unindexed](../internal/conformance/capability_matrix.go#L230) | one key, multiple keys | insert, update, delete, mixed | Atomic |
| [Database.Update, indexed](../internal/conformance/capability_matrix.go#L237) | one key, multiple keys | insert, update, delete, mixed | Atomic |
| [Database.Update, unindexed](../internal/conformance/capability_matrix.go#L244) | one key, multiple keys | insert, update, delete, mixed | `durable.ErrDatabaseTransactionUnsupportedLane` |

### database/sql

| Case | Keys | Operations | Result |
| --- | --- | --- | --- |
| [Autocommit, unindexed](../internal/conformance/capability_matrix.go#L252) | one key | insert, update, delete | Atomic |
| [Autocommit, unindexed](../internal/conformance/capability_matrix.go#L258) | multiple keys | insert, delete | Atomic |
| [Autocommit, unindexed](../internal/conformance/capability_matrix.go#L265) | multiple keys | update | `driver.ErrUpdatePrimaryKey` |
| [Autocommit, unindexed](../internal/conformance/capability_matrix.go#L273) | one key, multiple keys | mixed | `*sql.ParseError` |
| [Autocommit, indexed](../internal/conformance/capability_matrix.go#L281) | one key | insert, update, delete | Atomic |
| [Autocommit, indexed](../internal/conformance/capability_matrix.go#L287) | multiple keys | insert, delete | Atomic |
| [Autocommit, indexed](../internal/conformance/capability_matrix.go#L294) | multiple keys | update | `driver.ErrUpdatePrimaryKey` |
| [Autocommit, indexed](../internal/conformance/capability_matrix.go#L302) | one key, multiple keys | mixed | `*sql.ParseError` |
| [Transaction across one table, unindexed](../internal/conformance/capability_matrix.go#L310) | one key, multiple keys | insert, update, delete, mixed | Atomic |
| [Transaction across one table, indexed](../internal/conformance/capability_matrix.go#L316) | one key | insert, update, delete, mixed | Atomic |
| [Transaction across one table, indexed](../internal/conformance/capability_matrix.go#L322) | multiple keys | insert, update, delete, mixed | Atomic |
| [Transaction across multiple tables, unindexed](../internal/conformance/capability_matrix.go#L328) | one key, multiple keys | insert, update, delete, mixed | Atomic |
| [Transaction across multiple tables, indexed](../internal/conformance/capability_matrix.go#L335) | one key, multiple keys | insert, update, delete, mixed | Atomic |
| [Savepoints, unindexed](../internal/conformance/capability_matrix.go#L342) | one key | mixed | Atomic |

### pgwire

| Case | Keys | Operations | Result |
| --- | --- | --- | --- |
| [Autocommit, unindexed](../internal/conformance/capability_matrix.go#L349) | one key, multiple keys | insert, update, delete, mixed | Atomic |
| [Autocommit, indexed](../internal/conformance/capability_matrix.go#L356) | one key | insert, update, delete, mixed | Atomic |
| [Autocommit, indexed](../internal/conformance/capability_matrix.go#L363) | multiple keys | insert, update, delete, mixed | Atomic |
| [Transaction across one table, unindexed](../internal/conformance/capability_matrix.go#L370) | one key, multiple keys | insert, update, delete, mixed | Atomic |
| [Transaction across one table, indexed](../internal/conformance/capability_matrix.go#L376) | one key | insert, update, delete, mixed | Atomic |
| [Transaction across one table, indexed](../internal/conformance/capability_matrix.go#L382) | multiple keys | insert, update, delete, mixed | Atomic |
| [Transaction across multiple tables, unindexed](../internal/conformance/capability_matrix.go#L388) | one key, multiple keys | insert, update, delete, mixed | Atomic |
| [Transaction across multiple tables, indexed](../internal/conformance/capability_matrix.go#L395) | one key, multiple keys | insert, update, delete, mixed | Atomic |
| [Savepoints, unindexed](../internal/conformance/capability_matrix.go#L402) | one key | mixed | Atomic |
| [Conflicting transactions, unindexed](../internal/conformance/capability_matrix.go#L409) | one key | update | `SQLSTATE 40001` |
<!-- capability-matrix:end -->

## What a passing case proves

An atomic case also exercises a rejection. The tests compare rows,
document counts, content generations and exact index lookups. Preparing
a different physical layout may advance `Generation` even if the operation
later fails. The logical rows and index entries must still agree.

SQL cases also check cancellation, transaction state and conflicts
between writers where applicable. If two transactions write the same
data, the first to commit wins.

Crash testing is separate. Journal and root tests inject failures at
append, sync, data write, barrier, root write and final sync. They also
exercise torn roots and storage capacity limits. Check those tests against
the hardware and filesystem you plan to use.

## Regenerate

Edit the [case manifest](../internal/conformance/capability_matrix.go).
The generator replaces everything between the matrix markers.

```sh
go generate ./internal/conformance
go test ./internal/conformance
```

## Source map

[Manifest checks](../internal/conformance/capability_matrix_test.go) keep
the generated cases in sync with the [storage](../store/durable/),
[SQL adapter](../sql/driver/) and [PostgreSQL](../pgwire/) test suites.
