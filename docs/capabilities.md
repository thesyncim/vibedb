<a id="which-embedded-writes-commit-together"></a>

# Embedded write atomicity

[Documentation](README.md) / [Compatibility](status.md) / Embedded writes

This page lists which embedded write operations commit as one unit, which
commit separately, and which are refused. Two calls that are not grouped
in a transaction are two commits: if the second fails, the first remains
visible and durable. Choose the transaction boundary before issuing the
first write.

| Interface | How to group changes | Test cases |
| --- | --- | --- |
| Go application | Run every write inside one [`vibedb.WithTx`](api/sql.md#one-api-for-three-deployments) callback. | [SQL transaction rules](transactions.md) |
| Storage packages | Use `Table.Update` for one table or `durable.Database.Update` for several. The table's durability mode determines whether each is accepted. | [Native storage](#native) |
| Go `database/sql` | Begin a transaction and use the same `sql.Tx` for every statement. | [Go SQL adapter](#databasesql) |
| Embedded PostgreSQL endpoint | Use `BEGIN` and `COMMIT` across messages. One simple-query message can also carry an implicit transaction. | [PostgreSQL wire protocol](#pgwire) |

The matrix covers embedded deployments. For a replicated deployment, see
the [distributed feature ledger](distributed-feature-state.md). For read
behavior, see [query execution](design/query-execution.md) and
[search](api/search.md).

## Read the matrix

Each case links to its full settings and expected result.

| Result | Meaning |
| --- | --- |
| Atomic | All changes in the operation become visible and durable together, or none do. |
| Separate commits | Each call commits on its own. An earlier call survives a later failure. |
| An error name or SQLSTATE | The operation fails with that error and leaves the logical content unchanged. |

Atomicity does not depend on when a commit becomes durable. SQL sessions
use one fixed mode: a synchronous journal with power-safe acknowledgement.
Native tables select a mode at creation, and that mode decides which
grouped writes the storage engine accepts:

| Native durability mode | `Table.Update` | `durable.Database.Update` |
| --- | --- | --- |
| Synchronous journal | Atomic | Atomic |
| Buffered, with journal | Atomic | Atomic |
| Buffered, without journal | Atomic | `durable.ErrDatabaseTransactionUnsupportedLane` |
| Asynchronous copy-on-write | `durable.ErrPrimaryBatchUnsupportedLane` | `durable.ErrDatabaseTransactionUnsupportedLane` |
| Synchronous, without journal | `durable.ErrPrimaryBatchUnsupportedLane` | `durable.ErrDatabaseTransactionUnsupportedLane` |

A refused batch stages nothing. See [durability](durability.md) for what
each mode preserves after a process or power failure.

The cases use unpartitioned tables. An autocommit statement that touches
several partitions of a [range-partitioned table](reference/sql.md#range-partitioned-tables)
commits once per partition.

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
between writers where applicable. When two transactions write the same
row, the first to commit wins and the other fails with SQLSTATE `40001`.
Retry the failed transaction from its first statement.

The matrix does not cover crash recovery. Separate
[recovery journal](../internal/storeio/recovery_journal_test.go) and
[checkpoint ordering](../internal/storeio/device_test.go) tests inject
sync failures and torn records. They do not
qualify a particular disk: check power-loss behavior on the hardware and
filesystem you plan to use.

## Regenerate

Edit the [case manifest](../internal/conformance/capability_matrix.go).
The generator replaces everything between the matrix markers.

```sh
go generate ./internal/conformance
go test ./internal/conformance
```

## Source map

[Manifest checks](../internal/conformance/capability_matrix_test.go) keep
the table in sync with the manifest. Each layer then executes the cases it
owns: [storage](../store/durable/store_file_capability_matrix_test.go),
[SQL adapter](../sql/driver/capability_matrix_test.go) and
[PostgreSQL endpoint](../pgwire/capability_matrix_test.go).
