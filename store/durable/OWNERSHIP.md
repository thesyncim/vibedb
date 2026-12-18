# Who closes a durable table?

[Storage guide](../../docs/store.md) · [Crash recovery](../../docs/durability.md)

If you supplied the file, you close it **after the table finishes closing**.
If you opened a database directory, the database owns its files.
The distinction matters on errors. A failed close can leave a writer
lease alive.

## Ownership matrix

| Resource | Who controls it | When you can reuse or release it |
| --- | --- | --- |
| Primary file passed to `Create` or `Open` | Table has exclusive use | Once `table.CloseCompleted()` returns true |
| Files opened by `OpenDatabase` | Database | The database releases them during shutdown |
| Published pages | Engine | The engine reclaims retired pages after older readers leave |
| `Snapshot` and `DatabaseSnapshot` | One caller | Call `Close` on every exit path |
| `WriteBatch` | Engine | Use only within the callback, from one goroutine |
| Input key and value slices | Caller | Reuse after the call returns. The engine copies bytes it keeps. |
| `RangeRaw` key and value | Engine | Read only during that callback. Copy before returning if needed later. |

## Key rules

1. Leave a borrowed file and its path alone. Reads, writes, seeks,
   truncation, locking, renaming and unlinking can all break ownership.
2. Finish callbacks and close snapshots before closing the table. Keeping
   a slice reachable from Go does nothing to prevent page reuse.
3. Check both the error and `CloseCompleted()`. If cleanup is incomplete,
   release outstanding readers, address the reported error and retry
   `Close`. Once complete, preserve any terminal error and close your file.
4. Keep schema changes outside `Database.Update`. The catalog is fixed
   during the callback. If you see `ErrCommitOutcomeUnknown`, reopen the
   entire database so recovery can consult `txn.vtm` before you reconcile.

For a value you need after a read, use `AppendRaw(dst[:0], key)` with a
caller-owned buffer. Keep the returned slice because the call may grow it.
Reusing that buffer can overwrite the previous result.

## Contributor checklist

- Specify who owns each file or byte slice on both success and failure.
- After an update, mutate the input and verify the stored value stays intact.
- Hold a reader through retirement pressure and verify progress after close.
- Inject failures at each acquisition step. Release only what the call acquired.

## Source map

[Table lifecycle](store_file_lifecycle.go) · [Snapshot reads](store_file_operations.go)
· [Batches](store_file_batch.go) · [Database](store_database.go)
· [Transactions](store_database_txn.go) · [Close failures](table_close_fault_test.go)
· [Admission tests](store_file_admission_test.go)
