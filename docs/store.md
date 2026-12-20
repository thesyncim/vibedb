# Choose a storage engine

[Documentation](README.md) · [Transactions](transactions.md) · [File format](format.md)

Do you need the storage packages at all? Usually not. Start with a
[SQL session](api/sql.md) if you want tables, constraints and prepared
queries. Reach for the lower-level Go packages when you need ordered
keys, raw values or snapshots you control. The price is that you own
every lifetime: the most important difference between the layers is who
keeps an old version alive, and who must release it.

## Ownership layers

| I want to… | Use | Release |
| --- | --- | --- |
| Run SQL locally or remotely | `vibedb.DB` | Close cursors, prepared statements and session |
| Keep immutable versions in RAM | `store.Table` | Drop references when finished |
| Control an individual file and page cache | `durable.Table` | Close snapshots, table, then caller-owned file |
| Publish changes across files | `durable.Database` | Close snapshots, then the database. It owns the files. |

## `store`: immutable heap engine

A zero-value `store.Table` accepts its first write immediately. Never copy
a table after first use. A writer takes the table lock and replaces the
affected chunk. Readers load immutable snapshots without taking that lock.
A snapshot can keep older chunks in memory until its last reference goes
away.

For a bulk load, use [Builder](../store/store_builder.go). Repeated
`Put` calls can rebuild the same chunk many times. A default chunk holds
64 rows. `Delete` removes the row without leaving a tombstone.

Choose the layout before loading. `ChunkDocuments` controls chunk size,
`Schema` and `IndexOptions` describe the data and its indexes, and
`ShapeTapes`, `Postings` and `ValueDict` control representation.
The table fixes those options at creation.

For a read spanning several tables, take one `store.Database.Snapshot()`.
Taking each snapshot separately can put a transfer's debit in one view
and its credit in a later view. [UpdateTables](../store/store_database_txn.go)
publishes the participating changes together. The defaults allow 16
tables and up to 64 keys and 16,793,600 bytes per table.

## `store/durable`: file-backed engine

Use `durable.OpenDatabase(dir, opts)` for a directory of tables. It
manages hex-encoded filenames, redo journals and the transaction
decision log. Treat that directory as one [recovery unit](format.md#recovery-unit).

This function writes a train, pins a snapshot, sells a seat and reads
both versions. Pass it a directory path that does not hold other files.

```go
func sellOneSeat(dir string) (err error) {
	db, err := durable.OpenDatabase(dir, durable.DatabaseOptions{})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()

	trains, err := db.CreateTable("trains", durable.Options{})
	if err != nil {
		return err
	}
	if _, err := trains.Put([]byte("7"), []byte(`{ "to": "Lisbon", "seats": 2 }`)); err != nil {
		return err
	}

	// A snapshot pins one version. A later write does not change it.
	old, err := trains.Snapshot()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, old.Close()) }()
	if _, err := trains.Put([]byte("7"), []byte(`{ "to": "Lisbon", "seats": 1 }`)); err != nil {
		return err
	}

	before, _, err := old.AppendRaw(nil, []byte("7"))
	if err != nil {
		return err
	}
	now, _, err := trains.AppendRaw(nil, []byte("7"))
	if err != nil {
		return err
	}
	fmt.Printf("snapshot: %s\ncurrent:  %s\n", before, now)
	return nil
}
```

```text
snapshot: {"seats":2,"to":"Lisbon"}
current:  {"seats":1,"to":"Lisbon"}
```

The values come back in [canonical JSON](document-model.md#canonical-json).
The directory now holds `c-747261696e73.vjc` and its `.vjc.rjournal`.
The name is `c-` followed by the hex bytes of `trains`. The deferred
calls run in the right order: the snapshot closes before the database.

For a single file, pass an empty regular file to `durable.Create` or
an existing primary to `durable.Open`. Both acquire an exclusive writer
lease. Leave the descriptor and path untouched until
`table.CloseCompleted()` returns true. See [file ownership](../store/durable/OWNERSHIP.md)
for close errors and borrowed data.

### Read a stable version

This helper reads through a durable snapshot. It uses the caller's
destination buffer so the bytes remain available after the reader closes.
The caller can reuse the returned slice on the next call.

```go
func readAtSnapshot(t *durable.Table, key, dst []byte) ([]byte, bool, error) {
    s, err := t.Snapshot()
    if err != nil {
        return dst, false, err
    }
    value, found, readErr := s.AppendRaw(dst[:0], key)
    return value, found, errors.Join(readErr, s.Close())
}
```

Import `errors` and `github.com/thesyncim/vibedb/store/durable`. For
one lookup at the current version, call `t.AppendRaw` directly. For many
lookups that must agree, keep one snapshot through the last lookup.
`SnapshotInto` reuses a snapshot handle. It releases the previous
version even if acquiring the new one fails.

### Size a table

| Option | Default | What to account for |
| --- | ---: | --- |
| `PageSize` | 4 KiB | Fixed allocation unit |
| `MaxPageSize` | 64 KiB | Largest contiguous extent |
| `MaxKeyBytes` | 256 | Encoded key |
| `MaxDocumentBytes` | 4 MiB | One value |
| `MaxBatchDocuments` | 64 | Distinct keys per update |
| `MaxBatchBytes` | 16,793,600 | Keys and staged values |
| `MaxRetiredExtents` | 65,536 | Old extents held for readers |
| `MaxSnapshotLeases` | 1,024 | Snapshots open at once |
| `ResidentBytes` | 64 MiB | Preferred page cache budget |

Use `OpaqueValues: true` for arbitrary nonempty bytes. That mode skips
JSON parsing and excludes schemas and indexes. The default commit policy
is `DurabilitySync` with `CheckpointPowerSafe`. Read the
[durability guide](durability.md) before changing either option.

### Publish a batch

`Table.Update` provides **logical failure-atomic publication**. Rows and
their exact indexes become visible together. A split can first publish
a **content-equivalent topology generation** that rearranges existing
rows. **Generation may advance** even if the requested mutation then
fails. Check the logical data to determine whether it changed.
A split on an exact-indexed table checkpoints previously acknowledged
rows before changing the layout.

When rebuilding a leaf’s exact index, the store allocates posting masks
only after it finds the first indexed value. Repeated values share a mask.
If the first 24 rows contain at least 17 distinct values, the store can
reserve space for the rest of the leaf, up to 256 slots.
After a split or merge, the writer keeps at most three sets of term maps
and masks per table, plus up to 4 KiB for decoding a row. Larger splits
can use more memory while running. The writer clears the maps and drops
its references to term bytes on both success and failure.

For K participating tables, `Database.Update` syncs K conditional
prepares and one decision in `txn.vtm`. Default transaction limits are
16 tables, 256 keys and 67,174,400 bytes in total. After
`ErrCommitOutcomeUnknown`, stop writing and reopen the entire database
before reconciling the request.

The transaction log shares up to three workers across journal prepares
and checkpoints. The caller handles one table and waits for every
dispatched operation, even on failure. A checkpoint certificate can
advance only after all required journal syncs succeed. Idle workers
perform no maintenance.

### Reclaim space

Deleting rows can free space inside a file long before the file shrinks.
Readers may still hold old pages. Even after they close, a live page at
the end can prevent truncation. Commits and checkpoints reclaim empty
leaves and move a bounded number of high-offset leaves and overflow
pages into earlier holes. The writer can then safely truncate the tail.
No background compactor runs.

## Limitations

- A leaked snapshot can exhaust the retirement budget and block writes.
  The runtime cannot catch every copied handle or stale slice.
- Opening a table with exact indexes rebuilds resident state from the
  persisted leaves. Budget for that work as the set of indexes grows.
- Building a heap full-text index holds the writer lock. Durable
  full-text reads can use the `.tin` sidecar, but the first mutation loads
  the index into the Go heap. See [search limits](api/search.md#limitations).

Run [verification](operations/verification.md) on a quiescent file or
consistent copy. `Verify` checks the primary row count and exact postings.
It skips full-text and skip indexes. `Salvage` can recover surviving
primary leaves but skips overflow values. Keep a separate backup.

## Source map

[Heap table](../store/engine.go) · [Durable options](../store/durable/store_file_options.go)
· [Open](../store/durable/store_file_open.go) · [Snapshot reads](../store/durable/store_file_operations.go)
· [Batch publication](../store/durable/store_file_batch.go) · [Tail reclamation](../store/durable/store_file_tail_reclaim.go)
· [Transaction recovery](../store/durable/store_database_txn.go) · [Verification](../store/durable/store_file_verify.go)
