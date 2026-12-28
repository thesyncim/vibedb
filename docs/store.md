# Choose a storage engine

[Documentation](README.md) · [Transactions](transactions.md) · [File format](format.md)

Most applications should start with a [SQL session](api/sql.md) for
tables, constraints, and prepared queries. Use the lower-level Go
storage packages only when you need ordered byte keys, raw values, or
explicit snapshot control; doing so shifts ownership and lifetime
management onto the caller, making it critical to know which layer
retains old versions and which handle must release them.

## Ownership layers

| Use case | API | Release requirement |
| --- | --- | --- |
| Run SQL locally or remotely | `vibedb.DB` | Close cursors, prepared statements, and session |
| Keep immutable versions in RAM | `store.Table` | Drop references when finished |
| Control an individual file and page cache | `durable.Table` | Close snapshots, table, and then caller-owned file |
| Publish changes across files | `durable.Database` | Close snapshots and then the database (which owns the files) |

## `store`: immutable heap engine

A zero-value `store.Table` is ready for writes immediately and must
not be copied after first use. Each writer acquires the table lock and
replaces the affected chunk, while readers load immutable snapshots
without locking; open snapshots keep older chunks resident until their
last reference is dropped.

For bulk loads, prefer [Builder](../store/store_builder.go), since
repeated `Put` calls rebuild the same chunk (64 rows by default)
multiple times. `Delete` removes a row without leaving a tombstone.

Configure layout options before loading, because the table fixes them
at creation: `ChunkDocuments` sets chunk size, `Schema` and
`IndexOptions` define validation and indexes, and `ShapeTapes`,
`Postings`, and `ValueDict` control internal representation.

To read consistently across multiple tables, take a single
`store.Database.Snapshot()` rather than snapshotting each table
independently (which could place a transfer's debit in one view and
its credit in a later one). [UpdateTables](../store/store_database_txn.go)
publishes multi-table changes atomically, with defaults of 16 tables,
64 keys, and 16,793,600 bytes per table.

## `store/durable`: file-backed engine

`durable.OpenDatabase(dir, opts)` manages a directory of tables along
with their hex-encoded filenames, redo journals, and transaction
decision log; treat the entire directory as one
[recovery unit](format.md#recovery-unit).

The function below inserts a row, pins a snapshot, updates the row,
and reads both versions. Pass it a directory dedicated solely to the
database.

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

Values are returned in [canonical JSON](document-model.md#canonical-json),
and the directory now contains `c-747261696e73.vjc` (the `c-` prefix
followed by the hex-encoded bytes of `trains`) alongside its
`.vjc.rjournal` redo journal. Because defers execute LIFO, the
snapshot closes before the database.

For a single file, pass an empty regular file to `durable.Create` or
an existing primary file to `durable.Open`. Both acquire an exclusive
writer lease, so leave the descriptor and path untouched until
`table.CloseCompleted()` returns true; see
[file ownership](../store/durable/OWNERSHIP.md) for close errors and
borrowed-slice rules.

### Read a stable version

This helper reads through a durable snapshot into a caller-supplied
buffer so the bytes remain valid after the snapshot closes and can be
reused on the next call:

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

Import `errors` and `github.com/thesyncim/vibedb/store/durable`. Call
`t.AppendRaw` directly for a single lookup at the current version, or
keep one snapshot open across multiple lookups that must agree.
`SnapshotInto` reuses a snapshot handle and releases the previous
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

Setting `OpaqueValues: true` accepts arbitrary nonempty byte slices,
skipping JSON parsing and disallowing schemas and indexes. The default
commit policy is `DurabilitySync` with `CheckpointPowerSafe`; read the
[durability guide](durability.md) before relaxing either setting.

### Publish a batch

`Table.Update` provides **logical failure-atomic publication**,
making rows and their exact index updates visible together. A
preparatory split can first publish a
**content-equivalent topology generation** that rearranges existing
rows, so **`Generation` may advance** even if the requested mutation
subsequently fails; inspect logical data rather than the generation
number to verify whether a write committed. On exact-indexed tables, a
split checkpoints previously acknowledged rows before changing the
layout.

When rebuilding a leaf's exact index, the store allocates posting
masks only after encountering the first indexed value, sharing a mask
among repeated values. If the first 24 rows contain at least 17
distinct values, it preallocates space for the remainder of the leaf
(up to 256 slots). After a split or merge, the writer retains at most
three sets of term maps and masks per table plus up to 4 KiB for row
decoding, though larger splits can temporarily use more memory; in all
cases the writer clears those maps and drops term-byte references on
both success and failure.

For K participating tables, `Database.Update` syncs K conditional
prepares followed by one decision in `txn.vtm`, with default limits of
16 tables, 256 keys, and 67,174,400 bytes in total. After
`ErrCommitOutcomeUnknown`, stop writing and reopen the entire database
before reconciling the request.

The transaction log shares up to three workers across journal prepares
and checkpoints while the caller handles one table and waits for
every dispatched operation, even on failure. A checkpoint certificate
advances only after every required journal sync succeeds, and idle
workers perform no background maintenance.

### Reclaim space

Deleting rows frees space inside the file before the file itself
shrinks, because open readers can pin old pages and live pages near
the end can block truncation. Commits and checkpoints reclaim empty
leaves and relocate a bounded number of high-offset leaves and overflow
pages into earlier holes so the writer can safely truncate the tail;
no background compactor runs.

## Limitations

- A leaked snapshot can exhaust the retirement budget and stall
  writes, as the runtime cannot detect every copied handle or stale
  slice.
- Opening a table with exact indexes rebuilds resident state from
  persisted leaves, so budget startup time accordingly as indexes grow.
- Building a heap full-text index holds the writer lock. Durable
  full-text reads can use the `.tin` sidecar, but the first mutation
  loads the index into the Go heap (see [search limits](api/search.md#limitations)).

Run [verification](operations/verification.md) on a quiescent file or
consistent copy. `Verify` checks the primary row count and exact
postings (skipping full-text and skip indexes), and `Salvage` can
recover surviving primary leaves but skips overflow values, so always
keep a separate backup.

## Source map

[Heap table](../store/engine.go) · [Durable options](../store/durable/store_file_options.go)
· [Open](../store/durable/store_file_open.go) · [Snapshot reads](../store/durable/store_file_operations.go)
· [Batch publication](../store/durable/store_file_batch.go) · [Tail reclamation](../store/durable/store_file_tail_reclaim.go)
· [Transaction recovery](../store/durable/store_database_txn.go) · [Verification](../store/durable/store_file_verify.go)
