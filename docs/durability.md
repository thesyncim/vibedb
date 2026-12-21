# What survives a crash?

[Documentation](README.md) · [Transactions](transactions.md) · [On-disk format](format.md)

A commit that returned success survives a crash, as long as the database
lives in a file and the storage under it honors a sync. This page shows
that happening, explains the mechanism and tells you what to do when you
cannot tell whether a commit succeeded.

| You opened | Where a successful commit lives | After the process dies |
| --- | --- | --- |
| `vibedb.OpenMemory()` | RAM | Gone. [Save a snapshot](operations/embedded-backup.md) to keep a copy. |
| `vibedb.Open("app.vdb")` | Synced to a redo journal beside the table file | The next `Open` replays the journal. |
| A cluster session | The Raft log of a majority of three replicas | Each node replays its log. See [node failure](operations/node-failure.md). |

## Watch a commit survive

This program commits one sale, then exits without calling `Close`, so
nothing is flushed on the way out. Save it as `main.go` in a
[module with VibeDB installed](getting-started.md).

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/thesyncim/vibedb"
)

func main() {
	ctx := context.Background()
	db, err := vibedb.Open("crash.vdb")
	if err != nil {
		log.Fatal(err)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE IF NOT EXISTS sales (id INTEGER PRIMARY KEY)"); err != nil {
		log.Fatal(err)
	}
	var rows vibedb.Cursor
	if err := db.QueryInto(ctx, "SELECT COUNT(*) FROM sales", nil, &rows); err != nil {
		log.Fatal(err)
	}
	rows.Next()
	n, _ := rows.Cell(0).Int64()
	if err := rows.Close(); err != nil {
		log.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO sales (id) VALUES (?)", n+1); err != nil {
		log.Fatal(err)
	}
	fmt.Println("committed sale", n+1, "and crashing without Close")
	os.Exit(1) // no Close
}
```

Run it three times. Each run counts the sales the previous runs left,
then exits with status 1.

```text
committed sale 1 and crashing without Close
committed sale 2 and crashing without Close
committed sale 3 and crashing without Close
```

On the second and third run the insert leaves the table file byte for
byte unchanged. Only the journal beside it changes, and the next `Open`
replays it.

A killed process is the easy case. A power failure also needs the disk,
controller and hypervisor to honor the sync that `Exec` waited for.

## How a commit becomes durable

Each table has a primary file of pages and a separate redo journal.

```mermaid
sequenceDiagram
    participant App
    participant Journal as Redo journal
    participant Pages as Table pages
    App->>Journal: append the change, then sync
    Journal-->>App: success
    Note over App,Pages: readers already see the new row
    Journal->>Pages: checkpoint folds changes in, publishes a new root
    Pages-->>Journal: covered journal space is recycled
```

1. **Commit.** A synchronous journal write records the mutation and
   syncs before reporting success. A write that needs a direct checkpoint
   instead persists the new pages and publishes an alternate root.
2. **Read.** Readers use the visible table pages. The journal is a
   separate file, so syncing it does not flush unrelated checkpoint writes.
3. **Checkpoint.** Later, a checkpoint folds pending changes into the
   primary file, publishes its root and recycles the covered journal space.
4. **Recover.** After a crash, `Open` checks that the journal belongs to
   this table, replays the contiguous valid records beyond the selected
   checkpoint, resolves conditional changes against the decision log,
   checkpoints the result and recycles the journal.

A torn final record is ignored, because replay stops at the first record
that fails its checksum. Two alternating journal headers protect against
a torn recycle. Adaptive journals start small and grow as records need
more space.

If a required journal is missing or belongs to another table, `Open`
fails. **Never create an empty replacement.** Keep the catalog, the table
directory, the [.jobs file](format.md#sql-catalog-and-job-journal), every
redo journal and any `.txstage` file together.

### What a snapshot keeps

Each durable table reserves 16 KiB for 1,024 snapshot slots by default.
Every generation uses the same pool. When all slots are busy, a new snapshot
returns a capacity error. Release snapshots promptly to free slots and let
the writer reclaim old pages.

A snapshot can retain an old generation after the writer publishes another
one. Each physical publication carries its complete root, file bounds and free-log
head. These records contain no pointers for the garbage collector to scan.
The writer allocates them in groups of 17 and never overwrites a published
record. Measure the heap cost with
`go test ./store/durable -run '^$' -bench '^BenchmarkFilePublication$' -benchmem`.
The rounded allocation count can be zero while bytes per operation are positive.

On eligible synchronous row tables, point writes and single-table batches
that fit the in-memory overlay can share a physical root. The writer syncs the journal first, then
publishes the new generation and the change in row count together in
one atomic word. The count is relative to the physical root, so a
replacement after an insert still includes that insert. A snapshot
folds pending changes into a new physical root. Readers holding the old
root keep their view.

Row tables with or without a schema can use this path, including tables
with non-unique exact indexes. When an indexed batch can carry all pending
changes into a single leaf split, the writer copies the current generation
and row count into an immutable in-memory state. The split then commits
those rows and the new layout together. There is no intermediate root sync.
Changes spanning multiple leaves may still require a checkpoint.

Unique indexes, sealed journals, opaque values and columnar tables
use physical publication. A full overlay or a change that cannot fit the packed
representation still needs a physical publication. Use
`BenchmarkSyncCutInsert` to measure a short insert burst separately from
the cost of a physical publication. `BenchmarkSyncCutBatch` measures two
replacements per sync with a reusable private batch handle. Public callback
handles and multi-table transactions have separate costs.

For schemaless writes, run `BenchmarkSchemalessSyncCutInsert` with
`-benchtime=32x` to see unrounded bytes and allocations across a warmed
burst. `BenchmarkIndexedSyncCutInsert` measures the same input with a
non-unique index on `tag`. Compare `-benchtime=128x` with `-benchtime=512x`
to include leaf splits in the longer run. Read `bytes/batch` and
`allocs/batch`. Per-insert rounding hides occasional allocations.

When a new key reaches a full leaf, the writer checks the row count before
copying records. For a clean index, it stages small changes in reusable
private buffers during the split. Larger changes and indexes with pending
writes use the regular write window. Split planning and online index
catch-up sort up to 16 combined old and new term entries in stack storage.
Larger sets grow on demand. The first regular write to a fresh index
overlay allocates a 168 KiB slab on arm64. It holds the first 512 term
records and 512 tile records. Crossing either threshold allocates the
remaining storage for that record type once, without moving records
visible to snapshots. A full window still has room for 8,192 term records
and 4,096 tile records. Recycled windows reuse both buffers.

Each atomic word
holds two 16-bit entry IDs. The writer fills empty slots and readers
compare the index ID and term bytes to resolve collisions. The overlay
still holds 4,096 distinct terms and 2,048 tiles. This layout exists
only in memory and leaves the journal and checkpoint formats unchanged.

As long as writes preserve row slots, lookups and checkpoint folds can
skip checking whether a rewrite invalidated older index entries. Before a
rewrite can reassign slots, the writer enables that check for the rest
of the window. Readers apply it at their snapshot generation. A writer
preparing a checkpoint also considers the records it is about to publish.

`BenchmarkFileStorePutDurabilitySync` includes worker startup and
growing write buffers. Each writer reuses its key and document storage.

### How much memory a writer reserves

Each durable table reserves one block for extent tracking, free-space
metadata and temporary writer buffers. On Linux and macOS the OS backs
pages as the writer touches them. A free-space fold stages one rebuilt page
at a time. Closing the table releases the block after readers and I/O drain.

`Table.Stats().WriterScratchCapacityBytes` measures the fixed writer buffers,
including alignment padding. `WriterScratchExternalBytes` is the part outside
the Go heap. These counters measure capacity. Use process RSS to check
resident memory. The separate `FreeScratchCapacityBytes` counter tracks
the fold planner, which grows on demand.

To compare idle tables, run `BenchmarkIdleColumnarTables` in a fresh Linux
process with `-benchtime=1x`. It opens 32 tables and reports per-table live
heap, RSS growth and the full writer block reservation.

### How write batches use memory

A batch copies keys and values into its own storage. Through eight keys it
checks for duplicates directly. Larger batches index the copied bytes by
row number. The index contains no pointers, and a hash collision always
requires comparing the full key. Changing the same key twice keeps the
last mutation. Journal replay uses the same lookup but rejects duplicate
keys in a persisted batch.

A transaction log can retain one small workspace across garbage collections.
It detaches table references before reuse. Larger batches and concurrent
callers can borrow reclaimable storage. `BatchDocumentsHint` affects the
initial reservation only. Measure staging separately from journal sync
with `BenchmarkWriteBatchKeys`.

## A transaction across tables

A standalone transaction log can use the same compact publication for
eligible participants. Each table still syncs its conditional record.
Only after the shared decision is durable does the writer publish all
tables together. Checkpoint groups retain their own recovery boundary.
Use `BenchmarkSyncCutTxn` to measure two table replacements per transaction.

Consider a transfer between two tables. Each table first records its
part as a *conditional prepare* in its own journal. Once both prepares
are durable, the database records one decision in `txn.vtm`. That
decision is the commit point.

| Crash point | Result on reopen |
| --- | --- |
| After the debit prepare, before the credit prepare | No decision exists. Neither change takes effect. |
| After both prepares, before the decision | Both prepares are still conditional. Neither change takes effect. |
| After the decision is durable, before the reply | Recovery commits both. The client may have seen an error. |

A commit too large for one batch per table goes through
`app.vdb.txstage` instead. Once that file's commit record is durable,
reopen finishes copying it into the tables before serving anything. See
[large transactions](transactions.md#large-transactions).

The last row is why a lost reply is not a failed write. Give each
transfer a stable application ID and look it up before retrying.
Repeating the debit blindly risks applying it twice. See the
[decision format](format.md#resolve-a-cross-table-decision).

RF3 configurations with fixed-capacity journals and decision logs use
portable allocation on macOS and Linux. Reopen validates the reservation
without rewriting it. Linux also offers [strict private allocation](../internal/storeio/strict_allocation_linux.go).
A WAL-backed group can instead rely on the replicated log.

## Low-level `store/durable` modes

The storage package lets you choose when a write becomes visible and
when the application can safely report durable success.

| `Durability` | When a write returns | When to report durable success |
| --- | --- | --- |
| `DurabilitySync` (default) | After synchronous persistence and publication | On success |
| `DurabilityBufferedVisible` | After publication in memory | After a successful `Flush` or completed successful `Close` |
| `DurabilityBufferedVisible` with `RecoveryJournal` | After synchronous redo protects the write | On success |
| `DurabilityAsyncVisible` | After bounded queue admission and publication | After a successful `Flush` covering the generation |

Buffered writes can still perform I/O to initialize files or metadata.
Asynchronous writes use a background committer. A full queue or a page
cache waiting for persistence can slow the producer.

A grouped commit can skip generation numbers. The table keeps pending
roots in publication order. When a persistence barrier completes, the
table selects the newest root covered by that barrier and drops its queue
references to earlier roots. Readers holding an older snapshot keep their
own references. A later barrier cannot move a journal-backed reader back
to an older checkpoint.

The default backend is `BackendAuto`. Choose `BackendPortable` or, on
Linux, `BackendIOUring` to request a specific implementation. Reads and
writes default to `ReadBuffered` and `WriteBuffered`. Their `DirectTry`
variants permit fallback and `DirectRequire` variants require direct I/O.

`CheckpointPowerSafe` uses the strongest barrier the OS exposes,
including full sync on Darwin. The device, controller and hypervisor
must honor that barrier. The weaker `CheckpointFilesystem` setting is
restricted to portable buffered operation and can lose data on power
failure.

## Flush, close, and crash boundaries

- `Table.Flush` waits for the generation visible when it samples the table.
  A concurrent writer may already have published a later one by the time
  it returns.
- `Database.Flush` visits tables in turn. Use a transaction or snapshot
  when several tables must describe the same instant.
- `Close` stops admission, persists outstanding work as required and
  releases locks. A reader, cache or unlock error can interrupt cleanup.
  Check `CloseCompleted()`. If false, release outstanding readers, resolve
  the cause and retry. After completion, repeated calls return the same
  terminal result. See [file ownership](../store/durable/OWNERSHIP.md).

### Replicated reads

Replicated apply publishes transactions in memory. A group certificate
(`checkpoint.vgc`) or exact-root vector (`checkpoint.roots`) selects
the durable starting point. Recovery replays later Raft entries.

For an exact-root checkpoint, the reader validates both banks independently.
If one bank is torn, only the surviving bank determines which pages to retain.
When both are valid, the reader checks that they describe the same members
and consecutive publications before choosing the newer cut. It keeps the
oldest generation and largest file extent needed by either bank. Both must
agree on the logical cut and all member roots to prove convergence.

After a WAL-backed checkpoint or tail reclaim, the group reads back the
selected cut and compares it with the roots it published before releasing
old pages. Finding only an older valid cut stops the group.

Use `ExactRootVectorCheckpoint.Read` for an independent copy. For repeated
checks, pass an `ExactRootVectorScratch` to `ReadInto`. The member and floor
slices are valid until the next use of that scratch. Each concurrent reader
needs its own scratch.

An ordinary read can see an applied change without forcing a sync.
A scan or snapshot may combine deferred changes into pages in memory.
Even if it appends pages to a file, no durable root points to those pages
yet. Recovery from the certified checkpoint can reuse that space.

Each such operation can occupy a slot in the bounded committer. If the
slots, dirty pages or retired extents run out, the reader can encounter
`ErrCheckpointGroupPressure`. A group-aware reader checkpoints the
whole group once and retries. Taking a snapshot requires every member's
writer lock and can wait for an ongoing checkpoint. A point read avoids
that group-wide lock step.

The replicated state machine certifies the visible state when it opens
a group and when it first publishes state, skipping a redundant certificate
when the versions already match. Artifact exports and bundle snapshot
bases checkpoint the group before reading its files.

### When the page cache fills

The resident budget covers page data. The cache also tracks free space
in a separate directory. For each allocation slot, the free list uses
one byte for the run length and two links. That costs 5 bytes per slot
through 65,535 slots and 9 bytes per slot for larger caches. Frame records,
dirty tracking and the lookup table use additional memory.

A page stays pinned until its generation is durable. A writer that
cannot place a page first waits for generations already handed to the
committer and retries once. Buffered and journal-backed paths instead
checkpoint the pending changes.

Free bytes can be misleading. A 64 KiB extent needs one contiguous run
inside a `MaxPageSize` zone. Two zones with 32 KiB free each cannot hold
it. The engine packs single-unit dirty pages into already dirty zones
first to keep more zones available for large extents.

Before extending a buffered window, the engine reserves room for both
the write and the later checkpoint copy. The originals stay dirty until
publication. The estimate uses one clean zone per extent, except that
single-unit value and free-log pages can share zones.

- If clean zones run short, the engine checkpoints first. A group member
  waiting for certification reports pressure to the group.
- Pending row changes pass the same check. A fold can flush previously
  published versions and retry once. Columnar import halves a chunk that
  cannot fit.
- If the error reports `no clean unpinned Store page-cache extent is available`,
  compare clean zones against the transaction's pages, open leases and
  pages awaiting checkpoint. Release old snapshots before increasing
  `ResidentBytes`. A long-lived reader can also exhaust the separate
  retirement limit, 65,536 extents by default.

## Operator rules

1. On a journal append or sync error, or `ErrCommitOutcomeUnknown`,
   stop writes. A failed operation may already be durable.
2. Close readers and the database. Preserve the [complete recovery unit](format.md#recovery-unit).
   Never edit or copy individual live files behind the writer lock.
3. Reopen the complete database and reconcile by application ID. If
   open fails, preserve the originals and run [offline verification](operations/verification.md)
   on a quiescent copy before considering salvage.
4. For a replicated node, follow [node recovery](operations/node-failure.md).
   A local table file cannot replace the shared Raft log.

## Source map

| Question | Implementation | Evidence |
| --- | --- | --- |
| Which barrier protects a write? | [Options](../store/durable/store_file_options.go) and [durability](../store/durable/store_file_durability.go) | [Journal crash tests](../store/durable/store_file_journal_crash_test.go) |
| What if a transaction loses its reply? | [Decision log](../store/durable/store_database_txn.go) | [Cross-table crash tests](../store/durable/store_database_txn_crash_test.go) |
| Can a page fit? | [Dirty zones](../internal/storeio/page_cache_dirty_zones.go) and [fold placement](../store/durable/store_file_fold_placement.go) | [Placement tests](../store/durable/store_file_fold_placement_test.go) |
| What can a read publish? | [Checkpoint groups](../store/durable/checkpoint_group.go) | [Crash tests](../store/durable/checkpoint_group_read_fence_crash_test.go) and [uncertified reads](../store/durable/checkpoint_group_uncertified_read_test.go) |
