# Durability and crash recovery

[VibeDB](../README.md) / [Documentation](README.md) / Durability

A successful file-backed SQL commit survives process failure. Power-loss
protection requires the device, controller and hypervisor to honor the
requested sync barriers. A lost reply leaves the commit outcome uncertain.

| Deployment | Acknowledgement boundary | Restart behavior |
| --- | --- | --- |
| `vibedb.OpenMemory()` | Publication in RAM | Data is volatile. [Save a snapshot](operations/embedded-backup.md) to retain a copy. |
| `vibedb.Open("app.vdb")` | Synchronous redo or checkpoint, with a durable decision for coordinated writes | `Open` resolves pending decisions and replays committed changes. |
| RF3 cluster | A majority of each participating Raft group persists its commands. | Each node restores certified checkpoints and replays later committed entries from the write-ahead log (WAL). |

[Operator rules](#operator-rules) · [Local recovery](#journal-and-checkpoint-recovery) · [Cross-table decisions](#cross-table-commit) · [Storage API modes](#low-level-storedurable-modes) · [RF3 checkpoints](#replicated-checkpoints)

## Operator rules

1. **Stop writes** on a journal append error, sync failure or
   `ErrCommitOutcomeUnknown`. The operation may already be durable.
2. Close readers and the database. Preserve the [complete recovery unit](format.md#recovery-unit).
   Never edit or copy individual live files behind the writer lock.
3. Reopen the complete database. [Reconcile by application ID](transactions.md#commit-and-retry)
   before retrying. If open fails, preserve the originals and run
   [offline verification](operations/verification.md) on a quiescent copy
   before considering salvage.
4. For a replicated node, follow [node recovery](operations/node-failure.md).
   Recovery requires the Raft log and node state. A local table file
   alone is insufficient.

## Journal and checkpoint recovery

A file catalog maps each table to a primary file of checksummed pages
and a separate redo journal. The synchronous journal path makes the
change durable before publishing it to readers.

```mermaid
sequenceDiagram
    participant App as Application
    participant Writer
    participant Journal as Redo journal
    participant Pages as Primary file
    App->>Writer: Execute mutation
    Writer->>Journal: Append record and sync
    Journal-->>Writer: Sync complete
    Writer->>Writer: Publish generation
    Writer-->>App: Success
    Writer->>Pages: Checkpoint pages and publish root
    Writer->>Journal: Recycle covered records
```

1. **Commit.** The writer appends and syncs redo before reporting success.
   A direct checkpoint persists new pages and publishes an alternate root.
2. **Read.** Readers access the visible table generation. A journal sync
   can complete independently of pending checkpoint I/O.
3. **Checkpoint.** The writer incorporates pending changes into the
   primary file. It publishes the new root before recycling covered
   journal space.
4. **Recover.** `Open` validates the journal against the selected table
   root. It replays the contiguous valid prefix after the checkpoint.
   The decision log resolves conditional records. Recovery checkpoints
   the result before recycling the journal.

The [recovery journal](format.md#recovery-journal) has two alternating
headers. A torn header during recycling leaves the previous copy
available. Adaptive journals grow as records consume space.

| Condition | Recovery action |
| --- | --- |
| Torn final append or invalid record checksum | Stop replay at the end of the contiguous valid prefix. |
| Checksum-valid record with an unknown kind or invalid structure | Fail recovery. |
| Missing required journal or mismatched table identity | Refuse to open the table. **Never create an empty replacement.** |

Keep the catalog, table directory, [job journal](format.md#sql-catalog-and-job-journal),
writer lock file, required redo journals, `txn.vtm` and any `.txstage`
file together. Use the [embedded backup procedure](operations/embedded-backup.md)
for a complete copy.

## Recovery after an unclean shutdown

Use a fresh [Go module with VibeDB installed](getting-started.md#1-create-a-go-module).
Save this program as `main.go`. It counts existing rows and commits one
insert. The explicit `os.Exit(1)` skips `Close`.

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

Run `go run .` three times from the same directory. Exit status 1 is
intentional. The program writes these lines to standard output across
the three runs.

```text
committed sale 1 and crashing without Close
committed sale 2 and crashing without Close
committed sale 3 and crashing without Close
```

Each subsequent open recovers the previous insert. In the recorded run,
only the redo journal changed during the second and third inserts.
The example exercises process failure. Power-loss testing also requires
verification of storage barriers.

## Cross-table commit

Each participating table first syncs a conditional prepare record in
its own journal. After all prepares are durable, the database records
one [decision in `txn.vtm`](format.md#resolve-a-cross-table-decision).
That durable decision commits the transaction. Publication follows the
decision.

| Crash point for two tables | Result on reopen |
| --- | --- |
| After the first prepare | No decision exists. Neither change takes effect. |
| After both prepares, before the decision | Both prepares remain conditional. Neither change takes effect. |
| After the durable decision, before the reply | Recovery commits both changes. The client may have received an error. |

A standalone transaction log can use compact publication for eligible
participants. Checkpoint groups retain a separate recovery boundary.
[Large transactions](transactions.md#large-transactions) can use
`app.vdb.txstage` as redo. Reopen completes a committed stage before
serving requests.

RF3 configurations with fixed-capacity journals and decision logs use
portable allocation on macOS and Linux. Reopen validates the reservation
without rewriting it. Linux also supports [strict private allocation](../internal/storeio/strict_allocation_linux.go).
A WAL-backed group can use the replicated log for recovery.

## Low-level `store/durable` modes

The storage API separates reader visibility from durable acknowledgement.
These options apply to [`store/durable`](../store/durable/store_file_options.go).

| `Durability` | Successful mutation return | Durable acknowledgement |
| --- | --- | --- |
| `DurabilitySync` (default) | After persistence and publication | On success |
| `DurabilityBufferedVisible` | After publication in memory | After a successful `Flush` or completed successful `Close` |
| `DurabilityBufferedVisible` with `RecoveryJournal` | After synchronous redo protects the write | On success |
| `DurabilityAsyncVisible` | After bounded queue admission and publication | After a successful `Flush` covering the generation |

Buffered writes can perform I/O to initialize files or metadata.
Asynchronous writes use a background committer. A full queue or a page
cache waiting for persistence can stall the producer.

Group commit can persist several generations with one barrier. The table
queues pending roots in publication order. It retains the newest root
covered by the barrier and drops queue references to earlier roots.
Existing snapshots retain their own references. A later barrier cannot
move a journal-backed reader back to an older checkpoint.

### I/O and barrier options

| Option | Behavior |
| --- | --- |
| `BackendAuto` | Default backend selection. `BackendPortable` selects portable I/O. `BackendIOUring` requires Linux and a usable io_uring backend. |
| `ReadBuffered` and `WriteBuffered` | Default read and write modes. `DirectTry` variants permit fallback. `DirectRequire` variants require direct I/O. |
| `CheckpointPowerSafe` | Default barrier strength. Requests the strongest platform barrier, including `F_FULLFSYNC` on Darwin. |
| `CheckpointFilesystem` | Ordinary filesystem sync. Restricted to `DurabilityBufferedVisible`, `BackendPortable` and `WriteBuffered`. Volatile device caches can lose data on power failure. |

### Flush and close

- `Table.Flush` waits for the generation visible when it samples the
  table. A concurrent writer can publish a later generation before the
  call returns.
- `Database.Flush` visits tables in turn. Use a transaction or snapshot
  for a consistent view across tables.
- `Close` stops admission, persists outstanding work as required and
  releases locks. A reader, cache or unlock error can interrupt cleanup.
  If `CloseCompleted()` is false, release outstanding readers, resolve
  the cause and retry. After completion, repeated calls return the same
  terminal result. See [file ownership](../store/durable/OWNERSHIP.md).

## Replicated checkpoints

RF3 persists commands by [Raft consensus](design/replication.md).
Replicas apply committed changes in memory. A group certificate
(`checkpoint.vgc`) or exact-root vector (`checkpoint.roots`) selects
the durable starting point. Recovery replays later committed entries.

### Root selection and retention

The [exact-root reader](../store/durable/checkpoint_group_root_vector.go)
validates two banks independently.

- A torn bank leaves the surviving bank authoritative for page retention.
- With two valid banks, the reader checks membership and consecutive
  publication numbers before choosing the newer checkpoint.
- Retention covers the oldest generation and largest file extent needed
  by either selectable bank. Convergence requires both banks to agree
  on the logical checkpoint and every member root.

After a WAL-backed checkpoint or tail reclamation, the group reads the
selected checkpoint back. It compares the result with the published
roots before releasing old pages. If only an older checkpoint is valid,
the group stops.

`ExactRootVectorCheckpoint.Read` returns an independent copy. `ReadInto`
reuses an `ExactRootVectorScratch`. Its member and floor slices remain
valid until the next use of that scratch. Give each concurrent reader a
separate scratch object.

### Replicated reads

An ordinary read can observe an applied change without forcing a sync.
A scan or snapshot can materialize deferred changes into pages. Those
pages can reach the file before a durable root references them.
Recovery from the certified checkpoint can reuse that space.

A read that materializes pages can consume a committer slot.
Exhausted slots, dirty pages or retired extents can cause
`ErrCheckpointGroupPressure`. A group-aware reader checkpoints the group
once and retries. A snapshot takes every member's writer lock and can
wait for a checkpoint. Point reads avoid that group-wide lock.

The state machine certifies the visible state at group open and first
publication. Matching versions allow it to skip a redundant certificate.
Artifact exports and bundle snapshot bases checkpoint the group before
reading the files.

## Snapshot and writer memory

### Snapshot leases

Each durable table supports 1,024 concurrent snapshot leases by default
across all generations. The [lease table](../internal/storeio/generation_leases.go)
allocates one 4 KiB block of 32 slots initially. It allocates additional
blocks on demand. A new snapshot fails when all slots are in use.
Close snapshots promptly to release slots and permit page reclamation.

A snapshot can retain an earlier physical root after publication of a
later generation. Each [publication record](../store/durable/store_file_durability.go)
contains the root, file bounds and free-log head. The writer allocates
these pointer-free records in groups of 58. Published records are
immutable.

### Logical publication

Eligible synchronous row writes can share one physical root while the
in-memory overlay holds pending changes. After journal sync, the writer
publishes the generation and row-count delta in
[one atomic word](../store/durable/store_file_logical_cut.go). The delta
is relative to the physical root. Replacing a newly inserted row
preserves the original increment.

This path supports point writes and single-table batches on eligible
row tables with or without a schema. A snapshot can fold pending changes
into a new physical root. Existing readers retain their original view.
An indexed batch that fits a single leaf split can publish the pending
rows and new layout together without an intermediate root sync.

Sealed journals, opaque values and columnar tables use physical
publication. A full overlay or an unrepresentable generation or delta
also requires physical publication. Changes spanning several leaves
can require a checkpoint.

### Exact-index updates

The [exact-index overlay](../store/durable/store_file_primary_exact_epoch.go)
stores generation-stamped postings and row-slot liveness records over
the checkpointed index. A reader selects the newest record visible to
its snapshot. A rewrite that reassigns row slots invalidates older
postings for those slots. Checkpoint construction includes records
about to be published.

The [write window](../store/durable/store_file_primary_exact_window.go)
uses pointer-free chunks and 32-bit handles. The first chunks hold 512
entries each. Further allocations leave published records in place.
A lookup compares the index ID and term bytes to resolve hash collisions.
The table's `ResidentBytes` setting bounds window growth. Recycled
windows retain a bounded set of buffers.

### Writer buffers

Each durable table reserves space for extent tracking, free-space
metadata and temporary writer buffers. Linux and macOS back the pages
as the writer touches them. A free-space fold stages one rebuilt page
at a time. Closing the table releases the block after readers and I/O
drain.

| `Table.Stats()` field | Capacity measured |
| --- | --- |
| `WriterScratchCapacityBytes` | Fixed writer buffers including alignment padding |
| `WriterScratchExternalBytes` | Portion outside the Go heap |
| `FreeScratchCapacityBytes` | Separate, dynamically allocated free-space fold workspace |

Use process RSS to measure resident memory. Capacity counters include
reserved space that may have no resident pages.

### Write batches

A [write batch](../store/durable/store_file_batch.go) copies keys and
values into its own storage. It checks up to eight keys by direct
comparison. Larger batches index copied bytes by entry number. A hash
match still requires full key comparison.

The last mutation of a key wins within a batch. Journal replay rejects
duplicate keys in a persisted batch. `BatchDocumentsHint` controls the
initial reservation only.

A transaction log can retain a small workspace across garbage
collections. It detaches table references before reuse. Larger batches
and concurrent callers can borrow reclaimable storage.

### Page-cache pressure

The resident budget covers page data. Frame records, dirty tracking,
lookups and the [free-space directory](../internal/storeio/page_cache_blocks.go)
use additional memory. The directory uses one run-length byte and two
links per slot. This costs 5 bytes per slot through 65,535 slots and
9 bytes per slot for larger caches.

A page stays pinned until its generation is durable. A writer that
cannot place a page first waits for generations already submitted to
the committer and retries once. Buffered and journal-backed paths
checkpoint pending changes.

A 64 KiB extent requires one contiguous run inside a `MaxPageSize`
zone. Two zones with 32 KiB free each cannot hold that extent.
The allocator places single-unit dirty pages in already dirty zones
first.

Before extending a buffered window, the engine reserves space for the
write and its checkpoint copy. The original pages remain dirty through
publication. The estimate uses one clean zone per extent. Single-unit
value and free-log pages can share zones.

- A shortage of clean zones triggers a checkpoint. A member awaiting
  certification reports pressure to the group.
- Pending row changes use the same check. A fold can flush previous
  versions and retry once. Columnar import halves a chunk that cannot fit.
- For `no clean unpinned Store page-cache extent is available`, compare
  clean zones with the transaction's page requirements. Inspect active
  leases and pages awaiting checkpoint. Release old snapshots before
  increasing `ResidentBytes`. Long-lived readers can also exhaust the
  separate retirement limit of 65,536 extents by default.

## Storage benchmarks

Measure physical publication from the repository root with Go 1.27.

```sh
go test ./store/durable -run '^$' -bench '^BenchmarkFilePublication$' -benchmem
```

Read bytes and allocations together. Per-operation rounding can hide
occasional allocations. Use `bytes/batch` and `allocs/batch` where
available.

| Benchmark in `store/durable` | Measurement |
| --- | --- |
| [`BenchmarkSyncCutInsert` and `BenchmarkSyncCutBatch`](../store/durable/store_file_sync_cut_test.go) | Short insert bursts and two replacements per sync with a reusable private batch handle. Public callback handles have separate costs. |
| [`BenchmarkSchemalessSyncCutInsert`](../store/durable/store_file_sync_cut_test.go) | Warm schemaless writes with `-benchtime=32x` |
| [`BenchmarkIndexedSyncCutInsert`](../store/durable/store_file_indexed_cut_test.go) | Same input with a non-unique index on `tag`. Compare `-benchtime=128x` and `-benchtime=512x` to include leaf splits in the longer run. |
| [`BenchmarkSyncCutTxn`](../store/durable/store_database_sync_cut_test.go) | Two table replacements per transaction |
| [`BenchmarkFileStorePutDurabilitySync`](../store/durable/store_file_write_bench_test.go) | Synchronous write latency including worker startup and buffer growth |
| [`BenchmarkIdleColumnarTables`](../store/durable/store_file_columnar_batch_test.go) | Live heap, RSS growth and writer reservation per table across 32 open tables. Run in a fresh Linux process with `-benchtime=1x`. |
| [`BenchmarkWriteBatchKeys`](../store/durable/store_file_batch_index_test.go) | Key staging cost isolated from journal sync |

## Source map

| Mechanism | Implementation | Evidence |
| --- | --- | --- |
| Write barriers | [Options](../store/durable/store_file_options.go) and [durability](../store/durable/store_file_durability.go) | [Journal crash tests](../store/durable/store_file_journal_crash_test.go) |
| Cross-table decisions | [Decision log](../store/durable/store_database_txn.go) | [Cross-table crash tests](../store/durable/store_database_txn_crash_test.go) |
| Page placement | [Dirty zones](../internal/storeio/page_cache_dirty_zones.go) and [fold placement](../store/durable/store_file_fold_placement.go) | [Placement tests](../store/durable/store_file_fold_placement_test.go) |
| Replicated read visibility | [Checkpoint groups](../store/durable/checkpoint_group.go) | [Crash tests](../store/durable/checkpoint_group_read_fence_crash_test.go) and [uncertified reads](../store/durable/checkpoint_group_uncertified_read_test.go) |
