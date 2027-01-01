# Durability and crash recovery

[VibeDB](../README.md) / [Documentation](README.md) / Durability

A successful file-backed SQL commit survives process failure, while
protection against power loss requires the storage device, controller,
and hypervisor to honor the requested sync barriers. A lost reply
always leaves the commit outcome uncertain.

| Deployment | Acknowledgement boundary | Restart behavior |
| --- | --- | --- |
| `vibedb.OpenMemory()` | Publication in RAM | Data is volatile; [save a snapshot](operations/embedded-backup.md) to retain a copy. |
| `vibedb.Open("app.vdb")` | Synchronous redo or checkpoint, with a durable decision for coordinated writes | `Open` resolves pending decisions and replays committed changes. |
| RF3 cluster | A majority of each participating Raft group persists its commands. | Each node restores certified checkpoints and replays later committed entries from the write-ahead log (WAL). |

[Operator rules](#operator-rules) · [Local recovery](#journal-and-checkpoint-recovery) · [Cross-table decisions](#cross-table-commit) · [Storage API modes](#low-level-storedurable-modes) · [RF3 checkpoints](#replicated-checkpoints)

## Operator rules

1. **Stop writes** immediately on a journal append error, sync
   failure, or `ErrCommitOutcomeUnknown`, since the operation may
   already be durable.
2. Close all readers and the database, preserving the
   [complete recovery unit](format.md#recovery-unit); never edit or
   copy individual live files behind the writer lock.
3. Reopen the complete database and
   [reconcile by application ID](transactions.md#commit-and-retry)
   before retrying. If open fails, keep the originals intact and run
   [offline verification](operations/verification.md) on a quiescent
   copy before considering salvage.
4. For a replicated node, follow [node recovery](operations/node-failure.md),
   which requires the Raft log and node state rather than a local
   table file alone.

## Journal and checkpoint recovery

A file catalog maps each table to a primary file of checksummed pages
paired with a separate redo journal. On the synchronous journal path,
redo makes each change durable before it becomes visible to readers.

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

1. **Commit.** The writer appends and syncs redo before reporting
   success; alternatively, a direct checkpoint writes new pages and
   publishes the alternate root.
2. **Read.** Readers access the currently visible table generation,
   allowing a journal sync to complete independently of pending
   checkpoint I/O.
3. **Checkpoint.** The writer incorporates pending changes into the
   primary file and publishes the new root before recycling covered
   journal space.
4. **Recover.** `Open` validates each journal against the selected
   table root, replays the contiguous valid prefix after the
   checkpoint, resolves conditional records through the decision log,
   and checkpoints the result before recycling the journal.

The [recovery journal](format.md#recovery-journal) alternates between
two header slots so a torn header during recycling leaves the prior
copy intact, and adaptive journals grow automatically as records
consume space.

| Condition | Recovery action |
| --- | --- |
| Torn final append or invalid record checksum | Stop replay at the end of the contiguous valid prefix. |
| Checksum-valid record with an unknown kind or invalid structure | Fail recovery. |
| Missing required journal or mismatched table identity | Refuse to open the table. **Never create an empty replacement.** |

Keep the catalog, table directory,
[job journal](format.md#sql-catalog-and-job-journal), writer lock
file, required redo journals, `txn.vtm`, and any `.txstage` file
together; use the [embedded backup procedure](operations/embedded-backup.md)
to capture a complete copy.

## Recovery after an unclean shutdown

In a fresh [Go module with VibeDB installed](getting-started.md#1-create-a-go-module),
save this program as `main.go`. On each run it counts existing rows,
commits one insert, and calls `os.Exit(1)` to skip `Close`:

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

Run `go run .` three times from the same directory (exit status 1 is
intentional):

```text
committed sale 1 and crashing without Close
committed sale 2 and crashing without Close
committed sale 3 and crashing without Close
```

Each subsequent open recovers the previous insert; in the recorded
run, only the redo journal changed during the second and third
inserts. Note that this example exercises process failure only—power-loss
durability also requires verifying storage barriers.

## Cross-table commit

Each participating table first syncs a conditional prepare record into
its own journal. Once every prepare is durable, the database records a
single [decision in `txn.vtm`](format.md#resolve-a-cross-table-decision)
that commits the transaction, and publication follows that decision.

| Crash point for two tables | Result on reopen |
| --- | --- |
| After the first prepare | No decision exists; neither change takes effect. |
| After both prepares, before the decision | Both prepares remain conditional; neither change takes effect. |
| After the durable decision, before the reply | Recovery commits both changes, even though the client may have received an error. |

A standalone transaction log can use compact publication for eligible
participants, whereas checkpoint groups keep a separate recovery
boundary. [Large transactions](transactions.md#large-transactions) can
use `app.vdb.txstage` as redo, and reopen finishes applying any
committed stage before serving requests.

RF3 configurations with fixed-capacity journals and decision logs use
portable allocation on macOS and Linux, validating the reservation on
reopen without rewriting it; Linux also supports
[strict private allocation](../pkg/storeio/strict_allocation_linux.go).
A WAL-backed group can recover directly from the replicated log.

## Low-level `store/durable` modes

The storage API separates reader visibility from durable
acknowledgement using the options in
[`store/durable`](../store/durable/store_file_options.go):

| `Durability` | Successful mutation return | Durable acknowledgement |
| --- | --- | --- |
| `DurabilitySync` (default) | After persistence and publication | On success |
| `DurabilityBufferedVisible` | After publication in memory | After a successful `Flush` or completed successful `Close` |
| `DurabilityBufferedVisible` with `RecoveryJournal` | After synchronous redo protects the write | On success |
| `DurabilityAsyncVisible` | After bounded queue admission and publication | After a successful `Flush` covering the generation |

Buffered writes may still perform I/O to initialize files or metadata.
Asynchronous writes rely on a background committer, so a full queue or
a page cache waiting on persistence can stall the producer.

Group commit can persist multiple generations under one barrier by
queuing pending roots in publication order, retaining the newest root
covered by the barrier, and dropping queue references to earlier roots
(existing snapshots keep their own references). A later barrier never
moves a journal-backed reader back to an older checkpoint.

### Queued integer updates

A table queues contended single-key and batch field updates in FIFO order.
Each caller checks out one submission from the table's VibeMem scratch
storage. It copies eligible keys into that submission before enqueueing.
The queue borrows fixed addresses until the leader finishes or aborts the
last request. A batch can cross a writer-group boundary. The same channel
transfers leadership to its caller and signals completion after the last
result. A caller reads the results, drops error and owner references, then
returns the submission. A caller rejected during shutdown returns it
without waiting.

The table retains at most 64 idle submissions. A new concurrency high
water mark, a wider batch or a larger queue can require storage. Each
submission holds at most 256 requests. Wider batches take the direct
writer path. Shutdown stops admission before draining the last leader.
The idle storage becomes collectible with the detached combiner after
the last caller returns.

### I/O and barrier options

| Option | Behavior |
| --- | --- |
| `BackendAuto` | Default backend selection. `BackendPortable` selects portable I/O. `BackendIOUring` requires Linux and a usable io_uring backend. |
| `ReadBuffered` and `WriteBuffered` | Default read and write modes. `DirectTry` variants permit fallback. `DirectRequire` variants require direct I/O. |
| `CheckpointPowerSafe` | Default barrier strength. Requests the strongest platform barrier, including `F_FULLFSYNC` on Darwin. |
| `CheckpointFilesystem` | Ordinary filesystem sync. Restricted to `DurabilityBufferedVisible`, `BackendPortable` and `WriteBuffered`. Volatile device caches can lose data on power failure. |

### Flush and close

- `Table.Flush` waits for the generation visible when it samples the
  table; a concurrent writer may publish a newer generation before the
  call returns.
- `Database.Flush` visits tables sequentially, so use a transaction or
  snapshot when a consistent view across tables is required.
- `Close` stops admission, persists outstanding work as needed, and
  releases locks. If a reader, cache, or unlock error interrupts
  cleanup and `CloseCompleted()` returns false, release outstanding
  readers, resolve the cause, and retry; once complete, repeated calls
  return the same terminal result. See
  [file ownership](../store/durable/OWNERSHIP.md).

## Replicated checkpoints

RF3 persists commands via [Raft consensus](design/replication.md) and
applies committed changes in memory. An exact-root vector
(`checkpoint.roots`) defines the durable starting point from which
recovery replays later committed entries.

### Root selection and retention

The [exact-root reader](../store/durable/checkpoint_group_root_vector.go)
validates two banks independently:

- A torn bank leaves the surviving bank authoritative for page
  retention.
- When both banks are valid, the reader verifies membership and
  consecutive publication numbers before choosing the newer
  checkpoint.
- Retention covers the oldest generation and largest file extent
  referenced by either selectable bank, and convergence requires both
  banks to agree on the logical checkpoint and every member root.

After a WAL-backed checkpoint or tail reclamation, the group reads the
selected checkpoint back and compares it against the published roots
before releasing old pages; if only an older checkpoint is valid, the
group halts.

`ExactRootVectorCheckpoint.Read` returns an independent copy, whereas
`ReadInto` reuses an `ExactRootVectorScratch` whose member and floor
slices remain valid only until that scratch is next used. Give each
concurrent reader its own scratch object.

### Replicated reads

An ordinary read can observe an applied change without forcing a sync.
A scan or snapshot can materialize deferred changes into pages that
reach the file before a durable root references them, and recovery
from the certified checkpoint can reuse that space.

Because a read that materializes pages can consume a committer slot,
exhausted slots, dirty pages, or retired extents can trigger
`ErrCheckpointGroupPressure`; a group-aware reader checkpoints the
group once and retries. Snapshots acquire every member's writer lock
and can wait for a checkpoint, whereas point reads avoid that
group-wide lock.

The state machine certifies visible state at group open and first
publication, skipping redundant certificates when versions match.
Artifact exports and bundle snapshot bases checkpoint the group before
reading the files.

## Snapshot and writer memory

### Snapshot leases

Each durable table permits 1,024 concurrent snapshot leases across all
generations by default. The
[lease table](../pkg/storeio/generation_leases.go) starts with
one 4 KiB block of 32 slots and allocates additional blocks on demand;
new snapshots fail once all slots are occupied, so close snapshots
promptly to free slots and allow page reclamation.

After a later generation is published, a snapshot can keep an earlier
physical root alive through its
[publication record](../store/durable/store_file_durability.go), which
stores the root, file bounds, and free-log head. The record stays immutable
for the lifetime of every reader.

Synchronous tables reserve three records at open. Full single-table
checkpoints on the packed row path and synchronous columnar publications
can reuse a displaced record. The writer holds the snapshot gate, direct
reader fence and visibility mutex. It excludes the current, visible,
durable and checkpoint roots, queued durability callbacks and generations
pinned by VibeMem leases or direct readers. A direct reader first claims
a conservative epoch, then samples the root and records the physical
generation whose pages it uses. Until that sample finishes the writer
cannot reuse any record.

When no record is safe, the writer uses a fresh immutable record from a
58-entry slab. Partial folds, grouped commits, online compaction and
asynchronous publication also retain immutable records. Page reclamation
continues to honor the oldest physical generation across all readers.

### Logical publication

Eligible synchronous row writes can share a single physical root while
pending changes reside in an in-memory overlay. After syncing the
journal, the writer publishes both the generation and the row-count
delta (relative to that physical root) in
[one atomic word](../store/durable/store_file_logical_cut.go), so
replacing a newly inserted row preserves the original increment.

This path covers point writes and single-table batches on eligible row
tables with or without a schema. A snapshot can fold pending changes
into a new physical root while existing readers keep their original
view, and an indexed batch that fits within a single leaf split can
publish the pending rows and updated layout together without an
intermediate root sync.

Sealed journals, opaque values, and columnar tables require physical
publication, as do a full overlay or an unrepresentable generation or
delta. Changes spanning multiple leaves may also require a checkpoint.

### Exact-index updates

The
[exact-index overlay](../store/durable/store_file_primary_exact_epoch.go)
stores generation-stamped postings and row-slot liveness records over
the checkpointed index. Readers pick the newest record visible to
their snapshot, and a rewrite that reassigns row slots invalidates
older postings for those slots; checkpoint construction includes
records about to be published.

The
[write window](../store/durable/store_file_primary_exact_window.go)
uses pointer-free chunks with 32-bit handles: initial chunks hold 512
entries each, and subsequent allocations leave published records in
place. Lookups compare the index ID and term bytes to resolve hash
collisions. The table's `ResidentBytes` setting bounds window growth,
and recycled windows keep a bounded pool of buffers.

### Writer buffers

The packed journal starts with a private 4 KiB buffer for headers and
direct record writes. Sector-aligned journals start with a header-sized
buffer. An encode borrows only its output span until the file write
returns. Coalesced writes and compression input have separate storage.
Larger records can grow these buffers. Shrinking an adaptive journal
discards direct and compression scratch larger than the greater of the
new capacity and 64 KiB. Closing drops both buffers.

A serial compact checkpoint uses the writer's existing stripe view. It
copies the staged image and any needed key before clearing the builder's
borrowed references and releasing the page, including on failure.
Parallel folds assign the first leaves by position so each worker can
reuse the same builder. Helpers share the remaining work. A new builder
plans its first leaf in full. Later folds can preserve the stored codecs
between periodic searches. During a search, a replacement-only merge
can borrow the unchanged key stream until encoding finishes. Replacing
every row also avoids decoding the old columns for their spellings.

The page cache reserves 16 parsed stripe headers per 256-frame metadata
block. A collision replaces only cached geometry. The frame number, epoch
and page identity must still match. Returned views borrow bytes from the
caller's live page lease. The header cache retains no page pointers.

VibeMem protects the leased page with a slot owned by the cache or,
when all its probes miss, the frame's atomic pin counter. A failed
identity check drops the pin immediately. A successful read holds it
through the last use of the payload and all derived views. Collection
neither releases a pin nor requires a pool refill on the next read.

Each durable table reserves memory for extent tracking, free-space
metadata, and temporary writer buffers, which Linux and macOS back
with physical pages on first touch. A free-space fold stages one
rebuilt page at a time, and closing the table releases the block after
readers and I/O drain.

| `Table.Stats()` field | Capacity measured |
| --- | --- |
| `WriterScratchCapacityBytes` | Fixed writer buffers including alignment padding |
| `WriterScratchExternalBytes` | Portion outside the Go heap |
| `FreeScratchCapacityBytes` | Separate, dynamically allocated free-space fold workspace |

Use process RSS to measure resident memory, since capacity counters
include reserved regions that may not yet be backed by physical pages.

### Write batches

A [write batch](../store/durable/store_file_batch.go) copies keys and
values into its own storage, comparing up to eight keys directly and
indexing larger batches by entry number (hash matches still perform a
full key comparison). Within a batch, the last mutation for a given key
wins; journal replay rejects duplicate keys in persisted batches.
`BatchDocumentsHint` sets only the initial reservation.

A transaction log can retain a small workspace across garbage
collections after detaching table references, while larger batches and
concurrent callers borrow reclaimable storage.

### Page-cache pressure

The resident budget covers page data; frame records, dirty tracking,
lookups, and the
[free-space directory](https://github.com/thesyncim/vibemem/blob/v0.3.3/pagecache/blocks.go)
require additional memory (one run-length byte and two links per slot,
costing 5 bytes per slot through 65,535 slots and 9 bytes per slot for
larger caches).

A page stays pinned until its generation is durable. When a writer
cannot place a page, it waits for generations already submitted to the
committer and retries once; buffered and journal-backed paths also
checkpoint pending changes.

Because a 64 KiB extent requires one contiguous run inside a
`MaxPageSize` zone, two zones with 32 KiB free each cannot satisfy it.
The allocator places single-unit dirty pages inside already dirty
zones first.

Before extending a buffered window, the engine reserves space for both
the write and its checkpoint copy, since original pages remain dirty
through publication. The estimate assumes one clean zone per extent,
while single-unit value and free-log pages can share zones.

- A shortage of clean zones triggers a checkpoint; a member awaiting
  certification reports pressure back to the group.
- Pending row changes use the same check (a fold can flush prior
  versions and retry once), and columnar import halves any chunk that
  cannot fit.
- On `no clean unpinned Store page-cache extent is available`, compare
  available clean zones with the transaction's page requirements,
  inspect active leases and pages awaiting checkpoint, and release old
  snapshots before raising `ResidentBytes`. Long-lived readers can
  also exhaust the separate retirement limit (65,536 extents by
  default).

## Storage benchmarks

Measure physical publication from the repository root with Go 1.27:

```sh
go test ./store/durable -run '^$' -bench '^BenchmarkFilePublication$' -benchmem
```

Inspect bytes and allocations together, because per-operation rounding
can hide occasional allocations; prefer `bytes/batch` and
`allocs/batch` where available.

| Benchmark in `store/durable` | Measurement |
| --- | --- |
| [`BenchmarkSyncCutInsert` and `BenchmarkSyncCutBatch`](../store/durable/store_file_sync_cut_test.go) | Short insert bursts and two replacements per sync with a reusable private batch handle. Public callback handles have separate costs. |
| [`BenchmarkSchemalessSyncCutInsert`](../store/durable/store_file_sync_cut_test.go) | Warm schemaless writes with `-benchtime=32x` |
| [`BenchmarkIndexedSyncCutInsert`](../store/durable/store_file_indexed_cut_test.go) | Same input with a non-unique index on `tag`. Compare `-benchtime=128x` and `-benchtime=512x` to include leaf splits in the longer run. |
| [`BenchmarkSyncCutTxn`](../store/durable/store_database_sync_cut_test.go) | Two table replacements per transaction |
| [`BenchmarkFileStorePutDurabilitySync`](../store/durable/store_file_write_bench_test.go) | Synchronous write latency including worker startup and buffer growth |
| [`BenchmarkIdleColumnarTables`](../store/durable/store_file_columnar_batch_test.go) | Live heap, RSS growth, and writer reservation per table across 32 open tables. Run in a fresh Linux process with `-benchtime=1x`. |
| [`BenchmarkWriteBatchKeys`](../store/durable/store_file_batch_index_test.go) | Key staging cost isolated from journal sync |

## Source map

| Mechanism | Implementation | Evidence |
| --- | --- | --- |
| Write barriers | [Options](../store/durable/store_file_options.go) and [durability](../store/durable/store_file_durability.go) | [Journal crash tests](../store/durable/store_file_journal_crash_test.go) |
| Cross-table decisions | [Decision log](../store/durable/store_database_txn.go) | [Cross-table crash tests](../store/durable/store_database_txn_crash_test.go) |
| Page placement | [Dirty zones](https://github.com/thesyncim/vibemem/blob/v0.3.3/pagecache/dirty_zones.go) and [fold placement](../store/durable/store_file_fold_placement.go) | [Placement tests](../store/durable/store_file_fold_placement_test.go) |
| Replicated read visibility | [Checkpoint groups](../store/durable/checkpoint_group.go) | [Crash tests](../store/durable/checkpoint_group_read_fence_crash_test.go) and [uncertified reads](../store/durable/checkpoint_group_uncertified_read_test.go) |
