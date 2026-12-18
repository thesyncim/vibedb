# What survives a crash?

[Documentation](README.md) · [Transactions](transactions.md) · [On-disk format](format.md)

With `vibedb.Open("app.vdb")`, a successful commit has crossed a
synchronous durability boundary. A reader can see the new rows while
the primary file still holds the previous checkpoint. Recovery finds
the missing changes in the journal. Keep the catalog, table directory,
[.jobs file](format.md#sql-catalog-and-job-journal) and redo journals together.

With `vibedb.OpenMemory()`, closing the session or losing the process
loses the database. [Save a snapshot](operations/embedded-backup.md)
to keep a copy.

## Write lanes and recovery journals

Consider a transfer between two tables. Each table first records its
part of the transfer as a conditional prepare. Once both prepares are
durable, the database records a decision in `txn.vtm`.

| Crash point | Result on reopen |
| --- | --- |
| After the debit prepare, before the credit prepare | No commit decision. Neither change takes effect. |
| After both prepares, before any decision | Both prepares are still conditional. Neither change takes effect. |
| After the decision becomes durable, before the reply | Recovery commits both. The client may have seen an error. |

A commit too large for one batch per table goes through
`app.vdb.txstage` instead. Once that file's commit record is durable,
reopen finishes copying it into the tables before serving anything. See
[large transactions](transactions.md#large-transactions).

Give each transfer a stable application ID. If the reply goes missing,
look up that ID before retrying. Repeating the debit blindly risks
applying it twice. See the [decision format](format.md#resolve-a-cross-table-decision).

### How one table recovers

1. A synchronous journal write records the mutation and syncs its redo
   before reporting success. A write that needs a direct checkpoint
   instead persists the new pages and publishes an alternate root.
2. Readers use the visible table pages. The journal lives in a separate
   file so its sync can avoid flushing unrelated checkpoint writes.
3. A checkpoint folds pending changes into the primary, publishes its
   root and recycles the covered journal space.
4. After a crash, open checks the store and journal identities. It
   replays the contiguous valid records beyond the selected checkpoint,
   resolves conditional changes against the decision log, checkpoints
   the result and recycles the journal.

If a required journal is missing or belongs to another table, open
fails. Never create an empty replacement. The alternating headers
protect against a torn recycle. Adaptive journals start small and grow
as records require more space.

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
