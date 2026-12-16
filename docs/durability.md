# Durability and recovery

[Documentation](README.md) / [Design](design/README.md) · [Stability](status.md)

A reader can see a buffered write that would disappear after a crash.
A durable write can survive a crash even while the primary file still
contains the previous value. The journal bridges that gap.

Use the default profile if the caller needs to rely on a successful
return. With buffered writes, decide where the application can afford
to lose recent work and call `Flush` at that boundary. Check the error
before reporting success.

## Facade profiles

These profiles belong to [document collections](api/native.md). The root SQL API offers a private memory database or a synchronous file catalog.

| Profile | Visible when | Success guarantees | Persistence action |
| --- | --- | --- | --- |
| `Durable` (default) | After power-safe journal sync | Recoverable before visibility | `Flush` folds/recycles as needed |
| `Buffered` | After bounded memory admission | Volatile until `Flush`/`Close` | `Flush` or `Close` persists cut |
| `Memory` | After heap publication | Process memory only | `Flush` is a no-op |

## Write lanes and recovery journals

- **Synchronous (`DurabilitySync`):** Append checksummed redo record to
  `.rjournal` → power-safe sync → apply & publish → acknowledge. A later
  checkpoint folds pages into the primary `.vjc` and recycles the journal.
- **Buffered (`DurabilityBufferedVisible`):** Volatile until `Flush`/`Close`
  (lazy file/journal setup may still do metadata I/O). Low-level
  `Options.RecoveryJournal` upgrades acknowledgement to sync redo before
  returning (durability-before-success).
- **Async (`DurabilityAsyncVisible`):** Low-level bounded queue with background
  committer; `Flush` waits for the sampled generation. A writer that outruns
  the committer waits for it at two bounds: the commit queue, and the page
  cache (below).
- **Recovery journal (`.rjournal`) & LZ4 overflow compression:** `.rjournal` is
  cross-bound by identity to its primary root with alternating headers,
  checksummed records, and adaptive growable sizing (`internal/storeio`) to
  avoid unnecessary preallocation on small tables while scaling for large
  batches. Large document overflow pages use transparent LZ4 compression
  (`internal/storeio/overflow_page.go`) when compression shrinks the extent.
  Missing journal or identity mismatch fails closed. Recovery replays
  contiguous valid records, checkpoints, then recycles. Always keep primary +
  `.rjournal` + `txn.vtm` together.
- **Fixed-capacity RF3 sidecars:** RF3 journals and `txn.vtm` use portable
  fixed-capacity allocation on macOS and Linux (validated at reopen without
  rewriting). Strict private physical allocation is opt-in on Linux
  ([strict allocation](../internal/storeio/strict_allocation_linux.go)).

## Low-level `store/durable` modes

| Setting | Default | Alternatives |
| --- | --- | --- |
| `Backend` | `BackendAuto` | `BackendPortable`, Linux `BackendIOUring` |
| `ReadMode` / `WriteMode` | `ReadBuffered` / `WriteBuffered` | `*DirectTry`, `*DirectRequire` |
| `Durability` | `DurabilitySync` | `DurabilityAsyncVisible`, `DurabilityBufferedVisible` |
| `CheckpointStrength` | `CheckpointPowerSafe` | `CheckpointFilesystem` (portable buffered-only) |

## Flush, close, and crash boundaries

- `Collection.Flush` persists the current visible generation. `Database.Flush`
  walks collections sequentially (not a cross-collection cut).
- `Close` stops admission, persists as required, and releases locks.
  `CloseCompleted()` stays false while teardown returned a retryable reader,
  cache, or writer-unlock error; retry `Close` until it reports true. After
  that, `Close` returns the same terminal error.
- **Poison & unknown outcomes:** An append/sync error or
  `ErrCommitOutcomeUnknown` poisons writers. Stop writing, close, reopen the
  complete directory, and reconcile by application identity.
- **Long-lived snapshots:** Holding durable snapshots pins retired extents
  (up to `MaxRetiredExtents`, default 65,536) and causes bounded write
  refusals until closed.
- **Reads in a replicated checkpoint group:** Replicated apply publishes each
  transaction in memory. The group certificate (`checkpoint.vgc`) or
  exact-root vector (`checkpoint.roots`) records the cut that recovery
  reopens, and the Raft log replays everything after it. A read never
  advances that cut. Snapshot cuts and current scans fold a member's deferred
  lanes in memory: the fold syncs nothing and publishes no root, so a read
  after a write issues no sync. The fold may append pages to the member file;
  no durable root references them, and recovery from the certified cut
  returns them to the free set. Each fold occupies one entry of a fixed
  committer. When uncertified folds fill it, or dirty pages or retired
  extents run out, the fold surfaces `ErrCheckpointGroupPressure` and the
  group-aware read checkpoints the whole group once before it retries. A
  snapshot cut takes every member writer, so it waits for a member checkpoint
  already holding that writer; point reads do not. Because no read certifies,
  the callers that need the durable cut to equal the visible cut ask for it.
  The replicated state machine certifies when it opens over a group and when
  it publishes its first state; both do nothing when the certificate already
  names the visible cut. Every consumer that exports member files under a
  manifest (artifact cuts and the bundle snapshot base) checkpoints the group
  first, which also folds the member files to that cut.
- **Page-cache pressure:** A written page stays pinned in the collection page
  cache (`ResidentBytes`) until its generation is durable. A transaction that
  finds no room for its next page first waits for every generation the
  committer has already been handed, then retries once, so a slow device
  delays the write instead of failing it. The buffered and journal-backed
  lanes persist only at a checkpoint and never wait here; their pressure is
  resolved by the collection's checkpoint. Those lanes keep every buffered
  leaf and out-of-line value page dirty until a checkpoint copies it, and the
  originals stay dirty until that copy publishes, so admission is by
  placement, not bytes: an extent occupies one run inside a `MaxPageSize`
  zone, and free bytes scattered across zones do not add up to room for a
  large extent. A single-quantum dirty page takes a slot in a zone that
  already holds dirty frames before it takes a zone of its own. Before a
  write adds to the buffered window, the collection checks that the zones
  holding no dirty frame cover the write and the fold after it: one zone per
  extent, except value and free-log pages of one quantum, which share zones.
  If they do not, it checkpoints the window first through the same path as
  its other pressure checkpoints, so a checkpoint-group member whose group
  has not certified its visible transactions returns
  `ErrCheckpointGroupPressure` to the group instead. The row overlay grows on
  top of a pending window under the same check, a fold that meets published
  but unflushed cuts flushes them and retries once, and a columnar import
  halves a chunk the cache cannot place. The refusal that remains, `no clean unpinned Store page-cache extent is
  available`, means the transaction's own pages, open leases, and frames
  awaiting a checkpoint leave no contiguous run; it reports how many zones are
  free of dirty frames, each of those shares, and the free bytes.
- **Platform barriers:** "Power-safe" uses the strongest barrier exposed by the
  OS (including Darwin full-sync); it cannot certify disk firmware, volatile
  controller caches, or hypervisors.

## Operator rules

- Close the database before copying a directory; never copy or modify live
  files behind the writer lock.
- Run offline `Verify`/`Salvage` only on a quiescent file or consistent copy.
- Replicated RF3 nodes add a node descriptor catalog and segmented shared Raft
  log; see [replication](design/replication.md) and [on-disk format](format.md#recovery-unit).

## Source map

- Profiles & modes: [vibedb.go](../documents/vibedb.go), [store/durable/store_file_options.go](../store/durable/store_file_options.go), [store_file_durability.go](../store/durable/store_file_durability.go)
- Page-cache admission: [internal/storeio/write_transaction.go](../internal/storeio/write_transaction.go), [page_cache.go](../internal/storeio/page_cache.go), [write_transaction_dirty_fence_test.go](../internal/storeio/write_transaction_dirty_fence_test.go), [page_cache_dirty_zones.go](../internal/storeio/page_cache_dirty_zones.go), [page_cache_dirty_zones_test.go](../internal/storeio/page_cache_dirty_zones_test.go), [store/durable/store_file_fold_placement.go](../store/durable/store_file_fold_placement.go), [store_file_fold_placement_test.go](../store/durable/store_file_fold_placement_test.go)
- Journal, lifecycle & crash tests: [store/durable/store_file_journal.go](../store/durable/store_file_journal.go), [store_file_lifecycle.go](../store/durable/store_file_lifecycle.go), [store_file_journal_crash_test.go](../store/durable/store_file_journal_crash_test.go)
- Checkpoint-group reads: [store/durable/checkpoint_group.go](../store/durable/checkpoint_group.go) (`checkpointGroupPhysicalFence`), [store_file_scan.go](../store/durable/store_file_scan.go), [checkpoint_group_read_fence_test.go](../store/durable/checkpoint_group_read_fence_test.go), [checkpoint_group_read_fence_crash_test.go](../store/durable/checkpoint_group_read_fence_crash_test.go), [checkpoint_group_uncertified_read_test.go](../store/durable/checkpoint_group_uncertified_read_test.go)
