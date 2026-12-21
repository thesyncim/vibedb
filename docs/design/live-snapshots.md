# Save a running database and follow its changes

[Documentation](../README.md) / [Design](README.md) / [Backups and promotion](local-promotion.md)

Use `Save` to make a local clone. If a durable database needs more frequent
recovery points, [follow the journal](#follow-a-durable-database) after the
initial snapshot. Check [capture restrictions](#what-the-copy-contains) first.

## Capture a live session

Import `github.com/thesyncim/vibedb/snapshot`. Finish the transaction and
close all cursors on the session you pass to `Save`. You retain ownership
of that session.

This example saves a version of `orders` and immediately restores it to
a new directory. Use an empty destination path that does not yet exist.

```go
source := snapshot.Source{DB: db, Name: "orders"}
id, err := source.Save(ctx, "/backups/orders")
if err != nil {
    return err
}
return snapshot.Restore("/backups/orders", id, "./clone")
```

Open `./clone/data.vdb` with `vibedb.Open` and verify the schema, key counts
and representative rows. Restore creates a local database even when the
source is remote. Keep another copy of the repository on a separate host.

### Schedule repeated saves

Give `Run` a dedicated session. For a live file catalog open one handle
with `driver.Open` from `github.com/thesyncim/vibedb/sql/driver`. Create
each worker's session with `NewSession(ctx)` on that handle. A second
file open fails, because the first handle holds an exclusive lock on
`<catalog>.lock`.

```go
source := snapshot.Source{
    DB: backupSession, Name: "orders",
    OnError: func(err error) { log.Printf("snapshot attempt failed %v", err) },
}
return source.Run(ctx, "/backups/orders", 5*time.Second, func(id string) {
    log.Printf("published %s", id)
})
```

`Run` executes attempts and callbacks on the calling goroutine. Cancel
its context to stop. For a memory session, call `Save` between
writes instead. One session cannot run application queries during `Run`.

### What the copy contains

| Source | How it captures data | What to check first |
| --- | --- | --- |
| Local file | Copies catalog, jobs, table files, recovery journals, transaction decisions, trigger functions and procedures under catalog and table locks. It hashes, replays and verifies the private copy after releasing locks. | Resolve unfinished jobs. Roles, grants, sequences, an open bulk load and a failed large-transaction commit prevent capture. On filesystems without cloning, writers can pause for a full copy. |
| Memory | Writes primary-key tables into private durable files in bounded batches. | Needs at least one table. Synthetic keys, views, materialized views, sequences and columnar tables are unsupported. |
| Native remote or distributed | Reads declared tables in ordered pages inside one repeatable-read transaction. | Use a transactional gateway with one declared single-column primary key per table, columns of type `TEXT`, `BIGINT`, `BOOLEAN` or `DOUBLE PRECISION`, exact indexes and foreign keys. Generated, identity and serial columns, defaults, checks, triggers, materialized views and columnar tables prevent export. |

A refused capture names the reason and leaves `CURRENT` unchanged:

| Error text | Source refused |
| --- | --- |
| `snapshot requires a standalone catalog without sequences or roles` | A file catalog with sequences, roles, grants or an open bulk load, or a database attached to a cluster. |
| `expected in-memory tables without sequences or views` | A memory session with no tables, or with a sequence or view. |
| `unsupported in-memory snapshot layout for "<table>"` | A memory table with a synthetic key, a materialized view or columnar storage. |
| `unsupported portable schema` | A remote table with no primary key, a composite key, a check, a trigger, a materialized view or columnar storage. |
| `unsupported portable column "<path>"` | A remote column that is generated, identity, serial, has a default, or has a specialised type such as `DATE`, `TIMESTAMP`, `UUID`, `BYTEA`, `NUMERIC` or `VECTOR`. |
| `no visible tables to export` | A remote source with no tables. |
| `unsupported portable type for "<column>"` | A remote column whose values are not text, integers, booleans or numbers. |
| `schema changed during snapshot` | A table declaration on the remote source changed while its rows were being read. Capture again. |
| `unfinished local jobs` | A file catalog with a job that has not succeeded, failed or been cancelled. |
| `vibedb: SQL session already has an active transaction` | The remote session handed to the capture is inside a transaction. The capture opens its own read-only repeatable-read transaction. |

A portable table export omits users, grants, job history, views, sequences
and cluster placement. For a complete cluster recovery, use the
[cluster backup procedure](../operations/backup-restore.md).

Live captures publish a version 2 manifest. A local manifest includes
the recovery journals for that version. `Run` with a non-zero interval
checks a local session for changes first and returns the previous version
when nothing changed. A second `Save` copies and verifies the whole
database again, then lands on the same version when the content is
identical. Memory and portable exports rebuild files and may transfer
entire tables again.

A version mirror sees only completed saves. Multiple updates can arrive
together, and a crash can lose everything since the last save. Use the
journal cursor below if you need more frequent recovery points.

A [live snapshot preserves foreign keys](../../snapshot/live_test.go).
[Direct promotion](local-promotion.md#check-before-you-move) has stricter schema rules.

## Follow a durable database

A cursor starts with a consistent local snapshot. It then copies changes
to a separate journal. An acknowledged write can still be ahead of the
mirror. A slow mirror does not pin the database WAL.

### Publish the journal

Use a dedicated local session and repository. Register the handler on a
trusted HTTPS server with a private bearer token. Start serving before
entering the blocking `Follow` loop.

```go
src := snapshot.Source{DB: backupSession, Name: "orders"}
pub, err := src.OpenCursor(ctx, "/backup/orders")
if err != nil {
    return err
}
defer pub.Close()
mux.Handle("/", pub.Handler(token))
return pub.Follow(ctx, time.Millisecond, nil)
```

### Subscribe from another host

Give each mirror its own directory. On restart use the same path.
`OpenCursor` verifies the saved journal and resumes after its last
complete frame.

```go
src := snapshot.Source{URL: "https://backup.example", Token: token}
mirror, err := src.OpenCursor(ctx, "/mirror/orders")
if err != nil {
    return err
}
defer mirror.Close()
return mirror.Follow(ctx, time.Second, func(pos snapshot.Position) {
    // pos is durable here. Keep this value to restore that exact cut.
})
```

### Pick a restore point

Use `snapshot.ParsePosition` to decode saved positions. Choose the second
argument to `snapshot.Restore` according to what you want to recover.

| Argument | Result |
| --- | --- |
| `pos.String()` | The exact synced position you saved |
| Base snapshot ID | The initial snapshot without later frames |
| `""` | The latest complete local copy |

Retain the manifest, blobs and `<base>.wal` together. History consumes
disk until you remove it. After a torn write, reopen the mirror cursor
to repair the tail before restoring. A checksum failure stops recovery.

### Control lag and memory

The HTTP publisher borrows a 64 KiB block while sending journal bytes.
It returns the block before waiting for another commit. A cold pool can
allocate a block, and slow clients can each hold one during a write.

Use one consumer per cursor. `Position()` reports the last synced point,
starting with the base snapshot. Pick how much to copy at once.

- Call `Next(ctx)` until it returns false to preserve individual restore
  points where the journal supports them.
- Call `CatchUp(ctx)` on a local publisher to put all pending writes at
  the current cut in one frame with one sync. Eight pending updates then
  share one restore point. On an HTTPS mirror the same call downloads a
  finite response and syncs its verified frames together. It preserves
  the publisher’s frame boundaries. Call again for later writes.
- Use `Follow` to drain records continuously. Its interval controls idle
  polling on the publisher and retry delay on the mirror.

The mirror streams one HTTPS response. Without a `Source.Client` the
request times out after one hour. Supply a client with a shorter timeout
to detect silent partitions sooner, and handle transient failures in
`Source.OnError`.
Keep callbacks short. When `Follow` returns, its work has stopped.

A synchronous single-table journal append normally produces one hash-linked
frame. A multi-table frame carries the participating appends and their
decision log together. Several commits can share a frame between observations.
Only synced frames are served. If a batch fails to sync, the cursor keeps
its last durable position and wakes waiting readers. Close and reopen
the cursor so it can verify the WAL before resuming.

When a row or columnar journal grows, `Next` copies the new header slots with the
first unread standalone commit. Later commits keep their own restore
points. A recycled journal has a different history and needs a verified
checkpoint boundary or a new seed. The frame crossing a checkpoint
or split can group multiple commits. After that frame syncs, `Next`
again returns individual standalone commits. The publisher tracks the
source and mirror offsets separately, so only a mirror that needs more
space receives replacement headers. Multi-table decisions and oversized
records can still group writes.

A staged columnar insert may need several journal records. The publisher
copies all its chunks in one cut so a restore never exposes part of the
statement. Once the cursor acknowledges that cut, `Next` can again return
individual columnar commits.

If a `JournalChanges` visitor rejects a frame, the reader restores the
starting position and transaction marker together. Retry the full interval.
Keep visitor effects private until the call succeeds, since earlier rows
can be delivered again.

The cursor keeps positions per table and reuses record buffers. If the
next append would make the group exceed 51,563 sectors of 512 bytes,
the publisher tries to pack completed journal appends in place. It keeps
the whole cut in one frame. A cut can therefore carry more than 25 MiB
of original records across several tables. If packing is insufficient,
the publisher can [stream the cut to the WAL](#oversized-cuts). Recycling,
schema or job changes and a full destination journal can still force a
new base snapshot. Use cursors at both ends. The snapshot CLI and
`Source.Run` mirror base versions only.

### Restart a local publisher

After draining the backlog, call `publisher.Checkpoint(ctx)` and check its
error. It saves the source journal positions and the matching WAL position
in [`.publisher-v1`](../format.md#local-publisher-checkpoint) under the
publisher root. New checkpoints use a compact binary format. Existing JSON
checkpoints remain readable. The publisher reads the retained journal
prefixes while holding the source write gates. Pick a checkpoint interval
that fits your write latency budget. For eligible journals, an explicit
checkpoint also saves a small [retention index](../format.md#publisher-retention-index)
in the source tables directory. The publisher records exact offsets.
The source rounds them down to 64 KiB boundaries so checkpoints in the
same block can reuse the index. Crossing a boundary, rotating a journal
or changing the seed updates the index and syncs its file and directory
after releasing the writer gates. Ordinary commits and `Next` do no extra
sync. `Close` attempts a final checkpoint but does not report errors.
Measure checkpoint latency on the target filesystem with
`go test ./snapshot -run '^$' -bench '^BenchmarkPublisherExplicitCheckpoint$' -benchmem`.
The benchmark advances the WAL between checkpoints and excludes that
write from the timed interval.

On reconnect the publisher checks the checkpoint checksum, the current
snapshot ID, the manifest checksum and the presence of each regular blob
file. It reuses one 64 KiB buffer for the metadata reads. A larger manifest
or checkpoint gets a separate buffer up to the 4 MiB file limit. Reconnect
does not rehash every blob. Verify a backup by restoring it.

### Pause publication while the source stays open

Call `Checkpoint` before closing a publisher you intend to resume. After
an explicit checkpoint, a clean `Close` leaves the source tracking splits
and writing columnar redo. The source keeps the unpublished rows from
recycled journals, with up to 1 MiB of retention buffers per table and
temporary spill for larger backlogs. The total retained data per table
can span multiple journal windows, up to 512 MiB.

The same checkpoint and WAL tip can reclaim that history. Reopening and
closing before the first poll keeps the backlog available. Call `Next`
to publish the backlog. Acknowledgment reclaims the consumed history.
Another publisher replacing the tracker or closing the source table
releases it. A cursor that never called `Checkpoint` releases its tracker
on close.

Temporary spill files disappear when the source process exits. Recovery
can still use the journal and any [split archive](../format.md#split-archive)
written after a previous restart. Keep a separate backup.

### Verify the restart

Reopen with the same source, name and directory. The publisher checks
the WAL chain and verifies the catalog, job revision, marker and journal
prefixes. The opening scan records the last transaction prepare in each journal.
When the transaction log is missing, recovery uses that information to
identify affected tables without a separate scan. A prepare alone cannot
prove a commit. Recovery still validates every member before applying
any changes and rejects a missing decision log for a live prepare.

A single recovery rotation is acceptable when the retained
records still prove the exact folded generation and sequence.

### Reconnect after a source crash

Writers can restart before the publisher. For standalone row and columnar
commits, a matching retention index lets the source keep the original
journal open through repeated crashes. Recovery validates and replays
the records, then syncs the journal once before admitting writers. New
commits append after the recovered records. No extra file or per-commit
sync is required.

Suppose commits 1–3 reached the publisher and commits 4–5 reached only
the database. The source restarts, accepts commits 6–7 and crashes again.
If the window stays live, the publisher can resume at 3 and send commits
4–7 in order. Use `Next` for one restore position per standalone commit
or `CatchUp` for a single position covering the backlog.

This trades faster recovery and continued publication for replaying the
uncheckpointed suffix again on the next crash. A pressure checkpoint can
cover individual puts, deletes and single-entry batches. Recovery skips
those generations and keeps the original bytes for the publisher when
replay reaches the exact journal tail.

A process recovering with smaller buffers can checkpoint part of a
multi-entry batch. From the first such batch through the checkpoint,
recovery compares each put and delete with the root, one row at a time.
It remembers keys that disagree. A later matching update or delete
clears the key. For example, if two batches write different values to
the same key, only the last value must match.

Recovery borrows a 64 KiB buffer only when it finds a disagreement.
It stores complete keys and reuses the space when all differences clear.
A remaining difference, a full buffer, a read failure or a value larger
than the 64 KiB row workspace triggers full replay and journal recycling.
Delta batches use the checkpoint and recycle path. A full journal still
rotates.

#### Multi-table transactions

When a publisher checkpoint matches the source journals, catalog recovery
can retain committed prepares even if only some tables reached a
checkpoint. For each table it compares the checkpointed writes against
the durable rows using the same bounded check as for ordinary batches.
It replays later commits in order. A generation number alone cannot
prove a prepare was applied in full.

Recovery validates every participant against the decision log and syncs
the marker once before retaining prepares. Each retained journal is
synced before writers resume. The marker stays available while a live
prepare depends on it. A missing decision log still fails recovery.

An undecided prepare must be discarded before its transaction ID can be
reused. If a journal contains one, or a checkpointed prepare fails
verification, recovery replays and recycles that journal. Other participants
can retain their verified history. A publisher may need a new seed.
Several committed transactions waiting at reconnect can share one atomic
restore position.

Compare four transactions across two tables with
`go test ./store/durable -run '^$' -bench '^BenchmarkPublisher(Checkpointed)?TransactionRecovery$' -benchmem`.
The checkpointed case writes the first two transactions to one table’s
durable root and leaves the other table’s root unchanged.
The timed section covers catalog open and recovery, including syncs.

Compare catalog recovery for the same 16 standalone writes with
`go test ./store/durable -run '^$' -bench '^BenchmarkPublisherReplayWindow$' -benchmem -benchtime=20x`.
The benchmark times opening and replay, including durability barriers.
The two `prefix` cases checkpoint the first eight of 16 puts while
preserving the journal. Compare `prefix-fold` with `prefix-retain` to
measure the cost of recycling that window. The `batch-fold` and
`batch-retain` cases checkpoint seven single-entry batches followed by
one two-entry batch, with eight more batches left to replay. The
`overlap` cases overwrite the same extra key in each of the first eight
batches.
It excludes SQL startup, retention index lookup, setup and teardown.
On systems with memory mapping, each durable table reserves 192 KiB in
its existing writer arena for decoding, editing and encoding leaves.
The operating system backs those pages as replay touches them. Go's
`B/op` excludes mapped memory. Measure process RSS separately to assess
the cost of reopening many tables.

#### When recovery recycles the journal

Recovery may fold records into the durable root and reuse their space.
An explicit checkpoint saves a proof of published records. On reconnect
the publisher extends it through the WAL and unread records, then checks
it against the proof from recovery. Older checkpoints need the original
bytes. A mismatched proof requires a fresh seed.

The source keeps one index for the latest seed. When copying a journal,
recovery may retain up to 64 KiB of extra bytes per table. It discards
that prefix before verifying unread records. Small backlogs reuse buffers
for 1 KiB of records and two window descriptors. Larger backlogs can spill
to an unlinked file under the same limits as live splits. Acknowledging
the recovered window or closing its tracker releases that file.

If the source crashes again before accepting more writes, recovery can
verify the previous window against the proof in the new header. Both
headers and the records must remain intact. Once a recycled window is
overwritten, only the running process has the saved rows. A further crash
before publication can then require a fresh seed. A damaged or missing
retention index never prevents the database from opening.

### Verify WAL after a checkpoint

If the publisher crashed after writing more WAL, it can reuse the seed
when each subsequent standalone commit matches the source bytes and
sequence. This includes journal capacity increases. For multi-table writes,
the publisher checks each prepare against the transaction decision and
requires every participant before advancing. It compares the accumulated
marker and journal bytes with the source under the write gates. Several
transaction groups can follow the same checkpoint, even if the source
already has newer unpublished writes.

When a split or storage checkpoint recycles the journal, the header can
carry a [proof of the discarded records](../format.md#recovery-journal).
This works across multiple splits, including writes between a publisher
checkpoint and the first split. The publisher uses records it has already
read individually. At recycle the writer checks any remaining suffix before
reusing the record area. The proof uses the existing header write and sync.

On restart, the publisher rebuilds the proof from the WAL. At the last
recycle boundary it compares the result with the live header, then checks
the remaining records against the current journal. The boundary can fall
inside one group. Use matching reader and writer builds.

If the source crashes after one split, the publisher can recover commits
that never reached its WAL. At database open, a matching retention index
lets the source save the unread part of the previous journal before
writers reuse it. Writers can then cross more splits while the publisher
is offline. On reconnect the publisher trims the saved bytes to the exact
checkpoint, checks every record and split boundary, and compares the
reconstructed proof with the live header before replay.

The first restart needs the previous header and unread records. To survive
another crash, the source saves that history in a [split archive](../format.md#split-archive)
beside the table. While the publisher is offline, Linux and macOS append
the newly rotated records and 200 bytes of metadata to that archive and
sync the file. Ordinary row appends do no archive I/O.

Each append opens and checks the file, writes the frame and closes the
descriptor after the sync. A frame up to 64 KiB fits in one reusable
transfer block. Larger frames stream through the same block. Run
`BenchmarkPublisherArchiveGrowth` in `./store/durable` to compare append
and replacement costs for a growing backlog.

If the file size or identity changes, or a checked append fails, the
source attempts an atomic replacement and syncs the directory. Other
platforms always use replacement. After catching up, explicitly checkpoint
the publisher to remove the file.

If the process exits after syncing the journal header but before finishing
the archive write, the next open can repair a one-rotation gap. It ignores
an incomplete final frame. The source matches
the old archive against the previous journal header and checks the missing
records against the new header’s proof. It replaces the archive before
admitting writers. This repair requires an empty new window and intact
records from the prior window.

The archive can hold up to 512 MiB of records per table across
multiple rotations. Above the 1 MiB memory
budget, the source streams the retained records in 64 KiB chunks.
A restart copies them into a new unlinked scratch file and verifies
the entire checksum before use. Allow disk space for the scratch file,
the previous archive and its replacement during rotation.

More than one missing rotation, overwritten records, an oversized backlog
or a failed archive write can still require a fresh seed. The table
recovers independently.

An adaptive journal keeps its grown capacity when shrinking at a split
would truncate unread records. The configured maximum still applies.
The next eligible recycle or clean close can reclaim the space.

After a columnar split, checkpoint the publisher once it has caught up.
The checkpoint records the different source and replica offsets and
generations. On restart, the publisher reconstructs the source generations
in a private copy of each batch and transaction decision before comparing
the bytes. The WAL on disk stays unchanged.

A missing or damaged checkpoint or an overwritten prefix without a matching
proof requires a fresh seed. If the needed records never reached the
publisher WAL, the source must still hold the matching retained history.
A stale checkpoint, exhausted retention or lost spill can force a reseed. Frames larger than the native journal frame limit also require a
fresh seed. The checkpoint file is limited to 4 MiB. WAL corruption still
fails the open.

## Tests that pin this behaviour

| Claim | Test |
| --- | --- |
| Restart preserves the published history through journal growth and delivers the next commit once. | `TestPublisherResumeSuffix` in [publisher_resume_test.go](../../snapshot/publisher_resume_test.go) |
| Restart preserves every two-table cut and publishes the outstanding transaction once. | `TestPublisherResumeGroups` |
| A complete participant checkpoint retains history. A partial checkpoint recovers missing rows across two opens. | `TestPublisherCheckpointedPrepare` in [store_database_txn_recovery_test.go](../../store/durable/store_database_txn_recovery_test.go) |
| Two source crashes with a transaction between them preserve the published cut and both tables. | `TestPublisherResumeTransactionCrashes` |
| Row and columnar sources restart, overwrite unread records and resume without a new seed. | `TestPublisherResumeProcessLossOverwriteUnread` and `TestPublisherResumeProcessLossOverwriteUnreadColumnar` |
| A damaged retention index forces a safe reseed after overwrite. | `TestPublisherResumeProcessLossTornHint` |
| A closed publisher catches up after multiple splits, including a reconnect with no poll. | `TestPublisherResumeOfflineSplits` |
| A stale checkpoint cannot claim a newer backlog. | `TestPublisherResumeOfflineStaleCheckpoint` |
| One checkpoint survives repeated splits and two publisher restarts, including a backlog in one frame. | `TestPublisherResumeMultipleRotations` |
| A split overwrites the saved prefix and a later write arrives while the publisher is closed. | `TestPublisherResumeOverwrittenSplit` |
| The source exits at a columnar split, restarts, accepts 26,624 more rows and exits again. Reconnect delivers the backlog once on the same seed and checkpoint removes the archive. | `TestPublisherResumeCrashAcrossColumnarSplit` |
| Restart after a columnar split preserves historical cuts and delivers a pending transaction once. | `TestPublisherResumeTranslated` |
| A missing participant cannot advance the saved cut. | `TestPublisherResumeMissingParticipant` |
| A save from a file, memory or remote source restores with the same rows, and a save inside an open transaction fails and leaves `CURRENT` unchanged. | `TestSnapshotLive` in [live_test.go](../../snapshot/live_test.go) |
| A save taken while another session holds an uncommitted two-table transaction contains none of it. | `TestSnapshotLiveTransaction` |
| An idle poll returns the same version, and each write or schema change produces a new one. | `TestSnapshotLivePoll` |
| A restored clone still enforces its foreign keys. | `TestSnapshotForeignKeys` |
| Memory and file clones keep triggers, and a remote export refuses them. | `TestTriggerSnapshot` in [trigger_test.go](../../snapshot/trigger_test.go) |
| A corrupt journal frame is neither accepted nor restored. | `TestJournalCorruption` in [cursor_test.go](../../snapshot/cursor_test.go) |
| Writes to two tables between observations arrive as one delta on the same base. | `TestJournalMultipleTables` |
| Each two-table transaction restores with both tables' rows, without a new base. | `TestJournalTransaction` |
| A growing journal preserves individual row commits across HTTPS restore. | `TestJournalGrowthKeepsCommitPositions` in [cursor_test.go](../../snapshot/cursor_test.go) |
| A torn catch-up response is not applied. | `TestJournalCatchUpTornResponse` in [catch_up_test.go](../../snapshot/catch_up_test.go) |

See [snapshot](../../snapshot/) for the Go implementation.

## Packed journal entries

Use matching builds on publishers, mirrors and restore hosts. Older
readers cannot replay packed entries. Ordinary groups that fit without
packing retain their previous encoding.

A packed append sets bit 63 of the little-endian file offset. The lower
63 bits give the original offset. The file-size field carries the decoded
length and the payload length counts stored bytes. Only journal data
appends use this encoding. Decision records and header updates stay raw.

Each block starts with a little-endian 32-bit stored length. The decoded
length is 64 KiB or the remaining bytes for the final block. Equal lengths
mean raw bytes. A shorter block uses LZ4 block encoding. Zero lengths,
oversized blocks and trailing bytes are invalid. The frame digest covers
the stored representation.

For entries already in the frame, the publisher looks for a block that
can pay for every block length. Earlier blocks stay raw. If there is
still too little room for an incoming journal, the publisher verifies
each record and packs it directly into the frame. This uses reusable
64 KiB buffers plus space for a single record if it is larger.

For row and columnar checkpoints and columnar leaf splits, the publisher
can translate retained records and live writes into the same packed entry.
It verifies the sequence and generation at every boundary. A checkpoint
keeps the generation unchanged. A leaf split adds one generation on the
source. A retry reads the original bytes from memory or the private spill
file. Conditional records still need a matching decision in the same cut.

If every row was already acknowledged before a series of checkpoints or
splits, the publisher advances only the source cursor. It emits no empty
commit. The next batch continues at the previous replica offset and
sequence. A missing or unconfirmed boundary still requires a new seed.

Each destination journal must have room for the decoded records.
For a regular frame, restore uses one additional 64 KiB decode buffer. The change reader can retain one
decoded journal to resolve repeated keys across blocks.

## Oversized cuts

Use matching builds. Older readers reject frames larger than their
journal limit. When a group exceeds the in-memory limit, the publisher
can write it directly to the WAL. It writes the digest only after every
entry passes validation and the length matches. A failed capture
truncates the unfinished tail.

The publisher freezes table positions and transaction decisions together.
For ordinary appends it copies the headers and borrows the committed
journal prefix. When ordinary appends exceed the frame buffer it can
skip building a trial frame and check compression savings after releasing
the writers. Replay verifies record checksums and sequence numbers.
Concurrent appends belong to the next frame. When a borrowed journal rotates, the publisher
truncates the unfinished WAL frame and retries from the last acknowledged
position. Each affected journal gets one retry at that position. If the
same journal invalidates replay twice or retained history no longer covers
the position, a new seed may be necessary. A failed truncation stops
publication until the cursor reopens.

For each eligible split spill the publisher copies the active suffix into
unused ring space. Headers and other translated entries share a 64 KiB
buffer. Overflow and large decision backups share one private scratch
file. Replay checks its checksum before publication. An ordinary record
wider than the read buffer needs temporary space for that record.

After releasing the catalog, transaction and table locks, the publisher
writes decisions first and journals in filename order.

Replay holds an immutable range prefix and reserves the suffix immediately
before the ring head.
Splits and checkpoints append at the tail while replay reads the earlier
ranges. If the tail reaches the reservation, the writer drops its history
and continues. The current frame can finish, but the next cut may need
a new seed. A detached spill closes when replay releases its last reader.

If staging fails, the publisher can replay under the writer locks.
Spool output and the final handoff fence also retain those locks.

The WAL still contains one frame, with an empty name, offset zero and
one digest. A receiver verifies the whole frame before acknowledging it.
A torn final frame rolls back to the previous complete position on reopen.

The mirror streams frames larger than 64 KiB directly into its WAL.
It hashes the body as it writes and adds the digest only after verification.
If a transfer fails, it truncates the unfinished tail. If truncation
fails, reopen the cursor before retrying. Reopening and handoff verification
also scan large frames in 64 KiB chunks. Neither requires a temporary
copy of the frame.

When one table exceeds the journal window, the publisher divides the
backlog into record-aligned entries in the same frame. It fills a 64 KiB
block at a time. A larger record gets its own entry. Direct replay reads
file-backed batches and conditional prepares in blocks of at most 64 KiB.
It borrows two reusable blocks for reading and framing. Only packed
in-memory frames need a compression buffer. Direct replay checks key
order across blocks. When the previous key exceeds 64 KiB,
replay rereads the portions needed for comparison from the pinned spill or locked journal.
Replay verifies the source checksum before translating a prepare’s decision.
The frame stays private until all checks pass.

In-memory split history uses a private buffer for oversized records so
failed writes leave the original bytes intact. Cold or concurrent replays
can still allocate. Change callbacks can see several batches for one
table in WAL order. Apply repeated keys in that order and keep the result
private until the complete frame succeeds.

Without transaction decisions, the publisher can size a window from its
byte and record counts if it fits one block, every record occupies one
sector, or records average more than half a block of usable space. Wide
windows use one entry per record. For mixed sizes the publisher
reads record lengths from their prefixes to count entries. Sizing uses
the same 64 KiB read buffer even when a record exceeds that size.
The publisher verifies every record during replay before publishing the frame.

For splits with decisions, the publisher reads record lengths and prepare
headers to size the frame and calculate provisional decision references.
It skips the rest of large values once they extend beyond the read buffer.
During replay it reloads the original decisions, verifies each full record
and computes the references again. A checksum failure or a difference
between the two decision digests aborts the private frame. For pinned
cuts both passes use the private decision copy, including any references
already translated while staging smaller tables.

When a replica acknowledges all retained splits, the publisher detaches
journal buffers larger than 64 KiB from that table. Publishers share one
idle buffer of at most 1 MiB and one of at most 64 KiB for shorter
suffixes, in addition to the small record pool. Concurrent captures own
separate buffers. If the unread suffix fits in the verification window,
recovery copies the verified bytes directly without a second file read.

A spill uses an unlinked file as a circular buffer. Once the WAL syncs
a prefix, the next capture can reuse those bytes without moving the
remaining records. The publisher borrows a 64 KiB transfer block only
during the copy. Once at most 64 KiB of history remains, acknowledgement
can copy that suffix into memory and close the file. The spill grows on
demand up to 512 MiB per table.

The restore journal accumulates changes since the seed, including changes
the mirror already acknowledged. For adaptive tables it can grow past
the source's working capacity in 1 MiB increments. Budget disk for the uncompressed redo since the seed,
even when the WAL transfers compressed blocks. Adaptive growth uses signed
64-bit file offsets. The filesystem and available disk may impose smaller
limits. A clean close after replay reclaims the extra space. Fixed journals
keep their original size and require a new seed when full.

Restore hashes the frame while patching a private copy. Raw appends use
64 KiB chunks. A packed entry can require space for one encoded journal.
If the trailer fails verification, restore discards the private copy
before opening or publishing the database.

Change callbacks can have external effects, so the reader verifies the
whole frame first. It saves a 32-byte checksum per 64 KiB block and
checks each block again as it reads entries from the WAL. Budget memory
for the decision prefix, one encoded entry and a decoded journal.

The 32-bit frame length includes 82 bytes of framing. Each individual
record still has to fit the ordinary 51,563-sector journal profile. A new
seed can be necessary if those bounds are exceeded or temporary storage
is unavailable. A failed transfer must be retried from the last verified
position.
