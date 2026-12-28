# Live snapshots and journal replication

[Documentation](../README.md) / [Design](README.md) / [Backups and promotion](local-promotion.md)

`snapshot.Source.Save` creates a point-in-time local clone of a running
database; when a durable database requires recovery points between full saves,
[follow the journal](#follow-a-durable-database) after the initial snapshot.
Review the [capture restrictions](#what-the-copy-contains) before selecting a
source.

## Capture a live session

Import `github.com/thesyncim/vibedb/snapshot`, finish any active transaction,
and close all cursors on the session passed to `Save` (the caller retains
ownership of that session). The snippet below writes a version of `orders` and
restores it into a fresh directory:

```go
source := snapshot.Source{DB: db, Name: "orders"}
id, err := source.Save(ctx, "/backups/orders")
if err != nil {
    return err
}
return snapshot.Restore("/backups/orders", id, "./clone")
```

Open `./clone/data.vdb` with `vibedb.Open` to verify the schema, key counts,
and representative rows. Restore always produces a standalone local database
even when captured from a remote source; maintain an off-host copy of the
repository as well.

### Schedule repeated saves

Pass `Run` a dedicated session. For a live file catalog, open a single handle
via `driver.Open` (`github.com/thesyncim/vibedb/sql/driver`) and allocate each
worker's session with `NewSession(ctx)`, because a second file open fails on
the exclusive `<catalog>.lock`:

```go
source := snapshot.Source{
    DB: backupSession, Name: "orders",
    OnError: func(err error) { log.Printf("snapshot attempt failed %v", err) },
}
return source.Run(ctx, "/backups/orders", 5*time.Second, func(id string) {
    log.Printf("published %s", id)
})
```

`Run` executes attempts and callbacks synchronously on the calling goroutine
until context cancellation; for memory sessions, invoke `Save` between writes
instead, and never share the capture session with application queries.

### What the copy contains

| Source | How it captures data | What to check first |
| --- | --- | --- |
| Local file | Copies catalog, jobs, table files, recovery journals, transaction decisions, trigger functions and procedures under catalog and table locks. It hashes, replays and verifies the private copy after releasing locks. | Resolve unfinished jobs. Roles, grants, sequences, an open bulk load and a failed large-transaction commit prevent capture. On filesystems without cloning, writers can pause for a full copy. |
| Memory | Writes primary-key tables into private durable files in bounded batches. | Needs at least one table. Synthetic keys, views, materialized views, sequences and columnar tables are unsupported. |
| Native remote or distributed | Reads declared tables in ordered pages inside one repeatable-read transaction. | Use a transactional gateway with one declared single-column primary key per table, columns of type `TEXT`, `BIGINT`, `BOOLEAN` or `DOUBLE PRECISION`, exact indexes and foreign keys. Generated, identity and serial columns, defaults, checks, triggers, materialized views and columnar tables prevent export. |

Refused captures leave `CURRENT` unchanged and report the reason verbatim:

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

Portable exports omit users, grants, job history, views, sequences, and
cluster placement; full cluster recovery uses the
[cluster backup procedure](../operations/backup-restore.md).

Live captures emit version 2 manifests, including recovery journals for local
sources. With a non-zero interval, `Run` checks local sources for changes
first and returns the prior version ID if unchanged, whereas calling `Save`
directly copies and verifies the entire database again before converging on
the same ID (memory and portable exports always rebuild files and may
retransmit entire tables). Because version mirrors observe only completed
saves, deployments needing finer recovery points should use journal cursors.
Live snapshots [preserve foreign keys](../../snapshot/live_test.go);
[direct promotion](local-promotion.md#check-before-you-move) enforces stricter
schema rules.

## Follow a durable database

A journal cursor seeds from a consistent local snapshot and replicates
subsequent changes into a separate journal file. Mirrors may lag acknowledged
writes, and a slow mirror never pins the source database's WAL.

### Publish the journal

Use a dedicated local session and repository, register the handler on a
trusted HTTPS server guarded by a private bearer token, and begin serving
before entering the blocking `Follow` loop:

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

Assign each mirror its own directory and reopen the same path on restart;
`OpenCursor` verifies the stored journal and resumes immediately after its
last complete frame:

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

Decode saved positions with `snapshot.ParsePosition` and pass the desired
target as the second argument to `snapshot.Restore`:

| Argument | Result |
| --- | --- |
| `pos.String()` | The exact synced position you saved |
| Base snapshot ID | The initial snapshot without later frames |
| `""` | The latest complete local copy |

Keep the manifest, blobs, and `<base>.wal` together (history accumulates on
disk until removed). After a torn write, reopen the mirror cursor to repair
the tail prior to restoring; checksum mismatches stop recovery.

### Control lag and memory

While transmitting journal bytes, the HTTP publisher borrows a 64 KiB block
and releases it before waiting for subsequent commits (cold pools may allocate
a block, and slow clients each retain one during writes). Use a single
consumer per cursor; `Position()` reports the last synced point starting from
the base snapshot:

- `Next(ctx)` drains individual restore points where journal layout permits,
  returning false when caught up.
- `CatchUp(ctx)` on a local publisher packs all pending writes at the current
  cut into one synced frame (sharing one restore point across multiple
  updates). On an HTTPS mirror, it pulls a finite response, preserves the
  publisher's frame boundaries, and syncs verified frames together.
- `Follow` drains continuously; its interval sets idle polling on the
  publisher and retry backoff on the mirror.

Mirrors stream over one HTTPS response with a one-hour default timeout when
`Source.Client` is unset; supply a client with a tighter timeout to detect
silent partitions sooner, handle transient errors in `Source.OnError`, and
keep callbacks brief (`Follow` returns only after its work stops).

Synchronous single-table appends normally produce one hash-linked frame, while
multi-table frames bundle participating appends with their decision log (and
concurrent commits may coalesce between observations). Only synced frames are
served; a failed sync leaves the last durable position intact and wakes
waiting readers, requiring a close and reopen to verify the WAL before resuming.

When a row or columnar journal grows, `Next` bundles the new header slots with
the first unread standalone commit while subsequent commits retain individual
restore points. Recycled journals carry a distinct history requiring either a
verified checkpoint boundary or a fresh seed; the frame crossing a checkpoint
or split may coalesce multiple commits, after which `Next` resumes per-commit
frames. Source and mirror offsets are tracked independently so only mirrors
requiring extra space receive replacement headers, though multi-table
decisions and oversized records can still group writes. Similarly, staged
columnar inserts spanning multiple journal records ship together in one cut so
restores never expose partial statements.

If a `JournalChanges` visitor rejects a frame, the reader restores both the
starting position and transaction marker together; keep visitor side effects
private until the call succeeds because earlier rows may be redelivered on
retry.

Cursors maintain per-table positions and reuse record buffers. When the next
append would push a group past 51,563 sectors of 512 bytes, the publisher
attempts to pack completed appends in place to preserve a single cut (carrying
more than 25 MiB of raw records across tables); if packing falls short, it
can [stream the cut directly to the WAL](#oversized-cuts). Recycling, schema
or job changes, and full destination journals can still force a new base
snapshot. Both ends must use cursors—the snapshot CLI and `Source.Run` mirror
base versions only.

### Restart a local publisher

After draining the backlog, call `publisher.Checkpoint(ctx)` and verify its
error. It persists source journal positions and the matching WAL position in
[`.publisher-v1`](../format.md#local-publisher-checkpoint) under the publisher
root (new checkpoints use compact binary encoding; existing JSON checkpoints
remain readable), reading retained journal prefixes while holding source write
gates. For eligible journals, explicit checkpoints also write a small
[retention index](../format.md#publisher-retention-index) in the source tables
directory, rounding offsets down to 64 KiB boundaries so checkpoints inside
the same block share the index; crossing a boundary, rotating a journal, or
changing the seed updates and syncs the file and directory after releasing
writer gates, adding no extra sync to ordinary commits or `Next`. `Close`
attempts a final checkpoint but discards errors. Measure explicit checkpoint
latency with
`go test ./snapshot -run '^$' -bench '^BenchmarkPublisherExplicitCheckpoint$' -benchmem`
(which advances the WAL between checkpoints outside the timed section).

On reconnect, the publisher validates the checkpoint checksum, snapshot ID,
manifest checksum, and regular blob presence using one reused 64 KiB buffer
(larger manifests or checkpoints borrow up to 4 MiB). Reconnect does not
rehash every blob; verify a backup by restoring it.

### Pause publication while the source stays open

Calling `Checkpoint` prior to a clean `Close` keeps the source tracking splits
and emitting columnar redo, retaining unpublished rows across recycled
journals with up to 1 MiB of retention buffers per table plus temporary spill
for larger backlogs (up to 512 MiB per table across multiple journal windows).
Reopening and closing with the same checkpoint and WAL tip preserves the
backlog until `Next` publishes and acknowledges it; replacing the tracker or
closing the source table releases it, whereas a cursor closed without an
explicit checkpoint releases its tracker immediately. Because temporary spill
files disappear when the source exits, recovery relies on the journal and any
[split archive](../format.md#split-archive) written after a previous restart,
alongside an independent backup.

### Verify the restart

Reopen with the same source, name, and directory. The publisher verifies the
WAL chain, catalog, job revision, marker, and journal prefixes, recording the
last transaction prepare in each journal during the opening scan so missing
decision logs locate affected tables without a second pass. A prepare alone
never proves commit; recovery validates every member before applying changes,
rejects missing decision logs for live prepares, and tolerates a single
recovery rotation when retained records still prove the exact folded
generation and sequence.

### Reconnect after a source crash

For standalone row and columnar commits, a matching retention index allows the
source to keep the original journal open across repeated crashes even when
writers restart before the publisher. Recovery validates and replays records,
syncs the journal once before admitting writers, and appends new commits
afterward without extra files or per-commit syncs. If commits 1–3 reached the
publisher and 4–5 reached only the database before restart, followed by 6–7
and a second crash, a live window lets the publisher resume at 3 and deliver
4–7 in order (per-commit via `Next`, or coalesced via `CatchUp`). This trades
faster recovery and uninterrupted publication for replaying the uncheckpointed
suffix on subsequent crashes; pressure checkpoints covering individual puts,
deletes, and single-entry batches skip those generations while retaining the
original bytes when replay reaches the exact journal tail.

When a process recovering with smaller buffers checkpoints part of a
multi-entry batch, recovery compares each put and delete from the first such
batch through the checkpoint against the durable root row by row, tracking
disagreeing keys and clearing them on subsequent matching updates or deletes
(when two batches rewrite the same key, only the last value must match). A
64 KiB buffer is borrowed only upon finding a disagreement and reused once
differences clear; remaining disagreements, full buffers, read errors, or
values above the 64 KiB row workspace trigger full replay and journal
recycling (delta batches always checkpoint and recycle, and full journals
still rotate).

#### Multi-table transactions

With a matching publisher checkpoint, catalog recovery retains committed
prepares even when only a subset of tables reached a checkpoint, checking each
table's checkpointed writes against durable rows with the same bounded check
and replaying later commits in order (a generation number alone cannot prove a
prepare applied in full). Recovery validates all participants against the
decision log, syncs the marker once before retaining prepares, and syncs each
retained journal before resuming writers; missing decision logs fail recovery.
Undecided prepares must be discarded before reusing their transaction ID, so
any journal containing one (or failing verification) replays and recycles
independently while other participants keep their verified history (potentially
forcing a fresh seed for the publisher). Several waiting committed
transactions may share one atomic restore position.

Compare four two-table transactions via
`go test ./store/durable -run '^$' -bench '^BenchmarkPublisher(Checkpointed)?TransactionRecovery$' -benchmem`
(the checkpointed variant flushes the first two transactions to one table's
root while leaving the other unchanged, timing catalog open, recovery, and
syncs). Compare 16 standalone writes via
`go test ./store/durable -run '^$' -bench '^BenchmarkPublisherReplayWindow$' -benchmem -benchtime=20x`,
contrasting `prefix-fold` vs `prefix-retain` (first eight puts checkpointed),
`batch-fold` vs `batch-retain` (seven single-entry batches plus one two-entry
batch, eight more left to replay), and `overlap` (overwriting the same extra
key in each of the first eight batches), excluding SQL startup, retention
lookup, setup, and teardown. On systems supporting memory mapping, each durable
table reserves 192 KiB in its writer arena backed lazily on touch; because
Go's `B/op` excludes mapped pages, measure RSS separately when reopening many
tables.

#### When recovery recycles the journal

When recovery folds records into the durable root and reuses their space, an
explicit checkpoint saves a proof of published records that the publisher
extends through the WAL and unread records on reconnect, comparing against
recovery's proof (older checkpoints require original bytes; mismatches require
a fresh seed). The source retains one index for the latest seed and may keep
up to 64 KiB of extra bytes per table when copying a journal (trimmed before
verifying unread records), reusing 1 KiB record buffers and two window
descriptors for small backlogs and spilling larger ones to unlinked files
under live-split limits. Another crash before new writes lets recovery verify
the previous window against the proof in the new header while both headers
and records stay intact; once overwritten, only the running process retains
those rows, so a subsequent crash before publication can force a fresh seed
(damaged or missing retention indexes never block database open).

### Verify WAL after a checkpoint

If the publisher crashes after advancing its WAL, it reuses the seed whenever
every subsequent standalone commit matches source bytes and sequence
(including journal growth). For multi-table writes, it checks each prepare
against its decision and requires every participant before advancing,
comparing accumulated marker and journal bytes against the source under write
gates; multiple transaction groups may follow one checkpoint even if newer
unpublished writes already sit on the source.

When a split or storage checkpoint recycles the journal, the header can carry
a [proof of the discarded records](../format.md#recovery-journal) spanning
multiple splits (including writes between a publisher checkpoint and the first
split), verified via already-read records and any remaining suffix before
space reuse. On restart, the publisher rebuilds that proof from the WAL,
compares it against the live header at the last recycle boundary (which may
fall inside a group), and checks remaining records against the active journal;
reader and writer builds must match.

If the source crashes after a split, a matching retention index lets the
source save the unread tail of the previous journal before writers reuse it,
surviving further splits while the publisher stays offline. On reconnect, the
publisher trims saved bytes to the exact checkpoint, validates every record
and split boundary, and matches the reconstructed proof against the live
header before replaying. To survive a second crash, Linux and macOS persist
rotated history in a [split archive](../format.md#split-archive) beside the
table—appending rotated records plus 200 bytes of metadata and syncing only
during offline rotations (ordinary row appends perform zero archive I/O),
reusing one 64 KiB transfer block and streaming larger frames through it
(measure append vs replacement with `BenchmarkPublisherArchiveGrowth` in
`./store/durable`). Changed file size/identity or failed checked appends fall
back to atomic replacement and directory sync (always used on other
platforms); explicitly checkpointing after catch-up deletes the archive.

If a crash hits between syncing the journal header and finishing the archive
write, the next open repairs a single-rotation gap—ignoring an incomplete
final frame, matching the old archive against the previous header, validating
missing records against the new header's proof, and replacing the archive
before admitting writers (requiring an empty new window and intact prior
records). Archives hold up to 512 MiB of records per table across rotations;
above the 1 MiB memory budget, records stream in 64 KiB chunks, and restart
copies them into a fresh unlinked scratch file with full checksum verification
(budget disk for scratch, old archive, and replacement simultaneously). Multi-
rotation gaps, overwritten records, oversized backlogs, or failed archive
writes may force a fresh seed per table. Adaptive journals keep grown capacity
when shrinking at a split would truncate unread records (up to the configured
maximum), reclaiming space on the next eligible recycle or clean close.

Following a columnar split, checkpoint the publisher once caught up so it
records differing source and replica offsets and generations; on restart, it
reconstructs source generations inside private copies of each batch and
transaction decision without modifying the WAL on disk. Missing or damaged
checkpoints, overwritten prefixes lacking proofs, missing retained history,
exhausted retention, lost spills, or frames exceeding native journal limits
force a fresh seed (checkpoint files cap at 4 MiB); WAL corruption still fails
open.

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

Packed entries require matching publisher, mirror, and restore builds (older
readers reject them); ordinary groups that fit unpacked retain their existing
encoding. A packed append sets bit 63 of the little-endian file offset, using
the lower 63 bits for the original offset, the file-size field for decoded
length, and the payload length for stored bytes; decision records and header
updates stay raw. Each block begins with a little-endian 32-bit stored length
for a 64 KiB decoded block (or trailing remainder): equal lengths denote raw
bytes, shorter lengths denote LZ4 block encoding, and zero lengths, oversized
blocks, or trailing bytes fail validation. The frame digest covers the stored
bytes.

For entries already inside a frame, the publisher packs only blocks whose
compression savings pay for the block headers, leaving earlier blocks raw; if
room remains insufficient for an incoming journal, it verifies and packs each
record directly using reusable 64 KiB buffers (allocating only for records
larger than 64 KiB). Across row/columnar checkpoints and columnar leaf splits,
the publisher translates retained and live writes into the same packed entry
after verifying sequence and generation at every boundary (checkpoints keep
generations fixed; leaf splits increment the source generation by one, and
retries reread original bytes from memory or spill, still requiring matching
decisions for conditional records). When every row was already acknowledged
across checkpoints or splits, the publisher advances only the source cursor
without emitting an empty commit; missing or unconfirmed boundaries force a
new seed. Destination journals must hold the decoded bytes; restore adds one
64 KiB decode buffer for regular frames, and change readers may retain one
decoded journal to resolve repeated keys across blocks.

## Oversized cuts

Oversized cuts require matching builds (older readers reject frames exceeding
their journal limit). When a group outgrows the in-memory frame limit, the
publisher streams it directly into the WAL, writing the trailing digest only
after every entry validates and matches length (truncating the unfinished tail
on failure).

Table positions and transaction decisions freeze together. For ordinary
appends, the publisher copies headers and borrows the committed journal prefix
(skipping trial framing when appends exceed the frame buffer and checking
compression savings after releasing writer locks); replay validates record
checksums and sequences while concurrent appends wait for the next frame. If a
borrowed journal rotates mid-replay, the publisher truncates the unfinished
WAL frame and retries once per affected journal from the last acknowledged
position (double invalidations or exhausted retention may require a fresh
seed; failed truncations halt publication until cursor reopen). Eligible split
spills copy their active suffix into unused ring space, headers and other
translated entries share a 64 KiB buffer, overflow and large decision backups
share one private scratch file verified by checksum before publication, and
ordinary records wider than the read buffer use temporary storage. After
releasing catalog, transaction, and table locks, the publisher writes
decisions first followed by journals in filename order.

Replay holds an immutable range prefix and reserves the suffix directly before
the ring head so splits and checkpoints can append at the tail (if the tail
collides with the reservation, the writer drops history and continues, letting
the current frame finish while potentially forcing a new seed next cut);
detached spills close once replay releases its last reader. Staging failures
fall back to replay under writer locks, as do spool output and the final
handoff fence.

The WAL still records a single frame with an empty name, offset zero, and one
digest; receivers validate the entire frame before acknowledgment, and torn
final frames roll back to the previous complete position on reopen. Mirrors
stream frames above 64 KiB straight into their WAL—hashing on write, appending
the digest only after verification, and truncating tails on failure (requiring
reopen if truncation fails)—and both reopen and handoff verification scan
large frames in 64 KiB chunks without temporary copies.

Tables exceeding the journal window split into record-aligned 64 KiB entries
within the same frame (records larger than 64 KiB receive their own entry).
Direct replay streams file-backed batches and conditional prepares in blocks
up to 64 KiB using two reusable read/framing blocks (only packed in-memory
frames need a compression buffer), checking key order across blocks (rereading
portions of keys exceeding 64 KiB from the pinned spill or locked journal) and
verifying source checksums before translating prepare decisions; the frame
remains private until all checks succeed. In-memory split history stages
oversized records in a private buffer so failed writes leave original bytes
intact (cold or concurrent replays may still allocate), and change callbacks
may observe multiple batches per table in WAL order and should keep effects
private until the whole frame succeeds.

Without transaction decisions, windows are sized from byte and record counts
when they fit one block, every record fills one sector, or records average over
half a block of usable space (wide windows emit one entry per record; mixed
sizes scan record-length prefixes using the 64 KiB read buffer), verifying
every record during replay before publication. With decisions, sizing reads
record lengths and prepare headers to compute provisional decision references
(skipping large value bodies beyond the read buffer), and replay reloads the
original decisions, verifies each full record, and recomputes references—
aborting on any checksum mismatch or digest divergence (pinned cuts reuse the
private decision copy across both passes).

Once a replica acknowledges all retained splits, the publisher detaches
journal buffers larger than 64 KiB from that table, sharing one idle buffer
up to 1 MiB and one up to 64 KiB across publishers alongside the small record
pool (concurrent captures own separate buffers; suffixes fitting inside the
verification window copy directly without a second read). Unlinked spill files
act as circular buffers whose synced prefixes are reused without shifting
remaining records, borrowing a 64 KiB transfer block only during copies,
folding suffixes of at most 64 KiB back into memory on acknowledgment, and
growing on demand up to 512 MiB per table.

Restore journals accumulate all changes since the seed—even those already
acknowledged by mirrors—growing adaptive tables in 1 MiB increments up to
signed 64-bit offsets (subject to filesystem limits; clean close after replay
reclaims excess space, while fixed journals keep their original size and force
a fresh seed when full). Budget disk for uncompressed redo since the seed even
when WAL frames carry compressed blocks. Restore hashes frames while patching
a private copy (raw appends use 64 KiB chunks; packed entries may need space
for one encoded journal) and discards the private copy on trailer failure
before opening or publishing. Because change callbacks may have external
effects, the reader verifies the entire frame first—storing a 32-byte checksum
per 64 KiB block and rechecking each block as entries read out—budgeting
memory for the decision prefix, one encoded entry, and one decoded journal.

The 32-bit frame length includes 82 bytes of framing, and each individual
record must still fit the ordinary 51,563-sector journal profile; exceeding
those bounds or losing temporary storage requires a new seed, and failed
transfers retry from the last verified position.
