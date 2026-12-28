# As-of reads and the before-image window

[Documentation](../README.md) / [Design](README.md) / As-of reads

An `AS OF SYSTEM TIME` query reconstructs the committed state at a single
hybrid logical timestamp `T` across every shard it reads. The
[gateway](../../gateway/as_of.go) resolves relative intervals such as `'-2s'`
once and forwards that exact target timestamp to all participating shards, each
of which must answer at `T` or refuse the request:

```sql
SELECT id, name FROM employees AS OF SYSTEM TIME '-2s';
```

History collection starts lazily on a group's first historical read, so an
initial query against a cold group can fail. The
[shard executor](../../shardservice/replicated_query_as_of.go) admits only
read-only queries and rejects plans that require repartitioning or global index
lookups.

## Reconstruction model

Serving a read at timestamp `T` requires two properties from each shard: every
write that can commit at or below `T` must already be applied, and the shard
must retain enough prior values to undo writes applied with timestamps above
`T`. The group's **closed timestamp** establishes the first property, and its
in-memory **before-image window** provides the second.

For a single key with the following version history, a query at `T = 15`
observes the row as absent in current state, finds the earliest change above
15 (the rename at version time 20), and restores its saved before-image:

| Version time | Change | Saved before-image |
| --- | --- | --- |
| 10 | Insert Ada | Absent |
| 20 | Rename to Grace | Ada |
| 25 | Delete | Grace |

Thus the query returns `Ada` at `T = 15`, `Grace` at `T = 20`, and no row at
`T = 25`.

Mutations to any individual key apply in strictly increasing version order
because an active intent blocks intervening writes and subsequent prepares
receive higher timestamps. Across different keys, however, log order need not
match timestamp order; in particular, a distributed transaction released now may
carry an earlier decided commit timestamp. Selecting the last log entry whose
commit clock was at most `T` could therefore omit that release. Instead, the
reader starts from a published index whose closed timestamp has reached `T`,
restores the earliest before-image strictly above `T` for each modified key,
and leaves untouched keys at their published value. Transaction releases record
their decided commit timestamp, while all other writes use the entry's commit
clock. This matches the [snapshot history checker's rule](snapshot-history-checker.md).

## The window

A group's first as-of read arms recording at the current commit clock, which
becomes the initial **floor**—the oldest timestamp the replica can
reconstruct. Thereafter, reads are admitted for `floor ≤ T ≤ closed` as long as
the required undo records fit within the 4 MiB undo budget.

| Refusal | Explanation | Caller action |
| --- | --- | --- |
| `AsOfHistoryUnavailableError` | `T` precedes the reported floor. | Pick a newer timestamp only if application semantics allow it; waiting cannot restore evicted history. |
| `ErrAsOfNotClosed` | Writes with timestamps at or below `T` could still arrive. | Retry the same timestamp after the group's closed timestamp advances. |
| `AsOfUndoBoundError` | Rewinding to `T` requires more than 4 MiB of undo records. | Narrow the query or select a newer cut if acceptable. |

Clients do not observe those internal Go error names. When `T` is not yet
closed, the shard replies with `ErrorReadCutNotClosed`, which is retryable at
the same timestamp. Evicted or unrecorded history maps to
`ErrorReadHistoryUnavailable` with message
`replicatedstate: as-of history unavailable: <T> is below the window floor <floor>`.
Because each replica maintains its own before-image window, the gateway retries
on the leader once after a follower refuses. If the leader also refuses,
PostgreSQL clients receive SQLSTATE `72000` (`snapshot_too_old`) and native
clients receive `gateway.ErrReadHistoryUnavailable`; retrying at the same
timestamp will not succeed. The undo bound surfaces as the standard
read-buffer-bound refusal.

Retrying a query written with a relative interval recomputes the target
timestamp, so callers requiring exact repeatability should pin and reuse the
resolved timestamp.

### Recording and publishing

For every modified base or index row, the window appends a 31-byte header
followed by the key and the prior value (or an absence marker). The header
records the version timestamp, applied index, relation identifier, and field
lengths. Recording index row changes alongside base rows keeps historical index
lookups consistent with the reconstructed table state.

Single-entry applies publish their before-images after persistence completes.
Batch planning copies before-images into staging, marks accepted mutations
pending, and publishes them only once the batch becomes durable, so rejected
plans and prepares alone leave no records in the window.

All Raft groups inside a single process share one pool of 256 KiB segments
budgeted at 64 MiB total, covering both segments and their lookup indexes. That
budget leaves room for 227 segments (approximately 56.75 MiB of raw records).
Writers append strictly in apply order, and the first reader to inspect a full
segment builds an index ordered by relation, key, and apply position.

### Eviction and reader lifetime

- Eviction always drops whole oldest segments and advances the floor to the
  highest version timestamp discarded from that segment; the segment's final
  record can carry a lower timestamp than an earlier write to another key in
  the same segment.
- When the shared pool is full, allocation reclaims the least recently written
  segment across all groups. Writers stamp touched segments once per apply and
  attempt to lock another group's segment without acquiring its machine lock,
  falling back to their own oldest segment under contention.
- Each apply also evicts segments whose newest version is older than
  `CommitClock − MaxAsOfAge` (six seconds). An oversized single record or
  exhaustion of reclaimable segments resets the floor to the current commit
  clock. A group that receives six seconds of commit-clock progress without any
  historical read can disarm recording automatically.
- `Machine.DataReadCutAsOfInto` pins both the published data snapshot and the
  covering segments under the publication read lock, then rechecks the floor
  under the segment lock to guard against concurrent cross-group reclamation.
  Prepared intents prevent closure from advancing past them, and pinned segments
  remain readable until release even if they are evicted from the window in the
  meantime.

## Storage and CPU cost

Six seconds of record space require approximately
**changes per second × 6 × (31 + key bytes + old value bytes)** bytes, counting
index updates alongside base-row mutations. At 10,000 changes per second with
8-byte keys and 100-byte values, the records alone occupy 8,340,000 bytes, and
other groups in the same process draw from the same 64 MiB pool.

When recording is disarmed, single-entry apply checks only that the window is
absent, and batch planning checks each described mutation and accepted entry,
writing no extra row or WAL record. When recording is armed, apply copies each
old value once for single-entry applies and twice for batched writes, in
addition to stamping and locking the window; reusing an already allocated
segment avoids heap allocation.

On an M4 Max under load, `BenchmarkBeforeImageWindowAppend` measured roughly
20 ns for a 256-byte row and 85 ns for a 4 KiB row (including the lock and
stamp), compared with 25–125 µs for a single-row apply.
`BenchmarkAsOfPointRead` measured roughly 0.3 µs across 4,000 records with zero
allocations. In earlier experiments, a durable history table required a second
write and increased apply cost roughly tenfold, while retaining full
generations consumed about 31 KB per 7-byte update and would also have
required log replay.

## Limitations

Six seconds is a retention target rather than a hard guarantee: write bursts,
cold starts, or competing groups in the same process can shorten the available
history. Reopened machines, staged snapshots, and split children start with
recording disarmed, and installing a snapshot or applying an ownership or
schema transition resets the floor. Recovery beyond the window requires a
durable backup.

## Backup at a timestamp

The [backup reader](../../cmd/vibedb-shard/rf3_backup_consistent.go) exports a
group whose clock has passed the requested cut by pinning the latest snapshot
along with an as-of cut at the same or a later applied index. Unlike an
ordinary read, export does not arm recording; the backup coordinator's clock
probe arms each group when selecting the timestamp, so a group that is not
already recording refuses the export. The
[artifact writer](../../internal/replicatedstate/as_of_artifact.go) then merges
each relation's rows in key order with the earliest before-image strictly
above the cut. For the version history above, an export at `T = 15` emits
`Ada` even though the row was later renamed and deleted.

The rewind indexes the pinned records once per cut without copying keys or
values, storing one sorted entry per record above the cut. Both export passes
reuse that index so they emit identical byte streams. Because the merge
allocates nothing per row, `TestAsOfArtifactAllocationsDoNotScaleWithRows`
bounds the extra allocations of a rewound export to a constant count. Exports
refuse when the floor exceeds the cut or the undo records exceed
`MaxAsOfArtifactUndoBytes` (the window's 64 MiB budget), never falling back to
the latest state.

Only user relations (including global index relations) are rewound; system
rows, capture rows, and the state envelope still describe the pinned snapshot.
Because restore discards prepared state, any transaction that committed after
the cut or remained prepared is absent from every group. See
[backup and restore](../operations/backup-restore.md) and the
[gateway timestamp propagation test](../../gateway/as_of_test.go).

## Source map

| Concern | Source | Tests |
| --- | --- | --- |
| Window, pool, floor, bounds, staging | [before_images.go](../../internal/replicatedstate/before_images.go) | [before_images_test.go](../../internal/replicatedstate/before_images_test.go) |
| As-of cut and point lookup | [as_of_read.go](../../internal/replicatedstate/as_of_read.go), [data_read.go](../../internal/replicatedstate/data_read.go) | [before_images_test.go](../../internal/replicatedstate/before_images_test.go) |
| Rewound backup artifact | [as_of_artifact.go](../../internal/replicatedstate/as_of_artifact.go) | [as_of_artifact_test.go](../../internal/replicatedstate/as_of_artifact_test.go) |
| Apply hooks | [apply.go](../../internal/replicatedstate/apply.go), [apply_batch.go](../../internal/replicatedstate/apply_batch.go) | [closed_timestamp_history_test.go](../../internal/replicatedstate/closed_timestamp_history_test.go) |
| Refusals on the wire | [replicated_query.go](../../shardservice/replicated_query.go) | [replicated_as_of_test.go](../../shardservice/replicated_as_of_test.go) |

Each refusal and lifecycle transition has a dedicated test in
[before_images_test.go](../../internal/replicatedstate/before_images_test.go):
`TestAsOfReadAboveTheClosureIsRefused` verifies that a prepared transaction
holds the closed timestamp back, `TestAsOfReadUndoBoundIsATypedRefusal` covers
the 4 MiB undo cap, `TestAsOfWindowArmsServesDisarmsAndRearms` exercises the
window lifecycle, and `TestAsOfFloorResetsAtRestartSnapshotInstallAndTransitions`
covers every event that resets the floor.

The history tests release a later transaction first and then execute reads at
the closure and at random timestamps across reopens and eviction. Changing the
release timestamp, dropping index history, ignoring the floor, disabling undo,
or publishing staged images early all cause the history checker to flag a
violation.
