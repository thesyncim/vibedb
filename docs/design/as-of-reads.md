# As-of reads and the before-image window

[Documentation](../README.md) / [Design](README.md) / As-of reads

A current lookup returns an employee's new name. To find the name
that was visible two seconds ago, query the replicated SQL gateway.

```sql
SELECT id, name FROM employees AS OF SYSTEM TIME '-2s';
```

The [gateway](../../gateway/as_of.go) resolves the interval once.
Each shard must answer for that same timestamp or refuse the request.
The first read can fail because history collection starts on demand.
The [shard executor](../../shardservice/replicated_query_as_of.go)
requires a read-only query and excludes plans such as repartitioning
and global index lookups.

## What a read at T needs

A shard must know two things. Have all writes through `T` arrived?
Can it undo later writes? The **closed timestamp** answers the first
question. The **before-image window** stores the old values needed
for the second.

Consider one employee row at `T = 15`.

| Version time | Change | Saved before-image |
| --- | --- | --- |
| 10 | Insert Ada | Absent |
| 20 | Rename to Grace | Ada |
| 25 | Delete | Grace |

The row is now absent. The first change after 15 saved Ada, so the
query returns Ada. At 20 it returns Grace. At 25 it returns no row.

Changes to one key arrive in increasing version order. An intent
prevents an intervening write and a later prepare receives a higher
timestamp. Different keys can arrive out of timestamp order. In
particular, a transaction released today can carry an earlier commit
timestamp. Choosing the last log entry whose clock was at most `T`
could miss that release.

The reader therefore starts at a published index whose closure reaches
`T`. It restores the first before-image after `T` for each changed
key and leaves all others alone. Transaction releases use their decided
timestamp. Other writes use the entry's commit clock. This is the
[snapshot checker’s rule](snapshot-history-checker.md).

## The window

A group's first as-of read starts recording at the current commit clock.
That clock becomes the **floor**, the oldest timestamp the reader
can reconstruct. The reader accepts `floor ≤ T ≤ closed` subject to
the undo budget.

| Refusal | Explanation | What to do |
| --- | --- | --- |
| `AsOfHistoryUnavailableError` | `T` precedes the reported floor. | Choose a newer time only if the caller permits it. Waiting cannot restore lost history. |
| `ErrAsOfNotClosed` | More changes through `T` could still arrive. | Retry the same timestamp after the group advances. |
| `AsOfUndoBoundError` | The cut would need more than 4 MiB of undo records. | Reduce the work or use a newer cut if acceptable. |

A client does not see these Go names. The shard answers a timestamp that
is not closed yet with `ErrorReadCutNotClosed`, which is retryable at the
same timestamp. Lost history has its own class, `ErrorReadHistoryUnavailable`,
with the message `replicatedstate: as-of history unavailable: <T> is below
the window floor <floor>`. Each replica keeps its own window, so the
gateway tries the leader once after a follower refuses; if that also
refuses, PostgreSQL clients get SQLSTATE `72000` (`snapshot_too_old`) and
native clients `gateway.ErrReadHistoryUnavailable`. It never succeeds
at the same timestamp. The
undo bound arrives as the ordinary read-buffer-bound refusal.

Retrying a relative interval recomputes the target. Preserve the
original timestamp when exact repeatability matters.

### Recording and publishing

For each changed base or index row, the window stores a 31-byte
header, key and prior value or absence. The header identifies the
version timestamp, applied index and relation and describes the
variable fields. Recording index changes keeps old lookups consistent
with the corresponding rows.

A single-entry apply publishes the images after persistence. Batch
planning copies them into staging, marks accepted changes pending and
publishes only after the batch becomes durable. Failed plans and
prepares alone contribute no records.

All groups of a process share one pool of 256 KiB segments. Its 64 MiB
budget covers the segments and their indexes, which leaves room for 227
segments, about 56.75 MiB of records. Writers
append in apply order. The first reader of a full segment builds an
index ordered by relation, key and apply position.

### Eviction and reader lifetime

- Eviction removes whole oldest segments. The floor rises to the
  highest discarded timestamp. The last record can have an earlier
  timestamp than another key in that segment.
- A full pool reclaims the least recently written segment across all
  groups. Writers stamp touched segments once per apply. They try
  another group's segment lock without taking its machine lock and
  fall back to their own oldest segment on contention.
- Each apply also evicts segments whose newest version is older than
  `CommitClock − MaxAsOfAge` (six seconds). An oversized record or
  exhaustion of reclaimable segments resets the floor to the current
  commit clock. A group can stop recording after six seconds of
  commit-clock progress without a historical read.
- `Machine.DataReadCutAsOfInto` pins the data and segments under the
  publication read lock. It rechecks the floor under the segment lock
  because another group can reclaim space. Prepared intents cannot
  publish below the closure. A reader keeps its pinned segments until
  release, even if they leave the window in the meantime.

## What it costs

Estimate the record space for six seconds by multiplying **changes per
second × 6 × (31 + key bytes + old value bytes)**. Include index
updates. At 10,000 changes per second with eight-byte keys and 100-byte
values, the records alone occupy 8,340,000 bytes. Other groups compete
for the same pool.

With recording off, apply checks for a missing window. Batch planning
also checks each described mutation and accepted entry. No extra row
or WAL record is needed. With recording on, apply copies the old value
twice for batched writes and once otherwise. It also stamps and locks
the window. Reusing an allocated segment avoids a fresh allocation.

On an M4 Max under load, `BenchmarkBeforeImageWindowAppend` measured
about 20 ns for a 256-byte row and 85 ns for 4 KiB, including the lock
and stamp. Single-row apply took 25–125 µs. `BenchmarkAsOfPointRead`
measured about 0.3 µs over 4,000 records without allocation. A trial
durable history table added a second write and increased apply cost
roughly tenfold. Retaining full generations cost about
31 KB per seven-byte update and would also have required log replay.

## What it cannot do

Six seconds is a retention target. A burst, cold start or competing
reader can shorten the available history. Reopened machines, staged
snapshots and split children start with recording off. Installing a
snapshot or changing ownership or schema resets the floor. Use a
durable backup for recovery beyond this window.

## Backup at a timestamp

The [backup reader](../../cmd/vibedb-shard/rf3_backup_consistent.go)
exports a group whose clock passed the cut by rewinding it. It pins the
latest snapshot and an as-of cut at the same or a later applied index.
Unlike a read, the export does not start recording. The backup
coordinator's clock probe does that when it chooses the timestamp, and a
group that is not recording refuses the export.
The [artifact writer](../../internal/replicatedstate/as_of_artifact.go)
then merges each relation's rows with the earliest before-image above
the cut, in key order. In the example above, an export at 15 contains
Ada even though the row was later renamed and deleted.

The rewind indexes the pinned records once per cut, without copying
keys or values: one sorted entry per record above the cut. Both export
passes reuse that index, so they produce identical bytes. The merge
allocates nothing per row; `TestAsOfArtifactAllocationsDoNotScaleWithRows`
holds the extra allocations of a rewound export to a fixed count. The rewind refuses
when the window floor is above the cut or the records exceed
`MaxAsOfArtifactUndoBytes`, the window's 64 MiB budget. It never falls
back to latest state.

Only user relations, including global index relations, are rewound.
System rows, capture rows and the state envelope still describe the
pinned snapshot. Restore drops prepared state, so a transaction that
committed after the cut, or is still prepared, is absent from every
group.

See [backup and restore](../operations/backup-restore.md) and the
[gateway timestamp propagation test](../../gateway/as_of_test.go).

## Source map

| Concern | Source | Tests |
| --- | --- | --- |
| Window, pool, floor, bounds, staging | [before_images.go](../../internal/replicatedstate/before_images.go) | [before_images_test.go](../../internal/replicatedstate/before_images_test.go) |
| As-of cut and point lookup | [as_of_read.go](../../internal/replicatedstate/as_of_read.go), [data_read.go](../../internal/replicatedstate/data_read.go) | [before_images_test.go](../../internal/replicatedstate/before_images_test.go) |
| Rewound backup artifact | [as_of_artifact.go](../../internal/replicatedstate/as_of_artifact.go) | [as_of_artifact_test.go](../../internal/replicatedstate/as_of_artifact_test.go) |
| Apply hooks | [apply.go](../../internal/replicatedstate/apply.go), [apply_batch.go](../../internal/replicatedstate/apply_batch.go) | [closed_timestamp_history_test.go](../../internal/replicatedstate/closed_timestamp_history_test.go) |
| Refusals on the wire | [replicated_query.go](../../shardservice/replicated_query.go) | [replicated_as_of_test.go](../../shardservice/replicated_as_of_test.go) |

Each refusal and window transition has a named test in
[before_images_test.go](../../internal/replicatedstate/before_images_test.go):
`TestAsOfReadAboveTheClosureIsRefused` (a prepared transaction holds the
closure), `TestAsOfReadUndoBoundIsATypedRefusal` (the 4 MiB cap),
`TestAsOfWindowArmsServesDisarmsAndRearms` (the window's life) and
`TestAsOfFloorResetsAtRestartSnapshotInstallAndTransitions` (every event
that resets the floor).

The history tests release a later transaction first, then check reads
at the closure and at random timestamps. They repeat this across
reopens and eviction. Deliberately changing the release timestamp,
dropping index history, ignoring the floor, disabling undo or publishing
staged changes too early causes the checker to report a violation.
