# As-of reads and the before-image window

[Documentation](../README.md) / [Design](README.md) / As-of reads

An `AS OF SYSTEM TIME` query reconstructs the committed state at a single
hybrid logical timestamp `T` across every shard it reads. The
[gateway](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/as_of.go) resolves the clause once and forwards that
exact timestamp to all participating shards, each of which must answer at `T`
or refuse the request:

```sql
SELECT id, name FROM employees AS OF SYSTEM TIME '-2s';
```

**Invariant.** An `AS OF` query returns the rows committed at or below `T` in
every group it reads, or it fails. No path substitutes the latest state for a
timestamp that a replica can no longer reconstruct or cannot yet prove
complete.

History collection starts lazily on a group's first historical read, so an
initial query against a cold group can fail. The
[shard executor](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/replicated_query_execute.go) admits only
read-only queries and rejects requests that carry a transaction, an exchange,
a repartition, a document scan, or a global index lookup.

## Reconstruction model

Serving a read at timestamp `T` requires two properties from each shard: every
write that can commit at or below `T` must already be applied, and the shard
must retain enough prior values to undo writes applied with timestamps above
`T`. The group's **closed timestamp** establishes the first property, and its
in-memory **before-image window** provides the second.

For a single key with the following version history, a query at `T = 15`
starts from current state, where the row is absent, finds the earliest change
above 15 (the rename at version time 20), and restores its saved before-image:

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

### Choosing the timestamp

`applyAsOfSystemTime` accepts four forms and rejects everything else with
`ErrReadStaleness` (SQLSTATE `22023`):

| Form | Resolved timestamp |
| --- | --- |
| Negative duration such as `'-2s'` | Gateway clock minus the duration, which must be at least `MinReadStaleness` (700 ms). |
| RFC 3339 timestamp, with optional nanoseconds | The given instant, at most 500 ms ahead of the gateway clock. |
| Positive integer | Nanoseconds since the Unix epoch, under the same upper bound. |
| `follower_read_timestamp()` | Gateway clock minus 4.8 s, or minus the session's configured staleness when that is at least `MinReadStaleness`. |

`MinReadStaleness` is the sum of the 200 ms allowance for followers to apply
and close (`raftservice.ClosedTimestampApplyAllowance`) and the 500 ms clock
offset bound (`hlc.DefaultMaxOffset`). A timestamp at least that old may be
served by any replica. An absolute timestamp closer to the present keeps the
session's read policy, so it does not weaken a strong read into a follower
read.

A relative interval resolves again on every execution. Callers that need an
exactly repeatable result must pass an absolute timestamp.

### Executing the query

The shard opens the query through `NewAsOfReadSession`
([replicated_read_session.go](https://github.com/thesyncim/vibedb-cluster/blob/main/clusterdriver/replicated_read_session.go)).
The session pins the latest published cut, then overlays the before-images
above `T` for every relation the query is admitted to read, as if they were
private uncommitted writes. Planning, index selection, and execution then run
unchanged over the overlaid cut. The 4 MiB `MaxAsOfUndoBytes` bound covers the
undo records of all those relations together.

Bounded-staleness reads (`ReadStale` without `AS OF`) reuse the same window
opportunistically: when it is already armed and covers the requested cut, the
[follower read](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftservice/follower_read.go) is served exactly
at that cut, and otherwise from the latest applied state, which satisfies the
staleness bound. Those reads never arm the window.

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

Clients do not observe those internal Go error names. Evicted or unrecorded
history maps to `ErrorReadHistoryUnavailable` with message
`replicatedstate: as-of history unavailable: <T> is below the window floor <floor>`,
and a cut that is not yet closed maps to `ErrorReadCutNotClosed`. The undo
bound surfaces as the standard read-buffer-bound refusal.

Each replica maintains its own window and closes timestamps at its own applied
index, so the [gateway](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_query.go) tries other replicas
before it reports a refusal:

```mermaid
flowchart TD
    Q["Query at T"] --> R[Selected replica]
    R -->|"floor ≤ T ≤ closed"| OK[Rows at T]
    R -->|History unavailable| L[Leader, once]
    R -->|Not closed| F[Remaining followers]
    F -->|"floor ≤ T ≤ closed"| OK
    F -->|Not closed| L
    L -->|"floor ≤ T ≤ closed"| OK
    L -->|History unavailable| H["SQLSTATE 72000"]
    L -->|Not closed| N[Not-closed error]
```

A history refusal goes straight to the leader because waiting cannot restore
history. If the leader also refuses, PostgreSQL clients receive SQLSTATE
`72000` (`snapshot_too_old`) and native clients receive
`gateway.ErrReadHistoryUnavailable`; retrying at the same timestamp will not
succeed. A cut that no replica has closed is retryable at the same timestamp.
An ordinary bounded-staleness read in that position falls back to a read
through the leader; an `AS OF` read does not.

### Recording and publishing

For every modified base or index row, the window appends a 31-byte
little-endian header followed by the key and the prior value (or an absence
marker). Recording index row changes alongside base rows keeps historical index
lookups consistent with the reconstructed table state.

| Header field | Bytes |
| --- | --- |
| Version timestamp: wall time, logical counter | 8 + 4 |
| Applied index | 8 |
| Relation identifier | 2 |
| Key length, before-image length | 4 + 4 |
| Whether the row existed | 1 |

A before-image becomes visible only after the apply that produced it is
durable, so rejected plans and prepares leave no records in the window. Two
paths enforce that order. Single-entry applies and batch planning copy each
before-image into a staging buffer as they read the row, mark the accepted
mutations pending, and publish them to a segment after persistence completes.
Transaction entries, and single entries applied while a split or schema copy
captures transitions, already retain the prior values and append them directly
to a segment after persistence completes. `TestAsOfRecordsOnlyAfterPersist`
injects a failed persist into a single-entry and a batched apply and requires
that the window gain no record.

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
writing no extra row or WAL record. When recording is armed, single-entry and
batched applies copy each old value twice (into staging, then into the
segment), while transaction releases and applies under transition capture copy
it once. Every armed apply also stamps and locks the window; reusing an already
allocated segment avoids heap allocation (`TestAsOfArmedApplyAddsNoAllocation`).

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

The [backup reader](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_backup_consistent.go) exports a
group at the coordinator's cut `T` in the following order:

1. Arm the window, so that writes committing above `T` from here on can be
   undone. The coordinator's clock probe normally armed it already; this step
   covers a window disarmed since then by idle ageing, a restart, or a
   leadership change. A window armed only now has its floor at the current
   commit clock and still refuses an older `T`.
2. Wait up to 500 ms for the closed timestamp to reach `T`, polling every 10 ms
   and signalling stale-read demand to the leader so that an idle group
   advances its clock.
3. Pin the latest linearizable snapshot. If its commit clock equals `T`, export
   it directly. Otherwise pin an as-of cut at the same or a later applied index
   and rewind the snapshot through it.

The [artifact writer](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/as_of_artifact.go) merges
each relation's rows in key order with the earliest before-image strictly
above the cut. For the version history above, an export at `T = 15` emits
`Ada` even though the row was later renamed and deleted.

The rewind indexes the pinned records once per cut without copying keys or
values, retaining one entry per changed key: its earliest change above the cut.
Both export passes reuse that index so they emit identical byte streams.
Because the merge allocates nothing per row,
`TestAsOfArtifactAllocationsDoNotScaleWithRows` bounds the extra allocations of
a rewound export to a constant count. Exports refuse when the floor exceeds the
cut or the undo records exceed `MaxAsOfArtifactUndoBytes` (the window's 64 MiB
budget), never falling back to the latest state.

Only user relations (including global index relations) are rewound; system
rows, capture rows, and the state envelope still describe the pinned snapshot.
Because restore discards prepared state, any transaction that committed after
the cut or remained prepared is absent from every group. See
[backup and restore internals](backup-restore.md#shared-timestamp-consistency)
for the coordinator and the [backup runbook](../operations/backup-restore.md)
for the commands.

## Source map

| Concern | Source | Tests |
| --- | --- | --- |
| Clause parsing and timestamp bounds | [as_of.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/as_of.go), [profile.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/profile.go) | [as_of_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/as_of_test.go) |
| Replica selection and retry | [replicated_query.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_query.go) | [as_of_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/as_of_test.go) |
| SQL session over a rewound cut | [replicated_read_session.go](https://github.com/thesyncim/vibedb-cluster/blob/main/clusterdriver/replicated_read_session.go), [replicated_query_execute.go](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/replicated_query_execute.go) | [replicated_as_of_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/replicated_as_of_test.go) |
| Window, pool, floor, bounds, staging | [before_images.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/before_images.go) | [before_images_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/before_images_test.go) |
| As-of cut and point lookup | [as_of_read.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/as_of_read.go), [data_read.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/data_read.go) | [before_images_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/before_images_test.go) |
| Closed timestamp | [closed_timestamp.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/closed_timestamp.go) | [closed_timestamp_history_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/closed_timestamp_history_test.go) |
| Rewound backup artifact | [as_of_artifact.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/as_of_artifact.go) | [as_of_artifact_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/as_of_artifact_test.go), [as_of_artifact_alloc_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/as_of_artifact_alloc_test.go) |
| Apply hooks | [apply.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/apply.go), [apply_batch.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/apply_batch.go) | [closed_timestamp_history_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/closed_timestamp_history_test.go) |
| Refusals on the wire | [replicated_query.go](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/replicated_query.go) | [replicated_as_of_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/replicated_as_of_test.go) |

`TestAsOfSystemTimePropagatesSingleReadCutAcrossMultiGroupJoin` verifies that a
join over several groups sends every group the same cut. Each refusal and
lifecycle transition has a dedicated test in
[before_images_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/before_images_test.go):

| Test | What it verifies |
| --- | --- |
| `TestAsOfReadAboveTheClosureIsRefused` | A prepared transaction holds the closed timestamp back. |
| `TestAsOfReadUndoBoundIsATypedRefusal` | The 4 MiB undo cap is a typed refusal. |
| `TestAsOfWindowArmsServesDisarmsAndRearms` | The window arms, serves, disarms, and arms again. |
| `TestAsOfFloorResetsAtRestartSnapshotInstallAndTransitions` | Every event that resets the floor does so. |
| `TestBeforeImageWindowFloorIsTheLargestEvictedTimestamp` | The floor follows the largest evicted timestamp, not the last one. |
| `TestBeforeImagePoolReclaimsTheOldestSegmentAnywhere` | A full pool reclaims the least recently written segment of any group. |
| `TestAsOfIdleGroupCannotStarveAnotherGroup` | An idle group's history does not pin the shared pool. |

The history tests in
[closed_timestamp_history_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/closed_timestamp_history_test.go)
release a later transaction first and then execute reads at the closure and at
random timestamps across reopens and eviction. `TestAsOfMutationsAreCaught`
injects four faults (recording the entry clock for a release, dropping index
history, ignoring the floor, and disabling undo) and requires the history
checker to flag each one. A fifth fault, publishing staged images before
persistence, is invisible to readers because the failed persist poisons the
machine; `TestAsOfRecordsOnlyAfterPersist` detects it by inspecting the window.
