# As-of reads and the before-image window

[Documentation](../README.md) / [Design](README.md) / As-of reads

A read at timestamp `T`, served by a replica whose published closed timestamp
is at or above `T`, must return exactly the rows committed at or below `T`.
The closed timestamp alone does not give that: a replica that applied a later
transaction while an earlier one stayed prepared holds rows above its closure
([bounded-staleness follower reads](reads-and-time.md#bounded-staleness-follower-reads)).
This page describes the in-memory before-image window that removes that limit
at the state-machine level. Today it serves point reads inside
`internal/replicatedstate`; no wire, gateway or SQL path uses it yet.

## What a read at T needs

A *version* is one row change. Its *version timestamp* is the commit
timestamp `s` of a transaction apply-release
(`transactionCommandPlan.commitTimestamp`), and the entry's commit clock for
every other change. The state at `T` is the set of versions at or below `T`.

- No applied index alone is that state. The last index whose clock is at or
  below `T` can still miss a transaction prepared earlier and released later
  with `s <= T`. An index whose closure is at or above `T` holds every version
  at or below `T`, and possibly some above it.
- So a read takes the applied state at an index `I` whose closure is at or
  above `T`, and undoes every version above `T` applied up to `I`.
- Undoing is per key and order-safe: a key's versions are applied in
  increasing timestamp order, because an ordinary write cannot land on a key
  that holds an intent, and a prepare after a write `w` gets a timestamp above
  `w`'s. The value of a key at `T` is the before-image of its first version
  (in apply order) above `T`, or the applied value when there is none.

This is the rule of the [snapshot-read model](snapshot-history-checker.md).

## The window

Each group's window keeps, in apply order, one record per changed row of every
published apply: version timestamp, applied index, relation, key, and the row
before the change or its absence (31 bytes of header plus key and
before-image). Index relations are recorded like base relations, so an as-of
index lookup does not see current postings.

- **Recording.** The apply planner already reads every before-image. The
  single-entry path records the published plan's changes after persist
  succeeds. The batch path copies each before-image into a staging buffer while
  planning, turns an entry's images into pending records once the entry is
  accepted, and records them after the batch is durable. Refused, conflicting
  or rolled-back plans, and the hypothetical plans of a prepare, record
  nothing.
- **Segments.** Records live in 256 KiB segments drawn from one process-wide
  pool of 64 MiB shared by every group. A segment is sealed when full. The
  first reader that needs a sealed segment builds its sorted
  (relation, key, apply order) index, so the apply path only copies.
- **Floor.** The floor is the largest version timestamp the window no longer
  holds. Records leave the window only as whole oldest segments, and the floor
  rises to the largest timestamp of the segment that left, not its last
  record's: a release with a low `s` can follow writes with higher timestamps.
  For `T` at or above the floor every version above `T` is still held.
- **Bounds.** No group can hold the pool by going quiet. A group that finds the
  pool empty reclaims the segment written least recently anywhere in the
  process (each armed apply takes a process-wide stamp and marks the segments
  it writes), whether that is its own oldest or another group's; the owner's
  floor rises exactly as for its own eviction. A hot group therefore recycles
  its own segments while another group's are younger, and takes an idle
  group's once they are the oldest. The reclaim takes the victim's segment
  lock with a try-lock, never its machine lock; a victim that is applying at
  that moment is passed over for the caller's own oldest segment. A segment
  whose newest version is older than the commit clock minus `MaxAsOfAge`
  (6 s, twice the default read staleness) is also evicted after each of its
  own group's applies. A row larger than a segment, or an apply that finds no
  segment to reclaim anywhere (every one pinned by readers), resets the window
  with the floor at that entry's commit clock.
- **Readers.** `Machine.DataReadCutAsOfInto` admits `T` when
  floor <= `T` <= closure, then pins the data cut and the segments under the
  same read lock as the publication, checking the floor again under the
  segment lock it pins with, because another group can raise it without this
  group's machine lock. It does not refuse on prepared intents:
  they publish above the closure. Below the floor it refuses with
  `AsOfHistoryUnavailableError`, which carries the floor; above the closure
  with `ErrAsOfNotClosed`. A cut applies at most `MaxAsOfUndoBytes` (4 MiB) of
  undo records and otherwise refuses with `AsOfUndoBoundError`. Apply never
  waits for a reader: an evicted pinned segment leaves the window at once and
  returns to the pool when its last reader unpins it.
- **Arming.** A group's first as-of read arms its window with the floor at the
  commit clock, so that read is refused below it. A group with no as-of read
  for `MaxAsOfAge` of commit-clock progress disarms and returns its segments.
  Disarming runs on the group's own applies; a group that stops applying stays
  armed, but its segments are the first any other group reclaims, so idle
  disarm is not needed to keep the bound.

## What it costs

- **Disarmed** (every group nobody reads as of): one predictable nil check of
  a machine field per published data apply, and on the batch path one nil
  check per described mutation and per accepted entry. No allocation, no byte
  in the primary store, nothing in the WAL.
- **Armed:** one copy of each changed row's before-image into the window, and
  on the batch path one more into the staging buffer, one atomic stamp and one
  uncontended segment-lock acquisition per apply, with no allocation once the
  pool's segments exist. Measured on an M4 Max under load:
  about 20 ns per 256-byte row and 85 ns per 4 KiB row appended, each as
  its own apply with its stamp and lock (`BenchmarkBeforeImageWindowAppend`),
  against 25-125 µs for a single-row
  apply. An as-of point read over a window of 4,000 records costs about
  0.3 µs with no allocation (`BenchmarkAsOfPointRead`).
- **Space:** at most the pool, and per group about write rate x 6 s x
  (31 bytes + key + before-image).

Two designs were measured and rejected: a durable before-image collection
written in the same store transaction (about 10x the apply cost, a second
durable row per entry) and retained store generations (about 31 KB retained
per 7-byte update, past reads need Raft log replay and an "open past
generation" store capability that does not exist).

## What it cannot do

1. **Survive a restart, snapshot install, or transition.** A reopen, a staged
   snapshot and a split child start a new machine, which starts disarmed; a
   snapshot install and an ownership or schema transition reset the floor to
   the commit clock. Reads below it are refused, never answered from the
   wrong time.
2. **Reach older than the window:** 6 s at most, less when write bursts fill
   the pool.
3. **Serve the first read of a cold group** below the commit clock at the time
   it arms.
4. **Scan.** This step serves point reads; range and scan undo, the wire and
   gateway path (`ReadStale` answered as of `T`, the refusal carrying the
   floor, one `T` across legs), and index lookups through SQL come next.

## Backup at a timestamp

A consistent backup at `T` across groups (step 6, not built) pins, per
group, a data cut at an index whose closure is at or above `T` and, at the
same moment, copies the window's undo records above `T` for every key. The
backup then streams each group's cut with that undo set applied. Window
eviction during the copy cannot affect it, so the window does not need to
span the copy, only the instant every group pins its cut. A restore to `T`
replays the archived log up to the first index whose closure is at or above
`T`, with the same window code recording without a budget, then undoes above
`T`.

## Source map

| Concern | Source | Tests |
| --- | --- | --- |
| Window, pool, floor, bounds, staging | [before_images.go](../../internal/replicatedstate/before_images.go) | [before_images_test.go](../../internal/replicatedstate/before_images_test.go) |
| As-of cut and point lookup | [as_of_read.go](../../internal/replicatedstate/as_of_read.go), [data_read.go](../../internal/replicatedstate/data_read.go) | [before_images_test.go](../../internal/replicatedstate/before_images_test.go) |
| Apply hooks | [apply.go](../../internal/replicatedstate/apply.go), [apply_batch.go](../../internal/replicatedstate/apply_batch.go) | [closed_timestamp_history_test.go](../../internal/replicatedstate/closed_timestamp_history_test.go) |

`TestAsOfReadsPassTheHistoryChecker` drives a participant through the
interleaving the closure alone cannot serve (X prepared, Y prepared later,
committed and released, X committed below Y), reads at the closure and at
random `T`, and `internal/histcheck` finds every read consistent while the
same reads of the applied state are a named `snapshot-inconsistent`.
`TestAsOfRandomSchedulesPassTheHistoryChecker` does the same over seeded
random schedules with reopens and eviction. `TestAsOfMutationsAreCaught`
injects a release versioned at its entry's commit clock, unrecorded index
relations, an ignored floor, disabled undo, and staging committed before
persist, and each is caught.
