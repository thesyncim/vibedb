# Paged transaction targets

[Documentation](../README.md) / [Design](README.md) / Paged transaction targets

Status: the replicated state machine implements paged targets (the
commands, states, page rows, chain, release, abort, recovery read and
reopen checks below), and the gateway's interactive participant stages,
releases and aborts them (see [Gateway](#gateway)). The 256-row cap is
gone from RF3 transactions, autocommit statements and `COPY`, and so
are the coordinator's key and byte limits: the gateway workspace and
the participant spill past bounded heaps and stream a large group's
pages from a scratch file. Each page is still one consensus round of at
most 256 mutations per table, which bounds throughput, not size.

During staging, each apply plan owns one packed buffer for the page's
intent keys and records. Its size depends on the number and length of
keys. Document bodies stay in the mutation payload. Release packs only
the keys needed for deletion. Each record has its own checksum and
length, and the on-disk encoding is unchanged. For duplicate detection,
the planner reserves two 32-bit row offsets per mutation. It compares
the complete stored key on a hash match and checks the raw key on a
duplicate stage. Probe order cannot change the order of writes.

The gateway copies an interactive batch once before staging. Its
preimage and scalar-type maps share those immutable key bytes until
resolution. A streamed transaction serializes each chunk before reusing
the input buffer.

One RF3 transaction used to change at most 256 rows per table per shard
group (`replicatedstate.MaxDistinctMutations`), and a `COPY` of 257
rows into one group failed with `54000`. This design removes that limit
without raising the per-command bound. That bound feeds the apply batch,
the command digest and the frozen capacity profile. After it there is
no row, mutation, page or byte ceiling on one transaction: every count
on the path is a `uint64`, and the only bounds are per page (the frozen
apply profile) and the store's free space.

## Where the limit bit

The gateway profiles already allow 50,000 to 10 million mutations per
transaction (`gateway/profile.go`). The binding cap was per command:

- `appendReplicatedSQLMutation` (`gateway/replicated_sql_transaction.go`)
  refuses a 257th mutation for one relation in one group. It still does,
  for the one-request lane only; the statement then escalates.
- The participant store (`gateway/replicated_participant_store.go`)
  dropped read checks to a point-read fallback at the same bound.
- `postgresSession.CopyRowLimit` (`gateway/pgwire.go`) refused a `COPY`
  above 256 rows up front. `pgwire_matviews.go` still populates a view
  in separately committed batches of that size, as before.

The request ledger path (autocommit) and the interactive coordinator
both build targets, and both send the same participant commands:

- `BeginPrepareCoordinator`
- `StagePrepareTarget`
- `ApplyReleaseTarget`
- `AbortReleaseTarget`
- `ApplySingleTarget`

`vibedb.copy_chunk_rows` already splits a large `COPY` into separately
committed chunks, but that is not atomic.

## Why one command cannot grow

A target's whole write set travels in one `StagePrepareTarget` and is
published by one `ApplyReleaseTarget`. Each becomes one durable apply
batch on every replica, and an apply batch must fit the page cache in
one atomic publication. The bound is structural, so the write set has
to cross the log as several commands.

## Shape

A target whose mutations fit one page sends exactly today's commands,
bytes and digests. Nothing below runs for it, and it pays no extra cost.

A target with n ≥ 2 pages runs these commands, all under the
transaction's client identity. A paged target command's client sequence
is its expected revision plus one, so sequences rise with the control.

1. `StagePrepareTargetPage` (operation 20) for pages 0 to n−2. Page 0
   creates the control in `TargetStaged` at revision 1; page i expects
   revision i and leaves revision i+1. Each page carries at most
   `MaxDistinctMutations` mutations per relation and fits the group's
   frozen apply profile. Its payload rows are keyed
   `(txn, page, relation)` and its intents are written as they are
   today. The control records `PagesStaged` and the running page chain.
2. `StagePrepareTarget` for page n−1. It requires the page index to
   equal `PagesStaged`, extends the chain, and compares the root with
   `MutationDigest`. On a match it takes the prepare timestamp and the
   closure hold and moves to `TargetPrepared` at revision n+1. The page
   count is never carried: the final page's index fixes it and the root
   binds it.
3. After a commit decision: `ApplyReleaseTargetPage` (operation 21) for
   pages 0 to n−2, then `ApplyReleaseTarget` for page n−1. Each command
   loads only its own page's rows, publishes them at the decision's
   commit timestamp, and deletes that page's payload and intent rows.
   The first release moves the control to `TargetReleasing`. Every
   release advances `PagesReleased` and the revision by one; the final
   one advances it by two, releases the closure hold, decrements the
   active count and moves to `TargetReleased`.
4. Abort uses `AbortReleaseTargetPage` (operation 22) and a paged
   `AbortReleaseTarget` the same way, with deletes only. It is valid
   from `TargetStaged` (voted no, or never voted because the statement
   died mid-stream), from `TargetPrepared`, and continues a releasing
   abort. An abort can never follow an apply release, nor the reverse:
   the direction is fixed by the first release page.

A paged control only moves by paged commands, and an unpaged one only
by unpaged commands.

## Page boundaries

### Keys never span pages

A key can appear more than once in one relation batch. `planMutations`
folds the repeats into one final mutation, in order, and a check that
shares a key is invalid caller data. A split must not separate those
mutations, or two pages would plan the same key independently.

The participant store emits each key once per relation: the interactive
workspace folds a key's writes into one intent, and the read checks skip
written keys. The splitter (`splitTargetPages` in
`gateway/replicated_paged_target.go`) therefore cuts the canonical,
key-sorted relation batches on mutation count and estimated bytes:

1. Fill a page with the next mutations of the current relation until it
   holds `MaxDistinctMutations` for that relation, or its estimated
   bytes would pass the single-command budget less
   `PagedTargetPageFramingBytes`.
2. A relation that does not fill a page shares it with the next one.
3. A single mutation larger than one page is refused with `54000`
   before anything is proposed.

A key that did repeat across pages would meet its own intent, which the
machine refuses as a no vote (below), so a faulty split aborts and never
corrupts.

Relation batches keep ascending relation order across and within pages.
A page holds at most one batch per relation. Page boundaries are a pure
function of the ordered mutation list and the two bounds, so replay
rebuilds identical pages (see [Recovery](#recovery)).

### A duplicate key across pages is a NO vote

The machine cannot trust the gateway's split. Today
`planTargetStagePrepared` returns `ErrTransactionStateCorrupt` when a
key already holds an intent owned by the same transaction. On a paged
target that would let a faulty or malicious caller halt every replica.

A stage page that meets its own transaction's intent therefore records a
deterministic refusal, `ResultUniqueIndexViolation` for a unique global
index relation and `ResultIndexConflict` otherwise. The same rule
applies to the two-mutations-one-unique-entry case that `planMutations`
already reports within one command. A refused page writes no rows of its
own, keeps the earlier pages' rows and intents, and leaves the control in
`TargetStaged` with `PrepareResultCode` set. Every later stage page is a
no-op that returns the recorded code. The final `StagePrepareTarget`
votes no with that code. Only paged aborts then remove the earlier
pages' rows.

A foreign intent, a failed condition and a route drain under way are
refused the same way, with today's codes.

## Gateway

The interactive coordinator (`BEGIN`/`COMMIT`, `COPY`, and autocommit
statements that leave the one-request path) drives every participant
through `ReplicatedShardParticipantStore`:

- **Stage.** `StageIntents` builds the canonical batches, splits them,
  and sends one `StagePrepareTargetPage` per page and a final
  `StagePrepareTarget`, all bound to the chain root. A refusal before
  apply, or a no vote on a later page, aborts the staged pages at once;
  an ambiguous failure keeps the stage so the coordinator's abort
  removes them.
- **Resolve.** `ResolveIntent` releases or aborts page by page. The
  stager knows the target's revision and counters, so it needs no
  recovery read. A conflicting answer, or a resolver that did not stage
  (a restarted gateway), reads `PagesStaged`, `PagesReleased` and the
  revision under the gateway's internal authority and resumes there.
  If every attempt reports an unavailable leader or an explicit
  unavailable refusal, a restarted gateway waits and rereads the durable
  counters. This extra retry window lasts up to five seconds or the
  caller's deadline, whichever comes first. The decision stays fixed.
  Ambiguous outcomes and authorization failures end this retry loop.
- **One group.** The one-round `ApplySingleTarget` is one command, so a
  group whose write set and read checks pass one page leaves the 1PC
  lane before reserving anything (`ErrSingleGroupNeedsTwoPhase`) and
  commits through the paged two-phase path. CockroachDB makes the same
  choice: its 1PC fast path applies only when the whole batch is one
  Raft command.
- **Read checks.** Every serializable read check is replicated; none
  falls back to a point read at a count or byte bound. A read set
  larger than one command validates as a sequence of check-only
  commands with derived identities. Each runs after the write intents
  are staged, so splitting it changes nothing a single command would
  prove.
- **Autocommit.** The durable request ledger stays the one-round lane
  for statements whose targets fit one command each. A statement it
  refuses with the mutation or byte bound, which it does before staging
  anything, reruns in its own interactive transaction, so the fast path
  is an optimisation, never a limit. The general UPDATE fallback, which
  commits one request per row, never reruns.

Compared with the systems that commit large transactions well:

| System | Large-transaction shape | Ceiling |
| --- | --- | --- |
| CockroachDB | Intents written in pipelined batches; 1PC only when one batch | `kv.transaction.max_intents_bytes` condenses spans; no row cap |
| Spanner | Buffered mutations sent at commit | 80,000 mutations per commit |
| FoundationDB | Whole write set in one commit batch | 10 MB per transaction |
| TiKV | Pipelined prewrite in batches, primary lock decides | none for large transactions |
| vibedb | Pages of one command each; chain-rooted vote; paged release | none; gateway workspace and participant spill past bounded heaps |

## Chained digest

Each replica must verify the whole write set, not only each page.
`MutationDigest` in every command of a paged target is the chain root:

```text
c_0 = SHA-256("vibedb/txn/page-chain\x00" || txn ID)
c_{i+1} = SHA-256(c_i || i as u64 || D_i)
MutationDigest = SHA-256("vibedb/txn/page-root\x00" || c_n || n as u64)
```

`D_i` is the canonical mutation digest of page i, the value the outer
decoder computes for one command (`replication/command.go`). The
machine recomputes it from the page's relation bytes
(`CommandView.RelationMutationDigest`); no command carries it, so a
caller cannot lie about it. The outer decoder skips its single-command
digest compare for a paged command, because the header holds the root.

The control stores `c_i` after each stage page. The final
`StagePrepareTarget` extends the chain with its own page and compares
the root with `MutationDigest`. A gap, a reordering, a missing page or a
substituted page fails that check and the target votes no. The
coordinator record binds the root, so the coordinator and every target
agree on the full set without either seeing all of it.

The n = 1 case never uses the chain: its `MutationDigest` stays the
single-page digest. A paged root cannot collide with a single-page digest
because the domains differ.

## Why every release succeeds after a yes vote

After the decision, a release re-plan whose result is not
`ResultApplied` is corruption. That rule stays, so a yes vote must
guarantee every release page applies. Three facts carry it.

1. **Planning is per key.** `planMutations` reads only each mutation's
   own key in its own relation. Global index entries are their own keys.
   Pages are key-disjoint, so planning one page never reads another
   page's keys.
2. **Intents freeze each page's keys.** From a page's stage to its
   release, every key the page writes holds this transaction's intent.
   Direct writes check `transactionBatchBlocked` and stage commands
   check intents, so no other writer changes those keys. A page's
   release re-plan sees exactly the values its stage saw.
3. **Capacity is per page.** Each stage page builds its own finish plan
   and runs `checkTransitionCapacity` against it, as the single-page
   prepare does today. Apply-batch capacity is a per-command bound, and
   a page's release batch is the same size as the one checked. The
   active control holds the route-gate drain (`syncRouteGateHolds`), so
   no split capture starts and adds capture rows to a release.

Fact 2 holds for every write lane: user rows change only through
`planMutations`, whose two callers (the mutation batch lane and stored
transaction planning) both refuse a key under any live intent, and the
single-target lane checks `transactionBatchBlocked` first.
`TestPagedIntentBlocksEveryWriteLane` pins the mutation, single-target
and two-phase lanes against a paged intent.

Constraints are key-local, so no page needs another page's state:
replicated local unique indexes are refused at registration, and a
unique global index entry is its own key. Two rows of one transaction
that claim one unique entry from different pages meet as a cross-page
duplicate key and vote `ResultUniqueIndexViolation`.

## Readers see all or nothing

- Range and scan reads refuse while an intent row exists in the tables or
  the primary-key range they read (`data_read_intents.go`). Unreleased
  pages keep their intents, so no current-time scan observes a
  half-released target.
- Point reads refuse a key that still holds an intent. A key in an
  already-released page returns its committed value. A read after the
  commit decision must see that value, and the same visibility exists
  today after group A releases and before group B does.
- `AS OF` reads need the closed timestamp to reach their time.
  `targetHoldsClosure` must also cover `TargetReleasing` with the
  prepare timestamp, and the hold must be rebuilt on open from a
  releasing control. The hold is released only by the final release, so
  no `AS OF` read at or after the commit time runs between pages.
- Every release page publishes at the decision's commit timestamp, even
  when foreign entries interleave. The page's entry clock is raised to
  the commit timestamp exactly as `ApplyReleaseTarget` does today
  (`planTargetTransition`). The test shape is the multi-group case in
  `closed_timestamp_history_test.go`, with one group's pages interleaved
  with foreign writes.

## Recovery

### A durable anchor exists before the first page

Intents without a durable owner refuse scans forever, so no page may be
staged before something durable can drive its abort.

- **Coordinator group target.** `BeginPrepareCoordinator` already fuses
  coordinator creation with its own group's prepare. For a paged own
  target it carries page 0 in stage-only form. The coordinator record
  and the staged page 0 become durable in one entry. The later pages and
  the final prepare follow on the same group. Recovery lease
  checks and abort reach a staged own target as they reach a prepared
  one.
- **Other targets.** They are staged only after the coordinator record
  exists, as today. A target that is staged but not prepared is still
  covered by the coordinator's abort.
- **Request ledger.** The sealed program is durable before any wave, so
  ledger recovery can always find and abort the transaction.

### The single-group `COPY` lane

`ApplySingleTarget` is one terminal proposal with no coordinator and no
intents, so it cannot be paged. A single-group request whose target has
more than one page takes the two-phase lane instead. Its coordinator is
the target's own group, created by `BeginPrepareCoordinator` with page 0
as above. Small single-group requests keep `ApplySingleTarget`
unchanged. The extra cost of a paged single-group request is one
coordinator record and the decision and retirement entries, which are
small next to the page count.

### Resuming after a crash

All progress is in the replicated control row:

- `PagesStaged`, the page chain and the recorded refusal while staging
- `PagesReleased` while releasing or aborting

Each paged command carries its page index. A command whose index differs
from the recorded counter is a conflict no-op. An exact duplicate of the
last applied page returns its recorded result through the existing
retry witness (`LastOperation`, `LastExpectedRevision`,
`LastCommandDigest`). The control revision advances by one per page, so
a replayed or reordered command can never apply twice.

The recovery read returns `Paged`, `PagesStaged` and `PagesReleased`.
With those, a gateway or the recovery service resumes a stage, release
or abort at the next page. A crash
between release pages therefore never loses the decision: the decision
is durable at the coordinator, and the released prefix is durable at the
target.

A release needs no gateway state: every staged page is already on its
target, and a release page names only its index. So after the decision
a recovering gateway resumes each target's release from `PagesReleased`.
Before the decision, a gateway that loses a streamed statement aborts
the staged pages and the client retries; the gateway never has to hold
or seal the statement's whole write set to recover it.

## Bounds

There is no ceiling on one transaction. Every field on the path that
grows with it is a `uint64` and is checked for overflow, never wrapped:

| Field | Where | Width |
| --- | --- | --- |
| Page index | command payload | u64 (`^0` reserved) |
| `PagesStaged`, `PagesReleased` | control extension | u64 |
| `PayloadCount` (mutations), `PayloadBytes` | control extension, header | u64 |
| Resident mutation and intent bytes | control | u64 |
| Revision, expected revision | control, command | u64 |
| Affected rows | control | i64, overflow refused |
| Group resident bytes, payload and intent rows | state | u64 |
| Recovery summary page counters | recovery read wire | u64 |
| Page row key | `0x13 · txn · page u64 BE · relation u16 BE` | fixed 27 bytes |

The unpaged controls have a 380-byte header (the last 8 bytes are the
control's begin wall, which the reclaim floor uses); a paged
control adds a 24-byte extension (`PagesStaged`, `PagesReleased`, full
`PayloadCount`). `MaxTransactionResidentBytes` (128 MiB) still bounds an
unpaged target, which is one command anyway; it does not apply to a
paged target. The group state's resident counter has no upper bound.

The bounds that remain are per page and per process:

- **Per page.** One page is one apply batch, so it must fit the group's
  frozen apply profile, exactly as one command does today. The system
  table limits derive from the paged framing (the larger row key and
  control), so a page at the per-relation bound always fits. A page that
  would not fit its release batch is refused at admission while nothing
  of it is durable.
- **Memory.** The machine plans, releases and reopens one page at a
  time. `loadTransactionPagePayloads` scans one `(txn, page)` prefix.
  The reopen scan authenticates paged targets with one page's hash state
  and an order-independent multiset digest of `(relation, key hash)`
  for rows and intents, so it keeps no per-key map for paged targets.
- **Disk.** Staged rows and intents are resident until their page
  releases.

## Terabyte transactions

The target is one RF3 `INSERT`, `UPDATE`, `COPY` or transaction of
several terabytes. The machine encodings above are ready for it: nothing
on the replicated path caps the page count or the totals. The work that
is still proportional to transaction size, and how the systems that do
this best handle it:

- **Data is written three times** (log entry, staged page row, publish).
  CockroachDB sideloads `AddSSTable` payloads out of the Raft log and
  ingests the file; TiKV ingests SSTs through its import service. The
  page command can carry an SST reference with the same chain digest,
  so a page is written once and ingested on release. Follow-up.
- **The Raft log.** Pages are ordinary entries and the log truncates as
  they apply, like any entry. A follower that falls behind receives a
  snapshot that includes the staged pages; snapshots must stream in
  chunks, as CockroachDB's and TiKV's do, so a lagging follower catches
  up mid-transaction. Follow-up.
- **Intents keep a copy of each key.** CockroachDB writes the intent as
  the provisional value itself (one copy) and resolves it
  asynchronously after commit; Spanner holds locks at the leader and
  buffers writes until commit. Here the intent row holds the key and
  the page row holds the value, and release publishes the page.
  Asynchronous resolution (commit visible at the decision, pages
  published in the background) removes the release from the commit
  path. Follow-up.
- **Reopen** reads and hashes every resident staged row once.
- **Visibility.** Current-time scans of the group refuse while any
  intent is resident, and the closure hold pins `AS OF` reads at the
  prepare timestamp until the final release. An active paged control
  also holds the group's route drain for the same span. CockroachDB
  bounds the equivalent effect with intent resolution batches and
  separated lock tables.
- **Backpressure.** Each page is one proposal through the ordinary
  admission path, so one transaction cannot take more than its share of
  the proposal pipeline; the gateway paces pages per target. Fairness
  across transactions on a hot group is a gateway scheduling question
  and is tracked with the emitter.
- **Resume.** A crash or leader change resumes a prepare or release from
  `PagesStaged` and `PagesReleased`, which the recovery read returns.
- **Liveness.** A phase 1 of any length keeps the interactive
  coordinator record's lease alive from its own traffic: each stage page,
  each chunk of the build pass and each read-validation chunk renews the
  lease inline once a third of it has passed, so another gateway's
  recovery never pushes a commit that is still staging, and no timer
  runs.

### Measured throughput

`TestRF3CommitScale` (`gateway/rf3_commit_scale_test.go`, gated by
`VIBEDB_RF3_SCALE_ROWS` and `VIBEDB_RF3_SCALE_PAD`) commits one
interactive `INSERT` on the in-process harness: two groups of three
replicas, WAL-backed apply as in production. It reports rows/s, MB/s
per group, days per TB, per-operation latency percentiles, a
per-second timeline, command bytes, allocated disk growth and the
store's checkpoint counters.

Six thousand rows, macOS (`F_FULLFSYNC`), six replicas on one SSD:

| Pad | Commit | Rows/s | MB/s per group | Days per TB per group | Disk growth | Stage gap p50 / p99 | Release gap p50 / p99 |
|---|---|---|---|---|---|---|---|
| 100 B | 9.5 s | 633 | 0.04 | 295 | 2.8x logical | 58 / 348 ms | 463 ms / 4.2 s |
| 2,000 B | 7.2 s | 837 | 0.85 | 13.7 | 5.8x logical | 57 / 436 ms | 526 / 667 ms |

The cost is per 256-document store transaction, not per byte, and not
Raft: Raft log sync is about 3% of the syscall wait. Of 144 store
updates during the commit, 96 forced a checkpoint-group fold. Sixty
came from a tail split that could not be reserved, and 36 from a
structural split that requires a certified cut. Each fold syncs the
device, reclaims the free tail, merges underfilled leaves and punches
holes. Larger pages and pipelining cannot lift this: the store's batch
reservation is per document (1,024 documents already reserves 104 MB
resident per table), and apply is serial per group. The store fix is a
leaf split that does not fold the group, checkpoints by byte budget,
and sorted-run ingest into WAL-backed group members. It is tracked
separately, and the RF3 changes above (byte-sized pages, pipelined
pages, coalesced apply, sideloaded runs) build on it.

## Cost while pages are in flight

Current-time scans wait while an intent row exists in the tables or the
primary-key range they read; a transaction's own scan refuses with `ErrReplicatedReadIntentActive`. A
100,000-row target in one relation is 391 stage pages and 391 release
pages, so such scans are held up for about 782 committed Raft
entries instead of 2. At the measured per-page cost above (a median
of about 60 ms per stage page and 500 ms per release page per group),
that is roughly three and a half minutes. Point reads of other keys, and `AS OF` reads before the
prepare timestamp, keep working.

## Compatibility

vibedb is unreleased, so the new operations ship ungated, as
the retired `ReplicatedPulseCoordinator` did (e5beeb42a): a cluster restarts onto one
binary. There are no old replicas to protect.

- The new operations take the next free codes after
  the retired `ReplicatedPulseCoordinator` slot (20, 21, 22). The paged flag is byte 10
  of the VTRC header; an unpaged command keeps it zero, so its bytes,
  digest and client sequence are unchanged.
- `TargetReleasing` is appended after `TargetReleased` (value 6).
- A paged control is recognised by its 404-byte header; an unpaged
  control has the 380-byte header.
- The recovery summary grows from 146 to 162 bytes with the two page
  counters and a paged flag bit, and to 170 with the control's begin wall.
- `deterministicBundleApplySemantics` is not edited. The paged grammar
  and records have their own golden digests
  (`TestReplicatedPagedGolden`, `TestPagedRecordGolden`).

## Implementation order

1. **Machine.** Done: codec and control fields, page-keyed rows and the
   one-page scan, stage, release and abort pages, the duplicate-key NO
   vote, the closure hold in `TargetReleasing`, recovery read fields,
   bounded reopen verification and golden vectors.
2. **Gateway.** Done: the splitter, paged stage, release and abort in
   the interactive participant, the single-group lane switch, replicated
   read checks at any count, autocommit escalation, and removal of the
   `COPY` and read-check caps. [Transactions](../transactions.md),
   [pgwire](../api/pgwire.md) and [limits](../reference/limits.md)
   describe the result.
3. **Write-set spill.** A disk-backed interactive workspace and staging
   that streams pages from it, so the gateway's memory stays bounded and
   the coordinator's key and byte limits go away. Process tests commit,
   `COPY` and roll back 1,000,000 rows on `cluster dev` with bounded
   RSS.
4. **Terabyte follow-ups.** Sideloaded page payloads, chunked snapshot
   streaming, and asynchronous release, as listed above.
