# Paged transaction targets

[Documentation](../README.md) / [Design](README.md) / Paged transaction targets

Status: the replicated state machine implements paged targets (commands,
states, page rows, chain, release, abort, recovery reads, and reopen checks),
and the gateway's interactive participant stages, releases, and aborts them
(see [Gateway](#gateway)). The 256-row ceiling is removed from RF3
transactions, autocommit statements, and `COPY`, as are the coordinator's key
and byte limits: both the gateway workspace and participant spill past bounded
heaps and stream large group write sets from scratch files. Each page remains
one Raft consensus round of at most 256 mutations per table, bounding
throughput rather than transaction size.

During staging, each apply plan allocates a single packed buffer for the
page's intent keys and records (sized by key count and lengths, while document
bodies remain in the mutation payload); release packs only the keys required
for deletion. Each record carries its own length and checksum without altering
on-disk encoding. Duplicate detection reserves two 32-bit row offsets per
mutation, comparing full stored keys on hash matches and raw keys on duplicate
stages so probe order cannot affect write order. The gateway copies an
interactive batch once before staging, sharing immutable key bytes across
preimage and scalar-type maps until resolution; streamed transactions
serialize each chunk before reusing the input buffer.

Previously, an RF3 transaction could modify at most 256 rows per table per
shard group (`replicatedstate.MaxDistinctMutations`), causing a 257-row `COPY`
into one group to fail with `54000`. Paged targets lift that ceiling without
enlarging the per-command bound that governs apply batches, command digests,
and frozen capacity profiles. Every count on the path is a `uint64`, leaving
only per-page apply limits and available store space as bounds.

## Where the limit bit

Gateway profiles already permit 50,000 to 10 million mutations per transaction
(`gateway/profile.go`); the binding ceiling was strictly per command:

- `appendReplicatedSQLMutation` (`gateway/replicated_sql_transaction.go`)
  refuses a 257th mutation for one relation in one group (retained for the
  one-request lane only, triggering escalation to the interactive path).
- The participant store (`gateway/replicated_participant_store.go`) fell back
  from read checks to point reads at the same bound.
- `postgresSession.CopyRowLimit` (`gateway/pgwire.go`) rejected `COPY` inputs
  over 256 rows up front, and `matview_rows.go` populates materialized views
  in separately committed 256-row batches before binding the view name.

Both the request-ledger (autocommit) lane and the interactive coordinator emit
the same participant commands: `BeginPrepareCoordinator`,
`StagePrepareTarget`, `ApplyReleaseTarget`, `AbortReleaseTarget`, and
`ApplySingleTarget`. While `vibedb.copy_chunk_rows` splits large `COPY`
inputs into independent commits, that path is not atomic.

## Why one command cannot grow

A target's write set travels inside a single `StagePrepareTarget` and
publishes inside a single `ApplyReleaseTarget`. Because each becomes one
durable apply batch that must fit the page cache as a single atomic
publication, the bound is structural and large write sets must cross the log
across multiple commands.

## Shape

Targets fitting on a single page emit the exact existing commands, bytes, and
digests with zero overhead. Targets spanning `n ≥ 2` pages emit the following
sequence under the transaction's client identity, setting each paged command's
client sequence to its expected revision plus one so sequences rise
monotonically with the control:

1. `StagePrepareTargetPage` (operation 20) for pages `0..n−2`. Page 0 creates
   the control in `TargetStaged` at revision 1; page `i` expects revision `i`
   and advances to `i+1`. Each page carries at most `MaxDistinctMutations`
   mutations per relation within the group's frozen apply profile, keys its
   payload rows by `(txn, page, relation)`, writes intents as usual, and
   updates `PagesStaged` and the running page chain.
2. `StagePrepareTarget` for page `n−1`. It requires the page index to equal
   `PagesStaged`, extends the chain, and compares the root against
   `MutationDigest`. On match, it records the prepare timestamp and closure
   hold and transitions to `TargetPrepared` at revision `n+1`. The page count
   is omitted because the final page's index fixes it and the root binds it.
3. After a commit decision, `ApplyReleaseTargetPage` (operation 21) runs for
   pages `0..n−2`, followed by `ApplyReleaseTarget` for page `n−1`. Each
   command loads only its own page's rows, publishes them at the decided
   commit timestamp, and deletes that page's payload and intent rows. The first
   release moves the control to `TargetReleasing`; each page advances
   `PagesReleased` and revision by 1, and the final page advances revision by
   2, clears the closure hold, decrements the active count, and enters
   `TargetReleased`.
4. Abort mirrors release using `AbortReleaseTargetPage` (operation 22) and a
   paged `AbortReleaseTarget` (deletes only), valid from `TargetStaged`
   (after a no vote or mid-stream death), `TargetPrepared`, or an in-progress
   abort release. Apply releases and abort releases cannot interleave because
   the first release page locks the direction.

Paged controls accept only paged commands, and unpaged controls accept only
unpaged commands.

## Page boundaries

### Keys never span pages

Within a single relation batch, `planMutations` folds duplicate keys into one
final mutation in order, and checks sharing a key with a mutation are invalid
caller data; splits must never divide the same key across two pages where each
would plan independently. The participant store emits each key once per
relation (folding interactive writes into one intent and excluding written
keys from read checks). `splitTargetPages` (`gateway/replicated_paged_target.go`)
slices canonical key-sorted relation batches by count and byte estimate:

1. Append mutations from the current relation until hitting
   `MaxDistinctMutations` for that relation or exceeding the single-command
   budget minus `PagedTargetPageFramingBytes`.
2. Pack subsequent relations into remaining space within the same page.
3. Reject any single mutation larger than one page with `54000` before
   proposing anything.

If a faulty split ever repeated a key across pages, it would collide with its
own intent and produce a deterministic no vote (below) rather than corruption.
Relation batches stay in ascending relation order within and across pages with
at most one batch per relation per page, making boundaries a pure function of
the ordered mutations and bounds so replay reproduces identical pages (see
[Recovery](#recovery)).

### A duplicate key across pages is a NO vote

Because the state machine cannot trust the gateway's splitter, encountering a
same-transaction intent in `planTargetStagePrepared` cannot trigger
`ErrTransactionStateCorrupt` (which would let a faulty caller halt every
replica). Instead, a stage page hitting its own transaction's intent records a
deterministic refusal—`ResultUniqueIndexViolation` for a unique global index
relation and `ResultIndexConflict` otherwise—matching the intra-command
duplicate-unique-entry rule in `planMutations`. The refused page writes no
rows, retains prior pages' rows and intents, and leaves the control in
`TargetStaged` with `PrepareResultCode` set; subsequent stage pages no-op and
echo that code, the final `StagePrepareTarget` votes no with it, and only
paged aborts clean up the earlier pages. Foreign intents, failed conditions,
and active route drains continue returning their existing refusal codes.

## Gateway

The interactive coordinator (`BEGIN`/`COMMIT`, `COPY`, and autocommit
statements escalating off the one-request path) drives participants via
`ReplicatedShardParticipantStore`:

- **Stage.** `StageIntents` builds canonical batches, splits them, and sends
  one `StagePrepareTargetPage` per page plus a final `StagePrepareTarget`
  bound to the chain root. Pre-apply refusals or later-page no votes abort
  staged pages immediately; ambiguous failures leave staged state for the
  coordinator's abort to clean up.
- **Resolve.** `ResolveIntent` releases or aborts page by page. The staging
  gateway already tracks revision and counters and skips recovery reads,
  whereas a conflicting reply or a restarting gateway reads `PagesStaged`,
  `PagesReleased`, and revision under internal authority and resumes there. If
  every attempt reports an unavailable leader or explicit unavailable refusal,
  a restarted gateway waits and rereads durable counters for up to five
  seconds (or the caller deadline, if shorter) with the decision fixed;
  ambiguous outcomes and authorization failures exit the retry loop.
- **One group.** Because `ApplySingleTarget` is one command, a single group
  whose write set and read checks exceed one page exits the 1PC lane before
  reserving anything (`ErrSingleGroupNeedsTwoPhase`) and commits via paged
  two-phase commit—matching CockroachDB's restriction of 1PC to single-batch
  commits.
- **Read checks.** Every serializable read check is replicated with no
  count/byte fallback to point reads; read sets larger than one command emit
  check-only commands with derived identities after write intents are staged,
  preserving single-command semantics.
- **Autocommit.** The request ledger remains the fast lane for statements
  whose targets fit one command each; statements rejected pre-staging for
  mutation or byte bounds rerun inside their own interactive transaction,
  making the ledger an optimization rather than a ceiling (the general
  per-row `UPDATE` fallback never reruns).

| System | Large-transaction shape | Ceiling |
| --- | --- | --- |
| CockroachDB | Intents written in pipelined batches; 1PC only when one batch | `kv.transaction.max_intents_bytes` condenses spans; no row cap |
| Spanner | Buffered mutations sent at commit | 80,000 mutations per commit |
| FoundationDB | Whole write set in one commit batch | 10 MB per transaction |
| TiKV | Pipelined prewrite in batches, primary lock decides | none for large transactions |
| vibedb | Pages of one command each; chain-rooted vote; paged release | none; gateway workspace and participant spill past bounded heaps |

## Chained digest

To bind the complete write set rather than isolated pages, every command of a
paged target stores the chain root in `MutationDigest`:

```text
c_0 = SHA-256("vibedb/txn/page-chain\x00" || txn ID)
c_{i+1} = SHA-256(c_i || i as u64 || D_i)
MutationDigest = SHA-256("vibedb/txn/page-root\x00" || c_n || n as u64)
```

Here `D_i` is the canonical mutation digest of page `i` as computed by the
outer decoder (`replication/command.go`). Because the state machine recomputes
`D_i` from the page's relation bytes (`CommandView.RelationMutationDigest`)
rather than trusting a caller-supplied field—and the outer decoder skips its
single-command digest check for paged commands—the control accumulates `c_i`
per stage page and the final `StagePrepareTarget` verifies the computed root
against `MutationDigest`. Gaps, reorderings, omissions, or substituted pages
fail the check and vote no, while the coordinator binds the root so neither
coordinator nor targets need to observe the full write set at once. Single-page
(`n = 1`) targets bypass the chain under a distinct hash domain, preventing
cross-mode collisions.

## Why every release succeeds after a yes vote

Post-decision, any release re-plan returning anything other than
`ResultApplied` signals corruption, so a yes vote must guarantee every release
page succeeds:

1. **Planning is per key.** `planMutations` inspects only each mutation's own
   key in its own relation (global index entries are distinct keys). Because
   pages are key-disjoint, planning one page never reads another's keys.
2. **Intents freeze each page's keys.** Between staging and release, every key
   carries this transaction's intent. Direct writes check
   `transactionBatchBlocked` and stage commands check intents, preventing
   intervening edits so release re-planning observes identical prior values.
3. **Capacity is per page.** Each stage page constructs its finish plan and
   runs `checkTransitionCapacity` just like a single-page prepare, and its
   release batch matches the checked size. Active controls hold the route-gate
   drain (`syncRouteGateHolds`), blocking split capture from injecting capture
   rows into a release.

Fact 2 covers every write lane because user rows mutate exclusively through
`planMutations` (whose mutation-batch and stored-transaction callers reject
keys under live intents) and the single-target lane checks
`transactionBatchBlocked` first (`TestPagedIntentBlocksEveryWriteLane`).
Constraints are likewise key-local: replicated local unique indexes are
rejected at registration, and unique global-index entries are standalone keys
so cross-page duplicates vote `ResultUniqueIndexViolation`.

## Readers see all or nothing

- Range and scan reads fail while `TransactionIntentRows != 0` in the group
  (`data_read.go`), preventing current-time scans from observing partially
  released targets.
- Point reads refuse keys still carrying intents and return committed values
  for already-released pages—matching the post-decision visibility already
  present between releasing group A and releasing group B.
- `AS OF` reads wait for closure, so `targetHoldsClosure` covers
  `TargetReleasing` with the prepare timestamp (rebuilt on open from releasing
  controls) and clears only on the final release, blocking `AS OF` reads at or
  after commit time between pages.
- Every release page publishes at the decided commit timestamp even across
  interleaved foreign entries, raising the entry clock identically to
  `ApplyReleaseTarget` (`planTargetTransition`). The multi-group pattern in
  `closed_timestamp_history_test.go` tests this with interleaved foreign
  writes.

## Recovery

### A durable anchor exists before the first page

Because orphaned intents would block scans indefinitely, no page stages until
a durable owner can drive its abort:

- **Coordinator group target.** `BeginPrepareCoordinator` carries page 0 in
  stage-only form, persisting both the coordinator record and staged page 0 in
  one Raft entry; subsequent pages and the final prepare follow on the same
  group, and recovery lease checks and aborts cover staged own targets just
  like prepared ones.
- **Other targets.** Staged only after the coordinator record exists, so
  coordinator aborts clean up staged-but-unprepared targets as well.
- **Request ledger.** The sealed program is durable before any wave executes,
  ensuring ledger recovery can always locate and abort the transaction.

### The single-group `COPY` lane

Because `ApplySingleTarget` is a single terminal command with no coordinator
or intents, single-group requests spanning multiple pages automatically enter
the two-phase lane with their own group as coordinator (page 0 carried in
`BeginPrepareCoordinator`), leaving small single-group requests on
`ApplySingleTarget`. The extra cost is limited to one coordinator record,
decision, and retirement.

### Resuming after a crash

All progress lives inside the replicated control row (`PagesStaged`, page
chain, and refusal code while staging; `PagesReleased` while releasing or
aborting). Each paged command embeds its page index: mismatches become
conflict no-ops, exact duplicates of the last applied page return their cached
result through the retry witness (`LastOperation`, `LastExpectedRevision`,
`LastCommandDigest`), and monotonic revision increments prevent replay or
reordering from double-applying.

Recovery reads expose `Paged`, `PagesStaged`, and `PagesReleased`, allowing
gateways or the recovery service to resume staging, release, or abort at the
exact next page. Crashes between release pages never lose the commit decision
(durable at the coordinator) or the released prefix (durable at the target),
and release pages carry only an index—requiring zero gateway state to finish.
Pre-decision crashes abort staged pages so clients can retry without the
gateway buffering or sealing entire write sets.

## Bounds

No ceiling applies to a single transaction; every scaling field is a
`uint64` checked for overflow rather than wrapped:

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

Unpaged controls carry a 380-byte header (ending with the 8-byte begin wall
used by the reclaim floor); paged controls append a 24-byte extension
(`PagesStaged`, `PagesReleased`, full `PayloadCount`).
`MaxTransactionResidentBytes` (128 MiB) still bounds unpaged single-command
targets but does not apply to paged targets, and group resident counters are
unbounded.

Only per-page and per-process bounds remain: each page must fit the group's
frozen apply profile (system table limits account for paged framing so pages
at the per-relation bound always fit, and oversized release batches fail
pre-durability at admission); memory stays bounded because planning, release,
and reopen inspect one page at a time (`loadTransactionPagePayloads` scans one
`(txn, page)` prefix, and reopen verifies paged targets with a single page's
hash state plus an order-independent multiset digest of `(relation, key hash)`
for rows and intents rather than a per-key map); and on disk, staged rows and
intents remain resident until their page releases.

## Terabyte transactions

Although the replicated encodings place no cap on page count or total size,
several aspects still scale with transaction size and have planned follow-ups:

- **Three writes per byte** (log entry, staged page row, publish). Like
  CockroachDB's sideloaded `AddSSTable` payloads and TiKV's SST import, a
  follow-up can replace inline page bodies with SST references under the same
  chain digest so pages write once and ingest on release.
- **Raft log.** Pages flow as normal entries and truncate on apply; lagging
  followers need chunked snapshot streaming (follow-up) to catch up
  mid-transaction.
- **Duplicate key copies in intents.** Unlike CockroachDB (provisional intent
  values resolved asynchronously) or Spanner (leader locks with buffered
  writes), intents currently store keys separately from page payload rows;
  background post-decision resolution is a follow-up to remove release from
  the commit path.
- **Reopen** still reads and hashes every resident staged row once.
- **Visibility.** Current-time group scans fail while any intent is resident,
  closure holds pin `AS OF` reads at prepare time until final release, and
  active paged controls hold the route drain over the same interval (whereas
  CockroachDB narrows this with intent resolution batches and separate lock
  tables).
- **Backpressure.** Pages traverse the normal proposal admission path, paced
  per target by the gateway; cross-transaction fairness on hot groups is
  tracked with the emitter.
- **Resume.** Crashes and leader changes resume from durable `PagesStaged` and
  `PagesReleased` counters returned by recovery reads.
- **Liveness.** Phase 1 refreshes the interactive coordinator record's lease
  inline from stage pages, build passes, and read-validation chunks once a
  third of the lease elapses, preventing background push-aborts without
  timers.

### Measured throughput

`TestRF3CommitScale` (`gateway/rf3_commit_scale_test.go`, gated by
`VIBEDB_RF3_SCALE_ROWS` and `VIBEDB_RF3_SCALE_PAD`) commits one interactive
`INSERT` on an in-process harness with two three-replica groups and WAL-backed
apply. For 6,000 rows on macOS (`F_FULLFSYNC`, six replicas on one SSD):

| Pad | Commit | Rows/s | MB/s per group | Days per TB per group | Disk growth | Stage gap p50 / p99 | Release gap p50 / p99 |
|---|---|---|---|---|---|---|---|
| 100 B | 9.5 s | 633 | 0.04 | 295 | 2.8x logical | 58 / 348 ms | 463 ms / 4.2 s |
| 2,000 B | 7.2 s | 837 | 0.85 | 13.7 | 5.8x logical | 57 / 436 ms | 526 / 667 ms |

The bottleneck lies in per-256-document store transactions rather than byte
volume or Raft (Raft log sync accounts for roughly 3% of syscall wait). Out of
144 store updates, 96 triggered checkpoint-group folds—60 from unreservable
tail splits and 36 from structural splits needing certified cuts—each syncing
the device, reclaiming free tail space, merging underfilled leaves, and
punching holes. Larger pages and pipelining cannot lift that ceiling because
batch reservations scale per document (1,024 documents already reserve 104 MB
resident per table) and apply runs serially per group; the separate store fix
(non-folding leaf splits, byte-budgeted checkpoints, and sorted-run ingest)
underpins subsequent RF3 work (byte-sized pages, pipelined pages, coalesced
apply, and sideloaded runs).

## Cost while pages are in flight

While any intent row exists, current-time scans of the group return
`ErrReplicatedReadIntentActive`. A 100,000-row target in one relation takes
391 stage pages and 391 release pages—holding scans closed across roughly 782
committed Raft entries instead of 2 (approximately three and a half minutes at
the measured ~60 ms stage / ~500 ms release medians above). Point reads of
untouched keys and `AS OF` reads before the prepare timestamp stay available.

## Compatibility

Because VibeDB is unreleased, these operations ship ungated (following the
retired `ReplicatedPulseCoordinator` precedent in `e5beeb42a`): clusters
restart onto one binary with no legacy replicas to preserve.

- New operations claim the next free codes after the retired
  `ReplicatedPulseCoordinator` slot (20, 21, 22). Byte 10 of the VTRC header
  carries the paged flag, staying zero for unpaged commands so their bytes,
  digests, and client sequences remain identical.
- `TargetReleasing` appends after `TargetReleased` (value 6).
- Paged controls carry a 404-byte header vs. 380 bytes for unpaged controls.
- Recovery summaries grow from 146 to 162 bytes with the two page counters and
  paged flag bit, and to 170 bytes with the control's begin wall.
- `deterministicBundleApplySemantics` remains untouched; paged grammar and
  records carry standalone golden digests (`TestReplicatedPagedGolden`,
  `TestPagedRecordGolden`).

## Implementation order

1. **Machine.** Completed: codec and control fields, page-keyed rows and
   single-page scans, stage/release/abort pages, duplicate-key NO votes,
   `TargetReleasing` closure holds, recovery-read fields, bounded reopen
   verification, and golden vectors.
2. **Gateway.** Completed: splitter, paged stage/release/abort in the
   interactive participant, single-group lane switching, unbounded replicated
   read checks, autocommit escalation, and removal of `COPY` and read-check
   caps. See [transactions](../transactions.md), [pgwire](../api/pgwire.md),
   and [limits](../reference/limits.md).
3. **Write-set spill.** Disk-backed interactive workspace and streaming page
   emission removing coordinator key and byte caps; process tests commit,
   `COPY`, and roll back 1,000,000 rows on `cluster dev` with bounded RSS.
4. **Terabyte follow-ups.** Sideloaded page payloads, chunked snapshot
   streaming, and asynchronous release.
