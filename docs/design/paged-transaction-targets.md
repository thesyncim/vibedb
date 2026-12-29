# Paged transaction targets

[Documentation](../README.md) / [Design](README.md) / Paged transaction targets

One replicated command can carry at most 256 mutations per relation
(`replicatedstate.MaxDistinctMutations`), because a command becomes one atomic
apply batch. A paged target lets one participant of a distributed transaction
hold a write set of any size by staging it as a sequence of such commands. Each
page is one Raft consensus round; the last page votes, and release or abort
walks the same pages.

**Invariant.** A paged target votes yes only after every page is durable and
the state machine has recomputed the digest chain that binds them. After a yes
vote, every release page succeeds, and no reader observes a subset of the
transaction as its final state.

The [replicated state machine](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/transaction_paged_apply.go)
implements the commands, page rows, digest chain, release, abort, recovery
reads, and reopen checks. The gateway's interactive participant
([replicated_paged_target.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_paged_target.go)) emits
them. RF3 transactions, autocommit statements, and `COPY` therefore have no row
ceiling, and the coordinator has no key or byte ceiling: the gateway workspace
and the participant spill past bounded heaps and stream large group write sets
from scratch files. The 256-mutation command bound still governs apply batches,
command digests, and frozen capacity profiles, so it bounds throughput rather
than transaction size.

## Where the limit bit

Gateway profiles permit 50,000 to 10 million mutations per transaction
(`gateway/profile.go`), so the binding ceiling is the per-command bound. Two
places still observe it, and neither limits a transaction:

- The one-request planner
  ([replicated_sql_targets.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_sql_targets.go)) refuses
  a 257th mutation for one relation in one group with
  `ErrTransactionMutationLimit`. The refusal precedes any proposal and moves the
  statement to the interactive path.
- Materialized-view population
  ([matview_rows.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/matview_rows.go)) commits separate batches of
  at most 256 rows, or fewer when the batch reaches its byte bound, before it
  binds the view name.

The request-ledger (autocommit) lane and the interactive coordinator share the
participant commands `StagePrepareTarget`, `ApplyReleaseTarget`, and
`AbortReleaseTarget`, and use `ApplySingleTarget` when one group holds the whole
transaction. `vibedb.copy_chunk_rows` splits a large `COPY` input into
independent commits; that setting trades atomicity for smaller transactions and
is not needed to exceed 256 rows.

## Why one command cannot grow

A target's write set travels inside a single `StagePrepareTarget` and
publishes inside a single `ApplyReleaseTarget`. Because each becomes one
durable apply batch that must fit the page cache as a single atomic
publication, the bound is structural and large write sets must cross the log
across multiple commands.

## Shape

A target that fits on a single page uses the unpaged commands and pays no
overhead. A target spanning `n ≥ 2` pages emits the following sequence under
the transaction's client identity, setting each paged command's client sequence
to its expected revision plus one so sequences rise monotonically with the
control:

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
   A mismatched root votes no with `ResultIndexConflict`.
3. After a commit decision, `ApplyReleaseTargetPage` (operation 21) runs for
   pages `0..n−2`, followed by `ApplyReleaseTarget` for page `n−1`. Each
   command loads only its own page's rows, publishes them at the decided
   commit timestamp, and deletes that page's payload and intent rows. The first
   release moves the control to `TargetReleasing`; each page advances
   `PagesReleased` and the revision by 1, and the final page advances the
   revision by 2, clears the closure hold, decrements the active count, and
   enters `TargetReleased`.
4. Abort mirrors release using `AbortReleaseTargetPage` (operation 22) and a
   paged `AbortReleaseTarget` (deletes only), valid from `TargetStaged`
   (after a no vote or mid-stream death), `TargetPrepared`, or an in-progress
   abort release. Apply releases and abort releases cannot interleave because
   the first release page locks the direction.

```mermaid
stateDiagram-v2
    [*] --> Staged: page 0 accepted
    [*] --> Released: page 0 refused, or abort fence
    Staged --> Staged: page i, or recorded no vote
    Staged --> Prepared: final page proves the chain
    Prepared --> Releasing: first apply or abort page
    Staged --> Releasing: first abort page
    Releasing --> Releasing: next page, same direction
    Releasing --> Released: final page
    Staged --> Released: abort of the only staged page
```

Paged controls accept only paged commands, and unpaged controls accept only
unpaged commands.

## Page boundaries

### Keys never span pages

Within a single relation batch, `planMutations` folds duplicate keys into one
final mutation in order, and checks sharing a key with a mutation are invalid
caller data; splits must never divide the same key across two pages where each
would plan independently. The participant store emits each key once per
relation (folding interactive writes into one intent and excluding written
keys from read checks). `splitTargetPages` slices canonical key-sorted relation
batches by count and byte estimate:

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
same-transaction intent cannot raise `ErrTransactionStateCorrupt`, which would
let a faulty caller halt every replica. Instead, a stage page hitting its own
transaction's intent records a deterministic refusal—`ResultUniqueIndexViolation`
for a unique global index relation and `ResultIndexConflict` otherwise—matching
the intra-command duplicate-unique-entry rule in `planMutations`. Foreign
intents, failed conditions, and active route drains use the same path with their
own refusal codes.

What a refusal leaves behind depends on the page that met it:

| Refused page | Durable result | Cleanup |
| --- | --- | --- |
| Page 0 | A `TargetReleased` witness carrying the vote; no payload row, intent, or active transaction | None |
| Any later page | The control stays `TargetStaged` with `PrepareResultCode` set and its revision advanced by 1; earlier pages keep their rows and intents | Paged abort of the staged prefix |

After a refusal is recorded, later stage pages and the final
`StagePrepareTarget` change nothing and answer with the recorded code, so the
target can never vote yes.

## Gateway

The interactive coordinator (`BEGIN`/`COMMIT`, `COPY`, and autocommit
statements escalating off the one-request path) drives participants via
`ReplicatedShardParticipantStore`. The coordinator owns the decision, the
participant store owns page order and retries, and the target group owns the
durable counters that say how far either got.

- **Stage.** `StageIntents` builds canonical batches, splits them, and sends
  one `StagePrepareTargetPage` per page plus a final `StagePrepareTarget`
  bound to the chain root. `StageWriteSet` does the same for a large write set,
  building pages from 256-write chunks into a scratch file so that the whole
  set is never resident. Pre-apply refusals or later-page no votes abort
  staged pages immediately; ambiguous failures leave staged state for the
  coordinator's abort to clean up.
- **Resolve.** `ResolveIntent` releases or aborts page by page. The staging
  gateway already tracks revision and counters and skips recovery reads,
  whereas a conflicting reply or a restarting gateway reads `PagesStaged`,
  `PagesReleased`, and revision under internal authority and resumes there. A
  target already moving in the other direction is refused, so a release cannot
  confirm the opposite decision.
- **Unavailable leader.** When a restarted gateway's recovery read or release
  finds only an unavailable leader, it waits and rereads the durable counters
  with the decision fixed. The wait is bounded by the executor's failover
  budget, which is the configured attempt count multiplied by the per-attempt
  timeout (8 × 5 s by default), or by the caller's deadline if that is sooner.
  Ambiguous outcomes and authorization failures leave the retry loop at once.
- **Abort fence.** A coordinator that aborts without knowing whether a target
  staged anything proposes `AbortReleaseTarget` at revision 0. On a target that
  does not exist, the command creates a released witness, and a stage page that
  arrives late is refused instead of leaving orphaned intents.
- **One group.** `ApplySingleTarget` is one command. A single group whose
  writes and read checks exceed 256 leaves the one-phase lane before reserving
  anything, and one whose range checks or batches exceed a command leaves
  before proposing anything. Both return `ErrSingleGroupNeedsTwoPhase` and
  commit through paged two-phase commit, which matches CockroachDB's
  restriction of one-phase commit to single-batch commits.
- **Read checks.** The number and size of read checks never force a weaker
  validation: read sets larger than one command emit check-only commands with
  derived identities after write intents are staged, preserving single-command
  semantics. A key whose check cannot be expressed as a replicated mutation
  (for example, one whose observation has no digest or whose bucket scope does
  not fit the target) is validated with a point read instead.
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
c_{i+1} = SHA-256(c_i || i as u64 little-endian || D_i)
MutationDigest = SHA-256("vibedb/txn/page-root\x00" || c_n || n as u64 little-endian)
```

Here `D_i` is the canonical mutation digest of page `i` as computed by the
outer decoder ([command.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replication/command.go)). The state
machine recomputes `D_i` from the page's relation bytes
(`CommandView.RelationMutationDigest`) rather than trusting a caller-supplied
field, and the outer decoder skips its single-command digest check for paged
commands. The control accumulates `c_i` per stage page, and the final
`StagePrepareTarget` verifies the computed root against `MutationDigest`. Gaps,
reorderings, omissions, or substituted pages fail the check and vote no, while
the coordinator binds the root so neither coordinator nor targets need to
observe the full write set at once. Single-page (`n = 1`) targets bypass the
chain under a distinct hash domain, preventing cross-mode collisions.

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

- Client range and scan reads fail while `TransactionIntentRows != 0` in the
  group ([data_read.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/data_read.go)),
  preventing current-time scans from observing partially released targets. The
  one exception is internal: an online schema copy pins committed rows through
  `CommittedDataReadCutInto` and receives each later release through its
  transition capture.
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
  [closed_timestamp_history_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/closed_timestamp_history_test.go)
  tests this with interleaved foreign writes.

## Recovery

### A durable anchor exists before the first page

Because orphaned intents would block scans indefinitely, no page stages until
a durable owner can drive its abort:

- **Interactive transactions.** The coordinator commits its pending record
  (`ReplicatedBeginInteractiveCoordinator`) in the anchor group, naming every
  participant, before any group receives a page. The anchor group's own writes
  are staged afterwards as an ordinary target. Any gateway that finds the
  record with an expired lease can abort it and then abort every target it
  names.
- **Request ledger.** The sealed program is durable before any wave executes,
  so ledger recovery can always locate and abort the transaction. Ledger
  targets are unpaged because a statement that exceeds one command moves to the
  interactive path; the recovery service still resumes a paged abort when it
  finds one.
- **Begin and page 0 in one entry.** The state machine also accepts a paged
  `BeginPrepareCoordinator`, which persists the coordinator record and a staged
  page 0 together and refuses to commit until the final page votes
  (`TestPagedCoordinatorBeginStagesPageZeroAndCommitsAfterVote`). No gateway
  path currently emits that form.

### The single-group `COPY` lane

`ApplySingleTarget` is a single terminal command with no coordinator or
intents, so it cannot carry a multi-page write set. A single-group request
spanning multiple pages, such as a large `COPY`, therefore uses the interactive
two-phase path with its own group as the anchor, and small single-group
requests stay on `ApplySingleTarget`. The extra cost is one coordinator record,
its decision, and its retirement.

### Resuming after a crash

All progress lives inside the replicated control row (`PagesStaged`, page
chain, and refusal code while staging; `PagesReleased` while releasing or
aborting). Each paged command embeds its page index: mismatches become
conflict no-ops, exact duplicates of the last applied page return their cached
result through the retry witness (`LastOperation`, `LastExpectedRevision`,
`LastCommandDigest`), and monotonic revision increments prevent replay or
reordering from double-applying.

Recovery reads expose `Paged`, `PagesStaged`, and `PagesReleased`, allowing
gateways or the recovery service to resume release or abort at the exact next
page. The outcome of an interrupted transaction depends on whether a decision
was durable:

| Crash point | Outcome | Who finishes |
| --- | --- | --- |
| Before the coordinator record | Nothing was staged | Nobody; the client retries |
| While staging, or after the vote but before a decision | Aborted once the record's lease expires | Any gateway, through the coordinator record |
| After a commit decision, between release pages | Committed; the released prefix is durable | Any gateway, from `PagesReleased` |

Release pages carry only an index, so finishing a committed transaction needs
no gateway state. A client that loses its connection during `COMMIT` does not
know which row applies and must resolve the outcome before retrying; see
[a lost gateway](distributed-transactions.md#a-lost-gateway).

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
`MaxTransactionResidentBytes` (128 MiB) bounds unpaged single-command
targets but does not apply to paged targets, and group resident counters are
unbounded.

Only per-page and per-process bounds remain. Each page must fit the group's
frozen apply profile: system table limits account for paged framing, so pages
at the per-relation bound always fit, and oversized release batches fail at
admission before anything is durable. Memory stays bounded because planning,
release, and reopen inspect one page at a time. `loadTransactionPagePayloads`
scans one `(txn, page)` prefix, and reopen verifies paged targets with a single
page's hash state plus an order-independent multiset digest of
`(relation, key hash)` for rows and intents rather than a per-key map. On disk,
staged rows and intents remain resident until their page releases.

Staging allocates one packed buffer per page for the page's intent keys and
records, sized by key count and lengths, while document bodies remain in the
mutation payload; release packs only the keys required for deletion. Duplicate
detection reserves two 32-bit row offsets per mutation and compares full stored
keys on a hash match, so probe order cannot affect write order. The gateway
copies an interactive batch once before staging and shares the immutable key
bytes across its preimage and scalar-type maps until resolution; streamed
transactions serialize each chunk before reusing the input buffer.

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

VibeDB is unreleased, so the paged operations ship without a version gate:
every member of a cluster runs the same build, and no older replica needs to
read the records.

- The paged operations use codes 20, 21, and 22. Byte 10 of the `VTRC` header
  carries the paged flag and is zero for unpaged commands.
- `TargetReleasing` has the value 6, after `TargetReleased`.
- Paged controls carry a 404-byte header, and unpaged controls a 380-byte
  header.
- Recovery summaries are 170 bytes, including the two page counters, the paged
  flag bit, and the control's begin wall.
- Paged grammar and records carry standalone golden digests
  (`TestReplicatedPagedGolden`, `TestPagedRecordGolden`), so a change to either
  encoding fails a test.

The byte layouts are specified in the
[replication format manual](../formats/distributed-and-replication.md).

## Implementation order

The state machine, the gateway emitter, and the write-set spill are complete.
The remaining work is the terabyte follow-ups: sideloaded page payloads,
chunked snapshot streaming, and asynchronous release. See
[transactions](../transactions.md), [pgwire](../api/pgwire.md), and
[limits](../reference/limits.md) for the behavior clients observe.

| Concern | Source | Tests |
| --- | --- | --- |
| Command grammar and chain | [internal/distributedtxn](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn) | [replicated_paged_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/replicated_paged_test.go) |
| Stage, vote, release, abort | [transaction_paged_apply.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/transaction_paged_apply.go) | [transaction_paged_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/transaction_paged_test.go) |
| Record encoding | [transaction_codec.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/transaction_codec.go) | [transaction_paged_codec_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/transaction_paged_codec_test.go) |
| Split, stage, resolve, fence | [replicated_paged_target.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_paged_target.go), [replicated_participant_store_resolve.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_participant_store_resolve.go) | [replicated_paged_target_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_paged_target_test.go), [replicated_paged_target_live_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_paged_target_live_test.go) |
| Streaming write sets | [replicated_participant_stream.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_participant_stream.go) | [rf3_paged_lease_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/rf3_paged_lease_test.go) |
| Abort by the recovery service | [replicated_request_recovery_service.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_recovery_service.go) | [replicated_request_recovery_abort_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_recovery_abort_test.go) |
