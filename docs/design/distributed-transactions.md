# Distributed transactions

[Documentation](../README.md) / [Design](README.md) / Distributed transactions

When a single write modifies rows or unique-index entries owned by multiple
Raft groups, a crash between group writes must not leave one group publishing
its change while another accepts a conflicting write on a different row or
index key. VibeDB coordinates multi-group writes through two-phase commit
backed by per-group intent records and a durable coordinator decision.

**Invariant.** For a write coordinated across groups, every participating group
publishes its rows or none does. A prepared row becomes visible only through a
release following a durable commit decision, and a key held by one
transaction's intent cannot be claimed by another transaction until that intent
resolves.

## Scope and roles

Three-replica (RF3) deployments run two distinct transaction protocols, so
debugging a timeout begins with identifying which path owns the write:

| Entry point | Atomic unit | Recovery entry point |
| --- | --- | --- |
| PostgreSQL autocommit write or `exec_batch` requiring coordination | One sealed mutation set | [Request ledger](exactly-once-writes.md) |
| Interactive `BEGIN` through `COMMIT` | Statements staged by the interactive coordinator | Transaction decision store |
| Eligible direct write to one group | One replicated mutation | [Direct result or split receipt](exactly-once-writes.md#direct-write-retries-after-a-split) |

In a coordinated write, each **participant** owns a subset of the rows or
index entries, and Raft carries mutations addressed by schema-checked relation
IDs. One participant also serves as **coordinator**, persisting the manifest
and the commit/abort decision. An authorized gateway drives execution and
checkpoints progress into the ledger so another gateway can take over from
that record.

Interactive transactions support reads, writes, and savepoints. The
coordinator acquires a global MVCC `ReadCut` from hybrid logical clocks
(HLCs)—restarting when clock uncertainty requires it—collects prepare votes,
and [selects a commit timestamp](reads-and-time.md#transaction-commit-timestamp)
before validating serializable reads. If persisting an abort fails, it checks
the decision store and leaves unresolved intents for recovery. When a reader
later encounters an expired intent after a routing change on a group missing
from the original participant list, recovery checks the winning decision before
releasing that intent (using the commit's release timestamp if a commit beat
the abort attempt) and marks the decision resolved only after every listed
group and the newly observed group accept the release.

See [transaction handling](../transactions.md) for Go API examples.

## Fused commit protocol

A **wave** is a batch of commands recorded by the gateway prior to dispatch.
Under stable membership, up to four groups receive proposals concurrently;
the planner selects the largest width whose worst-case target and command pairs
fit in a 512 KiB payload page (pairs above 256 KiB force width 1), and
recovery preserves the recorded width. The gateway awaits all replies in a
wave, combines votes in plan order, and may retry an interrupted wave; a short
final wave contacts only the remaining groups.

In a three-group write with a single manifest command, wave 1 records the
manifest and prepares the coordinator's own changes, wave 2 gathers the two
remote votes, wave 3 commits at the coordinator, and waves 4 and 5 publish
rows across all three groups and retire the coordinator:

```mermaid
sequenceDiagram
    participant R as Frontend (ledger runner)
    participant C as Coordinator group
    participant A as Target A
    participant B as Target B
    R->>C: BeginPrepareManifestCoordinator
    par Prepare A
        R->>A: StagePrepareTarget
        A-->>R: vote
    and Prepare B
        R->>B: StagePrepareTarget
        B-->>R: vote
    end
    R->>C: CommitCoordinator
    par Release C
        R->>C: ApplyReleaseTarget
    and Release A
        R->>A: ApplyReleaseTarget
    and Release B
        R->>B: ApplyReleaseTarget
    end
    R->>C: RetireCoordinator
    R->>R: publish terminal result in ledger
```

Every proposal carries the transaction ID as its client identity along with an
operation-specific sequence. Single-group programs can use
`ApplySingleTarget` or the direct lane. In code, each command name carries the
`Replicated` prefix (for example, `ReplicatedStagePrepareTarget`).

## Invariants, intents, and recovery

### Intent reservation and prepare conflicts

A successful prepare reserves every touched `(relation, key)` with an
**intent**. While group A awaits group B's vote, any concurrent transaction
attempting to reserve the same key receives a negative vote from that group
(two transactions already holding disjoint keys may both abort). Before voting
yes, each participant verifies that the eventual release fits its transaction
budget—counting keys needed to delete intents and payloads, the final control
record, and user writes—using the same check and staged keys across both
single-command and paged prepares.

| Apply result | Meaning |
| --- | --- |
| `ResultIndexConflict` | A conflicting intent or failed condition blocked the write. |
| `ResultKeyExists` | An insert-only operation found an existing key. |
| `ResultUniqueIndexViolation` | Another row owns the unique index entry. |
| `ResultNotNullViolation` / `ResultTypeViolation` | A required value is missing or has the wrong type. |

A refused prepare persists a small released control record carrying its
`PrepareResultCode` and holds no intent. Invalid inputs must be corrected
before retrying, whereas a transient conflict may succeed on a new attempt.

The read-only guards `MutationCheckDigestEqual` (length plus SHA-256) and
`MutationCheckAbsent` assert ownership and acquire intents on success while
contributing zero affected rows. Exact-key reads meeting an intent fail with
`ErrTransactionIntentActive`, and ordinary replicated SQL reads fail with
`ErrReplicatedReadIntentActive` if any intent exists in the group.

### A crash after the decision

Only `ApplyReleaseTarget` makes rows visible after a durable commit. If group
A has released while group B has not yet replied, recovery must complete B's
release and may never undo A's commit. A frontend holding
`transaction_recovery` replays the sealed commands from the persisted step
without re-evaluating SQL, while the
[abandoned request driver](exactly-once-writes.md#abandoned-requests) handles
clients that stop retrying.

Calls carrying a deadline wait across leader loss or dropped proposal replies
by re-reading the ledger head and resuming verified progress, returning an
unknown outcome if the deadline expires before resolution. Recovery passes and
calls without deadlines report a missing leader immediately, while lost
execution-pin recovery rounds retry until context cancellation.

### A lost gateway

Interactive transactions spanning RF3 groups persist their decision in a
replicated record on their anchor group (the lowest participant group) rather
than in gateway memory. The record stores the participant list and a lease
(`DefaultInteractiveTxnLease`, five seconds by default) stamped by the anchor
leader from its entry clock; staging traffic from the owning gateway renews
the lease once a third of it elapses, so active transactions never expire.

No background scanner hunts for abandoned interactive records; instead, the
next request that collides with one resolves it inline:

- A read blocked by an intent receives the owning transaction's 16-byte ID in
  the refusal, while a blocked stage reads the staged keys to locate the
  owner. In either case, the gateway jumps directly to the owner's target and
  anchor record.
- Before the lease expires, a push is refused pre-proposal without leaving any
  trace, and the gateway avoids retrying that owner before expiry.
- After lease expiry, a push aborts an undecided record (or rolls forward a
  record that is already committed or aborted), releases each participant
  target at the decided outcome, and retires the record.
- Whenever a gateway resolves its own transaction, it also scans one page of
  anchor records from a rotating cursor (at most once per recovery interval
  per group) to settle expired records that no incoming request will touch.

If a replacement gateway knows the decision but cannot reach a leader, it
retries from the participant's durable page counters for up to the executor's
attempt count times its per-attempt timeout (or the caller deadline, if
shorter). Unknown proposal outcomes and authorization failures terminate that
retry loop.

Only one request settles a given owner at a time; concurrent callers meeting
the same owner wait for that settlement instead of duplicating work. Because
the anchor record acts as the durable watermark, an interrupted settlement
resumes cleanly on the next attempt from any gateway, and already-released
targets settle as exact duplicates.

The legacy `vibedb-shard serve` path still uses a coordinator journal without
a background recovery loop (described under Memory and admission below).

### The reclaim floor

Groups garbage-collect retired transaction controls after a retention window.
Without a lower-bound guard, a delayed command from a retired transaction
(such as a retried stage after a dropped reply) could recreate state for a
transaction that already ended. Each group therefore maintains a persistent
`TransactionReclaimFloor` in its replicated state:

- Every command capable of creating a transaction control carries a begin
  wall. Reclaiming a retired control advances the floor to one past that
  control's begin wall; the floor is strictly monotonic, never advances more
  than one nanosecond past the group's commit clock, and outlives every
  control.
- Any creation whose begin falls below the floor is refused with result code
  22 (`ResultTransactionReclaimed`), writing nothing and failing identically
  on every retry.
- A coordinator begin arriving while the group drains writes for a schema or
  topology step is refused the same way and raises the floor past it, so the
  drain acquires no new transaction to wait on and late copies stay refused
  after the drain completes, while transactions begun beforehand still finish.
- Abort-side transitions targeting an absent control settle as applied without
  writing anything when their begin falls below the floor—covering aborts,
  abort-recording retirements, manifest appends, and abort releases, since the
  transaction holds no state and can never commit through that group. A
  retirement claiming a commit never settles this way because the group no
  longer remembers what a reclaimed coordinator decided.

To prevent the floor from rejecting live transactions purely because they are
old:

- Interactive transactions stamp creations with their anchor record's begin
  wall (taken at commit time, not the read timestamp), allowing hour-old
  snapshots to commit normally.
- If a floor overtakes that begin while staging, the owner advances the anchor
  record's begin past the floor via a heartbeat (the anchor keeps the larger
  value) and reissues the refused stage. Recovery fences read the record's
  begin after the decision so a fence never sits below a begin carried by any
  creation of the transaction.
- A refused single-group commit reports a conflict on the commit timestamp at
  the floor, and the one-phase loop retries above it.
- Every refusal's floor is absorbed into the gateway's HLC.

Durable SQL requests have no anchor record to bump. When a floor refuses a
durable request's coordinator begin, the request aborts without creating a
coordinator (every subsequent coordinator wave carries the refused begin and
settles below the floor), and a participant prepare refused the same way votes
no. Either way the abort preserves code 22, prompting the PostgreSQL writer to
replan the statement under a fresh identity whose begin lies above the floor;
during a drain it retries until the drain lifts, the statement times out, or
the client cancels.

### Memory and admission

Before creating a request, the gateway reserves execution memory against both
the 256 MiB gateway budget and the node's query share, sizing one plan page,
the saved continuation, 256 KiB of framing, and three copies of the largest
active wave payload (roughly 1 MiB for small writes; replays use the sealed
contract's bound). Up to 1,024 requests queue in FIFO order, returning `53200`
before admission if the queue fills or a deadline expires (caller cancellation
stays cancellation); see
[reservation code](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_stream_budget.go). Each
group also caps unpaged resident transaction state at 128 MiB, while manifests
may span multiple pages.

The legacy `vibedb-shard serve` path journals its coordinator locally. A
recoverer may abort a staged coordinator only after its `RecoveryLease`
expires; every journaled owner step renews the lease, checking the lease
writes nothing, and reopening a journal starts a full lease (see
[the journal test](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/journal_test.go)). The
gateway runs one recovery pass at startup before serving, and thereafter a
writer whose stage or prepare hits an overlapping target (or a coherent reader
whose read fence encounters one) triggers a pass inline. Because a pass
settles only expired coordinators, conflicts trigger at most one pass per
lease, and conflicts arriving during an active pass return without waiting;
see `TestLegacyConflictRecoversExpiredCoordinatorInline` in
[recovery_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/recovery_test.go).

### Read spans and phantoms

On participants that validate spans, serializable read-write transactions
record each scan as a contiguous read span rather than enumerating returned
keys. At commit—after the transaction's own intents are staged—validation
confirms that no key inside the span carries another transaction's intent or
a version committed after the read timestamp. Before each page, the scan also
marks the range at its read timestamp so no insert can commit at or below that
timestamp where post-read validation would miss it, preventing phantom write
skew.

The memory participant behind `ShardParticipantAdapter` validates spans by
timestamp, whereas the RF3 replicated participant validates them on the shard
by state:

- Each span translates into range checks carried in a single-target apply
  command. A check identifies a relation, a key range `(After, Through]`, the
  transaction's staged identity, and an order-independent multiset digest of
  expected rows (count plus the sum modulo 2^256 of SHA-256 over each row's
  key, value length, and value digest), built by the gateway from its read log
  and by the shard in one ordered pass.
- The shard evaluates checks deterministically at the command's apply point:
  any foreign intent inside the range or any digest mismatch (from an insert,
  update, or delete committed since the scan, regardless of timestamp) fails
  the check, while keys held by the transaction's own intents or written by
  the same command are exempt on both sides.
- Intent rows are keyed by relation and row key so range checks seek
  contiguously. Keys exceeding 221 bytes retain their first 221 bytes plus
  their SHA-256 digest, fitting the store's 256-byte bound while preserving
  range seeks.
- The gateway constructs checks in bounded memory by scanning the read log
  once into an external sort (4 MiB in-heap run spilling sorted runs to
  scratch), cutting checks during merge and folding rows directly into each
  digest without materializing row lists. Spans are sorted by table and lower
  bound so builds are deterministic and retries resume by command number.
- Checks pack into commands by apply work rather than raw count, capped at
  16,384 visited rows per command. Each check costs 64 rows of fixed work
  (matching the shard's measured ratio covering two leaf-decoding seeks and
  the trailing key past the range) plus its expected row count. The shard
  collects the command's own written keys once and seeks the apply batch's
  overlay via one cached key order so fixed overhead stays constant across
  command and batch sizes. Spans split wherever a command fills, bounding
  apply latency per command without capping checks per command, rows per
  check, or commands per transaction (check counts use canonical uvarints
  bounded only by the control body limit).
- Two-phase commits execute checks after intents are staged so multi-command
  spans still validate at a serializable point; one-phase commits embed checks
  inline when they fit a single command's work budget and escalate to two
  phases otherwise.
- Because state comparison detects inserts regardless of timestamp, RF3
  requires no read-timestamp mark (`MarkReadSpan` is a no-op). Like point
  validation, value comparison allows a row modified and restored to its
  original value between scan and check (the ABA case) to pass.

Participants implementing `ScanFenceValidator` without span validation instead
guard serializable scans at group granularity. Before the first page, the
gateway records the route identity and leader's committed Raft index (re-checking
on catalog changes during either read barrier); a lost group or changed
ownership invalidates the scan, whereas unrelated catalog updates do not.
Strong page reads reject outstanding shard intents, even empty pages keep the
fence, and per-key checks stay enabled. Under this fence, writers with scans
use two-phase commit: after intents become durable and before point
validation, a second leader `ReadIndex` must match the original route and
index plus only the transaction's own prepare entries and coordinator begin in
that group, so any other log entry—including an unrelated write, retry, or
leader change—can trigger a serialization retry. Read-only and
snapshot-isolation transactions skip these barriers. The
[fence test](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_scan_fence_test.go) exercises a
concurrent insert into an empty scan and verifies cleanup after abort; RF3 now
validates spans directly and uses range checks instead.

- A span covers keys after a page's start cursor through its next cursor in
  participant order, chaining across pages into one span per scan. Completed
  scans leave an open upper bound covering concurrent phantom inserts, while
  scans halted early by `LIMIT` cover only what was read.
- Overlapping or adjacent spans on the same prefix merge inside the
  transaction workspace and spill alongside it, imposing no fixed read-set
  cap.
- Keys returned by a page are covered by its span and omitted from `MaxKeys`.
  Empty scans still record their span, and recorded spans prevent uncertainty
  restarts from shifting the read timestamp beneath the scan.
- Read-only and snapshot-isolation transactions record no spans.
- Span-validating participants implement `ReadSpanValidator` (`MarkReadSpan`
  before each page and `ValidateReadSpans` at commit). The memory participant
  marks the group's absent-key read timestamp and walks the span in insertion
  order; groups with spans commit in one phase only via
  `SingleGroupSpanCommitter` and otherwise use two phases.

[`read_span_test.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/read_span_test.go) logs
concurrent guarded inserts and verifies them with
`histcheck.CheckSerializable`, checking for cycles—including predicate
anti-dependencies—in the direct serialization graph.

### Child rows of a deleted or changed parent

Deleting or modifying the key of a referenced row does not scan the child
table through the transaction snapshot; instead, it probes the child shards
for matching keys twice:

1. During the statement, ignoring other transactions' prepared writes (though
   substituting the transaction's own staged rows for committed ones).
   `NO ACTION` and `RESTRICT` fail upon finding the first child row, while
   `CASCADE`, `SET NULL`, and `SET DEFAULT` update the matched rows.
2. At commit, after every write of the transaction is prepared
   (`InteractiveTxn.AddCommitCheck`). Any child row not also written by the
   transaction fails the commit; concurrent prepared writes to the child table
   are awaited for a bounded interval before failing with `40001`.

Conversely, a child insert prepares its own row before checking the parent, so
a concurrent child insert and parent delete cannot both miss each other and
commit together. This check runs at every isolation level and always requires
two-phase commit because it needs a separate prepare step.

### Statement scans and the write fence

Cluster `UPDATE` and `DELETE` statements stream table rows one page at a time
and stage each match immediately, keeping only the current page on the read
side regardless of table size. Foreign-key checks targeting a referenced table
without a unique index on the referenced columns stream the same way and stop
once every referenced key is located.

To prevent a mutating statement from observing its own writes (the Halloween
problem), scans fix a write fence before reading their first page. Under a
savepoint—and the gateway wraps every statement in one—staged writes share a
single undo log whose positions increase monotonically across the entire
transaction (including entries discarded when the outermost savepoint
releases). The fence records the next log position at scan start and exposes
the write set as it existed then:

- Each staged version records the log position that wrote it, and that log
  entry points to the replaced version. A fenced read follows the chain back
  to the latest version written before the fence (typically one hop); a
  version created after the fence hides nothing, exposing the committed row.
- Staged rows appear after the participant's committed keys in log order, so
  enumeration stops at the first entry created after the fence and never
  visits rows inserted by the statement itself.
- One fence spans every shard of the scan (`ScanCursor.NextGroup` preserves it;
  `Reset` opens a new scan with a new fence). Referential actions executing
  after the last row start fresh scans so they observe the statement's writes.
- A rollback truncating the write log below the fence fails the scan rather
  than reading discarded history (even if later writes regrow the log past the
  fence). The workspace records each truncation so scans check cuts made since
  their previous page. `pgwire` closes portals opened after such a savepoint;
  a suspended portal outliving its statement that encounters a dropped older
  log entry reads the current version, matching pre-fence behavior.

The fence adds 8 bytes to each staged write and write-log entry, one integer
per truncating rollback, and two integers per scan. Work that must observe
the whole statement still buffers only when the table requires it: order-
sensitive rows sorted by primary key before mutation (global indexes, triggers,
generated columns, key updates, or `RETURNING`), new images for outgoing
foreign-key checks, old and new images for referential actions and `AFTER ROW`
triggers, and `RETURNING` rows. Those buffers remain on the heap and scale
with modified rows (every row for an unfiltered statement).

**Known limits:** `UPDATE` and `DELETE` with joins, subqueries, `ORDER BY`,
or `LIMIT`, as well as `SELECT ... FOR UPDATE` and `MERGE`, still materialize
their input tables in memory before evaluation, and the per-statement image
buffers listed above do not yet spill to scratch files.

## Limitations

- Inside an explicit PostgreSQL transaction, unsupported statements fail
  within the block rather than auto-committing separately. Each replicated
  command carries at most 256 distinct row mutations per table
  (`replicatedstate.MaxDistinctMutations`), and larger group write sets stage
  as [paged transaction targets](paged-transaction-targets.md), eliminating the
  per-table row cap. The coordinator workspace spills past a bounded heap
  (`internal/distributedtxn/workspace_spill.go`) and participants stream large
  groups through `StageWriteSet` (`gateway/replicated_participant_stream.go`),
  removing key and byte caps as well (`MaxKeys` and `MaxBytes` remain optional
  operator limits returning `54000`, defaulting to unlimited).
- Normal aborts fence and release targets sequentially, whereas recovery after
  a confirmed abort may release up to four independent targets concurrently.
- Splits can invalidate pending targets. The runner refreshes serving fences
  when the group still covers the work; if keys moved away, a wrong-shard vote
  may abort the request, and a missing target can be skipped only after a
  confirmed abort coupled with proof that no prepare reached it (see
  [recovery limits](exactly-once-writes.md#limitations)).
- The request-ledger recovery driver does not manage interactive transactions.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| A two-target transaction across two real RF3 groups completes while a leader is isolated. | `TestTwoRealRF3GroupsExecuteFusedTwoTargetTransactionAcrossLeaderIsolation` in [owner_rf3_multigroup_transaction_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftservice/owner_rf3_multigroup_transaction_test.go) |
| Both groups commit one transaction at one timestamp. | `TestTwoRealRF3GroupsCommitTransactionsAtOneTimestamp` in [owner_rf3_commit_timestamp_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftservice/owner_rf3_commit_timestamp_test.go) |
| A prepare that meets another transaction's intent votes no. | `TestTransactionFusedPrepareMeetingForeignIntentVotesNo` in [transaction_intent_conflict_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/transaction_intent_conflict_test.go) |
| The read-only checks hold intents and change no row. | `TestTransactionCheckKindsHoldIntentsAndChangeNoRow` |
| A read refused by an intent settles that intent's owner directly, and so does a stage. | `TestLiveRF3IntentConflictSettlesOwnerDirectly`, `TestLiveRF3StageConflictSettlesOwnerDirectly` in [distributed_tx_replicated_record_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/distributed_tx_replicated_record_test.go) |
| A lost gateway's record that no request meets is settled when another transaction resolves on the same anchor. | `TestLiveRF3AnchorTouchSettlesLostRecord` |
| A stalled commit is push-aborted after its lease, and a commit survives the loss of its gateway. | `TestLiveRF3ReplicatedRecordPushAbortsStalledCommit`, `TestLiveRF3ReplicatedRecordCommitSurvivesGatewayLoss` |
| A recovery pass that finds nothing to settle proposes nothing. | `TestLiveRF3ReplicatedRecordRecoveryIdleProposesNothing` |
| An insert into a range another transaction scanned conflicts at commit, so the phantom write skew has no committed cycle. | `TestInteractivePhantomWriteSkewIsSerializable` and `TestInteractivePhantomWriteSkewConcurrentHistory` in [read_span_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/read_span_test.go) |
| A scan fenced at its first page visits each row once and reads it as it was before the statement, while the statement rewrites, deletes and inserts rows between pages in the scanned group and in later ones. | `TestScanPrefixPageFenceHidesWritesStagedMidScan` and `TestScanPrefixPageFenceRollback` in [scan_fence_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/scan_fence_test.go) |
| A cluster `UPDATE` or `DELETE` changes each row once across pages, and its read side does not grow with the table. | `TestDistributedTxStreamedUpdateDeleteTouchEachRowOnce` and `TestDistributedTxStreamedDMLReadSideMemory` in [distributed_tx_stream_dml_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/distributed_tx_stream_dml_test.go) |
| On RF3, the phantom write skew has no committed cycle across two gateways, in one and in two phases. A transaction's own writes inside its scanned range, and another transaction's write elsewhere in the same group, do not fail it. | `TestLiveRF3PhantomWriteSkewIsSerializable` in [replicated_participant_phantom_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_participant_phantom_test.go) |
| A range check fails on an insert, update, delete or pending intent in its range, exempts its owner's keys, and refuses a one-phase commit's writes with it. | `TestRangeCheckDecidesListedKeysValuesAndIntents` and `TestRangeCheckLongKeysPastTheInlineIntentBound` in [transaction_range_check_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/transaction_range_check_test.go) |
| A creation below a group's reclaim floor is refused and writes nothing, and every kind of creation is covered. | `TestReclaimFloorCoversEveryCreation`, `TestReclaimFloorRefusesLatePrepareAfterReclaim` in [transaction_reclaim_floor_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/transaction_reclaim_floor_test.go) |
| A staging transaction that a floor refuses raises its record's begin and reissues the stage, and its stages carry the record's begin, not their read timestamp. | `TestReclaimFloorLiveTransactionRaisesBegin`; `TestLiveRF3StagesCarryRaisedRecordBegin` in [replicated_txn_begin_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_txn_begin_test.go) |
| A durable request whose coordinator begin a floor refused aborts from any interrupted wave, and its abort tail, manifest appends included, settles below the floor. | `TestDurableRequestRunnerBeginRefusedAtFloorResumesFromEveryWave` in [replicated_request_floor_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_floor_test.go); `TestReclaimFloorSettlesRefusedRequestAbortTail`, `TestReclaimFloorSettlesRefusedRequestManifestAppend` in [transaction_reclaim_floor_abort_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/transaction_reclaim_floor_abort_test.go) |
| A coordinator begin met by a drain is refused for good, on every replica and across a reopen, and transactions begun earlier still finish. | `TestCoordinatorBeginDuringDrainIsRefusedForGood`, `TestSchemaChangeAppliesAroundDrainedBegin`, `TestRefusedBeginKeepsOlderTransactions` in [transaction_coordinator_drain_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/transaction_coordinator_drain_test.go) |
| A statement aborted at a floor is re-planned under a new identity, and any other abort is not. | `TestPostgreSQLCoordinatedWriteRetriesReclaimedAbort` in [pgwire_write_reclaimed_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/pgwire_write_reclaimed_test.go) |
| The recovery lease check writes nothing. Owner progress renews the lease, and a reopened journal starts a full lease. | `TestJournalCoordinatorRecoveryLeaseIsWriteFreeAndRenewedByProgress` in [journal_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/journal_test.go) |

## Source map

- Codecs & apply: [internal/distributedtxn/replicated_codec.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/replicated_codec.go), [internal/replicatedstate/transaction_apply.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/transaction_apply.go)
- Interactive 2PC & HLC MVCC: [internal/distributedtxn/interactive.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/interactive.go), [internal/distributedtxn/interactive_mvcc.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/interactive_mvcc.go), [internal/hlc/clock.go](../../pkg/hlc/clock.go)
- Interactive record & inline recovery: [gateway/replicated_txn_record.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_txn_record.go), [gateway/replicated_txn_recovery.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_txn_recovery.go), [gateway/replicated_decision_store.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_decision_store.go)
- Runner & recovery: [gateway/replicated_request_transaction_runner.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_transaction_runner.go), [replicated_transaction_recovery.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_transaction_recovery.go), [replicated_request_recovery.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_recovery.go)
- Process tests: `durable-rf3-multirelation.yml`, [`owner_rf3_multigroup_transaction_test.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftservice/owner_rf3_multigroup_transaction_test.go)
