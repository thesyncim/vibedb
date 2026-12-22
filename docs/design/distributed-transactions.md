# Distributed transactions

[Documentation](../README.md) / [Design](README.md) / Distributed transactions

An order row belongs to group A and its unique order number belongs
to group B. If the gateway dies after A accepts the row, can B accept
the same number for a different order? The answer depends on the
record in each group and the decision that connects them.

**Invariant.** For a write coordinated across groups, the groups all
publish its rows or none do. A prepared row becomes visible only through
a release that follows a durable commit decision, and a key reserved by
one transaction's intent cannot be taken by another while that intent is
held.

## Scope and roles

Three-replica (RF3) deployments use two protocols. Identify the one
that owns your write before investigating a timeout.

| Entry point | What commits together | Where recovery starts |
| --- | --- | --- |
| PostgreSQL autocommit write or `exec_batch` that needs coordination | One sealed set of mutations | [Request ledger](exactly-once-writes.md) |
| Interactive `BEGIN` through `COMMIT` | Statements staged by the interactive coordinator | Transaction decision store |
| Eligible direct write to one group | One replicated mutation | [Direct result or split receipt](exactly-once-writes.md#direct-write-retries-after-a-split) |

In a coordinated write, each **participant** owns some of the rows or
index entries. Raft receives mutations addressed by schema-checked
relation IDs. One participant doubles as **coordinator**. It stores the
manifest describing the work and records the decision. An authorized
gateway drives the steps and saves progress in the ledger. Another
gateway can continue from that record.

An interactive transaction can read, write and use savepoints. The
coordinator takes a global MVCC `ReadCut` using hybrid logical clocks
(HLCs). Clock uncertainty can force a restart. It collects prepare votes
and [chooses a commit time](reads-and-time.md#transaction-commit-timestamp)
before validating serializable reads. If recording an abort fails, it
checks the decision store and leaves unresolved intents for recovery.
If a reader encounters an expired intent after a routing change, the
group holding it may be missing from the original participant list.
Recovery checks the winning decision before releasing that intent. If a
commit beat the attempted abort, recovery uses the commit's release
timestamp. It marks the decision resolved only after every listed group
and the additional observed group have accepted the release.

See [transaction handling](../transactions.md) for Go examples.

## Fused commit protocol

A **wave** is a batch of commands the gateway records before sending.
With stable membership it can propose to four groups concurrently.
The planner chooses the largest width whose worst-case target and
command pairs fit a 512 KiB payload page. A pair over 256 KiB forces
one target per wave. Recovery preserves the recorded width.

The gateway waits for all replies and combines votes in plan order.
An interrupted wave can run again. A short final wave contacts only
the remaining groups.

Follow a three-group write with a single manifest command. The first
wave stores the manifest and prepares the coordinator's own changes.
The second collects the two other votes. Once the coordinator commits
in wave three, waves four and five publish the rows and retire the
coordinator.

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

Each proposal uses the transaction ID as its client identity and an
operation-specific sequence. A single-group program can use
`ApplySingleTarget` or the direct path. In the code each command name
carries the prefix `Replicated`, as in `ReplicatedStagePrepareTarget`.

## Invariants, intents, and recovery

### Why a duplicate order number fails

A successful prepare reserves each `(relation, key)` with an **intent**.
While A is waiting for B, another transaction trying to reserve the
same key receives a negative vote. Each group checks its own keys.
Two transactions that already hold different keys can both lose.

Before voting yes, each participant checks that the eventual release
fits its transaction budget. It counts the keys needed to delete intents
and payloads, plus the final control record and user writes. Paged and
single-command prepares use the same check and reuse the staged keys.

| Apply result | Meaning |
| --- | --- |
| `ResultIndexConflict` | A conflicting intent or failed condition blocked the write. |
| `ResultKeyExists` | An insert-only operation found an existing key. |
| `ResultUniqueIndexViolation` | Another row owns the unique index entry. |
| `ResultNotNullViolation` / `ResultTypeViolation` | A required value is missing or has the wrong type. |

A refused prepare retains a small released control record with its
`PrepareResultCode` and takes no intent. Correct invalid data before
retrying. A new attempt may succeed after a transient conflict.

The read-only guards `MutationCheckDigestEqual` (length and SHA-256)
and `MutationCheckAbsent` check ownership and hold intents on success.
They contribute zero affected rows. Exact-key reads encountering an
intent return `ErrTransactionIntentActive`, and a transaction's own scan
returns `ErrReplicatedReadIntentActive` for an intent in the primary-key
range it reads, or in any table it names if it has no such range. A SQL read outside a transaction waits on the shard for the release.
A read of several shards drops all answers after the wait and reads every
shard again. Once a second the shard hands the read back, so that the gateway can settle
the transaction of a lost gateway and ask again.

### A crash after the decision

Only `ApplyReleaseTarget` publishes rows after a durable commit. If A
has published and B has yet to reply, recovery must finish B. It
cannot revoke A's commit. A frontend with `transaction_recovery`
replays the sealed commands from the saved step without evaluating
SQL again. The [abandoned request driver](exactly-once-writes.md#abandoned-requests)
handles clients that stop retrying.

With a deadline, an admitted request can wait through leader loss or
a lost proposal reply. It rereads the ledger head and resumes verified
progress. A deadline reached before resolution leaves the outcome
unknown. Recovery passes and calls without deadlines report a missing
leader immediately. Lost execution-pin recovery rounds can retry until
the context ends.

### A lost gateway

An interactive transaction that spans RF3 groups keeps its decision in a
replicated record in its anchor group, its lowest participant group. The
gateway does not keep it. The record holds the participant list and a
lease (`DefaultInteractiveTxnLease`, five seconds by default). The anchor
leader stamps the lease's expiry from the entry clock. The owning gateway
renews it from its own staging traffic once a third of the lease has
passed, so a transaction that keeps working never expires.

When a gateway is lost, no background task finds its transactions. The
next request that meets the lost transaction settles it inline:

- A read that meets an intent is refused, and the refusal carries the
  16-byte ID of the intent's transaction. A stage that meets an intent is
  refused too, and the gateway reads the staged keys to find the owner.
  Either way, the gateway goes straight to the owner's target, then to
  its anchor record.
- Before the lease expires, a push is refused before proposal and
  leaves no trace. The gateway does not look at that owner again before
  the expiry.
- After the lease expires, the push aborts the record. A record that is
  already committed or aborted rolls forward instead. Each participant
  target is released at the decision, and then the record retires.
- When an owner resolves its own transaction, its anchor group may also
  hold records that no request will meet. At most once per recovery
  interval per group, the resolving gateway reads one page of the anchor's
  records from a rotating cursor and settles any that expired.

If a replacement gateway knows the decision but finds no available
leader, it retries from the participant’s durable page counters. The
retry window is the executor’s attempt count times its per-attempt
timeout. An earlier caller deadline takes precedence. An unknown
proposal outcome or an authorization failure stops that retry loop.

One owner is settled by one request at a time. Concurrent requests that
meet the same owner wait for that settle instead of repeating it. The
record is the durable watermark, so a settle that dies midway resumes on
the next attempt by any gateway. A target that is already released
settles as an exact duplicate.

The legacy `vibedb-shard serve` path still keeps a journal. It has no
recovery loop either: it is described below.

### The reclaim floor

A group deletes a transaction's control rows some time after the
transaction retires. A delayed command of that transaction could still
arrive afterwards, for example a stage retried after a lost reply. If the
group accepted it, the stage would recreate state for a transaction that
already ended. Each group therefore keeps a reclaim floor
(`TransactionReclaimFloor` in its replicated state):

- Every command that can create a transaction control carries a begin
  wall. When the group reclaims a retired control, it raises the floor to
  one past that control's begin wall. The floor only rises, and it never
  runs more than one nanosecond ahead of the group's commit clock. It
  outlives every control.
- A creation whose begin is below the floor is refused with result code
  22 (`ResultTransactionReclaimed`). The refusal writes nothing, and the
  same bytes are refused again on every retry.
- A coordinator begin that applies while the group drains writes for a
  schema or topology step is refused the same way, with the floor raised
  past it. The drain therefore gains no new transaction to wait for, and
  a late copy of that begin stays refused after the drain ends.
  Transactions begun before the drain still finish.
- An abort-side transition on a control that is absent settles as
  applied, writing nothing, when it carries a begin below the floor. That
  covers an abort, a retirement that records an abort, a manifest append
  and an abort release. The transaction holds nothing in the group and
  can never commit through it. A retirement that claims a commit never
  settles this way, because the group no longer knows what a reclaimed
  coordinator decided.

The floor must not refuse a live transaction just because it is old:
- An interactive transaction's creations carry its record's begin wall,
  which is taken at commit, not its read timestamp. An hour-old snapshot
  therefore commits like a new one.
- If a floor still passes that begin while the record is staging, the
  owner raises the record's begin past the floor with a heartbeat that
  carries the new begin. The anchor keeps the larger value. The owner
  then reissues the refused stage. Recovery fences read the record's
  begin after the decision, so a fence is never below a begin that a
  creation of the transaction carried.
- A refused single-group commit returns a conflict on the commit
  timestamp alone, at the floor. The one-phase loop retries at a commit
  timestamp above it.
- Every refusal's floor is absorbed into the gateway's HLC.

A durable SQL request has no record to raise. When a floor refuses its
coordinator begin, the request aborts without a coordinator: every later
coordinator wave carries the refused begin and settles below the floor.
A participant prepare refused the same way votes no. Either way the
abort keeps code 22, and the PostgreSQL writer re-plans the statement
under a new identity. The new identity has a fresh begin above the
floor, so the client sees one statement. During a drain it retries until
the drain ends or the statement times out or is cancelled.

### Memory and admission

The gateway reserves execution memory **before** creating a request.
It charges both the 256 MiB gateway budget and the node's query share.
The estimate covers one plan page, the saved continuation, 256 KiB
of framing and three copies of the largest active wave payload.
Small writes typically reserve about 1 MiB. Replay uses the sealed
contract's bound.

Up to 1,024 requests can wait in arrival order. A full queue or a
deadline while waiting returns `53200` before admission. Caller
cancellation remains cancellation. See the [reservation code](../../gateway/replicated_request_stream_budget.go).
Each group also limits resident transaction state to 128 MiB. The
manifest can span pages.

The older `vibedb-shard serve` path journals its coordinator. A recoverer may
abort a staged coordinator only after the coordinator's recovery lease
(`RecoveryLease` in its record) has expired. Each step the owner journals
renews the lease. The lease check writes nothing, and a reopened journal
starts a full lease. [The journal test](../../internal/distributedtxn/journal_test.go)
covers this. The gateway runs one recovery pass when it starts, before
it serves. After that, a writer whose stage or prepare is refused by an
overlapping target, or a coherent reader whose read fence meets one,
runs the pass itself. A pass settles only coordinators whose lease ran
out, so conflicts run at most one pass per lease. A conflict that arrives
while a pass is in progress returns without waiting for it.
`TestLegacyConflictRecoversExpiredCoordinatorInline` in
[recovery_test.go](../../gateway/recovery_test.go) covers this.

### Read spans and phantoms

Over a participant that validates spans, a serializable read-write
transaction records each scan as a read span, not as the keys it
returned. Commit validates the span the way it validates a point read:
after the transaction's own intents are staged, no key inside the span
may carry another transaction's intent or a version committed after the
read timestamp. Before each page, the scan also marks the range at its
read timestamp, so no insert can commit into it at or below that
timestamp, where validation would not look. An insert into a scanned
range is therefore a conflict, which closes write skew through phantoms.

The memory participant behind `ShardParticipantAdapter` validates spans
this way. The RF3 replicated participant validates them on the shard, by
state rather than by timestamp:

- A span becomes range checks carried in a single-target apply command.
  Each check names a relation, a key range `(After, Through]`, the
  transaction's staged identity and a multiset digest of the rows it
  expects: their count and the sum, modulo 2^256, of one SHA-256 per
  row over its key and its value's length and digest. The sum does not
  depend on order, so the gateway builds it from the transaction's read
  log and the shard from one ordered pass.
- The shard decides a check at the command's apply point, on every
  replica alike. Any intent of another transaction inside the range
  fails it. So does any difference between the range's rows and the
  digest, which an insert, an update or a delete committed since the
  scan causes, whatever its timestamp. The transaction's own keys, held
  by its intents or written by the same command, are exempt on both
  sides.
- Intent rows are keyed by relation and row key, so the intents of a
  range are one contiguous seek. A row key longer than 221 bytes keeps
  its first 221 bytes and adds its SHA-256, so intent keys fit the
  store's 256-byte bound and still seek by range.
- The gateway builds the checks in bounded memory. It visits the read
  log once and sends each row inside a span to an external sort that
  keeps one 4 MiB run in heap and spills sorted runs to a scratch file.
  Checks are cut while the runs merge, and each row is folded into its
  check's digest, so no row list is held. Spans are ordered by table and
  lower bound, so every build yields the same commands and a retry
  resumes by command number.
- Checks are packed into commands by apply work, not by count. A
  command's checks may cost the shard 16,384 rows visited. Each check
  costs 64 rows of fixed work plus its expected rows. The fixed work
  covers its two seeks, each decoding up to a leaf, and the row past its
  range; 64 is the shard's measured ratio of per-check to per-row cost.
  So a command of small checks applies no slower than one large check.
  The shard gathers the command's own written keys once per command,
  and seeks the apply batch's overlay through one cached key order, so a
  check's fixed cost does not grow with the command or the batch. A
  span is cut wherever a command fills. One command's
  apply time is bounded, and nothing else is: there is no limit on
  checks per command, rows per check or commands per transaction. The
  payload's check count is a canonical uvarint, bounded only by the
  control body's byte limit.
- Two-phase commit applies the checks after its intents are staged, so
  a span split into several commands still validates at a serializable
  point. One-phase commit carries every check in its single command
  when they fit one command's work, or commits in two
  phases.
- The check compares state, so RF3 needs no read-timestamp mark: an
  insert at or below the read timestamp still changes the range's rows.
  `MarkReadSpan` is a no-op there.
- Like point validation, a range check compares values, so a row that
  changes and changes back between the scan and the check passes.

A participant that implements `ScanFenceValidator` but does not validate
spans protects serializable scans at group granularity instead. Before the first
page, the gateway records the route identity and the leader's committed
Raft index. If the catalog changes during either read barrier, the
gateway checks the group again. A missing group or changed ownership
invalidates the scan. An unrelated catalog change alone does not.
The strong page read refuses outstanding shard intents. Even
an empty page keeps the fence. Scans keep their per-key checks as well.

A writer with a scan uses two-phase commit. After all write intents are
durable and before point validation, another leader ReadIndex must match
the original route and index plus the transaction's own prepare entries
and any coordinator begin in that group. Any other advancement, including
an unrelated write, retry or leader change that appends a log entry,
can cause a serialization failure. Retry the whole transaction. Read-only
and snapshot-isolation transactions skip these barriers.

The [fence test](../../gateway/replicated_scan_fence_test.go) checks a
second gateway inserting into an empty scan and verifies cleanup after
the rejected commit. RF3 now validates spans, so its coordinator uses
range checks rather than the fence.

- A span is the range of keys one page covered, in the participant's
  page order: the keys after the page's start cursor and at or before
  its next cursor. Pages of one scan chain, so a scan of any length
  leaves one span. A finished scan's span has an open end and also
  covers keys inserted after the scan began, which are exactly the
  phantoms. A scan stopped early by `LIMIT` covers only what it read.
- Spans of the same prefix merge when they overlap or touch. They live
  in the transaction workspace and spill with it, so the read set has no
  fixed bound.
- Keys a page returned are covered by its span and are not recorded
  again, so they do not count toward `MaxKeys`. A scan that returns
  nothing still records its span, and a recorded span stops an
  uncertainty restart from moving the read timestamp under the scan.
- Read-only and snapshot-isolation transactions record no spans.
- A participant that validates spans implements `ReadSpanValidator`:
  `MarkReadSpan` before each page and `ValidateReadSpans` at commit.
  The memory participant marks the group's absent-key read timestamp
  and validates by walking the span in insertion order. A group
  whose reads include spans commits in one phase only through
  `SingleGroupSpanCommitter`, otherwise in two.

[`read_span_test.go`](../../internal/distributedtxn/read_span_test.go)
records concurrent guarded inserts as a history and checks it with
`histcheck.CheckSerializable`, which looks for cycles in the direct
serialization graph, including predicate anti-dependencies.

### Child rows of a deleted or changed parent

A `DELETE` or key change of a referenced row does not read the child table
through the transaction. It asks the child's shards for the rows that hold
one of the keys, twice:

1. In the statement. This read ignores prepared writes of other
   transactions. `NO ACTION` and `RESTRICT` fail at the first row found;
   `CASCADE` and `SET NULL` write the rows found. The transaction's own
   staged rows replace the committed ones.
2. At commit, after every write of the transaction is prepared
   (`InteractiveTxn.AddCommitCheck`). A child row that the transaction does
   not write itself fails the commit. A prepared write of another
   transaction to the child table is waited for, for a bounded time, and
   then fails the commit with 40001.

A child insert also prepares its row before it checks the parent. Of a
concurrent child insert and parent delete, one therefore looks after the
other has prepared, and finds either an undecided write or a committed one.
They cannot both commit. The check runs at every isolation level, but it
needs a separate prepare, so such a transaction always commits in two
phases.

### Statement scans and the write fence

A cluster `UPDATE` or `DELETE` reads its table one page at a time and
stages each matching row as soon as it reads it. It keeps only the
current page, so its read side uses the same memory for any table size.
FOREIGN KEY checks on a referenced table without a unique index on the
referenced columns stream the same way, and stop as soon as they have found
every referenced key.

A statement that writes the rows it is scanning must not see its own
writes. Otherwise it updates a row twice or reads its new image (the
Halloween problem). Inside a savepoint, and the gateway runs every
statement under one, the transaction's staged writes go to one undo log.
Log positions count across the whole transaction, including entries
dropped when the outermost savepoint is released. A scan therefore fixes
a fence when its first page is read: the position of the next log entry
at that moment. The scan then sees the write set as
it was at the fence:

- Each staged version records the log position that wrote it. The log
  entry at that position holds the version it replaced. A fenced read
  follows that chain back to the last version written before the fence,
  usually in a single step. A version created after the fence hides
  nothing, so the scan reads the committed row.
- Staged rows are listed after the participant's keys. A group appends
  its writes in log order, so the listing stops at the first write
  created after the fence and never reaches rows the statement itself
  inserted.
- One fence covers every shard of the scan: `ScanCursor.NextGroup`
  keeps it, and `Reset` starts a new scan with a new fence. Referential
  actions that run after the last row start new scans, so they see the
  statement's writes.
- A rollback that cuts the write log below the fence fails the scan
  instead of reading a write set that no longer holds what it fenced,
  even after new writes regrow the log past the fence. The workspace
  records each cut, and the scan checks the cuts made since its last
  page.
  `pgwire` closes portals opened after such a savepoint, so a suspended
  portal never meets this error. A suspended portal that outlives its
  statement can meet a version whose older log entry was already dropped;
  it reads the current version, as scans did before fences.

The fence adds eight bytes to each staged write and to each write-log
entry, and one integer per rollback that cut the log. A scan keeps two
integers.

Work that must see the whole statement still keeps what it needs, and
only when the table has that feature: global index claims, which wait
until every old entry is released so rows can swap unique values; new
images for outgoing FOREIGN KEY checks; old and new images for
referential actions and `AFTER ROW` triggers; and `RETURNING` rows.
These stay on the heap and grow with the rows the statement changes,
which for an unfiltered statement is every row.

**Known limits:** `UPDATE` and `DELETE` with a join, a subquery, `ORDER
BY` or `LIMIT`, `SELECT ... FOR UPDATE` and `MERGE` still load the tables
they read into memory before they evaluate. They need a streaming or
spilling executor, which they do not have yet. The per-statement images
listed above do not spill to scratch files yet either.

## Limitations

- Inside an explicit PostgreSQL transaction, an unsupported statement
  fails inside the block. The gateway never commits it separately.
  One replicated command carries at most 256 distinct row mutations per
  table (`replicatedstate.MaxDistinctMutations`). A group's larger share
  is staged as [paged transaction targets](paged-transaction-targets.md),
  so the block has no per-table row limit. The block has no key or byte
  limit: the coordinator workspace spills past a bounded heap
  (`internal/distributedtxn/workspace_spill.go`), and the participant
  streams a large group through `StageWriteSet`
  (`gateway/replicated_participant_stream.go`). `MaxKeys` and `MaxBytes`
  remain as optional operator limits that return `54000`; both default
  to unlimited.
- Normal aborts fence and release targets in order. Recovery after a
  confirmed abort can release up to four independent targets at once.
- A split can invalidate a pending target. The runner refreshes the
  serving fences for a group that still covers the work. If the keys
  moved away, a wrong-shard vote can abort the request. A missing
  target can be skipped only after a confirmed abort and proof that
  no prepare reached it. See [recovery limits](exactly-once-writes.md#limitations).
- The request-ledger recovery driver does not own interactive transactions.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| A two-target transaction across two real RF3 groups completes while a leader is isolated. | `TestTwoRealRF3GroupsExecuteFusedTwoTargetTransactionAcrossLeaderIsolation` in [owner_rf3_multigroup_transaction_test.go](../../internal/raftservice/owner_rf3_multigroup_transaction_test.go) |
| Both groups commit one transaction at one timestamp. | `TestTwoRealRF3GroupsCommitTransactionsAtOneTimestamp` in [owner_rf3_commit_timestamp_test.go](../../internal/raftservice/owner_rf3_commit_timestamp_test.go) |
| A prepare that meets another transaction's intent votes no. | `TestTransactionFusedPrepareMeetingForeignIntentVotesNo` in [transaction_intent_conflict_test.go](../../internal/replicatedstate/transaction_intent_conflict_test.go) |
| The read-only checks hold intents and change no row. | `TestTransactionCheckKindsHoldIntentsAndChangeNoRow` |
| A read refused by an intent settles that intent's owner directly, and so does a stage. | `TestLiveRF3IntentConflictSettlesOwnerDirectly`, `TestLiveRF3StageConflictSettlesOwnerDirectly` in [distributed_tx_replicated_record_test.go](../../gateway/distributed_tx_replicated_record_test.go) |
| A lost gateway's record that no request meets is settled when another transaction resolves on the same anchor. | `TestLiveRF3AnchorTouchSettlesLostRecord` |
| A stalled commit is push-aborted after its lease, and a commit survives the loss of its gateway. | `TestLiveRF3ReplicatedRecordPushAbortsStalledCommit`, `TestLiveRF3ReplicatedRecordCommitSurvivesGatewayLoss` |
| A recovery pass that finds nothing to settle proposes nothing. | `TestLiveRF3ReplicatedRecordRecoveryIdleProposesNothing` |
| An insert into a range another transaction scanned conflicts at commit, so the phantom write skew has no committed cycle. | `TestInteractivePhantomWriteSkewIsSerializable` and `TestInteractivePhantomWriteSkewConcurrentHistory` in [read_span_test.go](../../internal/distributedtxn/read_span_test.go) |
| A scan fenced at its first page visits each row once and reads it as it was before the statement, while the statement rewrites, deletes and inserts rows between pages in the scanned group and in later ones. | `TestScanPrefixPageFenceHidesWritesStagedMidScan` and `TestScanPrefixPageFenceRollback` in [scan_fence_test.go](../../internal/distributedtxn/scan_fence_test.go) |
| A cluster `UPDATE` or `DELETE` changes each row once across pages, and its read side does not grow with the table. | `TestDistributedTxStreamedUpdateDeleteTouchEachRowOnce` and `TestDistributedTxStreamedDMLReadSideMemory` in [distributed_tx_stream_dml_test.go](../../gateway/distributed_tx_stream_dml_test.go) |
| On RF3, the phantom write skew has no committed cycle across two gateways, in one and in two phases. A transaction's own writes inside its scanned range, and another transaction's write elsewhere in the same group, do not fail it. | `TestLiveRF3PhantomWriteSkewIsSerializable` in [replicated_participant_phantom_test.go](../../gateway/replicated_participant_phantom_test.go) |
| A range check fails on an insert, update, delete or pending intent in its range, exempts its owner's keys, and refuses a one-phase commit's writes with it. | `TestRangeCheckDecidesListedKeysValuesAndIntents` and `TestRangeCheckLongKeysPastTheInlineIntentBound` in [transaction_range_check_test.go](../../internal/replicatedstate/transaction_range_check_test.go) |
| A creation below a group's reclaim floor is refused and writes nothing, and every kind of creation is covered. | `TestReclaimFloorCoversEveryCreation`, `TestReclaimFloorRefusesLatePrepareAfterReclaim` in [transaction_reclaim_floor_test.go](../../internal/replicatedstate/transaction_reclaim_floor_test.go) |
| A staging transaction that a floor refuses raises its record's begin and reissues the stage, and its stages carry the record's begin, not their read timestamp. | `TestReclaimFloorLiveTransactionRaisesBegin`; `TestLiveRF3StagesCarryRaisedRecordBegin` in [replicated_txn_begin_test.go](../../gateway/replicated_txn_begin_test.go) |
| A durable request whose coordinator begin a floor refused aborts from any interrupted wave, and its abort tail, manifest appends included, settles below the floor. | `TestDurableRequestRunnerBeginRefusedAtFloorResumesFromEveryWave` in [replicated_request_floor_test.go](../../gateway/replicated_request_floor_test.go); `TestReclaimFloorSettlesRefusedRequestAbortTail`, `TestReclaimFloorSettlesRefusedRequestManifestAppend` in [transaction_reclaim_floor_abort_test.go](../../internal/replicatedstate/transaction_reclaim_floor_abort_test.go) |
| A coordinator begin met by a drain is refused for good, on every replica and across a reopen, and transactions begun earlier still finish. | `TestCoordinatorBeginDuringDrainIsRefusedForGood`, `TestSchemaChangeAppliesAroundDrainedBegin`, `TestRefusedBeginKeepsOlderTransactions` in [transaction_coordinator_drain_test.go](../../internal/replicatedstate/transaction_coordinator_drain_test.go) |
| A statement aborted at a floor is re-planned under a new identity, and any other abort is not. | `TestPostgreSQLCoordinatedWriteRetriesReclaimedAbort` in [pgwire_write_reclaimed_test.go](../../internal/gatewayruntime/pgwire_write_reclaimed_test.go) |
| The recovery lease check writes nothing. Owner progress renews the lease, and a reopened journal starts a full lease. | `TestJournalCoordinatorRecoveryLeaseIsWriteFreeAndRenewedByProgress` in [journal_test.go](../../internal/distributedtxn/journal_test.go) |

## Source map

- Codecs & apply: [internal/distributedtxn/replicated_codec.go](../../internal/distributedtxn/replicated_codec.go), [internal/replicatedstate/transaction_apply.go](../../internal/replicatedstate/transaction_apply.go)
- Interactive 2PC & HLC MVCC: [internal/distributedtxn/interactive.go](../../internal/distributedtxn/interactive.go), [internal/distributedtxn/interactive_mvcc.go](../../internal/distributedtxn/interactive_mvcc.go), [internal/hlc/clock.go](../../internal/hlc/clock.go)
- Interactive record & inline recovery: [gateway/replicated_txn_record.go](../../gateway/replicated_txn_record.go), [gateway/replicated_txn_recovery.go](../../gateway/replicated_txn_recovery.go), [gateway/replicated_decision_store.go](../../gateway/replicated_decision_store.go)
- Runner & recovery: [gateway/replicated_request_transaction_runner.go](../../gateway/replicated_request_transaction_runner.go), [replicated_transaction_recovery.go](../../gateway/replicated_transaction_recovery.go), [replicated_request_recovery.go](../../gateway/replicated_request_recovery.go)
- Process tests: [`durable-rf3-multirelation.yml`](../../.github/workflows/durable-rf3-multirelation.yml), [`owner_rf3_multigroup_transaction_test.go`](../../internal/raftservice/owner_rf3_multigroup_transaction_test.go)
