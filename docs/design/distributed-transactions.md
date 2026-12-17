# Distributed transactions

[Documentation](../README.md) / [Design](README.md) / Distributed transactions

One SQL insert can touch two Raft groups when the table and a unique
index live on different shards. The coordinator records one decision for
both. Otherwise a crash could leave a row without an index entry.

Use this guide to trace that decision. See the [request ledger](exactly-once-writes.md)
for retries and [embedded transactions](../transactions.md) for local writes.

## Scope and roles

RF3 supports two distributed transaction surfaces:

- **Fused write-program transactions (SQL wire / `exec_batch`):** A single
  atomic write program (`exec_batch` or one PostgreSQL autocommit statement)
  driven by the request ledger. Every participant applies or none does.
- **Interactive multi-shard transactions (`internal/distributedtxn` +
  `internal/hlc`):** A Go coordinator supporting multi-statement `Read`/`Write`,
  savepoints (`Savepoint`/`RollbackTo`/`ReleaseSavepoint`), HLC global MVCC
  `ReadCut` snapshots with uncertainty-window restarts, and 2PC commit/abort
  recovery. Before validating reads, the coordinator combines the RF3
  prepare votes into [one commit time](reads-and-time.md#transaction-commit-timestamp).
  If an abort write fails, it checks the decision store. When the outcome
  is still unknown, the intents stay in place for recovery.

In the fused write-program lane:

- **Coordinator group:** One participant group that stores the transaction
  control record and canonical manifest, fusing its own prepare into `Begin`.
- **Target groups:** All participant groups owning mutations (identified by
  dense schema-authenticated relation IDs; SQL text never enters Raft).
- **Ledger runner:** Any authorized frontend can resume from the ledger's
  sealed program and continuation cursor.

## Fused commit protocol

For membership-stable SQL programs the ledger packs up to four participants
into one wave. The gateway chooses the largest width that fits one 512 KiB
payload page even if each target needs the largest command in the plan.
If one target and its command exceed 256 KiB together, the plan uses
single-step waves. Older plans keep their recorded width on replay.

The gateway seals all commands before submission. It can submit four Raft
proposals concurrently using the same bounded helpers as interactive SQL.
It waits for all replies and folds votes in plan order. If a call fails,
recovery replays the pending wave. A short last wave submits only the
remaining targets.

For example, with three small groups and one manifest command, commit
takes five ledger waves. The coordinator prepares in the first wave,
both other groups prepare in the second, and the decision occupies the
third. One wave releases all three groups. The fifth retires the coordinator.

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

Each arrow is one replicated transaction command under membership-stable data
authority; its client identity is the transaction ID and its sequence derives
from the operation. A coordinated request runs the arrows as
[ledger waves](exactly-once-writes.md#request-identity-and-ledger-lifecycle).
Single-group mutations skip coordination (`ApplySingleTarget` or the direct
lane).

## Invariants, intents, and recovery

- **Decision before visibility:** Mutations become visible only at
  `ApplyReleaseTarget` after durable coordinator commit; resident per-group
  transaction state is capped at 128 MiB (paged manifests, no participant-count
  cap).
- **Intents:** Active intents bind `(relation, key)` from prepare until
  release. A fused prepare (participant `StagePrepareTarget` or the
  coordinator's begin) that meets another transaction's intent on any of its
  keys votes no at apply: it keeps only the compact released control witness
  (`PrepareResultCode` = `ResultIndexConflict`, revision 3), takes no intent,
  and never waits. Its coordinator then aborts like any failed condition. Two
  requests that collide on one key commit one and abort the other; requests
  whose coordinators each meet the other's intent can both abort. The read-only `MutationCheckDigestEqual` (key present
  with the expected length and SHA-256) and `MutationCheckAbsent` (key absent)
  run the ownership fence, change no row, count no affected row, and hold an
  intent until the decision; a failed check is the same rejected vote.
  A prepare that fails on the target's data votes no the same way but keeps
  the reason in its vote: `ResultKeyExists` (an insert-only put of a present
  key), `ResultUniqueIndexViolation` (a unique global-index entry another row
  owns), `ResultNotNullViolation`, or `ResultTypeViolation` (the relation's
  declared column refuses the document). These data refusals are
  deterministic, so neither the direct pool nor a client retries them; the
  concurrency conflicts above stay `ResultIndexConflict`. Exact-key point reads return
  `ErrTransactionIntentActive`; general SQL reads on a group with *any* active
  intent fail closed (`ErrReplicatedReadIntentActive`) rather than blocking.
- **Deterministic recovery:** Any authorized frontend holding
  `transaction_recovery` resumes from the ledger continuation cursor,
  re-proposing sealed bytes without re-evaluating SQL.
- **Execution memory:** Before its ledger Create a durable request reserves
  its own execution memory from the gateway's 256 MiB request budget and the
  node memory plan's query share: one plan page, the continuation, framing
  and three times its sealed contract's largest wave payload, about 1 MiB for
  a write of small rows and at most the 74 MB worst case. A request that does
  not fit waits in arrival order (at most 1024 waiters); one still waiting at
  its deadline, or finding the queue full, is refused with `53200` and
  nothing was written; a caller's cancellation stays a cancellation. A replay
  reserves what its sealed head declares
  ([`acquireDurableRequestStreamBytes`](../../gateway/replicated_request_stream_budget.go)).
- **Transient gaps after admission:** Once a request is admitted, a wave that
  finds no reachable leader, or a proposal whose outcome the gateway could
  not learn, does not end the call: the drive resumes from a fresh read of
  the request head once a leader answers, within the caller's deadline,
  exactly as recovery would; only a deadline that ends first reports an
  unknown outcome (`TestDurableRequestServiceWaitsOutALeaderlessGroup`). A
  recovery attempt and a call without a deadline still report the gap at
  once. A lost execution-pin Recover round is retried until the context ends,
  not for a fixed round count
  (`TestDurableRequestPinRecoverOutlastsLostRounds`).
- **Abandoned requests:** A gateway background driver settles requests whose
  client stopped retrying, so their prepared intents and ledger reservation
  do not outlive the client. Each pass reads one bounded page of every
  ledger range's open-request index and acts only on a request whose head
  revision and next step, and the epoch and lease revision of any active
  execution pin, did not change between two consecutive reads of that page,
  and whose active pin's lease has expired (the predicate execution-pin
  takeover uses: the ledger-home group's replicated commit clock, or on a
  quiet group the gateway's clock hint, has reached the expiry; apply decides
  on the replicated clock). A Sealed request
  is replayed exactly as a client retry replays it, reaching the commit or
  abort its sealed program dictates; a Planning request whose planning lease
  expired by applied index (2^20 applies in production, not renewed by page
  appends) is expired, its pages cleaned up, and settled as not executed
  ([abandoned requests](exactly-once-writes.md#abandoned-requests)). A
  request that cannot advance is classified once by its stall reason,
  exported, and not retried until its head or the catalog generation
  changes. No wall clock decides anything; the controller lease only avoids
  duplicate passes. A recoverer never takes a live request's outcome from
  its client: the driver skips requests its own gateway is driving, and a
  client that loses a race to another controller follows the request to its
  terminal within its own deadline and returns that terminal, not an
  unknown outcome
  ([live requests](exactly-once-writes.md#abandoned-requests)).
- **Static lane:** Legacy `vibedb-shard serve` uses a journaled coordinator
  with logical recovery pulses (note: static journal compaction omits pulse
  records and is not qualified recovery authority for in-flight coordinators).

## Limitations

- A standalone SQL/`pgwire` write on the RF3 path is one autocommit atomic
  write program. `BEGIN`…`COMMIT` on the cluster's PostgreSQL endpoint runs
  through the interactive coordinator (`internal/distributedtxn`) with HLC
  global MVCC; a statement it cannot stage is refused inside the block, never
  committed on its own ([PostgreSQL wire](../api/pgwire.md)). One block
  commits at most 256 written rows per table per shard group
  (`replicatedstate.MaxDistinctMutations`).
- Fused prepare and commit waves cover at most four targets. Normal aborts
  still fence and release each target in order.
- Group-granular SQL read refusal while any intent is active on a group.
- Abandoned-request recovery covers ledger-bound requests only. A wave a
  split or replica move overtook is sent again under the group's new fences
  and answered as the same wave; one whose keys the step moved away is a
  wrong-shard vote and the request aborts
  ([overtaken waves](exactly-once-writes.md#request-identity-and-ledger-lifecycle)).
  Recovery can abort a staging coordinator after a manifest change.
  After a confirmed abort it can skip a missing target only if the ledger
  proves that no prepare reached it. Rebuilding an unsealed payload requires
  the original digest to match. See the [remaining recovery limits](exactly-once-writes.md#limitations)
  for each `vibedb_txn_recovery_stuck` reason. Interactive `BEGIN`
  transactions are not ledger-bound and are not recovered by the driver.

## Source map

- Codecs & apply: [internal/distributedtxn/replicated_codec.go](../../internal/distributedtxn/replicated_codec.go), [internal/replicatedstate/transaction_apply.go](../../internal/replicatedstate/transaction_apply.go)
- Interactive 2PC & HLC MVCC: [internal/distributedtxn/interactive.go](../../internal/distributedtxn/interactive.go), [internal/distributedtxn/interactive_mvcc.go](../../internal/distributedtxn/interactive_mvcc.go), [internal/hlc/clock.go](../../internal/hlc/clock.go)
- Runner & recovery: [gateway/replicated_request_transaction_runner.go](../../gateway/replicated_request_transaction_runner.go), [replicated_transaction_recovery.go](../../gateway/replicated_transaction_recovery.go), [replicated_request_recovery.go](../../gateway/replicated_request_recovery.go)
- Process tests: [`durable-rf3-multirelation.yml`](../../.github/workflows/durable-rf3-multirelation.yml), [`owner_rf3_multigroup_transaction_test.go`](../../internal/raftservice/owner_rf3_multigroup_transaction_test.go)
