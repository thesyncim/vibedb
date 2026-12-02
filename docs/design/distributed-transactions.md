# Distributed transactions

[Documentation](../README.md) / [Design](README.md) / Distributed transactions

Multi-group RF3 writes (cross-shard mutations or base table + independently
placed global indexes) commit atomically through a fused participant protocol
driven by the [request ledger](exactly-once-writes.md). For embedded
serializable transactions, see [transactions](../transactions.md).

## Scope and roles

RF3 has one commit path, the fused write program driven by the request
ledger. Two surfaces lower to it:

- **Write programs (SQL wire / `exec_batch`):** A single atomic write program
  (`exec_batch` or one PostgreSQL autocommit statement). Every participant
  applies or none does.
- **Interactive transactions (PostgreSQL `BEGIN`…`COMMIT`):** Statements
  stage writes in the gateway; `COMMIT` lowers the whole block to one
  write program ([interactive transactions](#interactive-transactions)).

In the fused write-program lane:

- **Coordinator group:** One participant group that stores the transaction
  control record and canonical manifest, fusing its own prepare into `Begin`.
- **Target groups:** All participant groups owning mutations (identified by
  dense schema-authenticated relation IDs; SQL text never enters Raft).
- **Ledger runner:** Any authorized frontend can resume from the ledger's
  sealed program and continuation cursor.

## Fused commit protocol

Adjacent steps fuse into single Raft proposals (`2 × targets + 2` sealed waves
on commit; `3 × targets + 2` on abort):

```mermaid
sequenceDiagram
    participant R as Frontend (ledger runner)
    participant C as Coordinator group
    participant T as Target groups (sequential)
    R->>C: BeginPrepareManifestCoordinator
    loop each other target
        R->>T: StagePrepareTarget (mutations + intents)
        T-->>R: prepared / rejected
    end
    R->>C: CommitCoordinator or AbortCoordinator
    loop each target
        R->>T: ApplyReleaseTarget or AbortReleaseTarget
    end
    R->>C: RetireCoordinator
    R->>R: publish terminal result in ledger
```

Each arrow runs inside a [route-gate session](exactly-once-writes.md#request-identity-and-ledger-lifecycle).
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
  whose coordinators each meet the other's intent can both abort. The unfused
  `StageTarget` is not a vote and still loses the control CAS without
  persisting anything. The read-only `MutationCheckDigestEqual` (key present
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
- **Abandoned requests:** A gateway background driver settles requests whose
  client stopped retrying, so their prepared intents and ledger reservation
  do not outlive the client. Each pass reads one bounded page of every
  ledger range's open-request index and acts only on a request whose head
  revision and next step, and the epoch and lease revision of any active
  execution pin, did not change between two consecutive reads of that page,
  and whose active pin's lease fence is behind the ledger's applied index
  (the predicate execution-pin takeover uses). A Sealed or Prepared request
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

## Interactive transactions

`BEGIN`…`COMMIT` on the cluster's PostgreSQL endpoint keeps a workspace in
the gateway session ([`internal/distributedtxn/interactive.go`](../../internal/distributedtxn/interactive.go)):
the buffered writes, the preimage each written row was observed with, the
read tokens a `SERIALIZABLE` block validates, and savepoints. Nothing reaches
a shard before `COMMIT`.

- **Reads:** Each statement reads the latest committed row: a linearizable
  leader point read for an exact primary-key lookup, a strong scan of every
  shard otherwise, merged with the block's own buffered writes. A read that
  meets another request's in-flight intent retries briefly and then fails
  with `40001` (`TestInteractiveCommitRF3AbandonedCoordinatorIsFinishedByAnotherGateway`);
  intents cover whole virtual buckets, and a scan is refused while any
  intent is active on its group, so this can report a conflict on a row
  nobody is writing.
- **Read tokens:** A token is absent, or the row's length and SHA-256.
  `READ COMMITTED` keeps the last observation of a row, frozen once the
  block writes it; `SERIALIZABLE` keeps the first observation of every row
  read by primary key, and a later read that observes a different value
  fails at once with `40001`. `ROLLBACK TO SAVEPOINT` undoes writes only: a
  token taken after the savepoint is kept and validated at `COMMIT`, since
  the client already saw that row, and it counts toward the size limit.
- **Lowering at `COMMIT`:** Every key is re-routed at the `COMMIT`-time
  catalog, not at the group a statement saw. A written row becomes
  `PutDigestEqual`/`DeleteDigestEqual` on its preimage, or `PutAbsent` when
  the row was observed absent; a row inserted and deleted again becomes
  `CheckAbsent`. A `SERIALIZABLE` read becomes `CheckDigestEqual` or
  `CheckAbsent`; a written row's guard subsumes its read. Every maintained
  global index of a written table receives the net change of each entry
  across the block (`PutAbsentOrEqual`, `DeleteDigestEqual`, or
  `PutDigestEqual` for an entry that moves between rows), the same mutation
  kinds the autocommit lowering uses. The targets, one per group, are
  ordered canonically and committed through the same fused Create and runner
  as a write program; a single-group block takes the same coordinated path.
  A failed compare is a rejected vote and the request aborts with `40001`. A
  `PutAbsent` of a present key (`ResultKeyExists`) or a unique-index entry
  another row owns (`ResultUniqueIndexViolation`) is a data refusal the
  shard reports to the gateway driving the request, which answers `23505`;
  a `COMMIT` finished by another gateway's recovery learns only that it
  aborted and answers `40001`.
- **Isolation:** `READ COMMITTED` guards only written rows, so a lost update
  aborts but write skew commits. `SERIALIZABLE` also validates every primary
  key read, read-only blocks included (they submit a check-only request);
  scans and predicate reads are refused with `0A000`, so there is no phantom
  protection. Validation runs at commit, not against a snapshot: a block
  that later aborts may have seen rows that were never committed together.
  `REPEATABLE READ` is refused until shards carry commit timestamps.
- **Size:** A statement fails with `54000` (leaving the block failed) once a
  relation in one group would hold more than
  `replicatedstate.MaxDistinctMutations` (64) distinct keys, counting written
  rows, validated reads, and index entries, or once a wave of the request
  would exceed 16 MiB. The session keeps upper bounds of the lowered request
  per changed key ([`gateway/interactive_limits.go`](../../gateway/interactive_limits.go)),
  so a statement costs its own keys. Each key's contribution is checked with
  the same per-mutation bounds the exact lowering applies (key and document
  bytes of the row and of every index entry, one route per group); only when
  a bound reaches its limit, two entries net onto one index entry, or the
  bytes pass 8 MiB does it run the exact lowering. A block is thus refused
  for size at the statement that crosses a limit
  (`TestInteractiveLimitTrackerAgreesWithGlobalIndexes`). `COMMIT` lowers
  exactly again at the `COMMIT`-time catalog and refuses the block with
  `54000` if that lowering exceeds a limit, so a catalog that changed after
  the statements can still refuse at `COMMIT`. The workspace (64 MiB) counts its undo log.
- **Issuer lanes:** A gateway commits on eight request-ledger issuer lanes
  under its internal authority. Their installation identities and request
  secrets are written to the gateway's local state
  (`<catalog-session-journal>.interactive-lanes`) before any grant is
  opened, so a restart or a failed open reopens the same lanes and opens no
  new grant. A lane reads its next sequence from its ledger high-water row
  when it opens and whenever an ambiguous Create left the sequence unknown;
  request IDs are a keyed hash of the sequence, so the lane can rebuild the
  key of any request it admitted. A `COMMIT` holds a lane only across its
  Create.
- **Reclamation:** Every sixteen admissions, and when the ledger refuses a
  Create for capacity, a lane runs a bounded pass with the lane held
  ([`ReclaimIssuerLane`](../../gateway/replicated_request_issuer_reclaim.go)):
  for each sequence past its high-water it acknowledges a terminal nobody
  acknowledged (the terminal row carries the raw ACK capability), finishes
  a collection an interrupted ACK left, and advances the high-water, which
  deletes the sequence row and the ACK tombstone. The high-water stays
  contiguous, so the pass stops at a request whose `COMMIT` is still
  running in this gateway (it never acknowledges a terminal before its
  client reads it, `TestInteractiveCommitRF3ReclaimSkipsALiveCommit`) or
  that has not reached its terminal. Past such a pin it still acknowledges
  and collects the terminals it can, leaving each one's 393-byte sequence
  row and 706-byte ACK tombstone, and it asks recovery for a pass. Each pass
  behind the same pin continues that walk where the previous one stopped
  and wraps, so a tail longer than one pass's budget is covered across
  passes. A pass that made no progress leaves its trigger armed, except
  behind a `COMMIT` still running in this gateway, which acknowledges its
  own terminal. A lane whose unreclaimed
  tail reaches 1024 sequences admits nothing new: COMMITs use the other
  lanes, and a `COMMIT` is refused with `53000` only once every distinct
  lane was found pinned; a lane another `COMMIT` holds is waited for
  (`TestInteractiveCommitRF3PinnedLanesStopAdmitting`,
  `TestInteractiveCommitLanesRefuseOnlyWhenEveryLaneIsPinned`). A lane whose
  status read finds its tail at the bound after it was taken is passed over
  too. The gateway logs a line naming the pinning sequence; the pinned lanes
  and the unreclaimed tail are available in process
  (`InteractiveCommitter.LaneStats`) and are not yet exported as metrics. A pass over a lane
  with no unfinished request returns the ledger to exactly its lane rows,
  including after a lost ACK or an unknown outcome that recovery finished
  (`TestInteractiveCommitRF3LaneReclaimLeavesNoResidue`); closing the
  committer runs one last pass.
- **Lane file loss:** the lane file holds the only copy of each lane's
  request secret. A torn or corrupt file stops the endpoint from starting
  with an error naming the file; removing it starts eight new lanes, and the
  old lanes' catalog grants, ledger high-water rows and every request they
  admitted that was not yet reclaimed then stay in the ledger for good.
- **Outcome:** `COMMIT` succeeds only when the ledger terminal says
  committed. A gateway that stops after the Create leaves an ordinary open
  request, which any gateway's recovery driver finishes. An ambiguous Create
  is retried under the same key; once any attempt was ambiguous, only an
  admitted head or a terminal is definite, so a later capacity or refusal
  answer reports `40003`. A Create refused before any proposal, or refused
  by the ledger with no head written and no earlier ambiguity, reports
  `40001` (nothing was written; retry the block), or `53000` for capacity.
  Before its Create a `COMMIT` reserves its execution memory from the
  gateway's 256 MiB request budget and the node memory plan's query share:
  plan page, continuation and three times its largest wave's payload, about
  1 MiB for a block of small rows, and at most the 74 MB worst case. A
  request that does not fit waits in arrival order (at most 1024 waiters);
  one still waiting at its deadline, or finding the queue full, is refused
  with `53200` and nothing was written
  ([`acquireDurableRequestStreamBytes`](../../gateway/replicated_request_stream_budget.go)).
  After the Create, a wave that finds no reachable leader, or a proposal
  whose outcome the gateway could not learn, does not end the `COMMIT`: the
  drive resumes from a fresh read of the request head once a leader answers,
  within the statement deadline, exactly as recovery would; only a deadline
  that ends first reports `40003`. A lost execution-pin recovery round is
  retried the same way, bounded by the deadline rather than a round count
  (`TestDurableRequestServiceWaitsOutALeaderlessGroup`).
  The ACK after the terminal runs detached
  from the statement under its own 2-second bound and its failure is
  harmless: the next reclamation pass acknowledges the terminal.

## Limitations

- A standalone SQL/`pgwire` write on the RF3 path is one autocommit atomic
  write program; `BEGIN`…`COMMIT` is one write program built at `COMMIT`. A
  statement the block cannot stage is refused inside it, never committed on
  its own ([PostgreSQL wire](../api/pgwire.md)). One block holds at most 64
  distinct keys per relation per shard group.
- Interactive isolation is `READ COMMITTED` or validated-at-commit
  `SERIALIZABLE` without phantom protection; there is no snapshot read.
- Targets prepare sequentially in the fused write-program lane (latency scales
  linearly with participant count).
- Group-granular SQL read refusal while any intent is active on a group.
- Abandoned-request recovery covers ledger-bound requests only. A request
  naming a target that a completed split superseded stays stuck
  (`vibedb_txn_recovery_stuck{reason="descriptor_mismatch"|"payload_mismatch"|"route_mismatch"}`)
  with its intents held; no abort path exists for it.
- Interactive transactions have in-process tests on real RF3 owners
  (two gateways, coordinator abandonment, lane reclamation) and a fault-free
  process test (`TestPGXClusterEndpoint`), but no process-level fault test.

## Source map

- Codecs & apply: [internal/distributedtxn/replicated_codec.go](../../internal/distributedtxn/replicated_codec.go), [internal/replicatedstate/transaction_apply.go](../../internal/replicatedstate/transaction_apply.go)
- Interactive transactions: [internal/distributedtxn/interactive.go](../../internal/distributedtxn/interactive.go), [gateway/distributed_tx_session.go](../../gateway/distributed_tx_session.go), [gateway/interactive_commit.go](../../gateway/interactive_commit.go), [gateway/interactive_commit_lanes.go](../../gateway/interactive_commit_lanes.go), [gateway/interactive_limits.go](../../gateway/interactive_limits.go), [gateway/replicated_request_issuer_reclaim.go](../../gateway/replicated_request_issuer_reclaim.go), [gateway/replicated_participant_store.go](../../gateway/replicated_participant_store.go)
- Runner & recovery: [gateway/replicated_request_transaction_runner.go](../../gateway/replicated_request_transaction_runner.go), [replicated_transaction_recovery.go](../../gateway/replicated_transaction_recovery.go), [replicated_request_recovery.go](../../gateway/replicated_request_recovery.go)
- Process tests: [`durable-rf3-multirelation.yml`](../../.github/workflows/durable-rf3-multirelation.yml), [`owner_rf3_multigroup_transaction_test.go`](../../internal/raftservice/owner_rf3_multigroup_transaction_test.go)
- Interactive tests: [`interactive_commit_rf3_test.go`](../../internal/raftservice/interactive_commit_rf3_test.go) (real RF3 owners and ledger), [`distributed_tx_pgwire_test.go`](../../gateway/distributed_tx_pgwire_test.go), [`interactive_index_test.go`](../../gateway/interactive_index_test.go)
