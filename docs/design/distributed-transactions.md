# Distributed transactions

[Documentation](../README.md) / [Design](README.md) / Distributed transactions

Multi-group RF3 writes (cross-shard mutations or base table + independently
placed global indexes) commit atomically through a fused participant protocol
driven by the [request ledger](exactly-once-writes.md). For embedded
serializable transactions, see [transactions](../transactions.md).

## Scope and roles

RF3 supports two distributed transaction surfaces:

- **Fused write-program transactions (SQL wire / `exec_batch`):** A single
  atomic write program (`exec_batch` or one PostgreSQL autocommit statement)
  driven by the request ledger. Every participant applies or none does.
- **Interactive multi-shard transactions (`internal/distributedtxn` +
  `internal/hlc`):** A Go coordinator supporting multi-statement `Read`/`Write`,
  savepoints (`Savepoint`/`RollbackTo`/`ReleaseSavepoint`), HLC global MVCC
  `ReadCut` snapshots with uncertainty-window restarts, and 2PC commit/abort
  recovery.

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
  release. Conflicting prepares abort; exact-key point reads return
  `ErrTransactionIntentActive`; general SQL reads on a group with *any* active
  intent fail closed (`ErrReplicatedReadIntentActive`) rather than blocking.
- **Deterministic recovery:** Any authorized frontend holding
  `transaction_recovery` resumes from the ledger continuation cursor,
  re-proposing sealed bytes without re-evaluating SQL.
- **Static lane:** Legacy `vibedb-shard serve` uses a journaled coordinator
  with logical recovery pulses (note: static journal compaction omits pulse
  records and is not qualified recovery authority for in-flight coordinators).

## Limitations

- The SQL/`pgwire` RF3 path exposes autocommit atomic write programs only;
  interactive multi-shard `BEGIN`/`COMMIT` with HLC global MVCC is currently
  exposed via the `internal/distributedtxn` Go coordinator.
- Targets prepare sequentially in the fused write-program lane (latency scales
  linearly with participant count).
- Group-granular SQL read refusal while any intent is active on a group.

## Source map

- Codecs & apply: [internal/distributedtxn/replicated_codec.go](../../internal/distributedtxn/replicated_codec.go), [internal/replicatedstate/transaction_apply.go](../../internal/replicatedstate/transaction_apply.go)
- Interactive 2PC & HLC MVCC: [internal/distributedtxn/interactive.go](../../internal/distributedtxn/interactive.go), [internal/distributedtxn/interactive_mvcc.go](../../internal/distributedtxn/interactive_mvcc.go), [internal/hlc/clock.go](../../internal/hlc/clock.go)
- Runner & recovery: [gateway/replicated_request_transaction_runner.go](../../gateway/replicated_request_transaction_runner.go), [replicated_transaction_recovery.go](../../gateway/replicated_transaction_recovery.go)
- Process tests: [`durable-rf3-multirelation.yml`](../../.github/workflows/durable-rf3-multirelation.yml), [`owner_rf3_multigroup_transaction_test.go`](../../internal/raftservice/owner_rf3_multigroup_transaction_test.go)
