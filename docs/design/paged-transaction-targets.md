# Paged transaction targets

[Documentation](../README.md) / [Design](README.md) / Paged transaction targets

Status: proposed, not implemented. Implementation is blocked on the
activation gate described under [Compatibility](#compatibility).

Today one RF3 transaction can change at most 256 rows per table per
shard group (`replicatedstate.MaxDistinctMutations`). A `COPY` of 257
rows into one group fails with `54000`. This design removes that limit
without raising the per-command bound. That bound feeds the apply batch,
the command digest and the frozen capacity profile.

## Where the limit bites

The gateway profiles already allow 50,000 to 10 million mutations per
transaction (`gateway/profile.go`). The binding cap is per command:

- `appendReplicatedSQLMutation` (`gateway/replicated_sql_transaction.go`)
  refuses a 257th mutation for one relation in one group.
- The participant store (`gateway/replicated_participant_store.go`) drops
  read checks to fallback at the same bound.
- `postgresSession.CopyRowLimit` (`gateway/pgwire.go`) refuses a `COPY`
  above 256 rows up front, and `pgwire_matviews.go` batches by the same
  constant.

The request ledger path (autocommit, `COPY`) and the interactive
coordinator both build targets through these builders, and both send the
same participant commands:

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

A target with n > 1 pages runs these commands, all under the
transaction's client identity with consecutive sequences:

1. `StagePrepareTargetPage` for pages 0 to n−2. Each page carries at
   most `MaxDistinctMutations` mutations per relation, within
   `MaxBatchBytes`. Its payload rows are keyed `(txn, page, relation)`
   and its intents are written as they are today. The control is in
   `TargetStaged` and records `PagesStaged` and the running page chain.
2. `StagePrepareTarget` for page n−1, carrying the page index and count.
   It checks `PagesStaged == n−1` and that the finished chain equals
   `MutationDigest`. It then takes the prepare timestamp and the closure
   hold, and votes as today.
3. After a commit decision: `ApplyReleaseTargetPage` for pages 0 to n−2,
   then `ApplyReleaseTarget`. Each command publishes one page at the
   decision's commit timestamp and deletes that page's payload and
   intent rows. The first release moves the control to
   `TargetReleasing`. Every release advances `PagesReleased`. The final
   one releases the closure hold, decrements the active count and moves
   to `TargetReleased`.
4. Abort uses `AbortReleaseTargetPage` the same way, with deletes only.
   It is valid from `TargetStaged` with a recorded refusal, from
   `TargetPrepared`, and from an abort fence over staged pages.

## Page boundaries

### Keys never span pages

A key can appear more than once in one relation batch. `planMutations`
folds the repeats into one final mutation, in order, and a check that
shares a key is invalid caller data. A split must not separate those
mutations, or two pages would plan the same key independently.

The gateway splitter therefore cuts on key groups, not on mutation
count:

1. Within each relation batch, group mutations by key, keeping the first
   occurrence order of keys and the original order inside a key.
2. Fill a page with whole key groups until the next group would exceed
   `MaxDistinctMutations` mutations, or `MaxBatchBytes`, for that relation.
3. A single key group larger than one page is refused with `54000`
   before anything is proposed. No SQL statement produces one: the
   builders fold a row's writes to one mutation per key.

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

## Chained digest

Each replica must verify the whole write set, not only each page.
`MutationDigest` in every command of a paged target is the chain root:

```
c_0 = SHA-256("vibedb/txn/page-chain\x00" || txn ID || n as u32)
c_{i+1} = SHA-256(c_i || i as u32 || D_i)
MutationDigest = SHA-256("vibedb/txn/page-root\x00" || c_n)
```

`D_i` is the canonical mutation digest of page i, the value the outer
decoder recomputes today for one command (`replication/command.go`). A
page command carries its index, n and `D_i`. The decoder recomputes
`D_i` from the page's relation bytes and refuses a mismatch, exactly as
it does now.

The control stores `c_i` after each stage page. The final
`StagePrepareTarget` checks `PagesStaged == n−1`, extends the chain with
its own page and compares the root with `MutationDigest`. A gap, a
reordering, a missing page or a substituted page fails that check and
the target votes no. The coordinator manifest and
`ReplicatedCoordinatorBindsTarget` bind the root, so the coordinator and
every target agree on the full set without either seeing all of it.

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

The implementation must prove fact 2 for every write lane, not only the
two named here. That includes plain session commands, request ledger
singleton writes and split capture. Each must refuse a key with a live
intent. This is a precondition of the first machine change.

## Readers see all or nothing

- Range and scan reads refuse while `TransactionIntentRows != 0` in the
  group (`data_read.go`). Unreleased pages keep their intents, so no
  current-time scan observes a half-released target.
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
  the final prepare follow on the same group. The existing recovery
  pulses and abort reach a staged own target as they reach a prepared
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

`transaction_recovery_read.go` must return `PagesStaged`,
`PagesReleased` and the page count. With those, a gateway or the
recovery service resumes a release or abort at the next page. A crash
between release pages therefore never loses the decision: the decision
is durable at the coordinator, and the released prefix is durable at the
target.

`BuildDurableRequestLogicalProgram` seals each target's ordered
mutation list. The program records the page count per target, and the
apply contract digest of the program binds the two splitter bounds.
Replay rebuilds identical pages without evaluating SQL again, because
the split is a function of the sealed list and those bounds. The
interactive coordinator stores the same count in its decision record.

## Bounds

- Resident transaction state per group stays capped at
  `MaxTransactionResidentBytes` (128 MiB). That cap, not a row count,
  becomes the limit on one target. A page that would cross it is refused
  as a no vote, never as an error.
- Before the per-relation cap can be lifted, the implementation must
  check every other per-command or per-target cap:
  - `distributedtxn.MaxIntentScopes`
  - `replication.MaxMutations`
  - the sealed program's `MaxActivePayloadBytes`
  - the request ledger plan-page and wave records
  - the session retry ring
  - `loadTransactionRelationPayloads`, which today scans the whole
    transaction prefix and must become a scan of one page's
    `(txn, page)` prefix
- The gateway's wave planner treats each page as one command. Pages of
  different targets can share a wave. Pages of one target are ordered.
- The gateway holds the sealed program's mutations already. Splitting
  them borrows slices and allocates no per-page copy. Machine page
  planning reuses the existing per-command scratch, so memory per page
  is the same as one command today.

## Cost while pages are in flight

Current-time scans of the group refuse with
`ErrReplicatedReadIntentActive` while any intent row exists. A
100,000-row target in one relation is 391 stage pages and 391 release
pages, so scans of that group stay refused for about 782 committed Raft
entries instead of 2. The per-entry latency on a loaded host is not yet
measured. The first implementation step benchmarks it and states the
number here. Point reads of other keys, and `AS OF` reads before the
prepare timestamp, keep working.

## Compatibility

### Codes and states only grow

- The new operations take the next free `ReplicatedOperation` codes after
  `ReplicatedPulseCoordinator`. Retired codes are never reused.
- `TargetReleasing` is appended after `TargetReleased` (value 6).
  `TargetState.valid` widens its range, and no persisted value changes.
- `PagesStaged`, `PagesReleased`, the page count and the chain are new
  control fields. A control with a page count of zero or one must encode
  byte-identically to today.
- `deterministicBundleApplySemantics` is not edited. Changing it changes
  every group's apply contract digest, and the open in `machine.go`
  then refuses every existing group (`apply_contract_match=false`). The
  paged semantics get their own golden vectors instead.

### Old replicas must never see a paged command

An old binary has no defence against a paged command or row:

- `planTransactionCommand` returns `ErrTransactionStateCorrupt` for an
  unknown operation, which fails the replica.
- `transactionStateOperationCompatible` rejects a persisted target
  control in `TargetStaged`. A snapshot carrying a staging or releasing
  control would make an old learner refuse to open.

So the gate must hold at the proposer, and it must cover every host of
every Raft replica, including learners. The apply path never consults
it, because a process-local value would let replicas diverge.

The commit that added `ReplicatedPulseCoordinator` (e5beeb42a) added an
operation code with no gate at all, so it is no precedent for a safe
rollout. The only cluster-wide gate today is
`clusterversion.FeatureGate`. It is advanced only after every live node
advertises the target version and `Finalize` commits it. The proposed
gate is a new cluster version with a `paged_transaction_targets`
feature. The gateway would build a paged target only when that feature
is enabled, and would otherwise refuse it with `54000` as today.

### Blocker

The gate is not yet usable for this purpose:

- `FeatureGate` lives in `gatewayruntime` (`UpgradeCoordinator`). The
  `gateway` package and the participant builders do not see it, and no
  feature is consulted on a write path yet.
- Version reports come from `gatewayruntime` nodes. It is not verified
  that every process hosting a Raft replica, including a standalone
  `vibedb-shard` and a learner receiving a snapshot, takes part in the
  version window. A replica host outside the window could receive a
  paged command.

Until both are settled, the paged commands must not be added to the
machine, even unused. Op codes and control fields would then be fixed
before the rollout rule that protects them.

## Implementation order

Each step is one pull request. Each keeps small transactions on exactly
today's bytes.

1. **Activation.** Wire the cluster version gate to every replica host
   and expose it to the gateway write path. Prove that a host outside
   the version window cannot join a group or receive its snapshot.
2. **Machine commands, no emitter.** This step adds:
   - the codec and control fields
   - page-keyed payload rows and the one-page payload scan
   - stage, release and abort pages
   - the duplicate-key NO vote
   - the closure hold in `TargetReleasing`
   - recovery read fields
   - golden vectors

   Tests cover machine-level paged prepare, release and abort, a
   duplicate key across pages, crash and reopen mid-release, the model
   differential test with the new operations, and zero-allocation and
   two-phase benchmarks unchanged for one-page targets.
3. **Gateway.** This step adds the splitter, the sealed page count, the
   wave and recovery resumption, the interactive path and the
   single-group lane switch. It lifts the builder cap only behind the
   gate. Tests commit 10,000 rows in one RF3 transaction and in one
   `COPY`, and kill the gateway between release pages.
4. **Docs.** Update the limits in [transactions](../transactions.md),
   [pgwire](../api/pgwire.md) and [limits](../reference/limits.md).
