# Topology changes

[Documentation](../README.md) / [Design](README.md) / Topology changes

During a replica move or range split, multiple nodes can temporarily hold
identical copies of the same rows. The catalog assigns each range to a single
owner per generation, replicas enforce the ownership version on every request
so unowned copies serve nothing, and controllers persist each transition in
the catalog so a replacement controller can resume from the last recorded step
even after a lost reply.

**Invariant.** In any single catalog generation, each key range has exactly
one group authorized to serve it. Replicas verify the ownership version on
every request, ensuring that an unreferenced on-disk copy serves no traffic.

| Change | Preserved guarantee | Procedure |
| --- | --- | --- |
| Replace a replica | A majority can still commit. | [Node failure](../operations/node-failure.md) |
| Remove a node | Replicas move and the frontend drains. | [Scaling](../operations/scaling.md) |
| Divide a range | Each key has one serving owner at cutover. | [Splits](../operations/hot-shard-splits.md) |

## Core mechanisms

### Moving one replica

1. Admit the move, grant the membership change, and attach the target as a
   learner (it serves nothing while installing a snapshot).
2. Promote the caught-up learner to a fourth voter, and
   [transfer leadership](#leader-transfer) if the retiring member leads.
3. Update ownership on the leader, publish the new route, and drain the old
   route.
4. Remove the retiring voter and retire its local copy on the source.

Each operation lives in the catalog under a deterministic ID; controllers
advance a record only when its predecessor version still matches, enabling a
standby taking the lease to resume cleanly. Gateway logs report the active
step from `add-learner` through `retire-source` (see the
[complete step list](../operations/distributed.md#rf3-quorum-and-replica-replacement)).

When two moves plan against the same catalog generation and one publishes
first, the other revalidates its group and snapshot proof before rebasing its
planned publication onto the new generation (including the catalog fence after
removing the retiring voter), keeping its move ID while rejecting plans that
skipped a generation when created.

### Copying the snapshot

`internal/snapshottransfer` moves certified artifacts in authenticated,
resumable chunks, opening one stream per chunk; the data service frees
connection slots and in-flight bytes before closing each stream, the receiver
awaits stream close before requesting the next chunk, and the snapshot
listener frees its own slot once the stream ends. Busy responses indicate
sender throttling (retry later), refusals mean the sender does not serve the
descriptor, other errors report phase and byte offset, and discarding a staged
copy requires proof of cancellation from the catalog.

### Recovering a lost reply

Controllers persist an intent before issuing each step; retries and
wrong-leader replies leave that intent open (even across replays of older
journals), so callers retry using the same operation, step, and request
(mutating the request under the same identity conflicts). Once a terminal
reply persists, the controller returns it without re-executing the step.

Nodes executing ownership changes or retirements record the operation, step,
group, allocation, command fence, member, and store (plus removal term for
retirement), supplying their current runtime incarnation and (for ownership)
term, which may change across retries; any mismatch in durable identity
returns a conflict naming the differing field. Dispatched steps must be
retried until settled—subsequent observations showing the target behind
cannot replace the step with a wait—and retirement completes in one round
trip.

### Proving the snapshot was installed

Because targets serve certificates only for their current WAL base (which a
checkpoint can replace immediately after bootstrap), the controller re-reads
the target and records the certified learner state, base digest, and completed
step in a single write-once catalog update:

| Observation | Result |
| --- | --- |
| No installed state | `ErrReplicaMoveTargetUnobserved`. Leave the step executing. |
| Installed and served digests differ before recording | `ErrReplicaMoveBaseUnavailable` and `ErrReplicaMoveBaseReplaced` name both digests. Retry until a matching observation is available. |
| Installation recorded, then the target restarts | Recovery uses the catalog proof. Replaying a checkpoint can change its digest. Verify the move binding, presence of a base and applied index and term at or beyond the certified point. |

## Online scale-out, scale-in, and frontend drain

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Joining: cluster join
    Joining --> Active: readiness proved
    Active --> Draining: decommission (frontend drain)
    Draining --> Decommissioned: zero-reference scan digest
    Decommissioned --> [*]: safe_to_stop=true
```

Empty nodes absorb catalog, ledger, and data replicas through the same move
protocol; moving the catalog also updates each frontend's
[route seed](routing.md#catalog-generations-and-route-seeds).

Frontend drain is **one-way**: the node leaves controller elections, releases
any held lease so a standby can take over on the next epoch, and progresses
through three states:

1. `Prepared` stops admitting new native and PostgreSQL connections.
2. `Enforcing` lets existing sessions finish under a grant.
3. `Retired` ends service. By default `safe_to_stop` waits for clients to
   disconnect; `FrontendDrainGracePeriod` closes lingering sessions once a
   deadline passes.

## Hot-shard splits

```mermaid
flowchart LR
    Req[Routed traffic] --> Rec[SABLE sketch]
    Rec --> HS["Hot-shard controller<br/>sustained pressure + logical cooldown"]
    HS -->|split or move| SC["Split controller<br/>derives next step from durable state"]
```

`autosplit` measures per-allocation pressure using the SABLE sketch, and the
`hotshard` controller evaluates logical windows while preferring splits over
moves. Diagnosis of a stalled split starts with its operation row.

### Split operation cursor

The replicated catalog stores one progress record per split: slots 0–2 hold
action, child, and catalog generation; slot 3 holds the highest phase reached;
slot 4 pins the evidence-owning member (immutable once set); and slot 5
records any wait reason. The catalog rejects phase regressions or returns to
preparation.

| Phase | Work |
| --- | --- |
| 1–2 | Start capturing changes and build snapshot artifacts. |
| 3 | Stage the child, replay changes and propose sealing the source. |
| 4–5 | Apply the seal, replay the last changes and certify cutover. |
| 6–8 | Activate and adopt children, publish routes and drain old traffic. |
| 9 | Prune the retained range, retire capture and release sessions. |
| 11 | Complete. A later pass deletes the row without further admission or observation. Phase 10 is unused. |

**Evidence owner.** The member supplying the initial `BuildArtifacts` owns the
descriptor, artifacts, journal tail, certificate, and prune cursor. Before
pinning, `selectSourceCut` picks the elected leader with the highest term;
afterward, all source observations and actions route to the owner. Prior to
each replay or observation, the controller asks source members to return
leadership to that owner (the highest-term leader transfers only under its own
fence to a caught-up owner; these requests need no journal entry and simply
repeat on the next pass if dropped).

**Resolving uncertain work.** A wave groups commands belonging to a single
decision. Controllers replay unresolved waves before taking new observations;
each destination checks local evidence before recording acceptance or a
definite conflict (older terms or seals behind unsealed sources conflict), and
unknown outcomes or failed settlements block subsequent waves.

**Selecting the next action.** `Resume` reads the cursor row and one source
observation, resolving all shard-control routes before journaling an action.
If the next step is unsafe, it writes only the barrier reason when changed
(not counted as progress).

**Apply-time races.** Because admission reads applied state, an earlier log
entry can still start a transaction, change membership, repeat a transition,
or retire a capture. When a move, seal, or schema change consequently loses
its preconditions, replicas preserve their bindings, advance their applied
indexes, and record command digest and reason in `State.TransitionRefusal`.
The owner releases its user-data latch upon observing the refusal, on
pre-admission cancellation, or at term end; identical proposals can retry
(splits re-observe, moves retry the same step, schema probes report refusal),
while invalid envelopes or conflicting cluster, shard, allocation, or group
identities indicate divergence and halt the replica.

Barrier reasons:

| Reason | Meaning |
|---|---|
| `source_leader_unknown` | The action needs the source leader and no member answered as leader. |
| `source_owner_not_leader` | The action needs the source leader and the member holding the evidence is a follower. |
| `observation_behind_cursor` | No answering member carries the evidence the row's phase implies, or the chosen member derives an earlier phase. |
| `sessions_held` | The source still holds exactly-once sessions at the seal or the publication. |
| `pending_wave` | The retained outcome-unknown wave did not settle on replay. |
| `action_unroutable` | A destination of the decided action has no exact shard-control route. |
| `source_owner_unreachable` | The evidence owner did not answer. |
| `source_transactions_active` | The seal is next and the source holds an open distributed transaction ([transaction barriers](#transaction-barriers)). |

Waiting splits retain every applied effect and resume from the same row once
the barrier lifts without rerunning earlier phases; splits whose owner is down
wait until it returns (restoring leadership resumes progress), while permanent
owner loss prevents completion.

### Transaction barriers

Both controllers check `ActiveTransactionCount` before transferring ownership
(splits check owner source evidence pre-seal; moves check leader applied state
after promoting voter 4 and transferring leadership). While transactions remain
open, splits record `source_transactions_active` in slot 5 and moves hold at
four voters.

Inspect the operation ID in logs alongside `vibedb_split_barriers_total` or
`vibedb_move_barriers_total`. Because a group cannot identify which ledger
range owns a transaction, each blocked pass asks the controller's gateway to
check every ledger range (`vibedb_txn_recovery_attempts_total{trigger="topology_barrier"}`).
Recovery requires two observations of an unchanged request (two blocked passes
suffice), clearing on commit, abort, or client retry; three cases can linger:

- unreachable targets after DDL (tracked in `vibedb_txn_recovery_stuck`);
- live execution pins awaiting expiry on the group's commit clock;
- interactive `BEGIN` transactions awaiting client completion.

A transaction starting between observation and apply causes a refused seal to
wait under `pending_wave` until the source applies past it so the controller
can resolve the conflict; moves see a generic control-stream failure and
re-observe the transaction on the next pass.

### Leader transfer

The controller requests leadership transfer and re-observes the group: if
another member now leads, the step succeeded despite any lost reply;
otherwise, it increments `leader_transfer_not_effective` in
`vibedb_move_barriers_total` and retries on the next pass without backoff.

**Before admission**, proposals keep flowing. The chosen target must be
active, replicating, caught up to the commit index, and free of pending
snapshots, with neither the target nor an electing quorum holding active
[read-authority promises](reads-and-time.md#read-authority). After rechecking
those conditions at admission, RawNode emits its uncommitted tail and
`MsgTimeoutNow`.

**During transfer**, the node queues proposals rather than letting RawNode
drop them; `LeaderTransferAbortTicks` bounds the attempt to five heartbeat
ticks (half an election timeout, 250 ms at default ticker rate):

| Outcome | Queued writes |
| --- | --- |
| Leader leaves its term | Wait up to the same tick bound to learn the new leader, then refuse queued proposals pre-admission. Shards re-read state and report unknown outcome (naming the new leader enables immediate retry there). |
| Leader retains its term | Abort the transfer, return `ErrLeaderTransferNotEffective`, and submit the queue under the original term. |

Proposals admitted before transfer may already reside in the new leader's log
even if the caller saw an unknown outcome; resend the exact bytes and session
sequence so the new leader returns the stored result if committed. Every
settled transfer logs one stderr line on the leader:
`RF3 leader transfer group=… from=… to=… term=… result=completed|not_effective
pending_ticks=… admission=… settlement=…` (`admission` measures pre-transfer
proof and readiness wait; `settlement` measures admission through owner
observation, bounding how long proposals were held).

### Gateways behind an applied step

When a replica enforces a newer owner before a gateway observes the updated
catalog, refusals carry the replica's applied command so the gateway can
compare generations:

| Replica compared with catalog | Gateway response |
| --- | --- |
| No field lower, at least one higher | For reads, direct write preparation, and durable SQL planning, wait for a route covering the returned command and re-resolve. |
| Replica behind | Continue discovery until a member serves the published command. |

Waiting gateways watch publications and share authority refreshes (25 to
250 ms backoff), waking even on unrelated publications without issuing extra
data-group probes. Move controllers proceed from ownership through publication
in one turn (waiting for leadership or target apply as needed and rebasing
onto any winning unrelated catalog update; restarts resume the same
sequence), avoiding stalling clients behind the slowest unrelated move in a
pass.

## Migration pacing

Each node shares a `migrationbudget.Budget` across transfers (defaults: two
heavy phases, 16 MiB chunks, 64 MiB/s CPU/disk, 32 MiB/s network). Per-group
WAL processes keep static rates, whereas shared node logs sample pressure
every 250 ms: high pressure halves rates down to 12.5%, two consecutive severe
windows pause new phases, and three quiet windows restore 12.5 percentage
points. See
[foreground pressure feedback](../operations/migration.md#foreground-pressure-feedback)
for thresholds and sampling instructions.

## Split-child sources

Because catalog digests omit the SQL preimage, apply template, per-node child
roots, and snapshot addresses required to plan further splits, root sources
are listed explicitly and descendants derive deterministically from that
inventory plus one catalog snapshot:

1. The catalog CAS publishing a non-retained child also writes its mandatory,
   immutable `split_origin.creation` checkpoint (initial range, command
   fence, and replica-0 member).
2. To plan splitting that child, the gateway walks `split_origin` back to a
   registered root in the same snapshot, recomputes each child identity using
   the planning helper, and requires matching group and derived schema digest.
3. Links derive only once their creating operation is terminal and collected
   (absent from the operation journal).
4. Derived entries pass the exact same validator as listed roots.

Nothing is cached, so every gateway and restart produces identical plan bytes.
Child roots sit at `<parent root>/<operation>/child-<k>/split-children`.

## Limitations

### When a split can proceed

| Condition | Effect |
| --- | --- |
| Exactly-once sessions remain | `sessions_held` blocks sealing. The split settles only its own sessions. Other sessions must finish independently. |
| Evidence owner unavailable | Wait for that owner to return. Permanent loss prevents completion. |
| Unrelated catalog update | `Plan.RebaseUnrelatedCatalog` targets the observed generation plus one while retaining the original source and seal route generations. |
| Distribution manifest, placement or source route changed | `ErrTopologyConflict` blocks the split. |
| Child's creating operation still in the journal, schema generation advanced or any replica moved | Reject derivation before admission. |
| Lineage deeper than eight or nested root path longer than 768 bytes | Reject the child. Repeated low-child splits lengthen the path. |

Register roots at startup or `CREATE TABLE` (requests cannot register
sources). Retained children keep their group, allocation generation, and
digest; deriving other children requires `"descendant_roots": "nested"`
(enabled by `vibedb cluster dev` on shared node logs, including new tables).
At adoption, `vibedb-shard` registers schema generation and donor services so
children can split, install schemas, or source moves without restarting.

### What gets copied and reclaimed

Recipes must include every relation on the shard (including local global
indexes); planning, capture, and child staging reject incomplete recipes, and
indexes follow the same capture, replay, activation, and pruning pipeline as
rows:

- Plans repeat relation identities per child replica (three relations can take
  24 KiB; admission caps intents at 40 KiB, and records hold that intent plus
  one wave up to 64 KiB).
- First split or schema capture (or installing a nonempty capture snapshot)
  attaches a hidden table to `CheckpointGroup` using
  `replicatedCaptureDurableOptions`; WAL-backed shards use
  `DurabilityBufferedVisible` with `SealedRecoveryJournalBytes = 0` and no
  `.rjournal`, sizing records for up to 59 relations.
- Retained prune commands delete at most one relation batch (normally 64
  keys). Before completion, `CommandSplitCaptureRetire` deletes the activation
  row on every replica at the same log index so replicas detach capture,
  reclaim 64 records per applied entry, and finish cleanup before starting
  another capture (pruning also releases the split's own sessions; earlier
  snapshots retain the activation row so installing replicas reattach capture).

### Pressure that remains after a split

Controllers record failures against each operation ID and continue to the next
row, though an unplannable source can still win every tick because planning
fails before publishing a new pressure sample (`splitcontroller.CandidatePlanner`
skips such sources within a generation). Runtimes admit one move or split per
sample while preserving evidence for other hot sources;
`hotshard.DefaultPolicy()` allows up to eight disjoint splits and eight moves.

Single hot keys cannot divide, so planners either isolate a dominant bucket or
flag unsplittable sources (`vibedb_hot_shard_unsplittable_sources`,
`vibedb_hot_shard_unsplittable_windows_total`; moves nominate only at
power-of-two streak lengths). For read pressure, consider
`SET vibedb.read_policy = 'follower'` or `'stale'` after checking
[replica selection](reads-and-time.md#replica-selection), both rotating across
healthy followers within `max(2 ms, 25% of minEWMA)`.

### What CI exercises

- `dev-hot-split.yml` tests a primary-key-only split, repeated splits of the
  default table and descendants across restart, and a table with local, unique
  global, and nonunique global indexes split through a non-retained child and
  restarted.
- `ci.yml` runs `hot-shard-mutation` for one split with a local index and a
  remote unique global index.
- Controller-driven replica replacement runs on Linux; on macOS,
  `portable-rf3` tests learner promotion and membership in isolation.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| A replica move settles correctly when the controller stops at every step boundary. | `TestReplicatedMoveControllerSettlesEveryCrashBoundary` in [replicated_controller_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rebalance/replicated_controller_test.go) |
| A retried snapshot step keeps its exact execution record. | `TestReplicatedMoveSnapshotRetryRetainsExactExecution` |
| A transfer to an unresponsive target is aborted and proposals resume. | `TestLeaderTransferToUnresponsiveTargetResumesProposals` in [leader_transfer_repro_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftmember/leader_transfer_repro_test.go) |
| A transfer waits for the target's read-authority promise to lapse. | `TestLeaderTransferWaitsForTargetPromiseToLapse` |
| A draining frontend keeps a native connection it already accepted. | `TestFrontendDrainKeepsAcceptedNativeConnection` in [frontend_drain_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/frontend_drain_test.go) |

## Source map

- Snapshot & moves: [internal/snapshottransfer/repository.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/snapshottransfer/repository.go), [internal/rebalance/replicated_controller.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rebalance/replicated_controller.go)
- Scaling & drain: [gateway/replicated_scaling.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_scaling.go), [internal/gatewayruntime/scaling_controller.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/scaling_controller.go), [internal/gatewayruntime/frontend_drain.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/frontend_drain.go)
- Splits & pacing: [autosplit/sketch.go](https://github.com/thesyncim/vibedb-cluster/blob/main/autosplit/sketch.go), [internal/hotshard/controller.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/hotshard/controller.go), [internal/splitcontroller/reconcile.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/splitcontroller/reconcile.go), [internal/migrationbudget/pressure.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/migrationbudget/pressure.go)
- Catalog convergence: [gateway/replicated_route_convergence.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_route_convergence.go)
- CI gates: `seamless-scale-in-out.yml`, `dev-hot-split.yml`
