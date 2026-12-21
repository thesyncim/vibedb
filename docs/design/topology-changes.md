# Topology changes

[Documentation](../README.md) / [Design](README.md) / Topology changes

During a move, two nodes can hold identical copies of the same rows.
Which one may serve them? The catalog publishes the route and replicas
enforce the ownership version on each request. The controller records
its decisions in the catalog so a replacement can finish the move even
if the last reply was lost.

**Invariant.** In any one catalog generation, each key range has exactly
one group allowed to serve it. Replicas check the ownership version on
every request, so a copy that exists on disk but is not named by the
current version serves nothing.

| Change | What must remain true | Procedure |
| --- | --- | --- |
| Replace a replica | A majority can still commit. | [Node failure](../operations/node-failure.md) |
| Remove a node | Replicas move and the frontend drains. | [Scaling](../operations/scaling.md) |
| Divide a range | Each key has one serving owner at cutover. | [Splits](../operations/hot-shard-splits.md) |

## Core mechanisms

### Moving one replica

1. Admit the move and grant the membership change. Add the target as a
   learner. It cannot serve while it installs a snapshot.
2. Promote the caught-up learner to a fourth voter. If the retiring
   member leads, [transfer leadership](#leader-transfer).
3. Change ownership on the leader, publish the route and drain the old route.
4. Remove the retiring voter. Retire its local copy on the source.

The catalog stores each operation under a deterministic ID. A controller
advances a record only if the previous version still matches. A standby
that takes the lease can resume from that version.

The gateway log names the step a move is waiting at, from `add-learner`
to `retire-source`. The operator page lists
[every step name](../operations/distributed.md#rf3-quorum-and-replica-replacement).

Two moves can plan against the same catalog generation. If one publishes
first, the other controller rechecks its group and snapshot proof before
updating its planned publication to follow the new generation. This also
applies to the catalog fence after removing the old voter. The controller
preserves the move ID and rejects a plan that skipped a generation when
it was created.

### Copying the snapshot

`internal/snapshottransfer` transfers a certified artifact in authenticated,
resumable chunks. Each chunk gets one stream. The data service releases
connection slots and in-flight bytes before ending it. The receiver waits
for that end before opening another stream. The snapshot listener releases
its own connection slot after the stream ends.

A busy response means the sender reached a limit. Retry later. A refusal
means the sender does not serve the requested descriptor. Other errors
identify the phase and byte offset. Abandoning a staged copy requires
proof of cancellation from the catalog.

### Recovering a lost reply

The controller records an intent before executing a step. A retry or
wrong-leader reply leaves that intent open, even when replaying an older
journal. Retry with the same operation, step and request. Changing the
request under the same identity is a conflict. Once a terminal reply is
durable, the controller returns it without performing the action again.

The node executing an ownership change or retirement records the operation,
step, group, allocation, command fence, member and store. Retirement adds
the removal term. The node supplies its current runtime incarnation and,
for ownership, its current term. These values can change between retries.
A change to the durable identity returns a conflict naming the field.

Keep retrying the dispatched step until it settles. A later observation
that the target is behind cannot replace that step with a wait. Retirement
takes one round trip.

### Proving the snapshot was installed

A target serves a certificate only for its current WAL base. A checkpoint
can replace that base immediately after bootstrap. The controller reads the
target again and records the certified learner state, base digest and
completed step in one write-once catalog update.

| What the controller sees | Result |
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

An empty node can receive catalog, ledger and data replicas through the
same move procedure. A catalog move also updates the [route seed](routing.md#catalog-generations-and-route-seeds)
at every frontend.

Draining a frontend is **one-way**. It leaves the controller election and
releases any lease it holds. A standby can take over at the next epoch.

1. `Prepared` closes admission for new native and PostgreSQL connections.
2. `Enforcing` lets existing sessions continue under a grant.
3. `Retired` ends service. By default `safe_to_stop` waits for clients to
   disconnect. Set `FrontendDrainGracePeriod` to close lingering sessions
   after a deadline.

## Hot-shard splits

```mermaid
flowchart LR
    Req[Routed traffic] --> Rec[SABLE sketch]
    Rec --> HS["Hot-shard controller<br/>sustained pressure + logical cooldown"]
    HS -->|split or move| SC["Split controller<br/>derives next step from durable state"]
```

`autosplit` records pressure per allocation using the SABLE sketch.
The `hotshard` controller uses logical windows and prefers a split to a
move. To understand why a split stopped, read its operation row first.

### Split operation cursor

The replicated catalog keeps one progress record per split. Slots 0–2
identify the action, child and catalog generation. Slot 3 records the
highest phase reached. Slot 4 identifies the member holding the evidence.
Slot 5 explains a wait. Once set, the owner cannot change. The catalog
refuses a lower phase or a return to preparation.

| Phase | Work |
| --- | --- |
| 1–2 | Start capturing changes and build snapshot artifacts. |
| 3 | Stage the child, replay changes and propose sealing the source. |
| 4–5 | Apply the seal, replay the last changes and certify cutover. |
| 6–8 | Activate and adopt children, publish routes and drain old traffic. |
| 9 | Prune the retained range, retire capture and release sessions. |
| 11 | Complete. A later pass deletes the row without further admission or observation. Phase 10 is unused. |

**Find the evidence owner.** The member whose capture supplies the first
`BuildArtifacts` owns the descriptor, artifacts, journal tail, certificate
and prune cursor. Before pinning, `selectSourceCut` chooses the elected
leader with the highest term. After pinning, all source observations and
actions go to the owner.

Before each replay or observation the controller asks source members to
restore leadership to this owner. The highest-term leader can transfer
only with its own fence and a caught-up owner. These requests need no
journal entry. Repeat them on the next pass if a reply is lost.

**Resolve uncertain work first.** A wave is a set of dispatched commands
whose results belong to the same decision. Replay an unresolved wave before
taking another observation. Every destination checks its local evidence
before recording acceptance or a definite conflict. An earlier term or a
seal requested behind an unsealed source produces a conflict. An unknown
outcome or failed settlement blocks later waves.

**Choose the next action.** `Resume` reads the row and one source observation.
Resolve all shard-control routes before journaling the action. If the next
step is unsafe, write only the reason, and only if it changed. This wait
does not count as progress.

**Handle a race at apply time.** Admission reads applied state. An earlier
log entry can still start a transaction, change membership, repeat a
transition or retire a capture. If a move, seal or schema change then loses
its preconditions, replicas keep their bindings and advance their applied
indexes. `State.TransitionRefusal` records the command digest and reason.

The owner releases the user-data latch when the retry sees the refusal,
on cancellation before admission or at term end. An identical proposal
can be retried. Splits take another observation, moves retry the same step
and schema probes report refusal. An invalid envelope or conflicting
cluster, shard, allocation or group identity indicates divergence and
stops the replica.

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

A waiting split holds every effect it has applied and resumes from the same
row when the barrier clears; it never re-runs an earlier phase. A split whose
owner is down waits for it; when the owner returns, the restore makes it the
leader again and the split continues. A split whose owner is lost for good
cannot finish.

### Transaction barriers

Both controllers check `ActiveTransactionCount` before changing ownership.
A split checks the owner's source evidence before sealing. A move checks
the leader's applied state after promoting the fourth voter and moving
leadership. While transactions remain, neither controller proposes the
step. The split records `source_transactions_active` in slot 5. The move
keeps its existing record and stays at four voters.

Look up the operation ID in the logs and check `vibedb_split_barriers_total`
or `vibedb_move_barriers_total`. Each blocked pass asks the controller's
gateway to check every ledger range. The group cannot tell which range
holds the request. Track these attempts with
`vibedb_txn_recovery_attempts_total{trigger="topology_barrier"}`.

Recovery needs two observations of an unchanged request. Two blocked
passes can supply them. A commit, abort or successful client retry lets
the next pass proceed. Three cases can take longer.

- Check `vibedb_txn_recovery_stuck` for an unreachable target after DDL.
- A live execution pin must expire on the group's commit clock.
- The client must settle an interactive `BEGIN` transaction.

A transaction can still begin between observation and apply. A refused
seal waits under `pending_wave` until the source applies past it. The
controller can then resolve the conflict. A move sees a generic failure
because the control stream omits the reason. Its next pass can observe
the transaction.

### Leader transfer

The controller asks the leader to transfer and observes the group again.
If another member now leads, the step succeeded even if the reply was lost.
Otherwise the controller records `leader_transfer_not_effective` in
`vibedb_move_barriers_total`. It tries again on the next pass without
failure backoff.

**Before admission**, the group keeps accepting proposals. The chosen
target must be active, replicating, current through the commit index
and free of pending snapshots. The target and enough voters to elect it
must have no outstanding [read-authority promises](reads-and-time.md#read-authority).
The leader checks these conditions again at admission. RawNode sends
the uncommitted tail and `MsgTimeoutNow`.

**During transfer**, the node queues proposals because RawNode would
drop them. `LeaderTransferAbortTicks` limits the attempt to five heartbeat
ticks, half an election timeout or 250 ms with the default ticker.

| Outcome | What happens to queued writes |
| --- | --- |
| Leader leaves its term | Wait up to the same tick bound to learn the new leader. Refuse queued proposals before Raft admission. The shard rereads state and reports an unknown outcome. If it names the new leader, the gateway can retry there immediately. |
| Leader retains its term | Abort the transfer and return `ErrLeaderTransferNotEffective`. Submit the queue in the original term. |

A proposal admitted before transfer can already be in the new leader's
log. Its caller may still receive an unknown outcome. Resend the exact
bytes with the same session sequence so the new leader can return the
stored result if the write committed.

Every settled transfer writes one stderr line on the leader's node:
`RF3 leader transfer group=… from=… to=… term=… result=completed|not_effective
pending_ticks=… admission=… settlement=…`. `admission` is the proof and
readiness wait before RawNode admitted the transfer. `settlement` is the time
from admission until the owner read the outcome, an upper bound on how long
the transfer held the group's proposals before it settled.

### Gateways behind an applied step

For a short time a replica can enforce a new owner while the gateway
still sees the old catalog. A refusal includes the replica's applied
command. Compare generations before retrying.

| Replica compared with catalog | Gateway response |
| --- | --- |
| No field lower, at least one higher | For reads, direct write preparation and durable SQL planning, wait for a route covering the returned command. Resolve it again. |
| Replica behind | Continue discovery until a member serves the published command. |

Waiting gateways watch publications and share authority refreshes with
backoff from 25 to 250 ms. Even an unrelated publication wakes the waiter
without another data-group request.

The move controller continues from ownership through publication in one
turn. It waits for leadership or target apply if necessary. After an
unrelated catalog update wins the race, it derives publication again from
the new head. Restart resumes the same sequence. Ending the turn earlier
would make clients wait for the slowest unrelated move in that pass.

## Migration pacing

Each node shares a `migrationbudget.Budget` across transfers. Defaults
allow two heavy phases, 16 MiB for chunks, 64 MiB/s for CPU and disk work
and 32 MiB/s over the network. Per-group WAL processes keep static rates.
Shared node logs sample pressure every 250 ms.

High pressure halves the rates, down to 12.5% of the configured rate. Two
severe windows in a row pause new phases. Three quiet windows restore
12.5 percentage points. The [migration runbook](../operations/migration.md#foreground-pressure-feedback)
has the thresholds for each signal and how to read them from two samples.

## Split-child sources

A split source confers what no catalog digest covers: the SQL preimage used to
plan children, the apply template, per-node child roots, and snapshot
addresses. The catalog commits only digests, so roots are listed explicitly.
Descendants are a pure function of that inventory and one catalog snapshot:

1. The catalog CAS that publishes a non-retained child also writes its
   `split_origin.creation` checkpoint: initial range, command fence, and
   replica-0 member. It is mandatory and immutable within the allocation.
2. To plan a split of that child, the gateway walks `split_origin` to a
   registered root in the same snapshot, recomputes each child identity with
   the helper planning itself uses, and requires the recomputed group and the
   derived schema digest to equal what the catalog committed.
3. Each link derives only once its creating operation is terminal and
   collected (absent from the operation journal).
4. The derived entry passes the same validator as a listed root.

Nothing is cached, so every gateway and every restart computes identical plan
bytes. Child roots follow the shard's rule,
`<parent root>/<operation>/child-<k>/split-children`.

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

Register roots at startup or `CREATE TABLE`. A request cannot register
a source. The retained child keeps its group, allocation generation and
digest. Deriving other children requires `"descendant_roots": "nested"`.
`vibedb cluster dev` enables this on shared node logs, including for new
tables. At adoption, `vibedb-shard` registers schema generation and donor
services. The child can then split, install a schema or supply a move
without restart.

### What gets copied and reclaimed

Include every relation in the recipe, even global indexes stored on this
shard. Planning, capture and child staging reject incomplete recipes.
Indexes follow the same capture, replay, activation and pruning as rows.

- A plan repeats relation identities for each child replica. Three
  relations can use 24 KiB. Admission caps the intent at 40 KiB. A record
  holds that intent plus one wave of up to 64 KiB.
- First split or schema capture, or installation of a nonempty capture
  snapshot, attaches a hidden table to `CheckpointGroup`. Its cache uses
  `replicatedCaptureDurableOptions`. WAL-backed shards use
  `DurabilityBufferedVisible` with `SealedRecoveryJournalBytes = 0` and no
  `.rjournal`. Records accommodate a future bundle of 59 relations.
- Each retained prune command deletes one relation batch at most, normally
  64 keys. Before completion, `CommandSplitCaptureRetire` deletes the
  activation row on every replica at the same log index. Replicas detach
  capture, reclaim 64 records per applied entry and finish cleanup before
  another capture starts. Pruning also releases the split's own sessions.
  Snapshots taken earlier carry the activation row so installing replicas
  can reattach capture.

### Pressure that remains after a split

A controller records each failure against its operation ID and continues
to the next row. An unplannable source can still win each tick because
planning fails before publication of a new pressure sample.
`splitcontroller.CandidatePlanner` can skip such sources within a
generation. The runtime admits one move or split per sample. Other hot
sources keep their evidence. `hotshard.DefaultPolicy()` supports up to
eight disjoint splits and eight moves.

One hot key cannot be divided. The planner can isolate a dominant bucket
or report an unsplittable source. Check
`vibedb_hot_shard_unsplittable_sources` and
`vibedb_hot_shard_unsplittable_windows_total`. A move is nominated only
at power-of-two streak lengths. For read pressure consider
`SET vibedb.read_policy = 'follower'` or `'stale'` after reviewing
[replica selection](reads-and-time.md#replica-selection). Both rotate
across healthy responsive followers within `max(2 ms, 25% of minEWMA)`.

### What CI exercises

- `dev-hot-split.yml` exercises a primary-key-only split, repeated splits
  of the default table and descendants across restart, and a table with
  local, unique global and nonunique global indexes split through a
  non-retained child and restarted.
- `ci.yml` runs `hot-shard-mutation` for one split with a local index
  and a remote unique global index.
- Controller-driven replica replacement runs on Linux. On macOS
  `portable-rf3` tests learner promotion and membership in isolation.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| A replica move settles correctly when the controller stops at every step boundary. | `TestReplicatedMoveControllerSettlesEveryCrashBoundary` in [replicated_controller_test.go](../../internal/rebalance/replicated_controller_test.go) |
| A retried snapshot step keeps its exact execution record. | `TestReplicatedMoveSnapshotRetryRetainsExactExecution` |
| A transfer to an unresponsive target is aborted and proposals resume. | `TestLeaderTransferToUnresponsiveTargetResumesProposals` in [leader_transfer_repro_test.go](../../internal/raftmember/leader_transfer_repro_test.go) |
| A transfer waits for the target's read-authority promise to lapse. | `TestLeaderTransferWaitsForTargetPromiseToLapse` |
| A draining frontend keeps a native connection it already accepted. | `TestFrontendDrainKeepsAcceptedNativeConnection` in [frontend_drain_test.go](../../internal/gatewayruntime/frontend_drain_test.go) |

## Source map

- Snapshot & moves: [internal/snapshottransfer/repository.go](../../internal/snapshottransfer/repository.go), [internal/rebalance/replicated_controller.go](../../internal/rebalance/replicated_controller.go)
- Scaling & drain: [gateway/replicated_scaling.go](../../gateway/replicated_scaling.go), [internal/gatewayruntime/scaling_controller.go](../../internal/gatewayruntime/scaling_controller.go), [internal/gatewayruntime/frontend_drain.go](../../internal/gatewayruntime/frontend_drain.go)
- Splits & pacing: [autosplit/sketch.go](../../autosplit/sketch.go), [internal/hotshard/controller.go](../../internal/hotshard/controller.go), [internal/splitcontroller/reconcile.go](../../internal/splitcontroller/reconcile.go), [internal/migrationbudget/pressure.go](../../internal/migrationbudget/pressure.go)
- Catalog convergence: [gateway/replicated_route_convergence.go](../../gateway/replicated_route_convergence.go)
- CI gates: [`seamless-scale-in-out.yml`](../../.github/workflows/seamless-scale-in-out.yml), [`dev-hot-split.yml`](../../.github/workflows/dev-hot-split.yml)
