# Topology changes

[Documentation](../README.md) / [Design](README.md) / Topology changes

A controller can fail between copying data and changing the owner. Its
successor reads the operation record in the replicated catalog, checks what
the replicas applied and resumes from that point. A complete copy alone
cannot authorize a new replica to serve traffic.

| Change | What must remain true | Procedure |
| --- | --- | --- |
| Replace a replica | A majority can still commit. | [Node failure](../operations/node-failure.md) |
| Remove a node | Replicas move and the frontend drains. | [Scaling](../operations/scaling.md) |
| Divide a range | Each key has one serving owner at cutover. | [Splits](../operations/hot-shard-splits.md) |

## Core mechanisms

- **Catalog operation journals:** Deterministic IDs advanced by CAS; a standby
  controller taking over after lease failover resumes from the exact row.
- **Snapshot transfer (`internal/snapshottransfer`):** Streams authenticated,
  resumable chunks of a certified artifact (never Raft `MsgSnap`) into a
  non-serving target repository; abandonment requires a catalog cancellation
  witness. Each chunk is one stream. The data service ends a stream only
  after releasing that request's connection slots and inflight bytes, and the
  target opens the next stream only after it has seen that end, so a
  sequential transfer does not compete with its own finished requests for
  those ceilings. The snapshot listener's own connection slot is still
  released after the stream ends. A source that declines a request after
  reading it answers with a refusal header instead of a bare close: busy at
  an admission ceiling (retryable) or refused for a descriptor it does not
  serve. The target reports any other stream failure with its phase and
  artifact offset.
- **Replica moves:** Admit move → grant membership → add learner + install
  snapshot → promote to RF4 → transfer leader if source leads → publish catalog
  + drain old route → remove and retire source. The ownership step (on the
  leader) and source retirement (on the source) are journaled on the node
  that runs them under their durable identity only: operation, step, group,
  allocation, command fence, member, store, and for retirement the removal
  term. That node binds its own runtime incarnation, and for the ownership
  step its current term, when it runs the action, so a retry after a restart,
  a term change, or a lost reply is the same action, and retirement takes one
  round trip. A retry that changes any identity field is refused as a
  conflict, and the refusal names the field. The controller therefore
  retries a dispatched ownership or retirement step under the step it was
  dispatched with until it settles: a passive wait it derives meanwhile (the
  target briefly behind the leader's publication on a busy group) does not
  replace that step. A replica serves the move's snapshot-base certificate
  only while it is that replica's current WAL base, and a node checkpoint can
  replace it while the move is still running. The controller therefore
  acknowledges the snapshot step only together with its base: right after
  the target bootstraps, it observes the target again, binds the certificate
  the target now serves, and records the base digest and the learner state it
  certifies in the move's catalog operation record in the same
  compare-and-set that marks the step applied (write-once). Recovery binds
  the move from that record from then on. If the target has already replaced
  the installed base by then, the step stays executing and the pass fails
  with `ErrReplicaMoveBaseUnavailable` and `ErrReplicaMoveBaseReplaced`,
  naming the target's installed and served digests; a target that reports
  no installed state yields `ErrReplicaMoveTargetUnobserved` instead. The
  step is acknowledged on the first later pass whose observation binds the
  target's installed base; until then nothing durable holds it. Once the base
  is recorded, the record, not the target's current installed-base digest,
  proves the install: a restart that replays the target's checkpoint through
  `InstallSnapshot` re-certifies the same state under a new digest, so the
  installed check then needs only the move's binding, an installed base, and
  the target's applied index and term at or past the base.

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

- **Scale-out / rebalance:** Enrolls an empty node and moves catalog, ledger,
  and data groups uniformly (moving the catalog group rolls every frontend's
  [route seed](routing.md#catalog-generations-and-route-seeds) live).
- **Scale-in & frontend drain:** Closes new public native/pgwire admission
  (`Prepared`), issues a continuation grant for existing sessions (`Enforcing`),
  then retires (`Retired`). By default `safe_to_stop` waits until clients
  disconnect; configuring `FrontendDrainGracePeriod` force-closes lingering
  sessions after the grace window. Drain is one-way: it also retires the
  frontend from the controller lease election, releasing a held lease so a
  standby takes over at the next epoch, and the frontend never competes for
  it again.

## Hot-shard splits

```mermaid
flowchart LR
    Req[Routed traffic] --> Rec[SABLE sketch]
    Rec --> HS["Hot-shard controller<br/>sustained pressure + logical cooldown"]
    HS -->|split or move| SC["Split controller<br/>derives next step from durable state"]
```

`autosplit` (SABLE) records per-allocation pressure; the clockless `hotshard`
controller admits splits (prioritized over moves); `splitcontroller` drives:
`capture → build artifacts → stage child → catch up tail → seal source →
certify cutover → activate child → adopt runtime → publish catalog → drain →
prune retained → complete`.

### Split operation cursor

A split's catalog-RF3 operation row is its only progress record. Cursor slots
0-2 name the current action (kind, child, catalog generation); slot 3 is the
phase high-water mark; slot 4 is the source evidence owner and, once nonzero,
never changes; slot 5 is the barrier reason. Phases are 1
capture, 2 artifacts, 3 stage (child staging, unsealed tail catch-up, and the
seal proposal), 4 seal applied, 5 certify (sealed tail, cutover certificate),
6 children, 7 publish, 8 drain, 9 prune (including capture retirement and
session release), 10 unused, 11 complete. The catalog refuses a row whose
phase decreases, whose owner changes, or that returns to preparation.

Each pass decides before it writes. `Resume` derives the next action from the
row and one source observation and returns either an action whose phase is not
below the row's, or a barrier. A barrier writes no action and no wave; it
records only its reason in slot 5, and only when the reason changes, and the
controller loop does not count it as progress. Before an action is journaled,
every destination's shard-control route is resolved; an action that cannot
reach a destination is the `action_unroutable` barrier. A row that retains an
outcome-unknown wave replays that wave before observing; a replay that does not
settle is the `pending_wave` barrier. A destination settles the exact local
witness before journaling acceptance or a terminal conflict. A source
refuses a seal if it has advanced past the requested cut without sealing.
It also refuses a request fenced by an earlier term on that source member.
Once the conflict is durable, the controller can decide from a fresh
observation. An uncertain outcome or a failed local settlement keeps later
waves blocked. A row already Complete is deleted without admission or
observation.

Source progress (capture descriptor, artifacts, tail, certificate, prune
cursor) is stored only on the members that executed the source actions. The
member whose capture the first BuildArtifacts reads becomes the evidence owner
(slot 4). From then on the source is observed only through the owner, and
every source action is sent to the owner. Before an owner is pinned (and during
source leadership handoff or failover), `selectSourceCut` calls
`SelectSourceLeaderReplica` to pick the highest-term elected Raft leader so a
stale deposed leader from an older term is never chosen. Each pass, before it
replays or observes, the controller sends an unjournaled restore to every
source member; the leader, if it is not the owner, hands leadership to the
owner (`TransferSplitSourceLeadership`, which needs the leader's fence and a
caught-up owner). A refused or lost restore is offered again on the next pass.
A seal is not decided while the source holds an open distributed transaction,
which the ownership transition refuses.

Admission of an ownership transition (a split seal or a replica-move step)
or a schema transition reads only applied state, so an entry already in the
log can move its preconditions before it applies: a transaction stage or
coordinator begin, a configuration change, an earlier copy of the same
transition, or a capture retire. Such a transition applies as a recorded
refusal: every replica keeps its binding, advances its applied index, and
stores the refused command's digest and reason in `State.TransitionRefusal`.
The proposing owner sees the refusal on the next retry, releases its
user-data latch, and re-proposes the exact bytes; the split decides again
from a fresh observation, the replica move retries the same step, and a
schema rollout's settlement probe reports the command as refused. A
transition whose immutable identity (cluster, shard, allocation, group) or
envelope does not match still stops the replica: admission on the same group
already proved those, so a mismatch at apply is divergence. The owner also
releases the latch when the transition is cancelled before admission or its
term ends.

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

A split's seal and a replica move's ownership step are ownership
transitions, which a group refuses while it holds an open distributed
transaction. The move reaches its ownership step after the target is a
fourth voter and leadership has left the retiring replica. Both controllers read the group's
`ActiveTransactionCount` before proposing: the split from its source
evidence, the move from the serving leader's applied state. While it is
non-zero the operation records barrier `source_transactions_active` and
neither proposes nor journals the step. The split's barrier is cursor slot 5
of its row; the move's record is unchanged, so the move stays at four voters.
Both are counted by reason (`vibedb_split_barriers_total`,
`vibedb_move_barriers_total`) and logged with the operation id.

A controller pass that records this barrier demands a durable request
recovery pass over every ledger range from the gateway running the
controller (`vibedb_txn_recovery_attempts_total{trigger="topology_barrier"}`).
The group does not record which ledger range homes the request that holds
it. Recovery acts on a request only after two reads in which it held still,
so a barrier held for two controller passes supplies both reads. The barrier
clears when recovery commits or aborts the request, or its client retries it
to a terminal; the next controller pass then proposes the step.

A demand does not clear the barrier when the transaction belongs to a
request recovery classifies as stuck (`vibedb_txn_recovery_stuck`, for
example a request whose sealed target a schema change made unresolvable), to a
request whose execution pin is held under a live lease (recovery waits for
the lease to expire on the group's commit clock), or to an interactive `BEGIN` transaction, which recovery does
not drive. Until it settles, the split waits before its seal and the move
stays at four voters, and every pass counts and logs the barrier.

The check reads applied state, so a transaction that begins after it can
still make the group refuse the step. A refused seal waits as `pending_wave` until the source applies past it,
then settles as a definite conflict and the split decides again. A refused move step reaches the move
controller as an unnamed execution failure, because the replica-action
control stream returns no reason, and is retried; the next pass reads the
open transaction and records the barrier.

### Leader transfer

A move's leader transfer is decided by the leadership observed after it. The
controller dispatches the transfer to the group's leader and then observes the
group again. While the retiring member still leads, the step waits on barrier
`leader_transfer_not_effective` (`vibedb_move_barriers_total`), the record
stays at the transfer, and the next pass dispatches it again. That covers a
transfer that was refused, one that was aborted, and one still waiting for
admission when its request's deadline passed. Once another member leads, the
step is applied, including when the transfer's reply was lost. A barrier is
not a failure, so the retry takes no failure backoff.

On the leader, the transfer admits only a target that can take over at once.
The target must be replicating, recently active, without a pending snapshot,
and hold every committed entry. RawNode sends it the uncommitted tail with
`MsgTimeoutNow`. The target and enough voters to elect it must also hold no
read-authority promise
([reads and time](reads-and-time.md#read-authority)). The node checks this
proof again at admission, not only when it chooses the target. Until it
holds, the transfer waits unadmitted and the group keeps proposing.

RawNode drops every proposal while an admitted transfer is pending and
abandons the transfer only after an election timeout. The node holds those
proposals in its queue instead, and ends the transfer within
`LeaderTransferAbortTicks`: five heartbeat ticks, half the election timeout,
250 ms at the 50 ms tick. Each transfer has one of two outcomes, and the node
answers the transfer request only with that outcome:

- **Completed:** the leader left its term. The held proposals stay queued
  until this member learns the new leader, within the same tick bound. They
  are then refused as not leader before entering Raft. The shard answers the
  refusal as an unknown outcome with its state re-read after the refusal,
  which names the new leader. The gateway sends the same command bytes to
  that leader next, without the failover backoff it takes when no leader is
  named. A proposal this member admitted before the transfer is in the log
  the target received before `MsgTimeoutNow`, and the new leader commits it.
  Its waiter is answered as an unknown outcome, and the gateway resends the
  same bytes, with the same session sequence. Session deduplication on the
  new leader then returns the stored result instead of applying it again.
- **Not effective:** the bound aborted the transfer with this member still
  leading the same term. The held proposals enter Raft in that term, and the
  request is answered with `ErrLeaderTransferNotEffective`.

Every settled transfer writes one stderr line on the leader's node:
`RF3 leader transfer group=… from=… to=… term=… result=completed|not_effective
pending_ticks=… admission=… settlement=…`. `admission` is the proof and
readiness wait before RawNode admitted the transfer. `settlement` is the time
from admission until the owner read the outcome, an upper bound on how long
the transfer held the group's proposals before it settled.

### Gateways behind an applied step

A source applies a split's or move's ownership step before the catalog
publication that names the new route reaches every gateway. In that window
a replica refuses a statement routed with the previous command and returns
its applied command. The move controller therefore never ends a move's turn
between the two: after the ownership step it runs the steps Reconcile
derives next (a passive wait for a leader or for the target to apply the
step, then the publication) in the same turn, and re-derives a publication
that lost its compare-and-set to another group's publication from the new
head. A turn that starts inside the window (after a restart or a failed
publication) continues the same way from whichever step comes first. The
turn ends at the publication; the steps after it belong to later turns. A
controller pass starts the next turn only after every move's turn returns,
so ending the turn at the ownership step tied this window to the slowest
step of any other group in the pass.

When the command a replica returned covers the catalog's (no generation
lower, at least one higher), the gateway's catalog is behind: reads, direct
write preparation and durable SQL planning wait for the publication whose
route for that shard covers it, then resolve the route again. The wait
consumes the catalog holder's publications and its own authority refreshes,
repeated on a backoff from 25 ms to 250 ms (the coalesced refresh every
caller shares), so it ends soon after the authority publishes even when no
controller tick feeds the holder; a publication that leaves the shard's
route unchanged wakes it without any data-group round trip. A replica whose command is behind the catalog's proves nothing
about publication, and discovery moves on to a member that serves the
published command.

## Migration pacing

One per-node `migrationbudget.Budget` paces all transfers (defaults: 2
concurrent heavyweight phases, 16 MiB chunk workspace, 64 MiB/s CPU/disk,
32 MiB/s network). On node-log nodes, a 250 ms pressure sampler applies AIMD
rate scaling (halving down to 12.5% under backpressure or >75% queue; pausing
new phases at >90% for 2 windows; additive +12.5% recovery after 3 quiet
windows; p99 Go scheduler latency >5 ms/20 ms throttles without pausing).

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

- Launcher-qualified (`dev-hot-split.yml`): one split of a PK-only base
  relation; on the default table, a split, a split of the non-retained
  child, a restart, a second split of the retained root, and a split two
  levels below it; and a split, a split of the non-retained child, and a
  restart of a table with a local index, a unique global index, and a
  non-unique global index. A base relation with a local index and a remote unique global index
  is process-qualified for one split (`ci.yml` `hot-shard-mutation`).
- Global-index relations stored in the source shard are bound into the split
  recipe and travel through capture, artifacts, tail, child activation, and
  retained pruning; a plan, capture, or child stage whose recipe routes fewer
  relations than the shard store owns is refused before any state moves. The
  hidden split-capture table is created lazily and attached to the
  `CheckpointGroup` only on first split-capture or schema-capture activation
  (or non-empty capture snapshot install) with right-sized cache options
  (`replicatedCaptureDurableOptions`) and no `.rjournal` on WAL-backed shards
  (`DurabilityBufferedVisible`, `SealedRecoveryJournalBytes = 0`). Once
  materialized, its record limits remain sized for the largest relation bundle
  (59 relations) so later schema changes can add relations safely.
- A plan intent is at most 40 KiB and repeats each child replica's relation
  identities, so it grows with the source's relation count (24 KiB for three
  relations). A source whose intent does not fit is refused before
  admission. An operation row holds its intent and one execution wave (at
  most 64 KiB) and is bounded by their sum.
- A retained prune deletes at most one relation batch per command (64 keys
  for a default table).
- A finished split retires its capture with a replicated command
  (`CommandSplitCaptureRetire`), proposed by the retained-prune step before
  the operation completes: every replica deletes the activation row at the
  same log index, finishes and detaches the capture, and reclaims the records
  in batches of 64 after each applied entry (to completion before the next
  split's activation or a schema capture). The same step retires and releases
  the sessions the split opened on the source. A snapshot taken while an
  activation exists carries the row and the installed replica attaches the
  capture. A split whose source leadership moves off its evidence owner
  hands leadership back to the owner on the next controller pass. While the
  owner is down the split waits (`source_owner_unreachable`); if the owner is
  lost for good the split cannot finish.
- Split roots are an explicit inventory registered at gateway startup and
  `CREATE TABLE`; no source is learned from a request. A retained child keeps
  its group, allocation generation, and digest, so it stays splittable under
  its root's entry. A non-retained child is derived on demand from the
  catalog ([split-child sources](#split-child-sources)) when its root carries
  `"descendant_roots": "nested"`. `vibedb cluster dev` sets it on node-log
  clusters (including tables created via `CREATE TABLE` on `cluster dev`);
  non-node-log clusters do not. `vibedb-shard` registers an adopted
  child's schema generation and donor services at adoption, so the child is a
  split source, a schema-install target, and a replica-move source without a
  restart.
- A split initially targets catalog generation `current + 1`, and
  `Plan.RebaseUnrelatedCatalog` is wired across plan reopening, observation,
  reconciliation, execution, and catalog drain/prune certificate validation:
  when an unrelated catalog publication (such as `CREATE TABLE`, `DROP TABLE`,
  or schema DDL on another distribution) advances the catalog before the split
  publishes, the split rebases cleanly onto `observed.Generation() + 1` as long
  as its own distribution manifest, table placement, and source shard route
  remain unchanged, while preserving its immutable origin source/seal
  `RouteGeneration`s. A catalog publication that mutates the split's own
  distribution manifest, table placement, or source shard route still fails
  closed with `ErrTopologyConflict`.
- The split controller records a step failure on its operation (logged with
  the operation id) and continues with the next row, so one failing row does
  not stop the other splits from advancing.
- A split the gateway cannot plan is refused before the next pressure cut is
  published; in the runtime loop, while that shard stays the selected source
  the controller re-selects it on every tick unless a caller uses
  `splitcontroller.CandidatePlanner` to skip unplannable hot shards within the
  same catalog generation.
- A source is sealed only when its replicated state holds no exactly-once
  session (the `sessions_held` barrier otherwise). A split settles the sessions it opened itself; nothing
  transfers or retires any other session on its behalf, so a split waits at
  the seal step for as long as one remains.
- A derived child is refused, before admission, when its creating operation
  is still journaled, its schema generation advanced, any replica moved off
  its creation replicas, its lineage is deeper than 8, or its nested root
  path exceeds 768 bytes. Each append-heavy split of the low child lengthens
  the nested path.
- The runtime operation sink admits one split or move per pressure cut (while
  `hotshard.DefaultPolicy()` supports bounded parallel shard-disjoint cuts up
  to 8 splits / 8 moves); a second hot source keeps its evidence and is picked
  up by a later cut.
- A split cannot relieve a single hot key. The planner isolates a dominant
  bucket when that helps and otherwise reports it unsplittable and admits no
  action. `vibedb_hot_shard_unsplittable_sources` and
  `vibedb_hot_shard_unsplittable_windows_total` export it, and a move is
  nominated only at power-of-two streak lengths. Reads of a hot key can be
  moved off the leader with `SET vibedb.read_policy = 'follower'` or
  `'stale'`; both rotate round-robin across equivalently healthy responsive
  followers within `max(2 ms, 25% of minEWMA)`
  ([replica selection](reads-and-time.md#replica-selection)) to spread steady-state
  follower read load.
- Dynamic pressure sampling applies only to the shared node-log lane, which
  `vibedb cluster dev` always uses; per-group WAL processes use static rates.
- The controller-driven replica-replacement process gate is Linux-only (skips
  on Darwin); on macOS, `portable-rf3` runs learner-promotion and membership
  unit tests but no replica replacement.

## Source map

- Snapshot & moves: [internal/snapshottransfer/repository.go](../../internal/snapshottransfer/repository.go), [internal/rebalance/replicated_controller.go](../../internal/rebalance/replicated_controller.go)
- Scaling & drain: [gateway/replicated_scaling.go](../../gateway/replicated_scaling.go), [internal/gatewayruntime/scaling_controller.go](../../internal/gatewayruntime/scaling_controller.go), [internal/gatewayruntime/frontend_drain.go](../../internal/gatewayruntime/frontend_drain.go)
- Splits & pacing: [autosplit/sketch.go](../../autosplit/sketch.go), [internal/hotshard/controller.go](../../internal/hotshard/controller.go), [internal/splitcontroller/reconcile.go](../../internal/splitcontroller/reconcile.go), [internal/migrationbudget/pressure.go](../../internal/migrationbudget/pressure.go)
- Catalog convergence: [gateway/replicated_route_convergence.go](../../gateway/replicated_route_convergence.go)
- CI gates: [`seamless-scale-in-out.yml`](../../.github/workflows/seamless-scale-in-out.yml), [`dev-hot-split.yml`](../../.github/workflows/dev-hot-split.yml)
