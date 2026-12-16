# Replication and Raft groups

[Documentation](../README.md) / [Design](README.md) / Replication

Each data shard, the catalog and the request ledger elect leaders separately.
A node can host a leader for one group and a follower for another. They
share I/O, but a majority in one group cannot commit a write for another.

For a concrete failure, see [loss of a voter](../operations/node-failure.md).
The sections below explain how a replica earns the right to acknowledge work.

## Consensus configuration

Locked by tests in `internal/raftmodel`:
- `PreVote` + `CheckQuorum` enabled; proposal forwarding disabled; step down on
  removal enabled.
- `ReadOnlySafe` (`ReadIndex`) by default, with optional quorum
  [read authority](reads-and-time.md#read-authority).
- Logical ticks only (1 heartbeat / 10 election ticks; 50 ms ticker in
  `serve-node`/`serve-rf3`)—enabling deterministic simulation (`internal/raftsim`).
- Admission caps: 1 MiB/message, 64 msgs or 8 MiB inflight, 64 MiB uncommitted.

## Execution lanes and runtime

```mermaid
flowchart TB
    subgraph Node["One physical node"]
        Ingress[Native / peer / control ingress] --> Owner["raftservice Owner (1 goroutine / lane)"]
        Owner --> Lane["multiraft ExecutionLane (default 8, max 64)"]
        Lane --> R["raftmember Runtime (per group, pipelined async storage)"]
        R --> Log[(Shared node log or per-group WAL)]
        R --> State[(Group replicated state)]
    end
```

Each group stays pinned to one execution lane; hosts scan only runnable groups.
Shipped serving binaries use the **pipelined** runtime (ordered async storage
with a dedicated append lane). Leaders may send appends concurrently with local
I/O, but votes, follower ACKs, and leader commit contributions wait for local
durability.

## Persistence lanes and log retention

- **Shared node log (default for physical nodes):** `raftstore.NodeStore`
  batches per-group Ready series into checksummed node-level waves
  (`seglog.PersistWave`, one sync per wave). A sync error poisons the handle
  until reopen. A background checkpoint coordinator retires old segments.
  A segment admits at most the reserved event count; rotation swaps the
  active event arena with a spare of the same reserved size. Reopen rebuilds
  the active segment's events, and the open-time reservation resizes both
  arenas to exactly the reserved count, so the first rotation after a restart
  is admitted like any other. A wave the log rejects for a bound names the
  bound, the store operation, the log's reservations, and each batch's range
  against the group's durable cuts.
  A periodic application checkpoint ends in one of three ways besides
  publication. Capacity backpressure on its log reference defers it: node
  maintenance is woken, and the same capture is resubmitted one checkpoint
  interval later, adopting the checkpoint object already written. A store refusal because the group moved past the capture (a
  retired or replaced log key, a newer base, or an applied ConfState that
  removed the local member) declines it with `ErrGroupSuperseded`. A replica
  that applied its own removal skips the capture; it keeps its base until its
  owner retires it. Only an invalid transition (above the durable commit, a
  term the log contradicts, an unregistered log key), corruption, or an
  unknown persistence outcome fails the runtime. Each refusal names the
  operation, the log key, and the state that refused it, as do commit-hint,
  group incarnation, and retirement refusals; an incarnation wave that meets
  capacity backpressure reports it as `ErrDurabilityBackpressure`, not as an
  invalid transition.
- **Per-group WAL:** Preallocated, AES-256-GCM encrypted, digest-chained WAL
  with alternating current slots (`fdatasync` / `F_BARRIERFSYNC` + final
  `File.Sync`). Torn slots quarantine the root rather than guessing. Replaced
  by compacted generations on a 10-minute logical cadence. The pipelined
  runtime captures a Ready only while one maximal Ready fits beside the
  reservations (record, bytes, live bytes, entries) that appends still in
  flight computed from their own contents. Durable usage plus in-flight reservations therefore never exceed the
  preallocated bounds, and an admitted append cannot fail for lack of
  headroom. When the bound is reached, the owner waits for completions or, at
  a settled cut, compacts into a new generation.
- **Retention:** Log truncation follows local checkpoints and does **not** hold
  entries for lagging followers; fallen-behind peers recover via out-of-band
  snapshots.

## Snapshots and membership changes

Raft `MsgSnap` is refused at every boundary (outbound `MsgSnap` is converted to
an append probe). Real state transfer streams certified snapshot artifacts over
a dedicated ALPN (`vibedb-raft-snapshot`), stages non-serving, verifies,
checkpoints, and publishes a new WAL base.

Replica replacement is externally authorized (no joint consensus):

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Grant: linearizable catalog grant
    Grant --> Learner: add learner & install snapshot
    Learner --> RF4: promote when caught up
    RF4 --> RF3: transfer leader (if source) & remove source
    RF3 --> [*]: catalog observes final RF3 roster
```

Quorum behavior: 3 or 2 reachable voters commit; 1 or 0 fail closed
(`TestRF3AllThreeVoterQuorumCutsFailClosedOrCommit`).

## Idle quiescence

An idle group stops ticking and sends nothing, but only by agreement, so an
idle leader is never deposed by a follower whose election timer kept running.

- **Agreement:** once a leader has been idle for 20 ticks with every peer caught
  up, it offers a marker (term, commit, leader member, leader boot incarnation,
  offer epoch) beside its empty-context heartbeats. It keeps ticking. Every new
  offer takes a new epoch, including one that repeats an earlier tuple after a
  wake, and so does the next offer after a voter that had echoed answers
  without the echo. An echo from an earlier round therefore never completes a
  later one. A follower whose term,
  leader, commit and applied index match the marker exactly, with nothing
  pending, stops ticking and echoes the marker beside its heartbeat response.
  The leader stops only after every other voter has echoed the marker it
  currently offers. A lost offer or echo leaves the leader awake and
  heartbeating. A quiesced follower treats a same-marker heartbeat as a
  keepalive and does not wake. "Every peer caught up" includes learners, so
  a group never quiesces while a replica is being added: the learner is in the
  configuration before its snapshot is cut, and it holds nothing until the
  install and catch-up finish.
- **Wake edges:** any other message wakes a quiesced group. This includes a
  plain or ReadIndex heartbeat, a marker differing in any field, a proposal, a
  campaign, a membership, transfer or schema operation, an authority round, a
  ReadIndex, and an applied or committed entry. Re-agreement always needs a
  fresh echo from every voter.
- **Boot incarnation:** a nonzero random value drawn once per process and never
  persisted. An offer or echo from before a restart never matches. The
  directory node incarnation survives restarts, so it cannot serve here. Every
  outbound stream opens with a hello, one ping frame carrying the sender's boot
  incarnation, and a receiver refuses a stream that does not. A receiver
  therefore learns a peer's incarnation at first contact on every
  (re)connection, even on a stream too busy ever to ping, and keeps the last
  known value across a disconnect.
- **Node liveness:** a quiesced group sends no per-group traffic. Instead each
  node pings a peer whose stream has carried nothing for a third of the
  election bound (10 ticks). The ping carries only the boot incarnation.
  `raftservice.LivenessBounds` derives both values from the tick interval.
  - A receiver that has heard no frame from a peer for longer than the election
    bound, measured on its own monotonic clock, treats the peer as lapsed. So
    does a receiver whose stream to the peer disconnects. It then wakes only the
    quiesced groups that peer leads, plus any group whose leader does not map to
    a node. A peer never heard from counts as lapsed. Time is read once per tick
    pulse: a received frame is stamped with that pulse's reading by an atomic
    store, and the sender judges idleness from its written-frame counter, so
    neither path reads a clock or takes a lock per frame and the lapse is exact
    to one pulse. A lapse is reported to each lane on its edge, and again to a
    lane only after some group there entered quiescence since it was last
    told, so a group that quiesced under the lapsed leader after the first
    wake is still woken, while a standing lapse costs one counter read per
    lane and pulse. A peer the registry retires is dropped from liveness.
  - A changed boot incarnation wakes every group with a voter or learner on that
    node. The leader then heartbeats the restarted member and the group
    re-agrees.
- **Probe on wake:** a quiesced follower woken by anything (a node event, a
  pre-vote or vote, any other inbound message, local input) first sends its
  agreed leader one plain heartbeat response, before it can grant a vote or
  campaign. A member no longer in the group's applied configuration does not
  probe, and a leader drops a heartbeat response from a member it no longer
  tracks without failing the lane or the stream. What this guarantees: when
  the leader is alive and reachable from at least one woken follower, every
  follower that can reach it is heartbeated inside its check-quorum lease, so
  a woken follower's pre-vote is refused exactly as on a group that never
  quiesced. A follower cut off from the leader stays a pre-candidate. If the
  leader is really gone, the probes go unanswered and the election proceeds
  within the normal bound.
- **Lease rule:** a quiesced leader keeps its read-authority round and serves
  lease reads from it while it is valid, without waking. It cannot renew while
  asleep: renewal is read-driven and its request wakes the group
  ([read authority](reads-and-time.md#read-authority)).
- **Named limit:** a ping, like any frame, proves only that the peer's process
  and transport are alive, not that a given group's lane makes progress. A live
  node with one stuck lane keeps the groups it leads asleep on every other
  replica. The one mitigation: when a follower refuses a client request or a
  read for a group it holds quiesced (`NotLeaderError`, or a follower read
  whose cut it has not applied), it wakes that group, at most once per
  quiescence entry. The woken follower probes, gets no answer from the stuck
  lane, and campaigns after the normal election bound. A stuck lane whose
  groups see no requests at their followers stays asleep, and so does one
  whose requests reach only the stuck leader. Status probes do not wake.

## Peer transport

Mutual TLS 1.3 with binary NodeIDs in a critical cert extension and per-class
ALPNs ([security](security.md)). Delivery is lossy/duplicating by design;
under backpressure an owner may drop one ordinary packet for Raft to retransmit.
Crash-fault model only (not Byzantine). Besides ordinary and authority
frames, a stream carries quiescence markers as a flagged heartbeat header
extension and node-pair ping frames (kind 3). Every stream's first frame is a
ping, its hello.

## Limitations

- Torn-slot quarantine requires replica replacement (no automatic local repair).
- Several process fault and replica-replacement gates are Linux-only (skip on
  Darwin).
- Check the [upgrade window](../operations/upgrades.md) before mixing builds. A version match alone does not establish wire compatibility.

## Source map

- Config & runtime: [internal/raftmodel/config.go](../../internal/raftmodel/config.go), [internal/raftmember/runtime.go](../../internal/raftmember/runtime.go)
- Lanes & service: [internal/multiraft/lanes.go](../../internal/multiraft/lanes.go), [internal/raftservice/owner.go](../../internal/raftservice/owner.go)
- Persistence: [internal/raftstore/node_store.go](../../internal/raftstore/node_store.go), [internal/raftstore/seglog/engine.go](../../internal/raftstore/seglog/engine.go), [internal/raftstore/store.go](../../internal/raftstore/store.go)
- Transport & membership: [internal/rafttransport/transport.go](../../internal/rafttransport/transport.go), [internal/membershipgrant/grant.go](../../internal/membershipgrant/grant.go)
- Idle quiescence & node liveness: [internal/multiraft/quiescence.go](../../internal/multiraft/quiescence.go), [internal/raftservice/peer_liveness.go](../../internal/raftservice/peer_liveness.go), [internal/rafttransport/frame.go](../../internal/rafttransport/frame.go)
