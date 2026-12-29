# Replication and Raft groups

[Documentation](../README.md) / [Design](README.md) / Replication

Each data shard, catalog group, and request-ledger group runs as an independent
Raft group whose voters count quorums separately even when sharing physical
disks; node A can lead the orders shard while node B leads the catalog, and
losing node A allows the remaining two voters of each group to keep committing
independently.

**Invariant.** A write is acknowledged only after a majority of its group's
voters have persisted it on durable storage, and no replica votes,
acknowledges an append, or counts its own copy before its local write is
durable.

Operational recovery from voter loss is documented in
[node failure](../operations/node-failure.md).

## Consensus configuration

The [configuration](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftmodel/config.go) expresses timing in
logical ticks so simulations can reproduce elections without waiting on wall
time:

| Setting | Serving behavior |
| --- | --- |
| Heartbeat / election | 1 / 10 ticks. `serve-node` and `serve-rf3` tick every 50 ms, so a leader heartbeats every 50 ms and a follower waits at least 500 ms of silence before it campaigns. |
| Elections | Use `PreVote` and `CheckQuorum`. Step down on removal. |
| Proposals | Forwarding disabled. Send proposals to the leader. |
| Reads | `ReadOnlySafe` with `ReadIndex` by default. See optional [read authority](reads-and-time.md#read-authority). |
| Admission | 1 MiB per message, 64 messages or 8 MiB in flight to each follower, 64 MiB uncommitted, 4 MiB of committed entries per `Ready`. |

Together those limits give a leader worst-case Raft buffer footprint of 84 MiB
per group (`GroupWorstCaseBytes`): the 64 MiB uncommitted tail, one 4 MiB
committed batch, and a full 8 MiB window to each of two followers. The node
memory plan does not reserve that maximum up front; it charges 512 KiB on open
(`GroupBaseBytes`) plus the proposal batches actually held against the
[Raft share](../reference/limits.md#where-memory-goes).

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

Each group is pinned to a single execution lane so the host polls only runnable
groups. A dedicated append lane lets a leader stream log entries to followers
concurrently with its local disk write, while local storage still confirms
durability before the replica votes, acknowledges a follower append, or counts
its own copy toward commit.

## Persistence lanes and log retention

Local checkpoints govern when log entries may be discarded; once the leader
compacts past a lagging follower's position, that follower must catch up via
snapshot transfer.

### Shared node log

Physical nodes normally use `raftstore.NodeStore`, which batches entries across
multiple Raft groups into a checksummed wave synced once via
`seglog.PersistWave`. Any sync error poisons the handle until reopen, and a
checkpoint coordinator retires old segments. Each segment enforces a fixed
event budget; rotation swaps the active buffer with an equal-sized spare, and
restart reconstructs active events and sizes both buffers to the reservation.
Rejected waves report the operation, bound, reservations, and batch ranges
relative to each group's durable position.

| Checkpoint result | Next action |
| --- | --- |
| Reference cannot fit in the log yet | Wake maintenance. Retry one interval later using the checkpoint object already written. |
| Checkpoint file cannot be written, for example on a full disk (`ErrCheckpointUnwritten`) | Remove the partial file and keep serving. Write it again from the start one interval later. An error after the file has its final name stops the runtime. |
| Group moved on (`ErrGroupSuperseded`) | Drop this attempt. The log key changed or retired, the base advanced or the applied membership removed this replica. |
| Replica already applied its removal | Skip capture. Keep the existing base until retirement. |
| Invalid transition, corruption or uncertain persistence | Stop the runtime. Check for an unregistered key, an index above durable commit or a conflicting term. |

Refusals identify the operation, key, and state (including failures during
commit hints, incarnation changes, and retirement); a full log during an
incarnation change returns `ErrDurabilityBackpressure`.

### Per-group write-ahead log

Dedicated WALs preallocate space and chain AES-256-GCM records by digest,
alternating current slots and issuing `fdatasync` or `F_BARRIERFSYNC` followed
by a final `File.Sync`. A torn slot quarantines the root, and compaction
replaces generations on a ten-minute logical cadence.

Before admitting the next Raft `Ready`, the WAL reserves capacity for a
maximum batch alongside all in-flight appends, tracking records, bytes, live
bytes, and entries independently. If any reservation fails, admission waits for
in-flight appends to settle or compacts at a settled position so admitted
appends always fit within preallocated space.

## Snapshots and membership changes

Raft `MsgSnap` is rejected at every boundary (outbound `MsgSnap` is converted
into an append probe). Actual state transfer streams certified snapshot
artifacts over a dedicated ALPN (`vibedb-raft-snapshot`), stages them
non-serving, verifies them, checkpoints, and publishes a new WAL base.

Replica replacement is externally authorized rather than using joint consensus:

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Grant: linearizable catalog grant
    Grant --> Learner: add learner & install snapshot
    Learner --> RF4: promote when caught up
    RF4 --> RF3: transfer leader (if source) & remove source
    RF3 --> [*]: catalog observes final RF3 roster
```

Three or two reachable voters commit; one or zero fail closed
(`TestRF3AllThreeVoterQuorumCutsFailClosedOrCommit`).

## Idle quiescence

A quiet group can suspend its Raft timers and heartbeats once all voters agree
to sleep, preventing a follower from timing out and calling an election while a
healthy leader is quiescent.

### How voters agree

1. After 20 idle ticks, the leader verifies that every peer is caught up (a
   learner awaiting a snapshot keeps the group awake).
2. The leader attaches an offer marker—carrying term, commit index, leader
   member, process incarnation, and offer epoch—to empty-context heartbeats
   while continuing to tick.
3. Each follower checks its term, leader, commit index, and applied index
   against the marker; with no pending work, it stops ticking and echoes the
   offer, remaining asleep on matching heartbeats.
4. Only after every other voter echoes the current offer does the leader stop
   ticking. Lost echoes keep the leader awake, and any wake event increments
   the offer epoch so stale replies cannot complete a new round.

A sleeping leader continues serving reads under an existing
[read authority](reads-and-time.md#read-authority) grant until expiry.
Authority renewal, proposals, campaigns, membership or schema changes,
transfers, commits, applied entries, plain heartbeats, `ReadIndex` calls, or
any message other than the matching keepalive wake the group.

### Detecting a failed peer

Each process picks a random nonzero boot incarnation so peers can distinguish
restarts even though the directory identity persists. Every stream opens with a
ping carrying this boot value; peers reject streams lacking a hello and cache
the incarnation across disconnects.

| Observation | Response |
| --- | --- |
| No outbound traffic for a third of the ten-tick election bound | Send one node-pair ping carrying the boot incarnation. |
| Disconnect, no known contact or silence beyond the election bound | Wake sleeping groups the peer leads and groups with an unmapped leader. |
| Changed boot incarnation | Wake all groups with a voter or learner there. The leader heartbeats the restarted replica. |
| Peer retired from directory | Stop tracking it. |

`raftservice.LivenessBounds` derives both intervals from the tick period. Once
per tick, the receiver samples its monotonic clock and stores it atomically on
received frames while senders consult a written-frame counter, avoiding
per-frame clock reads and locks with one tick of uncertainty. Each lane hears
about a lapse once (and again only if another group falls asleep); continuing
lapses cost one counter read per lane per tick.

### When a follower wakes

Before voting or campaigning, a follower probes its last agreed leader with a
plain heartbeat response (removed members skip the probe, and leaders ignore
probes from untracked members). If the leader hears the probe, it heartbeats
reachable followers within the quorum lease so they refuse premature
pre-votes, isolating a partitioned follower as a pre-candidate; if the leader
has failed, unanswered probes permit a normal election.

**A live connection cannot prove an individual execution lane is healthy.** A
stalled leader lane can leave its groups asleep; a follower wakes a group once
per sleep period when returning `NotLeaderError` or lacking the applied cut for
a follower read, whereas requests hitting only the stalled leader (or status
probes alone) may leave the group asleep.

## Peer transport

Peers negotiate mutual TLS 1.3, a binary node identity, and a per-traffic-class
ALPN protocol (see [security](security.md)). Because Raft tolerates lost and
duplicated messages, an owner under pressure may drop ordinary packets for
retransmission; the model assumes trusted cluster members.

Every stream begins with a ping frame (kind 3) and multiplexes ordinary Raft
traffic, read-authority frames, and flagged heartbeat extensions carrying
quiescence markers. For `ReadIndex`, followers copy the eight-byte heartbeat
position into their queued response, the leader consumes it during `Step`, and
both sides recycle the inbound frame (messages carrying a read context omit
quiescence markers). When a pipelined `Ready` carries only network messages
with no proposals or read outcomes, the host can emit the first `ReadIndex`
heartbeat during the capture turn, leaving it queued at the head if the
outbox is full; `Ready` turns with storage work follow the normal path.

Each pipelined group reuses two outgoing heartbeat slots, detaching them
before returning slots to Raft and retaining up to four detached slots until
the transport copies or rejects each packet (bursts allocate independent
copies); callers holding a packet or read completion must finish before
releasing its slot. Common single reads reuse a 16-byte request buffer,
completing when the matching context, issuing leader term, incarnation, and
confirmed applied index align, and moving into ordinary pending-read tracking
on overlap or apply lag. Authority renewals alternate between two round buffers
so the active round is never overwritten during collection; once a grant
matches the request, clock, and policy, the round tracks only the voter ID to
count distinct votes, retaining at most 32 idle authority message slots while
still charging every in-flight frame to its queue limit.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| Three or two reachable voters commit, and one or none fail closed, for every cut of a three-voter group. | `TestRF3AllThreeVoterQuorumCutsFailClosedOrCommit` in [owner_rf3_multigroup_transaction_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftservice/owner_rf3_multigroup_transaction_test.go) |
| Three real hosts go quiet, stop heartbeats and wake at once on new work. | `TestThreeRealHostsQuiesceStopHeartbeatsAndWakeImmediately` in [quiescence_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/multiraft/quiescence_test.go) |
| A quiet group still fails over and recovers from a partition. | `TestThreeRealHostsFailoverAndPartitionRecoveryFromQuiescentState` |
| A follower woken by a pre-vote elects only after its lease. | `TestThreeRealHostsQuiescentFollowerWokenByPreVoteElectsAfterItsLease` |
| Conditions that make sleeping unsafe keep a group awake. | `TestHostIdleQuiescenceBlockedByUnsafeConditions` |
| A quiescence marker that does not match is rejected. | `TestQuiescenceMarkerFrameRejectsMismatches` in [quiescence_frame_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rafttransport/quiescence_frame_test.go) |
| A killed writer loses no synced record, and every earlier writer is rejected. | `TestWALProcessCrash` in [process_crash_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/process_crash_test.go) |

## Limitations

- Torn-slot quarantine requires replica replacement (no automatic local repair).
- Several process fault and replica-replacement gates are Linux-only (skip on
  Darwin).
- Check the [upgrade window](../operations/upgrades.md) before mixing builds; a
  version match alone does not establish wire compatibility.

## Source map

- Config & runtime: [internal/raftmodel/config.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftmodel/config.go), [internal/raftmember/runtime.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftmember/runtime.go)
- Lanes & service: [internal/multiraft/lanes.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/multiraft/lanes.go), [internal/raftservice/owner.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftservice/owner.go)
- Persistence: [internal/raftstore/node_store.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/node_store.go), [internal/raftstore/seglog/engine.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/seglog/engine.go), [internal/raftstore/store.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/store.go)
- Transport & membership: [internal/rafttransport/transport.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rafttransport/transport.go), [internal/membershipgrant/grant.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/membershipgrant/grant.go)
- Idle quiescence & node liveness: [internal/multiraft/quiescence.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/multiraft/quiescence.go), [internal/raftservice/peer_liveness.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftservice/peer_liveness.go), [internal/rafttransport/frame.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/rafttransport/frame.go)
