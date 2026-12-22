# Replication and Raft groups

[Documentation](../README.md) / [Design](README.md) / Replication

On a three-node cluster, A can lead the orders shard while B leads the
catalog. If A fails, the remaining two voters can elect a new leader
for orders. They can still commit catalog changes if they have a catalog
majority. Each data shard, catalog group and ledger group counts votes
independently, even when they share the same disks.

**Invariant.** A write is acknowledged only after a majority of its
group's voters have it on durable storage, and a replica never votes,
acknowledges an append or counts its own copy before its local write is
durable. Everything below either enforces that or makes it cheaper.

See [loss of a voter](../operations/node-failure.md) for recovery steps.

## Consensus configuration

The [configuration](../../internal/raftmodel/config.go) uses logical ticks
so the simulator can reproduce an election without waiting for wall time.

| Setting | Serving behavior |
| --- | --- |
| Heartbeat / election | 1 / 10 ticks. `serve-node` and `serve-rf3` tick every 50 ms, so a leader heartbeats every 50 ms and a follower waits at least 500 ms of silence before it campaigns. |
| Elections | Use `PreVote` and `CheckQuorum`. Step down on removal. |
| Proposals | Forwarding disabled. Send proposals to the leader. |
| Reads | `ReadOnlySafe` with `ReadIndex` by default. See optional [read authority](reads-and-time.md#read-authority). |
| Admission | 1 MiB per message, 64 messages or 8 MiB in flight to each follower, 64 MiB uncommitted, 4 MiB of committed entries per `Ready`. |

Those limits bound what one group's Raft buffers can hold as leader: the
64 MiB uncommitted tail, one 4 MiB committed batch and a full 8 MiB window
to each of two followers, 84 MiB in all (`GroupWorstCaseBytes`). The node
memory plan does not reserve that figure. It charges 512 KiB when a group
opens (`GroupBaseBytes`) and then the proposal batches a group actually
holds, against the [Raft share](../reference/limits.md#where-memory-goes).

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

Each group stays on one lane. The host scans runnable groups only.
A dedicated append lane lets a leader send log entries to followers while
its own disk write runs. Local storage must confirm durability before
the replica can vote, acknowledge a follower append or count its own
copy toward a commit.

## Persistence lanes and log retention

A follower can fall behind the oldest log entry. Local checkpoints
determine when to discard entries. A lagging follower needs a snapshot
once the leader no longer has the entries it needs.

### Shared node log

Physical nodes normally use `raftstore.NodeStore`. It combines work from
several Raft groups into a checksummed batch called a wave.
`seglog.PersistWave` syncs once per wave. A sync error makes the handle
unusable until reopen. A checkpoint coordinator retires old segments.

Each segment has a fixed event budget. Rotation swaps the active buffer
with an equally sized spare. On restart, the store reconstructs active
events and sizes both buffers to the reservation. A rejected wave reports
the operation, bound, reservations and batch ranges relative to each
group's durable position.

| Checkpoint result | Next action |
| --- | --- |
| Reference cannot fit in the log yet | Wake maintenance. Retry one interval later using the checkpoint object already written. |
| Group moved on (`ErrGroupSuperseded`) | Drop this attempt. The log key changed or retired, the base advanced or the applied membership removed this replica. |
| Replica already applied its removal | Skip capture. Keep the existing base until retirement. |
| Invalid transition, corruption or uncertain persistence | Stop the runtime. Check for an unregistered key, an index above durable commit or a conflicting term. |

Refusals name the operation, key and state, including failures during
commit hints, incarnation changes and retirement. A full log during an
incarnation change returns `ErrDurabilityBackpressure`.

### Per-group write-ahead log

A dedicated WAL preallocates space and chains encrypted AES-256-GCM
records by digest. It alternates current slots and uses `fdatasync` or
`F_BARRIERFSYNC` followed by a final `File.Sync`. A torn slot quarantines
the root. Compaction replaces generations on a ten-minute logical cadence.

Before accepting the next Raft `Ready`, reserve enough space for a maximum
batch alongside all appends in flight. Track records, bytes, live bytes
and entries separately. If any reservation fails, wait for appends to
settle or compact at a settled position. This keeps an admitted append
within the preallocated capacity.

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

## Comparing replicas

Replicas apply the same log, so they must hold the same rows. Each keeps a
digest that chains every row change since the group began. If two replicas
ever differ, their digests differ at every later index.

1. The leader picks the newest entry it is appending as the check index and
   names it in the append messages: 8 bytes.
2. Each replica notes its digest when it applies exactly that entry. Its next
   append response carries the index and 16 bytes of the digest. A replica
   that had already applied past the index says so instead.
3. Once all voters have answered, the leader compares them with its own. It
   starts the next check at least 64 entries later. It does not wait for a
   voter it no longer hears from. A voter that lags but still answers holds a
   check open for at most 16,384 entries.
4. When a group falls asleep, each follower's quiescence echo carries its
   digest, so the last entries of an idle group are compared too.

A comparison needs no message of its own and no timer. The digest that a
majority of the voters holds is right, even against the leader. Without a
majority the leader reports the difference and names nobody. A new leader
starts over, so a report always comes from the current one.

A difference is reported in three places. The shard logs the group, the
members, both check indexes and every digest. The [gauges](../operations/observability.md)
count divergent replicas and undecided groups. `vibedb cluster doctor` turns
either into a critical finding. **Detection changes nothing by itself: a
divergent replica keeps serving until an operator acts.**

The digest covers changes the replicas applied. It does not read stored rows
back, so it cannot see damage to a file on disk.

## Idle quiescence

A quiet group can stop its Raft timers and heartbeats. All voters must
agree first. Otherwise a follower could time out and call an election
while a healthy leader sleeps.

### How voters agree

1. After 20 idle ticks, the leader checks that every peer has caught up.
   A learner awaiting a snapshot keeps the group awake.
2. The leader attaches an offer to empty-context heartbeats. The marker
   contains term, commit index, leader member, process incarnation and
   offer epoch. The leader keeps ticking.
3. A follower checks its term, leader, commit and applied index against
   the marker. With no pending work it stops ticking and echoes the offer.
   Another identical heartbeat keeps it asleep.
4. Only when all other voters have echoed the current offer can the
   leader stop. A lost echo keeps it awake. If a voter stops echoing or
   the group wakes, the next offer has a fresh epoch. Old replies cannot
   finish a new round.

A sleeping leader can use its existing [read authority](reads-and-time.md#read-authority)
until expiry. A request to renew it wakes the group. So do proposals,
campaigns, membership or schema changes, transfers, commits, applied
entries and messages other than the matching keepalive. Even a plain
heartbeat or a `ReadIndex` wakes the group.

### Detecting a failed peer

Each process picks a random nonzero boot incarnation. The directory
identity survives a restart, so it cannot distinguish an old echo from
a new one. Every stream begins with a ping containing this boot value.
Peers refuse a missing hello and remember the value across disconnects.

| Observation | Response |
| --- | --- |
| No outbound traffic for a third of the ten-tick election bound | Send one node-pair ping carrying the boot incarnation. |
| Disconnect, no known contact or silence beyond the election bound | Wake sleeping groups the peer leads and groups with an unmapped leader. |
| Changed boot incarnation | Wake all groups with a voter or learner there. The leader heartbeats the restarted replica. |
| Peer retired from directory | Stop tracking it. |

`raftservice.LivenessBounds` derives both intervals from the tick period.
Once per tick the receiver samples its monotonic clock. Received frames
store that sample atomically. Senders consult a written-frame counter.
This avoids clock reads and locks per frame, with one tick of uncertainty.
A lane hears about a lapse once, then again only if another group there
falls asleep. A continuing lapse costs one counter read per lane per tick.

### When a follower wakes

Before voting or campaigning, the follower sends its last agreed leader
a plain heartbeat response. Removed members skip the probe. Leaders
ignore responses from members they no longer track.

If the leader can hear a probe, it heartbeats reachable followers inside
the quorum lease. Those followers refuse a premature pre-vote. An isolated
follower stays a pre-candidate. If the leader has failed, unanswered probes
allow the normal election to proceed.

**A live connection cannot prove a particular execution lane is healthy.**
A stuck leader lane can leave its groups asleep. A follower wakes a group
when it refuses a request with `NotLeaderError` or lacks the applied cut
for a follower read. It does this once per sleep period. If requests
only reach the stuck leader, the group can stay asleep. Status probes
alone do not wake it.

## Peer transport

Peers negotiate mutual TLS 1.3, a binary node identity and a protocol
for each traffic class. See [security](security.md). Raft tolerates lost
and repeated messages. Under pressure an owner may drop an ordinary
packet for retransmission. The model assumes trusted members.

The first frame is always a ping (kind 3). The stream also carries ordinary
Raft traffic, read-authority frames and a flagged heartbeat extension
for quiescence markers.

For ReadIndex, the follower copies the eight-byte heartbeat position
into its queued response. The leader consumes the response during
`Step`. Both receivers can then recycle the inbound frame. Neither
message carries a quiescence marker when it has a read context.

When a pipelined Ready contains only network messages and no proposals
or read outcomes, the host can take the first ReadIndex heartbeat in the
capture turn. If the outbox is full, the packet stays at the head of the
queue for retry. A Ready with storage work follows the normal sequence.

Each pipelined group can reuse two outgoing heartbeats. The host
detaches them before returning those slots to Raft. It keeps up to
four detached slots until the transport copies or rejects the packet.
Bursts use independent copies. A caller holding a packet or read
completion must finish using it before releasing its slot.

The common single read reuses a 16-byte request buffer. Completion
requires the matching context, the issuing leader term and incarnation,
and publication through the confirmed index. Overlap or apply lag
moves the request into ordinary pending-read tracking. These storage
optimizations leave quorum and read-authority checks in place.

Authority renewals alternate between two round buffers. The member
never overwrites the active round while collecting its replacement.
After checking a grant against the exact request, clock and policy,
the round needs only the voter ID to count distinct votes. The process
retains at most 32 idle authority message slots. Every in-flight frame
still counts against its queue limits.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| Three or two reachable voters commit, and one or none fail closed, for every cut of a three-voter group. | `TestRF3AllThreeVoterQuorumCutsFailClosedOrCommit` in [owner_rf3_multigroup_transaction_test.go](../../internal/raftservice/owner_rf3_multigroup_transaction_test.go) |
| Replicas are compared while busy and when idle, and a differing one is named. | `TestThreeRealHostsCompareDigests` in [replica_digest_test.go](../../internal/multiraft/replica_digest_test.go) |
| Three real hosts go quiet, stop heartbeats and wake at once on new work. | `TestThreeRealHostsQuiesceStopHeartbeatsAndWakeImmediately` in [quiescence_test.go](../../internal/multiraft/quiescence_test.go) |
| A quiet group still fails over and recovers from a partition. | `TestThreeRealHostsFailoverAndPartitionRecoveryFromQuiescentState` |
| A follower woken by a pre-vote elects only after its lease. | `TestThreeRealHostsQuiescentFollowerWokenByPreVoteElectsAfterItsLease` |
| Conditions that make sleeping unsafe keep a group awake. | `TestHostIdleQuiescenceBlockedByUnsafeConditions` |
| A quiescence marker that does not match is rejected. | `TestQuiescenceMarkerFrameRejectsMismatches` in [quiescence_frame_test.go](../../internal/rafttransport/quiescence_frame_test.go) |
| A killed writer loses no synced record, and every earlier writer is rejected. | `TestWALProcessCrash` in [process_crash_test.go](../../internal/raftstore/process_crash_test.go) |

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
