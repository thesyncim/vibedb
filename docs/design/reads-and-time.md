# Reads, leases, and time

[Documentation](../README.md) / [Design](README.md) / Reads and time

A follower's applied Raft index alone does not establish whether it may serve a
read: a strong read must reflect every write acknowledged before invocation, a
bounded-staleness read tolerates lag up to a caller-supplied cutoff, and a
historical read must additionally exclude newer commits. VibeDB exposes these
choices for read-only statements outside explicit transactions on RF3 sessions
via PostgreSQL session parameters (restore the default before returning a
pooled connection):

```sql
SET vibedb.read_policy = 'follower';
SELECT id, quantity FROM stock WHERE id = 7;

SET vibedb.read_staleness = '3s';
SET vibedb.read_policy = 'stale';
SELECT id, quantity FROM stock WHERE id = 7;

SET vibedb.read_policy = 'strong';
```

On a development cluster with one recently inserted row, all three policies
return that row; the stale read is permitted to do so because its cutoff is a
lower bound on applied state rather than an upper-bound snapshot:

```text
 id | quantity
----+----------
 7  | 12
(1 row)
```

| Statement | Result |
| --- | --- |
| `SET vibedb.read_staleness = '500ms'` | `22023`: `gateway: ReadStale staleness is below the servable minimum: 500ms; the bound must be at least 700ms` |
| `SET vibedb.read_policy = 'nearest'` | `22023`: `invalid value for parameter "vibedb.read_policy": "nearest" (accepted values: strong, follower, stale)` |
| `SET vibedb.read_policy = ...` after `BEGIN` | `25001`: `vibedb.read_policy cannot be changed inside a transaction block`. Every statement in a block reads `strong`. |

**Invariants.** For each group it touches, a `strong` or `follower` read
returns every write acknowledged before the read began, while a `stale` read
returns every write at or below its cutoff. None of these policies provides a
single snapshot across multiple groups. Historical reconstruction uses
[AS OF SYSTEM TIME](as-of-reads.md), and atomic cross-group operations use
[distributed transactions](distributed-transactions.md).

## Read modes

| Mode | Admission | Guarantee |
| --- | --- | --- |
| Leader `ReadIndex` | Serving fence + current leader + quorum `ReadIndex` applied locally | Linearizable per group |
| Leader read authority | Serving fence + valid quorum-granted elapsed-clock token | Linearizable per group (under clock-rate bound) |
| Catalog / ledger / recovery reads | Leader quorum `ReadIndex` only (never lease or follower) | Linearizable authority observation |
| Follower read | Serving fence + local applied index ≥ caller floor | Caller floor only (**not linearizable**, no staleness bound) |
| Bounded-staleness follower read (`ReadStale`) | Closed timestamp the replica published at its applied index ≥ the gateway's cut (now − staleness); no leader contact | No write at or below the cut is missing; within staleness + max clock offset; **not a snapshot** at the cut |
| Follower read with leader barrier (`ReadFollower`) | Leader `ReplicatedReadBarrier` returns an applied floor ≥ the commit index at invocation; any replica serves once its applied index reaches it | Linearizable per group, no clock assumption |
| SQL `AS OF SYSTEM TIME` | Shared timestamp and sufficient history on each target | Reconstruct the requested version or refuse |
| `read_batch` / ordinary SQL `SELECT` | Per-group leader cuts (`read_batch` returns explicit sorted cut vector) | Independent per-group cuts |

A lost serving fence or leadership change can invalidate a pending read,
ordinary SQL may refuse a group holding prepared intents, and historical reads
apply their own [window admission rules](as-of-reads.md#the-window).

## Linearizable follower reads

With `gateway.Profile.ReadPolicy = shardservice.ReadFollower` (or the
PostgreSQL `follower` policy), a read executes in two steps:

1. The leader performs a shared `ReadIndex` round (or checks valid read
   authority) and returns the applied index at that point via
   `ReplicatedReadBarrier`, sending no rows and holding no serving pin.
2. The gateway passes that index as `ReadAppliedFloor`; any follower whose
   applied index has reached or passed the floor may serve the query.

For example, a follower at index 200 waits until it applies entry 203 to
answer a barrier of 203, and can answer immediately at 205. Each barrier
applies to one read only, so a subsequent query acquires a fresh barrier even
for the same row.

Pending reads share `MaxPendingReadItems` with `ReadIndex` and hold no
serving pin. If a term change returns `NotLeader`, the gateway retries within
the same request using the same floor, budgeting the follower at most half the
remaining time or the attempt timeout (whichever is shorter) and falling back
to the leader if the follower lags or fails. Owner shutdown or a changed
serving fence aborts the read.

Compared with a leader read, the follower path adds a barrier RPC and one or
two discovery probes, favoring a responsive follower without guaranteeing equal
load. Because each group resolves its barrier independently, writes, internal
write reads, ledger reads, execution pins, route gates, and recovery all stay
on the leader.

## Bounded-staleness follower reads

With `gateway.Profile.ReadPolicy = shardservice.ReadStale` and
`Profile.Staleness` (or the PostgreSQL `stale` policy), the gateway computes
one cutoff across all targets—for instance, 11:59:57 at noon under the default
three-second bound, unless the caller supplies a fresher cutoff. A replica
whose **closed timestamp** has reached that cutoff contains every write through
it, though it may also contain newer writes; because distinct groups may have
applied different subsets of newer writes, a
[fractured read](snapshot-history-checker.md) remains possible even with a
shared cutoff.

### How a group closes time

At every applied index, each replica computes the same closed timestamp
deterministically:

```text
no prepared targets     closed = CommitClock
otherwise               closed = min(CommitClock, MinPrepareTS.Prev())
```

Because a successful prepare records the commit clock immediately after its
entry and its transaction may still publish at that timestamp, holding closure
below the earliest pending prepare prevents premature answers until release or
abort clears the hold. Reopen rebuilds the sorted prepare set directly from
transaction control rows, requiring no extra per-row metadata or clock
messages.

### If the group is quiet or behind

An idle group appends no entries to advance its clock, so a missed cutoff
routes the query through the leader barrier path with a clock-tick request. The
leader appends one commandless stamp (keeping at most one tick in flight per
term), advancing every replica's clock on apply subject to prepared holds. Idle
groups without stale-read demand emit no periodic ticks.

### How clock error affects freshness

The minimum accepted staleness bound is 700 ms, reserving 200 ms for
replication and apply plus the 500 ms maximum clock offset. Freshness assumes
clocks stay within that offset: a leader running far ahead can advance the
commit clock past physical time so replicas treat the requested cutoff as
closed even though an earlier real-time write carries a higher timestamp.
Closure remains valid in timestamp order.

See the [read counters](../operations/observability.md#replica-read-serving).
`TestClosedTimestampIsHeldBelowEveryPreparedTarget` verifies two overlapping
prepares across reopen, `TestClosedTimestampReadsPassTheHistoryChecker`
demonstrates why ignoring a prepare fails, and
`TestRF3ReplicatedClosedTimestampAcrossTickAndLeaderChange` compares replicas
at a common index across a partition.

## Replica selection

### Selecting a data replica

The gateway tracks round-trip latencies as an exponentially weighted moving
average (EWMA) alongside consecutive missed-probe counts in a lock-free
4,096-slot table keyed by group and member (where hash collisions appear as
unmeasured entries):

1. Probe healthy followers in ascending EWMA order (unmeasured followers start
   at zero), followed by the hinted leader and then members with missed probes;
   any successful reply resets the miss count.
2. After `max(5 ms, 3 × EWMA)`, hedge against one additional candidate
   concurrently, keeping the first valid reply and cancelling the other. If the
   leader answers while only a follower remains outstanding, wait at most one
   delay computed for the slower member.
3. Enforce closure or the applied floor on the chosen replica—low latency never
   bypasses admission.

### When the cached leader stalls

Barriers, leader reads, and proposals maintain separate latency histories so a
disk-syncing proposal does not skew the barrier threshold. Leader discovery
begins after 250 ms when unmeasured, or `max(50 ms, 4 × EWMA)` otherwise, with
repeated sweeps backing off up to 16× that delay. Only a member asserting its
own leadership in a higher term may replace the leader hint; reports about
another member or a leaderless higher term are insufficient, and the stale hint
stays sidelined until that member responds as leader again.

Interrupted barriers and reads are retried, whereas outstanding proposals are
allowed to finish because the former leader may still commit them. Watch
`vibedb_gateway_leader_request_aborts_total{class="proposal"}`, which should
remain zero.

A discovery sweep may stop waiting for a previously unresponsive member once it
has probed every member and received a majority reporting no leader without
naming one, though it still waits for members without known misses or anyone
named as leader. If a majority replies as authenticated followers while another
probe stalls, parallel discovery rechecks those followers after 100 ms,
doubling up to five rounds within the original attempt budget. All parallel
probes share a single deadline and exit before the result channel is reused;
failures report the last authenticated follower observation per member along
with transport errors. An unreachable old leader can lose an election, so only
an authenticated leadership response settles discovery; each voter receives at
most one outstanding probe, and retries never send proposals or bypass read
authority (an election can still return `ErrReplicatedLeader`).

## Read authority

On Linux, a quorum can grant the leader a bounded lease for local reads.
Voters promise to withhold election support for duration `D` on their own
elapsed clocks, and the leader computes a shorter usable interval compensating
for clock-rate drift `ρ` and a safety margin. Linux `CLOCK_BOOTTIME` advances
through system suspension.

```mermaid
sequenceDiagram
    participant H as Leader
    participant V as Voters
    H->>H: StartAt = elapsed clock
    H->>V: AuthorityRequest (term, config & policy digest)
    V-->>H: grant (block elections for D on voter clock)
    H->>H: serve locally until StartAt + D·(1-ρ)/(1+ρ) - margin
```

Fresh physical RF3 clusters on qualified Linux hosts enable policy 2. Both
policies assume a 10% clock-rate bound and a 1 ms margin:

| Policy | Voter promise | Usable authority | Restart quarantine |
| --- | ---: | ---: | ---: |
| 1 (retained) | 5 s | 4.089 s | 6.113 s |
| 2 (fresh) | 500 ms | 408 ms | 612.12 ms |

Usable windows round down and quarantine windows round up. Following a crash,
voters wait out any live promise before participating in elections (on top of
election, network, and retry delays). Shorter grants increase renewal frequency
under sustained reads; once expired, the leader falls back to a fresh grant or
quorum `ReadIndex`.

Always restart with the recorded policy—editing the grant or version in a
manifest invalidates the voter marker, and older binaries limited to policy 1
cannot serve policy 2. Clock rollback disables authority for that owner, and
platforms lacking a qualified elapsed clock use `ReadIndex`.

### Leadership transfer

Preparing a transfer halts new authority rounds. The leader waits for its own
promises to expire and proves that both the target and an election quorum are
clear so voters do not discard `MsgTimeoutNow` or the ensuing vote request
while proposals are stalled. The leader bounds older promises using the first
real term message from each voter (ignoring pre-votes), and bounds its own
requests by grant arrival (or one quarantine after sending when replies are
missing), extending each bound by one quarantine. Delayed messages violating
that delivery assumption fall under the
[transfer tick limit](topology-changes.md#leader-transfer), and promises
issued under an old roster remain binding until expiry.

If preparation is cancelled while waiting, new rounds pause until one
quarantine after every voter clears (capped at two quarantines after
cancellation). An aborted transfer that already started delays renewal by one
election timeout to accommodate a late `MsgTimeoutNow`; reads fall back to
`ReadIndex` during the pause. A [quiesced group](replication.md#idle-quiescence)
may serve reads under an existing grant, waking on renewal or on the first
expired-grant read (which runs `ReadIndex` and starts a new round).

## Entry timestamps and the commit clock

**Proposal.** Before stamping commands, a dedicated entry HLC absorbs the
group's replicated commit clock even when a new leader's physical clock lags
behind. Because the entry clock accepts arbitrarily large offsets, isolating it
prevents a fast leader from pulling forward the process clock used to compute
read cutoffs.

**Encoding.** A canonical varint prefix precedes the sealed command; request
identity and digest cover only the command body. Empty leader entries and
configuration entries carry no stamp, and clock ticks carry only a stamp.

| Encoding | When used | Space |
| --- | --- | --- |
| Delta | The preceding commit clock is known from applied state and the leader's own subsequent appends. | One byte for a logical tick, two to five for gaps of 4 µs to 1 s. |
| Absolute | The preceding clock cannot be proven. | Typically ten bytes, at most 16. |

**Apply.** Each entry advances `State.CommitClock` to the maximum of its stamp
and `clock.Next()`, while unstamped entries simply take the next tick (any
failure to advance is rejected). Transaction releases apply an additional
lower bound described below, and execution pins change hands only once the
applying clock reaches expiry.

**Continuity.** The state envelope and snapshot base persist the commit clock,
and restore seeds it from the artifact. Split capture records carry the
post-entry clock, and cutover certificates pass the cut's clock to child bases
so moved keys retain strictly increasing timestamps. Compare
`RuntimeStatus.CommitClock` and `RuntimeStatus.ClosedTimestamp` at equal
applied indexes when checking replicas.
`TestThreeRealHostsCommitClockAcrossLeaderChangeSkewTruncationAndRestart`
checks agreement across leaders, truncation, and restart, while split coverage
lives in `TestInitializeReplicatedChildBuildsNoCopyRaftBase` and
`TestControllerRepeatedDescendantSplitsEndToEnd`.

### Transaction commit timestamp

When a coordinator prepares at timestamp `10` and two remote groups prepare at
`14` and `12`, the ledger runner supplies `14` (the largest remote vote), and
the coordinator persists `max(10, 14) = 14`; had the coordinator prepared at
`17`, it would persist `17`. Because the runner derives this exclusively from
replicated votes, replay reproduces identical decision bytes. Every release
carries the decided `ts_c`, participants reject any timestamp below their own
prepare, each participant leader absorbs `ts_c` before stamping the release,
and apply stamps written versions at `ts_c` while advancing the clock to
`max(stamp, clock.Next(), ts_c)`. Terminal results return to clients only after
every release commits and the coordinator retires, exposing the timestamp as
`ReplicatedTransactionResult.CommitTimestamp`.

Interactive RF3 transactions likewise commit at a single timestamp. The
gateway gathers the clocks returned by successful prepare votes, advances its
HLC past the maximum before validating serializable reads, and persists the
final timestamp in the committed decision sent to every participant (including
during recovery); pending decisions hold only provisional timestamps, and a
missing vote blocks commit. Single-group one-phase writes keep the entry's
commit clock.

The gateway journal writes decision version 2 for shared-clock RF3 commits
without changing the record size. Recovery still reads version 1 decisions and
replays their original unstamped releases (since a recorded time could precede
a participant's prepare), but older gateways cannot parse version 2 records, so
reopening such a journal requires an upgraded gateway.
`TestLiveRF3PGWireMultiShardAtomicCommitAndReopenDurability` verifies matching
timestamps across both release commands and reopened rows.

Shared timestamps add 12 bytes to each participant and coordinator control,
while commands reuse existing header space and stored rows keep their size.
Completion results occupy 36 bytes, recovery summaries 146 bytes, and terminal
results 172 bytes. Each group defaults to a ceiling of 1,048,576 retained
controls; the [reclaimer](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/transaction_reclaim.go)
normally retains retired controls for 65,536 applied entries (evicting older
retired controls sooner under pressure), deleting at most eight per apply while
protecting active controls.
`TestTwoRealRF3GroupsCommitTransactionsAtOneTimestamp` covers leader skew and
lost gateways, and
`TestDurableRequestDistributedRunnerCommitsAtOneRecordedTimestamp` delays a
release to verify acknowledgment ordering.

## Time domains

| Domain | Source | Used for |
| --- | --- | --- |
| Raft & logical ticks | Term/index + 50 ms owner ticker | Commit order, elections, WAL cadence, checkpoints |
| Catalog | Monotone generations & applied-index intervals | Routing, route gates, cooldowns |
| Read authority | `CLOCK_BOOTTIME` elapsed clock | Leader read leases only |
| Hybrid Logical Clock | System clock + logical counter; 500 ms maximum offset (`hlc.DefaultMaxOffset`) | Raft entry stamps, per-group commit clocks and transaction commit timestamps, execution-pin lease expiry and request takeover, interactive-transaction MVCC timestamps, closed timestamps, `ReadStale` cuts |
| Wall clock (UTC) | System clock | TLS cert validity, RPC deadlines, retry backoff |

Raft commit order, elections, routing, and catalog fences never depend on UTC.
Closed timestamps are pure functions of replicated state and need no clock
assumption for safety, though `ReadStale` freshness bounds assume clock offsets
stay within the HLC maximum offset. CI runs
`clock-fault-matrix.yml` on
Linux to qualify UTC steps (TLS fail-closed), recovery lease expiry, leader
isolation, and process `SIGSTOP`/resume.

## Limitations

- Default non-transactional multi-group reads use independent per-group cuts
  (global MVCC `ReadCut` is provided by `internal/hlc` and
  `internal/distributedtxn` for interactive multi-shard transactions).
- Read authority is Linux-only and adds up to `D` to crash failover latency.
- Live process UTC stepping is not injected by the clock-fault matrix.

## Source map

- Data reads: [internal/raftservice/data_read.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftservice/data_read.go), [gateway/replicated_sql_read.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_sql_read.go)
- Read authority: [internal/raftauthority/authority.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftauthority/authority.go), [clock_linux.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftauthority/clock_linux.go), [internal/raftmember/read_authority.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftmember/read_authority.go)
- HLC global MVCC & interactive 2PC: [internal/hlc/clock.go](../../pkg/hlc/clock.go), [internal/hlc/mvcc_cut.go](../../pkg/hlc/mvcc_cut.go), [internal/distributedtxn/interactive_mvcc.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/distributedtxn/interactive_mvcc.go)
- Conflict clock: [internal/txnclock/clock.go](../../internal/txnclock/clock.go)
- Entry stamps & commit clock: [internal/raftmodel/entry_stamp.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftmodel/entry_stamp.go), [internal/replicatedstate/apply.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/apply.go)
