# Reads, leases, and time

[Documentation](../README.md) / [Design](README.md) / Reads and time

A follower has applied entries through index 200. Can it answer your
query? The index alone says little. A stock check might require every
sale acknowledged before the query started. A dashboard might accept
three seconds of lag. A historical report must exclude newer sales too.

The following PostgreSQL settings affect read-only statements outside
explicit transactions in the current RF3 session. Run your query after
selecting the policy. Restore the default before returning the session
to a pool.

```sql
SET vibedb.read_policy = 'follower';
SELECT id, quantity FROM stock WHERE id = 7;

SET vibedb.read_staleness = '3s';
SET vibedb.read_policy = 'stale';
SELECT id, quantity FROM stock WHERE id = 7;

SET vibedb.read_policy = 'strong';
```

On a development cluster, with one row inserted just before, all three
policies returned it. The stale read is allowed to: its cutoff is a
lower bound on what the replica must hold, not a snapshot.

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

**Invariants.** A `strong` or `follower` read returns every write
acknowledged before the read began, for each group it touches. A `stale`
read returns every write at or below its cutoff. No policy gives one
snapshot across groups.

For a historical report, use [AS OF SYSTEM TIME](as-of-reads.md).
For a transaction across groups, see [distributed transactions](distributed-transactions.md).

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

A lost serving fence or leadership change can invalidate a pending
read. A SQL read outside a transaction that meets a prepared transaction
waits on the shard until the release, or until the client cancels or its
statement timeout ends. It waits only for prepared rows that it could read:
those in its primary-key range, or in any table it names if it has no such
range. A read of several shards then
reads all of them again, so that the wait does not come between their cuts.
While it waits, the read holds
no snapshot. A read inside a transaction fails with SQLSTATE 40001 instead.
Historical reads have separate [admission rules](as-of-reads.md#the-window).

## Linearizable follower reads

Set `gateway.Profile.ReadPolicy` to `shardservice.ReadFollower` or
use the PostgreSQL `follower` policy.

1. The leader runs a shared `ReadIndex` round or uses valid read
   authority. `ReplicatedReadBarrier` returns the applied index at
   that point. The leader sends no rows and retains no pin.
2. The gateway passes this index as `ReadAppliedFloor`. A follower
   that has applied at least that much of the log can now answer.

For example, a follower at 200 has to wait for a barrier of 203.
It can answer at 205 because every committed entry through 203 is
present. The barrier belongs to one read. A second query needs a new
barrier even if it reads the same row.

Pending reads share `MaxPendingReadItems` with `ReadIndex` and hold
no serving pin. A term change can return `NotLeader`. Within the same
request the gateway retries with the same floor. It gives the follower
at most half the remaining time or the attempt timeout, whichever is
shorter. If the follower lags or cannot answer, the leader can serve
the request. Owner shutdown or a changed serving fence stops the read.

A successful follower path adds a barrier and one or two discovery
probes to the data RPC. It prefers a responsive follower. It offers no
equal-load guarantee. Each group has its own barrier. Writes, their
internal reads, ledger reads, execution pins, route gates and recovery
stay on the leader.

## Bounded-staleness follower reads

Set `gateway.Profile.ReadPolicy` to `shardservice.ReadStale` and
`Profile.Staleness` to the desired bound, or use the PostgreSQL
`stale` policy. The gateway computes one cutoff for all targets.
At noon with the default three-second bound, the cutoff is 11:59:57.
A fresher caller cutoff takes precedence.

A replica whose **closed timestamp** reaches 11:59:57 has every change
through that time. It can also include changes from 11:59:58. A
different group may have applied a different set of later updates.
A [fractured read](snapshot-history-checker.md) is possible even with
a common cutoff.

### How a group closes time

At each applied index every replica computes the same value.

```text
no prepared targets     closed = CommitClock
otherwise               closed = min(CommitClock, MinPrepareTS.Prev())
```

A successful prepare records the commit clock after its entry. Its
transaction could still publish at that timestamp. Keeping closure
below the earliest pending prepare prevents a premature answer.
A release or abort removes that hold. The group rebuilds its sorted
list of prepared times from transaction controls on reopen. It needs
no separate per-row metadata or clock messages for this calculation.

### If the group is quiet or behind

An idle group has no entries to advance its clock. A missed cutoff
sends the query through the leader barrier path. The barrier carries a
request for a clock tick. The leader can append one stamp without a
command and keeps at most one such tick in flight per term. Each
replica advances when it applies the tick, subject to prepared holds.
An idle group without stale-read demand sends no periodic ticks.

### How clock error affects freshness

The minimum accepted bound is 700 ms. It allows 200 ms for replication
and apply plus the 500 ms maximum clock offset. Freshness depends on
clocks staying within that offset. A leader running far ahead can
advance the commit clock beyond physical time. Replicas accept that
clock and may already consider a requested cutoff closed. A write
acknowledged earlier in real time can then carry a timestamp above
the cutoff. Closure remains correct in timestamp order.

See the [read counters](../operations/observability.md#replica-read-serving).
`TestClosedTimestampIsHeldBelowEveryPreparedTarget` checks two
overlapping prepares and a reopen. `TestClosedTimestampReadsPassTheHistoryChecker`
shows why ignoring a prepare fails. `TestRF3ReplicatedClosedTimestampAcrossTickAndLeaderChange`
compares replicas at one index across a partition.

## Replica selection

### Selecting a data replica

The gateway tracks recent round-trip times with an exponentially
weighted moving average (EWMA) and counts consecutive missed probes.
The lock-free table has 4,096 slots keyed by group and member.
A collision looks like an unmeasured member.

1. Probe healthy followers in increasing EWMA order. Unmeasured
   followers start at zero. Try the hinted leader next, then members
   with missed probes. A successful response clears the miss count.
2. After `max(5 ms, 3 × EWMA)`, probe one more candidate concurrently.
   Keep the first answer and cancel the other. If only a follower
   remains after the leader answers, wait at most one delay calculated
   for the slower member.
3. Check closure or the applied floor on the selected replica. A fast
   response cannot bypass admission.

### When the cached leader stalls

Barriers, leader reads and proposals have separate latency histories.
A slow proposal that includes a disk sync therefore has no effect on
the barrier threshold. Discovery starts after 250 ms without history,
otherwise after `max(50 ms, 4 × EWMA)`. Repeated sweeps back off to
16 times that delay.

Only a member claiming leadership itself in a higher term can replace
the hint. A report about another leader or a higher term without a
leader is insufficient. The old hint stays out of use until that member
answers as leader again.

The gateway retries an interrupted barrier or read. It lets an
outstanding proposal finish because the old leader could still commit
it. Watch `vibedb_gateway_leader_request_aborts_total{class="proposal"}`.
It should remain zero.

A discovery sweep can skip waiting for a previous nonresponder if it
probed every member, a majority reported no leader and nobody named
one. It still waits for a member with no known miss or one named as
leader. If a majority replies as authenticated followers while another
probe stalls, parallel discovery rechecks those followers after 100 ms.
The delay doubles for up to five rounds within the original attempt
budget. All parallel probes in a sweep share a deadline. The gateway
cancels outstanding probes and waits for them to exit before reusing
the result channel. On failure it reports the last authenticated
follower observation per member alongside transport errors.

A follower can win an election while the old leader remains
unreachable. Only its own authenticated leadership response can settle
discovery. Each voter has at most one outstanding probe. These retries
never send proposals or bypass read authority. An election can still
return `ErrReplicatedLeader`.

## Read authority

On Linux a quorum can give a leader a short interval for local reads.
Voters promise to withhold election support for `D` on their own
elapsed clocks. The leader computes a shorter interval that allows for
clock-rate drift `ρ` and a safety margin. Linux `CLOCK_BOOTTIME`
includes time spent suspended.

```mermaid
sequenceDiagram
    participant H as Leader
    participant V as Voters
    H->>H: StartAt = elapsed clock
    H->>V: AuthorityRequest (term, config & policy digest)
    V-->>H: grant (block elections for D on voter clock)
    H->>H: serve locally until StartAt + D·(1-ρ)/(1+ρ) - margin
```

Fresh physical RF3 clusters on qualified Linux hosts use policy 2.
Both versions assume a 10% clock-rate bound and a one-millisecond margin.

| Policy | Voter promise | Usable authority | Restart quarantine |
| --- | ---: | ---: | ---: |
| 1 (retained) | 5 s | 4.089 s | 6.113 s |
| 2 (fresh) | 500 ms | 408 ms | 612.12 ms |

Usable times are rounded down and quarantine times up. After a crash,
voters wait out any live promise before participating in an election.
Election, network and client retry time add to that wait. Shorter grants
require more frequent renewal during sustained reads. If authority expires,
the leader needs a fresh proof or a quorum read through `ReadIndex`.

Restart with the recorded policy. Editing the grant or version in a
manifest invalidates the voter marker. Older binaries that only understand
policy 1 cannot serve policy 2. Clock rollback disables authority for that
owner. Platforms without a qualified elapsed clock use `ReadIndex`.

### Leadership transfer

Preparing a transfer stops new rounds. The leader waits for its own
promises to expire and proves that the target and an election quorum
are also clear. Otherwise a voter could discard `MsgTimeoutNow` or
the resulting vote request while proposals wait.

The leader bounds older promises by the first real term message it
received from each voter. Pre-votes do not establish this bound. For
its own requests it uses grant arrival or, for a missing reply, one
quarantine after sending. It extends each bound by a quarantine.
A delayed request outside that delivery assumption falls under the
[transfer tick limit](topology-changes.md#leader-transfer). Promises
under an old roster still apply until expiry.

If preparation is cancelled while waiting, new rounds pause until one
quarantine after every voter clears, capped at two quarantines after
cancellation. An aborted transfer that already began delays renewal
by one election timeout to accommodate a late `MsgTimeoutNow`.
Reads use `ReadIndex` in the meantime.

A [quiesced group](replication.md#idle-quiescence) can serve reads
under the existing grant. Renewal wakes it. The first read after
expiry wakes it with `ReadIndex` and starts another authority round.

## Entry timestamps and the commit clock

**Proposal.** A dedicated entry HLC absorbs the group's replicated
commit clock before stamping commands. This works even when a new
leader's physical clock lags behind. The entry clock accepts arbitrarily
large offsets. Keeping it separate prevents a fast leader from moving
the process clock used to issue read cutoffs.

**Encoding.** A canonical varint prefix precedes the sealed command.
Identity and digest cover the command alone. Empty leader entries and
configuration entries have no stamp. A tick has only a stamp.

| Encoding | When the leader uses it | Space |
| --- | --- | --- |
| Delta | The preceding commit clock is known from applied state and the leader's own subsequent appends. | One byte for a logical tick, two to five for gaps of 4 µs to 1 s. |
| Absolute | The preceding clock cannot be proven. | Typically ten bytes, at most 16. |

**Apply.** Each entry advances `State.CommitClock` to the greater of
the stamp and `clock.Next()`. Unstamped entries simply take the next
tick. Apply rejects any failure to advance. A transaction release adds
a further lower bound described below. An execution pin can change
hands only once the applying clock reaches expiry.

**Continuity.** The state envelope and snapshot base persist this
clock. Restore seeds it from the artifact. Split capture records carry
the post-entry clock. The cutover certificate passes the cut's clock
to the child base, preserving increasing timestamps for moved keys.
Compare `RuntimeStatus.CommitClock` and `RuntimeStatus.ClosedTimestamp`
at the same applied index when checking replicas.

`TestThreeRealHostsCommitClockAcrossLeaderChangeSkewTruncationAndRestart`
checks equality across leaders, truncation and restart. Split coverage
includes `TestInitializeReplicatedChildBuildsNoCopyRaftBase` and
`TestControllerRepeatedDescendantSplitsEndToEnd`.

### Transaction commit timestamp

Suppose the coordinator prepares at 10 and the other groups at 14 and
12. The ledger runner sends 14, the largest remote vote. The coordinator
takes the maximum with its own 10 and persists **14**. If the coordinator
had prepared at 17, the decision would instead say 17.

The runner uses only replicated votes, so a replay reconstructs the
same decision bytes. Every release carries the stored time `ts_c`.
A participant refuses any time below its own prepare. Its leader
absorbs `ts_c` before stamping the release. Apply records the version
at `ts_c` and advances the clock to
`max(stamp, clock.Next(), ts_c)`.

The client receives the terminal result only after every release
commits and the coordinator retires. The chosen timestamp is available
as `ReplicatedTransactionResult.CommitTimestamp`.

Interactive RF3 transactions also commit at one timestamp. The gateway
collects the clocks returned by successful prepare votes. If the largest
exceeds the proposed commit time, the coordinator advances its HLC past
that vote before validating serializable reads. It stores the final time in
the committed decision and sends it to every participant, including on
recovery. The pending decision contains only a provisional time. A missing
vote prevents commit. Single-group writes using one-phase commit keep the
entry's commit clock.

The gateway journal uses decision version 2 for RF3 commits with a shared
clock. The record size stays the same. Recovery reads version 1 as well
and replays its original unstamped release, since the recorded time could
precede a participant's prepare. Older gateways cannot read version 2
decisions. Use an upgraded gateway when reopening the journal.

`TestLiveRF3PGWireMultiShardAtomicCommitAndReopenDurability` checks the
timestamps in both release commands and the rows after reopening the groups.

The shared timestamp costs 12 bytes in each participant and coordinator
control. Commands use existing header space and stored rows keep their
size. Completion results occupy 36 bytes, recovery summaries 146 and
terminal results 172.

The default group ceiling is 1,048,576 retained controls. The
[reclaimer](../../internal/replicatedstate/transaction_reclaim.go)
normally keeps retired controls for 65,536 applied entries. Under
capacity pressure it can select older retired controls sooner. Each
apply can remove at most eight, subject to transaction space. Active
controls remain protected.

`TestTwoRealRF3GroupsCommitTransactionsAtOneTimestamp` exercises leader
skew and lost gateways. `TestDurableRequestDistributedRunnerCommitsAtOneRecordedTimestamp`
holds a release back to verify acknowledgment timing.

## Time domains

| Domain | Source | Used for |
| --- | --- | --- |
| Raft & logical ticks | Term/index + 50 ms owner ticker | Commit order, elections, WAL cadence, checkpoints |
| Catalog | Monotone generations & applied-index intervals | Routing, route gates, cooldowns |
| Read authority | `CLOCK_BOOTTIME` elapsed clock | Leader read leases only |
| Hybrid Logical Clock | System clock + logical counter; 500 ms maximum offset (`hlc.DefaultMaxOffset`) | Raft entry stamps, per-group commit clocks and transaction commit timestamps, execution-pin lease expiry and request takeover, interactive-transaction MVCC timestamps, closed timestamps, `ReadStale` cuts |
| Wall clock (UTC) | System clock | TLS cert validity, RPC deadlines, retry backoff |

Raft commit order, elections, routing, and catalog fences do not derive from
UTC. A closed timestamp is a function of replicated state and needs no clock
assumption to be safe, but the freshness bound of a `ReadStale` read assumes
clock offsets stay within the HLC maximum offset. CI runs
[`clock-fault-matrix.yml`](../../.github/workflows/clock-fault-matrix.yml) on
Linux to qualify UTC steps (TLS fail-closed), recovery lease expiry, leader isolation,
and process `SIGSTOP`/resume.

## Limitations

- Default non-transactional multi-group reads use independent per-group
  cuts (global MVCC `ReadCut` is provided by `internal/hlc` +
  `internal/distributedtxn` for interactive multi-shard transactions).
- Read authority is Linux-only and adds up to `D` to crash failover latency.
- Live process UTC stepping is not injected by the clock-fault matrix.

## Source map

- Data reads: [internal/raftservice/data_read.go](../../internal/raftservice/data_read.go), [gateway/replicated_sql_read.go](../../gateway/replicated_sql_read.go)
- Read authority: [internal/raftauthority/authority.go](../../internal/raftauthority/authority.go), [clock_linux.go](../../internal/raftauthority/clock_linux.go), [internal/raftmember/read_authority.go](../../internal/raftmember/read_authority.go)
- HLC global MVCC & interactive 2PC: [internal/hlc/clock.go](../../internal/hlc/clock.go), [internal/hlc/mvcc_cut.go](../../internal/hlc/mvcc_cut.go), [internal/distributedtxn/interactive_mvcc.go](../../internal/distributedtxn/interactive_mvcc.go)
- Conflict clock: [internal/txnclock/clock.go](../../internal/txnclock/clock.go)
- Entry stamps & commit clock: [internal/raftmodel/entry_stamp.go](../../internal/raftmodel/entry_stamp.go), [internal/replicatedstate/apply.go](../../internal/replicatedstate/apply.go)
