# Reads, leases, and time

[Documentation](../README.md) / [Design](README.md) / Reads and time

Every single-group RF3 read observes a cut of one Raft group. Default
non-transactional multi-group reads return independent per-group cuts, while
interactive multi-shard transactions (`internal/distributedtxn`) coordinate a
global MVCC `ReadCut` using a lock-free Hybrid Logical Clock and closed-timestamp
tracker (`internal/hlc`).

## Read modes

| Mode | Admission | Guarantee |
| --- | --- | --- |
| Leader `ReadIndex` | Serving fence + current leader + quorum `ReadIndex` applied locally | Linearizable per group |
| Leader read authority | Serving fence + valid quorum-granted elapsed-clock token | Linearizable per group (under clock-rate bound) |
| Catalog / ledger / recovery reads | Leader quorum `ReadIndex` only (never lease or follower) | Linearizable authority observation |
| Follower read | Serving fence + local applied index ≥ caller floor | Caller floor only (**not linearizable**, no staleness bound) |
| Bounded-staleness follower read (`ReadStale`) | Replica's closed timestamp ≥ the gateway's cut (now − staleness); no leader contact | At least as fresh as the cut, within staleness + max clock offset; **not a snapshot** at the cut |
| Follower read with leader barrier (`ReadFollower`) | Leader `ReplicatedReadBarrier` returns an applied floor ≥ the commit index at invocation; any replica serves once its applied index reaches it | Linearizable per group, no clock assumption |
| `read_batch` / SQL `SELECT` | Per-group leader cuts (`read_batch` returns explicit sorted cut vector) | Independent per-group cuts |

Leadership or incarnation loss before apply fails the read closed. Active
transaction intents fail reads closed rather than blocking.

## Linearizable follower reads

`gateway.Profile.ReadPolicy = shardservice.ReadFollower` moves the data read
off the leader in two legs:

1. **Barrier.** `ReplicatedReadBarrier` runs the leader's ordinary
   linearizable path (shared `ReadIndex` round, or a validated read authority)
   and returns only the applied floor `I` of that cut. No data moves and no
   pin outlives the reply.
2. **Read.** The request carries `I` (`ReadAppliedFloor`) to a follower, which
   serves from its own state once it has applied `I`.

A committed index names exactly one log entry, so a replica with applied ≥ `I`
holds every write acknowledged before the read began; neither a clock nor the
leader's identity is consulted on the follower. `I` is valid only for the read
that requested it.

- **Lag.** A follower behind `I` parks the read instead of refusing it. Parked
  reads hold no serving pin, share the `MaxPendingReadItems` bound with
  `ReadIndex` reads, and are bounded in time by the request deadline.
- **Failure.** A term change returns `NotLeader` and the gateway retries with
  the same `I`; a serving-fence edge or owner stop fails the read closed. The
  follower leg gets `min(attempt timeout, remaining/2)`; on lag, timeout, or an
  unreachable follower the gateway serves the read from the leader, so
  follower lag is never surfaced while a leader answers.
- **Scope.** Read-only statements. Writes and their internal reads always use
  the leader. Only the data source is consulted on the follower: request
  ledger, execution pin, route gate, and transaction-recovery reads stay
  leader-only. Multi-group reads take one barrier per group and remain
  independent per-group cuts.
- **Cost.** One barrier RPC, one or two follower probes, and the read, against
  one RPC for a hinted leader read. The follower leg picks the healthiest
  responsive follower ([replica selection](#replica-selection)) and does not
  spread load across followers.

A PostgreSQL session selects it with `SET vibedb.read_policy = 'follower'`
(default `strong`), applied only to the per-execute profile of that session's
read-only statements outside explicit transaction blocks; the Go API sets it
per profile. See [PostgreSQL wire adapter](../api/pgwire.md). Peers exchanging
these frames must run the same wire grammar.

## Bounded-staleness follower reads

`gateway.Profile.ReadPolicy = shardservice.ReadStale` reads from any replica
whose closed timestamp has reached the cut, with no leader round trip. A
PostgreSQL session selects it with `SET vibedb.read_policy = 'stale'` and
sets its bound with `SET vibedb.read_staleness` (default `3s`, minimum
`700ms`), both applied only to the per-execute profile of that session's
read-only statements outside explicit transaction blocks; the Go API sets
them per profile. See [PostgreSQL wire adapter](../api/pgwire.md).

- **Emission is proof-gated.** A leader records `t0` from its HLC and the
  pending-write cap, issues an ordinary quorum `ReadIndex` barrier, and only
  on success at index `I` emits `{term, min(t0, cap), I}`. A quorum
  acknowledged the leader in that term after `t0`, so any other leader was
  elected later and had acknowledged nothing before it; every write
  acknowledged before the closed timestamp is at an index ≤ `I`. No tick,
  step-down, or lease assumption is involved: a partitioned leader never
  completes the barrier and never emits.
- **Carrier.** Raft frame kind 3 on the existing peer stream (108-byte
  payload), never a log entry and never the heartbeat context. A replica
  applies it only for its own term, from its known leader, once it has applied
  `I`; an update that arrives early waits in one latest-wins slot. Sends drop
  under backpressure and are repaired by the next emission.
- **Idle groups stay idle.** A barrier is issued only when the commit index
  advanced since the last proven one (at most one per 200 ms) or a stale read
  demanded one. An idle group issues nothing and its closed timestamp freezes.
- **Cut.** The gateway mints one cut per execution, now − `Profile.Staleness`
  (default 3 s; a session's `vibedb.read_staleness`), shared by every target
  of the statement; a fresher caller cut is kept.
  Staleness below 700 ms (emit interval + maximum clock offset) is rejected.
- **Fallback.** A replica that has not closed the cut, or lags, makes the
  gateway run that target as a linearizable follower read whose barrier also
  requests one emission, so the next stale read of an idle group is served
  locally. A not-closed error is never returned while a leader exists.
- **Guarantee.** The replica serves its applied state once its closed
  timestamp has reached the cut: at least as fresh as the cut, within
  staleness plus the maximum clock offset. It is not a snapshot at the cut,
  and a multi-group read takes an independent cut per group.

Under continuously overlapping writes the pending-write clamp can stop the
closed timestamp from advancing; stale reads then all take the fallback.

Each frontend counts how its `stale` and `follower` reads were served
([replica-read counters](../operations/observability.md#replica-read-serving)).

## Replica selection

A `stale` read and the follower leg of a `follower` read (or of a stale
fallback) choose a replica by probing route members. The executor keeps, per
(group, member), an EWMA of successful probe round trips and a count of
consecutive probes that did not answer, in a fixed 4,096-slot lock-free table
(a colliding member reads as cold).

- **Order.** Members with no outstanding miss first, by lowest EWMA (cold
  counts as zero), then the hinted leader (a follower is preferred), then
  members whose last probe did not answer.
- **Hedge.** If a probe has not answered within 3 × its member's EWMA
  (at least 5 ms), the next candidate is probed concurrently; the first answer
  wins and the loser is cancelled. At most one extra probe is in flight per
  step. Once the leader has answered, a remaining follower probed alone is
  waited for at most one hedge delay of the slower of the two before the
  leader's answer is used. The attempt timeout only bounds failure.
- **Recovery.** A member that did not answer stays last until it answers a
  probe, which clears its miss count; no timer restores it. It is still
  probed when it is the last candidate left.
- **Admission is unchanged.** The selected replica still admits the read only
  at a closed timestamp at or past the cut, or at the barrier's applied floor;
  a hedge never relaxes either.

Leader requests go to the leader named by the cached hint and are watched in
three classes: read barriers, leader reads (SQL, scans, ledger and
transaction-record reads), and proposals.

- **Hedge.** The executor keeps an EWMA of each member's round trips per
  class, so a barrier's delay never comes from proposals (which include an
  fsync) or from probes. A request that has not answered within 4 × its
  class's EWMA for that member (at least 50 ms; 250 ms before the member has
  answered any request of the class) probes the route's other members, and
  probes again, backing off to 16 hedge delays, while it keeps waiting.
- **New leader only.** A probe counts only when a member claims leadership
  itself in a term above the hinted leader's. That member replaces the hint
  (the hint never moves to a lower term) and the hinted member is not
  started from again until it answers as leader, so the next request goes to
  the new leader or to fresh discovery. A higher term without a leader, or a
  member naming some other leader, changes nothing.
- **Reads move; proposals finish.** A barrier or leader read whose hinted
  leader was replaced is aborted and retried through its ordinary failure
  path; it is idempotent. A proposal is never aborted by the watch: a planned
  leadership transfer completes while the old leader's proposal may still
  commit, and aborting it would turn the write into an unknown outcome. It
  ends as it would without the watch: answered, refused as not leader by the
  hinted member, a transport failure, or the attempt timeout.
  `vibedb_gateway_leader_request_aborts_total{class="proposal"}` therefore
  stays zero, and the hot-shard, scale and stale-read process gates assert it.
- **Discovery.** A fresh discovery sweep does not wait out the attempt
  timeout of a member that already missed only when every member was probed,
  a majority answered that it follows no leader, and no answer named one; it
  then reports the retryable no-leader result and sweeps again. A member
  never seen to miss, or one a follower names as leader, is still waited for.
- **Elections are unchanged.** While no leader exists a request waits for
  the election or fails with `ErrReplicatedLeader` as before; once a leader
  is elected, a request still waiting on the old hint moves to it within one
  sweep interval instead of at the attempt timeout.

## Read authority

Replaces per-read `ReadIndex` round trips with a quorum-granted lease bound to
a monotonic elapsed clock (`CLOCK_BOOTTIME` on Linux, which counts suspend
time):

```mermaid
sequenceDiagram
    participant H as Leader
    participant V as Voters
    H->>H: StartAt = elapsed clock
    H->>V: AuthorityRequest (term, config & policy digest)
    V-->>H: grant (block elections for D on voter clock)
    H->>H: serve locally until StartAt + D·(1-ρ)/(1+ρ) - margin
```

- **Default policy (Linux fresh RF3 clusters):** `D = 5 s`, drift bound
  `ρ = 10%`, margin `1 ms` → ~4.09 s usable window and ~6.11 s restart
  quarantine (preventing pre-crash promises from overlapping a new leader).
- **Fail-closed:** Clock rollback permanently disables authority for that owner;
  macOS/non-Linux platforms stay on `ReadIndex`.
- **Tradeoff:** Leader crash failover waits up to `D` for voter promises to
  expire before electing a replacement.
- **Idle quiescence:** a leader never extends its lease while
  [quiesced](replication.md#idle-quiescence). Quiescing leaves the current
  round alone, so lease reads are served from it with the group still asleep
  and no message sent. Renewal is driven by reads, and its request wakes the
  group. After the round expires, the next read takes `ReadIndex`, which also
  wakes the group, and starts a fresh round at once; lease reads resume when
  that round reaches quorum. Voter promises are unchanged.

## Entry timestamps and the commit clock

Every Raft entry a leader appends with a command carries that leader's HLC
stamp, every group keeps a replicated commit clock, and a multi-group
transaction run by the request ledger commits at one timestamp on every
participant. Nothing reads at a timestamp yet: reads and closed timestamps are
unchanged, and a multi-group read still takes one cut per group.

- **Stamp:** before each append the leader's HLC absorbs the group's commit
  clock without any maximum-offset refusal, so a stamp exceeds the commit clock
  and every earlier stamp from that clock, even when the leader's wall clock is
  behind. Entries are stamped from a dedicated entry clock, not the process
  HLC that closes timestamps and mints `ReadStale` cuts: absorbing a commit
  clock that a skewed leader pushed an hour ahead would otherwise close
  timestamps an hour past physical time, which followers refuse
  (`TestClosedTimestampClockMustNotStampEntries`, `internal/raftservice`).
  The two time bases stay separate until a clock-offset guard refuses such
  commit clocks.
- **Carrier:** the stamp is a canonical varint prefix ahead of the sealed
  command bytes; command digests and identities are computed on the command
  alone. Raft's empty leader entries and configuration entries carry no stamp.
  The stamp is a delta against the commit clock the entry applies on top of
  while the leader can prove that value (every entry of its term applied, every
  later append its own); otherwise it is absolute. A delta is 1 byte for the
  next logical tick and 2 to 5 bytes for wall gaps from 4 µs to 1 s; an
  absolute stamp is 10 bytes, at most 16.
- **Commit clock:** `State.CommitClock` is part of the sealed state envelope
  and of every snapshot base. Each applied entry sets it to
  `max(stamp, clock.Next())`; an unstamped entry takes `clock.Next()`. Apply
  refuses a transition that would not advance it, so it strictly increases per
  entry across leader changes, snapshot install, and reopen, and is identical
  on every replica at an index. A restore seeds the restored group's clock
  from the source artifact's state. A split child starts from the parent's
  commit clock after the cut entry: the source capture record of each entry
  carries the clock after it, the cutover certificate carries the one at the
  cut, and child activation anchors the child's base there, so a key's
  timestamps keep increasing across a split.
  `RuntimeStatus.CommitClock` exposes it.

`TestThreeRealHostsCommitClockAcrossLeaderChangeSkewTruncationAndRestart`
(`internal/multiraft`) drives replicated old-term proposals that commit in a
new leader's term, a truncated tail, replacement leaders an hour behind, and a
restarted replica. `TestLeaderStampsDecodeExactlyToAssignedStamps` and
`TestEntryStampRoundTripAndSize` (`internal/raftmodel`) prove exact decoding
and the sizes above; `TestMachineCommitClockRuleForEveryEntryKind` and
`TestCertifiedLearnerBaseCatchesUpOnlyThroughAppendEntries`
(`internal/replicatedstate`) cover each entry kind, reopen, and snapshot
install; `TestStagedSnapshotStartsFreshDirectMutationHistory` covers a seeded
anchor clock. `TestInitializeReplicatedChildBuildsNoCopyRaftBase`
(`internal/rangesplit`) splits a parent whose leader stamped a key far ahead,
checks the certificate, the child base, the installed child, and a reopened
child all hold the parent's clock at the cut, then writes the key in the child
under a stamp far behind and checks the write's clock exceeds the pre-split
write's and survives another reopen. `TestControllerRepeatedDescendantSplitsEndToEnd`
and `TestControllerGlobalIndexSplitEndToEnd` (`internal/splitcontroller`) check
that every controller-driven split, including descendant splits and bundle
children with a global index, activates the child at the certificate's clock
and that the child's clock survives a crash and reopen.

### Transaction commit timestamp

A multi-group transaction that the request-ledger runner drives commits at one
timestamp `ts_c` on every participant. No extra message or log entry carries
it.

- **Prepare:** a participant's yes vote records its prepare timestamp, the
  group's commit clock after the prepare entry, in its transaction control.
  The vote's completion reports it.
- **Decision:** the commit decision carries the largest prepare timestamp of
  the participants outside the coordinator group. The coordinator group raises
  it to its own participant's prepare timestamp and records the result with
  the decision, so `ts_c` is the maximum of every prepare timestamp. The
  runner gathers its input only from replicated prepare timestamps, on the
  first attempt and on recovery alike, so a rebuilt decision has the same
  bytes as a staged one. No caller-side causal floor enters `ts_c`.
- **Commit:** every apply-release carries the recorded `ts_c`, never a
  recomputed one; after a crash the runner reads it back from the coordinator
  record. A participant refuses a `ts_c` below its prepare timestamp
  (admission rejects it, and a copy that reaches the log leaves the participant
unchanged). On
  apply it records `ts_c` in its control as the timestamp its rows became
  visible at, and its commit clock becomes `max(stamp, clock.Next(), ts_c)`.
  Before stamping the apply-release, the participant's leader absorbs `ts_c`
  into its entry clock, so the stamp already exceeds `ts_c` and the delta
  projection stays exact; the apply-side maximum is the deterministic guard.
- **Acknowledgement:** the client is answered only after the decision and
  every participant's apply-release have committed and the coordinator retired.
  The terminal result reports `ts_c`, and
  `ReplicatedTransactionResult.CommitTimestamp` exposes it; nothing consumes it
  yet.

Single-group writes keep the entry's commit clock. Interactive transactions
are a gap: `ReplicatedShardParticipantStore` sends apply-release without a
commit timestamp, and such a participant keeps the per-group rule. The gap
closes when interactive commits run on the ledger runner.

Each transaction adds 12 bytes to every participant's control and to the
coordinator's. They live as long as the control, and controls are not
reclaimed today: a group retains at most `MaxRetainedTransactions` (2^20) of
them before admission refuses new transactions. Commands do not grow
(the timestamp rides header bytes the decision and apply-release leave zero),
stored rows do not grow, a completion result grows from 24 to 36 bytes, a
recovery summary from 122 to 146, and the terminal result from 160 to 172.

`TestTwoRealRF3GroupsCommitTransactionsAtOneTimestamp` (`internal/raftservice`)
commits SQL writes over two real RF3 groups, one stamping an hour behind:
both participants and the decision hold one `ts_c` equal to the largest
prepare timestamp, every replica's clock reaches it, the lagging group's
included, and a new leader of the lagging group serves the same record. A
gateway lost after its decision committed, and one lost with its decision
staged but unsent, are both finished by another gateway at the decided
timestamp; the history of the three writes passes `internal/histcheck`.
`TestTransactionCommitsAtOneTimestampAboveEveryPrepare`
(`internal/replicatedstate`) covers the prepare record, the decision's
raise, a refused commit below the prepare, an apply-release stamped an hour
behind, and reopen. `TestDurableRequestDistributedRunnerCommitsAtOneRecordedTimestamp`
(`gateway`) holds one participant's apply-release back and checks the client
is not answered until it applies, and that every apply-release carries the
recorded, non-empty `ts_c`. `TestAbsorbedCommitFloorKeepsLaterStampsExact`
(`internal/raftmodel`) checks a write appended behind an unapplied commit an
hour ahead still decodes to its assigned stamp.

## Time domains

| Domain | Source | Used for |
| --- | --- | --- |
| Raft & logical ticks | Term/index + 50 ms owner ticker | Commit order, elections, WAL cadence, checkpoints |
| Catalog / execution pins | Monotone generations & applied-index intervals | Routing, route gates, cooldowns, request takeover |
| Read authority | `CLOCK_BOOTTIME` elapsed clock | Leader read leases only |
| Hybrid Logical Clock | System clock + logical counter; 500 ms maximum offset (`hlc.DefaultMaxOffset`) | Raft entry stamps, per-group commit clocks and transaction commit timestamps, interactive-transaction MVCC timestamps, closed timestamps, `ReadStale` cuts |
| Wall clock (UTC) | System clock | TLS cert validity, RPC deadlines, retry backoff |

Raft commit order, elections, routing, and catalog fences do not derive from
UTC. A closed timestamp is emitted only after a quorum barrier, but the
freshness bound of a `ReadStale` read assumes clock offsets stay within the
HLC maximum offset. CI runs
[`clock-fault-matrix.yml`](../../.github/workflows/clock-fault-matrix.yml) on
Linux to qualify UTC steps (TLS fail-closed), logical pulses, leader isolation,
and process `SIGSTOP`/resume.

## Limitations

- Default non-transactional multi-group reads use independent per-group
  cuts (global MVCC `ReadCut` is provided by `internal/hlc` +
  `internal/distributedtxn` for interactive multi-shard transactions).
- Read authority is Linux-only and adds up to `D` to crash failover latency.
- Live process UTC stepping is not injected by the clock-fault matrix.
- Interactive multi-group commits do not yet commit at one timestamp (see
  [Transaction commit timestamp](#transaction-commit-timestamp)).

## Source map

- Data reads: [internal/raftservice/data_read.go](../../internal/raftservice/data_read.go), [gateway/replicated_sql_read.go](../../gateway/replicated_sql_read.go)
- Read authority: [internal/raftauthority/authority.go](../../internal/raftauthority/authority.go), [clock_linux.go](../../internal/raftauthority/clock_linux.go), [internal/raftmember/read_authority.go](../../internal/raftmember/read_authority.go)
- HLC global MVCC & interactive 2PC: [internal/hlc/clock.go](../../internal/hlc/clock.go), [internal/hlc/mvcc_cut.go](../../internal/hlc/mvcc_cut.go), [internal/distributedtxn/interactive_mvcc.go](../../internal/distributedtxn/interactive_mvcc.go)
- Conflict clock: [internal/txnclock/clock.go](../../internal/txnclock/clock.go)
- Entry stamps & commit clock: [internal/raftmodel/entry_stamp.go](../../internal/raftmodel/entry_stamp.go), [internal/replicatedstate/apply.go](../../internal/replicatedstate/apply.go)
