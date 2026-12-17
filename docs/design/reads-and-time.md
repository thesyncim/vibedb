# Reads, leases, and time

[Documentation](../README.md) / [Design](README.md) / Reads and time

Choose the read guarantee before choosing a replica. A leader barrier
establishes how far a follower must apply. A closed timestamp establishes
which earlier writes it must already have. Reconstructing the exact value
at a timestamp also requires [retained history](as-of-reads.md).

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

- **Closure is replicated state.** Each applied index publishes the group's
  closed timestamp with its commit clock:
  `closed = min(CommitClock, MinPrepareTS.Prev())`, where `MinPrepareTS` is
  the smallest prepare timestamp of a target in the prepared state after a
  yes vote, and `closed = CommitClock` when there is none. Every later entry
  publishes above the commit clock, and a prepared target's rows publish at a
  commit timestamp at or above its prepare timestamp, so every write the group
  will ever publish at or below `closed` is already applied. Every replica
  computes the same value at the same index; it never regresses, because a
  prepare timestamp is the commit clock after its own entry. The machine keeps
  the prepare timestamps of prepared targets in an ascending in-memory list
  that a reopen rebuilds from the replicated transaction controls; nothing new
  is stored per row or written to the log.
- **Admission.** The serving replica admits a cut at or below the closure it
  published at its applied index `I` and serves its applied state at `I` or
  later. No leader contact, no frame and no per-process watermark is
  involved: there is no closed-timestamp clock, emission or tracker.
- **Idle groups.** A group with no writes keeps its commit clock, so its
  closure stops moving. A stale read whose cut is past it falls back to the
  leader with a stale-read demand; the leader then appends one *clock tick*,
  an entry carrying only its stamp, and each replica closes at that stamp once
  it applies the tick. Demands coalesce: a leader keeps at most one tick of
  its term in flight. A group nobody reads stale appends nothing.
- **Cut.** The gateway mints one cut per execution, now − `Profile.Staleness`
  (default 3 s; a session's `vibedb.read_staleness`), shared by every target
  of the statement; a fresher caller cut is kept.
  Staleness below 700 ms is rejected: an active group's closure runs about one
  replication round and apply behind its leader's clock
  (`raftservice.ClosedTimestampApplyAllowance`, 200 ms), and that clock may run
  up to the 500 ms maximum offset ahead of the gateway's.
- **Fallback.** A replica that has not closed the cut, or lags, makes the
  gateway run that target as a linearizable follower read whose barrier also
  carries the stale-read demand, so the next stale read of an idle group is
  served locally. A not-closed error is never returned while a leader exists.
- **Guarantee.** The replica serves its applied state once its closure has
  reached the cut: no write at or below the cut is missing, and the result is
  at least as fresh as the cut, within staleness plus the maximum clock offset.
Newer writes can also appear. For an exact timestamp see
  [as-of reads](as-of-reads.md). The [model](snapshot-history-checker.md)
  shows how independently timed reads can split a transaction.

- **Clock skew.** The closure needs no clock assumption to be safe, but it
  rides the commit clock, which absorbs leader stamps without a maximum-offset
  refusal. A leader whose clock runs ahead raises the closure ahead of real
  time, and replicas then admit cuts up to it; writes stamped by that leader
  can sit above a cut minted before they were acknowledged. The freshness
  bound therefore still assumes every clock stays within the maximum offset;
  no replica refuses a closure for being ahead of its own clock.

A prepared transaction holds its participants' closure below its prepare
timestamp until it applies or aborts; stale reads whose cut is past that hold
take the fallback meanwhile.

`TestClosedTimestampIsHeldBelowEveryPreparedTarget` (`internal/replicatedstate`)
holds the closure below two prepared targets across a tick, a decision and a
reopen, and lifts it on apply-release and abort-release.
`TestClosedTimestampReadsPassTheHistoryChecker` records reads of a
participant's applied state at its closure, across a transaction committed at
another participant's later prepare timestamp, and `internal/histcheck` finds
them consistent; the same reads at the commit clock, which ignores the
prepared hold, are reported `snapshot-inconsistent`. That schedule publishes
nothing above a held closure; a replica that applied a later transaction while
an earlier one stayed prepared serves rows above its closure, and those reads
are not snapshots at it.
`TestRF3ReplicatedClosedTimestampAcrossTickAndLeaderChange`
(`internal/raftservice`) checks over real RF3 transport that replicas close
identically at one index, an idle group closes a demanded cut after one tick,
and a partitioned old leader closes nothing newer than its applied state.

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
- **Planned leadership transfer:** preparing a transfer stops new rounds, and
  the leader admits it only once its own promises have lapsed and it can
  prove, on its own clock, that the target and enough voters to elect it hold
  none either. A voter's promise to an earlier leader predates the first
  message the leader heard from it in this term, pre-vote traffic aside,
  since a pre-vote carries a term its sender has not entered; a promise to
  this leader predates the grant's arrival, or, for a request whose grant
  never arrived, one quarantine after the request left. Each bound is
  extended by one quarantine. A voter that still held a promise would drop the target's
  `MsgTimeoutNow` or its vote request, and the transfer would hold the
  group's proposals without moving leadership. The bound for an unanswered
  request assumes it was delivered within one quarantine; past that, the
  transfer's tick bound ([topology changes](topology-changes.md#leader-transfer))
  ends it. The proof also applies after a roster change has disabled the
  authority: no new promise is granted, but those granted under the old
  roster still refuse election traffic until they lapse.
- **After a transfer that did not happen:** when a prepared transfer is
  canceled before admission while a promise or the proof was holding it back,
  typically because its caller's deadline passed first, the leader starts no
  round until one quarantine after every voter is proven, and at most two
  quarantines after the cancel. Otherwise fresh grants would restart the wait
  for the caller's retry. After an admitted transfer was aborted, the
  leader starts no round for one election timeout: a `MsgTimeoutNow` still
  in flight would start an election that newly granted promises would
  refuse. Reads use `ReadIndex` meanwhile.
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
participant. Execution-pin leases expire on it
([execution pins](exactly-once-writes.md)): a pin read returns the commit
clock at its cut, and pin apply admits a takeover only once the applying
entry's clock reaches the expiry. Each group closes timestamps from its commit
clock (see
[bounded-staleness follower reads](#bounded-staleness-follower-reads)). The default multi-group read takes independent cuts. An explicit
as-of query pins one timestamp across groups.

- **Stamp:** before each append the leader's HLC absorbs the group's commit
  clock without any maximum-offset refusal, so a stamp exceeds the commit clock
  and every earlier stamp from that clock, even when the leader's wall clock is
  behind. Entries are stamped from a dedicated entry clock, not the process
  HLC that admits read cuts and mints `ReadStale` cuts: absorbing a commit
  clock that a skewed leader pushed an hour ahead would otherwise mint cuts
  an hour past physical time. The two time bases stay separate until a
  clock-offset guard refuses such commit clocks.
- **Carrier:** the stamp is a canonical varint prefix ahead of the sealed
  command bytes; command digests and identities are computed on the command
  alone. Raft's empty leader entries and configuration entries carry no stamp;
  a clock tick is a stamp with no command.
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
  `RuntimeStatus.CommitClock` exposes it, and `RuntimeStatus.ClosedTimestamp`
  the closure published with it.

`TestThreeRealHostsCommitClockAcrossLeaderChangeSkewTruncationAndRestart`
(`internal/multiraft`) drives replicated old-term proposals that commit in a
new leader's term, a truncated tail, replacement leaders an hour behind, a
restarted replica, and a final clock tick; at every step each replica's
closed timestamp never regresses and every replica publishes the same commit
clock and closure at the same index. `TestLeaderStampsDecodeExactlyToAssignedStamps` and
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
| Catalog | Monotone generations & applied-index intervals | Routing, route gates, cooldowns |
| Read authority | `CLOCK_BOOTTIME` elapsed clock | Leader read leases only |
| Hybrid Logical Clock | System clock + logical counter; 500 ms maximum offset (`hlc.DefaultMaxOffset`) | Raft entry stamps, per-group commit clocks and transaction commit timestamps, execution-pin lease expiry and request takeover, interactive-transaction MVCC timestamps, closed timestamps, `ReadStale` cuts |
| Wall clock (UTC) | System clock | TLS cert validity, RPC deadlines, retry backoff |

Raft commit order, elections, routing, and catalog fences do not derive from
UTC. A closed timestamp is a function of replicated state and needs no clock
assumption to be safe, but the freshness bound of a `ReadStale` read assumes
clock offsets stay within the HLC maximum offset. CI runs
[`clock-fault-matrix.yml`](../../.github/workflows/clock-fault-matrix.yml) on
Linux to qualify UTC steps (TLS fail-closed), logical pulses, leader isolation,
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
