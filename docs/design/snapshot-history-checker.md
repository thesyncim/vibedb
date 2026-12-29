# Snapshot-read model and history checker

[Documentation](../README.md) / [Design](README.md) / Snapshot-read checker

When a multi-key write moves two balances from `(100, 20)` to `(70, 50)`, a
concurrent read observing `(70, 20)` witnesses individually committed values that
never coexisted in a single snapshot—a **fractured read**. The history checker
decides whether a trace of client observations admits any valid execution,
while the paired simulator generates deterministic histories and injects
deliberate protocol faults to verify that each anomaly remains detectable.

## Status

| Component | Role |
| --- | --- |
| [History checker](https://github.com/thesyncim/vibekit/blob/v0.5.0/histcheck/doc.go) | Tests whether a recorded history satisfies each consistency property using its self-contained `histcheck.Timestamp`. |
| [Simulator](../../internal/snapshotmodel/doc_impl_test.go) | Identifies which protocol rules prevent anomalies under controlled failure schedules. |
| [RF3 test](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftservice/snapshot_history_rf3_test.go) | Confirms that an untimestamped `read_batch` can fracture a durable write across two groups when one leg is delayed, whereas a read [at one timestamp](as-of-reads.md) does not. |
| [Commit timestamp test](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftservice/owner_rf3_commit_timestamp_test.go) | `TestTwoRealRF3GroupsCommitTransactionsAtOneTimestamp` checks that two real RF3 groups commit a shared transaction at one timestamp and verifies the resulting history. |
| [As-of history tests](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/closed_timestamp_history_test.go) | `TestAsOfReadsPassTheHistoryChecker` and `TestClosedTimestampReadsPassTheHistoryChecker` must pass against the real before-image window, and `TestAsOfMutationsAreCaught` must trigger `snapshot-inconsistent`. |

Run the RF3 reproduction and simulator suites from the repository root:

```sh
GOEXPERIMENT=simd go test ./internal/raftservice -run '^TestRF3CrossGroupReadBatchFracturesADurableWrite$' -count=1 -v
GOEXPERIMENT=simd go test ./internal/snapshotmodel -run '^Test(ModelSweepPassesChecker|MutationsAreCaught|StrictOrderIsExactUnderChaos)$' -count=1 -v
```

A passing first command confirms that the checker **detected** the expected
fracture; the simulator tests require valid histories to pass and each seeded
mutation to trip its designated check. Sweeps run 200 seeds per profile
(override via `VIBEDB_SNAPSHOT_MODEL_SEEDS=<n>`).
`TestModelRunIsDeterministicAndEncodable`, outside those commands, verifies
that a given seed replays to identical JSON Lines.

## What the model guarantees

The two modes below are simulator configurations; deployed guarantees are
documented in [reads and time](reads-and-time.md) and
[historical SQL](as-of-reads.md).

Both modes require strong operations to be linearizable under clock skew,
every snapshot to match the state at its timestamp `T`, and any write `A`
finishing before write `B` begins to receive a smaller timestamp whenever they
share a key, group, session, or gateway. Simulated stale reads compute `T` as
the gateway clock minus the requested staleness bound (raised to the session
floor); with clocks inside `MaxSkew`, freshness requires
`T.WallTime ≥ invoke − bound − MaxSkew`.

The modes diverge for writes sharing none of those four scopes: default mode
permits timestamps to reverse by up to `2 × MaxSkew`, whereas `StrictOrder`
enforces real-time order across all pairs regardless of clock offset.

### The causal-reverse anomaly (default mode)

`TestCausalReverseIsExposedByAnAsOfRead` exhibits the minimal case:

1. Write 1 is acknowledged on group `g1` through a fast-clock gateway at
   `ts = 58`.
2. Write 2 is subsequently invoked on group `g2` through another gateway and
   receives `ts = 52` from a slower leader.
3. A read at `T = 55` observes write 2 without write 1 even though write 1
   completed first.

Although the snapshot at 55 is internally consistent, the checker records a
`causal-reverse` note identifying the exposing read. Because two clocks may err
in opposite directions, only a reversal exceeding `2 × MaxSkew` violates the
default cross-scope rule. `TestHugeSkewProducesCausalReversals` and the profile
sweep track total reversals, exposed reversals, and the largest observed gap.

## History format

Traces store one JSON object per line. Below, write 7 sets `a` and deletes `b`,
and read 8 observes both effects together:

```json
{"id":7,"session":"c1","kind":"write","invoke_ns":10,"complete_ns":20,"outcome":"ok","ts":{"wall_ns":15,"logical":0},"writes":[{"key":"a","value":"v7"},{"key":"b","delete":true}],"gateway":"gw1","groups":["g1","g2"]}
{"id":8,"kind":"strong_read","invoke_ns":30,"complete_ns":40,"outcome":"ok","ts":{"wall_ns":25,"logical":3},"reads":[{"key":"a","value":"v7"},{"key":"b","absent":true}]}
```

| Field | Meaning |
| --- | --- |
| `kind` | `write` (one key or many, atomic), `leader_read` (one key, linearizable), `strong_read` (keys at `T`, linearizable), `snapshot_read` (keys at `T`, or a per-group-cut read with no `T`), `stale_read` (keys at `T` with `staleness_ns`) |
| `invoke_ns`, `complete_ns` | Real-time instants on the recorder's clock; `complete_ns` is omitted only when the outcome is `unknown` |
| `outcome` | `ok`, `fail` (definitely not applied), `unknown`, `refused` (for example history-unavailable) |
| `ts` | Commit timestamp of an `ok` write, or the read's `T`; optional |
| `session`, `gateway`, `groups` | Optional. A session's completed operations never overlap; `groups` are the Raft groups a write touched |

Put values are unique per key so every observed value identifies its writer,
while absence stays ambiguous across the initial state and every delete of that
key. Unknown fields are rejected (`TestJSONLinesRoundTripIsStableAndStrict`).

## Checks

| Check | Property | Status | Cost |
| --- | --- | --- | --- |
| `unexplained-read` | A value was put by a write that may have committed | Exact | O(observations) |
| `fractured-read` | A multi-key read sees all of a write's keys it read, or none | Sound; exact relative to the known version order | O(reads × keys² × deletes) |
| `snapshot-inconsistent` | Every read at `T` equals the state of exactly the committed writes with ts ≤ `T`, under one resolution of unknown-outcome writes for the whole history | Exact when every write reports its ts; otherwise exact up to `SearchBudget`, then inconclusive | O(observations × log writes); search is exponential in ambiguous observations |
| `timestamp-realtime-order` | Within a shared key, group, session or gateway, a write that completed first has the smaller ts; other reversals are `causal-reverse` notes up to `2·MaxSkew`, violations beyond; every reversal is a violation with `StrictRealTime` | Exact | O(n log n + n × scopes) |
| `nonlinearizable` | Writes, leader reads and strong reads linearize per key (Wing-Gong search with memoization) | Sound, incomplete across keys; capped by `SearchBudget` | Exponential in per-key concurrency |
| `session-timestamp-regression`, `read-your-writes` | A session's `T` never goes back, and is at least its own earlier commit ts | Exact | O(n log n) |
| `staleness-bound` | `T.WallTime ≥ invoke − bound − MaxSkew` | Exact under the skew bound | O(n) |

### Interpreting a result

Begin with the reduced witness, produced by deleting operations until no
single further deletion preserves the violation. Failed, refused, and unknown
reads cannot prove a violation, and exhausting the search budget yields
**inconclusive** (reduce the trace or supply more timestamps before drawing
conclusions).

For two timestamped writes, version order follows commit timestamps; otherwise
the checker falls back to real-time order where available, and skips pairs
ordered by neither. Missing commit timestamps also expand the snapshot search
because every write becomes a variable constrained by observations. In
`TestModelSweepWithoutCommitTimestamps`, the default budget decides at least
95% of short traces while exhausting full-length traces; the RF3 reproduction
needs only four operations. `TestModelSweepWithoutAnyTimestamps` shows which
checks still operate with both write and read timestamps stripped. See also the
[handwritten cases](https://github.com/thesyncim/vibekit/blob/v0.5.0/histcheck/histcheck_test.go).

## Model rules (both modes)

### Ordering writes

1. Sessions retain their highest commit and read timestamps, gateways retain
   their highest observed timestamp, and each request carries the maximum to
   the leader.
2. The leader absorbs that timestamp and its group's commit clock into its HLC,
   stamping proposals at or above `CommitClock.Next()` in order within a term.
3. In two-phase commit, each participant prepares at its stamp `p` and the
   decision picks `s = max(p)`. The first recorded decision at the first
   participant wins; leaders absorb `s` before stamping commit entries, and
   participants reject `s < p`.
4. If the coordinator dies before deciding, recovery commits only when every
   participant has prepared or committed, otherwise aborting and recording a
   tombstone.
5. Single-key writes are acknowledged after apply, and transactions wait for
   the durable decision and every participant's apply (acknowledging at
   decision time alone can violate linearizability).

### Serving reads

A strong read gathers the applied commit clock from each leader barrier, picks
`T` as the maximum of those clocks and the request's causal timestamp, and
queries every group at `T`. Each replica closes time at the earlier of its
commit clock and the tick before its oldest unresolved prepare, retaining old
values in a bounded window whose highest discarded version sets the floor.
Snapshot installation, reopen, and ownership or schema transitions reset the
floor to the commit clock.

| Requested time | Model response |
| --- | --- |
| Below the floor | Refuse with history unavailable. |
| Above closure | Request a leader tick beyond `T` and retry. A persistent failure is a `closure-stall`. |
| Within both bounds | Undo all changes newer than `T` and return the resulting rows. |

## StrictOrder mode: clock rounds

In [StrictOrder](../../internal/snapshotmodel/strict_impl_test.go), disconnected groups
order writes despite clock skew by forcing writers to propagate timestamps
before acknowledging success. Nodes may issue timestamps only while holding
enough valid grants under an assumed bound `ρ` on elapsed-clock rate drift.

### One round

1. Each node heartbeats its peers and absorbs their HLCs from replies; grants
   last `D` from send time on the sender's clock, and stamping requires a
   majority of grants including self.
2. A granting peer adds the holder to its **must-ack set** and retains it for
   `D × (1+ρ)/(1−ρ)` after receipt on the peer's clock, covering the slowest
   permitted holder clock.
3. To confirm timestamp `c`, a node absorbs `c`, raises its durable clock
   ceiling if needed, and forwards `c` to every current holder; confirmation
   blocks until every holder still in the set (evaluated at acknowledgment)
   absorbs `c`.
4. Replication and confirmation overlap; a write completes once durable and
   confirmed by a majority, and entries stamped under a valid grant remain safe
   to commit after that grant expires.

### Why the majorities matter

If write `A` completed before node `X` stamped write `B`, the majority that
confirmed `A` intersects the majority that granted `X` permission to stamp in
at least one peer. If that peer granted `X`'s lease first, `X` belonged to its
must-ack set when `A` was confirmed and therefore learned `A`'s timestamp; if
the grant occurred later, the grant reply already carried a clock at least as
high as `A`'s timestamp. In either case `X` must stamp `B` strictly after `A`.
Requiring grants from every peer would stall on a single node failure, while
confirming only through the writer's own holders could miss an isolated leader.

### Restart safety

Restart discards the in-memory must-ack set, so a restarting peer waits out the
observer interval before confirming timestamps, initializes its HLC to the
maximum of physical time, durable log stamps, and its saved ceiling, reacquires
grants from a majority before stamping, and drops prior confirmations by the
restarted node on peers. The durable ceiling covers timestamps confirmed before
local apply and advances in durable steps (rejoin seed 1831 isolates the bug
when it is omitted). Fast restart without quarantine likewise lets a peer
confirm while a forgotten holder keeps stamping earlier values.

### Results and cost

`TestStrictOrderIsExactUnderChaos` combines two seconds of clock skew, five
gateways, pair partitions, node isolation, restarts, a late member, transfer,
message loss, and coordinator death without producing any reversal; the
property holds even with gateway and session propagation disabled
(`TestStrictOrderHoldsWithoutPropagation`), whereas the default protocol fails
it (`TestNonStrictModelFailsStrictOrder`).

`TestStrictOrderCost` measures simulated latency and message counts: median
acknowledgment latency increases, post-failure confirmation stays within four
lease durations, and a slow node still permitted to stamp can delay every
acknowledgment. Heartbeats cost `2 × N × (N−1)` messages per interval, and
confirmation traffic grows quadratically with node count because each write
runs a round.

## Mutations

Each mutation's check must fire on every listed seed (`TestMutationsAreCaught`).
`VIBEDB_SNAPSHOT_MODEL_RATES=<n>` reports each mutation's catch rate and first
catching seeds (`TestMutationCatchRates`), which produced the seeds below:

| Mutation | Caught by | Profile | Seeds |
| --- | --- | --- | --- |
| Commit at min of prepare ts (target guard off) | `snapshot-inconsistent` | default | 1, 2, 3 |
| Closure ignores prepared | `snapshot-inconsistent` | default | 1, 2, 3 |
| Read fresher than `T` below the floor | `snapshot-inconsistent` | default | 1, 2, 3 |
| Floor not reset on snapshot install | `snapshot-inconsistent` | default | 1, 23, 24 |
| Floor not reset on reopen | `snapshot-inconsistent` | reopen-heavy | 1, 2, 3 |
| Floor not reset on transition | `snapshot-inconsistent` | churn | 1, 2, 5 |
| Tick skipped | model `closure-stall` | default | 1, 2, 3 |
| No clock handoff | `snapshot-inconsistent` | handoff-stress | 1, 2, 3 |
| Participant visible early | `fractured-read` | default | 1, 2, 3 |
| Abort applies writes | `unexplained-read` | default | 1, 2, 3 |
| Leader read from follower | `nonlinearizable` | default | 2, 4, 7 |
| Session floor ignored | `read-your-writes`, `session-timestamp-regression` | huge-skew | 1, 2, 3 |
| Gateway does not propagate its observed max | `timestamp-realtime-order` | huge-skew | 2, 7, 9 |
| Stale read at replica closure | `staleness-bound` | default | 1, 2, 3 |
| Strong read takes `T` from the gateway clock | `nonlinearizable` | huge-skew | 1, 2, 3 |
| Strong read uses min of leader clocks | `nonlinearizable` | default | 2, 3, 4 |
| Strong read answers without closing `T` | `snapshot-inconsistent` | default | 1, 2, 3 |
| Acknowledge at decision | `nonlinearizable` | huge-skew | 4, 7, 16 |
| Lease observer drops a holder early | `timestamp-realtime-order` (strict) | lease-adversarial | 1, 11, 19 |
| Lease holder stamps past expiry | `timestamp-realtime-order` (strict) | lease-adversarial | 6, 7, 9 |
| Restarted node skips the handshake | `timestamp-realtime-order` (strict) | rejoin-adversarial | 74, 107, 114 |
| Rejoined node not added to must-ack sets | `timestamp-realtime-order` (strict) | rejoin-adversarial | 17, 46, 86 |
| Restarted peer confirms during its quarantine | `timestamp-realtime-order` (strict) | fast-restart | 28 |
| Acknowledge on the stamper's must-ack set only | `timestamp-realtime-order` (strict) | pinned-cut | 1, 3, 13 |
| Stamp only with leases from every peer | model `closure-stall` | dead-node | 1, 2, 3 |
| Restart without the persisted ceiling | `timestamp-realtime-order` (strict) | rejoin-adversarial | 1831 |

Mutations with low catch rates require narrow interleavings:

- **Acknowledge at decision** triggers only when a strong read from another
  gateway reaches a non-coordinator participant between acknowledgment and
  commit apply.
- **Handshake and joiner rules** matter only while a rejoined node is
  partitioned from some peers within one heartbeat interval, since handshakes
  take one heartbeat round and peers also confirm timestamps directly.

Lease profiles disable gateway and session propagation so that only clock
rounds can deliver time to an isolated leader.

## One clock outside the bound

Leaders absorb every received timestamp without a maximum-offset check. In
`TestOneBadClockDragsTimeButBreaksNoCheck`, node 0 runs two seconds ahead of
true time and drags every group forward:

- Linearizability, snapshot consistency, atomic visibility, and session checks
  all remain intact.
- Real-time ordering fails only for cross-scope reversals beyond `2·MaxSkew`.
- `staleness-bound` may fire, since it holds only while clocks stay inside
  `MaxSkew`.
- More stale reads fail as history-unavailable because before-image floors are
  pushed into the future, and some miss writes acknowledged more than
  `bound + 2·MaxSkew` earlier (remaining consistent, though staler than their
  bound).

## Limitations

- Consensus is abstracted: logs commit in proposal order, leader changes drop
  in-flight proposals, and node-pair cuts affect only the clock protocol
  (Raft itself is exercised by [`raftsim`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftsim/doc.go)).
- Per-key linearizability cannot catch cross-key real-time anomalies of
  multi-key writes; timestamp checks cover those when histories carry commit
  timestamps, as in the commit timestamp test above.
- Three real-engine tests feed the checker (leader `read_batch` legs, two RF3
  groups' commit timestamps, and before-image window reads); follower and
  stale read policies and process tests do not yet emit histories.
- `StrictOrder` counts majorities over a fixed node set (the "late joiner" is
  a configured member starting late rather than a membership change). Changing
  majority size dynamically requires a cluster-wide authority such as a
  replicated membership change, which the model does not model.

## Source map

- Checker: [vibekit/histcheck/doc.go](https://github.com/thesyncim/vibekit/blob/v0.5.0/histcheck/doc.go), [check.go](https://github.com/thesyncim/vibekit/blob/v0.5.0/histcheck/check.go), [consistency.go](https://github.com/thesyncim/vibekit/blob/v0.5.0/histcheck/consistency.go), [linearize.go](https://github.com/thesyncim/vibekit/blob/v0.5.0/histcheck/linearize.go)
- Model: [internal/snapshotmodel/doc_impl_test.go](../../internal/snapshotmodel/doc_impl_test.go), [group.go](../../internal/snapshotmodel/group_impl_test.go), [client.go](../../internal/snapshotmodel/client_impl_test.go), [strict.go](../../internal/snapshotmodel/strict_impl_test.go)
- Tests: [model_test.go](../../internal/snapshotmodel/model_test.go), [strict_test.go](../../internal/snapshotmodel/strict_test.go), [snapshot_history_rf3_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftservice/snapshot_history_rf3_test.go)
