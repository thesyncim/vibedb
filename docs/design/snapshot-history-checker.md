# Snapshot-read model and history checker

[Documentation](../README.md) / [Design](README.md) / Snapshot-read checker

No snapshot-read feature exists yet. This page covers two things built
ahead of it: an executable model of the intended design and an independent
history checker that the snapshot-read work must pass. The guarantees are
one HLC timestamp `T` per read across groups, refusal instead of a wrong
answer, and linearizable strong reads and writes. The model has two modes,
compared below. Everything here describes the model, not production.

## Status

- `internal/histcheck` checks a client-observed history. It imports only
  the `hlc.Timestamp` value type from the implementation.
- `internal/snapshotmodel` is a deterministic simulation of the intended
  design:
  - unmutated runs pass the checker in every profile
    (`TestModelSweepPassesChecker`, `TestStrictOrderIsExactUnderChaos`);
  - each of its 22 seeded mutations is caught by the check that exists for
    it on fixed seeds (`TestMutationsAreCaught`);
  - a run is deterministic for its seed and round-trips through the
    JSON-lines encoding (`TestModelRunIsDeterministicAndEncodable`).
- On today's code a cross-group `read_batch` can return a fractured read,
  because each group answers from its own cut. The test injects a legal
  delay on one read leg across a durable two-group write, and the checker
  reports `fractured-read`
  (`TestRF3CrossGroupReadBatchFracturesADurableWrite`). The test keeps that
  as the documented current limitation.

The model's *closed timestamp* is `min(CommitClock, MinPreparedTS.Prev())`,
derived from replicated state. It is not the proof-gated kind-3 frame behind
`ReadStale` ([reads and time](reads-and-time.md#bounded-staleness-follower-reads)),
and not the interactive-transaction `ReadCut`.

## What the model guarantees

In both modes:

- **Strong reads and writes are linearizable regardless of clock skew.**
  The huge-skew profile (two seconds of skew, five gateways) holds this.
  A strong read that takes `T` from the gateway clock fails it.
- **Every snapshot read is consistent at its `T` and never fractured.**
- **Real-time timestamp order holds within a scope.** If write A
  completes before write B is invoked and they share a key, a Raft group,
  a session or a gateway, then `ts(A) < ts(B)`.
- **Bounded staleness:** a stale read's `T` is the gateway's physical
  clock minus the bound, raised to the session floor. The check
  `T.WallTime ≥ invoke − bound − MaxSkew` is exact while every clock is
  within `MaxSkew` of true time.

The modes differ for two writes on disjoint groups through different
gateways and sessions:

- **Default mode:** timestamp order may disagree with real time by at most
  the difference of two clocks, `2·MaxSkew`.
- **StrictOrder mode:** timestamp order matches real time for every pair,
  with no assumption on clock offset.

### The causal-reverse anomaly (default mode)

Here is the smallest case (`TestCausalReverseIsExposedByAnAsOfRead`).

1. Write 1 is acknowledged on group `g1`, through a gateway whose clock
   runs fast, at `ts = 58`.
2. Write 2 is then invoked on group `g2`, through another gateway, and
   gets `ts = 52` from a slower leader.
3. A read at `T = 55` sees write 2 and not write 1, although write 1
   finished first.

Every safety check passes: the read is a consistent snapshot at 55, and
both writes and strong reads stay linearizable. The checker records it as
a `causal-reverse` note naming the exposing read, never as a violation. A
reversal larger than `2·MaxSkew` is a violation.

Causal-reverse notes per acknowledged write, logged by
`TestModelSweepPassesChecker` over 200 seeds:

| Profile | Rate | Reversals exposed by a read |
| --- | --- | --- |
| default | 3 of 13,480 (0.022%) | 0 |
| clock-stress (50 ms skew, 40 leader moves) | 75 of 9,318 (0.81%) | 19 |
| huge-skew (2 s skew, 5 gateways) | 244 of 13,588 (1.80%) | 11 |

## History format

One JSON object per line, one line per operation:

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

Every put value is unique per key, so an observed value names its writer.
Absence is ambiguous between the initial state and every delete of the key.
Unknown fields are rejected (`TestJSONLinesRoundTripIsStableAndStrict`).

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

Version order is commit-timestamp order when both writes report a ts, and
real-time order otherwise. A pair ordered by neither is never reported, so
the fractured-read check works on today's reads, which report no `T`.

Untimestamped writes are constrained only by reads. That keeps the check
sound when a system exposes no commit ts, but every such write becomes a
search variable:

- Short model histories with every commit ts removed show no violation,
  and at least 95% are decided within the default budget
  (`TestModelSweepWithoutCommitTimestamps`).
- Full-length runs exhaust the budget and are reported inconclusive. A
  real history recorded today must therefore stay small; the real-history
  test has four operations.
- Histories with every commit ts and every `T` removed, the shape of
  today's reads, pass the remaining checks
  (`TestModelSweepWithoutAnyTimestamps`).

Refused, failed, and unknown reads are never violations. An inconclusive
search is reported on its own and is neither a pass nor a violation.
Witnesses are minimal by deletion. The hand-written cases are in
[histcheck_test.go](../../internal/histcheck/histcheck_test.go).

## Model rules (both modes)

- **Stamp:** a leader stamps an entry at proposal with
  `max(HLC, CommitClock.Next())`, by absorbing the applied `CommitClock` into
  its HLC. This is the clock handoff a new leader needs. Log order is
  first-in-first-out per term. Gateways never stamp.
- **2PC:** participants prepare at their stamp `p`. The commit ts is
  `s = max(p)`, and the first decision recorded in the first participant's
  group wins. A participant leader absorbs `s` before stamping the commit
  entry. A target refuses `s < p`. Abort tombstones the transaction.
- **Recovery:** if a coordinator dies, recovery commits at `max(p)` when every
  participant is prepared or committed, and aborts otherwise.
- **Acknowledgement:** there is no commit wait.
  - A single-key write is acknowledged once applied on its leader.
  - A transaction is acknowledged once its decision is durable and every
    participant has applied it. Acknowledging at the decision alone breaks
    strong-read linearizability under skew (the
    `acknowledge at decision` mutation).
- **Causality:** a gateway keeps the highest timestamp it has observed. A
  session keeps a floor: its own commit timestamps and read `T`s. Every
  request carries the higher of the two, and the leader absorbs it into its
  HLC.
- **Closure and window:** `closed = min(CommitClock, MinPreparedTS.Prev())`. A
  replica keeps a bounded before-image window. Its floor is the highest
  pruned version ts, and is reset to `CommitClock` on snapshot install,
  reopen, and ownership or schema transition.
- **Read at `T`:**
  - Below the floor: refuse with history-unavailable.
  - Above closure: the gateway sends the leader a tick request carrying `T`,
    and the tick entry's stamp exceeds `T`; then the gateway retries. A read
    that cannot close is a named `closure-stall`.
  - Otherwise: answer from current state with every before-image newer than
    `T` undone.
- **Strong read:**
  1. The barrier each group's leader already answers returns its applied
     `CommitClock`. `T` is the maximum of those and of the request's causal
     timestamp.
  2. Every group answers as of `T`, closing it with a tick if needed.

## StrictOrder mode: clock rounds

StrictOrder propagates timestamps instead of waiting out clock error. Its
only clock assumption is a bound `ρ` on the rate drift of each node's
elapsed clock. Rules ([strict.go](../../internal/snapshotmodel/strict.go)):

- **Stamping lease:** a node heartbeats every peer. The acknowledgement
  carries the peer's HLC, which the node absorbs. The node holds a lease
  from that peer until send time + `D` on its own elapsed clock. A node may
  stamp only while it holds leases from a **majority** of nodes, itself
  included. A leader without them holds its proposals.
- **Must-ack set:** a peer counts the node in `M(peer)` from the moment it
  acknowledges a heartbeat until `D·(1+ρ)/(1−ρ)` later on the peer's
  elapsed clock, measured from when it received that heartbeat. By then the
  lease has expired in real time.
- **Forward:** to confirm a timestamp `c`, a node absorbs `c`, pushes it to
  every member of its must-ack set, and confirms once every member still in
  the set has absorbed it.
- **Acknowledge:** a write is acknowledged once durable and once a majority
  of nodes have confirmed its timestamp. The round starts at stamping and
  overlaps replication.
- **Restart and join:**
  - A node coming up starts its HLC from its physical clock, raised to the
    largest stamp in its own durable logs.
  - It has no leases, so it stamps only after a majority has acknowledged
    its heartbeats, each acknowledgement carrying that peer's clock.
  - Peers reset what they knew that node had confirmed.

Why it holds. Write A is acknowledged with a confirming majority `C`. A
later write B is stamped by node X, which holds leases from a majority `S`.
Some node `q` is in both `C` and `S`:

- If X's lease from `q` was granted before `q` confirmed `ts(A)`, then X was
  still in `q`'s must-ack set at that confirmation, so `q` pushed `ts(A)` to
  X and waited.
- Otherwise the lease grant carried `q`'s HLC, which was already
  `≥ ts(A)`.

Either way X's HLC is `≥ ts(A)` before it stamps B. An entry stamped under
a valid lease and committed after the lease expired is safe, because only
the stamp instant matters. The strict-chaos profile isolates leaders that
keep proposing.

Rules this model needed beyond the brief:

- **Majority leases and majority confirmation, with forwarding.** Requiring
  leases from every peer lets one dead node stop all stamping. Requiring
  confirmation only from the stamper's must-ack set lets a node cut off
  from the stamper, but holding a group quorum with the others, stamp below
  an acknowledged write.
- **A must-ack set is evaluated at acknowledgement time, not stamp time,**
  and a lease grant carries the granter's current HLC.
- **A restarted node absorbs only what its own durable logs held before
  catch-up.** Each node here hosts every group. A cluster where a lease
  majority need not hold a replica of every group needs a persisted HLC
  ceiling instead. The model does not cover that.

Results:

- **Exactness:** under strict-chaos, `timestamp-realtime-order` is exact
  for every pair, with zero `causal-reverse` notes, and every other check
  passes (`TestStrictOrderIsExactUnderChaos`). The profile combines:
  - 2 s of skew on nodes and gateways, and five gateways;
  - pair cuts and whole-node isolations;
  - restarts with clock reset and a late joiner;
  - leader transfers, drops and coordinator death.
- **Without propagation:** with gateway and session propagation turned off,
  timestamp order stays exact (`TestStrictOrderHoldsWithoutPropagation`).
- **The baseline fails strict order:** the default-mode model judged by the
  strict rule fails under the same profile
  (`TestNonStrictModelFailsStrictOrder`).

Cost, measured by `TestStrictOrderCost` in model time: 1–6 ms message
delay, 20 seeds, no faults unless stated.

| Case | Latency |
| --- | --- |
| Write acknowledgement, default mode | p50 14 ms, p99 44 ms |
| Write acknowledgement, StrictOrder | p50 24 ms, p99 46 ms |
| Confirmation round, healthy | p50 13 ms, p99 19 ms |
| Confirmation round, one node 20 ms slower | p50 53 ms, p99 59 ms |
| Confirmation round, one node dies | p50 13 ms, max 70 ms (the lease timeout, `D` = 60 ms) |

- **Slow node:** every node that may stamp must learn each timestamp, so
  one slow node slows every acknowledgement.
- **Messages:** confirmation messages per acknowledged write grow with the
  square of the node count: 16, 47 and 94 at 3, 5 and 7 nodes. Lease
  heartbeats are a fixed `2·N·(N−1)` messages per heartbeat interval, not
  per write. The model starts one confirmation round per write and
  coalesces only pushes; it does not batch rounds across writes.

## Mutations

Each mutation's check must fire on every listed seed
(`TestMutationsAreCaught`). `VIBEDB_SNAPSHOT_MODEL_RATES=<n>` reports, per
mutation, the share of `n` seeds caught (`TestMutationCatchRates`). The rates
below are for 200 seeds.

| Mutation | Caught by | Profile | Seeds | Rate |
| --- | --- | --- | --- | --- |
| Commit at min of prepare ts (target guard off) | `snapshot-inconsistent` | default | 1, 2, 3 | 193/200 |
| Closure ignores prepared | `snapshot-inconsistent` | default | 1, 2, 3 | 200/200 |
| Read fresher than `T` below the floor | `snapshot-inconsistent` | default | 1, 2, 3 | 104/200 |
| Floor not reset on snapshot install | `snapshot-inconsistent` | default | 1, 23, 24 | 57/200 |
| Floor not reset on reopen | `snapshot-inconsistent` | reopen-heavy | 1, 2, 3 | 182/200 |
| Floor not reset on transition | `snapshot-inconsistent` | churn | 1, 2, 5 | 113/200 |
| Tick skipped | model `closure-stall` | default | 1, 2, 3 | 200/200 |
| No clock handoff | `snapshot-inconsistent` | handoff-stress | 1, 2, 3 | 92/200 |
| Participant visible early | `fractured-read` | default | 1, 2, 3 | 198/200 |
| Abort applies writes | `unexplained-read` | default | 1, 2, 3 | 200/200 |
| Leader read from follower | `nonlinearizable` | default | 2, 4, 7 | 101/200 |
| Session floor ignored | `read-your-writes`, `session-timestamp-regression` | huge-skew | 1, 2, 3 | 178/200 |
| Gateway does not propagate its observed max | `timestamp-realtime-order` | huge-skew | 2, 7, 9 | 62/200 |
| Stale read at replica closure | `staleness-bound` | default | 1, 2, 3 | 200/200 |
| Strong read takes `T` from the gateway clock | `nonlinearizable` | huge-skew | 1, 2, 3 | 200/200 |
| Strong read uses min of leader clocks | `nonlinearizable` | default | 1, 2, 3 | 189/200 |
| Strong read answers without closing `T` | `snapshot-inconsistent` | default | 1, 2, 3 | 199/200 |
| Acknowledge at decision | `nonlinearizable` | huge-skew | 4, 7, 16 | 16/200 |
| Lease observer drops a holder early | `timestamp-realtime-order` (strict) | lease-adversarial | 1, 11, 19 | 34/200 |
| Lease holder stamps past expiry | `timestamp-realtime-order` (strict) | lease-adversarial | 6, 7, 9 | 117/200 |
| Restarted node skips the handshake | `timestamp-realtime-order` (strict) | rejoin-adversarial | 59, 78, 160 | 5/200 |
| Rejoined node not added to must-ack sets | `timestamp-realtime-order` (strict) | rejoin-adversarial | 19, 38, 46 | 8/200 |

Low rates come from narrow windows:

- **Acknowledge at decision:** a strong read from another gateway must
  reach only a non-coordinator participant in the few milliseconds between
  the acknowledgement and that participant applying the commit.
- **Gateway propagation:** two writes on disjoint groups through one
  gateway, with clocks inverted, must follow each other.
- **Handshake and joiner rules:** a handshake takes one heartbeat round,
  and peers confirm timestamps to every node directly. These two rules only
  matter while a rejoined node is cut off from some peers within one
  heartbeat interval.

The lease profiles turn off gateway and session propagation, so that only
the clock rounds can carry time to an isolated leader.

## One clock outside the bound

Leaders absorb every timestamp they receive, with no maximum-offset
refusal. `TestOneBadClockDragsTimeButBreaksNoCheck` runs node 0 two seconds
ahead of true time over 40 seeds. Its stamps spread to every group.

- **Unaffected:** linearizability, snapshot consistency, atomic visibility
  and the session checks all hold.
- **Clock-dependent guarantees break:**
  - 24 cross-gateway reversals exceed `2·MaxSkew` and fail real-time
    order.
  - Stale reads refused as history-unavailable rise from 156 to 327, because
    before-image floors now lie in the future.
  - 262 stale reads miss a write acknowledged more than `bound + 2·MaxSkew`
    before they began, where the clean run has none. These reads are
    consistent but staler than their bound.

## Limitations

- The model abstracts consensus: a group's log commits in proposal order,
  and a leader change drops in-flight proposals. Node-pair cuts affect the
  clock protocol only. Raft itself is covered by
  [`raftsim`](../../internal/raftsim/doc.go), not here.
- Per-key linearizability does not catch cross-key real-time anomalies of
  multi-key writes. The timestamp checks cover them once commit timestamps
  are exposed.
- The real-history test covers leader `read_batch` legs only. Follower and
  stale read policies, and process tests, do not yet emit histories.

## Source map

- Checker: [internal/histcheck/doc.go](../../internal/histcheck/doc.go), [check.go](../../internal/histcheck/check.go), [consistency.go](../../internal/histcheck/consistency.go), [linearize.go](../../internal/histcheck/linearize.go)
- Model: [internal/snapshotmodel/doc.go](../../internal/snapshotmodel/doc.go), [group.go](../../internal/snapshotmodel/group.go), [client.go](../../internal/snapshotmodel/client.go), [strict.go](../../internal/snapshotmodel/strict.go)
- Tests: [model_test.go](../../internal/snapshotmodel/model_test.go), [strict_test.go](../../internal/snapshotmodel/strict_test.go), [snapshot_history_rf3_test.go](../../internal/raftservice/snapshot_history_rf3_test.go)
