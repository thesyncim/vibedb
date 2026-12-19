# Snapshot-read model and history checker

[Documentation](../README.md) / [Design](README.md) / Snapshot-read checker

A transfer changes two balances from `100, 20` to `70, 50`. A reader
reports `70, 20`. Both values existed, but they never belonged to
the same committed snapshot. This is a **fractured read**.

The history checker starts with client observations. It asks whether
any allowed execution could have produced those values. A simulator
generates repeatable histories and deliberately breaks protocol rules
to check that failures remain detectable.

## Status

The checker and simulator serve different purposes.

| Component | Question it answers |
| --- | --- |
| [History checker](../../internal/histcheck/doc.go) | Does the recorded history violate a property? Its only shared implementation type is `hlc.Timestamp`. |
| [Simulator](../../internal/snapshotmodel/doc.go) | Which rules prevent anomalies under a controlled failure schedule? |
| [RF3 test](../../internal/raftservice/snapshot_history_rf3_test.go) | Can a real `read_batch` without a timestamp split a durable write across two groups? Yes. Delaying one leg can expose the two sides at different times. A read [at one timestamp](as-of-reads.md) does not. |
| [Commit timestamp test](../../internal/raftservice/owner_rf3_commit_timestamp_test.go) | Do two real RF3 groups commit one transaction at one timestamp? `TestTwoRealRF3GroupsCommitTransactionsAtOneTimestamp` records the timestamps and checks the history. |
| [As-of history tests](../../internal/replicatedstate/closed_timestamp_history_test.go) | Do reads from the real before-image window pass? `TestAsOfReadsPassTheHistoryChecker` and `TestClosedTimestampReadsPassTheHistoryChecker` must pass, and `TestAsOfMutationsAreCaught` must trip `snapshot-inconsistent`. |

From the repository root, reproduce the real example and run the
simulator checks.

```sh
GOEXPERIMENT=simd go test ./internal/raftservice -run '^TestRF3CrossGroupReadBatchFracturesADurableWrite$' -count=1 -v
GOEXPERIMENT=simd go test ./internal/snapshotmodel -run '^Test(ModelSweepPassesChecker|MutationsAreCaught|StrictOrderIsExactUnderChaos)$' -count=1 -v
```

A passing first test means the checker **detected** the documented
fracture. The simulator tests expect valid histories to pass and each
seeded defect to trigger the designated check. The sweeps run 200 seeds
per profile. Set `VIBEDB_SNAPSHOT_MODEL_SEEDS=<n>` for a longer run.
`TestModelRunIsDeterministicAndEncodable`, which these commands do not
run, checks that one seed replays to identical JSON Lines.

## What the model guarantees

The two modes below are simulator settings. For deployed read guarantees
see [ordinary reads](reads-and-time.md) and [historical SQL](as-of-reads.md).

Both modes require strong operations to be linearizable even under
clock skew. Every snapshot must match one state at its timestamp `T`.
When write A finishes before write B starts, A must have an earlier
timestamp if they share a key, group, session or gateway.

A simulated stale read takes the gateway clock minus the requested
bound, raised to the session floor. With clocks inside `MaxSkew`,
the necessary freshness test is
`T.WallTime ≥ invoke − bound − MaxSkew`.

The modes differ for writes that share none of the four scopes.
Default mode allows their timestamps to reverse by up to
`2 × MaxSkew`. StrictOrder requires real-time ordering for every pair
regardless of clock offset.

### The causal-reverse anomaly (default mode)

Here is the smallest case (`TestCausalReverseIsExposedByAnAsOfRead`).

1. Write 1 is acknowledged on group `g1`, through a gateway whose clock
   runs fast, at `ts = 58`.
2. Write 2 is then invoked on group `g2`, through another gateway, and
   gets `ts = 52` from a slower leader.
3. A read at `T = 55` sees write 2 and not write 1, although write 1
   finished first.

The snapshot at 55 is internally consistent. The checker records a
`causal-reverse` note identifying the read that exposed it. Two clocks
can err in opposite directions, so only a reversal larger than twice
the skew limit violates the default cross-scope rule.

See `TestHugeSkewProducesCausalReversals`. The profile sweep records
the total reversals, the count exposed by reads and the largest gap.

## History format

Record one operation per line. In this example write 7 sets `a` and
deletes `b`. Read 8 reports the complete effect of that write.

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

### Interpreting a result

Start with the reduced witness. The checker removes operations until
no single deletion preserves that violation. Failed, refused and
unknown reads cannot establish a violation. If the search budget runs
out, the result is **inconclusive**. Reduce the trace or supply more
timestamps before drawing a conclusion.

For two timestamped writes, version order follows their commit times.
Otherwise the checker uses real-time order where possible. If neither
orders the pair it cannot infer a fracture from that pair alone.
Absent commit timestamps also enlarge the snapshot search because
each write becomes a variable constrained by observations.

In `TestModelSweepWithoutCommitTimestamps` the default budget decides
at least 95% of short traces. Full-length traces exhaust it. The RF3
example needs only four operations. `TestModelSweepWithoutAnyTimestamps`
shows which checks still run with both write and read timestamps
removed. See the [handwritten cases](../../internal/histcheck/histcheck_test.go).

## Model rules (both modes)

### Ordering writes

1. A session remembers its highest commit and read timestamps. The
   gateway remembers the largest timestamp it has observed. The
   request carries the greater value to the leader.
2. The leader absorbs that value and its group's commit clock into its
   HLC. It stamps proposals at or above `CommitClock.Next()` and keeps
   their order within a term.
3. In two-phase commit each participant prepares at its stamp `p`.
   The decision uses `s = max(p)`. The first recorded decision at the
   first participant wins. A leader absorbs `s` before stamping the
   commit entry. A participant rejects `s < p`.
4. If the coordinator dies before deciding, recovery commits only
   when every participant prepared or committed. Otherwise it aborts
   and records a tombstone.
5. The leader acknowledges a single-key write after apply. For a
   transaction it waits for the durable decision and every participant's
   apply. A reply at decision time alone can violate linearizability.

### Serving reads

A strong read collects the applied commit clock from each leader
barrier. It chooses the maximum of those clocks and the request's
causal timestamp as `T`. It then asks each group for the state at `T`.

A replica closes time at the earlier of its commit clock and the tick
immediately before the oldest unresolved prepare. It retains old row
values in a bounded window. The highest discarded version sets its
floor. Installing a snapshot, reopening, or changing ownership or schema
resets that floor to the commit clock.

| Requested time | Model response |
| --- | --- |
| Below the floor | Refuse with history unavailable. |
| Above closure | Request a leader tick beyond `T` and retry. A persistent failure is a `closure-stall`. |
| Within both bounds | Undo all changes newer than `T` and return the resulting rows. |

## StrictOrder mode: clock rounds

How can two disconnected groups order writes if their clocks disagree?
In [StrictOrder](../../internal/snapshotmodel/strict.go), a writer must
propagate its timestamp before acknowledging success. Nodes can issue
timestamps only while holding enough current grants. This requires
a bound `ρ` on elapsed-clock rate drift.

### One round

1. Each node sends heartbeats to its peers and absorbs their HLCs
   from the replies. A grant lasts `D` from send time on the sender's
   clock. Stamping requires a majority of grants, counting self.
2. A peer granting a lease adds the holder to its **must-ack set**.
   It keeps the holder for `D × (1+ρ)/(1−ρ)` after receipt on the
   peer's clock. This covers the slowest permitted holder clock.
3. To confirm timestamp `c`, a node absorbs it, raises its durable
   clock ceiling if necessary and forwards `c` to every current
   holder. Confirmation waits for every holder still in the set to
   absorb `c`. The set is evaluated at acknowledgment.
4. Replication and confirmation overlap. A write completes only when
   durable and confirmed by a majority. An entry stamped during a
   valid grant can safely commit after that grant expires.

### Why the majorities matter

Suppose write A completed before node X stamps B. The majority that
confirmed A must share at least one peer with the majority granting
X permission to stamp.

- If that peer granted X a lease first, X was in its must-ack set
  when it confirmed A. X had to learn A's timestamp.
- If the grant came later, the reply already carried a clock at
  least as high as A's timestamp.

Either way X must stamp B later than A. Requiring every peer to
grant would stop progress after a single death. Confirming only
through the writer's own holders could miss an isolated leader.

### Restart safety

A restart loses the must-ack set. The restarting peer waits out the
observer interval before confirming any timestamp. It starts its HLC
at the maximum of physical time, durable log stamps and its saved
ceiling. It must reacquire grants from a majority before stamping.
Peers forget prior confirmations by the restarted node.

The ceiling covers timestamps confirmed before the local replica
applied them. The model advances it in durable steps. Rejoin seed
1831 demonstrates the bug without it. A fast restart without quarantine
can likewise let a peer confirm while a forgotten holder still stamps
earlier values.

### Results and cost

`TestStrictOrderIsExactUnderChaos` combines two seconds of clock skew,
five gateways, pair partitions, node isolation, restarts, a late
member, transfer, message loss and coordinator death. It reports no
reversals. The property also holds without gateway and session time
propagation in `TestStrictOrderHoldsWithoutPropagation`. The default
protocol fails this stronger rule in `TestNonStrictModelFailsStrictOrder`.

`TestStrictOrderCost` measures simulated time and messages. Median
acknowledgment latency rises. After a node dies the longest confirmation
stays within four lease durations. A slow node still eligible to stamp
can slow every acknowledgment. Heartbeats cost `2 × N × (N−1)`
messages per interval. Confirmation traffic grows quadratically with
node count because the model runs one round per write.

## Mutations

Each mutation's check must fire on every listed seed
(`TestMutationsAreCaught`). `VIBEDB_SNAPSHOT_MODEL_RATES=<n>` reports, per
mutation, the share of `n` seeds caught and the first catching seeds
(`TestMutationCatchRates`); the seeds below come from it.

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

A mutation caught on few seeds needs a narrow window, for example:

- **Acknowledge at decision:** a strong read from another gateway must
  reach only a non-coordinator participant between the acknowledgement and
  that participant applying the commit.
- **Handshake and joiner rules:** a handshake takes one heartbeat round,
  and peers also confirm timestamps to every node directly. These rules
  only matter while a rejoined node is cut off from some peers within one
  heartbeat interval.

The lease profiles turn off gateway and session propagation, so that only
the clock rounds can carry time to an isolated leader.

## One clock outside the bound

Leaders absorb every timestamp they receive, with no maximum-offset
refusal. `TestOneBadClockDragsTimeButBreaksNoCheck` runs node 0 two seconds
ahead of true time, and its stamps spread to every group.

- **Unaffected:** linearizability, snapshot consistency, atomic visibility
  and the session checks all hold.
- **Real-time order:** the only failures are cross-scope reversals beyond
  `2·MaxSkew`.
- **Staleness bound:** the `staleness-bound` check may fire. It is promised
  only while every clock is within `MaxSkew`.
- **Stale reads:** more of them refuse as history-unavailable, because
  before-image floors now lie in the future. Some miss writes acknowledged
  more than `bound + 2·MaxSkew` before they began; those reads are
  consistent but staler than their bound.

## Limitations

- The model abstracts consensus: a group's log commits in proposal order,
  and a leader change drops in-flight proposals. Node-pair cuts affect the
  clock protocol only. Raft itself is covered by
  [`raftsim`](../../internal/raftsim/doc.go), not here.
- Per-key linearizability does not catch cross-key real-time anomalies of
  multi-key writes. The timestamp checks cover them when the history
  carries commit timestamps, as the commit timestamp test above does.
- Three real-engine tests feed the checker: leader `read_batch` legs, the
  commit timestamps of two RF3 groups, and reads from the before-image
  window. Follower and stale read policies, and process tests, do not yet
  emit histories.
- StrictOrder counts majorities over a fixed, known node set. The "late
  joiner" is a configured member that starts late, not a membership change.
  Adding or removing nodes changes what a majority is; every node must
  agree on it, which needs a cluster-wide authority such as a replicated
  membership change. The model does not cover that.

## Source map

- Checker: [internal/histcheck/doc.go](../../internal/histcheck/doc.go), [check.go](../../internal/histcheck/check.go), [consistency.go](../../internal/histcheck/consistency.go), [linearize.go](../../internal/histcheck/linearize.go)
- Model: [internal/snapshotmodel/doc.go](../../internal/snapshotmodel/doc.go), [group.go](../../internal/snapshotmodel/group.go), [client.go](../../internal/snapshotmodel/client.go), [strict.go](../../internal/snapshotmodel/strict.go)
- Tests: [model_test.go](../../internal/snapshotmodel/model_test.go), [strict_test.go](../../internal/snapshotmodel/strict_test.go), [snapshot_history_rf3_test.go](../../internal/raftservice/snapshot_history_rf3_test.go)
