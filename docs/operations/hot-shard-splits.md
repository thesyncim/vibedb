# Hot-shard splits

[Documentation](../README.md) / [Operations](README.md) / Hot-shard splits

Use this page when one range takes most of the load and you want to know
whether the cluster will split it, or why a split you expected has not
finished. Nothing here is run by hand: the controller splits ranges on
its own.

Start by checking the distribution of writes. A split can spread writes
to many keys across new ranges. If a single key accounts for the load,
every update still goes to one owner. Check
`vibedb_hot_shard_unsplittable_sources` and
`vibedb_hot_shard_unsplittable_windows_total` before adding nodes:

```sh
curl -s http://127.0.0.1:9461/metrics | grep -E 'hot_shard_unsplittable|split_barriers'
```

```text
vibedb_split_barriers_total{reason="source_leader_unknown"} 0
vibedb_split_barriers_total{reason="source_transactions_active"} 0
vibedb_hot_shard_unsplittable_sources 0
vibedb_hot_shard_unsplittable_windows_total 0
```

A non-zero `unsplittable_sources` counts ranges whose latest window put the
load in one hot bucket that cannot be divided. Adding nodes will not help
those ranges.

For a range with many active keys, check the pressure history, available
replica slots and [cutover barriers](#observe-splits) in that order.
The controller schedules the work automatically.
[Follow a change of ownership](../design/topology-changes.md#hot-shard-splits).

## Trigger policy

1. Each shard tracks a 7-dimension per-window load vector: write CPU, read CPU,
   scan CPU, I/O, requests, latency debt, and live bytes.
2. The active controller publishes a pressure cut every `hot-shard-interval`
   (default 1 s).
3. A shard triggers a split when its dominant resource is ≥90% of window
   capacity in **6 of the last 8 windows**, its fast and slow pressure
   averages are both ≥90%, the split promises ≥10% benefit, and the shard is
   not in its 8-window cooldown.
4. One split or replica move is admitted per pressure cut; a second hot shard
   keeps its evidence for a later cut.
5. A split that fails puts the shard in a longer cooldown that doubles with
   each failure: 8, 16, 32, 64, then 128 windows.

## Capacity configuration

Pass `-hot-shard-capacity <path>` to the gateway (canonical `vibejson` format
1, ≤1 MiB) specifying `recorder_lanes`, `window_capacity`, `node_capacity`,
`migration_capacity`, `shard_migration_bytes`, `max_receives`, and per-node
overrides (`nodes`).

`vibedb cluster dev` writes a synthetic `hot-shard-capacity.vibejson` (64
units/window → ~58 ops/s trips the 90% threshold) to exercise splits locally;
measure and supply real capacity numbers for realistic workloads.

## Observe splits

Read the controller's native `{"op":"metrics"}` response or scrape
[Prometheus](observability.md). Compare two samples from the same process.

| Question | Native counters |
| --- | --- |
| Is the controller finding candidates? | `split_passes`, `split_discovered` |
| Did a split start or finish? | `split_triggered`, `split_completed`, `split_faults` |
| Is the shard handling control messages? | `split_control_requests`, `split_control_completions`, `split_control_faults` |

If a split waits, inspect `vibedb_split_barriers_total{reason=...}` or
`split_barriers_<reason>`. Match the operation ID with the log entry
`split controller: operation <id> waits at phase <n>: <reason>: <detail>`.
Slot 5 in the [operation cursor](../design/topology-changes.md#split-operation-cursor)
records the same reason. Work resumes at the saved phase.

| Reason | What to check |
| --- | --- |
| `source_leader_unknown` | No source member reported leadership. Check quorum. |
| `source_owner_not_leader` | The replica holding progress is a follower. Each pass requests a leadership transfer back to it. |
| `source_owner_unreachable` | Restore contact with the replica holding progress. |
| `observation_behind_cursor` | No responding member has reached the recorded position. |
| `sessions_held` | The source still holds exactly-once sessions. |
| `pending_wave` | Replay has yet to settle a retained request wave. |
| `action_unroutable` | Check the shard-control route to the next destination. |
| `source_transactions_active` | An open distributed transaction prevents sealing the source. |

The last barrier triggers recovery across all ledger ranges. Watch
`vibedb_txn_recovery_attempts_total{trigger="topology_barrier"}`.
If `vibedb_txn_recovery_stuck` stays positive, the request retains its
intents. [Resolve the transaction](../design/topology-changes.md#transaction-barriers)
before expecting cutover. After `split_completed` advances, read known
keys on both sides of the boundary.

## Limitations

- Automatic only (no manual split, pause, cancel, or cold-shard merge).
- Each child consumes a group slot on 3 nodes. The manifest accepts up to 4,096 groups; the largest checked-in process test, `TestGatewayDevRepeatedSplitsOnDefaultTable`, serves seven.
- This policy applies to data groups. [Ledger splits](../design/exactly-once-writes.md#moving-a-request-ledger-range)
  use a separate scheduler with explicitly enrolled successors.
- A base relation with a local index and a remote unique global index is
  process-qualified for one split (`ci.yml` `hot-shard-mutation`); the
  repeated and indexed-table splits above run in `dev-hot-split.yml`, which
  runs nightly and on pull requests that change the code it covers
  ([topology changes](../design/topology-changes.md#limitations)).

## Source map

- [autosplit/tracker.go](../../autosplit/tracker.go) · [internal/hotshard/controller.go](../../internal/hotshard/controller.go) · [internal/hotshard/static_capacity.go](../../internal/hotshard/static_capacity.go)
- [internal/topologyscheduler/admission.go](../../internal/topologyscheduler/admission.go) · [dev-hot-split.yml](../../.github/workflows/dev-hot-split.yml)
