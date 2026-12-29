# Hot-shard splits

[Documentation](../README.md) / [Operations](README.md) / Hot-shard splits

Consult this guide when a single key range absorbs most of a cluster's load and you want to determine whether the controller will split it automatically or why an expected split has stalled. Splits require no manual trigger; the controller schedules them on its own.

First inspect how writes are distributed across keys. Splitting redistributes writes that span many keys, whereas updates targeting a single hot key continue to route to one owner regardless of how many ranges or nodes exist. Check `vibedb_hot_shard_unsplittable_sources` and `vibedb_hot_shard_unsplittable_windows_total` before adding capacity:

```sh
curl -s http://127.0.0.1:9461/metrics | grep -E 'hot_shard_unsplittable|split_barriers'
```

```text
vibedb_split_barriers_total{reason="source_leader_unknown"} 0
vibedb_split_barriers_total{reason="source_transactions_active"} 0
vibedb_hot_shard_unsplittable_sources 0
vibedb_hot_shard_unsplittable_windows_total 0
```

A non-zero `unsplittable_sources` value counts ranges whose latest window concentrated load into a single indivisible bucket; adding nodes will not relieve those ranges. For ranges with load spread across many keys, inspect the pressure history, available replica slots, and [cutover barriers](#observe-splits) in that order; the controller schedules eligible splits automatically. See [topology changes](../design/topology-changes.md#hot-shard-splits) for how ownership transfers during a split.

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

Query the controller's native `{"op":"metrics"}` endpoint or scrape [Prometheus](observability.md), comparing two samples collected from the same process.

| Question | Native counters |
| --- | --- |
| Is the controller finding candidates? | `split_passes`, `split_discovered` |
| Did a split start or finish? | `split_triggered`, `split_completed`, `split_faults` |
| Is the shard handling control messages? | `split_control_requests`, `split_control_completions`, `split_control_faults` |

When a split stalls, check `vibedb_split_barriers_total{reason=...}` (or `split_barriers_<reason>` in native metrics) and match the operation ID against log lines of the form `split controller: operation <id> waits at phase <n>: <reason>: <detail>`. Slot 5 of the [operation cursor](../design/topology-changes.md#split-operation-cursor) persists the same reason so work resumes from the saved phase.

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

The `source_transactions_active` barrier triggers recovery across all ledger ranges; watch `vibedb_txn_recovery_attempts_total{trigger="topology_barrier"}`. If `vibedb_txn_recovery_stuck` stays non-zero, the request continues holding its intents and you must [resolve the transaction](../design/topology-changes.md#transaction-barriers) before cutover can finish. Once `split_completed` increments, verify reads for known keys on both sides of the split boundary.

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

- [autosplit/tracker.go](https://github.com/thesyncim/vibedb-cluster/blob/main/autosplit/tracker.go) · [internal/hotshard/controller.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/hotshard/controller.go) · [internal/hotshard/static_capacity.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/hotshard/static_capacity.go)
- [internal/topologyscheduler/admission.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/topologyscheduler/admission.go) · dev-hot-split.yml
