# Hot-shard splits

[Documentation](../README.md) / [Operations](README.md) / Hot-shard splits

Hot data shards split automatically into three-replica child groups while
traffic continues. There is no manual split or merge command. The Linux
`dev-hot-split.yml` workflow checks one split of a PK-only base relation,
repeated splits of the default table across a restart, and a split, child
split, and restart of an indexed table
([deployment readiness](production-readiness.md) lists the other gates). See
[topology changes](../design/topology-changes.md#hot-shard-splits) for the
cutover pipeline.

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

## Capacity configuration

Pass `-hot-shard-capacity <path>` to the gateway (canonical `vibejson` format
1, ≤1 MiB) specifying `recorder_lanes`, `window_capacity`, `node_capacity`,
`migration_capacity`, `shard_migration_bytes`, `max_receives`, and per-node
overrides (`nodes`).

`vibedb cluster dev` writes a synthetic `hot-shard-capacity.vibejson` (64
units/window → ~58 ops/s trips the 90% threshold) to exercise splits locally;
measure and supply real capacity numbers for realistic workloads.

## Observe splits

- **Controller counters:** Native `{"op":"metrics"}` (or Prometheus `/metrics`)
  exposes `split_passes`, `split_discovered`, `split_triggered`,
  `split_completed`, and `split_faults`.
- **Shard counters:** `split_control_requests`, `split_control_completions`,
  `split_control_faults`.
- **Waiting splits:** a pass that cannot act on a split records a barrier
  instead of an action. `vibedb_split_barriers_total{reason=...}` (Native:
  `split_barriers_<reason>`) counts them, and the gateway logs
  `split controller: operation <id> waits at phase <n>: <reason>: <detail>`.
  The reason is also slot 5 of the operation row's cursor. Reasons:
  `source_leader_unknown` (no source member answered as leader),
  `source_owner_not_leader` (the member holding the split's source progress is
  a follower), `observation_behind_cursor` (no answering member holds the
  progress the row records), `sessions_held` (the source still holds
  exactly-once sessions), `pending_wave` (a retained request wave did not
  settle on replay), `action_unroutable` (a destination of the next action
  has no shard-control route), `source_owner_unreachable` (the source replica
  that holds the split's progress did not answer), and
  `source_transactions_active` (the seal is next and the source holds an open
  distributed transaction). `source_owner_not_leader` clears by itself: every
  pass asks the source leader to hand leadership back to that replica. A waiting split resumes from its row when the
  barrier clears; it never re-runs an earlier phase. A barrier held on every
  pass names what is missing, typically a down source replica or a
  distributed transaction that no request is resolving
  ([split operation cursor](../design/topology-changes.md#split-operation-cursor)).
  A pass that records `source_transactions_active` demands a recovery pass
  over every ledger range
  (`vibedb_txn_recovery_attempts_total{trigger="topology_barrier"}`), which
  drives an abandoned request's transaction to its terminal and clears the
  barrier. A request that names a target a completed split superseded stays
  stuck and keeps its intents (`vibedb_txn_recovery_stuck`), and the split
  waits before its seal until it settles
  ([transaction barriers](../design/topology-changes.md#transaction-barriers)).
- **Success check:** `split_completed` advances while existing keys remain
  readable.

## Limitations

- Automatic only (no manual split, pause, cancel, or cold-shard merge).
- Each child consumes a group slot on 3 nodes. The manifest accepts up to 4,096 groups; the largest checked-in process test, `TestGatewayDevRepeatedSplitsOnDefaultTable`, serves seven.
- The request-ledger group is never split. A single hot key cannot be split:
  it is counted by `vibedb_hot_shard_unsplittable_sources` and
  `vibedb_hot_shard_unsplittable_windows_total` and no action is admitted.
- A base relation with a local index and a remote unique global index is
  process-qualified for one split (`ci.yml` `hot-shard-mutation`); the
  repeated and indexed-table splits above run in `dev-hot-split.yml`, which
  runs on pull requests only
  ([topology changes](../design/topology-changes.md#limitations)).

## Source map

- [autosplit/tracker.go](../../autosplit/tracker.go) · [internal/hotshard/controller.go](../../internal/hotshard/controller.go) · [internal/hotshard/static_capacity.go](../../internal/hotshard/static_capacity.go)
- [internal/topologyscheduler/admission.go](../../internal/topologyscheduler/admission.go) · [dev-hot-split.yml](../../.github/workflows/dev-hot-split.yml)
