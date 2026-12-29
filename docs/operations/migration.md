# Online replica migration

[Documentation](../README.md) / [Operations](README.md) / Replica migration

Use this guide when a [rebalance](scaling.md) or [split](hot-shard-splits.md) progresses slowly and you need to determine whether the node's migration budget is intentionally pacing the transfer or a barrier is blocking it. Inspect progress at both source and destination: each node shares a single migration budget across all hosted groups alongside foreground client traffic, so launching a second move can throttle the first.

1. Record the operation ID along with the source and destination nodes.
2. Sample the [budget counters](#observability-and-timeouts) twice, checking for a process restart before subtracting cumulative values.
3. If throttling counters climbed, compare the [pressure signals](#foreground-pressure-feedback) against their thresholds; otherwise inspect the [operation blockers](scaling.md#read-blockers).

## Node budget defaults

The optional `migration_budget` object can be specified on each entry of `groups` in the `prepare-node-rf3` manifest. It is fixed at node preparation, and every group hosted on the same node must carry identical values. Omit it to use the defaults below:

| Class | Sustained rate | Burst |
| --- | ---: | ---: |
| `cpu` (serialization/hashing proxy) | 64 MiB/s | 4 MiB |
| `disk_read` / `disk_write` | 64 MiB/s each | 4 MiB |
| `network_send` / `network_receive` | 32 MiB/s each | 2 MiB |
| `max_active` (concurrent heavy phases) | 2 (range 1–256) | — |
| Transient chunk workspaces | 16 MiB total, not configurable | — |

Each rate class requires both non-zero fields: `bytes_per_second` (at most 1 TiB/s) and `burst_bytes` (at most 1 GiB). The JSON fragment below spells out the default configuration:

```json
"migration_budget": {
  "max_active": 2,
  "cpu": {"bytes_per_second": 67108864, "burst_bytes": 4194304},
  "disk_read": {"bytes_per_second": 67108864, "burst_bytes": 4194304},
  "disk_write": {"bytes_per_second": 67108864, "burst_bytes": 4194304},
  "network_send": {"bytes_per_second": 33554432, "burst_bytes": 2097152},
  "network_receive": {"bytes_per_second": 33554432, "burst_bytes": 2097152}
}
```

Operations larger than `burst_bytes` are segmented so no caller issues an
unbounded I/O. Receivers do not hold active permits while waiting on peer
sockets, avoiding cross-node permit deadlocks.

## Foreground pressure feedback

On shared node-log nodes, a 250 ms sampler scales effective migration rates
automatically without holding foreground locks:

| Signal | High (halve rate to ≥12.5% floor) | Severe (2 consecutive → pause new phases) |
| --- | --- | --- |
| Node-log queue occupancy | ≥75% | ≥90% |
| Ready-queue wait, averaged over the window | ≥25 ms | ≥100 ms |
| Backpressure submissions | Any | Any |
| Go scheduler latency p99 | ≥5 ms | Never pauses (throttles only) |

A window counts as quiet when queue occupancy is at most 25%, no submissions experienced backpressure, scheduler latency stays below 5 ms, and the average ready-queue wait is under 25 ms. Three consecutive quiet windows restore 12.5% of the base rate and resume paused work; any window that is neither high nor quiet resets the streak. Disk and memory usage do not feed this controller; it inspects only the four signals listed above.

## Observability and timeouts

Query the operation using the profile and ID from the original move:

```sh
vibedb cluster status --profile "${profile:?}" --operation "${operation:?}" --json
```

Inspect `budget.throttled_calls`, `throttled_bytes`, `peak_active`, and `max_active`. The `budget` object is emitted only with `--json` and is omitted until the operation reports budget status; text output prints `throttled_calls=` and `throttled_bytes=` on a `node=` line only when non-zero. Embedded callers can read the same counters via `Budget.Metrics()`.

| What two samples show | Meaning |
| --- | --- |
| `throttled_bytes` rose | The budget is pacing the transfer. Check the pressure signals, or raise the budget at the next node preparation. |
| `peak_active` equals `max_active` | Heavy phases are queueing for a slot. Another move on the node is competing. |
| Neither changed | The budget is not the limit. Read the [operation blockers](scaling.md#read-blockers). |

Allow at least `shard_bytes / effective_rate` for data transfer alone: at 16 MiB/s, an 8 GiB shard takes roughly 512 seconds before accounting for coordination or retries. If `--wait` expires, only the client wait ends; reconnect using the same operation ID so the transfer resumes from its last durable offset.

## Limitations

- Budget values are fixed at node preparation; pressure thresholds are fixed in
  code.
- Dynamic pressure sampling applies only to shared node-log nodes (per-group
  WAL processes use static rates).
- `CPU` is a byte-work proxy, not an OS cgroup CPU quota.

## Source map

- [internal/migrationbudget/budget.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/migrationbudget/budget.go) · [pressure.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/migrationbudget/pressure.go)
- [cmd/vibedb-shard/rf3_migration.go](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_migration.go) · [internal/snapshottransfer/budget_io.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/snapshottransfer/budget_io.go)
