# Online replica migration

[Documentation](../README.md) / [Operations](README.md) / Replica migration

Use this page when a [rebalance](scaling.md) or [split](hot-shard-splits.md)
slows down and you need to know whether the node is pacing the transfer
or something is blocking it. Compare progress at both ends of the transfer. Each node shares a
single budget among its groups while it serves application requests.
Starting another move can reduce the rate of the first.

1. Save the operation ID and record the source and destination.
2. Sample the [budget counters](#observability-and-timeouts) twice.
   Check for a restart before subtracting cumulative counts.
3. If throttling increases, compare the [pressure signals](#foreground-pressure-feedback)
   with their thresholds. Otherwise check the [operation blockers](scaling.md#read-blockers).

## Node budget defaults

Set the optional `migration_budget` object on each entry of `groups` in the
`prepare-node-rf3` manifest. It is fixed at node preparation, and every
group on a node must carry the same value. Leave it out to take these
defaults:

| Class | Sustained rate | Burst |
| --- | ---: | ---: |
| `cpu` (serialization/hashing proxy) | 64 MiB/s | 4 MiB |
| `disk_read` / `disk_write` | 64 MiB/s each | 4 MiB |
| `network_send` / `network_receive` | 32 MiB/s each | 2 MiB |
| `max_active` (concurrent heavy phases) | 2 (range 1–256) | — |
| Transient chunk workspaces | 16 MiB total, not configurable | — |

Each class is an object with two keys, both required and non-zero:
`bytes_per_second`, at most 1 TiB per second, and `burst_bytes`, at most
1 GiB. The fragment below spells out the defaults.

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

A window is quiet when the queue is at most 25% full, nothing was pushed
back, the scheduler is below its mark and the average wait is under 25 ms.
Three quiet windows in a row restore 12.5% of the rate and resume paused
work. A window that is neither high nor quiet starts the count again.

Disk and memory use do not feed this control: the sampler reads only the
four signals above.

## Observability and timeouts

Use the profile and operation ID from the original move.

```sh
vibedb cluster status --profile "${profile:?}" --operation "${operation:?}" --json
```

Inspect `budget.throttled_calls`, `throttled_bytes`, `peak_active` and
`max_active`. The `budget` object appears only with `--json`, and is left
out when the operation has no budget status yet. The text form prints
`throttled_calls=` and `throttled_bytes=` on a `node=` line only when they
are non-zero. Embedded callers can use `Budget.Metrics()`.

| What two samples show | Meaning |
| --- | --- |
| `throttled_bytes` rose | The budget is pacing the transfer. Check the pressure signals, or raise the budget at the next node preparation. |
| `peak_active` equals `max_active` | Heavy phases are queueing for a slot. Another move on the node is competing. |
| Neither changed | The budget is not the limit. Read the [operation blockers](scaling.md#read-blockers). |

Allow at least `shard_bytes / effective_rate` for transfer alone. At
16 MiB/s, 8 GiB takes about 512 seconds before coordination or retries.
An expired `--wait` ends the client's wait. Reconnect under the same ID
so the transfer can resume at the last durable offset.

## Limitations

- Budget values are fixed at node preparation; pressure thresholds are fixed in
  code.
- Dynamic pressure sampling applies only to shared node-log nodes (per-group
  WAL processes use static rates).
- `CPU` is a byte-work proxy, not an OS cgroup CPU quota.

## Source map

- [internal/migrationbudget/budget.go](../../internal/migrationbudget/budget.go) · [pressure.go](../../internal/migrationbudget/pressure.go)
- [cmd/vibedb-shard/rf3_migration.go](../../cmd/vibedb-shard/rf3_migration.go) · [internal/snapshottransfer/budget_io.go](../../internal/snapshottransfer/budget_io.go)
