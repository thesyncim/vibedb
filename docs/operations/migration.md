# Online replica migration

[Documentation](../README.md) / [Operations](README.md) / Replica migration

When a [rebalance](scaling.md) or [split](hot-shard-splits.md) slows
down, compare progress at both ends of the transfer. Each node shares a
single budget among its groups while it serves application requests.
Starting another move can reduce the rate of the first.

1. Save the operation ID and record the source and destination.
2. Sample the [budget counters](#observability-and-timeouts) twice.
   Check for a restart before subtracting cumulative counts.
3. If throttling increases, compare the [pressure signals](#foreground-pressure-feedback)
   with their thresholds. Otherwise check the [operation blockers](scaling.md#read-blockers).

## Node budget defaults

Set optional top-level `migration_budget` in the `prepare-node-rf3` manifest
(fixed at node preparation; all groups on a node must agree):

| Class | Sustained rate | Burst |
| --- | ---: | ---: |
| `cpu` (serialization/hashing proxy) | 64 MiB/s | 4 MiB |
| `disk_read` / `disk_write` | 64 MiB/s each | 4 MiB |
| `network_send` / `network_receive` | 32 MiB/s each | 2 MiB |
| `max_active` (concurrent heavy phases) | 2 (range 1–256) | — |
| Transient chunk workspaces | 16 MiB total | — |

Operations larger than `burst_bytes` are segmented so no caller issues an
unbounded I/O. Receivers do not hold active permits while waiting on peer
sockets, avoiding cross-node permit deadlocks.

## Foreground pressure feedback

On shared node-log nodes, a 250 ms sampler scales effective migration rates
automatically without holding foreground locks:

| Signal | High (halve rate to ≥12.5% floor) | Severe (2 consecutive → pause new phases) |
| --- | --- | --- |
| Node-log queue occupancy | ≥75% | ≥90% |
| Ready-queue wait | ≥25 ms | ≥100 ms |
| Backpressure submissions | Any | Any |
| Go scheduler latency p99 | ≥5 ms | Never pauses (throttles only) |

Three consecutive quiet windows (queue ≤25%, no high signal) restore +12.5%
rate and resume paused work.

## Observability and timeouts

Use the profile and operation ID from the original move.

```sh
vibedb cluster status --profile "${profile:?}" --operation "${operation:?}" --json
```

Inspect `budget.throttled_calls`, `throttled_bytes`, `peak_active` and
`max_active`. Embedded callers can use `Budget.Metrics()`.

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
