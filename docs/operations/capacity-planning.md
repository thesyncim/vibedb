# Capacity planning and resource bounds

[Documentation](../README.md) / [Operations](README.md) / Capacity planning

Use this page before you size nodes or raise a budget, and again when a
node starts refusing work.

Plan for the node that serves the most traffic during a move or a backup.
A cluster average can hide the machine that will refuse the next request.

1. Record each node's hot tables, groups, concurrent queries and connections.
2. Run the expected peak workload. Record latency, process RSS, free disk,
   open descriptors and refusals per node.
3. Repeat during a backup and during a replica transfer. Compare the worst
   sample for each resource with the [limits](../reference/limits.md).
4. Repeat at the intended concurrency after changing a budget. A larger
   allowance per statement can leave fewer statements able to run together.

## Admission watermarks (`ResourceGuard`)

The gateway, `serve-node` and `serve-rf3` check listener caps against
`RLIMIT_NOFILE` at startup. They refuse new work above `-max-memory-bytes`
(default 90% of a finite cgroup limit) or below `-min-free-disk-bytes` on
`-disk-watermark-path`. The disk threshold only affects admission.

A finite memory bound produces a plan in the startup log.

| Share | What happens under pressure |
| --- | --- |
| SQL reads, 35% | A failed reservation returns SQLSTATE `53200`. If sampled memory crosses the process bound, the node cancels running statements, largest first. |
| Page cache, 30% | Each table gets its minimum even when the share runs out. See the sizing example below. |
| Raft, 15% | Each open group holds 512 KiB, which always succeeds so that a restart can reopen every group. Proposals reserve while Raft buffers them, and a full share refuses the proposal. |
| Connections, 10% | Each PostgreSQL session holds 256 KiB plus its retained statements and portals. A full share refuses a new session with SQLSTATE `53200`. |

The remaining 10% is headroom and is never charged.
[Where memory goes](../reference/limits.md#where-memory-goes) has the
full table.

Budget **64 MiB per hot SQL table** with the default primary overlay.
For example, 20 hot tables can use 1,280 MiB of cache capacity alone.
RF3 system and capture caches can shrink to about 17 MiB each. Tables
opened earlier keep their grants, so restart order can affect which of
those caches shrink.

Compare `vibedb_memory_page_cache_grants_over_share_bytes` with RSS.
The metric measures granted capacity above the share. Physical pages
become resident as the cache fills. Inspect the startup log for the
limiting bound and [metrics](observability.md) for refusals and cancelled
queries. See [process memory](../reference/limits.md#process-memory-and-file-descriptors)
for sampling and the Go soft limit.

## Key per-node bounds

| Resource | Default / limit | Scope |
| --- | ---: | --- |
| Group replicas per node | 64 (checked-in manifests) | Physical node (3 internal + tables + split children) |
| Shared node log | 32 MiB segments, 20 MiB max wave | Physical node (segments reclaim after checkpoint) |
| Per-group WAL (standalone) | 256 MiB file, 80 MiB record, 128 MiB live (max 4 GiB / 96 MiB / 2 GiB) | Group replica |
| RF3 native in-flight frames | 112 MiB (40 MiB worst-case SQL reservation) | Shard process |
| Native read in-flight bytes | 256 MiB | Frontend |
| Durable table page cache | 64 MiB, less when the node's page-cache share is short | Table |
| Query result / intermediate / join / heap | Unlimited unless configured | Statement |
| Migration workspace & rates | 16 MiB workspace; 64 MiB/s CPU/disk, 32 MiB/s net, 2 active phases | Physical node |
| Schema artifact retention | 1 GiB | Shard process until drain |
| Request ledger | `request_ledger_capacity_bytes` minus `request_ledger_cleanup_reserve_bytes` (development cluster: 64 MiB − 8 MiB) | Ledger group |

## Request-ledger budget

Subtract the cleanup reserve from total ledger capacity. Divide the
remainder by the reservation for one representative write and round down.
This estimates how many writes of that size can remain open together.

| Two-target gateway test | Bytes |
| --- | ---: |
| Plan with all target mutations | 1,670 |
| Largest wave command for this request | 888 |
| Head, open-request record and fixed rows | 8,767 |
| Total held from Create to Terminal | 11,325 |

The development budget leaves 56 MiB after the cleanup reserve. That fits
5,184 such requests, as checked by
`TestDurableRequestLedgerBudgetAdmitsExactlyItsArithmetic`. Real waves
include one target's mutations, intent scopes and up to 15 manifest segments.
Use the request's largest command rather than charging the full 16 MiB ceiling.

Repeat the calculation for your largest concurrent writes. A full ledger
returns SQLSTATE `53000` and increments
`vibedb_durable_request_stalls_total{reason="ledger_capacity"}`.
Check [recovery](observability.md#transaction-recovery) for unfinished
requests before raising [the budget](../design/exactly-once-writes.md#ledger-byte-accounting).

## Primary leaf fill

Leaf fill sets how many leaves, file bytes, and split checkpoints a
table's rows cost. Time-ordered keys fill each compact leaf to its cap: a
batch whose new keys all sort after a full leaf's last row splits it at a
prefix that fills the leaf to within 1%. Other batches split a full leaf into equal-weight
ranges that then refill, so a random-key table's leaves run between
about half full and full ([format](../format.md#page-envelope-and-table-graph)).

`TestRandomKeyBatchIngestReport` in `store/durable` measures this. With 1,000
operations that each write three fresh 40-byte keys and one fixed key (3,001
rows of 96-byte constant values or overflow references; one leaf caps at
about 1,230 rows), random keys end in 4 leaves of 736 to 770 rows, about 60%
of that cap, after 3 splits. Ascending keys that sort after every existing
row fill leaves to 1,385 rows; ascending keys that sort below one fixed higher
row end in leaves of about 695 rows. The 256-slot leaves of indexed
tables and of non-opaque `OverlaySlotGeometry` group members keep
maximal-prefix cuts: 1,000 random four-row batches of 200-byte JSON rows into
such a group member split 449 times and leave a median of 3 rows per leaf.

## Listener connection limits

| Listener | Max connections | Concurrent TLS handshakes |
| --- | ---: | ---: |
| Frontend native client | 1,024 | 64 |
| RF3 native service | 64 | 16 |
| Replica control | 32 | 8 |
| Frontend → shard pool (each) | 4,096 | 64 |
| Loopback dev `pgwire` | 16 | — |

Size host `ulimit -n` well above the sum across processes on the machine. Moving
a shard of size $S$ takes at least `S / 32 MiB/s` on network alone (longer
under foreground pressure backoff, down to 12.5% rate). See
[defaults and limits](../reference/limits.md) for the complete table.

## Source map

- [cmd/vibedb-shard/rf3_manifest.go](../../cmd/vibedb-shard/rf3_manifest.go) · [internal/resourceguard/](../../internal/resourceguard/) · [internal/migrationbudget/budget.go](../../internal/migrationbudget/budget.go)
