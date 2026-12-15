# Capacity planning and resource bounds

[Documentation](../README.md) / [Operations](README.md) / Capacity planning

Size the busiest node first. Measure normal traffic, then repeat while
a replica is moving or a backup is running. Record peak resident memory,
free disk, open descriptors and rejected requests alongside latency.

Use the [limits table](../reference/limits.md) to identify what rejected
a request. Raising a query budget also increases the memory a concurrent
workload can consume. Repeat the test at the intended concurrency.

## Admission watermarks (`ResourceGuard`)

`vibedb-gateway serve`, `vibedb-shard serve-node`, and `vibedb-shard serve-rf3`
refuse new requests above a memory watermark (`-max-memory-bytes`, by default
90% of a finite cgroup limit) or below a free-disk watermark
(`-min-free-disk-bytes`, `-disk-watermark-path`), and fail startup when
listener caps do not fit `RLIMIT_NOFILE`. The free-disk watermark is
admission control only. With a finite memory bound the node also divides it
into one memory plan (logged at startup): SQL reads reserve from the query
share (35%) and fail with SQLSTATE `53200` when it is full, and running
statements are cancelled, largest first, when sampled memory crosses the
bound. Collection page caches are measured against the page-cache share (30%)
but not held to it for SQL tables: every collection opens with its minimum,
which is about 17 MiB for RF3 system and capture collections and the full
64 MiB for collections with a primary overlay (every default SQL table), so
only the system and capture caches shrink when the share is short. Capacity
granted past the share shows as
`vibedb_memory_page_cache_grants_over_share_bytes` and in one log line naming
the bound that covers it; arenas are resident only as pages are cached, so
this is granted capacity, not memory in use. Size the node for 64 MiB per SQL
table collection that will be read hot. Collections opened first keep their
full budget; later ones get what is left, so restart order decides which
system caches are small. Raft
(15%) and connection (10%) shares are reported, not enforced. Defaults, the
memory sample, the Go soft memory limit, and what the plan does not account
are in
[defaults and limits](../reference/limits.md#process-memory-and-file-descriptors).
The gateway and `serve-node` export the samples, refusal counts, plan shares,
their charges, and shed counts on Prometheus `/metrics`
([observability](observability.md)).

## Key per-node bounds

| Resource | Default / limit | Scope |
| --- | ---: | --- |
| Group replicas per node | 64 (checked-in manifests) | Physical node (3 internal + tables + split children) |
| Shared node log | 32 MiB segments, 20 MiB max wave | Physical node (segments reclaim after checkpoint) |
| Per-group WAL (standalone) | 256 MiB file, 80 MiB record, 128 MiB live (max 4 GiB / 96 MiB / 2 GiB) | Group replica |
| RF3 native in-flight frames | 112 MiB (40 MiB worst-case SQL reservation) | Shard process |
| Native read in-flight bytes | 256 MiB | Frontend |
| Durable collection page cache | 64 MiB, less when the node's page-cache share is short | Collection |
| Query result / intermediate / join / heap | 64 MiB each | Statement |
| Migration workspace & rates | 16 MiB workspace; 64 MiB/s CPU/disk, 32 MiB/s net, 2 active phases | Physical node |
| Schema artifact retention | 1 GiB | Shard process until drain |
| Request ledger | `request_ledger_capacity_bytes` minus `request_ledger_cleanup_reserve_bytes` (local dev cluster: 64 MiB − 8 MiB) | Ledger group |

## Request-ledger budget

Each non-terminal coordinated request holds a reservation from Create until
Terminal: its head, its plan (which carries every target's mutations), its
own largest wave command (one target's mutations, intent scopes, and up to 15
manifest pages, not the 16 MiB command ceiling), and fixed-size future rows.
Per-request admission therefore grows with the bytes a request writes, and
the number of concurrent requests a budget admits is the ordinary budget
divided by that admission. For the two-target write in the gateway tests one
request admits 11,317 bytes (1,670 plan, 880 live payload, 8,767 head,
open-request and fixed rows), and the local dev budget admits 5,188 of them;
`TestDurableRequestLedgerBudgetAdmitsExactlyItsArithmetic` (`gateway`) asserts
both figures.
Size the budget for the concurrency of your largest writes. Refusals surface as SQLSTATE `53000` and
`vibedb_durable_request_stalls_total{reason="ledger_capacity"}`
([exactly-once writes](../design/exactly-once-writes.md#ledger-byte-accounting)).

## Primary leaf fill

Leaf fill sets how many leaves, file bytes, and split checkpoints a
collection's rows cost. Time-ordered keys fill each compact leaf to its cap: a
batch whose new keys all sort after a full leaf's last row splits it at the
largest prefix that fits. Other batches split a full leaf into equal-weight
ranges that then refill, so a random-key collection's leaves run between
about half full and full ([format](../format.md#page-envelope-and-collection-graph)).

`TestRandomKeyBatchIngestReport` in `store/durable` measures this. With 1,000
operations that each write three fresh 40-byte keys and one fixed key (3,001
rows of 96-byte constant values or overflow references; one leaf caps at
about 1,230 rows), random keys end in 4 leaves of 736 to 770 rows, about 60%
of that cap, after 3 splits. Ascending keys that sort after every existing
row fill leaves to 1,385 rows; ascending keys that sort below one fixed higher
row end in leaves of about 695 rows. The 256-slot leaves of indexed
collections and of non-opaque `OverlaySlotGeometry` group members keep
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
