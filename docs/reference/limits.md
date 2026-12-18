# Defaults and limits

[Documentation](../README.md) / [Reference](README.md) · [Stability](../status.md)

A request must fit every limit it crosses. A SQL result that fits the
query workspace can still exceed the client frame limit. Identify the
component that refused the request before changing a setting.

Sizes use binary units. A workspace budget covers the named allocations.
Measure process memory separately. Read the zero-value rule for each flag,
especially `-max-memory-bytes`, where explicit zero disables admission checks
based on that watermark.

## Process memory and file descriptors

Applied at startup by `vibedb-gateway serve`, `vibedb-shard serve-node`, and
`vibedb-shard serve-rf3` (`internal/resourceguard`).

| Resource | Value | Kind |
| --- | ---: | --- |
| Memory admission watermark (`-max-memory-bytes`) | unset: 90% of a finite cgroup memory limit, else disabled; explicit `0` disables | default |
| Memory sample | Linux: `RssAnon` (resident anonymous memory); elsewhere or on read failure: Go-runtime memory not released to the OS plus mapped off-heap arenas (an upper bound) | invariant |
| Sample refresh | at most every 250 ms | invariant |
| Node memory plan bound | the memory watermark, capped at 90% of a finite cgroup limit; none when the watermark is disabled | default |
| Plan shares of the bound | page cache 30% and query 35% (reserved); Raft 15% and connections 10% (reported); headroom 10% (never charged) | invariant |
| Statement reservation quantum | 32 KiB per per-statement budget; shed candidates from 1 MiB | invariant |
| Shedding | starts when a sample exceeds the bound, stops when one falls below 15/16 of it; cancels the largest running statements holding at least 1 MiB until the live query charge is at most half its value at the trip (and at most half the share) | invariant |
| Table resident minimum | the smallest budget with the same transaction geometry as the preferred one: about 17 MiB for RF3 replicated-apply system and capture tables (opaque values, no primary overlay); the full 64 MiB for tables with a primary overlay, whose dirty window is sized from the whole budget; always granted, even past the page-cache share | derived |
| Go soft memory limit | with a plan: the bound minus the page-cache share; with the watermark disabled: 80% of the cgroup limit; only when `GOMEMLIMIT` is unset | default |
| Free-disk watermark (`-min-free-disk-bytes`) | `0` (disabled) | default |
| File-descriptor reserve beyond listener caps | 1,024 | invariant |

The cgroup limit is the minimum finite `memory.max` (v2) or
`memory.limit_in_bytes` (v1) from the process's cgroup up to its mount root,
read once. Startup fails with the required `ulimit -n` value when the sum of
listener connection caps plus the reserve exceeds the soft `RLIMIT_NOFILE`;
outbound connection pools are not budgeted beyond the reserve. Above a
watermark, new gateway SQL requests and data reads and writes on the RF3
native service, over a socket or dispatched in process by an embedded gateway,
are refused before any work with a typed resource refusal: PostgreSQL clients
get SQLSTATE `53200` (memory) or `53100` (free disk) and the native data API
`out_of_memory` or `disk_full`, all retryable once the node recovers. A gateway
reports the refusal as is: it neither treats it as a lost leader nor retries it
on another replica. Raft replication, snapshots, control, topology, and
transaction-recovery traffic are never gated.

The node memory plan (`internal/nodemem`) applies to already admitted work.
Every SQL read a gateway PostgreSQL session executes (including a `RETURNING`
projection and the gateway's cross-shard coordinator sources) and every RF3
shard SQL read reserves from the query share as its result, heap-work, aggregate, and
join-pair budgets grow, before the storage grows (join pair addresses are
charged when committed). A statement whose next quantum does not fit fails
with SQLSTATE `53200` (out_of_memory); it is not retried on a larger tier.
Each durable table's resident budget (64 MiB by default) is granted from
the page-cache share when it opens: with less left it gets the largest budget
down to its minimum, the smallest budget whose transaction geometry (page and
byte bounds, overlay window, buffer count) equals the preferred budget's, so a
smaller grant shrinks only the read cache and never changes which
transactions the table accepts. The minimum is always granted, so
opening a table never fails on the share; a minimum granted past the
share is counted in `vibedb_memory_page_cache_grants_over_share_bytes` (granted
arena capacity, not memory in use) and a log line naming the bound that would
cover it. Grants are fixed while a table is open: a table opened
after the share is full gets its minimum even while earlier tables keep
their full budget. The arenas are anonymous mappings made resident only as
pages are cached, so a grant is an upper bound on a table's resident
cache, not its current use. Because a table with a primary overlay (every
default SQL table) has a minimum equal to its full 64 MiB budget, the
page-cache share today is a reporting upper bound for SQL tables, not a
reservation: only RF3 system and capture tables shrink to fit it.
Follow-up: charge resident frames at first use and rebalance grants. When a memory
sample crosses the bound, shedding starts and stays on until a sample falls
below 15/16 of the bound. While it is on, each sample cancels running
statements holding at least 1 MiB, largest first, until the query share's
charge is at most half the charge at the trip (and at most half the share);
they fail with SQLSTATE `53200`. Smaller statements are never shed. A trip
with no such statement running sets that target to zero, so a statement of
1 MiB or more admitted before memory falls below 15/16 of the bound is shed. No
single SQL read can exceed the query share on its own: per-statement budgets
(shard tiers of 8 MiB working and 4 MiB result, the 16 MiB interactive
coordinator, the session result bound) sit far below it at any bound a node
runs in, so share refusals come from many concurrent statements. Not accounted: Go runtime overhead
and goroutine stacks; Raft buffers (reported as 84 MiB per hosted group);
PostgreSQL session buffers (reported as 80 MiB per session); durable executor
batch frontiers and fixed worker storage; warm capacity retained by pooled
executors; results a gateway has returned and is still sending; shard
responses a gateway buffers before they become coordinator sources; SQL write execution inside the embedded SQL driver
(DML apply and `INSERT ... SELECT` staging); full-text index builds; committer, retirement, and
snapshot-transfer buffers. The embedded library has no plan. The kernel OOM
killer and `EMFILE` remain the hard ceilings.

## Storage and full-text search

| Resource | Value | Kind |
| --- | ---: | --- |
| In-memory and temporary SQL tables | No fixed table count. Each table consumes memory for its schema and data. | memory |
| Durable SQL tables per database | Half the process soft file descriptor limit at startup, or 128 if unavailable or unlimited. The 16 MiB catalog budget also applies. | derived |
| Table name / key / document | 120 B / 256 B / 4 MiB | hard / default / default |
| Heap chunk size | 64 docs | hard |
| Exact scalar / composite index width | 8 paths (`store.MaxIndexColumns`, `PageCatalogMaxIndexColumns`) | hard |
| Tin full-text indexes | 1 path/index; 64 declarations/table; 4 cached generations; parallel ≥32,768 docs (≤8 segments) | hard / threshold |

## Query, SQL, and `pgwire`

| Resource | Value | Kind |
| --- | ---: | --- |
| [Procedure cursor snapshots](sql.md#returning-multiple-result-sets) | 1 MiB shared logical storage before spilling a projection to temporary files | spill threshold |
| [Local cursor join replay](sql.md#cursors-records-and-output-parameters) | 256 KiB estimated per durable input, plus page scratch | spill threshold |
| Local multiway right/full join matches | 32 KiB of masks per stage before spilling additional masks | spill threshold |
| Paged local and distributed grouped aggregates | Smaller of 1 MiB, one quarter of query memory and any positive intermediate budget. Exact numeric pressure can trigger an earlier spill. | estimated batch threshold |
| Paged group runs | 1 GiB default live spill quota including concurrent merge inputs and outputs. Up to 32 runs per file, one file per active merge level per sort order. | default / retention limit |
| [Native TCP cursor previews](../api/sql.md#reading-multiple-result-sets) | 8 KiB per CALL reply, then ordinary FETCH | optimization threshold |
| Shared grouped query scratch | 16 MiB estimated shared idle budget for group workspaces and merge readers per process. Up to 64 workspaces of at most 640 KiB each and 64 reader sets per merge phase. | retention limit |
| Cursor spill files | Up to 16 empty handles cached per process for the default temporary directory. Linux and macOS can use up to 128 raw descriptors before falling back to ordinary file handles. | retention / optimization threshold |
| Wide snapshot scratch | Up to 64 idle rows sharing 4 MiB for cells and encoded bytes per process. Procedure headers share a separate budget of 32,768 column and schema pairs across up to 64 idle sets. | retention limit |
| Native and procedure cursor scratch | One inline buffer and up to 64 additional idle buffers per fixed layout. Extra sessions can allocate on demand. | retention limit |
| Shared sort scratch | One idle buffer set of up to 512 KiB per process | retention limit |
| [Distributed join replay](sql.md#distributed-result-streaming) | 32 KiB per replayed input before spilling, plus page scratch | spill threshold |
| Materialized result | 100,000 rows / 64 MiB (`-1` disables) | default |
| Intermediate / join-pair / heap / exact agg | 64 MiB / 64 MiB / 64 MiB (min 64 KiB) / 16 MiB (min 512 B) | default |
| Recursive CTE / set tree | 1,000 iters, 100k rows, 64 MiB / 1M rows, 64 MiB, depth 256 | default / hard |
| SQL text / placeholders / depth / clause list | 16 MiB / 65,536 / 64 (subquery 32) / 1,024 | hard |
| `database/sql` single param / all params / savepoints | 4 MiB / 16 MiB / 64 | hard |
| `pgwire` startup / body / DataRow / Bind params | 10,000 B / 16 MiB / 16 MiB / 32,767 | hard |
| `pgwire` stmts / portals / simple batch | 1,024 each | hard |
| `pgwire` retained prepared-input and portal bytes / idle read buffer | 16 MiB each / 64 KiB | hard |
| `pgwire` connections (standalone / dev gateway) | 128 (`-1` disables) / 16 (4 MiB result cap; no flag) | default |
| `pgwire` startup / write / in-flight message timeouts; idle session | 10 s / 30 s / 5 min; none unless `idle_session_timeout` is set (TCP keepalive finds a dead peer within 150 s) | default |

## Routing and gateway profiles

| Resource | Value | Kind |
| --- | ---: | --- |
| Virtual buckets | 20 bits (1,048,576; range 8–24) | default / hard |
| Route candidates / targeted shards / manifest delta | 256 / 4,096 / 64 shards | default / hard |
| Catalog file / NDJSON request line | 16 MiB / 1 MiB | hard |
| `ReadStale` staleness (`Profile.Staleness`, `vibedb.read_staleness`) | 3 s default; 700 ms minimum (200 ms closed-timestamp apply allowance + 500 ms maximum clock offset) | default / hard |
| Native RF3 reads: concurrency / bytes / scatter | 256 (max 65,536) / 256 MiB (max 64 GiB) / 16 (max 1,024) | default / hard |
| Native RF3 point and batch read charge | 64 B while the read is in flight (plus the batch's pressure points), then the response's actual length until it is released; a response that does not fit is refused as read admission (retryable) | invariant |

| Operation class | Scatter | Concurrency | Aggregate rows / bytes | Per-shard rows / bytes | Whole / shard deadline |
| --- | --- | ---: | ---: | ---: | ---: |
| `interactive` | no | 32 | 50,000 / 16 MiB | 50,000 / 16 MiB | 5 s / 2 s |
| `batch` | yes | 16 | 1,000,000 / 256 MiB | 500,000 / 128 MiB | 60 s / 30 s |
| `admin` | yes | 32 | 10,000,000 / 1 GiB | 5,000,000 / 512 MiB | 5 min / 2 min |

## Shard services and RF3

| Resource | Value | Kind |
| --- | ---: | --- |
| Serving replicas / manifest groups / execution lanes | 3 / 4,096 / 8 (power of two, 1–64) | invariant / hard / default |
| Node-log segment / max wave | 24 MiB / 16 MiB | default |
| RF3 native conns / handshakes / frame pool / timeout | 512 / 64 / 112 MiB (max 1 GiB) / 15 s (max 5 min) | default / hard |
| RF3 SQL req / result / work / rows / reservation | 1 MiB / 4 MiB / 8 MiB / 100,000 / 40 MiB | hard |
| RF3 pending reads per lane: items / bytes | 64 / 64 MiB | hard |
| RF3 native point-read charge | 826 B at admission (the 314 B response frame and 512 B of fixed inline decode scratch); once the row is located and before it is copied, 2 × its value bytes + 16,382 B of allocator rounding (a missing row or empty value adds nothing) | invariant |
| RF3 batch point-read charge | 826 B + 2 × the fixed result header (4 B count, the found bitmap, 4 B per point) + 16,382 B at admission; before each value is copied, its bytes once for the response frame plus any result-buffer growth it forces (at most twice the larger of the old capacity and the new length, + 8,191 B). The request's result ceiling is a bound, never a charge | invariant |
| RF3 SQL point-read charge | the tier reservation (first tier 1 MiB); the located row's value bytes are added before it is copied, never the relation's document bound. A reservation larger than the SQL budget is refused as a buffer bound; a full budget as an admission bound | invariant |
| RF3 frame-budget refusal | a request frame the in-flight frame budget cannot hold is read and discarded unparsed and answered with a state-free `FrameBudget` refusal; the connection stays open | invariant |
| Replicated command / result / user relations / mutations / distinct mutations per table-group | 16 MiB / 16 MiB / 59 / 65,536 / 256 (`MaxDistinctMutations`) | hard |
| Request-ledger admission per request | head + open-request row + plan + largest wave command + fixed future rows: 11,317 B for the two-target test write, so the development budget (64 MiB capacity, 8 MiB cleanup reserve) admits 5,188 concurrent requests | derived |
| Exactly-once sessions per group (`max_sessions` in the RF3 apply profile) | 128 in the dev cluster (max 1,048,576); with that many sessions a group refuses a new session Open before Raft until a session is released or reclaimed, or until the leader's next-stamp estimate reaches the earliest execution-session lapse deadline (the Open is then proposed and reclaims that session at apply); a gateway opens its pin session again on its next renewal or recovery attempt | default |
| Exactly-once client identities per group | no bound beyond live sessions: an identity's authority binding (the class it is bound to) is deleted with its session's release or reclaim, so released identities leave nothing; while its session lives, the identity cannot open a session of another class | invariant |
| Execution pins held per ledger-home group | 1,048,576 (`MaxActiveExecutionPins`); a pin record exists from its request's acquisition to the terminal entry that releases it, so this bounds the requests holding a pin at once on one group. An Acquire over it is refused before Raft as an admission bound, never as a conflict. A call with a deadline retries it and the Acquire applies once a request finishes; if the deadline ends first, the call returns unresolved with the bound as its cause. A call without a deadline, and a recovery attempt, return the bound after the one refused proposal. Either way the request stays Sealed for a later attempt or recovery. Request-ledger capacity is a separate, configured limit: a Create the ledger cannot reserve is refused with its own ledger-capacity result | invariant |
| Execution-pin session lifetime | until its pin is released or taken over when it holds the pin; otherwise 120 s after its Open on the ledger-home group's commit clock, after which the next accepted session Open reclaims it (a refused Open reclaims nothing) (up to 2 per Open, as many as the minimum hidden-table profile for the retry window holds after the Open's own rows, at least 1 full-ring session; never more on a replica with larger local limits) | invariant |
| Execution pins per pin session | 1; a session that holds a pin is refused (index conflict) when it commands any pin that does not name it as holder | invariant |
| Frontend client conns / shard pool conns / RF3 control / retired-source control | 1,024 (64 hs) / 4,096 (64 hs) / 256 (32 hs) / 32 (8 hs) | default |
| Control req/resp / `--wait` / rebalance defaults | 1 MiB / 4 MiB / 24 h / 4,096 moves & 1 GiB | hard / default |
| Migration rates: CPU & disk / net / active / workspace | 64 MiB/s (4 MiB) / 32 MiB/s (2 MiB) / 2 / 16 MiB | default |
| Backup defaults: backups / artifacts / artifact / repo | 16 / 4,096 / 64 GiB / 256 GiB | default |
| Schema rollout: manifest file / bundle / concurrent replica installs per gateway rollout / per-shard install storage | 4 MiB / 64 MiB / ≤64 / 1 GiB (256 records) | hard |
| Exchange mailbox: batch / lifetime / static registry | 65,536 rows & 4 MiB / 16M rows & 1 GiB / 1,024 (512 MiB) | hard / default |

## Durable storage

| Resource | Value | Kind |
| --- | ---: | --- |
| Base page / default max extent / codec hard max | 4,096 B / 64 KiB / 64 MiB | invariant / default / hard |
| Resident page cache / snapshot leases / retired extents | 64 MiB / 1,024 / 65,536 (max 16,777,216) | default / hard |
| Exact index tuple / aliases / physical / page catalog | 4 components / 4,096 / 64 / 32 MiB | hard |
| `txn.vtm` decision log | 1 MiB default (16 MiB hard; 64 participants/record) | default / hard |
| Per-group Raft WAL (file / record / live) | 256 MiB / 80 MiB / 128 MiB (max 4 GiB / 96 MiB / 2 GiB) | default / hard |

## Source map

- [vibedb.go](../../vibedb.go) · [query/](../../query/) · [sql/parser.go](../../sql/parser.go) · [pgwire/proto.go](../../pgwire/proto.go)
- [gateway/profile.go](../../gateway/profile.go) · [shardservice/replicated_server.go](../../shardservice/replicated_server.go) · [store/durable/store_file_options.go](../../store/durable/store_file_options.go) · [internal/raftstore/types.go](../../internal/raftstore/types.go)
