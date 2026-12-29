# Defaults and limits

[Documentation](../README.md) / [Reference](README.md) · [Stability](../status.md)

Operator-configured resource limits are disabled by default, leaving
statements, transactions, roles, and tenants bounded only by available disk
unless configured explicitly. Each limit is exposed as a PostgreSQL-style
setting scoped to the cluster, a database, a role, a session, or a single
transaction (see [Setting your own limits](#setting-your-own-limits)). The
sections that follow document the built-in bounds the engine enforces to
protect memory, file descriptors, and wire framing.

## Setting your own limits

### Where to set a limit

As in PostgreSQL, the narrowest scope that defines a value takes precedence:

| Scope | Statement | Who can run it | Persisted |
| --- | --- | --- | --- |
| Cluster | `ALTER SYSTEM SET name = value` | superuser | catalog |
| Every role | `ALTER ROLE ALL SET name = value` | superuser | catalog |
| Database | `ALTER DATABASE db SET name = value` | superuser | catalog |
| Role | `ALTER ROLE r SET name = value` | superuser, or the role itself for user settings | catalog |
| Role in a database | `ALTER ROLE r IN DATABASE db SET name = value` | as for a role | catalog |
| Startup packet | a `name=value` startup parameter | the connecting role | session |
| Session | `SET name = value` | the session's role | session |
| Transaction | `SET LOCAL name = value` | the session's role | until `COMMIT` or `ROLLBACK` |

From lowest to highest precedence, the order is cluster, every role,
database, role, role in a database, startup packet, and session. Server
flags such as `vibedb-shard serve-node -pg-statement-timeout` override
`ALTER SYSTEM`. `RESET name` restores the catalog setting for the session's
database and role rather than the built-in default; `ALTER ... RESET name`
and `ALTER ... RESET ALL` delete stored catalog values, and `DROP ROLE`
removes that role's settings.

Catalog settings are resolved once when a session starts, so changes apply
only to subsequent sessions. On a cluster they reside in the replicated role
catalog—ensuring every gateway and restarted gateway sees the same values—and
on an embedded file catalog they are persisted in the catalog file. A memory
session rejects `ALTER ... SET` with `0A000`, and an embedded catalog
returns `42704` for `ALTER DATABASE ... SET` because it has no database name.

Timeouts and `work_mem` are user settings, as in PostgreSQL. By contrast,
the `vibedb.max_transaction_write_*`, rate, and `temp_file_limit` settings
require superuser privileges, so a non-superuser attempting to raise or clear
them via `SET` or `ALTER ROLE` receives `42501`. Query `SHOW name`,
`current_setting('name')`, `pg_settings` (with `source` and `context`), and
`pg_db_role_setting` to inspect effective and stored values; note that
`pg_db_role_setting` reports database and role names rather than OIDs.

### Limits you can set

| Setting | Bounds | Default | Error | Applies to |
| --- | --- | --- | --- | --- |
| `statement_timeout` | One statement's run time | `0` (off) | `57014` | `pgwire` |
| `lock_timeout` | One row-lock wait (`SELECT ... FOR UPDATE` / `SHARE`) | `0` (off) | `55P03` | cluster `pgwire` |
| `idle_in_transaction_session_timeout` | Idle time inside an open transaction; ends the session | `0` (off) | `25P03` | `pgwire` |
| `idle_session_timeout` | Idle time outside a transaction; ends the session | `0` (off) | `57P05` | `pgwire` |
| `transaction_timeout` | Total time of one transaction, idle and running; ends the session | `0` (off) | `25P04` | `pgwire` |
| `vibedb.max_transaction_write_keys` | Distinct keys one transaction writes | `0` (unlimited) | `53400` | cluster `pgwire` |
| `vibedb.max_transaction_write_bytes` | Staged key and value bytes of one transaction | `0` (unlimited) | `53400` | cluster `pgwire` |
| `vibedb.max_statements_per_second` | Statements all sessions of the role start on one gateway | `0` (unlimited) | `53400` | `pgwire` |
| `vibedb.max_bytes_per_second` | Protocol bytes, sent and received, of all sessions of the role on one gateway | `0` (unlimited) | `53400` | `pgwire` |
| `vibedb.max_result_rows` | Rows of one result the server materializes before sending it. A streamed result is never limited | `0` (unlimited) | `54000` | `pgwire` |
| `vibedb.max_result_bytes` | Cell bytes of one materialized result | `0` (unlimited) | `54000` | `pgwire` |
| `temp_file_limit` | Live temporary run files of one statement's sorts and groupings over durable pages (`ORDER BY`, `GROUP BY`); `0` allows none | `-1` (unlimited) | `53400` | `pgwire` |
| `CONNECTION LIMIT` (`CREATE ROLE` / `ALTER ROLE`) | Concurrent sessions of a non-superuser role on one gateway | `-1` (unlimited) | `53300` | cluster `pgwire` |
| `work_mem` | Logical storage for intermediate results of one statement | shown as `64MB`, which bounds nothing until it is set | `54000` | `pgwire` |

Timeout values follow PostgreSQL unit syntax: a bare number denotes
milliseconds, and strings such as `'5s'`, `'2min'`, or `'1h'` are accepted.
Byte limits accept `kB`, `MB`, `GB`, and `TB`. Write limits count each
distinct key once regardless of how many times a transaction rewrites it,
covering both explicit and autocommit transactions; `SET LOCAL` inside an
open transaction applies to its remaining writes. Failures name both the
setting and its threshold (for example,
`transaction write key count exceeds vibedb.max_transaction_write_keys (1000)`).

Rate limits use a token bucket sized for one second of capacity: a role
limited to 100 statements per second can issue 100 immediately and then one
every 10 ms. All sessions belonging to the role on a single gateway share
the bucket. Statements exceeding the rate are rejected immediately rather
than queued, leaving backoff policy to the client until the bucket refills.
Byte rates count bytes as they cross the wire and charge them on the
session's next statement, so a single large result can exhaust the role's
allowance for subsequent statements. Like `CONNECTION LIMIT`, rate limits
are superuser settings (typically applied with `ALTER ROLE ... SET`) that
never throttle superusers, preventing a cluster-wide limit from locking out
administrators; when roles are disabled, the sole user is a superuser, so
rate limits apply only to non-superuser roles. Both rate limits and
connection limits are tracked per gateway rather than cluster-wide.

`temp_file_limit` counts sorted runs spilled by `ORDER BY` and `GROUP BY`
when scanning durable pages, including both input and output runs that
coexist during a merge. Rows held in memory are sorted and grouped under
`work_mem` without creating temporary files. On a cluster, both settings
propagate with each
[shard cursor](../design/query-execution.md#shard-cursors), so a shard's
paged sort or grouping spills under the session's `work_mem` and fails with
`53400` if it exceeds `temp_file_limit`. Other spill files listed under
[Work that can spill](#work-that-can-spill) and cluster transaction
workspace scratch files are not yet counted against `temp_file_limit`.

Unset limits add negligible runtime overhead. Because catalog settings are
resolved once at session start, an unset write limit is a single comparison
against zero on the write path, and an unset rate limit is a single nil
check per statement with no allocation or shared counter. An active rate
limit performs one clock read and one atomic compare-and-swap per statement,
with no background refill goroutine.

```sql
-- Every session of role reporting stops a statement after 30 s.
ALTER ROLE reporting SET statement_timeout = '30s';
-- No transaction in database app may stage more than 64 MiB.
ALTER DATABASE app SET vibedb.max_transaction_write_bytes = '64MB';
-- Role api may start 500 statements a second on each gateway.
ALTER ROLE api SET vibedb.max_statements_per_second = 500;
-- At most 20 concurrent sessions for role batch on each gateway.
ALTER ROLE batch CONNECTION LIMIT 20;
-- A superuser lifts the limit for one bulk-load transaction.
SET LOCAL vibedb.max_transaction_write_bytes = 0;
```

## Engine bounds

Identify the component that rejected the request before adjusting limits: a
row can fit within the query workspace yet exceed the client frame size.
All sizes below use binary units (1 MiB = 1,048,576 bytes).

| Symptom | Check first |
| --- | --- |
| Startup reports an insufficient file limit | [Process limits](#process-memory-and-file-descriptors) |
| The query worked until more clients connected | [Memory admission](#process-memory-and-file-descriptors) and [gateway profiles](#routing-and-gateway-profiles) |
| A large cursor creates temporary files | [Spill thresholds](#query-sql-and-pgwire) |
| A request exceeds a frame or statement limit | [SQL and PostgreSQL bounds](#query-sql-and-pgwire) or the [native wire format](native-wire.md) |
| A replicated request cannot acquire a pin | [RF3 admission](#shard-services-and-rf3) |
| A transaction is refused as too large | [Transaction size](#transaction-size) |

In the tables that follow, a **hard limit** rejects larger inputs outright,
a **default** may vary by profile, a **spill threshold** moves intermediate
state to temporary storage, and a **retention limit** caps idle buffer reuse
(so exceeding it may cause subsequent calls to allocate).

## Process memory and file descriptors

These startup checks apply to `vibedb-gateway serve`,
`vibedb-shard serve-node`, and `vibedb-shard serve-rf3`. Embedded library
sessions do not use a node memory plan.

### Before starting the process

- Raise `ulimit -n` to at least the sum of configured listener connection
  caps plus 1,024; startup reports the required minimum, and extra
  descriptors should be budgeted for outbound pools exceeding that reserve.
- Omit `-max-memory-bytes` to default to 90% of a finite cgroup memory
  limit (without one, memory admission is disabled). Passing `0` directly to
  the server disables both the watermark and the plan, whereas the
  [development launcher](cli.md#cluster-dev) treats `0` the same as
  omitting the flag.
- At startup, the process reads the lowest finite `memory.max` (cgroup v2)
  or `memory.limit_in_bytes` (cgroup v1) walking up to the mount root, and
  caps the node plan at 90% of that value even when a larger watermark is
  passed explicitly.
- On the gateway, `-min-free-disk-bytes` reserves disk headroom and defaults
  to `0` (disabled).
- On `serve-node` and `serve-rf3`, the disk guard is enabled by default:
  starting at 85% used (`-disk-soft-pressure-pct`) it rejects bulk and
  backup writes, and below 256 MiB free (`-disk-min-free-bytes`, or its
  alias `-min-free-disk-bytes`) or starting at 92% used
  (`-disk-hard-reserve-pct`) it also rejects user writes. At the hard
  reserve, DDL that adds or rewrites data—`CREATE TABLE`, `CREATE INDEX`,
  and `ALTER TABLE` (`ADD COLUMN`, `ALTER COLUMN ... TYPE`,
  `ADD CONSTRAINT`)—is refused with `53100` before any work begins.
  Metadata-only `ALTER TABLE` statements such as `RENAME` are refused as
  well, because each schema change writes a new copy of the table on every
  replica while freeing no space. Space-reclaiming DDL remains admitted so
  operators can recover (`DROP TABLE`, `DROP INDEX`, `TRUNCATE`, and
  `ALTER TABLE` dropping only columns or constraints), as do cancelling or
  finishing schema jobs that began before the disk filled. `cluster dev`
  forwards `--node-disk-soft-pressure-pct`, `--node-disk-hard-reserve-pct`,
  and `--node-disk-min-free-bytes` to every node.

### When the server refuses work

| Condition | PostgreSQL SQLSTATE | Native data API |
| --- | --- | --- |
| Memory pressure | `53200` | `out_of_memory` |
| Insufficient disk space | `53100` | `disk_full` |

Retry only after the node recovers. The gateway returns the refusal directly
without switching replicas or retrying on another node. These guards run
ahead of new gateway SQL requests and RF3 native data reads and writes
(including in-process calls), while replication, snapshots, control,
topology, and transaction recovery remain permitted.

On a development cluster hitting the disk hard reserve, an autocommit
`INSERT` over PostgreSQL returns `53100` with
`gateway: SQL request was not admitted by this invocation` followed by
`gateway: replicated shard refused the request: vibedb: resource watermark exceeded: disk free-space floor breached`.
An `UPDATE` refused at the percentage reserve instead reports
`vibedb: disk hard reserve headroom reached; rejecting user write to preserve emergency space for WAL, compaction, and deletes`.
Inside `BEGIN`, the same `INSERT` initially returns `INSERT 0 1` and then
`COMMIT` fails with `53100` carrying that disk message, leaving nothing
written.

Memory usage is sampled at most once every 250 ms, reading `RssAnon` on
Linux; if unavailable, the process computes an upper bound from Go runtime
retained memory plus mapped off-heap arenas.

### Where memory goes

| Share of the plan | Use | How to interpret it |
| ---: | --- | --- |
| 35% | SQL reads | Enforced as query budgets grow |
| 30% | Page cache | Table grants can exceed this share |
| 15% | Raft | Each hosted group reserves 512 KiB when it opens. That reservation always succeeds, so a restart can reopen every group. Proposals then reserve while Raft buffers them, and a full share refuses the proposal. |
| 10% | Connections | Enforced. Each PostgreSQL session reserves 256 KiB at startup, then its retained statement and portal bytes. A full share refuses the session with `53200`. |
| 10% | Headroom | Never charged |

Unless `GOMEMLIMIT` is set explicitly, the Go runtime soft memory limit
defaults to the plan bound minus the page-cache share (or 80% of a finite
cgroup limit when the watermark is disabled).

**SQL reads.** Gateway PostgreSQL queries (including `RETURNING` and
cross-shard sources) and shard SQL reads reserve memory in 32 KiB increments
for results, heap work, aggregates, and join pairs. Reservations occur prior
to allocation, except for join-pair addresses charged on commit, and a
failed reservation returns `53200` without retrying on a larger tier. Account
for concurrency as well as per-statement budgets: shard working and result
tiers are 8 MiB and 4 MiB, and the interactive coordinator allows 16 MiB.
A resumable shard read that outgrows its tier transitions to a
[shard cursor](../design/query-execution.md#shard-cursors), spilling past
the working tier rather than failing.

**Cancellation under pressure.** When a memory sample exceeds the bound, the
node cancels statements holding at least 1 MiB—largest first—with `53200`,
aiming to free the smaller of half the initial query charge and half the
query share (or zero if no eligible statement was running when pressure
started). Newly admitted large statements may also be cancelled until a
sample drops below 15/16 of the bound.

**Page cache.** Each table holds its opening grant until closed. The node
reduces the preferred grant (normally 64 MiB) only when it can still satisfy
transaction page and byte bounds, overlay windows, and buffer counts: RF3
system and capture tables can shrink to roughly 17 MiB, whereas default SQL
tables with primary overlays require the full 64 MiB. The minimum grant is
always honored and existing grants remain untouched.

Monitor `vibedb_memory_page_cache_grants_over_share_bytes` and startup logs
for the bound required to cover all active grants. Because mapped pages
become resident only on access, a grant reflects capacity rather than
current RSS.

**Outside these reservations.** Budget extra memory for runtime overhead,
goroutine stacks, Raft and session buffers, executor batches, fixed workers,
pooled scratch space, outbound results, buffered shard replies, SQL writes
(including `INSERT SELECT` staging), full-text index builds, commit and
retirement buffers, and snapshot transfers. The kernel can still OOM-kill the
process or fail file opens with `EMFILE`.

## Storage and full-text search

Monitor both table count and catalog size when adding tables, since a
database can exhaust catalog space before hitting its file-descriptor limit.

| Resource | Value | Kind |
| --- | ---: | --- |
| In-memory and temporary SQL tables | No fixed table count. Each table consumes memory for its schema and data. | memory |
| Durable SQL tables per database | Half the process soft file descriptor limit at startup, or 128 if unavailable or unlimited. The 16 MiB catalog budget also applies. | derived |
| Table name / key / document | 120 B / 256 B / 4 MiB | hard / default / default |
| Heap chunk size | 64 docs | hard |
| Exact scalar / composite index width | 8 paths (`store.MaxIndexColumns`, `PageCatalogMaxIndexColumns`) | hard |
| Tin full-text indexes | 1 path/index; 64 declarations/table; 4 cached generations; parallel ≥32,768 docs (≤8 segments) | hard / threshold |

## Query, SQL, and `pgwire`

### Work that can spill

Size temporary storage for both sides of a merge: a small batch budget can
generate many runs even when the final result contains only a few rows.

| Resource | Value | Kind |
| --- | --- | --- |
| [Procedure cursor snapshots](procedures.md#returning-multiple-result-sets) | 1 MiB shared logical storage before spilling a projection to temporary files | spill threshold |
| [Local cursor join replay](procedures.md#cursors-records-and-output-parameters) | 256 KiB per durable input, plus page scratch | spill threshold |
| [Distributed join replay](sql.md#distributed-result-streaming) | 256 KiB per replayed input before spilling, plus page scratch | spill threshold |
| [Hash join](sql.md#hash-two-table-equi-joins) of a streamed result or a local cursor | Build side of half of `work_mem` (32 MiB by default) before partitioning both inputs into 32 hash partitions in one unlinked scratch file; an oversized partition splits again, up to 4 levels, then is joined in chunks | spill threshold |
| Right/full join matches of a replayed input | 32 KiB of masks per stage before spilling additional masks | spill threshold |
| Paged local and distributed grouped aggregates | Smaller of 1 MiB, one quarter of query memory and any positive intermediate budget. Exact numeric pressure can trigger an earlier spill. | estimated batch threshold |
| Paged group runs | Bounded by [`temp_file_limit`](#limits-you-can-set) over `pgwire` (unlimited by default); 1 GiB default live spill quota for direct library calls including concurrent merge inputs and outputs. Up to 32 runs per file, one file per active merge level per sort order. | default / retention limit |

### Cursor reuse and previews

| Resource | Value | Kind |
| --- | ---: | --- |
| [Native TCP cursor previews](../api/result-sets.md) | 8 KiB per CALL reply, then ordinary FETCH | optimization threshold |
| Shared grouped query scratch | 16 MiB estimated shared idle budget for group workspaces and merge readers per process. Up to 64 workspaces of at most 640 KiB each and 64 reader sets per merge phase. | retention limit |
| Cursor spill files | Up to 16 empty handles cached per process for the default temporary directory. Linux and macOS can use up to 128 raw descriptors before falling back to ordinary file handles. | retention / optimization threshold |
| Wide snapshot scratch | Up to 64 idle rows sharing 4 MiB for cells and encoded bytes per process. Procedure headers share a separate budget of 32,768 column and schema pairs across up to 64 idle sets. | retention limit |
| Native and procedure cursor scratch | One inline buffer and up to 64 additional idle buffers per fixed layout. Extra sessions can allocate on demand. | retention limit |
| Shared sort scratch | One idle buffer set of up to 512 KiB per process | retention limit |

### Execution and parsing

| Resource | Value | Kind |
| --- | ---: | --- |
| Materialized result | Embedded query API: unlimited unless `ResultRows` or `ResultBytes` is set. `pgwire`: unlimited unless the server's `MaxResultRows`/`MaxResultBytes` or the session's `vibedb.max_result_rows`/`vibedb.max_result_bytes` bound it. A [streamed cluster result](sql.md#distributed-result-streaming) is never limited | default |
| Intermediate results / join pairs / heap work / exact aggregates | Unlimited unless `IntermediateBytes`, `JoinPairBytes`, `MemoryBytes` (min 64 KiB) or `AggregateBytes` (min 512 B) is set | default |
| Recursive CTE | 1 GiB of rows | default |
| Set-operation tree (`UNION`, `INTERSECT`, `EXCEPT`) | Depth 256, 4,096 nodes | default |
| SQL text / placeholders / depth / clause list | 16 MiB / 65,536 `?`, or `$n` up to `$65535` through `database/sql` / 64 (subquery 32) / 1,024 | hard |
| `database/sql` single param / all params / savepoints | 4 MiB / 16 MiB / 64 | hard |

### Transaction size

| Where the transaction runs | Bound | Kind |
| --- | --- | --- |
| File catalog or memory session | No row or table count limit per statement or transaction. On a file catalog on Unix, a table's pending rows move to a spill file beside the catalog past about 64 MiB. Elsewhere they stay in memory, up to 1 GiB per table. Some commits keep a smaller single-step bound. [Large transactions](../transactions.md#large-transactions) lists them. | hard |
| RF3 cluster | No per-table or per-shard row limit: a Raft group's writes larger than one replicated command commit as [paged targets](../design/paged-transaction-targets.md). An interactive transaction has no key or byte limit unless you [set one](#limits-you-can-set): the gateway keeps 32,768 entries per workspace structure, and 16 MiB of keys and values on the heap and spills the rest to unlinked scratch files; a participant caches 65,536 key states per group and evicts older ones. One key or value is at most 4 GiB. Scratch files sit beside the gateway's session journal (the temporary directory without one) and grow with every byte written, overwrites included; a full disk fails the statement with `53100`. Each 256-mutation page is one consensus round, so commit time grows with size. An `UPDATE` or `DELETE` inside the transaction reads 1,024 candidate keys per page and holds only the current page; with a join, a subquery, `ORDER BY` or `LIMIT`, and for `SELECT ... FOR UPDATE` and `MERGE`, the tables read are loaded into memory ([statement scans](../design/distributed-transactions.md#statement-scans-and-the-write-fence)). Only inactivity expires a transaction (the coordinator's idle timeout, five minutes by default, counting only time with no statement, call or commit in flight; no background task enforces it, and the first operation that meets an expired transaction aborts it); there is no total-lifetime limit. | hard |
| Savepoints per transaction | 64 | hard |

[Large transactions](../transactions.md#large-transactions) explains how
file-backed commits spanning multiple batches preserve atomicity.

### PostgreSQL connections and messages

| Resource | Value | Kind |
| --- | ---: | --- |
| `pgwire` startup / body / DataRow / Bind params | 10,000 B / 16 MiB / 16 MiB / 32,767 | hard |
| `pgwire` statements / portals / simple batch | 1,024 each | hard |
| `pgwire` retained prepared-input and portal bytes / idle read buffer | 16 MiB each / 64 KiB | hard |
| `pgwire` connections (standalone / dev gateway) | 128 (`-1` disables) / 16 (no flag) | default |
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

Gateways enforce both per-shard and aggregate limits: two interactive
sources returning 30,000 rows each fit individually, yet exceed the
combined 50,000-row ceiling if both are materialized together.

| Operation class | Scatter | Concurrency | Aggregate rows / bytes | Per-shard rows / bytes | Whole / shard deadline |
| --- | --- | ---: | ---: | ---: | ---: |
| `interactive` | no | 32 | 50,000 / 16 MiB | 50,000 / 16 MiB | 5 s / 2 s |
| `batch` | yes | 16 | 1,000,000 / 256 MiB | 500,000 / 128 MiB | 60 s / 30 s |
| `admin` | yes | 32 | 10,000,000 / 1 GiB | 5,000,000 / 512 MiB | 5 min / 2 min |

## Shard services and RF3

| Resource | Value | Kind |
| --- | ---: | --- |
| Serving replicas / manifest groups / execution lanes | 3 / 4,096 / 8 (power of two, 1–64) | invariant / hard / default |
| Node-log segment / max wave | 24 MiB / 17 MiB + 16 B (the largest proposal plus 1 MiB) | default |
| RF3 native conns / handshakes / frame pool / timeout | 512 / 64 / 112 MiB (max 1 GiB) / 15 s (max 5 min) | default / hard |
| RF3 SQL req / result / work / rows / reservation | 1 MiB / 4 MiB on the wire and 8 MiB before encoding / 8 MiB / 100,000 / 40 MiB | hard |
| RF3 pending reads per lane: items / bytes | 64 / 64 MiB | hard |
| RF3 native point-read charge | 826 B at admission (the 314 B response frame and 512 B of fixed inline decode scratch); once the row is located and before it is copied, 2 × its value bytes + 16,382 B of allocator rounding (a missing row or empty value adds nothing) | invariant |
| RF3 batch point-read charge | 826 B + 2 × the fixed result header (4 B count, the found bitmap, 4 B per point) + 16,382 B at admission; before each value is copied, its bytes once for the response frame plus any result-buffer growth it forces (at most twice the larger of the old capacity and the new length, + 8,191 B). The request's result ceiling is a bound, never a charge | invariant |
| RF3 SQL point-read charge | the tier reservation (first tier 1 MiB); the located row's value bytes are added before it is copied, never the relation's document bound. A reservation larger than the SQL budget is refused as a buffer bound; a full budget as an admission bound | invariant |
| RF3 frame-budget refusal | a request frame the in-flight frame budget cannot hold is read and discarded unparsed and answered with a state-free `FrameBudget` refusal; the connection stays open | invariant |
| Replicated command / result / user relations / mutations / distinct mutations per table-group | 16 MiB / 16 MiB / 59 / 65,536 / 256 (`MaxDistinctMutations`) per command; a transaction target spans as many commands (pages) as it needs | hard |
| Request-ledger admission per request | head + open-request row + plan + largest wave command + fixed future rows: 11,325 B for the two-target test write, so the development budget (64 MiB capacity, 8 MiB cleanup reserve) admits 5,184 concurrent requests | derived |
| Exactly-once sessions | 128 per development group, up to 1,048,576 (`max_sessions`) | default / hard |
| Active execution pins | 1,048,576 per ledger-home group (`MaxActiveExecutionPins`), one per pin session | hard |
| Unused pin session | 120 s after Open on the home group's commit clock | invariant |
| Cluster role catalog (roles, memberships, grants, default privileges, `ALTER SYSTEM` / `ALTER DATABASE` / `ALTER ROLE ... SET` defaults) | one replicated value: 4 MiB less its 32-byte envelope, in canonical JSON. A change that would exceed it fails with `54000` | hard |
| Cluster view or table statistics (one `CREATE VIEW` definition, or one table's `ANALYZE` result) | one replicated value each: 4 MiB in canonical JSON. A view or statistics document that would exceed it fails with `54000`. The catalog head lists each one by name in about 150 bytes, beside the tables, within the head's own 4 MiB value | hard |

### Connections, movement and backups

| Resource | Value | Kind |
| --- | ---: | --- |
| Frontend client conns / shard pool conns / RF3 control / retired-source control | 1,024 (64 hs) / 4,096 (64 hs) / 256 (32 hs) / 32 (8 hs) | default |
| Control req/resp / `--wait` / rebalance defaults | 1 MiB / 4 MiB / 24 h / 4,096 moves & 1 GiB | hard / default |
| Migration rates: CPU & disk / net / active / workspace | 64 MiB/s (4 MiB) / 32 MiB/s (2 MiB) / 2 / 16 MiB | default |
| Backup defaults: backups / artifacts / artifact / repo | 16 / 4,096 / 64 GiB / 256 GiB | default |
| Schema rollout: manifest file / bundle / concurrent replica installs per gateway rollout / per-shard install storage | 4 MiB / 64 MiB / ≤64 / 1 GiB (256 records) | hard |
| Exchange mailbox: batch / lifetime / static registry | 65,536 rows & 4 MiB / 16M rows & 1 GiB / 1,024 (512 MiB) | hard / default |

### If a request cannot acquire a pin

Ledger capacity, session capacity, and execution pins are tracked separately
and fail at distinct stages of an
[exactly-once write](../design/exactly-once-writes.md):

1. **Create.** The ledger must reserve sufficient bytes for the request;
   otherwise creation fails with a ledger-capacity refusal.
2. **Open.** At the session cap, the group rejects new sessions before Raft
   unless the leader estimates that the next stamp can reclaim an expired
   session (actual reclamation occurs only when an accepted `Open` applies).
   The gateway reopens its pin session during renewal or recovery.
3. **Acquire.** A full pin table produces an admission refusal before Raft.
   If the caller has a deadline, it retries until capacity frees or the
   deadline expires (returning an unresolved outcome carrying the refusal as
   its cause); recovery paths and calls without deadlines return after a
   single refusal, leaving the request `Sealed` for a later attempt.

A held pin protects its session until release or takeover. Commanding a
second pin from a session that already holds one returns an index conflict.
Each identity remains bound to its class until release or reclamation, and
released identities consume no extra slots.

Each accepted `Open` reclaims up to two expired sessions. The number of
reclaimable sessions is derived from the minimum hidden-table profile after
reserving the `Open`'s own rows and retry window (including room for at
least one full-ring session); raising a local limit does not alter that
calculation.

## Durable storage

Refer to the [on-disk format](../format.md) to identify each storage file.
Note that the decision log and the per-group Raft WAL enforce distinct
limits.

| Resource | Value | Kind |
| --- | ---: | --- |
| Base page / default max extent / codec hard max | 4,096 B / 64 KiB / 64 MiB | invariant / default / hard |
| Resident page cache / snapshot leases / retired extents | 64 MiB / 1,024 / 65,536 (max 16,777,216) | default / hard |
| Exact index tuple / aliases / physical / page catalog | 8 components / 4,096 / 64 / 32 MiB | hard |
| `txn.vtm` decision log | 1 MiB default (16 MiB hard; 64 participants/record) | default / hard |
| Per-group Raft WAL (file / record / live) | 256 MiB / 80 MiB / 128 MiB (max 4 GiB / 96 MiB / 2 GiB) | default / hard |

## Source map

- [vibedb.go](../../vibedb.go) · [query/](../../query/) · [vibedb-ext/sql/parser.go](https://github.com/thesyncim/vibedb-ext/blob/v0.8.1/sql/parser.go) · [pgwire/proto.go](../../pgwire/proto.go)
- [sql/driver/staged_commit.go](../../sql/driver/staged_commit.go) · `github.com/thesyncim/vibekit/nodemem` · [internal/raftstore/node_store.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/node_store.go) · [cmd/vibedb-shard/rf3_resource_guard.go](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_resource_guard.go)
- [gateway/profile.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/profile.go) · [shardservice/replicated_server.go](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/replicated_server.go) · [store/durable/store_file_options.go](../../store/durable/store_file_options.go) · [internal/raftstore/types.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/types.go)
