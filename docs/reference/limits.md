# Defaults and limits

[Documentation](../README.md) / [Reference](README.md) · [Stability](../status.md)

Operator limits are off by default. A statement, transaction, role or
tenant is bounded by disk until you set a limit. Each limit is a
PostgreSQL-style setting that you can set for the whole cluster, a
database, a role, a session or one transaction.
[Setting your own limits](#setting-your-own-limits) lists them. The
rest of this page covers the bounds the engine applies to protect its
own memory, file descriptors and wire formats.

## Setting your own limits

### Where to set a limit

The narrowest scope that has a value wins, as in PostgreSQL:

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

Order from lowest to highest: cluster, every role, database, role,
role in a database, startup packet, session. A server flag such as
`vibedb-shard serve-node -pg-statement-timeout` overrides `ALTER SYSTEM`. `RESET name` returns
to the catalog value for the session's database and role, not to the
built-in default. `ALTER ... RESET name` and `ALTER ... RESET ALL`
remove catalog values, and `DROP ROLE` removes that role's values.

Catalog values are read once, when a session starts. A change applies
to sessions that start afterwards. On a cluster the values sit in the
replicated role catalog, so every gateway and every restarted gateway
uses the same values. On an
embedded file catalog they are stored in the catalog file. A memory
session refuses `ALTER ... SET` with `0A000`. An embedded catalog has
no database name, so `ALTER DATABASE ... SET` returns `42704` there.

The timeouts and `work_mem` are user settings, as in PostgreSQL. The
`vibedb.max_transaction_write_*`, rate and `temp_file_limit` limits are superuser settings: a
non-superuser cannot raise or clear its own limit with `SET` or
`ALTER ROLE`; both return `42501`.
`SHOW name`, `current_setting('name')`, `pg_settings` (with `source`
and `context`) and `pg_db_role_setting` show the effective and stored
values. `pg_db_role_setting` reports database and role names, not
OIDs.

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

Timeout units follow PostgreSQL: a bare number is milliseconds, and
`'5s'`, `'2min'` or `'1h'` work too. Byte settings accept `kB`, `MB`,
`GB` and `TB`. A write limit counts a key once, however often the
transaction rewrites it, and applies to explicit and autocommit
transactions. `SET LOCAL` inside an open transaction applies to its
later writes. The error names the setting and the limit, for example
`transaction write key count exceeds vibedb.max_transaction_write_keys (1000)`.

A rate is a token bucket that holds one second's worth: a role set
to 100 statements per second can start 100 at once, then one every
10 ms. Every session of the role on a gateway draws on the same bucket.
A statement over the rate is refused before it runs; nothing waits, so
the client chooses how to back off, and the refusal holds until the
bucket refills. Bytes are counted when they cross the connection and
charged at the session's next statement, so one large result can put the
role over its byte rate for the statements that follow. The rates are
superuser settings, normally set with `ALTER ROLE ... SET`, and like
`CONNECTION LIMIT` they never throttle a superuser, so a cluster-wide
rate cannot lock out the role that would lift it. Without roles the
single user is a superuser, so rates apply only to non-superuser roles.
Rates and connection limits are counted on each gateway, not across
the cluster.

`temp_file_limit` counts the sorted runs that `ORDER BY` and `GROUP BY`
spill when they read durable pages, including the old and new runs that
coexist during a merge. Rows still in memory are sorted and grouped in
memory, under `work_mem`, without temporary files. On the cluster, both
settings also travel with each
[shard cursor](../design/query-execution.md#shard-cursors), so a shard's
paged sort or grouping spills under the session's `work_mem` and fails
with `53400` past its `temp_file_limit`. It does not yet count the other spill files listed under
[Work that can spill](#work-that-can-spill) or a cluster transaction's
workspace scratch.

An unset limit costs nothing at run time. Catalog values are resolved
once per session, never per statement. Each write limit is one
comparison against zero on the write path, and an unset rate is one
nil check per statement, with no allocation and no shared counter. A
set rate costs one clock read and one atomic compare-and-swap per
statement; there is no background refill.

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

Start with the component that refused the request. A row can fit the
query workspace and still exceed the client frame size. Sizes below
use binary units (1 MiB = 1,048,576 bytes).

| Symptom | Check first |
| --- | --- |
| Startup reports an insufficient file limit | [Process limits](#process-memory-and-file-descriptors) |
| The query worked until more clients connected | [Memory admission](#process-memory-and-file-descriptors) and [gateway profiles](#routing-and-gateway-profiles) |
| A large cursor creates temporary files | [Spill thresholds](#query-sql-and-pgwire) |
| A request exceeds a frame or statement limit | [SQL and PostgreSQL bounds](#query-sql-and-pgwire) or the [native wire format](native-wire.md) |
| A replicated request cannot acquire a pin | [RF3 admission](#shard-services-and-rf3) |
| A transaction is refused as too large | [Transaction size](#transaction-size) |

A **hard limit** rejects larger inputs. A **default** can depend on the
chosen profile. A **spill threshold** moves work to temporary storage.
A **retention limit** caps idle reuse. Exceeding it can allocate memory
on the next call.

## Process memory and file descriptors

These startup checks apply to `vibedb-gateway serve`,
`vibedb-shard serve-node` and `vibedb-shard serve-rf3`. An embedded
library session has no node memory plan.

### Before starting the process

- Set `ulimit -n` to at least the sum of listener connection caps plus
  1,024. Startup reports the required value. Allow extra descriptors
  for outbound pools that exceed the reserve.
- Omit `-max-memory-bytes` to use 90% of a finite cgroup memory limit.
  Without one, admission by memory is off. Passing `0` directly to
  the server disables the watermark and plan. The
  [development launcher](cli.md#cluster-dev) handles zero differently.
- The process reads the lowest finite `memory.max` (v2) or
  `memory.limit_in_bytes` (v1) once, from its cgroup to the mount root.
  The node plan caps its bound at 90% of that limit even with a larger
  explicit watermark.
- On the gateway, set `-min-free-disk-bytes` to reserve disk headroom.
  It defaults to zero, which disables the check.
- On `serve-node` and `serve-rf3`, the disk guard is on by default.
  From 85% used (`-disk-soft-pressure-pct`) it refuses bulk and backup
  writes. Below 256 MiB free (`-disk-min-free-bytes`) or from 92% used
  (`-disk-hard-reserve-pct`) it also refuses user writes.
  `-min-free-disk-bytes` is a legacy alias for the byte floor.
  At the hard reserve, DDL that adds or rewrites data is refused with
  `53100` before any work starts: `CREATE TABLE`, `CREATE INDEX` and
  `ALTER TABLE` (`ADD COLUMN`, `ALTER COLUMN ... TYPE`,
  `ADD CONSTRAINT`). Metadata-only `ALTER TABLE`, such as `RENAME`, is
  refused too: it frees nothing, and each schema change still writes a
  new copy of the table on every replica. DDL that frees space is always
  admitted, so you can recover: `DROP TABLE`, `DROP INDEX`, `TRUNCATE`,
  and `ALTER TABLE` that only drops columns or constraints. Cancelling or
  finishing a schema job that started before the disk filled is also
  admitted. `cluster dev` passes `--node-disk-soft-pressure-pct`,
  `--node-disk-hard-reserve-pct` and `--node-disk-min-free-bytes` to
  every node.

### When the server refuses work

| Condition | PostgreSQL SQLSTATE | Native data API |
| --- | --- | --- |
| Memory pressure | `53200` | `out_of_memory` |
| Insufficient disk space | `53100` | `disk_full` |

Retry once the node recovers. The gateway returns the refusal directly.
It keeps the leader route and does not retry on a different replica.
These checks run before new gateway SQL requests and RF3 native data
reads and writes, including calls dispatched in process. Replication,
snapshots, control, topology and transaction recovery can still proceed.

On a development cluster at the disk hard reserve, an autocommit `INSERT`
over the PostgreSQL endpoint returns `53100` with `gateway: SQL request
was not admitted by this invocation`, followed by `gateway: replicated
shard refused the request: vibedb: resource watermark exceeded: disk
free-space floor breached`. An `UPDATE` refused at the percentage
reserve carried `vibedb: disk hard reserve headroom reached; rejecting
user write to preserve emergency space for WAL, compaction, and deletes`
instead.

Inside `BEGIN`, the same `INSERT` reports `INSERT 0 1`, and `COMMIT`
returns `53100` with the same disk message. Nothing was written.

The memory sample refreshes at most once per 250 ms. Linux uses
`RssAnon`. If unavailable, the process estimates an upper bound from
Go memory still held by the runtime plus mapped off-heap arenas.

### Where memory goes

| Share of the plan | Use | How to interpret it |
| ---: | --- | --- |
| 35% | SQL reads | Enforced as query budgets grow |
| 30% | Page cache | Table grants can exceed this share |
| 15% | Raft | Each hosted group reserves 512 KiB when it opens. That reservation always succeeds, so a restart can reopen every group. Proposals then reserve while Raft buffers them, and a full share refuses the proposal. |
| 10% | Connections | Enforced. Each PostgreSQL session reserves 256 KiB at startup, then its retained statement and portal bytes. A full share refuses the session with `53200`. |
| 10% | Headroom | Never charged |

Unless you set `GOMEMLIMIT`, the runtime soft limit is the plan bound
minus the page cache share. With the watermark disabled and a finite
cgroup limit, the runtime uses 80% of that limit.

**SQL reads.** Gateway PostgreSQL queries, including `RETURNING` and
cross-shard sources, and shard SQL reads reserve in 32 KiB increments
for results, heap work, aggregates and join pairs. The reservation
precedes allocation except for join-pair addresses charged on commit.
A failed reservation returns `53200` without retrying on a larger tier.
Check concurrency as well as individual statement budgets. The shard
working and result tiers are 8 and 4 MiB, and the interactive coordinator
allows 16 MiB. A resumable shard read that outgrows its tier continues
as a [shard cursor](../design/query-execution.md#shard-cursors), which
spills past the working tier instead of failing.

**Cancellation under pressure.** When a sample exceeds the bound, the
node cancels statements charged at least 1 MiB, largest first, with
`53200`. It aims for the smaller of half the initial query charge and
half the query share. If no eligible statement was running at the
start, the target is zero. Newly admitted large statements can also
be cancelled until a sample falls below 15/16 of the bound.

**Page cache.** A table keeps its opening grant until close. The node
reduces the preferred grant (normally 64 MiB) only if it can preserve
transaction page and byte bounds, overlay windows and buffer counts.
RF3 system and capture tables can shrink to about 17 MiB. Default SQL
tables with primary overlays need the full 64 MiB. The node always
grants the minimum. Earlier grants stay in place.

Check `vibedb_memory_page_cache_grants_over_share_bytes` and the log
for the bound required to cover the grants. Mapped pages become
resident on use. A grant measures capacity and can exceed actual RSS.

**Outside these reservations.** Allow for runtime overhead, stacks,
Raft and session buffers, executor batches, fixed workers, pooled
scratch, results waiting to send, buffered shard replies, SQL writes
(including INSERT SELECT staging), full-text builds, commit and
retirement buffers and snapshot transfers. The OS can still kill the
process or refuse a file open with `EMFILE`.

## Storage and full-text search

Check both table count and catalog size when adding tables. A database
can exhaust catalog space before reaching its descriptor allowance.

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

Allow temporary space for both sides of a merge. A small batch budget
can produce many runs even if the final result contains few rows.

| Resource | Value | Kind |
| --- | ---: | --- |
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
| --- | ---: | --- |
| File catalog or memory session | No row or table count limit per statement or transaction. On a file catalog on Unix, a table's pending rows move to a spill file beside the catalog past about 64 MiB. Elsewhere they stay in memory, up to 1 GiB per table. Some commits keep a smaller single-step bound. [Large transactions](../transactions.md#large-transactions) lists them. | hard |
| RF3 cluster | No per-table or per-shard row limit: a Raft group's writes larger than one replicated command commit as [paged targets](../design/paged-transaction-targets.md). An interactive transaction has no key or byte limit unless you [set one](#limits-you-can-set): the gateway keeps 32,768 entries per workspace structure, and 16 MiB of keys and values on the heap and spills the rest to unlinked scratch files; a participant caches 65,536 key states per group and evicts older ones. One key or value is at most 4 GiB. Scratch files sit beside the gateway's session journal (the temporary directory without one) and grow with every byte written, overwrites included; a full disk fails the statement with `53100`. Each 256-mutation page is one consensus round, so commit time grows with size. An `UPDATE` or `DELETE` inside the transaction reads 1,024 candidate keys per page and holds only the current page; with a join, a subquery, `ORDER BY` or `LIMIT`, and for `SELECT ... FOR UPDATE` and `MERGE`, the tables read are loaded into memory ([statement scans](../design/distributed-transactions.md#statement-scans-and-the-write-fence)). Only inactivity expires a transaction (the coordinator's idle timeout, five minutes by default, counting only time with no statement, call or commit in flight; no background task enforces it, and the first operation that meets an expired transaction aborts it); there is no total-lifetime limit. | hard |
| Savepoints per transaction | 64 | hard |

[Large transactions](../transactions.md#large-transactions) also
explains how a file-backed commit larger than one batch stays atomic.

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

A gateway enforces both per-shard and combined limits. For example,
two interactive sources of 30,000 rows each fit separately but exceed
the combined 50,000-row allowance if all rows are returned.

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

Separate ledger capacity, session capacity and execution pins. They
fail at different stages of an [exactly-once write](../design/exactly-once-writes.md).

1. **Create.** The ledger must reserve enough bytes for the request.
   An insufficient reservation returns a ledger-capacity refusal.
2. **Open.** At the session cap the group refuses new sessions before
   Raft, unless the leader estimates the next stamp can reclaim an expired
   session. Only an accepted Open reclaims sessions at apply. The gateway
   reopens its pin session on renewal or recovery.
3. **Acquire.** A full pin table causes an admission refusal before
   Raft. With a deadline, the caller retries until space frees or the
   deadline expires. Expiry returns an unresolved outcome with the
   refusal as its cause. Recovery and calls without deadlines return
   after one refusal. The request remains Sealed for a later attempt.

A held pin protects its session until release or takeover. A session
holding a pin receives an index conflict if it commands another pin
without being its holder. An identity stays bound to its class until
release or reclamation. Released identities consume no extra slots.

One accepted Open reclaims up to two expired sessions. The minimum
hidden-table profile determines how many fit after reserving the Open's
own rows and retry window, including space for at least one full-ring
session. A larger local limit never changes that calculation.

## Durable storage

Use the [on-disk format](../format.md) to identify the relevant file.
The decision log and per-group Raft WAL have different limits.

| Resource | Value | Kind |
| --- | ---: | --- |
| Base page / default max extent / codec hard max | 4,096 B / 64 KiB / 64 MiB | invariant / default / hard |
| Resident page cache / snapshot leases / retired extents | 64 MiB / 1,024 / 65,536 (max 16,777,216) | default / hard |
| Exact index tuple / aliases / physical / page catalog | 8 components / 4,096 / 64 / 32 MiB | hard |
| `txn.vtm` decision log | 1 MiB default (16 MiB hard; 64 participants/record) | default / hard |
| Per-group Raft WAL (file / record / live) | 256 MiB / 80 MiB / 128 MiB (max 4 GiB / 96 MiB / 2 GiB) | default / hard |

## Source map

- [vibedb.go](../../vibedb.go) · [query/](../../query/) · [sql/parser.go](../../sql/parser.go) · [pgwire/proto.go](../../pgwire/proto.go)
- [sql/driver/staged_commit.go](../../sql/driver/staged_commit.go) · [internal/nodemem/plan.go](../../internal/nodemem/plan.go) · [internal/raftstore/node_store.go](../../internal/raftstore/node_store.go) · [cmd/vibedb-shard/rf3_resource_guard.go](../../cmd/vibedb-shard/rf3_resource_guard.go)
- [gateway/profile.go](../../gateway/profile.go) · [shardservice/replicated_server.go](../../shardservice/replicated_server.go) · [store/durable/store_file_options.go](../../store/durable/store_file_options.go) · [internal/raftstore/types.go](../../internal/raftstore/types.go)
