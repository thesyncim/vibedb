# PostgreSQL wire adapter

[Documentation](../README.md) / [API guides](README.md) · [Stability](../status.md)

`pgwire` implements the PostgreSQL v3 **wire protocol** over a VibeDB SQL
catalog or RF3 gateway. It reports server version `16.0` for client handshake
compatibility, **not** PostgreSQL SQL, catalog, extension, or ORM parity
(`integration/pgcompat/approved-tests.txt` currently has zero approved upstream
regression tests).

## Start a server

Authentication is explicit (`Trust` is for loopback/Unix sockets only; use
`RequireTLS: true` + `SCRAM` for network listeners):

```go
database, err := driver.Open("app.vdb")
defer database.Close()

verifier, err := pgwire.NewVerifier("correct horse battery staple") // printable ASCII
server, err := pgwire.NewServer(database, pgwire.Options{
	Database:   "app",
	TLSConfig:  tlsConfig,
	RequireTLS: true,
	Auth: pgwire.SCRAM(func(user string) (pgwire.Verifier, bool) {
		return verifier, user == "app"
	}),
})
defer server.Close() // close server before database
```

For loopback testing with `pgwire.Trust()`:

```sh
psql 'postgresql://app@127.0.0.1:PORT/app?sslmode=disable' -c 'SELECT 1'
```

- Supports `SSLRequest` TLS upgrade and `SCRAM-SHA-256` (no direct TLS, MD5,
  GSS, `SCRAM-SHA-256-PLUS`, or SASLprep).
- `RequireTLS` applies to both normal startup and out-of-band `CancelRequest`.
- `NewServerWithBackend` attaches a custom `Backend` (such as the RF3 gateway)
  binding authenticated `SessionIdentity` to execution authority.

## Protocol, timeouts, and live introspection

| Area | Behavior |
| --- | --- |
| Simple & extended query | Bounded multi-statement simple batches; `Parse`/`Bind`/`Describe`/`Execute`/`Close`/`Flush`/`Sync`; named/unnamed statements & portals; `$1`..`$32767` params (do not mix `$n` and `?`) |
| Embedded transactions | `BEGIN`/`COMMIT`/`ROLLBACK`, `SAVEPOINT`/`RELEASE`/`ROLLBACK TO`; Read Committed, Repeatable Read, Serializable; `READ ONLY`/`WRITE` |
| Transaction modes | `BEGIN`, `SET TRANSACTION` (before the block's first statement; `25001` after it, `25P01` outside a block), and `SET SESSION CHARACTERISTICS AS TRANSACTION` (sets `default_transaction_*`) take the same modes: `ISOLATION LEVEL READ COMMITTED / REPEATABLE READ / SERIALIZABLE`, `READ ONLY / READ WRITE`. `READ UNCOMMITTED`, `DEFERRABLE`, and `SET TRANSACTION SNAPSHOT` are `0A000`; the backend may refuse a level it does not run |
| Timeouts & cancellation | `statement_timeout`, `idle_in_transaction_session_timeout` (FATAL `25P03`), `idle_session_timeout` (FATAL `57P05`), out-of-band `CancelRequest`, `pg_cancel_backend(pid)`, `pg_terminate_backend(pid)` |
| Virtual catalog tables | `pg_stat_activity`, `pg_stat_statements` (+ `pg_stat_statements_reset()`), `pg_roles`, `pg_tables`, `pg_views`, `pg_matviews`, `pg_indexes`, `pg_sequences`, `pg_extension`, `pg_class`, `pg_namespace`, `pg_attribute`, `pg_index`, `pg_constraint`, `pg_type`, `information_schema.{tables,columns,views,sequences,table_constraints,key_column_usage,referential_constraints}` |
| Pub/sub notifications | `LISTEN`, `UNLISTEN`, `NOTIFY`, and `pg_notify(channel, payload)` (`pgwire`-only; cross-gateway peer fanout on RF3 clusters via `ClusterNotificationBus`) |
| Session settings (`SET`/`SHOW`/`RESET`/`DISCARD ALL`) | Enforced: `search_path` (`public`), `client_encoding` and `server_encoding` (`UTF8`), `standard_conforming_strings` and `integer_datetimes` (`on`), `statement_timeout`, `idle_in_transaction_session_timeout`, `idle_session_timeout`, `default_transaction_isolation`, `default_transaction_read_only`, `vibedb.read_policy`, `vibedb.read_staleness`, `vibedb.typed_results`, `vibedb.copy_chunk_rows`. Accepted and reported with no effect on results: `application_name`, `DateStyle`, `IntervalStyle`, `TimeZone`, `extra_float_digits`, `bytea_output`, `lock_timeout`, `client_min_messages`, `synchronous_commit`, `work_mem`. Any other name is `0A000` |
| Discovery shims | Exact captured queries for `psql` 18.4 (`\l`, `\dn`, `\dt`, `\di`, `\d`, `\df`, `\du`, `\dv`), GoLand, and JDBC |

Live inspection examples:

```sql
-- pg_stat_activity columns: pid, datname, usename, application_name, client_addr, backend_start, state, query
SELECT pid, usename, state, query FROM pg_stat_activity WHERE state = 'active';

-- pg_stat_statements columns: queryid, datname, usename, calls, total_exec_time, min_exec_time, max_exec_time, mean_exec_time, rows, query
SELECT queryid, calls, mean_exec_time, rows, query
FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 10;

SELECT pg_cancel_backend(12345);
SELECT pg_terminate_backend(12345);
SELECT pg_stat_statements_reset();
```

- **Cluster endpoint (RF3 gateway backend):** Standalone writes support
  `INSERT VALUES`, `INSERT ... SELECT` (optionally `ON CONFLICT DO NOTHING`),
  `ON CONFLICT DO NOTHING/UPDATE` (including `RETURNING`), exact-PK or non-PK
  `UPDATE`/`DELETE` (including `UPDATE ... FROM`, `DELETE ... USING`,
  subqueries, CTEs, `ORDER BY`/`LIMIT`) with CAS fencing, and
  `MERGE INTO ... RETURNING`, with global `UNIQUE` index maintenance.
  With the replicated catalog, `BEGIN`…`COMMIT` (with `SAVEPOINT`,
  `ROLLBACK TO`, `RELEASE`) runs as an interactive multi-shard transaction
  (`internal/distributedtxn`) with HLC global MVCC and atomic shard-side SSI
  read-set validation under `ISOLATION LEVEL SERIALIZABLE`
  (`IsolationSerializable`). Inside a block, the gateway stages `INSERT VALUES`,
  `INSERT ... SELECT` (optionally `ON CONFLICT DO NOTHING`),
  `ON CONFLICT DO NOTHING/UPDATE` (including `RETURNING`), `UPDATE`/`DELETE`
  (including `UPDATE ... FROM`, `DELETE ... USING`, subqueries, CTEs,
  `ORDER BY`/`LIMIT`), `MERGE INTO ... RETURNING`, `COPY ... FROM STDIN`, and
  `EXPLAIN ANALYZE SELECT`, performing statement-time schema/constraint
  validation (`23502`/`23514`) and global `UNIQUE` index maintenance; nothing in
  a block ever commits on its own. `INSERT ... SELECT ... ON CONFLICT DO UPDATE`
  is refused with `0A000` (standalone and inside a block). Interactive
  transactions are bounded by coordinator idle and lifetime reaping
  (`DistributedTxnIdleTimeout` default `5m`, `DistributedTxnMaxLifetime`
  default `30m`), surfacing expired transactions as SQLSTATE `25P03`. A block
  commits at most 256 written rows per table per shard group
  (`replicatedstate.MaxDistinctMutations`); past that, `COMMIT` fails with
  `40001`. Cluster distributed pessimistic row locking supports
  `SELECT ... FOR UPDATE / FOR NO KEY UPDATE / FOR SHARE / FOR KEY SHARE`
  (including `OF <tables>`, `NOWAIT`, and `SKIP LOCKED`) via shard-leader
  linearizable locks (native wire Op-18), Wait-Die deadlock detection (`40P01`),
  `lock_timeout` (`55P03`), savepoint lock release, and post-lock digest-CAS
  fencing across Raft failover. Default autocommit `COPY ... FROM STDIN` is
  one atomic transaction of at most 256 rows (`54000` past it with nothing
  written); `SET vibedb.copy_chunk_rows = N` enables streaming multi-chunk
  `COPY FROM` past the 256-row cap. A gateway without the replicated catalog
  rejects explicit multi-statement write transactions and `COPY FROM`.
- **Cluster DDL, RBAC, temp tables & extensions:** `CREATE TABLE` with exactly
  one single-column `PRIMARY KEY`, column types, `NOT NULL`, literal/expression
  `DEFAULT` (including `DEFAULT nextval(...)`), column/table `CHECK`,
  single-column `UNIQUE` (lowered to colocated global unique indexes),
  single-column `REFERENCES`/`FOREIGN KEY` (`RESTRICT`/`NO ACTION`/`CASCADE`/
  `SET NULL`), `SERIAL`/`BIGSERIAL`/`SMALLSERIAL`,
  `GENERATED ALWAYS/BY DEFAULT AS IDENTITY`, and
  `GENERATED ALWAYS AS (...) STORED`; online single-column
  `CREATE UNIQUE INDEX` on populated tables (with SQL-standard multiple
  `NULL`s and online backfill) as well as non-unique `CREATE INDEX` and
  `DROP INDEX`; full `ALTER TABLE` (`ADD COLUMN` of a nullable, unconstrained
  column — an existing column is `42701`, `DROP COLUMN`, `RENAME TO`,
  `RENAME COLUMN`, `RENAME CONSTRAINT`, `ADD CONSTRAINT` (`CHECK`),
  `DROP CONSTRAINT`, `ALTER COLUMN SET/DROP DEFAULT`, `SET/DROP NOT NULL`, and
  `ALTER COLUMN TYPE [USING ...]`); standalone distributed sequences
  (`CREATE`/`ALTER`/`DROP SEQUENCE`, `nextval`/`currval`/`lastval`/`setval`,
  `DEFAULT nextval(...)`, `pg_sequences`); views (with transparent single-table
  view inlining for shard pruning and pushdown) and distributed materialized
  views (`CREATE`/`REFRESH [CONCURRENTLY]`/`DROP MATERIALIZED VIEW`,
  `pg_matviews`); `DROP TABLE`; `TRUNCATE`; `CREATE TABLE ... AS SELECT`;
  distributed `ANALYZE [table [(cols)]]`; cross-gateway distributed
  `LISTEN`/`UNLISTEN`/`NOTIFY`/`pg_notify`; cluster-wide durable CAS RBAC
  (`CREATE`/`ALTER`/`DROP ROLE`, `GRANT`/`REVOKE`, SCRAM login, `pg_roles`,
  `\du`); session-scoped temporary tables (`CREATE TEMP TABLE ... ON COMMIT
  PRESERVE ROWS | DELETE ROWS | DROP`); `CREATE`/`DROP EXTENSION` (`ext/`); and
  transactional DDL (`BEGIN ... COMMIT`/`ROLLBACK`/`SAVEPOINT`) staged in a
  session shadow catalog with savepoint restore and zero-RPC rollback. Refused
  with `0A000`: composite or missing primary keys, multi-column
  `UNIQUE`/`FOREIGN KEY`, multi-column or partial/`INCLUDE`
  `CREATE UNIQUE INDEX`, `CREATE TABLE ... USING`,
  `ALTER TABLE ADD CONSTRAINT FOREIGN KEY`, and `ALTER TABLE ADD COLUMN` with
  `NOT NULL`/defaults/constraints. A schema
  DDL or `DROP TABLE` returns only after every transaction prepared on the
  table's groups has settled; while it drains a group, a write that would
  prepare or apply there fails with `40001`. Such a write, if it coordinates
  from that group, still delays the DDL until its abort is settled there.
  A schema rollout issued concurrently with writes or another rollout on the
  same table can fail with retryable `40001` (`schemainstall.ErrConflict`) and
  succeeds when retried ([exactly-once writes](../design/exactly-once-writes.md)).
- **Read policy:** `SET vibedb.read_policy = 'strong' | 'follower' | 'stale'`
  (case-insensitive, default `strong`; also `SHOW`, `RESET`, `RESET ALL`,
  `DISCARD ALL`, and the startup packet). `follower` serves the session's
  read-only `SELECT`s outside explicit transaction blocks as
  [linearizable follower reads](../design/reads-and-time.md#linearizable-follower-reads);
  `stale` serves them as
  [bounded-staleness reads](../design/reads-and-time.md#bounded-staleness-follower-reads)
  at a cut of now − `vibedb.read_staleness`. Under either, writes, DDL, the
  reads a write issues, and every statement inside
  `BEGIN`…`COMMIT` stay on the leader. Any other value is `22023`; changing
  it inside a transaction block is `25001` (`RESET ALL` only when it would
  change the value); a backend that cannot serve replica reads (embedded,
  single-copy, or distributed-snapshot reads) refuses `follower` and `stale`
  with `0A000`. A `follower` read, or a `stale` read whose cut no replica has
  closed, needs a leader barrier; while its group has no reachable leader it
  fails with `40001` (`gateway: replicated shard has no reachable leader`),
  never with a read-cut-not-closed error.
- **Read staleness:** `SET vibedb.read_staleness = '3s'` is the bound `stale`
  reads use (default `3s`, minimum `700ms`). The syntax is
  `statement_timeout`'s: an integer with an optional `ms`, `s`, `min`, `h`,
  or `d` unit, milliseconds when bare, echoed by `SHOW` as given. It may be
  set under any policy and takes effect once the policy is `stale`; the
  backend validates it when it is set. Zero, negative, unparseable, and
  below-minimum values are `22023` (the message states the minimum); it
  follows `vibedb.read_policy` for `25001`, `RESET`, `RESET ALL`,
  `DISCARD ALL`, and the startup packet. The embedded backend, which has no
  replica reads, accepts only the default and refuses any other bound with
  `0A000`.
  No other dotted name is accepted.
- **Errors & SQLSTATEs:** `42601` syntax, `42P01` unknown table (on the
  cluster endpoint too, for every statement kind and at Parse when the
  statement names the table), `0A000` unsupported, `23502`
  `NOT NULL` violation, `23503` foreign key violation, `23505` unique, `23514`
  check constraint or a value of the wrong column type, `23P01` exclusion
  constraint violation (bi-temporal `DATERANGE` `EXCLUDE USING gist`), `40001`
  serialization, `40P01` deadlock detected (Wait-Die row lock conflict), `55P03`
  lock not available (`NOWAIT` / `lock_timeout`), `54000` resource cap, `53200` node memory (a share
  refusal, a shed statement, a tripped memory watermark at the gateway or
  an RF3 shard, a shard whose in-flight frame budget could not hold the
  request, a shard read whose bounded read admission stayed full
  through the gateway's retries, or a cluster write that could not reserve
  its request execution memory before its deadline, in which case nothing
  was written; retry later), `53100` free-disk watermark (retry later),
  `57014` cancellation/timeout, `08P01`
  protocol violation, `40003` unknown outcome (reconnect and reconcile; never
  blind-retry). On the cluster endpoint, data refusals report the same codes
  both at statement execution time inside interactive blocks and on shard
  apply: a duplicate primary key or unique index value is `23505` (the message
  names the index when the table has one), a missing or null `NOT NULL` column
  `23502`, a foreign key violation `23503`, and a `CHECK` violation or value of
  the wrong type `23514`. Such a write fails identically on
  every retry and is never retried by the gateway. `40001` stays the code for
  concurrency: a block that lost a write-write race, a row held by another
  transaction's intent, or a failed compare-and-set. When a replica group
  stays unavailable through the gateway's own retries (no reachable leader,
  a stale serving fence, or a replica below the requested applied index),
  the class states what is proven: `40001` means proven not applied, so the
  same statement can be retried unchanged; `40003` means it may have
  applied. A read is always `40001`, since a read applies nothing; inside a
  transaction block that buffers its writes the block's writes are only sent
  at `COMMIT`, so the `40001` aborts the block with nothing applied and the
  whole block can be retried. An autocommit write is `40001` only when every
  execution of its one durable request reported it was never admitted
  (including a request lane that could not be opened); the endpoint's write
  outbox then holds nothing of the statement, so a retry is the only
  application. A write whose request may have been admitted (one that lost
  its group after the request was sent), a read-then-write rewrite, and a
  block's `COMMIT` are `40003`; the outbox keeps such a request and settles
  it exactly once before the next write. A statement whose route a split,
  move or catalog step changed under it (its shard now resolves to another
  group or allocation, or its request's target route no longer matches)
  follows the same rule: `40001` when nothing was admitted or for a read,
  `40003` for a write that may have applied, and `40001` too for a request
  refused before admission because its catalog generation differs from the
  request ledger's topology. A statement planned while its shard's replicas have applied a
  split or move step that this gateway's catalog does not publish yet waits
  for that publication and is planned again; if it does not arrive before
  the gateway's request deadline the statement is `40001`, never admitted.
  A statement whose own `statement_timeout` or cancellation fired
  keeps `57014`, except a write that may have applied, which is `40003`.
  A statement whose execution budget elapsed on a shard is `57014` as well.

## Parameters, results, and default bounds

- **Accepted parameter OIDs:** `bool`, `int2`/`int4`/`int8`, `float4`/`float8`,
  `numeric` (text and binary), `date`, `time`, `timestamp`, `timestamptz`,
  `uuid`, `bytea` (text and binary, plus raw document slot),
  `text`/`varchar`/`bpchar`/`name`/`unknown`, and `json`/`jsonb` (binary v1).
  Text and binary `numeric` bind as exact JSON decimals; strings must be valid
  UTF-8 without NUL.
- **Result OIDs & `RowDescription`:** A plain projection of a column, declared
  or not, returns JSON OID 114 by default, so a text value arrives as its JSON
  string literal (`"ada"`); so do exact numbers and `SUM`/`AVG`/`MIN`/`MAX`.
  `COUNT` and integer windows return `int8`; expressions with a SQL scalar type,
  such as `CAST(x AS TEXT)` or a comparison, return native `text`/`bool`, and
  `SET vibedb.typed_results = on` emits native PostgreSQL text and binary wire
  OIDs. `RowDescription` populates real deterministic `pg_class.oid` table OIDs
  and 1-based `pg_attribute.attnum` attribute numbers for resolved table and
  view columns (zero for computed expressions). Complete results are
  preflighted before sending the first `DataRow`.
- **Idle sessions:** as in PostgreSQL, a session waiting for its next
  statement is never closed unless it sets `idle_session_timeout` (outside a
  transaction block, FATAL `57P05`) or `idle_in_transaction_session_timeout`
  (inside one, FATAL `25P03`); both default to `0`, take
  `statement_timeout`'s syntax, and the FATAL is sent before the connection
  closes. `Options.IdleSessionTimeout` sets the value a session starts with and
  `RESET` restores; the cluster endpoint leaves it at `0`. A dead peer on an
  idle session is found by TCP keepalive, which pgwire enables on every TCP
  connection (15 s idle, 15 s interval, 9 probes: at most 150 s).
- **Bounds:** 128 connections (`-1` disables); 10 s startup / 30 s write
  timeouts; once the first byte of a message arrives the rest must arrive
  within 5 min (`Options.MessageReadTimeout`), which also bounds each wait for
  the next `CopyData` in `COPY FROM STDIN`, and expiry is FATAL `08P01`;
  100,000 rows & 64 MiB result / 64 MiB intermediates; 16 MiB
  message/DataRow/RowDescription; 1,024 statements/portals/columns; 32,767 Bind
  params. Configure `Options.MaxStatementStats` (`-1` disables) for
  `pg_stat_statements`.

## Limitations

- Not full upstream PostgreSQL: no file-path `COPY`, logical replication, large
  objects, holdable cursors, or arbitrary `pg_catalog` joins. Both the embedded
  server and the cluster endpoint support `LISTEN`/`UNLISTEN`/`NOTIFY`/
  `pg_notify`, views and materialized views, sequences, foreign keys, generated
  columns, `MERGE INTO`, `ANALYZE`, built-in `ext/` extensions, session
  temporary tables (`ON COMMIT`), transactional DDL, distributed pessimistic row
  locks (`FOR UPDATE`/`SKIP LOCKED`/`NOWAIT`), durable SQL roles & RBAC, and
  PG16 `pg_dump` import (`vibedb import`).
- `pg_catalog` & `information_schema`: both the embedded engine and the cluster
  endpoint expose SQL-queryable `pg_catalog.*` (`pg_class`, `pg_namespace`,
  `pg_attribute`, `pg_index`, `pg_constraint`, `pg_type`, `pg_roles`,
  `pg_tables`, `pg_views`, `pg_matviews`, `pg_sequences`, `pg_extension`) and
  `information_schema.*` virtual tables alongside the captured `psql` discovery
  shims.
- Native wire OIDs & streaming `COPY`: `SET vibedb.typed_results = on` emits
  native PostgreSQL text and binary wire OIDs (`text`, `int8`, `float8`, `bool`,
  `date`, `time`, `timestamp`, `timestamptz`, `uuid`, `bytea`, `numeric`), and
  `SET vibedb.copy_chunk_rows = N` enables streaming multi-chunk `COPY FROM`
  past the 256-row atomic cap on cluster endpoints.
- CI runs `pgx` v5, `lib/pq`, and `psql` 18.4 against the embedded server, and
  `pgx` v5 against the cluster endpoint started by `vibedb cluster dev
  --pg-listen` (`integration/pgclient`). The JDBC 42.7.3 probe in
  `integration/jdbc` is run by hand.

## Source map

- Server, startup, TLS, SCRAM: [pgwire/server.go](../../pgwire/server.go), [pgwire/session.go](../../pgwire/session.go), [pgwire/scram.go](../../pgwire/scram.go)
- Extended protocol, rows, errors: [pgwire/extended.go](../../pgwire/extended.go), [pgwire/rows.go](../../pgwire/rows.go), [pgwire/pgerror.go](../../pgwire/pgerror.go)
- Commands, shims & virtual tables: [pgwire/command.go](../../pgwire/command.go), [pgwire/catalog_shim.go](../../pgwire/catalog_shim.go), [pgwire/catalog_virtual_tables.go](../../pgwire/catalog_virtual_tables.go)
- Gateway RF3 writes & tests: [gateway/pgwire_write.go](../../gateway/pgwire_write.go), [integration/pgclient/pgclient_test.go](../../integration/pgclient/pgclient_test.go)
