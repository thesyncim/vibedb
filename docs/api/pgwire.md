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
| Virtual catalog tables | `pg_stat_activity`, `pg_stat_statements` (+ `pg_stat_statements_reset()`), `pg_tables`, `pg_views`, `pg_indexes`, `pg_sequences`, `information_schema.{tables,columns,views,sequences,table_constraints,key_column_usage,referential_constraints}` |
| Pub/sub notifications | `LISTEN`, `UNLISTEN`, `NOTIFY`, and `pg_notify(channel, payload)` (`pgwire`-only) |
| Session settings (`SET`/`SHOW`/`RESET`/`DISCARD ALL`) | Enforced: `search_path` (`public`), `client_encoding` and `server_encoding` (`UTF8`), `standard_conforming_strings` and `integer_datetimes` (`on`), `statement_timeout`, `idle_in_transaction_session_timeout`, `idle_session_timeout`, `default_transaction_isolation`, `default_transaction_read_only`, `vibedb.read_policy`, `vibedb.read_staleness`. Accepted and reported with no effect on results: `application_name`, `DateStyle`, `IntervalStyle`, `TimeZone`, `extra_float_digits`, `bytea_output`, `lock_timeout`, `client_min_messages`, `synchronous_commit`, `work_mem`. Any other name is `0A000` |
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

- **Cluster endpoint (RF3 gateway backend):** A standalone write is one
  durable statement: `INSERT VALUES`, branch-aware primary-key
  `ON CONFLICT DO NOTHING/UPDATE`, `INSERT ... SELECT`, and exact-PK or
  non-PK `UPDATE`/`DELETE` with CAS fencing. `RETURNING` (not with
  `ON CONFLICT`) returns every written row; a standalone `INSERT ... VALUES`
  or exact-PK `UPDATE` with `RETURNING` runs in its own interactive
  transaction, because the durable direct path does not carry its rows.
  With the replicated catalog, `BEGIN`…`COMMIT` (with `SAVEPOINT`,
  `ROLLBACK TO`, `RELEASE`) runs as an interactive multi-shard transaction
  (`internal/distributedtxn`). Inside it, the block stages `INSERT VALUES`
  (optionally `ON CONFLICT DO NOTHING`) and `UPDATE`/`DELETE` whose condition
  reads only the target row; `INSERT ... SELECT`, `ON CONFLICT DO UPDATE`,
  `UPDATE ... FROM`, `DELETE ... USING`, a subquery in the condition,
  `ORDER BY`/`LIMIT` on a mutation, and `EXPLAIN ANALYZE` are refused with
  `0A000` and the block is failed (`25P02`) until `ROLLBACK`; nothing in a
  block ever commits on its own. A block commits at most 64 written rows per
  table per shard group (`replicatedstate.MaxDistinctMutations`); past that,
  `COMMIT` fails with `40001`. `SELECT ... FOR UPDATE/NO KEY UPDATE/SHARE/KEY
  SHARE` (with or without `NOWAIT`/`SKIP LOCKED`) is `0A000`, standalone and
  inside a block: the cluster takes no row locks, and a standalone write to a
  row a block read does not stop that block from committing. `COPY ... FROM STDIN` is one atomic
  transaction of at most 64 rows; a larger load is `54000` with nothing
  written. A gateway without the replicated catalog rejects explicit
  multi-statement write transactions and `COPY FROM`.
- **Cluster DDL:** `CREATE TABLE` with exactly one single-column
  `PRIMARY KEY` and column types with optional `NOT NULL`; `ALTER TABLE ...
  ADD COLUMN` of a nullable, unconstrained column (an existing column is
  `42701`); `CREATE INDEX` (not
  `UNIQUE`); `DROP INDEX`; `DROP TABLE`; `TRUNCATE`; `CREATE TABLE ... AS
  SELECT`; views. Refused with `0A000`: `DEFAULT`, `CHECK`, `UNIQUE`,
  `REFERENCES`/`FOREIGN KEY`, `SERIAL`, `GENERATED ... AS IDENTITY`,
  `GENERATED ALWAYS AS (...) STORED`, composite or missing primary keys,
  `USING`, every `ALTER TABLE` action except `ADD COLUMN`, sequences, and DDL
  inside a block. The embedded engine implements all of these. A schema DDL
  or `DROP TABLE` returns only after every transaction prepared on the
  table's groups has settled; while it drains a group, a write that would
  prepare or apply there fails with `40001`. Such a write, if it coordinates
  from that group, still delays the DDL until its abort is settled there.
  An `ALTER TABLE ... ADD COLUMN`
  issued while writes to the same table are running can fail with `XX000`
  (`schemainstall: request conflicts with durable state`) and succeeds when
  retried ([exactly-once writes](../design/exactly-once-writes.md)).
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
  check constraint or a value of the wrong column type, `40001`
  serialization, `54000` resource cap, `53200` node memory (a share
  refusal, a shed statement, a tripped memory watermark at the gateway or
  an RF3 shard, a shard whose in-flight frame budget could not hold the
  request, a shard read whose bounded read admission stayed full
  through the gateway's retries, or a cluster write that could not reserve
  its request execution memory before its deadline, in which case nothing
  was written; retry later), `53100` free-disk watermark (retry later),
  `57014` cancellation/timeout, `08P01`
  protocol violation, `40003` unknown outcome (reconnect and reconcile; never
  blind-retry). On the cluster endpoint the shard reports a write it refuses
  for its data with the same codes, whether the write is a standalone
  statement or a block's `COMMIT`: a duplicate primary key or a value a
  provisioned unique index already holds is `23505` (the message names the
  index when the table has one), a missing or null `NOT NULL` column `23502`,
  and a value of the wrong type `23514`. Such a write fails identically on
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

## Parameters, results, and default bounds

- **Accepted parameter OIDs:** `bool`, `int2`/`int4`/`int8`, `float4`/`float8`,
  text `numeric` (no binary `numeric`), `text`/`varchar`/`bpchar`/`name`/`unknown`,
  `bytea` (document slot only), `json`/`jsonb` (binary v1). Text numbers bind
  as exact JSON decimals; strings must be valid UTF-8 without NUL.
- **Result OIDs:** A plain projection of a column, declared or not, returns
  JSON OID 114, so a text value arrives as its JSON string literal (`"ada"`);
  so do exact numbers and `SUM`/`AVG`/`MIN`/`MAX`. `COUNT` and integer windows
  return `int8`; expressions with a SQL scalar type, such as `CAST(x AS TEXT)`
  or a comparison, return native `text`/`bool`. Complete results are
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

- Not PostgreSQL: no file-path `COPY`, logical replication, large objects,
  extensions, holdable cursors, or arbitrary `pg_catalog` joins. The embedded
  server also supports `LISTEN`/`UNLISTEN`/`NOTIFY`/`pg_notify`, materialized
  views, sequences, foreign keys, generated columns, `MERGE INTO`, and RBAC.
- `pg_catalog`: both the embedded engine and the cluster endpoint expose
  SQL-queryable `pg_catalog.*` virtual tables (`pg_class`, `pg_namespace`,
  `pg_attribute`, `pg_index`, `pg_constraint`, `pg_type`, `pg_tables`,
  `pg_views`, etc.) alongside the captured `psql` discovery shims.
- Native wire OIDs & streaming `COPY`: `SET vibedb.typed_results = on` emits
  native PostgreSQL text and binary wire OIDs (`text`, `int8`, `float8`, `bool`,
  `date`, `time`, `timestamp`, `timestamptz`, `uuid`, `bytea`, `numeric`), and
  `SET vibedb.copy_chunk_rows = N` enables streaming multi-chunk `COPY FROM`
  past the 64-row atomic cap on cluster endpoints.
- `RowDescription` reports zero table OID and attribute number.
- CI runs `pgx` v5, `lib/pq`, and `psql` 18.4 against the embedded server, and
  `pgx` v5 against the cluster endpoint started by `vibedb cluster dev
  --pg-listen` (`integration/pgclient`). The JDBC 42.7.3 probe in
  `integration/jdbc` is run by hand.

## Source map

- Server, startup, TLS, SCRAM: [pgwire/server.go](../../pgwire/server.go), [pgwire/session.go](../../pgwire/session.go), [pgwire/scram.go](../../pgwire/scram.go)
- Extended protocol, rows, errors: [pgwire/extended.go](../../pgwire/extended.go), [pgwire/rows.go](../../pgwire/rows.go), [pgwire/pgerror.go](../../pgwire/pgerror.go)
- Commands, shims & virtual tables: [pgwire/command.go](../../pgwire/command.go), [pgwire/catalog_shim.go](../../pgwire/catalog_shim.go), [pgwire/catalog_virtual_tables.go](../../pgwire/catalog_virtual_tables.go)
- Gateway RF3 writes & tests: [gateway/pgwire_write.go](../../gateway/pgwire_write.go), [integration/pgclient/pgclient_test.go](../../integration/pgclient/pgclient_test.go)
