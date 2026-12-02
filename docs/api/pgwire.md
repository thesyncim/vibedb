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
| Timeouts & cancellation | `statement_timeout`, `idle_in_transaction_session_timeout`, out-of-band `CancelRequest`, `pg_cancel_backend(pid)`, `pg_terminate_backend(pid)` |
| Virtual catalog tables | `pg_stat_activity`, `pg_stat_statements` (+ `pg_stat_statements_reset()`), `pg_tables`, `pg_views`, `pg_indexes`, `pg_sequences`, `information_schema.{tables,columns,views,sequences,table_constraints,key_column_usage,referential_constraints}` |
| Pub/sub notifications | `LISTEN`, `UNLISTEN`, `NOTIFY`, and `pg_notify(channel, payload)` (`pgwire`-only) |
| Session settings (`SET`/`SHOW`/`RESET`/`DISCARD ALL`) | Enforced: `search_path` (`public`), `client_encoding` and `server_encoding` (`UTF8`), `standard_conforming_strings` and `integer_datetimes` (`on`), `statement_timeout`, `idle_in_transaction_session_timeout`, `default_transaction_isolation`, `default_transaction_read_only`, `vibedb.read_policy`, `vibedb.read_staleness`. Accepted and reported with no effect on results: `application_name`, `DateStyle`, `IntervalStyle`, `TimeZone`, `extra_float_digits`, `bytea_output`, `lock_timeout`, `client_min_messages`, `synchronous_commit`, `work_mem`. Any other name is `0A000` |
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
  `ROLLBACK TO`, `RELEASE`) runs as an interactive transaction: statements
  stage their writes in the gateway and nothing reaches a shard before
  `COMMIT`, which lowers the block to one durable request on the replicated
  request ledger and returns success only when the ledger terminal says
  committed ([interactive transactions](../design/distributed-transactions.md#interactive-transactions)).
  - *Isolation:* `READ COMMITTED` is the default and what
    `SHOW transaction_isolation` reports: each statement reads the latest
    committed row, and every row the block writes commits only if it still
    holds the value the block last observed for it, so a lost update fails
    `COMMIT` with `40001` while write skew commits. `SERIALIZABLE`
    additionally validates at `COMMIT` every row read by exact primary key,
    read-only blocks included; any other read (a scan, a predicate, a join)
    is refused with `0A000` because it cannot be validated, so there is no
    phantom protection. Validation is at commit, not a snapshot: a block that
    later aborts may have seen rows that were never committed together.
    `REPEATABLE READ` (in `BEGIN`, `SET TRANSACTION`, or as
    `default_transaction_isolation` when the block begins) is refused with
    `0A000`.
  - *Statements:* a block stages `INSERT VALUES` (optionally
    `ON CONFLICT DO NOTHING`) and `UPDATE`/`DELETE` whose condition reads
    only the target row; `INSERT ... SELECT`, `ON CONFLICT DO UPDATE`,
    `UPDATE ... FROM`, `DELETE ... USING`, a subquery in the condition,
    `ORDER BY`/`LIMIT` on a mutation, and `EXPLAIN ANALYZE` are refused with
    `0A000` and the block is failed (`25P02`) until `ROLLBACK`; nothing in a
    block ever commits on its own. Global indexes are maintained at `COMMIT`;
    two rows of one block claiming one unique entry fail the statement with
    `23505`.
  - *Size:* one block holds at most 64 distinct keys per table (or index
    relation) per shard group (`replicatedstate.MaxDistinctMutations`),
    counting written rows, `SERIALIZABLE`-validated reads, and global-index
    entries, and every wave of its request must fit 16 MiB. The statement
    that would exceed either fails with `54000` and the block is failed.
  - *`COMMIT` outcomes:* `23505` when a row the block inserts already exists
    or a unique-index entry it writes is owned by another row, whether that
    row was committed before the block or by a concurrent transaction that
    committed first; the shard reports this only to the gateway that drives
    the request, so a `COMMIT` whose request another gateway's recovery
    finished reports `40001` instead. `40001` when a guarded or validated row
    changed or the request expired before executing (nothing applied; retry
    the block). `53000` when the request ledger is full or every issuer lane of
    the gateway is pinned behind an unfinished request, `53200` when the
    gateway could not reserve the request's execution memory before the
    deadline (nothing was written; retry later), `XX000` when the
    gateway's issuer lane can never admit a request (its stored identity is
    invalid or its sequence space is spent), and `40001` when the ledger did
    not admit the request for another reason (unavailable, or it refused the
    Create): nothing was admitted, so retry the block. `40003` when the gateway could
    not learn the outcome, for example a lost reply, or a retried Create whose
    first attempt was ambiguous: the request still reaches its terminal
    through any gateway's recovery, so verify by reading before retrying. A
    read inside a block that meets another request's in-flight commit
    retries briefly, then fails with `40001`; a commit's intents cover whole
    virtual buckets, so this can name a row nobody is writing.
  `SELECT ... FOR UPDATE/NO KEY UPDATE/SHARE/KEY SHARE` (with or without
  `NOWAIT`/`SKIP LOCKED`) is `0A000`, standalone and inside a block: the
  cluster takes no row locks. `COPY ... FROM STDIN` is one atomic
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
  inside a block. The embedded engine implements all of these.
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
  single-copy, or one whose every read runs in an interactive transaction) refuses `follower` and `stale`
  with `0A000`. A `follower` read, or a `stale` read whose cut no replica has
  closed, needs a leader barrier; while its group has no reachable leader it
  fails with `XX000` (`gateway: replicated shard has no reachable leader`),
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
  refusal, a shed statement, or a tripped memory watermark at the gateway or
  an RF3 shard; retry later), `53100` free-disk watermark (retry later),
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
  transaction's intent, or a failed compare-and-set.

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
- **Bounds:** 128 connections (`-1` disables); 10 s startup / 30 s write / 5 min
  idle timeouts; 100,000 rows & 64 MiB result / 64 MiB intermediates; 16 MiB
  message/DataRow/RowDescription; 1,024 statements/portals/columns; 32,767 Bind
  params. Configure `Options.MaxStatementStats` (`-1` disables) for
  `pg_stat_statements`.

## Limitations

- Not PostgreSQL: no file-path `COPY`, logical replication, large objects,
  extensions, holdable cursors, or arbitrary `pg_catalog` joins. The embedded
  server also supports `LISTEN`/`UNLISTEN`/`NOTIFY`/`pg_notify`, materialized
  views, sequences, foreign keys, generated columns, `MERGE INTO`, and RBAC.
- `pg_catalog`: the embedded engine has SQL-queryable `pg_catalog` tables. The
  cluster endpoint answers only the virtual tables above and the captured
  discovery shims; another `pg_catalog` relation (such as `pg_class`) does
  not exist there and fails with `42P01`.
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
