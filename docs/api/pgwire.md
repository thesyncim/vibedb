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
| Timeouts & cancellation | `statement_timeout`, `idle_in_transaction_session_timeout`, out-of-band `CancelRequest`, `pg_cancel_backend(pid)`, `pg_terminate_backend(pid)` |
| Virtual catalog tables | `pg_stat_activity`, `pg_stat_statements` (+ `pg_stat_statements_reset()`), `pg_tables`, `pg_views`, `pg_indexes`, `pg_sequences`, `information_schema.{tables,columns,views,sequences,table_constraints,key_column_usage,referential_constraints}` |
| Pub/sub notifications | `LISTEN`, `UNLISTEN`, `NOTIFY`, and `pg_notify(channel, payload)` (`pgwire`-only) |
| Session settings (`SET`/`SHOW`/`RESET`/`DISCARD ALL`) | `search_path` (`public`), `application_name`, `client_encoding` (`UTF8`), `DateStyle`, `IntervalStyle`, `TimeZone`, `extra_float_digits`, `standard_conforming_strings` (`on`), `bytea_output`, `statement_timeout`, `idle_in_transaction_session_timeout`, `vibedb.read_policy`, `vibedb.read_staleness` |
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

- **RF3 gateway backend:** Autocommit-only for SQL writes (`INSERT VALUES`,
  branch-aware `ON CONFLICT DO NOTHING/UPDATE`, `INSERT ... SELECT`, and
  exact-PK or non-PK `UPDATE`/`DELETE` with CAS fencing, without `RETURNING`).
  With the replicated catalog, `BEGIN`…`COMMIT` (with `SAVEPOINT`,
  `ROLLBACK TO`, `RELEASE`) runs as an interactive multi-shard transaction
  (`internal/distributedtxn`); no process-level fault test covers it. A
  gateway without the replicated catalog rejects explicit multi-statement
  write transactions.
- **Read policy:** `SET vibedb.read_policy = 'strong' | 'follower' | 'stale'`
  (case-insensitive, default `strong`; also `SHOW`, `RESET`, `RESET ALL`,
  `DISCARD ALL`, and the startup packet). `follower` serves the session's
  read-only `SELECT`s outside explicit transaction blocks as
  [linearizable follower reads](../design/reads-and-time.md#linearizable-follower-reads);
  `stale` serves them as
  [bounded-staleness reads](../design/reads-and-time.md#bounded-staleness-follower-reads)
  at a cut of now − `vibedb.read_staleness`. Under either, writes, DDL, the
  reads a write issues, locking `SELECT`s, and every statement inside
  `BEGIN`…`COMMIT` stay on the leader. Any other value is `22023`; changing
  it inside a transaction block is `25001` (`RESET ALL` only when it would
  change the value); a backend that cannot serve replica reads (embedded,
  single-copy, or distributed-snapshot reads) refuses `follower` and `stale`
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
- **Errors & SQLSTATEs:** `42601` syntax, `0A000` unsupported, `23503` foreign
  key violation, `23505` unique, `23514` check constraint, `40001`
  serialization, `54000` resource cap, `57014` cancellation/timeout, `08P01`
  protocol violation, `40003` unknown outcome (reconnect and reconcile; never
  blind-retry).

## Parameters, results, and default bounds

- **Accepted parameter OIDs:** `bool`, `int2`/`int4`/`int8`, `float4`/`float8`,
  text `numeric` (no binary `numeric`), `text`/`varchar`/`bpchar`/`name`/`unknown`,
  `bytea` (document slot only), `json`/`jsonb` (binary v1). Text numbers bind
  as exact JSON decimals; strings must be valid UTF-8 without NUL.
- **Result OIDs:** Schemaless values, exact numbers, and `SUM`/`AVG`/`MIN`/`MAX`
  return JSON OID 114; `COUNT` and integer windows return `int8`; typed
  bool/text columns return native OIDs. Complete results are preflighted before
  sending the first `DataRow`.
- **Bounds:** 128 connections (`-1` disables); 10 s startup / 30 s write / 5 min
  idle timeouts; 100,000 rows & 64 MiB result / 64 MiB intermediates; 16 MiB
  message/DataRow/RowDescription; 1,024 statements/portals/columns; 32,767 Bind
  params. Configure `Options.MaxStatementStats` (`-1` disables) for
  `pg_stat_statements`.

## Limitations

- Not PostgreSQL: no file-path `COPY`, logical replication, large objects,
  extensions, holdable cursors, or arbitrary `pg_catalog` joins (`LISTEN`/
  `UNLISTEN`/`NOTIFY`/`pg_notify`, materialized views, sequences, foreign keys,
  generated columns, `MERGE INTO`, and RBAC are supported).
- `RowDescription` reports zero table OID and attribute number.
- CI runs `pgx` v5, `lib/pq`, and `psql` 18.4 against it (`integration/pgclient`).
  The JDBC 42.7.3 probe in `integration/jdbc` is run by hand.

## Source map

- Server, startup, TLS, SCRAM: [pgwire/server.go](../../pgwire/server.go), [pgwire/session.go](../../pgwire/session.go), [pgwire/scram.go](../../pgwire/scram.go)
- Extended protocol, rows, errors: [pgwire/extended.go](../../pgwire/extended.go), [pgwire/rows.go](../../pgwire/rows.go), [pgwire/pgerror.go](../../pgwire/pgerror.go)
- Commands, shims & virtual tables: [pgwire/command.go](../../pgwire/command.go), [pgwire/catalog_shim.go](../../pgwire/catalog_shim.go), [pgwire/catalog_virtual_tables.go](../../pgwire/catalog_virtual_tables.go)
- Gateway RF3 writes & tests: [gateway/pgwire_write.go](../../gateway/pgwire_write.go), [integration/pgclient/pgclient_test.go](../../integration/pgclient/pgclient_test.go)
