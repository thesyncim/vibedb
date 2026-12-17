# PostgreSQL wire adapter

[Documentation](../README.md) / [API guides](README.md) · [Stability](../status.md)

Connect a PostgreSQL v3 client to an embedded SQL catalog or an RF3 gateway.
The server reports `16.0` during startup. Review the
[compatibility limits](../status.md#postgresql-compatibility), check the
[SQL dialect](../reference/sql.md) and test client type conversions.
For a running example, [start a local cluster](../operations/local-cluster.md).

## Start a server

Authentication is explicit (`Trust` is for loopback/Unix sockets only; use
`RequireTLS: true` + `SCRAM` for network listeners):

```go
database, err := driver.Open("app.vdb")
if err != nil {
	return err
}
defer database.Close()

verifier, err := pgwire.NewVerifier("correct horse battery staple") // printable ASCII
if err != nil {
	return err
}
server, err := pgwire.NewServer(database, pgwire.Options{
	Database:   "app",
	TLSConfig:  tlsConfig,
	RequireTLS: true,
	Auth: pgwire.SCRAM(func(user string) (pgwire.Verifier, bool) {
		return verifier, user == "app"
	}),
})
if err != nil {
	return err
}
defer server.Close() // close server before database
return server.Serve(listener)
```

The example expects a configured `tlsConfig` and an open `net.Listener`.
For a separate loopback server configured with `pgwire.Trust()`, replace
`PORT` with its listening port and run this check.

```sh
psql 'postgresql://app@127.0.0.1:PORT/app?sslmode=disable' -c 'SELECT 1'
```

- Supports `SSLRequest` TLS upgrade and `SCRAM-SHA-256` (no direct TLS, MD5,
  GSS, `SCRAM-SHA-256-PLUS`, or SASLprep).
- `RequireTLS` applies to both normal startup and out-of-band `CancelRequest`.
- `NewServerWithBackend` attaches a custom `Backend` (such as the RF3 gateway)
  binding authenticated `SessionIdentity` to execution authority.

## Bun connections

To use [Bun](sql.md#bun-orm) over TCP, pass the server's PostgreSQL URL as
`dsn`. Enable typed results on **each connection** so model fields receive
PostgreSQL values. A single `SET` on the pool only updates one session.

```go
pool := sql.OpenDB(pgdriver.NewConnector(
    pgdriver.WithDSN(dsn),
    pgdriver.WithConnParams(map[string]any{"vibedb.typed_results": "on"}),
))
db := bun.NewDB(pool, pgdialect.New())
defer db.Close()
```

The connector is `github.com/uptrace/bun/driver/pgdriver` and the dialect is
`github.com/uptrace/bun/dialect/pgdialect`. Run the same Bun tests against
the embedded server and a local three-node cluster with
`VIBEDB_TEST_CLUSTER_PGX=1 go test -timeout=8m -run '^TestBun$' -v .` from
`integration/pgclient`.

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

### Writes on the cluster endpoint

With a replicated catalog, a standalone statement commits as a unit.
Use `BEGIN` and `COMMIT` to group statements across shards. The gateway
stages writes and validates constraints before commit. Use `SAVEPOINT`,
`ROLLBACK TO` and `RELEASE` to manage work inside the block.

| Operation | Behavior to account for |
| --- | --- |
| `INSERT ... VALUES` | Supports `ON CONFLICT DO NOTHING` or `DO UPDATE` and `RETURNING`. |
| `INSERT ... SELECT` | Supports `DO NOTHING`. Combining it with `DO UPDATE` returns `0A000`. |
| `UPDATE`, `DELETE`, `MERGE` | The gateway maintains global indexes. [Mutation tests](../../gateway/replicated_sql_dml_test.go) cover ordered, limited updates and deletes. |
| Row locks | Use `NOWAIT` to fail immediately or `SKIP LOCKED` to omit locked rows. |
| `COPY FROM STDIN` | Default autocommit accepts up to 256 rows atomically. Larger inputs fail with `54000`. Set `vibedb.copy_chunk_rows` to stream chunks and account for partial progress. |

A block can write up to 256 rows per table per shard group. Exceeding
that limit can fail `COMMIT` with `40001`. Reduce the batch before retrying.
The coordinator defaults to five minutes idle and thirty minutes total
lifetime. An expired transaction reports `25P03`. A gateway without the
replicated catalog rejects multi-statement write transactions and `COPY FROM`.

### Cluster schema changes

Use the SQL connection to test migrations. The startup schema file has
[separate rules](../reference/cli.md#cluster-dev).

Single-statement schema jobs queue in arrival order for the same table.
Tables sharing a physical distribution also share a build queue. Independent
distributions can validate and build shadows concurrently. The gateway orders
catalog publication and checks that the target schema is still current.
Ordinary reads and writes bypass the queue. Replica coordination, catalog
publication and recovery can still cause waits.

Use an idle connection with the same login on any gateway in the cluster
or on the same embedded database. Backup jobs require backup privileges.

```sql
SELECT id, kind, operation, table_name, state, progress FROM vibedb_jobs;
SELECT vibedb_cancel_job(12345);
```

Replace 12345 with an ID from the first query. A true result accepts the
request. The executor checks it at work boundaries. Wait for `cancelled`
before retrying. False can mean the job is unknown, belongs to another
login, has finished or has entered `committing`.

| Work | Last opportunity to cancel |
| --- | --- |
| Distributed index or table rebuild | During shadow construction. The executor discards private replica state before reporting cancellation. |
| Materialized view refresh with data | Before publishing replacement rows. Readers keep the previous generation on cancellation. |
| PostgreSQL `COPY FROM STDIN` | Before the first commit. A client can stream CSV from a file or remote source. Chunked imports can retain earlier commits if a later chunk fails. |
| Gateway backup | Before certification. Staged artifacts may exist. |
| Immediate embedded DDL or gateway DDL batch | Before execution of the change or batch. |

Progress counts processed rows for imports and populated refreshes, and
groups for backups. It can lag by a batch. Success inside a transaction
still depends on the caller committing that transaction.

The directory keeps active jobs and the last 32 outcomes across users,
filtered by visibility. Memory history lasts for the database lifetime.
On disk, standalone jobs alternate between two checksummed slots in a
sparse `.jobs` file. Local autocommit `CREATE TABLE`, `DROP TABLE` and
`CREATE INDEX` can put the job outcome in the catalog commit itself.
A build that can publish a physical index separately persists its intent
first. Cancellable work such as `CREATE TABLE AS SELECT` keeps a separate
publication boundary. Reopening selects the newest valid job revision.

### Coordinator failure

Cluster gateways inspect the replicated directory every five seconds.
A gateway with active jobs renews them together in one catalog write.
A peer that observes the same owner and renewal value for 30 seconds can
claim recovery through a conditional catalog write. A concurrent renewal
or publication invalidates that claim. Recovery requires catalog quorum
and the appropriate authority to clean up private replica state.

For an online schema build with a saved plan, the peer checks the source
schema and operation digest, then resumes the private build under the
original job ID. A restarted owner can show `resume_pending` until the
monitor claims the build. The prior attempt cannot publish or discard it.
If a stopped machine also hosts a required storage replica, the build may
have to wait for that replica to return.

For cancellations and jobs without a resumable plan, recovery releases
queue entries and discards tracked private builds. A failed cleanup stays
visible for retry. Recovery cannot reconnect an input stream. If publication
had already begun, `unknown` means to check the catalog or backup status
before retrying. Takeover leaves the configured DDL routing endpoint unchanged.

| Operation | What to check |
| --- | --- |
| Create a table | Start with a single primary key. Test defaults, checks, identity columns and generated expressions with representative inserts. |
| Enforce uniqueness | Online builds backfill existing rows. Duplicate keys can abort the build. [Gateway tests](../../gateway/cluster_multicolumn_unique_and_fk_test.go) cover multi-column unique indexes and composite foreign keys. |
| Change a table | Wait for prepared transactions to settle. Concurrent writes or another rollout can cause `40001`. Check the [retry rules](../design/exactly-once-writes.md) before resubmitting. |
| Group changes | Transactional DDL uses a session catalog. Exercise `SAVEPOINT`, rollback and commit in the same session. |
| Share a pool | Temporary tables, `SET ROLE` and `LISTEN` depend on session state. Keep a connection for the duration of that work. |

### Read policies and error codes

```sql
SHOW vibedb.read_policy;
SET vibedb.read_policy = 'follower';
SET vibedb.read_staleness = '3s';
SET vibedb.read_policy = 'stale';
RESET vibedb.read_policy;
```

The default is `strong`. For read-only queries outside a transaction,
`follower` uses a leader barrier and `stale` requests a freshness bound.
The default bound is 3 seconds and the minimum is 700 milliseconds.
A stale read may include newer changes. For an explicit time use
[AS OF SYSTEM TIME](../design/as-of-reads.md).

Writes, DDL and statements inside a transaction stay on the leader.
Change policy outside a block. Unsupported backends reject replica
policies with `0A000`.

| SQLSTATE | Meaning and response |
| --- | --- |
| `40003` | A write may have committed. [Reconcile](../operations/troubleshooting.md#resolve-an-uncertain-write) before retrying. |
| `40001` | Serialization failure or refusal before application. Retry the whole failed transaction after resolving the cause. |
| `40P01`, `55P03` | Deadlock or unavailable lock. Check lock order and timeout. |
| `23502`, `23503`, `23505`, `23514`, `23P01` | Null, foreign key, unique, check/type or exclusion violation. Correct the data. |
| `42601`, `42P01`, `0A000` | Check syntax, table name or feature support. |
| `22023`, `25001` | Invalid setting or attempt to change policy inside a transaction. |
| `54000`, `53000`, `53100`, `53200` | Check statement size, ledger capacity, disk space or memory pressure respectively. |
| `57014`, `08P01` | Cancellation or timeout, or a protocol error. |

A disconnected PostgreSQL client cannot replay the gateway’s internal
request ID. The [autocommit journal](../design/exactly-once-writes.md#postgresql-autocommit-writes)
explains why a lost response needs special handling.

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
  OIDs. Set `pgwire.Options.DefaultTypedResults` to `true` for typed results
  when a session starts or a client resets the setting. The default is off.
  In typed sessions, `length`, `char_length`, `character_length` and
  `octet_length` return `int4` (OID 23).
  `RowDescription` populates real deterministic `pg_class.oid` table OIDs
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

- File-path `COPY`, logical replication, large objects and holdable
  cursors are unsupported. Test catalog discovery against your client.
- Plain projections can arrive as JSON. Try `SET vibedb.typed_results = on`
  for native PostgreSQL types. Test both text and binary bindings.
- See the [Go client tests](../../integration/pgclient/), [JDBC probes](../../integration/jdbc/README.md)
  and [upstream regression suite](../../integration/pgcompat/README.md)
  for client-specific coverage.

## Source map

- Server, startup, TLS, SCRAM: [pgwire/server.go](../../pgwire/server.go), [pgwire/session.go](../../pgwire/session.go), [pgwire/scram.go](../../pgwire/scram.go)
- Extended protocol, rows, errors: [pgwire/extended.go](../../pgwire/extended.go), [pgwire/rows.go](../../pgwire/rows.go), [pgwire/pgerror.go](../../pgwire/pgerror.go)
- Commands, shims & virtual tables: [pgwire/command.go](../../pgwire/command.go), [pgwire/catalog_shim.go](../../pgwire/catalog_shim.go), [pgwire/catalog_virtual_tables.go](../../pgwire/catalog_virtual_tables.go)
- Gateway RF3 writes & tests: [gateway/pgwire_write.go](../../gateway/pgwire_write.go), [integration/pgclient/pgclient_test.go](../../integration/pgclient/pgclient_test.go)
