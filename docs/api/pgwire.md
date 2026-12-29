# Connect a PostgreSQL client

[Documentation](../README.md) / [API guides](README.md) · [Compatibility](../status.md#postgresql-compatibility)

The PostgreSQL v3 listener serves clients such as `psql`, JDBC, Bun, and other PostgreSQL drivers against either a local file catalog or a replicated RF3 cluster. It advertises server version `16.0` by default during startup (configurable with `Options.ServerVersion`); review the [SQL dialect reference](../reference/sql.md) before migrating an existing workload.

Against a [local development cluster](../operations/local-cluster.md) listening on its example port, verify connectivity from the same host:

```sh
psql -X -At -v ON_ERROR_STOP=1 \
  'postgresql://local@127.0.0.1:7432/vibedb?sslmode=disable' \
  -c 'SELECT 1'
```

Expect a single line reading `1`. Keep TLS enabled for all remote connections; if a driver unexpectedly wraps text values in quotes, check [result types](#parameters-results-and-default-bounds).

## Start a server

Skip this section when connecting to a cluster gateway that already serves your database. To expose a local catalog from Go, import `github.com/thesyncim/vibedb/sql/driver` and `github.com/thesyncim/vibedb/pgwire` and provide a listening socket, a server TLS configuration, and a password from your secret store. The example below authenticates user `app` against database `app`:

```go
func serve(listener net.Listener, tlsConfig *tls.Config, password string) error {
	database, err := driver.Open("app.vdb")
	if err != nil {
		return err
	}
	defer database.Close()

	verifier, err := pgwire.NewVerifier(password)
	if err != nil {
		return err
	}
	server, err := pgwire.NewServer(database, pgwire.Options{
		Database:   "app",
		TLSConfig:  tlsConfig,
		RequireTLS: true,
		Auth: pgwire.SCRAM(func(user string) (pgwire.Verifier, bool, error) {
			return verifier, user == "app", nil
		}),
	})
	if err != nil {
		return err
	}
	defer server.Close()
	return server.Serve(listener)
}
```

Clients can negotiate TLS using either PostgreSQL's `SSLRequest` message or direct TLS startup (`sslnegotiation=direct` with ALPN `postgresql`); MD5, GSS, and SCRAM-SHA-256-PLUS are not supported. SCRAM-SHA-256 normalizes passwords using RFC 4013 SASLprep (with a zero-alloc ASCII fast path). `RequireTLS` applies to both startup connections and separate `CancelRequest` connections, and clients should verify the server's certificate and hostname.

Authentication is required. `pgwire.Trust()` accepts every connection and must be restricted to isolated loopback or Unix domain sockets. For custom backends, `NewServerWithBackend` forwards the authenticated `SessionIdentity` to the backend responsible for authorization.

### Try it with psql

Connected over loopback to a server backed by a fresh `app.vdb` catalog, the session below creates a table and reads it twice—first with default JSON column encoding and then with typed results enabled:

```sql
CREATE TABLE trains (id INTEGER PRIMARY KEY, destination TEXT NOT NULL, seats INTEGER NOT NULL);
INSERT INTO trains VALUES (7, 'Lisbon', 2), (12, 'Braga', 40);
SELECT id, destination, seats FROM trains ORDER BY id;
SET vibedb.typed_results = on;
SELECT id, destination, seats FROM trains ORDER BY id;
```

```text
CREATE TABLE
INSERT 0 2
 id | destination | seats
----+-------------+-------
 7  | "Lisbon"    | 2
 12 | "Braga"     | 40
(2 rows)

SET
 id | destination | seats
----+-------------+-------
  7 | Lisbon      |     2
 12 | Braga       |    40
(2 rows)
```

Columns default to JSON encoding, so text values retain surrounding quotes. Enabling [typed results](#parameters-results-and-default-bounds) returns native PostgreSQL integer and text types.

## Bun connections

Enable typed columns on every physical connection before Bun prepares queries, since a standalone `SET` sent through a pool applies only to the single connection that executes it:

```go
pool := sql.OpenDB(pgdriver.NewConnector(
	pgdriver.WithDSN(dsn),
	pgdriver.WithConnParams(map[string]any{"vibedb.typed_results": "on"}),
))
db := bun.NewDB(pool, pgdialect.New())
defer db.Close()
```

This combines Go's `database/sql` with `github.com/uptrace/bun`, its `driver/pgdriver` connector, and `dialect/pgdialect`; see the [embedded Bun guide](sql.md#bun-orm) for in-process usage. Run the following from [`integration/pgclient`](../../integration/pgclient/) to exercise both server modes:

```sh
VIBEDB_TEST_CLUSTER_PGX=1 go test -timeout=8m -run '^TestBun$' -v .
```

## Protocol, timeouts, and live introspection

Simple Query supports bounded statement batches, while the extended query protocol implements `Parse`, `Bind`, `Describe`, `Execute`, `Close`, `Flush`, and `Sync` for both named and unnamed statements and portals. SQL-level `PREPARE`, `EXECUTE`, `DEALLOCATE [ALL]`, and `DECLARE [SCROLL | NO SCROLL] CURSOR [WITH HOLD]` / `FETCH` / `MOVE` / `CLOSE [ALL]` are also supported and interoperate with `pg_prepared_statements` and transactions/savepoints. Bind parameters use `$1` through `$32767`; mixing `$n` and `?` placeholders in one statement fails.

### Choose a transaction mode

```sql
BEGIN;
SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY;
SELECT 1;
COMMIT;
```

Transactions support Read Committed, Repeatable Read, and Serializable isolation in either `READ ONLY` or `READ WRITE` mode. Matching PostgreSQL, `READ UNCOMMITTED` executes as Read Committed while `SHOW transaction_isolation` reports `read uncommitted`, and `[NOT] DEFERRABLE` is accepted and reflected by `SHOW transaction_deferrable`; backends may still reject unsupported levels. Specify the mode on `BEGIN`, or via `SET TRANSACTION` or `SET transaction_isolation` before the block's first query, following PostgreSQL's transition rules:

- Switching to a different isolation level after the first query or inside a savepoint returns `25001` (re-specifying the current level is allowed).
- Switching to `READ WRITE` after a query inside a read-only block returns `25001`.
- Switching to `READ ONLY` is allowed at any time without discarding prior work; inside a savepoint it lasts until `RELEASE` or `ROLLBACK TO`.
- Running `SET TRANSACTION` outside a transaction block emits warning `25P01` and has no effect.

`SET`, `SHOW`, `SAVEPOINT`, `LISTEN`, and `NOTIFY` do not count as queries for these checks. Use `SET SESSION CHARACTERISTICS AS TRANSACTION` to update `default_transaction_isolation` and `default_transaction_read_only` for subsequent transactions. `SET TRANSACTION SNAPSHOT` returns `0A000` once the checks above pass because snapshot export is not implemented.

Multiple statements within a single Simple Query message outside an explicit block execute as one implicit transaction, matching PostgreSQL: a `SET` is reverted if a later statement fails, `SET LOCAL` lasts for the remainder of the message, and `SET TRANSACTION` applies until the first query. `ROLLBACK TO` reverts parameter changes made after the savepoint. Only list-valued parameters such as `search_path` accept multiple comma-separated values; forms such as `SET name = a, b` on any other parameter return `22023`. Use `ROLLBACK` to abort an entire block, or `SAVEPOINT`, `ROLLBACK TO`, and `RELEASE` for partial recovery.

### Set timeouts deliberately

| Setting | What expires | Result |
| --- | --- | --- |
| `statement_timeout` | One statement | Cancellation, `57014` |
| `lock_timeout` | A pessimistic row-lock wait | Lock unavailable, `55P03` |
| `idle_in_transaction_session_timeout` | Idle connection with an open transaction | Rollback and disconnect, `25P03` |
| `transaction_timeout` | Total time of one transaction, running or idle | Rollback and disconnect, `25P04` |
| `idle_session_timeout` | Idle connection outside a transaction | Disconnect, `57P05` |

`transaction_timeout` covers an explicit block and also the implicit transaction of a single statement. When it is set with `statement_timeout`, the shorter remaining time applies.

All five timers default to zero (disabled). Running `SET statement_timeout = '5s'`, for instance, caps individual statement execution time; `RESET` restores the session default. Embedded servers can configure initial defaults via `StatementTimeout`, `IdleInTransactionSessionTimeout`, and `IdleSessionTimeout`, while the gateway leaves `idle_session_timeout` at zero. TCP keepalive probes begin after 15 seconds of inactivity and send nine probes spaced 15 seconds apart, so detecting a silent peer takes roughly 150 seconds.

### Inspect a slow request

```sql
SELECT pid, usename, state, query
FROM pg_stat_activity WHERE state = 'active';

SELECT queryid, calls, mean_exec_time, rows, query
FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 10;
```

Verify the login, client address, and application name before terminating a session. Pass the observed PID to `SELECT pg_cancel_backend(12345)` to cancel the active statement, or to `SELECT pg_terminate_backend(12345)` to close the session. Call `pg_stat_statements_reset()` only when clearing accumulated statement statistics is intended.

Both the wire adapter and the RF3 gateway evaluate arbitrary SQL over `pg_stat_activity`, `pg_stat_statements`, and `pg_prepared_statements` (joins, filters, aggregates, ordering, and pagination). In addition to the projected columns, `pg_stat_activity` exposes `datname`, `client_addr`, `application_name`, and `backend_start`, while `pg_stat_statements` exposes `datname`, `usename`, `total_exec_time`, `min_exec_time`, and `max_exec_time`. Statement tracking retains 1,024 normalized statements by default; set `Options.MaxStatementStats` to `-1` to disable collection.

### Keep session state on one connection

Pin a dedicated connection whenever using temporary tables, `SET ROLE`, or asynchronous notifications (`LISTEN`, `UNLISTEN`, `NOTIFY`, and `pg_notify(channel, payload)`). RF3 gateways distribute notifications across nodes via `ClusterNotificationBus`; these commands are available only through `pgwire`.

Inspect options with `SHOW`, modify them with `SET`, and issue `RESET` or `DISCARD ALL` before returning a connection to a pool.

| Settings | Effect |
| --- | --- |
| `search_path`, `client_encoding` | Require the public namespace and UTF8 |
| `standard_conforming_strings` | Must stay on |
| `server_version`, `server_version_num`, `server_encoding`, `integer_datetimes` | Read-only. `SET` returns `55P02`. |
| `hnsw.ef_search`, `ivfflat.probes` | Search width and probe count for approximate vector searches |
| `pg_trgm.similarity_threshold`, `pg_trgm.word_similarity_threshold` | Trigram match thresholds |
| `application_name`, `DateStyle`, `IntervalStyle`, `TimeZone`, `extra_float_digits`, `bytea_output`, `client_min_messages` | Compatibility values and labels. Do not rely on these to change query results. |
| `work_mem` | Once set, bounds the memory one statement uses for intermediate results before sorts, groups, and joins spill or fail. See [limits you can set](../reference/limits.md#limits-you-can-set). |
| `synchronous_commit` | Accepted and reported only. Every commit keeps the server's configured durability, so `off` does not make writes faster or less durable. |

The `pg_dump` preamble settings `check_function_bodies`, `xmloption`, `row_security`, `default_tablespace`, and `default_table_access_method` are accepted as no-ops. Validation rules for every setting live in the [parameter table](../../pgwire/command_params.go). Unimplemented PostgreSQL parameters return `0A000` on `SET` rather than being silently ignored, session-immutable PostgreSQL parameters such as `shared_buffers` and `server_version` return `55P02`, and unknown parameter names return `42704`. `SHOW server_version` and `SHOW server_version_num` match `version()`.

Custom dotted parameters work as in PostgreSQL—for example, `SET app.tenant = 'acme'`, read via `SHOW app.tenant` or `current_setting('app.tenant')`, and written via `set_config('app.tenant', 'acme', is_local)`. `SET` reverts on `ROLLBACK`, `SET LOCAL` reverts when the transaction ends, and `DISCARD ALL` clears custom parameters alongside `RESET ALL`. Calling `current_setting` on an unset name returns `42704` (or `NULL` when the optional second argument is `true`). Malformed names and names under reserved prefixes (`vibedb`, `hnsw`, `pg_trgm`, `ivfflat`, `sparsevec`) return `42602`. Both the embedded wire server and RF3 gateway evaluate `current_setting` and `set_config` inside general SQL expressions as well as standalone `SELECT` lists.

### Writes on the cluster endpoint

On a replicated catalog, each standalone SQL statement commits atomically, while `BEGIN` and `COMMIT` group writes across shards. The gateway stages mutations and validates constraints prior to commit.

| Operation | Plan for |
| --- | --- |
| `INSERT ... VALUES` | `ON CONFLICT DO NOTHING`, `DO UPDATE` and `RETURNING` |
| `INSERT ... SELECT` | `ON CONFLICT` as for `VALUES`. The gateway holds the selected rows in memory. |
| `DO UPDATE` that changes the primary key | The row moves, across shards if needed. |
| `UPDATE`, `DELETE`, `MERGE` | The gateway also maintains global indexes. [Mutation tests](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_sql_dml_test.go) cover ordering and limits. |
| Row locks | `NOWAIT` fails immediately. `SKIP LOCKED` omits locked rows. |
| `COPY FROM STDIN` | One atomic autocommit import of any row count, within the transaction bounds below. |

Outside an explicit transaction, setting `vibedb.copy_chunk_rows` to a positive integer splits a large `COPY FROM STDIN` import into separately committed chunks. If a later chunk fails, earlier chunks remain committed, so inspect imported keys before resuming.

Explicit transactions impose no fixed per-table, per-shard, key, or byte limit: writes exceeding a single Raft command commit as paged targets, and the gateway keeps a bounded slice of read and write sets on the heap while spilling the remainder to an unlinked scratch file beside the session journal (a full disk returns `53100`). By default, a transaction with no statement in flight for five minutes expires, and its next statement aborts it and returns `25P03`. The gateway flag [`-distributed-txn-idle-timeout`](../reference/cli.md) changes that window. There is no limit on total lifetime unless the session sets `transaction_timeout`. Without a replicated catalog, the gateway rejects multi-statement write transactions and `COPY FROM`.

### Cluster schema changes

Apply schema migrations over SQL; the [startup schema file](../reference/cli.md#cluster-dev) follows separate rules. Single-statement schema jobs queue per table in arrival order, and tables sharing physical distribution share a build queue. Independent distributions can validate and construct private copies in parallel without blocking ordinary queries, though final publication still requires replica coordination and verification that the source schema remains current.

From a second session using the same login, connect to any gateway in the cluster (or the same embedded catalog) to inspect jobs. Backup jobs additionally require backup privileges.

```sql
SELECT id, kind, operation, table_name, state, progress FROM vibedb_jobs;
```

On an embedded server immediately after creating a table and an index, this returns one row per statement:

```text
5047721879087722565|schema|CREATE TABLE|trains|succeeded|0
7303934073711716337|schema|CREATE INDEX|trains|succeeded|0
```

Request cancellation with `SELECT vibedb_cancel_job(12345)`, passing the target ID as a plain decimal literal below `2^63`. A `true` result confirms acceptance—wait for `cancelled` before retrying. A `false` result means the job is unknown, invisible to the caller's login, already finished, or already in `committing`.

| Job | Last opportunity to cancel |
| --- | --- |
| Distributed index or table rebuild | During the private build. Replicas discard private state before reporting cancellation. |
| Materialized view refresh with data | Before replacing the visible generation. Readers retain the old rows. |
| `COPY FROM STDIN` | Before the first commit. A later error can leave earlier chunks in place. |
| Gateway backup | Before certification. Staged artifacts may remain. |
| Immediate embedded DDL or gateway DDL batch | Before execution begins. |

The `progress` column counts rows for imports and populated refreshes, and Raft groups for backups; it may lag by one batch. A succeeded job executed inside an explicit transaction still requires that transaction to commit.

The job directory retains active jobs and the 32 most recent outcomes across all logins before filtering for caller visibility. In-memory history lasts until close. On disk, standalone jobs alternate between two checksummed slots in a sparse `.jobs` file: local autocommit `CREATE TABLE`, `DROP TABLE`, and `CREATE INDEX` can record their outcome in the catalog commit itself, separately published physical indexes record intent first, and cancellable statements such as `CREATE TABLE AS SELECT` use a separate publication step. Reopening selects the newest valid job revision.

### Coordinator failure

Gateways poll the replicated job directory every five seconds, and each owner renews all of its active jobs in one catalog write. After 30 seconds with no change in owner or renewal value, a peer may claim recovery; a concurrent renewal or publication invalidates that claim. Recovery requires catalog quorum and authority to discard private replica state.

| What you see | What to do |
| --- | --- |
| `resume_pending` after restart | Follow the original job ID. A peer can validate the saved plan, schema and operation digest, then resume the build. The prior attempt cannot publish or discard it. |
| Build waiting for a replica | Restore the missing replica if the failed coordinator also hosted required storage. Takeover leaves the DDL routing endpoint unchanged. |
| Canceled job or no resumable plan | Recovery frees queue entries and discards tracked private work. Failed cleanup stays visible for retry. A peer cannot reconnect a lost input stream. |
| `unknown` after publication began | Check the catalog or backup status before resubmitting. |

Before rolling out schema changes, test a representative insert covering defaults, checks, identity columns, and generated columns, and remember that unique index backfills fail if existing rows collide (see [composite constraints](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/cluster_multicolumn_unique_and_fk_test.go)). Wait for prepared transactions to settle before altering a table, as concurrent writes or rollouts can trigger `40001`. For transactional DDL, exercise savepoints, rollback, and commit on the same connection because the session holds the pending catalog.

### Read policies and error codes

```sql
SHOW vibedb.read_policy;
SET vibedb.read_policy = 'follower';
SET vibedb.read_staleness = '3s';
SET vibedb.read_policy = 'stale';
RESET vibedb.read_policy;
```

The default read policy is `strong`. Outside an explicit transaction, read-only queries may opt into `follower` (with a leader barrier) or `stale` (bounded by `vibedb.read_staleness`, which defaults to `3s` with a `700ms` minimum and may observe newer commits). For an exact historical timestamp, use [AS OF SYSTEM TIME](../design/as-of-reads.md). Change read policy only outside transaction blocks—writes, DDL, and statements inside a transaction remain on the leader. Backends without replica read policies return `0A000`.

**If a write reply is lost, check its outcome first.** A disconnected PostgreSQL client cannot replay the gateway's internal request ID; see the [autocommit journal](../design/exactly-once-writes.md#postgresql-autocommit-writes).

| SQLSTATE | Response |
| --- | --- |
| `40003` | A write might have committed. [Reconcile](../operations/troubleshooting.md#resolve-an-uncertain-write) before retrying. |
| `40001` | Resolve the conflict or admission failure and retry the complete transaction. |
| `40P01`, `55P03` | Check lock ordering or wait limits. |
| `23502`, `23503`, `23505`, `23514`, `23P01` | Correct a null, foreign key, unique, check/type or exclusion violation. |
| `42601`, `42P01`, `0A000` | Check syntax, relation name or feature support. |
| `22023`, `25001` | Check the setting value and whether the session is in a transaction. |
| `54000`, `53000`, `53100`, `53200` | Check statement size, ledger capacity, disk space or memory pressure respectively. |
| `57014`, `08P01` | Check cancellation or timeout, or inspect a protocol failure. |

## Parameters, results, and default bounds

Plain column projections default to JSON encoding (OID 114), so text values such as `Lisbon` arrive quoted as `"Lisbon"`. To receive native PostgreSQL types for declared columns, enable `vibedb.typed_results` on every connection before preparing statements:

```sql
SET vibedb.typed_results = on;
SHOW vibedb.typed_results;
```

Servers can enable this behavior by default with `pgwire.Options.DefaultTypedResults`; `RESET` restores that server default (which is `off` unless configured). Typed results support both text and binary formats, and `length`, `char_length`, `character_length`, and `octet_length` return `int4` (OID 23) in typed mode.

| Expression in default mode | Reported type |
| --- | --- |
| Plain projection, exact number, `MIN`, `MAX` | JSON |
| `SUM` or `AVG` | `numeric`; `SUM` of `smallint` or `integer` is `int8`, and both are `float8` over `double precision` |
| `COUNT` or integer window result | `int8` |
| `CAST(x AS TEXT)` or a comparison | `text` or `bool` |

For resolved table and view columns, `RowDescription` reports the deterministic `pg_class.oid` and one-based `pg_attribute.attnum`, while computed expressions report zero for both. Materialized results are validated completely before the first `DataRow` frame is written.

The parameter types below are accepted; strings must be valid UTF-8 with no NUL bytes, and both text and binary `numeric` values preserve exact decimals.

| Family | Parameter types |
| --- | --- |
| Boolean and numeric | `bool`, `int2`, `int4`, `int8`, `float4`, `float8`, `numeric` |
| Date and time | `date`, `time`, `timestamp`, `timestamptz` |
| Text | `text`, `varchar`, `bpchar`, `name`, `unknown` |
| Binary and structured values | `uuid`, `bytea` (including raw document slots), `json`, `jsonb` (binary version 1) |

### Size and time limits

| Resource | Default or fixed limit |
| --- | --- |
| Ordinary connections | 128 for a server you create with `pgwire.NewServer`, configurable with `MaxConnections`. Use `-1` to remove this limit. The cluster gateway's PostgreSQL endpoint defaults to 16. |
| Startup read, TLS handshake or authentication reply | 10 seconds per stage |
| Socket write | 30 seconds |
| Message transfer after the first byte | 5 minutes, set by `MessageReadTimeout`. This also bounds each wait for `CopyData`. Expiry closes the session with `08P01`. |
| Materialized result | Unlimited by default. `MaxResultRows` and `MaxResultBytes` bound it for the server, and `vibedb.max_result_rows` and `vibedb.max_result_bytes` for a session; the tighter bound applies. |
| Intermediate storage | Unlimited by default. `MaxIntermediateBytes` bounds it for the server and `work_mem` for a session. |
| Startup packet | 10,000 bytes |
| Message body, `DataRow` or `RowDescription` | 16 MiB each |
| Statements per simple batch, prepared statements per session, portals per session or result columns | 1,024 each |
| Statement or portal name | 256 bytes |
| Bind parameters | 32,767 |

## Limitations

Import bulk data with `COPY FROM STDIN`; server-side file paths, logical replication, and large objects are not supported. Exercise both text and binary parameter bindings against your target driver, particularly when the driver caches OID metadata.

Catalog introspection covers a subset of PostgreSQL tailored to captured queries from `psql` 18.4 (`\l`, `\dn`, `\dt`, `\di`, `\d`, `\df`, `\du`, `\dv`), GoLand, and JDBC; verify against the exact client version you deploy.

| Namespace | Available views and tables include |
| --- | --- |
| PostgreSQL catalog | `pg_roles`, `pg_tables`, `pg_views`, `pg_matviews`, `pg_indexes`, `pg_sequences`, `pg_extension`, `pg_class`, `pg_namespace`, `pg_attribute`, `pg_index`, `pg_constraint`, `pg_type` |
| `information_schema` | `tables`, `columns`, `views`, `sequences`, `table_constraints`, `key_column_usage`, `referential_constraints` |

## Source map

| Check | Implementation and tests |
| --- | --- |
| Connections and authentication | [Server options](../../pgwire/server.go), [session](../../pgwire/session.go), [SCRAM](../../pgwire/scram.go) |
| Protocol and types | [Limits](../../pgwire/proto.go), [extended query](../../pgwire/extended.go), [rows](../../pgwire/rows.go), [errors](../../pgwire/pgerror.go) |
| Session and catalog behavior | [Commands](../../pgwire/command.go), [discovery](../../pgwire/catalog_shim.go), [virtual tables](../../pgwire/catalog_virtual_tables.go) |
| Cluster writes | [Gateway](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/pgwire_write_exec.go), [Go client tests](../../integration/pgclient/pgclient_test.go) |
| Compatibility probes | [JDBC](../../integration/jdbc/README.md), [upstream regression suite](../../integration/pgcompat/README.md) |
