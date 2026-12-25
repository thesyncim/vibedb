# Connect a PostgreSQL client

[Documentation](../README.md) / [API guides](README.md) · [Compatibility](../status.md#postgresql-compatibility)

Use the PostgreSQL v3 listener for psql, JDBC, Bun and other PostgreSQL
drivers. It can serve a local catalog or a replicated cluster with three
voters (RF3). The server advertises `16.0` at startup. Check the
[SQL dialect](../reference/sql.md) before migrating a workload.

If you started the [local development cluster](../operations/local-cluster.md)
on its example port, run this from the same machine.

```sh
psql -X -At -v ON_ERROR_STOP=1 \
  'postgresql://local@127.0.0.1:7432/vibedb?sslmode=disable' \
  -c 'SELECT 1'
```

Expect one line containing `1`. This checks the loopback endpoint. Keep
TLS enabled for remote access. If a driver adds quotes around string
values, check [result types](#parameters-results-and-default-bounds).

## Start a server

Skip this step if a cluster gateway already serves your database. To
expose a file from Go, import `github.com/thesyncim/vibedb/sql/driver`
and `github.com/thesyncim/vibedb/pgwire`. Supply a listening socket,
a TLS configuration with a server certificate and a password from your
secret store. The example accepts user `app` and database `app`.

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

The client must negotiate TLS with PostgreSQL's `SSLRequest`. Direct TLS
startup, MD5, GSS and SCRAM-SHA-256-PLUS are unsupported. Use printable
ASCII passwords because the verifier does not implement SASLprep.
`RequireTLS` covers both startup and separate `CancelRequest` connections.
Configure your client to verify the server's certificate and hostname.

Authentication is mandatory. `pgwire.Trust()` accepts every connection.
Reserve it for isolated loopback or Unix sockets. For a custom backend,
`NewServerWithBackend` passes the authenticated `SessionIdentity` to the
backend that authorizes execution.

### Try it with psql

Against a server on loopback that serves a fresh `app.vdb`, this session
creates a table and reads it twice.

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

By default each column arrives as JSON, so text keeps its quotes. With
[typed results](#parameters-results-and-default-bounds) on, columns
arrive as PostgreSQL integers and text.

## Bun connections

Configure each physical connection to return typed columns before Bun
prepares its first query. A single `SET` sent to a pool can reach just
one connection. Supply your PostgreSQL URL as `dsn`.

```go
pool := sql.OpenDB(pgdriver.NewConnector(
	pgdriver.WithDSN(dsn),
	pgdriver.WithConnParams(map[string]any{"vibedb.typed_results": "on"}),
))
db := bun.NewDB(pool, pgdialect.New())
defer db.Close()
```

Use Go's `database/sql`, `github.com/uptrace/bun`, its `driver/pgdriver`
connector and its `dialect/pgdialect` dialect. The [embedded Bun guide](sql.md#bun-orm)
covers in-process use. To test both server modes, run the following from
[`integration/pgclient`](../../integration/pgclient/).

```sh
VIBEDB_TEST_CLUSTER_PGX=1 go test -timeout=8m -run '^TestBun$' -v .
```

## Protocol, timeouts, and live introspection

Simple Query accepts bounded batches. For prepared execution use
`Parse`, `Bind`, `Describe` and `Execute`. The adapter accepts named and
unnamed statements and portals, plus `Close`, `Flush` and `Sync`. Bind
parameters as `$1` through `$32767`. Keep one placeholder style per
statement. Mixing `$n` with `?` fails.

### Choose a transaction mode

```sql
BEGIN;
SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY;
SELECT 1;
COMMIT;
```

Choose Read Committed, Repeatable Read or Serializable and either
`READ ONLY` or `READ WRITE`. As in PostgreSQL, `READ UNCOMMITTED` runs
as Read Committed but `SHOW transaction_isolation` reports it by its own
name, and `[NOT] DEFERRABLE` is accepted and reported by
`SHOW transaction_deferrable`. The backend can reject a level it cannot
provide. Set the mode on `BEGIN`, or with `SET TRANSACTION` or `SET
transaction_isolation` before the block's first query. The rules match
PostgreSQL:

- A different isolation level after the first query returns `25001`. So
  does one set inside a savepoint. Naming the current level is allowed.
- `READ WRITE` after a query in a read-only block returns `25001`.
- `READ ONLY` is allowed at any point and keeps the block's work.
  Inside a savepoint it lasts until `RELEASE` or `ROLLBACK TO`.
- `SET TRANSACTION` outside a block warns with `25P01` and changes
  nothing.

`SET`, `SHOW`, `SAVEPOINT`, `LISTEN` and `NOTIFY` do not count as
queries. Use `SET SESSION CHARACTERISTICS AS TRANSACTION` to change
`default_transaction_isolation` and `default_transaction_read_only`
for future transactions.

`SET TRANSACTION SNAPSHOT` returns `0A000` once the checks above pass,
because no snapshot is ever exported.

The statements of one simple Query message outside a block run as one
implicit transaction, as in PostgreSQL: a `SET` in it is undone when a
later statement fails, `SET LOCAL` lasts to the end of the message, and
`SET TRANSACTION` applies to it until its first query. `ROLLBACK TO`
reverts the parameter changes made after its savepoint. Only a
list-valued parameter such as `search_path` takes several values;
`SET name = a, b` on any other returns `22023`. Use `ROLLBACK` to abandon the transaction. For partial recovery,
create a `SAVEPOINT` before risky work, then use `ROLLBACK TO` and `RELEASE`.

### Set timeouts deliberately

| Setting | What expires | Result |
| --- | --- | --- |
| `statement_timeout` | One statement | Cancellation, `57014` |
| `lock_timeout` | A pessimistic row-lock wait | Lock unavailable, `55P03` |
| `idle_in_transaction_session_timeout` | Idle connection with an open transaction | Rollback and disconnect, `25P03` |
| `idle_session_timeout` | Idle connection outside a transaction | Disconnect, `57P05` |

Zero disables each timer by default. For example, `SET statement_timeout
= '5s'` bounds one statement. The embedded server can supply initial
values through `StatementTimeout`, `IdleInTransactionSessionTimeout` and
`IdleSessionTimeout`. `RESET` restores the session default. The gateway
leaves the outside-transaction idle limit at zero. TCP keepalive probes
start after 15 seconds of inactivity, with nine probes spaced 15 seconds
apart. Detection of a silent peer can take about 150 seconds.

### Inspect a slow request

```sql
SELECT pid, usename, state, query
FROM pg_stat_activity WHERE state = 'active';

SELECT queryid, calls, mean_exec_time, rows, query
FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 10;
```

Check the login, client address and application name before acting on a
PID. `SELECT pg_cancel_backend(12345)` targets the running statement.
`SELECT pg_terminate_backend(12345)` ends the session. Substitute the
observed PID. Use `pg_stat_statements_reset()` only when you intend to
clear collected statistics.

The adapter answers these two views itself and recognizes column
projections like the ones above. Other shapes are not served:
`SELECT COUNT(*) FROM pg_stat_activity` returns `42P01`.

The activity view also exposes `datname`, `client_addr`, `application_name`
and `backend_start`. Statement statistics include `datname`, `usename`,
`total_exec_time`, `min_exec_time` and `max_exec_time`. The default limit
is 1,024 normalized statements. Set `Options.MaxStatementStats` to
`-1` to disable collection.

### Keep session state on one connection

Pin a connection for temporary tables, `SET ROLE`, or notifications.
The adapter supports `LISTEN`, `UNLISTEN`, `NOTIFY` and
`pg_notify(channel, payload)`. RF3 gateways share notifications through
`ClusterNotificationBus`. These commands require pgwire.

Inspect session options with `SHOW`, change them with `SET`, and use
`RESET` or `DISCARD ALL` when returning a connection to a pool.

| Settings | Effect |
| --- | --- |
| `search_path`, `client_encoding` | Require the public namespace and UTF8 |
| `standard_conforming_strings` | Must stay on |
| `server_version`, `server_version_num`, `server_encoding`, `integer_datetimes` | Read-only. `SET` returns `55P02`. |
| `hnsw.ef_search`, `ivfflat.probes` | Search width and probe count for approximate vector searches |
| `pg_trgm.similarity_threshold`, `pg_trgm.word_similarity_threshold` | Trigram match thresholds |
| `application_name`, `DateStyle`, `IntervalStyle`, `TimeZone`, `extra_float_digits`, `bytea_output`, `client_min_messages` | Compatibility values and labels. Do not rely on these to change query results. |
| `synchronous_commit`, `work_mem` | Reporting these values does not change durable commit or query memory limits. |

The `pg_dump` preamble settings `check_function_bodies`, `xmloption`,
`row_security`, `default_tablespace`, `default_table_access_method` and
`transaction_timeout` are accepted and change nothing. The
[parameter table](../../pgwire/command.go) holds each setting's validation rule. A
PostgreSQL parameter this server does not provide returns `0A000` on
`SET`, because the server refuses a parameter it would only ignore. A
parameter PostgreSQL itself cannot change in a session, such as
`shared_buffers` or `server_version`, returns `55P02`. An unknown name
returns `42704`. `SHOW server_version` and `server_version_num` agree
with `version()`.

Custom dotted parameters work as in PostgreSQL, for example
`SET app.tenant = 'acme'`. Read them back with `SHOW app.tenant` or
`current_setting('app.tenant')`, and set them with
`set_config('app.tenant', 'acme', is_local)`. `SET` reverts on
`ROLLBACK`, and `SET LOCAL` reverts when the transaction ends.
`current_setting` of an unset name returns `42704`, or `NULL` when its
second argument is true. A malformed name, or one under a prefix the
server reserves (`vibedb`, `hnsw`, `pg_trgm`, `ivfflat`, `sparsevec`),
returns `42602`. The wire server evaluates `current_setting` and `set_config` when they
make up the whole `SELECT` list, with literal or bound arguments. Other
argument expressions return `0A000`. Inside other queries,
`current_setting` does not read session parameters. `DISCARD ALL`
empties custom parameters along with `RESET ALL`.

### Writes on the cluster endpoint

With the replicated catalog, a standalone SQL statement commits as a
unit. Use `BEGIN` and `COMMIT` to group writes across shards. The gateway
stages mutations and checks constraints before commit.

| Operation | Plan for |
| --- | --- |
| `INSERT ... VALUES` | `ON CONFLICT DO NOTHING`, `DO UPDATE` and `RETURNING` |
| `INSERT ... SELECT` | `ON CONFLICT` as for `VALUES`. The gateway holds the selected rows in memory. |
| `DO UPDATE` that changes the primary key | The row moves, across shards if needed. |
| `UPDATE`, `DELETE`, `MERGE` | The gateway also maintains global indexes. [Mutation tests](../../gateway/replicated_sql_dml_test.go) cover ordering and limits. |
| Row locks | `NOWAIT` fails immediately. `SKIP LOCKED` omits locked rows. |
| `COPY FROM STDIN` | One atomic autocommit import of any row count, within the transaction bounds below. |

Setting `vibedb.copy_chunk_rows` to a positive value outside an explicit
transaction commits a large import in separate chunks instead. Earlier
chunks can remain committed if a later chunk fails. Check the imported
keys before resuming.

A transaction has no per-table or per-shard row limit: a Raft group's
writes that do not fit one replicated command commit as paged targets.
A transaction has no key or byte limit either: the gateway keeps a
bounded part of the write and read sets on the heap and spills the rest
to an unlinked scratch file beside the session journal; a full disk
returns `53100`. By default the coordinator allows five minutes idle
and thirty minutes total. Expiry returns `25P03`. Without the replicated
catalog the gateway rejects multi-statement write transactions and
`COPY FROM`.

### Cluster schema changes

Apply migrations over SQL. The [startup schema file](../reference/cli.md#cluster-dev)
has separate rules. Single-statement jobs queue by table in arrival order.
Tables that share physical distribution also share a build queue.
Independent distributions can validate and build private copies in
parallel. Ordinary queries bypass the queue. Publication still requires
replica coordination and a final check that the source schema is current.

From a second session with the same login, connect to any gateway in
the cluster or to the same embedded database. Backup jobs also require
backup privileges.

```sql
SELECT id, kind, operation, table_name, state, progress FROM vibedb_jobs;
```

On an embedded server, right after a table and an index were created,
the query returns one row per statement.

```text
5047721879087722565|schema|CREATE TABLE|trains|succeeded|0
7303934073711716337|schema|CREATE INDEX|trains|succeeded|0
```

To stop a job, replace `12345` in `SELECT vibedb_cancel_job(12345)` with
its ID. A true result accepts the request. Wait for `cancelled` before
retrying. A false result can mean the job is unknown, invisible to your
login, finished or already `committing`. Pass the ID as a plain decimal
literal below 2^63.

| Job | Last opportunity to cancel |
| --- | --- |
| Distributed index or table rebuild | During the private build. Replicas discard private state before reporting cancellation. |
| Materialized view refresh with data | Before replacing the visible generation. Readers retain the old rows. |
| `COPY FROM STDIN` | Before the first commit. A later error can leave earlier chunks in place. |
| Gateway backup | Before certification. Staged artifacts may remain. |
| Immediate embedded DDL or gateway DDL batch | Before execution begins. |

Progress counts rows for imports and populated refreshes, and groups
for backups. It can lag by one batch. A successful job inside a
transaction still needs the caller to commit.

The directory retains active jobs and the last 32 outcomes across logins,
then filters for visibility. Memory history lasts until the database
closes. On disk, standalone jobs alternate two checksummed slots in a
sparse `.jobs` file. Local autocommit `CREATE TABLE`, `DROP TABLE` and
`CREATE INDEX` can include the outcome in the catalog commit. A physical
index that can publish separately records intent first. Cancellable
work such as `CREATE TABLE AS SELECT` has a separate publication step.
Reopening selects the newest valid job revision.

### Coordinator failure

Gateways check the replicated job directory every five seconds. Each
owner renews all its active jobs in one catalog write. After 30 seconds
with the same owner and renewal value, a peer can claim recovery. A
concurrent renewal or publication invalidates that claim. Recovery needs
catalog quorum and authority to clean up private replicas.

| What you see | What to do |
| --- | --- |
| `resume_pending` after restart | Follow the original job ID. A peer can validate the saved plan, schema and operation digest, then resume the build. The prior attempt cannot publish or discard it. |
| Build waiting for a replica | Restore the missing replica if the failed coordinator also hosted required storage. Takeover leaves the DDL routing endpoint unchanged. |
| Canceled job or no resumable plan | Recovery frees queue entries and discards tracked private work. Failed cleanup stays visible for retry. A peer cannot reconnect a lost input stream. |
| `unknown` after publication began | Check the catalog or backup status before resubmitting. |

For a rollout, test a representative insert with defaults, checks,
identity and generated columns. A unique index can fail during backfill
if existing keys collide. See [composite constraints](../../gateway/cluster_multicolumn_unique_and_fk_test.go).
Wait for prepared transactions to settle before changing a table.
Concurrent writes or rollouts can cause `40001`. For transactional DDL,
exercise savepoints, rollback and commit on the same connection because
the session holds the pending catalog.

### Read policies and error codes

```sql
SHOW vibedb.read_policy;
SET vibedb.read_policy = 'follower';
SET vibedb.read_staleness = '3s';
SET vibedb.read_policy = 'stale';
RESET vibedb.read_policy;
```

The default is `strong`. Outside a transaction, read-only queries can use
`follower` with a leader barrier or `stale` with a freshness bound. The
default bound is three seconds and the minimum is 700 milliseconds.
A stale read can include newer commits. For an exact timestamp use
[AS OF SYSTEM TIME](../design/as-of-reads.md).

Change policy outside a block. Writes, DDL and statements in a
transaction stay on the leader. A backend without replica policies
returns `0A000`.

**If a write reply is lost, check its outcome first.** A disconnected
PostgreSQL client cannot replay the gateway's internal request ID.
See the [autocommit journal](../design/exactly-once-writes.md#postgresql-autocommit-writes).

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

A plain column projection normally uses JSON (OID 114). A name like
Ada then arrives as `"Ada"` including the quotes. For native PostgreSQL
types on declared columns, set the following on every connection before
preparing statements.

```sql
SET vibedb.typed_results = on;
SHOW vibedb.typed_results;
```

The server can start sessions in this mode with
`pgwire.Options.DefaultTypedResults`. `RESET` restores that default,
which is off unless configured. Typed results support text and binary
formats. In typed mode `length`, `char_length`, `character_length` and
`octet_length` return `int4` (OID 23).

| Expression in default mode | Reported type |
| --- | --- |
| Plain projection, exact number, `MIN`, `MAX` | JSON |
| `SUM` or `AVG` | `numeric`; `SUM` of `smallint` or `integer` is `int8`, and both are `float8` over `double precision` |
| `COUNT` or integer window result | `int8` |
| `CAST(x AS TEXT)` or a comparison | `text` or `bool` |

For resolved table and view columns, `RowDescription` includes the
deterministic `pg_class.oid` and one-based `pg_attribute.attnum`.
Computed expressions use zero for those identifiers. Materialized
results are checked before the first `DataRow` is sent.

The adapter accepts these parameter types. Strings must be valid UTF-8
without NUL. Both text and binary `numeric` preserve exact decimal values.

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

Use `COPY FROM STDIN` for imports. Server file paths, logical replication,
large objects and holdable cursors are unsupported. Test both text and
binary bindings, especially if a driver caches type information.

Catalog discovery covers a subset of PostgreSQL. The adapter recognizes
captured queries from psql 18.4 (`\l`, `\dn`, `\dt`, `\di`, `\d`, `\df`,
`\du`, `\dv`), GoLand and JDBC. Test the exact version you deploy.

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
| Cluster writes | [Gateway](../../gateway/pgwire_write_exec.go), [Go client tests](../../integration/pgclient/pgclient_test.go) |
| Compatibility probes | [JDBC](../../integration/jdbc/README.md), [upstream regression suite](../../integration/pgcompat/README.md) |
