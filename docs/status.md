# Compatibility and limitations

[VibeDB](../README.md) / [Documentation](README.md) / Status

**VibeDB is pre-release**, with no published release or backward
compatibility guarantee. Pin the build revision, keep matching binaries
alongside backups, and test upgrades on a copy using the target client
and storage mode.

[PostgreSQL compatibility](#postgresql-compatibility) · [Known limitations](#known-limitations) · [Numeric limits](reference/limits.md) · [Promotion and recovery](#promotion-and-recovery) · [Build compatibility](#build-and-data-compatibility) · [Platforms](#platform-support) · [Test coverage](#what-has-been-tested)

## Uncertain writes

Because a timeout or lost reply can follow a successful commit,
issuing a new attempt can apply the same change twice. Always
[resolve the original request](operations/troubleshooting.md#resolve-an-uncertain-write)
before retrying.

| Interface | Recovery procedure |
| --- | --- |
| Embedded file | Reopen the catalog and [inspect durable state](durability.md#operator-rules). |
| PostgreSQL | Look up a unique operation ID stored in the same transaction; reconnecting starts a new attempt. |
| Replicated `exec_batch` | Resend the [original request identity and canonical bytes](design/exactly-once-writes.md) unchanged. |

## PostgreSQL compatibility

`psql`, pgx, lib/pq, JDBC, and Bun can connect over PostgreSQL v3,
though **SQL compatibility is partial**. The
[server](../pgwire/server.go) advertises `16.0` by default during startup
(overridable via `Options.ServerVersion`) while
the [comparison suite](../integration/pgcompat/README.md) runs against
PostgreSQL 18.6; neither version implies full parity.

| Surface | Support and restrictions |
| --- | --- |
| [`pgwire`](api/pgwire.md#limitations) | `SSLRequest` and direct TLS (`alpn=postgresql`), RFC 4013 SASLprep SCRAM-SHA-256, simple and extended queries, SQL-level `PREPARE`/`EXECUTE`/`DEALLOCATE`, holdable `DECLARE`/`FETCH`/`MOVE`/`CLOSE` cursors, `COPY`, and arbitrary SQL over `pg_stat_activity`, `pg_stat_statements`, and `pg_prepared_statements`. Logical replication and large objects are unsupported. |
| [SQL dialect](reference/sql.md) | Joins, CTEs, window functions, `FETCH ... WITH TIES`, three-valued `x = NULL`, semantic `INTERVAL`/`JSONB`/`TIMETZ` comparison and interval arithmetic, joined DML `RETURNING`, and `JSON`/`JSONB`. Verify types, operators, and error codes against the target workload. |
| [Procedures](reference/procedures.md#check-the-limits-first) and [triggers](reference/triggers.md#check-the-limits-first) | Both implement subsets of PL/pgSQL. Procedures and functions accept up to 100 parameters, procedures support overloading, `DO` blocks can write tables (including on RF3), and dynamic `EXECUTE` supports DDL in both procedures and triggers. |

Before relying on a client driver,
[compare a migration, a write, a read, and a failed write](compatibility/sql-workload.md)
through it. The [required scripts](../integration/pgcompat/approved-tests.txt)
cover specific PostgreSQL cases, and SQLite comparisons cover shared
`SELECT` behavior.

## Known limitations

### Sessions and indexes

| Feature | Boundary |
| --- | --- |
| [Memory sessions](api/sql.md#in-memory-limits) | Each database is private and volatile. A `VALUES` upsert can target the primary key or a declared unique key, and foreign keys must be declared at table creation. |
| [Concurrency](api/go-sql.md) | A native session permits one caller and one open result at a time. Only one process may own a file catalog; use a pool within that process or connect through a server. |
| [Full-text search](api/search.md#search-inside-a-cluster-transaction) | A `tin` index covers one string column. Inside `BEGIN`, the gateway builds temporary postings over all transaction-visible rows, so use autocommit for large corpora. |
| [Vector search](api/vectors.md) | Memory sessions perform exact scans, while HNSW requires a file catalog. Enable distance operators with `CREATE EXTENSION vector`; the [RF3 catalog](operations/local-cluster.md) persists this setting across endpoints and restarts. |
| [Live graphs](api/sql-graph.md) | Each graph binds one vertex table and one edge table. `CREATE PROPERTY GRAPH` persists the definition while `TEMP` bindings last for one session; file sessions require an exact index on the edge source column. |
| [Graph traversal](api/sql-graph.md#read-live-replicated-edges) | Edge filters use row predicates, weights must be nonnegative integers, and returning edge IDs requires an integer primary key. RF3 traversals require strong autocommit. |

### Range partitions

[Partitioned tables](reference/sql.md#range-partitioned-tables) are a
file-catalog feature with several remaining boundaries. `BEGIN`,
`COPY ... FROM STDIN`, and `INSERT ... SELECT` route into child
partitions, `UPDATE` moves rows across partitions when the partition key
changes, `ATTACH PARTITION` validates existing rows, global `LIMIT` applies
across partitions, and multi-partition DML executes atomically (autocommit
statements run inside an implicit transaction and in-transaction writes
run under an internal savepoint, preserving native `VCSB` layout on
columnar children via the transaction log). `EXPIRE PARTITIONS` without
`BEFORE` (and `NOW()`-relative cutoffs) is rejected on non-temporal keys,
so always [give an explicit cutoff](reference/sql.md#range-partitioned-tables)
when expiring partitions by an integer key. Keys are unique only within
a partition. Check
[where partitions work](reference/sql.md#where-partitions-work) before
loading data.

### Concurrent updates

Standalone file catalogs enforce PostgreSQL-style row locking in
[row_lock.go](../sql/driver/row_lock.go) and pass all 56/56 cases in the
[isolation suite](../integration/pgcompat/isolation/locking_test.go)
under `VIBEDB_ISOLATION_STRICT=1`, including `P4` under repeatable read
and serializable, `READ COMMITTED` EvalPlanQual re-evaluation, savepoint
lock release, and 2- and 3-way deadlock detection:

| Situation | File catalog |
| --- | --- |
| Two transactions update the same row | `UPDATE` acquires `FOR NO KEY UPDATE` (or `FOR UPDATE` when changing the primary key) and `DELETE` acquires `FOR UPDATE`; the second transaction waits for the first to finish. Under `READ COMMITTED`, it re-evaluates the committed row (EvalPlanQual). |
| The conflict occurs under repeatable read or serializable | Fails at the statement with `40001`. |
| `SELECT ... FOR UPDATE` on a row with an uncommitted update | Waits for the update (unless `NOWAIT` or `SKIP LOCKED` is specified). |
| Two or three transactions lock rows in a cycle | Detects the deadlock in the wait-for graph and aborts one transaction with `40P01`. |

Serializable read-set conflicts and write skew can still fail at
`COMMIT`, so handle `40001` at both statements and `COMMIT`, and
[retry the whole transaction](transactions.md#commit-and-retry).

### Large transactions

| Deployment | Limits and spill behavior |
| --- | --- |
| [File catalog](transactions.md#large-transactions) | No general transaction row or table count limit. On Unix, eligible write sets spill when they exceed one durable batch or 64 MiB of estimated heap per table; other platforms retain up to 1 GiB per eligible table in memory. Some commits keep single-batch limits. |
| [RF3](reference/limits.md#transaction-size) | No default transaction row, key, or byte cap; the gateway spills workspace to disk. Operators can [configure admission limits](reference/limits.md#limits-you-can-set), and a full scratch disk returns `53100`. |

A [replicated transaction](transactions.md#large-rf3-transactions) can
span more than 256 groups by default, provided its durable decision
fits inside one control command. Each page requires one consensus
round and carries up to 256 distinct mutations per table.

### Large reads

[Materialized results](reference/limits.md#query-sql-and-pgwire) have
no default operator-configured row or byte cap, although protocol and
execution limits still apply:

| Path | Limit |
| --- | --- |
| [Native TCP](reference/native-wire.md#frame-layout) | A frame body can contain at most 16 MiB. |
| [RF3 streaming](reference/sql.md#distributed-result-streaming) | Eligible plans stream without a total result row or byte cap. Single-table scalar `DISTINCT` can spill and paginate when ordered by a projected output, and duplicate-eliminating set operations, predicate subqueries, and recursive CTEs fall back to disk-spilling streams above the 4 MiB wire buffer threshold. |

A read-write transaction on RF3 has no fixed bound on the keys it scans,
because the coordinator spills large read sets to disk. Each scan records a
[read span](design/distributed-transactions.md#read-spans-and-phantoms)
for its range that RF3 validates on the shard: in a serializable
transaction, an insert inside the scanned range conflicts at commit,
while writes outside the span do not.

### Promotion and recovery

**Cutover permanently disables source writes**, and clients must
reconnect afterward. Verify the
[promotion requirements](design/local-promotion.md#check-before-you-move)
before starting a migration.

| Component | Requirement |
| --- | --- |
| Source schema | Views, sequences, roles, grants, persistent property graphs, unique secondary indexes, and indexes with methods such as `USING tin` block promotion. Complete outstanding jobs first. |
| Target schema | Match types, `CHECK` constraints, defaults, generated columns, identities, and foreign keys exactly; declare columnar tables with `USING columnar`. |
| [Online copy](design/online-promotion.md) | A live cursor provisions empty tables before the first insert, and columnar writes stream incrementally. |
| [Publisher restart](design/live-snapshots.md#restart-a-local-publisher) | A checkpoint can avoid reseeding, though catalog changes or exhausted journal history can still require a new seed. |
| [High availability](operations/production-readiness.md) | Each RF3 group needs two voters, and promotion places voters on one host by default. [Separate the hosts](design/promotion-voters.md) during online promotion to tolerate host failure; [controller failover](operations/production-readiness.md#plan-controller-failover) requires explicit configuration. |

By default, a [cluster backup](operations/backup-restore.md) exports
every group at a shared timestamp (verify `consistent=true` in the
reply), capturing either all or none of each cross-group transaction.
**`--allow-partial-transactions` can capture a partial transaction.**
Restore using the original build and fresh identities.

## Build and data compatibility

The [version command](operations/upgrades.md#1-check-the-builds)
validates supplied version windows, while
[inventorying running peers](operations/upgrades.md#2-check-the-running-cluster)
is a separate step. Match [wire](reference/protocols.md) and
[disk](format.md) formats on restore, because incompatible builds can
reuse the same format number; the
[Internals Manual](formats/README.md) records the revision for each
layout.

VibeDB does not convert data between incompatible formats. If a new build
refuses a catalog, export the rows with the original build, load them into
a fresh catalog, and verify counts, keys, and values before retiring the
original files.

## Platform support

| Platform | [CI coverage](../.github/workflows/ci.yml) |
| --- | --- |
| Linux amd64 and arm64 | Unit, SQL, SIMD, and storage race tests. Linux amd64 also runs distributed fault tests. |
| macOS arm64 | Portable replication suite; strong reads use `ReadIndex`. |
| Linux 386 and Windows 386, amd64 and arm64 | Cross-compilation only |
| macOS amd64 | Skipped |

Verify [sync barriers](durability.md) and
[read authority](design/reads-and-time.md) on the target host, and
review the [deployment checklist](operations/production-readiness.md).

<a id="what-has-been-tested"></a>

## Test coverage

| Scope | Evidence |
| --- | --- |
| Embedded write atomicity | [Embedded write matrix](capabilities.md) built from executable cases |
| Transaction isolation | [Hermitage anomaly cases](../integration/pgcompat/isolation/hermitage_test.go) at read committed, repeatable read, and serializable, plus [locking and savepoint cases](../integration/pgcompat/isolation/locking_test.go). They run on a file catalog through `pgwire`, and against PostgreSQL 18.6 when a reference server is configured. Standalone file catalogs pass 56/56 cases with `VIBEDB_ISOLATION_STRICT=1`. |
| Query results | A [differential tester](../integration/pgcompat/README.md#seeded) replays generated sessions on VibeDB and PostgreSQL 18.6. Its [ternary logic partitioning](../integration/pgcompat/pgdiff/tlp.go) mode, the technique used by SQLancer, checks that splitting a query by a predicate preserves its result. The nightly run reports mismatches from that mode without failing. |
| Cluster features | [Distributed feature ledger](distributed-feature-state.md) with commands and fault tests; partial coverage applies only to the linked conditions. |
| Process and failure scenarios | [Qualification workflows](qualification/README.md) |
| Workload performance | [Benchmark procedures](performance.md) for the target data and concurrency |
