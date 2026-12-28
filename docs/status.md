# Compatibility and limitations

[VibeDB](../README.md) / [Documentation](README.md) / Status

**VibeDB is pre-release.** There is no published release or backward
compatibility guarantee. Pin the revision. Keep matching binaries with
backups. Test upgrades on a copy with the target client and storage mode.

[PostgreSQL compatibility](#postgresql-compatibility) · [Known limitations](#known-limitations) · [Numeric limits](reference/limits.md) · [Promotion and recovery](#promotion-and-recovery) · [Build compatibility](#build-and-data-compatibility) · [Platforms](#platform-support) · [Test coverage](#what-has-been-tested)

## Uncertain writes

A timeout or lost reply can follow a successful commit. A new attempt
can apply the same change twice. [Resolve the original request](operations/troubleshooting.md#resolve-an-uncertain-write)
before retrying.

| Interface | Recovery procedure |
| --- | --- |
| Embedded file | Reopen the catalog and [inspect durable state](durability.md#operator-rules). |
| PostgreSQL | Look up a unique operation ID stored in the same transaction. Reconnecting creates a new attempt. |
| Replicated `exec_batch` | Resend the [original request identity and canonical bytes](design/exactly-once-writes.md) unchanged. |

## PostgreSQL compatibility

`psql`, pgx, lib/pq, JDBC and Bun can connect over PostgreSQL v3.
**SQL compatibility is partial.** The [server](../pgwire/server.go)
advertises `16.0` during startup. The [comparison suite](../integration/pgcompat/README.md)
uses PostgreSQL 18.6. Neither version establishes SQL parity.

| Surface | Support and restrictions |
| --- | --- |
| [`pgwire`](api/pgwire.md#limitations) | TLS, SCRAM-SHA-256, simple and extended queries, `COPY` and selected catalog views. Logical replication, large objects and holdable cursors are unsupported. |
| [SQL dialect](reference/sql.md) | Joins, CTEs, window functions, `RETURNING`, `JSON` and `JSONB`. Verify types, operators and error codes against the target workload. |
| [Procedures](reference/procedures.md#check-the-limits-first) and [triggers](reference/triggers.md#check-the-limits-first) | Both implement subsets of PL/pgSQL. Dynamic commands in procedures cannot run DDL. Trigger functions exclude dynamic SQL. |

[Compare a migration, a write, a read and a failed write](compatibility/sql-workload.md)
through the intended driver. The [required scripts](../integration/pgcompat/approved-tests.txt)
test specific PostgreSQL cases. SQLite comparisons cover shared `SELECT`
behavior.

## Known limitations

### Sessions and indexes

| Feature | Boundary |
| --- | --- |
| [Memory sessions](api/sql.md#in-memory-limits) | Each database is private and volatile. A `VALUES` upsert can target the primary key or a declared unique key. Declare foreign keys at table creation. |
| [Concurrency](api/go-sql.md) | A native session permits one caller and one open result at a time. One process owns the file catalog. Use a pool in that process or connect through a server. |
| [Full-text search](api/search.md#search-inside-a-cluster-transaction) | A `tin` index covers one string column. Inside `BEGIN` the gateway builds temporary postings over all transaction-visible rows. Use autocommit for large corpora. |
| [Vector search](api/vectors.md) | Memory sessions use exact scans. HNSW requires a file catalog. Run `CREATE EXTENSION vector` before using distance operators. The [RF3 catalog](operations/local-cluster.md) preserves the setting across endpoints and restarts. |
| [Live graphs](api/sql-graph.md) | Each graph binds one vertex table and one edge table. `CREATE PROPERTY GRAPH` persists the definition. `TEMP` bindings last for one session. File sessions require an exact index on the edge source column. |
| [Graph traversal](api/sql-graph.md#read-live-replicated-edges) | Edge filters use row predicates. Weights must be nonnegative integers. Returning edge IDs requires an integer primary key. RF3 traversals require strong autocommit. |

### Large transactions

| Deployment | Limits and spill behavior |
| --- | --- |
| [File catalog](transactions.md#large-transactions) | No general transaction row or table count limit. On Unix, eligible write sets spill when they exceed one durable batch or 64 MiB of estimated heap per table. Other platforms retain up to 1 GiB per eligible table in memory. Some commits retain single-batch limits. |
| [RF3](reference/limits.md#transaction-size) | No default transaction row, key or byte cap. The gateway spills workspace to disk. Operators can [configure admission limits](reference/limits.md#limits-you-can-set). A full scratch disk returns `53100`. |

A [replicated transaction](transactions.md#large-rf3-transactions) can
involve more than 256 groups by default. Its durable decision must fit
one control command. Each page requires a consensus round. A page
holds up to 256 distinct mutations per table.

### Large reads

[Materialized results](reference/limits.md#query-sql-and-pgwire) have no
default operator-configured row or byte cap. Protocol and execution
limits still apply.

| Path | Limit |
| --- | --- |
| [Native TCP](reference/native-wire.md#frame-layout) | A frame body can contain at most 16 MiB. |
| [RF3 streaming](reference/sql.md#distributed-result-streaming) | Eligible plans stream without a total result row or byte cap. Single-table scalar `DISTINCT` can spill and paginate when ordered by a projected output. |
| **Known RF3 autocommit defect** | A `SELECT` with a duplicate-eliminating set operation, predicate subquery or recursive CTE cannot stream. Results above 4 MiB fail with `54000`. |

Earlier read-write scans could fail with `54000` above 65,536 keys.
The coordinator can now spill larger read sets. A scan records a
[read span](design/distributed-transactions.md#read-spans-and-phantoms)
for the range. RF3 validates the span on the shard. In a serializable
transaction, an insert into the scanned range conflicts at commit.
Writes outside the span do not conflict with that scan.

### Promotion and recovery

**Cutover permanently disables source writes.** Clients must reconnect.
Verify the [promotion requirements](design/local-promotion.md#check-before-you-move)
before starting the migration.

| Component | Requirement |
| --- | --- |
| Source schema | Views, sequences, roles, grants, persistent property graphs, unique secondary indexes and indexes with methods such as `USING tin` block promotion. Complete outstanding jobs first. |
| Target schema | Match types, `CHECK` constraints, defaults, generated columns, identities and foreign keys exactly. Declare columnar tables with `USING columnar`. |
| [Online copy](design/online-promotion.md) | A live cursor provisions empty tables before the first insert. Columnar writes stream incrementally. |
| [Publisher restart](design/live-snapshots.md#restart-a-local-publisher) | A checkpoint can avoid reseeding. Catalog changes or exhausted journal history can require a new seed. |
| [High availability](operations/production-readiness.md) | Each RF3 group needs two voters. Promotion places voters on one host by default. [Separate the hosts](design/promotion-voters.md) during online promotion to tolerate host failure. [Controller failover](operations/production-readiness.md#plan-controller-failover) requires explicit configuration. |

A [cluster backup](operations/backup-restore.md) exports every group at
one shared timestamp by default. Verify `consistent=true` in the reply.
A consistent backup includes all or none of each cross-group transaction.
**`--allow-partial-transactions` can capture a partial transaction.**
Restore with the original build and fresh identities.

## Build and data compatibility

The [version command](operations/upgrades.md#1-check-the-builds) checks
supplied version windows. [Inventory running peers](operations/upgrades.md#2-check-the-running-cluster)
separately. Match [wire](reference/protocols.md) and [disk](format.md)
formats on restore. Incompatible builds can reuse a format number.
The [Internals Manual](formats/README.md) identifies the revision for
each layout.

Export legacy keyed JSON directories with the original build. Load the
rows into a fresh SQL catalog. Compare keys, counts and values before
retiring the old directory.

## Platform support

| Platform | [CI coverage](../.github/workflows/ci.yml) |
| --- | --- |
| Linux amd64 and arm64 | Unit, SQL, SIMD and storage race tests. Linux amd64 also runs distributed fault tests. |
| macOS arm64 | Portable replication suite. Strong reads use `ReadIndex`. |
| Linux 386 and Windows 386, amd64 and arm64 | Cross-compilation only |
| macOS amd64 | Skipped |

Verify [sync barriers](durability.md) and [read authority](design/reads-and-time.md)
on the target host. Review the [deployment checklist](operations/production-readiness.md).

<a id="what-has-been-tested"></a>

## Test coverage

| Scope | Evidence |
| --- | --- |
| Embedded write atomicity | [Embedded write matrix](capabilities.md) built from executable cases |
| Cluster features | [Distributed feature ledger](distributed-feature-state.md) with commands and fault tests. Partial coverage applies only to the linked conditions. |
| Process and failure scenarios | [Qualification workflows](qualification/README.md) |
| Workload performance | [Benchmark procedures](performance.md) for the target data and concurrency |
